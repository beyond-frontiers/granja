package workspace

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"

	"granja/internal/implementation"
)

// maxSourceSize caps a pinned check source; it stays below the runner's output cap.
const maxSourceSize = 1 << 20

// Tree entry modes (git ls-tree).
const (
	modeTree       = "040000"
	modeFile       = "100644"
	modeExecutable = "100755"
	modeSymlink    = "120000"
)

var (
	// ErrSourceNotCanonical: the path fails admission's project-relative rule or
	// is not in canonical form (a '\', an empty, '.' or '..' component, or any
	// spelling path.Clean would change).
	ErrSourceNotCanonical = errors.New("workspace: check path is not canonical and project-relative")
	// ErrSourceNotRegular: an entry on the path has the wrong kind: a symlink at
	// any component (wherever it points), a gitlink, a non-directory where a
	// directory is needed, or a final entry that is not a regular file (a source)
	// or not a directory (a cwd).
	ErrSourceNotRegular = errors.New("workspace: check path is not a regular file or directory")
	// ErrSourceMissing: a component of the path is absent from its tree.
	ErrSourceMissing = errors.New("workspace: check path is missing")
	// ErrSourceTooLarge: the source blob exceeds the size cap.
	ErrSourceTooLarge = errors.New("workspace: check source exceeds the size cap")
	// ErrUnknownCommit: the commit is not the full ID of a commit object in the
	// run repository (a name, an abbreviation, an absent object, a tree, a blob
	// or a tag; nothing is resolved or peeled).
	ErrUnknownCommit = errors.New("workspace: not a commit in the run repository")
	// ErrProducerNotAccepted: the check names a producer task that has no
	// accepted head yet.
	ErrProducerNotAccepted = errors.New("workspace: check producer not accepted")
)

// PinnedSource identifies a check source read from Git objects (proposal §5).
type PinnedSource struct {
	Commit  string // the commit it was read at
	Path    string // canonical project-relative path
	BlobOID string
	SHA256  string // lower-case hex of the bytes
	Size    int64
}

// CheckCommits are the recorded commits a check is evaluated against.
type CheckCommits struct {
	Base                 string // the run's recorded base
	Gate                 string // the commit the gate runs on; the check's cwd is checked there
	ProducerUnitID       string // the check's producer_unit_id; "" when it has none
	ProducerAcceptedHead string // that producer task's accepted head; "" until the task is done
}

// SourceCommit is the commit a check source is pinned at: the recorded base
// without a producer, the producer's accepted head with one, never the gate's
// commit. A named producer without an accepted head is ErrProducerNotAccepted.
func (c CheckCommits) SourceCommit() (string, error) {
	if c.ProducerUnitID == "" {
		return c.Base, nil
	}
	if c.ProducerAcceptedHead == "" {
		return "", fmt.Errorf("%w: %q", ErrProducerNotAccepted, c.ProducerUnitID)
	}
	return c.ProducerAcceptedHead, nil
}

// PinSource reads sourcePath at commit from the run repository's objects, by an
// exact walk of its components, and returns the pin and the bytes. Every
// symlink on the path is refused, and so is anything but a regular file at the
// end. It reads only: no lock, no ref, no working tree.
func (m *Manager) PinSource(ctx context.Context, runID, commit, sourcePath string) (PinnedSource, []byte, error) {
	if !canonicalPath(sourcePath) {
		return PinnedSource{}, nil, fmt.Errorf("%w: %q", ErrSourceNotCanonical, sourcePath)
	}
	repo, commit, tree, err := m.commitTree(ctx, runID, commit)
	if err != nil {
		return PinnedSource{}, nil, err
	}
	entry, err := m.walk(ctx, repo, tree, sourcePath)
	if err != nil {
		return PinnedSource{}, nil, err
	}
	if entry.mode != modeFile && entry.mode != modeExecutable {
		return PinnedSource{}, nil, fmt.Errorf("%w: %s is mode %s at %s", ErrSourceNotRegular, sourcePath, entry.mode, commit)
	}
	size, err := m.blobSize(ctx, repo, entry.oid)
	if err != nil {
		return PinnedSource{}, nil, err
	}
	if size > maxSourceSize {
		return PinnedSource{}, nil, fmt.Errorf("%w: %s is %d bytes, cap %d", ErrSourceTooLarge, sourcePath, size, maxSourceSize)
	}
	content, err := m.git.run(ctx, m.git.home, "--git-dir="+repo, "cat-file", "blob", entry.oid)
	if err != nil {
		return PinnedSource{}, nil, fmt.Errorf("workspace: read blob %s: %w", entry.oid, err)
	}
	if int64(len(content)) != size {
		return PinnedSource{}, nil, fmt.Errorf("workspace: blob %s is %d bytes, expected %d", entry.oid, len(content), size)
	}
	sum := sha256.Sum256(content)
	return PinnedSource{Commit: commit, Path: sourcePath, BlobOID: entry.oid, SHA256: hex.EncodeToString(sum[:]), Size: size}, content, nil
}

// CheckCWD checks that cwd names a directory at commit by the same walk as
// PinSource; "." is the root tree.
func (m *Manager) CheckCWD(ctx context.Context, runID, commit, cwd string) error {
	if cwd != "." && !canonicalPath(cwd) {
		return fmt.Errorf("%w: %q", ErrSourceNotCanonical, cwd)
	}
	repo, commit, tree, err := m.commitTree(ctx, runID, commit)
	if err != nil {
		return err
	}
	if cwd == "." {
		return nil
	}
	entry, err := m.walk(ctx, repo, tree, cwd)
	if err != nil {
		return err
	}
	if entry.mode != modeTree {
		return fmt.Errorf("%w: %s is mode %s at %s, not a directory", ErrSourceNotRegular, cwd, entry.mode, commit)
	}
	return nil
}

// canonicalPath applies admission's rule, then requires the one spelling that
// names the entry: '/'-separated, no empty, '.' or '..' component.
func canonicalPath(p string) bool {
	if !implementation.ProjectRelative(p) || p == "" || strings.ContainsRune(p, '\\') || path.Clean(p) != p {
		return false
	}
	for _, component := range strings.Split(p, "/") {
		if component == "" || component == "." || component == ".." {
			return false
		}
	}
	return true
}

// commitTree checks the run repository and that commit is the full ID of a
// commit object there, and returns the repository, the normalized commit and
// its root tree.
func (m *Manager) commitTree(ctx context.Context, runID, commit string) (repo, normalized, tree string, err error) {
	if err := validateRunID(runID); err != nil {
		return "", "", "", err
	}
	repo = filepath.Join(m.runDir(runID), "repo.git")
	if info, err := os.Lstat(repo); err != nil {
		return "", "", "", fmt.Errorf("%w: %v", ErrRunRepositoryInvalid, err)
	} else if !info.IsDir() {
		return "", "", "", fmt.Errorf("%w: %s is not a directory", ErrRunRepositoryInvalid, repo)
	}
	normalized, ok := implementation.NormalizeObjectID(commit)
	if !ok {
		return "", "", "", fmt.Errorf("%w: %q is not a full object ID", ErrUnknownCommit, commit)
	}
	// Peeling to a commit must leave the ID unchanged: a tag would peel to another ID.
	out, err := m.git.run(ctx, m.git.home, "--git-dir="+repo, "rev-parse", "--verify", "-q", "--end-of-options", normalized+"^{commit}")
	if exitCode(err) == 1 || (err == nil && strings.TrimSpace(string(out)) != normalized) {
		return "", "", "", fmt.Errorf("%w: %s", ErrUnknownCommit, normalized)
	}
	if err != nil {
		return "", "", "", fmt.Errorf("workspace: read commit %s: %w", normalized, err)
	}
	out, err = m.git.run(ctx, m.git.home, "--git-dir="+repo, "rev-parse", "--verify", "-q", "--end-of-options", normalized+"^{tree}")
	if err != nil {
		return "", "", "", fmt.Errorf("workspace: read the tree of %s: %w", normalized, err)
	}
	return repo, normalized, strings.TrimSpace(string(out)), nil
}

type treeEntry struct {
	mode, oid, name string
}

// walk follows p's components from the root tree, reading each whole tree
// object and matching names byte for byte (no pathspec, so Git's magic and
// globs never decide a match). A symlink at any component, or a non-directory
// before the last component, is ErrSourceNotRegular; an absent name is
// ErrSourceMissing. It returns the last component's entry.
func (m *Manager) walk(ctx context.Context, repo, rootTree, p string) (treeEntry, error) {
	components := strings.Split(p, "/")
	tree := rootTree
	var entry treeEntry
	for i, name := range components {
		entries, err := m.readTree(ctx, repo, tree)
		if err != nil {
			return treeEntry{}, err
		}
		found := false
		for _, candidate := range entries {
			if candidate.name == name {
				entry, found = candidate, true
				break
			}
		}
		walked := strings.Join(components[:i+1], "/")
		if !found {
			return treeEntry{}, fmt.Errorf("%w: %s", ErrSourceMissing, walked)
		}
		if entry.mode == modeSymlink {
			return treeEntry{}, fmt.Errorf("%w: %s is a symbolic link", ErrSourceNotRegular, walked)
		}
		if i < len(components)-1 {
			if entry.mode != modeTree {
				return treeEntry{}, fmt.Errorf("%w: %s is mode %s, not a directory", ErrSourceNotRegular, walked, entry.mode)
			}
			tree = entry.oid
		}
	}
	return entry, nil
}

// readTree lists one tree object's entries (`git ls-tree -z <tree>`, no pathspec).
func (m *Manager) readTree(ctx context.Context, repo, tree string) ([]treeEntry, error) {
	out, err := m.git.run(ctx, m.git.home, "--git-dir="+repo, "ls-tree", "-z", "--end-of-options", tree)
	if err != nil {
		return nil, fmt.Errorf("workspace: read tree %s: %w", tree, err)
	}
	var entries []treeEntry
	for _, record := range bytes.Split(out, []byte{0}) {
		if len(record) == 0 {
			continue
		}
		meta, name, ok := strings.Cut(string(record), "\t")
		fields := strings.Split(meta, " ")
		if !ok || len(fields) != 3 {
			return nil, fmt.Errorf("workspace: unexpected ls-tree record %q in tree %s", record, tree)
		}
		entries = append(entries, treeEntry{mode: fields[0], oid: fields[2], name: name})
	}
	return entries, nil
}

func (m *Manager) blobSize(ctx context.Context, repo, blob string) (int64, error) {
	out, err := m.git.run(ctx, m.git.home, "--git-dir="+repo, "cat-file", "-s", blob)
	if err != nil {
		return 0, fmt.Errorf("workspace: size of blob %s: %w", blob, err)
	}
	size, err := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("workspace: size of blob %s: %w", blob, err)
	}
	return size, nil
}
