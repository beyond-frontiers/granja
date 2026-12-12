package workspace

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"granja/internal/repository"
)

var (
	// ErrNoCandidate: the attempt has not reported a candidate commit (C5).
	ErrNoCandidate = errors.New("workspace: the attempt has no reported candidate commit")
	// ErrWorkspaceUnsafe: the agent's repository cannot be read safely: .git or
	// .git/objects is not a real directory, objects/info/alternates exists, or
	// .git/objects holds a symlink or another entry that is neither a regular file
	// nor a directory (a FIFO). Nothing is imported; the workspace is retained.
	ErrWorkspaceUnsafe = errors.New("workspace: the agent's repository is not safe to read")
	// ErrImportTooLarge: the candidate's new objects exceed the object-count or
	// byte cap. Nothing is imported; the workspace is retained.
	ErrImportTooLarge = errors.New("workspace: the candidate exceeds the import caps")
	// ErrCandidateMissing: the reported object is not in the agent's repository
	// (import) or in the run repository (verification).
	ErrCandidateMissing = errors.New("workspace: the candidate object is missing")
	// ErrCandidateNotCommit: the reported object is a tag, tree or blob.
	ErrCandidateNotCommit = errors.New("workspace: the candidate is not a commit")
	// ErrCandidateRefMoved: refs/granja/candidates/<attempt_id> is not the
	// recorded candidate. Callers stop the run block/stale_candidate.
	ErrCandidateRefMoved = errors.New("workspace: the candidate ref is not the recorded candidate")
	// ErrCandidateNotImported: the attempt's candidate has not been imported.
	ErrCandidateNotImported = errors.New("workspace: the candidate has not been imported")
)

// importLimits cap one import: the number of new objects and the bytes of
// their pack.
type importLimits struct {
	objects int
	bytes   int64
}

// The runner's 4 MiB output cap holds the object list of about 100 000 objects
// (41 bytes a line), so the object cap stays below it.
var defaultImportLimits = importLimits{objects: 50_000, bytes: 512 << 20}

// importReadConfig keeps Git from parsing the agent's commit-graph,
// multi-pack-index and bitmap files when it reads through the alternate.
var importReadConfig = []string{"-c", "core.commitGraph=false", "-c", "core.multiPackIndex=false",
	"-c", "pack.useBitmaps=false", "-c", "gc.auto=0"}

func candidateRef(attemptID string) string { return "refs/granja/candidates/" + attemptID }

// ImportCandidate copies the attempt's reported candidate (its C5
// candidate_commit, never the workspace's HEAD) into the run repository
// (proposal §7 Import, D6), holding the run's lock. It is allowed only once the
// attempt's agent is confirmed ended (repository.ErrWorkspaceAgentNotEnded),
// with a reported candidate (ErrNoCandidate) and a ready row, also on a
// terminal run; a recorded import is returned as it is. Every Git call runs in
// the run repository: the agent's objects are read through
// GIT_ALTERNATE_OBJECT_DIRECTORIES, never with its repository as the git
// directory, so its config, hooks and attributes are never read. The new
// objects are listed, capped and copied with pack-objects | index-pack
// --strict, the closure is proven without the alternate, the create-only
// candidate ref is written and the import recorded. The candidate need not
// descend from the input: VerifyCandidate decides before any use.
func (m *Manager) ImportCandidate(ctx context.Context, runID, attemptID string) (*repository.Workspace, error) {
	if err := m.validateAttempt(runID, attemptID); err != nil {
		return nil, err
	}
	unlock, err := m.locks.lock(ctx, runID)
	if err != nil {
		return nil, err
	}
	defer unlock()

	facts, err := m.records.WorkspaceFacts(ctx, runID, attemptID)
	if err != nil {
		return nil, err
	}
	if facts.CandidateCommit == "" {
		return nil, fmt.Errorf("%w: attempt %s", ErrNoCandidate, attemptID)
	}
	if facts.Start == nil || !repository.AgentConfirmedEnded(*facts.Start) {
		return nil, fmt.Errorf("%w: attempt %s", repository.ErrWorkspaceAgentNotEnded, attemptID)
	}
	recorded, err := m.records.Workspace(ctx, runID, attemptID)
	if err != nil {
		return nil, err
	}
	if recorded.CandidateCommit != "" {
		return recorded, nil
	}
	switch recorded.State {
	case repository.WorkspaceStatePreparing:
		return nil, fmt.Errorf("%w: attempt %s is preparing", ErrWorkspaceNotReady, attemptID)
	case repository.WorkspaceStateRemoved:
		return nil, fmt.Errorf("%w: attempt %s", ErrWorkspaceRemoved, attemptID)
	}
	repo, err := m.requireRunRepository(runID)
	if err != nil {
		return nil, err
	}
	objects, err := m.importableObjects(runID, attemptID)
	if err != nil {
		return nil, err
	}
	candidate := facts.CandidateCommit
	if err := m.copyCandidate(ctx, repo, objects, recorded.InputCommit, candidate); err != nil {
		return nil, err
	}
	if err := m.createRef(ctx, repo, candidateRef(attemptID), candidate); err != nil {
		return nil, err
	}
	return m.records.RecordWorkspaceImport(ctx, runID, attemptID, candidate)
}

// importableObjects is the agent's object directory, <workspace>/.git/objects,
// after Lstat checks: the workspace's parent chain, the workspace, .git and
// .git/objects are real directories, there is no objects/info/alternates and
// nothing but regular files and directories under objects (no symlink, FIFO or
// device).
func (m *Manager) importableObjects(runID, attemptID string) (string, error) {
	if parents, err := m.realAttemptParents(runID); err != nil {
		return "", fmt.Errorf("%w: %v", ErrWorkspaceUnsafe, err)
	} else if !parents {
		return "", fmt.Errorf("%w: attempt %s has no directory", ErrWorkspaceUnsafe, attemptID)
	}
	dir := m.attemptDir(runID, attemptID)
	objects := filepath.Join(dir, ".git", "objects")
	for _, path := range []string{dir, filepath.Join(dir, ".git"), objects} {
		if info, err := os.Lstat(path); err != nil || !info.IsDir() {
			return "", fmt.Errorf("%w: %s is not a real directory", ErrWorkspaceUnsafe, path)
		}
	}
	if exists, err := pathExists(filepath.Join(objects, "info", "alternates")); err != nil {
		return "", err
	} else if exists {
		return "", fmt.Errorf("%w: %s has an alternates file", ErrWorkspaceUnsafe, objects)
	}
	err := filepath.WalkDir(objects, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.Type()&fs.ModeSymlink != 0 {
			return fmt.Errorf("%w: %s is a symbolic link", ErrWorkspaceUnsafe, path)
		}
		// Any other type but a directory or a regular file (symlinks are refused
		// above): a FIFO, socket or device named like an object would block Git's
		// read until its deadline.
		if entry.Type()&^(fs.ModeDir|fs.ModeSymlink) != 0 {
			return fmt.Errorf("%w: %s is not a regular file or a directory", ErrWorkspaceUnsafe, path)
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	return objects, nil
}

// copyCandidate copies candidate and the objects it reaches that the input
// does not into repo, reading the agent's objects only through the alternate.
func (m *Manager) copyCandidate(ctx context.Context, repo, objects, input, candidate string) error {
	alternate := []string{"GIT_ALTERNATE_OBJECT_DIRECTORIES=" + objects}
	reading := append([]string{"--git-dir=" + repo}, importReadConfig...)
	_, err := m.git.runWithEnv(ctx, m.git.home, alternate, append(slices.Clone(reading), "cat-file", "-e", candidate)...)
	if exitCode(err) == 1 {
		return fmt.Errorf("%w: %s is not in the agent's repository", ErrCandidateMissing, candidate)
	}
	if err != nil {
		return fmt.Errorf("workspace: read candidate %s: %w", candidate, err)
	}
	list, err := m.git.runWithEnv(ctx, m.git.home, alternate,
		append(slices.Clone(reading), "rev-list", "--objects", "--no-object-names", candidate, "--not", input)...)
	if errors.Is(err, ErrGitOutputLimit) {
		return fmt.Errorf("%w: %v", ErrImportTooLarge, err)
	}
	if err != nil {
		return fmt.Errorf("workspace: list the objects of candidate %s: %w", candidate, err)
	}
	if count := bytes.Count(list, []byte{'\n'}); count > m.importLimits.objects {
		return fmt.Errorf("%w: %d new objects, cap %d", ErrImportTooLarge, count, m.importLimits.objects)
	} else if count > 0 {
		_, err = m.git.pipe(ctx, list, m.importLimits.bytes,
			gitCall{dir: m.git.home, env: alternate, args: append(slices.Clone(reading), "pack-objects", "--quiet", "--stdout")},
			gitCall{dir: m.git.home, args: []string{"--git-dir=" + repo, "index-pack", "--stdin", "--strict"}})
		if errors.Is(err, errPipeLimit) {
			return fmt.Errorf("%w: the pack exceeds %d bytes", ErrImportTooLarge, m.importLimits.bytes)
		}
		if err != nil {
			return fmt.Errorf("workspace: copy candidate %s: %w", candidate, err)
		}
	}
	if _, err := m.git.run(ctx, m.git.home, "--git-dir="+repo, "rev-list", "--objects", "--quiet", candidate); err != nil {
		return fmt.Errorf("workspace: candidate %s is incomplete in the run repository: %w", candidate, err)
	}
	return nil
}

// VerifyCandidate checks the attempt's imported candidate before any use
// (proposal §6): the recorded C5 candidate is a commit in the run repository
// (ErrCandidateMissing, ErrCandidateNotCommit), refs/granja/candidates/
// <attempt_id> still equals it (ErrCandidateRefMoved, the only one that maps to
// a stop: stale_candidate), and it descends from the recorded input commit
// (ErrCandidateNotDescendant). It returns the candidate. A read: no lock; it
// never touches the attempt's directory.
func (m *Manager) VerifyCandidate(ctx context.Context, runID, attemptID string) (string, error) {
	if err := m.validateAttempt(runID, attemptID); err != nil {
		return "", err
	}
	facts, err := m.records.WorkspaceFacts(ctx, runID, attemptID)
	if err != nil {
		return "", err
	}
	recorded, err := m.records.Workspace(ctx, runID, attemptID)
	if err != nil {
		return "", err
	}
	return m.verifyCandidate(ctx, facts, recorded)
}

func (m *Manager) verifyCandidate(ctx context.Context, facts *repository.WorkspaceFacts, recorded *repository.Workspace) (string, error) {
	candidate := facts.CandidateCommit
	if candidate == "" {
		return "", fmt.Errorf("%w: attempt %s", ErrNoCandidate, facts.AttemptID)
	}
	if recorded.CandidateCommit == "" {
		return "", fmt.Errorf("%w: attempt %s", ErrCandidateNotImported, facts.AttemptID)
	}
	repo, err := m.requireRunRepository(facts.RunID)
	if err != nil {
		return "", err
	}
	_, err = m.git.run(ctx, m.git.home, "--git-dir="+repo, "cat-file", "-e", candidate)
	if exitCode(err) == 1 {
		return "", fmt.Errorf("%w: %s is not in the run repository", ErrCandidateMissing, candidate)
	}
	if err != nil {
		return "", fmt.Errorf("workspace: read candidate %s: %w", candidate, err)
	}
	kind, err := m.git.run(ctx, m.git.home, "--git-dir="+repo, "cat-file", "-t", candidate)
	if err != nil {
		return "", fmt.Errorf("workspace: read candidate %s: %w", candidate, err)
	}
	if strings.TrimSpace(string(kind)) != "commit" {
		return "", fmt.Errorf("%w: %s is a %s", ErrCandidateNotCommit, candidate, strings.TrimSpace(string(kind)))
	}
	ref, err := m.readRef(ctx, repo, candidateRef(facts.AttemptID))
	if err != nil {
		return "", err
	}
	if ref != candidate {
		return "", fmt.Errorf("%w: %s is %q, recorded %s", ErrCandidateRefMoved, candidateRef(facts.AttemptID), ref, candidate)
	}
	if descends, err := isAncestor(ctx, m.git, repo, recorded.InputCommit, candidate); err != nil {
		return "", err
	} else if !descends {
		return "", fmt.Errorf("%w: candidate %s, input %s", ErrCandidateNotDescendant, candidate, recorded.InputCommit)
	}
	return candidate, nil
}
