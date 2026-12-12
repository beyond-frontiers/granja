// Package workspace gives each implementation run its own Git home (TASK-008
// proposal §2, D1–D3): a bare run repository under a Granja-owned root, fed by a
// local-path fetch from an operator's source repository that Granja only reads.
// Every Git call goes through the isolated runner Git; paths derive only from
// run IDs, never from user text.
//
// Layout: <root>/git-home (Git's empty scratch home),
// <root>/runs/<run_id>/repo.git, built in a repo.git.partial-* sibling and
// renamed into place when complete, and one attempt workspace per implementer
// attempt, <root>/runs/<run_id>/attempts/<attempt_id>, built in an
// <attempt_id>.partial-* sibling (attempt.go).
package workspace

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
)

// ErrInvalidRunID: a run ID that is not a canonical lowercase UUID, so it could
// escape or alias a directory.
var ErrInvalidRunID = errors.New("workspace: run ID is not a canonical lowercase UUID")

// ErrInvalidAttemptID: an attempt ID that is not a canonical lowercase UUID.
var ErrInvalidAttemptID = errors.New("workspace: attempt ID is not a canonical lowercase UUID")

var runIDPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// Options configure a Manager.
type Options struct {
	Root    string // absolute, existing, real directory that only Granja writes
	Sources SourceResolver
	// Records are the run records the attempt lifecycle reads and writes;
	// entry points that need them fail without them.
	Records Records
	GitPath string // the git binary; "" means "git" on PATH; resolved once by New
}

// Manager owns the run repositories under one root. Entry points that create a
// run repository or write a ref hold that run's in-process lock for the whole
// call (proposal §7 Locking) and never call another locked entry point.
type Manager struct {
	root         string
	sources      SourceResolver
	records      Records
	git          *Git
	locks        runLocks
	importLimits importLimits
}

// New checks the root, creates Git's scratch home under it and runs the Git
// version gate (newGit).
func New(opts Options) (*Manager, error) {
	if opts.Sources == nil {
		return nil, errors.New("workspace: no source resolver")
	}
	if err := requireRealDir(opts.Root); err != nil {
		return nil, fmt.Errorf("workspace: root: %w", err)
	}
	// GIT_CEILING_DIRECTORIES and GIT_ALTERNATE_OBJECT_DIRECTORIES are path lists:
	// a separator in the root would split every path under it.
	if strings.ContainsRune(opts.Root, os.PathListSeparator) {
		return nil, fmt.Errorf("workspace: root %q holds the path-list separator %q", opts.Root, os.PathListSeparator)
	}
	home := filepath.Join(opts.Root, "git-home")
	if err := os.Mkdir(home, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		return nil, fmt.Errorf("workspace: create git home: %w", err)
	}
	git, err := newGit(opts.GitPath, home)
	if err != nil {
		return nil, err
	}
	return &Manager{root: opts.Root, sources: opts.Sources, records: opts.Records, git: git,
		locks: runLocks{held: map[string]chan struct{}{}}, importLimits: defaultImportLimits}, nil
}

// GitVersion is the `git --version` line of the binary in use.
func (m *Manager) GitVersion() string { return m.git.Version() }

func (m *Manager) runDir(runID string) string { return filepath.Join(m.root, "runs", runID) }

func validateRunID(runID string) error {
	if !runIDPattern.MatchString(runID) {
		return fmt.Errorf("%w: %q", ErrInvalidRunID, runID)
	}
	return nil
}

// validateAttempt checks both IDs, which name the attempt's directory and refs,
// and that the Manager has its records.
func (m *Manager) validateAttempt(runID, attemptID string) error {
	if err := validateRunID(runID); err != nil {
		return err
	}
	if !runIDPattern.MatchString(attemptID) {
		return fmt.Errorf("%w: %q", ErrInvalidAttemptID, attemptID)
	}
	return m.requireRecords()
}

func (m *Manager) requireRecords() error {
	if m.records == nil {
		return errors.New("workspace: the manager has no run records")
	}
	return nil
}

// requireRealDir accepts an absolute, clean path to a directory that is not a symlink.
func requireRealDir(path string) error {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return fmt.Errorf("%q is not a clean absolute path", path)
	}
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("%s is not a directory", path)
	}
	return nil
}

// runLocks holds one lock per run ID for the life of the process.
type runLocks struct {
	mu   sync.Mutex
	held map[string]chan struct{}
}

// lock takes runID's lock, waiting no longer than ctx allows, and returns its release.
func (l *runLocks) lock(ctx context.Context, runID string) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	l.mu.Lock()
	slot, ok := l.held[runID]
	if !ok {
		slot = make(chan struct{}, 1)
		l.held[runID] = slot
	}
	l.mu.Unlock()
	select {
	case slot <- struct{}{}:
		return func() { <-slot }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
