package workspace

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"granja/internal/implementation"
)

const baseRef = "refs/granja/base"

var (
	// ErrBaseMoved: the source branch tip is not the recorded base, or the branch
	// is gone. Callers stop the run block/base_moved.
	ErrBaseMoved = errors.New("workspace: base branch moved")
	// ErrRunRepositoryInvalid: the run's directory or repository path exists but
	// is not a real run repository holding refs/granja/base. It is left untouched.
	ErrRunRepositoryInvalid = errors.New("workspace: not a run repository with a base")
)

// PrepareRun creates the run repository <root>/runs/<run_id>/repo.git and
// returns its base: the tip of refs/heads/<baseBranch> (the registered default
// when empty) in the project's source, fetched into refs/granja/base and read
// from the run repository. The source is only read. If the run repository
// already exists its base is returned unchanged, never refetched or replaced;
// the caller compares it with any base it recorded. A partial build left by a
// crash is discarded and rebuilt.
func (m *Manager) PrepareRun(ctx context.Context, runID, projectID, baseBranch string) (string, error) {
	if err := validateRunID(runID); err != nil {
		return "", err
	}
	unlock, err := m.locks.lock(ctx, runID)
	if err != nil {
		return "", err
	}
	defer unlock()

	source, branch, err := m.resolveSource(ctx, projectID, baseBranch)
	if err != nil {
		return "", err
	}
	runDir := m.runDir(runID)
	for _, dir := range []string{filepath.Dir(runDir), runDir} {
		if err := ensureRealDir(dir, ErrRunRepositoryInvalid); err != nil {
			return "", err
		}
	}
	repo := filepath.Join(runDir, "repo.git")
	if exists, err := pathExists(repo); err != nil {
		return "", err
	} else if exists {
		return m.existingBase(ctx, repo)
	}
	if err := removePartials(runDir, "repo.git.partial-"); err != nil {
		return "", err
	}
	return m.buildRunRepository(ctx, runDir, repo, source.Path, branch)
}

func (m *Manager) buildRunRepository(ctx context.Context, runDir, repo, sourcePath, branch string) (base string, err error) {
	partial, err := os.MkdirTemp(runDir, "repo.git.partial-")
	if err != nil {
		return "", fmt.Errorf("workspace: create run repository: %w", err)
	}
	defer func() {
		if err != nil {
			os.RemoveAll(partial)
		}
	}()
	if _, err := m.git.run(ctx, m.git.home, "init", "--bare", "--template=", "--quiet", "--", partial); err != nil {
		return "", fmt.Errorf("workspace: init run repository: %w", err)
	}
	if _, err := m.git.run(ctx, m.git.home, "--git-dir="+partial, "fetch", "--no-tags", "--no-write-fetch-head", "--quiet",
		"--", sourcePath, "+refs/heads/"+branch+":"+baseRef); err != nil {
		return "", fmt.Errorf("workspace: fetch refs/heads/%s: %w", branch, err)
	}
	base, err = m.readBase(ctx, partial)
	if err != nil {
		return "", err
	}
	// A rename onto an empty directory would replace it: the final path must still be absent.
	if exists, err := pathExists(repo); err != nil {
		return "", err
	} else if exists {
		return "", fmt.Errorf("%w: %s appeared during the build", ErrRunRepositoryInvalid, repo)
	}
	if err := os.Rename(partial, repo); err != nil {
		return "", fmt.Errorf("workspace: move run repository into place: %w", err)
	}
	return base, nil
}

func (m *Manager) existingBase(ctx context.Context, repo string) (string, error) {
	info, err := os.Lstat(repo)
	if err != nil {
		return "", err
	}
	if !info.IsDir() {
		return "", fmt.Errorf("%w: %s is not a directory", ErrRunRepositoryInvalid, repo)
	}
	return m.readBase(ctx, repo)
}

func (m *Manager) readBase(ctx context.Context, repo string) (string, error) {
	out, err := m.git.run(ctx, m.git.home, "--git-dir="+repo, "rev-parse", "--verify", "-q", "--end-of-options", baseRef+"^{commit}")
	if exitCode(err) == 1 {
		return "", fmt.Errorf("%w: %s has no %s", ErrRunRepositoryInvalid, repo, baseRef)
	}
	if err != nil {
		return "", fmt.Errorf("workspace: read %s: %w", baseRef, err)
	}
	return strings.TrimSpace(string(out)), nil
}

// CheckBase re-reads the source branch tip (read-only, no lock) and returns
// ErrBaseMoved when it differs from recordedBase or the branch is gone. A Git
// failure is a plain error. An empty baseBranch is resolved to the registered
// default on every call. runID is only validated: the check reads the source,
// never the run repository.
func (m *Manager) CheckBase(ctx context.Context, runID, projectID, baseBranch, recordedBase string) error {
	if err := validateRunID(runID); err != nil {
		return err
	}
	recorded, ok := implementation.NormalizeObjectID(recordedBase)
	if !ok {
		return fmt.Errorf("workspace: %q is not a full object ID", recordedBase)
	}
	source, branch, err := m.resolveSource(ctx, projectID, baseBranch)
	if err != nil {
		return err
	}
	out, err := m.git.run(ctx, source.Path, "rev-parse", "--verify", "-q", "--end-of-options", "refs/heads/"+branch+"^{commit}")
	if exitCode(err) == 1 {
		return fmt.Errorf("%w: refs/heads/%s no longer exists in the source (recorded base %s)", ErrBaseMoved, branch, recorded)
	}
	if err != nil {
		return fmt.Errorf("workspace: read the source's refs/heads/%s: %w", branch, err)
	}
	if tip := strings.TrimSpace(string(out)); tip != recorded {
		return fmt.Errorf("%w: refs/heads/%s is %s, recorded base %s", ErrBaseMoved, branch, tip, recorded)
	}
	return nil
}

// ensureRealDir creates dir, or accepts it if it is already a real directory;
// anything else there is notDirectory (ErrRunRepositoryInvalid for the run's
// directories, ErrWorkspaceUnverified for its attempts directory).
func ensureRealDir(dir string, notDirectory error) error {
	err := os.Mkdir(dir, 0o700)
	if err == nil {
		return nil
	}
	if !errors.Is(err, fs.ErrExist) {
		return fmt.Errorf("workspace: create %s: %w", dir, err)
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("%w: %s is not a directory", notDirectory, dir)
	}
	return nil
}

func pathExists(path string) (bool, error) {
	_, err := os.Lstat(path)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	return false, err
}

// removePartials removes dir's entries named prefix* (partial builds Granja named).
func removePartials(dir, prefix string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), prefix) {
			if err := os.RemoveAll(filepath.Join(dir, entry.Name())); err != nil {
				return fmt.Errorf("workspace: remove partial %s: %w", entry.Name(), err)
			}
		}
	}
	return nil
}
