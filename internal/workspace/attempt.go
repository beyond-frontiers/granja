package workspace

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"granja/internal/authority"
	"granja/internal/implementation"
	"granja/internal/repository"
)

// workspaceBranch is the one branch of an attempt workspace: the input commit
// checked out, for the agent to commit on.
const workspaceBranch = "work"

var (
	// ErrWorkspacePathExists: something (a file, a symlink, an empty or a
	// non-empty directory) is at the attempt's final path. It is left untouched.
	ErrWorkspacePathExists = errors.New("workspace: the attempt's directory path already exists")
	// ErrWorkspaceUnverified: a path Granja is asked to vouch for is not the
	// workspace it built: not a real directory under a symlink-free parent
	// chain, or a checkout whose HEAD tree is not the input's, with a remote or
	// an alternate. It is left untouched.
	ErrWorkspaceUnverified = errors.New("workspace: not a verified attempt workspace")
	// ErrRefConflict: a create-only ref already holds another value; nothing moved.
	ErrRefConflict = errors.New("workspace: a create-only ref holds another value")
	// ErrNoWorkspace: the invocation is not one of the run's implementer
	// attempts, so 008 manages no workspace for it (planning, evaluation).
	ErrNoWorkspace = errors.New("workspace: the invocation has no attempt workspace")
	// ErrInvalidWorkspaceRef: the reference is not "ws/v1/<run UUID>/<attempt UUID>".
	ErrInvalidWorkspaceRef = errors.New("workspace: invalid workspace reference")
	// ErrWorkspaceNotReady is the repository's error: the row is absent,
	// preparing or removed.
	ErrWorkspaceNotReady = repository.ErrWorkspaceNotReady
	// ErrWorkspaceRemoved is the repository's error: the row is removed.
	ErrWorkspaceRemoved = repository.ErrWorkspaceRemoved
)

func (m *Manager) attemptsDir(runID string) string { return filepath.Join(m.runDir(runID), "attempts") }

// attemptDir is <root>/runs/<run_id>/attempts/<attempt_id>: run and attempt
// UUIDs only, never a task ID or title.
func (m *Manager) attemptDir(runID, attemptID string) string {
	return filepath.Join(m.attemptsDir(runID), attemptID)
}

func (m *Manager) runRepository(runID string) string {
	return filepath.Join(m.runDir(runID), "repo.git")
}

func inputRef(attemptID string) string { return "refs/granja/inputs/" + attemptID }

func workspaceRef(runID, attemptID string) string { return "ws/v1/" + runID + "/" + attemptID }

// PrepareAttempt builds the implementer attempt's workspace (proposal §7 Create)
// and returns its ready record, holding the run's lock for the whole call. A
// ready row is returned as it is; a removed row is ErrWorkspaceRemoved; a
// preparing row is recovered. Otherwise: CheckBase; nothing may be at the final
// path (ErrWorkspacePathExists); the input commit is the integration of the
// direct dependencies' accepted heads in plan order (a conflict is a
// *TaskConflictError, before anything is recorded); the intent is recorded
// (BeginWorkspace) before the input ref and the checkout are created; the
// checkout is built in a partial sibling, verified and renamed into place; the
// row is marked ready.
func (m *Manager) PrepareAttempt(ctx context.Context, runID, attemptID, projectID, baseBranch string) (*repository.Workspace, error) {
	if err := m.validateAttempt(runID, attemptID); err != nil {
		return nil, err
	}
	unlock, err := m.locks.lock(ctx, runID)
	if err != nil {
		return nil, err
	}
	defer unlock()

	existing, err := m.records.Workspace(ctx, runID, attemptID)
	switch {
	case errors.Is(err, repository.ErrWorkspaceNotFound):
		return m.prepareNew(ctx, runID, attemptID, projectID, baseBranch)
	case err != nil:
		return nil, err
	}
	switch existing.State {
	case repository.WorkspaceStateReady:
		return existing, nil
	case repository.WorkspaceStateRemoved:
		return nil, fmt.Errorf("%w: attempt %s", ErrWorkspaceRemoved, attemptID)
	}
	return m.recoverPreparing(ctx, existing, projectID, baseBranch)
}

// prepareNew is steps 1–8 for an attempt without a row.
func (m *Manager) prepareNew(ctx context.Context, runID, attemptID, projectID, baseBranch string) (*repository.Workspace, error) {
	control, err := m.records.Load(ctx, runID)
	if err != nil {
		return nil, err
	}
	if err := m.CheckBase(ctx, runID, projectID, baseBranch, control.BaseCommit); err != nil {
		return nil, err
	}
	final := m.attemptDir(runID, attemptID)
	if exists, err := m.attemptPathExists(runID, attemptID); err != nil {
		return nil, err
	} else if exists {
		return nil, fmt.Errorf("%w: %s", ErrWorkspacePathExists, final)
	}
	prerequisites, input, err := m.attemptInput(ctx, runID, attemptID, control.BaseCommit)
	if err != nil {
		return nil, err
	}
	recorded, err := m.records.BeginWorkspace(ctx, runID, attemptID, prerequisites, input)
	if err != nil {
		return nil, err
	}
	return m.buildAndMarkReady(ctx, recorded)
}

// attemptInput is step 3: the attempt's direct dependencies with their accepted
// heads in plan order, and the integration of those heads on the base (Q4: the
// same input for every attempt of a task). It writes only objects.
func (m *Manager) attemptInput(ctx context.Context, runID, attemptID, base string) ([]repository.WorkspacePrerequisite, string, error) {
	facts, err := m.records.WorkspaceFacts(ctx, runID, attemptID)
	if err != nil {
		return nil, "", err
	}
	accepted, err := m.records.AcceptedHeads(ctx, runID)
	if err != nil {
		return nil, "", err
	}
	direct := make(map[string]bool, len(facts.DependsOn))
	for _, dependency := range facts.DependsOn {
		direct[dependency] = true
	}
	var heads []IntegratedHead
	for _, head := range accepted {
		if direct[head.TaskID] {
			heads = append(heads, IntegratedHead{TaskID: head.TaskID, AttemptID: head.AttemptID, Head: head.Head})
			delete(direct, head.TaskID)
		}
	}
	if len(direct) != 0 {
		return nil, "", fmt.Errorf("%w: task %q has dependencies without an accepted head", repository.ErrTaskDependencyNotDone, facts.TaskID)
	}
	repo, err := m.requireRunRepository(runID)
	if err != nil {
		return nil, "", err
	}
	integrated, err := integrateHeads(ctx, m.git, repo, base, heads, facts.TaskID)
	if err != nil {
		return nil, "", err
	}
	prerequisites := make([]repository.WorkspacePrerequisite, len(heads))
	for i, head := range heads {
		prerequisites[i] = repository.WorkspacePrerequisite{TaskID: head.TaskID, AttemptID: head.AttemptID, Head: head.Head}
	}
	return prerequisites, integrated.Head, nil
}

// recoverPreparing is the preparing branch of step 0. It re-reads step 4's
// guard and runs CheckBase before anything is built; it never deletes a final
// directory: a verified one is marked ready, anything else there is an error
// and left untouched, and nothing there means the crash came before the
// rename, so this attempt's partial siblings are removed and the build
// continues at step 5 from the recorded input.
func (m *Manager) recoverPreparing(ctx context.Context, recorded *repository.Workspace, projectID, baseBranch string) (*repository.Workspace, error) {
	runID, attemptID := recorded.RunID, recorded.AttemptID
	control, err := m.records.Load(ctx, runID)
	if err != nil {
		return nil, err
	}
	if control.Position != (implementation.RunPosition{State: implementation.RunStateRunning, Phase: implementation.RunPhaseImplementing}) {
		return nil, fmt.Errorf("%w: it is %s/%s", repository.ErrWorkspaceRunNotImplementing, control.Position.State, control.Position.Phase)
	}
	if active, err := m.attemptActive(ctx, runID, attemptID); err != nil {
		return nil, err
	} else if !active {
		return nil, fmt.Errorf("%w: %s", repository.ErrAttemptNotActive, attemptID)
	}
	if err := m.CheckBase(ctx, runID, projectID, baseBranch, control.BaseCommit); err != nil {
		return nil, err
	}
	final := m.attemptDir(runID, attemptID)
	exists, err := m.attemptPathExists(runID, attemptID)
	if err != nil {
		return nil, err
	}
	if exists {
		if err := m.verifyCheckout(ctx, runID, final, recorded.InputCommit); err != nil {
			return nil, err
		}
		return m.records.MarkWorkspaceReady(ctx, runID, attemptID)
	}
	if err := removeAttemptPartials(m.attemptsDir(runID), attemptID); err != nil {
		return nil, err
	}
	return m.buildAndMarkReady(ctx, recorded)
}

// attemptActive reports whether the attempt is its task's one active attempt:
// ResolveAttemptTarget names that attempt as CurrentAttemptID, and nothing
// returns to active once it left it.
func (m *Manager) attemptActive(ctx context.Context, runID, attemptID string) (bool, error) {
	target, err := m.records.ResolveAttemptTarget(ctx, attemptID)
	if errors.Is(err, authority.ErrResourceNotFound) {
		return false, fmt.Errorf("%w: %s", repository.ErrAttemptNotFound, attemptID)
	}
	if err != nil {
		return false, err
	}
	if target.RunID != runID {
		return false, fmt.Errorf("%w: %s", repository.ErrAttemptNotFound, attemptID)
	}
	return target.CurrentAttemptID == attemptID, nil
}

// buildAndMarkReady is steps 5–8: the create-only input ref, the checkout in a
// partial sibling, its verification, a last Lstat of the final path (a rename
// onto an empty directory would replace it), the rename and the ready mark.
func (m *Manager) buildAndMarkReady(ctx context.Context, recorded *repository.Workspace) (*repository.Workspace, error) {
	runID, attemptID := recorded.RunID, recorded.AttemptID
	repo, err := m.requireRunRepository(runID)
	if err != nil {
		return nil, err
	}
	if err := m.createRef(ctx, repo, inputRef(attemptID), recorded.InputCommit); err != nil {
		return nil, err
	}
	if err := ensureRealDir(m.attemptsDir(runID), ErrWorkspaceUnverified); err != nil {
		return nil, err
	}
	if err := m.buildCheckout(ctx, runID, attemptID, repo, recorded.InputCommit); err != nil {
		return nil, err
	}
	return m.records.MarkWorkspaceReady(ctx, runID, attemptID)
}

// buildCheckout builds the workspace in <attempt_id>.partial-<nonce>: git init
// without templates, a local fetch of the one input ref with no remote
// configured, a checkout; then it verifies the partial and renames it to the
// final path, which must still be absent. A failure removes the partial only.
func (m *Manager) buildCheckout(ctx context.Context, runID, attemptID, repo, input string) (err error) {
	partial, err := os.MkdirTemp(m.attemptsDir(runID), attemptID+".partial-")
	if err != nil {
		return fmt.Errorf("workspace: create the attempt's partial directory: %w", err)
	}
	defer func() {
		if err != nil {
			os.RemoveAll(partial)
		}
	}()
	if _, err := m.git.run(ctx, m.git.home, "init", "--quiet", "--template=", "--initial-branch="+workspaceBranch, "--", partial); err != nil {
		return fmt.Errorf("workspace: init the attempt workspace: %w", err)
	}
	if _, err := m.git.run(ctx, partial, "fetch", "--quiet", "--no-tags", "--no-write-fetch-head", "--update-head-ok",
		"--", repo, "+"+inputRef(attemptID)+":refs/heads/"+workspaceBranch); err != nil {
		return fmt.Errorf("workspace: fetch the attempt's input: %w", err)
	}
	if _, err := m.git.run(ctx, partial, "reset", "--quiet", "--hard"); err != nil {
		return fmt.Errorf("workspace: check out the attempt's input: %w", err)
	}
	if err := m.verifyCheckout(ctx, runID, partial, input); err != nil {
		return err
	}
	final := m.attemptDir(runID, attemptID)
	if exists, err := pathExists(final); err != nil {
		return err
	} else if exists {
		return fmt.Errorf("%w: %s appeared during the build", ErrWorkspacePathExists, final)
	}
	if err := os.Rename(partial, final); err != nil {
		return fmt.Errorf("workspace: move the attempt workspace into place: %w", err)
	}
	return nil
}

// verifyCheckout is step 6's check of a checkout Granja built and no agent
// has had (the row is not ready): a real directory with a real .git, no
// alternates, no remote, and HEAD's tree equal to the input commit's tree.
func (m *Manager) verifyCheckout(ctx context.Context, runID, dir, input string) error {
	for _, path := range []string{dir, filepath.Join(dir, ".git")} {
		if info, err := os.Lstat(path); err != nil || !info.IsDir() {
			return fmt.Errorf("%w: %s is not a real directory", ErrWorkspaceUnverified, path)
		}
	}
	if exists, err := pathExists(filepath.Join(dir, ".git", "objects", "info", "alternates")); err != nil {
		return err
	} else if exists {
		return fmt.Errorf("%w: %s has an alternates file", ErrWorkspaceUnverified, dir)
	}
	head, err := m.git.run(ctx, dir, "rev-parse", "--verify", "-q", "HEAD^{tree}")
	if err != nil {
		return fmt.Errorf("%w: %s has no HEAD tree: %v", ErrWorkspaceUnverified, dir, err)
	}
	want, err := m.git.run(ctx, m.git.home, "--git-dir="+m.runRepository(runID), "rev-parse", "--verify", "-q", "--end-of-options", input+"^{tree}")
	if err != nil {
		return fmt.Errorf("workspace: read the tree of input %s: %w", input, err)
	}
	if strings.TrimSpace(string(head)) != strings.TrimSpace(string(want)) {
		return fmt.Errorf("%w: %s HEAD tree is not the tree of input %s", ErrWorkspaceUnverified, dir, input)
	}
	remotes, err := m.git.run(ctx, dir, "remote")
	if err != nil {
		return fmt.Errorf("%w: %s: %v", ErrWorkspaceUnverified, dir, err)
	}
	if len(strings.TrimSpace(string(remotes))) != 0 {
		return fmt.Errorf("%w: %s has a remote", ErrWorkspaceUnverified, dir)
	}
	return nil
}

// attemptPathExists Lstats the attempt's final path after checking that its
// parents under the root (runs, the run's directory, attempts) are real
// directories (attempts may be absent): anything at the final path counts.
func (m *Manager) attemptPathExists(runID, attemptID string) (bool, error) {
	parents, err := m.realAttemptParents(runID)
	if err != nil || !parents {
		return false, err
	}
	return pathExists(m.attemptDir(runID, attemptID))
}

// realAttemptParents checks <root>/runs, <root>/runs/<run_id> and its attempts
// directory with Lstat: false when attempts is absent; ErrWorkspaceUnverified
// when any is not a real directory.
func (m *Manager) realAttemptParents(runID string) (bool, error) {
	for _, dir := range []string{filepath.Dir(m.runDir(runID)), m.runDir(runID), m.attemptsDir(runID)} {
		info, err := os.Lstat(dir)
		if errors.Is(err, fs.ErrNotExist) && dir == m.attemptsDir(runID) {
			return false, nil
		}
		if err != nil {
			return false, fmt.Errorf("workspace: %w", err)
		}
		if !info.IsDir() {
			return false, fmt.Errorf("%w: %s is not a real directory", ErrWorkspaceUnverified, dir)
		}
	}
	return true, nil
}

// requireRunRepository is the run repository's path when it is a real directory.
func (m *Manager) requireRunRepository(runID string) (string, error) {
	repo := m.runRepository(runID)
	info, err := os.Lstat(repo)
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrRunRepositoryInvalid, err)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("%w: %s is not a directory", ErrRunRepositoryInvalid, repo)
	}
	return repo, nil
}

// removeAttemptPartials removes the attempt's <attempt_id>.partial-* siblings,
// names Granja chose; an absent attempts directory holds none.
func removeAttemptPartials(attempts, attemptID string) error {
	if _, err := os.Lstat(attempts); errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return removePartials(attempts, attemptID+".partial-")
}

// createRef writes a create-only ref in the run repository: an absent ref is
// created only if still absent; the same value again is accepted; another
// value is ErrRefConflict and nothing moves (proposal §2). A failed create
// that leaves the ref absent (a stale lock file, any Git failure) is Git's
// error.
func (m *Manager) createRef(ctx context.Context, repo, ref, value string) error {
	current, err := m.readRef(ctx, repo, ref)
	if err != nil {
		return err
	}
	if current == "" {
		_, createErr := m.git.run(ctx, m.git.home, "--git-dir="+repo, "update-ref", "--no-deref", "--", ref, value, zeroObjectID)
		if createErr == nil {
			return nil
		}
		if current, err = m.readRef(ctx, repo, ref); err != nil {
			return err
		}
		if current == "" {
			return fmt.Errorf("workspace: create %s: %w", ref, createErr)
		}
	}
	if current != value {
		return fmt.Errorf("%w: %s is %s, not %s", ErrRefConflict, ref, current, value)
	}
	return nil
}

const zeroObjectID = "0000000000000000000000000000000000000000"

// readRef is ref's stored object ID in repo (not peeled), or "" when absent.
func (m *Manager) readRef(ctx context.Context, repo, ref string) (string, error) {
	out, err := m.git.run(ctx, m.git.home, "--git-dir="+repo, "rev-parse", "--verify", "-q", "--end-of-options", ref)
	if exitCode(err) == 1 {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("workspace: read %s: %w", ref, err)
	}
	return strings.TrimSpace(string(out)), nil
}

// WorkspaceRef is LaunchSource's half (proposal §7): the reference of the
// invocation's workspace when its row is ready; ErrWorkspaceNotReady while it
// is absent, preparing or removed; ErrNoWorkspace for an invocation that is
// not one of the run's implementer attempts. A read: no lock, nothing created.
func (m *Manager) WorkspaceRef(ctx context.Context, runID, invocationID string) (string, error) {
	if err := validateRunID(runID); err != nil {
		return "", err
	}
	if err := m.requireRecords(); err != nil {
		return "", err
	}
	recorded, err := m.records.Workspace(ctx, runID, invocationID)
	if err == nil {
		if recorded.State != repository.WorkspaceStateReady {
			return "", fmt.Errorf("%w: it is %s", ErrWorkspaceNotReady, recorded.State)
		}
		return recorded.Ref, nil
	}
	if !errors.Is(err, repository.ErrWorkspaceNotFound) {
		return "", err
	}
	_, err = m.records.WorkspaceFacts(ctx, runID, invocationID)
	switch {
	case errors.Is(err, repository.ErrAttemptNotFound), errors.Is(err, repository.ErrAttemptRole):
		return "", fmt.Errorf("%w: %s", ErrNoWorkspace, invocationID)
	case err != nil:
		return "", err
	}
	return "", fmt.Errorf("%w: attempt %s has no workspace yet", ErrWorkspaceNotReady, invocationID)
}

// Resolve maps a workspace reference "ws/v1/<run_id>/<attempt_id>" (two
// canonical UUIDs, nothing else) to the host directory a local connector
// mounts, only while the row is ready and the directory is a real directory
// under a symlink-free parent chain. A read: no lock, nothing created.
func (m *Manager) Resolve(ctx context.Context, ref string) (string, error) {
	parts := strings.Split(ref, "/")
	if len(parts) != 4 || parts[0] != "ws" || parts[1] != "v1" || !runIDPattern.MatchString(parts[2]) || !runIDPattern.MatchString(parts[3]) {
		return "", fmt.Errorf("%w: %q", ErrInvalidWorkspaceRef, ref)
	}
	runID, attemptID := parts[2], parts[3]
	if err := m.requireRecords(); err != nil {
		return "", err
	}
	recorded, err := m.records.Workspace(ctx, runID, attemptID)
	if errors.Is(err, repository.ErrWorkspaceNotFound) {
		return "", fmt.Errorf("%w: %s has no workspace", ErrWorkspaceNotReady, ref)
	}
	if err != nil {
		return "", err
	}
	if recorded.State != repository.WorkspaceStateReady {
		return "", fmt.Errorf("%w: %s is %s", ErrWorkspaceNotReady, ref, recorded.State)
	}
	dir := m.attemptDir(runID, attemptID)
	if parents, err := m.realAttemptParents(runID); err != nil {
		return "", err
	} else if !parents {
		return "", fmt.Errorf("%w: %s is missing", ErrWorkspaceUnverified, dir)
	}
	if info, err := os.Lstat(dir); err != nil || !info.IsDir() {
		return "", fmt.Errorf("%w: %s is not a real directory", ErrWorkspaceUnverified, dir)
	}
	return dir, nil
}
