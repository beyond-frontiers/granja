package workspace

import (
	"context"
	"errors"
	"fmt"
	"os"

	"granja/internal/implementation"
	"granja/internal/repository"
)

// RemoveWorkspace deletes the attempt's workspace directory and records the
// row removed (proposal §8, D9), holding the run's lock. It is allowed only
// when no agent ever ran in it or its agent is confirmed ended and its result
// imported; otherwise it is repository.ErrWorkspaceNotRemovable and nothing is
// deleted. A ready row's directory must be a real directory under a
// symlink-free parent chain (ErrWorkspaceUnverified otherwise); a preparing
// row's partial siblings are removed and its final path is removed only when it
// verifies as the checkout Granja built. Nothing at the final path records the
// removal (a crash between the delete and the record). A removed row is
// returned as it is. Nothing calls it automatically.
func (m *Manager) RemoveWorkspace(ctx context.Context, runID, attemptID string) (*repository.Workspace, error) {
	if err := m.validateAttempt(runID, attemptID); err != nil {
		return nil, err
	}
	unlock, err := m.locks.lock(ctx, runID)
	if err != nil {
		return nil, err
	}
	defer unlock()

	recorded, err := m.records.Workspace(ctx, runID, attemptID)
	if err != nil {
		return nil, err
	}
	if recorded.State == repository.WorkspaceStateRemoved {
		return recorded, nil
	}
	if removable, err := m.removable(ctx, recorded); err != nil {
		return nil, err
	} else if !removable {
		return nil, fmt.Errorf("%w: attempt %s", repository.ErrWorkspaceNotRemovable, attemptID)
	}
	if err := m.deleteWorkspace(ctx, recorded); err != nil {
		return nil, err
	}
	return m.records.RecordWorkspaceRemoval(ctx, runID, attemptID)
}

// removable is §8's rule: no agent ever ran in the workspace, or its agent is
// confirmed ended and its result imported.
//
// The run and the attempt are read strictly before the start trace. With no
// start effect, "no agent ever ran" rests on no claim being possible any more:
// the run is terminal or the attempt is not its task's active attempt (Claim
// requires a running run and an active attempt). Those facts are permanent once
// true, while "no start yet" is not: read after the trace, a claim that started
// an agent and a failed attempt in between would make an attempt that ran look
// like it never ran.
func (m *Manager) removable(ctx context.Context, recorded *repository.Workspace) (bool, error) {
	control, err := m.records.Load(ctx, recorded.RunID)
	if err != nil {
		return false, err
	}
	active, err := m.attemptActive(ctx, recorded.RunID, recorded.AttemptID)
	if err != nil {
		return false, err
	}
	noClaimCanCome := !runActive(control.Position.State) || !active
	facts, err := m.records.WorkspaceFacts(ctx, recorded.RunID, recorded.AttemptID)
	if err != nil {
		return false, err
	}
	imported := recorded.CandidateCommit != ""
	return noAgentEverRan(facts.Start, noClaimCanCome) ||
		(imported && facts.Start != nil && repository.AgentConfirmedEnded(*facts.Start)), nil
}

// noAgentEverRan is removal case (1) of §8, the same rule as the repository's
// and migration 014's: with no start effect, none can come once no claim can
// come; a cancelled start was never sent; a failed start was refused by the
// connector, but an abort is decided first: only no abort or a succeeded one
// qualifies.
func noAgentEverRan(start *repository.StartTrace, noClaimCanCome bool) bool {
	if start == nil {
		return noClaimCanCome
	}
	switch start.State {
	case implementation.EffectStateCancelled:
		return true
	case implementation.EffectStateFailed:
		return start.AbortOperationID == "" || start.AbortState == implementation.EffectStateSucceeded
	}
	return false
}

func runActive(state implementation.RunState) bool {
	return state == implementation.RunStateQueued || state == implementation.RunStateRunning
}

// deleteWorkspace removes what the row's state allows: for a ready row the
// final directory after Lstat checks; for a preparing row the partial siblings
// and a final directory that verifies. A final path that is absent is done.
func (m *Manager) deleteWorkspace(ctx context.Context, recorded *repository.Workspace) error {
	runID, attemptID := recorded.RunID, recorded.AttemptID
	parents, err := m.realAttemptParents(runID)
	if err != nil || !parents {
		return err
	}
	if recorded.State == repository.WorkspaceStatePreparing {
		if err := removeAttemptPartials(m.attemptsDir(runID), attemptID); err != nil {
			return err
		}
	}
	final := m.attemptDir(runID, attemptID)
	info, err := os.Lstat(final)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("workspace: %w", err)
	}
	if !info.IsDir() {
		return fmt.Errorf("%w: %s is not a real directory", ErrWorkspaceUnverified, final)
	}
	if recorded.State == repository.WorkspaceStatePreparing {
		if err := m.verifyCheckout(ctx, runID, final, recorded.InputCommit); err != nil {
			return err
		}
	}
	if err := os.RemoveAll(final); err != nil {
		return fmt.Errorf("workspace: remove %s: %w", final, err)
	}
	return nil
}
