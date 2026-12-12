package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"time"

	"github.com/google/uuid"

	"granja/internal/implementation"
)

// Attempt workspace records (TASK-008 proposal §7, §8, §9; slice 008d). Each
// command writes outside commit, like RenewClaim and RecordShutdown: no run
// version, no transition, no snapshot field (TASK-008 D8 amends TASK-007 D9 for
// workspace facts). No command takes a state or an identity: the reference and
// the task are derived, and each state has its own command. Migration 014's
// triggers repeat the identity, order and removal rules for direct SQL.

var (
	ErrInvalidWorkspace            = errors.New("invalid workspace record")
	ErrWorkspaceNotFound           = errors.New("attempt has no workspace record")
	ErrWorkspaceConflict           = errors.New("attempt's workspace is recorded with other values")
	ErrWorkspaceRunNotImplementing = errors.New("run is not running in phase implementing")
	ErrWorkspacePrerequisites      = errors.New("workspace prerequisites are not the task's direct dependencies with their accepted heads, in plan order")
	ErrWorkspaceNotReady           = errors.New("workspace is not ready")
	ErrWorkspaceRemoved            = errors.New("workspace was removed")
	ErrWorkspaceAgentNotEnded      = errors.New("the attempt's agent is not confirmed ended")
	ErrWorkspaceCandidate          = errors.New("candidate is not the attempt's recorded candidate commit")
	ErrWorkspaceNotRemovable       = errors.New("workspace is not removable: an agent may have run in it and is not confirmed ended with its result imported")
)

// WorkspaceState is where an attempt workspace is in its lifecycle.
type WorkspaceState string

const (
	WorkspaceStatePreparing WorkspaceState = "preparing" // intent recorded; the directory may not exist yet
	WorkspaceStateReady     WorkspaceState = "ready"     // built and verified; the agent's from now on
	WorkspaceStateRemoved   WorkspaceState = "removed"   // the directory is gone; the row stays
)

// WorkspacePrerequisite is one direct dependency of the attempt's task with the
// accepted head its input commit integrates.
type WorkspacePrerequisite struct {
	TaskID    string `json:"task_id"`
	AttemptID string `json:"attempt_id"`
	Head      string `json:"head"`
}

// Workspace is an attempt workspace record. CandidateCommit and ImportedAt are
// zero until the import; RemovedAt until the removal.
type Workspace struct {
	RunID, AttemptID, TaskID string
	Ref                      string // ws/v1/<run_id>/<attempt_id>
	State                    WorkspaceState
	Prerequisites            []WorkspacePrerequisite
	InputCommit              string
	CandidateCommit          string
	ImportedAt               time.Time
	PreparedVersion          int64 // the run version when the intent was recorded; not bumped by it
	PreparedAt               time.Time
	RemovedAt                time.Time
}

// AcceptedHead is a done task with its accepted attempt's candidate commit.
type AcceptedHead struct {
	TaskID    string
	Position  int64
	DependsOn []string
	AttemptID string
	Head      string
}

func workspaceRef(runID, attemptID string) string { return "ws/v1/" + runID + "/" + attemptID }

// canonicalUUID: run and attempt IDs name directories and refs (proposal §2), so
// only lowercase canonical UUIDs are accepted.
func canonicalUUID(id string) bool {
	parsed, err := uuid.Parse(id)
	return err == nil && parsed.String() == id
}

// BeginWorkspace records the intent to prepare the attempt's workspace, before
// anything exists on disk (proposal §7 step 4). In one writer transaction it
// requires the run running in implementing, the attempt to be the run's active
// implementer attempt, every direct dependency of its task done with an accepted
// attempt, and prerequisites to be exactly those dependencies' accepted heads in
// plan order; then it records the row preparing with the derived reference and
// the normalized input commit. The same values again return the stored record
// (whatever its state); other values are ErrWorkspaceConflict.
func (r *RunControlRepository) BeginWorkspace(ctx context.Context, runID, attemptID string, prerequisites []WorkspacePrerequisite,
	inputCommit string) (*Workspace, error) {
	if !canonicalUUID(runID) || !canonicalUUID(attemptID) {
		return nil, fmt.Errorf("%w: run and attempt IDs must be lowercase canonical UUIDs", ErrInvalidWorkspace)
	}
	input, ok := implementation.NormalizeObjectID(inputCommit)
	if !ok {
		return nil, fmt.Errorf("%w: the input commit is not a full Git object ID", ErrInvalidWorkspace)
	}
	passed := make([]WorkspacePrerequisite, len(prerequisites))
	for i, prerequisite := range prerequisites {
		head, ok := implementation.NormalizeObjectID(prerequisite.Head)
		if !ok || prerequisite.TaskID == "" || prerequisite.AttemptID == "" {
			return nil, fmt.Errorf("%w: prerequisite %d needs a task, an attempt and a full Git object ID", ErrInvalidWorkspace, i)
		}
		passed[i] = WorkspacePrerequisite{TaskID: prerequisite.TaskID, AttemptID: prerequisite.AttemptID, Head: head}
	}
	var recorded *Workspace
	err := r.writeOutsideCommit(ctx, "workspace intent", func(tx *sql.Tx) error {
		control, attempt, err := activeImplementerAttempt(ctx, tx, runID, attemptID)
		if err != nil {
			return err
		}
		task, err := loadTask(ctx, tx, runID, attempt.taskID)
		if err != nil {
			return err
		}
		if err := requirePrerequisites(ctx, tx, runID, task.dependsOn, passed); err != nil {
			return err
		}
		existing, err := loadWorkspace(ctx, tx, runID, attemptID)
		if err != nil && !errors.Is(err, ErrWorkspaceNotFound) {
			return err
		}
		if existing != nil {
			if existing.InputCommit != input || !reflect.DeepEqual(existing.Prerequisites, passed) {
				return ErrWorkspaceConflict
			}
			recorded = existing
			return nil
		}
		encoded, err := json.Marshal(passed)
		if err != nil {
			return fmt.Errorf("encode workspace prerequisites: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO implementation_workspaces (run_id, attempt_id, task_id, workspace_ref, state,
			prerequisites, input_commit, prepared_version, prepared_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			runID, attemptID, attempt.taskID, workspaceRef(runID, attemptID), WorkspaceStatePreparing, string(encoded), input,
			control.Version, formatTime(r.now())); err != nil {
			return fmt.Errorf("record workspace intent: %w", err)
		}
		recorded, err = loadWorkspace(ctx, tx, runID, attemptID)
		return err
	})
	if err != nil {
		return nil, err
	}
	return recorded, nil
}

// MarkWorkspaceReady records that the attempt's workspace is built and verified
// (proposal §7 step 8): a preparing row of an active attempt of a running,
// implementing run becomes ready; a ready row is returned as it is.
func (r *RunControlRepository) MarkWorkspaceReady(ctx context.Context, runID, attemptID string) (*Workspace, error) {
	return r.workspaceWrite(ctx, "workspace readiness", runID, attemptID, func(tx *sql.Tx, workspace *Workspace) (bool, error) {
		switch workspace.State {
		case WorkspaceStateReady:
			return false, nil
		case WorkspaceStateRemoved:
			return false, ErrWorkspaceRemoved
		}
		if _, _, err := activeImplementerAttempt(ctx, tx, runID, attemptID); err != nil {
			return false, err
		}
		_, err := tx.ExecContext(ctx, `UPDATE implementation_workspaces SET state = ? WHERE run_id = ? AND attempt_id = ?`,
			WorkspaceStateReady, runID, attemptID)
		return true, err
	})
}

// RecordWorkspaceImport records that the attempt's reported candidate is in the
// run repository (proposal §7 Import): only the attempt's own recorded candidate
// (C5), only on a ready row and only once its agent is confirmed ended. It is
// accepted on a terminal run, so a stopped run's work stays reviewable. The same
// candidate again returns the record; another is ErrWorkspaceConflict.
func (r *RunControlRepository) RecordWorkspaceImport(ctx context.Context, runID, attemptID, candidateCommit string) (*Workspace, error) {
	candidate, ok := implementation.NormalizeObjectID(candidateCommit)
	if !ok {
		return nil, ErrInvalidCandidateCommit
	}
	return r.workspaceWrite(ctx, "workspace import", runID, attemptID, func(tx *sql.Tx, workspace *Workspace) (bool, error) {
		if workspace.CandidateCommit != "" {
			if workspace.CandidateCommit != candidate {
				return false, ErrWorkspaceConflict
			}
			return false, nil
		}
		switch workspace.State {
		case WorkspaceStatePreparing:
			return false, ErrWorkspaceNotReady
		case WorkspaceStateRemoved:
			return false, ErrWorkspaceRemoved
		}
		attempt, err := loadAttempt(ctx, tx, runID, attemptID)
		if err != nil {
			return false, err
		}
		if attempt.candidateCommit != candidate {
			return false, ErrWorkspaceCandidate
		}
		start, err := attemptStartTrace(ctx, tx, runID, attemptID)
		if err != nil {
			return false, err
		}
		if start == nil || !AgentConfirmedEnded(*start) {
			return false, ErrWorkspaceAgentNotEnded
		}
		_, err = tx.ExecContext(ctx, `UPDATE implementation_workspaces SET candidate_commit = ?, imported_at = ?
			WHERE run_id = ? AND attempt_id = ?`, candidate, formatTime(r.now()), runID, attemptID)
		return true, err
	})
}

// RecordWorkspaceRemoval records that the attempt's workspace directory is gone
// (proposal §8). It is refused (ErrWorkspaceNotRemovable) unless no agent ever
// ran in it or its agent is confirmed ended and its result imported
// (workspaceRemovable); a removed row is returned as it is.
func (r *RunControlRepository) RecordWorkspaceRemoval(ctx context.Context, runID, attemptID string) (*Workspace, error) {
	return r.workspaceWrite(ctx, "workspace removal", runID, attemptID, func(tx *sql.Tx, workspace *Workspace) (bool, error) {
		if workspace.State == WorkspaceStateRemoved {
			return false, nil
		}
		control, _, err := loadRunControl(ctx, tx, runID)
		if err != nil {
			return false, err
		}
		attempt, err := loadAttempt(ctx, tx, runID, attemptID)
		if err != nil {
			return false, err
		}
		start, err := attemptStartTrace(ctx, tx, runID, attemptID)
		if err != nil {
			return false, err
		}
		if !workspaceRemovable(start, attempt.state, !runActive(control.Position.State), workspace.CandidateCommit != "") {
			return false, ErrWorkspaceNotRemovable
		}
		_, err = tx.ExecContext(ctx, `UPDATE implementation_workspaces SET state = ?, removed_at = ? WHERE run_id = ? AND attempt_id = ?`,
			WorkspaceStateRemoved, formatTime(r.now()), runID, attemptID)
		return true, err
	})
}

// Workspace reads the attempt's workspace record (ErrWorkspaceNotFound when
// there is none). It commits nothing.
func (r *RunControlRepository) Workspace(ctx context.Context, runID, attemptID string) (*Workspace, error) {
	return loadWorkspace(ctx, r.db, runID, attemptID)
}

// AcceptedHeads reads the run's done tasks in plan order, each with its accepted
// attempt's candidate commit, its plan position and its dependencies. A done
// task without exactly one accepted attempt is an error, never skipped, so no
// caller integrates without it. It commits nothing.
func (r *RunControlRepository) AcceptedHeads(ctx context.Context, runID string) ([]AcceptedHead, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin accepted heads read: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, _, err := loadRunControl(ctx, tx, runID); err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT task_id FROM implementation_tasks WHERE run_id = ? AND state = ? ORDER BY position`,
		runID, implementation.TaskStateDone)
	if err != nil {
		return nil, fmt.Errorf("read done tasks: %w", err)
	}
	var done []string
	for rows.Next() {
		var taskID string
		if err := rows.Scan(&taskID); err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("read done tasks: %w", err)
		}
		done = append(done, taskID)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return nil, fmt.Errorf("read done tasks: %w", err)
	}
	heads := []AcceptedHead{}
	for _, taskID := range done {
		head, err := acceptedHead(ctx, tx, runID, taskID)
		if err != nil {
			return nil, err
		}
		heads = append(heads, head)
	}
	return heads, nil
}

// AgentConfirmedEnded is the one predicate for "the invocation's agent is
// confirmed ended" (TASK-007 D14): its abort succeeded (also on a stopped run,
// whose start may stay frozen dispatched), or it has no abort and its start
// failed (never started) or its claim ended process_ended (a drained relay). An
// abort intended, dispatched, failed or unknown, or an unknown start without a
// succeeded abort, never qualifies. Migration 014's removal trigger repeats it.
func AgentConfirmedEnded(trace StartTrace) bool {
	if trace.AbortOperationID != "" {
		return trace.AbortState == implementation.EffectStateSucceeded
	}
	return trace.State == implementation.EffectStateFailed ||
		(trace.Claim.State == implementation.ClaimStateEnded && trace.Claim.EndCause == implementation.ClaimEndProcessEnded)
}

// agentNeverRan is removal case (1) of proposal §8: no agent ran in the
// workspace and none can. With no start effect (start is nil), none can come
// once the attempt is not active or the run is terminal (Claim requires both);
// a cancelled start was never sent; a failed start was refused by the connector,
// but an abort is decided first: only no abort or a succeeded one qualifies.
func agentNeverRan(start *StartTrace, attempt implementation.AttemptState, runTerminal bool) bool {
	if start == nil {
		return attempt != implementation.AttemptStateActive || runTerminal
	}
	switch start.State {
	case implementation.EffectStateCancelled:
		return true
	case implementation.EffectStateFailed:
		return start.AbortOperationID == "" || start.AbortState == implementation.EffectStateSucceeded
	}
	return false
}

// workspaceRemovable is proposal §8's removal rule: no agent ever ran, or the
// agent is confirmed ended and its result imported.
func workspaceRemovable(start *StartTrace, attempt implementation.AttemptState, runTerminal, imported bool) bool {
	return agentNeverRan(start, attempt, runTerminal) || (imported && start != nil && AgentConfirmedEnded(*start))
}

// workspaceWrite runs one workspace state command outside commit on the
// attempt's existing record: write reports whether it changed the row (false
// returns the record as it is). The record is read again after a change.
func (r *RunControlRepository) workspaceWrite(ctx context.Context, what, runID, attemptID string,
	write func(tx *sql.Tx, workspace *Workspace) (bool, error)) (*Workspace, error) {
	var result *Workspace
	err := r.writeOutsideCommit(ctx, what, func(tx *sql.Tx) error {
		workspace, err := loadWorkspace(ctx, tx, runID, attemptID)
		if err != nil {
			return err
		}
		changed, err := write(tx, workspace)
		if err != nil {
			return err
		}
		if !changed {
			result = workspace
			return nil
		}
		result, err = loadWorkspace(ctx, tx, runID, attemptID)
		return err
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

// activeImplementerAttempt is the guard of BeginWorkspace and
// MarkWorkspaceReady: the run is running in implementing and the attempt is its
// active implementer attempt.
func activeImplementerAttempt(ctx context.Context, tx *sql.Tx, runID, attemptID string) (*RunControl, runAttempt, error) {
	control, _, err := loadRunControl(ctx, tx, runID)
	if err != nil {
		return nil, runAttempt{}, err
	}
	if control.Position != (implementation.RunPosition{State: implementation.RunStateRunning, Phase: implementation.RunPhaseImplementing}) {
		return nil, runAttempt{}, fmt.Errorf("%w: it is %s/%s", ErrWorkspaceRunNotImplementing, control.Position.State, control.Position.Phase)
	}
	attempt, err := loadImplementerAttempt(ctx, tx, runID, attemptID)
	if err != nil {
		return nil, runAttempt{}, err
	}
	if attempt.state != implementation.AttemptStateActive {
		return nil, runAttempt{}, fmt.Errorf("%w: %s is %s", ErrAttemptNotActive, attempt.id, attempt.state)
	}
	return control, attempt, nil
}

// requirePrerequisites is the database half of prerequisite order: every direct
// dependency is done with an accepted attempt (ErrTaskDependencyNotDone,
// whatever the caller passed), and passed is exactly their accepted heads in
// plan position order (ErrWorkspacePrerequisites).
func requirePrerequisites(ctx context.Context, tx *sql.Tx, runID string, dependsOn []string, passed []WorkspacePrerequisite) error {
	heads := make([]AcceptedHead, 0, len(dependsOn))
	for _, dependency := range dependsOn {
		task, err := loadTask(ctx, tx, runID, dependency)
		if err != nil {
			return err
		}
		if task.state != implementation.TaskStateDone {
			return fmt.Errorf("%w: %s is %s", ErrTaskDependencyNotDone, dependency, task.state)
		}
		head, err := acceptedHead(ctx, tx, runID, dependency)
		if err != nil {
			return err
		}
		heads = append(heads, head)
	}
	sort.Slice(heads, func(i, j int) bool { return heads[i].Position < heads[j].Position })
	want := make([]WorkspacePrerequisite, len(heads))
	for i, head := range heads {
		want[i] = WorkspacePrerequisite{TaskID: head.TaskID, AttemptID: head.AttemptID, Head: head.Head}
	}
	if !reflect.DeepEqual(passed, want) {
		return ErrWorkspacePrerequisites
	}
	return nil
}

// acceptedHead reads a done task's one accepted implementer attempt
// (ErrTaskDependencyNotDone when it has none or several).
func acceptedHead(ctx context.Context, tx *sql.Tx, runID, taskID string) (AcceptedHead, error) {
	head := AcceptedHead{TaskID: taskID}
	var dependsOn []byte
	if err := tx.QueryRowContext(ctx, `SELECT position, depends_on FROM implementation_tasks WHERE run_id = ? AND task_id = ?`,
		runID, taskID).Scan(&head.Position, &dependsOn); err != nil {
		return head, fmt.Errorf("read task: %w", err)
	}
	if err := json.Unmarshal(dependsOn, &head.DependsOn); err != nil {
		return head, fmt.Errorf("decode task: %w", err)
	}
	rows, err := tx.QueryContext(ctx, `SELECT id, coalesce(candidate_commit, '') FROM implementation_attempts
		WHERE run_id = ? AND task_id = ? AND role = ? AND state = ?`, runID, taskID, implementerRole, implementation.AttemptStateAccepted)
	if err != nil {
		return head, fmt.Errorf("read accepted attempt: %w", err)
	}
	accepted := 0
	for rows.Next() {
		if err := rows.Scan(&head.AttemptID, &head.Head); err != nil {
			_ = rows.Close()
			return head, fmt.Errorf("read accepted attempt: %w", err)
		}
		accepted++
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return head, fmt.Errorf("read accepted attempt: %w", err)
	}
	if accepted != 1 || head.Head == "" {
		return head, fmt.Errorf("%w: done task %s has %d accepted attempts with a candidate commit, not one", ErrTaskDependencyNotDone, taskID, accepted)
	}
	return head, nil
}

// attemptStartTrace is the trace of the attempt's start effect (its invocation
// ID is the attempt ID), or nil when it has none.
func attemptStartTrace(ctx context.Context, tx *sql.Tx, runID, attemptID string) (*StartTrace, error) {
	var operationID string
	err := tx.QueryRowContext(ctx, `SELECT operation_id FROM implementation_effects WHERE run_id = ? AND invocation_id = ? AND kind = ?`,
		runID, attemptID, implementation.EffectKindStart).Scan(&operationID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read attempt start: %w", err)
	}
	return traceStart(ctx, tx, operationID)
}

const workspaceColumns = `run_id, attempt_id, task_id, workspace_ref, state, prerequisites, input_commit,
	coalesce(candidate_commit, ''), imported_at, prepared_version, prepared_at, removed_at`

func loadWorkspace(ctx context.Context, q rowQuerier, runID, attemptID string) (*Workspace, error) {
	var workspace Workspace
	var prerequisites []byte
	var importedAt, removedAt sql.NullString
	var preparedAt string
	err := q.QueryRowContext(ctx, `SELECT `+workspaceColumns+` FROM implementation_workspaces WHERE run_id = ? AND attempt_id = ?`,
		runID, attemptID).Scan(&workspace.RunID, &workspace.AttemptID, &workspace.TaskID, &workspace.Ref, &workspace.State,
		&prerequisites, &workspace.InputCommit, &workspace.CandidateCommit, &importedAt, &workspace.PreparedVersion, &preparedAt, &removedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrWorkspaceNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("read workspace: %w", err)
	}
	if err := json.Unmarshal(prerequisites, &workspace.Prerequisites); err != nil {
		return nil, fmt.Errorf("decode workspace prerequisites: %w", err)
	}
	if workspace.PreparedAt, err = parseTime(preparedAt); err != nil {
		return nil, err
	}
	for _, stored := range []struct {
		value sql.NullString
		into  *time.Time
	}{{importedAt, &workspace.ImportedAt}, {removedAt, &workspace.RemovedAt}} {
		if !stored.value.Valid {
			continue
		}
		if *stored.into, err = parseTime(stored.value.String); err != nil {
			return nil, err
		}
	}
	return &workspace, nil
}
