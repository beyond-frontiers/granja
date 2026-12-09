package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"

	"granja/internal/implementation"
)

var (
	ErrDocumentInputUnsupported = errors.New("planning from document input is not supported until TASK-010")
	ErrPlanDigestMismatch       = errors.New("plan evidence artifact_sha256 is not the plan's digest")
	ErrInvalidGeneratedPlan     = errors.New("generated plan is invalid")
	ErrEvidenceNotUsable        = errors.New("evidence is not usable by this command")
	ErrTaskNotFound             = errors.New("task is not a task of this run")
	ErrTaskDependencyNotDone    = errors.New("task depends on a task that is not done")
	ErrAttemptNotFound          = errors.New("attempt is not an attempt of this run")
	ErrAttemptNotOfTask         = errors.New("attempt is not an attempt of the named task")
	ErrAttemptRole              = errors.New("attempt is not an implementer attempt")
	ErrInvalidCandidateCommit   = errors.New("candidate commit is not a full Git object ID")
	ErrInvalidAttemptEndCause   = errors.New("attempt end cause is not timeout, process_exit, invalid_output or lost_authority")
)

// AttemptEndCause is why an active attempt failed (C6).
type AttemptEndCause string

const (
	AttemptCauseTimeout       AttemptEndCause = "timeout"
	AttemptCauseProcessExit   AttemptEndCause = "process_exit"
	AttemptCauseInvalidOutput AttemptEndCause = "invalid_output"
	AttemptCauseLostAuthority AttemptEndCause = "lost_authority"
)

// RunAttempt names an implementer attempt a command created.
type RunAttempt struct {
	ID      string
	TaskID  string
	Ordinal int64 // 1 for a task's first attempt.
}

const (
	implementerRole = "implementer" // TASK-005 creates implementer attempts only.
	// The fixed message of the run stop at the attempt limit (C6, C8).
	attemptAllowanceExhausted = "task attempt allowance exhausted"
)

// AcceptPlanning accepts the run's specification and plan and creates its tasks,
// all pending (C3). Both evidence rows must be this run's effective passing rows on
// the run base. A supplied plan is read from the stored request, and the plan
// evidence must carry its digest; only when the request has no plan is the plan
// read from the plan evidence's detail, whose digest must then be its artifact.
// Binding items come from the stored brief, never from the caller.
func (r *RunControlRepository) AcceptPlanning(ctx context.Context, runID string, expectedVersion int64, specificationEvidenceID, planEvidenceID string) (*RunControl, error) {
	return r.commit(ctx, runID, expectedVersion, controlCommand{
		name:        "AcceptPlanning",
		event:       implementation.RunEventPlanningAccepted,
		evidenceIDs: []string{specificationEvidenceID, planEvidenceID},
		apply: func(ctx context.Context, tx *sql.Tx, current RunControl, next *RunControl) error {
			stored, request, err := storedRequest(ctx, tx, runID)
			if err != nil {
				return err
			}
			if request.Input.Kind != "brief" {
				return ErrDocumentInputUnsupported
			}
			specification, err := usableEvidence(ctx, tx, runID, specificationEvidenceID,
				implementation.EvidencePurposeSpecification, implementation.EvidenceProducerPlanner, implementation.EvidenceResultPass)
			if err != nil {
				return err
			}
			if err := boundToBase(specification, current.BaseCommit); err != nil {
				return err
			}
			planEvidence, err := usableEvidence(ctx, tx, runID, planEvidenceID,
				implementation.EvidencePurposePlan, implementation.EvidenceProducerPlanner, implementation.EvidenceResultPass)
			if err != nil {
				return err
			}
			if err := boundToBase(planEvidence, current.BaseCommit); err != nil {
				return err
			}
			plan, origin, err := acceptedPlan(stored, *request, planEvidence)
			if err != nil {
				return err
			}
			if err := insertBindingItems(ctx, tx, runID, request.Input.Brief); err != nil {
				return err
			}
			if err := insertTasks(ctx, tx, runID, plan.Units); err != nil {
				return err
			}
			next.SpecStatus, next.PlanOrigin = implementation.SpecStatusReady, origin
			return nil
		},
	})
}

// acceptedPlan returns the plan C3 accepts and its origin. A supplied plan wins:
// a plan evidence detail is read only when the stored request has no plan.
func acceptedPlan(stored []byte, request implementation.Request, evidence *RecordedEvidence) (*implementation.Plan, implementation.PlanOrigin, error) {
	if request.Plan != nil {
		var members map[string]json.RawMessage
		if err := json.Unmarshal(stored, &members); err != nil {
			return nil, "", fmt.Errorf("read retained plan: %w", err)
		}
		digest, err := implementation.PlanDigest(members["plan"])
		if err != nil {
			return nil, "", fmt.Errorf("digest retained plan: %w", err)
		}
		if digest != evidence.ArtifactSHA256 {
			return nil, "", ErrPlanDigestMismatch
		}
		return request.Plan, implementation.PlanOriginSupplied, nil
	}
	plan, err := implementation.DecodeGeneratedPlan(request, evidence.Detail)
	if err != nil {
		return nil, "", fmt.Errorf("%w: %w", ErrInvalidGeneratedPlan, err)
	}
	digest, err := implementation.PlanDigest(evidence.Detail)
	if err != nil {
		return nil, "", fmt.Errorf("%w: %w", ErrInvalidGeneratedPlan, err)
	}
	if digest != evidence.ArtifactSHA256 {
		return nil, "", ErrPlanDigestMismatch
	}
	return plan, implementation.PlanOriginGenerated, nil
}

func insertBindingItems(ctx context.Context, tx *sql.Tx, runID string, brief *implementation.Brief) error {
	for _, group := range []struct {
		targetType implementation.ItemTargetType
		items      []implementation.Binding
	}{
		{implementation.ItemTargetScope, brief.Scope},
		{implementation.ItemTargetDecision, brief.Decisions},
		{implementation.ItemTargetConstraint, brief.Constraints},
	} {
		for _, item := range group.items {
			if _, err := tx.ExecContext(ctx, `INSERT INTO implementation_binding_items (run_id, target_type, target_id)
				VALUES (?, ?, ?)`, runID, group.targetType, item.ID); err != nil {
				return fmt.Errorf("record binding item: %w", err)
			}
		}
	}
	return nil
}

func insertTasks(ctx context.Context, tx *sql.Tx, runID string, units []implementation.Unit) error {
	for position, unit := range units {
		dependsOn, err := json.Marshal(append([]string{}, unit.DependsOn...))
		if err != nil {
			return err
		}
		checkIDs, err := json.Marshal(append([]string{}, unit.CheckIDs...))
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO implementation_tasks (run_id, task_id, title, position, depends_on, check_ids, state)
			VALUES (?, ?, ?, ?, ?, ?, ?)`, runID, unit.ID, unit.Title, position, string(dependsOn), string(checkIDs),
			implementation.TaskStatePending); err != nil {
			return fmt.Errorf("record task: %w", err)
		}
	}
	return nil
}

// taskCommand is the keep-position command shape of C4–C9: legal only while the
// run is running/implementing; the transition record is labelled with the task event.
func taskCommand(name string, event implementation.TaskEvent, outcome *commandOutcome, evidenceIDs []string,
	apply func(ctx context.Context, tx *sql.Tx, current RunControl, next *RunControl) error) controlCommand {
	return controlCommand{name: name, event: implementation.RunEvent(event), keepsPosition: true,
		phase: implementation.RunPhaseImplementing, outcome: outcome, evidenceIDs: evidenceIDs, apply: apply}
}

// BeginTask starts a pending task whose prerequisites are all done and creates its
// first implementer attempt, which becomes its current attempt (C4).
func (r *RunControlRepository) BeginTask(ctx context.Context, runID string, expectedVersion int64, taskID string) (*RunControl, *RunAttempt, error) {
	attempt := &RunAttempt{ID: uuid.NewString(), TaskID: taskID, Ordinal: 1}
	control, err := r.commit(ctx, runID, expectedVersion, taskCommand("BeginTask", implementation.TaskEventBeginImplementation,
		&commandOutcome{taskID: taskID, attemptID: attempt.ID}, nil,
		func(ctx context.Context, tx *sql.Tx, _ RunControl, next *RunControl) error {
			task, err := loadTask(ctx, tx, runID, taskID)
			if err != nil {
				return err
			}
			limit, err := maxTaskAttempts(ctx, tx, runID)
			if err != nil {
				return err
			}
			state, err := implementation.NextTaskState(task.state, implementation.TaskEventBeginImplementation, attempt.Ordinal-1, limit)
			if err != nil {
				return err
			}
			for _, dependency := range task.dependsOn {
				prerequisite, err := loadTask(ctx, tx, runID, dependency)
				if err != nil {
					return err
				}
				if prerequisite.state != implementation.TaskStateDone {
					return fmt.Errorf("%w: %s is %s", ErrTaskDependencyNotDone, dependency, prerequisite.state)
				}
			}
			if err := writeTaskState(ctx, tx, runID, taskID, state); err != nil {
				return err
			}
			return insertAttempt(ctx, tx, runID, *attempt, next.Version)
		}))
	if err != nil {
		return nil, nil, err
	}
	return control, attempt, nil
}

// ReportAttempt records the candidate commit an implementer attempt reports and
// moves its task to testing (C5). attemptID comes from the authenticated worker
// scope; inside the transaction the attempt must belong to this run and still be
// active, which only the task's current attempt is.
func (r *RunControlRepository) ReportAttempt(ctx context.Context, runID string, expectedVersion int64, attemptID, candidateCommit string) (*RunControl, error) {
	return r.commit(ctx, runID, expectedVersion, reportAttemptCommand(runID, attemptID, candidateCommit))
}

// reportAttemptCommand is C5's command, shared by ReportAttempt and DeliverEvent.
func reportAttemptCommand(runID, attemptID, candidateCommit string) controlCommand {
	outcome := &commandOutcome{attemptID: attemptID}
	return taskCommand("ReportAttempt", implementation.TaskEventImplementationReported, outcome, nil,
		func(ctx context.Context, tx *sql.Tx, _ RunControl, _ *RunControl) error {
			attempt, err := loadImplementerAttempt(ctx, tx, runID, attemptID)
			if err != nil {
				return err
			}
			commit, ok := implementation.NormalizeObjectID(candidateCommit)
			if !ok {
				return ErrInvalidCandidateCommit
			}
			attemptState, err := implementation.NextAttemptState(attempt.state, implementation.AttemptEventReport)
			if err != nil {
				return err
			}
			task, limit, err := attemptTask(ctx, tx, runID, attempt)
			if err != nil {
				return err
			}
			taskState, err := implementation.NextTaskState(task.state, implementation.TaskEventImplementationReported, attempt.ordinal, limit)
			if err != nil {
				return err
			}
			outcome.taskID = attempt.taskID
			if _, err := tx.ExecContext(ctx, `UPDATE implementation_attempts SET state = ?, candidate_commit = ? WHERE id = ?`,
				attemptState, commit, attempt.id); err != nil {
				return fmt.Errorf("record attempt report: %w", err)
			}
			return writeTaskState(ctx, tx, runID, attempt.taskID, taskState)
		})
}

// FailAttempt records that an active attempt failed (C6). Below the task's attempt
// allowance a successor attempt becomes current; the failure of the last allowed
// attempt blocks the task and stops the run budget_exhausted/budget_limit in the
// same commit. The successor is nil at the limit.
func (r *RunControlRepository) FailAttempt(ctx context.Context, runID string, expectedVersion int64, attemptID string, cause AttemptEndCause) (*RunControl, *RunAttempt, error) {
	command, failure := failAttemptCommand(runID, attemptID, cause)
	control, err := r.commit(ctx, runID, expectedVersion, command)
	if err != nil {
		return nil, nil, err
	}
	return control, failure.successor, nil
}

// attemptFailure is what a committed C6 created: the successor attempt, nil at
// the attempt limit.
type attemptFailure struct {
	successor *RunAttempt
}

// failAttemptCommand is C6's command, shared by FailAttempt and DeliverEvent.
func failAttemptCommand(runID, attemptID string, cause AttemptEndCause) (controlCommand, *attemptFailure) {
	failure := &attemptFailure{}
	outcome := &commandOutcome{attemptID: attemptID}
	return taskCommand("FailAttempt", implementation.TaskEventAttemptFailed, outcome, nil,
		func(ctx context.Context, tx *sql.Tx, current RunControl, next *RunControl) error {
			attempt, err := loadImplementerAttempt(ctx, tx, runID, attemptID)
			if err != nil {
				return err
			}
			switch cause {
			case AttemptCauseTimeout, AttemptCauseProcessExit, AttemptCauseInvalidOutput, AttemptCauseLostAuthority:
			default:
				return ErrInvalidAttemptEndCause
			}
			attemptState, err := implementation.NextAttemptState(attempt.state, implementation.AttemptEventFail)
			if err != nil {
				return err
			}
			task, limit, err := attemptTask(ctx, tx, runID, attempt)
			if err != nil {
				return err
			}
			taskState, err := implementation.NextTaskState(task.state, implementation.TaskEventAttemptFailed, attempt.ordinal, limit)
			if err != nil {
				return err
			}
			outcome.taskID = attempt.taskID
			if err := endAttempt(ctx, tx, attempt.id, attemptState, next.Version, string(cause)); err != nil {
				return err
			}
			failure.successor, err = continueAfterFailure(ctx, tx, current, next, outcome, attempt, taskState)
			return err
		}), failure
}

// AcceptTaskCheck accepts a passing task check of the task's reported candidate
// and moves the task to integrating (C7). The evidence must verify every check of
// the task's plan unit; a unit without checks still needs the passing row.
func (r *RunControlRepository) AcceptTaskCheck(ctx context.Context, runID string, expectedVersion int64, taskID, evidenceID string) (*RunControl, error) {
	outcome := &commandOutcome{taskID: taskID}
	return r.commit(ctx, runID, expectedVersion, taskCommand("AcceptTaskCheck", implementation.TaskEventCheckPassed, outcome, []string{evidenceID},
		func(ctx context.Context, tx *sql.Tx, current RunControl, _ *RunControl) error {
			task, attempt, limit, err := taskWithLatestAttempt(ctx, tx, runID, taskID)
			if err != nil {
				return err
			}
			outcome.attemptID = attempt.id
			taskState, err := implementation.NextTaskState(task.state, implementation.TaskEventCheckPassed, attempt.ordinal, limit)
			if err != nil {
				return err
			}
			evidence, err := usableEvidence(ctx, tx, runID, evidenceID,
				implementation.EvidencePurposeTaskCheck, implementation.EvidenceProducerTester, implementation.EvidenceResultPass)
			if err != nil {
				return err
			}
			if err := boundToAttempt(evidence, current.BaseCommit, attempt); err != nil {
				return err
			}
			if check, found := firstUnverifiedCheck(evidence, task.checkIDs); found {
				return evidenceNotUsable(evidence, "does not verify check %s", check)
			}
			return writeTaskState(ctx, tx, runID, taskID, taskState)
		}))
}

// RejectTaskCheck records a failing task check of the task's reported candidate
// (C8). The attempt is rejected; below the allowance a successor attempt becomes
// current, and at the limit the task is blocked and the run stops
// budget_exhausted/budget_limit in the same commit. The successor is nil at the limit.
func (r *RunControlRepository) RejectTaskCheck(ctx context.Context, runID string, expectedVersion int64, taskID, evidenceID string) (*RunControl, *RunAttempt, error) {
	var successor *RunAttempt
	outcome := &commandOutcome{taskID: taskID}
	control, err := r.commit(ctx, runID, expectedVersion, taskCommand("RejectTaskCheck", implementation.TaskEventCheckFailed, outcome, []string{evidenceID},
		func(ctx context.Context, tx *sql.Tx, current RunControl, next *RunControl) error {
			task, attempt, limit, err := taskWithLatestAttempt(ctx, tx, runID, taskID)
			if err != nil {
				return err
			}
			outcome.attemptID = attempt.id
			taskState, err := implementation.NextTaskState(task.state, implementation.TaskEventCheckFailed, attempt.ordinal, limit)
			if err != nil {
				return err
			}
			attemptState, err := implementation.NextAttemptState(attempt.state, implementation.AttemptEventReject)
			if err != nil {
				return err
			}
			evidence, err := usableEvidence(ctx, tx, runID, evidenceID,
				implementation.EvidencePurposeTaskCheck, implementation.EvidenceProducerTester, implementation.EvidenceResultFail)
			if err != nil {
				return err
			}
			if err := boundToAttempt(evidence, current.BaseCommit, attempt); err != nil {
				return err
			}
			if err := endAttempt(ctx, tx, attempt.id, attemptState, next.Version, ""); err != nil {
				return err
			}
			successor, err = continueAfterFailure(ctx, tx, current, next, outcome, attempt, taskState)
			return err
		}))
	if err != nil {
		return nil, nil, err
	}
	return control, successor, nil
}

// AcceptIntegration accepts the integration of the task's reported candidate: the
// task is done and its attempt accepted (C9).
func (r *RunControlRepository) AcceptIntegration(ctx context.Context, runID string, expectedVersion int64, taskID, evidenceID string) (*RunControl, error) {
	outcome := &commandOutcome{taskID: taskID}
	return r.commit(ctx, runID, expectedVersion, taskCommand("AcceptIntegration", implementation.TaskEventIntegrationAccepted, outcome, []string{evidenceID},
		func(ctx context.Context, tx *sql.Tx, current RunControl, next *RunControl) error {
			task, attempt, limit, err := taskWithLatestAttempt(ctx, tx, runID, taskID)
			if err != nil {
				return err
			}
			outcome.attemptID = attempt.id
			taskState, err := implementation.NextTaskState(task.state, implementation.TaskEventIntegrationAccepted, attempt.ordinal, limit)
			if err != nil {
				return err
			}
			attemptState, err := implementation.NextAttemptState(attempt.state, implementation.AttemptEventAccept)
			if err != nil {
				return err
			}
			evidence, err := usableEvidence(ctx, tx, runID, evidenceID,
				implementation.EvidencePurposeIntegration, implementation.EvidenceProducerIntegrator, implementation.EvidenceResultPass)
			if err != nil {
				return err
			}
			if err := boundToAttempt(evidence, current.BaseCommit, attempt); err != nil {
				return err
			}
			if err := endAttempt(ctx, tx, attempt.id, attemptState, next.Version, ""); err != nil {
				return err
			}
			return writeTaskState(ctx, tx, runID, taskID, taskState)
		}))
}

// continueAfterFailure follows a failed attempt or rejected task check whose task
// state NextTaskState decided: still implementing ⇒ the successor attempt; blocked
// (the last allowed attempt failed) ⇒ the run stops budget_limit, naming the task
// and the failed attempt, which keeps its outcome.
func continueAfterFailure(ctx context.Context, tx *sql.Tx, current RunControl, next *RunControl, outcome *commandOutcome,
	failed runAttempt, taskState implementation.TaskState) (*RunAttempt, error) {
	if err := writeTaskState(ctx, tx, current.RunID, failed.taskID, taskState); err != nil {
		return nil, err
	}
	if taskState == implementation.TaskStateBlocked {
		outcome.event = implementation.RunEventExhaustBudget
		return nil, applyRunStop(ctx, tx, current, next, RunStopRequest{
			Event: implementation.RunEventExhaustBudget, Code: implementation.StopBudgetLimit,
			Message: attemptAllowanceExhausted, TaskID: failed.taskID, AttemptID: failed.id,
		})
	}
	successor := RunAttempt{ID: uuid.NewString(), TaskID: failed.taskID, Ordinal: failed.ordinal + 1}
	if err := insertAttempt(ctx, tx, current.RunID, successor, next.Version); err != nil {
		return nil, err
	}
	return &successor, nil
}

// blockStoppedTask checks the task and attempt a stop names and blocks the task.
func blockStoppedTask(ctx context.Context, tx *sql.Tx, runID string, stop RunStopRequest) error {
	if stop.AttemptID != "" {
		attempt, err := loadAttempt(ctx, tx, runID, stop.AttemptID)
		if err != nil {
			return err
		}
		if stop.TaskID != "" && attempt.taskID != stop.TaskID {
			return ErrAttemptNotOfTask
		}
	}
	if stop.TaskID == "" {
		return nil
	}
	task, err := loadTask(ctx, tx, runID, stop.TaskID)
	if err != nil {
		return err
	}
	limit, err := maxTaskAttempts(ctx, tx, runID)
	if err != nil {
		return err
	}
	ordinal, err := latestOrdinal(ctx, tx, runID, stop.TaskID)
	if err != nil {
		return err
	}
	state, err := implementation.NextTaskState(task.state, implementation.TaskEventBlock, ordinal, limit)
	if err != nil {
		return err
	}
	return writeTaskState(ctx, tx, runID, stop.TaskID, state)
}

// revokeAttempts revokes every attempt of the run the attempt machine lets revoke
// (active and reported ones); attempts that already ended keep their outcome.
func revokeAttempts(ctx context.Context, tx *sql.Tx, runID string, version int64) error {
	rows, err := tx.QueryContext(ctx, `SELECT id, state FROM implementation_attempts WHERE run_id = ?`, runID)
	if err != nil {
		return fmt.Errorf("read run attempts: %w", err)
	}
	states := make(map[string]implementation.AttemptState)
	for rows.Next() {
		var id string
		var state implementation.AttemptState
		if err := rows.Scan(&id, &state); err != nil {
			_ = rows.Close()
			return fmt.Errorf("read run attempts: %w", err)
		}
		states[id] = state
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return fmt.Errorf("read run attempts: %w", err)
	}
	for id, state := range states {
		revoked, err := implementation.NextAttemptState(state, implementation.AttemptEventRevoke)
		if errors.Is(err, implementation.ErrTerminal) {
			continue
		}
		if err != nil {
			return err
		}
		if err := endAttempt(ctx, tx, id, revoked, version, ""); err != nil {
			return err
		}
	}
	return nil
}

type runTask struct {
	state     implementation.TaskState
	dependsOn []string
	checkIDs  []string
}

type runAttempt struct {
	id, taskID, role string
	ordinal          int64
	state            implementation.AttemptState
	candidateCommit  string
	startedVersion   int64
}

func loadTask(ctx context.Context, tx *sql.Tx, runID, taskID string) (runTask, error) {
	var task runTask
	var dependsOn, checkIDs []byte
	err := tx.QueryRowContext(ctx, `SELECT state, depends_on, check_ids FROM implementation_tasks WHERE run_id = ? AND task_id = ?`,
		runID, taskID).Scan(&task.state, &dependsOn, &checkIDs)
	if errors.Is(err, sql.ErrNoRows) {
		return task, ErrTaskNotFound
	}
	if err != nil {
		return task, fmt.Errorf("read task: %w", err)
	}
	if err := errors.Join(json.Unmarshal(dependsOn, &task.dependsOn), json.Unmarshal(checkIDs, &task.checkIDs)); err != nil {
		return task, fmt.Errorf("decode task: %w", err)
	}
	return task, nil
}

func writeTaskState(ctx context.Context, tx *sql.Tx, runID, taskID string, state implementation.TaskState) error {
	if _, err := tx.ExecContext(ctx, `UPDATE implementation_tasks SET state = ? WHERE run_id = ? AND task_id = ?`,
		state, runID, taskID); err != nil {
		return fmt.Errorf("record task state: %w", err)
	}
	return nil
}

const attemptColumns = `id, task_id, role, ordinal, state, coalesce(candidate_commit, ''), started_version`

func scanAttempt(row *sql.Row) (runAttempt, error) {
	var attempt runAttempt
	err := row.Scan(&attempt.id, &attempt.taskID, &attempt.role, &attempt.ordinal, &attempt.state,
		&attempt.candidateCommit, &attempt.startedVersion)
	return attempt, err
}

func loadAttempt(ctx context.Context, tx *sql.Tx, runID, attemptID string) (runAttempt, error) {
	attempt, err := scanAttempt(tx.QueryRowContext(ctx, `SELECT `+attemptColumns+`
		FROM implementation_attempts WHERE id = ? AND run_id = ?`, attemptID, runID))
	if errors.Is(err, sql.ErrNoRows) {
		return attempt, ErrAttemptNotFound
	}
	if err != nil {
		return attempt, fmt.Errorf("read attempt: %w", err)
	}
	return attempt, nil
}

// loadImplementerAttempt is the attempt a worker report or failure names, read in
// the transaction: it must be this run's implementer attempt.
func loadImplementerAttempt(ctx context.Context, tx *sql.Tx, runID, attemptID string) (runAttempt, error) {
	attempt, err := loadAttempt(ctx, tx, runID, attemptID)
	if err != nil {
		return attempt, err
	}
	if attempt.role != implementerRole {
		return attempt, ErrAttemptRole
	}
	return attempt, nil
}

// attemptTask returns the attempt's task and the run's attempt allowance.
func attemptTask(ctx context.Context, tx *sql.Tx, runID string, attempt runAttempt) (runTask, int64, error) {
	task, err := loadTask(ctx, tx, runID, attempt.taskID)
	if err != nil {
		return task, 0, err
	}
	limit, err := maxTaskAttempts(ctx, tx, runID)
	return task, limit, err
}

// taskWithLatestAttempt returns a task, its latest attempt (the zero attempt
// before the first) and the run's attempt allowance. Task-level evidence binds to
// that attempt's reported candidate commit.
func taskWithLatestAttempt(ctx context.Context, tx *sql.Tx, runID, taskID string) (runTask, runAttempt, int64, error) {
	task, err := loadTask(ctx, tx, runID, taskID)
	if err != nil {
		return task, runAttempt{}, 0, err
	}
	attempt, err := scanAttempt(tx.QueryRowContext(ctx, `SELECT `+attemptColumns+`
		FROM implementation_attempts WHERE run_id = ? AND task_id = ? ORDER BY ordinal DESC LIMIT 1`, runID, taskID))
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return task, attempt, 0, fmt.Errorf("read attempt: %w", err)
	}
	limit, err := maxTaskAttempts(ctx, tx, runID)
	return task, attempt, limit, err
}

func latestOrdinal(ctx context.Context, tx *sql.Tx, runID, taskID string) (int64, error) {
	var ordinal int64
	if err := tx.QueryRowContext(ctx, `SELECT coalesce(max(ordinal), 0) FROM implementation_attempts WHERE run_id = ? AND task_id = ?`,
		runID, taskID).Scan(&ordinal); err != nil {
		return 0, fmt.Errorf("read attempt ordinal: %w", err)
	}
	return ordinal, nil
}

func insertAttempt(ctx context.Context, tx *sql.Tx, runID string, attempt RunAttempt, version int64) error {
	if _, err := tx.ExecContext(ctx, `INSERT INTO implementation_attempts (id, run_id, task_id, role, ordinal, state, started_version)
		VALUES (?, ?, ?, ?, ?, ?, ?)`, attempt.ID, runID, attempt.TaskID, implementerRole, attempt.Ordinal,
		implementation.AttemptStateActive, version); err != nil {
		return fmt.Errorf("record attempt: %w", err)
	}
	return nil
}

// endAttempt records an attempt's terminal state and the version that ended it.
func endAttempt(ctx context.Context, tx *sql.Tx, attemptID string, state implementation.AttemptState, version int64, cause string) error {
	if _, err := tx.ExecContext(ctx, `UPDATE implementation_attempts SET state = ?, ended_version = ?, end_cause = ? WHERE id = ?`,
		state, version, nullableText(cause), attemptID); err != nil {
		return fmt.Errorf("record attempt end: %w", err)
	}
	return nil
}

// maxTaskAttempts reads the attempt allowance from the run's stored limits, the
// single source of the ceiling.
func maxTaskAttempts(ctx context.Context, tx *sql.Tx, runID string) (int64, error) {
	var stored []byte
	if err := tx.QueryRowContext(ctx, `SELECT limits FROM implementation_runs WHERE id = ?`, runID).Scan(&stored); err != nil {
		return 0, fmt.Errorf("read retained limits: %w", err)
	}
	var limits implementation.ResolvedLimits
	if err := json.Unmarshal(stored, &limits); err != nil {
		return 0, fmt.Errorf("decode retained limits: %w", err)
	}
	return limits.MaxTaskAttempts, nil
}

// storedRequest returns the run's retained request bytes and their decoding.
func storedRequest(ctx context.Context, tx *sql.Tx, runID string) ([]byte, *implementation.Request, error) {
	var stored []byte
	if err := tx.QueryRowContext(ctx, `SELECT request FROM implementation_runs WHERE id = ?`, runID).Scan(&stored); err != nil {
		return nil, nil, fmt.Errorf("read retained request: %w", err)
	}
	request, err := implementation.DecodeRequest(stored)
	if err != nil {
		return nil, nil, fmt.Errorf("decode retained request: %w", err)
	}
	return stored, request, nil
}

func evidenceNotUsable(evidence *RecordedEvidence, reason string, args ...any) error {
	return fmt.Errorf("%w: evidence %s %s", ErrEvidenceNotUsable, evidence.ID, fmt.Sprintf(reason, args...))
}

// usableEvidence returns the evidence row a command names when it is this run's
// row of the purpose, the effective row on its own key (no later row of the run
// supersedes it), from the purpose's producer, with the result the command needs.
// Whether its key is the one the command requires is the caller's binding check.
func usableEvidence(ctx context.Context, tx *sql.Tx, runID, evidenceID string, purpose implementation.EvidencePurpose,
	producer implementation.EvidenceProducer, result implementation.EvidenceResult) (*RecordedEvidence, error) {
	rows, err := runEvidence(ctx, tx, runID, purpose)
	if err != nil {
		return nil, err
	}
	named, err := loadRecordedEvidence(ctx, tx, runID, evidenceID)
	if err != nil {
		return nil, err
	}
	if named.Purpose != purpose {
		return nil, evidenceNotUsable(named, "has purpose %s, not %s", named.Purpose, purpose)
	}
	key := implementation.EvidenceKey{Purpose: purpose, TaskID: named.TaskID, BaseCommit: named.BaseCommit, CandidateHead: named.CandidateHead}
	if effective, found := implementation.EffectiveEvidence(rows, runID, key); !found || effective.RecordedVersion != named.RecordedVersion {
		return nil, evidenceNotUsable(named, "is superseded by a later row on its key, so it is not the effective evidence")
	}
	if named.ProducerRole != producer {
		return nil, evidenceNotUsable(named, "has producer %s, not %s", named.ProducerRole, producer)
	}
	if named.Result != result {
		return nil, evidenceNotUsable(named, "has result %s, not %s", named.Result, result)
	}
	return named, nil
}

// boundToBase is C3's binding check: run-level evidence on the run base.
func boundToBase(evidence *RecordedEvidence, base string) error {
	if !sameCommit(evidence.BaseCommit, base) {
		return evidenceNotUsable(evidence, "is not bound to the run base")
	}
	return nil
}

// boundToAttempt is the binding check of C7–C9: evidence of the task, on the run
// base and the candidate commit the task's current attempt reported (candidate
// binding), recorded after that attempt started (freshness), so evidence about an
// earlier attempt cannot be replayed against a later one on the same commit.
func boundToAttempt(evidence *RecordedEvidence, base string, attempt runAttempt) error {
	if evidence.TaskID != attempt.taskID || !sameCommit(evidence.BaseCommit, base) || !sameCommit(evidence.CandidateHead, attempt.candidateCommit) {
		return evidenceNotUsable(evidence, "is not bound to the task, the run base and the task's candidate commit")
	}
	if evidence.RecordedVersion <= attempt.startedVersion {
		return evidenceNotUsable(evidence, "was recorded before the task's current attempt started")
	}
	return nil
}

func sameCommit(a, b string) bool { return a != "" && strings.EqualFold(a, b) }

// firstUnverifiedCheck returns a check of the task's unit that the evidence does
// not list as verified (or lists with another outcome too).
func firstUnverifiedCheck(evidence *RecordedEvidence, checkIDs []string) (string, bool) {
	verified, contradicted := make(map[string]bool), make(map[string]bool)
	for _, item := range evidence.Items {
		if item.TargetType != implementation.ItemTargetCheck {
			continue
		}
		if item.Outcome == implementation.ItemOutcomeVerified {
			verified[item.TargetID] = true
		} else {
			contradicted[item.TargetID] = true
		}
	}
	for _, id := range checkIDs {
		if !verified[id] || contradicted[id] {
			return id, true
		}
	}
	return "", false
}

// runEvidence reads this run's rows of one purpose as facts for the
// effective-evidence rule.
func runEvidence(ctx context.Context, tx *sql.Tx, runID string, purpose implementation.EvidencePurpose) ([]implementation.Evidence, error) {
	rows, err := tx.QueryContext(ctx, `SELECT run_id, purpose, coalesce(task_id, ''), coalesce(base_commit, ''),
		coalesce(candidate_head, ''), result, recorded_version FROM implementation_evidence WHERE run_id = ? AND purpose = ?`, runID, purpose)
	if err != nil {
		return nil, fmt.Errorf("read run evidence: %w", err)
	}
	defer rows.Close()
	var facts []implementation.Evidence
	for rows.Next() {
		var fact implementation.Evidence
		if err := rows.Scan(&fact.RunID, &fact.Purpose, &fact.TaskID, &fact.BaseCommit, &fact.CandidateHead,
			&fact.Result, &fact.RecordedVersion); err != nil {
			return nil, fmt.Errorf("read run evidence: %w", err)
		}
		facts = append(facts, fact)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read run evidence: %w", err)
	}
	return facts, nil
}

// loadRecordedEvidence reads one evidence row of this run and its items.
func loadRecordedEvidence(ctx context.Context, tx *sql.Tx, runID, evidenceID string) (*RecordedEvidence, error) {
	evidence := &RecordedEvidence{ID: evidenceID, RunID: runID}
	var task, attempt, base, head sql.NullString
	err := tx.QueryRowContext(ctx, `SELECT purpose, producer_role, task_id, attempt_id, base_commit, candidate_head, result,
		artifact_sha256, detail, recorded_version FROM implementation_evidence WHERE id = ? AND run_id = ?`, evidenceID, runID).
		Scan(&evidence.Purpose, &evidence.ProducerRole, &task, &attempt, &base, &head, &evidence.Result,
			&evidence.ArtifactSHA256, &evidence.Detail, &evidence.RecordedVersion)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: %q is not evidence of this run", ErrEvidenceNotUsable, evidenceID)
	}
	if err != nil {
		return nil, fmt.Errorf("read evidence: %w", err)
	}
	evidence.TaskID, evidence.AttemptID, evidence.BaseCommit, evidence.CandidateHead = task.String, attempt.String, base.String, head.String
	rows, err := tx.QueryContext(ctx, `SELECT target_type, target_id, outcome FROM implementation_evidence_items WHERE evidence_id = ?`, evidenceID)
	if err != nil {
		return nil, fmt.Errorf("read evidence items: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var item implementation.EvidenceItem
		if err := rows.Scan(&item.TargetType, &item.TargetID, &item.Outcome); err != nil {
			return nil, fmt.Errorf("read evidence items: %w", err)
		}
		evidence.Items = append(evidence.Items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read evidence items: %w", err)
	}
	return evidence, nil
}
