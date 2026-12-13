package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"granja/internal/implementation"
)

var (
	ErrInvalidInvocation = errors.New("invalid invocation")
	ErrAttemptNotActive  = errors.New("attempt is not active")
)

// InvocationKind is what a durable invocation does (TASK-006 D7). Each kind is
// legal in one run phase only.
type InvocationKind string

const (
	InvocationPlanning    InvocationKind = "planning"    // planning/normalization, in planning
	InvocationImplementer InvocationKind = "implementer" // an active implementer attempt, in implementing
	InvocationEvaluation  InvocationKind = "evaluation"  // the phase of its gate purpose
)

// InvocationRequest names an invocation to begin. ID is opaque and stable across
// recovery; for an implementer it is the attempt ID. Gate is required for, and
// RetryReason allowed only for, an evaluation, which needs a reason exactly
// when it is not the first invocation of its gate. The reason value is
// validated but not stored.
type InvocationRequest struct {
	ID          string
	Kind        InvocationKind
	Gate        implementation.EvidenceKey
	RetryReason implementation.RetryReason
}

// Invocation is a stored invocation. Gate is the canonical gate key of an
// evaluation; DeadlineAt is min(StartedAt + phase limit, run deadline), fixed
// when it began.
type Invocation struct {
	RunID          string
	ID             string
	Kind           InvocationKind
	Gate           string
	StartedVersion int64
	StartedAt      time.Time
	DeadlineAt     time.Time
}

// The transition record's label for a begun invocation. It is not a RunEvent of
// the position table: beginning an invocation never moves the run.
const eventInvocationBegun implementation.RunEvent = "invocation_begun"

// errInvocationReplayed rolls back a replay's transaction: it changes nothing.
var errInvocationReplayed = errors.New("invocation replayed")

// BeginInvocation begins a durable invocation of a running run and stores its
// effective deadline. A planning invocation consumes one planning attempt; an
// evaluation after the first of its gate consumes one evaluation retry; an
// implementer invocation registers the active attempt and consumes nothing.
// Presenting the same ID again with the same content returns the stored
// invocation and commits nothing; different content is ErrInvocationConflict.
// Content is the kind, the canonical gate and whether the invocation is a
// retry (an evaluation after its gate's first). The retry reason value is not
// stored, so a replay that differs only in a valid reason value returns the
// stored invocation and consumes nothing.
// Past an allowance the run stops budget_exhausted/budget_limit in the same
// commit and BeginInvocation returns that snapshot with the
// *implementation.AllowanceExhaustedError and no invocation.
func (r *RunControlRepository) BeginInvocation(ctx context.Context, runID string, expectedVersion int64, request InvocationRequest) (*RunControl, *Invocation, error) {
	phase, gate, err := invocationPhase(request)
	if err != nil {
		return nil, nil, err
	}
	var begun, replayed *Invocation
	var unchanged RunControl
	var exhausted *implementation.AllowanceExhaustedError
	outcome := &commandOutcome{}
	control, err := r.commit(ctx, runID, expectedVersion, controlCommand{
		name:          "BeginInvocation",
		event:         eventInvocationBegun,
		keepsPosition: true,
		phase:         phase,
		outcome:       outcome,
		apply: func(ctx context.Context, tx *sql.Tx, current RunControl, next *RunControl) error {
			limits, runDeadline, err := storedBudget(ctx, tx, runID)
			if err != nil {
				return err
			}
			startedAt := r.now().UTC()
			deadlineAt, err := implementation.EffectiveDeadline(startedAt, runDeadline, phaseLimit(request.Kind, limits))
			if err != nil {
				return fmt.Errorf("retained phase limit: %w", err)
			}
			stored, err := loadInvocation(ctx, tx, runID, request.ID)
			if err != nil {
				return err
			}
			if stored != nil {
				same, err := sameInvocation(ctx, tx, *stored, request.Kind, gate, request.RetryReason)
				if err != nil {
					return err
				}
				if !same {
					return implementation.ErrInvocationConflict
				}
				replayed, unchanged = stored, current
				return errInvocationReplayed
			}
			invocation := &Invocation{RunID: runID, ID: request.ID, Kind: request.Kind, Gate: gate,
				StartedVersion: next.Version, StartedAt: startedAt, DeadlineAt: deadlineAt}
			if request.Kind == InvocationImplementer {
				attempt, err := loadImplementerAttempt(ctx, tx, runID, request.ID)
				if err != nil {
					return err
				}
				if attempt.state != implementation.AttemptStateActive {
					return fmt.Errorf("%w: %s is %s", ErrAttemptNotActive, attempt.id, attempt.state)
				}
				outcome.taskID, outcome.attemptID = attempt.taskID, attempt.id
				begun = invocation
				return insertInvocation(ctx, tx, invocation)
			}
			allowance, limit := invocationAllowance(request.Kind, limits)
			prior, err := priorInvocations(ctx, tx, runID, request.Kind, gate)
			if err != nil {
				return err
			}
			ordinal, err := implementation.NextAllowanceUse(allowance, prior, request.RetryReason, limit)
			if errors.As(err, &exhausted) {
				stop := exhausted.Stop()
				outcome.event = stop.Event
				return applyRunStop(ctx, tx, current, next, RunStopRequest{Event: stop.Event, Code: stop.Code, Message: exhausted.Error()})
			}
			if err != nil {
				return err
			}
			if err := insertInvocation(ctx, tx, invocation); err != nil {
				return err
			}
			begun = invocation
			if ordinal == 0 { // the first evaluation of its gate is free
				return nil
			}
			return insertAllowanceUse(ctx, tx, runID, allowance, gate, ordinal, request.ID, next.Version)
		},
	})
	if errors.Is(err, errInvocationReplayed) {
		return &unchanged, replayed, nil
	}
	if err != nil {
		return nil, nil, err
	}
	if exhausted != nil {
		return control, nil, exhausted
	}
	return control, begun, nil
}

// invocationPhase validates a request's form and returns the phase its kind is
// legal in and, for an evaluation, its canonical gate key.
func invocationPhase(request InvocationRequest) (implementation.RunPhase, string, error) {
	if strings.TrimSpace(request.ID) == "" {
		return "", "", fmt.Errorf("%w: an invocation needs an ID", ErrInvalidInvocation)
	}
	switch request.RetryReason {
	case "", implementation.RetryReasonExecutionFailure, implementation.RetryReasonInvalidOutput:
	default:
		return "", "", implementation.ErrInvalidRetryReason
	}
	var phase implementation.RunPhase
	switch request.Kind {
	case InvocationPlanning:
		phase = implementation.RunPhasePlanning
	case InvocationImplementer:
		phase = implementation.RunPhaseImplementing
	case InvocationEvaluation:
		gate, err := implementation.GateKey(request.Gate)
		if err != nil {
			return "", "", fmt.Errorf("%w: %w", ErrInvalidInvocation, err)
		}
		// GateKey admits task_check, final_proof and review, each recorded in one phase.
		return evidencePurposes[request.Gate.Purpose].phases[0], gate, nil
	default:
		return "", "", fmt.Errorf("%w: kind %q is not planning, implementer or evaluation", ErrInvalidInvocation, request.Kind)
	}
	if request.Gate != (implementation.EvidenceKey{}) {
		return "", "", fmt.Errorf("%w: only an evaluation names a gate", ErrInvalidInvocation)
	}
	if request.RetryReason != "" {
		return "", "", implementation.ErrInvalidRetryReason
	}
	return phase, "", nil
}

// phaseLimit is the stored limit bounding an invocation of the kind (D9).
func phaseLimit(kind InvocationKind, limits implementation.ResolvedLimits) int64 {
	if kind == InvocationImplementer {
		return limits.ImplementationTimeoutSeconds
	}
	return limits.EvaluationTimeoutSeconds
}

// invocationAllowance is the allowance a planning or evaluation invocation
// draws on and its stored limit.
func invocationAllowance(kind InvocationKind, limits implementation.ResolvedLimits) (implementation.AllowanceKind, int64) {
	if kind == InvocationPlanning {
		return implementation.AllowancePlanningAttempt, limits.MaxPlanningAttempts
	}
	return implementation.AllowanceEvaluationRetry, limits.MaxEvaluationRetries
}

// sameInvocation reports whether a request presents the stored invocation again.
// No column stores the retry reason, so for an evaluation only whether it is a
// retry is compared: a retry is exactly an evaluation with an allowance use.
func sameInvocation(ctx context.Context, tx *sql.Tx, stored Invocation, kind InvocationKind, gate string,
	reason implementation.RetryReason) (bool, error) {
	if stored.Kind != kind || stored.Gate != gate {
		return false, nil
	}
	if kind != InvocationEvaluation {
		return true, nil
	}
	var uses int
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM implementation_allowance_uses
		WHERE run_id = ? AND allowance = ? AND scope_key = ? AND use_id = ?`,
		stored.RunID, implementation.AllowanceEvaluationRetry, gate, stored.ID).Scan(&uses); err != nil {
		return false, fmt.Errorf("read allowance use: %w", err)
	}
	return (uses > 0) == (reason != ""), nil
}

// priorInvocations counts the run's invocations already begun in an allowance's
// scope: planning ones run-wide, evaluations per gate.
func priorInvocations(ctx context.Context, tx *sql.Tx, runID string, kind InvocationKind, gate string) (int64, error) {
	var prior int64
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM implementation_invocations
		WHERE run_id = ? AND kind = ? AND coalesce(gate, '') = ?`, runID, kind, gate).Scan(&prior); err != nil {
		return 0, fmt.Errorf("read prior invocations: %w", err)
	}
	return prior, nil
}

func loadInvocation(ctx context.Context, tx *sql.Tx, runID, invocationID string) (*Invocation, error) {
	invocation := &Invocation{RunID: runID, ID: invocationID}
	var gate sql.NullString
	var startedAt, deadlineAt string
	err := tx.QueryRowContext(ctx, `SELECT kind, gate, started_version, started_at, deadline_at
		FROM implementation_invocations WHERE run_id = ? AND invocation_id = ?`, runID, invocationID).
		Scan(&invocation.Kind, &gate, &invocation.StartedVersion, &startedAt, &deadlineAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read invocation: %w", err)
	}
	invocation.Gate = gate.String
	if invocation.StartedAt, err = time.Parse(time.RFC3339Nano, startedAt); err != nil {
		return nil, fmt.Errorf("decode invocation start: %w", err)
	}
	if invocation.DeadlineAt, err = time.Parse(time.RFC3339Nano, deadlineAt); err != nil {
		return nil, fmt.Errorf("decode invocation deadline: %w", err)
	}
	return invocation, nil
}

func insertInvocation(ctx context.Context, tx *sql.Tx, invocation *Invocation) error {
	if _, err := tx.ExecContext(ctx, `INSERT INTO implementation_invocations
		(run_id, invocation_id, kind, gate, started_version, started_at, deadline_at) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		invocation.RunID, invocation.ID, invocation.Kind, nullableText(invocation.Gate), invocation.StartedVersion,
		invocation.StartedAt.Format(time.RFC3339Nano), invocation.DeadlineAt.Format(time.RFC3339Nano)); err != nil {
		return fmt.Errorf("record invocation: %w", err)
	}
	return nil
}

func insertAllowanceUse(ctx context.Context, tx *sql.Tx, runID string, allowance implementation.AllowanceKind, scope string,
	ordinal int64, useID string, version int64) error {
	if _, err := tx.ExecContext(ctx, `INSERT INTO implementation_allowance_uses
		(run_id, allowance, scope_key, ordinal, use_id, used_version) VALUES (?, ?, ?, ?, ?, ?)`,
		runID, allowance, scope, ordinal, useID, version); err != nil {
		return fmt.Errorf("record allowance use: %w", err)
	}
	return nil
}

// storedBudget reads the run's stored limits and deadline, the single source of
// every allowance limit, phase limit and deadline.
func storedBudget(ctx context.Context, q rowQuerier, runID string) (implementation.ResolvedLimits, time.Time, error) {
	var limits implementation.ResolvedLimits
	var stored []byte
	var deadline string
	err := q.QueryRowContext(ctx, `SELECT limits, deadline FROM implementation_runs WHERE id = ?`, runID).Scan(&stored, &deadline)
	if errors.Is(err, sql.ErrNoRows) {
		return limits, time.Time{}, ErrRunNotFound
	}
	if err != nil {
		return limits, time.Time{}, fmt.Errorf("read retained limits: %w", err)
	}
	if err := json.Unmarshal(stored, &limits); err != nil {
		return limits, time.Time{}, fmt.Errorf("decode retained limits: %w", err)
	}
	parsed, err := time.Parse(time.RFC3339Nano, deadline)
	if err != nil {
		return limits, time.Time{}, fmt.Errorf("decode retained deadline: %w", err)
	}
	return limits, parsed, nil
}

// Allowance is how much of one allowance a run has used. Scope is the task ID
// for task attempts, the gate key for evaluation retries and "" for planning.
type Allowance struct {
	Scope       string
	Used, Limit int64
}

// RunAllowances is a run's allowances: task attempts are the attempt ordinals
// of TASK-005 (in plan order), planning attempts and evaluation retries (by
// gate key, every gate evaluated so far) are counted from the use rows.
type RunAllowances struct {
	RunID             string
	TaskAttempts      []Allowance
	PlanningAttempts  Allowance
	EvaluationRetries []Allowance
}

// Allowances reads a run's allowances. It commits nothing.
func (r *RunControlRepository) Allowances(ctx context.Context, runID string) (*RunAllowances, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin allowance read: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	limits, _, err := storedBudget(ctx, tx, runID)
	if err != nil {
		return nil, err
	}
	return readAllowances(ctx, tx, runID, limits)
}

// readAllowances reads a run's allowances under its stored limits inside tx;
// Allowances and the console's RunDetail both read them through it.
func readAllowances(ctx context.Context, tx *sql.Tx, runID string, limits implementation.ResolvedLimits) (*RunAllowances, error) {
	allowances := &RunAllowances{RunID: runID, PlanningAttempts: Allowance{Limit: limits.MaxPlanningAttempts}}
	var err error
	if allowances.TaskAttempts, err = scopedAllowances(ctx, tx, limits.MaxTaskAttempts, `SELECT t.task_id, coalesce(max(a.ordinal), 0)
		FROM implementation_tasks t LEFT JOIN implementation_attempts a
		ON a.run_id = t.run_id AND a.task_id = t.task_id AND a.role = ?
		WHERE t.run_id = ? GROUP BY t.task_id, t.position ORDER BY t.position`, implementerRole, runID); err != nil {
		return nil, err
	}
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM implementation_allowance_uses WHERE run_id = ? AND allowance = ?`,
		runID, implementation.AllowancePlanningAttempt).Scan(&allowances.PlanningAttempts.Used); err != nil {
		return nil, fmt.Errorf("read planning allowance: %w", err)
	}
	if allowances.EvaluationRetries, err = scopedAllowances(ctx, tx, limits.MaxEvaluationRetries, `SELECT i.gate,
		(SELECT count(*) FROM implementation_allowance_uses u WHERE u.run_id = i.run_id AND u.allowance = ? AND u.scope_key = i.gate)
		FROM implementation_invocations i WHERE i.run_id = ? AND i.kind = ? GROUP BY i.gate ORDER BY i.gate`,
		implementation.AllowanceEvaluationRetry, runID, InvocationEvaluation); err != nil {
		return nil, err
	}
	return allowances, nil
}

// scopedAllowances reads (scope, used) rows into allowances with one limit.
func scopedAllowances(ctx context.Context, tx *sql.Tx, limit int64, query string, args ...any) ([]Allowance, error) {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("read allowances: %w", err)
	}
	defer rows.Close()
	var allowances []Allowance
	for rows.Next() {
		allowance := Allowance{Limit: limit}
		if err := rows.Scan(&allowance.Scope, &allowance.Used); err != nil {
			return nil, fmt.Errorf("read allowances: %w", err)
		}
		allowances = append(allowances, allowance)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read allowances: %w", err)
	}
	return allowances, nil
}
