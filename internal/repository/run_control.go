package repository

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"granja/internal/implementation"
)

var (
	ErrRunNotFound         = errors.New("run not found")
	ErrVersionConflict     = errors.New("run version differs from the expected version")
	ErrRunDeadlinePassed   = errors.New("run deadline has passed; only a stop, a spend settlement or the dispatch shutdown of its work is accepted")
	ErrInvalidBaseCommit   = errors.New("base commit is not a full Git object ID")
	ErrBaseCommitMismatch  = errors.New("base commit differs from the request's expected base commit")
	ErrStopMessageRequired = errors.New("stop requires a message")
)

// RunControlRepository is the only writer of a run's position, tasks and attempts.
// Each command names an event, never a target state, and commits one guarded
// transition: expected version, legal position (controlCommand.nextPosition),
// stored deadline and the command's own guards, all in one transaction. It also
// owns a run's invocations and allowance uses (BeginInvocation, read through
// Allowances), its deadline stop (ExpireRun) and its spend ledger: Call is the
// only way to run a paid provider request (reserve, invoke, settle),
// SettleKnown and SettleUnknown settle a reservation, Usage reads the ledger and
// RecordUsageSettlement records the usage evidence derived from it. It also owns
// dispatch (run_dispatch.go): claims on invocations, their lease and takeover,
// the effect intents a dispatcher records before each connector call, and the
// stop of a run's dispatch inside every run stop. DeliverEvent (run_events.go)
// is the deduplicating entry for relayed and dispatcher events (C5, C6, C17).
type RunControlRepository struct {
	db  *sql.DB
	now func() time.Time
}

func NewRunControlRepository(db *sql.DB, clock func() time.Time) (*RunControlRepository, error) {
	if db == nil || clock == nil {
		return nil, errors.New("run control requires a database and server clock")
	}
	return &RunControlRepository{db: db, now: clock}, nil
}

// RunControl is a committed snapshot. Version identifies it and is the expected
// version for the next command.
type RunControl struct {
	RunID         string
	Version       int64
	Position      implementation.RunPosition
	SpecStatus    implementation.SpecStatus
	PlanOrigin    implementation.PlanOrigin
	BaseCommit    string
	CandidateHead string
	Stop          *RunStopRecord // Set once the run stopped as blocked, budget_exhausted or failed.
}

// RunStopRecord says why a run stopped. Phase is the phase it stopped in; TaskID
// and AttemptID name the task and attempt the stop is about, when there is one.
type RunStopRecord struct {
	Code      implementation.StopCode
	Message   string
	Phase     implementation.RunPhase
	TaskID    string
	AttemptID string
}

// RunStopRequest stops a run; the code must belong to the event. TaskID and
// AttemptID are optional and must belong to the run: the named task is blocked.
type RunStopRequest struct {
	Event     implementation.RunEvent
	Code      implementation.StopCode
	Message   string
	TaskID    string
	AttemptID string // When TaskID is also named, an attempt of that task.
}

// Load returns the committed snapshot of a run.
func (r *RunControlRepository) Load(ctx context.Context, runID string) (*RunControl, error) {
	control, _, err := loadRunControl(ctx, r.db, runID)
	return control, err
}

// Start moves a queued run to running/preparing (C1).
func (r *RunControlRepository) Start(ctx context.Context, runID string, expectedVersion int64) (*RunControl, error) {
	return r.commit(ctx, runID, expectedVersion, controlCommand{name: "Start", event: implementation.RunEventStart})
}

// RecordPreparation records the base commit the run works from and moves it to
// planning (C2). When the stored request names an expected base commit, a
// different base is rejected; the caller then stops the run as base_moved.
func (r *RunControlRepository) RecordPreparation(ctx context.Context, runID string, expectedVersion int64, baseCommit string) (*RunControl, error) {
	return r.commit(ctx, runID, expectedVersion, controlCommand{
		name:  "RecordPreparation",
		event: implementation.RunEventPreparationReady,
		apply: func(ctx context.Context, tx *sql.Tx, _ RunControl, next *RunControl) error {
			base, ok := implementation.NormalizeObjectID(baseCommit)
			if !ok {
				return ErrInvalidBaseCommit
			}
			expected, err := expectedBaseCommit(ctx, tx, runID)
			if err != nil {
				return err
			}
			if expected != "" && expected != base {
				return ErrBaseCommitMismatch
			}
			next.BaseCommit = base
			return nil
		},
	})
}

// Stop ends a queued or running run with a cause (C16). In the same commit the
// named task is blocked and every active or reported attempt of the run revoked;
// other tasks keep their state. It is accepted past the deadline, as ExpireRun
// and spend settlements are.
func (r *RunControlRepository) Stop(ctx context.Context, runID string, expectedVersion int64, stop RunStopRequest) (*RunControl, error) {
	return r.commit(ctx, runID, expectedVersion, controlCommand{
		name:          "Stop",
		event:         stop.Event,
		afterDeadline: true,
		outcome:       &commandOutcome{taskID: stop.TaskID, attemptID: stop.AttemptID},
		apply: func(ctx context.Context, tx *sql.Tx, current RunControl, next *RunControl) error {
			if err := applyRunStop(ctx, tx, current, next, stop); err != nil {
				return err
			}
			return blockStoppedTask(ctx, tx, runID, stop)
		},
	})
}

// applyRunStop sets a stop's position and record on next, stops the run's
// dispatch (stopDispatch: its claim revoked, its intended starts cancelled, an
// abort for a process that may run) and revokes every active or reported attempt
// of the run. Stop, ExpireRun and the stops inside another command (the C6/C8
// attempt limit, an exhausted invocation allowance, a hard spend denial, an
// unknown or over-reserved settlement, an unknown effect or a refused abort)
// share it; the caller moves the task the stop names.
func applyRunStop(ctx context.Context, tx *sql.Tx, current RunControl, next *RunControl, stop RunStopRequest) error {
	if strings.TrimSpace(stop.Message) == "" {
		return ErrStopMessageRequired
	}
	position, stopPhase, err := implementation.StopRun(current.Position, stop.Event, stop.Code)
	if err != nil {
		return err
	}
	next.Position = position
	next.Stop = &RunStopRecord{Code: stop.Code, Message: stop.Message, TaskID: stop.TaskID, AttemptID: stop.AttemptID, Phase: stopPhase}
	if stop.Code == implementation.StopRequirementsIncomplete {
		next.SpecStatus = implementation.SpecStatusBlocked
	}
	if err := stopDispatch(ctx, tx, current.RunID, next.Version); err != nil {
		return err
	}
	return revokeAttempts(ctx, tx, current.RunID, next.Version)
}

type controlCommand struct {
	name  string // Recorded in the transition record.
	event implementation.RunEvent
	// keepsPosition marks a command that records a fact or moves a task without
	// moving the run (C4–C9, C17): legal only while running, and only in phase when
	// one is set. event is then a record label.
	keepsPosition bool
	phase         implementation.RunPhase
	afterDeadline bool     // Stop, ExpireRun, spend settlements and the claim commands but Claim run past the deadline (TASK-005 D12, TASK-006 D5, TASK-007 D9).
	anyVersion    bool     // reserve, settlements and the claim commands take no caller version: they decide from rows in the transaction (TASK-006 D5, TASK-007 D9).
	evidenceIDs   []string // Evidence the command records or accepts, named in the transition record.
	// identity, set only by DeliverEvent, makes the command a deduplicated event
	// (run_events.go): a stored identity is answered before the guards, a new one
	// is recorded after apply.
	identity *eventIdentity
	// outcome, when set, is filled in by apply with what only the transaction knows.
	outcome *commandOutcome
	// apply checks the command's own guards, sets its effects on next, which
	// already holds the new version and the next position, and writes the
	// command's own rows. It runs before the transition record and control row.
	apply func(ctx context.Context, tx *sql.Tx, current RunControl, next *RunControl) error
}

// commandOutcome is what the transition record names beyond the position: the task
// and attempt the command acted on and, for a stop inside the command (the C6/C8
// attempt limit, an exhausted invocation allowance, a hard spend denial, an
// unknown or over-reserved settlement, an indeterminate effect outcome or a
// refused abort), the run event (exhaust_budget or block) that replaces the
// command's event.
type commandOutcome struct {
	taskID, attemptID string
	event             implementation.RunEvent
}

// transition returns the event, task and attempt the transition record names.
func (c controlCommand) transition() commandOutcome {
	recorded := commandOutcome{event: c.event}
	if c.outcome != nil {
		recorded.taskID, recorded.attemptID = c.outcome.taskID, c.outcome.attemptID
		if c.outcome.event != "" {
			recorded.event = c.outcome.event
		}
	}
	return recorded
}

// nextPosition is the G-pos guard: the position table for an event, or for a
// command that keeps the position, the current position of a running run.
func (c controlCommand) nextPosition(from implementation.RunPosition) (implementation.RunPosition, error) {
	if !c.keepsPosition {
		return implementation.NextRunPosition(from, c.event)
	}
	switch from.State {
	case implementation.RunStateRunning:
		if c.phase != "" && from.Phase != c.phase {
			return implementation.RunPosition{}, &implementation.RunPositionError{From: from, Event: c.event, Reason: implementation.ErrIllegalTransition}
		}
		return from, nil
	case implementation.RunStateQueued:
		return implementation.RunPosition{}, &implementation.RunPositionError{From: from, Event: c.event, Reason: implementation.ErrIllegalTransition}
	}
	return implementation.RunPosition{}, &implementation.RunPositionError{From: from, Event: c.event, Reason: implementation.ErrTerminal}
}

func (r *RunControlRepository) commit(ctx context.Context, runID string, expectedVersion int64, command controlCommand) (*RunControl, error) {
	conn, release, err := borrowImplementationConnection(ctx, r.db)
	if err != nil {
		return nil, fmt.Errorf("borrow run control connection: %w", err)
	}
	defer release()
	tx, err := lockAdmission(ctx, conn)
	if err != nil {
		return nil, fmt.Errorf("lock run control writer: %w", err)
	}
	defer rollbackAdmission(ctx, conn, tx)

	current, deadline, err := loadRunControl(ctx, tx, runID)
	if err != nil {
		return nil, err
	}
	if command.identity != nil {
		replayed, err := lookUpEvent(ctx, tx, *current, command.identity)
		if err != nil {
			return nil, err
		}
		if replayed {
			return current, nil
		}
	}
	if command.anyVersion {
		expectedVersion = current.Version
	}
	if current.Version != expectedVersion {
		return nil, ErrVersionConflict
	}
	// The position guard runs before any command guard, so a terminal run reports
	// ErrTerminal even for a stop whose code does not match its event.
	position, err := command.nextPosition(current.Position)
	if err != nil {
		return nil, err
	}
	now := r.now().UTC()
	if !command.afterDeadline && now.After(deadline) {
		return nil, ErrRunDeadlinePassed
	}
	next := *current
	next.Version++
	next.Position = position
	if command.apply != nil {
		if err := command.apply(withCommitTime(ctx, now), tx, *current, &next); err != nil {
			return nil, err
		}
	}
	// After apply and before the control row, as the stop path writes: a C6 that
	// stops the run still records its event.
	if command.identity != nil {
		if err := recordEvent(ctx, tx, runID, next.Version, command.identity); err != nil {
			return nil, err
		}
	}

	// T2 requires the transition record before the control row changes.
	at := now.Format(time.RFC3339Nano)
	evidenceIDs, err := json.Marshal(append([]string{}, command.evidenceIDs...)) // "[]", never null
	if err != nil {
		return nil, fmt.Errorf("encode transition evidence: %w", err)
	}
	transition := command.transition()
	if _, err := tx.ExecContext(ctx, `INSERT INTO implementation_transitions
		(run_id, version, command, event, from_state, from_phase, to_state, to_phase, task_id, attempt_id, evidence_ids, at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		runID, next.Version, command.name, transition.event, current.Position.State, current.Position.Phase,
		next.Position.State, next.Position.Phase, nullableText(transition.taskID), nullableText(transition.attemptID),
		string(evidenceIDs), at); err != nil {
		return nil, fmt.Errorf("record run transition: %w", err)
	}
	var stopCode, stopMessage, stopPhase, stopTaskID, stopAttemptID any
	if next.Stop != nil {
		stopCode, stopMessage, stopPhase = next.Stop.Code, next.Stop.Message, next.Stop.Phase
		stopTaskID, stopAttemptID = nullableText(next.Stop.TaskID), nullableText(next.Stop.AttemptID)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE implementation_run_control SET version = ?, state = ?, phase = ?,
		spec_status = ?, plan_origin = ?, base_commit = ?, candidate_head = ?, stop_code = ?, stop_message = ?, stop_phase = ?,
		stop_task_id = ?, stop_attempt_id = ?, updated_at = ? WHERE run_id = ?`,
		next.Version, next.Position.State, next.Position.Phase, next.SpecStatus, next.PlanOrigin, nullableText(next.BaseCommit),
		nullableText(next.CandidateHead), stopCode, stopMessage, stopPhase, stopTaskID, stopAttemptID, at, runID); err != nil {
		return nil, fmt.Errorf("update run control: %w", err)
	}
	if err := tx.Commit(); err != nil {
		// As in Admit: a rejected COMMIT can leave the native transaction open.
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		return nil, fmt.Errorf("commit run control; outcome may be unknown, reload before retrying: %w", err)
	}
	return &next, nil
}

type rowQuerier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func loadRunControl(ctx context.Context, q rowQuerier, runID string) (*RunControl, time.Time, error) {
	control := RunControl{RunID: runID}
	var base, head, stopCode, stopMessage, stopPhase, stopTaskID, stopAttemptID sql.NullString
	var deadline string
	err := q.QueryRowContext(ctx, `SELECT c.version, c.state, c.phase, c.spec_status, c.plan_origin, c.base_commit,
		c.candidate_head, c.stop_code, c.stop_message, c.stop_phase, c.stop_task_id, c.stop_attempt_id, r.deadline
		FROM implementation_run_control c JOIN implementation_runs r ON r.id = c.run_id WHERE c.run_id = ?`, runID).
		Scan(&control.Version, &control.Position.State, &control.Position.Phase, &control.SpecStatus, &control.PlanOrigin,
			&base, &head, &stopCode, &stopMessage, &stopPhase, &stopTaskID, &stopAttemptID, &deadline)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, time.Time{}, ErrRunNotFound
	}
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("read run control: %w", err)
	}
	control.BaseCommit, control.CandidateHead = base.String, head.String
	if stopCode.Valid {
		control.Stop = &RunStopRecord{
			Code:      implementation.StopCode(stopCode.String),
			Message:   stopMessage.String,
			Phase:     implementation.RunPhase(stopPhase.String),
			TaskID:    stopTaskID.String,
			AttemptID: stopAttemptID.String,
		}
	}
	parsed, err := time.Parse(time.RFC3339Nano, deadline)
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("decode retained deadline: %w", err)
	}
	return &control, parsed, nil
}

// expectedBaseCommit returns the stored request's normalized
// target.expected_base_commit, or "" when the request names none.
func expectedBaseCommit(ctx context.Context, tx *sql.Tx, runID string) (string, error) {
	var request []byte
	if err := tx.QueryRowContext(ctx, `SELECT request FROM implementation_runs WHERE id = ?`, runID).Scan(&request); err != nil {
		return "", fmt.Errorf("read retained request: %w", err)
	}
	decoded, err := implementation.DecodeRequest(request)
	if err != nil {
		return "", fmt.Errorf("decode retained request: %w", err)
	}
	if decoded.Target.ExpectedBaseCommit == "" {
		return "", nil
	}
	expected, ok := implementation.NormalizeObjectID(decoded.Target.ExpectedBaseCommit)
	if !ok {
		return "", errors.New("retained request has an invalid expected base commit")
	}
	return expected, nil
}

func nullableText(value string) any {
	if value == "" {
		return nil
	}
	return value
}
