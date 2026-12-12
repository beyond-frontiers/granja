package implementation

import (
	"errors"
	"fmt"
)

// RunPhase is a coarse run-level stage. A queued run is in phase queued, a running
// run is in one of the eight working phases, and a terminal run is in phase done.
type RunPhase string

const (
	RunPhaseQueued       RunPhase = "queued"
	RunPhasePreparing    RunPhase = "preparing"
	RunPhasePlanning     RunPhase = "planning"
	RunPhaseImplementing RunPhase = "implementing"
	RunPhaseIntegrating  RunPhase = "integrating"
	RunPhaseTesting      RunPhase = "testing"
	RunPhaseReviewing    RunPhase = "reviewing"
	RunPhasePublishingPR RunPhase = "publishing_pr"
	RunPhaseWaitingForCI RunPhase = "waiting_for_ci"
	RunPhaseDone         RunPhase = "done"
)

// Forward events of the run position machine. Each enters exactly one phase.
const (
	RunEventPreparationReady   RunEvent = "preparation_ready"
	RunEventPlanningAccepted   RunEvent = "planning_accepted"
	RunEventTasksComplete      RunEvent = "tasks_complete"
	RunEventIntegrationReady   RunEvent = "integration_ready"
	RunEventFinalProofAccepted RunEvent = "final_proof_accepted"
	RunEventReviewAccepted     RunEvent = "review_accepted"
	RunEventPRPublished        RunEvent = "pr_published"
	// RunEventSucceed is legal only from waiting_for_ci, and the caller's commit must
	// also pass EvaluateSuccess. NextRunState never accepts it.
	RunEventSucceed RunEvent = "succeed"
)

// RunPosition is where a run is: its state together with its phase.
type RunPosition struct {
	State RunState
	Phase RunPhase
}

var (
	ErrIllegalTransition = errors.New("event not permitted in this state")
	ErrTerminal          = errors.New("terminal state permits no event")
	ErrInvalidPosition   = errors.New("state and phase do not form a run position")
)

// RunPositionError rejects an event at a run position. Reason is ErrIllegalTransition,
// ErrTerminal or ErrInvalidPosition.
type RunPositionError struct {
	From   RunPosition
	Event  RunEvent
	Reason error
}

func (e *RunPositionError) Error() string {
	return fmt.Sprintf("run position %s/%s rejects event %q: %v", e.From.State, e.From.Phase, e.Event, e.Reason)
}

func (e *RunPositionError) Unwrap() error { return e.Reason }

type runAdvance struct {
	event RunEvent
	next  RunPosition
}

// runAdvances is the forward chain: no phase can be skipped or repeated, and
// succeed is the only way into succeeded. Its keys are the nine non-terminal positions.
var runAdvances = map[RunPosition]runAdvance{
	{RunStateQueued, RunPhaseQueued}:        {RunEventStart, RunPosition{RunStateRunning, RunPhasePreparing}},
	{RunStateRunning, RunPhasePreparing}:    {RunEventPreparationReady, RunPosition{RunStateRunning, RunPhasePlanning}},
	{RunStateRunning, RunPhasePlanning}:     {RunEventPlanningAccepted, RunPosition{RunStateRunning, RunPhaseImplementing}},
	{RunStateRunning, RunPhaseImplementing}: {RunEventTasksComplete, RunPosition{RunStateRunning, RunPhaseIntegrating}},
	{RunStateRunning, RunPhaseIntegrating}:  {RunEventIntegrationReady, RunPosition{RunStateRunning, RunPhaseTesting}},
	{RunStateRunning, RunPhaseTesting}:      {RunEventFinalProofAccepted, RunPosition{RunStateRunning, RunPhaseReviewing}},
	{RunStateRunning, RunPhaseReviewing}:    {RunEventReviewAccepted, RunPosition{RunStateRunning, RunPhasePublishingPR}},
	{RunStateRunning, RunPhasePublishingPR}: {RunEventPRPublished, RunPosition{RunStateRunning, RunPhaseWaitingForCI}},
	{RunStateRunning, RunPhaseWaitingForCI}: {RunEventSucceed, RunPosition{RunStateSucceeded, RunPhaseDone}},
}

// runStops are legal from every non-terminal position.
var runStops = map[RunEvent]RunState{
	RunEventBlock:         RunStateBlocked,
	RunEventExhaustBudget: RunStateBudgetExhausted,
	RunEventFail:          RunStateFailed,
}

// NextRunPosition applies one event to a run position. Invalid positions and
// terminal positions reject every event; a rejection returns no position.
//
// Legality only: the caller's commit must also check versions, deadlines, evidence
// and, for RunEventSucceed, EvaluateSuccess. Stops should go through StopRun so the
// cause code is checked.
func NextRunPosition(from RunPosition, event RunEvent) (RunPosition, error) {
	if !from.valid() {
		return RunPosition{}, &RunPositionError{From: from, Event: event, Reason: ErrInvalidPosition}
	}
	advance, active := runAdvances[from]
	if !active {
		return RunPosition{}, &RunPositionError{From: from, Event: event, Reason: ErrTerminal}
	}
	if event == advance.event {
		return advance.next, nil
	}
	if stopped, ok := runStops[event]; ok {
		return RunPosition{State: stopped, Phase: RunPhaseDone}, nil
	}
	return RunPosition{}, &RunPositionError{From: from, Event: event, Reason: ErrIllegalTransition}
}

func (p RunPosition) valid() bool {
	switch p.State {
	case RunStateQueued, RunStateRunning:
		_, ok := runAdvances[p]
		return ok
	case RunStateSucceeded, RunStateBlocked, RunStateBudgetExhausted, RunStateFailed:
		return p.Phase == RunPhaseDone
	}
	return false
}

// StopCode is a run stop cause. Each code belongs to exactly one stop event.
type StopCode string

const (
	StopRequirementsIncomplete  StopCode = "requirements_incomplete"
	StopInvalidPlan             StopCode = "invalid_plan"
	StopUnsupportedVerification StopCode = "unsupported_verification"
	StopCheckUnavailable        StopCode = "check_unavailable"
	StopBaseMoved               StopCode = "base_moved"
	StopStaleCandidate          StopCode = "stale_candidate"
	StopUnsafeRecovery          StopCode = "unsafe_recovery"
	StopOutOfScope              StopCode = "out_of_scope"
	StopNoDeliverable           StopCode = "no_deliverable"
	// StopVerificationFailed: final proof or review did not pass and no repair path exists.
	StopVerificationFailed StopCode = "verification_failed"
	// StopIntegrationConflict: two tasks' accepted work cannot be combined
	// (TASK-008 D5); the stop message names their task IDs.
	StopIntegrationConflict StopCode = "integration_conflict"
	StopBudgetLimit         StopCode = "budget_limit"
	StopInternalError       StopCode = "internal_error"
)

var stopCodeEvents = map[StopCode]RunEvent{
	StopRequirementsIncomplete:  RunEventBlock,
	StopInvalidPlan:             RunEventBlock,
	StopUnsupportedVerification: RunEventBlock,
	StopCheckUnavailable:        RunEventBlock,
	StopBaseMoved:               RunEventBlock,
	StopStaleCandidate:          RunEventBlock,
	StopUnsafeRecovery:          RunEventBlock,
	StopOutOfScope:              RunEventBlock,
	StopNoDeliverable:           RunEventBlock,
	StopVerificationFailed:      RunEventBlock,
	StopIntegrationConflict:     RunEventBlock,
	StopBudgetLimit:             RunEventExhaustBudget,
	StopInternalError:           RunEventFail,
}

// StopCodeError rejects a stop whose cause code is unknown or belongs to another event.
type StopCodeError struct {
	Event RunEvent
	Code  StopCode
}

func (e *StopCodeError) Error() string {
	return fmt.Sprintf("stop code %q does not belong to event %q", e.Code, e.Event)
}

// StopRun ends a run with a cause. It returns the terminal position and the stop
// phase, which is the phase the run was in when it stopped.
func StopRun(from RunPosition, event RunEvent, code StopCode) (next RunPosition, stopPhase RunPhase, err error) {
	if want, known := stopCodeEvents[code]; !known || want != event {
		return RunPosition{}, "", &StopCodeError{Event: event, Code: code}
	}
	next, err = NextRunPosition(from, event)
	if err != nil {
		return RunPosition{}, "", err
	}
	return next, from.Phase, nil
}
