package implementation_test

import (
	"errors"
	"testing"

	"granja/internal/implementation"
)

// Positions and events transcribed from proposal §2.1 (D1). They are literals, not
// read from the implementation, so a missing or extra row fails the table tests.
var (
	queuedQueued          = implementation.RunPosition{State: implementation.RunStateQueued, Phase: implementation.RunPhaseQueued}
	runningPreparing      = implementation.RunPosition{State: implementation.RunStateRunning, Phase: implementation.RunPhasePreparing}
	runningPlanning       = implementation.RunPosition{State: implementation.RunStateRunning, Phase: implementation.RunPhasePlanning}
	runningImplementing   = implementation.RunPosition{State: implementation.RunStateRunning, Phase: implementation.RunPhaseImplementing}
	runningIntegrating    = implementation.RunPosition{State: implementation.RunStateRunning, Phase: implementation.RunPhaseIntegrating}
	runningTesting        = implementation.RunPosition{State: implementation.RunStateRunning, Phase: implementation.RunPhaseTesting}
	runningReviewing      = implementation.RunPosition{State: implementation.RunStateRunning, Phase: implementation.RunPhaseReviewing}
	runningPublishingPR   = implementation.RunPosition{State: implementation.RunStateRunning, Phase: implementation.RunPhasePublishingPR}
	runningWaitingForCI   = implementation.RunPosition{State: implementation.RunStateRunning, Phase: implementation.RunPhaseWaitingForCI}
	succeededDone         = implementation.RunPosition{State: implementation.RunStateSucceeded, Phase: implementation.RunPhaseDone}
	blockedDone           = implementation.RunPosition{State: implementation.RunStateBlocked, Phase: implementation.RunPhaseDone}
	budgetExhaustedDone   = implementation.RunPosition{State: implementation.RunStateBudgetExhausted, Phase: implementation.RunPhaseDone}
	failedDone            = implementation.RunPosition{State: implementation.RunStateFailed, Phase: implementation.RunPhaseDone}
	validRunPositions     = []implementation.RunPosition{queuedQueued, runningPreparing, runningPlanning, runningImplementing, runningIntegrating, runningTesting, runningReviewing, runningPublishingPR, runningWaitingForCI, succeededDone, blockedDone, budgetExhaustedDone, failedDone}
	stoppableRunPositions = []implementation.RunPosition{queuedQueued, runningPreparing, runningPlanning, runningImplementing, runningIntegrating, runningTesting, runningReviewing, runningPublishingPR, runningWaitingForCI}
	terminalRunPositions  = []implementation.RunPosition{succeededDone, blockedDone, budgetExhaustedDone, failedDone}

	allRunPhases = []implementation.RunPhase{
		implementation.RunPhaseQueued, implementation.RunPhasePreparing, implementation.RunPhasePlanning, implementation.RunPhaseImplementing,
		implementation.RunPhaseIntegrating, implementation.RunPhaseTesting, implementation.RunPhaseReviewing, implementation.RunPhasePublishingPR,
		implementation.RunPhaseWaitingForCI, implementation.RunPhaseDone,
	}

	start              = implementation.RunEventStart
	preparationReady   = implementation.RunEventPreparationReady
	planningAccepted   = implementation.RunEventPlanningAccepted
	tasksComplete      = implementation.RunEventTasksComplete
	integrationReady   = implementation.RunEventIntegrationReady
	finalProofAccepted = implementation.RunEventFinalProofAccepted
	reviewAccepted     = implementation.RunEventReviewAccepted
	prPublished        = implementation.RunEventPRPublished
	succeed            = implementation.RunEventSucceed
	block              = implementation.RunEventBlock
	exhaustBudget      = implementation.RunEventExhaustBudget
	fail               = implementation.RunEventFail
	allRunEvents       = []implementation.RunEvent{start, preparationReady, planningAccepted, tasksComplete, integrationReady, finalProofAccepted, reviewAccepted, prPublished, succeed, block, exhaustBudget, fail}
)

// Proposal §2.1: 36 legal (position, event) pairs. Every other pair is rejected.
var permittedRunPositionTransitions = map[implementation.RunPosition]map[implementation.RunEvent]implementation.RunPosition{
	queuedQueued:        {start: runningPreparing, block: blockedDone, exhaustBudget: budgetExhaustedDone, fail: failedDone},
	runningPreparing:    {preparationReady: runningPlanning, block: blockedDone, exhaustBudget: budgetExhaustedDone, fail: failedDone},
	runningPlanning:     {planningAccepted: runningImplementing, block: blockedDone, exhaustBudget: budgetExhaustedDone, fail: failedDone},
	runningImplementing: {tasksComplete: runningIntegrating, block: blockedDone, exhaustBudget: budgetExhaustedDone, fail: failedDone},
	runningIntegrating:  {integrationReady: runningTesting, block: blockedDone, exhaustBudget: budgetExhaustedDone, fail: failedDone},
	runningTesting:      {finalProofAccepted: runningReviewing, block: blockedDone, exhaustBudget: budgetExhaustedDone, fail: failedDone},
	runningReviewing:    {reviewAccepted: runningPublishingPR, block: blockedDone, exhaustBudget: budgetExhaustedDone, fail: failedDone},
	runningPublishingPR: {prPublished: runningWaitingForCI, block: blockedDone, exhaustBudget: budgetExhaustedDone, fail: failedDone},
	runningWaitingForCI: {succeed: succeededDone, block: blockedDone, exhaustBudget: budgetExhaustedDone, fail: failedDone},
}

// Proposal §2.2 (D2), including the additive codes verification_failed and
// integration_conflict (TASK-008 D5).
var stopCodeEvents = map[implementation.StopCode]implementation.RunEvent{
	"requirements_incomplete":  block,
	"invalid_plan":             block,
	"unsupported_verification": block,
	"check_unavailable":        block,
	"base_moved":               block,
	"stale_candidate":          block,
	"unsafe_recovery":          block,
	"out_of_scope":             block,
	"no_deliverable":           block,
	"verification_failed":      block,
	"integration_conflict":     block,
	"budget_limit":             exhaustBudget,
	"internal_error":           fail,
}

func TestRunTransitionTable(t *testing.T) {
	covered := make(map[implementation.RunPosition]map[implementation.RunEvent]bool)
	pairs, legal := 0, 0
	for _, from := range validRunPositions {
		for _, event := range allRunEvents {
			if covered[from] == nil {
				covered[from] = make(map[implementation.RunEvent]bool)
			}
			if !covered[from][event] {
				covered[from][event] = true
				pairs++
			}
			next, err := implementation.NextRunPosition(from, event)
			if want, permitted := permittedRunPositionTransitions[from][event]; permitted {
				legal++
				if err != nil || next != want {
					t.Errorf("%v on %v: wanted %v, got %v, %v", event, from, want, next, err)
				}
				continue
			}
			wantReason := implementation.ErrIllegalTransition
			if from.State != implementation.RunStateQueued && from.State != implementation.RunStateRunning {
				wantReason = implementation.ErrTerminal
			}
			assertRunPositionRejected(t, from, event, next, err, wantReason)
		}
	}
	if pairs != 13*12 || legal != 36 {
		t.Fatalf("covered %d distinct pairs with %d legal; want 156 and 36", pairs, legal)
	}
}

func TestRunTransitionTerminalPositions(t *testing.T) {
	events := append([]implementation.RunEvent{"", "unknown", "SUCCEED", "complete"}, allRunEvents...)
	for _, from := range terminalRunPositions {
		if from.Phase != implementation.RunPhaseDone {
			t.Fatalf("terminal position %v must use phase done", from)
		}
		for _, event := range events {
			next, err := implementation.NextRunPosition(from, event)
			assertRunPositionRejected(t, from, event, next, err, implementation.ErrTerminal)
		}
	}
}

func TestRunTransitionInvalidPositions(t *testing.T) {
	valid := make(map[implementation.RunPosition]bool)
	for _, position := range validRunPositions {
		valid[position] = true
	}
	rejections := 0
	for _, state := range runStates {
		for _, phase := range allRunPhases {
			from := implementation.RunPosition{State: state, Phase: phase}
			if valid[from] {
				continue
			}
			for _, event := range allRunEvents {
				next, err := implementation.NextRunPosition(from, event)
				assertRunPositionRejected(t, from, event, next, err, implementation.ErrInvalidPosition)
				rejections++
			}
		}
	}
	if rejections != 564 {
		t.Fatalf("swept %d invalid-position cases; want 47 positions × 12 events = 564", rejections)
	}
	for _, from := range []implementation.RunPosition{
		{}, {State: "QUEUED", Phase: "queued"}, {State: "queued", Phase: " queued"}, {State: "unknown", Phase: "done"}, {State: "running", Phase: "merging"},
	} {
		next, err := implementation.NextRunPosition(from, start)
		assertRunPositionRejected(t, from, start, next, err, implementation.ErrInvalidPosition)
	}
}

func TestRunTransitionUnknownEvents(t *testing.T) {
	for _, from := range stoppableRunPositions {
		for _, event := range []implementation.RunEvent{"", "unknown", "START", "start ", "pass", "PASS", "succeeded"} {
			next, err := implementation.NextRunPosition(from, event)
			assertRunPositionRejected(t, from, event, next, err, implementation.ErrIllegalTransition)
		}
	}
}

// NextRunState stays the state-only lifecycle: its decisions agree with the state
// projection of the position table for its four events, and it has no success path.
func TestRunTransitionAgreesWithNextRunState(t *testing.T) {
	for _, from := range validRunPositions {
		for _, event := range []implementation.RunEvent{start, block, exhaustBudget, fail} {
			nextState, stateErr := implementation.NextRunState(from.State, event)
			nextPosition, positionErr := implementation.NextRunPosition(from, event)
			if (stateErr == nil) != (positionErr == nil) || nextState != nextPosition.State {
				t.Errorf("%v on %v: NextRunState gave %q, %v; NextRunPosition gave %v, %v", event, from, nextState, stateErr, nextPosition, positionErr)
			}
		}
	}
	for _, state := range runStates {
		for _, event := range []implementation.RunEvent{preparationReady, planningAccepted, tasksComplete, integrationReady, finalProofAccepted, reviewAccepted, prPublished, succeed} {
			next, err := implementation.NextRunState(state, event)
			assertRunTransitionRejected(t, state, event, next, err)
		}
	}
}

func TestRunTransitionStopCodes(t *testing.T) {
	if len(stopCodeEvents) != 13 {
		t.Fatalf("stop table has %d codes; want 11 contract codes plus verification_failed and integration_conflict", len(stopCodeEvents))
	}
	for code, wantEvent := range stopCodeEvents {
		for _, from := range stoppableRunPositions {
			for _, event := range []implementation.RunEvent{block, exhaustBudget, fail, start, succeed, preparationReady} {
				next, stopPhase, err := implementation.StopRun(from, event, code)
				if event == wantEvent {
					if want := permittedRunPositionTransitions[from][event]; err != nil || next != want || stopPhase != from.Phase {
						t.Errorf("%s/%s on %v: wanted %v with stop phase %q, got %v, %q, %v", event, code, from, want, from.Phase, next, stopPhase, err)
					}
					continue
				}
				assertStopRejected(t, from, event, code, next, stopPhase, err)
			}
		}
		for _, from := range terminalRunPositions {
			next, stopPhase, err := implementation.StopRun(from, wantEvent, code)
			if next != (implementation.RunPosition{}) || stopPhase != "" || !errors.Is(err, implementation.ErrTerminal) {
				t.Errorf("%s/%s on terminal %v must be rejected as terminal: %v, %q, %v", wantEvent, code, from, next, stopPhase, err)
			}
		}
		invalid := implementation.RunPosition{State: implementation.RunStateRunning, Phase: implementation.RunPhaseDone}
		if next, stopPhase, err := implementation.StopRun(invalid, wantEvent, code); next != (implementation.RunPosition{}) || stopPhase != "" || !errors.Is(err, implementation.ErrInvalidPosition) {
			t.Errorf("%s/%s on invalid %v must be rejected: %v, %q, %v", wantEvent, code, invalid, next, stopPhase, err)
		}
	}
	for _, code := range []implementation.StopCode{"", "deadline", "BUDGET_LIMIT", "verification failed", "budget_exhausted", "succeeded"} {
		for _, event := range []implementation.RunEvent{block, exhaustBudget, fail} {
			next, stopPhase, err := implementation.StopRun(runningImplementing, event, code)
			assertStopRejected(t, runningImplementing, event, code, next, stopPhase, err)
		}
	}
}

func TestPhaseTransitionForwardChain(t *testing.T) {
	chain := []struct {
		event implementation.RunEvent
		want  implementation.RunPosition
	}{
		{start, runningPreparing}, {preparationReady, runningPlanning}, {planningAccepted, runningImplementing},
		{tasksComplete, runningIntegrating}, {integrationReady, runningTesting}, {finalProofAccepted, runningReviewing},
		{reviewAccepted, runningPublishingPR}, {prPublished, runningWaitingForCI}, {succeed, succeededDone},
	}
	position := queuedQueued
	for _, step := range chain {
		next, err := implementation.NextRunPosition(position, step.event)
		if err != nil || next != step.want {
			t.Fatalf("%v on %v: wanted %v, got %v, %v", step.event, position, step.want, next, err)
		}
		position = next
	}
	// No phase can be skipped: each forward event is legal only from its own phase.
	for index, step := range chain {
		for other, from := range stoppableRunPositions {
			if other == index {
				continue
			}
			if _, err := implementation.NextRunPosition(from, step.event); !errors.Is(err, implementation.ErrIllegalTransition) {
				t.Errorf("%v must not be legal from %v: %v", step.event, from, err)
			}
		}
	}
}

func TestPhaseTransitionStopKeepsFailingPhase(t *testing.T) {
	for _, from := range stoppableRunPositions {
		for _, stop := range []struct {
			event implementation.RunEvent
			code  implementation.StopCode
			want  implementation.RunPosition
		}{
			{block, implementation.StopVerificationFailed, blockedDone},
			{exhaustBudget, implementation.StopBudgetLimit, budgetExhaustedDone},
			{fail, implementation.StopInternalError, failedDone},
		} {
			next, stopPhase, err := implementation.StopRun(from, stop.event, stop.code)
			if err != nil || next != stop.want || next.Phase != implementation.RunPhaseDone || stopPhase != from.Phase {
				t.Errorf("%s/%s on %v: got %v, stop phase %q, %v", stop.event, stop.code, from, next, stopPhase, err)
			}
		}
	}
}

func assertRunPositionRejected(t *testing.T, from implementation.RunPosition, event implementation.RunEvent, next implementation.RunPosition, err, reason error) {
	t.Helper()
	var rejected *implementation.RunPositionError
	if next != (implementation.RunPosition{}) || !errors.As(err, &rejected) || rejected.From != from || rejected.Event != event || !errors.Is(err, reason) || rejected.Error() == "" {
		t.Errorf("%q on %v must be rejected with %v and no next position: %v, %v", event, from, reason, next, err)
	}
}

func assertStopRejected(t *testing.T, from implementation.RunPosition, event implementation.RunEvent, code implementation.StopCode, next implementation.RunPosition, stopPhase implementation.RunPhase, err error) {
	t.Helper()
	var rejected *implementation.StopCodeError
	if next != (implementation.RunPosition{}) || stopPhase != "" || !errors.As(err, &rejected) || rejected.Event != event || rejected.Code != code || rejected.Error() == "" {
		t.Errorf("%s/%s on %v must be rejected as a mismatched stop: %v, %q, %v", event, code, from, next, stopPhase, err)
	}
}
