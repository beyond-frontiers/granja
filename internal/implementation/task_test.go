package implementation_test

import (
	"errors"
	"testing"

	"granja/internal/implementation"
)

var (
	taskPending      = implementation.TaskStatePending
	taskImplementing = implementation.TaskStateImplementing
	taskTesting      = implementation.TaskStateTesting
	taskIntegrating  = implementation.TaskStateIntegrating
	taskDone         = implementation.TaskStateDone
	taskBlocked      = implementation.TaskStateBlocked
	allTaskStates    = []implementation.TaskState{taskPending, taskImplementing, taskTesting, taskIntegrating, taskDone, taskBlocked}

	beginImplementation    = implementation.TaskEventBeginImplementation
	implementationReported = implementation.TaskEventImplementationReported
	attemptFailed          = implementation.TaskEventAttemptFailed
	taskCheckPassed        = implementation.TaskEventCheckPassed
	taskCheckFailed        = implementation.TaskEventCheckFailed
	integrationAccepted    = implementation.TaskEventIntegrationAccepted
	taskBlock              = implementation.TaskEventBlock
	allTaskEvents          = []implementation.TaskEvent{beginImplementation, implementationReported, attemptFailed, taskCheckPassed, taskCheckFailed, integrationAccepted, taskBlock}

	attemptActive      = implementation.AttemptStateActive
	attemptReported    = implementation.AttemptStateReported
	attemptAccepted    = implementation.AttemptStateAccepted
	attemptRejected    = implementation.AttemptStateRejected
	attemptFailedState = implementation.AttemptStateFailed
	attemptRevoked     = implementation.AttemptStateRevoked
	allAttemptStates   = []implementation.AttemptState{attemptActive, attemptReported, attemptAccepted, attemptRejected, attemptFailedState, attemptRevoked}

	attemptReport    = implementation.AttemptEventReport
	attemptAccept    = implementation.AttemptEventAccept
	attemptReject    = implementation.AttemptEventReject
	attemptFail      = implementation.AttemptEventFail
	attemptRevoke    = implementation.AttemptEventRevoke
	allAttemptEvents = []implementation.AttemptEvent{attemptReport, attemptAccept, attemptReject, attemptFail, attemptRevoke}
)

type taskTransitionCase struct {
	from           implementation.TaskState
	event          implementation.TaskEvent
	attemptOrdinal int64
	maxAttempts    int64
	want           implementation.TaskState // empty: rejected
}

// Proposal §2.3 (D5): 10 legal pairs. attempt_failed and task_check_failed depend on
// the attempt ordinal, so each has one case below and one at the limit.
var legalTaskTransitions = []taskTransitionCase{
	{taskPending, beginImplementation, 0, 3, taskImplementing},
	{taskImplementing, implementationReported, 1, 3, taskTesting},
	{taskImplementing, attemptFailed, 2, 3, taskImplementing},
	{taskImplementing, attemptFailed, 3, 3, taskBlocked},
	{taskTesting, taskCheckPassed, 1, 3, taskIntegrating},
	{taskTesting, taskCheckFailed, 2, 3, taskImplementing},
	{taskTesting, taskCheckFailed, 3, 3, taskBlocked},
	{taskIntegrating, integrationAccepted, 1, 3, taskDone},
	{taskPending, taskBlock, 0, 3, taskBlocked},
	{taskImplementing, taskBlock, 1, 3, taskBlocked},
	{taskTesting, taskBlock, 1, 3, taskBlocked},
	{taskIntegrating, taskBlock, 1, 3, taskBlocked},
}

func TestTaskTransitionTable(t *testing.T) {
	legal := make(map[implementation.TaskState]map[implementation.TaskEvent]bool)
	for _, c := range legalTaskTransitions {
		if legal[c.from] == nil {
			legal[c.from] = make(map[implementation.TaskEvent]bool)
		}
		legal[c.from][c.event] = true
	}
	cases := append([]taskTransitionCase(nil), legalTaskTransitions...)
	for _, from := range allTaskStates {
		for _, event := range allTaskEvents {
			if !legal[from][event] {
				cases = append(cases, taskTransitionCase{from, event, 1, 3, ""})
			}
		}
	}
	covered := make(map[[2]string]bool)
	legalPairs := make(map[[2]string]bool)
	for _, c := range cases {
		pair := [2]string{string(c.from), string(c.event)}
		covered[pair] = true
		next, err := implementation.NextTaskState(c.from, c.event, c.attemptOrdinal, c.maxAttempts)
		if c.want != "" {
			legalPairs[pair] = true
			if err != nil || next != c.want {
				t.Errorf("%s on %s at attempt %d/%d: wanted %s, got %q, %v", c.event, c.from, c.attemptOrdinal, c.maxAttempts, c.want, next, err)
			}
			continue
		}
		wantReason := implementation.ErrIllegalTransition
		if c.from == taskDone || c.from == taskBlocked {
			wantReason = implementation.ErrTerminal
		}
		assertTaskRejected(t, c.from, c.event, next, err, wantReason)
	}
	if len(cases) != 44 || len(covered) != 6*7 || len(legalPairs) != 10 {
		t.Fatalf("ran %d cases over %d distinct pairs (%d legal); want 44 cases, 42 pairs, 10 legal", len(cases), len(covered), len(legalPairs))
	}
}

func TestTaskTransitionTerminalStates(t *testing.T) {
	for _, from := range []implementation.TaskState{taskDone, taskBlocked} {
		for _, event := range append([]implementation.TaskEvent{"", "PASS", "reopen"}, allTaskEvents...) {
			next, err := implementation.NextTaskState(from, event, 1, 3)
			assertTaskRejected(t, from, event, next, err, implementation.ErrTerminal)
		}
	}
}

func TestTaskTransitionAttemptLimit(t *testing.T) {
	for _, c := range []taskTransitionCase{
		{taskImplementing, attemptFailed, 1, 1, taskBlocked},
		{taskTesting, taskCheckFailed, 1, 1, taskBlocked},
		{taskImplementing, attemptFailed, 1, 2, taskImplementing},
		{taskTesting, taskCheckFailed, 1, 2, taskImplementing},
		// The last allowed attempt may still succeed.
		{taskImplementing, implementationReported, 3, 3, taskTesting},
		{taskTesting, taskCheckPassed, 3, 3, taskIntegrating},
		{taskIntegrating, integrationAccepted, 3, 3, taskDone},
		{taskPending, beginImplementation, 0, 1, taskImplementing},
	} {
		next, err := implementation.NextTaskState(c.from, c.event, c.attemptOrdinal, c.maxAttempts)
		if err != nil || next != c.want {
			t.Errorf("%s on %s at attempt %d/%d: wanted %s, got %q, %v", c.event, c.from, c.attemptOrdinal, c.maxAttempts, c.want, next, err)
		}
	}
}

// The contract bounds the attempt counter to 0..max_task_attempts and
// max_task_attempts to at least 1; values outside that range are rejected.
func TestTaskTransitionRejectsInvalidAttemptOrdinal(t *testing.T) {
	for _, c := range []taskTransitionCase{
		{taskImplementing, attemptFailed, 4, 3, ""},
		{taskTesting, taskCheckFailed, 4, 3, ""},
		{taskImplementing, attemptFailed, -1, 3, ""},
		{taskPending, beginImplementation, 0, 0, ""},
		{taskImplementing, implementationReported, 1, 0, ""},
	} {
		next, err := implementation.NextTaskState(c.from, c.event, c.attemptOrdinal, c.maxAttempts)
		assertTaskRejected(t, c.from, c.event, next, err, implementation.ErrAttemptOrdinal)
	}
}

func TestTaskTransitionUnknownStateAndEvent(t *testing.T) {
	for _, c := range []taskTransitionCase{
		{"", beginImplementation, 0, 3, ""},
		{"PENDING", beginImplementation, 0, 3, ""},
		{"accepted", integrationAccepted, 1, 3, ""},
		{taskImplementing, "", 1, 3, ""},
		{taskTesting, "PASS", 1, 3, ""},
		{taskIntegrating, "done", 1, 3, ""},
	} {
		next, err := implementation.NextTaskState(c.from, c.event, c.attemptOrdinal, c.maxAttempts)
		assertTaskRejected(t, c.from, c.event, next, err, implementation.ErrIllegalTransition)
	}
}

// Proposal §2.4 (D6): 6 legal pairs.
var permittedAttemptTransitions = map[implementation.AttemptState]map[implementation.AttemptEvent]implementation.AttemptState{
	attemptActive:   {attemptReport: attemptReported, attemptFail: attemptFailedState, attemptRevoke: attemptRevoked},
	attemptReported: {attemptAccept: attemptAccepted, attemptReject: attemptRejected, attemptRevoke: attemptRevoked},
}

func TestAttemptTransitionTable(t *testing.T) {
	pairs, legal := 0, 0
	covered := make(map[[2]string]bool)
	for _, from := range allAttemptStates {
		for _, event := range allAttemptEvents {
			if pair := [2]string{string(from), string(event)}; !covered[pair] {
				covered[pair] = true
				pairs++
			}
			next, err := implementation.NextAttemptState(from, event)
			if want, permitted := permittedAttemptTransitions[from][event]; permitted {
				legal++
				if err != nil || next != want {
					t.Errorf("%s on %s: wanted %s, got %q, %v", event, from, want, next, err)
				}
				continue
			}
			wantReason := implementation.ErrIllegalTransition
			if from != attemptActive && from != attemptReported {
				wantReason = implementation.ErrTerminal
			}
			assertAttemptRejected(t, from, event, next, err, wantReason)
		}
	}
	if pairs != 6*5 || legal != 6 {
		t.Fatalf("covered %d distinct pairs with %d legal; want 30 and 6", pairs, legal)
	}
}

func TestAttemptTransitionTerminalStates(t *testing.T) {
	for _, from := range []implementation.AttemptState{attemptAccepted, attemptRejected, attemptFailedState, attemptRevoked} {
		for _, event := range append([]implementation.AttemptEvent{"", "PASS", "reopen"}, allAttemptEvents...) {
			next, err := implementation.NextAttemptState(from, event)
			assertAttemptRejected(t, from, event, next, err, implementation.ErrTerminal)
		}
	}
	for _, c := range []struct {
		from  implementation.AttemptState
		event implementation.AttemptEvent
	}{{"", attemptReport}, {"ACTIVE", attemptReport}, {attemptActive, "PASS"}, {attemptReported, "succeed"}} {
		next, err := implementation.NextAttemptState(c.from, c.event)
		assertAttemptRejected(t, c.from, c.event, next, err, implementation.ErrIllegalTransition)
	}
}

func assertTaskRejected(t *testing.T, from implementation.TaskState, event implementation.TaskEvent, next implementation.TaskState, err, reason error) {
	t.Helper()
	var rejected *implementation.TaskTransitionError
	if next != "" || !errors.As(err, &rejected) || rejected.From != from || rejected.Event != event || !errors.Is(err, reason) || rejected.Error() == "" {
		t.Errorf("%q on %q must be rejected with %v and no next state: %q, %v", event, from, reason, next, err)
	}
}

func assertAttemptRejected(t *testing.T, from implementation.AttemptState, event implementation.AttemptEvent, next implementation.AttemptState, err, reason error) {
	t.Helper()
	var rejected *implementation.AttemptTransitionError
	if next != "" || !errors.As(err, &rejected) || rejected.From != from || rejected.Event != event || !errors.Is(err, reason) || rejected.Error() == "" {
		t.Errorf("%q on %q must be rejected with %v and no next state: %q, %v", event, from, reason, next, err)
	}
}
