package implementation_test

import (
	"errors"
	"fmt"
	"testing"

	"granja/internal/implementation"
)

var (
	runStates = []implementation.RunState{
		implementation.RunStateQueued, implementation.RunStateRunning, implementation.RunStateSucceeded,
		implementation.RunStateBlocked, implementation.RunStateBudgetExhausted, implementation.RunStateFailed,
	}
	runEvents = []implementation.RunEvent{
		implementation.RunEventStart, implementation.RunEventBlock, implementation.RunEventExhaustBudget, implementation.RunEventFail,
	}
	// Success proposals are not lifecycle events until final-acceptance guards exist.
	successProposals = []implementation.RunEvent{"succeed", "succeeded", "complete", "pass", "PASS", "success"}
)

// Every pair absent from this table must be rejected, including terminal
// self-transitions such as failed/fail and every success proposal.
var permittedRunTransitions = map[implementation.RunState]map[implementation.RunEvent]implementation.RunState{
	implementation.RunStateQueued: {
		implementation.RunEventStart:         implementation.RunStateRunning,
		implementation.RunEventBlock:         implementation.RunStateBlocked,
		implementation.RunEventExhaustBudget: implementation.RunStateBudgetExhausted,
		implementation.RunEventFail:          implementation.RunStateFailed,
	},
	implementation.RunStateRunning: {
		implementation.RunEventBlock:         implementation.RunStateBlocked,
		implementation.RunEventExhaustBudget: implementation.RunStateBudgetExhausted,
		implementation.RunEventFail:          implementation.RunStateFailed,
	},
}

func TestRunLifecycleMatrix(t *testing.T) {
	states := append([]implementation.RunState{"", "unknown", "QUEUED", " queued", "done"}, runStates...)
	events := append([]implementation.RunEvent{"", "unknown", "START", "start "}, runEvents...)
	events = append(events, successProposals...)
	for _, state := range states {
		for _, event := range events {
			t.Run(string(state)+"/"+string(event), func(t *testing.T) {
				next, err := implementation.NextRunState(state, event)
				if want, permitted := permittedRunTransitions[state][event]; permitted {
					if err != nil || next != want {
						t.Fatalf("wanted %q, got %q, %v", want, next, err)
					}
					return
				}
				assertRunTransitionRejected(t, state, event, next, err)
			})
		}
	}
}

func FuzzRunLifecycle(f *testing.F) {
	for _, state := range runStates {
		for _, event := range runEvents {
			f.Add(string(state), string(event))
		}
		f.Add(string(state), "succeed")
	}
	f.Add("", "")
	f.Fuzz(func(t *testing.T, state, event string) {
		next, err := implementation.NextRunState(implementation.RunState(state), implementation.RunEvent(event))
		again, againErr := implementation.NextRunState(implementation.RunState(state), implementation.RunEvent(event))
		if next != again || fmt.Sprint(err) != fmt.Sprint(againErr) {
			t.Fatalf("nondeterministic result: %q, %v then %q, %v", next, err, again, againErr)
		}
		if err != nil {
			assertRunTransitionRejected(t, implementation.RunState(state), implementation.RunEvent(event), next, err)
			return
		}
		if state != string(implementation.RunStateQueued) && state != string(implementation.RunStateRunning) {
			t.Fatalf("state %q accepted event %q", state, event)
		}
		switch next {
		case implementation.RunStateRunning, implementation.RunStateBlocked, implementation.RunStateBudgetExhausted, implementation.RunStateFailed:
		default:
			t.Fatalf("%q on %q produced %q", event, state, next)
		}
	})
}

func assertRunTransitionRejected(t *testing.T, state implementation.RunState, event implementation.RunEvent, next implementation.RunState, err error) {
	t.Helper()
	var rejected *implementation.RunTransitionError
	if next != "" || !errors.As(err, &rejected) || rejected.State != state || rejected.Event != event || rejected.Error() == "" {
		t.Fatalf("%q on %q must be rejected without a next state: %q, %v", event, state, next, err)
	}
}
