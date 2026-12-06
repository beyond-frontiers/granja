package implementation

import "fmt"

// RunState is a run's lifecycle state. The last four states are terminal.
type RunState string

const (
	RunStateQueued          RunState = "queued"
	RunStateRunning         RunState = "running"
	RunStateSucceeded       RunState = "succeeded"
	RunStateBlocked         RunState = "blocked"
	RunStateBudgetExhausted RunState = "budget_exhausted"
	RunStateFailed          RunState = "failed"
)

// RunEvent asks the lifecycle to move a run; callers cannot name a target state.
type RunEvent string

const (
	RunEventStart         RunEvent = "start"
	RunEventBlock         RunEvent = "block"
	RunEventExhaustBudget RunEvent = "exhaust_budget"
	RunEventFail          RunEvent = "fail"
)

// RunTransitionError rejects an event that the run's current state does not permit.
type RunTransitionError struct {
	State RunState
	Event RunEvent
}

func (e *RunTransitionError) Error() string {
	return fmt.Sprintf("run state %q does not permit event %q", e.State, e.Event)
}

// NextRunState applies one event to a run state. A queued run may start, and a
// queued or running run may stop as blocked, budget_exhausted or failed. Terminal
// and unknown states reject every event, and a rejection returns no next state.
//
// No event yields succeeded: success needs final-acceptance guards that do not
// exist yet. Repeated events are rejected rather than deduplicated; durable
// deduplication, authority and evidence checks belong to the caller's commit.
func NextRunState(state RunState, event RunEvent) (RunState, error) {
	if state == RunStateQueued || state == RunStateRunning {
		switch event {
		case RunEventStart:
			if state == RunStateQueued {
				return RunStateRunning, nil
			}
		case RunEventBlock:
			return RunStateBlocked, nil
		case RunEventExhaustBudget:
			return RunStateBudgetExhausted, nil
		case RunEventFail:
			return RunStateFailed, nil
		}
	}
	return "", &RunTransitionError{State: state, Event: event}
}
