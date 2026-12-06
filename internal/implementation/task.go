package implementation

import (
	"errors"
	"fmt"
)

// TaskState is one plan unit's progress. done and blocked are terminal.
type TaskState string

const (
	TaskStatePending      TaskState = "pending"
	TaskStateImplementing TaskState = "implementing"
	TaskStateTesting      TaskState = "testing"
	TaskStateIntegrating  TaskState = "integrating"
	TaskStateDone         TaskState = "done"
	TaskStateBlocked      TaskState = "blocked"
)

type TaskEvent string

const (
	TaskEventBeginImplementation    TaskEvent = "begin_implementation"
	TaskEventImplementationReported TaskEvent = "implementation_reported"
	TaskEventAttemptFailed          TaskEvent = "attempt_failed"
	TaskEventCheckPassed            TaskEvent = "task_check_passed"
	TaskEventCheckFailed            TaskEvent = "task_check_failed"
	TaskEventIntegrationAccepted    TaskEvent = "integration_accepted"
	// TaskEventBlock is only legal inside a run stop in the same commit.
	TaskEventBlock TaskEvent = "block"
)

var ErrAttemptOrdinal = errors.New("attempt ordinal outside 0..max_task_attempts")

// TaskTransitionError rejects a task event. Reason is ErrIllegalTransition,
// ErrTerminal or ErrAttemptOrdinal.
type TaskTransitionError struct {
	From   TaskState
	Event  TaskEvent
	Reason error
}

func (e *TaskTransitionError) Error() string {
	return fmt.Sprintf("task state %q rejects event %q: %v", e.From, e.Event, e.Reason)
}

func (e *TaskTransitionError) Unwrap() error { return e.Reason }

var taskTransitions = map[TaskState]map[TaskEvent]TaskState{
	TaskStatePending: {
		TaskEventBeginImplementation: TaskStateImplementing,
		TaskEventBlock:               TaskStateBlocked,
	},
	TaskStateImplementing: {
		TaskEventImplementationReported: TaskStateTesting,
		TaskEventAttemptFailed:          TaskStateImplementing,
		TaskEventBlock:                  TaskStateBlocked,
	},
	TaskStateTesting: {
		TaskEventCheckPassed: TaskStateIntegrating,
		TaskEventCheckFailed: TaskStateImplementing,
		TaskEventBlock:       TaskStateBlocked,
	},
	TaskStateIntegrating: {
		TaskEventIntegrationAccepted: TaskStateDone,
		TaskEventBlock:               TaskStateBlocked,
	},
}

// NextTaskState applies one event to a task. attemptOrdinal is the task's latest
// implementer attempt (0 before the first) and must lie in 0..maxTaskAttempts.
// A failed attempt or failed task check retries with a new attempt while the
// allowance lasts; the failure of the last allowed attempt blocks the task, and the
// caller must stop the run with budget_limit in the same commit.
func NextTaskState(state TaskState, event TaskEvent, attemptOrdinal, maxTaskAttempts int64) (TaskState, error) {
	if maxTaskAttempts < 1 || attemptOrdinal < 0 || attemptOrdinal > maxTaskAttempts {
		return "", &TaskTransitionError{From: state, Event: event, Reason: ErrAttemptOrdinal}
	}
	if state == TaskStateDone || state == TaskStateBlocked {
		return "", &TaskTransitionError{From: state, Event: event, Reason: ErrTerminal}
	}
	next, ok := taskTransitions[state][event]
	if !ok {
		return "", &TaskTransitionError{From: state, Event: event, Reason: ErrIllegalTransition}
	}
	if (event == TaskEventAttemptFailed || event == TaskEventCheckFailed) && attemptOrdinal == maxTaskAttempts {
		return TaskStateBlocked, nil
	}
	return next, nil
}

// AttemptState is one implementer invocation's state. Only active and reported
// attempts can change; the other four are terminal.
type AttemptState string

const (
	AttemptStateActive   AttemptState = "active"
	AttemptStateReported AttemptState = "reported"
	AttemptStateAccepted AttemptState = "accepted"
	AttemptStateRejected AttemptState = "rejected"
	AttemptStateFailed   AttemptState = "failed"
	AttemptStateRevoked  AttemptState = "revoked"
)

// AttemptEvent: report is the only worker-sourced event; Granja observes the rest.
type AttemptEvent string

const (
	AttemptEventReport AttemptEvent = "report"
	AttemptEventAccept AttemptEvent = "accept"
	AttemptEventReject AttemptEvent = "reject"
	AttemptEventFail   AttemptEvent = "fail"
	AttemptEventRevoke AttemptEvent = "revoke"
)

// AttemptTransitionError rejects an attempt event. Reason is ErrIllegalTransition or ErrTerminal.
type AttemptTransitionError struct {
	From   AttemptState
	Event  AttemptEvent
	Reason error
}

func (e *AttemptTransitionError) Error() string {
	return fmt.Sprintf("attempt state %q rejects event %q: %v", e.From, e.Event, e.Reason)
}

func (e *AttemptTransitionError) Unwrap() error { return e.Reason }

var attemptTransitions = map[AttemptState]map[AttemptEvent]AttemptState{
	AttemptStateActive: {
		AttemptEventReport: AttemptStateReported,
		AttemptEventFail:   AttemptStateFailed,
		AttemptEventRevoke: AttemptStateRevoked,
	},
	AttemptStateReported: {
		AttemptEventAccept: AttemptStateAccepted,
		AttemptEventReject: AttemptStateRejected,
		AttemptEventRevoke: AttemptStateRevoked,
	},
}

// NextAttemptState applies one event to an attempt; a rejection returns no state.
func NextAttemptState(state AttemptState, event AttemptEvent) (AttemptState, error) {
	switch state {
	case AttemptStateAccepted, AttemptStateRejected, AttemptStateFailed, AttemptStateRevoked:
		return "", &AttemptTransitionError{From: state, Event: event, Reason: ErrTerminal}
	}
	next, ok := attemptTransitions[state][event]
	if !ok {
		return "", &AttemptTransitionError{From: state, Event: event, Reason: ErrIllegalTransition}
	}
	return next, nil
}
