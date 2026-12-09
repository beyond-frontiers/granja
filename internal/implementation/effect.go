package implementation

import "fmt"

// EffectKind is the external operation an effect intent records (TASK-007 D4):
// 007 owns start (created by Claim) and abort; publication is TASK-014's.
type EffectKind string

const (
	EffectKindStart EffectKind = "start"
	EffectKindAbort EffectKind = "abort"
)

// EffectState is an effect intent's state. intended and dispatched can change;
// succeeded, failed, cancelled and unknown are outcome states and never change.
type EffectState string

const (
	EffectStateIntended   EffectState = "intended"
	EffectStateDispatched EffectState = "dispatched"
	EffectStateSucceeded  EffectState = "succeeded"
	EffectStateFailed     EffectState = "failed"
	EffectStateCancelled  EffectState = "cancelled"
	EffectStateUnknown    EffectState = "unknown"
)

// EffectObservation is what an execution-environment connector reported for an
// operation (proposal §3, §3a). Commands pass observations, never target states.
type EffectObservation string

const (
	// EffectObservationRunning: start accepted, the agent process is running.
	EffectObservationRunning EffectObservation = "running"
	// EffectObservationExited: start accepted and the agent's whole process tree
	// has ended. It does not end the invocation; a drained relay does.
	EffectObservationExited EffectObservation = "exited"
	// EffectObservationRefused: for a start, never started and never will be
	// (final at the connector); for an abort, the kill is not confirmed and the
	// process may be alive.
	EffectObservationRefused EffectObservation = "refused"
	// EffectObservationGone: abort only; the process tree is verified gone, or
	// verified never to run.
	EffectObservationGone EffectObservation = "gone"
	// EffectObservationNotFound: start only; no agent was ever started for the
	// operation, so resending the same Start is safe. Nothing is written for it.
	EffectObservationNotFound EffectObservation = "not_found"
	// EffectObservationIndeterminate: the connector cannot establish the outcome
	// after its own bounded retries.
	EffectObservationIndeterminate EffectObservation = "indeterminate"
)

// EffectEvent moves an effect: Granja's write-ahead dispatch (committed before
// the connector call), a cancellation before dispatch (run stop or
// AbortInvocation), or a connector observation (Observed).
type EffectEvent string

const (
	EffectEventDispatch EffectEvent = "dispatch"
	EffectEventCancel   EffectEvent = "cancel"
)

// Observed is the effect event for a connector observation.
func Observed(observation EffectObservation) EffectEvent { return EffectEvent(observation) }

// EffectTransition is an accepted effect event. Stop, when set, is the run stop
// the same commit applies on a running run; it is the zero value otherwise.
type EffectTransition struct {
	Next EffectState
	Stop RunStopCause
}

// EffectTransitionError rejects an effect event. Reason is ErrTerminal for an
// outcome state, otherwise ErrIllegalTransition.
type EffectTransitionError struct {
	Kind   EffectKind
	From   EffectState
	Event  EffectEvent
	Reason error
}

func (e *EffectTransitionError) Error() string {
	return fmt.Sprintf("%s effect state %q rejects event %q: %v", e.Kind, e.From, e.Event, e.Reason)
}

func (e *EffectTransitionError) Unwrap() error { return e.Reason }

// NextEffectState applies one event to an effect of the given kind (proposal §3).
// A start not_found stays dispatched: the caller writes nothing and resends the
// same Start. An abort is never observed, so running, exited and not_found are
// illegal for it; its dispatched reconciliation resends Terminate instead.
func NextEffectState(kind EffectKind, state EffectState, event EffectEvent) (EffectTransition, error) {
	reject := func(reason error) (EffectTransition, error) {
		return EffectTransition{}, &EffectTransitionError{Kind: kind, From: state, Event: event, Reason: reason}
	}
	if kind != EffectKindStart && kind != EffectKindAbort {
		return reject(ErrIllegalTransition)
	}
	switch state {
	case EffectStateSucceeded, EffectStateFailed, EffectStateCancelled, EffectStateUnknown:
		return reject(ErrTerminal)
	case EffectStateIntended:
		switch {
		case event == EffectEventDispatch:
			return EffectTransition{Next: EffectStateDispatched}, nil
		case event == EffectEventCancel && kind == EffectKindStart:
			return EffectTransition{Next: EffectStateCancelled}, nil
		}
	case EffectStateDispatched:
		if transition, ok := nextDispatchedEffect(kind, EffectObservation(event)); ok {
			return transition, nil
		}
	}
	return reject(ErrIllegalTransition)
}

// nextDispatchedEffect maps a connector observation of a dispatched effect; ok is
// false when the observation is illegal for the kind.
func nextDispatchedEffect(kind EffectKind, observation EffectObservation) (transition EffectTransition, ok bool) {
	switch observation {
	case EffectObservationRunning, EffectObservationExited:
		if kind == EffectKindStart {
			return EffectTransition{Next: EffectStateSucceeded}, true
		}
	case EffectObservationRefused:
		if kind == EffectKindStart {
			return EffectTransition{Next: EffectStateFailed}, true // never started
		}
		return EffectTransition{Next: EffectStateFailed, Stop: unsafeRecoveryStop}, true // the process may be alive
	case EffectObservationGone:
		if kind == EffectKindAbort {
			return EffectTransition{Next: EffectStateSucceeded}, true
		}
	case EffectObservationNotFound:
		if kind == EffectKindStart {
			return EffectTransition{Next: EffectStateDispatched}, true
		}
	case EffectObservationIndeterminate:
		return EffectTransition{Next: EffectStateUnknown, Stop: unsafeRecoveryStop}, true
	}
	return EffectTransition{}, false
}
