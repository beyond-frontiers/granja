package implementation

import (
	"errors"
	"time"
)

// ClaimState is a dispatch claim's state (TASK-007 proposal §2): the durable right
// of one dispatcher owner to drive one begun invocation. An active claim ends
// (EndClaim) or is revoked (takeover, run stop); neither changes again.
type ClaimState string

const (
	ClaimStateActive  ClaimState = "active"
	ClaimStateEnded   ClaimState = "ended"
	ClaimStateRevoked ClaimState = "revoked"
)

// ClaimEndCause is why a claim left active: one of the three causes of the
// end-cause precedence (ended) or one of the two revocations.
type ClaimEndCause string

const (
	ClaimEndAborted        ClaimEndCause = "aborted"
	ClaimEndStartFailed    ClaimEndCause = "start_failed"
	ClaimEndProcessEnded   ClaimEndCause = "process_ended"
	ClaimRevokedTakenOver  ClaimEndCause = "taken_over"
	ClaimRevokedRunStopped ClaimEndCause = "run_stopped"
)

// AttemptFailureCause is the cause the dispatcher's C6 names for an ended
// implementer invocation whose attempt is still active. The values are
// repository.AttemptEndCause values; this package cannot import that type.
type AttemptFailureCause string

const (
	AttemptFailureTimeout     AttemptFailureCause = "timeout"
	AttemptFailureProcessExit AttemptFailureCause = "process_exit"
)

var (
	ErrInvalidCapacity   = errors.New("claim capacity below 1 or load below 0")
	ErrFactoryAtCapacity = errors.New("factory at capacity: no agent slot is free")
	ErrRunBusy           = errors.New("run already has an active claim")
	// ErrStaleClaim: the presented (invocation, epoch) is not the invocation's
	// active claim (a taken-over epoch, an ended claim, or no claim at all).
	ErrStaleClaim = errors.New("claim is not the invocation's active claim")
	// ErrEffectsUnresolved: the invocation has an intended or dispatched effect,
	// so its end cannot be derived yet.
	ErrEffectsUnresolved = errors.New("invocation has an intended or dispatched effect")
	// ErrInvocationNotEnded: no rule of the end-cause precedence applies.
	ErrInvocationNotEnded    = errors.New("invocation has not ended")
	ErrInvalidEffectState    = errors.New("effect state is not intended, dispatched, succeeded, failed, cancelled or unknown")
	ErrAbortAlreadyRequested = errors.New("invocation already has an abort or a cancelled or failed start")
	ErrAttemptStillActive    = errors.New("implementer attempt is still active")
	ErrCallsOutstanding      = errors.New("invocation has a reserved paid call")
)

// AdmitClaim decides the factory capacity guard of Claim: load is the number of
// distinct invocations holding a slot, read inside the claim's writer
// transaction, and capacity is GRANJA_MAX_AGENTS. A claim is admitted only while
// load < capacity.
func AdmitClaim(load, capacity int64) error {
	if capacity < 1 || load < 0 {
		return ErrInvalidCapacity
	}
	if load >= capacity {
		return ErrFactoryAtCapacity
	}
	return nil
}

// LeaseExpired reports whether a lease has expired: the server clock is strictly
// after lease_expires_at. A lease is still valid at the instant it expires.
func LeaseExpired(now, leaseExpiresAt time.Time) bool {
	return now.After(leaseExpiresAt)
}

// InvocationEndFacts are the only inputs of the end-cause precedence: the
// invocation's effect states (Abort is "" when it has no abort) and whether its
// relay drained (the agent channel returned io.EOF and every message read was
// committed or rejected). No connector observation is an input: exited alone
// ends nothing.
type InvocationEndFacts struct {
	Start        EffectState
	Abort        EffectState
	RelayDrained bool
}

// InvocationEnd is the derived end: the claim's end cause and the cause of the
// dispatcher's C6 when the invocation is an implementer whose attempt is active.
type InvocationEnd struct {
	Claim   ClaimEndCause
	Attempt AttemptFailureCause
}

// DeriveInvocationEnd applies proposal §2's end-cause precedence, first match
// wins. It refuses while any effect is intended or dispatched, so it reads only
// outcome states, which never change, and the drained relay, which a truthful
// connector never takes back: every owner derives the same end.
func DeriveInvocationEnd(facts InvocationEndFacts) (InvocationEnd, error) {
	if !validEffectState(facts.Start) || (facts.Abort != "" && !validEffectState(facts.Abort)) {
		return InvocationEnd{}, ErrInvalidEffectState
	}
	if unresolvedEffect(facts.Start) || unresolvedEffect(facts.Abort) {
		return InvocationEnd{}, ErrEffectsUnresolved
	}
	switch {
	case facts.Abort == EffectStateSucceeded || facts.Start == EffectStateCancelled:
		return InvocationEnd{Claim: ClaimEndAborted, Attempt: AttemptFailureTimeout}, nil
	case facts.Start == EffectStateFailed:
		return InvocationEnd{Claim: ClaimEndStartFailed, Attempt: AttemptFailureProcessExit}, nil
	case facts.RelayDrained:
		return InvocationEnd{Claim: ClaimEndProcessEnded, Attempt: AttemptFailureProcessExit}, nil
	}
	return InvocationEnd{}, ErrInvocationNotEnded
}

func unresolvedEffect(state EffectState) bool {
	return state == EffectStateIntended || state == EffectStateDispatched
}

func validEffectState(state EffectState) bool {
	switch state {
	case EffectStateIntended, EffectStateDispatched, EffectStateSucceeded,
		EffectStateFailed, EffectStateCancelled, EffectStateUnknown:
		return true
	}
	return false
}
