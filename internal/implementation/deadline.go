package implementation

import (
	"errors"
	"time"
)

var (
	ErrInvalidPhaseLimit = errors.New("phase limit outside 1..9007199254740991 seconds")
	// ErrDeadlineNotReached: the run deadline has not passed, so it cannot expire yet.
	ErrDeadlineNotReached = errors.New("run deadline not reached")
)

// EffectiveDeadline is an invocation's deadline: min(startedAt + limitSeconds,
// runDeadline), so a phase limit never outlives the run (TASK-006 D9). The caller
// computes it once when the invocation begins and stores it. The result is UTC.
func EffectiveDeadline(startedAt, runDeadline time.Time, limitSeconds int64) (time.Time, error) {
	if limitSeconds < 1 || limitSeconds > maxSafeInteger {
		return time.Time{}, ErrInvalidPhaseLimit
	}
	// Whole seconds are added to Unix seconds, as Admit computes the run deadline:
	// a safe-integer limit would overflow time.Duration.
	phaseDeadline := time.Unix(startedAt.Unix()+limitSeconds, int64(startedAt.Nanosecond())).UTC()
	if phaseDeadline.Before(runDeadline) {
		return phaseDeadline, nil
	}
	return runDeadline.UTC(), nil
}
