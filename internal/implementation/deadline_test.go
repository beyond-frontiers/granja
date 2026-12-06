package implementation_test

import (
	"errors"
	"testing"
	"time"

	"granja/internal/implementation"
)

func at(value string) time.Time {
	parsed, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		panic(err)
	}
	return parsed
}

// Effective invocation deadline = min(started_at + phase limit, run deadline)
// (TASK-006 proposal §4, D9). Expected instants are hand-written.
func TestBudgetDeadlineEffective(t *testing.T) {
	runDeadline := at("2026-12-01T12:00:00Z")
	for _, c := range []struct {
		name         string
		startedAt    time.Time
		runDeadline  time.Time
		limitSeconds int64
		want         time.Time
	}{
		{"phase limit ends first", at("2026-12-01T10:00:00Z"), runDeadline, 1800, at("2026-12-01T10:30:00Z")},
		{"phase limit ends with the run", at("2026-12-01T10:00:00Z"), runDeadline, 7200, at("2026-12-01T12:00:00Z")},
		{"run deadline ends first", at("2026-12-01T10:00:00Z"), runDeadline, 9000, at("2026-12-01T12:00:00Z")},
		{"remaining run time is shorter than the phase limit", at("2026-12-01T11:50:00Z"), runDeadline, 1800, at("2026-12-01T12:00:00Z")},
		{"one second before the run deadline", at("2026-12-01T11:59:59Z"), runDeadline, 1, at("2026-12-01T12:00:00Z")},
		{"started after the run deadline", at("2026-12-01T12:30:00Z"), runDeadline, 60, at("2026-12-01T12:00:00Z")},
		{"sub-second start is kept", at("2026-12-01T10:00:00.5Z"), runDeadline, 60, at("2026-12-01T10:01:00.5Z")},
		{"largest phase limit does not overflow", at("2026-12-01T10:00:00Z"), runDeadline, maxSafeCents, at("2026-12-01T12:00:00Z")},
		{"largest phase limit against a far run deadline", at("2026-12-01T10:00:00Z"), at("9999-12-31T23:59:59Z"), maxSafeCents, at("9999-12-31T23:59:59Z")},
		{"start in another zone", at("2026-12-01T11:00:00+01:00"), runDeadline, 1800, at("2026-12-01T10:30:00Z")},
		{"run deadline in another zone", at("2026-12-01T10:00:00Z"), at("2026-12-01T11:00:00+01:00"), 7200, at("2026-12-01T10:00:00Z")},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := implementation.EffectiveDeadline(c.startedAt, c.runDeadline, c.limitSeconds)
			if err != nil || !got.Equal(c.want) || got.Location() != time.UTC {
				t.Errorf("EffectiveDeadline(%s, %s, %d) = %s, %v; want %s", c.startedAt, c.runDeadline, c.limitSeconds, got, err, c.want)
			}
		})
	}
}

func TestBudgetDeadlineRejectsInvalidPhaseLimit(t *testing.T) {
	for _, limit := range []int64{0, -1, maxSafeCents + 1} {
		got, err := implementation.EffectiveDeadline(at("2026-12-01T10:00:00Z"), at("2026-12-01T12:00:00Z"), limit)
		if !errors.Is(err, implementation.ErrInvalidPhaseLimit) || !got.IsZero() {
			t.Errorf("EffectiveDeadline(limit %d) = %s, %v; want ErrInvalidPhaseLimit", limit, got, err)
		}
	}
}
