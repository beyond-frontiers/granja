package repository

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"granja/internal/implementation"
)

// staleRaceRounds is how many fresh runs each reclaim race runs per test run.
const staleRaceRounds = 8

// race starts both functions together, each on its own handle's repository with
// a bounded context, and fails the test instead of hanging if they do not return.
func race(t *testing.T, first, second func(ctx context.Context)) {
	t.Helper()
	start := make(chan struct{})
	done := make(chan struct{})
	var wg sync.WaitGroup
	for _, contender := range []func(ctx context.Context){first, second} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			<-start
			contender(ctx)
		}()
	}
	go func() { wg.Wait(); close(done) }()
	close(start)
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("the race did not finish within 30 s")
	}
}

// transitionVersion is the version of the run's transition recorded by command,
// or 0 when there is none.
func transitionVersion(t *testing.T, transitions []storedTransition, command string) int64 {
	t.Helper()
	var version int64
	for _, tr := range transitions {
		if tr.Command == command {
			if version != 0 {
				t.Fatalf("two %s transitions", command)
			}
			version = tr.Version
		}
	}
	return version
}

// Reclaim race (brief Feedback loop, proposal §5, §8 007e). Epoch path: an
// expired epoch-1 claim is taken over to epoch 2 while epoch 1 delivers a C5,
// each on its own handle. The takeover always commits; the report either
// commits before it or is refused with ErrStaleClaim, never after it (asserted
// by commit order on an independent handle). Attempt path (regression; closed
// by C5/C6's in-transaction attempt check, §1): attempt 1's C5 races the
// dispatcher's C6 that creates attempt 2; exactly one commits and no attempt-1
// report follows the C6.
func TestReconcileStaleReclaimRace(t *testing.T) {
	t.Run("epoch path", func(t *testing.T) {
		f := newBudgetFixture(t)
		reporter := f.repo(t, admissionDB(t, f.path, false))
		taker := f.repo(t, admissionDB(t, f.path, false))
		independent := admissionDB(t, f.path, false)
		reportedFirst := 0
		for round := range staleRaceRounds {
			run, x, stale := f.startedImplementer(t, fmt.Sprintf("epoch-race-%d", round), "")
			f.now = f.now.Add(time.Minute) // past the lease
			var reportOutcome *EventOutcome
			var reportErr, takeErr error
			race(t, func(ctx context.Context) {
				_, reportOutcome, reportErr = reporter.DeliverEvent(ctx, eventOf(stale, "report-1", reportOf(candidateX)))
			}, func(ctx context.Context) {
				_, _, takeErr = taker.TakeOverClaim(ctx, run.id, x.ID, "owner-2", dispatchLease)
			})
			if takeErr != nil {
				t.Fatalf("round %d: takeover: %v", round, takeErr)
			}
			transitions := readTransitions(t, independent, run.id)
			takenOver := transitionVersion(t, transitions, "TakeOverClaim")
			reported := transitionVersion(t, transitions, "ReportAttempt")
			attempt := storedAttemptByID(t, independent, run.id, x.ID)
			var rejected *EventRejectedError
			switch {
			case reportErr == nil:
				if reported == 0 || reportOutcome.Version != reported || reported >= takenOver || attempt.State != "reported" {
					t.Fatalf("round %d: the epoch-1 report committed at %d (transition %d) after the takeover at %d; attempt %s",
						round, reportOutcome.Version, reported, takenOver, attempt.State)
				}
				reportedFirst++
			case errors.As(reportErr, &rejected) && errors.Is(reportErr, implementation.ErrStaleClaim):
				if reported != 0 || attempt.State != "active" {
					t.Fatalf("round %d: refused report left a ReportAttempt transition at %d; attempt %s", round, reported, attempt.State)
				}
			default:
				t.Fatalf("round %d: report: %v", round, reportErr)
			}
			if claims := readClaims(t, independent, run.id); len(claims) != 2 || claims[1].Epoch != 2 || claims[1].ClaimedVersion != takenOver {
				t.Fatalf("round %d: claims %+v", round, claims)
			}
		}
		t.Logf("report committed before the takeover in %d of %d rounds", reportedFirst, staleRaceRounds)
	})

	t.Run("attempt path", func(t *testing.T) {
		f := newBudgetFixture(t)
		reporter := f.repo(t, admissionDB(t, f.path, false))
		supervisor := f.repo(t, admissionDB(t, f.path, false))
		independent := admissionDB(t, f.path, false)
		reportedFirst := 0
		for round := range staleRaceRounds {
			run, x, claim := f.startedImplementer(t, fmt.Sprintf("attempt-race-%d", round), "")
			var reportErr, failErr error
			race(t, func(ctx context.Context) {
				_, _, reportErr = reporter.DeliverEvent(ctx, eventOf(claim, "report-1", reportOf(candidateX)))
			}, func(ctx context.Context) {
				_, _, failErr = supervisor.DeliverEvent(ctx, eventOf(claim, "attempt_failed:"+x.ID, failureOf(AttemptCauseProcessExit)))
			})
			transitions := readTransitions(t, independent, run.id)
			reported := transitionVersion(t, transitions, "ReportAttempt")
			failed := transitionVersion(t, transitions, "FailAttempt")
			var transition *implementation.AttemptTransitionError
			switch {
			case reportErr == nil && errors.As(failErr, &transition):
				if reported == 0 || failed != 0 || storedAttemptByID(t, independent, run.id, x.ID).State != "reported" {
					t.Fatalf("round %d: report won, transitions report %d fail %d", round, reported, failed)
				}
				reportedFirst++
			case failErr == nil && errors.As(reportErr, &transition):
				if failed == 0 || reported != 0 || len(readStoredAttempts(t, independent, run.id)) != 2 {
					t.Fatalf("round %d: C6 won, transitions report %d fail %d", round, reported, failed)
				}
			default:
				t.Fatalf("round %d: report %v, C6 %v (transitions report %d fail %d)", round, reportErr, failErr, reported, failed)
			}
		}
		t.Logf("report committed before the C6 in %d of %d rounds", reportedFirst, staleRaceRounds)
	})
}
