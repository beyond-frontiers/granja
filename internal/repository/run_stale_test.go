package repository

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"granja/internal/implementation"
)

// Stale workers (TASK-007 proposal §5, §8 007e, D5, D11): once an invocation is
// reclaimed — taken over to epoch 2, or failed into attempt 2 — nothing its
// previous owner or attempt presents commits. Expected values are written by
// hand: the lease λ is 30 s from claimTime, so claimLeaseExpiry is the last
// instant it holds.

// countingProvider is a provider function that records whether Call ran it.
type countingProvider struct {
	mu    sync.Mutex
	calls int
}

func (p *countingProvider) paid(context.Context) (ProviderUsage, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls++
	return ProviderUsage{Known: true, Cents: 1}, nil
}

func (p *countingProvider) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls
}

// requirePaidCallRefused runs call through Call and requires it refused with
// want before the provider runs, writing nothing.
func (r *taskRun) requirePaidCallRefused(t *testing.T, call PaidCall, want error) {
	t.Helper()
	before := snapshotStale(t, r.f.db, r.id)
	provider := &countingProvider{}
	control, err := r.repo.Call(admissionContext(t), r.id, call, provider.paid)
	if control != nil || !errors.Is(err, want) {
		t.Fatalf("paid call %s with epoch %d: want %v; got control=%v error=%v", call.CallID, call.ClaimEpoch, want, control != nil, err)
	}
	if provider.count() != 0 {
		t.Fatalf("paid call %s with epoch %d: the provider ran %d times", call.CallID, call.ClaimEpoch, provider.count())
	}
	requireStaleUnchanged(t, r.f.db, r.id, before)
}

// staleSnapshot is everything a refused stale write must leave as it was: the
// run, its claims and effects, its events and evidence, and its spend.
type staleSnapshot struct {
	Events eventSnapshot
	Spend  spendSnapshot
}

func snapshotStale(t *testing.T, db *sql.DB, runID string) staleSnapshot {
	t.Helper()
	return staleSnapshot{snapshotEvents(t, db, runID), snapshotSpend(t, db, runID)}
}

func requireStaleUnchanged(t *testing.T, db *sql.DB, runID string, before staleSnapshot) {
	t.Helper()
	if after := snapshotStale(t, db, runID); !reflect.DeepEqual(after, before) {
		t.Fatalf("a stale write changed stored state:\nbefore %+v\nafter  %+v", before, after)
	}
}

// The paid-call fence (D11): once an invocation has a claim, a reservation must
// present the active claim's epoch, and that claim's lease must not have expired
// (still valid at the expiry instant). A never-claimed invocation keeps 006's
// behaviour, and settlements stay unfenced. A refused call never runs the
// provider and writes nothing.
func TestReconcileStaleReserve(t *testing.T) {
	t.Run("never claimed", func(t *testing.T) {
		f := newBudgetFixture(t)
		run, x := f.spendRun(t, "never-claimed", "")
		run.reserve(t, PaidCall{InvocationID: x.ID, CallID: "call-1", MaxCents: 10})
		if spend := readSpend(t, f.db, run.id); len(spend) != 1 || spend[0].State != "reserved" {
			t.Fatalf("spend: %+v", spend)
		}
	})

	t.Run("active claim", func(t *testing.T) {
		f := newBudgetFixture(t)
		run, x, claim := f.startedImplementer(t, "active-claim", "")
		run.requirePaidCallRefused(t, PaidCall{InvocationID: x.ID, CallID: "call-0", MaxCents: 10}, implementation.ErrStaleClaim)
		run.requirePaidCallRefused(t, PaidCall{InvocationID: x.ID, CallID: "call-2", MaxCents: 10, ClaimEpoch: 2}, implementation.ErrStaleClaim)
		run.reserve(t, PaidCall{InvocationID: x.ID, CallID: "call-1", MaxCents: 10, ClaimEpoch: claim.Epoch})
	})

	t.Run("at the lease expiry", func(t *testing.T) {
		f := newBudgetFixture(t)
		run, x, _ := f.startedImplementer(t, "lease-instant", "")
		f.now = mustParseTime(t, claimLeaseExpiry)
		run.reserve(t, PaidCall{InvocationID: x.ID, CallID: "call-1", MaxCents: 10, ClaimEpoch: 1})
	})

	t.Run("expired lease", func(t *testing.T) {
		f := newBudgetFixture(t)
		run, x, _ := f.startedImplementer(t, "lease-expired", "")
		run.reserve(t, PaidCall{InvocationID: x.ID, CallID: "call-1", MaxCents: 10, ClaimEpoch: 1})
		f.now = mustParseTime(t, claimLeaseExpiry).Add(time.Nanosecond)
		run.requirePaidCallRefused(t, PaidCall{InvocationID: x.ID, CallID: "call-2", MaxCents: 10, ClaimEpoch: 1}, ErrLeaseExpired)
		run.settleKnown(t, x.ID, "call-1", 4)
	})

	t.Run("taken over", func(t *testing.T) {
		f := newBudgetFixture(t)
		run, x, _ := f.startedImplementer(t, "taken-over", "")
		f.now = mustParseTime(t, claimLeaseExpiry).Add(time.Nanosecond)
		taken := run.takeOver(t, x.ID, "owner-2")
		run.requirePaidCallRefused(t, PaidCall{InvocationID: x.ID, CallID: "call-1", MaxCents: 10, ClaimEpoch: 1}, implementation.ErrStaleClaim)
		run.reserve(t, PaidCall{InvocationID: x.ID, CallID: "call-1", MaxCents: 10, ClaimEpoch: taken.Epoch})
	})

	t.Run("ended claim", func(t *testing.T) {
		f := newBudgetFixture(t)
		run := f.planningClaimRun(t, "ended-claim")
		claim := run.started(t, claimRequest("plan-1", "owner-1"))
		run.endClaim(t, claim.Fence(), true)
		run.requirePaidCallRefused(t, PaidCall{InvocationID: "plan-1", CallID: "call-1", MaxCents: 10, ClaimEpoch: 1}, implementation.ErrStaleClaim)
	})
}

// An old database (001–011, a running run with a begun, never-claimed
// implementer invocation): reserve reads implementation_claims, so before 012 it
// fails and changes nothing; after the migrations the never-claimed invocation
// reserves with no epoch, as in 006.
func TestReconcileStaleReserveOldDatabase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pre-012.db")
	db := admissionDB(t, path, false)
	for _, file := range migrationFiles(t) {
		if filepath.Base(file) >= "012" {
			continue
		}
		content, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		execFixture(t, db, string(content))
	}
	f := &runControlFixture{path: path, db: db, now: admissionTime()}
	f.profiles = profileRegistry(t, db, profileConfig("revision-1"))
	publishProfile(t, f.profiles, admissionPolicy())
	f.control = f.repo(t, db)
	run, x := f.spendRun(t, "old-running", "")
	before := readStoredControl(t, db, run.id)
	_, err := f.control.reserve(admissionContext(t), run.id, PaidCall{InvocationID: x.ID, CallID: "call-1", MaxCents: 10})
	if err == nil || !strings.Contains(err.Error(), "implementation_claims") {
		t.Fatalf("reserve before 012: %v", err)
	}
	requireUnchanged(t, db, run.id, before)
	if spend := readSpend(t, db, run.id); len(spend) != 0 {
		t.Fatalf("spend before 012: %+v", spend)
	}
	if err := RunMigrations(admissionContext(t), db, "../../migrations"); err != nil {
		t.Fatal(err)
	}
	requireUnchanged(t, db, run.id, before)
	run.reserve(t, PaidCall{InvocationID: x.ID, CallID: "call-1", MaxCents: 10})
}

// requireStaleWritesRefused presents fence, which is no longer the invocation's
// active claim, to every claim-scoped write — a relayed C5 and C17, the
// dispatcher's C6, a lease renewal, a dispatch and an outcome record, an abort,
// a claim end and a paid call — and requires each refused with want (the paid
// call with wantPaid) and nothing stored to change. Its event IDs are new ones:
// a stored identity replays before any fence (D5).
func requireStaleWritesRefused(t *testing.T, run *taskRun, fence ClaimFence, startOp string, want, wantPaid error) {
	t.Helper()
	ctx := admissionContext(t)
	event := func(eventID string, payload EventPayload) EventRequest {
		return EventRequest{RunID: fence.RunID, InvocationID: fence.InvocationID, Epoch: fence.Epoch, EventID: eventID, Payload: payload}
	}
	writes := []struct {
		name  string
		write func() error
	}{
		{"relayed C5", func() error {
			_, _, err := run.repo.DeliverEvent(ctx, event("stale-report", reportOf(candidateX)))
			return err
		}},
		{"relayed C17", func() error {
			_, _, err := run.repo.DeliverEvent(ctx, event("stale-evidence", evidenceOf(taskCheckEvidence("U1", candidateX, "pass", "C1"))))
			return err
		}},
		{"dispatcher C6", func() error {
			_, _, err := run.repo.DeliverEvent(ctx, event("stale-failure", failureOf(AttemptCauseProcessExit)))
			return err
		}},
		{"RenewClaim", func() error {
			_, err := run.repo.RenewClaim(ctx, fence, dispatchLease)
			return err
		}},
		{"RecordDispatch", func() error {
			_, err := run.repo.RecordDispatch(ctx, fence, startOp)
			return err
		}},
		{"RecordEffectOutcome", func() error {
			_, err := run.repo.RecordEffectOutcome(ctx, fence, startOp, implementation.EffectObservationExited, "env-stale")
			return err
		}},
		{"AbortInvocation", func() error {
			_, err := run.repo.AbortInvocation(ctx, fence)
			return err
		}},
		{"EndClaim", func() error {
			_, err := run.repo.EndClaim(ctx, fence, true)
			return err
		}},
	}
	for _, w := range writes {
		before := snapshotStale(t, run.f.db, run.id)
		if err := w.write(); !errors.Is(err, want) {
			t.Fatalf("stale %s with epoch %d: want %v; got %v", w.name, fence.Epoch, want, err)
		}
		requireStaleUnchanged(t, run.f.db, run.id, before)
	}
	run.requirePaidCallRefused(t, PaidCall{InvocationID: fence.InvocationID, CallID: "stale-call", MaxCents: 10, ClaimEpoch: fence.Epoch}, wantPaid)
}

// Stale worker (brief Feedback loop): attempt 1's invocation X is claimed and
// started by owner-1 (epoch 1). After its lease expires the claim is taken over
// to epoch 2 — by another owner, or by owner-1 itself, so only the epoch tells
// them apart. Every write presenting epoch 1 is refused and nothing changes; the
// invocation keeps one start effect and one operation ID. Epoch 2 then fails
// attempt 1 (C6) into attempt 2 and ends the claim, after which nothing
// presenting attempt 1's invocation commits under either epoch (the C6's own
// event ID presented with epoch 1 only replays its stored outcome), and the
// trusted C5 path refuses attempt 1 too. By commit order, every transition
// after the takeover is epoch 2's.
func TestReconcileStaleWorker(t *testing.T) {
	for _, c := range []struct{ name, newOwner string }{{"another owner", "owner-2"}, {"same owner", "owner-1"}} {
		t.Run(c.name, func(t *testing.T) {
			f := newBudgetFixture(t)
			run, x, stale := f.startedImplementer(t, "stale-worker", "")
			f.now = mustParseTime(t, claimLeaseExpiry).Add(time.Nanosecond)
			current := run.takeOver(t, x.ID, c.newOwner)
			takenOverAt := run.version
			if current.Epoch != 2 || current.StartOperationID != stale.StartOperationID {
				t.Fatalf("takeover: epoch %d, start operation %s; want 2, %s", current.Epoch, current.StartOperationID, stale.StartOperationID)
			}
			if effects := readEffects(t, f.db, run.id); len(effects) != 1 || effects[0].Kind != "start" ||
				effects[0].OperationID != stale.StartOperationID || effects[0].State != "succeeded" {
				t.Fatalf("effects after the takeover: %+v", effects)
			}

			requireStaleWritesRefused(t, run, stale.Fence(), stale.StartOperationID, implementation.ErrStaleClaim, implementation.ErrStaleClaim)

			outcome := run.deliver(t, eventOf(current, "attempt_failed:"+x.ID, failureOf(AttemptCauseProcessExit)))
			if outcome.Successor == nil || outcome.Successor.Ordinal != 2 {
				t.Fatalf("C6 outcome: %+v", outcome)
			}
			run.endClaim(t, current.Fence(), true)
			run.redeliver(t, eventOf(stale, "attempt_failed:"+x.ID, failureOf(AttemptCauseProcessExit)), outcome)
			for _, fence := range []ClaimFence{stale.Fence(), current.Fence()} {
				requireStaleWritesRefused(t, run, fence, stale.StartOperationID, implementation.ErrStaleClaim, ErrAttemptNotActive)
			}
			before := snapshotStale(t, f.db, run.id)
			_, err := run.repo.ReportAttempt(admissionContext(t), run.id, run.version, x.ID, candidateX)
			var transition *implementation.AttemptTransitionError
			if !errors.As(err, &transition) {
				t.Fatalf("trusted C5 for attempt 1 after attempt 2: %v", err)
			}
			requireStaleUnchanged(t, f.db, run.id, before)

			var after []string
			for _, tr := range readTransitions(t, f.db, run.id) {
				if tr.Version >= takenOverAt {
					after = append(after, tr.Command)
				}
			}
			if want := []string{"TakeOverClaim", "FailAttempt", "EndClaim"}; !reflect.DeepEqual(after, want) {
				t.Fatalf("transitions from the takeover on: got %v; want %v", after, want)
			}
			if attempts := readStoredAttempts(t, f.db, run.id); len(attempts) != 2 || attempts[0].State != "failed" ||
				attempts[1].ID != outcome.Successor.ID || attempts[1].State != "active" {
				t.Fatalf("attempts: %+v", attempts)
			}
		})
	}
}
