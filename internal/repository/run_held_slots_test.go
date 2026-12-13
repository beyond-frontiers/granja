package repository

import (
	"errors"
	"reflect"
	"sort"
	"testing"
	"time"

	"granja/internal/implementation"
)

// heldSlotsAt reads the held-slot rows and the factory load in one transaction.
func heldSlotsAt(t *testing.T, f *runControlFixture) ([]heldSlot, int64) {
	t.Helper()
	ctx := admissionContext(t)
	tx, err := f.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback() }()
	slots, err := heldSlots(ctx, tx)
	if err != nil {
		t.Fatalf("held slots: %v", err)
	}
	load, err := factoryLoad(ctx, tx)
	if err != nil {
		t.Fatalf("factory load: %v", err)
	}
	return slots, load
}

// requireHeldSlots checks the rows (ordered by run and invocation ID) against the
// expected keys, and the load against their number.
func requireHeldSlots(t *testing.T, f *runControlFixture, step string, want ...heldSlot) {
	t.Helper()
	want = append([]heldSlot{}, want...)
	sort.Slice(want, func(i, j int) bool {
		if want[i].runID != want[j].runID {
			return want[i].runID < want[j].runID
		}
		return want[i].invocationID < want[j].invocationID
	})
	slots, load := heldSlotsAt(t, f)
	if (len(slots) > 0 || len(want) > 0) && !reflect.DeepEqual(slots, want) {
		t.Fatalf("%s: held slots\n got %+v\nwant %+v", step, slots, want)
	}
	if load != int64(len(want)) {
		t.Fatalf("%s: factory load %d, want %d", step, load, len(want))
	}
}

func runState(t *testing.T, f *runControlFixture, runID string) string {
	t.Helper()
	var state string
	if err := f.db.QueryRowContext(admissionContext(t), `SELECT state FROM implementation_runs WHERE id = ?`, runID).Scan(&state); err != nil {
		t.Fatalf("read run state: %v", err)
	}
	return state
}

// probeClaim is TestClaimCapacityCounting's probe step (claimableAt) returning the
// probe run's ID.
func probeClaim(t *testing.T, f *runControlFixture, key string, capacity int64) (string, error) {
	t.Helper()
	run := f.planningClaimRun(t, key)
	request := claimRequest("plan-1", "owner-probe")
	request.Capacity = capacity
	control, _, err := run.repo.Claim(admissionContext(t), run.id, request)
	if err != nil {
		return run.id, err
	}
	run.accept(t, control, nil, "probe claim")
	return run.id, nil
}

// The held-slot rows are the invocations factoryLoad counts: after every step of
// TestClaimCapacityCounting's scenario they are exactly the expected invocations,
// and their number is the load Claim admits against (D2, D14).
func TestHeldSlots(t *testing.T) {
	t.Run("empty database", func(t *testing.T) {
		requireHeldSlots(t, newBudgetFixture(t), "no runs")
	})

	stopped := func(t *testing.T, f *runControlFixture, run *taskRun) effectRow {
		t.Helper()
		run.stop(t, RunStopRequest{Event: "block", Code: "out_of_scope", Message: "x"})
		if state := runState(t, f, run.id); state != string(implementation.RunStateBlocked) {
			t.Fatalf("stopped run is %q, want blocked (terminal)", state)
		}
		abort, ok := abortOf(t, f.db, run.id, "plan-1")
		if !ok {
			t.Fatal("stop created no abort")
		}
		return abort
	}
	shutdown := func(t *testing.T, f *runControlFixture, abort effectRow, steps ...implementation.EffectEvent) {
		t.Helper()
		for _, step := range steps {
			if err := f.control.RecordShutdown(admissionContext(t), abort.OperationID, step); err != nil {
				t.Fatalf("shutdown %s: %v", step, err)
			}
		}
	}
	dispatch := implementation.EffectEventDispatch
	cases := []struct {
		name  string
		build func(t *testing.T, f *runControlFixture, run *taskRun, claim *DispatchClaim)
		slots int64 // slots run A holds: TestClaimCapacityCounting's expected numbers
	}{
		{"active claim", func(*testing.T, *runControlFixture, *taskRun, *DispatchClaim) {}, 1},
		{"active claim with a pending abort counts once", func(t *testing.T, f *runControlFixture, run *taskRun, claim *DispatchClaim) {
			run.abortInvocation(t, claim.Fence())
		}, 1},
		{"pending abort after a takeover counts once", func(t *testing.T, f *runControlFixture, run *taskRun, claim *DispatchClaim) {
			run.abortInvocation(t, claim.Fence())
			f.now = f.now.Add(time.Minute)
			run.takeOver(t, "plan-1", "owner-2")
		}, 1},
		{"ended claim", func(t *testing.T, f *runControlFixture, run *taskRun, claim *DispatchClaim) {
			run.endClaim(t, claim.Fence(), true)
		}, 0},
		{"stopped, abort intended", func(t *testing.T, f *runControlFixture, run *taskRun, claim *DispatchClaim) {
			stopped(t, f, run)
		}, 1},
		{"stopped, abort dispatched", func(t *testing.T, f *runControlFixture, run *taskRun, claim *DispatchClaim) {
			shutdown(t, f, stopped(t, f, run), dispatch)
		}, 1},
		{"stopped, abort failed", func(t *testing.T, f *runControlFixture, run *taskRun, claim *DispatchClaim) {
			shutdown(t, f, stopped(t, f, run), dispatch, implementation.Observed(implementation.EffectObservationRefused))
		}, 1},
		{"stopped, abort unknown", func(t *testing.T, f *runControlFixture, run *taskRun, claim *DispatchClaim) {
			shutdown(t, f, stopped(t, f, run), dispatch, implementation.Observed(implementation.EffectObservationIndeterminate))
		}, 1},
		{"stopped, abort succeeded", func(t *testing.T, f *runControlFixture, run *taskRun, claim *DispatchClaim) {
			shutdown(t, f, stopped(t, f, run), dispatch, implementation.Observed(implementation.EffectObservationGone))
		}, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newBudgetFixture(t)
			run := f.planningClaimRun(t, "counted")
			requireHeldSlots(t, f, "begun, not claimed")
			claim := run.started(t, claimRequest("plan-1", "owner-1"))
			slotA := heldSlot{runID: run.id, invocationID: "plan-1"}
			requireHeldSlots(t, f, "started", slotA)
			c.build(t, f, run, claim)
			var held []heldSlot
			if c.slots == 1 {
				held = append(held, slotA)
			}
			requireHeldSlots(t, f, "built", held...)
			probe, err := probeClaim(t, f, "probe-1", c.slots+1)
			if err != nil {
				t.Fatalf("claim with capacity %d: %v", c.slots+1, err)
			}
			held = append(held, heldSlot{runID: probe, invocationID: "plan-1"})
			requireHeldSlots(t, f, "probe claimed", held...)
			if _, err := probeClaim(t, f, "probe-2", c.slots+1); !errors.Is(err, implementation.ErrFactoryAtCapacity) {
				t.Fatalf("claim beyond capacity %d: %v", c.slots+1, err)
			}
			requireHeldSlots(t, f, "probe refused", held...)
		})
	}

	// A start that never ran frees its slot at the stop: cancelled before
	// dispatch, or failed (refused, final at the connector).
	for _, name := range []string{"cancelled", "failed"} {
		t.Run("stopped, start "+name, func(t *testing.T) {
			f := newBudgetFixture(t)
			run := f.planningClaimRun(t, "counted")
			claim := run.claim(t, claimRequest("plan-1", "owner-1"))
			requireHeldSlots(t, f, "claimed", heldSlot{runID: run.id, invocationID: "plan-1"})
			if name == "failed" {
				run.dispatch(t, claim.Fence(), claim.StartOperationID)
				run.observe(t, claim.Fence(), claim.StartOperationID, implementation.EffectObservationRefused, "")
			}
			run.stop(t, RunStopRequest{Event: "block", Code: "out_of_scope", Message: "x"})
			if _, ok := abortOf(t, f.db, run.id, "plan-1"); ok {
				t.Fatalf("stop created an abort for a %s start", name)
			}
			requireHeldSlots(t, f, "stopped")
			probe, err := probeClaim(t, f, "probe-1", 1)
			if err != nil {
				t.Fatalf("slot of a %s start not freed: %v", name, err)
			}
			requireHeldSlots(t, f, "probe claimed", heldSlot{runID: probe, invocationID: "plan-1"})
		})
	}
}
