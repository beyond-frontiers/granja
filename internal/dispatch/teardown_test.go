package dispatch

import (
	"context"
	"errors"
	"sync"
	"testing"

	"granja/internal/connector"
	"granja/internal/connector/connectortest"
)

// TestReconcileTeardown… : tick step 11 (proposal §4 step 11, §3a rule 8). An
// environment is torn down once its agent is confirmed ended — EndClaim
// process_ended, a refused start with no abort, or a succeeded abort (also on a
// stopped run whose start stays frozen dispatched) — never while an abort is
// failed or unknown, never when its tag matches no start effect, at most
// TeardownBatch per tick, failed teardowns last.

func TestReconcileTeardownConditions(t *testing.T) {
	t.Run("after EndClaim", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		d := f.dispatcher(1, nil, longLease)
		r, attempt, op := f.startedImplementer("", connectortest.Script{}, d)
		if err := f.backend.RunToExit(op); err != nil {
			t.Fatal(err)
		}
		cleanTick(t, d)
		requireEqual(t, "claims", f.claimStates(r.id), []string{attempt + " 1 ended/process_ended"})
		requireEqual(t, "environments", f.inspect(op).Environments, 0)
		requireEqual(t, "Teardown calls", count(calls(f.backend, op), "Teardown"), 1)
	})
	t.Run("after a refused start", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		d := f.dispatcher(1, nil, longLease)
		r := f.implementingRun("")
		attempt := r.begin("U1")
		cleanTick(t, d)
		op := f.startOp(r.id, attempt)
		f.backend.CrashInsideStart(op)
		tick(t, d)
		requireEqual(t, "environments after the crash", f.inspect(op).Environments, 1)
		f.launches.services = []connector.ServiceSpec{{Name: "database", Image: serviceImage}} // the resend differs: refused
		cleanTick(t, d)
		cleanTick(t, d)
		requireEqual(t, "effects", f.effectStates(r.id), []string{"start failed"})
		requireEqual(t, "claims", f.claimStates(r.id), []string{attempt + " 1 ended/start_failed"})
		requireEqual(t, "environments", f.inspect(op).Environments, 0)
	})
	t.Run("after a gone abort with the start frozen dispatched", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		d := f.dispatcher(1, nil, longLease)
		r := f.implementingRun("")
		attempt := r.begin("U1")
		cleanTick(t, d)
		op := f.startOp(r.id, attempt)
		f.backend.LoseReply(connectortest.MethodStart, op)
		tick(t, d)
		r.stop("internal_error", "fail")
		cleanTick(t, d)
		requireEqual(t, "effects", f.effectStates(r.id), []string{"start dispatched", "abort succeeded"})
		requireEqual(t, "environments", f.inspect(op).Environments, 0)
	})
	t.Run("crash between EndClaim and Teardown", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		w := &wrapped{Fake: f.backend.Client()}
		crashed := f.dispatcher(1, w, longLease)
		r, attempt, op := f.startedImplementer("", connectortest.Script{}, crashed)
		w.failTeardownOf = op
		if err := f.backend.RunToExit(op); err != nil {
			t.Fatal(err)
		}
		tick(t, crashed)
		requireEqual(t, "claims", f.claimStates(r.id), []string{attempt + " 1 ended/process_ended"})
		requireEqual(t, "environments after the crash", f.inspect(op).Environments, 1)
		cleanTick(t, f.dispatcher(1, nil))
		requireEqual(t, "environments", f.inspect(op).Environments, 0)
	})
	for _, c := range []struct {
		name   string
		fault  func(f *fixture, op string)
		effect string
	}{
		{"never after a failed abort", func(f *fixture, op string) { f.backend.IgnoreKill(op) }, "abort failed"},
		{"never after an unknown abort", func(f *fixture, op string) { f.backend.Unobservable(op) }, "abort unknown"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			f := newFixture(t)
			d := f.dispatcher(1, nil, longLease)
			r, _, op := f.startedImplementer("", connectortest.Script{}, d)
			c.fault(f, op)
			r.stop("internal_error", "fail")
			for i := 0; i < 3; i++ {
				tick(t, d)
			}
			requireEqual(t, "effects", f.effectStates(r.id), []string{"start succeeded", c.effect})
			requireEqual(t, "Teardown calls", count(calls(f.backend, op), "Teardown"), 0)
			requireEqual(t, "environments", f.inspect(op).Environments, 1)
		})
	}
	t.Run("untracked environment left alone", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		manifest := connectortest.ScriptManifest(connectortest.Script{})
		if _, err := f.backend.Client().Start(ctx(t), connector.StartRequest{OperationID: "untracked-op", RunID: "elsewhere",
			InvocationID: "elsewhere", Manifest: manifest, ManifestSHA256: connector.ManifestSHA256(manifest)}); err != nil {
			t.Fatal(err)
		}
		if err := f.backend.RunToExit("untracked-op"); err != nil {
			t.Fatal(err)
		}
		report := cleanTick(t, f.dispatcher(1, nil))
		requireEqual(t, "untracked", report.Untracked, []string{"untracked-op"})
		requireEqual(t, "Teardown calls", count(calls(f.backend, "untracked-op"), "Teardown"), 0)
		requireEqual(t, "environments", f.inspect("untracked-op").Environments, 1)
	})
}

// failFirstTeardown fails every Teardown of the first environment it is asked
// to tear down.
type failFirstTeardown struct {
	*connectortest.Fake
	mu    sync.Mutex
	first string
}

func (c *failFirstTeardown) Teardown(ctx context.Context, startOp string) error {
	c.mu.Lock()
	if c.first == "" {
		c.first = startOp
	}
	fail := c.first == startOp
	c.mu.Unlock()
	if fail {
		return errors.New("teardown failed")
	}
	return c.Fake.Teardown(ctx, startOp)
}

// Two environments ready in one tick: with a teardown batch of 1, one is torn
// down per tick; when every Teardown of the one tried first fails, the other is
// torn down on the next tick.
func TestReconcileTeardownCap(t *testing.T) {
	setup := func(t *testing.T, conn func(f *fixture) connector.Connector) (*fixture, *Dispatcher, []string) {
		f := newFixture(t)
		d := f.dispatcher(2, conn(f), longLease, func(o *Options) { o.TeardownBatch = 1 })
		runs := []*run{f.planningRun(false, ""), f.planningRun(false, "")}
		runs[0].planning("plan-1")
		runs[1].planning("plan-1")
		cleanTick(t, d)
		cleanTick(t, d)
		ops := []string{f.startOp(runs[0].id, "plan-1"), f.startOp(runs[1].id, "plan-1")}
		for _, op := range ops {
			if err := f.backend.RunToExit(op); err != nil {
				t.Fatal(err)
			}
		}
		return f, d, ops
	}
	live := func(f *fixture, ops []string) int {
		n := 0
		for _, op := range ops {
			n += f.inspect(op).Environments
		}
		return n
	}
	t.Run("one per tick", func(t *testing.T) {
		t.Parallel()
		f, d, ops := setup(t, func(f *fixture) connector.Connector { return f.backend.Client() })
		cleanTick(t, d)
		requireEqual(t, "live environments after the first tick", live(f, ops), 1)
		cleanTick(t, d)
		requireEqual(t, "live environments after the second tick", live(f, ops), 0)
	})
	t.Run("failed teardown tried last", func(t *testing.T) {
		t.Parallel()
		var failing *failFirstTeardown
		f, d, ops := setup(t, func(f *fixture) connector.Connector {
			failing = &failFirstTeardown{Fake: f.backend.Client()}
			return failing
		})
		tick(t, d)
		requireEqual(t, "live environments after the first tick", live(f, ops), 2)
		tick(t, d)
		requireEqual(t, "live environments after the second tick", live(f, ops), 1)
		requireEqual(t, "the environment left", f.inspect(failing.first).Environments, 1)
	})
}
