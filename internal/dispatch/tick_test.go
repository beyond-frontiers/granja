package dispatch

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"granja/internal/config"
	"granja/internal/connector"
	"granja/internal/connector/connectortest"
	"granja/internal/repository"
)

// TestReconcileTick… : New and its capacity, the eleven-step tick order, step 10's
// claim selection, the launch source and the connector call timeout, and
// connector-confirmed termination freeing a slot (proposal §2, §3a, §4, §8 007d).

// dbState is every dispatch-relevant row count and every run's version.
func (f *fixture) dbState() string {
	f.t.Helper()
	var state strings.Builder
	for _, table := range []string{"implementation_claims", "implementation_effects", "implementation_events", "implementation_transitions"} {
		var n int
		if err := f.db.QueryRowContext(ctx(f.t), `SELECT count(*) FROM `+table).Scan(&n); err != nil {
			f.t.Fatal(err)
		}
		fmt.Fprintf(&state, "%s=%d ", table, n)
	}
	var versions string
	if err := f.db.QueryRowContext(ctx(f.t), `SELECT coalesce(group_concat(run_id || ':' || version, ','), '') FROM
		(SELECT run_id, version FROM implementation_run_control ORDER BY run_id)`).Scan(&versions); err != nil {
		f.t.Fatal(err)
	}
	return state.String() + versions
}

// Without a configured GRANJA_MAX_AGENTS there is no dispatcher: New returns an
// error naming the variable, the connector and the launch source are never
// called and nothing is written. With a capacity of 2, three waiting runs get
// at most two claims.
func TestReconcileTickMaxAgents(t *testing.T) {
	t.Run("not configured", func(t *testing.T) {
		t.Parallel()
		for _, maxAgents := range []config.MaxAgents{{}, {Value: 0, Configured: true}, {Value: 4, Configured: false}, {Value: -1, Configured: true}} {
			f := newFixture(t)
			f.planningRun(false, "").planning("plan-1")
			before := f.dbState()
			d, err := New(maxAgents, f.repo(), f.backend.Client(), f.launches, defaultOptions(f.clock.Now))
			if d != nil || err == nil || !strings.Contains(err.Error(), "GRANJA_MAX_AGENTS") {
				t.Fatalf("New(%+v): dispatcher=%v error=%v; want no dispatcher and an error naming GRANJA_MAX_AGENTS", maxAgents, d != nil, err)
			}
			requireEqual(t, "connector calls", len(f.backend.Calls()), 0)
			requireEqual(t, "launch source calls", len(f.launches.asked()), 0)
			requireEqual(t, "database", f.dbState(), before)
		}
	})
	t.Run("two of three", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		runs := []*run{f.planningRun(false, ""), f.planningRun(false, ""), f.planningRun(false, "")}
		for _, r := range runs {
			r.planning("plan-1")
		}
		d, err := New(config.MaxAgents{Value: 2, Configured: true}, f.repo(), f.backend.Client(), f.launches, defaultOptions(f.clock.Now))
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 3; i++ {
			tick(t, d)
			active := 0
			for _, r := range runs {
				for _, c := range f.claims(r.id) {
					if c.State == "active" {
						active++
					}
				}
			}
			requireEqual(t, "active claims after tick", active, 2)
		}
	})
}

// Step 10 tries at most C invocations per tick, one per run, none from a busy
// run, and invocations whose Launch failed come after the others.
func TestReconcileTickClaimSelection(t *testing.T) {
	t.Run("failed launch last", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		a, b := f.planningRun(false, ""), f.planningRun(false, "")
		a.planning("a-plan-1")
		b.planning("b-plan-1")
		f.launches.failNext = true
		d := f.dispatcher(1, nil)
		tick(t, d)
		requireEqual(t, "launch calls in the first tick", len(f.launches.asked()), 1)
		requireEqual(t, "claims after the first tick", len(f.claims(a.id))+len(f.claims(b.id)), 0)
		failed := f.launches.asked()[0]
		tick(t, d)
		other, otherRun := "b-plan-1", b
		if failed == "b-plan-1" {
			other, otherRun = "a-plan-1", a
		}
		requireEqual(t, "claims of the other run after the second tick", f.claimStates(otherRun.id), []string{other + " 1 active"})
	})
	t.Run("busy run skipped", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		a, b := f.planningRun(false, ""), f.planningRun(false, "")
		a.planning("a-plan-1")
		if _, _, err := f.control.Claim(ctx(t), a.id, repository.ClaimRequest{InvocationID: "a-plan-1", Owner: "another-dispatcher",
			Capacity: 10, Connector: connectorA, WorkspaceRef: "w", ManifestSHA256: sha256Hex("m"), Lease: time.Hour}); err != nil {
			t.Fatal(err)
		}
		a.planning("a-plan-2")
		a.planning("a-plan-3")
		a.planning("a-plan-4")
		b.planning("b-plan-1")
		tick(t, f.dispatcher(2, nil))
		requireEqual(t, "launch calls", f.launches.asked(), []string{"b-plan-1"})
		requireEqual(t, "claims of B", f.claimStates(b.id), []string{"b-plan-1 1 active"})
	})
	t.Run("one per run", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		a, b := f.planningRun(false, ""), f.planningRun(false, "")
		a.planning("a-plan-1")
		a.planning("a-plan-2")
		a.planning("a-plan-3")
		b.planning("b-plan-1")
		tick(t, f.dispatcher(3, nil))
		asked := f.launches.asked()
		sort.Strings(asked)
		requireEqual(t, "launch calls", asked, []string{"a-plan-1", "b-plan-1"})
		requireEqual(t, "claims of A", f.claimStates(a.id), []string{"a-plan-1 1 active"})
		requireEqual(t, "claims of B", f.claimStates(b.id), []string{"b-plan-1 1 active"})
	})
	t.Run("unclaimable invocations skipped", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		r := f.implementingRun("")
		failed := r.begin("U3")
		control, _, err := f.control.FailAttempt(ctx(t), r.id, r.version, failed, repository.AttemptCauseProcessExit)
		r.accept(control, err, "fail U3's attempt") // its begun invocation can never be claimed
		current := r.begin("U1")
		cleanTick(t, f.dispatcher(1, nil))
		requireEqual(t, "launch calls", f.launches.asked(), []string{current})
		requireEqual(t, "claims", f.claimStates(r.id), []string{current + " 1 active"})
	})
}

// The launch source is asked before Claim and before every Start: an error means
// no claim and nothing written; the claim records only the workspace reference
// and the manifest digest (no credential, service or network value reaches the
// database); a manifest that changed after Claim sends no Start; and a held
// Launch ends at the connector call timeout without stalling step 10.
func TestReconcileTickLaunchSource(t *testing.T) {
	t.Run("error writes nothing", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		f.planningRun(false, "").planning("plan-1")
		f.launches.failing["plan-1"] = true
		before := f.dbState()
		report := tick(t, f.dispatcher(1, nil))
		requireEqual(t, "database", f.dbState(), before)
		requireEqual(t, "connector calls", joined(methods(f.backend.Calls())), "List")
		if len(report.Errors) != 1 || !strings.Contains(report.Errors[0].Error(), "launch source") {
			t.Fatalf("report: %v", report.Errors)
		}
	})
	t.Run("records workspace and digest only", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		r := f.planningRun(false, "")
		r.planning("plan-1")
		f.launches.services = []connector.ServiceSpec{{Name: "database", Image: serviceImage}}
		f.launches.egress = []string{egressHost}
		d := f.dispatcher(1, nil)
		cleanTick(t, d)
		cleanTick(t, d)
		start := f.effects(r.id)[0]
		requireEqual(t, "start workspace_ref", start.WorkspaceRef.String, "workspace/plan-1")
		// The silent script's manifest is "{}"; its SHA-256, written by hand.
		requireEqual(t, "start manifest_sha256", start.ManifestSHA256.String, "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a")
		requireEqual(t, "start state", start.State, "succeeded")
		inspection := f.backend.Inspect(start.OperationID)
		requireEqual(t, "environment credentials", inspection.Credentials, []connectortest.CredentialView{{Name: "GATEWAY_TOKEN",
			Scope: "gateway:plan-1", ExpiresAt: startTime().Add(time.Hour)}})
		requireEqual(t, "environment services", inspection.Services, []connector.ServiceSpec{{Name: "database", Image: serviceImage}})
		requireEqual(t, "environment egress", inspection.Egress, []string{egressHost})
		if _, err := f.db.ExecContext(ctx(t), `PRAGMA wal_checkpoint(TRUNCATE)`); err != nil {
			t.Fatal(err)
		}
		files, err := filepath.Glob(f.path + "*")
		if err != nil || len(files) == 0 {
			t.Fatalf("database files: %v %v", files, err)
		}
		for _, file := range files {
			content, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			for _, launchOnly := range []string{secretValue, "GATEWAY_TOKEN", "gateway:plan-1", serviceImage, egressHost} {
				if strings.Contains(string(content), launchOnly) {
					t.Fatalf("%s holds the launch-only value %q", filepath.Base(file), launchOnly)
				}
			}
		}
	})
	t.Run("changed manifest sends no start", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		r := f.planningRun(false, "")
		r.planning("plan-1")
		d := f.dispatcher(1, nil)
		cleanTick(t, d)
		f.launches.script("plan-1", connectortest.Script{ExitCode: 7})
		report := tick(t, d)
		requireEqual(t, "start state", f.effectStates(r.id), []string{"start intended"})
		requireEqual(t, "connector calls for the start", calls(f.backend, f.startOp(r.id, "plan-1")), []string{})
		if len(report.Errors) != 1 || !strings.Contains(report.Errors[0].Error(), "nothing sent") {
			t.Fatalf("report: %v", report.Errors)
		}
	})
	t.Run("held launch ends at the call timeout", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		a, b := f.planningRun(false, ""), f.planningRun(false, "")
		a.planning("a-plan-1")
		b.planning("b-plan-1")
		release := make(chan struct{})
		defer close(release)
		f.launches.holdFirst(release)
		d := f.dispatcher(2, nil, shortCallTimeout)
		c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		d.Tick(c)
		held := f.launches.asked()[0]
		waiting, waitingRun, heldRun := "b-plan-1", b, a
		if held == "b-plan-1" {
			waiting, waitingRun, heldRun = "a-plan-1", a, b
		}
		requireEqual(t, "claims of the held run", len(f.claims(heldRun.id)), 0)
		requireEqual(t, "claims of the other run", f.claimStates(waitingRun.id), []string{waiting + " 1 active"})
	})
}

// shortCallTimeout lets a held call end well inside the held-call tests' 3 s tick.
func shortCallTimeout(o *Options) { o.CallTimeout = 300 * time.Millisecond }

// holdFirst makes the first Launch call block until release closes or its
// context ends.
func (s *launchSource) holdFirst(release chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.holdNext = release
}

func methods(log []connectortest.Call) []string {
	var out []string
	for _, call := range log {
		out = append(out, call.Method)
	}
	return out
}

// A Start held inside the connector ends at the connector call timeout: nothing
// is written, the start stays dispatched, and step 10 of the same tick still
// claims another run; the next tick observes the released start.
func TestReconcileTickCallTimeout(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	first := f.planningRun(false, "")
	first.planning("plan-1")
	d := f.dispatcher(2, nil, shortCallTimeout)
	cleanTick(t, d)
	op := f.startOp(first.id, "plan-1")
	barrier := f.backend.HoldStart(op)
	defer barrier.Unblock()
	second := f.planningRun(false, "")
	second.planning("plan-1")
	c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	report := d.Tick(c)
	requireEqual(t, "first run's start", f.effectStates(first.id), []string{"start dispatched"})
	requireEqual(t, "second run's claims", f.claimStates(second.id), []string{"plan-1 1 active"})
	if len(report.Errors) != 1 || !strings.Contains(report.Errors[0].Error(), "deadline exceeded") {
		t.Fatalf("report: %v", report.Errors)
	}
	barrier.Unblock()
	cleanTick(t, d)
	requireEqual(t, "first run's start after release", f.effectStates(first.id), []string{"start succeeded"})
	requireEqual(t, "Start calls", count(calls(f.backend, op), "Start"), 1)
}

// Only connector-confirmed termination frees a started process's slot (D14):
// with C = 1, run B waits while run A's abort is intended or dispatched, is
// claimed once Terminate answers gone, and keeps waiting when the abort ends
// refused or indeterminate.
func TestReconcileTickConfirmedTermination(t *testing.T) {
	setup := func(t *testing.T) (*fixture, *Dispatcher, *run, *run, string) {
		f := newFixture(t)
		a := f.planningRun(false, "")
		a.planning("plan-1")
		d := f.dispatcher(1, nil, func(o *Options) { o.Lease = time.Hour }) // outlives the clock jump below
		cleanTick(t, d)
		cleanTick(t, d)
		b := f.planningRun(false, "")
		b.planning("plan-1")
		f.clock.Advance(601 * time.Second) // past plan-1's invocation deadline (evaluation_timeout_seconds 600)
		return f, d, a, b, f.startOp(a.id, "plan-1")
	}
	t.Run("gone", func(t *testing.T) {
		t.Parallel()
		f, d, a, b, op := setup(t)
		drop := f.trigger("hold_abort_dispatch", `BEFORE UPDATE OF state ON implementation_effects
			WHEN NEW.kind = 'abort' AND NEW.state = 'dispatched' BEGIN SELECT RAISE(ABORT, 'test: abort dispatch held'); END`)
		tick(t, d)
		requireEqual(t, "A's effects", f.effectStates(a.id), []string{"start succeeded", "abort intended"})
		requireEqual(t, "B's claims with A's abort intended", len(f.claims(b.id)), 0)
		drop()
		f.backend.CrashInsideTerminate(op)
		tick(t, d)
		requireEqual(t, "A's effects", f.effectStates(a.id), []string{"start succeeded", "abort dispatched"})
		requireEqual(t, "B's claims with A's abort dispatched", len(f.claims(b.id)), 0)
		cleanTick(t, d)
		requireEqual(t, "A's effects", f.effectStates(a.id), []string{"start succeeded", "abort succeeded"})
		requireEqual(t, "A's claims", f.claimStates(a.id), []string{"plan-1 1 ended/aborted"})
		requireEqual(t, "B's claims once A's abort is gone", f.claimStates(b.id), []string{"plan-1 1 active"})
	})
	for _, kill := range []struct {
		name   string
		fault  func(f *fixture, op string)
		effect string
	}{
		{"refused", func(f *fixture, op string) { f.backend.IgnoreKill(op) }, "abort failed"},
		{"indeterminate", func(f *fixture, op string) { f.backend.Unobservable(op) }, "abort unknown"},
	} {
		t.Run(kill.name, func(t *testing.T) {
			t.Parallel()
			f, d, a, b, op := setup(t)
			kill.fault(f, op)
			for i := 0; i < 3; i++ {
				tick(t, d)
				requireEqual(t, "A's effects", f.effectStates(a.id), []string{"start succeeded", kill.effect})
				requireEqual(t, "A's run", f.runState(a.id), "blocked/done/unsafe_recovery")
				requireEqual(t, "B's claims", len(f.claims(b.id)), 0)
			}
		})
	}
}

// orderLog records, in one total order, the dispatch writes (through triggers
// on the fixture's handle) and the connector calls (through the wrapped
// connector), each labelled with its run.
type orderLog struct {
	f      *fixture
	mu     sync.Mutex
	labels map[string]string // run ID or start operation → run label
}

func (l *orderLog) install() {
	l.f.t.Helper()
	for _, statement := range []string{
		`CREATE TABLE zz_order_log (seq INTEGER PRIMARY KEY AUTOINCREMENT, entry TEXT NOT NULL)`,
		`CREATE TRIGGER zz_log_renew AFTER UPDATE OF renewed_at ON implementation_claims BEGIN
			INSERT INTO zz_order_log (entry) VALUES ('renew ' || NEW.run_id); END`,
		`CREATE TRIGGER zz_log_transition AFTER INSERT ON implementation_transitions BEGIN
			INSERT INTO zz_order_log (entry) VALUES (NEW.command || ' ' || NEW.run_id); END`,
		`CREATE TRIGGER zz_log_effect AFTER UPDATE OF state ON implementation_effects BEGIN
			INSERT INTO zz_order_log (entry) VALUES (NEW.kind || ' ' || NEW.state || ' ' || NEW.run_id); END`,
		`CREATE TRIGGER zz_log_spend AFTER UPDATE OF state ON implementation_spend BEGIN
			INSERT INTO zz_order_log (entry) VALUES ('spend ' || NEW.state || ' ' || NEW.run_id); END`,
	} {
		if _, err := l.f.db.ExecContext(ctx(l.f.t), statement); err != nil {
			l.f.t.Fatal(err)
		}
	}
}

func (l *orderLog) call(method, operationID string) {
	label := operationID
	if method == "List" {
		label = "-"
	}
	if _, err := l.f.db.ExecContext(context.Background(), `INSERT INTO zz_order_log (entry) VALUES (?)`, "call "+method+" "+label); err != nil {
		l.f.t.Error(err)
	}
}

// entries reads the log with run IDs and operation IDs replaced by run labels.
func (l *orderLog) entries() []string {
	l.f.t.Helper()
	rows, err := l.f.db.QueryContext(ctx(l.f.t), `SELECT entry FROM zz_order_log ORDER BY seq`)
	if err != nil {
		l.f.t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var entry string
		if err := rows.Scan(&entry); err != nil {
			l.f.t.Fatal(err)
		}
		fields := strings.Fields(entry)
		if label, ok := l.labels[fields[len(fields)-1]]; ok {
			fields[len(fields)-1] = label
		}
		out = append(out, strings.Join(fields, " "))
	}
	return out
}

// One tick runs the eleven steps in order, each observable: a renewal (1), a run
// deadline stop (2), a stopped run's abort driven to gone (3), an orphaned
// reservation settled unknown (4), an expired claim taken over (5), a dispatched
// start observed (6), a relayed message (7), a drained invocation ended (8), an
// intended start dispatched (9), a new claim (10) and a teardown (11).
func TestReconcileTickOrder(t *testing.T) {
	f := newFixture(t)
	runs := map[string]*run{}
	label := func(name string, limits string) *run {
		r := f.planningRun(false, limits)
		runs[name] = r
		return r
	}
	label("R2", `{"run_timeout_seconds":60}`)
	stopped, orphaned, foreign := label("R3", ""), label("R4", ""), label("R5", "")
	stopped.planning("plan-r3")
	orphaned.planning("plan-r4")
	foreign.planning("plan-r5")
	other := f.dispatcher(10, nil, func(o *Options) { o.Lease = 30 * time.Second })
	cleanTick(t, other)
	cleanTick(t, other)
	f.reserve(orphaned.id, "plan-r4", "call-1")

	ended, observed := label("R1", ""), label("R6", "")
	ended.planning("plan-r1")
	observed.planning("plan-r6")
	f.launches.script("plan-r1", connectortest.Script{Messages: []connector.AgentMessage{specificationMessage("spec-1")}})
	log := &orderLog{f: f, labels: map[string]string{}}
	wrapper := &wrapped{Fake: f.backend.Client()}
	d := f.dispatcher(10, wrapper, func(o *Options) { o.Lease = time.Hour })
	cleanTick(t, d)
	f.backend.LoseReply(connectortest.MethodStart, f.startOp(observed.id, "plan-r6"))
	dispatched := label("R7", "")
	dispatched.planning("plan-r7")
	tick(t, d) // R6's start loses its reply
	if err := f.backend.RunToExit(f.startOp(ended.id, "plan-r1")); err != nil {
		t.Fatal(err)
	}
	stopped.stop("internal_error", "fail")
	waiting := label("R8", "")
	waiting.planning("plan-r8")
	f.clock.Advance(90 * time.Second) // past R2's deadline and the other dispatcher's leases

	for name, r := range runs {
		log.labels[r.id] = name
		for _, e := range f.effects(r.id) {
			log.labels[e.OperationID] = name
		}
	}
	log.install()
	wrapper.beforeCall = log.call
	report := tick(t, d)
	if len(report.Errors) != 0 {
		t.Fatalf("tick reported errors: %v", report.Errors)
	}
	steps := map[string]int{
		"renew R1": 1, "renew R6": 1, "renew R7": 1,
		"ExpireRun R2":        2,
		"abort dispatched R3": 3, "call Terminate R3": 3, "abort succeeded R3": 3,
		"spend settled_unknown R4": 4, "SettleUnknown R4": 4,
		"TakeOverClaim R5": 5,
		"call Observe R6":  6, "start succeeded R6": 6, "RecordEffectOutcome R6": 6,
		"call Attach R1": 7, "call Attach R5": 7, "call Attach R6": 7, "RecordEvidence R1": 7,
		"EndClaim R1":       8,
		"RecordDispatch R7": 9, "start dispatched R7": 9, "call Start R7": 9, "start succeeded R7": 9, "RecordEffectOutcome R7": 9,
		"Claim R8":    10,
		"call List -": 11, "call Teardown R1": 11, "call Teardown R3": 11,
	}
	entries := log.entries()
	t.Logf("one tick, in commit and call order:\n%s", strings.Join(entries, "\n"))
	seen := map[int]bool{}
	last := 0
	for _, entry := range entries {
		step, known := steps[entry]
		if !known {
			t.Fatalf("unexpected entry %q in %v", entry, entries)
		}
		if step < last {
			t.Fatalf("entry %q of step %d after step %d:\n%s", entry, step, last, strings.Join(entries, "\n"))
		}
		last, seen[step] = step, true
	}
	for entry := range steps {
		if count(entries, entry) == 0 {
			t.Fatalf("missing entry %q:\n%s", entry, strings.Join(entries, "\n"))
		}
	}
	requireEqual(t, "steps seen", len(seen), 11)
}
