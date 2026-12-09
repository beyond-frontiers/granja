package dispatch

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"testing"
	"time"

	"granja/internal/connector"
	"granja/internal/connector/connectortest"
)

// TestReconcileTrace… : every effect findable by a stable ID (proposal §4a, D6):
// the intent commits before the connector call, a restarted dispatcher reaches
// every environment through the operation IDs in the database, and a dispatcher
// drives only what is bound to its own connector.

// intentCheck records, for every Start and Terminate, the effect row as an
// independent handle reads it when the connector receives the call, and the
// StartRequest the connector received.
type intentCheck struct {
	f          *fixture
	mu         sync.Mutex
	violations []string
	starts     map[string]connector.StartRequest // last request per operation
	checked    int
}

func (c *intentCheck) hook(call connectortest.Call) {
	if call.Method != connectortest.MethodStart && call.Method != connectortest.MethodTerminate {
		return
	}
	var state, connectorName string
	var workspace, digest sql.NullString
	err := c.f.db.QueryRowContext(context.Background(), `SELECT state, connector, workspace_ref, manifest_sha256
		FROM implementation_effects WHERE operation_id = ?`, call.OperationID).Scan(&state, &connectorName, &workspace, &digest)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.checked++
	switch {
	case err != nil:
		c.violations = append(c.violations, fmt.Sprintf("%s %s: no effect row: %v", call.Method, call.OperationID, err))
	case state != "dispatched" || connectorName != connectorA:
		c.violations = append(c.violations, fmt.Sprintf("%s %s: effect %s bound to %s", call.Method, call.OperationID, state, connectorName))
	case call.Method == connectortest.MethodStart:
		req, sent := c.starts[call.OperationID]
		if !sent || req.Workspace != workspace.String || req.ManifestSHA256 != digest.String {
			c.violations = append(c.violations, fmt.Sprintf("Start %s: request %+v, effect workspace %q digest %q", call.OperationID,
				req, workspace.String, digest.String))
		}
	}
}

// requesting is a connector that hands every StartRequest to the check before
// the fake receives it.
type requesting struct {
	*connectortest.Fake
	check *intentCheck
}

func (r *requesting) Start(ctx context.Context, req connector.StartRequest) (connector.Status, error) {
	r.check.mu.Lock()
	r.check.starts[req.OperationID] = req
	r.check.mu.Unlock()
	return r.Fake.Start(ctx, req)
}

// Intent before effect: before every Start and Terminate — a first start, a
// start resent after the crash inside Start, the deadline aborts the 601 s jump
// causes, an abort resent after the crash inside Terminate and a stopped run's
// abort — the effect row is already dispatched, bound to this connector, and a
// start carries the stored workspace reference and manifest digest.
func TestReconcileTraceIntentBeforeEffect(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	check := &intentCheck{f: f, starts: map[string]connector.StartRequest{}}
	f.backend.SetHook(check.hook)
	d := f.dispatcher(3, &requesting{Fake: f.backend.Client(), check: check}, longLease)
	resent := f.implementingRun("")
	resentAttempt := resent.begin("U1")
	aborted := f.implementingRun("")
	abortedAttempt := aborted.begin("U1")
	stopped := f.implementingRun("")
	stoppedAttempt := stopped.begin("U1")
	cleanTick(t, d)
	f.backend.CrashInsideStart(f.startOp(resent.id, resentAttempt))
	tick(t, d)
	cleanTick(t, d) // the resend
	f.backend.CrashInsideTerminate(f.startOp(aborted.id, abortedAttempt))
	f.clock.Advance(601 * time.Second)
	stopped.stop("internal_error", "fail")
	tick(t, d)
	tick(t, d)
	// The jump passes every run's implementation deadline (600 s), so the resent
	// and aborted runs each get a deadline abort; the stopped run's abort is its stop's.
	requireEqual(t, "resent run's effects", f.effectStates(resent.id), []string{"start succeeded", "abort succeeded"})
	requireEqual(t, "aborted run's effects", f.effectStates(aborted.id), []string{"start succeeded", "abort succeeded"})
	requireEqual(t, "stopped run's effects", f.effectStates(stopped.id), []string{"start succeeded", "abort succeeded"})
	startsAndTerminates := func(op string) []int {
		methods := calls(f.backend, op)
		return []int{count(methods, "Start"), count(methods, "Terminate")}
	}
	requireEqual(t, "resent run's Start and Terminate calls (Start resent)", startsAndTerminates(f.startOp(resent.id, resentAttempt)), []int{2, 1})
	requireEqual(t, "aborted run's Start and Terminate calls (Terminate resent)", startsAndTerminates(f.startOp(aborted.id, abortedAttempt)), []int{1, 2})
	requireEqual(t, "stopped run's Start and Terminate calls", startsAndTerminates(f.startOp(stopped.id, stoppedAttempt)), []int{1, 1})
	check.mu.Lock()
	defer check.mu.Unlock()
	if len(check.violations) != 0 {
		t.Fatalf("connector calls before their intent:\n%v", check.violations)
	}
	requireEqual(t, "checked Start and Terminate calls", check.checked, 2+1+1+1+2+1) // the per-run calls above, all checked by the hook
}

// At each fault point the dispatcher is dropped and a new one (new owner, new
// handle, new client) reaches every environment through the operation IDs in
// the database: one environment and at most one agent per start operation, and
// once the invocations end, step 11 tears every environment down.
func TestReconcileTraceRestartAtFaultPoints(t *testing.T) {
	faults := []struct {
		name  string
		fault func(f *fixture, op string)
	}{
		{"before dispatch", nil},
		{"lost reply", func(f *fixture, op string) { f.backend.LoseReply(connectortest.MethodStart, op) }},
		{"crash inside Start", func(f *fixture, op string) { f.backend.CrashInsideStart(op) }},
		{"after the start", func(f *fixture, op string) {}},
	}
	for _, fault := range faults {
		t.Run(fault.name, func(t *testing.T) {
			t.Parallel()
			f := newFixture(t)
			r := f.implementingRun("")
			attempt := r.begin("U1")
			crashed := f.dispatcher(1, nil)
			cleanTick(t, crashed)
			op := f.startOp(r.id, attempt)
			if fault.fault != nil {
				fault.fault(f, op)
				tick(t, crashed)
			}
			refAtCrash := f.inspect(op).Ref
			f.clock.Advance(lease + time.Second)
			restarted := f.dispatcher(1, nil)
			tick(t, restarted)
			running := f.inspect(op)
			requireEqual(t, "environments and agents after the restart", []int{running.Environments, running.AgentsStarted}, []int{1, 1})
			if refAtCrash != "" {
				requireEqual(t, "environment", running.Ref, refAtCrash)
			}
			if err := f.backend.RunToExit(op); err != nil {
				t.Fatal(err)
			}
			cleanTick(t, restarted)
			requireEqual(t, "claims", f.claimStates(r.id)[len(f.claimStates(r.id))-1], attempt+" 2 ended/process_ended")
			ended := f.inspect(op)
			requireEqual(t, "environments and agents at the end", []int{ended.Environments, ended.AgentsStarted}, []int{0, 1})
			live, err := f.backend.Client().List(ctx(t))
			if err != nil || len(live) != 0 {
				t.Fatalf("live environments: %+v %v", live, err)
			}
		})
	}
}

// Connector binding: a dispatcher with connector B finds an expired A-bound
// claim (its start's reply lost) and a stopped run's A-bound abort; it settles,
// takes over, observes, starts, terminates and tears down nothing of them,
// calls neither fake for them and starts no agent on its own backend, and the
// busy run and the held slots keep a waiting run unclaimed. A dispatcher with
// connector A then drives them. With a reserved paid call on the claim, A's
// orphan settlement stops the run first (step 4 before step 5); without one, A
// takes the claim over and its Observe records the lost start as running.
func TestReconcileTraceBinding(t *testing.T) {
	for _, reserved := range []bool{true, false} {
		t.Run(map[bool]string{true: "with a reserved paid call", false: "A takes over"}[reserved], func(t *testing.T) {
			t.Parallel()
			f := newFixture(t)
			dead := f.dispatcher(3, nil)
			busy := f.implementingRun("")
			busyAttempt := busy.begin("U1")
			stopped := f.implementingRun("")
			stopped.begin("U1")
			cleanTick(t, dead)
			busyOp := f.startOp(busy.id, busyAttempt)
			f.backend.LoseReply(connectortest.MethodStart, busyOp)
			tick(t, dead)
			if reserved {
				f.reserve(busy.id, busyAttempt, "call-1")
			}
			stopped.stop("internal_error", "fail")
			f.clock.Advance(lease + time.Second)
			waiting := f.planningRun(false, "")
			waiting.planning("plan-1")
			callsOnA := len(f.backend.Calls())

			other := connectortest.NewBackend(connectorB)
			onB := f.dispatcher(2, other.Client())
			reports := []Report{tick(t, onB), tick(t, onB)}
			requireEqual(t, "agents on B for the busy start", other.Inspect(busyOp).AgentsStarted, 0)
			requireEqual(t, "calls on B", methods(other.Calls()), []string{"List", "List"})
			requireEqual(t, "calls on A", len(f.backend.Calls()), callsOnA)
			requireEqual(t, "busy run's claims", f.claimStates(busy.id), []string{busyAttempt + " 1 active"})
			requireEqual(t, "busy run's effects", f.effectStates(busy.id), []string{"start dispatched"})
			if reserved {
				requireEqual(t, "busy run's paid calls", f.spend(busy.id), []string{"call-1 reserved"})
			}
			requireEqual(t, "stopped run's effects", f.effectStates(stopped.id), []string{"start succeeded", "abort intended"})
			requireEqual(t, "waiting run's claims", len(f.claims(waiting.id)), 0)
			for _, report := range reports {
				if len(report.Errors) != 0 || len(report.OtherConnector) != 2 {
					t.Fatalf("B's report: errors %v, bound to another connector %v", report.Errors, report.OtherConnector)
				}
			}

			onA := f.dispatcher(3, nil)
			tick(t, onA)
			tick(t, onA)
			requireEqual(t, "stopped run's effects after A", f.effectStates(stopped.id), []string{"start succeeded", "abort succeeded"})
			requireEqual(t, "agents on A for the busy start", f.inspect(busyOp).AgentsStarted, 1)
			requireEqual(t, "Start calls on A for the busy start", count(calls(f.backend, busyOp), "Start"), 1)
			if reserved {
				requireEqual(t, "busy run's paid calls after A", f.spend(busy.id), []string{"call-1 settled_unknown"})
				requireEqual(t, "busy run after A", f.runState(busy.id), "blocked/done/unsafe_recovery")
				requireEqual(t, "busy run's effects after A", f.effectStates(busy.id), []string{"start dispatched", "abort succeeded"})
				return
			}
			requireEqual(t, "busy run's claims after A", f.claimStates(busy.id), []string{busyAttempt + " 1 revoked/taken_over", busyAttempt + " 2 active"})
			var busyCallsOnA []string
			for _, call := range f.backend.Calls()[callsOnA:] {
				if call.OperationID == busyOp && (call.Method == connectortest.MethodObserve || call.Method == connectortest.MethodStart) {
					busyCallsOnA = append(busyCallsOnA, call.Method)
				}
			}
			requireEqual(t, "A's Observe and Start calls for the busy start", busyCallsOnA, []string{"Observe"})
			requireEqual(t, "busy run's effects after A", f.effectStates(busy.id), []string{"start succeeded"})
			requireEqual(t, "busy run after A", f.runState(busy.id), "running/implementing")
			requireEqual(t, "busy agent running on A", f.inspect(busyOp).Running, true)
		})
	}
}
