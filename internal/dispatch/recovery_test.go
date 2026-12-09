package dispatch

import (
	"context"
	"database/sql"
	"strings"
	"sync"
	"testing"
	"time"

	"granja/internal/connector"
	"granja/internal/connector/connectortest"
	"granja/internal/implementation"
	"granja/internal/repository"
)

// TestReconcileRecovery… : crashes, lost replies, unknown outcomes, orphaned
// reservations, deadlines and the end-cause precedence as the dispatcher meets
// them (proposal §2, §3, §4 table, §8 007d). A "crash" drops a dispatcher; a new
// one has a new owner UUID, a new database handle and a new client of the same
// connector backend.

func (f *fixture) inspect(op string) connectortest.Inspection { return f.backend.Inspect(op) }

func holdAbortDispatch(f *fixture) func() {
	return f.trigger("hold_abort_dispatch", `BEFORE UPDATE OF state ON implementation_effects
		WHEN NEW.kind = 'abort' AND NEW.state = 'dispatched' BEGIN SELECT RAISE(ABORT, 'test: abort dispatch held'); END`)
}

func holdStartDispatch(f *fixture) func() {
	return f.trigger("hold_start_dispatch", `BEFORE UPDATE OF state ON implementation_effects
		WHEN NEW.kind = 'start' AND NEW.state = 'dispatched' BEGIN SELECT RAISE(ABORT, 'test: start dispatch held'); END`)
}

func holdEndClaim(f *fixture) func() {
	return f.trigger("hold_end_claim", `BEFORE UPDATE OF state ON implementation_claims
		WHEN NEW.state = 'ended' BEGIN SELECT RAISE(ABORT, 'test: claim end held'); END`)
}

// A crash after Claim and before the write-ahead dispatch: the restarted
// dispatcher takes the claim over and sends the same operation ID once.
func TestReconcileRecoveryCrashBeforeDispatch(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	r := f.implementingRun("")
	attempt := r.begin("U1")
	crashed := f.dispatcher(1, nil)
	cleanTick(t, crashed)
	op := f.startOp(r.id, attempt)
	drop := holdStartDispatch(f)
	tick(t, crashed) // RecordDispatch fails; then the dispatcher dies
	drop()
	requireEqual(t, "start before the restart", f.effectStates(r.id), []string{"start intended"})
	f.clock.Advance(lease + time.Second)
	restarted := f.dispatcher(1, nil)
	cleanTick(t, restarted)
	requireEqual(t, "claims", f.claimStates(r.id), []string{attempt + " 1 revoked/taken_over", attempt + " 2 active"})
	requireEqual(t, "effects", f.effectStates(r.id), []string{"start succeeded"})
	requireEqual(t, "start operation", f.startOp(r.id, attempt), op)
	requireEqual(t, "connector calls for the start", calls(f.backend, op), []string{"Start"})
	inspection := f.inspect(op)
	requireEqual(t, "environments and agents", []int{inspection.Environments, inspection.AgentsStarted}, []int{1, 1})
}

// A Start whose reply is lost leaves the start dispatched; the next tick (or a
// new owner after a takeover) observes it before any resend, records running
// and never starts a second agent.
func TestReconcileRecoveryLostAck(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(map[bool]string{false: "same dispatcher", true: "after a takeover"}[restart], func(t *testing.T) {
			t.Parallel()
			f := newFixture(t)
			r := f.implementingRun("")
			attempt := r.begin("U1")
			d := f.dispatcher(1, nil)
			cleanTick(t, d)
			op := f.startOp(r.id, attempt)
			f.backend.LoseReply(connectortest.MethodStart, op)
			tick(t, d)
			requireEqual(t, "start with its reply lost", f.effectStates(r.id), []string{"start dispatched"})
			if restart {
				f.clock.Advance(lease + time.Second)
				d = f.dispatcher(1, nil)
			}
			cleanTick(t, d)
			requireEqual(t, "effects", f.effectStates(r.id), []string{"start succeeded"})
			requireEqual(t, "connector calls for the start", filter(calls(f.backend, op), "Start", "Observe"), []string{"Start", "Observe"})
			requireEqual(t, "agents started", f.inspect(op).AgentsStarted, 1)
		})
	}
}

// An indeterminate outcome is final for Granja: the start becomes unknown and
// the run stops blocked/unsafe_recovery in the same commit; nothing is retried,
// no effect but the stop's abort is created, and the start never succeeds.
func TestReconcileRecoveryUnknown(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	r := f.implementingRun("")
	attempt := r.begin("U1")
	d := f.dispatcher(1, nil)
	cleanTick(t, d)
	op := f.startOp(r.id, attempt)
	f.backend.Unobservable(op)
	tick(t, d)
	requireEqual(t, "run", f.runState(r.id), "blocked/done/unsafe_recovery")
	requireEqual(t, "effects after the stop", f.effectStates(r.id), []string{"start unknown", "abort intended"})
	for i := 0; i < 3; i++ {
		tick(t, d)
		requireEqual(t, "run", f.runState(r.id), "blocked/done/unsafe_recovery")
		requireEqual(t, "effects", f.effectStates(r.id), []string{"start unknown", "abort unknown"})
		requireEqual(t, "claims", f.claimStates(r.id), []string{attempt + " 1 revoked/run_stopped"})
		requireEqual(t, "Start calls", count(calls(f.backend, op), "Start"), 1)
	}
}

// The crash point inside Start (environment provisioned, agent not started,
// reply lost) never yields unknown: the next tick's Observe answers not_found and
// the same Start resumes the same environment, with one agent.
func TestReconcileRecoveryCrashInsideStart(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(map[bool]string{false: "same dispatcher", true: "after a takeover"}[restart], func(t *testing.T) {
			t.Parallel()
			f := newFixture(t)
			r := f.implementingRun("")
			attempt := r.begin("U1")
			d := f.dispatcher(1, nil)
			cleanTick(t, d)
			op := f.startOp(r.id, attempt)
			f.backend.CrashInsideStart(op)
			tick(t, d)
			crashed := f.inspect(op)
			requireEqual(t, "after the crash: environments, agents", []int{crashed.Environments, crashed.AgentsStarted}, []int{1, 0})
			if restart {
				f.clock.Advance(lease + time.Second)
				d = f.dispatcher(1, nil)
			}
			cleanTick(t, d)
			requireEqual(t, "effects", f.effectStates(r.id), []string{"start succeeded"})
			requireEqual(t, "connector calls for the start", filter(calls(f.backend, op), "Start", "Observe"), []string{"Start", "Observe", "Start"})
			resumed := f.inspect(op)
			requireEqual(t, "environments, agents", []int{resumed.Environments, resumed.AgentsStarted}, []int{1, 1})
			requireEqual(t, "environment", resumed.Ref, crashed.Ref)
		})
	}
}

// The crash point inside Terminate (tombstoned, verdict not reached, reply lost)
// on a running run's mid-run abort and on a stopped run's abort: the next tick,
// or a fresh dispatcher, resends Terminate with the same IDs; the abort
// succeeds, never failed or unknown, the slot frees for a waiting run, and the
// abort is never observed.
func TestReconcileRecoveryCrashInsideTerminate(t *testing.T) {
	for _, c := range []struct {
		name           string
		stopped, fresh bool
	}{{"mid-run", false, false}, {"mid-run fresh dispatcher", false, true}, {"stopped run", true, false},
		{"stopped run fresh dispatcher", true, true}} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			f := newFixture(t)
			d := f.dispatcher(1, nil, func(o *Options) { o.Lease = 700 * time.Second }) // outlives the jump to the deadline
			r, attempt, op := f.startedImplementer("", connectortest.Script{}, d)
			f.backend.CrashInsideTerminate(op)
			if c.stopped {
				r.stop("internal_error", "fail")
			} else {
				f.clock.Advance(601 * time.Second)
			}
			waiting := f.planningRun(false, "")
			waiting.planning("plan-1")
			tick(t, d)
			abortOp := f.abortOp(r.id, attempt)
			requireEqual(t, "abort after the crash", f.effectStates(r.id)[1], "abort dispatched")
			requireEqual(t, "waiting run's claims", len(f.claims(waiting.id)), 0)
			if c.fresh {
				if !c.stopped {
					f.clock.Advance(701 * time.Second) // past the dead owner's lease
				}
				d = f.dispatcher(1, nil)
			}
			cleanTick(t, d)
			requireEqual(t, "abort", f.effectStates(r.id)[1], "abort succeeded")
			requireEqual(t, "Terminate calls", count(calls(f.backend, op), "Terminate"), 2)
			requireEqual(t, "Observe calls", count(calls(f.backend, op), "Observe")+count(calls(f.backend, abortOp), "Observe"), 0)
			requireEqual(t, "waiting run's claims", f.claimStates(waiting.id), []string{"plan-1 1 active"})
		})
	}
}

// A dispatched start that answers not_found while its invocation's abort is
// still intended (the abort's dispatch failed in the previous tick) is not
// resent; after the abort's Terminate tombstoned it, Observe answers refused and
// the start ends failed. No Start follows the abort, and a Start after the
// Terminate is refused by the connector and runs nothing.
func TestReconcileRecoveryNoResendUnderAbort(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	w := &wrapped{Fake: f.backend.Client()}
	d := f.dispatcher(1, w, longLease)
	r := f.implementingRun("")
	attempt := r.begin("U1")
	cleanTick(t, d)
	op := f.startOp(r.id, attempt)
	f.backend.CrashInsideStart(op)
	tick(t, d)
	f.clock.Advance(601 * time.Second)
	w.failObserves = 1
	drop := holdAbortDispatch(f)
	tick(t, d)
	drop()
	requireEqual(t, "effects with the abort intended", f.effectStates(r.id), []string{"start dispatched", "abort intended"})
	startsBeforeAbort := count(calls(f.backend, op), "Start")
	tick(t, d)
	tick(t, d)
	requireEqual(t, "effects", f.effectStates(r.id), []string{"start failed", "abort succeeded"})
	requireEqual(t, "Start calls after the abort was created", count(calls(f.backend, op), "Start")-startsBeforeAbort, 0)
	requireEqual(t, "attempts", f.attempts(r.id, "U1"), []string{"1 failed/timeout", "2 active"})
	requireEqual(t, "claims", f.claimStates(r.id), []string{attempt + " 1 ended/aborted"})
	stale, err := f.backend.Client().Start(ctx(t), connector.StartRequest{OperationID: op, RunID: r.id, InvocationID: attempt,
		Workspace: "workspace/" + attempt, Manifest: []byte(`{}`), ManifestSHA256: "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a"})
	if err != nil || stale.Observation != implementation.EffectObservationRefused {
		t.Fatalf("Start after Terminate: %+v %v", stale, err)
	}
	requireEqual(t, "agents started", f.inspect(op).AgentsStarted, 0)
}

// An environment that vanishes under a started invocation (C = 1): past its
// deadline the invocation is aborted. With the provider's guarantee Terminate
// answers gone, the attempt fails timeout, the slot frees and the waiting run is
// claimed; without it the abort is unknown, the run stops unsafe_recovery, the
// slot stays held and the environment is never torn down.
func TestReconcileRecoveryVanish(t *testing.T) {
	for _, guaranteed := range []bool{true, false} {
		t.Run(map[bool]string{true: "guaranteed", false: "not guaranteed"}[guaranteed], func(t *testing.T) {
			t.Parallel()
			f := newFixture(t)
			d := f.dispatcher(1, nil, longLease)
			r, attempt, op := f.startedImplementer("", connectortest.Script{}, d)
			cleanTick(t, d) // the relay attached
			f.backend.Vanish(op, guaranteed)
			f.clock.Advance(601 * time.Second)
			waiting := f.planningRun(false, "")
			waiting.planning("plan-1")
			for i := 0; i < 3; i++ {
				tick(t, d)
			}
			if guaranteed {
				requireEqual(t, "effects", f.effectStates(r.id), []string{"start succeeded", "abort succeeded"})
				requireEqual(t, "attempts", f.attempts(r.id, "U1"), []string{"1 failed/timeout", "2 active"})
				requireEqual(t, "claims", f.claimStates(r.id), []string{attempt + " 1 ended/aborted"})
				requireEqual(t, "waiting run's claims", f.claimStates(waiting.id), []string{"plan-1 1 active"})
				return
			}
			requireEqual(t, "effects", f.effectStates(r.id), []string{"start succeeded", "abort unknown"})
			requireEqual(t, "run", f.runState(r.id), "blocked/done/unsafe_recovery")
			requireEqual(t, "waiting run's claims", len(f.claims(waiting.id)), 0)
			requireEqual(t, "Teardown calls", count(calls(f.backend, op), "Teardown"), 0)
		})
	}
}

// reserve leaves a paid call reserved: its provider blocks until the test ends,
// standing in for a Call goroutine whose dispatcher died. It presents the
// invocation's active claim's epoch (D11); a refused reservation fails the test.
func (f *fixture) reserve(runID, invocationID, callID string) {
	f.t.Helper()
	var epoch int64
	for _, claim := range f.claims(runID) {
		if claim.InvocationID == invocationID && claim.State == "active" {
			epoch = claim.Epoch
		}
	}
	release, reserved := make(chan struct{}), make(chan struct{})
	refused := make(chan error, 1)
	var done sync.WaitGroup
	done.Add(1)
	go func() {
		defer done.Done()
		_, err := f.control.Call(context.Background(), runID, repository.PaidCall{InvocationID: invocationID, CallID: callID, MaxCents: 10,
			ClaimEpoch: epoch}, func(context.Context) (repository.ProviderUsage, error) {
			close(reserved)
			<-release
			return repository.ProviderUsage{}, nil
		})
		select {
		case <-reserved:
		default:
			refused <- err
		}
	}()
	f.t.Cleanup(func() { close(release); done.Wait() })
	select {
	case <-reserved:
	case err := <-refused:
		f.t.Fatalf("reserve %s of %s: %v", callID, invocationID, err)
	}
}

func (f *fixture) spend(runID string) []string {
	f.t.Helper()
	rows, err := f.db.QueryContext(ctx(f.t), `SELECT call_id, state FROM implementation_spend WHERE run_id = ? ORDER BY reserved_version`, runID)
	if err != nil {
		f.t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var call, state string
		if err := rows.Scan(&call, &state); err != nil {
			f.t.Fatal(err)
		}
		out = append(out, call+" "+state)
	}
	return out
}

// Orphan settlement (proposal §4 rules 2–3): the reserved paid calls of an
// invocation whose claim lease expired are settled unknown in
// (reserved_version, call_id) order before any takeover; the first stops the
// run blocked/unsafe_recovery, the rest stay reserved and read unknown on the
// stopped run, and the claim is never taken over.
func TestReconcileRecoveryOrphans(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	crashed := f.dispatcher(1, nil)
	r, attempt, _ := f.startedImplementer("", connectortest.Script{}, crashed)
	f.reserve(r.id, attempt, "call-b")
	f.reserve(r.id, attempt, "call-a")
	f.clock.Advance(lease + time.Second)
	restarted := f.dispatcher(1, nil)
	cleanTick(t, restarted)
	requireEqual(t, "paid calls", f.spend(r.id), []string{"call-b settled_unknown", "call-a reserved"})
	requireEqual(t, "run", f.runState(r.id), "blocked/done/unsafe_recovery")
	requireEqual(t, "claims", f.claimStates(r.id), []string{attempt + " 1 revoked/run_stopped"})
	usage, err := f.control.Usage(ctx(t), r.id)
	if err != nil || usage.Accounting != implementation.UsageAccountingUnknown {
		t.Fatalf("usage of the stopped run: %+v %v", usage, err)
	}
	cleanTick(t, restarted)
	requireEqual(t, "effects", f.effectStates(r.id), []string{"start succeeded", "abort succeeded"})
}

// Past its deadline an invocation is aborted and its attempt fails timeout (§2
// rule 1), also when its process exits and its relay drains while the abort is
// still pending.
func TestReconcileRecoveryDeadlineAbort(t *testing.T) {
	for _, exits := range []bool{false, true} {
		t.Run(map[bool]string{false: "running", true: "exits while the abort is pending"}[exits], func(t *testing.T) {
			t.Parallel()
			f := newFixture(t)
			d := f.dispatcher(1, nil, longLease)
			r, attempt, op := f.startedImplementer("", connectortest.Script{}, d)
			f.clock.Advance(601 * time.Second)
			if exits {
				drop := holdAbortDispatch(f)
				tick(t, d)
				drop()
				if err := f.backend.RunToExit(op); err != nil {
					t.Fatal(err)
				}
				cleanTick(t, d) // the relay drains while the abort is intended; then the abort is sent
			}
			cleanTick(t, d)
			cleanTick(t, d)
			requireEqual(t, "effects", f.effectStates(r.id), []string{"start succeeded", "abort succeeded"})
			requireEqual(t, "attempts", f.attempts(r.id, "U1"), []string{"1 failed/timeout", "2 active"})
			requireEqual(t, "claims", f.claimStates(r.id), []string{attempt + " 1 ended/aborted"})
			requireEqual(t, "events", f.events(r.id), []string{"dispatcher attempt_failed:" + attempt + " fail_attempt"})
		})
	}
}

// A crash after AbortInvocation and before the abort's RecordDispatch: the same
// owner's next tick, or a new owner after a takeover, makes no second
// AbortInvocation call and step 9 dispatches the existing abort.
func TestReconcileRecoveryCrashAfterAbortInvocation(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(map[bool]string{false: "same owner", true: "owner death and takeover"}[restart], func(t *testing.T) {
			t.Parallel()
			f := newFixture(t)
			d := f.dispatcher(1, nil, func(o *Options) { o.Lease = 700 * time.Second }) // outlives the jump to the deadline
			r, attempt, _ := f.startedImplementer("", connectortest.Script{}, d)
			f.clock.Advance(601 * time.Second)
			drop := holdAbortDispatch(f)
			tick(t, d)
			drop()
			requireEqual(t, "effects after the interrupted tick", f.effectStates(r.id), []string{"start succeeded", "abort intended"})
			if restart {
				f.clock.Advance(701 * time.Second) // past the dead owner's lease
				d = f.dispatcher(1, nil)
			}
			for i := 0; i < 2; i++ {
				report := tick(t, d)
				for _, err := range report.Errors {
					t.Errorf("tick %d reported %v", i, err)
				}
			}
			requireEqual(t, "AbortInvocation commits", count(f.commands(r.id), "AbortInvocation"), 1)
			requireEqual(t, "effects", f.effectStates(r.id), []string{"start succeeded", "abort succeeded"})
			requireEqual(t, "attempts", f.attempts(r.id, "U1"), []string{"1 failed/timeout", "2 active"})
			last := f.claimStates(r.id)
			requireEqual(t, "last claim", last[len(last)-1][len(attempt):], map[bool]string{false: " 1 ended/aborted", true: " 2 ended/aborted"}[restart])
		})
	}
}

// A relay that drains past the invocation's deadline in the same tick ends the
// invocation by §2 rule 3 (C6 process_exit) and aborts nothing.
func TestReconcileRecoveryDrainedPastDeadline(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	d := f.dispatcher(1, nil, longLease)
	r, attempt, op := f.startedImplementer("", connectortest.Script{}, d)
	if err := f.backend.RunToExit(op); err != nil {
		t.Fatal(err)
	}
	f.clock.Advance(601 * time.Second)
	cleanTick(t, d)
	requireEqual(t, "AbortInvocation commits", count(f.commands(r.id), "AbortInvocation"), 0)
	requireEqual(t, "effects", f.effectStates(r.id), []string{"start succeeded"})
	requireEqual(t, "attempts", f.attempts(r.id, "U1"), []string{"1 failed/process_exit", "2 active"})
	requireEqual(t, "claims", f.claimStates(r.id), []string{attempt + " 1 ended/process_ended"})
}

// On the task's last allowed attempt a worker's death makes the C6 stop the run
// budget_limit: the claim is revoked run_stopped and EndClaim is never called;
// the next tick's terminal shutdown drives the stop's abort to gone (an exited
// process is gone), which frees the slot for a waiting run.
func TestReconcileRecoveryLastAttempt(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	d := f.dispatcher(1, nil, longLease)
	r, attempt, op := f.startedImplementer(`{"max_task_attempts":1}`, connectortest.Script{}, d)
	if err := f.backend.RunToExit(op); err != nil {
		t.Fatal(err)
	}
	waiting := f.planningRun(false, "")
	waiting.planning("plan-1")
	cleanTick(t, d)
	requireEqual(t, "run", f.runState(r.id), "budget_exhausted/done/budget_limit")
	requireEqual(t, "claims", f.claimStates(r.id), []string{attempt + " 1 revoked/run_stopped"})
	requireEqual(t, "effects", f.effectStates(r.id), []string{"start succeeded", "abort intended"})
	requireEqual(t, "waiting run's claims while the abort holds the slot", len(f.claims(waiting.id)), 0)
	cleanTick(t, d)
	requireEqual(t, "effects", f.effectStates(r.id), []string{"start succeeded", "abort succeeded"})
	requireEqual(t, "EndClaim commits", count(f.commands(r.id), "EndClaim"), 0)
	requireEqual(t, "waiting run's claims", f.claimStates(waiting.id), []string{"plan-1 1 active"})
}

// A crash between the C6 and EndClaim: the claim stays active (the durable
// to-do), so the run's next invocation is not claimed; after a takeover the new
// owner drains the relay again, finds the attempt failed, delivers no second C6
// and ends the claim, and only then is the next invocation claimed. The C6's
// event ID is derived from the attempt (attempt_failed:<attempt ID>), so it
// replays for any owner.
func TestReconcileRecoveryCrashBetweenC6AndEndClaim(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	crashed := f.dispatcher(1, nil)
	r, attempt, op := f.startedImplementer("", connectortest.Script{}, crashed)
	if err := f.backend.RunToExit(op); err != nil {
		t.Fatal(err)
	}
	drop := holdEndClaim(f)
	tick(t, crashed)
	requireEqual(t, "attempts after the C6", f.attempts(r.id, "U1"), []string{"1 failed/process_exit", "2 active"})
	successor := f.attemptID(r.id, "U1", 2)
	r.invoke(repository.InvocationRequest{ID: successor, Kind: repository.InvocationImplementer})
	tick(t, crashed)
	requireEqual(t, "claims while the first claim is active", f.claimStates(r.id), []string{attempt + " 1 active"})
	drop() // the crashed dispatcher never ticks again
	f.clock.Advance(lease + time.Second)
	restarted := f.dispatcher(1, nil)
	cleanTick(t, restarted)
	requireEqual(t, "claims", f.claimStates(r.id), []string{attempt + " 1 revoked/taken_over", attempt + " 2 ended/process_ended",
		successor + " 1 active"})
	requireEqual(t, "C6 commits", count(f.commands(r.id), "FailAttempt"), 1)
	requireEqual(t, "events", f.events(r.id), []string{"dispatcher attempt_failed:" + attempt + " fail_attempt"})
	commands := f.commands(r.id)
	requireEqual(t, "last commands", commands[len(commands)-2:], []string{"EndClaim", "Claim"})
	requireEqual(t, "attempts", f.attempts(r.id, "U1"), []string{"1 failed/process_exit", "2 active"})
	_, replay, err := f.control.DeliverEvent(ctx(t), repository.EventRequest{RunID: r.id, InvocationID: attempt, Epoch: 2,
		EventID: "attempt_failed:" + attempt, Payload: repository.AttemptFailureEvent{Cause: repository.AttemptCauseProcessExit}})
	if err != nil || !replay.Replayed || replay.Successor == nil || replay.Successor.ID != successor {
		t.Fatalf("the derived C6 event ID replays: %+v %v", replay, err)
	}
}

// A normal end: the agent's C5 commits, the relay drains, and the claim ends
// process_ended with no C6 (the attempt is reported).
func TestReconcileRecoveryNormalEnd(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	d := f.dispatcher(1, nil, longLease)
	r := f.implementingRun("")
	attempt := r.begin("U1")
	f.launches.script(attempt, connectortest.Script{Messages: []connector.AgentMessage{reportMessage("report-1", attempt)}})
	cleanTick(t, d)
	cleanTick(t, d)
	if err := f.backend.RunToExit(f.startOp(r.id, attempt)); err != nil {
		t.Fatal(err)
	}
	cleanTick(t, d)
	requireEqual(t, "attempts", f.attempts(r.id, "U1"), []string{"1 reported"})
	requireEqual(t, "events", f.events(r.id), []string{"invocation:" + attempt + " report-1 report_attempt"})
	requireEqual(t, "claims", f.claimStates(r.id), []string{attempt + " 1 ended/process_ended"})
}

// A worker's death with no further events: the relay drains with no message,
// the C6 (process_exit) commits, then EndClaim, and only then is the run's next
// invocation claimed; while EndClaim cannot commit, no new invocation starts and
// the dead operation is never started again.
func TestReconcileRecoveryWorkerDeath(t *testing.T) {
	for _, endHeld := range []bool{false, true} {
		t.Run(map[bool]string{false: "ends", true: "EndClaim held"}[endHeld], func(t *testing.T) {
			t.Parallel()
			f := newFixture(t)
			d := f.dispatcher(1, nil, longLease)
			r, attempt, op := f.startedImplementer("", connectortest.Script{}, d)
			next := r.begin("U2")
			if err := f.backend.RunToExit(op); err != nil {
				t.Fatal(err)
			}
			if endHeld {
				holdEndClaim(f)
			}
			tick(t, d)
			tick(t, d)
			requireEqual(t, "U1 attempts", f.attempts(r.id, "U1"), []string{"1 failed/process_exit", "2 active"})
			requireEqual(t, "C6 commits", count(f.commands(r.id), "FailAttempt"), 1)
			requireEqual(t, "Start calls of the dead operation", count(calls(f.backend, op), "Start"), 1)
			if endHeld {
				requireEqual(t, "claims", f.claimStates(r.id), []string{attempt + " 1 active"})
				return
			}
			requireEqual(t, "claims", f.claimStates(r.id), []string{attempt + " 1 ended/process_ended", next + " 1 active"})
			commands := f.commands(r.id)
			i := strings.Index(strings.Join(commands, " "), "FailAttempt EndClaim Claim")
			if i < 0 {
				t.Fatalf("want FailAttempt, EndClaim, Claim in order: %v", commands)
			}
		})
	}
}

// A refused start (here: a service image the connector cannot use) ends the
// claim start_failed after the C6 process_exit (Q2).
func TestReconcileRecoveryStartRefused(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.backend.SetImageMissing(serviceImage)
	f.launches.services = []connector.ServiceSpec{{Name: "database", Image: serviceImage}}
	d := f.dispatcher(1, nil, longLease)
	r := f.implementingRun("")
	attempt := r.begin("U1")
	cleanTick(t, d)
	cleanTick(t, d)
	cleanTick(t, d)
	requireEqual(t, "effects", f.effectStates(r.id), []string{"start failed"})
	requireEqual(t, "attempts", f.attempts(r.id, "U1"), []string{"1 failed/process_exit", "2 active"})
	requireEqual(t, "claims", f.claimStates(r.id), []string{attempt + " 1 ended/start_failed"})
	requireEqual(t, "events", f.events(r.id), []string{"dispatcher attempt_failed:" + attempt + " fail_attempt"})
}

// A planning invocation, and an evaluation invocation whose ID equals an active
// attempt's, end with no C6 once their relay drains (C = 1), and the waiting run
// is claimed in the same tick.
func TestReconcileRecoveryNonImplementerEnd(t *testing.T) {
	for _, kind := range []string{"planning", "evaluation"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			f := newFixture(t)
			d := f.dispatcher(1, nil, longLease)
			var a *run
			var invocation string
			if kind == "planning" {
				a = f.planningRun(false, "")
				invocation = a.planning("plan-1")
			} else {
				a = f.implementingRun("")
				control, attempt, err := f.control.BeginTask(ctx(t), a.id, a.version, "U1")
				a.accept(control, err, "begin U1")
				invocation = attempt.ID
				a.invoke(repository.InvocationRequest{ID: invocation, Kind: repository.InvocationEvaluation,
					Gate: implementation.EvidenceKey{Purpose: implementation.EvidencePurposeTaskCheck, TaskID: "U1", BaseCommit: baseCommit,
						CandidateHead: candidateCommit}})
			}
			cleanTick(t, d)
			b := f.planningRun(false, "")
			b.planning("plan-1")
			cleanTick(t, d)
			if err := f.backend.RunToExit(f.startOp(a.id, invocation)); err != nil {
				t.Fatal(err)
			}
			cleanTick(t, d)
			requireEqual(t, "A's claims", f.claimStates(a.id), []string{invocation + " 1 ended/process_ended"})
			requireEqual(t, "A's events", len(f.events(a.id)), 0)
			requireEqual(t, "B's claims", f.claimStates(b.id), []string{"plan-1 1 active"})
			if kind == "evaluation" {
				requireEqual(t, "attempt with the evaluation's ID", f.attempts(a.id, "U1"), []string{"1 active"})
			}
		})
	}
}

// Two attempts of one task failing in sequence get one C6 each, each with its
// own derived event ID.
func TestReconcileRecoveryTwoAttemptsInSequence(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	d := f.dispatcher(1, nil, longLease)
	r, first, op := f.startedImplementer("", connectortest.Script{}, d)
	if err := f.backend.RunToExit(op); err != nil {
		t.Fatal(err)
	}
	cleanTick(t, d)
	second := f.attemptID(r.id, "U1", 2)
	r.invoke(repository.InvocationRequest{ID: second, Kind: repository.InvocationImplementer})
	cleanTick(t, d)
	cleanTick(t, d)
	if err := f.backend.RunToExit(f.startOp(r.id, second)); err != nil {
		t.Fatal(err)
	}
	cleanTick(t, d)
	requireEqual(t, "attempts", f.attempts(r.id, "U1"), []string{"1 failed/process_exit", "2 failed/process_exit", "3 active"})
	requireEqual(t, "events", f.events(r.id), []string{"dispatcher attempt_failed:" + first + " fail_attempt",
		"dispatcher attempt_failed:" + second + " fail_attempt"})
	requireEqual(t, "claims", f.claimStates(r.id), []string{first + " 1 ended/process_ended", second + " 1 ended/process_ended"})
}

// A restarted dispatcher (new owner, new client) drives a dead owner's stopped
// run's abort through terminal shutdown.
func TestReconcileRecoveryRestartDrivesStoppedAborts(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	dead := f.dispatcher(1, nil)
	r, _, op := f.startedImplementer("", connectortest.Script{}, dead)
	r.stop("internal_error", "fail")
	restartedClient := f.backend.Client()
	cleanTick(t, f.dispatcher(1, restartedClient))
	requireEqual(t, "effects", f.effectStates(r.id), []string{"start succeeded", "abort succeeded"})
	var terminatedBy []string
	for _, call := range f.backend.Calls() {
		if call.Method == "Terminate" && call.StartOperationID == op {
			terminatedBy = append(terminatedBy, call.Client)
		}
	}
	requireEqual(t, "Terminate callers", terminatedBy, []string{restartedClient.ClientID()})
	var shutdownVersion sql.NullInt64
	if err := f.db.QueryRowContext(ctx(t), `SELECT outcome_version FROM implementation_effects WHERE kind = 'abort' AND run_id = ?`, r.id).
		Scan(&shutdownVersion); err != nil || shutdownVersion.Valid {
		t.Fatalf("shutdown outcome version: %v %v (a stopped run's shutdown bumps no version)", shutdownVersion, err)
	}
}

// A dispatcher whose own lease expired (a tick longer than λ) cannot renew it
// (ErrLeaseExpired) and takes its own claim over: epoch 2, same owner, same
// start operation; its relay reopens and the agent's C5 commits under epoch 2.
func TestReconcileRecoveryOwnLeaseExpired(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	d := f.dispatcher(1, nil)
	r := f.implementingRun("")
	attempt := r.begin("U1")
	f.launches.script(attempt, connectortest.Script{Messages: []connector.AgentMessage{reportMessage("report-1", attempt)}})
	cleanTick(t, d)
	cleanTick(t, d)
	op := f.startOp(r.id, attempt)
	f.clock.Advance(lease + time.Second)
	if err := f.backend.RunToExit(op); err != nil {
		t.Fatal(err)
	}
	cleanTick(t, d)
	claims := f.claims(r.id)
	requireEqual(t, "claims", f.claimStates(r.id), []string{attempt + " 1 revoked/taken_over", attempt + " 2 ended/process_ended"})
	requireEqual(t, "owners", []string{claims[0].Owner, claims[1].Owner}, []string{d.Owner(), d.Owner()})
	requireEqual(t, "start operation", f.startOp(r.id, attempt), op)
	requireEqual(t, "attempts", f.attempts(r.id, "U1"), []string{"1 reported"})
}
