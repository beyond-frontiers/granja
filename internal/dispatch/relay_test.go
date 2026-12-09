package dispatch

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"granja/internal/connector"
	"granja/internal/connector/connectortest"
)

// TestReconcileRelay… : tick step 7 (proposal §4 step 7, §2 rule 3): the relay
// precedes supervision, each read is bounded by the relay poll timeout and each
// claim by the relay batch, a failed delivery is kept and delivered first next
// tick, a rejected message is passed over, the channel is closed after the
// claim ends or is revoked and before a reopen, and only a drained relay (never
// Observe, never an Attach error) ends an invocation.

// startedImplementer is an implementing run whose task U1's implementer
// invocation runs script under a dispatcher of capacity maxAgents with a one-hour
// lease; it returns the run, the attempt ID, the start operation and the
// dispatcher, after the tick that started the agent.
func (f *fixture) startedImplementer(limits string, script connectortest.Script, d *Dispatcher) (*run, string, string) {
	f.t.Helper()
	r := f.implementingRun(limits)
	attempt := r.begin("U1")
	f.launches.script(attempt, script)
	cleanTick(f.t, d) // claim
	cleanTick(f.t, d) // dispatch and start
	op := f.startOp(r.id, attempt)
	requireEqual(f.t, "start", f.effectStates(r.id), []string{"start succeeded"})
	return r, attempt, op
}

func longLease(o *Options) { o.Lease = time.Hour }

// A C5 emitted before the agent exited commits before any C6 can: the fake
// reports exited while the relay has not read the message (its Attach fails
// once), and nothing ends on that; the next tick relays the C5 and drains, so the
// attempt is reported, no C6 follows and the claim ends process_ended. A relay
// whose Attach keeps failing leaves the invocation not ended until its deadline,
// when it is aborted.
func TestReconcileRelayBeforeC6(t *testing.T) {
	t.Run("exited before the relay read", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		d := f.dispatcher(1, nil, longLease)
		var attempt string
		r := f.implementingRun("")
		attempt = r.begin("U1")
		f.launches.script(attempt, connectortest.Script{Messages: []connector.AgentMessage{reportMessage("report-1", attempt)}})
		cleanTick(t, d)
		cleanTick(t, d)
		op := f.startOp(r.id, attempt)
		if err := f.backend.RunToExit(op); err != nil {
			t.Fatal(err)
		}
		observed, err := f.backend.Client().Observe(ctx(t), op)
		if err != nil || observed.Observation != "exited" {
			t.Fatalf("observe before the relay read: %+v %v", observed, err)
		}
		f.backend.FailAttach(op, 1)
		tick(t, d)
		requireEqual(t, "attempts while the C5 is unrelayed", f.attempts(r.id, "U1"), []string{"1 active"})
		requireEqual(t, "claims while the C5 is unrelayed", f.claimStates(r.id), []string{attempt + " 1 active"})
		cleanTick(t, d)
		requireEqual(t, "attempts", f.attempts(r.id, "U1"), []string{"1 reported"})
		requireEqual(t, "events", f.events(r.id), []string{"invocation:" + attempt + " report-1 report_attempt"})
		requireEqual(t, "claims", f.claimStates(r.id), []string{attempt + " 1 ended/process_ended"})
	})
	t.Run("attach keeps failing", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		d := f.dispatcher(1, nil, longLease)
		r, attempt, op := f.startedImplementer("", connectortest.Script{}, d)
		f.backend.FailAttach(op, 1000)
		if err := f.backend.RunToExit(op); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 3; i++ {
			tick(t, d)
			requireEqual(t, "claims", f.claimStates(r.id), []string{attempt + " 1 active"})
			requireEqual(t, "attempts", f.attempts(r.id, "U1"), []string{"1 active"})
		}
		f.clock.Advance(601 * time.Second) // past the invocation deadline (implementation_timeout_seconds 600)
		tick(t, d)
		tick(t, d)
		requireEqual(t, "effects", f.effectStates(r.id), []string{"start succeeded", "abort succeeded"})
		requireEqual(t, "attempts", f.attempts(r.id, "U1"), []string{"1 failed/timeout", "2 active"})
		requireEqual(t, "claims", f.claimStates(r.id), []string{attempt + " 1 ended/aborted"})
	})
}

// With three own claims (C = 3) — a silent agent past its deadline, an agent that
// emits a C5 and an agent that emits without end — and a relay batch of 2, one
// tick under a bounded context commits the C5, aborts the silent invocation and
// relays exactly one batch of the flood; the flood's rest follows in order on
// later ticks.
func TestReconcileRelayPollBound(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	d := f.dispatcher(3, nil, longLease, func(o *Options) { o.RelayBatch = 2 })
	silent := f.implementingRun(`{"implementation_timeout_seconds":60}`)
	silent.begin("U1")
	reporting := f.implementingRun("")
	reportingAttempt := reporting.begin("U1")
	flooding := f.implementingRun("")
	floodingAttempt := flooding.begin("U1")
	f.launches.script(reportingAttempt, connectortest.Script{Messages: []connector.AgentMessage{reportMessage("report-1", reportingAttempt)}})
	flood := evidenceMessage("flood", "U1")
	f.launches.script(floodingAttempt, connectortest.Script{Flood: &flood})
	cleanTick(t, d)
	cleanTick(t, d)
	if err := f.backend.Advance(f.startOp(reporting.id, reportingAttempt)); err != nil {
		t.Fatal(err)
	}
	f.clock.Advance(61 * time.Second) // past the silent invocation's deadline only
	c, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	report := d.Tick(c)
	if len(report.Errors) != 0 {
		t.Fatalf("tick reported errors: %v", report.Errors)
	}
	requireEqual(t, "reporting attempt", f.attempts(reporting.id, "U1"), []string{"1 reported"})
	requireEqual(t, "silent invocation's effects", f.effectStates(silent.id), []string{"start succeeded", "abort succeeded"})
	requireEqual(t, "silent invocation's commands", count(f.commands(silent.id), "AbortInvocation"), 1)
	producer := "invocation:" + floodingAttempt
	requireEqual(t, "flood relayed in the first tick", f.events(flooding.id), []string{
		producer + " flood-1 record_evidence", producer + " flood-2 record_evidence"})
	cleanTick(t, d)
	requireEqual(t, "flood relayed by the second tick", f.events(flooding.id), []string{
		producer + " flood-1 record_evidence", producer + " flood-2 record_evidence",
		producer + " flood-3 record_evidence", producer + " flood-4 record_evidence"})
}

// A delivery error that is not a rejection (a temporary trigger aborts one claim's
// C5 event row) keeps the message: nothing more of that claim is relayed in the
// tick while the other claim's C5 commits; next tick the kept C5 commits first,
// then its evidence, and the claim ends process_ended with no C6. The case runs
// with the trigger on each claim in turn, so one run has the failing claim
// visited first.
func TestReconcileRelayFailedDelivery(t *testing.T) {
	for _, failing := range []int{0, 1} {
		t.Run([]string{"first run fails", "second run fails"}[failing], func(t *testing.T) {
			t.Parallel()
			f := newFixture(t)
			d := f.dispatcher(2, nil, longLease)
			runs := []*run{f.implementingRun(""), f.implementingRun("")}
			attempts := []string{runs[0].begin("U1"), runs[1].begin("U1")}
			for _, attempt := range attempts {
				f.launches.script(attempt, connectortest.Script{Messages: []connector.AgentMessage{
					reportMessage("report-"+attempt, attempt), evidenceMessage("evidence-"+attempt, "U1")}})
			}
			cleanTick(t, d)
			cleanTick(t, d)
			for i, r := range runs {
				if err := f.backend.RunToExit(f.startOp(r.id, attempts[i])); err != nil {
					t.Fatal(err)
				}
			}
			fail, pass := failing, 1-failing
			drop := f.trigger("fail_event_insert", `BEFORE INSERT ON implementation_events
				WHEN NEW.event_id = 'report-`+attempts[fail]+`' BEGIN SELECT RAISE(ABORT, 'test: event row refused'); END`)
			c, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			report := d.Tick(c)
			if len(report.Errors) != 1 || !strings.Contains(report.Errors[0].Error(), "test: event row refused") {
				t.Fatalf("report: %v", report.Errors)
			}
			requireEqual(t, "failing run's events", len(f.events(runs[fail].id)), 0)
			requireEqual(t, "failing run's attempt", f.attempts(runs[fail].id, "U1"), []string{"1 active"})
			requireEqual(t, "other run's attempt", f.attempts(runs[pass].id, "U1"), []string{"1 reported"})
			drop()
			cleanTick(t, d)
			producer := "invocation:" + attempts[fail]
			requireEqual(t, "failing run's events", f.events(runs[fail].id), []string{
				producer + " report-" + attempts[fail] + " report_attempt", producer + " evidence-" + attempts[fail] + " record_evidence"})
			requireEqual(t, "failing run's attempt", f.attempts(runs[fail].id, "U1"), []string{"1 reported"})
			requireEqual(t, "failing run's claims", f.claimStates(runs[fail].id), []string{attempts[fail] + " 1 ended/process_ended"})
		})
	}
}

// A message DeliverEvent rejects (evidence with a purpose the run does not
// know) is passed over: in the same tick the C5 behind it commits, the relay
// drains and the claim ends. A C6-shaped message from the agent is never
// delivered.
func TestReconcileRelayRejectedMessage(t *testing.T) {
	scripts := map[string]connector.AgentMessage{
		"unknown evidence purpose": {EventID: "bogus-1", Payload: json.RawMessage(`{"command":"record_evidence","evidence":{` +
			`"Purpose":"bogus","ProducerRole":"tester","TaskID":"U1","Result":"pass","ArtifactSHA256":"` + evidenceSHA + `","Detail":"e30="}}`)},
		"agent C6": {EventID: "failed-1", Payload: json.RawMessage(`{"command":"fail_attempt","cause":"process_exit"}`)},
	}
	for name, first := range scripts {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newFixture(t)
			d := f.dispatcher(1, nil, longLease)
			r := f.implementingRun("")
			attempt := r.begin("U1")
			f.launches.script(attempt, connectortest.Script{Messages: []connector.AgentMessage{first, reportMessage("report-1", attempt)}})
			cleanTick(t, d)
			cleanTick(t, d)
			if err := f.backend.RunToExit(f.startOp(r.id, attempt)); err != nil {
				t.Fatal(err)
			}
			report := cleanTick(t, d)
			wantRejected := 0
			if name == "unknown evidence purpose" {
				wantRejected = 1
			}
			requireEqual(t, "rejected messages", len(report.Rejected), wantRejected)
			requireEqual(t, "events", f.events(r.id), []string{"invocation:" + attempt + " report-1 report_attempt"})
			requireEqual(t, "attempts", f.attempts(r.id, "U1"), []string{"1 reported"})
			requireEqual(t, "claims", f.claimStates(r.id), []string{attempt + " 1 ended/process_ended"})
			requireEqual(t, "evidence rows", f.evidenceRows(r.id), 2) // the specification and plan of the fixture
		})
	}
}

func (f *fixture) evidenceRows(runID string) int {
	f.t.Helper()
	var n int
	if err := f.db.QueryRowContext(ctx(f.t), `SELECT count(*) FROM implementation_evidence WHERE run_id = ?`, runID).Scan(&n); err != nil {
		f.t.Fatal(err)
	}
	return n
}

// closes counts the Close calls of channels of startOp in the call log.
func closes(backend *connectortest.Backend, startOp string) int {
	return count(calls(backend, startOp), connectortest.MethodClose)
}

// The dispatcher closes each agent channel after EndClaim, after a Stop revokes
// the claim, after a takeover revokes it (the old owner's next tick), and before
// the reopen that follows a channel error (the reopened channel replays and the
// C5 commits once).
func TestReconcileRelayChannelClosed(t *testing.T) {
	t.Run("after EndClaim", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		d := f.dispatcher(1, nil, longLease)
		r, attempt, op := f.startedImplementer("", connectortest.Script{}, d)
		cleanTick(t, d) // attached, nothing ready
		requireEqual(t, "closes while running", closes(f.backend, op), 0)
		if err := f.backend.RunToExit(op); err != nil {
			t.Fatal(err)
		}
		cleanTick(t, d)
		requireEqual(t, "claims", f.claimStates(r.id), []string{attempt + " 1 ended/process_ended"})
		requireEqual(t, "closes after EndClaim", closes(f.backend, op), 1)
	})
	t.Run("after a stop", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		d := f.dispatcher(1, nil, longLease)
		r, _, op := f.startedImplementer("", connectortest.Script{}, d)
		cleanTick(t, d)
		r.stop("internal_error", "fail")
		cleanTick(t, d)
		requireEqual(t, "closes after the stop", closes(f.backend, op), 1)
	})
	t.Run("after a takeover", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		old := f.dispatcher(1, nil)
		r, attempt, op := f.startedImplementer("", connectortest.Script{}, old)
		cleanTick(t, old)
		f.clock.Advance(lease + time.Second)
		cleanTick(t, f.dispatcher(1, nil))
		requireEqual(t, "claims", f.claimStates(r.id), []string{attempt + " 1 revoked/taken_over", attempt + " 2 active"})
		closesBefore := closes(f.backend, op)
		tick(t, old)
		requireEqual(t, "closes by the old owner's next tick", closes(f.backend, op)-closesBefore, 1)
	})
	t.Run("before a reopen", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		d := f.dispatcher(1, nil, longLease)
		r := f.implementingRun("")
		attempt := r.begin("U1")
		f.launches.script(attempt, connectortest.Script{Messages: []connector.AgentMessage{reportMessage("report-1", attempt)}})
		cleanTick(t, d)
		cleanTick(t, d)
		op := f.startOp(r.id, attempt)
		cleanTick(t, d) // attached
		f.backend.BreakChannelOnce(op)
		if err := f.backend.RunToExit(op); err != nil {
			t.Fatal(err)
		}
		tick(t, d)
		cleanTick(t, d)
		requireEqual(t, "channel calls", filter(calls(f.backend, op), "Attach", "Close"), []string{"Attach", "Close", "Attach", "Close"})
		requireEqual(t, "events", f.events(r.id), []string{"invocation:" + attempt + " report-1 report_attempt"})
		requireEqual(t, "claims", f.claimStates(r.id), []string{attempt + " 1 ended/process_ended"})
	})
}

func filter(values []string, keep ...string) []string {
	var out []string
	for _, v := range values {
		for _, k := range keep {
			if v == k {
				out = append(out, v)
			}
		}
	}
	return out
}

// A succeeded start is never ended by an observation: with the relay unable to
// attach, an agent observed exited or indeterminate (or a connector answering
// not_found) writes nothing, and the dispatcher never even calls Observe for
// the start; past the deadline the abort's Terminate decides.
func TestReconcileRelayNotEndedByObserve(t *testing.T) {
	cases := []struct {
		name    string
		fault   func(f *fixture, w *wrapped, op string)
		effects []string
		run     string
	}{
		{"exited", func(f *fixture, w *wrapped, op string) {
			if err := f.backend.RunToExit(op); err != nil {
				f.t.Fatal(err)
			}
		}, []string{"start succeeded", "abort succeeded"}, "running/implementing"},
		{"indeterminate", func(f *fixture, w *wrapped, op string) { f.backend.Unobservable(op) },
			[]string{"start succeeded", "abort unknown"}, "blocked/done/unsafe_recovery"},
		{"not_found", func(f *fixture, w *wrapped, op string) { w.observeAs = "not_found" },
			[]string{"start succeeded", "abort succeeded"}, "running/implementing"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			f := newFixture(t)
			w := &wrapped{Fake: f.backend.Client()}
			d := f.dispatcher(1, w, longLease)
			r, attempt, op := f.startedImplementer("", connectortest.Script{}, d)
			f.backend.FailAttach(op, 1000)
			c.fault(f, w, op)
			var observed sync.Mutex
			observes := 0
			w.mu.Lock()
			w.beforeCall = func(method, operationID string) {
				if method == "Observe" && operationID == op {
					observed.Lock()
					observes++
					observed.Unlock()
				}
			}
			w.mu.Unlock()
			before := f.dbState()
			for i := 0; i < 3; i++ {
				tick(t, d)
				requireEqual(t, "database", f.dbState(), before)
			}
			f.clock.Advance(601 * time.Second)
			tick(t, d)
			tick(t, d)
			requireEqual(t, "effects", f.effectStates(r.id), c.effects)
			requireEqual(t, "run", f.runState(r.id), c.run)
			observed.Lock()
			requireEqual(t, "Observe calls for the succeeded start", observes, 0)
			observed.Unlock()
			if c.run == "running/implementing" {
				requireEqual(t, "attempts", f.attempts(r.id, "U1"), []string{"1 failed/timeout", "2 active"})
				requireEqual(t, "claims", f.claimStates(r.id), []string{attempt + " 1 ended/aborted"})
			}
		})
	}
}
