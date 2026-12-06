package repository

import (
	"database/sql"
	"errors"
	"reflect"
	"testing"

	"granja/internal/implementation"
)

// ledgerRun is a finalRun whose task P1 has begun and whose attempt is
// registered as an implementer invocation, so it can make paid calls.
func (f *runControlFixture) ledgerRun(t *testing.T, key string) *finalRun {
	t.Helper()
	run := f.finalRun(t, key)
	run.attempt = run.begin(t, "P1")
	run.invoke(t, implementerInvocation(run.attempt.ID))
	return run
}

// toWaitingForCI finishes P1 and moves the run to waiting_for_ci through the
// real commands.
func (r *finalRun) toWaitingForCI(t *testing.T) {
	t.Helper()
	r.finish(t, "P1", r.attempt, candidateX, "C1", "C2")
	r.completeTasks(t)
	r.advance(t, "waiting_for_ci")
}

// S9 ledger condition through commands (D10): a reservation still outstanding
// in waiting_for_ci leaves the run not succeeded although a passing
// known/reserved=0 usage row was recorded through C17 after the last attempt
// ended; RecordUsageSettlement refuses too. Settling the call (accepted after
// the attempt ended, I6) is the only change needed to succeed.
func TestBudgetSuccessOutstandingReservation(t *testing.T) {
	f := newBudgetFixture(t)
	run := f.ledgerRun(t, "ledger-outstanding")
	run.reserve(t, PaidCall{InvocationID: run.attempt.ID, CallID: "call-1", MaxCents: 60})
	run.toWaitingForCI(t)
	run.settle(t, allSettlements...)
	requireUsage(t, f.control, run.id, implementation.UsageFacts{Accounting: "known", ModelCostCents: cents(0), ReservedCents: 60})

	run.requireNotSucceeded(t, "usage_settled", "spend ledger has an outstanding reservation (reserved cents: 60)")
	before := snapshotSpend(t, f.db, run.id)
	control, evidence, err := f.control.RecordUsageSettlement(admissionContext(t), run.id, run.version)
	if control != nil || evidence != nil || !errors.Is(err, ErrUsageNotSettled) {
		t.Fatalf("usage settlement with an outstanding reservation: control=%v evidence=%v error=%v", control != nil, evidence != nil, err)
	}
	requireSpendUnchanged(t, f.db, run.id, before)

	run.settleKnown(t, run.attempt.ID, "call-1", 45)
	succeeded := run.succeed(t)
	if succeeded.Position != controlPosition("succeeded", "done") {
		t.Fatalf("run after settlement: %+v", succeeded.Position)
	}
}

// Clean ledger plus RecordUsageSettlement: a run whose only paid call settled
// known succeeds on the ledger-derived usage row, exactly once.
func TestBudgetSuccessAfterRecordUsageSettlement(t *testing.T) {
	const detail = `{"accounting":"known","model_cost_usd_cents":45,"reserved":0}`
	f := newBudgetFixture(t)
	run := f.ledgerRun(t, "ledger-clean")
	provider := newFakeProvider(t, f.path, run.id)
	run.call(t, provider, "model", PaidCall{InvocationID: run.attempt.ID, CallID: "call-1", MaxCents: 60}, known(45))
	run.toWaitingForCI(t)
	run.settle(t, "ci", "publication_reconciliation")
	run.requireNotSucceeded(t, "usage_settled", "no passing usage settlement")

	control, evidence, err := f.control.RecordUsageSettlement(admissionContext(t), run.id, run.version)
	run.accept(t, control, err, "record usage settlement")
	if string(evidence.Detail) != detail || evidence.Result != "pass" || evidence.ProducerRole != "accountant" {
		t.Fatalf("usage settlement evidence: %+v detail %s", evidence, evidence.Detail)
	}
	succeeded := run.succeed(t)
	if succeeded.Position != controlPosition("succeeded", "done") {
		t.Fatalf("run: %+v", succeeded.Position)
	}

	before := snapshotRun(t, f.db, run.id)
	again, err := f.control.Succeed(admissionContext(t), run.id, run.version)
	if again != nil || !errors.Is(err, implementation.ErrTerminal) {
		t.Fatalf("second Succeed: snapshot=%v error=%v", again != nil, err)
	}
	requireRunUnchanged(t, f.db, run.id, before)
	var succeeds []int64
	for _, tr := range readTransitions(t, f.db, run.id) {
		if tr.Command == "Succeed" {
			succeeds = append(succeeds, tr.Version)
		}
	}
	if !reflect.DeepEqual(succeeds, []int64{run.version}) {
		t.Fatalf("Succeed transition records at versions %v; want one at %d", succeeds, run.version)
	}
	if provider.count() != 1 {
		t.Fatalf("provider calls: %d", provider.count())
	}
}

// insertSpendFixture inserts, by direct SQL inside tx (a labelled fixture that
// loadFactsIn rolls back), an invocation of runID and one paid call of it in
// state. No command leaves a settled_unknown row on a running run, because
// SettleUnknown stops the run in the same commit (D4); so the unknown clause of
// S9 is reachable only this way. Versions are ones no commit of the run made.
func insertSpendFixture(t *testing.T, tx *sql.Tx, runID, invocationID string, reservedCents int64, state string, observedCents sql.NullInt64) {
	t.Helper()
	txFixture(t, tx, `INSERT INTO implementation_invocations (run_id, invocation_id, kind, gate, started_version, started_at, deadline_at)
		VALUES (?, ?, 'planning', NULL, 10000, 'fixture', 'fixture')`, runID, invocationID)
	settled := sql.NullInt64{}
	if state != "reserved" {
		settled = sql.NullInt64{Int64: 10001, Valid: true}
	}
	txFixture(t, tx, `INSERT INTO implementation_spend (run_id, invocation_id, call_id, reserved_cents, state, observed_cents,
		reserved_version, settled_version) VALUES (?, ?, 'call-1', ?, ?, ?, 10000, ?)`,
		runID, invocationID, reservedCents, state, observedCents, settled)
}

// loadSuccessFacts reads this run's ledger into the S9 facts, and EvaluateSuccess
// names the ledger prerequisite (usage_settled) for an unknown settlement or an
// outstanding reservation on a run that is otherwise ready. Fixtures are
// direct SQL, rolled back; two runs share the database: run B's ledger never
// counts for run A, neither its unknown row nor its clean one.
func TestBudgetSuccessFactsLedger(t *testing.T) {
	f := newBudgetFixture(t)
	a := f.readyRun(t, "ledger-facts-a")
	b := f.readyRun(t, "ledger-facts-b")
	none := sql.NullInt64{}
	cases := []struct {
		name        string
		fixture     func(tx *sql.Tx)
		outstanding int64
		unknown     bool
		reason      string // empty: run A may succeed
	}{
		{"no spend", nil, 0, false, ""},
		{"settled known", func(tx *sql.Tx) {
			insertSpendFixture(t, tx, a.id, "inv-a", 40, "settled_known", observed(25))
		}, 0, false, ""},
		{"settled unknown", func(tx *sql.Tx) {
			insertSpendFixture(t, tx, a.id, "inv-a", 40, "settled_unknown", none)
		}, 0, true, "spend ledger has a settlement whose charge is unknown"},
		{"outstanding reservation", func(tx *sql.Tx) {
			insertSpendFixture(t, tx, a.id, "inv-a", 7, "reserved", none)
		}, 7, false, "spend ledger has an outstanding reservation (reserved cents: 7)"},
		{"unknown settlement and outstanding reservation", func(tx *sql.Tx) {
			insertSpendFixture(t, tx, a.id, "inv-a", 40, "settled_unknown", none)
			insertSpendFixture(t, tx, a.id, "inv-a2", 7, "reserved", none)
		}, 7, true, "spend ledger has a settlement whose charge is unknown"},
		{"other run unknown and outstanding do not block", func(tx *sql.Tx) {
			insertSpendFixture(t, tx, b.id, "inv-b", 40, "settled_unknown", none)
			insertSpendFixture(t, tx, b.id, "inv-b2", 7, "reserved", none)
		}, 0, false, ""},
		{"other run clean ledger does not help", func(tx *sql.Tx) {
			insertSpendFixture(t, tx, a.id, "inv-a", 40, "settled_unknown", none)
			insertSpendFixture(t, tx, b.id, "inv-b", 40, "settled_known", observed(40))
		}, 0, true, "spend ledger has a settlement whose charge is unknown"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			facts := loadFactsIn(t, f.db, a.id, c.fixture)
			if facts.SpendOutstandingCents != c.outstanding || facts.SpendUnknown != c.unknown {
				t.Fatalf("ledger facts: outstanding %d unknown %v; want %d %v",
					facts.SpendOutstandingCents, facts.SpendUnknown, c.outstanding, c.unknown)
			}
			err := implementation.EvaluateSuccess(facts)
			if c.reason == "" {
				if err != nil {
					t.Fatalf("want success; got %v", err)
				}
				return
			}
			requireSuccessGuard(t, err, "usage_settled", c.reason)
		})
	}
	// The rolled-back fixtures left both runs exactly ready.
	a.succeed(t)
	b.succeed(t)
}
