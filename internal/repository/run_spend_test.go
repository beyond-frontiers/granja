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

// storedSpend is a spend row read with plain SQL, independently of the repository.
type storedSpend struct {
	InvocationID, CallID string
	ReservedCents        int64
	State                string
	ObservedCents        sql.NullInt64
	ReservedVersion      int64
	SettledVersion       sql.NullInt64
}

func readSpend(t *testing.T, db *sql.DB, runID string) []storedSpend {
	t.Helper()
	rows, err := db.QueryContext(admissionContext(t), `SELECT invocation_id, call_id, reserved_cents, state, observed_cents,
		reserved_version, settled_version FROM implementation_spend WHERE run_id = ? ORDER BY reserved_version, invocation_id, call_id`, runID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []storedSpend
	for rows.Next() {
		var row storedSpend
		if err := rows.Scan(&row.InvocationID, &row.CallID, &row.ReservedCents, &row.State, &row.ObservedCents,
			&row.ReservedVersion, &row.SettledVersion); err != nil {
			t.Fatal(err)
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func observed(cents int64) sql.NullInt64 { return sql.NullInt64{Int64: cents, Valid: true} }

// spendSnapshot is everything a rejected spend command must leave as it was.
type spendSnapshot struct {
	Budget budgetSnapshot
	Spend  []storedSpend
}

func snapshotSpend(t *testing.T, db *sql.DB, runID string) spendSnapshot {
	t.Helper()
	return spendSnapshot{snapshotBudget(t, db, runID), readSpend(t, db, runID)}
}

func requireSpendUnchanged(t *testing.T, db *sql.DB, runID string, before spendSnapshot) {
	t.Helper()
	if after := snapshotSpend(t, db, runID); !reflect.DeepEqual(after, before) {
		t.Fatalf("stored state changed:\nbefore %+v\nafter  %+v", before, after)
	}
}

// providerOutcome is what the fake provider does once it has checked the
// reservation: report known or unknown usage, fail, crash before usage is
// stored, panic, or have the caller's context cancelled with or without a
// final charge.
type providerOutcome struct {
	kind   string // known | error_known | unknown | error | crash | panic | cancelled | cancelled_known
	cents  int64
	crash  *sql.DB            // crash: the repository's handle, closed as a dying process loses it
	cancel context.CancelFunc // cancelled, cancelled_known: cancels the caller's context
}

func known(cents int64) providerOutcome { return providerOutcome{kind: "known", cents: cents} }

var errProviderFailed = errors.New("provider request failed")

const providerPanic = "provider panicked"

// providerCall is one call the fake provider received and the reservation row it
// read through its own handle when it was called.
type providerCall struct {
	Label       string
	Reservation []storedSpend
}

// fakeProvider is the provider double: every call reads the reservation table
// through an independent handle and records what it saw.
type fakeProvider struct {
	t     *testing.T
	db    *sql.DB
	runID string
	mu    sync.Mutex
	calls []providerCall
}

func newFakeProvider(t *testing.T, path, runID string) *fakeProvider {
	t.Helper()
	return &fakeProvider{t: t, db: admissionDB(t, path, false), runID: runID}
}

func (p *fakeProvider) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.calls)
}

func (p *fakeProvider) seen(i int) providerCall {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls[i]
}

// paid is the provider function of one call. Without a committed reservation of
// at least the call's maximum the test fails.
func (p *fakeProvider) paid(label string, call PaidCall, outcome providerOutcome) ProviderFunc {
	return func(ctx context.Context) (ProviderUsage, error) {
		var reservation []storedSpend
		for _, row := range readSpend(p.t, p.db, p.runID) {
			if row.InvocationID == call.InvocationID && row.CallID == call.CallID {
				reservation = append(reservation, row)
			}
		}
		p.mu.Lock()
		p.calls = append(p.calls, providerCall{Label: label, Reservation: reservation})
		p.mu.Unlock()
		if len(reservation) != 1 || reservation[0].State != "reserved" || reservation[0].ReservedCents < call.MaxCents {
			p.t.Errorf("provider call %s ran without a committed reservation of %d cents: %+v", label, call.MaxCents, reservation)
		}
		switch outcome.kind {
		case "known":
			return ProviderUsage{Known: true, Cents: outcome.cents}, nil
		case "error_known":
			return ProviderUsage{Known: true, Cents: outcome.cents}, errProviderFailed
		case "unknown":
			return ProviderUsage{}, nil
		case "error":
			return ProviderUsage{}, errProviderFailed
		case "crash":
			_ = outcome.crash.Close()
			return ProviderUsage{}, errProviderFailed
		case "panic":
			panic(providerPanic)
		case "cancelled":
			outcome.cancel()
			<-ctx.Done()
			return ProviderUsage{}, ctx.Err()
		case "cancelled_known":
			outcome.cancel()
			<-ctx.Done()
			return ProviderUsage{Known: true, Cents: outcome.cents}, ctx.Err()
		}
		p.t.Errorf("unknown provider outcome %q", outcome.kind)
		return ProviderUsage{}, nil
	}
}

// spendRun is an implementing run whose task U1 has begun and whose first
// attempt is registered as an implementer invocation.
func (f *runControlFixture) spendRun(t *testing.T, key, limits string) (*taskRun, *RunAttempt) {
	t.Helper()
	run := f.implementingRun(t, key, limits)
	attempt := run.begin(t, "U1")
	run.invoke(t, implementerInvocation(attempt.ID))
	return run, attempt
}

// call runs one paid call that must reserve and settle: two commits, and the
// returned snapshot equals Load.
func (r *taskRun) call(t *testing.T, provider *fakeProvider, label string, call PaidCall, outcome providerOutcome) *RunControl {
	t.Helper()
	return r.callFunc(t, label, call, provider.paid(label, call, outcome))
}

func (r *taskRun) callFunc(t *testing.T, label string, call PaidCall, paid ProviderFunc) *RunControl {
	t.Helper()
	control, err := r.repo.Call(admissionContext(t), r.id, call, paid)
	if err != nil || control == nil {
		t.Fatalf("call %s: present=%v error=%v", label, control != nil, err)
	}
	if control.Version != r.version+2 {
		t.Fatalf("call %s: version %d after %d; want reserve and settle", label, control.Version, r.version)
	}
	if loaded := mustLoadControl(t, r.repo, r.id); !reflect.DeepEqual(loaded, control) {
		t.Fatalf("call %s: returned snapshot differs from Load:\n%+v\n%+v", label, control, loaded)
	}
	r.version = control.Version
	return control
}

// reserve reserves without calling a provider (package-internal, as Call does).
func (r *taskRun) reserve(t *testing.T, call PaidCall) *RunControl {
	t.Helper()
	control, err := r.repo.reserve(admissionContext(t), r.id, call)
	r.accept(t, control, err, "reserve "+call.CallID)
	return control
}

func (r *taskRun) settleKnown(t *testing.T, invocationID, callID string, cents int64) *RunControl {
	t.Helper()
	control, err := r.repo.SettleKnown(admissionContext(t), r.id, invocationID, callID, cents)
	r.accept(t, control, err, "settle known "+callID)
	return control
}

func (r *taskRun) settleUnknown(t *testing.T, invocationID, callID string) *RunControl {
	t.Helper()
	control, err := r.repo.SettleUnknown(admissionContext(t), r.id, invocationID, callID)
	r.accept(t, control, err, "settle unknown "+callID)
	return control
}

func mustUsage(t *testing.T, repo *RunControlRepository, runID string) *RunUsage {
	t.Helper()
	usage, err := repo.Usage(admissionContext(t), runID)
	if err != nil || usage == nil {
		t.Fatalf("usage: present=%v error=%v", usage != nil, err)
	}
	return usage
}

func cents(value int64) *int64 { return &value }

func requireUsage(t *testing.T, repo *RunControlRepository, runID string, want implementation.UsageFacts) {
	t.Helper()
	got := mustUsage(t, repo, runID)
	if got.RunID != runID || !reflect.DeepEqual(got.UsageFacts, want) {
		t.Fatalf("usage of %s:\n got %+v cost=%v\nwant %+v cost=%v", runID, got.UsageFacts, costText(got.ModelCostCents),
			want, costText(want.ModelCostCents))
	}
}

func costText(cost *int64) any {
	if cost == nil {
		return "null"
	}
	return *cost
}

func requireSpendDenied(t *testing.T, err error, verdict implementation.SpendVerdict, reason implementation.SpendDenialReason) *implementation.SpendDeniedError {
	t.Helper()
	var denied *implementation.SpendDeniedError
	if !errors.As(err, &denied) || denied.Decision.Verdict != verdict || denied.Decision.Reason != reason {
		t.Fatalf("want spend %s (%s); got %v", verdict, reason, err)
	}
	return denied
}

func requireRunTerminalErr(t *testing.T, err error) {
	t.Helper()
	var position *implementation.RunPositionError
	if !errors.As(err, &position) || !errors.Is(err, implementation.ErrTerminal) {
		t.Fatalf("want the terminal run's ErrTerminal; got %v", err)
	}
}

// requireUnsafeRecoveryStop requires a run stopped blocked/unsafe_recovery by a
// settlement, naming no task or attempt and moving no task.
func requireUnsafeRecoveryStop(t *testing.T, run *taskRun, control *RunControl, command, message, phase string, tasks []storedTask) {
	t.Helper()
	wantStop := &RunStopRecord{Code: "unsafe_recovery", Message: message, Phase: implementation.RunPhase(phase)}
	if control.Position != controlPosition("blocked", "done") || !reflect.DeepEqual(control.Stop, wantStop) {
		t.Fatalf("settlement stop:\n got %+v %+v\nwant blocked/done %+v", control, control.Stop, wantStop)
	}
	stored := readStoredControl(t, run.f.db, run.id)
	if stored.RunState != "blocked" || stored.StopTaskID.Valid || stored.StopAttemptID.Valid {
		t.Fatalf("stored settlement stop: %+v", stored)
	}
	if got := readStoredTasks(t, run.f.db, run.id); !reflect.DeepEqual(got, tasks) {
		t.Fatalf("settlement stop moved a task:\n got %+v\nwant %+v", got, tasks)
	}
	requireNoWriteAuthority(t, run.f.db, run.id)
	requireTransition(t, lastTransition(t, run.f.db, run.id), command, "block", "running/"+phase, "blocked/done", "", "")
}

// Reserve before call: the provider runs only after a committed reservation of
// the declared maximum, read through its own handle; settlement follows.
func TestReservationBeforeCall(t *testing.T) {
	f := newBudgetFixture(t)
	run, attempt := f.spendRun(t, "before-call", "")
	provider := newFakeProvider(t, f.path, run.id)
	start := run.version
	call := PaidCall{InvocationID: attempt.ID, CallID: "call-1", MaxCents: 40}
	run.call(t, provider, "model", call, known(25))

	if provider.count() != 1 {
		t.Fatalf("provider calls: %d", provider.count())
	}
	wantSeen := []storedSpend{{InvocationID: attempt.ID, CallID: "call-1", ReservedCents: 40, State: "reserved", ReservedVersion: start + 1}}
	if got := provider.seen(0).Reservation; !reflect.DeepEqual(got, wantSeen) {
		t.Fatalf("reservation seen by the provider:\n got %+v\nwant %+v", got, wantSeen)
	}
	want := []storedSpend{{InvocationID: attempt.ID, CallID: "call-1", ReservedCents: 40, State: "settled_known",
		ObservedCents: observed(25), ReservedVersion: start + 1, SettledVersion: sql.NullInt64{Int64: start + 2, Valid: true}}}
	if got := readSpend(t, f.db, run.id); !reflect.DeepEqual(got, want) {
		t.Fatalf("settled row:\n got %+v\nwant %+v", got, want)
	}
	transitions := readTransitions(t, f.db, run.id)
	requireTransition(t, transitions[len(transitions)-2], "reserve", "spend_reserved", "running/implementing", "running/implementing", "U1", attempt.ID)
	requireTransition(t, transitions[len(transitions)-1], "SettleKnown", "spend_settled", "running/implementing", "running/implementing", "", "")
	requireUsage(t, f.control, run.id, implementation.UsageFacts{Accounting: "known", ModelCostCents: cents(25)})
}

// Every paid path passes the reservation boundary through Call (boundary only:
// the labels have no behaviour of their own); without a reservation the
// provider is never called.
func TestReservationEveryPaidPathThroughCall(t *testing.T) {
	f := newBudgetFixture(t)
	run, attempt := f.spendRun(t, "paths", "")
	provider := newFakeProvider(t, f.path, run.id)
	for i, label := range []string{"compaction", "auxiliary_model_tool", "model_retry"} {
		call := PaidCall{InvocationID: attempt.ID, CallID: label, MaxCents: 10}
		run.call(t, provider, label, call, known(10))
		if provider.count() != i+1 || provider.seen(i).Label != label || len(provider.seen(i).Reservation) != 1 {
			t.Fatalf("%s: provider calls %d", label, provider.count())
		}
	}
	before := snapshotSpend(t, f.db, run.id)
	for _, label := range []string{"compaction", "auxiliary_model_tool", "model_retry"} {
		for _, tt := range []struct {
			name string
			call PaidCall
			want error
		}{
			{"unregistered invocation", PaidCall{InvocationID: "unregistered", CallID: label, MaxCents: 10}, ErrInvocationNotFound},
			{"no declared maximum", PaidCall{InvocationID: attempt.ID, CallID: label + "-2", MaxCents: 0}, nil},
			{"blank call ID", PaidCall{InvocationID: attempt.ID, CallID: " ", MaxCents: 10}, ErrInvalidPaidCall},
		} {
			control, err := f.control.Call(admissionContext(t), run.id, tt.call, provider.paid(label, tt.call, known(10)))
			if control != nil {
				t.Fatalf("%s %s: committed %+v", label, tt.name, control)
			}
			if tt.want == nil {
				var amount *implementation.SpendAmountError
				if !errors.As(err, &amount) || amount.Field != "reserved_cents" || amount.Value != 0 {
					t.Fatalf("%s %s: %v", label, tt.name, err)
				}
			} else if !errors.Is(err, tt.want) {
				t.Fatalf("%s %s: want %v; got %v", label, tt.name, tt.want, err)
			}
			if provider.count() != 3 {
				t.Fatalf("%s %s: provider called without a reservation", label, tt.name)
			}
			requireSpendUnchanged(t, f.db, run.id, before)
		}
	}
	if _, err := f.control.Call(admissionContext(t), run.id, PaidCall{InvocationID: attempt.ID, CallID: "nil", MaxCents: 10}, nil); !errors.Is(err, ErrInvalidPaidCall) {
		t.Fatalf("nil provider: %v", err)
	}
	requireSpendUnchanged(t, f.db, run.id, before)
}

// Exhaustion: limit 100, maximum 60 per call; call 1 settles 60, call 2 is
// denied before the provider runs and stops the run budget_exhausted/
// budget_limit, naming and blocking the implementer task and attempt.
func TestBudgetExhaustionDeniesBeforeProvider(t *testing.T) {
	const message = "spend of 60 cents denied (hard_denial: limit): limit 100, usage {accounting=known cost=60 reserved=0}"
	t.Run("implementer attempt", func(t *testing.T) {
		f := newBudgetFixture(t)
		run, attempt := f.spendRun(t, "exhaustion", `{"model_cost_usd_cents":100}`)
		provider := newFakeProvider(t, f.path, run.id)
		run.call(t, provider, "call-1", PaidCall{InvocationID: attempt.ID, CallID: "call-1", MaxCents: 60}, known(60))
		before := snapshotSpend(t, f.db, run.id)
		call := PaidCall{InvocationID: attempt.ID, CallID: "call-2", MaxCents: 60}
		control, err := f.control.Call(admissionContext(t), run.id, call, provider.paid("call-2", call, known(60)))
		requireSpendDenied(t, err, implementation.SpendHardDenial, implementation.SpendDenialLimit)
		if provider.count() != 1 {
			t.Fatalf("provider called %d times; the denial must come first", provider.count())
		}
		run.accept(t, control, nil, "exhaustion stop")
		wantStop := &RunStopRecord{Code: "budget_limit", Message: message, Phase: "implementing", TaskID: "U1", AttemptID: attempt.ID}
		if control.Position != controlPosition("budget_exhausted", "done") || !reflect.DeepEqual(control.Stop, wantStop) {
			t.Fatalf("exhaustion stop:\n got %+v %+v\nwant %+v", control, control.Stop, wantStop)
		}
		if got := storedTaskState(t, f.db, run.id, "U1"); got != "blocked" {
			t.Fatalf("task U1 is %s; want blocked", got)
		}
		if got := storedAttemptByID(t, f.db, run.id, attempt.ID); got.State != "revoked" {
			t.Fatalf("attempt after the stop: %+v", got)
		}
		if got := readSpend(t, f.db, run.id); !reflect.DeepEqual(got, before.Spend) {
			t.Fatalf("denied reservation written:\n got %+v\nwant %+v", got, before.Spend)
		}
		requireTransition(t, lastTransition(t, f.db, run.id), "reserve", "exhaust_budget", "running/implementing", "budget_exhausted/done", "U1", attempt.ID)
		requireUsage(t, f.control, run.id, implementation.UsageFacts{Accounting: "known", ModelCostCents: cents(60)})
	})
	t.Run("planning invocation names no task", func(t *testing.T) {
		f := newBudgetFixture(t)
		run := f.planningRun(t, "exhaustion-planning", taskRequest(taskPlan, ""))
		run.invoke(t, planningInvocation("plan-1"))
		provider := newFakeProvider(t, f.path, run.id)
		run.call(t, provider, "call-1", PaidCall{InvocationID: "plan-1", CallID: "call-1", MaxCents: 60}, known(60))
		call := PaidCall{InvocationID: "plan-1", CallID: "call-2", MaxCents: 60}
		control, err := f.control.Call(admissionContext(t), run.id, call, provider.paid("call-2", call, known(60)))
		requireSpendDenied(t, err, implementation.SpendHardDenial, implementation.SpendDenialLimit)
		if provider.count() != 1 {
			t.Fatalf("provider called %d times", provider.count())
		}
		run.accept(t, control, nil, "exhaustion stop")
		wantStop := &RunStopRecord{Code: "budget_limit", Message: message, Phase: "planning"}
		if control.Position != controlPosition("budget_exhausted", "done") || !reflect.DeepEqual(control.Stop, wantStop) {
			t.Fatalf("exhaustion stop: %+v %+v", control, control.Stop)
		}
		requireTransition(t, lastTransition(t, f.db, run.id), "reserve", "exhaust_budget", "running/planning", "budget_exhausted/done", "", "")
	})
}

// Last-allowed success: with one task attempt allowed, the only attempt is
// registered (consuming nothing) and its paid call fills the limit exactly; the
// result is kept and the run goes on, not budget_exhausted.
func TestBudgetLastAllowedSuccess(t *testing.T) {
	t.Run("only attempt fills the limit", func(t *testing.T) {
		f := newBudgetFixture(t)
		run := f.implementingRun(t, "last-allowed", `{"max_task_attempts":1}`)
		attempt := run.begin(t, "U3")
		allowances := mustAllowances(t, f.control, run.id)
		run.invoke(t, implementerInvocation(attempt.ID))
		if got := mustAllowances(t, f.control, run.id); !reflect.DeepEqual(got, allowances) {
			t.Fatalf("registration consumed an allowance:\n got %+v\nwant %+v", got, allowances)
		}
		provider := newFakeProvider(t, f.path, run.id)
		var candidate string
		call := PaidCall{InvocationID: attempt.ID, CallID: "call-1", MaxCents: 100}
		paid := provider.paid("call-1", call, known(100))
		control := run.callFunc(t, "call-1", call, func(ctx context.Context) (ProviderUsage, error) {
			usage, err := paid(ctx)
			candidate = candidateZ
			return usage, err
		})
		if control.Position != controlPosition("running", "implementing") || control.Stop != nil {
			t.Fatalf("exact fill stopped the run: %+v %+v", control, control.Stop)
		}
		requireUsage(t, f.control, run.id, implementation.UsageFacts{Accounting: "known", ModelCostCents: cents(100)})
		run.finish(t, "U3", attempt, candidate)
		if got := storedTaskState(t, f.db, run.id, "U3"); got != "done" {
			t.Fatalf("task U3 is %s; want done", got)
		}
		if got := storedAttemptByID(t, f.db, run.id, attempt.ID); got.State != "accepted" || got.CandidateCommit.String != candidateZ {
			t.Fatalf("attempt: %+v", got)
		}
	})
	t.Run("exact fill after a settlement", func(t *testing.T) {
		f := newBudgetFixture(t)
		run, attempt := f.spendRun(t, "exact-fill", "")
		provider := newFakeProvider(t, f.path, run.id)
		run.call(t, provider, "call-1", PaidCall{InvocationID: attempt.ID, CallID: "call-1", MaxCents: 50}, known(40))
		control := run.call(t, provider, "call-2", PaidCall{InvocationID: attempt.ID, CallID: "call-2", MaxCents: 60}, known(60))
		if control.Position != controlPosition("running", "implementing") || control.Stop != nil {
			t.Fatalf("exact fill stopped the run: %+v", control)
		}
		requireUsage(t, f.control, run.id, implementation.UsageFacts{Accounting: "known", ModelCostCents: cents(100)})
	})
}

// Unknown usage: the settlement itself stops the run blocked/unsafe_recovery
// naming no task, usage reads unknown with a null cost (never 0), and the next
// reservation is ErrTerminal without calling the provider.
func TestBudgetUnknownUsageStopsRun(t *testing.T) {
	f := newBudgetFixture(t)
	run, attempt := f.spendRun(t, "unknown", "")
	provider := newFakeProvider(t, f.path, run.id)
	run.call(t, provider, "call-1", PaidCall{InvocationID: attempt.ID, CallID: "call-1", MaxCents: 30}, known(20))
	tasks := readStoredTasks(t, f.db, run.id)
	control := run.call(t, provider, "call-2", PaidCall{InvocationID: attempt.ID, CallID: "call-2", MaxCents: 30}, providerOutcome{kind: "unknown"})
	requireUnsafeRecoveryStop(t, run, control, "SettleUnknown",
		"usage of invocation "+attempt.ID+" call call-2 is unknown", "implementing", tasks)
	row := readSpend(t, f.db, run.id)[1]
	if row.State != "settled_unknown" || row.ObservedCents.Valid {
		t.Fatalf("unknown settlement stored as %+v", row)
	}
	requireUsage(t, f.control, run.id, implementation.UsageFacts{Accounting: "unknown"})

	before := snapshotSpend(t, f.db, run.id)
	call := PaidCall{InvocationID: attempt.ID, CallID: "call-3", MaxCents: 1}
	control, err := f.control.Call(admissionContext(t), run.id, call, provider.paid("call-3", call, known(1)))
	if control != nil {
		t.Fatalf("reservation after unknown usage committed: %+v", control)
	}
	requireRunTerminalErr(t, err)
	var denied *implementation.SpendDeniedError
	if errors.As(err, &denied) {
		t.Fatalf("the stopped run reported a spend denial: %v", err)
	}
	if provider.count() != 2 {
		t.Fatalf("provider called after unknown usage: %d", provider.count())
	}
	requireSpendUnchanged(t, f.db, run.id, before)
}

// Overage: a known charge above its reservation is stored as reported, apart from
// the reservation, counted at the observed amount, and stops the run
// blocked/unsafe_recovery naming no task (D3).
func TestBudgetOverageStopsRun(t *testing.T) {
	f := newBudgetFixture(t)
	run, attempt := f.spendRun(t, "overage", "")
	provider := newFakeProvider(t, f.path, run.id)
	tasks := readStoredTasks(t, f.db, run.id)
	start := run.version
	control := run.call(t, provider, "call-1", PaidCall{InvocationID: attempt.ID, CallID: "call-1", MaxCents: 40}, known(70))
	requireUnsafeRecoveryStop(t, run, control, "SettleKnown",
		"invocation "+attempt.ID+" call call-1 observed 70 cents above its 40-cent reservation", "implementing", tasks)
	want := []storedSpend{{InvocationID: attempt.ID, CallID: "call-1", ReservedCents: 40, State: "settled_known",
		ObservedCents: observed(70), ReservedVersion: start + 1, SettledVersion: sql.NullInt64{Int64: start + 2, Valid: true}}}
	if got := readSpend(t, f.db, run.id); !reflect.DeepEqual(got, want) {
		t.Fatalf("overage row:\n got %+v\nwant %+v", got, want)
	}
	requireUsage(t, f.control, run.id, implementation.UsageFacts{Accounting: "known", ModelCostCents: cents(70), BoundViolated: true})
}

// Provider outcomes through Call: known usage settles known (also with an
// error), anything else settles unknown and stops the run; a panic is settled
// before it continues; a cancelled caller context still settles; a crash before
// usage is stored leaves the reservation outstanding, read as unknown once the
// run is terminal, never as 0.
func TestBudgetProviderOutcomes(t *testing.T) {
	for _, tt := range []struct {
		name, kind string
		reported   int64
		wantState  string
		wantCost   *int64
		wantErr    error
	}{
		{"known", "known", 15, "settled_known", cents(15), nil},
		{"known zero", "known", 0, "settled_known", cents(0), nil},
		{"error with known usage", "error_known", 15, "settled_known", cents(15), errProviderFailed},
		{"known usage out of range", "known", -1, "settled_unknown", nil, nil},
		{"unknown usage", "unknown", 0, "settled_unknown", nil, nil},
		{"error without usage", "error", 0, "settled_unknown", nil, errProviderFailed},
		{"panic", "panic", 0, "settled_unknown", nil, nil},
		{"cancelled context", "cancelled", 0, "settled_unknown", nil, context.Canceled},
		{"cancelled_known", "cancelled_known", 15, "settled_known", cents(15), context.Canceled},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newBudgetFixture(t)
			run, attempt := f.spendRun(t, "outcome", "")
			provider := newFakeProvider(t, f.path, run.id)
			tasks := readStoredTasks(t, f.db, run.id)
			ctx, cancel := context.WithCancel(admissionContext(t))
			defer cancel()
			call := PaidCall{InvocationID: attempt.ID, CallID: "call-1", MaxCents: 20}
			outcome := providerOutcome{kind: tt.kind, cents: tt.reported, cancel: cancel}
			var control *RunControl
			var err error
			panicked := func() (value any) {
				defer func() { value = recover() }()
				control, err = f.control.Call(ctx, run.id, call, provider.paid(tt.name, call, outcome))
				return nil
			}()
			if tt.kind == "panic" {
				if panicked != providerPanic {
					t.Fatalf("panic not re-raised after settlement: %v", panicked)
				}
				control = mustLoadControl(t, f.control, run.id)
			} else if panicked != nil {
				t.Fatalf("unexpected panic: %v", panicked)
			} else if !errors.Is(err, tt.wantErr) || (tt.wantErr == nil) != (err == nil) {
				t.Fatalf("error: want %v; got %v", tt.wantErr, err)
			}
			if provider.count() != 1 {
				t.Fatalf("provider calls: %d", provider.count())
			}
			rows := readSpend(t, f.db, run.id)
			if len(rows) != 1 || rows[0].State != tt.wantState || rows[0].ObservedCents.Valid != (tt.wantCost != nil) {
				t.Fatalf("settled row: %+v", rows)
			}
			if control == nil || control.Version != run.version+2 {
				t.Fatalf("settlement not committed: %+v", control)
			}
			run.version = control.Version
			if tt.wantCost != nil {
				if control.Position != controlPosition("running", "implementing") {
					t.Fatalf("known settlement moved the run: %+v", control)
				}
				requireUsage(t, f.control, run.id, implementation.UsageFacts{Accounting: "known", ModelCostCents: tt.wantCost})
				return
			}
			requireUnsafeRecoveryStop(t, run, control, "SettleUnknown",
				"usage of invocation "+attempt.ID+" call call-1 is unknown", "implementing", tasks)
			requireUsage(t, f.control, run.id, implementation.UsageFacts{Accounting: "unknown"})
		})
	}
	t.Run("crash before usage is stored", func(t *testing.T) {
		f := newBudgetFixture(t)
		run, attempt := f.spendRun(t, "crash", "")
		provider := newFakeProvider(t, f.path, run.id)
		dying := admissionDB(t, f.path, false)
		call := PaidCall{InvocationID: attempt.ID, CallID: "call-1", MaxCents: 20}
		control, err := f.repo(t, dying).Call(admissionContext(t), run.id, call,
			provider.paid("crash", call, providerOutcome{kind: "crash", crash: dying}))
		// Only the reservation committed: Call returns its snapshot with the error.
		if control == nil || control.Version != run.version+1 || !errors.Is(err, errProviderFailed) {
			t.Fatalf("crashed call: snapshot %+v error=%v", control, err)
		}
		if provider.count() != 1 {
			t.Fatalf("provider calls: %d", provider.count())
		}
		reopened := admissionDB(t, f.path, true)
		repo := f.repo(t, reopened)
		want := []storedSpend{{InvocationID: attempt.ID, CallID: "call-1", ReservedCents: 20, State: "reserved", ReservedVersion: run.version + 1}}
		if got := readSpend(t, reopened, run.id); !reflect.DeepEqual(got, want) {
			t.Fatalf("crashed reservation:\n got %+v\nwant %+v", got, want)
		}
		requireUsage(t, repo, run.id, implementation.UsageFacts{Accounting: "known", ModelCostCents: cents(0), ReservedCents: 20})
		run.repo, run.version = repo, run.version+1
		run.stop(t, RunStopRequest{Event: "block", Code: "unsafe_recovery", Message: "worker lost"})
		requireUsage(t, repo, run.id, implementation.UsageFacts{Accounting: "unknown", ReservedCents: 20})
		if got := readSpend(t, reopened, run.id); !reflect.DeepEqual(got, want) {
			t.Fatalf("terminal stop rewrote the reservation:\n got %+v\nwant %+v", got, want)
		}
	})
}

// Crash/retry, full: attempt 2 of 3, planning and evaluation uses, settled and
// outstanding cents survive closing and reopening the database; recovering the
// same durable invocation consumes nothing.
func TestBudgetCrashRetryReopen(t *testing.T) {
	f := newBudgetFixture(t)
	run := f.planningRun(t, "crash-retry", taskRequest(taskPlan, ""))
	run.invoke(t, planningInvocation("plan-1"))
	provider := newFakeProvider(t, f.path, run.id)
	run.call(t, provider, "plan call", PaidCall{InvocationID: "plan-1", CallID: "call-1", MaxCents: 30}, known(30))
	run.acceptPlanning(t, run.record(t, specificationEvidence()).ID, run.record(t, planEvidence(`{}`, digestOf(taskPlanCanonical))).ID)
	first := run.begin(t, "U1")
	_, second := run.fail(t, first.ID, AttemptCauseTimeout)
	implementer := run.invoke(t, implementerInvocation(second.ID))
	run.invoke(t, evaluationInvocation("eval-1", taskCheckGate("U1", candidateX), ""))
	run.invoke(t, evaluationInvocation("eval-2", taskCheckGate("U1", candidateX), implementation.RetryReasonExecutionFailure))
	run.call(t, provider, "eval call", PaidCall{InvocationID: "eval-2", CallID: "call-1", MaxCents: 15}, known(10))

	dying := admissionDB(t, f.path, false)
	call := PaidCall{InvocationID: second.ID, CallID: "call-1", MaxCents: 20}
	if _, err := f.repo(t, dying).Call(admissionContext(t), run.id, call,
		provider.paid("implementer call", call, providerOutcome{kind: "crash", crash: dying})); !errors.Is(err, errProviderFailed) {
		t.Fatalf("crashed call: %v", err)
	}
	run.version++
	beforeBudget := snapshotBudget(t, f.db, run.id)
	beforeSpend := readSpend(t, f.db, run.id)
	if err := f.db.Close(); err != nil {
		t.Fatal(err)
	}

	reopened := admissionDB(t, f.path, true)
	f.db = reopened
	run.repo = f.repo(t, reopened)
	if got := snapshotBudget(t, reopened, run.id); !reflect.DeepEqual(got, beforeBudget) {
		t.Fatalf("reopen changed the budget:\n got %+v\nwant %+v", got, beforeBudget)
	}
	wantSpend := []storedSpend{
		{InvocationID: "plan-1", CallID: "call-1", ReservedCents: 30, State: "settled_known", ObservedCents: observed(30),
			ReservedVersion: 5, SettledVersion: sql.NullInt64{Int64: 6, Valid: true}},
		{InvocationID: "eval-2", CallID: "call-1", ReservedCents: 15, State: "settled_known", ObservedCents: observed(10),
			ReservedVersion: 15, SettledVersion: sql.NullInt64{Int64: 16, Valid: true}},
		{InvocationID: second.ID, CallID: "call-1", ReservedCents: 20, State: "reserved", ReservedVersion: 17},
	}
	if got := readSpend(t, reopened, run.id); !reflect.DeepEqual(got, wantSpend) || !reflect.DeepEqual(got, beforeSpend) {
		t.Fatalf("spend after reopen:\n got %+v\nwant %+v", got, wantSpend)
	}
	requireUsage(t, run.repo, run.id, implementation.UsageFacts{Accounting: "known", ModelCostCents: cents(40), ReservedCents: 20})
	wantAllowances := &RunAllowances{RunID: run.id,
		TaskAttempts:      []Allowance{{Scope: "U1", Used: 2, Limit: 3}, {Scope: "U2", Used: 0, Limit: 3}, {Scope: "U3", Used: 0, Limit: 3}},
		PlanningAttempts:  Allowance{Used: 1, Limit: 2},
		EvaluationRetries: []Allowance{{Scope: gateU1X, Used: 1, Limit: 1}},
	}
	if got := mustAllowances(t, run.repo, run.id); !reflect.DeepEqual(got, wantAllowances) {
		t.Fatalf("allowances after reopen:\n got %+v\nwant %+v", got, wantAllowances)
	}
	if got := run.replay(t, implementerInvocation(second.ID)); got != implementer {
		t.Fatalf("recovered invocation:\n got %+v\nwant %+v", got, implementer)
	}
	if got := mustAllowances(t, run.repo, run.id); !reflect.DeepEqual(got, wantAllowances) {
		t.Fatalf("recovery consumed an allowance:\n got %+v", got)
	}
	if got := readSpend(t, reopened, run.id); !reflect.DeepEqual(got, wantSpend) {
		t.Fatalf("recovery changed spend: %+v", got)
	}
}

// Deadlines: no paid call starts past the run deadline or past the invocation's
// own deadline (no stop either way); settlements are accepted past both and
// after the attempt failed, and rejected once the run is terminal.
func TestBudgetDeadlinePaidCalls(t *testing.T) {
	t.Run("invocation deadline", func(t *testing.T) {
		f := newBudgetFixture(t)
		run, attempt := f.spendRun(t, "invocation-deadline", "")
		stored := storedInvocationByID(t, f.db, run.id, attempt.ID)
		if stored.DeadlineAt != "2026-11-07T07:04:03.456789012Z" { // started + implementation_timeout_seconds 120
			t.Fatalf("implementer deadline_at %s", stored.DeadlineAt)
		}
		provider := newFakeProvider(t, f.path, run.id)
		f.now = admissionTime().Add(120 * time.Second)
		run.call(t, provider, "at the deadline", PaidCall{InvocationID: attempt.ID, CallID: "call-1", MaxCents: 10}, known(10))
		f.now = admissionTime().Add(120*time.Second + time.Nanosecond)
		before := snapshotSpend(t, f.db, run.id)
		call := PaidCall{InvocationID: attempt.ID, CallID: "call-2", MaxCents: 10}
		control, err := f.control.Call(admissionContext(t), run.id, call, provider.paid("past", call, known(10)))
		if control != nil || !errors.Is(err, ErrInvocationDeadlinePassed) {
			t.Fatalf("reserve past the invocation deadline: present=%v error=%v", control != nil, err)
		}
		if provider.count() != 1 {
			t.Fatalf("provider called past the invocation deadline")
		}
		requireSpendUnchanged(t, f.db, run.id, before)
	})
	t.Run("run deadline", func(t *testing.T) {
		f := newBudgetFixture(t)
		run := f.planningRun(t, "run-deadline", taskRequest(taskPlan, `{"run_timeout_seconds":60}`))
		run.invoke(t, planningInvocation("plan-1"))
		run.reserve(t, PaidCall{InvocationID: "plan-1", CallID: "in-flight", MaxCents: 10})
		provider := newFakeProvider(t, f.path, run.id)
		f.now = admissionTime().Add(60*time.Second + time.Nanosecond)
		before := snapshotSpend(t, f.db, run.id)
		call := PaidCall{InvocationID: "plan-1", CallID: "call-2", MaxCents: 10}
		control, err := f.control.Call(admissionContext(t), run.id, call, provider.paid("past", call, known(10)))
		if control != nil || !errors.Is(err, ErrRunDeadlinePassed) || provider.count() != 0 {
			t.Fatalf("paid call past the run deadline: present=%v calls=%d error=%v", control != nil, provider.count(), err)
		}
		if _, _, err := f.control.BeginInvocation(admissionContext(t), run.id, run.version, planningInvocation("plan-2")); !errors.Is(err, ErrRunDeadlinePassed) {
			t.Fatalf("invocation past the run deadline: %v", err)
		}
		requireSpendUnchanged(t, f.db, run.id, before)
		run.settleKnown(t, "plan-1", "in-flight", 7)
		if got := readSpend(t, f.db, run.id)[0]; got.State != "settled_known" || got.ObservedCents != observed(7) {
			t.Fatalf("settlement past the deadline: %+v", got)
		}
		requireTransition(t, lastTransition(t, f.db, run.id), "SettleKnown", "spend_settled", "running/planning", "running/planning", "", "")
	})
	t.Run("after a failed attempt", func(t *testing.T) {
		f := newBudgetFixture(t)
		run, attempt := f.spendRun(t, "failed-attempt", "")
		run.reserve(t, PaidCall{InvocationID: attempt.ID, CallID: "call-1", MaxCents: 10})
		run.fail(t, attempt.ID, AttemptCauseTimeout)
		run.settleKnown(t, attempt.ID, "call-1", 9)
		if got := readSpend(t, f.db, run.id)[0]; got.State != "settled_known" || got.ObservedCents != observed(9) {
			t.Fatalf("settlement after the attempt failed: %+v", got)
		}
	})
	t.Run("after the run expired", func(t *testing.T) {
		f := newBudgetFixture(t)
		run, attempt := f.spendRun(t, "expired", "")
		run.reserve(t, PaidCall{InvocationID: attempt.ID, CallID: "call-1", MaxCents: 10})
		f.now = budgetDeadline().Add(time.Nanosecond)
		control, err := f.control.ExpireRun(admissionContext(t), run.id, run.version)
		run.accept(t, control, err, "expire run")
		before := snapshotSpend(t, f.db, run.id)
		for _, settle := range []func() (*RunControl, error){
			func() (*RunControl, error) {
				return f.control.SettleKnown(admissionContext(t), run.id, attempt.ID, "call-1", 9)
			},
			func() (*RunControl, error) {
				return f.control.SettleUnknown(admissionContext(t), run.id, attempt.ID, "call-1")
			},
		} {
			control, err := settle()
			if control != nil {
				t.Fatalf("settlement of a terminal run committed")
			}
			requireRunTerminalErr(t, err)
		}
		requireSpendUnchanged(t, f.db, run.id, before)
		requireUsage(t, f.control, run.id, implementation.UsageFacts{Accounting: "unknown", ReservedCents: 10})
	})
}

// Two handles reserve at the limit at once: exactly one is granted; the other is
// a soft denial that changes nothing.
func TestReservationConcurrentAtLimit(t *testing.T) {
	f := newBudgetFixture(t)
	run := f.planningRun(t, "race", taskRequest(taskPlan, ""))
	run.invoke(t, planningInvocation("plan-1"))
	run.invoke(t, planningInvocation("plan-2"))
	repos := []*RunControlRepository{f.repo(t, admissionDB(t, f.path, false)), f.repo(t, admissionDB(t, f.path, false))}
	start := make(chan struct{})
	errs := make([]error, 2)
	controls := make([]*RunControl, 2)
	var wg sync.WaitGroup
	for i, repo := range repos {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			controls[i], errs[i] = repo.reserve(ctx, run.id, PaidCall{InvocationID: []string{"plan-1", "plan-2"}[i], CallID: "call", MaxCents: 60})
		}()
	}
	close(start)
	wg.Wait()
	granted := 0
	for i, err := range errs {
		if err == nil {
			granted++
			continue
		}
		requireSpendDenied(t, err, implementation.SpendSoftDenial, implementation.SpendDenialOutstanding)
		if controls[i] != nil {
			t.Fatalf("soft denial returned a snapshot: %+v", controls[i])
		}
	}
	if granted != 1 {
		t.Fatalf("%d reservations granted at the limit; want exactly 1 (%v)", granted, errs)
	}
	rows := readSpend(t, f.db, run.id)
	if len(rows) != 1 || rows[0].ReservedCents != 60 || rows[0].State != "reserved" || rows[0].ReservedVersion != run.version+1 {
		t.Fatalf("ledger after the race: %+v", rows)
	}
	if got := readStoredControl(t, f.db, run.id); got.Version != run.version+1 || got.State != "running" {
		t.Fatalf("control after the race: %+v", got)
	}
}

// A reservation for an attempt that is then reported, checked and integrated
// (C5/C7/C9) still settles; an unknown settlement stops the run without blocking
// the done task.
func TestReservationAcceptedAttemptSettleUnknown(t *testing.T) {
	f := newBudgetFixture(t)
	run := f.implementingRun(t, "accepted", "")
	attempt := run.begin(t, "U3")
	run.invoke(t, implementerInvocation(attempt.ID))
	run.reserve(t, PaidCall{InvocationID: attempt.ID, CallID: "call-1", MaxCents: 25})
	run.finish(t, "U3", attempt, candidateZ)
	if got := storedAttemptByID(t, f.db, run.id, attempt.ID); got.State != "accepted" {
		t.Fatalf("attempt: %+v", got)
	}
	tasks := readStoredTasks(t, f.db, run.id)
	control := run.settleUnknown(t, attempt.ID, "call-1")
	requireUnsafeRecoveryStop(t, run, control, "SettleUnknown",
		"usage of invocation "+attempt.ID+" call call-1 is unknown", "implementing", tasks)
	if got := storedTaskState(t, f.db, run.id, "U3"); got != "done" {
		t.Fatalf("task U3 is %s; want done", got)
	}
	if got := readSpend(t, f.db, run.id)[0]; got.State != "settled_unknown" || got.ObservedCents.Valid {
		t.Fatalf("row: %+v", got)
	}
}

// Reservations are only for an invocation the run knows, in its kind's phase,
// for an active implementer attempt.
func TestReservationRejections(t *testing.T) {
	f := newBudgetFixture(t)
	run := f.planningRun(t, "rejections", taskRequest(taskPlan, ""))
	run.invoke(t, planningInvocation("plan-1"))
	run.acceptPlanning(t, run.record(t, specificationEvidence()).ID, run.record(t, planEvidence(`{}`, digestOf(taskPlanCanonical))).ID)
	first := run.begin(t, "U1")
	run.invoke(t, implementerInvocation(first.ID))
	_, second := run.fail(t, first.ID, AttemptCauseProcessExit)
	run.invoke(t, implementerInvocation(second.ID))
	run.report(t, second.ID, candidateX)
	third := run.begin(t, "U3")
	run.invoke(t, implementerInvocation(third.ID))
	other := f.implementingRun(t, "rejections-other", "")
	otherAttempt := other.begin(t, "U1")
	other.invoke(t, implementerInvocation(otherAttempt.ID))

	before := snapshotSpend(t, f.db, run.id)
	for _, tt := range []struct {
		name  string
		call  PaidCall
		check func(error) bool
	}{
		{"planning invocation in implementing", PaidCall{InvocationID: "plan-1", CallID: "c", MaxCents: 10}, func(err error) bool {
			var position *implementation.RunPositionError
			return errors.As(err, &position) && errors.Is(err, implementation.ErrIllegalTransition)
		}},
		{"failed attempt", PaidCall{InvocationID: first.ID, CallID: "c", MaxCents: 10}, func(err error) bool { return errors.Is(err, ErrAttemptNotActive) }},
		{"reported attempt", PaidCall{InvocationID: second.ID, CallID: "c", MaxCents: 10}, func(err error) bool { return errors.Is(err, ErrAttemptNotActive) }},
		{"another run's invocation", PaidCall{InvocationID: otherAttempt.ID, CallID: "c", MaxCents: 10}, func(err error) bool { return errors.Is(err, ErrInvocationNotFound) }},
		{"blank invocation", PaidCall{InvocationID: "", CallID: "c", MaxCents: 10}, func(err error) bool { return errors.Is(err, ErrInvalidPaidCall) }},
		{"maximum above the safe range", PaidCall{InvocationID: third.ID, CallID: "c", MaxCents: 9007199254740992}, func(err error) bool {
			var amount *implementation.SpendAmountError
			return errors.As(err, &amount) && amount.Field == "reserved_cents" && amount.Value == 9007199254740992
		}},
	} {
		control, err := f.control.reserve(admissionContext(t), run.id, tt.call)
		if control != nil || !tt.check(err) {
			t.Fatalf("%s: present=%v error=%v", tt.name, control != nil, err)
		}
		requireSpendUnchanged(t, f.db, run.id, before)
	}
	if _, err := f.control.reserve(admissionContext(t), "missing-run", PaidCall{InvocationID: "plan-1", CallID: "c", MaxCents: 10}); !errors.Is(err, ErrRunNotFound) {
		t.Fatalf("unknown run: %v", err)
	}

	t.Run("evaluation outside its gate's phase", func(t *testing.T) {
		final := f.finalRun(t, "rejections-final")
		final.advance(t, "testing")
		final.invoke(t, evaluationInvocation("proof-1", headGate(implementation.EvidencePurposeFinalProof), ""))
		final.reserve(t, PaidCall{InvocationID: "proof-1", CallID: "c1", MaxCents: 10})
		final.settleKnown(t, "proof-1", "c1", 10)
		final.advance(t, "reviewing")
		before := snapshotSpend(t, f.db, final.id)
		control, err := f.control.reserve(admissionContext(t), final.id, PaidCall{InvocationID: "proof-1", CallID: "c2", MaxCents: 10})
		var position *implementation.RunPositionError
		if control != nil || !errors.As(err, &position) || !errors.Is(err, implementation.ErrIllegalTransition) {
			t.Fatalf("final proof reserving in reviewing: present=%v error=%v", control != nil, err)
		}
		requireSpendUnchanged(t, f.db, final.id, before)
	})
}

// The same (invocation, call) is never reserved twice, before or after its
// settlement: the stored state comes back and nothing changes, not even a
// denial's stop (60 more would not fit after 60 settled of 100).
func TestReservationExistsBeforeAndAfterSettlement(t *testing.T) {
	f := newBudgetFixture(t)
	run, attempt := f.spendRun(t, "exists", "")
	provider := newFakeProvider(t, f.path, run.id)
	call := PaidCall{InvocationID: attempt.ID, CallID: "call-1", MaxCents: 60}
	requireExists := func(state implementation.SpendState) {
		t.Helper()
		before := snapshotSpend(t, f.db, run.id)
		calls := provider.count()
		for _, try := range []func() (*RunControl, error){
			func() (*RunControl, error) { return f.control.reserve(admissionContext(t), run.id, call) },
			func() (*RunControl, error) {
				return f.control.Call(admissionContext(t), run.id, call, provider.paid("again", call, known(60)))
			},
		} {
			control, err := try()
			var exists *implementation.ReservationExistsError
			if control != nil || !errors.As(err, &exists) || !errors.Is(err, implementation.ErrReservationExists) ||
				*exists != (implementation.ReservationExistsError{InvocationID: attempt.ID, CallID: "call-1", State: state}) {
				t.Fatalf("reserved again in %s: present=%v error=%v", state, control != nil, err)
			}
			if provider.count() != calls {
				t.Fatalf("provider called for an existing reservation")
			}
			requireSpendUnchanged(t, f.db, run.id, before)
		}
	}
	run.reserve(t, call)
	requireExists(implementation.SpendStateReserved)
	run.settleKnown(t, attempt.ID, "call-1", 60)
	requireExists(implementation.SpendStateSettledKnown)
	if got := mustLoadControl(t, f.control, run.id); got.Position != controlPosition("running", "implementing") {
		t.Fatalf("an existing reservation stopped the run: %+v", got)
	}
}

// Settlement happens once: the same SettleKnown again changes nothing, a
// different settlement is rejected, an unknown reservation cannot settle.
func TestReservationSettleOnce(t *testing.T) {
	f := newBudgetFixture(t)
	run, attempt := f.spendRun(t, "settle-once", "")
	run.reserve(t, PaidCall{InvocationID: attempt.ID, CallID: "call-1", MaxCents: 40})
	run.settleKnown(t, attempt.ID, "call-1", 30)
	before := snapshotSpend(t, f.db, run.id)
	control, err := f.control.SettleKnown(admissionContext(t), run.id, attempt.ID, "call-1", 30)
	if err != nil || control == nil || control.Version != run.version {
		t.Fatalf("same settlement again: present=%v error=%v", control != nil, err)
	}
	if loaded := mustLoadControl(t, f.control, run.id); !reflect.DeepEqual(loaded, control) {
		t.Fatalf("replayed settlement snapshot differs from Load:\n%+v\n%+v", control, loaded)
	}
	requireSpendUnchanged(t, f.db, run.id, before)
	for _, tt := range []struct {
		name   string
		settle func() (*RunControl, error)
		want   error
	}{
		{"other amount", func() (*RunControl, error) {
			return f.control.SettleKnown(admissionContext(t), run.id, attempt.ID, "call-1", 31)
		}, ErrSettlementConflict},
		{"unknown after known", func() (*RunControl, error) {
			return f.control.SettleUnknown(admissionContext(t), run.id, attempt.ID, "call-1")
		}, ErrSettlementConflict},
		{"no such reservation", func() (*RunControl, error) {
			return f.control.SettleKnown(admissionContext(t), run.id, attempt.ID, "call-2", 1)
		}, ErrReservationNotFound},
		{"negative amount", func() (*RunControl, error) {
			return f.control.SettleKnown(admissionContext(t), run.id, attempt.ID, "call-1", -1)
		}, ErrInvalidPaidCall},
		{"amount above the safe range", func() (*RunControl, error) {
			return f.control.SettleKnown(admissionContext(t), run.id, attempt.ID, "call-1", 9007199254740992)
		}, ErrInvalidPaidCall},
	} {
		control, err := tt.settle()
		if control != nil || !errors.Is(err, tt.want) {
			t.Fatalf("%s: present=%v error=%v", tt.name, control != nil, err)
		}
		requireSpendUnchanged(t, f.db, run.id, before)
	}
}

// A soft denial (an outstanding reservation stands in the way) changes nothing;
// once it settles lower, the same request is granted.
func TestReservationSoftDenialChangesNothing(t *testing.T) {
	f := newBudgetFixture(t)
	run, attempt := f.spendRun(t, "soft", "")
	run.reserve(t, PaidCall{InvocationID: attempt.ID, CallID: "call-1", MaxCents: 60})
	before := snapshotSpend(t, f.db, run.id)
	control, err := f.control.reserve(admissionContext(t), run.id, PaidCall{InvocationID: attempt.ID, CallID: "call-2", MaxCents: 50})
	if control != nil {
		t.Fatalf("soft denial committed: %+v", control)
	}
	requireSpendDenied(t, err, implementation.SpendSoftDenial, implementation.SpendDenialOutstanding)
	requireSpendUnchanged(t, f.db, run.id, before)
	run.settleKnown(t, attempt.ID, "call-1", 30)
	run.reserve(t, PaidCall{InvocationID: attempt.ID, CallID: "call-2", MaxCents: 50})
}

// A terminal run's outstanding reservation reads unknown and is never rewritten.
func TestBudgetTerminalOutstandingReadsUnknown(t *testing.T) {
	f := newBudgetFixture(t)
	run, attempt := f.spendRun(t, "terminal", "")
	run.reserve(t, PaidCall{InvocationID: attempt.ID, CallID: "call-1", MaxCents: 35})
	requireUsage(t, f.control, run.id, implementation.UsageFacts{Accounting: "known", ModelCostCents: cents(0), ReservedCents: 35})
	run.stop(t, RunStopRequest{Event: "fail", Code: "internal_error", Message: "operator stop"})
	before := snapshotSpend(t, f.db, run.id)
	requireUsage(t, f.control, run.id, implementation.UsageFacts{Accounting: "unknown", ReservedCents: 35})
	_, err := f.control.SettleKnown(admissionContext(t), run.id, attempt.ID, "call-1", 35)
	requireRunTerminalErr(t, err)
	requireSpendUnchanged(t, f.db, run.id, before)

	// A hard denial stops the run while another call is in flight; that call can
	// no longer settle and reads unknown (D4).
	t.Run("hard denial while a call is in flight", func(t *testing.T) {
		f := newBudgetFixture(t)
		run, attempt := f.spendRun(t, "in-flight", "")
		provider := newFakeProvider(t, f.path, run.id)
		inFlight := PaidCall{InvocationID: attempt.ID, CallID: "in-flight", MaxCents: 30}
		denied := PaidCall{InvocationID: attempt.ID, CallID: "too-large", MaxCents: 101}
		var deniedErr error
		paid := provider.paid("in-flight", inFlight, known(30))
		control, err := f.control.Call(admissionContext(t), run.id, inFlight, func(ctx context.Context) (ProviderUsage, error) {
			_, deniedErr = f.control.Call(ctx, run.id, denied, provider.paid("too-large", denied, known(1)))
			return paid(ctx)
		})
		requireSpendDenied(t, deniedErr, implementation.SpendHardDenial, implementation.SpendDenialLimit)
		// Only its reservation committed: Call returns that snapshot with the error.
		if control == nil || control.Version != run.version+1 || !errors.Is(err, implementation.ErrTerminal) {
			t.Fatalf("in-flight call settled on a stopped run: snapshot %+v error=%v", control, err)
		}
		if provider.count() != 1 {
			t.Fatalf("provider calls: %d", provider.count())
		}
		if got := readSpend(t, f.db, run.id); len(got) != 1 || got[0].CallID != "in-flight" || got[0].State != "reserved" {
			t.Fatalf("in-flight reservation: %+v", got)
		}
		if got := mustLoadControl(t, f.control, run.id); got.Position != controlPosition("budget_exhausted", "done") || got.Stop.TaskID != "U1" {
			t.Fatalf("run after the denial: %+v %+v", got, got.Stop)
		}
		requireUsage(t, f.control, run.id, implementation.UsageFacts{Accounting: "unknown", ReservedCents: 30})
	})
}

// RecordUsageSettlement derives the usage_settlement evidence from the ledger:
// rejected while a reservation is outstanding, ErrTerminal after an unknown
// charge stopped the run, otherwise one accountant/pass row.
func TestBudgetRecordUsageSettlement(t *testing.T) {
	const detail = `{"accounting":"known","model_cost_usd_cents":55,"reserved":0}`
	f := newBudgetFixture(t)
	run, attempt := f.spendRun(t, "usage-settlement", "")
	run.reserve(t, PaidCall{InvocationID: attempt.ID, CallID: "call-1", MaxCents: 60})
	before := snapshotSpend(t, f.db, run.id)
	control, evidence, err := f.control.RecordUsageSettlement(admissionContext(t), run.id, run.version)
	if control != nil || evidence != nil || !errors.Is(err, ErrUsageNotSettled) {
		t.Fatalf("usage settlement with an outstanding reservation: control=%v evidence=%v error=%v", control != nil, evidence != nil, err)
	}
	requireSpendUnchanged(t, f.db, run.id, before)
	run.settleKnown(t, attempt.ID, "call-1", 55)
	if _, _, err := f.control.RecordUsageSettlement(admissionContext(t), run.id, run.version-1); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("stale version: %v", err)
	}
	control, evidence, err = f.control.RecordUsageSettlement(admissionContext(t), run.id, run.version)
	run.accept(t, control, err, "record usage settlement")
	want := &RecordedEvidence{ID: evidence.ID, RunID: run.id, RecordedVersion: run.version, EvidenceRecord: EvidenceRecord{
		Purpose: "usage_settlement", ProducerRole: "accountant", Result: "pass",
		ArtifactSHA256: digestOf(detail), Detail: []byte(detail)}}
	if !reflect.DeepEqual(evidence, want) {
		t.Fatalf("usage evidence:\n got %+v\nwant %+v", evidence, want)
	}
	var stored storedEvidence
	if err := f.db.QueryRow(`SELECT purpose, producer_role, result, artifact_sha256, detail, recorded_version
		FROM implementation_evidence WHERE id = ?`, evidence.ID).Scan(&stored.Purpose, &stored.Producer, &stored.Result,
		&stored.Artifact, &stored.Detail, &stored.Version); err != nil {
		t.Fatal(err)
	}
	if stored != (storedEvidence{"usage_settlement", "accountant", "pass", digestOf(detail), detail, run.version}) {
		t.Fatalf("stored usage evidence: %+v", stored)
	}
	requireTransition(t, lastTransition(t, f.db, run.id), "RecordUsageSettlement", "evidence_recorded",
		"running/implementing", "running/implementing", "", "", evidence.ID)

	t.Run("unknown charge", func(t *testing.T) {
		f := newBudgetFixture(t)
		run, attempt := f.spendRun(t, "usage-unknown", "")
		run.reserve(t, PaidCall{InvocationID: attempt.ID, CallID: "call-1", MaxCents: 60})
		run.settleUnknown(t, attempt.ID, "call-1")
		before := snapshotSpend(t, f.db, run.id)
		control, evidence, err := f.control.RecordUsageSettlement(admissionContext(t), run.id, run.version)
		if control != nil || evidence != nil {
			t.Fatal("usage settlement recorded after an unknown charge")
		}
		requireRunTerminalErr(t, err)
		requireSpendUnchanged(t, f.db, run.id, before)
	})
}

type storedEvidence struct {
	Purpose, Producer, Result, Artifact, Detail string
	Version                                     int64
}

// Usage is a read-only view of one run's ledger.
func TestBudgetUsageView(t *testing.T) {
	f := newBudgetFixture(t)
	if _, err := f.control.Usage(admissionContext(t), "missing-run"); !errors.Is(err, ErrRunNotFound) {
		t.Fatalf("unknown run: %v", err)
	}
	queued := f.admit(t, "usage-queued", admissionRequest)
	requireUsage(t, f.control, queued, implementation.UsageFacts{Accounting: "known", ModelCostCents: cents(0)})
	run, attempt := f.spendRun(t, "usage-view", "")
	other, otherAttempt := f.spendRun(t, "usage-other", "")
	other.reserve(t, PaidCall{InvocationID: otherAttempt.ID, CallID: "call-1", MaxCents: 70})
	run.reserve(t, PaidCall{InvocationID: attempt.ID, CallID: "call-1", MaxCents: 20})
	run.settleKnown(t, attempt.ID, "call-1", 12)
	run.reserve(t, PaidCall{InvocationID: attempt.ID, CallID: "call-2", MaxCents: 8})
	before := snapshotSpend(t, f.db, run.id)
	for range 2 {
		usage := mustUsage(t, f.control, run.id)
		want := &RunUsage{RunID: run.id, Version: run.version,
			UsageFacts: implementation.UsageFacts{Accounting: "known", ModelCostCents: cents(12), ReservedCents: 8}}
		if !reflect.DeepEqual(usage, want) {
			t.Fatalf("usage:\n got %+v\nwant %+v", usage, want)
		}
	}
	requireSpendUnchanged(t, f.db, run.id, before)
}

// COMMIT failures of spend commands commit nothing and discard the connection.
func TestReservationCommitFailureDiscardsConnection(t *testing.T) {
	for _, tt := range []struct {
		name, trigger string
	}{
		{"reserve", "AFTER INSERT ON implementation_spend"},
		{"settle known", "AFTER UPDATE ON implementation_spend"},
		{"settle unknown stop", "AFTER UPDATE ON implementation_run_control"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newBudgetFixture(t)
			run, attempt := f.spendRun(t, "commit", "")
			if tt.name != "reserve" {
				run.reserve(t, PaidCall{InvocationID: attempt.ID, CallID: "call-1", MaxCents: 10})
			}
			call := func() (*RunControl, error) {
				switch tt.name {
				case "reserve":
					return f.control.reserve(admissionContext(t), run.id, PaidCall{InvocationID: attempt.ID, CallID: "call-1", MaxCents: 10})
				case "settle known":
					return f.control.SettleKnown(admissionContext(t), run.id, attempt.ID, "call-1", 10)
				}
				return f.control.SettleUnknown(admissionContext(t), run.id, attempt.ID, "call-1")
			}
			f.db.SetMaxOpenConns(1)
			independent := admissionDB(t, f.path, false)
			before := snapshotSpend(t, independent, run.id)
			execFixture(t, f.db, `CREATE TABLE spend_commit_parent(id INTEGER PRIMARY KEY);
CREATE TABLE spend_commit_probe(ref INTEGER REFERENCES spend_commit_parent(id) DEFERRABLE INITIALLY DEFERRED);
CREATE TRIGGER spend_commit_failure `+tt.trigger+` BEGIN INSERT INTO spend_commit_probe VALUES (11); END;`)
			if control, err := call(); control != nil || err == nil || !strings.Contains(err.Error(), "commit ") {
				t.Fatalf("native commit failure: present=%v error=%v", control != nil, err)
			}
			requireSpendUnchanged(t, independent, run.id, before)
			var probes int
			if err := independent.QueryRow(`SELECT count(*) FROM spend_commit_probe`).Scan(&probes); err != nil || probes != 0 {
				t.Fatalf("probe rows survived: %d %v", probes, err)
			}
			if _, err := independent.Exec(`DROP TRIGGER spend_commit_failure`); err != nil {
				t.Fatal("writer lock leaked after failed commit:", err)
			}
			control, err := call()
			if err != nil || control == nil || control.Version != run.version+1 {
				t.Fatalf("native transaction retained after failed commit: %v", err)
			}
		})
	}
}

// Migration 009 is additive and re-runnable: applied twice it changes neither the
// schema nor any row, and a database migrated before 009 gains the table.
func TestReservationMigrationIdempotent(t *testing.T) {
	f := newBudgetFixture(t)
	run, attempt := f.spendRun(t, "migrations", "")
	run.reserve(t, PaidCall{InvocationID: attempt.ID, CallID: "call-1", MaxCents: 10})
	schema := schemaObjects(t, f.db)
	before := snapshotSpend(t, f.db, run.id)
	for range 2 {
		if err := RunMigrations(admissionContext(t), f.db, "../../migrations"); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(schema, schemaObjects(t, f.db)) {
			t.Fatal("re-running migrations changed the schema")
		}
		requireSpendUnchanged(t, f.db, run.id, before)
	}

	path := filepath.Join(t.TempDir(), "pre-009.db")
	db := admissionDB(t, path, false)
	for _, file := range migrationFiles(t) {
		if filepath.Base(file) >= "009" {
			continue
		}
		content, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		execFixture(t, db, string(content))
	}
	var tables int
	if err := db.QueryRow(`SELECT count(*) FROM sqlite_master WHERE name = 'implementation_spend'`).Scan(&tables); err != nil || tables != 0 {
		t.Fatalf("fixture is not a pre-009 schema: tables=%d err=%v", tables, err)
	}
	pre := &runControlFixture{path: path, db: db, now: admissionTime()}
	pre.profiles = profileRegistry(t, db, profileConfig("revision-1"))
	publishProfile(t, pre.profiles, admissionPolicy())
	pre.control = pre.repo(t, db)
	old, oldAttempt := pre.spendRun(t, "key", "")
	stored := readStoredControl(t, db, old.id)
	if _, err := pre.control.reserve(admissionContext(t), old.id, PaidCall{InvocationID: oldAttempt.ID, CallID: "call-1", MaxCents: 10}); err == nil {
		t.Fatal("reserved without the spend table")
	}
	requireUnchanged(t, db, old.id, stored)
	for range 2 {
		if err := RunMigrations(admissionContext(t), db, "../../migrations"); err != nil {
			t.Fatal(err)
		}
		requireUnchanged(t, db, old.id, stored)
	}
	old.reserve(t, PaidCall{InvocationID: oldAttempt.ID, CallID: "call-1", MaxCents: 10})
}

// SQL owns integrity: spend rows are never deleted or replaced, settle once from
// reserved keeping the reservation's identity, are frozen on a terminal run, and a
// terminal run takes no new reservation.
func TestReservationTriggersRejectDirectSQL(t *testing.T) {
	const (
		reservedOnce = "a paid call is reserved once"
		noDelete     = "spend rows are never deleted"
		settleOnce   = "a reservation settles once, keeping its reservation"
		terminalRun  = "terminal run takes no spend change"
	)
	f := newBudgetFixture(t)
	run, attempt := f.spendRun(t, "triggers", "")
	run.reserve(t, PaidCall{InvocationID: attempt.ID, CallID: "settled", MaxCents: 10})
	run.settleKnown(t, attempt.ID, "settled", 10)
	run.reserve(t, PaidCall{InvocationID: attempt.ID, CallID: "open", MaxCents: 10})
	insert := `INSERT INTO implementation_spend (run_id, invocation_id, call_id, reserved_cents, state, observed_cents, reserved_version)
		VALUES (?, ?, ?, 10, 'reserved', NULL, 1)`

	before := snapshotSpend(t, f.db, run.id)
	execAborts(t, f.db, reservedOnce, `INSERT OR REPLACE INTO implementation_spend
		(run_id, invocation_id, call_id, reserved_cents, state, observed_cents, reserved_version) VALUES (?, ?, 'settled', 10, 'reserved', NULL, 1)`,
		run.id, attempt.ID)
	execAborts(t, f.db, reservedOnce, `REPLACE INTO implementation_spend
		(run_id, invocation_id, call_id, reserved_cents, state, observed_cents, reserved_version) VALUES (?, ?, 'settled', 10, 'settled_known', 0, 1)`,
		run.id, attempt.ID)
	execAborts(t, f.db, reservedOnce, `INSERT OR IGNORE INTO implementation_spend
		(run_id, invocation_id, call_id, reserved_cents, state, observed_cents, reserved_version) VALUES (?, ?, 'open', 10, 'reserved', NULL, 1)`,
		run.id, attempt.ID)
	execAborts(t, f.db, reservedOnce, insert, run.id, attempt.ID, "open")
	execAborts(t, f.db, noDelete, `DELETE FROM implementation_spend WHERE run_id = ?`, run.id)
	execAborts(t, f.db, settleOnce, `UPDATE implementation_spend SET observed_cents = 0 WHERE call_id = 'settled'`)
	execAborts(t, f.db, settleOnce, `UPDATE implementation_spend SET state = 'reserved', observed_cents = NULL WHERE call_id = 'settled'`)
	execAborts(t, f.db, settleOnce, `UPDATE implementation_spend SET reserved_cents = 20 WHERE call_id = 'open'`)
	execAborts(t, f.db, settleOnce, `UPDATE implementation_spend SET state = 'settled_known', observed_cents = 1,
		reserved_version = reserved_version + 1 WHERE call_id = 'open'`)
	execAborts(t, f.db, settleOnce, `UPDATE implementation_spend SET call_id = 'moved' WHERE call_id = 'open'`)
	execAborts(t, f.db, settleOnce, `UPDATE implementation_spend SET state = 'released' WHERE call_id = 'open'`)
	requireSpendUnchanged(t, f.db, run.id, before)

	// Control: a running run's reservation settles by a direct UPDATE (fixture).
	live, liveAttempt := f.spendRun(t, "triggers-live", "")
	execFixture(t, f.db, insert, live.id, liveAttempt.ID, "fixture")
	execFixture(t, f.db, `UPDATE implementation_spend SET state = 'settled_unknown', settled_version = 99 WHERE run_id = ?`, live.id)

	run.stop(t, RunStopRequest{Event: "block", Code: "out_of_scope", Message: "x"})
	before = snapshotSpend(t, f.db, run.id)
	execAborts(t, f.db, terminalRun, insert, run.id, attempt.ID, "terminal")
	execAborts(t, f.db, terminalRun, `UPDATE implementation_spend SET state = 'settled_known', observed_cents = 1 WHERE run_id = ? AND call_id = 'open'`, run.id)
	requireSpendUnchanged(t, f.db, run.id, before)
}
