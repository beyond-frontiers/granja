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

// Hand-written literals for the budget fixture: admissionTime in UTC, the run
// deadline (run_timeout_seconds 3600 later) and canonical gate keys.
const (
	budgetRunDeadline = "2026-11-07T08:02:03.456789012Z"
	gateU1X           = `["task_check","U1","0123456789abcdef0123456789abcdef01234567","a1b2c3d4e5f60718293a4b5c6d7e8f9012345678"]`
	gateU1Y           = `["task_check","U1","0123456789abcdef0123456789abcdef01234567","b2c3d4e5f60718293a4b5c6d7e8f9012345678a1"]`
	gateU3Z           = `["task_check","U3","0123456789abcdef0123456789abcdef01234567","c3d4e5f60718293a4b5c6d7e8f9012345678a1b2"]`
	gateFinalProof    = `["final_proof","","0123456789abcdef0123456789abcdef01234567","d4e5f60718293a4b5c6d7e8f9012345678a1b2c3"]`
	gateReview        = `["review","","0123456789abcdef0123456789abcdef01234567","d4e5f60718293a4b5c6d7e8f9012345678a1b2c3"]`
)

func budgetDeadline() time.Time { return admissionTime().Add(time.Hour) }

// newBudgetFixture is newRunControlFixture with a profile that allows one
// evaluation retry (max_evaluation_retries 1); the other limits are the
// admission fixture's: planning 2, task attempts 3, implementation 120 s,
// evaluation 60 s, run 3600 s.
func newBudgetFixture(t *testing.T) *runControlFixture {
	t.Helper()
	path := filepath.Join(t.TempDir(), "budget.db")
	db := admissionDB(t, path, true)
	f := &runControlFixture{path: path, db: db, now: admissionTime()}
	f.profiles = profileRegistry(t, db, profileConfig("revision-1"))
	policy := admissionPolicy()
	policy.Defaults.MaxEvaluationRetries, policy.Ceilings.MaxEvaluationRetries = 1, 1
	publishProfile(t, f.profiles, policy)
	f.control = f.repo(t, db)
	return f
}

func planningInvocation(id string) InvocationRequest {
	return InvocationRequest{ID: id, Kind: InvocationPlanning}
}

func implementerInvocation(attemptID string) InvocationRequest {
	return InvocationRequest{ID: attemptID, Kind: InvocationImplementer}
}

func evaluationInvocation(id string, gate implementation.EvidenceKey, reason implementation.RetryReason) InvocationRequest {
	return InvocationRequest{ID: id, Kind: InvocationEvaluation, Gate: gate, RetryReason: reason}
}

func taskCheckGate(task, head string) implementation.EvidenceKey {
	return implementation.EvidenceKey{Purpose: implementation.EvidencePurposeTaskCheck, TaskID: task, BaseCommit: controlBase, CandidateHead: head}
}

func headGate(purpose implementation.EvidencePurpose) implementation.EvidenceKey {
	return implementation.EvidenceKey{Purpose: purpose, BaseCommit: controlBase, CandidateHead: finalHead}
}

// storedInvocation is an invocation row read with plain SQL, or a returned
// Invocation in the same shape.
type storedInvocation struct {
	ID, Kind, Gate        string
	StartedVersion        int64
	StartedAt, DeadlineAt string
}

type storedUse struct {
	Allowance, ScopeKey string
	Ordinal             int64
	UseID               string
	UsedVersion         int64
}

func readInvocations(t *testing.T, db *sql.DB, runID string) []storedInvocation {
	t.Helper()
	rows, err := db.QueryContext(admissionContext(t), `SELECT invocation_id, kind, coalesce(gate, ''), started_version,
		started_at, deadline_at FROM implementation_invocations WHERE run_id = ? ORDER BY started_version, invocation_id`, runID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []storedInvocation
	for rows.Next() {
		var row storedInvocation
		if err := rows.Scan(&row.ID, &row.Kind, &row.Gate, &row.StartedVersion, &row.StartedAt, &row.DeadlineAt); err != nil {
			t.Fatal(err)
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func readAllowanceUses(t *testing.T, db *sql.DB, runID string) []storedUse {
	t.Helper()
	rows, err := db.QueryContext(admissionContext(t), `SELECT allowance, scope_key, ordinal, use_id, used_version
		FROM implementation_allowance_uses WHERE run_id = ? ORDER BY allowance, scope_key, ordinal`, runID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []storedUse
	for rows.Next() {
		var row storedUse
		if err := rows.Scan(&row.Allowance, &row.ScopeKey, &row.Ordinal, &row.UseID, &row.UsedVersion); err != nil {
			t.Fatal(err)
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// budgetSnapshot is everything a rejected budget command must leave as it was.
type budgetSnapshot struct {
	Run         runSnapshot
	Invocations []storedInvocation
	Uses        []storedUse
}

func snapshotBudget(t *testing.T, db *sql.DB, runID string) budgetSnapshot {
	t.Helper()
	return budgetSnapshot{snapshotRun(t, db, runID), readInvocations(t, db, runID), readAllowanceUses(t, db, runID)}
}

func requireBudgetUnchanged(t *testing.T, db *sql.DB, runID string, before budgetSnapshot) {
	t.Helper()
	if after := snapshotBudget(t, db, runID); !reflect.DeepEqual(after, before) {
		t.Fatalf("rejected command changed stored state:\nbefore %+v\nafter  %+v", before, after)
	}
}

func (r *taskRun) requireBudgetRejected(t *testing.T, before budgetSnapshot, err error, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("want %v; got %v", want, err)
	}
	requireBudgetUnchanged(t, r.f.db, r.id, before)
}

func invocationRow(t *testing.T, runID string, invocation *Invocation) storedInvocation {
	t.Helper()
	if invocation == nil || invocation.RunID != runID {
		t.Fatalf("invocation of run %s: %+v", runID, invocation)
	}
	return storedInvocation{ID: invocation.ID, Kind: string(invocation.Kind), Gate: invocation.Gate,
		StartedVersion: invocation.StartedVersion, StartedAt: invocation.StartedAt.Format(time.RFC3339Nano),
		DeadlineAt: invocation.DeadlineAt.Format(time.RFC3339Nano)}
}

func storedInvocationByID(t *testing.T, db *sql.DB, runID, id string) storedInvocation {
	t.Helper()
	for _, row := range readInvocations(t, db, runID) {
		if row.ID == id {
			return row
		}
	}
	t.Fatalf("invocation %s not stored", id)
	return storedInvocation{}
}

// invoke begins a new invocation: one commit, the returned snapshot equals Load,
// and the returned invocation equals its stored row.
func (r *taskRun) invoke(t *testing.T, request InvocationRequest) storedInvocation {
	t.Helper()
	control, invocation, err := r.repo.BeginInvocation(admissionContext(t), r.id, r.version, request)
	r.accept(t, control, err, "begin invocation "+request.ID)
	row := invocationRow(t, r.id, invocation)
	if stored := storedInvocationByID(t, r.f.db, r.id, request.ID); stored != row {
		t.Fatalf("returned invocation differs from the stored row:\n got %+v\nwant %+v", row, stored)
	}
	return row
}

// replay presents an invocation again: no commit, the run's stored state is
// unchanged and the returned snapshot equals Load.
func (r *taskRun) replay(t *testing.T, request InvocationRequest) storedInvocation {
	t.Helper()
	before := snapshotBudget(t, r.f.db, r.id)
	control, invocation, err := r.repo.BeginInvocation(admissionContext(t), r.id, r.version, request)
	if err != nil || control == nil {
		t.Fatalf("replay %s: present=%v error=%v", request.ID, control != nil, err)
	}
	if control.Version != r.version {
		t.Fatalf("replay %s bumped the version to %d from %d", request.ID, control.Version, r.version)
	}
	if loaded := mustLoadControl(t, r.repo, r.id); !reflect.DeepEqual(loaded, control) {
		t.Fatalf("replay %s: returned snapshot differs from Load:\n%+v\n%+v", request.ID, control, loaded)
	}
	requireBudgetUnchanged(t, r.f.db, r.id, before)
	return invocationRow(t, r.id, invocation)
}

// requireAllowanceStop requires a BeginInvocation denied past its allowance: the
// run stopped budget_exhausted/budget_limit in the same commit naming no task,
// no invocation or use row written, and the typed error returned with the
// committed snapshot.
func requireAllowanceStop(t *testing.T, run *taskRun, before budgetSnapshot, control *RunControl, invocation *Invocation, err error,
	kind implementation.AllowanceKind, limit int64, message, phase string) {
	t.Helper()
	var exhausted *implementation.AllowanceExhaustedError
	if !errors.As(err, &exhausted) || exhausted.Kind != kind || exhausted.Limit != limit {
		t.Fatalf("want allowance exhausted %s/%d; got %v", kind, limit, err)
	}
	if invocation != nil {
		t.Fatalf("exhausted invocation returned: %+v", invocation)
	}
	if control == nil || control.Version != run.version+1 {
		t.Fatalf("exhaustion stop not committed once: %+v", control)
	}
	if loaded := mustLoadControl(t, run.repo, run.id); !reflect.DeepEqual(loaded, control) {
		t.Fatalf("exhaustion snapshot differs from Load:\n%+v\n%+v", control, loaded)
	}
	wantStop := &RunStopRecord{Code: "budget_limit", Message: message, Phase: implementation.RunPhase(phase)}
	if control.Position != controlPosition("budget_exhausted", "done") || !reflect.DeepEqual(control.Stop, wantStop) {
		t.Fatalf("exhaustion stop: %+v %+v", control, control.Stop)
	}
	stored := readStoredControl(t, run.f.db, run.id)
	if stored.RunState != "budget_exhausted" || stored.StopTaskID.Valid || stored.StopAttemptID.Valid {
		t.Fatalf("stored exhaustion stop: %+v", stored)
	}
	if got := readInvocations(t, run.f.db, run.id); !reflect.DeepEqual(got, before.Invocations) {
		t.Fatalf("exhausted invocation written:\n got %+v\nwant %+v", got, before.Invocations)
	}
	if got := readAllowanceUses(t, run.f.db, run.id); !reflect.DeepEqual(got, before.Uses) {
		t.Fatalf("exhausted use written:\n got %+v\nwant %+v", got, before.Uses)
	}
	if got := readStoredTasks(t, run.f.db, run.id); !reflect.DeepEqual(got, before.Run.Tasks) {
		t.Fatalf("exhaustion moved a task:\n got %+v\nwant %+v", got, before.Run.Tasks)
	}
	requireNoWriteAuthority(t, run.f.db, run.id)
	requireTransition(t, lastTransition(t, run.f.db, run.id), "BeginInvocation", "exhaust_budget",
		"running/"+phase, "budget_exhausted/done", "", "")
	run.version = control.Version
}

func mustAllowances(t *testing.T, repo *RunControlRepository, runID string) *RunAllowances {
	t.Helper()
	allowances, err := repo.Allowances(admissionContext(t), runID)
	if err != nil || allowances == nil {
		t.Fatalf("allowances: present=%v error=%v", allowances != nil, err)
	}
	return allowances
}

// ExpireRun (D9): strictly past the stored deadline it stops a queued or running
// run exhaust_budget/budget_limit "run deadline reached", naming no task; before
// or at the deadline it is ErrDeadlineNotReached with no change.
func TestBudgetDeadlineExpireRun(t *testing.T) {
	t.Run("queued", func(t *testing.T) {
		f := newBudgetFixture(t)
		run := &taskRun{f: f, repo: f.control, id: f.admit(t, "expire-queued", admissionRequest), version: 1}
		before := snapshotBudget(t, f.db, run.id)
		for _, now := range []time.Time{admissionTime(), budgetDeadline().Add(-time.Nanosecond), budgetDeadline()} {
			f.now = now
			control, err := f.control.ExpireRun(admissionContext(t), run.id, run.version)
			if control != nil {
				t.Fatalf("expired at %s", now)
			}
			run.requireBudgetRejected(t, before, err, implementation.ErrDeadlineNotReached)
		}
		f.now = budgetDeadline().Add(time.Nanosecond)
		for _, stale := range []int64{0, 2} {
			_, err := f.control.ExpireRun(admissionContext(t), run.id, stale)
			run.requireBudgetRejected(t, before, err, ErrVersionConflict)
		}
		control, err := f.control.ExpireRun(admissionContext(t), run.id, run.version)
		run.accept(t, control, err, "expire run")
		want := &RunControl{RunID: run.id, Version: 2, Position: controlPosition("budget_exhausted", "done"),
			SpecStatus: "pending", PlanOrigin: "pending",
			Stop: &RunStopRecord{Code: "budget_limit", Message: "run deadline reached", Phase: "queued"}}
		if !reflect.DeepEqual(control, want) {
			t.Fatalf("expired run:\n got %+v %+v\nwant %+v %+v", control, control.Stop, want, want.Stop)
		}
		stored := readStoredControl(t, f.db, run.id)
		if stored.RunState != "budget_exhausted" || stored.StopTaskID.Valid || stored.StopAttemptID.Valid {
			t.Fatalf("stored expiry: %+v", stored)
		}
		requireTransition(t, lastTransition(t, f.db, run.id), "ExpireRun", "exhaust_budget", "queued/queued", "budget_exhausted/done", "", "")
		if at := lastTransition(t, f.db, run.id).At; at != "2026-11-07T08:02:03.456789013Z" {
			t.Fatalf("expiry recorded at %s", at)
		}
		before = snapshotBudget(t, f.db, run.id)
		_, err = f.control.ExpireRun(admissionContext(t), run.id, run.version)
		run.requireBudgetRejected(t, before, err, implementation.ErrTerminal)
	})
	t.Run("running with attempts", func(t *testing.T) {
		f := newBudgetFixture(t)
		run := f.implementingRun(t, "expire-running", "")
		u1 := run.begin(t, "U1")
		run.report(t, u1.ID, candidateX)
		u3 := run.begin(t, "U3")
		f.now = budgetDeadline()
		before := snapshotBudget(t, f.db, run.id)
		_, err := f.control.ExpireRun(admissionContext(t), run.id, run.version)
		run.requireBudgetRejected(t, before, err, implementation.ErrDeadlineNotReached)
		f.now = budgetDeadline().Add(24 * time.Hour)
		control, err := f.control.ExpireRun(admissionContext(t), run.id, run.version)
		run.accept(t, control, err, "expire run")
		wantStop := &RunStopRecord{Code: "budget_limit", Message: "run deadline reached", Phase: "implementing"}
		if control.Position != controlPosition("budget_exhausted", "done") || !reflect.DeepEqual(control.Stop, wantStop) {
			t.Fatalf("expired run: %+v %+v", control, control.Stop)
		}
		for task, state := range map[string]string{"U1": "testing", "U2": "pending", "U3": "implementing"} {
			if got := storedTaskState(t, f.db, run.id, task); got != state {
				t.Fatalf("task %s is %s; want %s", task, got, state)
			}
		}
		for _, id := range []string{u1.ID, u3.ID} {
			if got := storedAttemptByID(t, f.db, run.id, id); got.State != "revoked" || got.EndedVersion != (sql.NullInt64{Int64: run.version, Valid: true}) {
				t.Fatalf("attempt not revoked by the expiry: %+v", got)
			}
		}
		requireTransition(t, lastTransition(t, f.db, run.id), "ExpireRun", "exhaust_budget", "running/implementing", "budget_exhausted/done", "", "")
	})
}

// The effective invocation deadline is min(started_at + phase limit, run
// deadline), phase limits from the stored run (implementer 90 s by request,
// planning/evaluation 60 s); it is stored at BeginInvocation and returned
// unchanged on recovery. Past the run deadline no invocation begins.
func TestBudgetDeadlineBeginInvocation(t *testing.T) {
	f := newBudgetFixture(t)
	run := f.planningRun(t, "deadline", taskRequest(taskPlan, `{"implementation_timeout_seconds":90}`))
	f.now = admissionTime().Add(10 * time.Minute)
	plan := run.invoke(t, planningInvocation("plan-1"))
	wantPlan := storedInvocation{ID: "plan-1", Kind: "planning", StartedVersion: 4,
		StartedAt: "2026-11-07T07:12:03.456789012Z", DeadlineAt: "2026-11-07T07:13:03.456789012Z"}
	if plan != wantPlan {
		t.Fatalf("planning invocation:\n got %+v\nwant %+v", plan, wantPlan)
	}
	requireTransition(t, lastTransition(t, f.db, run.id), "BeginInvocation", "invocation_begun", "running/planning", "running/planning", "", "")
	if at := lastTransition(t, f.db, run.id).At; at != "2026-11-07T07:12:03.456789012Z" {
		t.Fatalf("invocation recorded at %s", at)
	}
	run.acceptPlanning(t, run.record(t, specificationEvidence()).ID, run.record(t, planEvidence(`{}`, digestOf(taskPlanCanonical))).ID)

	a1 := run.begin(t, "U1")
	f.now = admissionTime().Add(20 * time.Minute)
	implementer := run.invoke(t, implementerInvocation(a1.ID))
	wantImplementer := storedInvocation{ID: a1.ID, Kind: "implementer", StartedVersion: 9,
		StartedAt: "2026-11-07T07:22:03.456789012Z", DeadlineAt: "2026-11-07T07:23:33.456789012Z"}
	if implementer != wantImplementer {
		t.Fatalf("implementer invocation:\n got %+v\nwant %+v", implementer, wantImplementer)
	}
	requireTransition(t, lastTransition(t, f.db, run.id), "BeginInvocation", "invocation_begun", "running/implementing", "running/implementing", "U1", a1.ID)

	f.now = budgetDeadline().Add(-100 * time.Second)
	evaluation := run.invoke(t, evaluationInvocation("eval-1", taskCheckGate("U1", candidateX), ""))
	wantEvaluation := storedInvocation{ID: "eval-1", Kind: "evaluation", Gate: gateU1X, StartedVersion: 10,
		StartedAt: "2026-11-07T08:00:23.456789012Z", DeadlineAt: "2026-11-07T08:01:23.456789012Z"}
	if evaluation != wantEvaluation {
		t.Fatalf("evaluation invocation:\n got %+v\nwant %+v", evaluation, wantEvaluation)
	}
	a3 := run.begin(t, "U3")
	f.now = budgetDeadline().Add(-30 * time.Second)
	bounded := run.invoke(t, implementerInvocation(a3.ID))
	wantBounded := storedInvocation{ID: a3.ID, Kind: "implementer", StartedVersion: 12,
		StartedAt: "2026-11-07T08:01:33.456789012Z", DeadlineAt: budgetRunDeadline}
	if bounded != wantBounded {
		t.Fatalf("implementer bounded by the run deadline:\n got %+v\nwant %+v", bounded, wantBounded)
	}

	// Recovery of the same invocations later returns the stored deadlines.
	f.now = budgetDeadline().Add(-time.Second)
	for _, tt := range []struct {
		request InvocationRequest
		want    storedInvocation
	}{
		{evaluationInvocation("eval-1", taskCheckGate("U1", candidateX), ""), wantEvaluation},
		{implementerInvocation(a1.ID), wantImplementer},
		{implementerInvocation(a3.ID), wantBounded},
	} {
		if got := run.replay(t, tt.request); got != tt.want {
			t.Fatalf("recovered invocation:\n got %+v\nwant %+v", got, tt.want)
		}
	}

	// At the run deadline an invocation still begins, bounded by it.
	f.now = budgetDeadline()
	atDeadline := run.invoke(t, evaluationInvocation("eval-2", taskCheckGate("U3", candidateZ), ""))
	wantAtDeadline := storedInvocation{ID: "eval-2", Kind: "evaluation", Gate: gateU3Z, StartedVersion: 13,
		StartedAt: budgetRunDeadline, DeadlineAt: budgetRunDeadline}
	if atDeadline != wantAtDeadline {
		t.Fatalf("invocation at the deadline:\n got %+v\nwant %+v", atDeadline, wantAtDeadline)
	}

	f.now = budgetDeadline().Add(time.Nanosecond)
	before := snapshotBudget(t, f.db, run.id)
	for _, request := range []InvocationRequest{
		evaluationInvocation("eval-3", taskCheckGate("U1", candidateY), ""),
		evaluationInvocation("eval-1", taskCheckGate("U1", candidateX), ""),
		implementerInvocation(a3.ID),
	} {
		control, invocation, err := f.control.BeginInvocation(admissionContext(t), run.id, run.version, request)
		if control != nil || invocation != nil {
			t.Fatalf("%s begun past the run deadline", request.ID)
		}
		run.requireBudgetRejected(t, before, err, ErrRunDeadlinePassed)
	}
	// A planning invocation past the deadline, on a run still planning.
	f.now = admissionTime()
	late := f.planningRun(t, "deadline-planning", taskRequest(taskPlan, ""))
	f.now = budgetDeadline().Add(time.Nanosecond)
	lateBefore := snapshotBudget(t, f.db, late.id)
	_, _, err := f.control.BeginInvocation(admissionContext(t), late.id, late.version, planningInvocation("plan-late"))
	late.requireBudgetRejected(t, lateBefore, err, ErrRunDeadlinePassed)
}

// Planning counts every planning invocation, the first included, against the
// run's stored max_planning_attempts; invocation n+1 stops the run.
func TestAllowancePlanningExhaustion(t *testing.T) {
	f := newBudgetFixture(t)
	run := f.planningRun(t, "planning", taskRequest(taskPlan, ""))
	run.invoke(t, planningInvocation("plan-1"))
	run.invoke(t, planningInvocation("plan-2"))
	wantUses := []storedUse{
		{Allowance: "planning_attempt", ScopeKey: "", Ordinal: 1, UseID: "plan-1", UsedVersion: 4},
		{Allowance: "planning_attempt", ScopeKey: "", Ordinal: 2, UseID: "plan-2", UsedVersion: 5},
	}
	if got := readAllowanceUses(t, f.db, run.id); !reflect.DeepEqual(got, wantUses) {
		t.Fatalf("planning uses:\n got %+v\nwant %+v", got, wantUses)
	}
	if got := mustAllowances(t, f.control, run.id).PlanningAttempts; got != (Allowance{Used: 2, Limit: 2}) {
		t.Fatalf("planning allowance: %+v", got)
	}
	// The last allowed invocation recovered at the limit consumes nothing.
	if got := run.replay(t, planningInvocation("plan-2")); got.ID != "plan-2" || got.StartedVersion != 5 {
		t.Fatalf("replay at the limit: %+v", got)
	}

	before := snapshotBudget(t, f.db, run.id)
	control, invocation, err := f.control.BeginInvocation(admissionContext(t), run.id, run.version, planningInvocation("plan-3"))
	requireAllowanceStop(t, run, before, control, invocation, err, implementation.AllowancePlanningAttempt, 2,
		"planning_attempt allowance of 2 is exhausted", "planning")
	before = snapshotBudget(t, f.db, run.id)
	_, _, err = f.control.BeginInvocation(admissionContext(t), run.id, run.version, planningInvocation("plan-4"))
	run.requireBudgetRejected(t, before, err, implementation.ErrTerminal)

	t.Run("each run uses its stored limit", func(t *testing.T) {
		one := f.planningRun(t, "planning-one", taskRequest(taskPlan, `{"max_planning_attempts":1}`))
		one.invoke(t, planningInvocation("plan-1"))
		before := snapshotBudget(t, f.db, one.id)
		control, invocation, err := f.control.BeginInvocation(admissionContext(t), one.id, one.version, planningInvocation("plan-2"))
		requireAllowanceStop(t, one, before, control, invocation, err, implementation.AllowancePlanningAttempt, 1,
			"planning_attempt allowance of 1 is exhausted", "planning")
	})
}

// Evaluation: per gate key the first invocation is free; every later one needs
// a retry reason and consumes one retry; retry n+1 past max_evaluation_retries
// stops the run without blocking any task.
func TestAllowanceEvaluationRetries(t *testing.T) {
	f := newBudgetFixture(t)
	run := f.implementingRun(t, "evaluation", "")
	u1 := run.begin(t, "U1")
	run.report(t, u1.ID, candidateX)
	run.begin(t, "U3")
	first := run.invoke(t, evaluationInvocation("eval-1", taskCheckGate("U1", candidateX), ""))
	if first.Gate != gateU1X || len(readAllowanceUses(t, f.db, run.id)) != 0 {
		t.Fatalf("first evaluation of a gate: %+v uses=%+v", first, readAllowanceUses(t, f.db, run.id))
	}

	before := snapshotBudget(t, f.db, run.id)
	_, _, err := f.control.BeginInvocation(admissionContext(t), run.id, run.version, evaluationInvocation("eval-2", taskCheckGate("U1", candidateX), ""))
	run.requireBudgetRejected(t, before, err, implementation.ErrRetryReasonRequired)
	for _, reason := range []implementation.RetryReason{"behavioral_mismatch", "EXECUTION_FAILURE", " "} {
		_, _, err = f.control.BeginInvocation(admissionContext(t), run.id, run.version, evaluationInvocation("eval-2", taskCheckGate("U1", candidateX), reason))
		run.requireBudgetRejected(t, before, err, implementation.ErrInvalidRetryReason)
	}
	// A first evaluation of another gate must not claim a retry.
	_, _, err = f.control.BeginInvocation(admissionContext(t), run.id, run.version,
		evaluationInvocation("eval-u3", taskCheckGate("U3", candidateZ), implementation.RetryReasonExecutionFailure))
	run.requireBudgetRejected(t, before, err, implementation.ErrInvalidRetryReason)

	// Commit IDs differing only in case name the same gate.
	retry := run.invoke(t, evaluationInvocation("eval-2", taskCheckGate("U1", strings.ToUpper(candidateX)), implementation.RetryReasonExecutionFailure))
	if retry.Gate != gateU1X {
		t.Fatalf("retry gate: %q", retry.Gate)
	}
	run.invoke(t, evaluationInvocation("eval-u3", taskCheckGate("U3", candidateZ), ""))
	wantUses := []storedUse{{Allowance: "evaluation_retry", ScopeKey: gateU1X, Ordinal: 1, UseID: "eval-2", UsedVersion: retry.StartedVersion}}
	if got := readAllowanceUses(t, f.db, run.id); !reflect.DeepEqual(got, wantUses) {
		t.Fatalf("evaluation uses:\n got %+v\nwant %+v", got, wantUses)
	}
	wantGates := []Allowance{{Scope: gateU1X, Used: 1, Limit: 1}, {Scope: gateU3Z, Used: 0, Limit: 1}}
	if got := mustAllowances(t, f.control, run.id).EvaluationRetries; !reflect.DeepEqual(got, wantGates) {
		t.Fatalf("evaluation allowances:\n got %+v\nwant %+v", got, wantGates)
	}
	// The last allowed retry recovered at the limit consumes nothing.
	if got := run.replay(t, evaluationInvocation("eval-2", taskCheckGate("U1", candidateX), implementation.RetryReasonExecutionFailure)); got != retry {
		t.Fatalf("retry replay: %+v", got)
	}

	before = snapshotBudget(t, f.db, run.id)
	control, invocation, err := f.control.BeginInvocation(admissionContext(t), run.id, run.version,
		evaluationInvocation("eval-3", taskCheckGate("U1", candidateX), implementation.RetryReasonInvalidOutput))
	requireAllowanceStop(t, run, before, control, invocation, err, implementation.AllowanceEvaluationRetry, 1,
		"evaluation_retry allowance of 1 is exhausted", "implementing")

	t.Run("no retries allowed", func(t *testing.T) {
		none := f.implementingRun(t, "evaluation-none", `{"max_evaluation_retries":0}`)
		none.invoke(t, evaluationInvocation("eval-1", taskCheckGate("U1", candidateX), ""))
		before := snapshotBudget(t, f.db, none.id)
		control, invocation, err := f.control.BeginInvocation(admissionContext(t), none.id, none.version,
			evaluationInvocation("eval-2", taskCheckGate("U1", candidateX), implementation.RetryReasonExecutionFailure))
		requireAllowanceStop(t, none, before, control, invocation, err, implementation.AllowanceEvaluationRetry, 0,
			"evaluation_retry allowance of 0 is exhausted", "implementing")
	})
}

// BeginInvocation is legal only in its kind's phase: planning in planning;
// implementer and task_check evaluation in implementing; final_proof in testing;
// review in reviewing. A queued run rejects it and a terminal run is terminal.
func TestAllowancePhaseBinding(t *testing.T) {
	f := newBudgetFixture(t)
	run := f.finalRun(t, "phases")
	attempt := run.begin(t, "P1")
	requests := map[string]InvocationRequest{
		"planning":    planningInvocation("plan-x"),
		"implementer": implementerInvocation(attempt.ID),
		"task_check":  evaluationInvocation("eval-task", taskCheckGate("P1", candidateX), ""),
		"final_proof": evaluationInvocation("eval-final", headGate(implementation.EvidencePurposeFinalProof), ""),
		"review":      evaluationInvocation("eval-review", headGate(implementation.EvidencePurposeReview), ""),
	}
	legal := map[string]string{"implementing": "implementer task_check", "testing": "final_proof", "reviewing": "review"}
	check := func(t *testing.T, phase string) {
		t.Helper()
		for name, request := range requests {
			if !strings.Contains(" "+legal[phase]+" ", " "+name+" ") {
				before := snapshotBudget(t, f.db, run.id)
				_, _, err := f.control.BeginInvocation(admissionContext(t), run.id, run.version, request)
				run.requireBudgetRejected(t, before, err, implementation.ErrIllegalTransition)
			}
		}
		for _, name := range strings.Fields(legal[phase]) {
			run.invoke(t, requests[name])
		}
	}
	// A planning invocation after C3 is rejected.
	check(t, "implementing")
	run.finish(t, "P1", attempt, candidateX, "C1", "C2")
	run.completeTasks(t)
	run.acceptRunIntegration(t, run.record(t, headEvidence("integration", run.head, "pass")).ID)
	check(t, "testing")
	run.acceptFinalProof(t, run.record(t, finalProofEvidence(run.head, "pass")).ID)
	check(t, "reviewing")
	wantKinds := []storedInvocation{
		{ID: attempt.ID, Kind: "implementer"}, {ID: "eval-task", Kind: "evaluation", Gate: `["task_check","P1","0123456789abcdef0123456789abcdef01234567","a1b2c3d4e5f60718293a4b5c6d7e8f9012345678"]`},
		{ID: "eval-final", Kind: "evaluation", Gate: gateFinalProof}, {ID: "eval-review", Kind: "evaluation", Gate: gateReview},
	}
	got := readInvocations(t, f.db, run.id)
	for i := range got {
		got[i].StartedVersion, got[i].StartedAt, got[i].DeadlineAt = 0, "", ""
	}
	if !reflect.DeepEqual(got, wantKinds) {
		t.Fatalf("invocations by phase:\n got %+v\nwant %+v", got, wantKinds)
	}

	t.Run("planning phase", func(t *testing.T) {
		planning := f.planningRun(t, "phases-planning", taskRequest(taskPlan, ""))
		before := snapshotBudget(t, f.db, planning.id)
		for _, request := range []InvocationRequest{
			evaluationInvocation("eval", taskCheckGate("U1", candidateX), ""),
			evaluationInvocation("eval", headGate(implementation.EvidencePurposeFinalProof), ""),
			implementerInvocation("not-an-attempt"),
		} {
			_, _, err := f.control.BeginInvocation(admissionContext(t), planning.id, planning.version, request)
			planning.requireBudgetRejected(t, before, err, implementation.ErrIllegalTransition)
		}
		planning.invoke(t, planningInvocation("plan-1"))
	})
	t.Run("queued and terminal", func(t *testing.T) {
		queued := &taskRun{f: f, repo: f.control, id: f.admit(t, "phases-queued", admissionRequest), version: 1}
		before := snapshotBudget(t, f.db, queued.id)
		_, _, err := f.control.BeginInvocation(admissionContext(t), queued.id, 1, planningInvocation("plan-1"))
		queued.requireBudgetRejected(t, before, err, implementation.ErrIllegalTransition)
		mustStop(t, f.control, queued.id, 1, "block", "out_of_scope", "stopped")
		queued.version = 2
		before = snapshotBudget(t, f.db, queued.id)
		_, _, err = f.control.BeginInvocation(admissionContext(t), queued.id, 2, planningInvocation("plan-1"))
		queued.requireBudgetRejected(t, before, err, implementation.ErrTerminal)
	})
}

// Idempotency on invocation_id (D7): the same ID with the same content returns
// the stored invocation with no new use row and no version bump; a different
// kind, canonical gate or retry-ness is ErrInvocationConflict; a replay with a
// stale version is a version conflict.
func TestAllowanceInvocationIdempotency(t *testing.T) {
	f := newBudgetFixture(t)
	run := f.planningRun(t, "idempotency", taskRequest(taskPlan, ""))
	plan := run.invoke(t, planningInvocation("plan-1"))
	if got := run.replay(t, planningInvocation("plan-1")); got != plan {
		t.Fatalf("planning replay:\n got %+v\nwant %+v", got, plan)
	}
	before := snapshotBudget(t, f.db, run.id)
	for _, stale := range []int64{run.version - 1, run.version + 1} {
		_, _, err := f.control.BeginInvocation(admissionContext(t), run.id, stale, planningInvocation("plan-1"))
		run.requireBudgetRejected(t, before, err, ErrVersionConflict)
	}
	run.acceptPlanning(t, run.record(t, specificationEvidence()).ID, run.record(t, planEvidence(`{}`, digestOf(taskPlanCanonical))).ID)
	u1 := run.begin(t, "U1")
	implementer := run.invoke(t, implementerInvocation(u1.ID))
	first := run.invoke(t, evaluationInvocation("eval-1", taskCheckGate("U1", candidateX), ""))
	retry := run.invoke(t, evaluationInvocation("eval-2", taskCheckGate("U1", candidateX), implementation.RetryReasonInvalidOutput))

	for _, tt := range []struct {
		request InvocationRequest
		want    storedInvocation
	}{
		{implementerInvocation(u1.ID), implementer},
		{evaluationInvocation("eval-1", taskCheckGate("U1", strings.ToUpper(candidateX)), ""), first},
		{evaluationInvocation("eval-2", taskCheckGate("U1", candidateX), implementation.RetryReasonInvalidOutput), retry},
	} {
		if got := run.replay(t, tt.request); got != tt.want {
			t.Fatalf("replay %s:\n got %+v\nwant %+v", tt.request.ID, got, tt.want)
		}
	}

	before = snapshotBudget(t, f.db, run.id)
	for name, request := range map[string]InvocationRequest{
		"planning ID as an evaluation":         evaluationInvocation("plan-1", taskCheckGate("U1", candidateX), ""),
		"attempt ID as an evaluation":          evaluationInvocation(u1.ID, taskCheckGate("U1", candidateX), ""),
		"evaluation ID as an implementer":      implementerInvocation("eval-1"),
		"evaluation on another gate":           evaluationInvocation("eval-1", taskCheckGate("U1", candidateY), ""),
		"first evaluation replayed as a retry": evaluationInvocation("eval-1", taskCheckGate("U1", candidateX), implementation.RetryReasonExecutionFailure),
		"retry replayed without a reason":      evaluationInvocation("eval-2", taskCheckGate("U1", candidateX), ""),
	} {
		control, invocation, err := f.control.BeginInvocation(admissionContext(t), run.id, run.version, request)
		if control != nil || invocation != nil {
			t.Fatalf("%s: conflicting replay returned a result", name)
		}
		if !errors.Is(err, implementation.ErrInvocationConflict) {
			t.Fatalf("%s: want ErrInvocationConflict; got %v", name, err)
		}
		requireBudgetUnchanged(t, f.db, run.id, before)
	}
	_, _, err := f.control.BeginInvocation(admissionContext(t), run.id, run.version-1, implementerInvocation(u1.ID))
	run.requireBudgetRejected(t, before, err, ErrVersionConflict)
}

// The retry reason value is not stored (TASK-006 Q1 decision (a)): replaying an
// evaluation retry with the other valid reason returns the stored invocation,
// writes no use row and bumps no version.
func TestAllowanceRetryReplayWithOtherReason(t *testing.T) {
	f := newBudgetFixture(t)
	run := f.implementingRun(t, "reason-replay", "")
	run.begin(t, "U1")
	run.invoke(t, evaluationInvocation("eval-1", taskCheckGate("U1", candidateX), ""))
	run.invoke(t, evaluationInvocation("eval-2", taskCheckGate("U1", candidateX), implementation.RetryReasonExecutionFailure))
	wantRetry := storedInvocation{ID: "eval-2", Kind: "evaluation", Gate: gateU1X, StartedVersion: 9,
		StartedAt: "2026-11-07T07:02:03.456789012Z", DeadlineAt: "2026-11-07T07:03:03.456789012Z"}
	wantUses := []storedUse{{Allowance: "evaluation_retry", ScopeKey: gateU1X, Ordinal: 1, UseID: "eval-2", UsedVersion: 9}}

	got := run.replay(t, evaluationInvocation("eval-2", taskCheckGate("U1", candidateX), implementation.RetryReasonInvalidOutput))
	if got != wantRetry {
		t.Fatalf("retry replayed with the other reason:\n got %+v\nwant %+v", got, wantRetry)
	}
	if run.version != 9 {
		t.Fatalf("run version %d, want 9", run.version)
	}
	if uses := readAllowanceUses(t, f.db, run.id); !reflect.DeepEqual(uses, wantUses) {
		t.Fatalf("evaluation uses:\n got %+v\nwant %+v", uses, wantUses)
	}
}

// Implementer invocations register the run's active attempt under its own ID and
// consume nothing: the last allowed attempt still succeeds.
func TestAllowanceImplementerInvocation(t *testing.T) {
	f := newBudgetFixture(t)
	run := f.implementingRun(t, "implementer", `{"max_task_attempts":1}`)
	attempt := run.begin(t, "U1")
	run.invoke(t, implementerInvocation(attempt.ID))
	if uses := readAllowanceUses(t, f.db, run.id); len(uses) != 0 {
		t.Fatalf("implementer registration consumed: %+v", uses)
	}
	wantTasks := []Allowance{{Scope: "U1", Used: 1, Limit: 1}, {Scope: "U2", Used: 0, Limit: 1}, {Scope: "U3", Used: 0, Limit: 1}}
	if got := mustAllowances(t, f.control, run.id).TaskAttempts; !reflect.DeepEqual(got, wantTasks) {
		t.Fatalf("task allowances:\n got %+v\nwant %+v", got, wantTasks)
	}
	run.finish(t, "U1", attempt, candidateX, "C1")
	if storedTaskState(t, f.db, run.id, "U1") != "done" || mustLoadControl(t, f.control, run.id).Position != controlPosition("running", "implementing") {
		t.Fatal("last allowed attempt could not succeed after its registration")
	}

	other := f.implementingRun(t, "implementer-other", "")
	otherAttempt := other.begin(t, "U1")
	reported := run.begin(t, "U3")
	before := snapshotBudget(t, f.db, run.id)
	for _, tt := range []struct {
		request InvocationRequest
		want    error
	}{
		{implementerInvocation("missing"), ErrAttemptNotFound},
		{implementerInvocation(otherAttempt.ID), ErrAttemptNotFound},
		{InvocationRequest{ID: reported.ID, Kind: InvocationImplementer, Gate: taskCheckGate("U3", candidateZ)}, ErrInvalidInvocation},
		{InvocationRequest{ID: reported.ID, Kind: InvocationImplementer, RetryReason: implementation.RetryReasonExecutionFailure}, implementation.ErrInvalidRetryReason},
		{InvocationRequest{ID: "plan-x", Kind: InvocationPlanning, Gate: taskCheckGate("U3", candidateZ)}, ErrInvalidInvocation},
		{InvocationRequest{ID: "", Kind: InvocationPlanning}, ErrInvalidInvocation},
		{InvocationRequest{ID: "x", Kind: "tester"}, ErrInvalidInvocation},
		{evaluationInvocation("eval", implementation.EvidenceKey{Purpose: "plan", BaseCommit: controlBase, CandidateHead: candidateX}, ""), ErrInvalidInvocation},
		{evaluationInvocation("eval", taskCheckGate("U3", "main"), ""), ErrInvalidInvocation},
	} {
		_, _, err := f.control.BeginInvocation(admissionContext(t), run.id, run.version, tt.request)
		run.requireBudgetRejected(t, before, err, tt.want)
	}
	run.report(t, reported.ID, candidateZ)
	before = snapshotBudget(t, f.db, run.id)
	_, _, err := f.control.BeginInvocation(admissionContext(t), run.id, run.version, implementerInvocation(reported.ID))
	run.requireBudgetRejected(t, before, err, ErrAttemptNotActive)

	_, successor := other.fail(t, otherAttempt.ID, AttemptCauseProcessExit)
	before = snapshotBudget(t, f.db, other.id)
	_, _, err = f.control.BeginInvocation(admissionContext(t), other.id, other.version, implementerInvocation(otherAttempt.ID))
	other.requireBudgetRejected(t, before, err, ErrAttemptNotActive)
	other.invoke(t, implementerInvocation(successor.ID))
}

// Crash/retry (allowance half): attempt 2 of 3 through the 005 commands, planning
// and evaluation uses; after close and reopen (migrations re-run) the remaining
// allowances and every deadline_at are unchanged, and recovering the same
// invocations writes no use row and leaves the task attempt counter alone.
func TestAllowanceCrashRetry(t *testing.T) {
	f := newBudgetFixture(t)
	run := f.planningRun(t, "crash", taskRequest(taskPlan, ""))
	run.invoke(t, planningInvocation("plan-1"))
	run.acceptPlanning(t, run.record(t, specificationEvidence()).ID, run.record(t, planEvidence(`{}`, digestOf(taskPlanCanonical))).ID)
	first := run.begin(t, "U1")
	run.invoke(t, implementerInvocation(first.ID))
	_, second := run.fail(t, first.ID, AttemptCauseTimeout)
	if second == nil || second.Ordinal != 2 {
		t.Fatalf("attempt 2: %+v", second)
	}
	run.invoke(t, implementerInvocation(second.ID))
	run.report(t, second.ID, candidateX)
	run.invoke(t, evaluationInvocation("eval-1", taskCheckGate("U1", candidateX), ""))
	run.invoke(t, evaluationInvocation("eval-2", taskCheckGate("U1", candidateX), implementation.RetryReasonExecutionFailure))

	wantAllowances := &RunAllowances{RunID: run.id,
		TaskAttempts:      []Allowance{{Scope: "U1", Used: 2, Limit: 3}, {Scope: "U2", Used: 0, Limit: 3}, {Scope: "U3", Used: 0, Limit: 3}},
		PlanningAttempts:  Allowance{Used: 1, Limit: 2},
		EvaluationRetries: []Allowance{{Scope: gateU1X, Used: 1, Limit: 1}},
	}
	if got := mustAllowances(t, f.control, run.id); !reflect.DeepEqual(got, wantAllowances) {
		t.Fatalf("allowances before the crash:\n got %+v\nwant %+v", got, wantAllowances)
	}
	before := snapshotBudget(t, f.db, run.id)
	if err := f.db.Close(); err != nil {
		t.Fatal(err)
	}

	f.now = f.now.Add(5 * time.Minute)
	reopened := admissionDB(t, f.path, true)
	f.db = reopened
	recovered := &taskRun{f: f, repo: f.repo(t, reopened), id: run.id, version: run.version}
	requireBudgetUnchanged(t, reopened, run.id, before)
	if got := mustAllowances(t, recovered.repo, run.id); !reflect.DeepEqual(got, wantAllowances) {
		t.Fatalf("allowances after reopen:\n got %+v\nwant %+v", got, wantAllowances)
	}
	for _, request := range []InvocationRequest{
		implementerInvocation(second.ID),
		evaluationInvocation("eval-1", taskCheckGate("U1", candidateX), ""),
		evaluationInvocation("eval-2", taskCheckGate("U1", candidateX), implementation.RetryReasonExecutionFailure),
	} {
		if got, want := recovered.replay(t, request), storedInvocationByID(t, reopened, run.id, request.ID); got != want {
			t.Fatalf("recovered %s:\n got %+v\nwant %+v", request.ID, got, want)
		}
	}
	requireBudgetUnchanged(t, reopened, run.id, before)
	if got := mustAllowances(t, recovered.repo, run.id); !reflect.DeepEqual(got, wantAllowances) {
		t.Fatalf("allowances after recovery:\n got %+v\nwant %+v", got, wantAllowances)
	}
}

// Two handles each holding the fresh version consume the last planning attempt:
// exactly one commits; the loser reloads and is denied with the stop.
func TestAllowanceConcurrentLastPlanningAttempt(t *testing.T) {
	f := newBudgetFixture(t)
	run := f.planningRun(t, "race", taskRequest(taskPlan, ""))
	run.invoke(t, planningInvocation("plan-1"))
	const contenders = 2
	repos := make([]*RunControlRepository, contenders)
	for i := range repos {
		repos[i] = f.repo(t, admissionDB(t, f.path, false))
	}
	versions := make([]int64, contenders)
	for i, repo := range repos {
		versions[i] = mustLoadControl(t, repo, run.id).Version
	}
	errs := make([]error, contenders)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range repos {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			<-start
			_, _, errs[i] = repos[i].BeginInvocation(ctx, run.id, versions[i], planningInvocation([]string{"plan-a", "plan-b"}[i]))
		}(i)
	}
	close(start)
	wg.Wait()
	winner := -1
	for i, err := range errs {
		switch {
		case err == nil:
			if winner != -1 {
				t.Fatal("both contenders consumed the last planning attempt")
			}
			winner = i
		case !errors.Is(err, ErrVersionConflict):
			t.Fatalf("contender %d: %v", i, err)
		}
	}
	if winner == -1 {
		t.Fatal("no contender committed")
	}
	uses := readAllowanceUses(t, f.db, run.id)
	if len(uses) != 2 || uses[1].Ordinal != 2 || uses[1].UseID != []string{"plan-a", "plan-b"}[winner] {
		t.Fatalf("uses after the race: %+v", uses)
	}
	run.version++
	loser := &taskRun{f: f, repo: repos[1-winner], id: run.id, version: mustLoadControl(t, repos[1-winner], run.id).Version}
	before := snapshotBudget(t, f.db, run.id)
	control, invocation, err := loser.repo.BeginInvocation(admissionContext(t), run.id, loser.version, planningInvocation([]string{"plan-a", "plan-b"}[1-winner]))
	requireAllowanceStop(t, loser, before, control, invocation, err, implementation.AllowancePlanningAttempt, 2,
		"planning_attempt allowance of 2 is exhausted", "planning")
}

// G-atomic: a native COMMIT failure of a use row, an exhaustion stop or an expiry
// leaves no partial state and discards the connection.
func TestAllowanceCommitFailureDiscardsConnection(t *testing.T) {
	for _, tt := range []struct {
		name, trigger string
	}{
		{"planning use", "AFTER INSERT ON implementation_allowance_uses"},
		{"invocation row", "AFTER INSERT ON implementation_invocations"},
		{"exhaustion stop", "AFTER UPDATE ON implementation_run_control"},
		{"expire run", "AFTER UPDATE ON implementation_run_control"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newBudgetFixture(t)
			run := f.planningRun(t, "commit", taskRequest(taskPlan, `{"max_planning_attempts":1}`))
			if tt.name == "exhaustion stop" {
				run.invoke(t, planningInvocation("plan-0"))
			}
			if tt.name == "expire run" {
				f.now = budgetDeadline().Add(time.Second)
			}
			call := func() (*RunControl, error) {
				if tt.name == "expire run" {
					return f.control.ExpireRun(admissionContext(t), run.id, run.version)
				}
				control, _, err := f.control.BeginInvocation(admissionContext(t), run.id, run.version, planningInvocation("plan-1"))
				return control, err
			}
			f.db.SetMaxOpenConns(1)
			independent := admissionDB(t, f.path, false)
			before := snapshotBudget(t, independent, run.id)
			execFixture(t, f.db, `CREATE TABLE budget_commit_parent(id INTEGER PRIMARY KEY);
CREATE TABLE budget_commit_probe(ref INTEGER REFERENCES budget_commit_parent(id) DEFERRABLE INITIALLY DEFERRED);
CREATE TRIGGER budget_commit_failure `+tt.trigger+` BEGIN INSERT INTO budget_commit_probe VALUES (11); END;`)
			if control, err := call(); control != nil || err == nil || !strings.Contains(err.Error(), "commit ") {
				t.Fatalf("native commit failure: present=%v error=%v", control != nil, err)
			}
			requireBudgetUnchanged(t, independent, run.id, before)
			var probes int
			if err := independent.QueryRow(`SELECT count(*) FROM budget_commit_probe`).Scan(&probes); err != nil || probes != 0 {
				t.Fatalf("probe rows survived: %d %v", probes, err)
			}
			if _, err := independent.Exec(`DROP TRIGGER budget_commit_failure`); err != nil {
				t.Fatal("writer lock leaked after failed commit:", err)
			}
			control, err := call()
			if control == nil || control.Version != run.version+1 {
				t.Fatalf("native transaction retained after failed commit: %v", err)
			}
		})
	}
}

// Migration 008 is additive and re-runnable: applied twice it changes neither the
// schema nor any row, and a database migrated before 008 gains the tables.
func TestAllowanceMigrationIdempotent(t *testing.T) {
	f := newBudgetFixture(t)
	run := f.planningRun(t, "migrations", taskRequest(taskPlan, ""))
	run.invoke(t, planningInvocation("plan-1"))
	schema := schemaObjects(t, f.db)
	before := snapshotBudget(t, f.db, run.id)
	for range 2 {
		if err := RunMigrations(admissionContext(t), f.db, "../../migrations"); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(schema, schemaObjects(t, f.db)) {
			t.Fatal("re-running migrations changed the schema")
		}
		requireBudgetUnchanged(t, f.db, run.id, before)
	}

	path := filepath.Join(t.TempDir(), "pre-008.db")
	db := admissionDB(t, path, false)
	for _, file := range migrationFiles(t) {
		if filepath.Base(file) >= "008" {
			continue
		}
		content, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		execFixture(t, db, string(content))
	}
	var tables int
	if err := db.QueryRow(`SELECT count(*) FROM sqlite_master WHERE name IN ('implementation_invocations', 'implementation_allowance_uses')`).Scan(&tables); err != nil || tables != 0 {
		t.Fatalf("fixture is not a pre-008 schema: tables=%d err=%v", tables, err)
	}
	pre := &runControlFixture{path: path, db: db, now: admissionTime()}
	pre.profiles = profileRegistry(t, db, profileConfig("revision-1"))
	publishProfile(t, pre.profiles, admissionPolicy())
	pre.control = pre.repo(t, db)
	old := pre.planningRun(t, "key", taskRequest(taskPlan, ""))
	stored := readStoredControl(t, db, old.id)
	if _, _, err := pre.control.BeginInvocation(admissionContext(t), old.id, old.version, planningInvocation("plan-1")); err == nil {
		t.Fatal("invocation begun without the invocation tables")
	}
	requireUnchanged(t, db, old.id, stored)
	for range 2 {
		if err := RunMigrations(admissionContext(t), db, "../../migrations"); err != nil {
			t.Fatal(err)
		}
		requireUnchanged(t, db, old.id, stored)
	}
	old.invoke(t, planningInvocation("plan-1"))
}

// SQL owns integrity: invocations and allowance uses are append-only and a
// terminal run takes neither.
func TestAllowanceTriggersRejectDirectSQL(t *testing.T) {
	const (
		invocationsAppendOnly = "run invocations are append-only"
		usesAppendOnly        = "run allowance uses are append-only"
		terminalInvocations   = "terminal run takes no invocations"
		terminalUses          = "terminal run takes no allowance uses"
	)
	f := newBudgetFixture(t)
	run := f.planningRun(t, "triggers", taskRequest(taskPlan, ""))
	run.invoke(t, planningInvocation("plan-1"))
	insertInvocation := `INSERT INTO implementation_invocations (run_id, invocation_id, kind, gate, started_version, started_at, deadline_at)
		VALUES (?, ?, 'planning', NULL, 1, 'fixture', 'fixture')`
	insertUse := `INSERT INTO implementation_allowance_uses (run_id, allowance, scope_key, ordinal, use_id, used_version)
		VALUES (?, 'planning_attempt', '', ?, ?, 1)`

	before := snapshotBudget(t, f.db, run.id)
	execAborts(t, f.db, invocationsAppendOnly, `UPDATE implementation_invocations SET deadline_at = 'later' WHERE run_id = ?`, run.id)
	execAborts(t, f.db, invocationsAppendOnly, `UPDATE implementation_invocations SET kind = kind WHERE run_id = ?`, run.id)
	execAborts(t, f.db, invocationsAppendOnly, `DELETE FROM implementation_invocations WHERE run_id = ?`, run.id)
	execAborts(t, f.db, usesAppendOnly, `UPDATE implementation_allowance_uses SET ordinal = 2 WHERE run_id = ?`, run.id)
	execAborts(t, f.db, usesAppendOnly, `DELETE FROM implementation_allowance_uses WHERE run_id = ?`, run.id)
	requireBudgetUnchanged(t, f.db, run.id, before)

	// Control: a running run takes direct inserts (fixture rows).
	live := f.planningRun(t, "triggers-live", taskRequest(taskPlan, ""))
	execFixture(t, f.db, insertInvocation, live.id, "fixture-live")
	execFixture(t, f.db, insertUse, live.id, 1, "fixture-live")

	run.stop(t, RunStopRequest{Event: "block", Code: "out_of_scope", Message: "x"})
	before = snapshotBudget(t, f.db, run.id)
	execAborts(t, f.db, terminalInvocations, insertInvocation, run.id, "fixture-terminal")
	execAborts(t, f.db, terminalUses, insertUse, run.id, 2, "fixture-terminal")
	requireBudgetUnchanged(t, f.db, run.id, before)
}

// Allowances is a read-only view of one run: task attempt ordinals joined with
// the use rows and the stored limits; it commits nothing.
func TestAllowanceAllowancesView(t *testing.T) {
	f := newBudgetFixture(t)
	if _, err := f.control.Allowances(admissionContext(t), "missing-run"); !errors.Is(err, ErrRunNotFound) {
		t.Fatalf("unknown run: %v", err)
	}
	queued := f.admit(t, "view-queued", admissionRequest)
	want := &RunAllowances{RunID: queued, PlanningAttempts: Allowance{Used: 0, Limit: 2}}
	if got := mustAllowances(t, f.control, queued); !reflect.DeepEqual(got, want) {
		t.Fatalf("queued run allowances:\n got %+v\nwant %+v", got, want)
	}

	run := f.planningRun(t, "view", taskRequest(taskPlan, `{"max_task_attempts":2}`))
	run.invoke(t, planningInvocation("plan-1"))
	run.acceptPlanning(t, run.record(t, specificationEvidence()).ID, run.record(t, planEvidence(`{}`, digestOf(taskPlanCanonical))).ID)
	run.begin(t, "U3")
	run.invoke(t, evaluationInvocation("eval-1", taskCheckGate("U3", candidateZ), ""))
	// Another run's rows do not count for this one.
	other := f.planningRun(t, "view-other", taskRequest(taskPlan, ""))
	other.invoke(t, planningInvocation("plan-1"))
	other.invoke(t, planningInvocation("plan-2"))
	other.acceptPlanning(t, other.record(t, specificationEvidence()).ID, other.record(t, planEvidence(`{}`, digestOf(taskPlanCanonical))).ID)
	otherAttempt := other.begin(t, "U1")
	other.fail(t, otherAttempt.ID, AttemptCauseTimeout)
	other.invoke(t, evaluationInvocation("eval-1", taskCheckGate("U1", candidateX), ""))
	other.invoke(t, evaluationInvocation("eval-2", taskCheckGate("U1", candidateX), implementation.RetryReasonInvalidOutput))

	before := snapshotBudget(t, f.db, run.id)
	want = &RunAllowances{RunID: run.id,
		TaskAttempts:      []Allowance{{Scope: "U1", Used: 0, Limit: 2}, {Scope: "U2", Used: 0, Limit: 2}, {Scope: "U3", Used: 1, Limit: 2}},
		PlanningAttempts:  Allowance{Used: 1, Limit: 2},
		EvaluationRetries: []Allowance{{Scope: gateU3Z, Used: 0, Limit: 1}},
	}
	for range 2 {
		if got := mustAllowances(t, f.control, run.id); !reflect.DeepEqual(got, want) {
			t.Fatalf("allowances:\n got %+v\nwant %+v", got, want)
		}
	}
	requireBudgetUnchanged(t, f.db, run.id, before)
}
