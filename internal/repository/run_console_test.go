package repository

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"granja/internal/implementation"
)

// consolePlan is a supplied two-unit plan for taskBrief in RFC 8785 form, so its
// digest is the sha256 of the text: T1 covers S1 and check C1; T2 depends on T1
// and covers S2 and check C2.
const consolePlan = `{"final_acceptance":{"acceptance_ids":["AC1"],"check_ids":["C1","C2"]},"units":[` +
	`{"acceptance_ids":["AC1"],"check_ids":["C1"],"depends_on":[],"id":"T1","likely_files":[],"scope_ids":["S1"],"title":"Add the route"},` +
	`{"acceptance_ids":[],"check_ids":["C2"],"depends_on":["T1"],"id":"T2","likely_files":[],"scope_ids":["S2"],"title":"Report the version"}]}`

// consoleAcceptedAt is admissionTime in UTC as admission stores it.
const consoleAcceptedAt = "2026-11-07T07:02:03.456789012Z"

func consoleRequest() string {
	return strings.Replace(taskRequest(consolePlan, ""), `"project_id":"project"`, `"project_id":"project","base_branch":"main"`, 1)
}

func pointer[T any](value T) *T { return &value }

func knownCharge(cents int64) ProviderFunc {
	return func(context.Context) (ProviderUsage, error) { return ProviderUsage{Known: true, Cents: cents}, nil }
}

func requestDigest(t *testing.T, body string) string {
	t.Helper()
	digest, err := implementation.RequestDigest([]byte(body))
	if err != nil {
		t.Fatal(err)
	}
	return digest
}

func mustRunConsole(t *testing.T, f *runControlFixture) *RunConsole {
	t.Helper()
	console, err := NewRunConsole(f.db)
	if err != nil {
		t.Fatal(err)
	}
	return console
}

// readConsoleDetail reads a run twice and requires: equal results, no row of any
// table changed, the stored version unchanged, allowances equal to
// RunControlRepository.Allowances and the timeline equal to the transition
// records read with plain SQL.
func readConsoleDetail(t *testing.T, f *runControlFixture, runID string) *ConsoleRunDetail {
	t.Helper()
	console := mustRunConsole(t, f)
	before, stored := dumpDatabase(t, f.db), readStoredControl(t, f.db, runID)
	first, err := console.RunDetail(admissionContext(t), runID)
	if err != nil || first == nil {
		t.Fatalf("run detail of %s: present=%v error=%v", runID, first != nil, err)
	}
	second, err := console.RunDetail(admissionContext(t), runID)
	if err != nil || !reflect.DeepEqual(first, second) {
		t.Fatalf("repeated read differs (error %v):\n%s\n%s", err, consoleJSON(first), consoleJSON(second))
	}
	if diff := dumpDifference(before, dumpDatabase(t, f.db)); diff != "" {
		t.Fatalf("console read changed rows:\n%s", diff)
	}
	if after := readStoredControl(t, f.db, runID); after != stored || first.Version != stored.Version {
		t.Fatalf("version: read %d, stored %d before and %d after", first.Version, stored.Version, after.Version)
	}
	if want := mustAllowances(t, f.control, runID); !reflect.DeepEqual(first.Allowances, *want) {
		t.Fatalf("allowances differ from Allowances:\n got %+v\nwant %+v", first.Allowances, *want)
	}
	if want := storedTimeline(t, f, runID); !reflect.DeepEqual(first.Timeline, want) {
		t.Fatalf("timeline differs from the stored transitions:\n%s\n%s", consoleJSON(first.Timeline), consoleJSON(want))
	}
	return first
}

// storedTimeline is the run's transition records read with plain SQL.
func storedTimeline(t *testing.T, f *runControlFixture, runID string) []ConsoleTransition {
	t.Helper()
	var timeline []ConsoleTransition
	for _, stored := range readTransitions(t, f.db, runID) {
		transition := ConsoleTransition{Version: stored.Version, Command: stored.Command, Event: stored.Event,
			From: controlPosition(stored.FromState, stored.FromPhase), To: controlPosition(stored.ToState, stored.ToPhase),
			At: stored.At}
		if stored.TaskID.Valid {
			transition.TaskID = pointer(stored.TaskID.String)
		}
		if stored.AttemptID.Valid {
			transition.AttemptID = pointer(stored.AttemptID.String)
		}
		if err := json.Unmarshal([]byte(stored.EvidenceIDs), &transition.EvidenceIDs); err != nil {
			t.Fatal(err)
		}
		timeline = append(timeline, transition)
	}
	return timeline
}

func consoleJSON(value any) string {
	encoded, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err.Error()
	}
	return string(encoded)
}

// requireConsoleDetail compares the whole detail but the sections slice 022b
// added (Requirements, Evidence, Invocations, StopCause), which it takes from got:
// run_console_requirements_test.go pins them.
func requireConsoleDetail(t *testing.T, got *ConsoleRunDetail, want ConsoleRunDetail) {
	t.Helper()
	want.Requirements, want.Evidence, want.Invocations, want.StopCause = got.Requirements, got.Evidence, got.Invocations, got.StopCause
	if !reflect.DeepEqual(*got, want) {
		t.Fatalf("run detail:\n got %s\nwant %s", consoleJSON(got), consoleJSON(want))
	}
}

// consoleDetail is the expected detail of a run admitted with body at
// admissionTime under the fixture profile, before the facts each case sets.
func consoleDetail(t *testing.T, f *runControlFixture, runID, body string) ConsoleRunDetail {
	t.Helper()
	limits := admissionPolicy().Defaults
	return ConsoleRunDetail{
		RunID: runID, RequestDigest: requestDigest(t, body), AcceptedAt: consoleAcceptedAt, UpdatedAt: consoleAcceptedAt,
		DeadlineAt: budgetRunDeadline, Target: ConsoleTarget{ProjectID: "project"},
		Factory: ConsoleFactory{ProfileID: "fixture", Revision: "revision-1"}, Limits: limits,
		Allowances: RunAllowances{RunID: runID, PlanningAttempts: Allowance{Limit: limits.MaxPlanningAttempts}},
		Timeline:   storedTimeline(t, f, runID),
	}
}

func taskAllowances(used map[string]int64, order ...string) []Allowance {
	var allowances []Allowance
	for _, task := range order {
		allowances = append(allowances, Allowance{Scope: task, Used: used[task], Limit: 3})
	}
	return allowances
}

// Scenarios 1, 2 and 4 of the console plan as data, plus the queued, budget
// exhausted and delivered runs, all built through the real commands.
func TestConsoleRunDetail(t *testing.T) {
	t.Run("queued", func(t *testing.T) {
		f := newRunControlFixture(t)
		body := taskRequest(consolePlan, "")
		runID := f.admit(t, "queued", body)
		want := consoleDetail(t, f, runID, body)
		want.Version, want.State, want.Phase = 1, "queued", "queued"
		want.Summary = "Queued: not started"
		want.Usage = ConsoleUsage{ModelCostUSDCents: cents(0), Accounting: "known"}
		want.Money = ConsoleMoney{RemainingUSDCents: cents(100),
			Summary: "Money: 0 cents spent; 0 cents reserved; limit 100 cents; 100 cents remaining"}
		requireConsoleDetail(t, readConsoleDetail(t, f, runID), want)
	})

	// Scenario 1: T2 on attempt 2 of 3, a known charge and an outstanding
	// reservation, elapsed from the stored accepted_at to updated_at.
	t.Run("running, T2 attempt 2 of 3", func(t *testing.T) {
		f := newRunControlFixture(t)
		run := f.planningRun(t, "running", consoleRequest())
		run.acceptPlanning(t, run.record(t, specificationEvidence()).ID, run.record(t, planEvidence(`{}`, digestOf(consolePlan))).ID)
		t1 := run.begin(t, "T1")
		run.finish(t, "T1", t1, candidateX, "C1")
		first := run.begin(t, "T2")
		run.invoke(t, implementerInvocation(first.ID))
		run.callFunc(t, "c-1", PaidCall{InvocationID: first.ID, CallID: "c-1", MaxCents: 30}, knownCharge(25))
		_, second := run.fail(t, first.ID, AttemptCauseProcessExit)
		f.now = admissionTime().Add(95 * time.Second)
		run.invoke(t, implementerInvocation(second.ID))
		run.reserve(t, PaidCall{InvocationID: second.ID, CallID: "c-2", MaxCents: 10})

		want := consoleDetail(t, f, run.id, consoleRequest())
		want.Version, want.UpdatedAt, want.State, want.Phase = 19, "2026-11-07T07:03:38.456789012Z", "running", "implementing"
		want.Summary = "Implementing: T2 attempt 2 of 3"
		want.Target = ConsoleTarget{ProjectID: "project", BaseBranch: pointer("main"), BaseCommit: pointer(controlBase)}
		want.Usage = ConsoleUsage{ElapsedSeconds: 95, ModelCostUSDCents: cents(25), ReservedModelCostUSDCents: 10, Accounting: "known"}
		want.Money = ConsoleMoney{RemainingUSDCents: cents(65),
			Summary: "Money: 25 cents spent; 10 cents reserved; limit 100 cents; 65 cents remaining"}
		want.Allowances.TaskAttempts = taskAllowances(map[string]int64{"T1": 1, "T2": 2}, "T1", "T2")
		want.Tasks = []ConsoleTask{
			{ID: "T1", Title: "Add the route", DependsOn: []string{}, State: "done", Attempt: 1, MaxAttempts: 3, Attempts: []ConsoleAttempt{
				{ID: t1.ID, Role: "implementer", Ordinal: 1, State: "accepted", CandidateCommit: pointer(candidateX), StartedVersion: 7, EndedVersion: pointer[int64](12)}}},
			{ID: "T2", Title: "Report the version", DependsOn: []string{"T1"}, State: "implementing", Attempt: 2, MaxAttempts: 3, Attempts: []ConsoleAttempt{
				{ID: first.ID, Role: "implementer", Ordinal: 1, State: "failed", EndCause: pointer("process_exit"), StartedVersion: 13, EndedVersion: pointer[int64](17)},
				{ID: second.ID, Role: "implementer", Ordinal: 2, State: "active", StartedVersion: 17}}},
		}
		got := readConsoleDetail(t, f, run.id)
		requireConsoleDetail(t, got, want)
		failure := got.Timeline[15]
		if failure.Version != 17 || failure.Command != "FailAttempt" || failure.Event != "attempt_failed" ||
			*failure.TaskID != "T2" || *failure.AttemptID != first.ID || failure.To != controlPosition("running", "implementing") {
			t.Fatalf("timeline entry 15: %s", consoleJSON(failure))
		}
	})

	// The third failed attempt of U1 stops the run at its attempt allowance.
	t.Run("budget exhausted", func(t *testing.T) {
		f := newRunControlFixture(t)
		run := f.implementingRun(t, "exhausted", "")
		a1 := run.begin(t, "U1")
		_, a2 := run.fail(t, a1.ID, AttemptCauseTimeout)
		_, a3 := run.fail(t, a2.ID, AttemptCauseProcessExit)
		run.fail(t, a3.ID, AttemptCauseInvalidOutput)

		want := consoleDetail(t, f, run.id, taskRequest(taskPlan, ""))
		want.Version, want.State, want.Phase = 10, "budget_exhausted", "done"
		want.Stop = &ConsoleStop{Code: "budget_limit", Message: "task attempt allowance exhausted", Phase: "implementing",
			TaskID: pointer("U1"), AttemptID: pointer(a3.ID)}
		want.Summary = "Budget exhausted in implementing: stop code budget_limit on task U1, attempt 3 of 3"
		want.Target.BaseCommit = pointer(controlBase)
		want.Usage = ConsoleUsage{ModelCostUSDCents: cents(0), Accounting: "known"}
		want.Money = ConsoleMoney{RemainingUSDCents: cents(100),
			Summary: "Money: 0 cents spent; 0 cents reserved; limit 100 cents; 100 cents remaining"}
		want.Allowances.TaskAttempts = taskAllowances(map[string]int64{"U1": 3}, "U1", "U2", "U3")
		want.Tasks = []ConsoleTask{
			{ID: "U1", Title: "Add the route", DependsOn: []string{}, State: "blocked", Attempt: 3, MaxAttempts: 3, Attempts: []ConsoleAttempt{
				{ID: a1.ID, Role: "implementer", Ordinal: 1, State: "failed", EndCause: pointer("timeout"), StartedVersion: 7, EndedVersion: pointer[int64](8)},
				{ID: a2.ID, Role: "implementer", Ordinal: 2, State: "failed", EndCause: pointer("process_exit"), StartedVersion: 8, EndedVersion: pointer[int64](9)},
				{ID: a3.ID, Role: "implementer", Ordinal: 3, State: "failed", EndCause: pointer("invalid_output"), StartedVersion: 9, EndedVersion: pointer[int64](10)}}},
			{ID: "U2", Title: "Report the version", DependsOn: []string{"U1"}, State: "pending", MaxAttempts: 3},
			{ID: "U3", Title: "Tidy the handler", DependsOn: []string{}, State: "pending", MaxAttempts: 3},
		}
		requireConsoleDetail(t, readConsoleDetail(t, f, run.id), want)
	})

	// Scenario 4: a terminal run with an outstanding reservation. Observed is
	// unknown (nil, never 0), the reservation and limit are numbers, and remaining
	// is not computed, with the reason.
	t.Run("terminal with an outstanding reservation", func(t *testing.T) {
		f := newRunControlFixture(t)
		run, attempt := f.spendRun(t, "outstanding", "")
		run.reserve(t, PaidCall{InvocationID: attempt.ID, CallID: "c-1", MaxCents: 40})
		run.stop(t, RunStopRequest{Event: "fail", Code: "internal_error", Message: "fixture: worker host lost"})

		want := consoleDetail(t, f, run.id, taskRequest(taskPlan, ""))
		want.Version, want.State, want.Phase = 10, "failed", "done"
		want.Stop = &ConsoleStop{Code: "internal_error", Message: "fixture: worker host lost", Phase: "implementing"}
		want.Summary = "Failed in implementing: stop code internal_error"
		want.Target.BaseCommit = pointer(controlBase)
		want.Usage = ConsoleUsage{ReservedModelCostUSDCents: 40, Accounting: "unknown"}
		want.Money = ConsoleMoney{RemainingNotComputed: "usage accounting is unknown",
			Summary: "Money: spend unknown; 40 cents reserved; limit 100 cents; remaining not computed: usage accounting is unknown"}
		want.Allowances.TaskAttempts = taskAllowances(map[string]int64{"U1": 1}, "U1", "U2", "U3")
		want.Tasks = []ConsoleTask{
			{ID: "U1", Title: "Add the route", DependsOn: []string{}, State: "implementing", Attempt: 1, MaxAttempts: 3, Attempts: []ConsoleAttempt{
				{ID: attempt.ID, Role: "implementer", Ordinal: 1, State: "revoked", StartedVersion: 7, EndedVersion: pointer[int64](10)}}},
			{ID: "U2", Title: "Report the version", DependsOn: []string{"U1"}, State: "pending", MaxAttempts: 3},
			{ID: "U3", Title: "Tidy the handler", DependsOn: []string{}, State: "pending", MaxAttempts: 3},
		}
		requireConsoleDetail(t, readConsoleDetail(t, f, run.id), want)
	})

	// Scenario 4: one settled_unknown call (the same commit blocked the run).
	t.Run("settled unknown", func(t *testing.T) {
		f := newRunControlFixture(t)
		run, attempt := f.spendRun(t, "settled-unknown", "")
		run.reserve(t, PaidCall{InvocationID: attempt.ID, CallID: "c-1", MaxCents: 20})
		run.settleUnknown(t, attempt.ID, "c-1")

		got := readConsoleDetail(t, f, run.id)
		wantStop := &ConsoleStop{Code: "unsafe_recovery", Message: "usage of invocation " + attempt.ID + " call c-1 is unknown",
			Phase: "implementing"}
		wantUsage := ConsoleUsage{Accounting: "unknown"}
		wantMoney := ConsoleMoney{RemainingNotComputed: "usage accounting is unknown",
			Summary: "Money: spend unknown; 0 cents reserved; limit 100 cents; remaining not computed: usage accounting is unknown"}
		if got.State != "blocked" || !reflect.DeepEqual(got.Stop, wantStop) || got.Usage != wantUsage ||
			!reflect.DeepEqual(got.Money, wantMoney) || got.Summary != "Blocked in implementing: stop code unsafe_recovery" {
			t.Fatalf("settled unknown: %s", consoleJSON(got))
		}
	})

	// Scenario 4: a known settlement above its reservation. Accounting stays
	// known and the observed amount is shown; remaining is not a number.
	t.Run("bound violated", func(t *testing.T) {
		f := newRunControlFixture(t)
		run, attempt := f.spendRun(t, "violated", "")
		run.reserve(t, PaidCall{InvocationID: attempt.ID, CallID: "c-1", MaxCents: 10})
		run.settleKnown(t, attempt.ID, "c-1", 30)

		want := consoleDetail(t, f, run.id, taskRequest(taskPlan, ""))
		want.Version, want.State, want.Phase = 10, "blocked", "done"
		want.Stop = &ConsoleStop{Code: "unsafe_recovery", Phase: "implementing",
			Message: "invocation " + attempt.ID + " call c-1 observed 30 cents above its 10-cent reservation"}
		want.Summary = "Blocked in implementing: stop code unsafe_recovery"
		want.Target.BaseCommit = pointer(controlBase)
		want.Usage = ConsoleUsage{ModelCostUSDCents: cents(30), Accounting: "known"}
		want.Money = ConsoleMoney{BoundViolated: true, RemainingNotComputed: "bound violated: a settlement exceeded its reservation",
			Summary: "Money: 30 cents spent; 0 cents reserved; limit 100 cents; remaining not computed: bound violated: a settlement exceeded its reservation"}
		want.Allowances.TaskAttempts = taskAllowances(map[string]int64{"U1": 1}, "U1", "U2", "U3")
		want.Tasks = []ConsoleTask{
			{ID: "U1", Title: "Add the route", DependsOn: []string{}, State: "implementing", Attempt: 1, MaxAttempts: 3, Attempts: []ConsoleAttempt{
				{ID: attempt.ID, Role: "implementer", Ordinal: 1, State: "revoked", StartedVersion: 7, EndedVersion: pointer[int64](10)}}},
			{ID: "U2", Title: "Report the version", DependsOn: []string{"U1"}, State: "pending", MaxAttempts: 3},
			{ID: "U3", Title: "Tidy the handler", DependsOn: []string{}, State: "pending", MaxAttempts: 3},
		}
		requireConsoleDetail(t, readConsoleDetail(t, f, run.id), want)
	})

	// Scenario 2: every task done, no reviewed PR recorded. The run is still
	// running in its phase and nothing reads as complete.
	t.Run("all tasks done, no pull request", func(t *testing.T) {
		f := newRunControlFixture(t)
		run := f.finalRun(t, "no-pull-request")
		run.advance(t, "reviewing")

		want := consoleDetail(t, f, run.id, taskRequest(finalPlan, ""))
		want.Version, want.State, want.Phase = 17, "running", "reviewing"
		want.Summary = "Reviewing: 1 of 1 tasks done; no reviewed PR recorded"
		want.Target.BaseCommit, want.Target.CandidateHead = pointer(controlBase), pointer(finalHead)
		want.Usage = ConsoleUsage{ModelCostUSDCents: cents(0), Accounting: "known"}
		want.Money = ConsoleMoney{RemainingUSDCents: cents(100),
			Summary: "Money: 0 cents spent; 0 cents reserved; limit 100 cents; 100 cents remaining"}
		want.Allowances.TaskAttempts = taskAllowances(map[string]int64{"P1": 1}, "P1")
		want.Tasks = []ConsoleTask{
			{ID: "P1", Title: "Do everything", DependsOn: []string{}, State: "done", Attempt: 1, MaxAttempts: 3, Attempts: []ConsoleAttempt{
				{ID: run.attempt.ID, Role: "implementer", Ordinal: 1, State: "accepted", CandidateCommit: pointer(candidateX), StartedVersion: 7, EndedVersion: pointer[int64](12)}}},
		}
		requireConsoleDetail(t, readConsoleDetail(t, f, run.id), want)
	})

	// A recorded pull request and required CI result for the run's base and head.
	t.Run("pull request and required CI recorded", func(t *testing.T) {
		f := newRunControlFixture(t)
		run := f.finalRun(t, "delivered")
		run.advance(t, "publishing_pr")
		pullRequest := run.record(t, pullRequestEvidence(finalHead, "pass"))
		run.recordPullRequest(t, pullRequest.ID)
		ci := run.record(t, ciEvidence(finalHead, "pass", "passed"))

		want := consoleDetail(t, f, run.id, taskRequest(finalPlan, ""))
		want.Version, want.State, want.Phase = 22, "running", "waiting_for_ci"
		want.Summary = "Waiting for CI: 1 of 1 tasks done; pull request https://example.invalid/pr/1 handed off at " +
			"2026-11-07T07:02:03Z; required CI passed (CI evidence pass)"
		want.Target.BaseCommit, want.Target.CandidateHead = pointer(controlBase), pointer(finalHead)
		want.Usage = ConsoleUsage{ModelCostUSDCents: cents(0), Accounting: "known"}
		want.Money = ConsoleMoney{RemainingUSDCents: cents(100),
			Summary: "Money: 0 cents spent; 0 cents reserved; limit 100 cents; 100 cents remaining"}
		want.Allowances.TaskAttempts = taskAllowances(map[string]int64{"P1": 1}, "P1")
		want.Tasks = []ConsoleTask{
			{ID: "P1", Title: "Do everything", DependsOn: []string{}, State: "done", Attempt: 1, MaxAttempts: 3, Attempts: []ConsoleAttempt{
				{ID: run.attempt.ID, Role: "implementer", Ordinal: 1, State: "accepted", CandidateCommit: pointer(candidateX), StartedVersion: 7, EndedVersion: pointer[int64](12)}}},
		}
		want.Delivery = &ConsoleDelivery{EvidenceID: pullRequest.ID, PRURL: pointer("https://example.invalid/pr/1"), BaseCommit: controlBase,
			HeadCommit: finalHead, HandedOffAt: pointer("2026-11-07T07:02:03Z"),
			CI: &ConsoleCIResult{EvidenceID: ci.ID, Result: "pass", RequiredCI: "passed"}}
		requireConsoleDetail(t, readConsoleDetail(t, f, run.id), want)
	})

	// Delivery is the recorded pull_request evidence from publishing_pr on, before
	// C14 accepts it; the phase in front keeps it from reading as complete.
	t.Run("pull request recorded before C14", func(t *testing.T) {
		f := newRunControlFixture(t)
		run := f.finalRun(t, "before-c14")
		run.advance(t, "publishing_pr")
		pullRequest := run.record(t, pullRequestEvidence(finalHead, "pass"))

		want := publishingDetail(t, f, run, 20)
		want.Summary = "Publishing PR: 1 of 1 tasks done; pull request https://example.invalid/pr/1 handed off at " +
			"2026-11-07T07:02:03Z; no CI result recorded"
		want.Delivery = &ConsoleDelivery{EvidenceID: pullRequest.ID, PRURL: pointer("https://example.invalid/pr/1"),
			BaseCommit: controlBase, HeadCommit: finalHead, HandedOffAt: pointer("2026-11-07T07:02:03Z")}
		got := readConsoleDetail(t, f, run.id)
		requireConsoleDetail(t, got, want)
		requireNotComplete(t, got.Summary)
	})

	// C14 refuses a pull request without pr_url or handed_off_at, but the row can
	// be recorded before it: the missing values read "(not recorded)".
	t.Run("pull request without URL or handoff time", func(t *testing.T) {
		f := newRunControlFixture(t)
		run := f.finalRun(t, "bare-pull-request")
		run.advance(t, "publishing_pr")
		pullRequest := run.record(t, headEvidence("pull_request", finalHead, "pass"))

		want := publishingDetail(t, f, run, 20)
		want.Summary = "Publishing PR: 1 of 1 tasks done; pull request (not recorded) handed off at (not recorded); no CI result recorded"
		want.Delivery = &ConsoleDelivery{EvidenceID: pullRequest.ID, BaseCommit: controlBase, HeadCommit: finalHead}
		got := readConsoleDetail(t, f, run.id)
		requireConsoleDetail(t, got, want)
		requireNotComplete(t, got.Summary)
	})

	// A passing pull_request row for another head is not this run's delivery.
	t.Run("pull request for another head ignored", func(t *testing.T) {
		f := newRunControlFixture(t)
		run := f.finalRun(t, "other-head")
		run.advance(t, "publishing_pr")
		run.record(t, pullRequestEvidence(candidateZ, "pass"))

		want := publishingDetail(t, f, run, 20)
		want.Summary = "Publishing PR: 1 of 1 tasks done; no reviewed PR recorded"
		requireConsoleDetail(t, readConsoleDetail(t, f, run.id), want)
	})

	// Non-default allowance values: one planning use and one evaluation retry, so
	// readConsoleDetail's comparison with Allowances covers all three reads.
	t.Run("planning use and an evaluation retry", func(t *testing.T) {
		f := newBudgetFixture(t)
		run := f.planningRun(t, "allowances", taskRequest(taskPlan, ""))
		run.invoke(t, planningInvocation("plan-1"))
		run.acceptPlanning(t, run.record(t, specificationEvidence()).ID, run.record(t, planEvidence(`{}`, digestOf(taskPlanCanonical))).ID)
		attempt := run.begin(t, "U3")
		run.invoke(t, evaluationInvocation("eval-1", taskCheckGate("U3", candidateZ), ""))
		run.invoke(t, evaluationInvocation("eval-2", taskCheckGate("U3", candidateZ), implementation.RetryReasonInvalidOutput))

		want := consoleDetail(t, f, run.id, taskRequest(taskPlan, ""))
		want.Limits.MaxEvaluationRetries = 1
		want.Version, want.State, want.Phase = 10, "running", "implementing"
		want.Summary = "Implementing: U3 attempt 1 of 3"
		want.Target.BaseCommit = pointer(controlBase)
		want.Usage = ConsoleUsage{ModelCostUSDCents: cents(0), Accounting: "known"}
		want.Money = ConsoleMoney{RemainingUSDCents: cents(100),
			Summary: "Money: 0 cents spent; 0 cents reserved; limit 100 cents; 100 cents remaining"}
		want.Allowances = RunAllowances{RunID: run.id,
			TaskAttempts:      taskAllowances(map[string]int64{"U3": 1}, "U1", "U2", "U3"),
			PlanningAttempts:  Allowance{Used: 1, Limit: 2},
			EvaluationRetries: []Allowance{{Scope: gateU3Z, Used: 1, Limit: 1}},
		}
		want.Tasks = []ConsoleTask{
			{ID: "U1", Title: "Add the route", DependsOn: []string{}, State: "pending", MaxAttempts: 3},
			{ID: "U2", Title: "Report the version", DependsOn: []string{"U1"}, State: "pending", MaxAttempts: 3},
			{ID: "U3", Title: "Tidy the handler", DependsOn: []string{}, State: "implementing", Attempt: 1, MaxAttempts: 3, Attempts: []ConsoleAttempt{
				{ID: attempt.ID, Role: "implementer", Ordinal: 1, State: "active", StartedVersion: 8}}},
		}
		requireConsoleDetail(t, readConsoleDetail(t, f, run.id), want)
	})

	t.Run("succeeded", func(t *testing.T) {
		f := newRunControlFixture(t)
		run := f.readyRun(t, "succeeded")
		run.succeed(t)
		got := readConsoleDetail(t, f, run.id)
		if got.State != "succeeded" || got.Phase != "done" || got.Stop != nil || got.Delivery == nil || got.Delivery.CI == nil ||
			got.Summary != "Succeeded: pull request https://example.invalid/pr/1 handed off at 2026-11-07T07:02:03Z; required CI passed (CI evidence pass)" {
			t.Fatalf("succeeded: %s", consoleJSON(got))
		}
	})
}

// publishingDetail is the expected detail of a finalRun in publishing_pr at
// version, before the Summary and Delivery each case sets.
func publishingDetail(t *testing.T, f *runControlFixture, run *finalRun, version int64) ConsoleRunDetail {
	t.Helper()
	want := consoleDetail(t, f, run.id, taskRequest(finalPlan, ""))
	want.Version, want.State, want.Phase = version, "running", "publishing_pr"
	want.Target.BaseCommit, want.Target.CandidateHead = pointer(controlBase), pointer(finalHead)
	want.Usage = ConsoleUsage{ModelCostUSDCents: cents(0), Accounting: "known"}
	want.Money = ConsoleMoney{RemainingUSDCents: cents(100),
		Summary: "Money: 0 cents spent; 0 cents reserved; limit 100 cents; 100 cents remaining"}
	want.Allowances.TaskAttempts = taskAllowances(map[string]int64{"P1": 1}, "P1")
	want.Tasks = []ConsoleTask{
		{ID: "P1", Title: "Do everything", DependsOn: []string{}, State: "done", Attempt: 1, MaxAttempts: 3, Attempts: []ConsoleAttempt{
			{ID: run.attempt.ID, Role: "implementer", Ordinal: 1, State: "accepted", CandidateCommit: pointer(candidateX), StartedVersion: 7, EndedVersion: pointer[int64](12)}}},
	}
	return want
}

func requireNotComplete(t *testing.T, summary string) {
	t.Helper()
	if strings.Contains(summary, "Succeeded") || strings.Contains(summary, "complete") {
		t.Fatalf("summary of a running run reads as complete: %q", summary)
	}
}

// A nonexistent run, in an empty and in a populated database, is the single
// not-found error value, and the read writes nothing.
func TestConsoleRunDetailNotFound(t *testing.T) {
	if console, err := NewRunConsole(nil); console != nil || err == nil {
		t.Fatal("nil database accepted")
	}
	f := newRunControlFixture(t)
	console := mustRunConsole(t, f)
	requireNotFound := func(t *testing.T) {
		t.Helper()
		before := dumpDatabase(t, f.db)
		detail, err := console.RunDetail(admissionContext(t), "no-such-run")
		if detail != nil || err != ErrRunNotFound {
			t.Fatalf("nonexistent run: present=%v error=%v; want exactly ErrRunNotFound", detail != nil, err)
		}
		if diff := dumpDifference(before, dumpDatabase(t, f.db)); diff != "" {
			t.Fatalf("not-found read changed rows:\n%s", diff)
		}
	}
	t.Run("empty database", requireNotFound)
	f.implementingRun(t, "present", "")
	t.Run("populated database", requireNotFound)
}

// Fields Granja never records are omitted, not null: a task's wait_reason and
// final repair-round use (until TASK-013).
func TestConsoleRunDetailOmitsUnrecordedFields(t *testing.T) {
	for _, typ := range []reflect.Type{reflect.TypeOf(ConsoleRunDetail{}), reflect.TypeOf(ConsoleTask{}),
		reflect.TypeOf(RunAllowances{}), reflect.TypeOf(ConsoleMoney{}), reflect.TypeOf(ConsoleUsage{})} {
		for i := 0; i < typ.NumField(); i++ {
			name := typ.Field(i).Name
			if strings.Contains(name, "Wait") || strings.Contains(name, "Repair") {
				t.Errorf("%s.%s: a field Granja never records", typ.Name(), name)
			}
		}
	}
}

func summaryTask(id string, state implementation.TaskState, attempt int64, attemptIDs ...string) ConsoleTask {
	task := ConsoleTask{ID: id, State: state, Attempt: attempt, MaxAttempts: 3}
	for i, attemptID := range attemptIDs {
		task.Attempts = append(task.Attempts, ConsoleAttempt{ID: attemptID, Ordinal: int64(i + 1)})
	}
	return task
}

// Every summary template, filled only from the detail's fields.
func TestConsoleSummary(t *testing.T) {
	if len(knownStopCodes) != len(controlStopCodes) {
		t.Fatalf("known stop codes %v differ from the stop code table %v", knownStopCodes, controlStopCodes)
	}
	for code := range controlStopCodes {
		if !knownStopCodes[implementation.StopCode(code)] {
			t.Fatalf("stop code %s is not a known stop code of the summaries", code)
		}
	}
	done := []ConsoleTask{summaryTask("T1", "done", 1), summaryTask("T2", "done", 2)}
	delivery := &ConsoleDelivery{PRURL: pointer("https://example.invalid/pr/7"), HandedOffAt: pointer("2026-11-07T07:02:03Z")}
	checked := &ConsoleDelivery{PRURL: pointer("https://example.invalid/pr/7"), HandedOffAt: pointer("2026-11-07T07:02:03Z"),
		CI: &ConsoleCIResult{Result: "pass", RequiredCI: "not_required_by_policy"}}
	stopOn := func(code, phase, task, attempt string) *ConsoleStop {
		stop := &ConsoleStop{Code: implementation.StopCode(code), Phase: implementation.RunPhase(phase), Message: "recorded message"}
		if task != "" {
			stop.TaskID = pointer(task)
		}
		if attempt != "" {
			stop.AttemptID = pointer(attempt)
		}
		return stop
	}
	for _, tc := range []struct {
		name     string
		state    implementation.RunState
		phase    implementation.RunPhase
		stop     *ConsoleStop
		tasks    []ConsoleTask
		delivery *ConsoleDelivery
		want     string
	}{
		{"queued", "queued", "queued", nil, nil, nil, "Queued: not started"},
		{"preparing", "running", "preparing", nil, nil, nil, "Preparing"},
		{"planning", "running", "planning", nil, nil, nil, "Planning"},
		{"implementing one task", "running", "implementing", nil,
			[]ConsoleTask{summaryTask("T1", "done", 1), summaryTask("T2", "implementing", 2), summaryTask("T3", "pending", 0)}, nil,
			"Implementing: T2 attempt 2 of 3"},
		{"implementing several tasks", "running", "implementing", nil,
			[]ConsoleTask{summaryTask("T1", "testing", 1), summaryTask("T2", "implementing", 2), summaryTask("T3", "integrating", 3)}, nil,
			"Implementing: T1 testing, attempt 1 of 3; T2 attempt 2 of 3; T3 integrating, attempt 3 of 3"},
		{"implementing, no task in progress", "running", "implementing", nil,
			[]ConsoleTask{summaryTask("T1", "done", 1), summaryTask("T2", "pending", 0)}, nil,
			"Implementing: no task in progress; 1 of 2 tasks done"},
		{"implementing, every task done", "running", "implementing", nil, done, nil,
			"Implementing: no task in progress; 2 of 2 tasks done"},
		{"integrating, every task done", "running", "integrating", nil, done, nil,
			"Integrating: 2 of 2 tasks done; no reviewed PR recorded"},
		{"testing, every task done", "running", "testing", nil, done, nil,
			"Testing: 2 of 2 tasks done; binding items not known; no reviewed PR recorded"},
		{"reviewing, every task done", "running", "reviewing", nil, done, nil, "Reviewing: 2 of 2 tasks done; no reviewed PR recorded"},
		{"publishing, every task done", "running", "publishing_pr", nil, done, nil,
			"Publishing PR: 2 of 2 tasks done; no reviewed PR recorded"},
		{"waiting for CI, no CI result", "running", "waiting_for_ci", nil, done, delivery,
			"Waiting for CI: 2 of 2 tasks done; pull request https://example.invalid/pr/7 handed off at 2026-11-07T07:02:03Z; no CI result recorded"},
		{"waiting for CI with a CI result", "running", "waiting_for_ci", nil, done, checked,
			"Waiting for CI: 2 of 2 tasks done; pull request https://example.invalid/pr/7 handed off at 2026-11-07T07:02:03Z; required CI not_required_by_policy (CI evidence pass)"},
		{"waiting for CI, handoff time not recorded", "running", "waiting_for_ci", nil, done,
			&ConsoleDelivery{PRURL: pointer("https://example.invalid/pr/7")},
			"Waiting for CI: 2 of 2 tasks done; pull request https://example.invalid/pr/7 handed off at (not recorded); no CI result recorded"},
		{"unknown running phase", "running", "deploying", nil, done, nil, "Running in phase deploying (not a known phase)"},
		{"succeeded", "succeeded", "done", nil, done, checked,
			"Succeeded: pull request https://example.invalid/pr/7 handed off at 2026-11-07T07:02:03Z; required CI not_required_by_policy (CI evidence pass)"},
		{"blocked on a task and attempt", "blocked", "done", stopOn("check_unavailable", "testing", "T2", "a-2"),
			[]ConsoleTask{summaryTask("T1", "done", 1, "a-0"), summaryTask("T2", "blocked", 2, "a-1", "a-2")}, nil,
			"Blocked in testing: stop code check_unavailable on task T2, attempt 2 of 3"},
		{"blocked without a stop record", "blocked", "done", nil, done, nil, "Blocked: no stop record"},
		{"blocked naming no task", "blocked", "done", stopOn("unsafe_recovery", "implementing", "", ""), done, nil,
			"Blocked in implementing: stop code unsafe_recovery"},
		{"stop naming an attempt that is not listed", "blocked", "done", stopOn("stale_candidate", "testing", "T2", "a-9"), done, nil,
			"Blocked in testing: stop code stale_candidate on task T2, attempt a-9"},
		{"budget exhausted", "budget_exhausted", "done", stopOn("budget_limit", "planning", "", ""), nil, nil,
			"Budget exhausted in planning: stop code budget_limit"},
		{"failed", "failed", "done", stopOn("internal_error", "reviewing", "", ""), done, checked,
			"Failed in reviewing: stop code internal_error"},
		// Scenario 8: a code the console does not know is shown verbatim, never as success.
		{"unknown stop code", "blocked", "done", stopOn("future_code", "testing", "T2", ""), done, checked,
			"Blocked in testing: stop code future_code (not a known stop code) on task T2"},
		{"unknown state", "paused", "done", stopOn("future_code", "testing", "", ""), done, checked,
			"State paused (not a known state), phase done: stop code future_code (not a known stop code)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			detail := ConsoleRunDetail{State: tc.state, Phase: tc.phase, Stop: tc.stop, Tasks: tc.tasks, Delivery: tc.delivery}
			got := runSummary(detail)
			if got != tc.want {
				t.Fatalf("summary\n got %q\nwant %q", got, tc.want)
			}
			if tc.state != "succeeded" && (strings.Contains(got, "Succeeded") || strings.Contains(got, "complete")) {
				t.Fatalf("summary of a %s run reads as success: %q", tc.state, got)
			}
		})
	}
}

// remainingSpend and the money sentence: unknown cost renders no amount and no
// remaining; a violated bound renders no remaining, never a negative one.
func TestConsoleSummaryMoney(t *testing.T) {
	for _, tc := range []struct {
		name          string
		usage         implementation.UsageFacts
		wantRemaining *int64
		wantReason    string
		wantSummary   string
	}{
		{"known", implementation.UsageFacts{Accounting: "known", ModelCostCents: cents(25), ReservedCents: 10}, cents(65), "",
			"Money: 25 cents spent; 10 cents reserved; limit 100 cents; 65 cents remaining"},
		{"known, limit filled", implementation.UsageFacts{Accounting: "known", ModelCostCents: cents(60), ReservedCents: 40}, cents(0), "",
			"Money: 60 cents spent; 40 cents reserved; limit 100 cents; 0 cents remaining"},
		{"unknown", implementation.UsageFacts{Accounting: "unknown", ReservedCents: 40}, nil, "usage accounting is unknown",
			"Money: spend unknown; 40 cents reserved; limit 100 cents; remaining not computed: usage accounting is unknown"},
		{"bound violated above the limit", implementation.UsageFacts{Accounting: "known", ModelCostCents: cents(130), BoundViolated: true}, nil,
			"bound violated: a settlement exceeded its reservation",
			"Money: 130 cents spent; 0 cents reserved; limit 100 cents; remaining not computed: bound violated: a settlement exceeded its reservation"},
		{"unknown and bound violated", implementation.UsageFacts{Accounting: "unknown", BoundViolated: true}, nil, "usage accounting is unknown",
			"Money: spend unknown; 0 cents reserved; limit 100 cents; remaining not computed: usage accounting is unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			remaining, reason := remainingSpend(tc.usage, 100)
			if !reflect.DeepEqual(remaining, tc.wantRemaining) || reason != tc.wantReason {
				t.Fatalf("remaining %v (%q); want %v (%q)", costText(remaining), reason, costText(tc.wantRemaining), tc.wantReason)
			}
			usage := ConsoleUsage{ModelCostUSDCents: tc.usage.ModelCostCents, ReservedModelCostUSDCents: tc.usage.ReservedCents,
				Accounting: tc.usage.Accounting}
			money := ConsoleMoney{BoundViolated: tc.usage.BoundViolated, RemainingUSDCents: remaining, RemainingNotComputed: reason}
			if got := moneySummary(usage, money, 100); got != tc.wantSummary {
				t.Fatalf("money summary\n got %q\nwant %q", got, tc.wantSummary)
			}
		})
	}
}
