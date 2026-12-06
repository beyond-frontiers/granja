package implementation_test

import (
	"errors"
	"strings"
	"testing"

	"granja/internal/implementation"
)

const (
	successRunID = "run-a"
	otherRunID   = "run-b"
	runBase      = "1111111111111111111111111111111111111111"
	otherBase    = "2222222222222222222222222222222222222222"
	headH1       = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	headH2       = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb" // SHA-256 object ID; the run's current head
)

var (
	purposePlan           = implementation.EvidencePurposePlan
	purposeFinalProof     = implementation.EvidencePurposeFinalProof
	purposeReview         = implementation.EvidencePurposeReview
	purposePullRequest    = implementation.EvidencePurposePullRequest
	purposeCI             = implementation.EvidencePurposeCI
	purposeReconciliation = implementation.EvidencePurposePublicationReconciliation
	purposeUsage          = implementation.EvidencePurposeUsageSettlement
	resultPass            = implementation.EvidenceResultPass
	resultFail            = implementation.EvidenceResultFail
	resultUnavailable     = implementation.EvidenceResultUnavailable

	readySpecification   = implementation.SuccessReadySpecification
	readyPlan            = implementation.SuccessReadyPlan
	tasksDone            = implementation.SuccessTasksDone
	bindingItemsVerified = implementation.SuccessBindingItemsVerified
	freshReview          = implementation.SuccessFreshReview
	finalProof           = implementation.SuccessFinalProof
	reviewedPRDelivery   = implementation.SuccessReviewedPRDelivery
	noWriteAuthority     = implementation.SuccessNoWriteAuthority
	usageSettled         = implementation.SuccessUsageSettled
	publicationReconcile = implementation.SuccessPublicationReconciled
)

func verified(targetType implementation.ItemTargetType, id string) implementation.EvidenceItem {
	return implementation.EvidenceItem{TargetType: targetType, TargetID: id, Outcome: implementation.ItemOutcomeVerified}
}

// satisfiedSuccessFacts meets S1–S10 (proposal §3) for run-a with head H2. Each
// case below changes one fact.
func satisfiedSuccessFacts() implementation.SuccessFacts {
	return implementation.SuccessFacts{
		RunID:         successRunID,
		SpecStatus:    implementation.SpecStatusReady,
		PlanOrigin:    implementation.PlanOriginSupplied,
		BaseCommit:    runBase,
		CandidateHead: headH2,
		TaskStates:    []implementation.TaskState{taskDone, taskDone},
		BindingItems: []implementation.BindingItem{
			{TargetType: implementation.ItemTargetScope, TargetID: "S1"},
			{TargetType: implementation.ItemTargetDecision, TargetID: "D1"},
			{TargetType: implementation.ItemTargetConstraint, TargetID: "C1"},
		},
		FinalCheckIDs: []string{"unit", "e2e"},
		Attempts: []implementation.AttemptFact{
			{State: attemptFailedState, EndedVersion: 9},
			{State: attemptAccepted, EndedVersion: 14},
			{State: attemptAccepted, EndedVersion: 12},
		},
		Evidence: []implementation.Evidence{
			{RunID: successRunID, Purpose: purposePlan, BaseCommit: runBase, Result: resultPass, RecordedVersion: 4},
			{RunID: successRunID, Purpose: purposeFinalProof, BaseCommit: runBase, CandidateHead: headH2, Result: resultPass, RecordedVersion: 20, Items: []implementation.EvidenceItem{
				verified(implementation.ItemTargetScope, "S1"), verified(implementation.ItemTargetDecision, "D1"), verified(implementation.ItemTargetConstraint, "C1"),
				verified(implementation.ItemTargetCheck, "unit"), verified(implementation.ItemTargetCheck, "e2e"),
			}},
			{RunID: successRunID, Purpose: purposeReview, BaseCommit: runBase, CandidateHead: headH2, Result: resultPass, RecordedVersion: 21},
			{RunID: successRunID, Purpose: purposePullRequest, BaseCommit: runBase, CandidateHead: headH2, Result: resultPass, RecordedVersion: 22, Detail: []byte(`{"pr_url":"https://example.test/pr/1","handed_off_at":"2026-11-28T10:00:00Z"}`)},
			{RunID: successRunID, Purpose: purposeCI, BaseCommit: runBase, CandidateHead: headH2, Result: resultPass, RecordedVersion: 23, Detail: []byte(`{"required_ci":"passed"}`)},
			{RunID: successRunID, Purpose: purposeReconciliation, BaseCommit: runBase, CandidateHead: headH2, Result: resultPass, RecordedVersion: 24},
			{RunID: successRunID, Purpose: purposeUsage, Result: resultPass, RecordedVersion: 25, Detail: []byte(`{"accounting":"known","reserved":0}`)},
		},
	}
}

func rowOf(facts *implementation.SuccessFacts, purpose implementation.EvidencePurpose) *implementation.Evidence {
	for index := range facts.Evidence {
		if facts.Evidence[index].RunID == successRunID && facts.Evidence[index].Purpose == purpose {
			return &facts.Evidence[index]
		}
	}
	panic("fixture has no " + string(purpose) + " row")
}

func withoutRow(purpose implementation.EvidencePurpose) func(*implementation.SuccessFacts) {
	return func(facts *implementation.SuccessFacts) {
		kept := facts.Evidence[:0]
		for _, row := range facts.Evidence {
			if row.Purpose != purpose {
				kept = append(kept, row)
			}
		}
		facts.Evidence = kept
	}
}

func withResult(purpose implementation.EvidencePurpose, result implementation.EvidenceResult) func(*implementation.SuccessFacts) {
	return func(facts *implementation.SuccessFacts) { rowOf(facts, purpose).Result = result }
}

func withHead(purpose implementation.EvidencePurpose, head string) func(*implementation.SuccessFacts) {
	return func(facts *implementation.SuccessFacts) { rowOf(facts, purpose).CandidateHead = head }
}

func withBase(purpose implementation.EvidencePurpose, base string) func(*implementation.SuccessFacts) {
	return func(facts *implementation.SuccessFacts) { rowOf(facts, purpose).BaseCommit = base }
}

func withDetail(purpose implementation.EvidencePurpose, detail string) func(*implementation.SuccessFacts) {
	return func(facts *implementation.SuccessFacts) { rowOf(facts, purpose).Detail = []byte(detail) }
}

// withLaterRow appends a copy of the purpose's row, changed by edit, recorded after
// every fixture row, so it is the effective row for its key.
func withLaterRow(purpose implementation.EvidencePurpose, edit func(*implementation.Evidence)) func(*implementation.SuccessFacts) {
	return func(facts *implementation.SuccessFacts) {
		row := *rowOf(facts, purpose)
		row.Items = append([]implementation.EvidenceItem(nil), row.Items...)
		row.RecordedVersion = 100 + int64(len(facts.Evidence))
		edit(&row)
		facts.Evidence = append(facts.Evidence, row)
	}
}

func withProofItems(edit func([]implementation.EvidenceItem) []implementation.EvidenceItem) func(*implementation.SuccessFacts) {
	return func(facts *implementation.SuccessFacts) {
		row := rowOf(facts, purposeFinalProof)
		row.Items = edit(append([]implementation.EvidenceItem(nil), row.Items...))
	}
}

func dropProofItem(targetType implementation.ItemTargetType, id string) func(*implementation.SuccessFacts) {
	return withProofItems(func(items []implementation.EvidenceItem) []implementation.EvidenceItem {
		kept := items[:0]
		for _, item := range items {
			if item.TargetType != targetType || item.TargetID != id {
				kept = append(kept, item)
			}
		}
		return kept
	})
}

func setProofOutcome(targetType implementation.ItemTargetType, id string, outcome implementation.ItemOutcome) func(*implementation.SuccessFacts) {
	return withProofItems(func(items []implementation.EvidenceItem) []implementation.EvidenceItem {
		for index := range items {
			if items[index].TargetType == targetType && items[index].TargetID == id {
				items[index].Outcome = outcome
			}
		}
		return items
	})
}

func moveToOtherRun(purpose implementation.EvidencePurpose) func(*implementation.SuccessFacts) {
	return func(facts *implementation.SuccessFacts) { rowOf(facts, purpose).RunID = otherRunID }
}

type successCase struct {
	name     string
	change   func(*implementation.SuccessFacts)
	want     implementation.SuccessPrerequisite
	omission bool // one of the ten single-condition omissions
}

func runSuccessCases(t *testing.T, cases []successCase) {
	t.Helper()
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			facts := satisfiedSuccessFacts()
			c.change(&facts)
			assertSuccessGuard(t, implementation.EvaluateSuccess(facts), c.want)
		})
	}
}

func assertSuccessGuard(t *testing.T, err error, want implementation.SuccessPrerequisite) {
	t.Helper()
	var guard *implementation.SuccessGuardError
	if !errors.Is(err, implementation.ErrSuccessGuard) || !errors.As(err, &guard) || guard.Prerequisite != want || !strings.Contains(err.Error(), string(want)) {
		t.Fatalf("wanted success guard %q, got %v", want, err)
	}
}

func TestRunSuccessAllPrerequisitesPresent(t *testing.T) {
	if err := implementation.EvaluateSuccess(satisfiedSuccessFacts()); err != nil {
		t.Fatalf("satisfied facts must succeed: %v", err)
	}
}

func TestRunSuccessSingleOmissions(t *testing.T) {
	cases := []successCase{
		{"S1 specification not ready", func(f *implementation.SuccessFacts) { f.SpecStatus = implementation.SpecStatusPending }, readySpecification, true},
		{"S2 plan evidence missing", withoutRow(purposePlan), readyPlan, true},
		{"S3 a task not done", func(f *implementation.SuccessFacts) { f.TaskStates[1] = taskTesting }, tasksDone, true},
		{"S4 binding item missing from final proof", dropProofItem(implementation.ItemTargetDecision, "D1"), bindingItemsVerified, true},
		{"S5 review missing", withoutRow(purposeReview), freshReview, true},
		{"S6 final proof missing", withoutRow(purposeFinalProof), finalProof, true},
		{"S7 pull request missing", withoutRow(purposePullRequest), reviewedPRDelivery, true},
		{"S8 attempt still active", func(f *implementation.SuccessFacts) {
			f.Attempts = append(f.Attempts, implementation.AttemptFact{State: attemptActive})
		}, noWriteAuthority, true},
		{"S9 usage settlement missing", withoutRow(purposeUsage), usageSettled, true},
		{"S10 publication reconciliation missing", withoutRow(purposeReconciliation), publicationReconcile, true},
	}
	omitted := make(map[implementation.SuccessPrerequisite]bool)
	for _, c := range cases {
		if c.omission {
			omitted[c.want] = true
		}
	}
	if len(omitted) != 10 {
		t.Fatalf("single omissions cover %d prerequisites; want S1–S10", len(omitted))
	}
	runSuccessCases(t, cases)
}

// Every evidence-backed row (S2, S4/S6, S5, S7 pull request and CI, S9, S10) with
// a present row whose result is not pass. S4 reads the S6 row, so S6 is reported.
func TestRunSuccessRequiresPassingEvidence(t *testing.T) {
	var cases []successCase
	for _, row := range []struct {
		purpose implementation.EvidencePurpose
		want    implementation.SuccessPrerequisite
	}{
		{purposePlan, readyPlan},
		{purposeFinalProof, finalProof},
		{purposeReview, freshReview},
		{purposePullRequest, reviewedPRDelivery},
		{purposeCI, reviewedPRDelivery},
		{purposeUsage, usageSettled},
		{purposeReconciliation, publicationReconcile},
	} {
		for _, result := range []implementation.EvidenceResult{resultFail, resultUnavailable, "", "PASS", "passed"} {
			cases = append(cases, successCase{name: string(row.purpose) + " " + string(result), change: withResult(row.purpose, result), want: row.want})
		}
	}
	runSuccessCases(t, cases)
}

func TestRunSuccessClauses(t *testing.T) {
	runSuccessCases(t, []successCase{
		{name: "S1 specification blocked", change: func(f *implementation.SuccessFacts) { f.SpecStatus = implementation.SpecStatusBlocked }, want: readySpecification},
		{name: "S1 unknown specification status", change: func(f *implementation.SuccessFacts) { f.SpecStatus = "READY" }, want: readySpecification},
		{name: "S2 plan origin pending", change: func(f *implementation.SuccessFacts) { f.PlanOrigin = implementation.PlanOriginPending }, want: readyPlan},
		{name: "S2 unknown plan origin", change: func(f *implementation.SuccessFacts) { f.PlanOrigin = "imported" }, want: readyPlan},
		{name: "S2 plan bound to another base", change: withBase(purposePlan, otherBase), want: readyPlan},
		{name: "S2 run base missing", change: func(f *implementation.SuccessFacts) { f.BaseCommit = "" }, want: readyPlan},
		{name: "S2 run base not a full object ID", change: func(f *implementation.SuccessFacts) { f.BaseCommit = runBase[:39] }, want: readyPlan},
		{name: "S3 no tasks", change: func(f *implementation.SuccessFacts) { f.TaskStates = nil }, want: tasksDone},
		{name: "S3 blocked task", change: func(f *implementation.SuccessFacts) { f.TaskStates[0] = taskBlocked }, want: tasksDone},
		{name: "S4 final check missing from final proof", change: dropProofItem(implementation.ItemTargetCheck, "e2e"), want: bindingItemsVerified},
		{name: "S4 binding item mismatch", change: setProofOutcome(implementation.ItemTargetScope, "S1", implementation.ItemOutcomeMismatch), want: bindingItemsVerified},
		{name: "S4 final check not verified", change: setProofOutcome(implementation.ItemTargetCheck, "unit", implementation.ItemOutcomeNotVerified), want: bindingItemsVerified},
		{name: "S4 item verified under the wrong target type", change: withProofItems(func(items []implementation.EvidenceItem) []implementation.EvidenceItem {
			items[1].TargetType = implementation.ItemTargetScope
			return items
		}), want: bindingItemsVerified},
		{name: "S4 duplicate item with a non-verified outcome", change: withProofItems(func(items []implementation.EvidenceItem) []implementation.EvidenceItem {
			return append(items, implementation.EvidenceItem{TargetType: implementation.ItemTargetConstraint, TargetID: "C1", Outcome: implementation.ItemOutcomeMismatch})
		}), want: bindingItemsVerified},
		{name: "S4 no binding items known", change: func(f *implementation.SuccessFacts) { f.BindingItems = nil }, want: bindingItemsVerified},
		{name: "S5 review bound to H1 while head is H2", change: withHead(purposeReview, headH1), want: freshReview},
		{name: "S5 review bound to another base", change: withBase(purposeReview, otherBase), want: freshReview},
		{name: "S5 later failing review supersedes earlier pass", change: withLaterRow(purposeReview, func(row *implementation.Evidence) { row.Result = resultFail }), want: freshReview},
		{name: "S6 final proof bound to H1", change: withHead(purposeFinalProof, headH1), want: finalProof},
		{name: "S6 later failing proof supersedes earlier pass", change: withLaterRow(purposeFinalProof, func(row *implementation.Evidence) { row.Result = resultFail }), want: finalProof},
		{name: "S4 later mismatching proof supersedes earlier pass", change: withLaterRow(purposeFinalProof, func(row *implementation.Evidence) {
			row.Items[0].Outcome = implementation.ItemOutcomeMismatch
		}), want: bindingItemsVerified},
		{name: "S6 run head missing", change: func(f *implementation.SuccessFacts) { f.CandidateHead = "" }, want: finalProof},
		{name: "S6 run head not hex", change: func(f *implementation.SuccessFacts) { f.CandidateHead = strings.Repeat("g", 40) }, want: finalProof},
		{name: "S7 pull request bound to H1", change: withHead(purposePullRequest, headH1), want: reviewedPRDelivery},
		{name: "S7 pull request bound to another base", change: withBase(purposePullRequest, otherBase), want: reviewedPRDelivery},
		{name: "S7 ci missing", change: withoutRow(purposeCI), want: reviewedPRDelivery},
		{name: "S7 ci bound to H1", change: withHead(purposeCI, headH1), want: reviewedPRDelivery},
		{name: "S7 required_ci failed", change: withDetail(purposeCI, `{"required_ci":"failed"}`), want: reviewedPRDelivery},
		{name: "S7 required_ci pending", change: withDetail(purposeCI, `{"required_ci":"pending"}`), want: reviewedPRDelivery},
		{name: "S7 required_ci wrong case", change: withDetail(purposeCI, `{"required_ci":"PASSED"}`), want: reviewedPRDelivery},
		{name: "S7 required_ci member name wrong case", change: withDetail(purposeCI, `{"Required_CI":"passed"}`), want: reviewedPRDelivery},
		{name: "S7 required_ci missing", change: withDetail(purposeCI, `{}`), want: reviewedPRDelivery},
		{name: "S7 required_ci null", change: withDetail(purposeCI, `{"required_ci":null}`), want: reviewedPRDelivery},
		{name: "S7 required_ci duplicated", change: withDetail(purposeCI, `{"required_ci":"failed","required_ci":"passed"}`), want: reviewedPRDelivery},
		{name: "S7 ci detail not JSON", change: withDetail(purposeCI, `required_ci=passed`), want: reviewedPRDelivery},
		{name: "S7 ci detail trailing value", change: withDetail(purposeCI, `{"required_ci":"passed"} {}`), want: reviewedPRDelivery},
		{name: "S7 later failing ci supersedes earlier pass", change: withLaterRow(purposeCI, func(row *implementation.Evidence) { row.Result = resultFail }), want: reviewedPRDelivery},
		{name: "S8 attempt reported", change: func(f *implementation.SuccessFacts) {
			f.Attempts = append(f.Attempts, implementation.AttemptFact{State: attemptReported})
		}, want: noWriteAuthority},
		{name: "S9 accounting unknown", change: withDetail(purposeUsage, `{"accounting":"unknown","reserved":0}`), want: usageSettled},
		{name: "S9 reserved above zero", change: withDetail(purposeUsage, `{"accounting":"known","reserved":1}`), want: usageSettled},
		{name: "S9 reserved negative", change: withDetail(purposeUsage, `{"accounting":"known","reserved":-1}`), want: usageSettled},
		{name: "S9 reserved missing", change: withDetail(purposeUsage, `{"accounting":"known"}`), want: usageSettled},
		{name: "S9 reserved null", change: withDetail(purposeUsage, `{"accounting":"known","reserved":null}`), want: usageSettled},
		{name: "S9 reserved as string", change: withDetail(purposeUsage, `{"accounting":"known","reserved":"0"}`), want: usageSettled},
		{name: "S9 reserved fractional", change: withDetail(purposeUsage, `{"accounting":"known","reserved":0.5}`), want: usageSettled},
		{name: "S9 usage recorded at the last attempt end", change: func(f *implementation.SuccessFacts) { rowOf(f, purposeUsage).RecordedVersion = 14 }, want: usageSettled},
		{name: "S9 usage recorded before the last attempt end", change: func(f *implementation.SuccessFacts) { rowOf(f, purposeUsage).RecordedVersion = 13 }, want: usageSettled},
		{name: "S9 later failing usage supersedes earlier pass", change: withLaterRow(purposeUsage, func(row *implementation.Evidence) { row.Result = resultFail }), want: usageSettled},
		{name: "S10 reconciliation recorded before the pull request", change: func(f *implementation.SuccessFacts) { rowOf(f, purposeReconciliation).RecordedVersion = 19 }, want: publicationReconcile},
		{name: "S10 reconciliation recorded with the pull request version", change: func(f *implementation.SuccessFacts) { rowOf(f, purposeReconciliation).RecordedVersion = 22 }, want: publicationReconcile},
		{name: "S10 reconciliation bound to H1", change: withHead(purposeReconciliation, headH1), want: publicationReconcile},
		{name: "S10 later pull request row is newer than reconciliation", change: withLaterRow(purposePullRequest, func(*implementation.Evidence) {}), want: publicationReconcile},
	})
}

func TestRunSuccessIgnoresOtherRuns(t *testing.T) {
	runSuccessCases(t, []successCase{
		{name: "plan only in another run", change: moveToOtherRun(purposePlan), want: readyPlan},
		{name: "final proof only in another run", change: moveToOtherRun(purposeFinalProof), want: finalProof},
		{name: "review only in another run", change: moveToOtherRun(purposeReview), want: freshReview},
		{name: "ci only in another run", change: moveToOtherRun(purposeCI), want: reviewedPRDelivery},
		{name: "usage only in another run", change: moveToOtherRun(purposeUsage), want: usageSettled},
		{name: "reconciliation only in another run", change: moveToOtherRun(purposeReconciliation), want: publicationReconcile},
		{name: "empty run id matches no evidence", change: func(f *implementation.SuccessFacts) {
			f.RunID = ""
			for index := range f.Evidence {
				f.Evidence[index].RunID = ""
			}
		}, want: readyPlan},
	})

	// Newer failing rows of another run on the same keys do not supersede this run's rows.
	facts := satisfiedSuccessFacts()
	for _, row := range satisfiedSuccessFacts().Evidence {
		row.RunID = otherRunID
		row.Result = resultFail
		row.RecordedVersion += 1000
		facts.Evidence = append(facts.Evidence, row)
	}
	if err := implementation.EvaluateSuccess(facts); err != nil {
		t.Fatalf("other-run rows must not affect this run: %v", err)
	}
}

func TestRunSuccessAcceptedVariants(t *testing.T) {
	for _, c := range []struct {
		name   string
		change func(*implementation.SuccessFacts)
	}{
		{"generated plan", func(f *implementation.SuccessFacts) { f.PlanOrigin = implementation.PlanOriginGenerated }},
		{"ci not required by policy", withDetail(purposeCI, `{"required_ci":"not_required_by_policy","checks":[]}`)},
		{"later passing proof supersedes earlier failure", func(f *implementation.SuccessFacts) {
			rowOf(f, purposeFinalProof).Result = resultFail
			withLaterRow(purposeFinalProof, func(row *implementation.Evidence) { row.Result = resultPass })(f)
		}},
		{"newer failing rows on another head do not supersede", func(f *implementation.SuccessFacts) {
			for _, purpose := range []implementation.EvidencePurpose{purposeFinalProof, purposeReview, purposePullRequest, purposeCI, purposeReconciliation} {
				withLaterRow(purpose, func(row *implementation.Evidence) { row.CandidateHead, row.Result = headH1, resultFail })(f)
			}
		}},
		{"evidence IDs differ only in case", func(f *implementation.SuccessFacts) {
			for index := range f.Evidence {
				f.Evidence[index].BaseCommit = strings.ToUpper(f.Evidence[index].BaseCommit)
				f.Evidence[index].CandidateHead = strings.ToUpper(f.Evidence[index].CandidateHead)
			}
		}},
		{"no attempts ended", func(f *implementation.SuccessFacts) { f.Attempts = nil }},
	} {
		t.Run(c.name, func(t *testing.T) {
			facts := satisfiedSuccessFacts()
			c.change(&facts)
			if err := implementation.EvaluateSuccess(facts); err != nil {
				t.Fatalf("wanted success, got %v", err)
			}
		})
	}
}

func TestNormalizeObjectID(t *testing.T) {
	for _, c := range []struct {
		value, want string
		ok          bool
	}{
		{runBase, runBase, true},
		{headH2, headH2, true},
		{strings.ToUpper(headH1), headH1, true},
		{"AbCdEf0123456789abcdef0123456789ABCDEF01", "abcdef0123456789abcdef0123456789abcdef01", true},
		{"", "", false},
		{runBase[:39], "", false},
		{runBase + "1", "", false},
		{headH2[:63], "", false},
		{strings.Repeat("g", 40), "", false},
		{" " + runBase[1:], "", false},
		{"0x" + runBase[2:], "", false},
	} {
		got, ok := implementation.NormalizeObjectID(c.value)
		if got != c.want || ok != c.ok {
			t.Errorf("NormalizeObjectID(%q) = %q, %v; want %q, %v", c.value, got, ok, c.want, c.ok)
		}
	}
}

// Request validation of target.expected_base_commit uses the same object-ID rule.
func TestNormalizeObjectIDMatchesRequestValidation(t *testing.T) {
	for _, value := range []string{
		runBase, headH2, strings.ToUpper(headH1), strings.ToUpper(headH2), runBase[:39], runBase + "1",
		headH2[:63], headH2 + "b", strings.Repeat("g", 40), " " + runBase[1:], "0x" + runBase[2:], "main",
	} {
		_, normalized := implementation.NormalizeObjectID(value)
		_, err := implementation.DecodeRequest(payload(t, func(r map[string]any) {
			r["target"].(map[string]any)["expected_base_commit"] = value
		}))
		if accepted := err == nil; accepted != normalized {
			t.Errorf("expected_base_commit %q: request accepted=%v, NormalizeObjectID ok=%v (%v)", value, accepted, normalized, err)
		}
	}
}
