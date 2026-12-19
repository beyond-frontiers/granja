package repository

import (
	"strings"
	"testing"

	"granja/internal/implementation"
)

// Slice 022b of the console read model: the requirements checklist from the
// effective final proof (console plan Scenario 3), the evidence list, the
// invocations with their claims and effects, the stop cause of an
// unsafe-recovery stop (Scenario 5) and the summary templates that depend on
// them. Every run is built through the real commands; every read goes through
// readConsoleDetail (two equal reads, no row changed, version unchanged).

// consoleProofRequest is taskRequest(finalPlan, "") whose brief has a second
// decision, D2, so a proof can list D1 verified and D2 mismatch (Scenario 3).
// Its binding items are constraint N1, decisions D1 and D2, scopes S1 and S2;
// its final checks C1 and C2.
func consoleProofRequest() string {
	body := strings.Replace(taskRequest(finalPlan, ""), `"decisions":[{"id":"D1","text":"Return JSON"}]`,
		`"decisions":[{"id":"D1","text":"Return JSON"},{"id":"D2","text":"Log each request"}]`, 1)
	return strings.Replace(body, `"decision_ids":["D1"]`, `"decision_ids":["D1","D2"]`, 1)
}

// proofRun is a run of consoleProofRequest in running/testing at version 15,
// its candidate head finalHead, with no final proof recorded yet.
func (f *runControlFixture) proofRun(t *testing.T, key string) *finalRun {
	t.Helper()
	run := f.planningRun(t, key, consoleProofRequest())
	run.acceptPlanning(t, run.record(t, specificationEvidence()).ID, run.record(t, planEvidence(`{}`, digestOf(finalPlan))).ID)
	proofRun := &finalRun{taskRun: run, head: finalHead}
	proofRun.advance(t, "testing")
	if run.version != 15 {
		t.Fatalf("proof run at version %d; want 15", run.version)
	}
	return proofRun
}

// proofRecord is a final proof on the run base and head with exactly these items.
func proofRecord(head, result string, items ...implementation.EvidenceItem) EvidenceRecord {
	record := headEvidence("final_proof", head, result)
	record.Items = items
	return record
}

// everyItemVerified verifies every binding item of consoleProofRequest and both final checks.
func everyItemVerified() []implementation.EvidenceItem {
	return []implementation.EvidenceItem{
		evidenceItem("constraint", "N1", "verified"), evidenceItem("decision", "D1", "verified"),
		evidenceItem("decision", "D2", "verified"), evidenceItem("scope", "S1", "verified"),
		evidenceItem("scope", "S2", "verified"), evidenceItem("check", "C1", "verified"), evidenceItem("check", "C2", "verified"),
	}
}

// evidenceIDsByVersion is the run's evidence IDs by recorded version, read with plain SQL.
func evidenceIDsByVersion(t *testing.T, f *runControlFixture, runID string) map[int64]string {
	t.Helper()
	rows, err := f.db.QueryContext(admissionContext(t), `SELECT recorded_version, id FROM implementation_evidence WHERE run_id = ?`, runID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	ids := make(map[int64]string)
	for rows.Next() {
		var version int64
		var id string
		if err := rows.Scan(&version, &id); err != nil {
			t.Fatal(err)
		}
		ids[version] = id
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return ids
}

func outcome(targetType, id, result, gap string, evidenceIDs ...string) ConsoleItemOutcome {
	item := ConsoleItemOutcome{TargetType: implementation.ItemTargetType(targetType), TargetID: id,
		Outcome: implementation.ItemOutcome(result), EvidenceIDs: evidenceIDs}
	if gap != "" {
		item.Gap = pointer(gap)
	}
	return item
}

func evidenceRow(id, purpose, producer, task, base, head, result, artifact string, version int64) ConsoleEvidence {
	row := ConsoleEvidence{ID: id, Purpose: implementation.EvidencePurpose(purpose), Producer: implementation.EvidenceProducer(producer),
		Result: implementation.EvidenceResult(result), ArtifactSHA256: artifact, RecordedVersion: version}
	row.TaskID, row.BaseCommit, row.CandidateHead = optionalText(task), optionalText(base), optionalText(head)
	return row
}

func finalProofRow(id, head, result string, version int64, finalChecks ...ConsoleItemOutcome) ConsoleEvidence {
	row := evidenceRow(id, "final_proof", "tester", "", controlBase, head, result, evidenceArtifact, version)
	row.FinalChecks = finalChecks
	return row
}

// planningEvidence is the specification (v4) and plan (v5) evidence C3 accepted.
func planningEvidence(ids map[int64]string, planCanonical string) []ConsoleEvidence {
	return []ConsoleEvidence{
		evidenceRow(ids[4], "specification", "planner", "", controlBase, "", "pass", evidenceArtifact, 4),
		evidenceRow(ids[5], "plan", "planner", "", controlBase, "", "pass", digestOf(planCanonical), 5),
	}
}

// proofRunEvidence is the evidence a finalRun records on its way to testing:
// planning, P1's task check (v9) and integration (v11), and the run-level
// integration (v14) that set the candidate head.
func proofRunEvidence(ids map[int64]string) []ConsoleEvidence {
	return append(planningEvidence(ids, finalPlan),
		evidenceRow(ids[9], "task_check", "tester", "P1", controlBase, candidateX, "pass", evidenceArtifact, 9),
		evidenceRow(ids[11], "integration", "integrator", "P1", controlBase, candidateX, "pass", evidenceArtifact, 11),
		evidenceRow(ids[14], "integration", "integrator", "", controlBase, finalHead, "pass", evidenceArtifact, 14))
}

// testingSummary is the summary of a proofRun in testing with this requirements heading.
func testingSummary(heading string) string {
	return "Testing: 1 of 1 tasks done; " + heading + "; no reviewed PR recorded"
}

func requireRequirements(t *testing.T, got *ConsoleRunDetail, want ConsoleRequirements, wantEvidence []ConsoleEvidence, wantSummary string) {
	t.Helper()
	if !equalJSON(got.Requirements, want) {
		t.Fatalf("requirements:\n got %s\nwant %s", consoleJSON(got.Requirements), consoleJSON(want))
	}
	if !equalJSON(got.Evidence, wantEvidence) {
		t.Fatalf("evidence:\n got %s\nwant %s", consoleJSON(got.Evidence), consoleJSON(wantEvidence))
	}
	if got.Summary != wantSummary {
		t.Fatalf("summary\n got %q\nwant %q", got.Summary, wantSummary)
	}
	if got.Invocations != nil || got.StopCause != nil {
		t.Fatalf("invocations or stop cause on a run with none: %s", consoleJSON(got))
	}
}

// equalJSON compares two values as the console would serialize them, so a nil
// and an empty slice differ and every pointer is compared by value.
func equalJSON(got, want any) bool { return consoleJSON(got) == consoleJSON(want) }

// Scenario 3 as data: the checklist, counts, heading and summary read the
// effective final proof for the run's base and candidate head only.
func TestConsoleRequirements(t *testing.T) {
	// The effective proof (v17, result unavailable) lists D1 verified, D2
	// mismatch and no S1. It supersedes a passing proof that verified every
	// item (v16), and a later passing proof for another head (v18) verifies
	// every item too: neither counts.
	t.Run("scenario 3: superseded proof and another head's later proof", func(t *testing.T) {
		f := newRunControlFixture(t)
		run := f.proofRun(t, "scenario-3")
		run.record(t, proofRecord(finalHead, "pass", everyItemVerified()...))
		run.record(t, proofRecord(finalHead, "unavailable",
			evidenceItem("constraint", "N1", "verified"), evidenceItem("decision", "D1", "verified"),
			evidenceItem("decision", "D2", "mismatch"), evidenceItem("scope", "S2", "verified"),
			evidenceItem("check", "C1", "verified"), evidenceItem("check", "C2", "not_verified")))
		run.record(t, proofRecord(staleHead, "pass", everyItemVerified()...))
		ids := evidenceIDsByVersion(t, f, run.id)
		e16, e17, e18 := ids[16], ids[17], ids[18]

		heading := "final proof " + e17 + `: unavailable, 3 verified, 1 mismatch, 1 not verified, first unverified: decision "D2"`
		want := ConsoleRequirements{BindingItemsKnown: true,
			Proof: &ConsoleProof{EvidenceID: e17, Result: "unavailable", BaseCommit: controlBase, CandidateHead: finalHead},
			Items: []ConsoleItemOutcome{
				outcome("constraint", "N1", "verified", "", e17), outcome("decision", "D1", "verified", "", e17),
				outcome("decision", "D2", "mismatch", "", e17), outcome("scope", "S1", "not_verified", "no evidence recorded"),
				outcome("scope", "S2", "verified", "", e17)},
			Verified: 3, Mismatch: 1, NotVerified: 1, FirstUnverified: `decision "D2"`, Heading: heading}
		wantEvidence := append(proofRunEvidence(ids),
			finalProofRow(e16, finalHead, "pass", 16, outcome("check", "C1", "verified", "", e16), outcome("check", "C2", "verified", "", e16)),
			finalProofRow(e17, finalHead, "unavailable", 17, outcome("check", "C1", "verified", "", e17),
				outcome("check", "C2", "not_verified", "proof lists not_verified", e17)),
			finalProofRow(e18, staleHead, "pass", 18, outcome("check", "C1", "verified", "", e18), outcome("check", "C2", "verified", "", e18)))
		got := readConsoleDetail(t, f, run.id)
		requireRequirements(t, got, want, wantEvidence, testingSummary(heading))
	})

	// A failed effective proof still shows the outcomes it lists, and its result
	// stands next to the counts.
	t.Run("failed proof lists D1 verified and D2 mismatch", func(t *testing.T) {
		f := newRunControlFixture(t)
		run := f.proofRun(t, "failed-proof")
		run.record(t, proofRecord(finalHead, "fail", evidenceItem("decision", "D1", "verified"), evidenceItem("decision", "D2", "mismatch")))
		ids := evidenceIDsByVersion(t, f, run.id)
		e16 := ids[16]

		heading := "final proof " + e16 + `: fail, 1 verified, 1 mismatch, 3 not verified, first unverified: constraint "N1"`
		want := ConsoleRequirements{BindingItemsKnown: true,
			Proof: &ConsoleProof{EvidenceID: e16, Result: "fail", BaseCommit: controlBase, CandidateHead: finalHead},
			Items: []ConsoleItemOutcome{
				outcome("constraint", "N1", "not_verified", "no evidence recorded"), outcome("decision", "D1", "verified", "", e16),
				outcome("decision", "D2", "mismatch", "", e16), outcome("scope", "S1", "not_verified", "no evidence recorded"),
				outcome("scope", "S2", "not_verified", "no evidence recorded")},
			Verified: 1, Mismatch: 1, NotVerified: 3, FirstUnverified: `constraint "N1"`, Heading: heading}
		wantEvidence := append(proofRunEvidence(ids), finalProofRow(e16, finalHead, "fail", 16,
			outcome("check", "C1", "not_verified", "no evidence recorded"), outcome("check", "C2", "not_verified", "no evidence recorded")))
		requireRequirements(t, readConsoleDetail(t, f, run.id), want, wantEvidence, testingSummary(heading))
	})

	// A passing proof that verifies every binding item but does not list final
	// check C2: the binding counts are full, yet nothing reads "all verified";
	// the heading and the summary name the check.
	t.Run("passing proof without one final check", func(t *testing.T) {
		f := newRunControlFixture(t)
		run := f.proofRun(t, "unlisted-check")
		run.record(t, proofRecord(finalHead, "pass", everyItemVerified()[:6]...))
		ids := evidenceIDsByVersion(t, f, run.id)
		e16 := ids[16]

		heading := "final proof " + e16 + `: pass, 5 verified, 0 mismatch, 0 not verified, first unverified: check "C2"`
		want := ConsoleRequirements{BindingItemsKnown: true,
			Proof: &ConsoleProof{EvidenceID: e16, Result: "pass", BaseCommit: controlBase, CandidateHead: finalHead},
			Items: []ConsoleItemOutcome{
				outcome("constraint", "N1", "verified", "", e16), outcome("decision", "D1", "verified", "", e16),
				outcome("decision", "D2", "verified", "", e16), outcome("scope", "S1", "verified", "", e16),
				outcome("scope", "S2", "verified", "", e16)},
			Verified: 5, FirstUnverified: `check "C2"`, Heading: heading}
		wantEvidence := append(proofRunEvidence(ids), finalProofRow(e16, finalHead, "pass", 16,
			outcome("check", "C1", "verified", "", e16), outcome("check", "C2", "not_verified", "no evidence recorded")))
		got := readConsoleDetail(t, f, run.id)
		requireRequirements(t, got, want, wantEvidence, testingSummary(heading))
		if strings.Contains(got.Summary, "all verified") || strings.Contains(got.Requirements.Heading, "all verified") {
			t.Fatalf("a proof that does not list check C2 reads all verified: %q / %q", got.Summary, got.Requirements.Heading)
		}
	})

	// The only proof is for another head: every item is Not verified with a gap.
	t.Run("only another head's proof", func(t *testing.T) {
		f := newRunControlFixture(t)
		run := f.proofRun(t, "other-head-proof")
		run.record(t, proofRecord(staleHead, "pass", everyItemVerified()...))
		ids := evidenceIDsByVersion(t, f, run.id)
		e16 := ids[16]

		heading := `no final proof for the candidate head, 0 verified, 0 mismatch, 5 not verified, first unverified: constraint "N1"`
		want := ConsoleRequirements{BindingItemsKnown: true,
			Items: []ConsoleItemOutcome{
				outcome("constraint", "N1", "not_verified", "no evidence recorded"), outcome("decision", "D1", "not_verified", "no evidence recorded"),
				outcome("decision", "D2", "not_verified", "no evidence recorded"), outcome("scope", "S1", "not_verified", "no evidence recorded"),
				outcome("scope", "S2", "not_verified", "no evidence recorded")},
			NotVerified: 5, FirstUnverified: `constraint "N1"`, Heading: heading}
		wantEvidence := append(proofRunEvidence(ids),
			finalProofRow(e16, staleHead, "pass", 16, outcome("check", "C1", "verified", "", e16), outcome("check", "C2", "verified", "", e16)))
		requireRequirements(t, readConsoleDetail(t, f, run.id), want, wantEvidence, testingSummary(heading))
	})

	// C12 accepted a proof verifying every binding item and both final checks.
	t.Run("accepted proof reads all verified", func(t *testing.T) {
		f := newRunControlFixture(t)
		run := f.finalRun(t, "accepted-proof")
		run.advance(t, "reviewing")
		ids := evidenceIDsByVersion(t, f, run.id)
		e16 := ids[16]

		heading := "final proof " + e16 + ": pass, 4 verified, 0 mismatch, 0 not verified, all verified"
		want := ConsoleRequirements{BindingItemsKnown: true,
			Proof: &ConsoleProof{EvidenceID: e16, Result: "pass", BaseCommit: controlBase, CandidateHead: finalHead},
			Items: []ConsoleItemOutcome{
				outcome("constraint", "N1", "verified", "", e16), outcome("decision", "D1", "verified", "", e16),
				outcome("scope", "S1", "verified", "", e16), outcome("scope", "S2", "verified", "", e16)},
			Verified: 4, AllVerified: true, Heading: heading}
		wantEvidence := append(proofRunEvidence(ids),
			finalProofRow(e16, finalHead, "pass", 16, outcome("check", "C1", "verified", "", e16), outcome("check", "C2", "verified", "", e16)))
		requireRequirements(t, readConsoleDetail(t, f, run.id), want, wantEvidence, "Reviewing: 1 of 1 tasks done; no reviewed PR recorded")
	})

	// Before run integration sets the candidate head, no proof can count.
	t.Run("candidate head not yet recorded", func(t *testing.T) {
		f := newRunControlFixture(t)
		run := f.implementingRun(t, "no-head", "")
		ids := evidenceIDsByVersion(t, f, run.id)

		want := ConsoleRequirements{BindingItemsKnown: true,
			Items: []ConsoleItemOutcome{
				outcome("constraint", "N1", "not_verified", "no evidence recorded"), outcome("decision", "D1", "not_verified", "no evidence recorded"),
				outcome("scope", "S1", "not_verified", "no evidence recorded"), outcome("scope", "S2", "not_verified", "no evidence recorded")},
			NotVerified: 4, FirstUnverified: `constraint "N1"`,
			Heading: `no final proof: candidate head not yet recorded, 0 verified, 0 mismatch, 4 not verified, first unverified: constraint "N1"`}
		requireRequirements(t, readConsoleDetail(t, f, run.id), want, planningEvidence(ids, taskPlanCanonical),
			"Implementing: no task in progress; 0 of 3 tasks done")
	})

	// Before C3 writes the binding items: "binding items not known", no outcomes.
	t.Run("binding items not known", func(t *testing.T) {
		f := newRunControlFixture(t)
		run := f.planningRun(t, "no-binding-items", taskRequest(taskPlan, ""))
		spec := run.record(t, specificationEvidence())

		want := ConsoleRequirements{FirstUnverified: "the binding items (none are known)", Heading: "binding items not known"}
		wantEvidence := []ConsoleEvidence{evidenceRow(spec.ID, "specification", "planner", "", controlBase, "", "pass", evidenceArtifact, 4)}
		requireRequirements(t, readConsoleDetail(t, f, run.id), want, wantEvidence, "Planning")
	})
}

// gateP1X is the task_check gate key of P1 at candidateX on the run base.
const gateP1X = `["task_check","P1","0123456789abcdef0123456789abcdef01234567","a1b2c3d4e5f60718293a4b5c6d7e8f9012345678"]`

// Invocation deadlines: admissionTime plus the evaluation (60 s) or
// implementation (120 s) limit of the fixture profile.
const (
	evaluationDeadline     = "2026-11-07T07:03:03.456789012Z"
	implementationDeadline = "2026-11-07T07:04:03.456789012Z"
)

func consoleInvocation(id, kind, gate, role string, started int64, deadline string, claims []ConsoleClaim, effects ...ConsoleEffect) ConsoleInvocation {
	return ConsoleInvocation{ID: id, Kind: InvocationKind(kind), Gate: optionalText(gate), Role: role, StartedVersion: started,
		StartedAt: consoleAcceptedAt, DeadlineAt: deadline, Claims: claims, Effects: effects, Trace: ConsoleTrace{Status: TraceNone}}
}

// awaitingTrace is an invocation with no summary whose claim is active.
func awaitingTrace(invocation ConsoleInvocation) ConsoleInvocation {
	invocation.Trace = ConsoleTrace{Status: TraceAwaiting}
	return invocation
}

func consoleEffect(operationID, invocationID, kind, state string, intended int64, outcome *int64) ConsoleEffect {
	return ConsoleEffect{OperationID: operationID, InvocationID: invocationID, Kind: implementation.EffectKind(kind),
		State: implementation.EffectState(state), IntendedVersion: intended, OutcomeVersion: outcome}
}

func consoleClaim(epoch int64, state, endCause string) ConsoleClaim {
	return ConsoleClaim{Epoch: epoch, State: implementation.ClaimState(state), EndCause: optionalText(endCause)}
}

func requireInvocations(t *testing.T, got *ConsoleRunDetail, want []ConsoleInvocation) {
	t.Helper()
	if !equalJSON(got.Invocations, want) {
		t.Fatalf("invocations:\n got %s\nwant %s", consoleJSON(got.Invocations), consoleJSON(want))
	}
}

// Every kind of invocation with kind and gate as stored, its role (planning →
// planner, implementer → implementer, evaluation → the producer of its gate's
// evidence purpose: task_check and final_proof → tester, review → reviewer),
// its claims and effects, and its deadline.
func TestConsoleRunDetailInvocations(t *testing.T) {
	f := newBudgetFixture(t)
	run := f.planningRun(t, "invocations", taskRequest(finalPlan, ""))
	run.invoke(t, planningInvocation("plan-1"))                   // v4
	planning := run.started(t, claimRequest("plan-1", "owner-1")) // v5–v7
	run.endClaim(t, planning.Fence(), true)                       // v8
	run.acceptPlanning(t, run.record(t, specificationEvidence()).ID, run.record(t, planEvidence(`{}`, digestOf(finalPlan))).ID)
	final := &finalRun{taskRun: run, head: finalHead}
	final.attempt = run.begin(t, "P1")                                                                     // v12
	run.invoke(t, implementerInvocation(final.attempt.ID))                                                 // v13
	run.invoke(t, evaluationInvocation("check-1", taskCheckGate("P1", candidateX), ""))                    // v14
	run.finish(t, "P1", final.attempt, candidateX, "C1", "C2")                                             // v15–v19
	run.completeTasks(t)                                                                                   // v20
	final.advance(t, "testing")                                                                            // v21–v22
	run.invoke(t, evaluationInvocation("proof-1", headGate(implementation.EvidencePurposeFinalProof), "")) // v23
	final.advance(t, "reviewing")                                                                          // v24–v25
	run.invoke(t, evaluationInvocation("review-1", headGate(implementation.EvidencePurposeReview), ""))    // v26
	review := run.claim(t, claimRequest("review-1", "owner-2"))                                            // v27
	if run.version != 27 {
		t.Fatalf("run at version %d; want 27", run.version)
	}

	got := readConsoleDetail(t, f, run.id)
	requireInvocations(t, got, []ConsoleInvocation{
		consoleInvocation("plan-1", "planning", "", "planner", 4, evaluationDeadline, []ConsoleClaim{consoleClaim(1, "ended", "process_ended")},
			consoleEffect(planning.StartOperationID, "plan-1", "start", "succeeded", 5, pointer[int64](7))),
		consoleInvocation(final.attempt.ID, "implementer", "", "implementer", 13, implementationDeadline, nil),
		consoleInvocation("check-1", "evaluation", gateP1X, "tester", 14, evaluationDeadline, nil),
		consoleInvocation("proof-1", "evaluation", gateFinalProof, "tester", 23, evaluationDeadline, nil),
		awaitingTrace(consoleInvocation("review-1", "evaluation", gateReview, "reviewer", 26, evaluationDeadline, []ConsoleClaim{consoleClaim(1, "active", "")},
			consoleEffect(review.StartOperationID, "review-1", "start", "intended", 27, nil))),
	})
	if got.StopCause != nil {
		t.Fatalf("stop cause of a running run: %s", consoleJSON(got.StopCause))
	}
}

// abortOperation is the operation ID of an invocation's abort effect.
func abortOperation(t *testing.T, f *runControlFixture, runID, invocationID string) string {
	t.Helper()
	abort, ok := abortOf(t, f.db, runID, invocationID)
	if !ok {
		t.Fatalf("invocation %s has no abort", invocationID)
	}
	return abort.OperationID
}

func unsafeRecoveryStop(message string) ConsoleStop {
	return ConsoleStop{Code: "unsafe_recovery", Message: message, Phase: "implementing"}
}

func requireStopCause(t *testing.T, got *ConsoleRunDetail, want ConsoleStopCause) {
	t.Helper()
	if !equalJSON(got.StopCause, &want) {
		t.Fatalf("stop cause:\n got %s\nwant %s", consoleJSON(got.StopCause), consoleJSON(want))
	}
	if got.State != "blocked" || !equalJSON(got.Stop, &want.Stop) || got.Summary != "Blocked in implementing: stop code unsafe_recovery" {
		t.Fatalf("stopped run: %s", consoleJSON(got))
	}
}

// Scenario 5 as data: the cause effect of a blocked/unsafe_recovery stop is the
// effect whose outcome_version is the stop transition's version and whose state
// is unknown, or a failed abort. A settlement stop has none: its message is the
// cause, and the abort intent the stop wrote (outcome_version NULL) is not.
func TestConsoleRunDetailStopCause(t *testing.T) {
	revokedClaim := []ConsoleClaim{consoleClaim(1, "revoked", "run_stopped")}

	t.Run("unknown start effect", func(t *testing.T) {
		f := newBudgetFixture(t)
		run, attempt := f.spendRun(t, "unknown-start", "")
		claim := run.claim(t, claimRequest(attempt.ID, "owner-1"))                                               // v9
		run.dispatch(t, claim.Fence(), claim.StartOperationID)                                                   // v10
		run.observe(t, claim.Fence(), claim.StartOperationID, implementation.EffectObservationIndeterminate, "") // v11: stop
		start := consoleEffect(claim.StartOperationID, attempt.ID, "start", "unknown", 9, pointer[int64](11))
		abort := consoleEffect(abortOperation(t, f, run.id, attempt.ID), attempt.ID, "abort", "intended", 11, nil)

		got := readConsoleDetail(t, f, run.id)
		requireStopCause(t, got, ConsoleStopCause{Version: 11, Effect: &start,
			Stop: unsafeRecoveryStop("start effect " + claim.StartOperationID + " of invocation " + attempt.ID + " ended unknown")})
		requireInvocations(t, got, []ConsoleInvocation{
			consoleInvocation(attempt.ID, "implementer", "", "implementer", 8, implementationDeadline, revokedClaim, start, abort)})
	})

	t.Run("refused abort", func(t *testing.T) {
		f := newBudgetFixture(t)
		run, attempt := f.spendRun(t, "refused-abort", "")
		claim := run.started(t, claimRequest(attempt.ID, "owner-1")) // v9–v11
		run.abortInvocation(t, claim.Fence())                        // v12
		abortID := abortOperation(t, f, run.id, attempt.ID)
		run.dispatch(t, claim.Fence(), abortID)                                             // v13
		run.observe(t, claim.Fence(), abortID, implementation.EffectObservationRefused, "") // v14: stop
		start := consoleEffect(claim.StartOperationID, attempt.ID, "start", "succeeded", 9, pointer[int64](11))
		abort := consoleEffect(abortID, attempt.ID, "abort", "failed", 12, pointer[int64](14))

		got := readConsoleDetail(t, f, run.id)
		requireStopCause(t, got, ConsoleStopCause{Version: 14, Effect: &abort,
			Stop: unsafeRecoveryStop("abort effect " + abortID + " of invocation " + attempt.ID + " ended failed")})
		requireInvocations(t, got, []ConsoleInvocation{
			consoleInvocation(attempt.ID, "implementer", "", "implementer", 8, implementationDeadline, revokedClaim, start, abort)})
	})

	// The settlement of a call made under a running start: the stop (v13) writes
	// an abort intent for the start, which is listed but is not the cause.
	settlementStop := func(t *testing.T, key string, settle func(run *taskRun, invocationID string), message string) {
		f := newBudgetFixture(t)
		run, attempt := f.spendRun(t, key, "")
		claim := run.started(t, claimRequest(attempt.ID, "owner-1"))                                             // v9–v11
		run.reserve(t, PaidCall{InvocationID: attempt.ID, CallID: "c-1", MaxCents: 10, ClaimEpoch: claim.Epoch}) // v12
		settle(run, attempt.ID)                                                                                  // v13: stop
		start := consoleEffect(claim.StartOperationID, attempt.ID, "start", "succeeded", 9, pointer[int64](11))
		abort := consoleEffect(abortOperation(t, f, run.id, attempt.ID), attempt.ID, "abort", "intended", 13, nil)

		got := readConsoleDetail(t, f, run.id)
		requireStopCause(t, got, ConsoleStopCause{Version: 13, Stop: unsafeRecoveryStop(strings.ReplaceAll(message, "X", attempt.ID))})
		requireInvocations(t, got, []ConsoleInvocation{
			consoleInvocation(attempt.ID, "implementer", "", "implementer", 8, implementationDeadline, revokedClaim, start, abort)})
	}
	t.Run("settle unknown", func(t *testing.T) {
		settlementStop(t, "settle-unknown", func(run *taskRun, invocationID string) { run.settleUnknown(t, invocationID, "c-1") },
			"usage of invocation X call c-1 is unknown")
	})
	t.Run("settle known above the reservation", func(t *testing.T) {
		settlementStop(t, "settle-above", func(run *taskRun, invocationID string) { run.settleKnown(t, invocationID, "c-1", 30) },
			"invocation X call c-1 observed 30 cents above its 10-cent reservation")
	})

	// A paid call of the never-claimed implementer invocation settles unknown
	// while evaluation check-1's claim holds an intended start: the stop (v12)
	// cancels that start with its own version as outcome_version. A cancelled
	// start is no cause.
	t.Run("settle unknown on a never-claimed invocation cancels another's start", func(t *testing.T) {
		f := newBudgetFixture(t)
		run, attempt := f.spendRun(t, "never-claimed", "")
		run.invoke(t, evaluationInvocation("check-1", taskCheckGate("U1", candidateX), "")) // v9
		check := run.claim(t, claimRequest("check-1", "owner-1"))                           // v10
		run.reserve(t, PaidCall{InvocationID: attempt.ID, CallID: "c-1", MaxCents: 10})     // v11
		run.settleUnknown(t, attempt.ID, "c-1")                                             // v12: stop
		cancelled := consoleEffect(check.StartOperationID, "check-1", "start", "cancelled", 10, pointer[int64](12))

		got := readConsoleDetail(t, f, run.id)
		requireStopCause(t, got, ConsoleStopCause{Version: 12,
			Stop: unsafeRecoveryStop("usage of invocation " + attempt.ID + " call c-1 is unknown")})
		requireInvocations(t, got, []ConsoleInvocation{
			consoleInvocation(attempt.ID, "implementer", "", "implementer", 8, implementationDeadline, nil),
			consoleInvocation("check-1", "evaluation", `["task_check","U1","0123456789abcdef0123456789abcdef01234567","a1b2c3d4e5f60718293a4b5c6d7e8f9012345678"]`,
				"tester", 9, evaluationDeadline, revokedClaim, cancelled)})
	})

	// Only blocked/unsafe_recovery runs have a stop cause.
	t.Run("other stops have none", func(t *testing.T) {
		f := newBudgetFixture(t)
		run := f.planningClaimRun(t, "other-stop")
		run.started(t, claimRequest("plan-1", "owner-1"))
		run.stop(t, RunStopRequest{Event: "block", Code: "out_of_scope", Message: "fixture: out of scope"})
		if got := readConsoleDetail(t, f, run.id); got.StopCause != nil || got.State != "blocked" {
			t.Fatalf("stop cause of an out_of_scope stop: %s", consoleJSON(got))
		}
	})
}

// A stop whose transition names evidence: C8 rejects U1's only allowed attempt
// on a failing task check (v9), so the summary names that evidence's result.
func TestConsoleRunDetailStopEvidence(t *testing.T) {
	f := newRunControlFixture(t)
	run := f.implementingRun(t, "stop-evidence", `{"max_task_attempts":1}`)
	attempt := run.begin(t, "U1")
	run.report(t, attempt.ID, candidateX)
	check := run.record(t, taskCheckEvidence("U1", candidateX, "fail", "C1"))
	run.rejectCheck(t, "U1", check.ID)

	got := readConsoleDetail(t, f, run.id)
	if want := "Budget exhausted in implementing: stop code budget_limit on task U1, attempt 1 of 1; evidence " + check.ID +
		" result fail"; got.Summary != want {
		t.Fatalf("summary\n got %q\nwant %q", got.Summary, want)
	}
	if got.StopCause != nil {
		t.Fatalf("stop cause of a budget_limit stop: %s", consoleJSON(got.StopCause))
	}
}

// The requirements heading: "all verified" only when the read model found the
// proof passing and FirstUnverifiedItem found nothing (AllVerified), otherwise
// the first unverified item, with the proof's ID and result next to the counts.
func TestConsoleSummaryRequirements(t *testing.T) {
	head := pointer(finalHead)
	proof := func(result string) *ConsoleProof {
		return &ConsoleProof{EvidenceID: "E13", Result: implementation.EvidenceResult(result), BaseCommit: controlBase, CandidateHead: finalHead}
	}
	// fourVerified is a checklist whose four binding items the proof verifies.
	fourVerified := []ConsoleItemOutcome{outcome("constraint", "N1", "verified", "", "E13"), outcome("decision", "D1", "verified", "", "E13"),
		outcome("scope", "S1", "verified", "", "E13"), outcome("scope", "S2", "verified", "", "E13")}
	for _, tc := range []struct {
		name         string
		requirements ConsoleRequirements
		head         *string
		want         string
	}{
		{"binding items not known", ConsoleRequirements{FirstUnverified: "the binding items (none are known)"}, head, "binding items not known"},
		{"candidate head not yet recorded", ConsoleRequirements{BindingItemsKnown: true, NotVerified: 4, FirstUnverified: `constraint "N1"`}, nil,
			`no final proof: candidate head not yet recorded, 0 verified, 0 mismatch, 4 not verified, first unverified: constraint "N1"`},
		{"no proof for the candidate head", ConsoleRequirements{BindingItemsKnown: true, NotVerified: 4, FirstUnverified: `constraint "N1"`}, head,
			`no final proof for the candidate head, 0 verified, 0 mismatch, 4 not verified, first unverified: constraint "N1"`},
		{"all verified", ConsoleRequirements{BindingItemsKnown: true, Proof: proof("pass"), Items: fourVerified, Verified: 4, AllVerified: true}, head,
			"final proof E13: pass, 4 verified, 0 mismatch, 0 not verified, all verified"},
		{"passing proof, a final check unverified", ConsoleRequirements{BindingItemsKnown: true, Proof: proof("pass"), Items: fourVerified, Verified: 4,
			FirstUnverified: `check "FC-2"`}, head,
			`final proof E13: pass, 4 verified, 0 mismatch, 0 not verified, first unverified: check "FC-2"`},
		{"failed proof", ConsoleRequirements{BindingItemsKnown: true, Proof: proof("fail"), Verified: 2, Mismatch: 1, NotVerified: 1,
			FirstUnverified: `decision "D2"`}, head,
			`final proof E13: fail, 2 verified, 1 mismatch, 1 not verified, first unverified: decision "D2"`},
		{"failed proof verifying every item", ConsoleRequirements{BindingItemsKnown: true, Proof: proof("fail"), Items: fourVerified, Verified: 4}, head,
			"final proof E13: fail, 4 verified, 0 mismatch, 0 not verified, not all verified: the final proof result is not pass"},
		{"unavailable proof verifying every item", ConsoleRequirements{BindingItemsKnown: true, Proof: proof("unavailable"), Items: fourVerified, Verified: 4}, head,
			"final proof E13: unavailable, 4 verified, 0 mismatch, 0 not verified, not all verified: the final proof result is not pass"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := requirementsHeading(tc.requirements, tc.head); got != tc.want {
				t.Fatalf("heading\n got %q\nwant %q", got, tc.want)
			}
			detail := ConsoleRunDetail{State: "running", Phase: "testing", Requirements: tc.requirements, Target: ConsoleTarget{CandidateHead: tc.head},
				Tasks: []ConsoleTask{summaryTask("T1", "done", 1)}}
			if got, want := runSummary(detail), "Testing: 1 of 1 tasks done; "+tc.want+"; no reviewed PR recorded"; got != want {
				t.Fatalf("summary\n got %q\nwant %q", got, want)
			}
		})
	}
}

// The stopped-run sentence names the result of each evidence row the stop's
// transition names (the plan's example), and an unknown code stays verbatim.
func TestConsoleSummaryStopEvidence(t *testing.T) {
	stopTransition := func(evidenceIDs ...string) []ConsoleTransition {
		return []ConsoleTransition{
			{Version: 7, To: controlPosition("running", "testing"), EvidenceIDs: []string{"E6"}},
			{Version: 8, To: controlPosition("blocked", "done"), EvidenceIDs: evidenceIDs},
		}
	}
	evidence := []ConsoleEvidence{{ID: "E6", Result: "pass"}, {ID: "E7", Result: "unavailable"}, {ID: "E8", Result: "fail"}}
	tasks := []ConsoleTask{summaryTask("T1", "done", 1, "a-0"), summaryTask("T2", "blocked", 2, "a-1", "a-2")}
	stop := func(code string) *ConsoleStop {
		return &ConsoleStop{Code: implementation.StopCode(code), Phase: "testing", TaskID: pointer("T2"), AttemptID: pointer("a-2")}
	}
	for _, tc := range []struct {
		name     string
		code     string
		timeline []ConsoleTransition
		want     string
	}{
		{"plan example", "check_unavailable", stopTransition("E7"),
			"Blocked in testing: stop code check_unavailable on task T2, attempt 2 of 3; evidence E7 result unavailable"},
		{"two evidence rows", "check_unavailable", stopTransition("E7", "E8"),
			"Blocked in testing: stop code check_unavailable on task T2, attempt 2 of 3; evidence E7 result unavailable; evidence E8 result fail"},
		{"evidence not in the list", "check_unavailable", stopTransition("E9"),
			"Blocked in testing: stop code check_unavailable on task T2, attempt 2 of 3; evidence E9 result (not recorded)"},
		{"stop names no evidence", "check_unavailable", stopTransition(),
			"Blocked in testing: stop code check_unavailable on task T2, attempt 2 of 3"},
		{"unknown stop code", "future_code", stopTransition("E7"),
			"Blocked in testing: stop code future_code (not a known stop code) on task T2, attempt 2 of 3; evidence E7 result unavailable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			detail := ConsoleRunDetail{State: "blocked", Phase: "done", Stop: stop(tc.code), Tasks: tasks, Timeline: tc.timeline, Evidence: evidence}
			got := runSummary(detail)
			if got != tc.want {
				t.Fatalf("summary\n got %q\nwant %q", got, tc.want)
			}
			if strings.Contains(got, "Succeeded") || strings.Contains(got, "complete") {
				t.Fatalf("summary of a blocked run reads as success: %q", got)
			}
		})
	}
}

// invocationRole reads an evaluation's gate as storedInvocationPhase does,
// through storedGateRule (extracted from storedInvocationPhase in 022b). Both
// are pinned here, with the errors for a gate that is not a gate key or names
// no evidence purpose.
func TestConsoleRunDetailInvocationRole(t *testing.T) {
	for _, tc := range []struct {
		name, gate, phase, role, err string
	}{
		{"task check", gateU1X, "implementing", "tester", ""},
		{"final proof", gateFinalProof, "testing", "tester", ""},
		{"review", gateReview, "reviewing", "reviewer", ""},
		{"not JSON", "not a gate", "", "", `stored invocation gate "not a gate" is not a gate key`},
		{"empty array", "[]", "", "", `stored invocation gate "[]" is not a gate key`},
		{"unknown purpose", `["deploy"]`, "", "", `stored invocation gate "[\"deploy\"]" names no evidence purpose`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			phase, err := storedInvocationPhase(Invocation{Kind: InvocationEvaluation, Gate: tc.gate})
			if string(phase) != tc.phase || errString(err) != tc.err {
				t.Fatalf("storedInvocationPhase: %q, %v; want %q, %q", phase, err, tc.phase, tc.err)
			}
			role, err := invocationRole(InvocationEvaluation, tc.gate)
			if role != tc.role || errString(err) != tc.err {
				t.Fatalf("invocationRole: %q, %v; want %q, %q", role, err, tc.role, tc.err)
			}
		})
	}
	for kind, want := range map[InvocationKind]string{InvocationPlanning: "planner", InvocationImplementer: "implementer"} {
		if role, err := invocationRole(kind, ""); role != want || err != nil {
			t.Fatalf("role of %s: %q, %v; want %q", kind, role, err, want)
		}
	}
	if _, err := invocationRole("deploy", ""); errString(err) != `stored invocation kind "deploy" is not planning, implementer or evaluation` {
		t.Fatalf("unknown kind: %v", err)
	}
}
