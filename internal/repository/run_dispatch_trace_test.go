package repository

import (
	"reflect"
	"testing"
	"time"

	"granja/internal/implementation"
)

// TestReconcileRepository… : the reads the 007d dispatcher adds (TASK-007
// proposal §4, §4a). Expected values are written by hand: the claim time is
// admissionTime in UTC, λ is 30 s, the run deadline is budgetRunDeadline.

// PendingWork.Claimable keeps only the unclaimed invocations Claim's run, phase
// and attempt guards accept: not an implementer invocation whose attempt ended,
// not a planning invocation whose run left planning. PendingWork.ExpiredRuns
// lists the queued or running runs whose deadline the server clock is strictly
// after, with their version.
func TestReconcileRepositoryPendingWork(t *testing.T) {
	f := newBudgetFixture(t)
	planning := f.planningClaimRun(t, "claimable-planning")
	implementing := f.implementingRun(t, "claimable-implementing", "")
	x := implementing.begin(t, "U1")
	implementing.invoke(t, implementerInvocation(x.ID))
	y := implementing.begin(t, "U3")
	implementing.invoke(t, implementerInvocation(y.ID))
	implementing.fail(t, y.ID, AttemptCauseProcessExit) // Y failed; its begun invocation can never be claimed
	left := f.planningRun(t, "claimable-left", taskRequest(taskPlan, ""))
	left.invoke(t, planningInvocation("plan-1"))
	spec := left.record(t, specificationEvidence())
	plan := left.record(t, planEvidence(`{}`, digestOf(taskPlanCanonical)))
	left.acceptPlanning(t, spec.ID, plan.ID) // the run left planning with plan-1 never claimed
	stopped := f.planningClaimRun(t, "claimable-stopped")
	stopped.stop(t, RunStopRequest{Event: "fail", Code: "internal_error", Message: "x"})

	work, err := f.control.PendingWork(admissionContext(t))
	if err != nil {
		t.Fatal(err)
	}
	keys := func(invocations []Invocation) map[string]bool {
		out := map[string]bool{}
		for _, invocation := range invocations {
			out[invocation.RunID+" "+invocation.ID] = true
		}
		return out
	}
	wantUnclaimed := map[string]bool{planning.id + " plan-1": true, implementing.id + " " + x.ID: true,
		implementing.id + " " + y.ID: true, left.id + " plan-1": true}
	if got := keys(work.Unclaimed); !reflect.DeepEqual(got, wantUnclaimed) {
		t.Fatalf("unclaimed:\n got %v\nwant %v", got, wantUnclaimed)
	}
	wantClaimable := map[string]bool{planning.id + " plan-1": true, implementing.id + " " + x.ID: true}
	if got := keys(work.Claimable); !reflect.DeepEqual(got, wantClaimable) {
		t.Fatalf("claimable:\n got %v\nwant %v", got, wantClaimable)
	}
	if len(work.ExpiredRuns) != 0 {
		t.Fatalf("expired runs before any deadline: %+v", work.ExpiredRuns)
	}

	f.now = mustParseTime(t, budgetRunDeadline) // at the deadline: not expired
	work, err = f.control.PendingWork(admissionContext(t))
	if err != nil || len(work.ExpiredRuns) != 0 {
		t.Fatalf("expired runs at the deadline: %+v %v", work, err)
	}
	f.now = mustParseTime(t, budgetRunDeadline).Add(time.Nanosecond)
	work, err = f.control.PendingWork(admissionContext(t))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]int64{planning.id: planning.version, implementing.id: implementing.version, left.id: left.version}
	got := map[string]int64{}
	for _, run := range work.ExpiredRuns {
		got[run.RunID] = run.Version
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("expired runs past the deadline:\n got %v\nwant %v", got, want)
	}
}

// TraceStarts finds everything recorded about a start operation by its ID
// alone: the invocation and its kind, the bound connector, workspace, digest and
// environment, the start and abort states, the run's terminal flag, an
// implementer's own attempt state, the latest claim, and the reserved paid
// calls in (reserved_version, call_id) order. An unknown ID is absent.
func TestReconcileRepositoryTraceStarts(t *testing.T) {
	f := newBudgetFixture(t)
	run, attempt := f.spendRun(t, "trace-implementer", "")
	claim := run.started(t, claimRequest(attempt.ID, "owner-1"))
	run.reserve(t, PaidCall{InvocationID: attempt.ID, CallID: "call-b", MaxCents: 1, ClaimEpoch: claim.Epoch})
	run.reserve(t, PaidCall{InvocationID: attempt.ID, CallID: "call-a", MaxCents: 1, ClaimEpoch: claim.Epoch})
	control, err := run.repo.SettleKnown(admissionContext(t), run.id, attempt.ID, "call-a", 1) // one reservation settled, one left
	run.accept(t, control, err, "settle call-a")
	run.abortInvocation(t, claim.Fence())

	evaluation := f.implementingRun(t, "trace-evaluation", "")
	x := evaluation.begin(t, "U1")
	evaluation.invoke(t, evaluationInvocation(x.ID, taskCheckGate("U1", candidateX), ""))
	evaluationClaim := evaluation.claim(t, claimRequest(x.ID, "owner-2"))
	evaluation.stop(t, RunStopRequest{Event: "fail", Code: "internal_error", Message: "x"})

	traces, err := f.repo(t, admissionDB(t, f.path, false)).TraceStarts(admissionContext(t),
		[]string{claim.StartOperationID, evaluationClaim.StartOperationID, "no-such-operation"})
	if err != nil {
		t.Fatal(err)
	}
	abort, _ := abortOf(t, f.db, run.id, attempt.ID)
	want := map[string]StartTrace{
		claim.StartOperationID: {OperationID: claim.StartOperationID, RunID: run.id, InvocationID: attempt.ID,
			InvocationKind: InvocationImplementer, Connector: dispatchConnector, WorkspaceRef: dispatchWorkspace,
			ManifestSHA256: dispatchManifest, EnvironmentRef: "env-" + attempt.ID, State: implementation.EffectStateSucceeded,
			AbortOperationID: abort.OperationID, AbortState: implementation.EffectStateIntended,
			AttemptState: implementation.AttemptStateActive,
			Claim: ClaimTrace{ClaimID: claim.ClaimID, Owner: "owner-1", Epoch: 1, State: implementation.ClaimStateActive,
				LeaseExpiresAt: mustParseTime(t, claimLeaseExpiry)},
			ReservedCalls: []string{"call-b"}},
		evaluationClaim.StartOperationID: {OperationID: evaluationClaim.StartOperationID, RunID: evaluation.id, InvocationID: x.ID,
			InvocationKind: InvocationEvaluation, Connector: dispatchConnector, WorkspaceRef: dispatchWorkspace,
			ManifestSHA256: dispatchManifest, State: implementation.EffectStateCancelled, RunTerminal: true,
			Claim: ClaimTrace{ClaimID: evaluationClaim.ClaimID, Owner: "owner-2", Epoch: 1, State: implementation.ClaimStateRevoked,
				EndCause: implementation.ClaimRevokedRunStopped, LeaseExpiresAt: mustParseTime(t, claimLeaseExpiry)}},
	}
	if !reflect.DeepEqual(traces, want) {
		t.Fatalf("start traces:\n got %+v\nwant %+v", traces, want)
	}
}
