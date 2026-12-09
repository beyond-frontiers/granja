package repository

import (
	"testing"

	"granja/internal/implementation"
)

// S8 dispatch facts through commands (TASK-007 proposal §4 "Success", D8, slice
// 007e): C15 also needs no active invocation claim and no intended or
// dispatched effect of the run. A reviewer invocation claimed in reviewing
// stays claimed through C13 and C14, so success is reachable only once that
// claim ends.

// reviewerClaimRun is a finalRun in reviewing whose review invocation
// review-1 is claimed by reviewer-owner, its start effect still intended.
func (f *runControlFixture) reviewerClaimRun(t *testing.T, key string) (*finalRun, *DispatchClaim) {
	t.Helper()
	run := f.finalRun(t, key)
	run.advance(t, "reviewing")
	run.invoke(t, evaluationInvocation("review-1", headGate(implementation.EvidencePurposeReview), ""))
	return run, run.claim(t, claimRequest("review-1", "reviewer-owner"))
}

// An active reviewer claim refuses C15 under no_write_authority with every
// other prerequisite recorded, and changes nothing; once the claim ends
// (relay drained) the run succeeds.
func TestClaimSuccessActiveReviewerClaim(t *testing.T) {
	f := newBudgetFixture(t)
	run, claim := f.reviewerClaimRun(t, "reviewer-claim")
	run.dispatch(t, claim.Fence(), claim.StartOperationID)
	run.observe(t, claim.Fence(), claim.StartOperationID, implementation.EffectObservationRunning, "env-review-1")
	run.advance(t, "waiting_for_ci")
	run.settle(t, allSettlements...)
	before := snapshotDispatch(t, f.db, run.id)
	run.requireNotSucceeded(t, "no_write_authority", "active invocation claims: 1")
	requireDispatchUnchanged(t, f.db, run.id, before)

	run.endClaim(t, claim.Fence(), true)
	requireClaimEnded(t, run.taskRun, "process_ended")
	if succeeded := run.succeed(t); succeeded.Position != controlPosition("succeeded", "done") {
		t.Fatalf("run after the claim ended: %+v", succeeded.Position)
	}
}

// An intended or dispatched effect refuses C15 under no_write_authority even
// without an active claim. No command leaves one (EndClaim refuses while an
// effect is unresolved, and a stop makes the run terminal), so a labelled
// direct-SQL fixture ends the reviewer claim with its start still dispatched;
// resolving the start by the same kind of fixture lets the run succeed.
func TestClaimSuccessUnresolvedEffect(t *testing.T) {
	f := newBudgetFixture(t)
	run, claim := f.reviewerClaimRun(t, "unresolved-effect")
	run.dispatch(t, claim.Fence(), claim.StartOperationID)
	run.advance(t, "waiting_for_ci")
	run.settle(t, allSettlements...)
	run.requireNotSucceeded(t, "no_write_authority", "active invocation claims: 1")

	execFixture(t, f.db, `UPDATE implementation_claims SET state = 'ended', end_cause = 'process_ended', ended_version = ?
		WHERE claim_id = ?`, run.version, claim.ClaimID)
	run.requireNotSucceeded(t, "no_write_authority", "intended or dispatched effects: 1")

	execFixture(t, f.db, `UPDATE implementation_effects SET state = 'succeeded', outcome_at = ?, outcome_version = ?
		WHERE operation_id = ?`, claimTime, run.version, claim.StartOperationID)
	if succeeded := run.succeed(t); succeeded.Position != controlPosition("succeeded", "done") {
		t.Fatalf("run after the start resolved: %+v", succeeded.Position)
	}
}

// loadSuccessFacts counts exactly this run's active claims and its intended or
// dispatched effects, through a reviewer claim's whole life: claim (start
// intended), dispatch, running, abort requested, abort dispatched, abort gone,
// claim ended. Another run's active claim and dispatched abort never count.
func TestClaimSuccessFacts(t *testing.T) {
	f := newBudgetFixture(t)
	other, x, otherClaim := f.startedImplementer(t, "other-run", "")
	other.abortInvocation(t, otherClaim.Fence())
	otherAbort, _ := abortOf(t, f.db, other.id, x.ID)
	other.dispatch(t, otherClaim.Fence(), otherAbort.OperationID)

	run, claim := f.reviewerClaimRun(t, "facts")
	requireDispatchFacts := func(step string, activeClaims, unresolvedEffects int) {
		t.Helper()
		facts := loadFactsIn(t, f.db, run.id, nil)
		if facts.ActiveClaims != activeClaims || facts.UnresolvedEffects != unresolvedEffects {
			t.Fatalf("%s: active claims %d, unresolved effects %d; want %d, %d", step,
				facts.ActiveClaims, facts.UnresolvedEffects, activeClaims, unresolvedEffects)
		}
	}
	requireDispatchFacts("claimed, start intended", 1, 1)
	run.dispatch(t, claim.Fence(), claim.StartOperationID)
	requireDispatchFacts("start dispatched", 1, 1)
	run.observe(t, claim.Fence(), claim.StartOperationID, implementation.EffectObservationRunning, "env-review-1")
	requireDispatchFacts("start succeeded", 1, 0)
	run.abortInvocation(t, claim.Fence())
	requireDispatchFacts("abort intended", 1, 1)
	abort, _ := abortOf(t, f.db, run.id, "review-1")
	run.dispatch(t, claim.Fence(), abort.OperationID)
	requireDispatchFacts("abort dispatched", 1, 1)
	run.observe(t, claim.Fence(), abort.OperationID, implementation.EffectObservationGone, "")
	requireDispatchFacts("abort succeeded", 1, 0)
	run.endClaim(t, claim.Fence(), false)
	requireDispatchFacts("claim ended", 0, 0)
	requireClaimEnded(t, run.taskRun, "aborted")

	run.advance(t, "waiting_for_ci")
	run.settle(t, allSettlements...)
	if succeeded := run.succeed(t); succeeded.Position != controlPosition("succeeded", "done") {
		t.Fatalf("run: %+v", succeeded.Position)
	}
	if facts := loadFactsIn(t, f.db, other.id, nil); facts.ActiveClaims != 1 || facts.UnresolvedEffects != 1 {
		t.Fatalf("other run: active claims %d, unresolved effects %d; want 1, 1", facts.ActiveClaims, facts.UnresolvedEffects)
	}
}
