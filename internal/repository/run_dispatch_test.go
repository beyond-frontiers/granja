package repository

import (
	"database/sql"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"granja/internal/implementation"
)

// Claims and effect intents (TASK-007 proposal §2–§4a, slice 007b). Expected
// values are written by hand: the claim time is admissionTime in UTC, the lease
// λ is 30 s, and the run deadline is budgetRunDeadline.
const (
	dispatchConnector = "connector-a"
	dispatchWorkspace = "workspace/fixture"
	dispatchManifest  = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"
	dispatchLease     = 30 * time.Second
	claimTime         = "2026-11-07T07:02:03.456789012Z"
	claimLeaseExpiry  = "2026-11-07T07:02:33.456789012Z"
)

// claimRequest's capacity is far above what any fixture holds; capacity tests set their own.
func claimRequest(invocationID, owner string) ClaimRequest {
	return ClaimRequest{InvocationID: invocationID, Owner: owner, Capacity: 1000, Connector: dispatchConnector,
		WorkspaceRef: dispatchWorkspace, ManifestSHA256: dispatchManifest, Lease: dispatchLease}
}

// claimRow is a claim read with plain SQL.
type claimRow struct {
	ClaimID, InvocationID string
	Epoch                 int64
	Owner, State          string
	EndCause              sql.NullString
	ClaimedAt             string
	RenewedAt             sql.NullString
	LeaseExpiresAt        string
	ClaimedVersion        int64
	EndedVersion          sql.NullInt64
}

func readClaims(t *testing.T, db *sql.DB, runID string) []claimRow {
	t.Helper()
	rows, err := db.QueryContext(admissionContext(t), `SELECT claim_id, invocation_id, epoch, owner, state, end_cause,
		claimed_at, renewed_at, lease_expires_at, claimed_version, ended_version
		FROM implementation_claims WHERE run_id = ? ORDER BY claimed_version, epoch`, runID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []claimRow
	for rows.Next() {
		var c claimRow
		if err := rows.Scan(&c.ClaimID, &c.InvocationID, &c.Epoch, &c.Owner, &c.State, &c.EndCause, &c.ClaimedAt,
			&c.RenewedAt, &c.LeaseExpiresAt, &c.ClaimedVersion, &c.EndedVersion); err != nil {
			t.Fatal(err)
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// effectRow is an effect read with plain SQL.
type effectRow struct {
	OperationID, InvocationID, ClaimID, Kind string
	ManifestSHA256                           sql.NullString
	State, Connector                         string
	WorkspaceRef, EnvironmentRef             sql.NullString
	IntendedVersion                          int64
	DispatchedAt, OutcomeAt                  sql.NullString
	OutcomeVersion                           sql.NullInt64
	OutcomeDetail                            sql.NullString
}

const effectColumns = `operation_id, invocation_id, claim_id, kind, manifest_sha256, state, connector, workspace_ref,
	environment_ref, intended_version, dispatched_at, outcome_at, outcome_version, outcome_detail`

func scanEffectRows(t *testing.T, rows *sql.Rows) []effectRow {
	t.Helper()
	defer rows.Close()
	var out []effectRow
	for rows.Next() {
		var e effectRow
		if err := rows.Scan(&e.OperationID, &e.InvocationID, &e.ClaimID, &e.Kind, &e.ManifestSHA256, &e.State, &e.Connector,
			&e.WorkspaceRef, &e.EnvironmentRef, &e.IntendedVersion, &e.DispatchedAt, &e.OutcomeAt, &e.OutcomeVersion,
			&e.OutcomeDetail); err != nil {
			t.Fatal(err)
		}
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// readEffects lists a run's effects, each invocation's start before its abort.
func readEffects(t *testing.T, db *sql.DB, runID string) []effectRow {
	t.Helper()
	rows, err := db.QueryContext(admissionContext(t), `SELECT `+effectColumns+` FROM implementation_effects
		WHERE run_id = ? ORDER BY intended_version, kind = 'abort'`, runID)
	if err != nil {
		t.Fatal(err)
	}
	return scanEffectRows(t, rows)
}

func effectByOperation(t *testing.T, db *sql.DB, operationID string) effectRow {
	t.Helper()
	rows, err := db.QueryContext(admissionContext(t), `SELECT `+effectColumns+` FROM implementation_effects WHERE operation_id = ?`, operationID)
	if err != nil {
		t.Fatal(err)
	}
	effects := scanEffectRows(t, rows)
	if len(effects) != 1 {
		t.Fatalf("effect %s: %d rows", operationID, len(effects))
	}
	return effects[0]
}

// abortOf is the abort effect of an invocation; ok is false when it has none.
func abortOf(t *testing.T, db *sql.DB, runID, invocationID string) (effectRow, bool) {
	t.Helper()
	for _, effect := range readEffects(t, db, runID) {
		if effect.InvocationID == invocationID && effect.Kind == "abort" {
			return effect, true
		}
	}
	return effectRow{}, false
}

// dispatchSnapshot is everything a refused dispatch command must leave as it was.
type dispatchSnapshot struct {
	Run     runSnapshot
	Claims  []claimRow
	Effects []effectRow
}

func snapshotDispatch(t *testing.T, db *sql.DB, runID string) dispatchSnapshot {
	t.Helper()
	return dispatchSnapshot{snapshotRun(t, db, runID), readClaims(t, db, runID), readEffects(t, db, runID)}
}

func requireDispatchUnchanged(t *testing.T, db *sql.DB, runID string, before dispatchSnapshot) {
	t.Helper()
	if after := snapshotDispatch(t, db, runID); !reflect.DeepEqual(after, before) {
		t.Fatalf("refused command changed stored state:\nbefore %+v\nafter  %+v", before, after)
	}
}

// requireDispatchRefused requires err to match want (errors.Is) and the run, its
// claims and its effects to be unchanged.
func (r *taskRun) requireDispatchRefused(t *testing.T, before dispatchSnapshot, err error, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("want %v; got %v", want, err)
	}
	requireDispatchUnchanged(t, r.f.db, r.id, before)
}

func (r *taskRun) claim(t *testing.T, request ClaimRequest) *DispatchClaim {
	t.Helper()
	control, claim, err := r.repo.Claim(admissionContext(t), r.id, request)
	r.accept(t, control, err, "claim "+request.InvocationID)
	if claim == nil || claim.RunID != r.id || claim.InvocationID != request.InvocationID || claim.Owner != request.Owner {
		t.Fatalf("claim %s: %+v", request.InvocationID, claim)
	}
	return claim
}

func (r *taskRun) takeOver(t *testing.T, invocationID, owner string) *DispatchClaim {
	t.Helper()
	control, claim, err := r.repo.TakeOverClaim(admissionContext(t), r.id, invocationID, owner, dispatchLease)
	r.accept(t, control, err, "take over "+invocationID)
	if claim == nil || claim.Owner != owner {
		t.Fatalf("takeover %s: %+v", invocationID, claim)
	}
	return claim
}

func (r *taskRun) dispatch(t *testing.T, fence ClaimFence, operationID string) {
	t.Helper()
	control, err := r.repo.RecordDispatch(admissionContext(t), fence, operationID)
	r.accept(t, control, err, "dispatch "+operationID)
}

func (r *taskRun) observe(t *testing.T, fence ClaimFence, operationID string, observation implementation.EffectObservation, environmentRef string) *RunControl {
	t.Helper()
	control, err := r.repo.RecordEffectOutcome(admissionContext(t), fence, operationID, observation, environmentRef)
	r.accept(t, control, err, "outcome "+string(observation)+" of "+operationID)
	return control
}

func (r *taskRun) abortInvocation(t *testing.T, fence ClaimFence) {
	t.Helper()
	control, err := r.repo.AbortInvocation(admissionContext(t), fence)
	r.accept(t, control, err, "abort "+fence.InvocationID)
}

func (r *taskRun) endClaim(t *testing.T, fence ClaimFence, relayDrained bool) {
	t.Helper()
	control, err := r.repo.EndClaim(admissionContext(t), fence, relayDrained)
	r.accept(t, control, err, "end claim "+fence.InvocationID)
}

// started claims an invocation and records its start running: claim, dispatch, outcome.
func (r *taskRun) started(t *testing.T, request ClaimRequest) *DispatchClaim {
	t.Helper()
	claim := r.claim(t, request)
	r.dispatch(t, claim.Fence(), claim.StartOperationID)
	r.observe(t, claim.Fence(), claim.StartOperationID, implementation.EffectObservationRunning, "env-"+request.InvocationID)
	return claim
}

// planningClaimRun is a running/planning run with planning invocation plan-1 begun.
func (f *runControlFixture) planningClaimRun(t *testing.T, key string) *taskRun {
	t.Helper()
	run := f.planningRun(t, key, taskRequest(taskPlan, ""))
	run.invoke(t, planningInvocation("plan-1"))
	return run
}

func (r *taskRun) claimOf(t *testing.T, epoch int64) claimRow {
	t.Helper()
	for _, claim := range readClaims(t, r.f.db, r.id) {
		if claim.Epoch == epoch {
			return claim
		}
	}
	t.Fatalf("no claim at epoch %d", epoch)
	return claimRow{}
}

// Claim records the claim and the start intent in one commit: epoch 1, the
// owner, claimed_at and the lease from the server clock, and a start effect
// intended with a fresh operation ID, the dispatcher's connector, the launch
// source's workspace reference and the manifest digest.
func TestClaimRecordsIntent(t *testing.T) {
	f := newBudgetFixture(t)
	run, attempt := f.spendRun(t, "records", "")
	claim := run.claim(t, claimRequest(attempt.ID, "owner-1"))
	if _, err := uuid.Parse(claim.ClaimID); err != nil {
		t.Fatalf("claim ID %q: %v", claim.ClaimID, err)
	}
	if _, err := uuid.Parse(claim.StartOperationID); err != nil || claim.StartOperationID == claim.ClaimID {
		t.Fatalf("start operation ID %q (claim %q): %v", claim.StartOperationID, claim.ClaimID, err)
	}
	wantClaim := DispatchClaim{ClaimID: claim.ClaimID, RunID: run.id, InvocationID: attempt.ID, Owner: "owner-1", Epoch: 1,
		LeaseExpiresAt: mustParseTime(t, claimLeaseExpiry), StartOperationID: claim.StartOperationID}
	if !reflect.DeepEqual(*claim, wantClaim) {
		t.Fatalf("returned claim:\n got %+v\nwant %+v", *claim, wantClaim)
	}
	if fence := claim.Fence(); fence != (ClaimFence{RunID: run.id, InvocationID: attempt.ID, Owner: "owner-1", Epoch: 1}) {
		t.Fatalf("fence: %+v", fence)
	}
	wantRows := []claimRow{{ClaimID: claim.ClaimID, InvocationID: attempt.ID, Epoch: 1, Owner: "owner-1", State: "active",
		ClaimedAt: claimTime, LeaseExpiresAt: claimLeaseExpiry, ClaimedVersion: run.version}}
	if got := readClaims(t, f.db, run.id); !reflect.DeepEqual(got, wantRows) {
		t.Fatalf("claims:\n got %+v\nwant %+v", got, wantRows)
	}
	wantEffects := []effectRow{{OperationID: claim.StartOperationID, InvocationID: attempt.ID, ClaimID: claim.ClaimID, Kind: "start",
		ManifestSHA256: nullText(dispatchManifest), State: "intended", Connector: dispatchConnector,
		WorkspaceRef: nullText(dispatchWorkspace), IntendedVersion: run.version}}
	if got := readEffects(t, f.db, run.id); !reflect.DeepEqual(got, wantEffects) {
		t.Fatalf("effects:\n got %+v\nwant %+v", got, wantEffects)
	}
	requireTransition(t, lastTransition(t, f.db, run.id), "Claim", "claim_begun", "running/implementing", "running/implementing", "U1", attempt.ID)

	planning := f.planningClaimRun(t, "records-planning")
	planned := planning.claim(t, claimRequest("plan-1", "owner-1"))
	requireTransition(t, lastTransition(t, f.db, planning.id), "Claim", "claim_begun", "running/planning", "running/planning", "", "")
	if effect := effectByOperation(t, f.db, planned.StartOperationID); effect.Kind != "start" || effect.State != "intended" {
		t.Fatalf("planning start effect: %+v", effect)
	}
}

func mustParseTime(t *testing.T, value string) time.Time {
	t.Helper()
	parsed, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		t.Fatal(err)
	}
	return parsed
}

// A malformed claim request is refused before the transaction; nothing is written.
func TestClaimRequestValidation(t *testing.T) {
	f := newBudgetFixture(t)
	run := f.planningClaimRun(t, "validation")
	cases := []struct {
		name   string
		change func(*ClaimRequest)
		want   error
	}{
		{"no invocation", func(r *ClaimRequest) { r.InvocationID = " " }, ErrInvalidClaim},
		{"no owner", func(r *ClaimRequest) { r.Owner = "" }, ErrInvalidClaim},
		{"no connector", func(r *ClaimRequest) { r.Connector = "" }, ErrInvalidClaim},
		{"manifest digest not lowercase hex SHA-256", func(r *ClaimRequest) { r.ManifestSHA256 = strings.ToUpper(dispatchManifest) }, ErrInvalidClaim},
		{"manifest digest too short", func(r *ClaimRequest) { r.ManifestSHA256 = dispatchManifest[:63] }, ErrInvalidClaim},
		{"no lease", func(r *ClaimRequest) { r.Lease = 0 }, ErrInvalidClaim},
		{"capacity 0", func(r *ClaimRequest) { r.Capacity = 0 }, implementation.ErrInvalidCapacity},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			request := claimRequest("plan-1", "owner-1")
			c.change(&request)
			before := snapshotDispatch(t, f.db, run.id)
			control, claim, err := run.repo.Claim(admissionContext(t), run.id, request)
			if control != nil || claim != nil {
				t.Fatalf("refused claim returned %+v %+v", control, claim)
			}
			run.requireDispatchRefused(t, before, err, c.want)
		})
	}
}

// Claim's guards, each refusing with nothing written ("wait unclaimed").
func TestClaimGuards(t *testing.T) {
	f := newBudgetFixture(t)
	refuse := func(t *testing.T, run *taskRun, request ClaimRequest, want error) {
		t.Helper()
		before := snapshotDispatch(t, run.f.db, run.id)
		control, claim, err := run.repo.Claim(admissionContext(t), run.id, request)
		if control != nil || claim != nil {
			t.Fatalf("refused claim returned %+v %+v", control, claim)
		}
		run.requireDispatchRefused(t, before, err, want)
	}

	t.Run("queued run", func(t *testing.T) {
		run := &taskRun{f: f, repo: f.control, id: f.admit(t, "guard-queued", taskRequest(taskPlan, "")), version: 1}
		refuse(t, run, claimRequest("plan-1", "owner-1"), implementation.ErrIllegalTransition)
	})
	t.Run("invocation not begun", func(t *testing.T) {
		run := f.planningClaimRun(t, "guard-unknown")
		refuse(t, run, claimRequest("plan-9", "owner-1"), ErrInvocationNotFound)
	})
	t.Run("run left the invocation's phase", func(t *testing.T) {
		run := f.planningClaimRun(t, "guard-phase")
		spec := run.record(t, specificationEvidence())
		run.acceptPlanning(t, spec.ID, run.record(t, planEvidence(`{}`, digestOf(taskPlanCanonical))).ID)
		refuse(t, run, claimRequest("plan-1", "owner-1"), implementation.ErrIllegalTransition)
	})
	t.Run("past the run deadline", func(t *testing.T) {
		g := newBudgetFixture(t)
		run := g.planningClaimRun(t, "guard-deadline")
		g.now = mustParseTime(t, budgetRunDeadline).Add(time.Nanosecond)
		before := snapshotDispatch(t, g.db, run.id)
		_, _, err := run.repo.Claim(admissionContext(t), run.id, claimRequest("plan-1", "owner-1"))
		run.requireDispatchRefused(t, before, err, ErrRunDeadlinePassed)
		g.now = mustParseTime(t, budgetRunDeadline) // at the deadline the claim is still accepted
		run.claim(t, claimRequest("plan-1", "owner-1"))
	})
	t.Run("implementer attempt not active", func(t *testing.T) {
		run, attempt := f.spendRun(t, "guard-attempt", "")
		run.fail(t, attempt.ID, AttemptCauseProcessExit)
		refuse(t, run, claimRequest(attempt.ID, "owner-1"), ErrAttemptNotActive)
	})
	t.Run("invocation already claimed", func(t *testing.T) {
		run := f.planningClaimRun(t, "guard-claimed")
		claim := run.started(t, claimRequest("plan-1", "owner-1"))
		refuse(t, run, claimRequest("plan-1", "owner-2"), ErrInvocationClaimed)
		run.endClaim(t, claim.Fence(), true)
		refuse(t, run, claimRequest("plan-1", "owner-2"), ErrInvocationClaimed)
	})
	t.Run("run busy", func(t *testing.T) {
		run := f.planningClaimRun(t, "guard-busy")
		run.invoke(t, planningInvocation("plan-2"))
		run.claim(t, claimRequest("plan-1", "owner-1"))
		refuse(t, run, claimRequest("plan-2", "owner-2"), implementation.ErrRunBusy)
	})
	t.Run("factory at capacity", func(t *testing.T) {
		g := newBudgetFixture(t)
		busy := g.planningClaimRun(t, "guard-capacity-a")
		waiting := g.planningClaimRun(t, "guard-capacity-b")
		request := claimRequest("plan-1", "owner-1")
		request.Capacity = 1
		busy.claim(t, request)
		refuse(t, waiting, request, implementation.ErrFactoryAtCapacity)
		request.Capacity = 2
		waiting.claim(t, request)
	})
	t.Run("terminal run", func(t *testing.T) {
		run := f.planningClaimRun(t, "guard-terminal")
		run.stop(t, RunStopRequest{Event: "block", Code: "out_of_scope", Message: "x"})
		refuse(t, run, claimRequest("plan-1", "owner-1"), implementation.ErrTerminal)
	})
}

// RenewClaim moves the lease in its own writer transaction: no version, no
// transition, no updated_at change. A lease is still valid at the instant it
// expires; a renewal after that, or with another owner or epoch, is refused.
func TestClaimLeaseRenewal(t *testing.T) {
	f := newBudgetFixture(t)
	run := f.planningClaimRun(t, "renew")
	claim := run.claim(t, claimRequest("plan-1", "owner-1"))
	renew := func(at, wantRenewed, wantExpiry string) {
		t.Helper()
		f.now = mustParseTime(t, at)
		before := snapshotDispatch(t, f.db, run.id)
		renewed, err := run.repo.RenewClaim(admissionContext(t), claim.Fence(), dispatchLease)
		if err != nil || renewed == nil {
			t.Fatalf("renew at %s: %+v %v", at, renewed, err)
		}
		if !renewed.LeaseExpiresAt.Equal(mustParseTime(t, wantExpiry)) || renewed.Epoch != 1 || renewed.ClaimID != claim.ClaimID ||
			renewed.StartOperationID != claim.StartOperationID {
			t.Fatalf("renewed claim: %+v", renewed)
		}
		want := before
		want.Claims = append([]claimRow{}, before.Claims...)
		want.Claims[0].RenewedAt, want.Claims[0].LeaseExpiresAt = nullText(wantRenewed), wantExpiry
		if after := snapshotDispatch(t, f.db, run.id); !reflect.DeepEqual(after, want) {
			t.Fatalf("renewal changed more than the lease:\nbefore %+v\nafter  %+v", before, after)
		}
	}
	renew("2026-11-07T07:02:13.456789012Z", "2026-11-07T07:02:13.456789012Z", "2026-11-07T07:02:43.456789012Z")
	renew("2026-11-07T07:02:43.456789012Z", "2026-11-07T07:02:43.456789012Z", "2026-11-07T07:03:13.456789012Z") // exactly at expiry

	before := snapshotDispatch(t, f.db, run.id)
	for _, fence := range []ClaimFence{
		{RunID: run.id, InvocationID: "plan-1", Owner: "owner-2", Epoch: 1},
		{RunID: run.id, InvocationID: "plan-1", Owner: "owner-1", Epoch: 2},
		{RunID: run.id, InvocationID: "plan-2", Owner: "owner-1", Epoch: 1},
	} {
		_, err := run.repo.RenewClaim(admissionContext(t), fence, dispatchLease)
		run.requireDispatchRefused(t, before, err, implementation.ErrStaleClaim)
	}
	_, err := run.repo.RenewClaim(admissionContext(t), claim.Fence(), 0)
	run.requireDispatchRefused(t, before, err, ErrInvalidClaim)

	f.now = mustParseTime(t, "2026-11-07T07:03:13.456789013Z") // 1 ns past the lease
	_, err = run.repo.RenewClaim(admissionContext(t), claim.Fence(), dispatchLease)
	run.requireDispatchRefused(t, before, err, ErrLeaseExpired)
}

// RenewClaim is accepted past the run deadline (proposal §6): only the lease
// bounds it.
func TestClaimLeaseRenewalPastRunDeadline(t *testing.T) {
	f := newBudgetFixture(t)
	run := f.planningClaimRun(t, "renew-past-deadline")
	f.now = mustParseTime(t, budgetRunDeadline) // the last instant a claim is accepted
	claim := run.claim(t, claimRequest("plan-1", "owner-1"))
	f.now = f.now.Add(time.Second) // past the run deadline, inside the lease
	before := snapshotDispatch(t, f.db, run.id)
	renewed, err := run.repo.RenewClaim(admissionContext(t), claim.Fence(), dispatchLease)
	if err != nil || renewed == nil || !renewed.LeaseExpiresAt.Equal(f.now.Add(dispatchLease)) {
		t.Fatalf("renew past the run deadline: %+v %v", renewed, err)
	}
	want := before
	want.Claims = append([]claimRow{}, before.Claims...)
	want.Claims[0].RenewedAt, want.Claims[0].LeaseExpiresAt = nullText(formatTime(f.now)), formatTime(f.now.Add(dispatchLease))
	if after := snapshotDispatch(t, f.db, run.id); !reflect.DeepEqual(after, want) {
		t.Fatalf("renewal changed more than the lease:\nbefore %+v\nafter  %+v", before, after)
	}
}

// TakeOverClaim is legal only after expiry and with no reserved paid call. It
// revokes the old claim taken_over and inserts epoch+1 on the same invocation,
// with its own claimed_at; the start effect and its operation ID are unchanged.
// The old epoch's effect writes are then refused, and the new owner drives the
// start the old claim created.
func TestClaimTakeOver(t *testing.T) {
	f := newBudgetFixture(t)
	run, attempt := f.spendRun(t, "takeover", "")
	first := run.claim(t, claimRequest(attempt.ID, "owner-1"))

	before := snapshotDispatch(t, f.db, run.id)
	_, _, err := run.repo.TakeOverClaim(admissionContext(t), run.id, attempt.ID, "owner-2", dispatchLease)
	run.requireDispatchRefused(t, before, err, ErrLeaseNotExpired)
	f.now = mustParseTime(t, claimLeaseExpiry) // at expiry the lease still holds
	_, _, err = run.repo.TakeOverClaim(admissionContext(t), run.id, attempt.ID, "owner-2", dispatchLease)
	run.requireDispatchRefused(t, before, err, ErrLeaseNotExpired)

	run.reserve(t, PaidCall{InvocationID: attempt.ID, CallID: "call-1", MaxCents: 10, ClaimEpoch: first.Epoch})
	f.now = mustParseTime(t, "2026-11-07T07:02:40.456789012Z") // past the lease
	before = snapshotDispatch(t, f.db, run.id)
	_, _, err = run.repo.TakeOverClaim(admissionContext(t), run.id, attempt.ID, "owner-2", dispatchLease)
	run.requireDispatchRefused(t, before, err, implementation.ErrCallsOutstanding)
	run.settleKnown(t, attempt.ID, "call-1", 3)
	_, _, err = run.repo.TakeOverClaim(admissionContext(t), run.id, attempt.ID, "", dispatchLease)
	if !errors.Is(err, ErrInvalidClaim) {
		t.Fatalf("takeover without an owner: %v", err)
	}

	second := run.takeOver(t, attempt.ID, "owner-2")
	if second.Epoch != 2 || second.ClaimID == first.ClaimID || second.StartOperationID != first.StartOperationID ||
		!second.LeaseExpiresAt.Equal(mustParseTime(t, "2026-11-07T07:03:10.456789012Z")) {
		t.Fatalf("takeover claim: %+v (first %+v)", second, first)
	}
	wantClaims := []claimRow{
		{ClaimID: first.ClaimID, InvocationID: attempt.ID, Epoch: 1, Owner: "owner-1", State: "revoked", EndCause: nullText("taken_over"),
			ClaimedAt: claimTime, LeaseExpiresAt: claimLeaseExpiry, ClaimedVersion: run.version - 3, EndedVersion: sql.NullInt64{Int64: run.version, Valid: true}},
		{ClaimID: second.ClaimID, InvocationID: attempt.ID, Epoch: 2, Owner: "owner-2", State: "active",
			ClaimedAt: "2026-11-07T07:02:40.456789012Z", LeaseExpiresAt: "2026-11-07T07:03:10.456789012Z", ClaimedVersion: run.version},
	}
	if got := readClaims(t, f.db, run.id); !reflect.DeepEqual(got, wantClaims) {
		t.Fatalf("claims after takeover:\n got %+v\nwant %+v", got, wantClaims)
	}
	requireTransition(t, lastTransition(t, f.db, run.id), "TakeOverClaim", "claim_taken_over", "running/implementing", "running/implementing", "U1", attempt.ID)
	if start := effectByOperation(t, f.db, first.StartOperationID); start.ClaimID != first.ClaimID || start.State != "intended" {
		t.Fatalf("start effect after takeover: %+v", start)
	}

	stale := first.Fence()
	before = snapshotDispatch(t, f.db, run.id)
	for name, write := range map[string]func() error{
		"RecordDispatch": func() error {
			_, err := run.repo.RecordDispatch(admissionContext(t), stale, first.StartOperationID)
			return err
		},
		"RecordEffectOutcome": func() error {
			_, err := run.repo.RecordEffectOutcome(admissionContext(t), stale, first.StartOperationID, implementation.EffectObservationRunning, "")
			return err
		},
		"AbortInvocation": func() error { _, err := run.repo.AbortInvocation(admissionContext(t), stale); return err },
		"EndClaim":        func() error { _, err := run.repo.EndClaim(admissionContext(t), stale, true); return err },
		"RenewClaim":      func() error { _, err := run.repo.RenewClaim(admissionContext(t), stale, dispatchLease); return err },
	} {
		if err := write(); !errors.Is(err, implementation.ErrStaleClaim) {
			t.Fatalf("epoch-1 %s: want ErrStaleClaim, got %v", name, err)
		}
		requireDispatchUnchanged(t, f.db, run.id, before)
	}

	run.dispatch(t, second.Fence(), first.StartOperationID)
	run.observe(t, second.Fence(), first.StartOperationID, implementation.EffectObservationRunning, "env-7")
	start := effectByOperation(t, f.db, first.StartOperationID)
	if start.State != "succeeded" || start.ClaimID != first.ClaimID || start.EnvironmentRef != nullText("env-7") {
		t.Fatalf("start driven by epoch 2: %+v", start)
	}
	// An owner whose lease expired takes over its own claim.
	f.now = mustParseTime(t, "2026-11-07T07:04:00Z")
	if third := run.takeOver(t, attempt.ID, "owner-2"); third.Epoch != 3 {
		t.Fatalf("own takeover: %+v", third)
	}
}

// EndClaim's guards, in order: a reserved paid call, an unresolved effect, an
// active implementer attempt (C6 before EndClaim), then the end-cause
// precedence, which refuses when no rule applies.
func TestClaimEndClaim(t *testing.T) {
	f := newBudgetFixture(t)

	t.Run("process ended after the report", func(t *testing.T) {
		run, attempt := f.spendRun(t, "end-reported", "")
		claim := run.started(t, claimRequest(attempt.ID, "owner-1"))
		run.reserve(t, PaidCall{InvocationID: attempt.ID, CallID: "call-1", MaxCents: 10, ClaimEpoch: claim.Epoch})
		before := snapshotDispatch(t, f.db, run.id)
		_, err := run.repo.EndClaim(admissionContext(t), claim.Fence(), true)
		run.requireDispatchRefused(t, before, err, implementation.ErrCallsOutstanding)
		run.settleKnown(t, attempt.ID, "call-1", 4)

		before = snapshotDispatch(t, f.db, run.id)
		_, err = run.repo.EndClaim(admissionContext(t), claim.Fence(), true)
		run.requireDispatchRefused(t, before, err, implementation.ErrAttemptStillActive)

		run.report(t, attempt.ID, candidateX)
		before = snapshotDispatch(t, f.db, run.id)
		_, err = run.repo.EndClaim(admissionContext(t), claim.Fence(), false)
		run.requireDispatchRefused(t, before, err, implementation.ErrInvocationNotEnded)
		_, err = run.repo.EndClaim(admissionContext(t), ClaimFence{RunID: run.id, InvocationID: attempt.ID, Owner: "owner-2", Epoch: 1}, true)
		run.requireDispatchRefused(t, before, err, implementation.ErrStaleClaim)

		run.endClaim(t, claim.Fence(), true)
		requireClaimEnded(t, run, "process_ended")
		requireTransition(t, lastTransition(t, f.db, run.id), "EndClaim", "claim_ended", "running/implementing", "running/implementing", "U1", attempt.ID)
		before = snapshotDispatch(t, f.db, run.id)
		_, err = run.repo.EndClaim(admissionContext(t), claim.Fence(), true)
		run.requireDispatchRefused(t, before, err, implementation.ErrStaleClaim)
	})

	t.Run("unresolved effects", func(t *testing.T) {
		run := f.planningClaimRun(t, "end-unresolved")
		claim := run.claim(t, claimRequest("plan-1", "owner-1"))
		before := snapshotDispatch(t, f.db, run.id)
		_, err := run.repo.EndClaim(admissionContext(t), claim.Fence(), true)
		run.requireDispatchRefused(t, before, err, implementation.ErrEffectsUnresolved)
		run.dispatch(t, claim.Fence(), claim.StartOperationID)
		before = snapshotDispatch(t, f.db, run.id)
		_, err = run.repo.EndClaim(admissionContext(t), claim.Fence(), true)
		run.requireDispatchRefused(t, before, err, implementation.ErrEffectsUnresolved)
		run.observe(t, claim.Fence(), claim.StartOperationID, implementation.EffectObservationRunning, "")
		run.abortInvocation(t, claim.Fence())
		before = snapshotDispatch(t, f.db, run.id)
		_, err = run.repo.EndClaim(admissionContext(t), claim.Fence(), true)
		run.requireDispatchRefused(t, before, err, implementation.ErrEffectsUnresolved)
	})

	t.Run("start failed", func(t *testing.T) {
		run, attempt := f.spendRun(t, "end-start-failed", "")
		claim := run.claim(t, claimRequest(attempt.ID, "owner-1"))
		run.dispatch(t, claim.Fence(), claim.StartOperationID)
		run.observe(t, claim.Fence(), claim.StartOperationID, implementation.EffectObservationRefused, "")
		before := snapshotDispatch(t, f.db, run.id)
		_, err := run.repo.EndClaim(admissionContext(t), claim.Fence(), false)
		run.requireDispatchRefused(t, before, err, implementation.ErrAttemptStillActive)
		run.fail(t, attempt.ID, AttemptCauseProcessExit)
		run.endClaim(t, claim.Fence(), false)
		requireClaimEnded(t, run, "start_failed")
	})

	t.Run("aborted after a confirmed kill", func(t *testing.T) {
		run, attempt := f.spendRun(t, "end-aborted", "")
		claim := run.started(t, claimRequest(attempt.ID, "owner-1"))
		run.abortInvocation(t, claim.Fence())
		abort, _ := abortOf(t, f.db, run.id, attempt.ID)
		run.dispatch(t, claim.Fence(), abort.OperationID)
		run.observe(t, claim.Fence(), abort.OperationID, implementation.EffectObservationGone, "")
		run.fail(t, attempt.ID, AttemptCauseTimeout)
		run.endClaim(t, claim.Fence(), false)
		requireClaimEnded(t, run, "aborted")
	})

	t.Run("aborted before dispatch", func(t *testing.T) {
		run, attempt := f.spendRun(t, "end-cancelled", "")
		claim := run.claim(t, claimRequest(attempt.ID, "owner-1"))
		run.abortInvocation(t, claim.Fence())
		run.fail(t, attempt.ID, AttemptCauseTimeout)
		run.endClaim(t, claim.Fence(), false)
		requireClaimEnded(t, run, "aborted")
	})
}

// requireClaimEnded requires the run's only claim to have ended with cause at the
// run's current version.
func requireClaimEnded(t *testing.T, run *taskRun, cause string) {
	t.Helper()
	claims := readClaims(t, run.f.db, run.id)
	last := claims[len(claims)-1]
	if last.State != "ended" || last.EndCause != nullText(cause) || last.EndedVersion != (sql.NullInt64{Int64: run.version, Valid: true}) {
		t.Fatalf("claim end: want ended/%s at %d; got %+v", cause, run.version, last)
	}
}

// A planning or evaluation claim reads no attempt: a planning claim ends, and an
// evaluation claim whose ID equals active attempt X's ends while X stays active.
func TestClaimEndClaimNonImplementer(t *testing.T) {
	f := newBudgetFixture(t)
	t.Run("planning", func(t *testing.T) {
		run := f.planningClaimRun(t, "end-planning")
		claim := run.started(t, claimRequest("plan-1", "owner-1"))
		run.endClaim(t, claim.Fence(), true)
		requireClaimEnded(t, run, "process_ended")
		requireTransition(t, lastTransition(t, f.db, run.id), "EndClaim", "claim_ended", "running/planning", "running/planning", "", "")
	})
	t.Run("evaluation with an attempt's ID", func(t *testing.T) {
		run := f.implementingRun(t, "end-evaluation", "")
		x := run.begin(t, "U1")
		run.invoke(t, evaluationInvocation(x.ID, taskCheckGate("U1", candidateX), ""))
		claim := run.started(t, claimRequest(x.ID, "owner-1"))
		run.endClaim(t, claim.Fence(), true)
		requireClaimEnded(t, run, "process_ended")
		if attempt := storedAttemptByID(t, f.db, run.id, x.ID); attempt.State != "active" {
			t.Fatalf("attempt X after the evaluation claim ended: %+v", attempt)
		}
		requireTransition(t, lastTransition(t, f.db, run.id), "EndClaim", "claim_ended", "running/implementing", "running/implementing", "", "")
	})
}

// AbortInvocation before dispatch cancels the start (no abort row: nothing was
// sent); afterwards it creates an abort intent bound to the start's connector.
// A second abort, or one for a cancelled or failed start, is refused with
// nothing written.
func TestClaimAbortInvocation(t *testing.T) {
	f := newBudgetFixture(t)
	request := claimRequest("plan-1", "owner-1")
	request.Connector = "connector-abort"

	t.Run("before dispatch cancels the start", func(t *testing.T) {
		run := f.planningClaimRun(t, "abort-intended")
		claim := run.claim(t, request)
		run.abortInvocation(t, claim.Fence())
		requireTransition(t, lastTransition(t, f.db, run.id), "AbortInvocation", "abort_requested", "running/planning", "running/planning", "", "")
		effects := readEffects(t, f.db, run.id)
		want := effectRow{OperationID: claim.StartOperationID, InvocationID: "plan-1", ClaimID: claim.ClaimID, Kind: "start",
			ManifestSHA256: nullText(dispatchManifest), State: "cancelled", Connector: "connector-abort", WorkspaceRef: nullText(dispatchWorkspace),
			IntendedVersion: run.version - 1, OutcomeAt: nullText(claimTime), OutcomeVersion: sql.NullInt64{Int64: run.version, Valid: true},
			OutcomeDetail: nullText("cancel")}
		if !reflect.DeepEqual(effects, []effectRow{want}) {
			t.Fatalf("effects:\n got %+v\nwant %+v", effects, []effectRow{want})
		}
		requireAbortRefused(t, run, claim)
	})

	// One clock reading per commit: a clock that moves on every reading still
	// records the cancelled start at the transition's time, as a stop does.
	t.Run("cancel recorded at the commit time", func(t *testing.T) {
		run := f.planningClaimRun(t, "abort-commit-time")
		claim := run.claim(t, request)
		reading := f.now
		ticking, err := NewRunControlRepository(f.db, func() time.Time {
			reading = reading.Add(time.Second)
			return reading
		})
		if err != nil {
			t.Fatal(err)
		}
		run.repo = ticking
		run.abortInvocation(t, claim.Fence())
		start := effectByOperation(t, f.db, claim.StartOperationID)
		if at := lastTransition(t, f.db, run.id).At; start.State != "cancelled" || start.OutcomeAt != nullText(at) {
			t.Fatalf("cancelled start %+v, want outcome_at %s (the transition's time)", start, at)
		}
	})

	for _, state := range []string{"dispatched", "succeeded"} {
		t.Run("after dispatch, start "+state, func(t *testing.T) {
			run := f.planningClaimRun(t, "abort-"+state)
			claim := run.claim(t, request)
			run.dispatch(t, claim.Fence(), claim.StartOperationID)
			if state == "succeeded" {
				run.observe(t, claim.Fence(), claim.StartOperationID, implementation.EffectObservationRunning, "")
			}
			run.abortInvocation(t, claim.Fence())
			abort, ok := abortOf(t, f.db, run.id, "plan-1")
			want := effectRow{OperationID: abort.OperationID, InvocationID: "plan-1", ClaimID: claim.ClaimID, Kind: "abort",
				State: "intended", Connector: "connector-abort", IntendedVersion: run.version}
			if _, err := uuid.Parse(abort.OperationID); !ok || err != nil || abort != want {
				t.Fatalf("abort intent:\n got %+v\nwant %+v", abort, want)
			}
			if start := effectByOperation(t, f.db, claim.StartOperationID); start.State != state {
				t.Fatalf("start after abort request: %+v", start)
			}
			requireAbortRefused(t, run, claim)
			run.dispatch(t, claim.Fence(), abort.OperationID)
			requireAbortRefused(t, run, claim)
			run.observe(t, claim.Fence(), abort.OperationID, implementation.EffectObservationGone, "")
			requireAbortRefused(t, run, claim)
		})
	}

	t.Run("start failed", func(t *testing.T) {
		run := f.planningClaimRun(t, "abort-failed")
		claim := run.claim(t, request)
		run.dispatch(t, claim.Fence(), claim.StartOperationID)
		run.observe(t, claim.Fence(), claim.StartOperationID, implementation.EffectObservationRefused, "")
		requireAbortRefused(t, run, claim)
	})
}

func requireAbortRefused(t *testing.T, run *taskRun, claim *DispatchClaim) {
	t.Helper()
	before := snapshotDispatch(t, run.f.db, run.id)
	_, err := run.repo.AbortInvocation(admissionContext(t), claim.Fence())
	run.requireDispatchRefused(t, before, err, implementation.ErrAbortAlreadyRequested)
}

// RecordDispatch is write-ahead (dispatched_at, before the connector call) and
// RecordEffectOutcome records the observation, the outcome time and the
// connector's environment reference in one commit; outcome states never change,
// and not_found is never recorded. A start is not dispatched past the run
// deadline; an abort is, and outcomes are recorded past it.
func TestClaimEffectWrites(t *testing.T) {
	f := newBudgetFixture(t)
	run := f.planningClaimRun(t, "effect-writes")
	claim := run.claim(t, claimRequest("plan-1", "owner-1"))
	f.now = mustParseTime(t, "2026-11-07T07:02:05Z")
	run.dispatch(t, claim.Fence(), claim.StartOperationID)
	requireTransition(t, lastTransition(t, f.db, run.id), "RecordDispatch", "effect_dispatched", "running/planning", "running/planning", "", "")
	start := effectByOperation(t, f.db, claim.StartOperationID)
	if start.State != "dispatched" || start.DispatchedAt != nullText("2026-11-07T07:02:05Z") || start.OutcomeAt.Valid {
		t.Fatalf("dispatched start: %+v", start)
	}
	before := snapshotDispatch(t, f.db, run.id)
	_, err := run.repo.RecordDispatch(admissionContext(t), claim.Fence(), claim.StartOperationID)
	run.requireDispatchRefused(t, before, err, implementation.ErrIllegalTransition)
	_, err = run.repo.RecordEffectOutcome(admissionContext(t), claim.Fence(), claim.StartOperationID, implementation.EffectObservationNotFound, "env-x")
	run.requireDispatchRefused(t, before, err, implementation.ErrIllegalTransition)
	_, err = run.repo.RecordEffectOutcome(admissionContext(t), claim.Fence(), claim.StartOperationID, implementation.EffectObservationGone, "")
	run.requireDispatchRefused(t, before, err, implementation.ErrIllegalTransition)
	_, err = run.repo.RecordEffectOutcome(admissionContext(t), claim.Fence(), "no-such-operation", implementation.EffectObservationRunning, "")
	run.requireDispatchRefused(t, before, err, ErrEffectNotFound)

	f.now = mustParseTime(t, "2026-11-07T07:02:06Z")
	run.observe(t, claim.Fence(), claim.StartOperationID, implementation.EffectObservationExited, "env-9")
	requireTransition(t, lastTransition(t, f.db, run.id), "RecordEffectOutcome", "effect_outcome", "running/planning", "running/planning", "", "")
	want := effectRow{OperationID: claim.StartOperationID, InvocationID: "plan-1", ClaimID: claim.ClaimID, Kind: "start",
		ManifestSHA256: nullText(dispatchManifest), State: "succeeded", Connector: dispatchConnector, WorkspaceRef: nullText(dispatchWorkspace),
		EnvironmentRef: nullText("env-9"), IntendedVersion: run.version - 2, DispatchedAt: nullText("2026-11-07T07:02:05Z"),
		OutcomeAt: nullText("2026-11-07T07:02:06Z"), OutcomeVersion: sql.NullInt64{Int64: run.version, Valid: true}, OutcomeDetail: nullText("exited")}
	if got := effectByOperation(t, f.db, claim.StartOperationID); got != want {
		t.Fatalf("start outcome:\n got %+v\nwant %+v", got, want)
	}
	before = snapshotDispatch(t, f.db, run.id)
	_, err = run.repo.RecordEffectOutcome(admissionContext(t), claim.Fence(), claim.StartOperationID, implementation.EffectObservationRunning, "env-10")
	run.requireDispatchRefused(t, before, err, implementation.ErrTerminal)

	// The operation must be the fenced invocation's.
	other := f.planningClaimRun(t, "effect-writes-other")
	otherClaim := other.claim(t, claimRequest("plan-1", "owner-1"))
	before = snapshotDispatch(t, f.db, other.id)
	_, err = other.repo.RecordDispatch(admissionContext(t), otherClaim.Fence(), claim.StartOperationID)
	other.requireDispatchRefused(t, before, err, ErrEffectNotFound)

	// Past the run deadline: the abort is dispatched and observed, a start is not dispatched.
	run.abortInvocation(t, claim.Fence())
	abort, _ := abortOf(t, f.db, run.id, "plan-1")
	f.now = mustParseTime(t, budgetRunDeadline).Add(time.Second)
	before = snapshotDispatch(t, f.db, other.id)
	_, err = other.repo.RecordDispatch(admissionContext(t), otherClaim.Fence(), otherClaim.StartOperationID)
	other.requireDispatchRefused(t, before, err, ErrRunDeadlinePassed)
	run.dispatch(t, claim.Fence(), abort.OperationID)
	run.observe(t, claim.Fence(), abort.OperationID, implementation.EffectObservationGone, "")
	run.endClaim(t, claim.Fence(), false)
	requireClaimEnded(t, run, "aborted")
	other.abortInvocation(t, otherClaim.Fence())
	other.takeOver(t, "plan-1", "owner-2")
}

// An indeterminate outcome (start or abort) and a refused abort stop the run
// blocked/unsafe_recovery in the outcome's commit, naming no task; the stop
// revokes the claim and, for a start that may have a process, creates its abort.
func TestClaimUnsafeRecovery(t *testing.T) {
	f := newBudgetFixture(t)
	// The transition names the implementer's task and attempt; the stop record names none.
	requireStop := func(t *testing.T, run *taskRun, control *RunControl, attemptID, message string) {
		t.Helper()
		want := &RunStopRecord{Code: "unsafe_recovery", Message: message, Phase: "implementing"}
		if control.Position != controlPosition("blocked", "done") || !reflect.DeepEqual(control.Stop, want) {
			t.Fatalf("stop: %+v %+v; want %+v", control.Position, control.Stop, want)
		}
		stored := readStoredControl(t, f.db, run.id)
		if stored.StopTaskID.Valid || stored.StopAttemptID.Valid || stored.RunState != "blocked" {
			t.Fatalf("stored stop: %+v", stored)
		}
		requireTransition(t, lastTransition(t, f.db, run.id), "RecordEffectOutcome", "block", "running/implementing", "blocked/done", "U1", attemptID)
		if claims := readClaims(t, f.db, run.id); claims[0].State != "revoked" || claims[0].EndCause != nullText("run_stopped") {
			t.Fatalf("claim after the stop: %+v", claims)
		}
		requireNoWriteAuthority(t, f.db, run.id)
	}

	t.Run("start indeterminate", func(t *testing.T) {
		run, attempt := f.spendRun(t, "unsafe-start", "")
		claim := run.claim(t, claimRequest(attempt.ID, "owner-1"))
		run.dispatch(t, claim.Fence(), claim.StartOperationID)
		control := run.observe(t, claim.Fence(), claim.StartOperationID, implementation.EffectObservationIndeterminate, "")
		requireStop(t, run, control, attempt.ID, "start effect "+claim.StartOperationID+" of invocation "+attempt.ID+" ended unknown")
		if start := effectByOperation(t, f.db, claim.StartOperationID); start.State != "unknown" {
			t.Fatalf("start: %+v", start)
		}
		if abort, ok := abortOf(t, f.db, run.id, attempt.ID); !ok || abort.State != "intended" || abort.Connector != dispatchConnector {
			t.Fatalf("abort for the unknown start: %+v %v", abort, ok)
		}
	})
	for _, observation := range []implementation.EffectObservation{implementation.EffectObservationRefused, implementation.EffectObservationIndeterminate} {
		t.Run("abort "+string(observation), func(t *testing.T) {
			run, attempt := f.spendRun(t, "unsafe-abort-"+string(observation), "")
			claim := run.started(t, claimRequest(attempt.ID, "owner-1"))
			run.abortInvocation(t, claim.Fence())
			abort, _ := abortOf(t, f.db, run.id, attempt.ID)
			run.dispatch(t, claim.Fence(), abort.OperationID)
			control := run.observe(t, claim.Fence(), abort.OperationID, observation, "")
			wantState := map[implementation.EffectObservation]string{"refused": "failed", "indeterminate": "unknown"}[observation]
			requireStop(t, run, control, attempt.ID, "abort effect "+abort.OperationID+" of invocation "+attempt.ID+" ended "+wantState)
			effects := readEffects(t, f.db, run.id)
			if len(effects) != 2 || effects[0].State != "succeeded" || effects[1].OperationID != abort.OperationID || effects[1].State != wantState {
				t.Fatalf("effects after the stop: %+v", effects)
			}
		})
	}
}

// load counts the invocations holding an agent slot through Claim alone: a run
// with a begun planning invocation tries to claim with capacity c.
func (f *runControlFixture) claimableAt(t *testing.T, key string, capacity int64) error {
	t.Helper()
	run := f.planningClaimRun(t, key)
	request := claimRequest("plan-1", "owner-probe")
	request.Capacity = capacity
	before := snapshotDispatch(t, f.db, run.id)
	control, _, err := run.repo.Claim(admissionContext(t), run.id, request)
	if err != nil {
		requireDispatchUnchanged(t, f.db, run.id, before)
		return err
	}
	run.accept(t, control, nil, "probe claim")
	return nil
}

// Capacity counts distinct invocations with an active claim or an abort that
// holds a slot (intended, dispatched, failed, unknown), once each, also after a
// takeover; a succeeded abort, a cancelled or failed start after a stop and an
// ended claim hold none (D2, D14).
func TestClaimCapacityCounting(t *testing.T) {
	stopped := func(t *testing.T, f *runControlFixture, run *taskRun, claim *DispatchClaim) effectRow {
		t.Helper()
		run.stop(t, RunStopRequest{Event: "block", Code: "out_of_scope", Message: "x"})
		abort, ok := abortOf(t, f.db, run.id, "plan-1")
		if !ok {
			t.Fatal("stop created no abort")
		}
		return abort
	}
	shutdown := func(t *testing.T, f *runControlFixture, abort effectRow, steps ...implementation.EffectEvent) {
		t.Helper()
		for _, step := range steps {
			if err := f.control.RecordShutdown(admissionContext(t), abort.OperationID, step); err != nil {
				t.Fatalf("shutdown %s: %v", step, err)
			}
		}
	}
	dispatch := implementation.EffectEventDispatch
	cases := []struct {
		name  string
		build func(t *testing.T, f *runControlFixture, run *taskRun, claim *DispatchClaim)
		slots int64 // slots run A holds
	}{
		{"active claim", func(*testing.T, *runControlFixture, *taskRun, *DispatchClaim) {}, 1},
		{"active claim with a pending abort counts once", func(t *testing.T, f *runControlFixture, run *taskRun, claim *DispatchClaim) {
			run.abortInvocation(t, claim.Fence())
		}, 1},
		{"pending abort after a takeover counts once", func(t *testing.T, f *runControlFixture, run *taskRun, claim *DispatchClaim) {
			run.abortInvocation(t, claim.Fence())
			f.now = f.now.Add(time.Minute)
			run.takeOver(t, "plan-1", "owner-2")
		}, 1},
		{"ended claim", func(t *testing.T, f *runControlFixture, run *taskRun, claim *DispatchClaim) {
			run.endClaim(t, claim.Fence(), true)
		}, 0},
		{"stopped, abort intended", func(t *testing.T, f *runControlFixture, run *taskRun, claim *DispatchClaim) {
			stopped(t, f, run, claim)
		}, 1},
		{"stopped, abort dispatched", func(t *testing.T, f *runControlFixture, run *taskRun, claim *DispatchClaim) {
			shutdown(t, f, stopped(t, f, run, claim), dispatch)
		}, 1},
		{"stopped, abort failed", func(t *testing.T, f *runControlFixture, run *taskRun, claim *DispatchClaim) {
			shutdown(t, f, stopped(t, f, run, claim), dispatch, implementation.Observed(implementation.EffectObservationRefused))
		}, 1},
		{"stopped, abort unknown", func(t *testing.T, f *runControlFixture, run *taskRun, claim *DispatchClaim) {
			shutdown(t, f, stopped(t, f, run, claim), dispatch, implementation.Observed(implementation.EffectObservationIndeterminate))
		}, 1},
		{"stopped, abort succeeded", func(t *testing.T, f *runControlFixture, run *taskRun, claim *DispatchClaim) {
			shutdown(t, f, stopped(t, f, run, claim), dispatch, implementation.Observed(implementation.EffectObservationGone))
		}, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newBudgetFixture(t)
			run := f.planningClaimRun(t, "counted")
			claim := run.started(t, claimRequest("plan-1", "owner-1"))
			c.build(t, f, run, claim)
			// With capacity slots+1 one more claim fits; then the factory is full.
			if err := f.claimableAt(t, "probe-1", c.slots+1); err != nil {
				t.Fatalf("claim with capacity %d: %v", c.slots+1, err)
			}
			if err := f.claimableAt(t, "probe-2", c.slots+1); !errors.Is(err, implementation.ErrFactoryAtCapacity) {
				t.Fatalf("claim beyond capacity %d: %v", c.slots+1, err)
			}
		})
	}

	// A start that never ran frees its slot at the stop: cancelled before
	// dispatch, or failed (refused, final at the connector).
	for _, name := range []string{"cancelled", "failed"} {
		t.Run("stopped, start "+name, func(t *testing.T) {
			f := newBudgetFixture(t)
			run := f.planningClaimRun(t, "counted")
			claim := run.claim(t, claimRequest("plan-1", "owner-1"))
			if name == "failed" {
				run.dispatch(t, claim.Fence(), claim.StartOperationID)
				run.observe(t, claim.Fence(), claim.StartOperationID, implementation.EffectObservationRefused, "")
			}
			run.stop(t, RunStopRequest{Event: "block", Code: "out_of_scope", Message: "x"})
			if _, ok := abortOf(t, f.db, run.id, "plan-1"); ok {
				t.Fatalf("stop created an abort for a %s start", name)
			}
			if err := f.claimableAt(t, "probe-1", 1); err != nil {
				t.Fatalf("slot of a %s start not freed: %v", name, err)
			}
		})
	}
}

// Every stop path runs stopDispatch in its commit: the active claim is revoked
// run_stopped, an intended start is cancelled, and a start that may have a
// process (dispatched, unknown) gets an abort intent bound to its connector.
func TestClaimStopPaths(t *testing.T) {
	type stopPath struct {
		name       string
		dispatched bool // only paths that need a dispatched start
		setup      func(t *testing.T, f *runControlFixture) (*taskRun, string)
		stop       func(t *testing.T, f *runControlFixture, run *taskRun, claim *DispatchClaim) *RunControl
	}
	implementer := func(limits string) func(t *testing.T, f *runControlFixture) (*taskRun, string) {
		return func(t *testing.T, f *runControlFixture) (*taskRun, string) {
			run, attempt := f.spendRun(t, "stop-path", limits)
			return run, attempt.ID
		}
	}
	planning := func(t *testing.T, f *runControlFixture) (*taskRun, string) {
		return f.planningClaimRun(t, "stop-path"), "plan-1"
	}
	paths := []stopPath{
		{"Stop", false, planning, func(t *testing.T, _ *runControlFixture, run *taskRun, _ *DispatchClaim) *RunControl {
			return run.stop(t, RunStopRequest{Event: "fail", Code: "internal_error", Message: "x"})
		}},
		{"ExpireRun", false, planning, func(t *testing.T, f *runControlFixture, run *taskRun, _ *DispatchClaim) *RunControl {
			f.now = mustParseTime(t, budgetRunDeadline).Add(time.Nanosecond)
			control, err := run.repo.ExpireRun(admissionContext(t), run.id, run.version)
			run.accept(t, control, err, "expire")
			return control
		}},
		{"C6 attempt limit", false, implementer(`{"max_task_attempts":1}`), func(t *testing.T, _ *runControlFixture, run *taskRun, claim *DispatchClaim) *RunControl {
			control, _ := run.fail(t, claim.InvocationID, AttemptCauseProcessExit)
			return control
		}},
		{"C8 attempt limit", false, implementer(`{"max_task_attempts":1}`), func(t *testing.T, _ *runControlFixture, run *taskRun, claim *DispatchClaim) *RunControl {
			run.report(t, claim.InvocationID, candidateX)
			control, _ := run.rejectCheck(t, "U1", run.record(t, taskCheckEvidence("U1", candidateX, "fail", "C1")).ID)
			return control
		}},
		{"exhausted invocation allowance", false, func(t *testing.T, f *runControlFixture) (*taskRun, string) {
			run := f.planningClaimRun(t, "stop-path")
			run.invoke(t, planningInvocation("plan-2"))
			return run, "plan-1"
		}, func(t *testing.T, _ *runControlFixture, run *taskRun, _ *DispatchClaim) *RunControl {
			control, invocation, err := run.repo.BeginInvocation(admissionContext(t), run.id, run.version, planningInvocation("plan-3"))
			var exhausted *implementation.AllowanceExhaustedError
			if !errors.As(err, &exhausted) || invocation != nil {
				t.Fatalf("third planning invocation: %v %+v", err, invocation)
			}
			run.accept(t, control, nil, "exhaust")
			return control
		}},
		{"hard spend denial", false, implementer(""), func(t *testing.T, _ *runControlFixture, run *taskRun, claim *DispatchClaim) *RunControl {
			control, err := run.repo.reserve(admissionContext(t), run.id, PaidCall{InvocationID: claim.InvocationID, CallID: "call-1", MaxCents: 101, ClaimEpoch: claim.Epoch})
			requireSpendDenied(t, err, implementation.SpendHardDenial, implementation.SpendDenialLimit)
			run.accept(t, control, nil, "hard denial")
			return control
		}},
		{"settlement stop", false, implementer(""), func(t *testing.T, _ *runControlFixture, run *taskRun, claim *DispatchClaim) *RunControl {
			run.reserve(t, PaidCall{InvocationID: claim.InvocationID, CallID: "call-1", MaxCents: 10, ClaimEpoch: claim.Epoch})
			return run.settleUnknown(t, claim.InvocationID, "call-1")
		}},
		{"unknown effect", true, implementer(""), func(t *testing.T, _ *runControlFixture, run *taskRun, claim *DispatchClaim) *RunControl {
			return run.observe(t, claim.Fence(), claim.StartOperationID, implementation.EffectObservationIndeterminate, "")
		}},
	}
	for _, path := range paths {
		for _, dispatched := range []bool{false, true} {
			if path.dispatched && !dispatched {
				continue
			}
			name := path.name + "/start intended"
			if dispatched {
				name = path.name + "/start dispatched"
			}
			t.Run(name, func(t *testing.T) {
				f := newBudgetFixture(t)
				run, invocationID := path.setup(t, f)
				request := claimRequest(invocationID, "owner-1")
				request.Connector = "connector-" + strings.ReplaceAll(path.name, " ", "-")
				claim := run.claim(t, request)
				if dispatched {
					run.dispatch(t, claim.Fence(), claim.StartOperationID)
				}
				control := path.stop(t, f, run, claim)
				if control.Position.State == implementation.RunStateRunning {
					t.Fatalf("%s did not stop the run: %+v", path.name, control)
				}
				requireStopDispatch(t, run, claim, request.Connector, dispatched)
			})
		}
	}

	// A refused abort stops the run; the invocation already has its abort.
	t.Run("refused abort", func(t *testing.T) {
		f := newBudgetFixture(t)
		run := f.planningClaimRun(t, "stop-refused-abort")
		claim := run.started(t, claimRequest("plan-1", "owner-1"))
		run.abortInvocation(t, claim.Fence())
		abort, _ := abortOf(t, f.db, run.id, "plan-1")
		run.dispatch(t, claim.Fence(), abort.OperationID)
		run.observe(t, claim.Fence(), abort.OperationID, implementation.EffectObservationRefused, "")
		claims := readClaims(t, f.db, run.id)
		if len(claims) != 1 || claims[0].State != "revoked" || claims[0].EndCause != nullText("run_stopped") ||
			claims[0].EndedVersion != (sql.NullInt64{Int64: run.version, Valid: true}) {
			t.Fatalf("claims: %+v", claims)
		}
		effects := readEffects(t, f.db, run.id)
		if len(effects) != 2 || effects[0].State != "succeeded" || effects[1].State != "failed" {
			t.Fatalf("effects: %+v", effects)
		}
	})
}

// requireStopDispatch checks the stop's dispatch rows at the run's current
// (stop) version, against the stop's transition time.
func requireStopDispatch(t *testing.T, run *taskRun, claim *DispatchClaim, connector string, dispatched bool) {
	t.Helper()
	stopVersion := sql.NullInt64{Int64: run.version, Valid: true}
	stopTime := lastTransition(t, run.f.db, run.id).At
	claims := readClaims(t, run.f.db, run.id)
	if len(claims) != 1 || claims[0].State != "revoked" || claims[0].EndCause != nullText("run_stopped") || claims[0].EndedVersion != stopVersion {
		t.Fatalf("claims after the stop: %+v", claims)
	}
	effects := readEffects(t, run.f.db, run.id)
	start := effects[0]
	if !dispatched {
		if len(effects) != 1 || start.State != "cancelled" || start.OutcomeVersion != stopVersion || start.OutcomeAt != nullText(stopTime) ||
			start.OutcomeDetail != nullText("cancel") {
			t.Fatalf("effects after the stop (start intended): %+v", effects)
		}
		return
	}
	if len(effects) != 2 || (start.State != "dispatched" && start.State != "unknown") {
		t.Fatalf("effects after the stop (start dispatched): %+v", effects)
	}
	want := effectRow{OperationID: effects[1].OperationID, InvocationID: claim.InvocationID, ClaimID: claim.ClaimID, Kind: "abort",
		State: "intended", Connector: connector, IntendedVersion: run.version}
	if effects[1] != want {
		t.Fatalf("abort created by the stop:\n got %+v\nwant %+v", effects[1], want)
	}
}

// RecordShutdown drives a stopped run's abort from any dispatcher: no owner or
// epoch, no version, no transition, no updated_at change. A repeated step is an
// illegal transition with nothing written; only abort rows of a terminal run
// take it.
func TestClaimShutdown(t *testing.T) {
	f := newBudgetFixture(t)
	run := f.planningClaimRun(t, "shutdown")
	claim := run.started(t, claimRequest("plan-1", "owner-1"))
	run.stop(t, RunStopRequest{Event: "fail", Code: "internal_error", Message: "owner lost"})
	abort, _ := abortOf(t, f.db, run.id, "plan-1")
	other := f.repo(t, admissionDB(t, f.path, false)) // another dispatcher, another handle
	before := snapshotDispatch(t, f.db, run.id)
	shutdown := func(step implementation.EffectEvent) error {
		return other.RecordShutdown(admissionContext(t), abort.OperationID, step)
	}

	f.now = mustParseTime(t, "2026-11-07T07:05:00Z")
	if err := shutdown(implementation.EffectEventDispatch); err != nil {
		t.Fatal(err)
	}
	afterDispatch := snapshotDispatch(t, f.db, run.id)
	want := before
	want.Effects = append([]effectRow{}, before.Effects...)
	want.Effects[1].State, want.Effects[1].DispatchedAt = "dispatched", nullText("2026-11-07T07:05:00Z")
	if !reflect.DeepEqual(afterDispatch, want) {
		t.Fatalf("shutdown dispatch:\n got %+v\nwant %+v", afterDispatch, want)
	}
	if err := shutdown(implementation.EffectEventDispatch); !errors.Is(err, implementation.ErrIllegalTransition) {
		t.Fatalf("duplicate dispatch: %v", err)
	}
	requireDispatchUnchanged(t, f.db, run.id, afterDispatch)
	for _, step := range []implementation.EffectEvent{implementation.Observed(implementation.EffectObservationNotFound),
		implementation.Observed(implementation.EffectObservationRunning), implementation.EffectEventCancel} {
		if err := shutdown(step); !errors.Is(err, implementation.ErrIllegalTransition) {
			t.Fatalf("shutdown %s: %v", step, err)
		}
	}
	requireDispatchUnchanged(t, f.db, run.id, afterDispatch)

	f.now = mustParseTime(t, "2026-11-07T07:05:01Z")
	if err := shutdown(implementation.Observed(implementation.EffectObservationGone)); err != nil {
		t.Fatal(err)
	}
	afterGone := snapshotDispatch(t, f.db, run.id)
	want = afterDispatch
	want.Effects = append([]effectRow{}, afterDispatch.Effects...)
	want.Effects[1].State, want.Effects[1].OutcomeAt, want.Effects[1].OutcomeDetail = "succeeded", nullText("2026-11-07T07:05:01Z"), nullText("gone")
	if !reflect.DeepEqual(afterGone, want) {
		t.Fatalf("shutdown outcome:\n got %+v\nwant %+v", afterGone, want)
	}
	if err := shutdown(implementation.Observed(implementation.EffectObservationGone)); !errors.Is(err, implementation.ErrTerminal) {
		t.Fatalf("duplicate outcome: %v", err)
	}
	requireDispatchUnchanged(t, f.db, run.id, afterGone)

	if err := other.RecordShutdown(admissionContext(t), claim.StartOperationID, implementation.EffectEventDispatch); !errors.Is(err, ErrNotShutdownEffect) {
		t.Fatalf("shutdown of a start: %v", err)
	}
	if err := other.RecordShutdown(admissionContext(t), "no-such-operation", implementation.EffectEventDispatch); !errors.Is(err, ErrEffectNotFound) {
		t.Fatalf("shutdown of an unknown operation: %v", err)
	}
	requireDispatchUnchanged(t, f.db, run.id, afterGone)

	running := f.planningClaimRun(t, "shutdown-running")
	runningClaim := running.started(t, claimRequest("plan-1", "owner-1"))
	running.abortInvocation(t, runningClaim.Fence())
	runningAbort, _ := abortOf(t, f.db, running.id, "plan-1")
	before = snapshotDispatch(t, f.db, running.id)
	if err := other.RecordShutdown(admissionContext(t), runningAbort.OperationID, implementation.EffectEventDispatch); !errors.Is(err, ErrNotShutdownEffect) {
		t.Fatalf("shutdown on a running run: %v", err)
	}
	requireDispatchUnchanged(t, f.db, running.id, before)
}

// PendingWork is read from the database alone, so a restarted dispatcher on a
// new handle finds every active claim (with its lease against the server clock),
// every unresolved effect (a stopped run's aborts included) and every begun,
// never-claimed invocation of a running run.
func TestClaimPendingWork(t *testing.T) {
	f := newBudgetFixture(t)
	active := f.planningClaimRun(t, "pending-active")
	activeClaim := active.claim(t, claimRequest("plan-1", "owner-1"))
	active.dispatch(t, activeClaim.Fence(), activeClaim.StartOperationID)
	stopped := f.planningClaimRun(t, "pending-stopped")
	stoppedClaim := stopped.started(t, claimRequest("plan-1", "owner-2"))
	stopped.stop(t, RunStopRequest{Event: "fail", Code: "internal_error", Message: "x"})
	stoppedAbort, _ := abortOf(t, f.db, stopped.id, "plan-1")
	waiting := f.planningClaimRun(t, "pending-waiting")
	f.planningClaimRun(t, "pending-terminal").stop(t, RunStopRequest{Event: "fail", Code: "internal_error", Message: "x"})

	restarted := f.repo(t, admissionDB(t, f.path, false))
	work, err := restarted.PendingWork(admissionContext(t))
	if err != nil {
		t.Fatal(err)
	}
	planDeadline := mustParseTime(t, "2026-11-07T07:03:03.456789012Z") // started + evaluation_timeout_seconds 60
	wantClaims := []PendingClaim{{DispatchClaim: *activeClaim, Kind: InvocationPlanning, DeadlineAt: planDeadline}}
	if !reflect.DeepEqual(work.Claims, wantClaims) {
		t.Fatalf("pending claims:\n got %+v\nwant %+v", work.Claims, wantClaims)
	}
	wantEffects := []PendingEffect{
		{OperationID: activeClaim.StartOperationID, RunID: active.id, InvocationID: "plan-1", ClaimID: activeClaim.ClaimID,
			Kind: implementation.EffectKindStart, State: implementation.EffectStateDispatched, Connector: dispatchConnector,
			WorkspaceRef: dispatchWorkspace, ManifestSHA256: dispatchManifest, StartOperationID: activeClaim.StartOperationID},
		{OperationID: stoppedAbort.OperationID, RunID: stopped.id, InvocationID: "plan-1", ClaimID: stoppedClaim.ClaimID,
			Kind: implementation.EffectKindAbort, State: implementation.EffectStateIntended, Connector: dispatchConnector,
			StartOperationID: stoppedClaim.StartOperationID, RunTerminal: true},
	}
	if !samePendingEffects(work.Effects, wantEffects) {
		t.Fatalf("pending effects:\n got %+v\nwant %+v", work.Effects, wantEffects)
	}
	if len(work.Unclaimed) != 1 || work.Unclaimed[0].RunID != waiting.id || work.Unclaimed[0].ID != "plan-1" ||
		work.Unclaimed[0].Kind != InvocationPlanning {
		t.Fatalf("unclaimed invocations: %+v", work.Unclaimed)
	}

	f.now = mustParseTime(t, claimLeaseExpiry).Add(time.Nanosecond)
	work, err = restarted.PendingWork(admissionContext(t))
	if err != nil || len(work.Claims) != 1 || !work.Claims[0].LeaseExpired {
		t.Fatalf("expired claim: %+v %v", work, err)
	}
}

// samePendingEffects compares two effect lists in any order.
func samePendingEffects(got, want []PendingEffect) bool {
	if len(got) != len(want) {
		return false
	}
	for _, w := range want {
		found := false
		for _, g := range got {
			if g == w {
				found = true
			}
		}
		if !found {
			return false
		}
	}
	return true
}
