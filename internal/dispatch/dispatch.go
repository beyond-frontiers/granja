// Package dispatch is the dispatcher (TASK-007 proposal §2–§4a, slice 007d): each
// Tick claims begun invocations up to the factory-wide GRANJA_MAX_AGENTS
// capacity, starts and aborts their agents through an execution-environment
// connector with the effect intent committed first, relays each agent's private
// channel into DeliverEvent, ends invocations by the end-cause precedence, and
// reconciles whatever a crash, a lost reply or a stop left behind, from the
// database and the connector's operation IDs alone.
//
// A dispatcher drives only claims and effects bound to its own connector
// (proposal §4 "Connector binding"); everything bound to another connector waits
// for a dispatcher that has it and is reported.
package dispatch

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/google/uuid"

	"granja/internal/config"
	"granja/internal/connector"
	"granja/internal/implementation"
	"granja/internal/repository"
)

// LaunchSource supplies what one invocation's agent is started with (proposal
// §3a "Launch inputs"). The dispatcher asks it before Claim and before every
// Start send, each call under the connector call timeout, so Launch must be
// idempotent and cheap: repeated calls for one invocation return the same
// workspace, manifest, services and network and create nothing per call.
type LaunchSource interface {
	Launch(ctx context.Context, runID, invocationID string) (Launch, error)
}

// Launch is one invocation's launch input. Claim records only WorkspaceRef and
// the manifest's SHA-256; credentials, services and network never reach the
// database, and each Start carries credentials fresh from the source.
type Launch struct {
	WorkspaceRef string
	Manifest     []byte
	Credentials  []connector.ScopedCredential
	Services     []connector.ServiceSpec
	Network      connector.NetworkPolicy
}

// TraceIngest records advisory messages under the relaying claim. Rejected
// distinguishes a newly stored rejection from a newly accepted summary.
type TraceIngest interface {
	IngestTraceSummary(context.Context, repository.ClaimFence, []byte) (outcome repository.TraceWriteOutcome, rejected bool, err error)
}

// Options are the dispatcher's timing, batch and relay settings. TASK-015 sets them so
// that Lease exceeds the worst-case tick: own claims × (RelayBatch ×
// RelayPollTimeout + the time to deliver one batch), plus the tick's connector
// and launch-source calls, each bounded by CallTimeout (proposal §2 "Lease").
type Options struct {
	Lease            time.Duration // λ: every claim and renewal holds this long
	CallTimeout      time.Duration // bounds each connector call (Attach: only the opening) and each Launch
	RelayPollTimeout time.Duration // bounds each AgentChannel.Next
	RelayBatch       int           // messages relayed per claim per tick
	TeardownBatch    int           // Teardown calls per tick
	Now              func() time.Time
	TraceIngest      TraceIngest // nil passes over trace messages within the same batch limit
}

// TraceCounts counts each ingested message once, never as a delivery failure.
type TraceCounts struct {
	Accepted, Rejected, Replayed, Conflicts, Errors int
}

// Report records trace counts and what one tick could not do. Nothing in it stops the tick: every
// failed command or connector call means "no observation this time", and the
// next tick repeats the same operation IDs.
type Report struct {
	Traces TraceCounts
	// Errors are the commands, reads and connector or launch-source calls that
	// failed or were refused.
	Errors []error
	// Rejected are relayed agent messages DeliverEvent refused; each counts as
	// handled and the relay went on.
	Rejected []error
	// OtherConnector names the claims and stopped-run aborts bound to a
	// connector this dispatcher does not have: they wait, unsettled and not
	// taken over, for a dispatcher with that connector.
	OtherConnector []string
	// Untracked names the live environments whose operation tag matches no
	// start effect: they are left alone.
	Untracked []string
}

func (r *Report) fail(err error) { r.Errors = append(r.Errors, err) }

// Dispatcher is one dispatcher instance. Its owner ID is a UUID minted by New, so
// a restarted dispatcher is a new owner. Tick is not safe for concurrent use.
type Dispatcher struct {
	owner     string
	capacity  int64
	repo      *repository.RunControlRepository
	connector connector.Connector
	launches  LaunchSource
	options   Options

	claims          map[invocationKey]*ownClaim
	failedLaunches  map[invocationKey]bool
	failedTeardowns map[string]bool
}

type invocationKey struct{ runID, invocationID string }

// ownClaim is a claim this dispatcher holds, with its relay state, which lives
// only in memory: a new owner recomputes it by replaying the channel.
type ownClaim struct {
	fence   repository.ClaimFence
	claimID string
	startOp string
	channel connector.AgentChannel
	drained bool                    // the channel returned io.EOF and every message read was committed or rejected
	kept    *connector.AgentMessage // a message whose delivery failed, delivered first next tick
}

// New returns a dispatcher whose factory capacity is the parsed
// GRANJA_MAX_AGENTS value. Without a configured capacity it returns an error
// naming the variable and no dispatcher: nothing is claimed, written or sent
// (D2; there is no default).
func New(maxAgents config.MaxAgents, repo *repository.RunControlRepository, conn connector.Connector, launches LaunchSource,
	options Options) (*Dispatcher, error) {
	if !maxAgents.Configured || maxAgents.Value < 1 {
		return nil, errors.New("dispatch: GRANJA_MAX_AGENTS is not configured; the dispatcher refuses to dispatch without a factory-wide agent capacity")
	}
	if repo == nil || conn == nil || launches == nil || options.Now == nil {
		return nil, errors.New("dispatch: a dispatcher needs a repository, a connector, a launch source and a clock")
	}
	if options.Lease <= 0 || options.CallTimeout <= 0 || options.RelayPollTimeout <= 0 || options.RelayBatch < 1 || options.TeardownBatch < 1 {
		return nil, errors.New("dispatch: the lease, call timeout and relay poll timeout must be positive, and the relay and teardown batches at least 1")
	}
	return &Dispatcher{owner: uuid.NewString(), capacity: int64(maxAgents.Value), repo: repo, connector: conn, launches: launches,
		options: options, claims: map[invocationKey]*ownClaim{}, failedLaunches: map[invocationKey]bool{}, failedTeardowns: map[string]bool{}}, nil
}

// Owner is the dispatcher's owner ID, recorded on its claims.
func (d *Dispatcher) Owner() string { return d.owner }

// Tick runs the eleven steps of proposal §4 once, in order: stops before work,
// settlement before takeover, observation before any start resend, the relay
// before supervision, ending and aborting before new claims, teardown last.
func (d *Dispatcher) Tick(ctx context.Context) Report {
	var report Report
	d.renewLeases(ctx, &report)
	d.expireRuns(ctx, &report)
	d.shutDownStoppedRuns(ctx, &report)
	d.settleOrphans(ctx, &report)
	d.takeOverExpiredClaims(ctx, &report)
	d.reconcileDispatched(ctx, &report)
	d.relay(ctx, &report)
	d.supervise(ctx, &report)
	d.dispatchIntended(ctx, &report)
	d.claimNew(ctx, &report)
	d.tearDown(ctx, &report)
	return report
}

// view is one read of the dispatch work: the pending lists and the trace of
// every start an active claim or a pending effect concerns.
type view struct {
	work   *repository.PendingWork
	traces map[string]repository.StartTrace
}

func (d *Dispatcher) read(ctx context.Context, report *Report) (*view, bool) {
	work, err := d.repo.PendingWork(ctx)
	if err != nil {
		report.fail(fmt.Errorf("read pending work: %w", err))
		return nil, false
	}
	var starts []string
	for _, claim := range work.Claims {
		starts = append(starts, claim.StartOperationID)
	}
	for _, effect := range work.Effects {
		starts = append(starts, effect.StartOperationID)
	}
	traces, err := d.repo.TraceStarts(ctx, starts)
	if err != nil {
		report.fail(fmt.Errorf("read start traces: %w", err))
		return nil, false
	}
	return &view{work: work, traces: traces}, true
}

// ownClaims lists the claims this dispatcher holds in a fixed order.
func (d *Dispatcher) ownClaims() []*ownClaim {
	claims := make([]*ownClaim, 0, len(d.claims))
	for _, claim := range d.claims {
		claims = append(claims, claim)
	}
	sort.Slice(claims, func(i, j int) bool {
		if claims[i].fence.RunID != claims[j].fence.RunID {
			return claims[i].fence.RunID < claims[j].fence.RunID
		}
		return claims[i].fence.InvocationID < claims[j].fence.InvocationID
	})
	return claims
}

func keyOf(runID, invocationID string) invocationKey {
	return invocationKey{runID: runID, invocationID: invocationID}
}

// forget drops a claim this dispatcher no longer holds and closes its channel.
func (d *Dispatcher) forget(claim *ownClaim) {
	d.closeChannel(claim)
	delete(d.claims, keyOf(claim.fence.RunID, claim.fence.InvocationID))
}

func (d *Dispatcher) closeChannel(claim *ownClaim) {
	if claim.channel != nil {
		_ = claim.channel.Close()
		claim.channel = nil
	}
}

// call runs one connector or launch-source call under the connector call
// timeout, a child of the tick's context.
func (d *Dispatcher) call(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, d.options.CallTimeout)
}

// Step 1: renew own leases, so a long tick does not expire them. A claim that is
// no longer this dispatcher's active claim (ended, taken over, or revoked by a
// stop) is forgotten and its channel closed; an expired one is taken over by
// its own owner in step 5.
func (d *Dispatcher) renewLeases(ctx context.Context, report *Report) {
	if len(d.claims) == 0 {
		return
	}
	v, ok := d.read(ctx, report)
	if !ok {
		return
	}
	for _, own := range d.ownClaims() {
		trace, found := v.traces[own.startOp]
		if !found || trace.Claim.ClaimID != own.claimID || trace.Claim.State != implementation.ClaimStateActive {
			d.forget(own)
			continue
		}
		if _, err := d.repo.RenewClaim(ctx, own.fence, d.options.Lease); err != nil && !errors.Is(err, repository.ErrLeaseExpired) {
			report.fail(fmt.Errorf("renew claim %s: %w", own.claimID, err))
		}
	}
}

// Step 2: stop every queued or running run whose deadline has passed. A version
// conflict is retried next tick on a fresh read; a deadline not reached yet is
// ignored.
func (d *Dispatcher) expireRuns(ctx context.Context, report *Report) {
	work, err := d.repo.PendingWork(ctx)
	if err != nil {
		report.fail(fmt.Errorf("read pending work: %w", err))
		return
	}
	for _, run := range work.ExpiredRuns {
		if _, err := d.repo.ExpireRun(ctx, run.RunID, run.Version); err != nil && !errors.Is(err, implementation.ErrDeadlineNotReached) {
			report.fail(fmt.Errorf("expire run %s: %w", run.RunID, err))
		}
	}
}

// Step 3: drive every intended or dispatched abort of a stopped run bound to this
// connector: record the write-ahead dispatch, Terminate, record the answer. A
// dispatched abort gets Terminate again with the same IDs, never Observe. Any
// dispatcher with the abort's connector may do it: the stop revoked every claim.
func (d *Dispatcher) shutDownStoppedRuns(ctx context.Context, report *Report) {
	work, err := d.repo.PendingWork(ctx)
	if err != nil {
		report.fail(fmt.Errorf("read pending work: %w", err))
		return
	}
	for _, effect := range work.Effects {
		if !effect.RunTerminal || effect.Kind != implementation.EffectKindAbort {
			continue // a stopped run's start left dispatched is frozen; its abort carries the shutdown
		}
		if effect.Connector != d.connector.Name() {
			report.OtherConnector = append(report.OtherConnector, "abort "+effect.OperationID)
			continue
		}
		if effect.State == implementation.EffectStateIntended {
			if err := d.repo.RecordShutdown(ctx, effect.OperationID, implementation.EffectEventDispatch); err != nil {
				report.fail(fmt.Errorf("record shutdown dispatch of %s: %w", effect.OperationID, err))
				continue
			}
		}
		status, err := d.terminate(ctx, effect.OperationID, effect.StartOperationID)
		if err != nil {
			report.fail(err)
			continue
		}
		if err := d.repo.RecordShutdown(ctx, effect.OperationID, implementation.Observed(status.Observation)); err != nil {
			report.fail(fmt.Errorf("record shutdown outcome of %s: %w", effect.OperationID, err))
		}
	}
}

// Step 4: orphan settlement (proposal §4 "Crash-orphaned reservations"). A
// reserved paid call whose invocation's active claim has an expired lease is
// orphaned: its owner, and the goroutine that reserved it, is presumed gone.
// Each is settled unknown in (reserved_version, call_id) order before the claim
// is taken over; the first stops the run blocked/unsafe_recovery and the rest
// read unknown on the stopped run.
func (d *Dispatcher) settleOrphans(ctx context.Context, report *Report) {
	v, ok := d.read(ctx, report)
	if !ok {
		return
	}
	for _, claim := range v.work.Claims {
		trace := v.traces[claim.StartOperationID]
		if !claim.LeaseExpired || trace.Connector != d.connector.Name() {
			continue
		}
		for _, callID := range trace.ReservedCalls {
			if _, err := d.repo.SettleUnknown(ctx, claim.RunID, claim.InvocationID, callID); err != nil && !errors.Is(err, implementation.ErrTerminal) {
				report.fail(fmt.Errorf("settle orphaned call %s of %s: %w", callID, claim.InvocationID, err))
			}
		}
	}
}

// Step 5: take over every expired claim bound to this connector, foreign or own.
// The invocation keeps its start effect and operation ID; the new epoch's relay
// reopens the channel and replays it.
func (d *Dispatcher) takeOverExpiredClaims(ctx context.Context, report *Report) {
	v, ok := d.read(ctx, report)
	if !ok {
		return
	}
	for _, claim := range v.work.Claims {
		if !claim.LeaseExpired {
			continue
		}
		if v.traces[claim.StartOperationID].Connector != d.connector.Name() {
			report.OtherConnector = append(report.OtherConnector, "claim "+claim.ClaimID)
			continue
		}
		_, taken, err := d.repo.TakeOverClaim(ctx, claim.RunID, claim.InvocationID, d.owner, d.options.Lease)
		if err != nil {
			report.fail(fmt.Errorf("take over claim %s: %w", claim.ClaimID, err))
			continue
		}
		key := keyOf(claim.RunID, claim.InvocationID)
		if previous := d.claims[key]; previous != nil {
			d.closeChannel(previous)
		}
		d.claims[key] = &ownClaim{fence: taken.Fence(), claimID: taken.ClaimID, startOp: taken.StartOperationID}
	}
}

// Step 6: reconcile own dispatched effects. A start is observed before any
// resend: not_found resends the same Start unless the invocation has an abort
// (then nothing is resent, and once the abort's Terminate tombstoned the start,
// Observe answers refused). An abort gets Terminate again with the same IDs.
func (d *Dispatcher) reconcileDispatched(ctx context.Context, report *Report) {
	v, ok := d.read(ctx, report)
	if !ok {
		return
	}
	for _, effect := range v.work.Effects {
		own := d.claims[keyOf(effect.RunID, effect.InvocationID)]
		if effect.RunTerminal || effect.State != implementation.EffectStateDispatched || own == nil || effect.Connector != d.connector.Name() {
			continue
		}
		if effect.Kind == implementation.EffectKindAbort {
			status, err := d.terminate(ctx, effect.OperationID, effect.StartOperationID)
			if err != nil {
				report.fail(err)
				continue
			}
			d.recordOutcome(ctx, own, effect.OperationID, status, report)
			continue
		}
		status, err := d.observe(ctx, effect.OperationID)
		if err != nil {
			report.fail(err)
			continue
		}
		if status.Observation == implementation.EffectObservationNotFound {
			if v.traces[effect.OperationID].AbortOperationID != "" {
				continue
			}
			d.sendStart(ctx, own, effect, report)
			continue
		}
		d.recordOutcome(ctx, own, effect.OperationID, status, report)
	}
}

// Step 8: supervise own claims, without connector calls. An ended invocation
// (proposal §2 rules 1–3, rule 3 only on a drained relay) gets, when it is an
// implementer whose attempt is still active, the dispatcher's C6 first, then
// EndClaim; a C6 that stopped the run leaves no claim to end (the stop's abort
// is step 3's). A not-ended invocation past its deadline with no abort gets
// AbortInvocation; one that already has an abort is left to steps 6 and 9.
func (d *Dispatcher) supervise(ctx context.Context, report *Report) {
	if len(d.claims) == 0 {
		return
	}
	v, ok := d.read(ctx, report)
	if !ok {
		return
	}
	deadlines := map[string]time.Time{}
	for _, claim := range v.work.Claims {
		deadlines[claim.ClaimID] = claim.DeadlineAt
	}
	now := d.options.Now()
	for _, own := range d.ownClaims() {
		trace, found := v.traces[own.startOp]
		if !found || trace.Claim.ClaimID != own.claimID || trace.Claim.State != implementation.ClaimStateActive {
			continue
		}
		end, err := implementation.DeriveInvocationEnd(implementation.InvocationEndFacts{Start: trace.State, Abort: trace.AbortState,
			RelayDrained: own.drained})
		if err == nil {
			d.endInvocation(ctx, own, trace, end, report)
			continue
		}
		if trace.AbortOperationID == "" && now.After(deadlines[own.claimID]) {
			if _, err := d.repo.AbortInvocation(ctx, own.fence); err != nil {
				report.fail(fmt.Errorf("abort invocation %s past its deadline: %w", own.fence.InvocationID, err))
			}
		}
	}
}

// endInvocation delivers the C6 an ended implementer invocation's active attempt
// needs, then ends the claim. The C6's event ID is derived from durable facts
// only, attempt_failed:<attempt ID>, so every owner, after any restart, derives
// the same ID and a redelivery replays the stored outcome.
func (d *Dispatcher) endInvocation(ctx context.Context, own *ownClaim, trace repository.StartTrace, end implementation.InvocationEnd,
	report *Report) {
	if trace.InvocationKind == repository.InvocationImplementer && trace.AttemptState == implementation.AttemptStateActive {
		control, _, err := d.repo.DeliverEvent(ctx, repository.EventRequest{RunID: own.fence.RunID, InvocationID: own.fence.InvocationID,
			Epoch: own.fence.Epoch, EventID: "attempt_failed:" + trace.InvocationID,
			Payload: repository.AttemptFailureEvent{Cause: repository.AttemptEndCause(end.Attempt)}})
		if err != nil {
			report.fail(fmt.Errorf("deliver the dispatcher's C6 for %s: %w", trace.InvocationID, err))
			return
		}
		if control.Position.State != implementation.RunStateRunning {
			d.forget(own) // the C6 stopped the run: the stop revoked the claim
			return
		}
	}
	if _, err := d.repo.EndClaim(ctx, own.fence, own.drained); err != nil {
		report.fail(fmt.Errorf("end claim %s: %w", own.claimID, err))
		return
	}
	d.forget(own)
}

// Step 9: dispatch own intended effects: the write-ahead RecordDispatch, then
// the connector call. A start is sent with the launch source's request, and
// only while the source's manifest still matches the stored digest.
func (d *Dispatcher) dispatchIntended(ctx context.Context, report *Report) {
	if len(d.claims) == 0 {
		return
	}
	v, ok := d.read(ctx, report)
	if !ok {
		return
	}
	for _, effect := range v.work.Effects {
		own := d.claims[keyOf(effect.RunID, effect.InvocationID)]
		if effect.RunTerminal || effect.State != implementation.EffectStateIntended || own == nil || effect.Connector != d.connector.Name() {
			continue
		}
		if effect.Kind == implementation.EffectKindStart {
			d.sendStart(ctx, own, effect, report)
			continue
		}
		if _, err := d.repo.RecordDispatch(ctx, own.fence, effect.OperationID); err != nil {
			report.fail(fmt.Errorf("record dispatch of abort %s: %w", effect.OperationID, err))
			continue
		}
		status, err := d.terminate(ctx, effect.OperationID, effect.StartOperationID)
		if err != nil {
			report.fail(err)
			continue
		}
		d.recordOutcome(ctx, own, effect.OperationID, status, report)
	}
}

// sendStart sends a start with the launch source's request, recording its
// write-ahead dispatch first when it is still intended. A source whose manifest
// no longer matches the stored digest sends nothing.
func (d *Dispatcher) sendStart(ctx context.Context, own *ownClaim, effect repository.PendingEffect, report *Report) {
	launch, err := d.launch(ctx, effect.RunID, effect.InvocationID)
	if err != nil {
		report.fail(err)
		return
	}
	if digest := connector.ManifestSHA256(launch.Manifest); digest != effect.ManifestSHA256 {
		report.fail(fmt.Errorf("launch source manifest for %s is %s, the start recorded %s: nothing sent", effect.InvocationID, digest,
			effect.ManifestSHA256))
		return
	}
	if effect.State == implementation.EffectStateIntended {
		if _, err := d.repo.RecordDispatch(ctx, own.fence, effect.OperationID); err != nil {
			report.fail(fmt.Errorf("record dispatch of start %s: %w", effect.OperationID, err))
			return
		}
	}
	callCtx, cancel := d.call(ctx)
	status, err := d.connector.Start(callCtx, connector.StartRequest{OperationID: effect.OperationID, RunID: effect.RunID,
		InvocationID: effect.InvocationID, Workspace: effect.WorkspaceRef, Manifest: launch.Manifest, ManifestSHA256: effect.ManifestSHA256,
		Credentials: launch.Credentials, Services: launch.Services, Network: launch.Network})
	cancel()
	if err != nil {
		report.fail(fmt.Errorf("start %s: %w", effect.OperationID, err))
		return
	}
	if status.Observation == implementation.EffectObservationNotFound {
		return
	}
	d.recordOutcome(ctx, own, effect.OperationID, status, report)
}

func (d *Dispatcher) recordOutcome(ctx context.Context, own *ownClaim, operationID string, status connector.Status, report *Report) {
	if _, err := d.repo.RecordEffectOutcome(ctx, own.fence, operationID, status.Observation, status.Ref); err != nil {
		report.fail(fmt.Errorf("record outcome %s of %s: %w", status.Observation, operationID, err))
	}
}

func (d *Dispatcher) launch(ctx context.Context, runID, invocationID string) (Launch, error) {
	callCtx, cancel := d.call(ctx)
	defer cancel()
	launch, err := d.launches.Launch(callCtx, runID, invocationID)
	if err != nil {
		return Launch{}, fmt.Errorf("launch source for %s: %w", invocationID, err)
	}
	return launch, nil
}

func (d *Dispatcher) observe(ctx context.Context, startOp string) (connector.Status, error) {
	callCtx, cancel := d.call(ctx)
	defer cancel()
	status, err := d.connector.Observe(callCtx, startOp)
	if err != nil {
		return connector.Status{}, fmt.Errorf("observe %s: %w", startOp, err)
	}
	return status, nil
}

func (d *Dispatcher) terminate(ctx context.Context, abortOp, startOp string) (connector.Status, error) {
	callCtx, cancel := d.call(ctx)
	defer cancel()
	status, err := d.connector.Terminate(callCtx, abortOp, startOp)
	if err != nil {
		return connector.Status{}, fmt.Errorf("terminate %s (abort %s): %w", startOp, abortOp, err)
	}
	return status, nil
}

// Step 10: claim new invocations, trying at most C per tick, each after asking
// the launch source for its workspace and manifest. Selection: at most one
// invocation per run, none from a run whose claim is active (a hint; Claim
// re-checks), and invocations whose Launch failed in an earlier tick come after
// the others, so neither a busy run's waiting invocations nor a failing launch
// source uses up the tick's tries.
func (d *Dispatcher) claimNew(ctx context.Context, report *Report) {
	work, err := d.repo.PendingWork(ctx)
	if err != nil {
		report.fail(fmt.Errorf("read pending work: %w", err))
		return
	}
	busy := map[string]bool{}
	for _, claim := range work.Claims {
		busy[claim.RunID] = true
	}
	chosen := map[string]repository.Invocation{}
	var runs []string
	for _, invocation := range work.Claimable {
		if busy[invocation.RunID] {
			continue
		}
		previous, seen := chosen[invocation.RunID]
		switch {
		case !seen:
			runs = append(runs, invocation.RunID)
			chosen[invocation.RunID] = invocation
		case d.failedLaunches[keyOf(previous.RunID, previous.ID)] && !d.failedLaunches[keyOf(invocation.RunID, invocation.ID)]:
			chosen[invocation.RunID] = invocation
		}
	}
	candidates := make([]repository.Invocation, 0, len(runs))
	for _, runID := range runs {
		candidates = append(candidates, chosen[runID])
	}
	sort.SliceStable(candidates, func(i, j int) bool {
		return !d.failedLaunches[keyOf(candidates[i].RunID, candidates[i].ID)] && d.failedLaunches[keyOf(candidates[j].RunID, candidates[j].ID)]
	})
	for tries := 0; tries < len(candidates) && int64(tries) < d.capacity; tries++ {
		if atCapacity := d.claim(ctx, candidates[tries], report); atCapacity {
			return
		}
	}
}

// claim asks the launch source, then claims. A run found busy or a factory found
// at capacity is waiting, not a failure; atCapacity ends this tick's tries,
// which would all be refused.
func (d *Dispatcher) claim(ctx context.Context, invocation repository.Invocation, report *Report) (atCapacity bool) {
	key := keyOf(invocation.RunID, invocation.ID)
	launch, err := d.launch(ctx, invocation.RunID, invocation.ID)
	if err != nil {
		d.failedLaunches[key] = true
		report.fail(err)
		return false
	}
	_, claim, err := d.repo.Claim(ctx, invocation.RunID, repository.ClaimRequest{InvocationID: invocation.ID, Owner: d.owner,
		Capacity: d.capacity, Connector: d.connector.Name(), WorkspaceRef: launch.WorkspaceRef,
		ManifestSHA256: connector.ManifestSHA256(launch.Manifest), Lease: d.options.Lease})
	switch {
	case errors.Is(err, implementation.ErrFactoryAtCapacity):
		return true
	case errors.Is(err, implementation.ErrRunBusy):
		return false
	case err != nil:
		report.fail(fmt.Errorf("claim %s: %w", invocation.ID, err))
		return false
	}
	delete(d.failedLaunches, key)
	d.claims[key] = &ownClaim{fence: claim.Fence(), claimID: claim.ClaimID, startOp: claim.StartOperationID}
	return false
}
