package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"time"

	"granja/internal/implementation"
)

// NoRunsRecorded is what the runs list says when the database holds no run
// (console plan Scenario 10).
const NoRunsRecorded = "no runs recorded in this database"

// CapacityNotRecorded is the Factory view's agent capacity: GRANJA_MAX_AGENTS is
// the dispatcher's process configuration, not a stored fact.
const CapacityNotRecorded = "capacity not recorded"

// ConsoleRunFilter selects runs for the runs list; an empty field selects every value.
type ConsoleRunFilter struct {
	State     implementation.RunState
	ProjectID string
}

// ConsoleRunList is the runs list. Message is NoRunsRecorded when the database
// holds no run at all, and "" otherwise, also when the filter matches no run.
type ConsoleRunList struct {
	Runs    []ConsoleRunRow // In run ID order.
	Message string
}

// ConsoleRunRow is one run of the runs list. Summary is the run detail's.
type ConsoleRunRow struct {
	RunID     string
	State     implementation.RunState
	Phase     implementation.RunPhase
	ProjectID string
	Version   int64
	UpdatedAt string // RFC 3339, as stored.
	Summary   string
}

// Runs lists the runs the filter selects, in one read-only transaction.
func (c *RunConsole) Runs(ctx context.Context, filter ConsoleRunFilter) (*ConsoleRunList, error) {
	tx, err := c.beginRead(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	details, err := readRunDetails(ctx, tx)
	if err != nil {
		return nil, err
	}
	list := &ConsoleRunList{}
	if len(details) == 0 {
		list.Message = NoRunsRecorded
	}
	for _, d := range details {
		if (filter.State != "" && d.State != filter.State) || (filter.ProjectID != "" && d.Target.ProjectID != filter.ProjectID) {
			continue
		}
		list.Runs = append(list.Runs, ConsoleRunRow{RunID: d.RunID, State: d.State, Phase: d.Phase, ProjectID: d.Target.ProjectID,
			Version: d.Version, UpdatedAt: d.UpdatedAt, Summary: d.Summary})
	}
	return list, nil
}

// ConsoleFactoryView is the Factory view in two parts. Recorded holds stored
// facts only, so it is equal across reads while no row changes, whatever the
// clock. AtReadTime holds the comparisons against the server clock, with the
// reading they used.
type ConsoleFactoryView struct {
	Recorded   ConsoleFactoryFacts
	AtReadTime ConsoleReadTimeFacts
}

// ConsoleFactoryFacts is what the factory's records say. HeldSlots is the number
// of Agents rows, the load Claim admits against; Capacity is always
// CapacityNotRecorded. NeedsAttention is in run ID order; one run's rows are its
// unsafe-recovery stop, then its effects in begin order (start before abort),
// then its unknown accounting.
type ConsoleFactoryFacts struct {
	Agents         []ConsoleAgent
	HeldSlots      int64
	Capacity       string
	NeedsAttention []ConsoleAttention
	Spend          ConsoleSpend
	Queue          ConsoleQueue
}

// ConsoleAgent is one held agent slot (heldSlots), in run and invocation ID
// order. The claim is the invocation's active claim, or, with none active, the
// claim that recorded its abort. RenewedAt is that claim's last lease renewal
// as stored, nil when never renewed; AbortState is nil when the invocation has
// no abort.
type ConsoleAgent struct {
	RunID        string
	InvocationID string
	ClaimEpoch   int64
	ClaimState   implementation.ClaimState
	RenewedAt    *string
	AbortState   *implementation.EffectState
}

// ConsoleAttentionReason says why a needs-attention row is listed.
type ConsoleAttentionReason string

const (
	// AttentionUnsafeRecoveryStop: the run stopped blocked/unsafe_recovery;
	// StopCause names the recorded cause.
	AttentionUnsafeRecoveryStop ConsoleAttentionReason = "unsafe_recovery_stop"
	// AttentionAbortNotConfirmedGone: an abort in a slot-holding state
	// (slotHoldingAborts): its process is not confirmed gone.
	AttentionAbortNotConfirmedGone ConsoleAttentionReason = "abort_not_confirmed_gone"
	// AttentionStartUnknown: a start whose outcome is unknown.
	AttentionStartUnknown ConsoleAttentionReason = "start_unknown"
	// AttentionUsageAccountingUnknown: SummarizeUsage finds the run's accounting unknown.
	AttentionUsageAccountingUnknown ConsoleAttentionReason = "usage_accounting_unknown"
)

// ConsoleAttention is one needs-attention row and its recorded cause: StopCause
// for an unsafe-recovery stop (its Effect is nil when the stop message is the
// cause), Effect for an abort or start effect, the run alone for unknown
// accounting (Spend has its figures).
type ConsoleAttention struct {
	Reason    ConsoleAttentionReason
	RunID     string
	StopCause *ConsoleStopCause
	Effect    *ConsoleEffect
}

// ConsoleSpend is each run's usage as SummarizeUsage derives it, in run ID
// order, and the factory total; Total is nil when no run is recorded.
type ConsoleSpend struct {
	Runs  []ConsoleRunSpend
	Total *ConsoleSpendTotal
}

// ConsoleRunSpend is one run's usage. ModelCostUSDCents is nil whenever
// accounting is unknown.
type ConsoleRunSpend struct {
	RunID                     string
	ModelCostUSDCents         *int64
	ReservedModelCostUSDCents int64
	Accounting                implementation.UsageAccounting
}

// ConsoleSpendTotal sums the IncludedRuns, the runs whose accounting is known;
// the UnknownAccountingRuns are left out, and Note says how many.
type ConsoleSpendTotal struct {
	ModelCostUSDCents         int64
	ReservedModelCostUSDCents int64
	IncludedRuns              int64
	UnknownAccountingRuns     int64
	Note                      string
}

// ConsoleQueue is what waits, side by side and with no stated cause: queued
// runs, and begun, never-claimed invocations of running runs (PendingWork's
// Unclaimed), both in run ID order.
type ConsoleQueue struct {
	Runs        []ConsoleQueuedRun
	Invocations []ConsoleQueuedInvocation
}

// ConsoleQueuedRun is a queued run; AcceptedAt is as stored.
type ConsoleQueuedRun struct {
	RunID      string
	AcceptedAt string
}

// ConsoleQueuedInvocation is a begun invocation no claim has taken; StartedAt is as stored.
type ConsoleQueuedInvocation struct {
	RunID        string
	InvocationID string
	Kind         InvocationKind
	StartedAt    string
}

// ConsoleReadTimeFacts are the needs-attention rows that compare a stored time
// with the server clock reading ReadAt (RFC 3339), using PendingWork's
// predicates: a lease or a deadline still holds at its instant.
type ConsoleReadTimeFacts struct {
	ReadAt        string
	ExpiredLeases []ConsoleExpiredLease // Active claims whose lease has expired (LeaseExpired).
	PastDeadline  []ConsolePastDeadline // Queued or running runs past their deadline (expiredRuns).
}

// ConsoleExpiredLease is an active claim whose lease has expired; LeaseExpiresAt is as stored.
type ConsoleExpiredLease struct {
	RunID          string
	InvocationID   string
	ClaimEpoch     int64
	LeaseExpiresAt string
}

// ConsolePastDeadline is a queued or running run past its deadline; DeadlineAt is as stored.
type ConsolePastDeadline struct {
	RunID      string
	State      implementation.RunState
	DeadlineAt string
}

// Factory reads the Factory view in one read-only transaction. clock is the
// server clock; it is read once, and only the AtReadTime part depends on it.
func (c *RunConsole) Factory(ctx context.Context, clock func() time.Time) (*ConsoleFactoryView, error) {
	if clock == nil {
		return nil, errors.New("factory view requires the server clock")
	}
	tx, err := c.beginRead(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	now := clock().UTC()
	details, err := readRunDetails(ctx, tx)
	if err != nil {
		return nil, err
	}
	agents, err := consoleAgents(ctx, tx)
	if err != nil {
		return nil, err
	}
	view := &ConsoleFactoryView{
		Recorded: ConsoleFactoryFacts{Agents: agents, HeldSlots: int64(len(agents)), Capacity: CapacityNotRecorded,
			NeedsAttention: needsAttention(details), Spend: factorySpend(details), Queue: factoryQueue(details)},
		AtReadTime: ConsoleReadTimeFacts{ReadAt: formatTime(now)},
	}
	if view.AtReadTime.ExpiredLeases, err = expiredLeases(ctx, tx, now); err != nil {
		return nil, err
	}
	if view.AtReadTime.PastDeadline, err = pastDeadline(ctx, tx, now, details); err != nil {
		return nil, err
	}
	return view, nil
}

// readRunDetails reads every run's detail, in run ID order.
func readRunDetails(ctx context.Context, tx *sql.Tx) ([]*ConsoleRunDetail, error) {
	rows, err := tx.QueryContext(ctx, `SELECT run_id FROM implementation_run_control ORDER BY run_id`)
	if err != nil {
		return nil, fmt.Errorf("read runs: %w", err)
	}
	var runIDs []string
	for rows.Next() {
		var runID string
		if err := rows.Scan(&runID); err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("read runs: %w", err)
		}
		runIDs = append(runIDs, runID)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return nil, fmt.Errorf("read runs: %w", err)
	}
	var details []*ConsoleRunDetail
	for _, runID := range runIDs {
		detail, err := readRunDetail(ctx, tx, runID)
		if err != nil {
			return nil, err
		}
		details = append(details, detail)
	}
	return details, nil
}

// consoleAgents is one row per held slot, from heldSlots.
func consoleAgents(ctx context.Context, tx *sql.Tx) ([]ConsoleAgent, error) {
	slots, err := heldSlots(ctx, tx)
	if err != nil {
		return nil, err
	}
	var agents []ConsoleAgent
	for _, slot := range slots {
		agent, err := consoleAgent(ctx, tx, slot)
		if err != nil {
			return nil, err
		}
		agents = append(agents, agent)
	}
	return agents, nil
}

// agentClaim is one claim of a held slot's invocation.
type agentClaim struct {
	id        string
	epoch     int64
	state     implementation.ClaimState
	renewedAt sql.NullString
}

// consoleAgent is a held slot's row: the invocation's active claim, or else the
// claim that recorded its abort (after a takeover the two differ), and the
// abort's state.
func consoleAgent(ctx context.Context, tx *sql.Tx, slot heldSlot) (ConsoleAgent, error) {
	agent := ConsoleAgent{RunID: slot.runID, InvocationID: slot.invocationID}
	var abortClaimID string
	var abortState implementation.EffectState
	err := tx.QueryRowContext(ctx, `SELECT claim_id, state FROM implementation_effects WHERE run_id = ? AND invocation_id = ? AND kind = ?`,
		slot.runID, slot.invocationID, implementation.EffectKindAbort).Scan(&abortClaimID, &abortState)
	switch {
	case err == nil:
		agent.AbortState = &abortState
	case !errors.Is(err, sql.ErrNoRows):
		return ConsoleAgent{}, fmt.Errorf("read held slot abort: %w", err)
	}
	claims, err := agentClaims(ctx, tx, slot)
	if err != nil {
		return ConsoleAgent{}, err
	}
	var active, aborting *agentClaim
	for i, claim := range claims {
		switch {
		case claim.state == implementation.ClaimStateActive:
			active = &claims[i]
		case claim.id == abortClaimID:
			aborting = &claims[i]
		}
	}
	shown := active
	if shown == nil {
		shown = aborting
	}
	if shown == nil {
		return ConsoleAgent{}, fmt.Errorf("held slot %s/%s has neither an active claim nor an abort", slot.runID, slot.invocationID)
	}
	agent.ClaimEpoch, agent.ClaimState, agent.RenewedAt = shown.epoch, shown.state, optionalText(shown.renewedAt.String)
	return agent, nil
}

// agentClaims reads a held slot's claims in epoch order.
func agentClaims(ctx context.Context, tx *sql.Tx, slot heldSlot) ([]agentClaim, error) {
	rows, err := tx.QueryContext(ctx, `SELECT claim_id, epoch, state, renewed_at FROM implementation_claims
		WHERE run_id = ? AND invocation_id = ? ORDER BY epoch`, slot.runID, slot.invocationID)
	if err != nil {
		return nil, fmt.Errorf("read held slot claims: %w", err)
	}
	defer rows.Close()
	var claims []agentClaim
	for rows.Next() {
		var claim agentClaim
		if err := rows.Scan(&claim.id, &claim.epoch, &claim.state, &claim.renewedAt); err != nil {
			return nil, fmt.Errorf("read held slot claims: %w", err)
		}
		claims = append(claims, claim)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read held slot claims: %w", err)
	}
	return claims, nil
}

// needsAttention lists, per run, its unsafe-recovery stop with the stop cause
// RunDetail reads, its aborts not confirmed gone and unknown starts, and its
// unknown usage accounting.
func needsAttention(details []*ConsoleRunDetail) []ConsoleAttention {
	var rows []ConsoleAttention
	for _, d := range details {
		if d.StopCause != nil {
			rows = append(rows, ConsoleAttention{Reason: AttentionUnsafeRecoveryStop, RunID: d.RunID, StopCause: d.StopCause})
		}
		for _, invocation := range d.Invocations {
			for _, effect := range invocation.Effects {
				if reason, listed := effectAttention(effect); listed {
					rows = append(rows, ConsoleAttention{Reason: reason, RunID: d.RunID, Effect: &effect})
				}
			}
		}
		if d.Usage.Accounting == implementation.UsageAccountingUnknown {
			rows = append(rows, ConsoleAttention{Reason: AttentionUsageAccountingUnknown, RunID: d.RunID})
		}
	}
	return rows
}

// effectAttention says whether an effect needs attention: an abort that still
// holds a slot (slotHoldingAborts), or a start whose outcome is unknown.
func effectAttention(effect ConsoleEffect) (ConsoleAttentionReason, bool) {
	switch {
	case effect.Kind == implementation.EffectKindAbort && slices.Contains(slotHoldingAborts, effect.State):
		return AttentionAbortNotConfirmedGone, true
	case effect.Kind == implementation.EffectKindStart && effect.State == implementation.EffectStateUnknown:
		return AttentionStartUnknown, true
	}
	return "", false
}

// factorySpend is each run's usage and the total over the runs whose accounting
// is known. No run, no total.
func factorySpend(details []*ConsoleRunDetail) ConsoleSpend {
	var spend ConsoleSpend
	if len(details) == 0 {
		return spend
	}
	total := &ConsoleSpendTotal{}
	for _, d := range details {
		spend.Runs = append(spend.Runs, ConsoleRunSpend{RunID: d.RunID, ModelCostUSDCents: d.Usage.ModelCostUSDCents,
			ReservedModelCostUSDCents: d.Usage.ReservedModelCostUSDCents, Accounting: d.Usage.Accounting})
		if d.Usage.Accounting != implementation.UsageAccountingKnown {
			total.UnknownAccountingRuns++
			continue
		}
		total.IncludedRuns++
		total.ModelCostUSDCents += *d.Usage.ModelCostUSDCents
		total.ReservedModelCostUSDCents += d.Usage.ReservedModelCostUSDCents
	}
	total.Note = unknownAccountingNote(total.UnknownAccountingRuns)
	spend.Total = total
	return spend
}

func unknownAccountingNote(runs int64) string {
	if runs == 1 {
		return "1 run with unknown accounting not included"
	}
	return fmt.Sprintf("%d runs with unknown accounting not included", runs)
}

// factoryQueue lists the queued runs and the running runs' invocations that no
// claim has taken.
func factoryQueue(details []*ConsoleRunDetail) ConsoleQueue {
	var queue ConsoleQueue
	for _, d := range details {
		switch d.State {
		case implementation.RunStateQueued:
			queue.Runs = append(queue.Runs, ConsoleQueuedRun{RunID: d.RunID, AcceptedAt: d.AcceptedAt})
		case implementation.RunStateRunning:
			for _, invocation := range d.Invocations {
				if len(invocation.Claims) == 0 {
					queue.Invocations = append(queue.Invocations, ConsoleQueuedInvocation{RunID: d.RunID, InvocationID: invocation.ID,
						Kind: invocation.Kind, StartedAt: invocation.StartedAt})
				}
			}
		}
	}
	return queue
}

// expiredLeases lists the active claims whose lease has expired at now, as
// PendingWork judges them (LeaseExpired), in run and invocation ID order.
func expiredLeases(ctx context.Context, tx *sql.Tx, now time.Time) ([]ConsoleExpiredLease, error) {
	rows, err := tx.QueryContext(ctx, `SELECT run_id, invocation_id, epoch, lease_expires_at FROM implementation_claims
		WHERE state = ? ORDER BY run_id, invocation_id`, implementation.ClaimStateActive)
	if err != nil {
		return nil, fmt.Errorf("read claim leases: %w", err)
	}
	defer rows.Close()
	var expired []ConsoleExpiredLease
	for rows.Next() {
		var lease ConsoleExpiredLease
		if err := rows.Scan(&lease.RunID, &lease.InvocationID, &lease.ClaimEpoch, &lease.LeaseExpiresAt); err != nil {
			return nil, fmt.Errorf("read claim leases: %w", err)
		}
		expiresAt, err := parseTime(lease.LeaseExpiresAt)
		if err != nil {
			return nil, err
		}
		if implementation.LeaseExpired(now, expiresAt) {
			expired = append(expired, lease)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read claim leases: %w", err)
	}
	return expired, nil
}

// pastDeadline lists the queued and running runs past their deadline at now,
// the runs PendingWork's ExpiredRuns lists.
func pastDeadline(ctx context.Context, tx *sql.Tx, now time.Time, details []*ConsoleRunDetail) ([]ConsolePastDeadline, error) {
	expired, err := expiredRuns(ctx, tx, now)
	if err != nil {
		return nil, err
	}
	var past []ConsolePastDeadline
	for _, run := range expired {
		i := slices.IndexFunc(details, func(d *ConsoleRunDetail) bool { return d.RunID == run.RunID })
		if i < 0 {
			return nil, fmt.Errorf("run %s past its deadline was not read", run.RunID)
		}
		past = append(past, ConsolePastDeadline{RunID: run.RunID, State: details[i].State, DeadlineAt: details[i].DeadlineAt})
	}
	return past, nil
}
