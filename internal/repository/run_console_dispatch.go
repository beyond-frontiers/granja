package repository

import (
	"context"
	"database/sql"
	"fmt"

	"granja/internal/implementation"
)

// ConsoleInvocation is one durable invocation with its kind and gate as stored,
// its role, its claims and effects, and its deadline. Gate is nil unless it is
// an evaluation. Role is the traces plan's (Terms): a planning invocation is the
// planner's, an implementer invocation the implementer's, and an evaluation the
// producer's of its gate's evidence purpose (tester for task_check and
// final_proof, reviewer for review). StartedAt and DeadlineAt are as stored.
type ConsoleInvocation struct {
	ID             string
	Kind           InvocationKind
	Gate           *string
	Role           string
	StartedVersion int64
	StartedAt      string
	DeadlineAt     string
	Claims         []ConsoleClaim  // In epoch order.
	Effects        []ConsoleEffect // The start, then the abort.
	Trace          ConsoleTrace
}

// TraceStatus is what the console says about an invocation's worker trace
// summary (console plan, Console read model).
type TraceStatus string

const (
	TraceAccepted TraceStatus = "accepted"
	TraceRejected TraceStatus = "rejected"
	// TraceAwaiting: no summary row while a claim of the invocation is active.
	// A worker sends its summary only when the invocation ends.
	TraceAwaiting TraceStatus = "awaiting"
	// TraceNone: no summary row and no active claim.
	TraceNone TraceStatus = "none"
)

// ConsoleTrace is an invocation's trace status. Reason is the stored rejection
// reason, empty unless rejected. Figures are never part of it: only the
// operator API derives them, from the accepted summary's bytes.
type ConsoleTrace struct {
	Status TraceStatus
	Reason string
}

// ConsoleInvocationDetail is one invocation as the invocation endpoint reads
// it. Summary is the accepted summary's bytes exactly as stored, nil for any
// other trace status.
type ConsoleInvocationDetail struct {
	RunID      string
	Invocation ConsoleInvocation
	Summary    []byte
}

// Invocation reads one invocation of a run in one read-only transaction. An
// unknown run is ErrRunNotFound; an invocation the run does not have is
// ErrInvocationNotFound.
func (c *RunConsole) Invocation(ctx context.Context, runID, invocationID string) (*ConsoleInvocationDetail, error) {
	tx, err := c.beginRead(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	if _, _, err := loadRunControl(ctx, tx, runID); err != nil {
		return nil, err
	}
	invocations, err := consoleInvocations(ctx, tx, runID)
	if err != nil {
		return nil, err
	}
	for _, invocation := range invocations {
		if invocation.ID != invocationID {
			continue
		}
		detail := &ConsoleInvocationDetail{RunID: runID, Invocation: invocation}
		if invocation.Trace.Status == TraceAccepted {
			stored, err := loadTraceSummary(ctx, tx, runID, invocationID)
			if err != nil {
				return nil, fmt.Errorf("read accepted trace summary: %w", err)
			}
			detail.Summary = stored.Summary
		}
		return detail, nil
	}
	return nil, ErrInvocationNotFound
}

// ConsoleClaim is one dispatch claim of an invocation. EndCause is nil while active.
type ConsoleClaim struct {
	Epoch    int64
	State    implementation.ClaimState
	EndCause *string
}

// ConsoleEffect is one effect intent. OutcomeVersion is the run version of the
// commit that recorded its outcome: nil until then, and for a stopped run's
// abort, whose outcome RecordShutdown writes with no version.
type ConsoleEffect struct {
	OperationID     string
	InvocationID    string
	Kind            implementation.EffectKind
	State           implementation.EffectState
	IntendedVersion int64
	OutcomeVersion  *int64
}

// ConsoleStopCause is why a run stopped blocked/unsafe_recovery (console plan
// Scenario 5): its stop record, the stop transition's version and the effect
// whose outcome caused the stop. Effect is nil when no effect did, as for an
// unknown or above-reservation settlement: the stop message is then the cause.
type ConsoleStopCause struct {
	Stop    ConsoleStop
	Version int64
	Effect  *ConsoleEffect
}

// consoleInvocations reads the run's invocations in begin order with their
// claims and effects.
func consoleInvocations(ctx context.Context, tx *sql.Tx, runID string) ([]ConsoleInvocation, error) {
	claims, err := consoleClaims(ctx, tx, runID)
	if err != nil {
		return nil, err
	}
	effects, err := consoleEffects(ctx, tx, runID)
	if err != nil {
		return nil, err
	}
	summaries, err := loadTraceSummaryStatuses(ctx, tx, runID)
	if err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT invocation_id, kind, coalesce(gate, ''), started_version, started_at, deadline_at
		FROM implementation_invocations WHERE run_id = ? ORDER BY started_version, invocation_id`, runID)
	if err != nil {
		return nil, fmt.Errorf("read run invocations: %w", err)
	}
	defer rows.Close()
	var invocations []ConsoleInvocation
	for rows.Next() {
		var invocation ConsoleInvocation
		var gate string
		if err := rows.Scan(&invocation.ID, &invocation.Kind, &gate, &invocation.StartedVersion, &invocation.StartedAt,
			&invocation.DeadlineAt); err != nil {
			return nil, fmt.Errorf("read run invocations: %w", err)
		}
		invocation.Gate = optionalText(gate)
		if invocation.Role, err = invocationRole(invocation.Kind, gate); err != nil {
			return nil, err
		}
		invocation.Claims = claims[invocation.ID]
		summary, summarized := summaries[invocation.ID]
		invocation.Trace = invocationTrace(summary, summarized, invocation.Claims)
		for _, effect := range effects {
			if effect.InvocationID == invocation.ID {
				invocation.Effects = append(invocation.Effects, effect)
			}
		}
		invocations = append(invocations, invocation)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read run invocations: %w", err)
	}
	return invocations, nil
}

// invocationTrace decides an invocation's trace status. A summary row decides it
// when present; without one, an active claim means the summary may still come.
func invocationTrace(summary TraceSummaryRecord, summarized bool, claims []ConsoleClaim) ConsoleTrace {
	if summarized {
		return ConsoleTrace{Status: TraceStatus(summary.Status), Reason: summary.Reason}
	}
	for _, claim := range claims {
		if claim.State == implementation.ClaimStateActive {
			return ConsoleTrace{Status: TraceAwaiting}
		}
	}
	return ConsoleTrace{Status: TraceNone}
}

// invocationRole is the role of a stored invocation (see ConsoleInvocation); an
// evaluation's gate is read as storedInvocationPhase reads it.
func invocationRole(kind InvocationKind, gate string) (string, error) {
	switch kind {
	case InvocationPlanning:
		return string(implementation.EvidenceProducerPlanner), nil
	case InvocationImplementer:
		return implementerRole, nil
	case InvocationEvaluation:
		rule, err := storedGateRule(gate)
		if err != nil {
			return "", err
		}
		return string(rule.producer), nil
	}
	return "", fmt.Errorf("stored invocation kind %q is not planning, implementer or evaluation", kind)
}

// consoleClaims reads the run's claims by invocation, in epoch order.
func consoleClaims(ctx context.Context, tx *sql.Tx, runID string) (map[string][]ConsoleClaim, error) {
	rows, err := tx.QueryContext(ctx, `SELECT invocation_id, epoch, state, end_cause FROM implementation_claims
		WHERE run_id = ? ORDER BY invocation_id, epoch`, runID)
	if err != nil {
		return nil, fmt.Errorf("read run claims: %w", err)
	}
	defer rows.Close()
	claims := make(map[string][]ConsoleClaim)
	for rows.Next() {
		var invocationID string
		var claim ConsoleClaim
		var endCause sql.NullString
		if err := rows.Scan(&invocationID, &claim.Epoch, &claim.State, &endCause); err != nil {
			return nil, fmt.Errorf("read run claims: %w", err)
		}
		claim.EndCause = optionalText(endCause.String)
		claims[invocationID] = append(claims[invocationID], claim)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read run claims: %w", err)
	}
	return claims, nil
}

// consoleEffects reads the run's effects in intent order, an invocation's start
// before its abort.
func consoleEffects(ctx context.Context, tx *sql.Tx, runID string) ([]ConsoleEffect, error) {
	rows, err := tx.QueryContext(ctx, `SELECT operation_id, invocation_id, kind, state, intended_version, outcome_version
		FROM implementation_effects WHERE run_id = ? ORDER BY intended_version, invocation_id, kind = ?`,
		runID, implementation.EffectKindAbort)
	if err != nil {
		return nil, fmt.Errorf("read run effects: %w", err)
	}
	defer rows.Close()
	var effects []ConsoleEffect
	for rows.Next() {
		var effect ConsoleEffect
		var outcomeVersion sql.NullInt64
		if err := rows.Scan(&effect.OperationID, &effect.InvocationID, &effect.Kind, &effect.State, &effect.IntendedVersion,
			&outcomeVersion); err != nil {
			return nil, fmt.Errorf("read run effects: %w", err)
		}
		if outcomeVersion.Valid {
			effect.OutcomeVersion = &outcomeVersion.Int64
		}
		effects = append(effects, effect)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read run effects: %w", err)
	}
	return effects, nil
}

// consoleStopCause reads why a run stopped blocked/unsafe_recovery; it is nil
// for every other run. The stop transition is the run's transition into its
// stopped state: a terminal run takes no later transition.
func consoleStopCause(ctx context.Context, tx *sql.Tx, control RunControl) (*ConsoleStopCause, error) {
	if control.Position.State != implementation.RunStateBlocked || control.Stop == nil ||
		control.Stop.Code != implementation.StopUnsafeRecovery {
		return nil, nil
	}
	var version sql.NullInt64
	if err := tx.QueryRowContext(ctx, `SELECT min(version) FROM implementation_transitions WHERE run_id = ? AND to_state = ?`,
		control.RunID, control.Position.State).Scan(&version); err != nil {
		return nil, fmt.Errorf("read stop transition: %w", err)
	}
	if !version.Valid {
		return nil, fmt.Errorf("stopped run %s has no stop transition", control.RunID)
	}
	effects, err := consoleEffects(ctx, tx, control.RunID)
	if err != nil {
		return nil, err
	}
	return &ConsoleStopCause{Stop: consoleStop(*control.Stop), Version: version.Int64,
		Effect: stopCauseEffect(effects, version.Int64)}, nil
}

// stopCauseEffect is the effect whose outcome stopped the run at stopVersion:
// its outcome_version is the stop's version and its state is unknown (an
// indeterminate start or abort) or, for an abort, failed (a refused abort), the
// only outcomes NextEffectState stops a run for. The state matters: every stop
// cancels each intended start with the stop's version (stopDispatch), and a
// settlement stop has no cause effect. nil when no effect caused the stop.
func stopCauseEffect(effects []ConsoleEffect, stopVersion int64) *ConsoleEffect {
	for _, effect := range effects {
		if effect.OutcomeVersion == nil || *effect.OutcomeVersion != stopVersion {
			continue
		}
		if effect.State == implementation.EffectStateUnknown ||
			(effect.Kind == implementation.EffectKindAbort && effect.State == implementation.EffectStateFailed) {
			return &effect
		}
	}
	return nil
}
