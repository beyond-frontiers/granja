package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"granja/internal/implementation"
)

// The reads the dispatcher's reconciliation needs beyond 007b's PendingWork
// lists (TASK-007 proposal §4, §4a; slice 007d): which unclaimed invocations
// Claim would accept, which runs are past their deadline, and everything
// recorded about a start operation, found by its operation ID alone.

// ExpiredRun is a queued or running run whose deadline has passed, with the
// version ExpireRun expects.
type ExpiredRun struct {
	RunID   string
	Version int64
}

// StartTrace is everything recorded about one start operation and its
// invocation (proposal §4a: every effect findable by its stable ID).
type StartTrace struct {
	OperationID, RunID, InvocationID string
	InvocationKind                   InvocationKind
	Connector, WorkspaceRef          string
	ManifestSHA256, EnvironmentRef   string
	State                            implementation.EffectState
	// AbortOperationID and AbortState are the invocation's abort; both are ""
	// when it has none.
	AbortOperationID string
	AbortState       implementation.EffectState
	RunTerminal      bool
	// AttemptState is an implementer invocation's own attempt's state; it is ""
	// for a planning or evaluation invocation, which reads no attempt, even when
	// its ID equals an attempt's.
	AttemptState implementation.AttemptState
	// Claim is the invocation's latest claim (highest epoch).
	Claim ClaimTrace
	// ReservedCalls are the invocation's reserved paid calls, in
	// (reserved_version, call_id) order: the order orphan settlement uses.
	ReservedCalls []string
}

// ClaimTrace is one claim row as the trace reports it.
type ClaimTrace struct {
	ClaimID, Owner string
	Epoch          int64
	State          implementation.ClaimState
	EndCause       implementation.ClaimEndCause // "" while active
	LeaseExpiresAt time.Time
}

// TraceStarts reads what is recorded about each start operation; an operation
// ID that names no start effect is absent from the result. It commits nothing.
func (r *RunControlRepository) TraceStarts(ctx context.Context, operationIDs []string) (map[string]StartTrace, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin start trace read: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	traces := map[string]StartTrace{}
	for _, operationID := range operationIDs {
		trace, err := traceStart(ctx, tx, operationID)
		if err != nil {
			return nil, err
		}
		if trace != nil {
			traces[operationID] = *trace
		}
	}
	return traces, nil
}

func traceStart(ctx context.Context, tx *sql.Tx, operationID string) (*StartTrace, error) {
	trace := StartTrace{OperationID: operationID}
	var runState implementation.RunState
	var abortID, abortState sql.NullString
	err := tx.QueryRowContext(ctx, `SELECT s.run_id, s.invocation_id, i.kind, s.connector, coalesce(s.workspace_ref, ''),
		coalesce(s.manifest_sha256, ''), coalesce(s.environment_ref, ''), s.state, a.operation_id, a.state, rc.state
		FROM implementation_effects s
		JOIN implementation_invocations i ON i.run_id = s.run_id AND i.invocation_id = s.invocation_id
		JOIN implementation_run_control rc ON rc.run_id = s.run_id
		LEFT JOIN implementation_effects a ON a.run_id = s.run_id AND a.invocation_id = s.invocation_id AND a.kind = ?
		WHERE s.operation_id = ? AND s.kind = ?`, implementation.EffectKindAbort, operationID, implementation.EffectKindStart).
		Scan(&trace.RunID, &trace.InvocationID, &trace.InvocationKind, &trace.Connector, &trace.WorkspaceRef, &trace.ManifestSHA256,
			&trace.EnvironmentRef, &trace.State, &abortID, &abortState, &runState)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read start trace: %w", err)
	}
	trace.AbortOperationID, trace.AbortState = abortID.String, implementation.EffectState(abortState.String)
	trace.RunTerminal = !runActive(runState)
	if trace.InvocationKind == InvocationImplementer {
		attempt, err := loadImplementerAttempt(ctx, tx, trace.RunID, trace.InvocationID)
		if err != nil {
			return nil, err
		}
		trace.AttemptState = attempt.state
	}
	var endCause sql.NullString
	var lease string
	if err := tx.QueryRowContext(ctx, `SELECT claim_id, owner, epoch, state, end_cause, lease_expires_at FROM implementation_claims
		WHERE run_id = ? AND invocation_id = ? ORDER BY epoch DESC LIMIT 1`, trace.RunID, trace.InvocationID).
		Scan(&trace.Claim.ClaimID, &trace.Claim.Owner, &trace.Claim.Epoch, &trace.Claim.State, &endCause, &lease); err != nil {
		return nil, fmt.Errorf("read start trace claim: %w", err)
	}
	trace.Claim.EndCause = implementation.ClaimEndCause(endCause.String)
	if trace.Claim.LeaseExpiresAt, err = parseTime(lease); err != nil {
		return nil, err
	}
	calls, err := tx.QueryContext(ctx, `SELECT call_id FROM implementation_spend WHERE run_id = ? AND invocation_id = ? AND state = ?
		ORDER BY reserved_version, call_id`, trace.RunID, trace.InvocationID, implementation.SpendStateReserved)
	if err != nil {
		return nil, fmt.Errorf("read reserved calls: %w", err)
	}
	for calls.Next() {
		var callID string
		if err := calls.Scan(&callID); err != nil {
			_ = calls.Close()
			return nil, fmt.Errorf("read reserved calls: %w", err)
		}
		trace.ReservedCalls = append(trace.ReservedCalls, callID)
	}
	if err := errors.Join(calls.Err(), calls.Close()); err != nil {
		return nil, fmt.Errorf("read reserved calls: %w", err)
	}
	return &trace, nil
}

// claimableInvocations keeps the unclaimed invocations Claim's run, phase and
// attempt guards accept now: the run is in the invocation's phase and an
// implementer invocation's attempt is active. The others (their run left their
// phase, or their attempt ended) can never be claimed; listing them as
// candidates would let them use up a run's turn.
func claimableInvocations(ctx context.Context, tx *sql.Tx, unclaimed []Invocation) ([]Invocation, error) {
	var claimable []Invocation
	for _, invocation := range unclaimed {
		control, _, err := loadRunControl(ctx, tx, invocation.RunID)
		if err != nil {
			return nil, err
		}
		phase, err := storedInvocationPhase(invocation)
		if err != nil {
			return nil, err
		}
		if control.Position.State != implementation.RunStateRunning || control.Position.Phase != phase {
			continue
		}
		if invocation.Kind == InvocationImplementer {
			attempt, err := loadImplementerAttempt(ctx, tx, invocation.RunID, invocation.ID)
			if err != nil {
				return nil, err
			}
			if attempt.state != implementation.AttemptStateActive {
				continue
			}
		}
		claimable = append(claimable, invocation)
	}
	return claimable, nil
}

// expiredRuns lists the queued and running runs whose deadline now is strictly
// after, in run ID order.
func expiredRuns(ctx context.Context, tx *sql.Tx, now time.Time) ([]ExpiredRun, error) {
	rows, err := tx.QueryContext(ctx, `SELECT c.run_id, c.version, r.deadline FROM implementation_run_control c
		JOIN implementation_runs r ON r.id = c.run_id WHERE c.state IN (?, ?) ORDER BY c.run_id`,
		implementation.RunStateQueued, implementation.RunStateRunning)
	if err != nil {
		return nil, fmt.Errorf("read run deadlines: %w", err)
	}
	defer rows.Close()
	var expired []ExpiredRun
	for rows.Next() {
		var run ExpiredRun
		var deadline string
		if err := rows.Scan(&run.RunID, &run.Version, &deadline); err != nil {
			return nil, fmt.Errorf("read run deadlines: %w", err)
		}
		at, err := parseTime(deadline)
		if err != nil {
			return nil, err
		}
		if now.After(at) {
			expired = append(expired, run)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read run deadlines: %w", err)
	}
	return expired, nil
}
