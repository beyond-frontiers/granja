package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"granja/internal/authority"
	"granja/internal/implementation"
)

// ResolveAttemptTarget resolves the authority target of an addressed attempt from
// the store alone (D11): the attempt's run and task, the project of the run's
// stored request, the profile of its stored policy, the admitting caller as owner,
// and as CurrentAttemptID the task's one active attempt, or "" when it has none, so
// that authority.Authorize denies every report. It reads no request payload and
// writes nothing. An unknown attempt is authority.ErrResourceNotFound.
//
// The target is a read, not a lock: ReportAttempt and FailAttempt re-check the
// attempt inside their own transaction.
func (r *RunControlRepository) ResolveAttemptTarget(ctx context.Context, attemptID string) (authority.Target, error) {
	var runID, taskID, ownerID, currentAttemptID string
	var request, policy []byte
	// One statement, so every field comes from the same committed snapshot.
	err := r.db.QueryRowContext(ctx, `SELECT a.run_id, a.task_id, k.caller_id, runs.request, runs.policy,
		coalesce((SELECT current.id FROM implementation_attempts current
			WHERE current.run_id = a.run_id AND current.task_id = a.task_id AND current.state = ?), '')
		FROM implementation_attempts a
		JOIN implementation_runs runs ON runs.id = a.run_id
		JOIN implementation_run_keys k ON k.run_id = a.run_id
		WHERE a.id = ?`, implementation.AttemptStateActive, attemptID).
		Scan(&runID, &taskID, &ownerID, &request, &policy, &currentAttemptID)
	if errors.Is(err, sql.ErrNoRows) {
		return authority.Target{}, authority.ErrResourceNotFound
	}
	if err != nil {
		return authority.Target{}, fmt.Errorf("resolve attempt: %w", err)
	}
	decoded, err := implementation.DecodeRequest(request)
	if err != nil {
		return authority.Target{}, fmt.Errorf("decode retained request: %w", err)
	}
	var admitted AdmissionPolicy
	if err := json.Unmarshal(policy, &admitted); err != nil {
		return authority.Target{}, fmt.Errorf("decode retained policy: %w", err)
	}
	return authority.Target{
		ProjectID:        decoded.Target.ProjectID,
		ProfileID:        admitted.ProfileID,
		OwnerID:          ownerID,
		RunID:            runID,
		TaskID:           taskID,
		AttemptID:        attemptID,
		CurrentAttemptID: currentAttemptID,
	}, nil
}
