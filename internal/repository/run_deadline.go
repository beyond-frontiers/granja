package repository

import (
	"context"
	"database/sql"

	"granja/internal/implementation"
)

// The fixed message of the run deadline stop (TASK-006 D9).
const runDeadlineReached = "run deadline reached"

// ExpireRun stops a queued or running run whose stored deadline has passed as
// budget_exhausted/budget_limit, naming no task; every active or reported
// attempt is revoked in the same commit. It runs past the deadline by design and
// is ErrDeadlineNotReached, changing nothing, until the server clock is strictly
// after the deadline.
func (r *RunControlRepository) ExpireRun(ctx context.Context, runID string, expectedVersion int64) (*RunControl, error) {
	stop := RunStopRequest{Event: implementation.RunEventExhaustBudget, Code: implementation.StopBudgetLimit, Message: runDeadlineReached}
	return r.commit(ctx, runID, expectedVersion, controlCommand{
		name:          "ExpireRun",
		event:         stop.Event,
		afterDeadline: true,
		apply: func(ctx context.Context, tx *sql.Tx, current RunControl, next *RunControl) error {
			_, deadline, err := storedBudget(ctx, tx, runID)
			if err != nil {
				return err
			}
			if !r.now().UTC().After(deadline) {
				return implementation.ErrDeadlineNotReached
			}
			return applyRunStop(ctx, tx, current, next, stop)
		},
	})
}
