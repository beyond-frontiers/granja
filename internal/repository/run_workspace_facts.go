package repository

import (
	"context"
	"fmt"
)

// WorkspaceFacts is what an implementer attempt's workspace lifecycle reads
// about the attempt (TASK-008 proposal §10, Amendment A1), as of one read.
type WorkspaceFacts struct {
	RunID, AttemptID, TaskID string
	DependsOn                []string    // the task's direct dependencies as stored, whatever the task's state
	Position                 int64       // the task's plan position
	CandidateCommit          string      // the attempt's C5 candidate commit; "" until it reported one
	Start                    *StartTrace // the attempt's start; nil when it has none
}

// WorkspaceFacts reads, in one read transaction, the facts of the run's
// implementer attempt in any run or attempt state: ErrRunNotFound for an
// unknown run, ErrAttemptNotFound for an ID that is not one of the run's
// attempts, ErrAttemptRole for a non-implementer attempt. Like Workspace, it
// takes any ID. It commits nothing.
func (r *RunControlRepository) WorkspaceFacts(ctx context.Context, runID, attemptID string) (*WorkspaceFacts, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin workspace facts read: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, _, err := loadRunControl(ctx, tx, runID); err != nil {
		return nil, err
	}
	attempt, err := loadImplementerAttempt(ctx, tx, runID, attemptID)
	if err != nil {
		return nil, err
	}
	task, err := loadTask(ctx, tx, runID, attempt.taskID)
	if err != nil {
		return nil, err
	}
	facts := &WorkspaceFacts{RunID: runID, AttemptID: attemptID, TaskID: attempt.taskID, DependsOn: task.dependsOn,
		CandidateCommit: attempt.candidateCommit}
	if err := tx.QueryRowContext(ctx, `SELECT position FROM implementation_tasks WHERE run_id = ? AND task_id = ?`,
		runID, attempt.taskID).Scan(&facts.Position); err != nil {
		return nil, fmt.Errorf("read task position: %w", err)
	}
	if facts.Start, err = attemptStartTrace(ctx, tx, runID, attemptID); err != nil {
		return nil, err
	}
	return facts, nil
}
