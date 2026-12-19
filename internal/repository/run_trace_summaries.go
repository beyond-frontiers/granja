package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// TraceSummaryRecord is ingest's decision. ContentSHA256 covers the original
// message even when rejected; only accepted messages retain bytes and versions.
type TraceSummaryRecord struct {
	Status, Reason       string
	TraceSchema, Semconv string
	ContentSHA256        string
	Summary              []byte
}

type TraceWriteOutcome string

const (
	TraceStored   TraceWriteOutcome = "stored"
	TraceReplay   TraceWriteOutcome = "replay"
	TraceConflict TraceWriteOutcome = "conflict"
)

// RecordTraceSummary keeps the first decision per invocation. The relaying
// claim is provenance, not write authority: a stop may already have revoked it.
func (r *RunControlRepository) RecordTraceSummary(ctx context.Context, claim ClaimFence, record TraceSummaryRecord) (TraceWriteOutcome, error) {
	var outcome TraceWriteOutcome
	err := r.writeOutsideCommit(ctx, "trace summary", func(tx *sql.Tx) error {
		digest, err := traceSummaryDigest(ctx, tx, claim.RunID, claim.InvocationID)
		if err == nil {
			outcome = TraceConflict
			if digest == record.ContentSHA256 {
				outcome = TraceReplay
			}
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("look up trace summary: %w", err)
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO implementation_trace_summaries
			(run_id, invocation_id, claim_epoch, trace_schema, semconv, status, reason, content_sha256, summary, received_at)
			VALUES (?, ?, ?, NULLIF(?, ''), NULLIF(?, ''), ?, NULLIF(?, ''), ?, ?, ?)`,
			claim.RunID, claim.InvocationID, claim.Epoch, record.TraceSchema, record.Semconv,
			record.Status, record.Reason, record.ContentSHA256, record.Summary, formatTime(r.now()))
		if err != nil {
			return fmt.Errorf("insert trace summary: %w", err)
		}
		outcome = TraceStored
		return nil
	})
	if err != nil {
		return "", err
	}
	return outcome, nil
}

func traceSummaryDigest(ctx context.Context, tx *sql.Tx, runID, invocationID string) (string, error) {
	var digest string
	err := tx.QueryRowContext(ctx, `SELECT content_sha256 FROM implementation_trace_summaries
		WHERE run_id = ? AND invocation_id = ?`, runID, invocationID).Scan(&digest)
	return digest, err
}

type storedTraceSummary struct {
	TraceSummaryRecord
	ClaimEpoch int64
	ReceivedAt time.Time
}

// loadTraceSummary reads within the caller's snapshot. sql.ErrNoRows means
// no worker trace, distinct from a stored rejection.
func loadTraceSummary(ctx context.Context, tx *sql.Tx, runID, invocationID string) (storedTraceSummary, error) {
	var row storedTraceSummary
	var received string
	err := tx.QueryRowContext(ctx, `SELECT claim_epoch, COALESCE(trace_schema, ''), COALESCE(semconv, ''),
		status, COALESCE(reason, ''), content_sha256, summary, received_at
		FROM implementation_trace_summaries WHERE run_id = ? AND invocation_id = ?`, runID, invocationID).
		Scan(&row.ClaimEpoch, &row.TraceSchema, &row.Semconv, &row.Status, &row.Reason, &row.ContentSHA256, &row.Summary, &received)
	if err != nil {
		return storedTraceSummary{}, err
	}
	row.ReceivedAt, err = parseTime(received)
	return row, err
}

// loadTraceSummaryStatuses reads, within the caller's snapshot, the status and
// reason of each of a run's summary rows by invocation. An invocation without a
// row is absent from the map.
func loadTraceSummaryStatuses(ctx context.Context, tx *sql.Tx, runID string) (map[string]TraceSummaryRecord, error) {
	rows, err := tx.QueryContext(ctx, `SELECT invocation_id, status, COALESCE(reason, '')
		FROM implementation_trace_summaries WHERE run_id = ?`, runID)
	if err != nil {
		return nil, fmt.Errorf("read trace summary statuses: %w", err)
	}
	defer rows.Close()
	statuses := make(map[string]TraceSummaryRecord)
	for rows.Next() {
		var invocationID string
		var record TraceSummaryRecord
		if err := rows.Scan(&invocationID, &record.Status, &record.Reason); err != nil {
			return nil, fmt.Errorf("read trace summary statuses: %w", err)
		}
		statuses[invocationID] = record
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read trace summary statuses: %w", err)
	}
	return statuses, nil
}
