package repository

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"granja/internal/implementation"

	"github.com/google/uuid"
)

var ErrRunAdmissionConflict = errors.New("idempotency key already binds different request content")

// AdmissionPolicy is supplied by a trusted factory profile owner, not by
// request JSON. Snapshot must contain the complete non-secret profile definition
// matching ProfileID, Revision, Defaults and Ceilings. This store checks its JSON
// shape, not profile publication, authenticity or absence of credentials.
type AdmissionPolicy struct {
	ProfileID string                        `json:"profile_id"`
	Revision  string                        `json:"revision"`
	Snapshot  json.RawMessage               `json:"-"` // Stored separately, without JSON re-encoding.
	Defaults  implementation.ResolvedLimits `json:"defaults"`
	Ceilings  implementation.ResolvedLimits `json:"ceilings"`
}

// AdmissionReceipt is an internal immutable acceptance snapshot, not an HTTP
// response contract or the run's eventual current status.
type AdmissionReceipt struct {
	RunID         string                  `json:"run_id"`
	RequestDigest string                  `json:"request_digest"`
	State         implementation.RunState `json:"state"`
	AcceptedAt    time.Time               `json:"accepted_at"`
	Deadline      time.Time               `json:"deadline"`
}

type RunAdmission struct {
	Receipt AdmissionReceipt
	Request []byte
	Policy  AdmissionPolicy
	Limits  implementation.ResolvedLimits
}

type RunAdmissionRepository struct {
	db *sql.DB
}

func NewRunAdmissionRepository(db *sql.DB) *RunAdmissionRepository {
	return &RunAdmissionRepository{db: db}
}

// Admit requires a trusted, already authorized opaque caller identity and
// project/profile authority. It neither authorizes nor dispatches work. Public
// exposure still needs caller access rechecks, payload/retention policy and an
// approved HTTP boundary. Inputs must not be mutated concurrently with this call.
// Retry an uncertain outcome with the same caller/key/content; never delete a
// possibly committed record or manufacture a replacement key.
func (r *RunAdmissionRepository) Admit(ctx context.Context, caller, key string, request []byte, policy AdmissionPolicy, acceptedAt time.Time) (*RunAdmission, error) {
	return r.admit(ctx, caller, key, request, policy, acceptedAt, nil)
}

func (r *RunAdmissionRepository) admit(ctx context.Context, caller, key string, request []byte, policy AdmissionPolicy, acceptedAt time.Time, profiles *FactoryProfileRepository) (*RunAdmission, error) {
	if strings.TrimSpace(caller) == "" || strings.TrimSpace(key) == "" {
		return nil, errors.New("admission requires caller identity and idempotency key")
	}
	request = bytes.Clone(request)
	digest, err := implementation.RequestDigest(request)
	if err != nil {
		return nil, err
	}
	conn, release, err := borrowImplementationConnection(ctx, r.db)
	if err != nil {
		return nil, fmt.Errorf("borrow admission connection: %w", err)
	}
	defer release()
	tx, err := lockAdmission(ctx, conn)
	if err != nil {
		return nil, fmt.Errorf("lock admission writer: %w", err)
	}
	defer rollbackAdmission(ctx, conn, tx)

	existing, err := findRunAdmission(ctx, tx, caller, key)
	if err == nil {
		if existing.Receipt.RequestDigest != digest {
			return nil, ErrRunAdmissionConflict
		}
		// No current policy or clock is consulted for a committed replay. Release
		// the write reservation before returning the original acceptance record.
		if err := rollbackAdmission(ctx, conn, tx); err != nil {
			return nil, err
		}
		return existing, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("find admission binding: %w", err)
	}
	if profiles != nil {
		decoded, err := implementation.DecodeRequest(request)
		if err != nil {
			return nil, err
		}
		policy, err = profiles.resolve(ctx, tx, decoded.Target.ProjectID, decoded.FactoryProfileID)
		if err != nil {
			return nil, err
		}
	}
	run, err := prepareRunAdmission(request, digest, policy, acceptedAt)
	if err != nil {
		return nil, err
	}
	policyJSON, err := json.Marshal(run.Policy)
	if err != nil {
		return nil, err
	}
	limitsJSON, err := json.Marshal(run.Limits)
	if err != nil {
		return nil, err
	}
	receiptJSON, err := json.Marshal(run.Receipt)
	if err != nil {
		return nil, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO implementation_runs
		(id, state, request, request_digest, policy, policy_snapshot, limits, accepted_at, deadline, receipt)
		VALUES (?, 'queued', ?, ?, ?, ?, ?, ?, ?, ?)`,
		run.Receipt.RunID, request, digest, policyJSON, []byte(run.Policy.Snapshot), limitsJSON,
		run.Receipt.AcceptedAt.Format(time.RFC3339Nano), run.Receipt.Deadline.Format(time.RFC3339Nano), receiptJSON)
	if err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO implementation_run_keys (caller_id, idempotency_key, run_id) VALUES (?, ?, ?)`, caller, key, run.Receipt.RunID); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		// database/sql marks Tx done even if SQLite rejects COMMIT (e.g. a
		// deferred FK). Discard this connection to roll back any open native
		// transaction rather than returning it to the pool. A commit that did
		// succeed remains intact and will be found by a same-key retry.
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		return nil, fmt.Errorf("commit admission; outcome may be unknown, retry the same key: %w", err)
	}
	return run, nil
}

// The first statement is a no-op write: acquire SQLite's writer reservation
// before reading keys, avoiding a deferred read-to-write upgrade/BUSY_SNAPSHOT
// race. Only reservation contention is retried, never writes or COMMIT.
func lockAdmission(ctx context.Context, conn *sql.Conn) (*sql.Tx, error) {
	for {
		tx, err := conn.BeginTx(ctx, nil)
		if err != nil {
			// Native BEGIN may have taken effect before a driver interruption
			// error. No sql.Tx was returned, so discard rather than pool it.
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
			if canceled := ctx.Err(); canceled != nil {
				err = errors.Join(err, canceled)
			}
			return nil, fmt.Errorf("begin admission transaction: %w", err)
		}
		if _, err = tx.ExecContext(ctx, `UPDATE implementation_runs SET id = id WHERE 0`); err == nil {
			return tx, nil
		}
		if rollbackErr := rollbackAdmission(ctx, conn, tx); rollbackErr != nil && !errors.Is(rollbackErr, sql.ErrTxDone) {
			return nil, fmt.Errorf("rollback failed writer reservation: %w", errors.Join(err, rollbackErr))
		}
		if err := waitForImplementationWrite(ctx, err); err != nil {
			return nil, fmt.Errorf("reserve admission writer: %w", err)
		}
	}
}

// ErrTxDone after cancellation can hide a failed automatic native rollback.
// Discard even in that case; database/sql's done flag alone is not cleanup proof.
func rollbackAdmission(ctx context.Context, conn *sql.Conn, tx *sql.Tx) error {
	err := tx.Rollback()
	if err != nil && (!errors.Is(err, sql.ErrTxDone) || ctx.Err() != nil) {
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
	}
	return err
}

func findRunAdmission(ctx context.Context, tx *sql.Tx, caller, key string) (*RunAdmission, error) {
	var run RunAdmission
	var policyJSON, limitsJSON, receiptJSON []byte
	err := tx.QueryRowContext(ctx, `SELECT r.request, r.policy, r.policy_snapshot, r.limits, r.receipt
		FROM implementation_run_keys k JOIN implementation_runs r ON r.id = k.run_id
		WHERE k.caller_id = ? AND k.idempotency_key = ?`, caller, key).
		Scan(&run.Request, &policyJSON, &run.Policy.Snapshot, &limitsJSON, &receiptJSON)
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(policyJSON, &run.Policy); err != nil {
		return nil, fmt.Errorf("decode retained policy: %w", err)
	}
	if err := json.Unmarshal(limitsJSON, &run.Limits); err != nil {
		return nil, fmt.Errorf("decode retained limits: %w", err)
	}
	if err := json.Unmarshal(receiptJSON, &run.Receipt); err != nil {
		return nil, fmt.Errorf("decode retained receipt: %w", err)
	}
	return &run, nil
}

func prepareRunAdmission(request []byte, digest string, policy AdmissionPolicy, acceptedAt time.Time) (*RunAdmission, error) {
	if err := validateAdmissionProfile(policy); err != nil {
		return nil, err
	}
	decoded, err := implementation.DecodeRequest(request)
	if err != nil {
		return nil, err
	}
	if decoded.FactoryProfileID != "" && decoded.FactoryProfileID != policy.ProfileID {
		return nil, errors.New("selected profile differs from requested profile")
	}
	limits, err := implementation.ResolveRequestLimits(*decoded, policy.Defaults, policy.Ceilings)
	if err != nil {
		return nil, err
	}
	acceptedAt = acceptedAt.UTC()
	if acceptedAt.IsZero() || acceptedAt.Year() < 0 || acceptedAt.Year() > 9999 {
		return nil, errors.New("admission requires a representable acceptance time")
	}
	// Safe-integer seconds plus a four-digit-year timestamp fit int64, whereas
	// multiplying seconds into time.Duration could overflow after ~292 years.
	deadline := time.Unix(acceptedAt.Unix()+limits.RunTimeoutSeconds, int64(acceptedAt.Nanosecond())).UTC()
	if deadline.Year() > 9999 {
		return nil, errors.New("admission deadline is not representable as RFC3339")
	}
	policy.Snapshot = bytes.Clone(policy.Snapshot)
	return &RunAdmission{
		Receipt: AdmissionReceipt{uuid.NewString(), digest, implementation.RunStateQueued, acceptedAt, deadline},
		Request: request, Policy: policy, Limits: limits,
	}, nil
}
