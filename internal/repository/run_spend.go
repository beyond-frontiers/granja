package repository

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"

	"granja/internal/implementation"
)

var (
	ErrInvalidPaidCall          = errors.New("invalid paid call")
	ErrInvocationNotFound       = errors.New("invocation is not an invocation of this run")
	ErrInvocationDeadlinePassed = errors.New("invocation deadline has passed")
	ErrReservationNotFound      = errors.New("reservation is not a reservation of this run")
	ErrSettlementConflict       = errors.New("reservation is already settled otherwise")
	ErrUsageNotSettled          = errors.New("usage is not settled: accounting must be known with no reservation outstanding")
)

// PaidCall names one paid provider request of a begun invocation. CallID is
// opaque and unique within the invocation; MaxCents is the declared maximum
// charge in integer USD cents, which the reservation holds (TASK-006 D6).
// ClaimEpoch is the epoch of the invocation's active claim held by the caller
// (TASK-007 D11); it is not read for an invocation that was never claimed.
type PaidCall struct {
	InvocationID string
	CallID       string
	MaxCents     int64
	ClaimEpoch   int64
}

// ProviderUsage is the charge a provider reported for one request. Without a
// report the charge is unknown, never 0.
//
// Adapter contract: Known reports the provider's final charge for the request.
// A partial, streamed or estimated amount is not known. After a cancellation or
// failure an adapter reports Known only when the provider's final charge is
// known, and unknown otherwise. Known with 0 cents is allowed only for a class
// of request the adapter has established as non-billable.
type ProviderUsage struct {
	Known bool
	Cents int64
}

// ProviderFunc sends one paid provider request and reports its charge.
type ProviderFunc func(ctx context.Context) (ProviderUsage, error)

// The transition record labels of the spend commands. They are not RunEvents of
// the position table: a reservation or settlement that keeps the run running
// never moves it.
const (
	eventSpendReserved implementation.RunEvent = "spend_reserved"
	eventSpendSettled  implementation.RunEvent = "spend_settled"
)

// settlementTimeout bounds the settlement Call commits after the provider
// returned, on a context detached from the caller's cancellation.
const settlementTimeout = 5 * time.Second

// errSettlementReplayed rolls back a replayed settlement: it changes nothing.
var errSettlementReplayed = errors.New("settlement replayed")

// Call runs one paid provider request: it reserves call.MaxCents, calls provider
// only once that reservation is committed, and settles it. It is the only way to
// run a provider function. A refused reservation never calls the provider; a
// hard denial returns the stopped snapshot with the *SpendDeniedError.
//
// Call trusts Known as the provider's final charge (see ProviderUsage):
// reported usage of 0..9007199254740991 cents settles known, also when the
// provider failed or the caller's context was cancelled. Anything else settles
// unknown, which stops the run: no report, a failure or cancelled caller
// context without one, an amount out of range, a panic. Settlement runs on a
// detached, bounded context, and a panic continues after the settlement.
//
// On success Call returns the settled snapshot and the provider's error. If
// the settlement fails, Call returns the reservation's snapshot with the
// provider's error joined to the settlement error; the reservation may still be
// outstanding, or settled when the commit outcome is unknown, so reload with
// Usage before retrying SettleKnown or SettleUnknown. Call does not return the
// usage: a caller that retries SettleKnown keeps the reported cents from its
// ProviderFunc.
func (r *RunControlRepository) Call(ctx context.Context, runID string, call PaidCall, provider ProviderFunc) (*RunControl, error) {
	if provider == nil {
		return nil, fmt.Errorf("%w: a paid call needs a provider function", ErrInvalidPaidCall)
	}
	reserved, err := r.reserve(ctx, runID, call)
	if err != nil {
		return reserved, err
	}
	result := invokeProvider(ctx, provider)
	settleCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), settlementTimeout)
	defer cancel()
	var control *RunControl
	var settleErr error
	if !result.panicked && result.usage.Known && validObservedCents(result.usage.Cents) {
		control, settleErr = r.SettleKnown(settleCtx, runID, call.InvocationID, call.CallID, result.usage.Cents)
	} else {
		control, settleErr = r.SettleUnknown(settleCtx, runID, call.InvocationID, call.CallID)
	}
	if result.panicked {
		panic(result.panicValue)
	}
	if settleErr != nil {
		return reserved, errors.Join(result.err, fmt.Errorf("settle paid call; the reservation may still be outstanding, reload with Usage: %w", settleErr))
	}
	return control, result.err
}

type providerResult struct {
	usage      ProviderUsage
	err        error
	panicked   bool
	panicValue any
}

// invokeProvider calls the provider and recovers a panic, so that Call settles
// the reservation before the panic continues.
func invokeProvider(ctx context.Context, provider ProviderFunc) (result providerResult) {
	defer func() {
		if value := recover(); value != nil {
			result = providerResult{panicked: true, panicValue: value}
		}
	}()
	result.usage, result.err = provider(ctx)
	return result
}

// reserve commits a reservation for a paid call of a running run (TASK-006 D1,
// I2). It takes no caller version and decides from the rows in the writer
// transaction, in order: the invocation must be the run's; the same
// (invocation, call) is never reserved twice (*ReservationExistsError, with the
// stored state); the run must be in the invocation kind's phase; an implementer
// attempt must be active; once the invocation was claimed, the call must present
// its active claim's epoch (implementation.ErrStaleClaim) and that claim's lease
// must not have expired (ErrLeaseExpired); the invocation's own deadline must
// not have passed.
// Then AdmitSpend decides: a grant inserts the reservation; a soft denial
// changes nothing; a hard denial stops the run in the same commit, naming and
// blocking the task and attempt of an implementer invocation, and returns that
// snapshot with the *SpendDeniedError.
func (r *RunControlRepository) reserve(ctx context.Context, runID string, call PaidCall) (*RunControl, error) {
	if strings.TrimSpace(call.InvocationID) == "" || strings.TrimSpace(call.CallID) == "" {
		return nil, fmt.Errorf("%w: a paid call needs an invocation and a call ID", ErrInvalidPaidCall)
	}
	var denied *implementation.SpendDeniedError
	outcome := &commandOutcome{}
	control, err := r.commit(ctx, runID, 0, controlCommand{
		name:          "reserve",
		event:         eventSpendReserved,
		keepsPosition: true,
		anyVersion:    true,
		outcome:       outcome,
		apply: func(ctx context.Context, tx *sql.Tx, current RunControl, next *RunControl) error {
			now := r.now().UTC()
			invocation, err := loadInvocation(ctx, tx, runID, call.InvocationID)
			if err != nil {
				return err
			}
			if invocation == nil {
				return ErrInvocationNotFound
			}
			stored, err := loadReservation(ctx, tx, runID, call.InvocationID, call.CallID)
			if err != nil {
				return err
			}
			if stored != nil {
				return &implementation.ReservationExistsError{InvocationID: call.InvocationID, CallID: call.CallID, State: stored.State}
			}
			phase, err := storedInvocationPhase(*invocation)
			if err != nil {
				return err
			}
			if current.Position.Phase != phase {
				return &implementation.RunPositionError{From: current.Position, Event: eventSpendReserved, Reason: implementation.ErrIllegalTransition}
			}
			if invocation.Kind == InvocationImplementer {
				attempt, err := loadImplementerAttempt(ctx, tx, runID, invocation.ID)
				if err != nil {
					return err
				}
				if attempt.state != implementation.AttemptStateActive {
					return fmt.Errorf("%w: %s is %s", ErrAttemptNotActive, attempt.id, attempt.state)
				}
				outcome.taskID, outcome.attemptID = attempt.taskID, attempt.id
			}
			if err := requirePaidCallClaim(ctx, tx, runID, call, now); err != nil {
				return err
			}
			if now.After(invocation.DeadlineAt) {
				return ErrInvocationDeadlinePassed
			}
			limits, _, err := storedBudget(ctx, tx, runID)
			if err != nil {
				return err
			}
			ledger, err := loadSpendLedger(ctx, tx, runID)
			if err != nil {
				return err
			}
			decision, err := implementation.AdmitSpend(limits.ModelCostUSDCents, ledger, call.MaxCents)
			if err != nil {
				return err
			}
			switch decision.Verdict {
			case implementation.SpendGrant:
				return insertReservation(ctx, tx, runID, call, next.Version)
			case implementation.SpendSoftDenial:
				return &implementation.SpendDeniedError{Decision: decision}
			}
			denied = &implementation.SpendDeniedError{Decision: decision}
			outcome.event = decision.Stop.Event
			stop := RunStopRequest{Event: decision.Stop.Event, Code: decision.Stop.Code, Message: denied.Error(),
				TaskID: outcome.taskID, AttemptID: outcome.attemptID}
			if err := applyRunStop(ctx, tx, current, next, stop); err != nil {
				return err
			}
			return blockStoppedTask(ctx, tx, runID, stop)
		},
	})
	if err != nil {
		return nil, err
	}
	if denied != nil {
		return control, denied
	}
	return control, nil
}

// requirePaidCallClaim is the paid-call fence (TASK-007 proposal §5, D11). Once
// an invocation has a claim row, a paid call must present the epoch of the
// invocation's active claim, and that claim's lease must not have expired: an
// owner past its lease is presumed dead, and each call it started would become
// an orphan that stops the run. A never-claimed
// invocation keeps TASK-006's behaviour. Settlements are not fenced: a stale
// call's true usage still settles once.
func requirePaidCallClaim(ctx context.Context, tx *sql.Tx, runID string, call PaidCall, now time.Time) error {
	var claims int
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM implementation_claims WHERE run_id = ? AND invocation_id = ?`,
		runID, call.InvocationID).Scan(&claims); err != nil {
		return fmt.Errorf("read invocation claims: %w", err)
	}
	if claims == 0 {
		return nil
	}
	active, err := loadActiveInvocationClaim(ctx, tx, runID, call.InvocationID)
	if err != nil {
		return err
	}
	if active == nil || active.Epoch != call.ClaimEpoch {
		return fmt.Errorf("%w: a paid call of invocation %s presented epoch %d", implementation.ErrStaleClaim, call.InvocationID, call.ClaimEpoch)
	}
	if implementation.LeaseExpired(now, active.LeaseExpiresAt) {
		return ErrLeaseExpired
	}
	return nil
}

// storedInvocationPhase is the one run phase a stored invocation's paid calls
// are legal in: the phase BeginInvocation bound it to.
func storedInvocationPhase(invocation Invocation) (implementation.RunPhase, error) {
	switch invocation.Kind {
	case InvocationPlanning:
		return implementation.RunPhasePlanning, nil
	case InvocationImplementer:
		return implementation.RunPhaseImplementing, nil
	case InvocationEvaluation:
		rule, err := storedGateRule(invocation.Gate)
		if err != nil {
			return "", err
		}
		return rule.phases[0], nil
	}
	return "", fmt.Errorf("stored invocation kind %q is not planning, implementer or evaluation", invocation.Kind)
}

// storedGateRule is the evidence purpose rule of a stored evaluation's gate
// key, GateKey's JSON array, whose first member is the purpose.
func storedGateRule(gate string) (evidencePurpose, error) {
	var members []implementation.EvidencePurpose
	if err := json.Unmarshal([]byte(gate), &members); err != nil || len(members) == 0 {
		return evidencePurpose{}, fmt.Errorf("stored invocation gate %q is not a gate key", gate)
	}
	rule, known := evidencePurposes[members[0]]
	if !known {
		return evidencePurpose{}, fmt.Errorf("stored invocation gate %q names no evidence purpose", gate)
	}
	return rule, nil
}

// SettleKnown records the charge a provider reported for a reserved call,
// observedCents in 0..9007199254740991 as reported, never capped to the
// reservation. It takes no caller version and is accepted past the run and
// invocation deadlines and after the attempt ended; only a terminal run rejects
// it (read Usage then). A charge above the reservation is a violated bound (D3):
// the same commit stops the run blocked/unsafe_recovery, naming no task. The
// same settlement again changes nothing and returns the current snapshot; a
// different one is ErrSettlementConflict.
func (r *RunControlRepository) SettleKnown(ctx context.Context, runID, invocationID, callID string, observedCents int64) (*RunControl, error) {
	if !validObservedCents(observedCents) {
		return nil, fmt.Errorf("%w: observed %d cents is outside 0..9007199254740991", ErrInvalidPaidCall, observedCents)
	}
	return r.settle(ctx, runID, invocationID, callID, "SettleKnown", implementation.SpendStateSettledKnown, &observedCents)
}

// SettleUnknown records that a reserved call's charge cannot be established. It
// is accepted as SettleKnown is, and its commit stops the run
// blocked/unsafe_recovery, naming no task (D4): unknown usage authorizes no
// further spend and no success. Nothing turns it known later (D2).
func (r *RunControlRepository) SettleUnknown(ctx context.Context, runID, invocationID, callID string) (*RunControl, error) {
	return r.settle(ctx, runID, invocationID, callID, "SettleUnknown", implementation.SpendStateSettledUnknown, nil)
}

func (r *RunControlRepository) settle(ctx context.Context, runID, invocationID, callID, name string,
	state implementation.SpendState, observedCents *int64) (*RunControl, error) {
	if strings.TrimSpace(invocationID) == "" || strings.TrimSpace(callID) == "" {
		return nil, fmt.Errorf("%w: a settlement needs an invocation and a call ID", ErrInvalidPaidCall)
	}
	var unchanged RunControl
	outcome := &commandOutcome{}
	control, err := r.commit(ctx, runID, 0, controlCommand{
		name:          name,
		event:         eventSpendSettled,
		keepsPosition: true,
		anyVersion:    true,
		afterDeadline: true,
		outcome:       outcome,
		apply: func(ctx context.Context, tx *sql.Tx, current RunControl, next *RunControl) error {
			stored, err := loadReservation(ctx, tx, runID, invocationID, callID)
			if err != nil {
				return err
			}
			if stored == nil {
				return ErrReservationNotFound
			}
			if stored.State != implementation.SpendStateReserved {
				if stored.State == state && sameCents(stored.ObservedCents, observedCents) {
					unchanged = current
					return errSettlementReplayed
				}
				return fmt.Errorf("%w: %s", ErrSettlementConflict, stored.State)
			}
			if _, err := tx.ExecContext(ctx, `UPDATE implementation_spend SET state = ?, observed_cents = ?, settled_version = ?
				WHERE run_id = ? AND invocation_id = ? AND call_id = ?`,
				state, observedCents, next.Version, runID, invocationID, callID); err != nil {
				return fmt.Errorf("record settlement: %w", err)
			}
			ledger, err := loadSpendLedger(ctx, tx, runID)
			if err != nil {
				return err
			}
			usage, err := implementation.SummarizeUsage(ledger, false)
			if err != nil {
				return err
			}
			if usage.Accounting == implementation.UsageAccountingKnown && !usage.BoundViolated {
				return nil
			}
			message := fmt.Sprintf("usage of invocation %s call %s is unknown", invocationID, callID)
			if observedCents != nil {
				message = fmt.Sprintf("invocation %s call %s observed %d cents above its %d-cent reservation",
					invocationID, callID, *observedCents, stored.ReservedCents)
			}
			outcome.event = implementation.RunEventBlock
			return applyRunStop(ctx, tx, current, next, RunStopRequest{
				Event: implementation.RunEventBlock, Code: implementation.StopUnsafeRecovery, Message: message})
		},
	})
	if errors.Is(err, errSettlementReplayed) {
		return &unchanged, nil
	}
	if err != nil {
		return nil, err
	}
	return control, nil
}

// RunUsage is a run's usage derived from its ledger at Version. A terminal run's
// outstanding reservation reads as unknown (D2).
type RunUsage struct {
	RunID   string
	Version int64
	implementation.UsageFacts
}

// Usage reads a run's usage from its ledger. It commits nothing.
func (r *RunControlRepository) Usage(ctx context.Context, runID string) (*RunUsage, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin usage read: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	control, _, err := loadRunControl(ctx, tx, runID)
	if err != nil {
		return nil, err
	}
	ledger, err := loadSpendLedger(ctx, tx, runID)
	if err != nil {
		return nil, err
	}
	state := control.Position.State
	terminal := state != implementation.RunStateQueued && state != implementation.RunStateRunning
	facts, err := implementation.SummarizeUsage(ledger, terminal)
	if err != nil {
		return nil, err
	}
	return &RunUsage{RunID: runID, Version: control.Version, UsageFacts: facts}, nil
}

// RecordUsageSettlement records the run's usage_settlement evidence from its
// ledger (TASK-006 D10): one accountant/pass row whose detail is
// {"accounting":"known","model_cost_usd_cents":N,"reserved":0} in canonical
// form and whose artifact digest is the digest of those bytes. It is
// ErrUsageNotSettled unless accounting is known and no reservation is
// outstanding. N is the settled total at this version; later spend makes it
// stale, which success checks against the ledger, not this row.
func (r *RunControlRepository) RecordUsageSettlement(ctx context.Context, runID string, expectedVersion int64) (*RunControl, *RecordedEvidence, error) {
	evidence := &RecordedEvidence{ID: uuid.NewString(), RunID: runID}
	control, err := r.commit(ctx, runID, expectedVersion, controlCommand{
		name:          "RecordUsageSettlement",
		event:         eventEvidenceRecorded,
		keepsPosition: true,
		evidenceIDs:   []string{evidence.ID},
		apply: func(ctx context.Context, tx *sql.Tx, current RunControl, next *RunControl) error {
			ledger, err := loadSpendLedger(ctx, tx, runID)
			if err != nil {
				return err
			}
			usage, err := implementation.SummarizeUsage(ledger, false)
			if err != nil {
				return err
			}
			if usage.Accounting != implementation.UsageAccountingKnown || usage.ReservedCents != 0 {
				return fmt.Errorf("%w: accounting %s, %d cents outstanding", ErrUsageNotSettled, usage.Accounting, usage.ReservedCents)
			}
			detail := fmt.Sprintf(`{"accounting":"known","model_cost_usd_cents":%d,"reserved":0}`, *usage.ModelCostCents)
			record, err := validEvidence(current.Position.Phase, EvidenceRecord{
				Purpose:        implementation.EvidencePurposeUsageSettlement,
				ProducerRole:   implementation.EvidenceProducerAccountant,
				Result:         implementation.EvidenceResultPass,
				ArtifactSHA256: fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(detail))),
				Detail:         []byte(detail),
			})
			if err != nil {
				return err
			}
			evidence.EvidenceRecord, evidence.RecordedVersion = record, next.Version
			return insertEvidence(ctx, tx, evidence)
		},
	})
	if err != nil {
		return nil, nil, err
	}
	return control, evidence, nil
}

type storedReservation struct {
	ReservedCents int64
	State         implementation.SpendState
	ObservedCents *int64
}

func loadReservation(ctx context.Context, tx *sql.Tx, runID, invocationID, callID string) (*storedReservation, error) {
	var reservation storedReservation
	var observed sql.NullInt64
	err := tx.QueryRowContext(ctx, `SELECT reserved_cents, state, observed_cents FROM implementation_spend
		WHERE run_id = ? AND invocation_id = ? AND call_id = ?`, runID, invocationID, callID).
		Scan(&reservation.ReservedCents, &reservation.State, &observed)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read reservation: %w", err)
	}
	if observed.Valid {
		reservation.ObservedCents = &observed.Int64
	}
	return &reservation, nil
}

// loadSpendLedger reads every reservation of the run, the only source of its
// spend totals.
func loadSpendLedger(ctx context.Context, tx *sql.Tx, runID string) ([]implementation.SpendRecord, error) {
	rows, err := tx.QueryContext(ctx, `SELECT reserved_cents, state, observed_cents FROM implementation_spend WHERE run_id = ?`, runID)
	if err != nil {
		return nil, fmt.Errorf("read spend ledger: %w", err)
	}
	defer rows.Close()
	var ledger []implementation.SpendRecord
	for rows.Next() {
		var record implementation.SpendRecord
		var observed sql.NullInt64
		if err := rows.Scan(&record.ReservedCents, &record.State, &observed); err != nil {
			return nil, fmt.Errorf("read spend ledger: %w", err)
		}
		if observed.Valid {
			record.ObservedCents = &observed.Int64
		}
		ledger = append(ledger, record)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read spend ledger: %w", err)
	}
	return ledger, nil
}

func insertReservation(ctx context.Context, tx *sql.Tx, runID string, call PaidCall, version int64) error {
	if _, err := tx.ExecContext(ctx, `INSERT INTO implementation_spend
		(run_id, invocation_id, call_id, reserved_cents, state, reserved_version) VALUES (?, ?, ?, ?, ?, ?)`,
		runID, call.InvocationID, call.CallID, call.MaxCents, implementation.SpendStateReserved, version); err != nil {
		return fmt.Errorf("record reservation: %w", err)
	}
	return nil
}

func validObservedCents(cents int64) bool { return cents >= 0 && cents <= 9007199254740991 }

func sameCents(a, b *int64) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}
