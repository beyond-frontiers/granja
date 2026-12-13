package repository

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"

	"granja/internal/implementation"
)

var (
	ErrInvalidClaim      = errors.New("invalid claim")
	ErrInvocationClaimed = errors.New("invocation was already claimed; an invocation is claimed once")
	ErrLeaseExpired      = errors.New("claim lease has expired; the claim must be taken over")
	ErrLeaseNotExpired   = errors.New("claim lease has not expired")
	ErrEffectNotFound    = errors.New("effect not found: no effect has this operation ID, or it belongs to another invocation")
	ErrNotShutdownEffect = errors.New("only an abort effect of a stopped run takes a shutdown record")
)

// The transition record labels of the dispatch commands. They are not RunEvents of
// the position table: claims and effects never move the run, except through the
// stop an unsafe outcome applies.
const (
	eventClaimBegun       implementation.RunEvent = "claim_begun"
	eventClaimTakenOver   implementation.RunEvent = "claim_taken_over"
	eventClaimEnded       implementation.RunEvent = "claim_ended"
	eventAbortRequested   implementation.RunEvent = "abort_requested"
	eventEffectDispatched implementation.RunEvent = "effect_dispatched"
	eventEffectOutcome    implementation.RunEvent = "effect_outcome"
)

// slotHoldingAborts are the abort states that hold an agent slot (D14): only a
// succeeded abort (the connector confirmed the process gone) frees one.
var slotHoldingAborts = []implementation.EffectState{implementation.EffectStateIntended,
	implementation.EffectStateDispatched, implementation.EffectStateFailed, implementation.EffectStateUnknown}

// ClaimRequest asks for the right to drive one begun invocation (TASK-007 proposal
// §2). Owner is the dispatcher instance ID; Capacity is the factory-wide
// GRANJA_MAX_AGENTS value; Connector, WorkspaceRef and ManifestSHA256 come from
// the dispatcher's connector and launch source and are recorded on the start
// effect; Lease is λ.
type ClaimRequest struct {
	InvocationID   string
	Owner          string
	Capacity       int64
	Connector      string
	WorkspaceRef   string
	ManifestSHA256 string // lowercase hex SHA-256 of the dispatch manifest
	Lease          time.Duration
}

// ClaimFence is what a dispatcher presents with every claim-scoped write: the
// invocation it drives, its owner ID and its claim's epoch. A write is accepted
// only while that is the invocation's active claim.
type ClaimFence struct {
	RunID, InvocationID, Owner string
	Epoch                      int64
}

// DispatchClaim is a committed claim and the start operation of its invocation.
type DispatchClaim struct {
	ClaimID, RunID, InvocationID, Owner string
	Epoch                               int64
	LeaseExpiresAt                      time.Time
	StartOperationID                    string
}

// Fence is the fence the claim's owner presents.
func (c DispatchClaim) Fence() ClaimFence {
	return ClaimFence{RunID: c.RunID, InvocationID: c.InvocationID, Owner: c.Owner, Epoch: c.Epoch}
}

// Claim takes the right to drive a begun, never-claimed invocation of a running
// run and records its start effect intended, in one commit under the writer
// lock (proposal §2 "Atomic claim"). Its guards run in this order: the run is
// running, before its deadline and in the invocation's phase; the invocation is
// begun and was never claimed; an implementer invocation's attempt is active;
// the run has no active claim (ErrRunBusy); fewer than Capacity invocations of
// the factory hold an agent slot (ErrFactoryAtCapacity). A refusal writes
// nothing. It takes no caller version.
func (r *RunControlRepository) Claim(ctx context.Context, runID string, request ClaimRequest) (*RunControl, *DispatchClaim, error) {
	if err := validClaimRequest(request); err != nil {
		return nil, nil, err
	}
	claim := &DispatchClaim{ClaimID: uuid.NewString(), RunID: runID, InvocationID: request.InvocationID, Owner: request.Owner,
		Epoch: 1, StartOperationID: uuid.NewString()}
	outcome := &commandOutcome{}
	control, err := r.commit(ctx, runID, 0, controlCommand{
		name:          "Claim",
		event:         eventClaimBegun,
		keepsPosition: true,
		anyVersion:    true,
		outcome:       outcome,
		apply: func(ctx context.Context, tx *sql.Tx, current RunControl, next *RunControl) error {
			invocation, err := loadInvocation(ctx, tx, runID, request.InvocationID)
			if err != nil {
				return err
			}
			if invocation == nil {
				return ErrInvocationNotFound
			}
			phase, err := storedInvocationPhase(*invocation)
			if err != nil {
				return err
			}
			if current.Position.Phase != phase {
				return &implementation.RunPositionError{From: current.Position, Event: eventClaimBegun, Reason: implementation.ErrIllegalTransition}
			}
			var claims int
			if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM implementation_claims WHERE run_id = ? AND invocation_id = ?`,
				runID, request.InvocationID).Scan(&claims); err != nil {
				return fmt.Errorf("read invocation claims: %w", err)
			}
			if claims > 0 {
				return ErrInvocationClaimed
			}
			if err := nameImplementerAttempt(ctx, tx, *invocation, outcome, true); err != nil {
				return err
			}
			busy, err := loadActiveRunClaim(ctx, tx, runID)
			if err != nil {
				return err
			}
			if busy != nil {
				return implementation.ErrRunBusy
			}
			load, err := factoryLoad(ctx, tx)
			if err != nil {
				return err
			}
			if err := implementation.AdmitClaim(load, request.Capacity); err != nil {
				return err
			}
			now := r.now().UTC()
			claim.LeaseExpiresAt = now.Add(request.Lease)
			if _, err := tx.ExecContext(ctx, `INSERT INTO implementation_claims (claim_id, run_id, invocation_id, epoch, owner,
				state, claimed_at, lease_expires_at, claimed_version) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
				claim.ClaimID, runID, claim.InvocationID, claim.Epoch, claim.Owner, implementation.ClaimStateActive,
				formatTime(now), formatTime(claim.LeaseExpiresAt), next.Version); err != nil {
				return fmt.Errorf("record claim: %w", err)
			}
			if _, err := tx.ExecContext(ctx, `INSERT INTO implementation_effects (operation_id, run_id, invocation_id, claim_id,
				kind, manifest_sha256, state, connector, workspace_ref, intended_version) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
				claim.StartOperationID, runID, claim.InvocationID, claim.ClaimID, implementation.EffectKindStart,
				request.ManifestSHA256, implementation.EffectStateIntended, request.Connector,
				nullableText(request.WorkspaceRef), next.Version); err != nil {
				return fmt.Errorf("record start intent: %w", err)
			}
			return nil
		},
	})
	if err != nil {
		return nil, nil, err
	}
	return control, claim, nil
}

func validClaimRequest(request ClaimRequest) error {
	if strings.TrimSpace(request.InvocationID) == "" || strings.TrimSpace(request.Owner) == "" || strings.TrimSpace(request.Connector) == "" {
		return fmt.Errorf("%w: a claim needs an invocation, an owner and a connector", ErrInvalidClaim)
	}
	if !lowercaseSHA256(request.ManifestSHA256) {
		return fmt.Errorf("%w: the manifest digest is not a lowercase hex SHA-256", ErrInvalidClaim)
	}
	if request.Lease <= 0 {
		return fmt.Errorf("%w: the lease must be positive", ErrInvalidClaim)
	}
	if request.Capacity < 1 {
		return implementation.ErrInvalidCapacity
	}
	return nil
}

func lowercaseSHA256(digest string) bool {
	if len(digest) != 64 {
		return false
	}
	for _, c := range digest {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// RenewClaim moves the lease of the fenced claim to now + lease and records the
// renewal time, in its own writer transaction outside commit: no version, no
// transition and no updated_at change ([C] no heartbeat). It is refused for any
// claim but the invocation's active one with this owner and epoch
// (ErrStaleClaim) and once the lease expired (ErrLeaseExpired: the owner must
// then take its claim over).
func (r *RunControlRepository) RenewClaim(ctx context.Context, fence ClaimFence, lease time.Duration) (*DispatchClaim, error) {
	if lease <= 0 {
		return nil, fmt.Errorf("%w: the lease must be positive", ErrInvalidClaim)
	}
	var renewed *DispatchClaim
	err := r.writeOutsideCommit(ctx, "claim renewal", func(tx *sql.Tx) error {
		claim, err := fencedClaim(ctx, tx, fence)
		if err != nil {
			return err
		}
		now := r.now().UTC()
		if implementation.LeaseExpired(now, claim.LeaseExpiresAt) {
			return ErrLeaseExpired
		}
		claim.LeaseExpiresAt = now.Add(lease)
		if _, err := tx.ExecContext(ctx, `UPDATE implementation_claims SET lease_expires_at = ?, renewed_at = ? WHERE claim_id = ?`,
			formatTime(claim.LeaseExpiresAt), formatTime(now), claim.ClaimID); err != nil {
			return fmt.Errorf("record claim renewal: %w", err)
		}
		renewed = claim
		return nil
	})
	if err != nil {
		return nil, err
	}
	return renewed, nil
}

// TakeOverClaim gives the invocation's active claim, once its lease expired, to
// a new owner: the old claim is revoked taken_over and epoch+1 is inserted on
// the same invocation, whose start effect and operation ID are unchanged (not an
// extra attempt). It is refused while the lease holds (ErrLeaseNotExpired) and
// while the invocation has a reserved paid call (ErrCallsOutstanding: recovery
// settles orphans first). Accepted past the run deadline.
func (r *RunControlRepository) TakeOverClaim(ctx context.Context, runID, invocationID, owner string, lease time.Duration) (*RunControl, *DispatchClaim, error) {
	if strings.TrimSpace(owner) == "" || lease <= 0 {
		return nil, nil, fmt.Errorf("%w: a takeover needs an owner and a positive lease", ErrInvalidClaim)
	}
	var taken *DispatchClaim
	control, err := r.claimCommand(ctx, runID, invocationID, "TakeOverClaim", eventClaimTakenOver,
		func(ctx context.Context, tx *sql.Tx, step claimStep) error {
			old, err := loadActiveInvocationClaim(ctx, tx, runID, invocationID)
			if err != nil {
				return err
			}
			if old == nil {
				return implementation.ErrStaleClaim
			}
			now := r.now().UTC()
			if !implementation.LeaseExpired(now, old.LeaseExpiresAt) {
				return ErrLeaseNotExpired
			}
			if err := requireNoReservedCall(ctx, tx, runID, invocationID); err != nil {
				return err
			}
			if err := endClaim(ctx, tx, old.ClaimID, implementation.ClaimStateRevoked, implementation.ClaimRevokedTakenOver, step.next.Version); err != nil {
				return err
			}
			taken = &DispatchClaim{ClaimID: uuid.NewString(), RunID: runID, InvocationID: invocationID, Owner: owner,
				Epoch: old.Epoch + 1, LeaseExpiresAt: now.Add(lease), StartOperationID: old.StartOperationID}
			if _, err := tx.ExecContext(ctx, `INSERT INTO implementation_claims (claim_id, run_id, invocation_id, epoch, owner,
				state, claimed_at, lease_expires_at, claimed_version) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
				taken.ClaimID, runID, invocationID, taken.Epoch, owner, implementation.ClaimStateActive,
				formatTime(now), formatTime(taken.LeaseExpiresAt), step.next.Version); err != nil {
				return fmt.Errorf("record claim takeover: %w", err)
			}
			return nil
		})
	if err != nil {
		return nil, nil, err
	}
	return control, taken, nil
}

// EndClaim ends the fenced claim with the cause of proposal §2's end-cause
// precedence. relayDrained is the dispatcher's only end input: its agent
// channel returned io.EOF and every message read was committed or rejected; no
// connector observation is an input. Refused, in this order, while the
// invocation has a reserved paid call (ErrCallsOutstanding) or an intended or
// dispatched effect (ErrEffectsUnresolved); for an implementer invocation while
// its attempt is active (ErrAttemptStillActive: the C6 comes first); and when no
// rule applies (ErrInvocationNotEnded). A planning or evaluation claim reads no
// attempt. Accepted past the run deadline.
func (r *RunControlRepository) EndClaim(ctx context.Context, fence ClaimFence, relayDrained bool) (*RunControl, error) {
	return r.fencedCommand(ctx, fence, "EndClaim", eventClaimEnded, func(ctx context.Context, tx *sql.Tx, step claimStep) error {
		if err := requireNoReservedCall(ctx, tx, fence.RunID, fence.InvocationID); err != nil {
			return err
		}
		start, abort, err := loadInvocationEffects(ctx, tx, fence.RunID, fence.InvocationID)
		if err != nil {
			return err
		}
		facts := implementation.InvocationEndFacts{Start: start.State, RelayDrained: relayDrained}
		if abort != nil {
			facts.Abort = abort.State
		}
		end, endErr := implementation.DeriveInvocationEnd(facts)
		if errors.Is(endErr, implementation.ErrEffectsUnresolved) {
			return endErr
		}
		if step.invocation.Kind == InvocationImplementer {
			attempt, err := loadImplementerAttempt(ctx, tx, fence.RunID, step.invocation.ID)
			if err != nil {
				return err
			}
			if attempt.state == implementation.AttemptStateActive {
				return implementation.ErrAttemptStillActive
			}
		}
		if endErr != nil {
			return endErr
		}
		return endClaim(ctx, tx, step.claim.ClaimID, implementation.ClaimStateEnded, end.Claim, step.next.Version)
	})
}

// AbortInvocation asks for the fenced invocation's process to be stopped
// mid-run. A start still intended was never sent, so it is cancelled and no
// abort is needed; otherwise an abort intent is recorded, bound to the start's
// connector, for the dispatcher to send. An invocation that already has an
// abort, or whose start was cancelled or failed, is refused with
// ErrAbortAlreadyRequested. Accepted past the run deadline.
func (r *RunControlRepository) AbortInvocation(ctx context.Context, fence ClaimFence) (*RunControl, error) {
	return r.fencedCommand(ctx, fence, "AbortInvocation", eventAbortRequested, func(ctx context.Context, tx *sql.Tx, step claimStep) error {
		start, abort, err := loadInvocationEffects(ctx, tx, fence.RunID, fence.InvocationID)
		if err != nil {
			return err
		}
		if abort != nil || start.State == implementation.EffectStateCancelled || start.State == implementation.EffectStateFailed {
			return implementation.ErrAbortAlreadyRequested
		}
		if start.State == implementation.EffectStateIntended {
			return cancelStart(ctx, tx, *start, step.next.Version)
		}
		return insertAbortIntent(ctx, tx, *start, step.claim.ClaimID, step.next.Version)
	})
}

// RecordDispatch records the write-ahead dispatch of one of the fenced
// invocation's intended effects; the dispatcher calls the connector only after
// it commits. A start is not dispatched past the run deadline; an abort is.
func (r *RunControlRepository) RecordDispatch(ctx context.Context, fence ClaimFence, operationID string) (*RunControl, error) {
	return r.fencedCommand(ctx, fence, "RecordDispatch", eventEffectDispatched, func(ctx context.Context, tx *sql.Tx, step claimStep) error {
		effect, err := loadInvocationEffect(ctx, tx, fence, operationID)
		if err != nil {
			return err
		}
		now := r.now().UTC()
		if effect.Kind == implementation.EffectKindStart {
			_, deadline, err := storedBudget(ctx, tx, fence.RunID)
			if err != nil {
				return err
			}
			if now.After(deadline) {
				return ErrRunDeadlinePassed
			}
		}
		if _, err := implementation.NextEffectState(effect.Kind, effect.State, implementation.EffectEventDispatch); err != nil {
			return err
		}
		return recordEffectDispatch(ctx, tx, operationID, now)
	})
}

// RecordEffectOutcome records what the connector observed for one of the fenced
// invocation's dispatched effects; NextEffectState decides the next state. The
// environment reference the connector assigned is stored with the outcome and
// frozen with it. not_found is never recorded: nothing changes and the start is
// resent with the same operation ID. An indeterminate outcome, or a refused
// abort, stops the run blocked/unsafe_recovery in the same commit, naming no
// task. Accepted past the run deadline.
func (r *RunControlRepository) RecordEffectOutcome(ctx context.Context, fence ClaimFence, operationID string,
	observation implementation.EffectObservation, environmentRef string) (*RunControl, error) {
	return r.fencedCommand(ctx, fence, "RecordEffectOutcome", eventEffectOutcome, func(ctx context.Context, tx *sql.Tx, step claimStep) error {
		effect, err := loadInvocationEffect(ctx, tx, fence, operationID)
		if err != nil {
			return err
		}
		event := implementation.Observed(observation)
		if observation == implementation.EffectObservationNotFound {
			return &implementation.EffectTransitionError{Kind: effect.Kind, From: effect.State, Event: event, Reason: implementation.ErrIllegalTransition}
		}
		transition, err := implementation.NextEffectState(effect.Kind, effect.State, event)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE implementation_effects SET state = ?, outcome_at = ?, outcome_version = ?,
			outcome_detail = ?, environment_ref = ? WHERE operation_id = ?`, transition.Next, formatTime(r.now().UTC()),
			step.next.Version, observation, nullableText(environmentRef), operationID); err != nil {
			return fmt.Errorf("record effect outcome: %w", err)
		}
		if transition.Stop == (implementation.RunStopCause{}) {
			return nil
		}
		step.outcome.event = transition.Stop.Event
		return applyRunStop(ctx, tx, step.current, step.next, RunStopRequest{Event: transition.Stop.Event, Code: transition.Stop.Code,
			Message: fmt.Sprintf("%s effect %s of invocation %s ended %s", effect.Kind, operationID, fence.InvocationID, transition.Next)})
	})
}

// RecordShutdown records a step of a stopped run's abort: its write-ahead
// dispatch (implementation.EffectEventDispatch) or the connector's answer to
// Terminate (implementation.Observed). Any dispatcher may record it: the stop
// revoked every claim and the owner may be dead, so there is no owner or epoch
// fence, only the run being terminal, the effect being an abort and the step a
// legal transition (a repeated step is refused and writes nothing). It writes
// outside commit: no version, no transition, no change to the run's snapshot.
func (r *RunControlRepository) RecordShutdown(ctx context.Context, operationID string, step implementation.EffectEvent) error {
	return r.writeOutsideCommit(ctx, "shutdown record", func(tx *sql.Tx) error {
		effect, err := loadEffect(ctx, tx, operationID)
		if err != nil {
			return err
		}
		control, _, err := loadRunControl(ctx, tx, effect.RunID)
		if err != nil {
			return err
		}
		if runActive(control.Position.State) || effect.Kind != implementation.EffectKindAbort {
			return ErrNotShutdownEffect
		}
		transition, err := implementation.NextEffectState(effect.Kind, effect.State, step)
		if err != nil {
			return err
		}
		now := r.now().UTC()
		if step == implementation.EffectEventDispatch {
			return recordEffectDispatch(ctx, tx, operationID, now)
		}
		if _, err := tx.ExecContext(ctx, `UPDATE implementation_effects SET state = ?, outcome_at = ?, outcome_detail = ?
			WHERE operation_id = ?`, transition.Next, formatTime(now), step, operationID); err != nil {
			return fmt.Errorf("record shutdown outcome: %w", err)
		}
		return nil
	})
}

// PendingWork is what a dispatcher reads after a restart, from the database
// alone (proposal §4a): every active claim with its lease checked against the
// server clock, every intended or dispatched effect (a stopped run's aborts
// included) and every begun, never-claimed invocation of a running run.
// Claimable is the part of Unclaimed that Claim's run, phase and attempt guards
// accept now, and ExpiredRuns the queued or running runs whose deadline the
// server clock is strictly after (the dispatcher's ExpireRun sweep).
type PendingWork struct {
	Claims      []PendingClaim
	Effects     []PendingEffect
	Unclaimed   []Invocation
	Claimable   []Invocation
	ExpiredRuns []ExpiredRun
}

// PendingClaim is an active claim, its invocation's kind and deadline, and
// whether its lease has expired.
type PendingClaim struct {
	DispatchClaim
	Kind         InvocationKind
	DeadlineAt   time.Time
	LeaseExpired bool
}

// PendingEffect is an intended or dispatched effect. StartOperationID is the
// start the effect concerns: the effect itself, or the start an abort targets.
type PendingEffect struct {
	OperationID, RunID, InvocationID, ClaimID string
	Kind                                      implementation.EffectKind
	State                                     implementation.EffectState
	Connector, WorkspaceRef, ManifestSHA256   string
	StartOperationID                          string
	RunTerminal                               bool
}

// PendingWork reads the dispatch work of the whole factory. It commits nothing.
func (r *RunControlRepository) PendingWork(ctx context.Context) (*PendingWork, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin pending work read: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	now := r.now().UTC()
	work := &PendingWork{}
	claims, err := tx.QueryContext(ctx, `SELECT c.claim_id, c.run_id, c.invocation_id, c.owner, c.epoch, c.lease_expires_at,
		s.operation_id, i.kind, i.deadline_at FROM implementation_claims c
		JOIN implementation_invocations i ON i.run_id = c.run_id AND i.invocation_id = c.invocation_id
		JOIN implementation_effects s ON s.run_id = c.run_id AND s.invocation_id = c.invocation_id AND s.kind = ?
		WHERE c.state = ? ORDER BY c.run_id, c.invocation_id`, implementation.EffectKindStart, implementation.ClaimStateActive)
	if err != nil {
		return nil, fmt.Errorf("read pending claims: %w", err)
	}
	defer claims.Close()
	for claims.Next() {
		var claim PendingClaim
		var lease, deadline string
		if err := claims.Scan(&claim.ClaimID, &claim.RunID, &claim.InvocationID, &claim.Owner, &claim.Epoch, &lease,
			&claim.StartOperationID, &claim.Kind, &deadline); err != nil {
			return nil, fmt.Errorf("read pending claims: %w", err)
		}
		if claim.LeaseExpiresAt, err = parseTime(lease); err != nil {
			return nil, err
		}
		if claim.DeadlineAt, err = parseTime(deadline); err != nil {
			return nil, err
		}
		claim.LeaseExpired = implementation.LeaseExpired(now, claim.LeaseExpiresAt)
		work.Claims = append(work.Claims, claim)
	}
	if err := claims.Err(); err != nil {
		return nil, fmt.Errorf("read pending claims: %w", err)
	}
	effects, err := tx.QueryContext(ctx, `SELECT e.operation_id, e.run_id, e.invocation_id, e.claim_id, e.kind, e.state, e.connector,
		coalesce(e.workspace_ref, ''), coalesce(e.manifest_sha256, ''), s.operation_id, rc.state
		FROM implementation_effects e
		JOIN implementation_effects s ON s.run_id = e.run_id AND s.invocation_id = e.invocation_id AND s.kind = ?
		JOIN implementation_run_control rc ON rc.run_id = e.run_id
		WHERE e.state IN (?, ?) ORDER BY e.run_id, e.invocation_id, e.intended_version, e.kind`,
		implementation.EffectKindStart, implementation.EffectStateIntended, implementation.EffectStateDispatched)
	if err != nil {
		return nil, fmt.Errorf("read pending effects: %w", err)
	}
	defer effects.Close()
	for effects.Next() {
		var effect PendingEffect
		var runState implementation.RunState
		if err := effects.Scan(&effect.OperationID, &effect.RunID, &effect.InvocationID, &effect.ClaimID, &effect.Kind, &effect.State,
			&effect.Connector, &effect.WorkspaceRef, &effect.ManifestSHA256, &effect.StartOperationID, &runState); err != nil {
			return nil, fmt.Errorf("read pending effects: %w", err)
		}
		effect.RunTerminal = !runActive(runState)
		work.Effects = append(work.Effects, effect)
	}
	if err := effects.Err(); err != nil {
		return nil, fmt.Errorf("read pending effects: %w", err)
	}
	unclaimed, err := tx.QueryContext(ctx, `SELECT i.run_id, i.invocation_id FROM implementation_invocations i
		JOIN implementation_run_control rc ON rc.run_id = i.run_id
		WHERE rc.state = ? AND NOT EXISTS (SELECT 1 FROM implementation_claims c
			WHERE c.run_id = i.run_id AND c.invocation_id = i.invocation_id)
		ORDER BY i.run_id, i.started_version, i.invocation_id`, implementation.RunStateRunning)
	if err != nil {
		return nil, fmt.Errorf("read unclaimed invocations: %w", err)
	}
	var keys [][2]string
	for unclaimed.Next() {
		var key [2]string
		if err := unclaimed.Scan(&key[0], &key[1]); err != nil {
			_ = unclaimed.Close()
			return nil, fmt.Errorf("read unclaimed invocations: %w", err)
		}
		keys = append(keys, key)
	}
	if err := errors.Join(unclaimed.Err(), unclaimed.Close()); err != nil {
		return nil, fmt.Errorf("read unclaimed invocations: %w", err)
	}
	for _, key := range keys {
		invocation, err := loadInvocation(ctx, tx, key[0], key[1])
		if err != nil {
			return nil, err
		}
		work.Unclaimed = append(work.Unclaimed, *invocation)
	}
	if work.Claimable, err = claimableInvocations(ctx, tx, work.Unclaimed); err != nil {
		return nil, err
	}
	if work.ExpiredRuns, err = expiredRuns(ctx, tx, now); err != nil {
		return nil, err
	}
	return work, nil
}

// stopDispatch is the dispatch half of every run stop (proposal §4 "Terminal
// stop", D7), run by applyRunStop in the stop's commit before the control row
// becomes terminal: the run's active claim is revoked run_stopped, every
// intended start is cancelled (it was never sent), and every invocation whose
// claim was active and whose start may have a process (dispatched, succeeded or
// unknown) gets an abort intent bound to the start's connector, unless it
// already has an abort. An existing abort is kept as it is.
func stopDispatch(ctx context.Context, tx *sql.Tx, runID string, version int64) error {
	if _, ok := commitTime(ctx); !ok {
		return errors.New("stop dispatch outside a run control commit")
	}
	active, err := loadActiveRunClaim(ctx, tx, runID)
	if err != nil {
		return err
	}
	if active != nil {
		if err := endClaim(ctx, tx, active.ClaimID, implementation.ClaimStateRevoked, implementation.ClaimRevokedRunStopped, version); err != nil {
			return err
		}
	}
	intended, err := tx.QueryContext(ctx, `SELECT invocation_id FROM implementation_effects WHERE run_id = ? AND kind = ? AND state = ?`,
		runID, implementation.EffectKindStart, implementation.EffectStateIntended)
	if err != nil {
		return fmt.Errorf("read intended starts: %w", err)
	}
	var invocations []string
	for intended.Next() {
		var invocationID string
		if err := intended.Scan(&invocationID); err != nil {
			_ = intended.Close()
			return fmt.Errorf("read intended starts: %w", err)
		}
		invocations = append(invocations, invocationID)
	}
	if err := errors.Join(intended.Err(), intended.Close()); err != nil {
		return fmt.Errorf("read intended starts: %w", err)
	}
	for _, invocationID := range invocations {
		start, _, err := loadInvocationEffects(ctx, tx, runID, invocationID)
		if err != nil {
			return err
		}
		if err := cancelStart(ctx, tx, *start, version); err != nil {
			return err
		}
	}
	if active == nil {
		return nil
	}
	start, abort, err := loadInvocationEffects(ctx, tx, runID, active.InvocationID)
	if err != nil {
		return err
	}
	switch {
	case abort != nil:
		return nil
	case start.State == implementation.EffectStateDispatched, start.State == implementation.EffectStateSucceeded,
		start.State == implementation.EffectStateUnknown:
		return insertAbortIntent(ctx, tx, *start, active.ClaimID, version)
	}
	return nil
}

// commitTimeKey carries the server clock reading of a run control commit to the
// rows its stop path writes, which have no clock of their own (applyRunStop's
// signature is shared by every stop path), and to a start that AbortInvocation
// cancels, so every cancelled start records its transition's time.
type commitTimeKey struct{}

func withCommitTime(ctx context.Context, at time.Time) context.Context {
	return context.WithValue(ctx, commitTimeKey{}, at)
}

func commitTime(ctx context.Context) (time.Time, bool) {
	at, ok := ctx.Value(commitTimeKey{}).(time.Time)
	return at, ok
}

// claimStep is what a claim command's body works with: the transaction's run
// snapshots and outcome, and for a fenced command the fenced claim and its
// invocation.
type claimStep struct {
	current    RunControl
	next       *RunControl
	outcome    *commandOutcome
	invocation Invocation
	claim      *DispatchClaim
}

// claimCommand commits a claim command on a running run: no caller version,
// accepted past the run deadline, the run's position unchanged. The transition
// names an implementer invocation's task and attempt.
func (r *RunControlRepository) claimCommand(ctx context.Context, runID, invocationID, name string, event implementation.RunEvent,
	body func(ctx context.Context, tx *sql.Tx, step claimStep) error) (*RunControl, error) {
	outcome := &commandOutcome{}
	return r.commit(ctx, runID, 0, controlCommand{
		name:          name,
		event:         event,
		keepsPosition: true,
		anyVersion:    true,
		afterDeadline: true,
		outcome:       outcome,
		apply: func(ctx context.Context, tx *sql.Tx, current RunControl, next *RunControl) error {
			invocation, err := loadInvocation(ctx, tx, runID, invocationID)
			if err != nil {
				return err
			}
			if invocation == nil {
				return ErrInvocationNotFound
			}
			if err := nameImplementerAttempt(ctx, tx, *invocation, outcome, false); err != nil {
				return err
			}
			return body(ctx, tx, claimStep{current: current, next: next, outcome: outcome, invocation: *invocation})
		},
	})
}

// fencedCommand is a claim command that only the invocation's active claim with
// the fence's owner and epoch may commit (ErrStaleClaim otherwise: a taken-over
// epoch, an ended claim or no claim).
func (r *RunControlRepository) fencedCommand(ctx context.Context, fence ClaimFence, name string, event implementation.RunEvent,
	body func(ctx context.Context, tx *sql.Tx, step claimStep) error) (*RunControl, error) {
	return r.claimCommand(ctx, fence.RunID, fence.InvocationID, name, event, func(ctx context.Context, tx *sql.Tx, step claimStep) error {
		claim, err := fencedClaim(ctx, tx, fence)
		if err != nil {
			return err
		}
		step.claim = claim
		return body(ctx, tx, step)
	})
}

// nameImplementerAttempt names an implementer invocation's task and attempt in
// the transition record; with requireActive, its attempt must be active
// (ErrAttemptNotActive). A planning or evaluation invocation reads no attempt.
func nameImplementerAttempt(ctx context.Context, tx *sql.Tx, invocation Invocation, outcome *commandOutcome, requireActive bool) error {
	if invocation.Kind != InvocationImplementer {
		return nil
	}
	attempt, err := loadImplementerAttempt(ctx, tx, invocation.RunID, invocation.ID)
	if err != nil {
		return err
	}
	if requireActive && attempt.state != implementation.AttemptStateActive {
		return fmt.Errorf("%w: %s is %s", ErrAttemptNotActive, attempt.id, attempt.state)
	}
	outcome.taskID, outcome.attemptID = attempt.taskID, attempt.id
	return nil
}

// writeOutsideCommit runs a dispatch write that must not bump the run version or
// touch the control row (a lease renewal, a stopped run's shutdown record) in its
// own writer transaction under the same lock as commit.
func (r *RunControlRepository) writeOutsideCommit(ctx context.Context, what string, write func(tx *sql.Tx) error) error {
	conn, release, err := borrowImplementationConnection(ctx, r.db)
	if err != nil {
		return fmt.Errorf("borrow %s connection: %w", what, err)
	}
	defer release()
	tx, err := lockAdmission(ctx, conn)
	if err != nil {
		return fmt.Errorf("lock %s writer: %w", what, err)
	}
	defer rollbackAdmission(ctx, conn, tx)
	if err := write(tx); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		// As in commit: a rejected COMMIT can leave the native transaction open.
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		return fmt.Errorf("commit %s; outcome may be unknown, reload before retrying: %w", what, err)
	}
	return nil
}

// factoryLoad is the number of invocations that hold an agent slot (heldSlots).
func factoryLoad(ctx context.Context, tx *sql.Tx) (int64, error) {
	slots, err := heldSlots(ctx, tx)
	if err != nil {
		return 0, err
	}
	return int64(len(slots)), nil
}

// heldSlot is an invocation that holds an agent slot.
type heldSlot struct {
	runID, invocationID string
}

// heldSlots are the distinct invocations, over every run (terminal ones
// included), that hold an agent slot: an active claim, or an abort that has not
// confirmed the process gone (D2, D14), ordered by run and invocation ID. An
// invocation with both is listed once.
func heldSlots(ctx context.Context, tx *sql.Tx) ([]heldSlot, error) {
	args := []any{implementation.ClaimStateActive, implementation.EffectKindAbort}
	for _, state := range slotHoldingAborts {
		args = append(args, state)
	}
	holding := strings.TrimSuffix(strings.Repeat("?, ", len(slotHoldingAborts)), ", ")
	rows, err := tx.QueryContext(ctx, `SELECT run_id, invocation_id FROM implementation_claims WHERE state = ?
		UNION
		SELECT run_id, invocation_id FROM implementation_effects WHERE kind = ? AND state IN (`+holding+`)
		ORDER BY run_id, invocation_id`, args...)
	if err != nil {
		return nil, fmt.Errorf("read held slots: %w", err)
	}
	defer rows.Close()
	var slots []heldSlot
	for rows.Next() {
		var slot heldSlot
		if err := rows.Scan(&slot.runID, &slot.invocationID); err != nil {
			return nil, fmt.Errorf("read held slots: %w", err)
		}
		slots = append(slots, slot)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read held slots: %w", err)
	}
	return slots, nil
}

func requireNoReservedCall(ctx context.Context, tx *sql.Tx, runID, invocationID string) error {
	var reserved int
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM implementation_spend WHERE run_id = ? AND invocation_id = ? AND state = ?`,
		runID, invocationID, implementation.SpendStateReserved).Scan(&reserved); err != nil {
		return fmt.Errorf("read reserved calls: %w", err)
	}
	if reserved > 0 {
		return implementation.ErrCallsOutstanding
	}
	return nil
}

const claimColumns = `c.claim_id, c.run_id, c.invocation_id, c.owner, c.epoch, c.lease_expires_at, coalesce(s.operation_id, '')`

const claimJoin = ` FROM implementation_claims c LEFT JOIN implementation_effects s
	ON s.run_id = c.run_id AND s.invocation_id = c.invocation_id AND s.kind = 'start'`

func scanClaim(row *sql.Row) (*DispatchClaim, error) {
	var claim DispatchClaim
	var lease string
	err := row.Scan(&claim.ClaimID, &claim.RunID, &claim.InvocationID, &claim.Owner, &claim.Epoch, &lease, &claim.StartOperationID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read claim: %w", err)
	}
	if claim.LeaseExpiresAt, err = parseTime(lease); err != nil {
		return nil, err
	}
	return &claim, nil
}

// loadActiveRunClaim is the run's active claim, or nil.
func loadActiveRunClaim(ctx context.Context, tx *sql.Tx, runID string) (*DispatchClaim, error) {
	return scanClaim(tx.QueryRowContext(ctx, `SELECT `+claimColumns+claimJoin+` WHERE c.run_id = ? AND c.state = ?`,
		runID, implementation.ClaimStateActive))
}

// loadActiveInvocationClaim is the invocation's active claim, or nil.
func loadActiveInvocationClaim(ctx context.Context, tx *sql.Tx, runID, invocationID string) (*DispatchClaim, error) {
	return scanClaim(tx.QueryRowContext(ctx, `SELECT `+claimColumns+claimJoin+` WHERE c.run_id = ? AND c.invocation_id = ? AND c.state = ?`,
		runID, invocationID, implementation.ClaimStateActive))
}

// fencedClaim is the invocation's active claim when the fence presents its owner
// and epoch, and ErrStaleClaim otherwise.
func fencedClaim(ctx context.Context, tx *sql.Tx, fence ClaimFence) (*DispatchClaim, error) {
	claim, err := loadActiveInvocationClaim(ctx, tx, fence.RunID, fence.InvocationID)
	if err != nil {
		return nil, err
	}
	if claim == nil || claim.Owner != fence.Owner || claim.Epoch != fence.Epoch {
		return nil, implementation.ErrStaleClaim
	}
	return claim, nil
}

// endClaim moves an active claim to ended or revoked with its cause.
func endClaim(ctx context.Context, tx *sql.Tx, claimID string, state implementation.ClaimState, cause implementation.ClaimEndCause, version int64) error {
	if _, err := tx.ExecContext(ctx, `UPDATE implementation_claims SET state = ?, end_cause = ?, ended_version = ? WHERE claim_id = ?`,
		state, cause, version, claimID); err != nil {
		return fmt.Errorf("record claim end: %w", err)
	}
	return nil
}

// storedEffect is an effect row as the dispatch commands read it.
type storedEffect struct {
	OperationID, RunID, InvocationID string
	Kind                             implementation.EffectKind
	State                            implementation.EffectState
	Connector                        string
}

const effectSelect = `SELECT operation_id, run_id, invocation_id, kind, state, connector FROM implementation_effects`

func scanEffect(row *sql.Row) (*storedEffect, error) {
	var effect storedEffect
	err := row.Scan(&effect.OperationID, &effect.RunID, &effect.InvocationID, &effect.Kind, &effect.State, &effect.Connector)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read effect: %w", err)
	}
	return &effect, nil
}

func loadEffect(ctx context.Context, tx *sql.Tx, operationID string) (*storedEffect, error) {
	effect, err := scanEffect(tx.QueryRowContext(ctx, effectSelect+` WHERE operation_id = ?`, operationID))
	if err == nil && effect == nil {
		return nil, ErrEffectNotFound
	}
	return effect, err
}

// loadInvocationEffect is an effect of the fenced invocation (ErrEffectNotFound otherwise).
func loadInvocationEffect(ctx context.Context, tx *sql.Tx, fence ClaimFence, operationID string) (*storedEffect, error) {
	effect, err := loadEffect(ctx, tx, operationID)
	if err != nil {
		return nil, err
	}
	if effect.RunID != fence.RunID || effect.InvocationID != fence.InvocationID {
		return nil, ErrEffectNotFound
	}
	return effect, nil
}

// loadInvocationEffects is a claimed invocation's start effect and its abort, or
// nil when it has none.
func loadInvocationEffects(ctx context.Context, tx *sql.Tx, runID, invocationID string) (start, abort *storedEffect, err error) {
	byKind := func(kind implementation.EffectKind) (*storedEffect, error) {
		return scanEffect(tx.QueryRowContext(ctx, effectSelect+` WHERE run_id = ? AND invocation_id = ? AND kind = ?`, runID, invocationID, kind))
	}
	if start, err = byKind(implementation.EffectKindStart); err != nil {
		return nil, nil, err
	}
	if start == nil {
		return nil, nil, fmt.Errorf("claimed invocation %s has no start effect", invocationID)
	}
	if abort, err = byKind(implementation.EffectKindAbort); err != nil {
		return nil, nil, err
	}
	return start, abort, nil
}

// cancelStart records that an intended start was never sent, at the time of the
// run control commit it runs in.
func cancelStart(ctx context.Context, tx *sql.Tx, start storedEffect, version int64) error {
	at, ok := commitTime(ctx)
	if !ok {
		return errors.New("cancel a start outside a run control commit")
	}
	transition, err := implementation.NextEffectState(start.Kind, start.State, implementation.EffectEventCancel)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE implementation_effects SET state = ?, outcome_at = ?, outcome_version = ?, outcome_detail = ?
		WHERE operation_id = ?`, transition.Next, formatTime(at), version, implementation.EffectEventCancel, start.OperationID); err != nil {
		return fmt.Errorf("record cancelled start: %w", err)
	}
	return nil
}

// insertAbortIntent records an abort of the start's process, bound to the start's
// connector; claimID is its provenance.
func insertAbortIntent(ctx context.Context, tx *sql.Tx, start storedEffect, claimID string, version int64) error {
	if _, err := tx.ExecContext(ctx, `INSERT INTO implementation_effects (operation_id, run_id, invocation_id, claim_id, kind,
		state, connector, intended_version) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`, uuid.NewString(), start.RunID, start.InvocationID,
		claimID, implementation.EffectKindAbort, implementation.EffectStateIntended, start.Connector, version); err != nil {
		return fmt.Errorf("record abort intent: %w", err)
	}
	return nil
}

func recordEffectDispatch(ctx context.Context, tx *sql.Tx, operationID string, at time.Time) error {
	if _, err := tx.ExecContext(ctx, `UPDATE implementation_effects SET state = ?, dispatched_at = ? WHERE operation_id = ?`,
		implementation.EffectStateDispatched, formatTime(at), operationID); err != nil {
		return fmt.Errorf("record effect dispatch: %w", err)
	}
	return nil
}

func runActive(state implementation.RunState) bool {
	return state == implementation.RunStateQueued || state == implementation.RunStateRunning
}

func formatTime(at time.Time) string { return at.UTC().Format(time.RFC3339Nano) }

func parseTime(value string) (time.Time, error) {
	parsed, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return time.Time{}, fmt.Errorf("decode stored time %q: %w", value, err)
	}
	return parsed, nil
}
