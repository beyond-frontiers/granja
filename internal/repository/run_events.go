package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"granja/internal/implementation"
)

// ErrInvalidEvent: a delivered event's ID is blank. A payload outside the
// closed EventPayload set (none, or a pointer to one) is not a refusal but the
// caller's programming error, returned as a failed delivery.
var ErrInvalidEvent = errors.New("invalid event: an event needs an event ID")

// The two producers (proposal §3). Go builds them from the channel an event
// arrived on, never from its payload.
const (
	invocationProducerPrefix = "invocation:" // what the claiming dispatcher relays from the invocation's process
	dispatcherProducer       = "dispatcher"  // the dispatcher's own supervisor observations (C6)
)

// EventPayload is the closed set of commands DeliverEvent carries:
// AttemptReportEvent (C5), AttemptFailureEvent (C6) and EvidenceEvent (C17).
// Each payload's JSON content is digested into the stored content_sha256, so its
// JSON field names are fixed: renaming one turns every redelivery of a stored
// event into ErrEventConflict.
type EventPayload interface {
	eventContent() (implementation.EventCommand, any)
}

// AttemptReportEvent is an implementer's report (C5), relayed from its
// invocation. It reports the producer's own attempt, the presented
// invocation's: AttemptID, as the worker names it, is content only and never
// selects the attempt.
type AttemptReportEvent struct {
	AttemptID       string `json:"attempt_id"`
	CandidateCommit string `json:"candidate_commit"`
}

func (e AttemptReportEvent) eventContent() (implementation.EventCommand, any) {
	return implementation.EventCommandReportAttempt, e
}

// AttemptFailureEvent is the dispatcher's failure of the presented claim's
// attempt (C6), with the cause of proposal §2's end-cause precedence.
type AttemptFailureEvent struct {
	Cause AttemptEndCause `json:"cause"`
}

func (e AttemptFailureEvent) eventContent() (implementation.EventCommand, any) {
	return implementation.EventCommandFailAttempt, e
}

// EvidenceEvent is evidence relayed from an invocation (C17). It is not bound to
// the invocation's kind or gate (proposal §7, D13).
type EvidenceEvent struct {
	Record EvidenceRecord
}

// evidenceContent is an EvidenceEvent's digested content. Detail is digested as
// its exact bytes (base64 in JSON); a missing detail or item list digests as an
// empty one.
type evidenceContent struct {
	Purpose        implementation.EvidencePurpose  `json:"purpose"`
	ProducerRole   implementation.EvidenceProducer `json:"producer_role"`
	TaskID         string                          `json:"task_id"`
	AttemptID      string                          `json:"attempt_id"`
	BaseCommit     string                          `json:"base_commit"`
	CandidateHead  string                          `json:"candidate_head"`
	Result         implementation.EvidenceResult   `json:"result"`
	ArtifactSHA256 string                          `json:"artifact_sha256"`
	Detail         []byte                          `json:"detail"`
	Items          []evidenceItemContent           `json:"items"`
}

type evidenceItemContent struct {
	TargetType implementation.ItemTargetType `json:"target_type"`
	TargetID   string                        `json:"target_id"`
	Outcome    implementation.ItemOutcome    `json:"outcome"`
}

func (e EvidenceEvent) eventContent() (implementation.EventCommand, any) {
	record := e.Record
	content := evidenceContent{Purpose: record.Purpose, ProducerRole: record.ProducerRole, TaskID: record.TaskID,
		AttemptID: record.AttemptID, BaseCommit: record.BaseCommit, CandidateHead: record.CandidateHead, Result: record.Result,
		ArtifactSHA256: record.ArtifactSHA256, Detail: append([]byte{}, record.Detail...),
		Items: make([]evidenceItemContent, 0, len(record.Items))}
	for _, item := range record.Items {
		content.Items = append(content.Items, evidenceItemContent{TargetType: item.TargetType, TargetID: item.TargetID, Outcome: item.Outcome})
	}
	return implementation.EventCommandRecordEvidence, content
}

// EventRequest is one delivered event. InvocationID and Epoch are the claim the
// relaying dispatcher holds (the fence); EventID is minted by the producer.
type EventRequest struct {
	RunID        string
	InvocationID string
	Epoch        int64
	EventID      string
	Payload      EventPayload
}

// EventOutcome is what an event's commit produced: the version and, for a C6
// below the attempt limit, the successor attempt, or for a C17 the evidence ID.
// Replayed is set when the event had already been delivered and nothing was
// committed now.
type EventOutcome struct {
	Command    implementation.EventCommand
	Version    int64
	Successor  *RunAttempt
	EvidenceID string
	Replayed   bool
}

// EventRejectedError is DeliverEvent's refusal of an event: a fence, a guard, a
// validation, an attempt or task transition, or a conflict (proposal §3). It
// unwraps to the reason. Any other error from DeliverEvent is a failed
// delivery, which the relay keeps and delivers again.
type EventRejectedError struct {
	Reason error
}

func (e *EventRejectedError) Error() string { return "event rejected: " + e.Reason.Error() }

func (e *EventRejectedError) Unwrap() error { return e.Reason }

// eventRefusalErrors, with the three typed errors eventRefusal accepts, are the
// refusal allowlist of DeliverEvent (proposal §3): every refusal its payloads can
// reach through commit's guards, the C5, C6 and C17 bodies and its own checks.
// A refusal added to any of them must be added here and to the refusal table
// (run_events_test.go) in the same change; one that is missing is returned as
// a failed delivery, which stalls the relay rather than losing a message.
var eventRefusalErrors = []error{
	ErrRunNotFound, ErrRunDeadlinePassed,
	ErrAttemptNotFound, ErrAttemptRole, ErrInvalidCandidateCommit, ErrInvalidAttemptEndCause,
	ErrInvalidEvidence,
	ErrInvalidEvent, implementation.ErrStaleClaim, implementation.ErrEventConflict, implementation.ErrEffectsUnresolved,
}

func eventRefusal(err error) bool {
	for _, refusal := range eventRefusalErrors {
		if errors.Is(err, refusal) {
			return true
		}
	}
	var position *implementation.RunPositionError
	var attempt *implementation.AttemptTransitionError
	var task *implementation.TaskTransitionError
	return errors.As(err, &position) || errors.As(err, &attempt) || errors.As(err, &task)
}

// DeliverEvent commits a C5, C6 or C17 at most once per event identity (run,
// producer, event ID) (proposal §3, D5). It authenticates nothing: the caller
// established the run and the channel. The producer is the presented
// invocation's for a C5 or C17 and the dispatcher for a C6.
//
// A stored identity is answered inside the writer transaction before the
// version, position and deadline guards: the same content returns the stored
// outcome (Replayed) and commits nothing, also after the run moved on or
// stopped; other content is ErrEventConflict. A new event takes no caller
// version and passes the guards of its command (C5, C6 and C17 are refused past
// the run deadline). In the same transaction the presented (invocation, epoch)
// must be the invocation's active claim (ErrStaleClaim); a C5 or C6 must come
// from an implementer invocation (ErrAttemptNotFound otherwise), and its
// attempt is that invocation's, never one named in the payload; the
// dispatcher's C6 is refused while the invocation has an intended or dispatched
// effect (ErrEffectsUnresolved). The command then commits under its own
// transition label with the event row. A refused event writes nothing and is
// returned as *EventRejectedError; a redelivery is judged afresh.
func (r *RunControlRepository) DeliverEvent(ctx context.Context, request EventRequest) (*RunControl, *EventOutcome, error) {
	command, err := eventCommand(request)
	var control *RunControl
	if err == nil {
		control, err = r.commit(ctx, request.RunID, 0, command)
	}
	if err != nil {
		if eventRefusal(err) {
			return nil, nil, &EventRejectedError{Reason: err}
		}
		return nil, nil, err
	}
	return control, command.identity.outcome, nil
}

// eventIdentity is a delivered event as commit sees it: its identity, its
// content (delivery) and, once looked up or applied, its outcome.
type eventIdentity struct {
	producer, eventID string
	delivery          implementation.EventDelivery
	digest            string
	outcome           *EventOutcome
}

// eventCommand is the command an event carries: C5's, C6's or C17's, taking no
// caller version, with the event's identity and proposal §3's checks before the
// command's own body.
func eventCommand(request EventRequest) (controlCommand, error) {
	if strings.TrimSpace(request.EventID) == "" {
		return controlCommand{}, ErrInvalidEvent
	}
	outcome := &EventOutcome{}
	var command controlCommand
	var implementerOnly, checkUnresolvedEffects bool
	recordOutcome := func() {}
	switch payload := request.Payload.(type) {
	case AttemptReportEvent:
		command = reportAttemptCommand(request.RunID, request.InvocationID, payload.CandidateCommit)
		implementerOnly = true
	case AttemptFailureEvent:
		var failure *attemptFailure
		command, failure = failAttemptCommand(request.RunID, request.InvocationID, payload.Cause)
		implementerOnly, checkUnresolvedEffects = true, true
		recordOutcome = func() { outcome.Successor = failure.successor }
	case EvidenceEvent:
		var evidence *RecordedEvidence
		command, evidence = recordEvidenceCommand(request.RunID, payload.Record)
		recordOutcome = func() { outcome.EvidenceID = evidence.ID }
	default: // nil, or a pointer to a payload: a failed delivery, so the relay stalls rather than passing the message over
		return controlCommand{}, fmt.Errorf("deliver event: unsupported payload %T", request.Payload)
	}
	name, content := request.Payload.eventContent()
	outcome.Command = name
	body := command.apply
	command.anyVersion = true
	command.identity = &eventIdentity{producer: eventProducer(request), eventID: request.EventID,
		delivery: implementation.EventDelivery{Command: name, Payload: content, Epoch: request.Epoch}, outcome: outcome}
	command.apply = func(ctx context.Context, tx *sql.Tx, current RunControl, next *RunControl) error {
		if err := requireEventClaim(ctx, tx, request); err != nil {
			return err
		}
		if checkUnresolvedEffects {
			if err := requireEffectsResolved(ctx, tx, request.RunID, request.InvocationID); err != nil {
				return err
			}
		}
		if implementerOnly {
			if err := requireImplementerInvocation(ctx, tx, request.RunID, request.InvocationID); err != nil {
				return err
			}
		}
		if err := body(ctx, tx, current, next); err != nil {
			return err
		}
		recordOutcome()
		return nil
	}
	return command, nil
}

// eventProducer builds the producer from the channel: the dispatcher for its C6,
// otherwise the presented invocation.
func eventProducer(request EventRequest) string {
	if _, failure := request.Payload.(AttemptFailureEvent); failure {
		return dispatcherProducer
	}
	return invocationProducerPrefix + request.InvocationID
}

// requireEventClaim is the event fence: the presented (invocation, epoch) must be
// the invocation's active claim. A claim revoked by a stop never gets here: the
// terminal guard refuses first.
func requireEventClaim(ctx context.Context, tx *sql.Tx, request EventRequest) error {
	var state implementation.ClaimState
	err := tx.QueryRowContext(ctx, `SELECT state FROM implementation_claims WHERE run_id = ? AND invocation_id = ? AND epoch = ?`,
		request.RunID, request.InvocationID, request.Epoch).Scan(&state)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return fmt.Errorf("%w: invocation %s has no claim at epoch %d", implementation.ErrStaleClaim, request.InvocationID, request.Epoch)
	case err != nil:
		return fmt.Errorf("read event claim: %w", err)
	case state == implementation.ClaimStateEnded:
		return fmt.Errorf("%w: the claim of invocation %s at epoch %d ended", implementation.ErrStaleClaim, request.InvocationID, request.Epoch)
	case state != implementation.ClaimStateActive:
		return fmt.Errorf("%w: the claim of invocation %s at epoch %d was taken over", implementation.ErrStaleClaim, request.InvocationID, request.Epoch)
	}
	return nil
}

// requireEffectsResolved refuses the dispatcher's C6 while the invocation has an
// intended or dispatched effect, as EndClaim does, so its cause cannot change.
func requireEffectsResolved(ctx context.Context, tx *sql.Tx, runID, invocationID string) error {
	start, abort, err := loadInvocationEffects(ctx, tx, runID, invocationID)
	if err != nil {
		return err
	}
	for _, effect := range []*storedEffect{start, abort} {
		if effect != nil && (effect.State == implementation.EffectStateIntended || effect.State == implementation.EffectStateDispatched) {
			return implementation.ErrEffectsUnresolved
		}
	}
	return nil
}

// requireImplementerInvocation is the kind check: only an implementer
// invocation reports or fails an attempt, its own. A planning or evaluation
// invocation's ID may equal an attempt ID (BeginInvocation does not compare
// them), so the ID alone cannot stand for the kind.
func requireImplementerInvocation(ctx context.Context, tx *sql.Tx, runID, invocationID string) error {
	invocation, err := loadInvocation(ctx, tx, runID, invocationID)
	if err != nil {
		return err
	}
	if invocation == nil || invocation.Kind != InvocationImplementer {
		return fmt.Errorf("%w: invocation %s is not an implementer invocation", ErrAttemptNotFound, invocationID)
	}
	return nil
}

// eventResult is an event's stored outcome, which a replay returns. Its JSON
// field names are stored but not digested.
type eventResult struct {
	Successor  *eventSuccessor `json:"successor,omitempty"`
	EvidenceID string          `json:"evidence_id,omitempty"`
}

type eventSuccessor struct {
	AttemptID string `json:"attempt_id"`
	TaskID    string `json:"task_id"`
	Ordinal   int64  `json:"ordinal"`
}

// lookUpEvent answers a stored identity inside commit, before the version,
// position and deadline guards: replayed with the stored outcome when the
// content digest matches, ErrEventConflict when it differs. The digest takes the
// run's current version as delivery context, which EventDigest excludes.
func lookUpEvent(ctx context.Context, tx *sql.Tx, current RunControl, identity *eventIdentity) (bool, error) {
	identity.delivery.RunVersion = current.Version
	digest, err := implementation.EventDigest(identity.delivery)
	if err != nil {
		return false, err
	}
	identity.digest = digest
	var storedDigest, command, outcome string
	var version int64
	err = tx.QueryRowContext(ctx, `SELECT content_sha256, command, outcome_version, outcome FROM implementation_events
		WHERE run_id = ? AND producer = ? AND event_id = ?`, current.RunID, identity.producer, identity.eventID).
		Scan(&storedDigest, &command, &version, &outcome)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read event: %w", err)
	}
	if storedDigest != digest {
		return false, fmt.Errorf("%w: event %s of %s", implementation.ErrEventConflict, identity.eventID, identity.producer)
	}
	var result eventResult
	if err := json.Unmarshal([]byte(outcome), &result); err != nil {
		return false, fmt.Errorf("decode event outcome: %w", err)
	}
	replayed := &EventOutcome{Command: implementation.EventCommand(command), Version: version, EvidenceID: result.EvidenceID, Replayed: true}
	if result.Successor != nil {
		replayed.Successor = &RunAttempt{ID: result.Successor.AttemptID, TaskID: result.Successor.TaskID, Ordinal: result.Successor.Ordinal}
	}
	identity.outcome = replayed
	return true, nil
}

// recordEvent writes a new event's row with the outcome its command produced at
// version, in the command's commit.
func recordEvent(ctx context.Context, tx *sql.Tx, runID string, version int64, identity *eventIdentity) error {
	identity.outcome.Version = version
	result := eventResult{EvidenceID: identity.outcome.EvidenceID}
	if successor := identity.outcome.Successor; successor != nil {
		result.Successor = &eventSuccessor{AttemptID: successor.ID, TaskID: successor.TaskID, Ordinal: successor.Ordinal}
	}
	outcome, err := json.Marshal(result)
	if err != nil {
		return fmt.Errorf("encode event outcome: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO implementation_events (run_id, producer, event_id, content_sha256, command,
		outcome_version, outcome) VALUES (?, ?, ?, ?, ?, ?, ?)`, runID, identity.producer, identity.eventID, identity.digest,
		identity.delivery.Command, version, string(outcome)); err != nil {
		return fmt.Errorf("record event: %w", err)
	}
	return nil
}
