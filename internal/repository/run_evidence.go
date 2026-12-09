package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/google/uuid"

	"granja/internal/implementation"
)

var ErrInvalidEvidence = errors.New("invalid evidence")

// EvidenceError names the evidence field RecordEvidence rejected and why. It
// unwraps to ErrInvalidEvidence.
type EvidenceError struct {
	Field  string // The evidence column (purpose, producer_role, …, detail) or "items".
	Reason string
}

func (e *EvidenceError) Error() string { return fmt.Sprintf("evidence %s %s", e.Field, e.Reason) }

func (e *EvidenceError) Unwrap() error { return ErrInvalidEvidence }

func rejectEvidence(field, reason string) error { return &EvidenceError{Field: field, Reason: reason} }

// EvidenceRecord is what an internal producer reports (C17). Optional fields are
// empty when absent. Equality of the commits with the run's base or head is not
// checked here: the command that consumes the evidence checks it.
type EvidenceRecord struct {
	Purpose        implementation.EvidencePurpose
	ProducerRole   implementation.EvidenceProducer
	TaskID         string // A task of the run; required by task-scoped purposes, refused by the others.
	AttemptID      string // Not accepted in TASK-005: attempts do not produce evidence.
	BaseCommit     string
	CandidateHead  string
	Result         implementation.EvidenceResult
	ArtifactSHA256 string // "sha256:" and 64 lowercase hex digits.
	Detail         []byte // Purpose-specific JSON object, stored verbatim.
	Items          []implementation.EvidenceItem
}

// RecordedEvidence is a stored evidence row. Its commit IDs are normalized and
// RecordedVersion is the run version its commit produced.
type RecordedEvidence struct {
	ID              string
	RunID           string
	RecordedVersion int64
	EvidenceRecord
}

// evidencePurpose is one row of proposal §3.1. A purpose without a base or head
// rejects one; taskPhases are the phases in which the purpose is task-scoped.
type evidencePurpose struct {
	producer   implementation.EvidenceProducer
	phases     []implementation.RunPhase
	base, head bool
	taskPhases []implementation.RunPhase
}

var runningPhases = []implementation.RunPhase{
	implementation.RunPhasePreparing, implementation.RunPhasePlanning, implementation.RunPhaseImplementing,
	implementation.RunPhaseIntegrating, implementation.RunPhaseTesting, implementation.RunPhaseReviewing,
	implementation.RunPhasePublishingPR, implementation.RunPhaseWaitingForCI,
}

var evidencePurposes = map[implementation.EvidencePurpose]evidencePurpose{
	implementation.EvidencePurposeSpecification: {
		producer: implementation.EvidenceProducerPlanner, phases: []implementation.RunPhase{implementation.RunPhasePlanning}, base: true,
	},
	implementation.EvidencePurposePlan: {
		producer: implementation.EvidenceProducerPlanner, phases: []implementation.RunPhase{implementation.RunPhasePlanning}, base: true,
	},
	implementation.EvidencePurposeTaskCheck: {
		producer: implementation.EvidenceProducerTester, phases: []implementation.RunPhase{implementation.RunPhaseImplementing},
		base: true, head: true, taskPhases: []implementation.RunPhase{implementation.RunPhaseImplementing},
	},
	implementation.EvidencePurposeIntegration: {
		producer: implementation.EvidenceProducerIntegrator,
		phases:   []implementation.RunPhase{implementation.RunPhaseImplementing, implementation.RunPhaseIntegrating},
		base:     true, head: true, taskPhases: []implementation.RunPhase{implementation.RunPhaseImplementing},
	},
	implementation.EvidencePurposeFinalProof: {
		producer: implementation.EvidenceProducerTester, phases: []implementation.RunPhase{implementation.RunPhaseTesting}, base: true, head: true,
	},
	implementation.EvidencePurposeReview: {
		producer: implementation.EvidenceProducerReviewer, phases: []implementation.RunPhase{implementation.RunPhaseReviewing}, base: true, head: true,
	},
	implementation.EvidencePurposePullRequest: {
		producer: implementation.EvidenceProducerPublisher, phases: []implementation.RunPhase{implementation.RunPhasePublishingPR}, base: true, head: true,
	},
	implementation.EvidencePurposeCI: {
		producer: implementation.EvidenceProducerPublisher, phases: []implementation.RunPhase{implementation.RunPhaseWaitingForCI}, base: true, head: true,
	},
	implementation.EvidencePurposePublicationReconciliation: {
		producer: implementation.EvidenceProducerPublisher, phases: []implementation.RunPhase{implementation.RunPhaseWaitingForCI}, base: true, head: true,
	},
	implementation.EvidencePurposeUsageSettlement: {
		producer: implementation.EvidenceProducerAccountant, phases: runningPhases,
	},
}

// The transition record's event for C17. It is not a RunEvent of the position
// table: recording evidence never moves the run.
const eventEvidenceRecorded implementation.RunEvent = "evidence_recorded"

// RecordEvidence appends one immutable evidence row and its items to a running run
// (C17). The commit bumps the run version and writes one transition record that
// names the evidence; the run's position does not change.
func (r *RunControlRepository) RecordEvidence(ctx context.Context, runID string, expectedVersion int64, record EvidenceRecord) (*RunControl, *RecordedEvidence, error) {
	command, evidence := recordEvidenceCommand(runID, record)
	control, err := r.commit(ctx, runID, expectedVersion, command)
	if err != nil {
		return nil, nil, err
	}
	return control, evidence, nil
}

// recordEvidenceCommand is C17's command, shared by RecordEvidence and
// DeliverEvent. The evidence it returns is complete once the command commits.
func recordEvidenceCommand(runID string, record EvidenceRecord) (controlCommand, *RecordedEvidence) {
	record.Detail, record.Items = slices.Clone(record.Detail), slices.Clone(record.Items)
	evidence := &RecordedEvidence{ID: uuid.NewString(), RunID: runID, EvidenceRecord: record}
	return controlCommand{
		name:          "RecordEvidence",
		event:         eventEvidenceRecorded,
		keepsPosition: true,
		evidenceIDs:   []string{evidence.ID},
		apply: func(ctx context.Context, tx *sql.Tx, current RunControl, next *RunControl) error {
			normalized, err := validEvidence(current.Position.Phase, record)
			if err != nil {
				return err
			}
			if normalized.TaskID != "" {
				_, err := loadTask(ctx, tx, runID, normalized.TaskID)
				if errors.Is(err, ErrTaskNotFound) {
					return rejectEvidence("task_id", "is not a task of this run")
				}
				if err != nil {
					return err
				}
			}
			evidence.EvidenceRecord = normalized
			evidence.RecordedVersion = next.Version
			return insertEvidence(ctx, tx, evidence)
		},
	}, evidence
}

// validEvidence applies proposal §3.1 to a record made in the given phase and
// returns it with normalized commit IDs.
func validEvidence(phase implementation.RunPhase, record EvidenceRecord) (EvidenceRecord, error) {
	rule, known := evidencePurposes[record.Purpose]
	if !known {
		return record, rejectEvidence("purpose", "is not a known evidence purpose")
	}
	if !slices.Contains(rule.phases, phase) {
		return record, rejectEvidence("purpose", "is not recorded in the run's current phase")
	}
	if record.ProducerRole != rule.producer {
		return record, rejectEvidence("producer_role", "is not the producer of this purpose")
	}
	// Attempts do not produce evidence in TASK-005. Whether the task belongs to the
	// run is checked in the transaction.
	taskScoped := slices.Contains(rule.taskPhases, phase)
	if record.TaskID != "" && !taskScoped {
		return record, rejectEvidence("task_id", "is not allowed")
	}
	if record.AttemptID != "" {
		return record, rejectEvidence("attempt_id", "is not allowed")
	}
	if taskScoped && record.TaskID == "" {
		return record, rejectEvidence("task_id", "is required")
	}
	var err error
	if record.BaseCommit, err = evidenceCommit("base_commit", record.BaseCommit, rule.base); err != nil {
		return record, err
	}
	if record.CandidateHead, err = evidenceCommit("candidate_head", record.CandidateHead, rule.head); err != nil {
		return record, err
	}
	switch record.Result {
	case implementation.EvidenceResultPass, implementation.EvidenceResultFail, implementation.EvidenceResultUnavailable:
	default:
		return record, rejectEvidence("result", "is not pass, fail or unavailable")
	}
	if !validArtifactDigest(record.ArtifactSHA256) {
		return record, rejectEvidence("artifact_sha256", "is not sha256: followed by 64 lowercase hex digits")
	}
	if err := implementation.ValidateEvidenceDetail(record.Purpose, record.Detail); err != nil {
		return record, rejectEvidence("detail", err.Error())
	}
	if reason := invalidItems(record.Items); reason != "" {
		return record, rejectEvidence("items", reason)
	}
	return record, nil
}

// evidenceCommit returns a required commit ID normalized, and rejects a missing
// required one, a malformed one, or one the purpose does not carry.
func evidenceCommit(field, value string, required bool) (string, error) {
	if !required {
		if value != "" {
			return "", rejectEvidence(field, "is not allowed")
		}
		return "", nil
	}
	if value == "" {
		return "", rejectEvidence(field, "is required")
	}
	normalized, ok := implementation.NormalizeObjectID(value)
	if !ok {
		return "", rejectEvidence(field, "is not a full Git object ID")
	}
	return normalized, nil
}

func validArtifactDigest(digest string) bool {
	hexDigits, found := strings.CutPrefix(digest, "sha256:")
	if !found || len(hexDigits) != 64 {
		return false
	}
	for _, c := range hexDigits {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// invalidItems returns why the items are malformed, or "" when they are well formed.
func invalidItems(items []implementation.EvidenceItem) string {
	type target struct {
		targetType implementation.ItemTargetType
		id         string
	}
	seen := make(map[target]bool, len(items))
	for _, item := range items {
		switch item.TargetType {
		case implementation.ItemTargetScope, implementation.ItemTargetDecision, implementation.ItemTargetConstraint, implementation.ItemTargetCheck:
		default:
			return "name an unknown target type"
		}
		switch item.Outcome {
		case implementation.ItemOutcomeVerified, implementation.ItemOutcomeMismatch, implementation.ItemOutcomeNotVerified:
		default:
			return "name an unknown outcome"
		}
		if item.TargetID == "" {
			return "name a blank target id"
		}
		key := target{item.TargetType, item.TargetID}
		if seen[key] {
			return "repeat a target"
		}
		seen[key] = true
	}
	return ""
}

func insertEvidence(ctx context.Context, tx *sql.Tx, evidence *RecordedEvidence) error {
	if _, err := tx.ExecContext(ctx, `INSERT INTO implementation_evidence (id, run_id, purpose, producer_role,
		task_id, attempt_id, base_commit, candidate_head, result, artifact_sha256, detail, recorded_version)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		evidence.ID, evidence.RunID, evidence.Purpose, evidence.ProducerRole, nullableText(evidence.TaskID),
		nullableText(evidence.AttemptID), nullableText(evidence.BaseCommit), nullableText(evidence.CandidateHead),
		evidence.Result, evidence.ArtifactSHA256, evidence.Detail, evidence.RecordedVersion); err != nil {
		return fmt.Errorf("record evidence: %w", err)
	}
	for _, item := range evidence.Items {
		if _, err := tx.ExecContext(ctx, `INSERT INTO implementation_evidence_items (evidence_id, target_type, target_id, outcome)
			VALUES (?, ?, ?, ?)`, evidence.ID, item.TargetType, item.TargetID, item.Outcome); err != nil {
			return fmt.Errorf("record evidence item: %w", err)
		}
	}
	return nil
}
