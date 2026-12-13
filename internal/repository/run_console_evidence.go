package repository

import (
	"context"
	"database/sql"
	"fmt"

	"granja/internal/implementation"
)

// ConsoleRequirements is the requirements checklist (console plan Scenario 3),
// read from the effective final proof for the run's base and candidate head
// (EffectiveEvidence): a superseded proof and another head's proof never count.
// The required items are those C12 reads (proofRequirements) and their outcomes
// come only from RequiredItemOutcomes and FirstUnverifiedItem.
//
// Items is the binding subset (scope, decision and constraint, in
// RequiredItemOutcomes' order) and the counts are over it; the final checks'
// outcomes are on the proof's evidence row. Without a proof (no candidate head
// yet, or no final proof for it) every item is not verified with a gap. With no
// binding items known (before C3) there are no outcomes.
type ConsoleRequirements struct {
	BindingItemsKnown bool
	Proof             *ConsoleProof // nil: no final proof for the run's base and candidate head.
	Items             []ConsoleItemOutcome
	Verified          int
	Mismatch          int
	NotVerified       int
	// FirstUnverified is FirstUnverifiedItem's answer, which may be a final
	// check; "" when it finds nothing.
	FirstUnverified string
	// AllVerified is the heading rule: the proof's result is pass and
	// FirstUnverifiedItem finds nothing.
	AllVerified bool
	Heading     string
}

// ConsoleProof is the effective final proof the checklist reads.
type ConsoleProof struct {
	EvidenceID    string
	Result        implementation.EvidenceResult
	BaseCommit    string
	CandidateHead string
}

// ConsoleItemOutcome is contract §7's outcome of one required item in one proof.
// EvidenceIDs names the proof when it lists the item; Gap says why an item is
// not verified and is nil otherwise.
type ConsoleItemOutcome struct {
	TargetType  implementation.ItemTargetType
	TargetID    string
	Outcome     implementation.ItemOutcome
	Gap         *string
	EvidenceIDs []string
}

// ConsoleEvidence is one evidence row as recorded. TaskID, BaseCommit and
// CandidateHead are nil where the row carries none. FinalChecks is set on a
// final_proof row only: each final check's outcome in that row.
type ConsoleEvidence struct {
	ID              string
	Purpose         implementation.EvidencePurpose
	Producer        implementation.EvidenceProducer
	TaskID          *string
	Result          implementation.EvidenceResult
	BaseCommit      *string
	CandidateHead   *string
	ArtifactSHA256  string
	RecordedVersion int64
	FinalChecks     []ConsoleItemOutcome
}

// consoleEvidence reads the run's evidence list in recorded order and its
// requirements checklist. The heading is left to the caller.
func consoleEvidence(ctx context.Context, tx *sql.Tx, control RunControl) (ConsoleRequirements, []ConsoleEvidence, error) {
	bindingItems, finalCheckIDs, err := proofRequirements(ctx, tx, control.RunID)
	if err != nil {
		return ConsoleRequirements{}, nil, err
	}
	rows, facts, err := readConsoleEvidence(ctx, tx, control.RunID)
	if err != nil {
		return ConsoleRequirements{}, nil, err
	}
	for i := range rows {
		if rows[i].Purpose == implementation.EvidencePurposeFinalProof {
			rows[i].FinalChecks = requiredOutcomes(facts[i], rows[i].ID, bindingItems, finalCheckIDs, true)
		}
	}

	requirements := ConsoleRequirements{BindingItemsKnown: len(bindingItems) > 0}
	var proof implementation.Evidence
	found := false
	if control.BaseCommit != "" && control.CandidateHead != "" {
		key := implementation.EvidenceKey{Purpose: implementation.EvidencePurposeFinalProof,
			BaseCommit: control.BaseCommit, CandidateHead: control.CandidateHead}
		proof, found = implementation.EffectiveEvidence(facts, control.RunID, key)
	}
	proofID := ""
	if found {
		proofID = evidenceIDOf(rows, proof.RecordedVersion)
		requirements.Proof = &ConsoleProof{EvidenceID: proofID, Result: proof.Result,
			BaseCommit: proof.BaseCommit, CandidateHead: proof.CandidateHead}
	}
	requirements.Items = requiredOutcomes(proof, proofID, bindingItems, finalCheckIDs, false)
	for _, item := range requirements.Items {
		switch item.Outcome {
		case implementation.ItemOutcomeVerified:
			requirements.Verified++
		case implementation.ItemOutcomeMismatch:
			requirements.Mismatch++
		default:
			requirements.NotVerified++
		}
	}
	first, unverified := implementation.FirstUnverifiedItem(proof, bindingItems, finalCheckIDs)
	if unverified {
		requirements.FirstUnverified = first
	}
	requirements.AllVerified = found && proof.Result == implementation.EvidenceResultPass && !unverified
	return requirements, rows, nil
}

// requiredOutcomes is RequiredItemOutcomes for one proof, keeping either the
// final checks or the binding items. An item the proof lists is linked to it.
func requiredOutcomes(proof implementation.Evidence, proofID string, bindingItems []implementation.BindingItem,
	finalCheckIDs []string, finalChecks bool) []ConsoleItemOutcome {
	type target struct {
		targetType implementation.ItemTargetType
		id         string
	}
	listed := make(map[target]bool, len(proof.Items))
	for _, item := range proof.Items {
		listed[target{item.TargetType, item.TargetID}] = true
	}
	var outcomes []ConsoleItemOutcome
	for _, item := range implementation.RequiredItemOutcomes(proof, bindingItems, finalCheckIDs) {
		if (item.TargetType == implementation.ItemTargetCheck) != finalChecks {
			continue
		}
		outcome := ConsoleItemOutcome{TargetType: item.TargetType, TargetID: item.TargetID, Outcome: item.Outcome, Gap: optionalText(item.Gap)}
		if listed[target{item.TargetType, item.TargetID}] {
			outcome.EvidenceIDs = []string{proofID}
		}
		outcomes = append(outcomes, outcome)
	}
	return outcomes
}

// evidenceIDOf is the ID of the row recorded at version (one row per commit).
func evidenceIDOf(rows []ConsoleEvidence, version int64) string {
	for _, row := range rows {
		if row.RecordedVersion == version {
			return row.ID
		}
	}
	return ""
}

// readConsoleEvidence reads the run's evidence rows in recorded order, each both
// as the console lists it and as the implementation.Evidence the pure functions
// read (same index).
func readConsoleEvidence(ctx context.Context, tx *sql.Tx, runID string) ([]ConsoleEvidence, []implementation.Evidence, error) {
	items, err := runEvidenceItems(ctx, tx, runID)
	if err != nil {
		return nil, nil, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT id, purpose, producer_role, coalesce(task_id, ''), coalesce(base_commit, ''),
		coalesce(candidate_head, ''), result, artifact_sha256, recorded_version FROM implementation_evidence
		WHERE run_id = ? ORDER BY recorded_version`, runID)
	if err != nil {
		return nil, nil, fmt.Errorf("read run evidence: %w", err)
	}
	defer rows.Close()
	var listed []ConsoleEvidence
	var facts []implementation.Evidence
	for rows.Next() {
		var row ConsoleEvidence
		fact := implementation.Evidence{RunID: runID}
		if err := rows.Scan(&row.ID, &row.Purpose, &row.Producer, &fact.TaskID, &fact.BaseCommit, &fact.CandidateHead,
			&row.Result, &row.ArtifactSHA256, &row.RecordedVersion); err != nil {
			return nil, nil, fmt.Errorf("read run evidence: %w", err)
		}
		row.TaskID, row.BaseCommit, row.CandidateHead = optionalText(fact.TaskID), optionalText(fact.BaseCommit), optionalText(fact.CandidateHead)
		fact.Purpose, fact.Result, fact.RecordedVersion, fact.Items = row.Purpose, row.Result, row.RecordedVersion, items[row.ID]
		listed, facts = append(listed, row), append(facts, fact)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("read run evidence: %w", err)
	}
	return listed, facts, nil
}
