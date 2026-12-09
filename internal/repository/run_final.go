package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"granja/internal/implementation"
)

var (
	ErrTasksNotDone            = errors.New("tasks are not all done")
	ErrCandidateHeadAlreadySet = errors.New("run candidate head is already set")
	ErrFinalProofNotCurrent    = errors.New("no passing final proof is bound to the run's candidate head")
)

// CompleteTasks moves a run whose tasks are all done to integrating (C10).
func (r *RunControlRepository) CompleteTasks(ctx context.Context, runID string, expectedVersion int64) (*RunControl, error) {
	return r.commit(ctx, runID, expectedVersion, controlCommand{
		name:  "CompleteTasks",
		event: implementation.RunEventTasksComplete,
		apply: func(ctx context.Context, tx *sql.Tx, _ RunControl, _ *RunControl) error {
			tasks, err := runTaskStates(ctx, tx, runID)
			if err != nil {
				return err
			}
			if len(tasks) == 0 {
				return fmt.Errorf("%w: the run has no tasks", ErrTasksNotDone)
			}
			for _, task := range tasks {
				if task.state != implementation.TaskStateDone {
					return fmt.Errorf("%w: %s is %s", ErrTasksNotDone, task.id, task.state)
				}
			}
			return nil
		},
	})
}

// AcceptRunIntegration accepts the run-level integration of the done tasks and
// moves the run to testing (C11). The evidence is this run's latest run-level
// integration row on the run base, and its head becomes the run's candidate head,
// which is set once.
func (r *RunControlRepository) AcceptRunIntegration(ctx context.Context, runID string, expectedVersion int64, evidenceID string) (*RunControl, error) {
	return r.commit(ctx, runID, expectedVersion, controlCommand{
		name:        "AcceptRunIntegration",
		event:       implementation.RunEventIntegrationReady,
		evidenceIDs: []string{evidenceID},
		apply: func(ctx context.Context, tx *sql.Tx, current RunControl, next *RunControl) error {
			if current.CandidateHead != "" {
				return ErrCandidateHeadAlreadySet
			}
			evidence, err := usableEvidence(ctx, tx, runID, evidenceID,
				implementation.EvidencePurposeIntegration, implementation.EvidenceProducerIntegrator, implementation.EvidenceResultPass)
			if err != nil {
				return err
			}
			if evidence.TaskID != "" {
				return evidenceNotUsable(evidence, "is task-level integration of %s, not run-level", evidence.TaskID)
			}
			if err := boundToBase(evidence, current.BaseCommit); err != nil {
				return err
			}
			if err := latestRunIntegration(ctx, tx, current, evidence); err != nil {
				return err
			}
			head, ok := implementation.NormalizeObjectID(evidence.CandidateHead)
			if !ok {
				return evidenceNotUsable(evidence, "has no full candidate head")
			}
			next.CandidateHead = head
			return nil
		},
	})
}

// latestRunIntegration requires the evidence to be the effective run-level
// integration row for the run base. Its key has no head (proposal §3): C11 takes
// the head from the evidence, so a later run-level row on the base supersedes an
// earlier one whatever head either names.
func latestRunIntegration(ctx context.Context, tx *sql.Tx, current RunControl, evidence *RecordedEvidence) error {
	rows, err := runEvidence(ctx, tx, current.RunID, implementation.EvidencePurposeIntegration)
	if err != nil {
		return err
	}
	for i := range rows {
		rows[i].CandidateHead = ""
	}
	key := implementation.EvidenceKey{Purpose: implementation.EvidencePurposeIntegration, BaseCommit: current.BaseCommit}
	effective, found := implementation.EffectiveEvidence(rows, current.RunID, key)
	if !found {
		return evidenceNotUsable(evidence, "is not the effective run-level integration row on the run base")
	}
	if effective.RecordedVersion != evidence.RecordedVersion {
		return evidenceNotUsable(evidence, "is superseded by a later run-level integration row on the run base")
	}
	return nil
}

// AcceptFinalProof accepts the final proof of the candidate head and moves the
// run to reviewing (C12). The proof must verify every binding item of the stored
// brief and every final check.
func (r *RunControlRepository) AcceptFinalProof(ctx context.Context, runID string, expectedVersion int64, evidenceID string) (*RunControl, error) {
	return r.commit(ctx, runID, expectedVersion, controlCommand{
		name:        "AcceptFinalProof",
		event:       implementation.RunEventFinalProofAccepted,
		evidenceIDs: []string{evidenceID},
		apply: func(ctx context.Context, tx *sql.Tx, current RunControl, _ *RunControl) error {
			evidence, err := usableEvidence(ctx, tx, runID, evidenceID,
				implementation.EvidencePurposeFinalProof, implementation.EvidenceProducerTester, implementation.EvidenceResultPass)
			if err != nil {
				return err
			}
			if err := boundToRunHead(evidence, current); err != nil {
				return err
			}
			bindingItems, finalCheckIDs, err := proofRequirements(ctx, tx, runID)
			if err != nil {
				return err
			}
			proof := implementation.Evidence{Items: evidence.Items}
			if missing, found := implementation.FirstUnverifiedItem(proof, bindingItems, finalCheckIDs); found {
				return evidenceNotUsable(evidence, "does not verify %s", missing)
			}
			return nil
		},
	})
}

// AcceptReview accepts the review of the candidate head and moves the run to
// publishing_pr (C13). The accepted final proof must still be bound to that head,
// and the review must not come from an attempt.
func (r *RunControlRepository) AcceptReview(ctx context.Context, runID string, expectedVersion int64, evidenceID string) (*RunControl, error) {
	return r.commit(ctx, runID, expectedVersion, controlCommand{
		name:        "AcceptReview",
		event:       implementation.RunEventReviewAccepted,
		evidenceIDs: []string{evidenceID},
		apply: func(ctx context.Context, tx *sql.Tx, current RunControl, _ *RunControl) error {
			evidence, err := usableEvidence(ctx, tx, runID, evidenceID,
				implementation.EvidencePurposeReview, implementation.EvidenceProducerReviewer, implementation.EvidenceResultPass)
			if err != nil {
				return err
			}
			if evidence.AttemptID != "" {
				return evidenceNotUsable(evidence, "names attempt %s; no attempt produces a review in TASK-005", evidence.AttemptID)
			}
			if err := boundToRunHead(evidence, current); err != nil {
				return err
			}
			proofs, err := runEvidence(ctx, tx, runID, implementation.EvidencePurposeFinalProof)
			if err != nil {
				return err
			}
			key := implementation.EvidenceKey{Purpose: implementation.EvidencePurposeFinalProof,
				BaseCommit: current.BaseCommit, CandidateHead: current.CandidateHead}
			if proof, found := implementation.EffectiveEvidence(proofs, runID, key); !found || proof.Result != implementation.EvidenceResultPass {
				return ErrFinalProofNotCurrent
			}
			return nil
		},
	})
}

// RecordPullRequest accepts the handed-off pull request of the candidate head and
// moves the run to waiting_for_ci (C14). Its detail must name the pull request
// (pr_url) and when it was handed off (handed_off_at).
func (r *RunControlRepository) RecordPullRequest(ctx context.Context, runID string, expectedVersion int64, evidenceID string) (*RunControl, error) {
	return r.commit(ctx, runID, expectedVersion, controlCommand{
		name:        "RecordPullRequest",
		event:       implementation.RunEventPRPublished,
		evidenceIDs: []string{evidenceID},
		apply: func(ctx context.Context, tx *sql.Tx, current RunControl, _ *RunControl) error {
			evidence, err := usableEvidence(ctx, tx, runID, evidenceID,
				implementation.EvidencePurposePullRequest, implementation.EvidenceProducerPublisher, implementation.EvidenceResultPass)
			if err != nil {
				return err
			}
			if err := boundToRunHead(evidence, current); err != nil {
				return err
			}
			for _, member := range []string{"pr_url", "handed_off_at"} {
				if value, ok := implementation.EvidenceDetailString(evidence.Detail, member); !ok || strings.TrimSpace(value) == "" {
					return evidenceNotUsable(evidence, "detail has no non-empty %s", member)
				}
			}
			return nil
		},
	})
}

// Succeed ends a run waiting for CI as succeeded (C15) when every success
// prerequisite (S1–S10) holds on the facts persisted for the run, read inside
// this command's transaction; otherwise it returns the
// implementation.SuccessGuardError naming the first unmet prerequisite.
func (r *RunControlRepository) Succeed(ctx context.Context, runID string, expectedVersion int64) (*RunControl, error) {
	return r.commit(ctx, runID, expectedVersion, controlCommand{
		name:  "Succeed",
		event: implementation.RunEventSucceed,
		apply: func(ctx context.Context, tx *sql.Tx, _ RunControl, _ *RunControl) error {
			facts, err := loadSuccessFacts(ctx, tx, runID)
			if err != nil {
				return err
			}
			return implementation.EvaluateSuccess(facts)
		},
	})
}

// boundToRunHead is the binding check of C12–C14: run-level evidence on the run
// base and the run's candidate head.
func boundToRunHead(evidence *RecordedEvidence, current RunControl) error {
	if evidence.TaskID != "" || !sameCommit(evidence.BaseCommit, current.BaseCommit) ||
		!sameCommit(evidence.CandidateHead, current.CandidateHead) {
		return evidenceNotUsable(evidence, "is not bound to the run base and the run's candidate head")
	}
	return nil
}

// loadSuccessFacts reads, in tx, the persisted facts of this run only that
// EvaluateSuccess decides on: its control row, tasks, binding items, final checks,
// attempts, spend ledger, active claims and unresolved effects, and every
// evidence row with its task and items.
func loadSuccessFacts(ctx context.Context, tx *sql.Tx, runID string) (implementation.SuccessFacts, error) {
	control, _, err := loadRunControl(ctx, tx, runID)
	if err != nil {
		return implementation.SuccessFacts{}, err
	}
	facts := implementation.SuccessFacts{RunID: runID, SpecStatus: control.SpecStatus, PlanOrigin: control.PlanOrigin,
		BaseCommit: control.BaseCommit, CandidateHead: control.CandidateHead}
	tasks, err := runTaskStates(ctx, tx, runID)
	if err != nil {
		return facts, err
	}
	for _, task := range tasks {
		facts.TaskStates = append(facts.TaskStates, task.state)
	}
	if facts.BindingItems, facts.FinalCheckIDs, err = proofRequirements(ctx, tx, runID); err != nil {
		return facts, err
	}
	if facts.Attempts, err = runAttemptFacts(ctx, tx, runID); err != nil {
		return facts, err
	}
	ledger, err := loadSpendLedger(ctx, tx, runID)
	if err != nil {
		return facts, err
	}
	// C15 decides on a running run, whose outstanding reservations may still settle.
	usage, err := implementation.SummarizeUsage(ledger, false)
	if err != nil {
		return facts, err
	}
	facts.SpendOutstandingCents = usage.ReservedCents
	facts.SpendUnknown = usage.Accounting == implementation.UsageAccountingUnknown
	facts.SpendOverspent = usage.BoundViolated
	if facts.ActiveClaims, facts.UnresolvedEffects, err = runDispatchFacts(ctx, tx, runID); err != nil {
		return facts, err
	}
	facts.Evidence, err = runEvidenceFacts(ctx, tx, runID)
	return facts, err
}

// runDispatchFacts counts this run's active claims and its intended or
// dispatched effects (S8, TASK-007 D8).
func runDispatchFacts(ctx context.Context, tx *sql.Tx, runID string) (activeClaims, unresolvedEffects int, err error) {
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM implementation_claims WHERE run_id = ? AND state = ?`,
		runID, implementation.ClaimStateActive).Scan(&activeClaims); err != nil {
		return 0, 0, fmt.Errorf("read active claims: %w", err)
	}
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM implementation_effects WHERE run_id = ? AND state IN (?, ?)`,
		runID, implementation.EffectStateIntended, implementation.EffectStateDispatched).Scan(&unresolvedEffects); err != nil {
		return 0, 0, fmt.Errorf("read unresolved effects: %w", err)
	}
	return activeClaims, unresolvedEffects, nil
}

type runTaskState struct {
	id    string
	state implementation.TaskState
}

// runTaskStates returns this run's tasks in plan order.
func runTaskStates(ctx context.Context, tx *sql.Tx, runID string) ([]runTaskState, error) {
	rows, err := tx.QueryContext(ctx, `SELECT task_id, state FROM implementation_tasks WHERE run_id = ? ORDER BY position`, runID)
	if err != nil {
		return nil, fmt.Errorf("read run tasks: %w", err)
	}
	defer rows.Close()
	var tasks []runTaskState
	for rows.Next() {
		var task runTaskState
		if err := rows.Scan(&task.id, &task.state); err != nil {
			return nil, fmt.Errorf("read run tasks: %w", err)
		}
		tasks = append(tasks, task)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read run tasks: %w", err)
	}
	return tasks, nil
}

// proofRequirements returns what a final proof must verify: the run's binding
// items, written by C3 from the stored brief, and the final checks. The final
// checks are the stored brief's checks: C3 accepts a supplied or generated plan
// only when validatePlan finds its final gate lists exactly those checks.
func proofRequirements(ctx context.Context, tx *sql.Tx, runID string) ([]implementation.BindingItem, []string, error) {
	rows, err := tx.QueryContext(ctx, `SELECT target_type, target_id FROM implementation_binding_items
		WHERE run_id = ? ORDER BY target_type, target_id`, runID)
	if err != nil {
		return nil, nil, fmt.Errorf("read binding items: %w", err)
	}
	defer rows.Close()
	var items []implementation.BindingItem
	for rows.Next() {
		var item implementation.BindingItem
		if err := rows.Scan(&item.TargetType, &item.TargetID); err != nil {
			return nil, nil, fmt.Errorf("read binding items: %w", err)
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("read binding items: %w", err)
	}
	_, request, err := storedRequest(ctx, tx, runID)
	if err != nil {
		return nil, nil, err
	}
	var checkIDs []string
	if request.Input.Brief != nil {
		for _, check := range request.Input.Brief.Checks {
			checkIDs = append(checkIDs, check.ID)
		}
	}
	return items, checkIDs, nil
}

func runAttemptFacts(ctx context.Context, tx *sql.Tx, runID string) ([]implementation.AttemptFact, error) {
	rows, err := tx.QueryContext(ctx, `SELECT state, coalesce(ended_version, 0) FROM implementation_attempts
		WHERE run_id = ? ORDER BY task_id, ordinal`, runID)
	if err != nil {
		return nil, fmt.Errorf("read run attempts: %w", err)
	}
	defer rows.Close()
	var attempts []implementation.AttemptFact
	for rows.Next() {
		var attempt implementation.AttemptFact
		if err := rows.Scan(&attempt.State, &attempt.EndedVersion); err != nil {
			return nil, fmt.Errorf("read run attempts: %w", err)
		}
		attempts = append(attempts, attempt)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read run attempts: %w", err)
	}
	return attempts, nil
}

// runEvidenceFacts reads every evidence row of this run, with its task, detail
// and items, in recorded order. Which rows count is EffectiveEvidence's decision.
func runEvidenceFacts(ctx context.Context, tx *sql.Tx, runID string) ([]implementation.Evidence, error) {
	items, err := runEvidenceItems(ctx, tx, runID)
	if err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT id, run_id, purpose, coalesce(task_id, ''), coalesce(base_commit, ''),
		coalesce(candidate_head, ''), result, detail, recorded_version FROM implementation_evidence
		WHERE run_id = ? ORDER BY recorded_version`, runID)
	if err != nil {
		return nil, fmt.Errorf("read run evidence: %w", err)
	}
	defer rows.Close()
	var facts []implementation.Evidence
	for rows.Next() {
		var id string
		var fact implementation.Evidence
		if err := rows.Scan(&id, &fact.RunID, &fact.Purpose, &fact.TaskID, &fact.BaseCommit, &fact.CandidateHead,
			&fact.Result, &fact.Detail, &fact.RecordedVersion); err != nil {
			return nil, fmt.Errorf("read run evidence: %w", err)
		}
		fact.Items = items[id]
		facts = append(facts, fact)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read run evidence: %w", err)
	}
	return facts, nil
}

// runEvidenceItems returns the items of this run's evidence rows by evidence ID.
func runEvidenceItems(ctx context.Context, tx *sql.Tx, runID string) (map[string][]implementation.EvidenceItem, error) {
	rows, err := tx.QueryContext(ctx, `SELECT i.evidence_id, i.target_type, i.target_id, i.outcome
		FROM implementation_evidence_items i JOIN implementation_evidence e ON e.id = i.evidence_id
		WHERE e.run_id = ? ORDER BY i.evidence_id, i.target_type, i.target_id`, runID)
	if err != nil {
		return nil, fmt.Errorf("read run evidence items: %w", err)
	}
	defer rows.Close()
	items := make(map[string][]implementation.EvidenceItem)
	for rows.Next() {
		var id string
		var item implementation.EvidenceItem
		if err := rows.Scan(&id, &item.TargetType, &item.TargetID, &item.Outcome); err != nil {
			return nil, fmt.Errorf("read run evidence items: %w", err)
		}
		items[id] = append(items[id], item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read run evidence items: %w", err)
	}
	return items, nil
}
