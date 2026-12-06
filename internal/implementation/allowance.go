package implementation

import (
	"encoding/json"
	"errors"
	"fmt"
	"unicode/utf8"
)

// AllowanceKind names a run allowance counted by invocation (TASK-006 D7). Task
// attempts are not a kind here: they stay the attempt ordinals of TASK-005.
// Repair kinds belong to TASK-013 (D8).
type AllowanceKind string

const (
	// AllowancePlanningAttempt counts every planning/normalization invocation of a
	// run, the first included, against max_planning_attempts.
	AllowancePlanningAttempt AllowanceKind = "planning_attempt"
	// AllowanceEvaluationRetry counts, per gate key, every evaluation invocation
	// after the first against max_evaluation_retries; the first one is free.
	AllowanceEvaluationRetry AllowanceKind = "evaluation_retry"
)

// RetryReason is why an evaluation is retried. A retry after a behavioral
// mismatch has no value, so it cannot be expressed.
type RetryReason string

const (
	RetryReasonExecutionFailure RetryReason = "execution_failure"
	RetryReasonInvalidOutput    RetryReason = "invalid_output"
)

var (
	ErrInvalidAllowance    = errors.New("allowance kind, invocation count or limit is invalid")
	ErrRetryReasonRequired = errors.New("an evaluation retry needs a retry reason")
	// ErrInvalidRetryReason: the reason is outside the enum, or the invocation is
	// not a retry (planning, or the first evaluation of a gate) yet names one.
	ErrInvalidRetryReason = errors.New("retry reason is not allowed here")
	// ErrInvocationConflict: an invocation ID is presented again with other content.
	ErrInvocationConflict = errors.New("invocation already exists with different content")
)

// AllowanceExhaustedError denies an invocation past its allowance. The caller
// commits Stop in the same transaction and writes no invocation or use.
type AllowanceExhaustedError struct {
	Kind  AllowanceKind
	Limit int64
}

func (e *AllowanceExhaustedError) Error() string {
	return fmt.Sprintf("%s allowance of %d is exhausted", e.Kind, e.Limit)
}

// Stop is exhaust_budget/budget_limit, the stop a spent task-attempt allowance
// already commits.
func (e *AllowanceExhaustedError) Stop() RunStopCause { return budgetLimitStop }

// NextAllowanceUse numbers the allowance use a new invocation consumes. prior is
// the number of invocations already begun in the allowance's scope (planning:
// the run; evaluation: the gate key); limit is the run's stored limit for kind.
// It returns the ordinal of the use row to write, or 0 when the invocation
// consumes nothing (the first evaluation of a gate). A retry reason is given iff
// the invocation is an evaluation retry. Invalid input and reasons are rejected
// before exhaustion is decided.
func NextAllowanceUse(kind AllowanceKind, prior int64, reason RetryReason, limit int64) (int64, error) {
	if prior < 0 || limit > maxSafeInteger {
		return 0, ErrInvalidAllowance
	}
	switch kind {
	case AllowancePlanningAttempt:
		if limit < 1 {
			return 0, ErrInvalidAllowance
		}
		if reason != "" {
			return 0, ErrInvalidRetryReason
		}
		ordinal := prior + 1
		if ordinal > limit {
			return 0, &AllowanceExhaustedError{Kind: kind, Limit: limit}
		}
		return ordinal, nil
	case AllowanceEvaluationRetry:
		if limit < 0 {
			return 0, ErrInvalidAllowance
		}
		if prior == 0 {
			if reason != "" {
				return 0, ErrInvalidRetryReason
			}
			return 0, nil
		}
		switch reason {
		case RetryReasonExecutionFailure, RetryReasonInvalidOutput:
		case "":
			return 0, ErrRetryReasonRequired
		default:
			return 0, ErrInvalidRetryReason
		}
		ordinal := prior
		if ordinal > limit {
			return 0, &AllowanceExhaustedError{Kind: kind, Limit: limit}
		}
		return ordinal, nil
	}
	return 0, ErrInvalidAllowance
}

var ErrInvalidGateKey = errors.New("invalid evaluation gate key")

// GateKey is the canonical encoding of an evaluation gate, the scope of its
// retries: a JSON array of purpose, task ID, base and candidate head. Purpose is
// task_check (task required) or final_proof or review (no task); commit IDs are
// normalized by NormalizeObjectID, so keys differing only in commit case name one
// gate. Task IDs compare exactly, as in EffectiveEvidence.
func GateKey(key EvidenceKey) (string, error) {
	switch key.Purpose {
	case EvidencePurposeTaskCheck:
		if key.TaskID == "" {
			return "", fmt.Errorf("%w: task_check needs a task", ErrInvalidGateKey)
		}
	case EvidencePurposeFinalProof, EvidencePurposeReview:
		if key.TaskID != "" {
			return "", fmt.Errorf("%w: %s names no task", ErrInvalidGateKey, key.Purpose)
		}
	default:
		return "", fmt.Errorf("%w: purpose %q is not an evaluation gate", ErrInvalidGateKey, key.Purpose)
	}
	if !utf8.ValidString(key.TaskID) {
		return "", fmt.Errorf("%w: task ID is not UTF-8", ErrInvalidGateKey)
	}
	base, ok := NormalizeObjectID(key.BaseCommit)
	if !ok {
		return "", fmt.Errorf("%w: base commit is not an object ID", ErrInvalidGateKey)
	}
	head, ok := NormalizeObjectID(key.CandidateHead)
	if !ok {
		return "", fmt.Errorf("%w: candidate head is not an object ID", ErrInvalidGateKey)
	}
	encoded, err := json.Marshal([]string{string(key.Purpose), key.TaskID, base, head})
	if err != nil {
		return "", err
	}
	return string(encoded), nil
}
