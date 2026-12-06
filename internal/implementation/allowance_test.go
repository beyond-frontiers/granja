package implementation_test

import (
	"errors"
	"strings"
	"testing"

	"granja/internal/implementation"
)

// Allowance numbering transcribed from TASK-006 proposal §3 (D7): planning counts
// every planning/normalization invocation, the first included; evaluation retries
// are per gate key, the first invocation is free and every later one needs a
// retry reason and consumes one retry.
var (
	planningAttempt = implementation.AllowancePlanningAttempt
	evaluationRetry = implementation.AllowanceEvaluationRetry

	executionFailure = implementation.RetryReasonExecutionFailure
	invalidOutput    = implementation.RetryReasonInvalidOutput
	noReason         = implementation.RetryReason("")
)

type allowanceCase struct {
	name   string
	kind   implementation.AllowanceKind
	prior  int64
	reason implementation.RetryReason
	limit  int64
	want   int64 // ordinal of the use row the invocation writes; 0: it consumes nothing
}

func TestAllowancePlanningAttempts(t *testing.T) {
	for _, c := range []allowanceCase{
		{"first invocation is attempt 1", planningAttempt, 0, noReason, 3, 1},
		{"second invocation is attempt 2", planningAttempt, 1, noReason, 3, 2},
		{"last allowed invocation", planningAttempt, 2, noReason, 3, 3},
		{"single allowed invocation", planningAttempt, 0, noReason, 1, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := implementation.NextAllowanceUse(c.kind, c.prior, c.reason, c.limit)
			if err != nil || got != c.want {
				t.Errorf("NextAllowanceUse(%s, %d, %q, %d) = %d, %v; want %d", c.kind, c.prior, c.reason, c.limit, got, err, c.want)
			}
		})
	}
	for _, c := range []allowanceCase{
		{"one past the limit of 3", planningAttempt, 3, noReason, 3, 0},
		{"one past the limit of 1", planningAttempt, 1, noReason, 1, 0},
		{"far past the limit", planningAttempt, 7, noReason, 3, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			requireExhausted(t, c)
		})
	}
}

func TestAllowanceEvaluationRetries(t *testing.T) {
	for _, c := range []allowanceCase{
		{"first invocation of a gate is free", evaluationRetry, 0, noReason, 2, 0},
		{"first invocation is free with no retries allowed", evaluationRetry, 0, noReason, 0, 0},
		{"second invocation is retry 1 (execution failure)", evaluationRetry, 1, executionFailure, 2, 1},
		{"second invocation is retry 1 (invalid output)", evaluationRetry, 1, invalidOutput, 2, 1},
		{"third invocation is retry 2, the last allowed", evaluationRetry, 2, invalidOutput, 2, 2},
		{"single allowed retry", evaluationRetry, 1, executionFailure, 1, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := implementation.NextAllowanceUse(c.kind, c.prior, c.reason, c.limit)
			if err != nil || got != c.want {
				t.Errorf("NextAllowanceUse(%s, %d, %q, %d) = %d, %v; want %d", c.kind, c.prior, c.reason, c.limit, got, err, c.want)
			}
		})
	}
	for _, c := range []allowanceCase{
		{"retry past the limit of 2", evaluationRetry, 3, executionFailure, 2, 0},
		{"retry with no retries allowed", evaluationRetry, 1, invalidOutput, 0, 0},
		{"far past the limit", evaluationRetry, 9, executionFailure, 2, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			requireExhausted(t, c)
		})
	}
}

func requireExhausted(t *testing.T, c allowanceCase) {
	t.Helper()
	got, err := implementation.NextAllowanceUse(c.kind, c.prior, c.reason, c.limit)
	var exhausted *implementation.AllowanceExhaustedError
	if !errors.As(err, &exhausted) {
		t.Fatalf("NextAllowanceUse(%s, %d, %q, %d) = %d, %v; want *AllowanceExhaustedError", c.kind, c.prior, c.reason, c.limit, got, err)
	}
	if got != 0 || exhausted.Kind != c.kind || exhausted.Limit != c.limit {
		t.Errorf("exhausted = %d, %+v; want 0, kind %s limit %d", got, exhausted, c.kind, c.limit)
	}
	if stop := exhausted.Stop(); stop != stopBudgetLimit {
		t.Errorf("exhaustion stop = %+v, want exhaust_budget/budget_limit", stop)
	}
}

// Rejections come before the exhaustion denial and name no stop: a missing or
// invalid reason is caller input, not a spent allowance.
func TestAllowanceRetryReason(t *testing.T) {
	for _, c := range []struct {
		allowanceCase
		want error
	}{
		{allowanceCase{"evaluation retry without a reason", evaluationRetry, 1, noReason, 2, 0}, implementation.ErrRetryReasonRequired},
		{allowanceCase{"exhausted retry without a reason", evaluationRetry, 3, noReason, 2, 0}, implementation.ErrRetryReasonRequired},
		{allowanceCase{"retry after a behavioral mismatch", evaluationRetry, 1, "behavioral_mismatch", 2, 0}, implementation.ErrInvalidRetryReason},
		{allowanceCase{"reason in another case", evaluationRetry, 1, "EXECUTION_FAILURE", 2, 0}, implementation.ErrInvalidRetryReason},
		{allowanceCase{"reason with spaces", evaluationRetry, 1, " invalid_output", 2, 0}, implementation.ErrInvalidRetryReason},
		{allowanceCase{"exhausted retry with an invalid reason", evaluationRetry, 3, "timeout", 2, 0}, implementation.ErrInvalidRetryReason},
		{allowanceCase{"first evaluation invocation is not a retry", evaluationRetry, 0, executionFailure, 2, 0}, implementation.ErrInvalidRetryReason},
		{allowanceCase{"planning takes no retry reason", planningAttempt, 1, executionFailure, 3, 0}, implementation.ErrInvalidRetryReason},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := implementation.NextAllowanceUse(c.kind, c.prior, c.reason, c.limit)
			if !errors.Is(err, c.want) || got != 0 {
				t.Errorf("NextAllowanceUse(%s, %d, %q, %d) = %d, %v; want %v", c.kind, c.prior, c.reason, c.limit, got, err, c.want)
			}
			var exhausted *implementation.AllowanceExhaustedError
			if errors.As(err, &exhausted) {
				t.Errorf("a rejected reason reported exhaustion: %v", err)
			}
		})
	}
}

func TestAllowanceRejectsInvalidInput(t *testing.T) {
	for _, c := range []allowanceCase{
		{"unknown kind", "task_attempt", 0, noReason, 3, 0},
		{"repair kinds belong to TASK-013", "final_repair_round", 0, noReason, 3, 0},
		{"empty kind", "", 0, noReason, 3, 0},
		{"kind in another case", "Planning_Attempt", 0, noReason, 3, 0},
		{"negative prior count", planningAttempt, -1, noReason, 3, 0},
		{"negative prior evaluation count", evaluationRetry, -1, noReason, 2, 0},
		{"planning limit of zero", planningAttempt, 0, noReason, 0, 0},
		{"negative retry limit", evaluationRetry, 0, noReason, -1, 0},
		{"limit above the safe integer", planningAttempt, 0, noReason, maxSafeCents + 1, 0},
		{"retry limit above the safe integer", evaluationRetry, 0, noReason, maxSafeCents + 1, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := implementation.NextAllowanceUse(c.kind, c.prior, c.reason, c.limit)
			if !errors.Is(err, implementation.ErrInvalidAllowance) || got != 0 {
				t.Errorf("NextAllowanceUse(%q, %d, %q, %d) = %d, %v; want ErrInvalidAllowance", c.kind, c.prior, c.reason, c.limit, got, err)
			}
		})
	}
}

func TestAllowanceExhaustedError(t *testing.T) {
	err := &implementation.AllowanceExhaustedError{Kind: planningAttempt, Limit: 3}
	if want := "planning_attempt allowance of 3 is exhausted"; err.Error() != want {
		t.Errorf("Error() = %q, want %q", err.Error(), want)
	}
}

const (
	gateBase      = "0123456789abcdef0123456789abcdef01234567"
	gateHead      = "89abcdef0123456789abcdef0123456789abcdef"
	gateHeadSHA2  = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"
	gateOtherHead = "fedcba9876543210fedcba9876543210fedcba98"
)

func gateKey(purpose implementation.EvidencePurpose, task, base, head string) implementation.EvidenceKey {
	return implementation.EvidenceKey{Purpose: purpose, TaskID: task, BaseCommit: base, CandidateHead: head}
}

func TestAllowanceGateKey(t *testing.T) {
	for _, c := range []struct {
		name string
		key  implementation.EvidenceKey
		want string
	}{
		{"task check", gateKey(implementation.EvidencePurposeTaskCheck, "T1", gateBase, gateHead),
			`["task_check","T1","0123456789abcdef0123456789abcdef01234567","89abcdef0123456789abcdef0123456789abcdef"]`},
		{"task check with upper-case commits", gateKey(implementation.EvidencePurposeTaskCheck, "T1", strings.ToUpper(gateBase), "89ABCdef0123456789abcdef0123456789ABCDEF"),
			`["task_check","T1","0123456789abcdef0123456789abcdef01234567","89abcdef0123456789abcdef0123456789abcdef"]`},
		{"final proof", gateKey(implementation.EvidencePurposeFinalProof, "", gateBase, gateHead),
			`["final_proof","","0123456789abcdef0123456789abcdef01234567","89abcdef0123456789abcdef0123456789abcdef"]`},
		{"review with a SHA-256 head", gateKey(implementation.EvidencePurposeReview, "", gateBase, strings.ToUpper(gateHeadSHA2)),
			`["review","","0123456789abcdef0123456789abcdef01234567","00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"]`},
		{"task ID with separators is encoded, not joined", gateKey(implementation.EvidencePurposeTaskCheck, `T1","x`, gateBase, gateHead),
			`["task_check","T1\",\"x","0123456789abcdef0123456789abcdef01234567","89abcdef0123456789abcdef0123456789abcdef"]`},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := implementation.GateKey(c.key)
			if err != nil || got != c.want {
				t.Errorf("GateKey(%+v) = %q, %v; want %q", c.key, got, err, c.want)
			}
		})
	}
}

// Keys equal under NormalizeObjectID name one gate; every other difference names another.
func TestAllowanceGateKeyIdentity(t *testing.T) {
	mustKey := func(key implementation.EvidenceKey) string {
		t.Helper()
		encoded, err := implementation.GateKey(key)
		if err != nil {
			t.Fatalf("GateKey(%+v): %v", key, err)
		}
		return encoded
	}
	taskCheck := implementation.EvidencePurposeTaskCheck
	base := mustKey(gateKey(taskCheck, "T1", gateBase, gateHead))
	if got := mustKey(gateKey(taskCheck, "T1", strings.ToUpper(gateBase), strings.ToUpper(gateHead))); got != base {
		t.Errorf("commit case changed the gate: %q vs %q", got, base)
	}
	for name, key := range map[string]implementation.EvidenceKey{
		"other task":            gateKey(taskCheck, "T2", gateBase, gateHead),
		"task ID in lower case": gateKey(taskCheck, "t1", gateBase, gateHead),
		"other base":            gateKey(taskCheck, "T1", gateOtherHead, gateHead),
		"other head":            gateKey(taskCheck, "T1", gateBase, gateOtherHead),
		"base and head swapped": gateKey(taskCheck, "T1", gateHead, gateBase),
	} {
		if got := mustKey(key); got == base {
			t.Errorf("%s names the same gate %q", name, got)
		}
	}
	finalProof := mustKey(gateKey(implementation.EvidencePurposeFinalProof, "", gateBase, gateHead))
	review := mustKey(gateKey(implementation.EvidencePurposeReview, "", gateBase, gateHead))
	if finalProof == review {
		t.Errorf("final_proof and review name the same gate %q", review)
	}
}

func TestAllowanceGateKeyRejects(t *testing.T) {
	for name, key := range map[string]implementation.EvidenceKey{
		"integration is not an evaluation gate": gateKey(implementation.EvidencePurposeIntegration, "T1", gateBase, gateHead),
		"ci is not an evaluation gate":          gateKey(implementation.EvidencePurposeCI, "", gateBase, gateHead),
		"empty purpose":                         gateKey("", "", gateBase, gateHead),
		"purpose in another case":               gateKey("TASK_CHECK", "T1", gateBase, gateHead),
		"task check without a task":             gateKey(implementation.EvidencePurposeTaskCheck, "", gateBase, gateHead),
		"final proof naming a task":             gateKey(implementation.EvidencePurposeFinalProof, "T1", gateBase, gateHead),
		"review naming a task":                  gateKey(implementation.EvidencePurposeReview, "T1", gateBase, gateHead),
		"task ID not UTF-8":                     gateKey(implementation.EvidencePurposeTaskCheck, "T\xff", gateBase, gateHead),
		"missing base":                          gateKey(implementation.EvidencePurposeTaskCheck, "T1", "", gateHead),
		"missing head":                          gateKey(implementation.EvidencePurposeFinalProof, "", gateBase, ""),
		"short base":                            gateKey(implementation.EvidencePurposeReview, "", gateBase[:39], gateHead),
		"branch name as head":                   gateKey(implementation.EvidencePurposeReview, "", gateBase, "main"),
		"non-hex head":                          gateKey(implementation.EvidencePurposeTaskCheck, "T1", gateBase, strings.Repeat("g", 40)),
	} {
		got, err := implementation.GateKey(key)
		if !errors.Is(err, implementation.ErrInvalidGateKey) || got != "" {
			t.Errorf("%s: GateKey = %q, %v; want ErrInvalidGateKey", name, got, err)
		}
	}
}
