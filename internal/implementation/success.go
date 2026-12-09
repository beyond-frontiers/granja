package implementation

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"
)

type SpecStatus string

const (
	SpecStatusPending SpecStatus = "pending"
	SpecStatusReady   SpecStatus = "ready"
	SpecStatusBlocked SpecStatus = "blocked"
)

type PlanOrigin string

const (
	PlanOriginPending   PlanOrigin = "pending"
	PlanOriginSupplied  PlanOrigin = "supplied"
	PlanOriginGenerated PlanOrigin = "generated"
)

// EvidencePurpose names what a piece of evidence attests.
type EvidencePurpose string

const (
	EvidencePurposeSpecification             EvidencePurpose = "specification"
	EvidencePurposePlan                      EvidencePurpose = "plan"
	EvidencePurposeTaskCheck                 EvidencePurpose = "task_check"
	EvidencePurposeIntegration               EvidencePurpose = "integration"
	EvidencePurposeFinalProof                EvidencePurpose = "final_proof"
	EvidencePurposeReview                    EvidencePurpose = "review"
	EvidencePurposePullRequest               EvidencePurpose = "pull_request"
	EvidencePurposeCI                        EvidencePurpose = "ci"
	EvidencePurposePublicationReconciliation EvidencePurpose = "publication_reconciliation"
	EvidencePurposeUsageSettlement           EvidencePurpose = "usage_settlement"
)

type EvidenceResult string

const (
	EvidenceResultPass        EvidenceResult = "pass"
	EvidenceResultFail        EvidenceResult = "fail"
	EvidenceResultUnavailable EvidenceResult = "unavailable"
)

type ItemTargetType string

const (
	ItemTargetScope      ItemTargetType = "scope"
	ItemTargetDecision   ItemTargetType = "decision"
	ItemTargetConstraint ItemTargetType = "constraint"
	ItemTargetCheck      ItemTargetType = "check"
)

type ItemOutcome string

const (
	ItemOutcomeVerified    ItemOutcome = "verified"
	ItemOutcomeMismatch    ItemOutcome = "mismatch"
	ItemOutcomeNotVerified ItemOutcome = "not_verified"
)

// BindingItem is a scope, decision or constraint item of the stored brief.
type BindingItem struct {
	TargetType ItemTargetType
	TargetID   string
}

type EvidenceItem struct {
	TargetType ItemTargetType
	TargetID   string
	Outcome    ItemOutcome
}

// Evidence is one persisted evidence row. TaskID is set only for task-scoped
// evidence; BaseCommit and CandidateHead are empty for purposes that carry none.
// Detail is the row's purpose-specific JSON object.
type Evidence struct {
	RunID           string
	Purpose         EvidencePurpose
	TaskID          string
	BaseCommit      string
	CandidateHead   string
	Result          EvidenceResult
	Detail          []byte
	Items           []EvidenceItem
	RecordedVersion int64
}

// AttemptFact is one attempt of the run. EndedVersion is 0 while it has not ended.
type AttemptFact struct {
	State        AttemptState
	EndedVersion int64
}

// SuccessFacts are the persisted facts final success is decided on. The caller
// loads them inside the committing transaction, never from caller-supplied input.
// BindingItems come from the stored brief and FinalCheckIDs from the stored plan.
// Evidence may include other runs' rows; only RunID's rows are considered.
// SpendOutstandingCents, SpendUnknown and SpendOverspent come from the run's
// spend ledger: the cents reserved by calls not yet settled, whether any settled
// call's charge is unknown, and whether any known settlement observed more than
// its reservation. Their zero values are a clean ledger. ActiveClaims and
// UnresolvedEffects come from the run's dispatch rows (TASK-007 D8): its active
// invocation claims and its intended or dispatched effects. Their zero values
// pass.
type SuccessFacts struct {
	RunID         string
	SpecStatus    SpecStatus
	PlanOrigin    PlanOrigin
	BaseCommit    string
	CandidateHead string
	TaskStates    []TaskState
	BindingItems  []BindingItem
	FinalCheckIDs []string
	Attempts      []AttemptFact
	Evidence      []Evidence

	SpendOutstandingCents int64
	SpendUnknown          bool
	SpendOverspent        bool

	ActiveClaims      int
	UnresolvedEffects int
}

// SuccessPrerequisite names one success condition (S1–S10).
type SuccessPrerequisite string

const (
	SuccessReadySpecification    SuccessPrerequisite = "ready_specification"    // S1
	SuccessReadyPlan             SuccessPrerequisite = "ready_plan"             // S2
	SuccessTasksDone             SuccessPrerequisite = "tasks_done"             // S3
	SuccessBindingItemsVerified  SuccessPrerequisite = "binding_items_verified" // S4
	SuccessFreshReview           SuccessPrerequisite = "fresh_review"           // S5
	SuccessFinalProof            SuccessPrerequisite = "final_proof"            // S6
	SuccessReviewedPRDelivery    SuccessPrerequisite = "reviewed_pr_delivery"   // S7
	SuccessNoWriteAuthority      SuccessPrerequisite = "no_write_authority"     // S8
	SuccessUsageSettled          SuccessPrerequisite = "usage_settled"          // S9
	SuccessPublicationReconciled SuccessPrerequisite = "publication_reconciled" // S10
)

var ErrSuccessGuard = errors.New("success prerequisite not met")

// SuccessGuardError names the first unmet success prerequisite. It unwraps to ErrSuccessGuard.
type SuccessGuardError struct {
	Prerequisite SuccessPrerequisite
	Reason       string
}

func (e *SuccessGuardError) Error() string {
	return fmt.Sprintf("success prerequisite %s not met: %s", e.Prerequisite, e.Reason)
}

func (e *SuccessGuardError) Unwrap() error { return ErrSuccessGuard }

func unmet(prerequisite SuccessPrerequisite, reason string, args ...any) error {
	return &SuccessGuardError{Prerequisite: prerequisite, Reason: fmt.Sprintf(reason, args...)}
}

// EvaluateSuccess decides whether a run may succeed. Evidence counts only when it
// is the effective row (see effectiveEvidence) for the run's base and current head.
// S6 is checked before S4 because S4 reads the same final-proof row, so a missing
// or non-passing proof is reported as S6.
func EvaluateSuccess(facts SuccessFacts) error {
	if facts.SpecStatus != SpecStatusReady {
		return unmet(SuccessReadySpecification, "specification status is %q", facts.SpecStatus)
	}

	base, ok := NormalizeObjectID(facts.BaseCommit)
	if !ok {
		return unmet(SuccessReadyPlan, "run has no full base commit")
	}
	if facts.PlanOrigin != PlanOriginSupplied && facts.PlanOrigin != PlanOriginGenerated {
		return unmet(SuccessReadyPlan, "plan origin is %q", facts.PlanOrigin)
	}
	if !passed(facts.effectiveEvidence(EvidencePurposePlan, base, "")) {
		return unmet(SuccessReadyPlan, "no passing plan evidence for the run base")
	}

	if len(facts.TaskStates) == 0 {
		return unmet(SuccessTasksDone, "run has no tasks")
	}
	for _, state := range facts.TaskStates {
		if state != TaskStateDone {
			return unmet(SuccessTasksDone, "a task is %q", state)
		}
	}

	head, ok := NormalizeObjectID(facts.CandidateHead)
	if !ok {
		return unmet(SuccessFinalProof, "run has no full candidate head")
	}
	proof, found := facts.effectiveEvidence(EvidencePurposeFinalProof, base, head)
	if !passed(proof, found) {
		return unmet(SuccessFinalProof, "no passing final proof for the current head")
	}
	if missing, found := firstUnverified(proof, facts.BindingItems, facts.FinalCheckIDs); found {
		return unmet(SuccessBindingItemsVerified, "final proof does not verify %s", missing)
	}

	if !passed(facts.effectiveEvidence(EvidencePurposeReview, base, head)) {
		return unmet(SuccessFreshReview, "no passing review for the current head")
	}

	pullRequest, found := facts.effectiveEvidence(EvidencePurposePullRequest, base, head)
	if !passed(pullRequest, found) {
		return unmet(SuccessReviewedPRDelivery, "no passing pull request for the run base and current head")
	}
	ci, found := facts.effectiveEvidence(EvidencePurposeCI, base, head)
	if !passed(ci, found) {
		return unmet(SuccessReviewedPRDelivery, "no passing CI evidence for the current head")
	}
	if requiredCI := detailString(ci.Detail, "required_ci"); requiredCI != "passed" && requiredCI != "not_required_by_policy" {
		return unmet(SuccessReviewedPRDelivery, "required_ci is %q", requiredCI)
	}

	for _, attempt := range facts.Attempts {
		if attempt.State == AttemptStateActive || attempt.State == AttemptStateReported {
			return unmet(SuccessNoWriteAuthority, "an attempt is %q", attempt.State)
		}
	}
	if facts.ActiveClaims != 0 {
		return unmet(SuccessNoWriteAuthority, "active invocation claims: %d", facts.ActiveClaims)
	}
	if facts.UnresolvedEffects != 0 {
		return unmet(SuccessNoWriteAuthority, "intended or dispatched effects: %d", facts.UnresolvedEffects)
	}

	usage, found := facts.effectiveEvidence(EvidencePurposeUsageSettlement, "", "")
	if !passed(usage, found) {
		return unmet(SuccessUsageSettled, "no passing usage settlement")
	}
	if accounting := detailString(usage.Detail, "accounting"); accounting != "known" {
		return unmet(SuccessUsageSettled, "usage accounting is %q", accounting)
	}
	if !zeroReservation(usage.Detail) {
		return unmet(SuccessUsageSettled, "usage settlement does not record reserved=0")
	}
	if lastEnded := lastAttemptEnd(facts.Attempts); usage.RecordedVersion <= lastEnded {
		return unmet(SuccessUsageSettled, "usage settled at version %d, not after the last attempt ended at %d", usage.RecordedVersion, lastEnded)
	}
	// The usage row may be stale or hand-recorded; S9 also needs a clean ledger (TASK-006 D10).
	if facts.SpendUnknown {
		return unmet(SuccessUsageSettled, "spend ledger has a settlement whose charge is unknown")
	}
	if facts.SpendOverspent {
		return unmet(SuccessUsageSettled, "spend ledger has a known settlement above its reservation")
	}
	if facts.SpendOutstandingCents != 0 {
		return unmet(SuccessUsageSettled, "spend ledger has an outstanding reservation (reserved cents: %d)", facts.SpendOutstandingCents)
	}

	reconciliation, found := facts.effectiveEvidence(EvidencePurposePublicationReconciliation, base, head)
	if !passed(reconciliation, found) {
		return unmet(SuccessPublicationReconciled, "no passing publication reconciliation for the current head")
	}
	if reconciliation.RecordedVersion <= pullRequest.RecordedVersion {
		return unmet(SuccessPublicationReconciled, "reconciliation at version %d is not after the pull request at %d", reconciliation.RecordedVersion, pullRequest.RecordedVersion)
	}
	return nil
}

// effectiveEvidence applies EffectiveEvidence to the run's run-level rows.
func (facts SuccessFacts) effectiveEvidence(purpose EvidencePurpose, base, head string) (Evidence, bool) {
	return EffectiveEvidence(facts.Evidence, facts.RunID, EvidenceKey{Purpose: purpose, BaseCommit: base, CandidateHead: head})
}

// EvidenceKey is what an evidence row is bound to: its purpose, its task (empty for
// run-level evidence), and the base and candidate head (empty where the purpose
// carries none).
type EvidenceKey struct {
	Purpose       EvidencePurpose
	TaskID        string
	BaseCommit    string
	CandidateHead string
}

// EffectiveEvidence is the effective-evidence rule every consumer uses (proposal
// §3): among runID's rows bound to exactly key, the row recorded last. A later row
// supersedes an earlier one on the same key, so an earlier pass cannot outlive a
// later failure; rows of other runs or on other keys never count. Commit IDs are
// compared without regard to case; task IDs exactly.
func EffectiveEvidence(rows []Evidence, runID string, key EvidenceKey) (Evidence, bool) {
	var effective Evidence
	found := false
	if runID == "" {
		return effective, false
	}
	base, head := strings.ToLower(key.BaseCommit), strings.ToLower(key.CandidateHead)
	for _, row := range rows {
		if row.RunID != runID || row.Purpose != key.Purpose || row.TaskID != key.TaskID ||
			strings.ToLower(row.BaseCommit) != base || strings.ToLower(row.CandidateHead) != head {
			continue
		}
		if !found || row.RecordedVersion > effective.RecordedVersion {
			effective, found = row, true
		}
	}
	return effective, found
}

func passed(row Evidence, found bool) bool {
	return found && row.Result == EvidenceResultPass
}

// FirstUnverifiedItem is S4's item rule for one final proof: the first binding
// item or final check the proof does not list as verified (C12 applies it too).
func FirstUnverifiedItem(proof Evidence, bindingItems []BindingItem, finalCheckIDs []string) (string, bool) {
	return firstUnverified(proof, bindingItems, finalCheckIDs)
}

type itemTarget struct {
	targetType ItemTargetType
	id         string
}

// firstUnverified reports the first binding item or final check that the proof
// does not list as verified. An item also listed with another outcome is not
// verified. A run always has scope items, so an empty binding list is unverified.
func firstUnverified(proof Evidence, bindingItems []BindingItem, finalCheckIDs []string) (string, bool) {
	if len(bindingItems) == 0 {
		return "the binding items (none are known)", true
	}
	verified, contradicted := make(map[itemTarget]bool), make(map[itemTarget]bool)
	for _, item := range proof.Items {
		target := itemTarget{item.TargetType, item.TargetID}
		if item.Outcome == ItemOutcomeVerified {
			verified[target] = true
		} else {
			contradicted[target] = true
		}
	}
	required := make([]itemTarget, 0, len(bindingItems)+len(finalCheckIDs))
	for _, item := range bindingItems {
		required = append(required, itemTarget{item.TargetType, item.TargetID})
	}
	for _, id := range finalCheckIDs {
		required = append(required, itemTarget{ItemTargetCheck, id})
	}
	for _, target := range required {
		if !verified[target] || contradicted[target] {
			return fmt.Sprintf("%s %q", target.targetType, target.id), true
		}
	}
	return "", false
}

func lastAttemptEnd(attempts []AttemptFact) int64 {
	var last int64
	for _, attempt := range attempts {
		last = max(last, attempt.EndedVersion)
	}
	return last
}

func zeroReservation(detail []byte) bool {
	reserved, ok := detailInteger(detail, "reserved")
	return ok && reserved == 0
}

// detailInteger returns an integer member of evidence detail; false when the member
// is missing or not a JSON integer.
func detailInteger(detail []byte, name string) (int64, bool) {
	raw, ok := detailMember(detail, name)
	if !ok {
		return 0, false
	}
	value, err := strconv.ParseInt(string(raw), 10, 64)
	return value, err == nil
}

// detailString returns a string member of evidence detail, or "" when the member
// is missing, null or not a string.
func detailString(detail []byte, name string) string {
	value, _ := detailStringMember(detail, name)
	return value
}

// detailStringMember returns a string member of evidence detail; false when the
// member is missing, null or not a string.
func detailStringMember(detail []byte, name string) (string, bool) {
	raw, ok := detailMember(detail, name)
	if !ok {
		return "", false
	}
	var value any
	if json.Unmarshal(raw, &value) != nil {
		return "", false
	}
	text, ok := value.(string)
	return text, ok
}

// detailMember returns one top-level member of an evidence detail object, matched
// by exact name. Detail that is not one JSON object, or that repeats any member,
// yields nothing, so a requirement read from it fails closed.
func detailMember(detail []byte, name string) (json.RawMessage, bool) {
	members, ok := detailMembers(detail)
	if !ok {
		return nil, false
	}
	member, found := members[name]
	return member, found
}

// detailMembers splits evidence detail into its top-level members. It fails for
// detail that is not exactly one UTF-8 JSON object or that repeats a member name.
func detailMembers(detail []byte) (map[string]json.RawMessage, bool) {
	if !utf8.Valid(detail) || !json.Valid(detail) {
		return nil, false
	}
	decoder := json.NewDecoder(bytes.NewReader(detail))
	if token, err := decoder.Token(); err != nil || token != json.Delim('{') {
		return nil, false
	}
	members := make(map[string]json.RawMessage)
	for decoder.More() {
		key, err := decoder.Token()
		if err != nil {
			return nil, false
		}
		var value json.RawMessage
		if err := decoder.Decode(&value); err != nil {
			return nil, false
		}
		name := key.(string)
		if _, repeated := members[name]; repeated {
			return nil, false
		}
		members[name] = value
	}
	return members, true
}
