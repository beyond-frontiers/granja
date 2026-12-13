package implementation

import "slices"

// The gaps of a required item that is not verified and has no mismatch.
const (
	gapNoEvidence        = "no evidence recorded"
	gapListedNotVerified = "proof lists not_verified"
)

// RequiredItemOutcome is one required item's outcome in a final proof. Gap says
// why an item is not verified; it is empty for a verified or mismatched item.
type RequiredItemOutcome struct {
	TargetType ItemTargetType
	TargetID   string
	Outcome    ItemOutcome
	Gap        string
}

type itemTarget struct {
	targetType ItemTargetType
	id         string
}

// RequiredItemOutcomes returns an outcome for every item S4 and C12 require of
// the proof, in FirstUnverifiedItem's order: the binding items, then the final
// checks. An item is verified only when the proof lists it and every listing is
// verified, mismatched when any listing is a mismatch, and otherwise not
// verified. An empty binding list returns no outcomes: the binding items are not
// known, so there is no list to report on.
func RequiredItemOutcomes(proof Evidence, bindingItems []BindingItem, finalCheckIDs []string) []RequiredItemOutcome {
	if len(bindingItems) == 0 {
		return nil
	}
	listings := make(map[itemTarget][]ItemOutcome)
	for _, item := range proof.Items {
		target := itemTarget{item.TargetType, item.TargetID}
		listings[target] = append(listings[target], item.Outcome)
	}
	required := make([]itemTarget, 0, len(bindingItems)+len(finalCheckIDs))
	for _, item := range bindingItems {
		required = append(required, itemTarget{item.TargetType, item.TargetID})
	}
	for _, id := range finalCheckIDs {
		required = append(required, itemTarget{ItemTargetCheck, id})
	}
	outcomes := make([]RequiredItemOutcome, 0, len(required))
	for _, target := range required {
		outcome, gap := requiredItemOutcome(listings[target])
		outcomes = append(outcomes, RequiredItemOutcome{TargetType: target.targetType, TargetID: target.id, Outcome: outcome, Gap: gap})
	}
	return outcomes
}

// requiredItemOutcome applies the per-item rule to the outcomes a proof lists for
// one target. A stored proof lists a target at most once; for several listings
// any listing other than verified prevents Verified, as S4 always required.
func requiredItemOutcome(listed []ItemOutcome) (ItemOutcome, string) {
	switch {
	case len(listed) == 0:
		return ItemOutcomeNotVerified, gapNoEvidence
	case slices.Contains(listed, ItemOutcomeMismatch):
		return ItemOutcomeMismatch, ""
	case slices.ContainsFunc(listed, func(outcome ItemOutcome) bool { return outcome != ItemOutcomeVerified }):
		return ItemOutcomeNotVerified, gapListedNotVerified
	default:
		return ItemOutcomeVerified, ""
	}
}
