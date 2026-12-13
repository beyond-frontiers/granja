package implementation_test

import (
	"reflect"
	"testing"

	"granja/internal/implementation"
)

func proofListing(targetType implementation.ItemTargetType, id string, outcome implementation.ItemOutcome) implementation.EvidenceItem {
	return implementation.EvidenceItem{TargetType: targetType, TargetID: id, Outcome: outcome}
}

func requiredOutcome(targetType implementation.ItemTargetType, id string, outcome implementation.ItemOutcome, gap string) implementation.RequiredItemOutcome {
	return implementation.RequiredItemOutcome{TargetType: targetType, TargetID: id, Outcome: outcome, Gap: gap}
}

// Every required item (binding items in order, then final checks) gets one
// outcome: Verified only when listed and every listing is verified, Mismatch when
// any listing is mismatch, otherwise Not verified with its gap. The binding list
// is non-empty and every outcome is Verified exactly when FirstUnverifiedItem
// finds nothing, and FirstUnverifiedItem names the first item that is not
// Verified (factory-console plan, Scenario 3).
func TestItemOutcomes(t *testing.T) {
	const (
		scope      = implementation.ItemTargetScope
		decision   = implementation.ItemTargetDecision
		constraint = implementation.ItemTargetConstraint
		check      = implementation.ItemTargetCheck

		verified    = implementation.ItemOutcomeVerified
		mismatch    = implementation.ItemOutcomeMismatch
		notVerified = implementation.ItemOutcomeNotVerified

		noEvidence = "no evidence recorded"
		listedNot  = "proof lists not_verified"
	)
	binding := []implementation.BindingItem{{TargetType: scope, TargetID: "S1"}, {TargetType: decision, TargetID: "D1"},
		{TargetType: constraint, TargetID: "K1"}}
	allListed := []implementation.EvidenceItem{proofListing(scope, "S1", verified), proofListing(decision, "D1", verified),
		proofListing(constraint, "K1", verified), proofListing(check, "FC-1", verified), proofListing(check, "FC-2", verified)}
	allVerified := []implementation.RequiredItemOutcome{requiredOutcome(scope, "S1", verified, ""), requiredOutcome(decision, "D1", verified, ""),
		requiredOutcome(constraint, "K1", verified, ""), requiredOutcome(check, "FC-1", verified, ""), requiredOutcome(check, "FC-2", verified, "")}
	with := func(base []implementation.EvidenceItem, extra ...implementation.EvidenceItem) []implementation.EvidenceItem {
		return append(append([]implementation.EvidenceItem{}, base...), extra...)
	}
	replaced := func(base []implementation.RequiredItemOutcome, index int, outcome implementation.RequiredItemOutcome) []implementation.RequiredItemOutcome {
		out := append([]implementation.RequiredItemOutcome{}, base...)
		out[index] = outcome
		return out
	}

	cases := []struct {
		name        string
		binding     []implementation.BindingItem
		finalChecks []string
		items       []implementation.EvidenceItem
		want        []implementation.RequiredItemOutcome
		wantFirst   string // FirstUnverifiedItem's answer; empty when it finds nothing
	}{
		{name: "all verified", binding: binding, finalChecks: []string{"FC-1", "FC-2"}, items: allListed,
			want: allVerified},
		{name: "binding items verified, one final check not listed", binding: binding, finalChecks: []string{"FC-1", "FC-2"},
			items: allListed[:4],
			want:  replaced(allVerified, 4, requiredOutcome(check, "FC-2", notVerified, noEvidence)), wantFirst: `check "FC-2"`},
		{name: "no binding items", binding: nil, finalChecks: []string{"FC-1", "FC-2"}, items: allListed,
			want: nil, wantFirst: "the binding items (none are known)"},
		{name: "listed verified and mismatch", binding: binding, finalChecks: []string{"FC-1", "FC-2"},
			items: with(allListed, proofListing(decision, "D1", mismatch)),
			want:  replaced(allVerified, 1, requiredOutcome(decision, "D1", mismatch, "")), wantFirst: `decision "D1"`},
		{name: "listed mismatch and then verified", binding: binding, finalChecks: []string{"FC-1", "FC-2"},
			items: with([]implementation.EvidenceItem{proofListing(constraint, "K1", mismatch)}, allListed...),
			want:  replaced(allVerified, 2, requiredOutcome(constraint, "K1", mismatch, "")), wantFirst: `constraint "K1"`},
		{name: "listed verified and not_verified", binding: binding, finalChecks: []string{"FC-1", "FC-2"},
			items: with(allListed, proofListing(scope, "S1", notVerified)),
			want:  replaced(allVerified, 0, requiredOutcome(scope, "S1", notVerified, listedNot)), wantFirst: `scope "S1"`},
		{name: "listed not_verified only", binding: binding, finalChecks: []string{"FC-1", "FC-2"},
			items: with(allListed[1:], proofListing(scope, "S1", notVerified)),
			want:  replaced(allVerified, 0, requiredOutcome(scope, "S1", notVerified, listedNot)), wantFirst: `scope "S1"`},
		{name: "listed not_verified and mismatch", binding: binding, finalChecks: []string{"FC-1", "FC-2"},
			items: with(allListed[:4], proofListing(check, "FC-2", notVerified), proofListing(check, "FC-2", mismatch)),
			want:  replaced(allVerified, 4, requiredOutcome(check, "FC-2", mismatch, "")), wantFirst: `check "FC-2"`},
		{name: "not-listed binding item", binding: binding, finalChecks: []string{"FC-1", "FC-2"},
			items: with(allListed[:1], allListed[2:]...),
			want:  replaced(allVerified, 1, requiredOutcome(decision, "D1", notVerified, noEvidence)), wantFirst: `decision "D1"`},
		{name: "verified under another target type", binding: binding, finalChecks: []string{"FC-1", "FC-2"},
			items: with(allListed[1:], proofListing(decision, "S1", verified)),
			want:  replaced(allVerified, 0, requiredOutcome(scope, "S1", notVerified, noEvidence)), wantFirst: `scope "S1"`},
		{name: "no final checks", binding: binding, finalChecks: nil, items: allListed[:3],
			want: allVerified[:3]},
		{name: "scenario 3: D1 verified, D2 mismatch, S1 not listed",
			binding: []implementation.BindingItem{{TargetType: scope, TargetID: "S1"}, {TargetType: decision, TargetID: "D1"},
				{TargetType: decision, TargetID: "D2"}},
			items: []implementation.EvidenceItem{proofListing(decision, "D1", verified), proofListing(decision, "D2", mismatch)},
			want: []implementation.RequiredItemOutcome{requiredOutcome(scope, "S1", notVerified, noEvidence),
				requiredOutcome(decision, "D1", verified, ""), requiredOutcome(decision, "D2", mismatch, "")},
			wantFirst: `scope "S1"`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			proof := implementation.Evidence{Items: c.items}
			got := implementation.RequiredItemOutcomes(proof, c.binding, c.finalChecks)
			if !reflect.DeepEqual(got, c.want) {
				t.Fatalf("outcomes\n got %+v\nwant %+v", got, c.want)
			}

			missing, found := implementation.FirstUnverifiedItem(proof, c.binding, c.finalChecks)
			if found != (c.wantFirst != "") || missing != c.wantFirst {
				t.Fatalf("FirstUnverifiedItem = %q, %v; want %q", missing, found, c.wantFirst)
			}
			allVerified := len(c.binding) > 0
			for _, outcome := range got {
				allVerified = allVerified && outcome.Outcome == verified
			}
			if allVerified == found {
				t.Fatalf("invariant: binding items known and all outcomes verified = %v, but FirstUnverifiedItem found = %v", allVerified, found)
			}
		})
	}
}
