package implementation_test

import (
	"errors"
	"testing"

	"granja/internal/implementation"
)

// S9 ledger condition (TASK-006 D10): with every evidence prerequisite met, an
// outstanding reservation or an unknown settlement still leaves S9 unmet, named
// as usage_settled. The zero-value ledger facts are a clean ledger.
func TestBudgetSuccessLedgerFacts(t *testing.T) {
	if err := implementation.EvaluateSuccess(satisfiedSuccessFacts()); err != nil {
		t.Fatalf("zero-value ledger facts: %v", err)
	}
	cases := []struct {
		name        string
		outstanding int64
		unknown     bool
		reason      string
	}{
		{"an outstanding reservation", 1, false, "spend ledger has an outstanding reservation (reserved cents: 1)"},
		{"an unknown settlement", 0, true, "spend ledger has a settlement whose charge is unknown"},
		{"an unknown settlement and an outstanding reservation", 7, true, "spend ledger has a settlement whose charge is unknown"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			facts := satisfiedSuccessFacts()
			facts.SpendOutstandingCents, facts.SpendUnknown = c.outstanding, c.unknown
			err := implementation.EvaluateSuccess(facts)
			assertSuccessGuard(t, err, usageSettled)
			var guard *implementation.SuccessGuardError
			if !errors.As(err, &guard) || guard.Reason != c.reason {
				t.Fatalf("reason: got %v; want %q", err, c.reason)
			}
		})
	}
}

// S9 ledger condition (TASK-006 decision 2): a known settlement above its
// reservation leaves S9 unmet, named as usage_settled; the zero value does not.
func TestBudgetSuccessOverspentFact(t *testing.T) {
	facts := satisfiedSuccessFacts()
	if facts.SpendOverspent {
		t.Fatal("satisfied facts start overspent")
	}
	facts.SpendOverspent = true
	err := implementation.EvaluateSuccess(facts)
	assertSuccessGuard(t, err, usageSettled)
	var guard *implementation.SuccessGuardError
	if !errors.As(err, &guard) || guard.Reason != "spend ledger has a known settlement above its reservation" {
		t.Fatalf("reason: got %v", err)
	}
}
