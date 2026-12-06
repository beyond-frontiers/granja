package implementation_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"granja/internal/implementation"
)

// Amounts and decisions transcribed from TASK-006 proposal §2 (D1–D4, D6). They are
// literals, not read from the implementation.
const maxSafeCents int64 = 9007199254740991

var (
	stopBudgetLimit    = implementation.RunStopCause{Event: implementation.RunEventExhaustBudget, Code: implementation.StopBudgetLimit}
	stopUnsafeRecovery = implementation.RunStopCause{Event: implementation.RunEventBlock, Code: implementation.StopUnsafeRecovery}
	noStop             = implementation.RunStopCause{}
)

func cents(value int64) *int64 { return &value }

func reservedSpend(reservedCents int64) implementation.SpendRecord {
	return implementation.SpendRecord{ReservedCents: reservedCents, State: implementation.SpendStateReserved}
}

func knownSpend(reservedCents, observedCents int64) implementation.SpendRecord {
	return implementation.SpendRecord{ReservedCents: reservedCents, State: implementation.SpendStateSettledKnown, ObservedCents: cents(observedCents)}
}

func unknownSpend(reservedCents int64) implementation.SpendRecord {
	return implementation.SpendRecord{ReservedCents: reservedCents, State: implementation.SpendStateSettledUnknown}
}

func ledger(records ...implementation.SpendRecord) []implementation.SpendRecord { return records }

func formatCents(value *int64) string {
	if value == nil {
		return "null"
	}
	return fmt.Sprint(*value)
}

func formatUsage(u implementation.UsageFacts) string {
	return fmt.Sprintf("{accounting=%s cost=%s reserved=%d bound_violated=%v}", u.Accounting, formatCents(u.ModelCostCents), u.ReservedCents, u.BoundViolated)
}

func sameUsage(a, b implementation.UsageFacts) bool {
	return formatUsage(a) == formatUsage(b)
}

func knownUsage(cost, reserved int64) implementation.UsageFacts {
	return implementation.UsageFacts{Accounting: implementation.UsageAccountingKnown, ModelCostCents: cents(cost), ReservedCents: reserved}
}

func unknownUsage(reserved int64) implementation.UsageFacts {
	return implementation.UsageFacts{Accounting: implementation.UsageAccountingUnknown, ReservedCents: reserved}
}

func violated(u implementation.UsageFacts) implementation.UsageFacts {
	u.BoundViolated = true
	return u
}

func TestBudgetSummarizeUsage(t *testing.T) {
	for _, c := range []struct {
		name     string
		ledger   []implementation.SpendRecord
		terminal bool
		want     implementation.UsageFacts
	}{
		{"empty ledger", nil, false, knownUsage(0, 0)},
		{"empty ledger of a terminal run", nil, true, knownUsage(0, 0)},
		{"one outstanding reservation", ledger(reservedSpend(60)), false, knownUsage(0, 60)},
		{"terminal run with an outstanding reservation reads unknown", ledger(reservedSpend(60)), true, unknownUsage(60)},
		{"terminal run with settled and outstanding rows reads unknown", ledger(knownSpend(60, 40), reservedSpend(30)), true, unknownUsage(30)},
		{"terminal run with known rows only stays known", ledger(knownSpend(60, 40), knownSpend(20, 20)), true, knownUsage(60, 0)},
		{"settled known at the reservation", ledger(knownSpend(60, 60)), false, knownUsage(60, 0)},
		{"settled known zero is a known zero", ledger(knownSpend(60, 0)), false, knownUsage(0, 0)},
		{"observed and reserved kept separate", ledger(knownSpend(60, 40), reservedSpend(30)), false, knownUsage(40, 30)},
		{"several settled and outstanding rows", ledger(knownSpend(60, 40), knownSpend(10, 7), reservedSpend(30), reservedSpend(5)), false, knownUsage(47, 35)},
		{"settled unknown", ledger(unknownSpend(60)), false, unknownUsage(0)},
		{"settled unknown beside known rows is unknown, never their sum", ledger(knownSpend(60, 40), unknownSpend(60)), false, unknownUsage(0)},
		{"settled unknown beside an outstanding row", ledger(unknownSpend(60), reservedSpend(25)), false, unknownUsage(25)},
		{"settled unknown of a terminal run", ledger(unknownSpend(60)), true, unknownUsage(0)},
		{"overage counted as reported, not capped", ledger(knownSpend(60, 75)), false, violated(knownUsage(75, 0))},
		{"overage beside other rows", ledger(knownSpend(60, 75), knownSpend(20, 10), reservedSpend(5)), false, violated(knownUsage(85, 5))},
		{"overage beside an unknown row", ledger(knownSpend(60, 75), unknownSpend(10)), false, violated(unknownUsage(0))},
		{"observed one cent over the reservation", ledger(knownSpend(60, 61)), false, violated(knownUsage(61, 0))},
		{"largest amounts", ledger(knownSpend(maxSafeCents, maxSafeCents)), false, knownUsage(maxSafeCents, 0)},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := implementation.SummarizeUsage(c.ledger, c.terminal)
			if err != nil {
				t.Fatalf("SummarizeUsage: %v", err)
			}
			if !sameUsage(got, c.want) {
				t.Errorf("SummarizeUsage = %s, want %s", formatUsage(got), formatUsage(c.want))
			}
		})
	}
}

// Unknown is never reported as zero: the cost pointer is nil, not a pointer to 0.
func TestBudgetSummarizeUsageUnknownIsNeverZero(t *testing.T) {
	for _, c := range []struct {
		name     string
		ledger   []implementation.SpendRecord
		terminal bool
	}{
		{"settled unknown", ledger(unknownSpend(60)), false},
		{"settled unknown beside a known zero", ledger(knownSpend(60, 0), unknownSpend(60)), false},
		{"terminal with an outstanding reservation", ledger(reservedSpend(60)), true},
	} {
		got, err := implementation.SummarizeUsage(c.ledger, c.terminal)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if got.Accounting != implementation.UsageAccountingUnknown || got.ModelCostCents != nil {
			t.Errorf("%s: accounting %q cost %s; want unknown and null", c.name, got.Accounting, formatCents(got.ModelCostCents))
		}
	}
}

func TestBudgetSummarizeUsageRejectsMalformedLedger(t *testing.T) {
	for _, c := range []struct {
		name   string
		ledger []implementation.SpendRecord
		index  int // -1: the totals, not one record
	}{
		{"reservation of zero", ledger(reservedSpend(0)), 0},
		{"negative reservation", ledger(knownSpend(60, 60), reservedSpend(-1)), 1},
		{"reservation above the safe integer", ledger(reservedSpend(maxSafeCents + 1)), 0},
		{"empty state", ledger(implementation.SpendRecord{ReservedCents: 60}), 0},
		{"unknown state", ledger(implementation.SpendRecord{ReservedCents: 60, State: "released"}), 0},
		{"state in another case", ledger(implementation.SpendRecord{ReservedCents: 60, State: "Reserved"}), 0},
		{"settled known without an observed amount", ledger(implementation.SpendRecord{ReservedCents: 60, State: implementation.SpendStateSettledKnown}), 0},
		{"negative observed amount", ledger(knownSpend(60, -1)), 0},
		{"observed amount above the safe integer", ledger(knownSpend(60, maxSafeCents+1)), 0},
		{"outstanding reservation with an observed amount", ledger(implementation.SpendRecord{ReservedCents: 60, State: implementation.SpendStateReserved, ObservedCents: cents(10)}), 0},
		{"unknown settlement stored as zero", ledger(implementation.SpendRecord{ReservedCents: 60, State: implementation.SpendStateSettledUnknown, ObservedCents: cents(0)}), 0},
		{"settled total overflows the safe integer", ledger(knownSpend(maxSafeCents, maxSafeCents), knownSpend(1, 1)), -1},
		{"outstanding total overflows the safe integer", ledger(reservedSpend(maxSafeCents), reservedSpend(1)), -1},
	} {
		t.Run(c.name, func(t *testing.T) {
			for _, terminal := range []bool{false, true} {
				got, err := implementation.SummarizeUsage(c.ledger, terminal)
				var ledgerErr *implementation.SpendLedgerError
				if !errors.As(err, &ledgerErr) {
					t.Fatalf("terminal=%v: SummarizeUsage = %s, %v; want *SpendLedgerError", terminal, formatUsage(got), err)
				}
				if ledgerErr.Index != c.index {
					t.Errorf("terminal=%v: error names record %d, want %d (%v)", terminal, ledgerErr.Index, c.index, err)
				}
			}
		})
	}
}

type spendCase struct {
	name     string
	limit    int64
	ledger   []implementation.SpendRecord
	max      int64
	verdict  implementation.SpendVerdict
	reason   implementation.SpendDenialReason
	stop     implementation.RunStopCause
	usage    implementation.UsageFacts
	stateSet string // which ledger states the case covers, for the decision × state table
}

var (
	grant = implementation.SpendGrant
	hard  = implementation.SpendHardDenial
	soft  = implementation.SpendSoftDenial

	reasonNone        = implementation.SpendDenialReason("")
	reasonLimit       = implementation.SpendDenialLimit
	reasonUnknown     = implementation.SpendDenialAccountingUnknown
	reasonViolation   = implementation.SpendDenialBoundViolated
	reasonOutstanding = implementation.SpendDenialOutstanding
)

// Every decision kind against every ledger state (D1, D3, D4): grant, hard (cannot
// fit), hard (unknown), hard (bound violated) and soft, each over an empty ledger and
// ledgers holding reserved, settled_known and settled_unknown rows where the
// decision is reachable from them.
var spendCases = []spendCase{
	// Grants. Equality grants: a reservation that exactly fills the limit proceeds.
	{"grant on an empty ledger", 100, nil, 60, grant, reasonNone, noStop, knownUsage(0, 0), "empty"},
	{"exact fill on an empty ledger", 100, nil, 100, grant, reasonNone, noStop, knownUsage(0, 0), "empty"},
	{"grant beside an outstanding reservation", 100, ledger(reservedSpend(30)), 60, grant, reasonNone, noStop, knownUsage(0, 30), "reserved"},
	{"exact fill beside an outstanding reservation", 100, ledger(reservedSpend(40)), 60, grant, reasonNone, noStop, knownUsage(0, 40), "reserved"},
	{"grant after a known settlement", 100, ledger(knownSpend(60, 30)), 60, grant, reasonNone, noStop, knownUsage(30, 0), "settled_known"},
	{"exact fill after a known settlement", 100, ledger(knownSpend(60, 40)), 60, grant, reasonNone, noStop, knownUsage(40, 0), "settled_known"},
	{"exact fill with settled and outstanding rows", 100, ledger(knownSpend(30, 30), reservedSpend(10)), 60, grant, reasonNone, noStop, knownUsage(30, 10), "settled_known+reserved"},
	{"a known zero settlement frees its reservation", 100, ledger(knownSpend(50, 0)), 100, grant, reasonNone, noStop, knownUsage(0, 0), "settled_known"},
	{"exact fill at the largest limit", maxSafeCents, nil, maxSafeCents, grant, reasonNone, noStop, knownUsage(0, 0), "empty"},

	// Hard: settled + M > L. No future settlement can help; the run stops exhaust_budget/budget_limit.
	{"one cent over on an empty ledger", 100, nil, 101, hard, reasonLimit, stopBudgetLimit, knownUsage(0, 0), "empty"},
	{"exhaustion: 60 settled, 60 more asked of 100", 100, ledger(knownSpend(60, 60)), 60, hard, reasonLimit, stopBudgetLimit, knownUsage(60, 0), "settled_known"},
	{"one cent over after a known settlement", 100, ledger(knownSpend(60, 41)), 60, hard, reasonLimit, stopBudgetLimit, knownUsage(41, 0), "settled_known"},
	{"cannot fit even if the outstanding call settles at zero", 100, ledger(knownSpend(50, 50), reservedSpend(10)), 51, hard, reasonLimit, stopBudgetLimit, knownUsage(50, 10), "settled_known+reserved"},
	{"largest request over a small limit", 100, nil, maxSafeCents, hard, reasonLimit, stopBudgetLimit, knownUsage(0, 0), "empty"},

	// Soft: settled + M ≤ L < settled + outstanding + M. Changes nothing, names no stop.
	{"soft beside an outstanding reservation", 100, ledger(reservedSpend(60)), 60, soft, reasonOutstanding, noStop, knownUsage(0, 60), "reserved"},
	{"soft one cent over with outstanding", 100, ledger(reservedSpend(41)), 60, soft, reasonOutstanding, noStop, knownUsage(0, 41), "reserved"},
	{"soft when settled plus the request exactly fills the limit", 100, ledger(knownSpend(40, 40), reservedSpend(50)), 60, soft, reasonOutstanding, noStop, knownUsage(40, 50), "settled_known+reserved"},

	// Hard: accounting unknown. Unknown never authorizes spending; the stop is block/unsafe_recovery.
	{"unknown settlement with room left", 1000, ledger(unknownSpend(60)), 1, hard, reasonUnknown, stopUnsafeRecovery, unknownUsage(0), "settled_unknown"},
	{"unknown settlement beside known and outstanding rows", 1000, ledger(knownSpend(10, 10), unknownSpend(60), reservedSpend(10)), 1, hard, reasonUnknown, stopUnsafeRecovery, unknownUsage(10), "settled_unknown+settled_known+reserved"},
	{"unknown settlement where the request could not fit either", 100, ledger(unknownSpend(60)), 101, hard, reasonUnknown, stopUnsafeRecovery, unknownUsage(0), "settled_unknown"},
	{"unknown settlement beside a bound violation", 1000, ledger(knownSpend(10, 20), unknownSpend(60)), 1, hard, reasonUnknown, stopUnsafeRecovery, violated(unknownUsage(0)), "settled_unknown+settled_known"},

	// Hard: bound violated (observed > reserved, D3). The stop is block/unsafe_recovery.
	{"bound violated with room left", 1000, ledger(knownSpend(10, 20)), 1, hard, reasonViolation, stopUnsafeRecovery, violated(knownUsage(20, 0)), "settled_known"},
	{"bound violated beside an outstanding reservation", 1000, ledger(knownSpend(10, 11), reservedSpend(5)), 1, hard, reasonViolation, stopUnsafeRecovery, violated(knownUsage(11, 5)), "settled_known+reserved"},
	{"bound violated where the request could not fit either", 100, ledger(knownSpend(60, 90)), 60, hard, reasonViolation, stopUnsafeRecovery, violated(knownUsage(90, 0)), "settled_known"},
}

func TestBudgetAdmitSpend(t *testing.T) {
	for _, c := range spendCases {
		t.Run(c.name, func(t *testing.T) {
			got, err := implementation.AdmitSpend(c.limit, c.ledger, c.max)
			if err != nil {
				t.Fatalf("AdmitSpend(%d, %v, %d): %v", c.limit, c.ledger, c.max, err)
			}
			if got.Verdict != c.verdict || got.Reason != c.reason || got.Stop != c.stop {
				t.Errorf("AdmitSpend = %s/%q stop %+v; want %s/%q stop %+v", got.Verdict, got.Reason, got.Stop, c.verdict, c.reason, c.stop)
			}
			if got.LimitCents != c.limit || got.RequestedCents != c.max || !sameUsage(got.Usage, c.usage) {
				t.Errorf("decision facts limit=%d requested=%d usage=%s; want %d, %d, %s",
					got.LimitCents, got.RequestedCents, formatUsage(got.Usage), c.limit, c.max, formatUsage(c.usage))
			}
		})
	}
}

// The table above covers every (decision kind × ledger state) pair that can occur:
// unknown accounting and bound violations dominate every other row.
func TestBudgetAdmitSpendCoversEveryDecisionAndState(t *testing.T) {
	want := map[implementation.SpendDenialReason][]string{
		reasonNone:        {"empty", "reserved", "settled_known"},
		reasonLimit:       {"empty", "settled_known", "reserved"},
		reasonOutstanding: {"reserved", "settled_known"},
		reasonUnknown:     {"settled_unknown", "settled_known", "reserved"},
		reasonViolation:   {"settled_known", "reserved"},
	}
	for reason, states := range want {
		for _, state := range states {
			covered := false
			for _, c := range spendCases {
				if c.reason == reason && strings.Contains("+"+c.stateSet+"+", "+"+state+"+") {
					covered = true
				}
			}
			if !covered {
				t.Errorf("no AdmitSpend case for reason %q with a %s ledger", reason, state)
			}
		}
	}
}

// M is validated only as 1 ≤ M ≤ 9007199254740991 (D6); L likewise. A rejected
// amount is an error, never a decision, so it cannot grant or stop the run.
func TestBudgetAdmitSpendAmountRange(t *testing.T) {
	for _, c := range []struct {
		name       string
		limit, max int64
		field      string
	}{
		{"zero request", 100, 0, "reserved_cents"},
		{"negative request", 100, -1, "reserved_cents"},
		{"request above the safe integer", maxSafeCents, maxSafeCents + 1, "reserved_cents"},
		{"request above the safe integer over a small limit", 100, maxSafeCents + 1, "reserved_cents"},
		{"zero limit", 0, 1, "model_cost_usd_cents"},
		{"negative limit", -100, 1, "model_cost_usd_cents"},
		{"limit above the safe integer", maxSafeCents + 1, 1, "model_cost_usd_cents"},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := implementation.AdmitSpend(c.limit, nil, c.max)
			var amountErr *implementation.SpendAmountError
			if !errors.As(err, &amountErr) {
				t.Fatalf("AdmitSpend(%d, nil, %d) = %s, %v; want *SpendAmountError", c.limit, c.max, got.Verdict, err)
			}
			if amountErr.Field != c.field {
				t.Errorf("error names %q, want %q", amountErr.Field, c.field)
			}
			if got.Verdict != "" {
				t.Errorf("a rejected amount returned verdict %q", got.Verdict)
			}
		})
	}
	for _, max := range []int64{1, maxSafeCents} {
		if got, err := implementation.AdmitSpend(maxSafeCents, nil, max); err != nil || got.Verdict != grant {
			t.Errorf("AdmitSpend(max, nil, %d) = %s, %v; want grant", max, got.Verdict, err)
		}
	}
}

func TestBudgetAdmitSpendRejectsMalformedLedger(t *testing.T) {
	for _, malformed := range [][]implementation.SpendRecord{
		ledger(reservedSpend(0)),
		ledger(implementation.SpendRecord{ReservedCents: 60, State: "released"}),
		ledger(implementation.SpendRecord{ReservedCents: 60, State: implementation.SpendStateSettledUnknown, ObservedCents: cents(0)}),
		ledger(knownSpend(maxSafeCents, maxSafeCents), knownSpend(1, 1)),
	} {
		got, err := implementation.AdmitSpend(100, malformed, 1)
		var ledgerErr *implementation.SpendLedgerError
		if !errors.As(err, &ledgerErr) || got.Verdict != "" {
			t.Errorf("AdmitSpend over %v = %s, %v; want no verdict and *SpendLedgerError", malformed, got.Verdict, err)
		}
	}
}

func TestBudgetSpendDeniedError(t *testing.T) {
	decision, err := implementation.AdmitSpend(100, ledger(knownSpend(60, 60)), 60)
	if err != nil {
		t.Fatal(err)
	}
	var denied error = &implementation.SpendDeniedError{Decision: decision}
	var target *implementation.SpendDeniedError
	if !errors.As(denied, &target) || target.Decision.Verdict != hard || target.Decision.Stop != stopBudgetLimit {
		t.Fatalf("errors.As = %+v", target)
	}
	want := `spend of 60 cents denied (hard_denial: limit): limit 100, usage {accounting=known cost=60 reserved=0}`
	if denied.Error() != want {
		t.Errorf("Error() = %q, want %q", denied.Error(), want)
	}
	decision, _ = implementation.AdmitSpend(100, ledger(unknownSpend(60)), 1)
	want = `spend of 1 cents denied (hard_denial: accounting_unknown): limit 100, usage {accounting=unknown cost=null reserved=0}`
	if got := (&implementation.SpendDeniedError{Decision: decision}).Error(); got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
}

// A duplicate (invocation, call) reservation never grants twice; the error carries
// the stored state (proposal I6).
func TestReservationExistsError(t *testing.T) {
	for _, state := range []implementation.SpendState{implementation.SpendStateReserved, implementation.SpendStateSettledKnown, implementation.SpendStateSettledUnknown} {
		var err error = &implementation.ReservationExistsError{InvocationID: "inv-1", CallID: "call-1", State: state}
		if !errors.Is(err, implementation.ErrReservationExists) {
			t.Errorf("%s: does not unwrap to ErrReservationExists", state)
		}
		var exists *implementation.ReservationExistsError
		if !errors.As(err, &exists) || exists.State != state {
			t.Errorf("%s: errors.As = %+v", state, exists)
		}
		want := fmt.Sprintf(`reservation for invocation "inv-1" call "call-1" already exists in state %s`, state)
		if err.Error() != want {
			t.Errorf("Error() = %q, want %q", err.Error(), want)
		}
	}
}

func TestReservationSentinelsAreDistinct(t *testing.T) {
	sentinels := map[string]error{
		"ErrReservationExists":   implementation.ErrReservationExists,
		"ErrInvocationConflict":  implementation.ErrInvocationConflict,
		"ErrDeadlineNotReached":  implementation.ErrDeadlineNotReached,
		"ErrRetryReasonRequired": implementation.ErrRetryReasonRequired,
		"ErrInvalidRetryReason":  implementation.ErrInvalidRetryReason,
		"ErrInvalidAllowance":    implementation.ErrInvalidAllowance,
		"ErrInvalidGateKey":      implementation.ErrInvalidGateKey,
		"ErrInvalidPhaseLimit":   implementation.ErrInvalidPhaseLimit,
	}
	for name, err := range sentinels {
		if err == nil {
			t.Fatalf("%s is nil", name)
		}
		for other, otherErr := range sentinels {
			if name != other && errors.Is(err, otherErr) {
				t.Errorf("%s matches %s", name, other)
			}
		}
	}
}
