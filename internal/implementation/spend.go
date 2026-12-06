package implementation

import (
	"errors"
	"fmt"
)

// maxSafeInteger is the largest amount a limit, reservation or usage total may hold
// (the contract's JSON-safe integer range).
const maxSafeInteger int64 = 9007199254740991

// SpendState is one paid call's reservation state (TASK-006 D1). A reservation is
// settled exactly once and never released; there is no unknown→known change (D2).
type SpendState string

const (
	SpendStateReserved       SpendState = "reserved"
	SpendStateSettledKnown   SpendState = "settled_known"
	SpendStateSettledUnknown SpendState = "settled_unknown"
)

// SpendRecord is one persisted reservation, in integer USD cents. ObservedCents is
// set only for settled_known; an unknown charge has none and is never stored as 0.
type SpendRecord struct {
	ReservedCents int64
	State         SpendState
	ObservedCents *int64
}

type UsageAccounting string

const (
	UsageAccountingKnown   UsageAccounting = "known"
	UsageAccountingUnknown UsageAccounting = "unknown"
)

// UsageFacts are a run's spend totals derived from its ledger. ModelCostCents is
// the observed total of known settlements and nil whenever accounting is unknown,
// never 0 in its place. ReservedCents is the outstanding total of reservations
// not yet settled, kept apart from observed amounts. BoundViolated records a known
// settlement above its reservation (D3): it is counted as reported, not capped.
type UsageFacts struct {
	Accounting     UsageAccounting
	ModelCostCents *int64
	ReservedCents  int64
	BoundViolated  bool
}

// SpendLedgerError rejects a ledger the accounting cannot use. Index is the
// offending record, or -1 when a total leaves the safe integer range.
type SpendLedgerError struct {
	Index  int
	Reason string
}

func (e *SpendLedgerError) Error() string {
	if e.Index < 0 {
		return "spend ledger: " + e.Reason
	}
	return fmt.Sprintf("spend ledger record %d: %s", e.Index, e.Reason)
}

// ledgerTotals is the ledger reduced to what accounting and admission decide on.
type ledgerTotals struct {
	settled       int64 // observed cents of settled_known rows
	outstanding   int64 // reserved cents of reserved rows
	unknown       bool  // a settled_unknown row exists
	boundViolated bool  // a settled_known row observed more than it reserved
}

func totalLedger(ledger []SpendRecord) (ledgerTotals, error) {
	var totals ledgerTotals
	for index, record := range ledger {
		if !validCents(record.ReservedCents, 1) {
			return ledgerTotals{}, &SpendLedgerError{Index: index, Reason: "reserved amount outside 1..9007199254740991"}
		}
		switch record.State {
		case SpendStateReserved:
			if record.ObservedCents != nil {
				return ledgerTotals{}, &SpendLedgerError{Index: index, Reason: "an outstanding reservation has no observed amount"}
			}
			totals.outstanding += record.ReservedCents
		case SpendStateSettledUnknown:
			if record.ObservedCents != nil {
				return ledgerTotals{}, &SpendLedgerError{Index: index, Reason: "an unknown settlement has no observed amount"}
			}
			totals.unknown = true
		case SpendStateSettledKnown:
			if record.ObservedCents == nil || !validCents(*record.ObservedCents, 0) {
				return ledgerTotals{}, &SpendLedgerError{Index: index, Reason: "observed amount outside 0..9007199254740991"}
			}
			totals.settled += *record.ObservedCents
			if *record.ObservedCents > record.ReservedCents {
				totals.boundViolated = true
			}
		default:
			return ledgerTotals{}, &SpendLedgerError{Index: index, Reason: fmt.Sprintf("unknown state %q", record.State)}
		}
		// Each amount is at most maxSafeInteger, so checking after every addition
		// keeps both totals far from int64 overflow.
		if totals.settled > maxSafeInteger || totals.outstanding > maxSafeInteger {
			return ledgerTotals{}, &SpendLedgerError{Index: -1, Reason: "total exceeds 9007199254740991"}
		}
	}
	return totals, nil
}

func validCents(value, least int64) bool {
	return value >= least && value <= maxSafeInteger
}

// SummarizeUsage derives a run's usage from its ledger. Accounting is unknown when
// any settlement is unknown, or when the run is terminal with an outstanding
// reservation: that call can no longer settle, so its charge is unknown (D2). The
// ledger is read, never rewritten.
func SummarizeUsage(ledger []SpendRecord, terminal bool) (UsageFacts, error) {
	totals, err := totalLedger(ledger)
	if err != nil {
		return UsageFacts{}, err
	}
	return totals.usage(terminal), nil
}

func (t ledgerTotals) usage(terminal bool) UsageFacts {
	usage := UsageFacts{ReservedCents: t.outstanding, BoundViolated: t.boundViolated}
	if t.unknown || (terminal && t.outstanding > 0) {
		usage.Accounting = UsageAccountingUnknown
		return usage
	}
	settled := t.settled
	usage.Accounting, usage.ModelCostCents = UsageAccountingKnown, &settled
	return usage
}

// SpendVerdict is AdmitSpend's answer. A hard denial requires the caller to commit
// the decision's Stop in the same transaction; a soft denial changes nothing.
type SpendVerdict string

const (
	SpendGrant      SpendVerdict = "grant"
	SpendHardDenial SpendVerdict = "hard_denial"
	SpendSoftDenial SpendVerdict = "soft_denial"
)

type SpendDenialReason string

const (
	// SpendDenialLimit: settled + M > L; no future settlement can make room.
	SpendDenialLimit SpendDenialReason = "limit"
	// SpendDenialAccountingUnknown: unknown amounts never authorize spending.
	SpendDenialAccountingUnknown SpendDenialReason = "accounting_unknown"
	// SpendDenialBoundViolated: a declared maximum was not conservative (D3).
	SpendDenialBoundViolated SpendDenialReason = "bound_violated"
	// SpendDenialOutstanding (soft): an outstanding call may still settle below its maximum.
	SpendDenialOutstanding SpendDenialReason = "outstanding"
)

// RunStopCause is the run stop a denial requires, committed by the caller in the
// same transaction through the existing stop path.
type RunStopCause struct {
	Event RunEvent
	Code  StopCode
}

var (
	budgetLimitStop    = RunStopCause{Event: RunEventExhaustBudget, Code: StopBudgetLimit}
	unsafeRecoveryStop = RunStopCause{Event: RunEventBlock, Code: StopUnsafeRecovery}
)

// SpendDecision is the outcome of one reservation request. Reason and Stop are
// empty for a grant, and Stop is empty for a soft denial.
type SpendDecision struct {
	Verdict        SpendVerdict
	Reason         SpendDenialReason
	Stop           RunStopCause
	LimitCents     int64
	RequestedCents int64
	Usage          UsageFacts
}

// SpendAmountError rejects a limit or a requested maximum outside
// 1..9007199254740991 cents. Field is the limit key or "reserved_cents".
type SpendAmountError struct {
	Field string
	Value int64
}

func (e *SpendAmountError) Error() string {
	return fmt.Sprintf("%s %d is outside 1..9007199254740991 cents", e.Field, e.Value)
}

// AdmitSpend decides whether a paid call may reserve maxCents against the run's
// limit limitCents (TASK-006 D1, D3, D4, D6). The ledger is the run's
// reservations, read inside the caller's writer transaction; the caller has
// already rejected terminal runs, so outstanding reservations count as pending.
//
// It grants iff accounting is known, no bound is violated and
// settled + outstanding + max ≤ limit: a reservation that exactly fills the limit
// proceeds. Otherwise it denies hard with block/unsafe_recovery when accounting is
// unknown or a bound was violated (checked first: the settled total is then not a
// reliable figure), hard with exhaust_budget/budget_limit when settled + max >
// limit, and soft when only outstanding reservations stand in the way.
func AdmitSpend(limitCents int64, ledger []SpendRecord, maxCents int64) (SpendDecision, error) {
	if !validCents(limitCents, 1) {
		return SpendDecision{}, &SpendAmountError{Field: "model_cost_usd_cents", Value: limitCents}
	}
	if !validCents(maxCents, 1) {
		return SpendDecision{}, &SpendAmountError{Field: "reserved_cents", Value: maxCents}
	}
	totals, err := totalLedger(ledger)
	if err != nil {
		return SpendDecision{}, err
	}
	decision := SpendDecision{LimitCents: limitCents, RequestedCents: maxCents, Usage: totals.usage(false)}
	switch {
	case totals.unknown:
		decision.Verdict, decision.Reason, decision.Stop = SpendHardDenial, SpendDenialAccountingUnknown, unsafeRecoveryStop
	case totals.boundViolated:
		decision.Verdict, decision.Reason, decision.Stop = SpendHardDenial, SpendDenialBoundViolated, unsafeRecoveryStop
	case totals.settled+maxCents > limitCents:
		decision.Verdict, decision.Reason, decision.Stop = SpendHardDenial, SpendDenialLimit, budgetLimitStop
	case totals.settled+totals.outstanding+maxCents > limitCents:
		decision.Verdict, decision.Reason = SpendSoftDenial, SpendDenialOutstanding
	default:
		decision.Verdict = SpendGrant
	}
	return decision, nil
}

// SpendDeniedError reports a denied reservation. A hard denial's Decision.Stop is
// the stop the caller commits with it; a soft denial leaves the run unchanged.
type SpendDeniedError struct {
	Decision SpendDecision
}

func (e *SpendDeniedError) Error() string {
	d := e.Decision
	cost := "null"
	if d.Usage.ModelCostCents != nil {
		cost = fmt.Sprint(*d.Usage.ModelCostCents)
	}
	return fmt.Sprintf("spend of %d cents denied (%s: %s): limit %d, usage {accounting=%s cost=%s reserved=%d}",
		d.RequestedCents, d.Verdict, d.Reason, d.LimitCents, d.Usage.Accounting, cost, d.Usage.ReservedCents)
}

// ErrReservationExists: the same (invocation, call) already has a reservation. A
// retry after a lost acknowledgment cannot tell whether the call was sent, so the
// reservation is never granted twice; re-sending needs a new call ID.
var ErrReservationExists = errors.New("reservation already exists")

// ReservationExistsError carries the stored reservation's state. It unwraps to
// ErrReservationExists.
type ReservationExistsError struct {
	InvocationID string
	CallID       string
	State        SpendState
}

func (e *ReservationExistsError) Error() string {
	return fmt.Sprintf("reservation for invocation %q call %q already exists in state %s", e.InvocationID, e.CallID, e.State)
}

func (e *ReservationExistsError) Unwrap() error { return ErrReservationExists }
