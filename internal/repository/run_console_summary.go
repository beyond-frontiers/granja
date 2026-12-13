package repository

import (
	"fmt"
	"strings"

	"granja/internal/implementation"
)

// The console's computed summaries (factory-console plan CD4): fixed sentence
// templates chosen by state, phase and stop code and filled only from the read
// model's recorded fields. They are pure: no clock, no database, no guess. A
// value the templates do not know is shown verbatim and marked, never as success.

var runningPhaseHeadings = map[implementation.RunPhase]string{
	implementation.RunPhasePreparing:    "Preparing",
	implementation.RunPhasePlanning:     "Planning",
	implementation.RunPhaseImplementing: "Implementing",
	implementation.RunPhaseIntegrating:  "Integrating",
	implementation.RunPhaseTesting:      "Testing",
	implementation.RunPhaseReviewing:    "Reviewing",
	implementation.RunPhasePublishingPR: "Publishing PR",
	implementation.RunPhaseWaitingForCI: "Waiting for CI",
}

var stoppedStateHeadings = map[implementation.RunState]string{
	implementation.RunStateBlocked:         "Blocked",
	implementation.RunStateBudgetExhausted: "Budget exhausted",
	implementation.RunStateFailed:          "Failed",
}

var knownStopCodes = map[implementation.StopCode]bool{
	implementation.StopRequirementsIncomplete: true, implementation.StopInvalidPlan: true,
	implementation.StopUnsupportedVerification: true, implementation.StopCheckUnavailable: true,
	implementation.StopBaseMoved: true, implementation.StopStaleCandidate: true, implementation.StopUnsafeRecovery: true,
	implementation.StopOutOfScope: true, implementation.StopNoDeliverable: true, implementation.StopVerificationFailed: true,
	implementation.StopIntegrationConflict: true, implementation.StopBudgetLimit: true, implementation.StopInternalError: true,
}

// runSummary is the header sentence, for example "Implementing: T2 attempt 2 of 3"
// or "Blocked in testing: stop code check_unavailable on task T2, attempt 2 of 3;
// evidence E7 result unavailable". In testing it carries the requirements
// heading, so it reads "all verified" only as the heading does.
func runSummary(d ConsoleRunDetail) string {
	switch d.State {
	case implementation.RunStateQueued:
		return "Queued: not started"
	case implementation.RunStateRunning:
		return runningSummary(d)
	case implementation.RunStateSucceeded:
		return "Succeeded: " + deliveryText(d.Delivery)
	}
	if heading, stopped := stoppedStateHeadings[d.State]; stopped {
		if d.Stop == nil {
			return heading + ": no stop record"
		}
		return heading + " in " + string(d.Stop.Phase) + ": " + stopText(*d.Stop, d.Tasks) + stopEvidenceText(d)
	}
	summary := fmt.Sprintf("State %s (not a known state), phase %s", d.State, d.Phase)
	if d.Stop != nil {
		summary += ": " + stopText(*d.Stop, d.Tasks)
	}
	return summary
}

func runningSummary(d ConsoleRunDetail) string {
	heading, known := runningPhaseHeadings[d.Phase]
	switch {
	case !known:
		return fmt.Sprintf("Running in phase %s (not a known phase)", d.Phase)
	case d.Phase == implementation.RunPhasePreparing || d.Phase == implementation.RunPhasePlanning:
		return heading
	case d.Phase == implementation.RunPhaseImplementing:
		if inProgress := tasksInProgress(d.Tasks); inProgress != "" {
			return heading + ": " + inProgress
		}
		return heading + ": no task in progress; " + tasksDone(d.Tasks)
	case d.Phase == implementation.RunPhaseTesting:
		return heading + ": " + tasksDone(d.Tasks) + "; " + requirementsHeading(d.Requirements, d.Target.CandidateHead) +
			"; " + deliveryText(d.Delivery)
	}
	return heading + ": " + tasksDone(d.Tasks) + "; " + deliveryText(d.Delivery)
}

// tasksInProgress names every task between its begin and its integration, with
// its latest attempt: "T2 attempt 2 of 3", "T3 testing, attempt 1 of 3".
func tasksInProgress(tasks []ConsoleTask) string {
	var named []string
	for _, task := range tasks {
		switch task.State {
		case implementation.TaskStateImplementing:
			named = append(named, fmt.Sprintf("%s attempt %d of %d", task.ID, task.Attempt, task.MaxAttempts))
		case implementation.TaskStateTesting, implementation.TaskStateIntegrating:
			named = append(named, fmt.Sprintf("%s %s, attempt %d of %d", task.ID, task.State, task.Attempt, task.MaxAttempts))
		}
	}
	return strings.Join(named, "; ")
}

func tasksDone(tasks []ConsoleTask) string {
	done := 0
	for _, task := range tasks {
		if task.State == implementation.TaskStateDone {
			done++
		}
	}
	return fmt.Sprintf("%d of %d tasks done", done, len(tasks))
}

func deliveryText(delivery *ConsoleDelivery) string {
	if delivery == nil {
		return "no reviewed PR recorded"
	}
	text := fmt.Sprintf("pull request %s handed off at %s; ", recordedText(delivery.PRURL), recordedText(delivery.HandedOffAt))
	if delivery.CI == nil {
		return text + "no CI result recorded"
	}
	return text + fmt.Sprintf("required CI %s (CI evidence %s)", delivery.CI.RequiredCI, delivery.CI.Result)
}

// recordedText is a recorded value, or "(not recorded)" when it is missing.
func recordedText(value *string) string {
	if value == nil {
		return "(not recorded)"
	}
	return *value
}

// stopText is "stop code C on task T, attempt N of M", naming only what the stop records.
func stopText(stop ConsoleStop, tasks []ConsoleTask) string {
	text := "stop code " + string(stop.Code)
	if !knownStopCodes[stop.Code] {
		text += " (not a known stop code)"
	}
	if stop.TaskID != nil {
		text += " on task " + *stop.TaskID
	}
	if stop.AttemptID == nil {
		return text
	}
	for _, task := range tasks {
		for _, attempt := range task.Attempts {
			if attempt.ID == *stop.AttemptID {
				return text + fmt.Sprintf(", attempt %d of %d", attempt.Ordinal, task.MaxAttempts)
			}
		}
	}
	return text + ", attempt " + *stop.AttemptID
}

// requirementsHeading is the checklist heading (console plan Scenario 3), for
// example "final proof E13: fail, 1 verified, 1 mismatch, 3 not verified, first
// unverified: constraint "N1"". It says "all verified" only on AllVerified (the
// proof passed and FirstUnverifiedItem found nothing), never from the result or
// the binding counts, which do not show the final checks.
func requirementsHeading(r ConsoleRequirements, candidateHead *string) string {
	if !r.BindingItemsKnown {
		return "binding items not known"
	}
	proof := "no final proof for the candidate head"
	switch {
	case r.Proof != nil:
		proof = fmt.Sprintf("final proof %s: %s", r.Proof.EvidenceID, r.Proof.Result)
	case candidateHead == nil:
		proof = "no final proof: candidate head not yet recorded"
	}
	heading := fmt.Sprintf("%s, %d verified, %d mismatch, %d not verified, ", proof, r.Verified, r.Mismatch, r.NotVerified)
	switch {
	case r.AllVerified:
		return heading + "all verified"
	case r.FirstUnverified != "":
		return heading + "first unverified: " + r.FirstUnverified
	}
	return heading + "not all verified: the final proof result is not pass"
}

// stopEvidenceText names the result of each evidence row the stop's transition
// (the run's transition into its stopped state) names: "; evidence E7 result
// unavailable".
func stopEvidenceText(d ConsoleRunDetail) string {
	for _, transition := range d.Timeline {
		if transition.To.State != d.State {
			continue
		}
		text := ""
		for _, id := range transition.EvidenceIDs {
			text += "; evidence " + id + " result " + evidenceResultText(d.Evidence, id)
		}
		return text
	}
	return ""
}

func evidenceResultText(evidence []ConsoleEvidence, id string) string {
	for _, row := range evidence {
		if row.ID == id {
			return string(row.Result)
		}
	}
	return "(not recorded)"
}

// remainingSpend is what a new reservation could still take, limit − observed −
// reserved (AdmitSpend grants iff settled + outstanding + max ≤ limit). It is
// computed only when accounting is known and no bound is violated; otherwise it
// returns why not.
func remainingSpend(usage implementation.UsageFacts, limitCents int64) (*int64, string) {
	if usage.Accounting != implementation.UsageAccountingKnown || usage.ModelCostCents == nil {
		return nil, RemainingNotComputedAccountingUnknown
	}
	if usage.BoundViolated {
		return nil, RemainingNotComputedBoundViolated
	}
	remaining := limitCents - *usage.ModelCostCents - usage.ReservedCents
	return &remaining, ""
}

// moneySummary is the money sentence. Unknown cost renders no amount, and a
// remaining amount appears only when remainingSpend computed one.
func moneySummary(usage ConsoleUsage, money ConsoleMoney, limitCents int64) string {
	observed := "spend unknown"
	if usage.ModelCostUSDCents != nil {
		observed = fmt.Sprintf("%d cents spent", *usage.ModelCostUSDCents)
	}
	summary := fmt.Sprintf("Money: %s; %d cents reserved; limit %d cents; ", observed, usage.ReservedModelCostUSDCents, limitCents)
	if money.RemainingUSDCents == nil {
		return summary + "remaining not computed: " + money.RemainingNotComputed
	}
	return summary + fmt.Sprintf("%d cents remaining", *money.RemainingUSDCents)
}
