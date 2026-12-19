package repository

import (
	"bytes"
	"errors"
	"os"
	"testing"
)

// truncatedTraceFixture is the TS1 shared fixture whose figures need its
// aggregates (traces plan Verification → Record validation).
const truncatedTraceFixture = "../observation/testdata/truncated-m-a-m-b.json"

// traceStatesRun is console plan Verification "Invocation trace states": three
// ended invocations (an accepted summary whose bytes are a TS1 shared fixture,
// a rejected oversized summary, no summary) and one whose claim is active,
// with no summary. Both summaries go through RecordTraceSummary.
type traceStatesRun struct {
	run                                *taskRun
	accepted, rejected, none, awaiting string
	acceptedSummary                    []byte
}

func newTraceStatesRun(t *testing.T) (*runControlFixture, traceStatesRun) {
	t.Helper()
	summary, err := os.ReadFile(truncatedTraceFixture)
	if err != nil {
		t.Fatal(err)
	}
	f := newBudgetFixture(t)
	run := f.planningRun(t, "trace-states", taskRequest(finalPlan, ""))
	run.invoke(t, planningInvocation("plan-1"))
	planning := run.started(t, claimRequest("plan-1", "owner-1"))
	run.endClaim(t, planning.Fence(), true)
	run.acceptPlanning(t, run.record(t, specificationEvidence()).ID, run.record(t, planEvidence(`{}`, digestOf(finalPlan))).ID)

	first := run.begin(t, "P1")
	run.invoke(t, implementerInvocation(first.ID))
	firstClaim := run.started(t, claimRequest(first.ID, "owner-1"))
	_, second := run.fail(t, first.ID, AttemptCauseProcessExit)
	run.endClaim(t, firstClaim.Fence(), true)

	run.invoke(t, implementerInvocation(second.ID))
	secondClaim := run.started(t, claimRequest(second.ID, "owner-1"))
	_, third := run.fail(t, second.ID, AttemptCauseProcessExit)
	run.endClaim(t, secondClaim.Fence(), true)

	run.invoke(t, implementerInvocation(third.ID))
	run.started(t, claimRequest(third.ID, "owner-1"))

	ctx := admissionContext(t)
	accepted := TraceSummaryRecord{Status: "accepted", TraceSchema: "1", Semconv: "semantic-conventions-genai@v0.1.0",
		ContentSHA256: contentDigest(string(summary)), Summary: summary}
	oversized := append(bytes.Repeat([]byte(" "), 262144), summary...)
	rejected := TraceSummaryRecord{Status: "rejected", Reason: "oversized", ContentSHA256: contentDigest(string(oversized))}
	for _, write := range []struct {
		fence  ClaimFence
		record TraceSummaryRecord
	}{{planning.Fence(), accepted}, {firstClaim.Fence(), rejected}} {
		if outcome, err := f.control.RecordTraceSummary(ctx, write.fence, write.record); err != nil || outcome != TraceStored {
			t.Fatalf("trace summary of %s: %v, %v", write.fence.InvocationID, outcome, err)
		}
	}
	return f, traceStatesRun{run: run, accepted: "plan-1", rejected: first.ID, none: second.ID, awaiting: third.ID, acceptedSummary: summary}
}

func (s traceStatesRun) wantTraces() map[string]ConsoleTrace {
	return map[string]ConsoleTrace{
		s.accepted: {Status: TraceAccepted},
		s.rejected: {Status: TraceRejected, Reason: "oversized"},
		s.none:     {Status: TraceNone},
		s.awaiting: {Status: TraceAwaiting},
	}
}

// The run detail carries each invocation's trace status as the read model
// decides it: from the summary row and, when there is none, from whether the
// invocation's claim is active. It never carries summary bytes or figures.
func TestConsoleInvocationTraceStatus(t *testing.T) {
	f, states := newTraceStatesRun(t)
	detail := readConsoleDetail(t, f, states.run.id)
	got := map[string]ConsoleTrace{}
	for _, invocation := range detail.Invocations {
		got[invocation.ID] = invocation.Trace
	}
	if want := states.wantTraces(); !equalJSON(got, want) {
		t.Fatalf("trace status by invocation:\n got %s\nwant %s", consoleJSON(got), consoleJSON(want))
	}
}

// Invocation reads one invocation's control facts and trace status and, only
// for an accepted summary, the stored bytes exactly as received. It writes
// nothing; an unknown run or invocation is not found.
func TestConsoleInvocation(t *testing.T) {
	f, states := newTraceStatesRun(t)
	console := mustRunConsole(t, f)
	detail := readConsoleDetail(t, f, states.run.id)
	before := dumpDatabase(t, f.db)
	for _, want := range detail.Invocations {
		got, err := console.Invocation(admissionContext(t), states.run.id, want.ID)
		if err != nil {
			t.Fatalf("invocation %s: %v", want.ID, err)
		}
		if got.RunID != states.run.id || !equalJSON(got.Invocation, want) {
			t.Fatalf("invocation %s:\n got %s\nwant %s", want.ID, consoleJSON(got), consoleJSON(want))
		}
		wantSummary := []byte(nil)
		if want.ID == states.accepted {
			wantSummary = states.acceptedSummary
		}
		if !bytes.Equal(got.Summary, wantSummary) {
			t.Fatalf("invocation %s (%s): summary bytes %d, want %d", want.ID, want.Trace.Status, len(got.Summary), len(wantSummary))
		}
	}
	for _, missing := range []struct {
		runID, invocationID string
		want                error
	}{
		{states.run.id, "absent", ErrInvocationNotFound},
		{"absent", states.accepted, ErrRunNotFound},
	} {
		if got, err := console.Invocation(admissionContext(t), missing.runID, missing.invocationID); got != nil || !errors.Is(err, missing.want) {
			t.Fatalf("%s/%s: present=%v error=%v; want %v", missing.runID, missing.invocationID, got != nil, err, missing.want)
		}
	}
	if diff := dumpDifference(before, dumpDatabase(t, f.db)); diff != "" {
		t.Fatalf("invocation read changed rows:\n%s", diff)
	}
}
