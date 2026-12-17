package dispatch

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"granja/internal/connector"
	"granja/internal/connector/connectortest"
	"granja/internal/implementation"
	"granja/internal/repository"
)

func TestTraceSummaryStopped(t *testing.T) {
	summary, _ := workerMessages(t)
	script := connectortest.Script{Messages: []connector.AgentMessage{summary}}
	t.Run("deadline kills before emission", func(t *testing.T) {
		f := newFixture(t)
		d := f.dispatcher(1, nil, longLease, f.traceOptions)
		r, id, op := f.startedImplementer("", script, d)
		f.charge(r.id, id)
		f.clock.Advance(601 * time.Second)
		cleanTick(t, d)
		cleanTick(t, d)
		requireEqual(t, "attempts", f.attempts(r.id, "U1"), []string{"1 failed/timeout", "2 active"})
		requireEqual(t, "C6", count(f.commands(r.id), "FailAttempt"), 1)
		requireEqual(t, "claim", f.claimStates(r.id), []string{id + " 1 ended/aborted"})
		requireEqual(t, "spend", f.spend(r.id), []string{"call-0001 settled_known"})
		requireEqual(t, "effects", f.effectStates(r.id), []string{"start succeeded", "abort succeeded"})
		requireEqual(t, "kill", count(calls(f.backend, op), "Terminate"), 1)
		requireEqual(t, "no trace", f.traceCount(), 0)
	})
	t.Run("budget exhausted mid invocation", func(t *testing.T) {
		f := newFixture(t)
		d := f.dispatcher(1, nil, f.traceOptions)
		r, id, _ := f.startedImplementer(`{"model_cost_usd_cents":10}`, script, d)
		f.charge(r.id, id)
		_, err := f.control.Call(ctx(t), r.id, repository.PaidCall{InvocationID: id, ClaimEpoch: 1, CallID: "too-much", MaxCents: 10}, func(context.Context) (repository.ProviderUsage, error) {
			t.Fatal("over-budget provider called")
			return repository.ProviderUsage{}, nil
		})
		if err == nil {
			t.Fatal("over-budget reservation succeeded")
		}
		cleanTick(t, d)
		requireEqual(t, "run", f.runState(r.id), "budget_exhausted/done/budget_limit")
		requireEqual(t, "claim", f.claimStates(r.id), []string{id + " 1 revoked/run_stopped"})
		requireEqual(t, "attempt", f.attempts(r.id, "U1"), []string{"1 revoked"})
		requireEqual(t, "spend", f.spend(r.id), []string{"call-0001 settled_known"})
		requireEqual(t, "effects", f.effectStates(r.id), []string{"start succeeded", "abort succeeded"})
		requireEqual(t, "no trace", f.traceCount(), 0)
	})
	t.Run("stop during attach", func(t *testing.T) {
		f := newFixture(t)
		conn := &wrapped{Fake: f.backend.Client()}
		d := f.dispatcher(1, conn, f.traceOptions)
		r, id, op := f.startedImplementer("", script, d)
		if err := f.backend.Advance(op); err != nil {
			t.Fatal(err)
		}
		conn.beforeCall = func(method, key string) {
			if method == "Attach" && key == op {
				r.stop("internal_error", "fail")
			}
		}
		report := cleanTick(t, d)
		requireEqual(t, "revoked", f.claimStates(r.id), []string{id + " 1 revoked/run_stopped"})
		requireEqual(t, "stored", report.Traces, TraceCounts{Accepted: 1})
		f.requireSummary(r.id, id, summary.Payload, "")
	})
}

func TestTraceSummaryAfterRejectTaskCheck(t *testing.T) {
	summary, _ := workerMessages(t)
	f := newFixture(t)
	d := f.dispatcher(1, nil, f.traceOptions)
	r := f.implementingRun(`{"max_task_attempts":1}`)
	id := r.begin("U1")
	control, err := f.control.ReportAttempt(ctx(t), r.id, r.version, id, candidateCommit)
	r.accept(control, err, "report attempt")
	gate := implementation.EvidenceKey{Purpose: "task_check", TaskID: "U1", BaseCommit: baseCommit, CandidateHead: candidateCommit}
	r.invoke(repository.InvocationRequest{ID: "tester", Kind: repository.InvocationEvaluation, Gate: gate})
	failure := repository.EvidenceRecord{
		Purpose: gate.Purpose, ProducerRole: "tester", TaskID: gate.TaskID, BaseCommit: gate.BaseCommit,
		CandidateHead: gate.CandidateHead, Result: "fail", ArtifactSHA256: evidenceSHA, Detail: []byte(`{}`),
	}
	payload, err := json.Marshal(agentEvent{Command: implementation.EventCommandRecordEvidence, Evidence: &failure})
	if err != nil {
		t.Fatal(err)
	}
	f.launches.script("tester", connectortest.Script{Messages: []connector.AgentMessage{{EventID: "failed-check", Payload: payload}, summary}})
	cleanTick(t, d)
	cleanTick(t, d)
	op := f.startOp(r.id, "tester")
	if err := f.backend.Advance(op); err != nil {
		t.Fatal(err)
	}
	cleanTick(t, d)
	requireEqual(t, "C17", f.events(r.id), []string{"invocation:tester failed-check record_evidence"})
	requireEqual(t, "before C8", f.runState(r.id), "running/implementing")
	var evidenceID string
	if err := f.db.QueryRow(`SELECT id FROM implementation_evidence WHERE run_id=? AND purpose='task_check' AND result='fail'`, r.id).Scan(&evidenceID); err != nil {
		t.Fatal(err)
	}
	control, _, err = f.control.RejectTaskCheck(ctx(t), r.id, r.reload().version, "U1", evidenceID)
	r.accept(control, err, "reject task check")
	requireEqual(t, "after C8", f.runState(r.id), "budget_exhausted/done/budget_limit")
	requireEqual(t, "claim", f.claimStates(r.id), []string{"tester 1 revoked/run_stopped"})
	before := f.controlRows()
	if err := f.backend.Advance(op); err != nil {
		t.Fatal(err)
	}
	requireEqual(t, "late message", cleanTick(t, d).Traces, TraceCounts{})
	requireEqual(t, "no trace", f.traceCount(), 0)
	requireEqual(t, "stopped control", f.controlRows(), before)
	requireEqual(t, "shutdown", f.effectStates(r.id), []string{"start succeeded", "abort succeeded"})
}
