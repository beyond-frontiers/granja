package handler

import (
	"granja/internal/implementation"
	"granja/internal/observation"
	"granja/internal/repository"
)

// Project recorded fields explicitly: a repository addition is not implicitly
// exposed to clients. Collections, including those not populated yet, are arrays.
type object map[string]any

func rows[T any](values []T, project func(T) object) []object {
	out := make([]object, len(values))
	for i, v := range values {
		out[i] = project(v)
	}
	return out
}

func ids(values []string) []string {
	if values == nil {
		return []string{}
	}
	return values
}

func runDetail(d *repository.ConsoleRunDetail) object {
	req := d.Requirements
	var proof object
	if p := req.Proof; p != nil {
		proof = object{"evidence_id": p.EvidenceID, "result": p.Result, "base_commit": p.BaseCommit, "candidate_head": p.CandidateHead}
	}
	recorded, delivery := reviewedPR(d)
	return object{
		"api_version": implementation.APIVersion, "run_id": d.RunID, "request_digest": d.RequestDigest, "version": d.Version,
		"accepted_at": d.AcceptedAt, "updated_at": d.UpdatedAt, "deadline_at": d.DeadlineAt,
		"state": d.State, "phase": d.Phase, "summary": d.Summary, "stop": stop(d.Stop), "stop_cause": stopCause(d.StopCause),
		"target": object{
			"project_id": d.Target.ProjectID, "base_branch": d.Target.BaseBranch,
			"base_commit": d.Target.BaseCommit, "candidate_head": d.Target.CandidateHead,
		},
		"factory": object{"profile_id": d.Factory.ProfileID, "revision": d.Factory.Revision}, "limits": d.Limits,
		"usage": object{"elapsed_seconds": d.Usage.ElapsedSeconds, "accounting": d.Usage.Accounting,
			"model_cost_usd_cents": d.Usage.ModelCostUSDCents, "reserved_model_cost_usd_cents": d.Usage.ReservedModelCostUSDCents},
		"money": object{"bound_violated": d.Money.BoundViolated, "remaining_usd_cents": d.Money.RemainingUSDCents,
			"remaining_not_computed": d.Money.RemainingNotComputed, "summary": d.Money.Summary},
		"allowances": object{"run_id": d.Allowances.RunID, "task_attempts": rows(d.Allowances.TaskAttempts, allowance),
			"planning_attempts": allowance(d.Allowances.PlanningAttempts), "evaluation_retries": rows(d.Allowances.EvaluationRetries, allowance)},
		"tasks": rows(d.Tasks, task), "timeline": rows(d.Timeline, transition), "invocations": rows(d.Invocations, invocation),
		"requirements": object{"binding_items_known": req.BindingItemsKnown, "proof": proof, "verified": req.Verified, "mismatch": req.Mismatch,
			"not_verified": req.NotVerified, "first_unverified": req.FirstUnverified, "all_verified": req.AllVerified, "heading": req.Heading},
		"outcomes": rows(req.Items, outcome), "evidence": rows(d.Evidence, evidence),
		"recorded_pr": recorded, "delivery": delivery,
	}
}

func stop(s *repository.ConsoleStop) object {
	if s == nil {
		return nil
	}
	return object{"code": s.Code, "message": s.Message, "phase": s.Phase, "task_id": s.TaskID, "attempt_id": s.AttemptID}
}

func stopCause(c *repository.ConsoleStopCause) object {
	if c == nil {
		return nil
	}
	return object{"stop": stop(&c.Stop), "version": c.Version, "effect": effect(c.Effect)}
}

func allowance(a repository.Allowance) object {
	return object{"scope": a.Scope, "used": a.Used, "limit": a.Limit}
}

func task(t repository.ConsoleTask) object {
	return object{
		"id": t.ID, "title": t.Title, "depends_on": ids(t.DependsOn),
		"state": t.State, "attempt": t.Attempt, "max_attempts": t.MaxAttempts,
		"attempts": rows(t.Attempts, func(a repository.ConsoleAttempt) object {
			return object{"id": a.ID, "role": a.Role, "ordinal": a.Ordinal, "state": a.State, "candidate_commit": a.CandidateCommit,
				"end_cause": a.EndCause, "started_version": a.StartedVersion, "ended_version": a.EndedVersion}
		}),
	}
}

func transition(t repository.ConsoleTransition) object {
	return object{"version": t.Version, "command": t.Command, "event": t.Event, "task_id": t.TaskID, "attempt_id": t.AttemptID,
		"from": object{"state": t.From.State, "phase": t.From.Phase}, "to": object{"state": t.To.State, "phase": t.To.Phase},
		"evidence_ids": ids(t.EvidenceIDs), "at": t.At}
}

func invocation(i repository.ConsoleInvocation) object {
	return object{
		"id": i.ID, "kind": i.Kind, "gate": i.Gate, "role": i.Role,
		"started_version": i.StartedVersion, "started_at": i.StartedAt, "deadline_at": i.DeadlineAt,
		"claims": rows(i.Claims, func(c repository.ConsoleClaim) object {
			return object{"epoch": c.Epoch, "state": c.State, "end_cause": c.EndCause}
		}),
		"effects": rows(i.Effects, func(e repository.ConsoleEffect) object { return effect(&e) }),
		"trace":   object{"status": i.Trace.Status, "reason": optional(i.Trace.Reason)},
	}
}

func optional(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}

// invocationFigures projects TS1's figures. Retries is null when not recorded.
func invocationFigures(f observation.Figures) object {
	tools := object{}
	for name, tool := range f.Tools {
		tools[name] = object{"calls": tool.Calls, "by_outcome": tool.ByOutcome, "not_recorded": tool.NotRecorded}
	}
	return object{"models": f.Models, "calls": f.Calls, "input_tokens": f.InputTokens, "output_tokens": f.OutputTokens,
		"retries": f.Retries, "tools": tools}
}

func effect(e *repository.ConsoleEffect) object {
	if e == nil {
		return nil
	}
	return object{
		"operation_id": e.OperationID, "invocation_id": e.InvocationID, "kind": e.Kind, "state": e.State,
		"intended_version": e.IntendedVersion, "outcome_version": e.OutcomeVersion,
	}
}

func outcome(o repository.ConsoleItemOutcome) object {
	return object{"target_type": o.TargetType, "target_id": o.TargetID, "outcome": o.Outcome, "gap": o.Gap, "evidence_ids": ids(o.EvidenceIDs)}
}

func evidence(e repository.ConsoleEvidence) object {
	return object{"id": e.ID, "purpose": e.Purpose, "producer": e.Producer, "task_id": e.TaskID, "result": e.Result, "base_commit": e.BaseCommit,
		"candidate_head": e.CandidateHead, "artifact_sha256": e.ArtifactSHA256, "recorded_version": e.RecordedVersion, "final_checks": rows(e.FinalChecks, outcome)}
}

// Publication evidence can exist before handoff. It is not itself delivery.
func reviewedPR(d *repository.ConsoleRunDetail) (recorded, delivery object) {
	p := d.Delivery
	if p == nil {
		return nil, nil
	}
	var ci object
	if p.CI != nil {
		ci = object{"evidence_id": p.CI.EvidenceID, "result": p.CI.Result, "required_ci": p.CI.RequiredCI}
	}
	recorded = object{
		"evidence_id": p.EvidenceID, "pr_url": p.PRURL, "base_commit": p.BaseCommit,
		"head_commit": p.HeadCommit, "handed_off_at": p.HandedOffAt, "ci": ci,
	}
	if d.State == implementation.RunStateSucceeded && p.CI != nil {
		delivery = object{"kind": "reviewed_pr", "pr_url": p.PRURL, "base_commit": p.BaseCommit, "head_commit": p.HeadCommit, "handed_off_at": p.HandedOffAt,
			"evidence_ids": []string{p.EvidenceID, p.CI.EvidenceID}, "required_ci": p.CI.RequiredCI}
	}
	return recorded, delivery
}
