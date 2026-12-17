package handler

import (
	"granja/internal/implementation"
	"granja/internal/repository"
)

func factoryView(v *repository.ConsoleFactoryView) object {
	facts, at := v.Recorded, v.AtReadTime
	return object{
		"api_version": implementation.APIVersion,
		"recorded": object{
			"held_slots": facts.HeldSlots, "capacity": facts.Capacity,
			"agents": rows(facts.Agents, func(a repository.ConsoleAgent) object {
				return object{"run_id": a.RunID, "invocation_id": a.InvocationID, "claim_epoch": a.ClaimEpoch, "claim_state": a.ClaimState, "renewed_at": a.RenewedAt, "abort_state": a.AbortState}
			}),
			"needs_attention": rows(facts.NeedsAttention, func(a repository.ConsoleAttention) object {
				return object{"reason": a.Reason, "run_id": a.RunID, "stop_cause": stopCause(a.StopCause), "effect": effect(a.Effect)}
			}),
			"spend": factorySpend(facts.Spend),
			"queue": object{
				"runs": rows(facts.Queue.Runs, func(r repository.ConsoleQueuedRun) object {
					return object{"run_id": r.RunID, "accepted_at": r.AcceptedAt}
				}),
				"invocations": rows(facts.Queue.Invocations, func(i repository.ConsoleQueuedInvocation) object {
					return object{"run_id": i.RunID, "invocation_id": i.InvocationID, "kind": i.Kind, "started_at": i.StartedAt}
				}),
			},
		},
		"at_read_time": object{
			"read_at": at.ReadAt,
			"expired_leases": rows(at.ExpiredLeases, func(l repository.ConsoleExpiredLease) object {
				return object{"run_id": l.RunID, "invocation_id": l.InvocationID, "claim_epoch": l.ClaimEpoch, "lease_expires_at": l.LeaseExpiresAt}
			}),
			"past_deadline": rows(at.PastDeadline, func(d repository.ConsolePastDeadline) object {
				return object{"run_id": d.RunID, "state": d.State, "deadline_at": d.DeadlineAt}
			}),
		},
	}
}

func factorySpend(s repository.ConsoleSpend) object {
	var total object
	if t := s.Total; t != nil {
		total = object{"model_cost_usd_cents": t.ModelCostUSDCents, "reserved_model_cost_usd_cents": t.ReservedModelCostUSDCents,
			"included_runs": t.IncludedRuns, "unknown_accounting_runs": t.UnknownAccountingRuns, "note": t.Note}
	}
	return object{"total": total, "runs": rows(s.Runs, func(r repository.ConsoleRunSpend) object {
		return object{"run_id": r.RunID, "model_cost_usd_cents": r.ModelCostUSDCents, "reserved_model_cost_usd_cents": r.ReservedModelCostUSDCents, "accounting": r.Accounting}
	})}
}
