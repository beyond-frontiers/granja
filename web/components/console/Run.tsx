import Link from "next/link";
import type { ReactNode } from "react";

import { EffectFacts, FactsTable, heading, panel, usd, type Effect } from "@/components/console/Factory";

type Stop = { code: string; phase: string; message: string; task_id: string | null; attempt_id: string | null };

type Outcome = {
  target_type: string;
  target_id: string;
  outcome: string;
  gap: string | null;
  evidence_ids: string[];
};

type Allowance = { scope: string; used: number; limit: number };

type Evidence = {
  id: string;
  purpose: string;
  producer: string;
  task_id: string | null;
  result: string;
  base_commit: string | null;
  candidate_head: string | null;
  artifact_sha256: string;
  recorded_version: number;
  final_checks: Outcome[];
};

export type RunDetail = {
  run_id: string;
  request_digest: string;
  version: number;
  accepted_at: string;
  updated_at: string;
  deadline_at: string;
  state: string;
  phase: string;
  summary: string;
  stop: Stop | null;
  stop_cause: { stop: Stop; version: number; effect: Effect | null } | null;
  target: { project_id: string; base_branch: string | null; base_commit: string | null; candidate_head: string | null };
  factory: { profile_id: string; revision: string };
  limits: { model_cost_usd_cents: number; run_timeout_seconds: number };
  usage: {
    elapsed_seconds: number;
    accounting: string;
    model_cost_usd_cents: number | null;
    reserved_model_cost_usd_cents: number;
  };
  money: { bound_violated: boolean; remaining_usd_cents: number | null; remaining_not_computed: string; summary: string };
  allowances: { task_attempts: Allowance[]; planning_attempts: Allowance; evaluation_retries: Allowance[] };
  tasks: {
    id: string;
    title: string;
    state: string;
    attempt: number;
    max_attempts: number;
    attempts: { id: string; ordinal: number; state: string; end_cause: string | null }[];
  }[];
  timeline: {
    version: number;
    command: string;
    event: string;
    task_id: string | null;
    attempt_id: string | null;
    from: { state: string; phase: string };
    to: { state: string; phase: string };
    evidence_ids: string[];
    at: string;
  }[];
  invocations: InvocationFacts[];
  requirements: {
    binding_items_known: boolean;
    proof: { evidence_id: string; result: string; base_commit: string; candidate_head: string } | null;
    verified: number;
    mismatch: number;
    not_verified: number;
    heading: string;
  };
  outcomes: Outcome[];
  evidence: Evidence[];
  recorded_pr: {
    evidence_id: string;
    pr_url: string | null;
    base_commit: string;
    head_commit: string;
    handed_off_at: string | null;
    ci: { evidence_id: string; result: string; required_ci: string } | null;
  } | null;
  delivery: { kind: string } | null;
};

// The read model decides the status; the console renders it as is.
export type Trace = { status: string; reason: string | null };

export type InvocationFacts = {
  id: string;
  kind: string;
  gate: string | null;
  role: string;
  started_at: string;
  deadline_at: string;
  claims: { epoch: number; state: string; end_cause: string | null }[];
  effects: Effect[];
  trace: Trace;
};

const traceTexts: Record<string, (trace: Trace) => string> = {
  rejected: trace => `worker trace rejected: ${trace.reason}`,
  awaiting: () => "none received; invocation active",
  none: () => "no worker trace"
};

// The text for every status but accepted, whose figures the invocation page shows.
export function traceText(trace: Trace) {
  return traceTexts[trace.status]?.(trace) ?? `trace status ${trace.status}`;
}

export function claimLines(i: InvocationFacts) {
  return i.claims.map(c => `${c.state}, epoch ${c.epoch}${c.end_cause ? `, end cause ${c.end_cause}` : ""}`);
}

const notRecorded = "not recorded yet";

// Styled only by a known outcome state; any other value is shown verbatim, unstyled.
const outcomeLabels: Record<string, { label: string; className: string }> = {
  verified: { label: "Verified", className: "font-semibold text-emerald-300" },
  mismatch: { label: "Mismatch", className: "font-semibold text-red-300" },
  not_verified: { label: "Not verified", className: "font-semibold text-amber-200" }
};

function OutcomeLabel({ outcome }: { outcome: string }) {
  const known = outcomeLabels[outcome];
  return <span data-outcome={outcome} className={known?.className}>{known?.label ?? outcome}</span>;
}

export function Facts({ facts }: { facts: [string, ReactNode][] }) {
  return (
    <dl className="grid grid-cols-[max-content_1fr] gap-x-4 gap-y-1 max-sm:grid-cols-1">
      {facts.map(([term, value]) => (
        <div key={term} className="contents">
          <dt className="text-app-muted">{term}</dt>
          <dd className="max-sm:mb-2">{value}</dd>
        </div>
      ))}
    </dl>
  );
}

export function Lines({ lines }: { lines: string[] }) {
  return <div>{lines.map(line => <p key={line}>{line}</p>)}</div>;
}

function Header({ run }: { run: RunDetail }) {
  const { stop } = run;
  return (
    <section id="header" className={panel}>
      <h2 className={heading}>Header</h2>
      <p id="position" className="font-semibold">State <code>{run.state}</code> · phase <code>{run.phase}</code></p>
      <p id="summary">{run.summary}</p>
      {stop && (
        <div id="stop">
          <p>
            Stop <code>{stop.code}</code> · phase {stop.phase}
            {stop.task_id && ` · task ${stop.task_id}`}
            {stop.attempt_id && ` · attempt ${stop.attempt_id}`}
          </p>
          <p>{stop.message}</p>
          {run.stop_cause?.effect && <EffectFacts effect={run.stop_cause.effect} />}
        </div>
      )}
      <p className="text-app-muted">Run snapshot version {run.version} · updated_at {run.updated_at}</p>
    </section>
  );
}

function Identity({ run }: { run: RunDetail }) {
  const { target, factory } = run;
  return (
    <section id="identity" className={panel}>
      <h2 className={heading}>Identity</h2>
      <Facts facts={[
        ["Run", run.run_id],
        ["Request digest", run.request_digest],
        ["Project", target.project_id],
        ["Base branch", target.base_branch ?? "not named in the request"],
        ["Base commit", target.base_commit ?? "not yet recorded"],
        ["Candidate head", target.candidate_head ?? "not yet recorded"],
        ["Factory", `profile ${factory.profile_id} · pinned revision ${factory.revision}`],
        ["Accepted", run.accepted_at],
        ["Deadline", run.deadline_at]
      ]} />
    </section>
  );
}

function Requirements({ run }: { run: RunDetail }) {
  const { requirements, outcomes, evidence } = run;
  const proof = requirements.proof;
  return (
    <section id="requirements" className={panel}>
      <h2 className={heading}>Requirements</h2>
      <p id="requirements-heading" className="font-semibold">{requirements.heading}</p>
      {requirements.binding_items_known && (
        <>
          <p id="requirements-counts">
            {requirements.verified} verified · {requirements.mismatch} mismatch · {requirements.not_verified} not verified
          </p>
          {proof && (
            <p id="requirements-proof" className="text-app-muted">
              From final proof {proof.evidence_id} · result {proof.result} · base {proof.base_commit} / head {proof.candidate_head}
            </p>
          )}
          <ul>
            {outcomes.map(item => (
              <li key={`${item.target_type}:${item.target_id}`}>
                <details>
                  <summary className="cursor-pointer py-1">
                    <OutcomeLabel outcome={item.outcome} /> — {item.target_type} {item.target_id}
                  </summary>
                  <div className="pb-2 pl-4">
                    {item.evidence_ids.map(id => {
                      const row = evidence.find(e => e.id === id);
                      return (
                        <p key={id}>
                          Evidence {id}
                          {row && ` · base ${row.base_commit ?? "not recorded"} / head ${row.candidate_head ?? "not recorded"}`}
                        </p>
                      );
                    })}
                    {item.gap && <p>Gap: {item.gap}</p>}
                  </div>
                </details>
              </li>
            ))}
          </ul>
        </>
      )}
    </section>
  );
}

function Tasks({ run }: { run: RunDetail }) {
  return (
    <section id="tasks" className={panel}>
      <h2 className={heading}>Tasks</h2>
      {run.tasks.length === 0 ? <p>{notRecorded}</p> : (
        <FactsTable label="Tasks" columns={["Task", "State", "Attempt", "Wait reason", "Attempts"]}
          rows={run.tasks.map(task => ({
            key: task.id,
            cells: [
              `${task.id} ${task.title}`, task.state, `${task.attempt} of ${task.max_attempts}`, notRecorded,
              task.attempts.length === 0 ? "no attempt recorded" : (
                <Lines key="attempts" lines={task.attempts.map(a =>
                  `attempt ${a.ordinal}: ${a.state}${a.end_cause ? ` · end cause ${a.end_cause}` : ""}`)} />
              )
            ]
          }))} />
      )}
    </section>
  );
}

function Timeline({ run }: { run: RunDetail }) {
  return (
    <section id="timeline" className={panel}>
      <h2 className={heading}>Timeline</h2>
      {run.timeline.length === 0 ? <p>{notRecorded}</p> : (
        <FactsTable label="Transitions in version order"
          columns={["Version", "Time", "Command", "Event", "From → to", "Task / attempt", "Evidence"]}
          rows={run.timeline.map(t => ({
            key: String(t.version),
            cells: [
              String(t.version), t.at, t.command, t.event,
              `${t.from.state}/${t.from.phase} → ${t.to.state}/${t.to.phase}`,
              [t.task_id, t.attempt_id].filter(Boolean).join(" / ") || "none",
              t.evidence_ids.join(", ") || "none"
            ]
          }))} />
      )}
    </section>
  );
}

function allowance(a: Allowance) {
  return `${a.used} of ${a.limit}`;
}

function Money({ run }: { run: RunDetail }) {
  const { usage, money, limits, allowances } = run;
  const retries = allowances.evaluation_retries.map(a => `gate ${a.scope} ${allowance(a)}`).join(", ") || "none recorded";
  return (
    <section id="money" className={panel}>
      <h2 className={heading}>Money and limits</h2>
      <Facts facts={[
        ["Observed", `${usd(usage.model_cost_usd_cents)} (accounting ${usage.accounting})`],
        ["Reserved", usd(usage.reserved_model_cost_usd_cents)],
        ["Limit", usd(limits.model_cost_usd_cents)],
        ["Remaining", money.remaining_usd_cents === null
          ? `not computed: ${money.remaining_not_computed}`
          : usd(money.remaining_usd_cents)],
        ["Elapsed", <>{usage.elapsed_seconds} seconds, accepted_at to updated_at (stored values, no ticking clock) · run limit {limits.run_timeout_seconds} seconds</>],
        ["Allowances", `planning attempts ${allowance(allowances.planning_attempts)} · task attempts ${
          allowances.task_attempts.map(a => `${a.scope} ${allowance(a)}`).join(", ") || "none recorded"
        } · evaluation retries ${retries} · final repairs ${notRecorded}`]
      ]} />
      <p id="money-summary" className="text-app-muted">{money.summary}</p>
    </section>
  );
}

function EvidenceTable({ run }: { run: RunDetail }) {
  const effective = run.requirements.proof?.evidence_id;
  return (
    <section id="evidence" className={panel}>
      <h2 className={heading}>Evidence</h2>
      {run.evidence.length === 0 ? <p>{notRecorded}</p> : (
        <FactsTable label="Evidence in recorded order"
          columns={["ID", "Purpose", "Producer", "Task", "Result", "Base / head", "Digest", "Recorded version", "Final checks"]}
          rows={run.evidence.map(e => ({
            key: e.id,
            cells: [
              e.id, e.id === effective ? `${e.purpose} (effective final proof)` : e.purpose, e.producer, e.task_id ?? "none",
              e.result, `${e.base_commit ?? "not recorded"} / ${e.candidate_head ?? "not recorded"}`, `${e.artifact_sha256} (bytes not retained)`,
              String(e.recorded_version),
              e.final_checks.length === 0 ? "none" : e.final_checks.map((check, i) => (
                <span key={check.target_id}>
                  {i > 0 && " · "}
                  {check.target_type} {check.target_id} <OutcomeLabel outcome={check.outcome} />
                  {check.gap && ` (${check.gap})`}
                </span>
              ))
            ]
          }))} />
      )}
    </section>
  );
}

function TraceCell({ run, invocation }: { run: RunDetail; invocation: InvocationFacts }) {
  if (invocation.trace.status !== "accepted") return <span data-trace={invocation.trace.status}>{traceText(invocation.trace)}</span>;
  return (
    <Link data-trace="accepted" className="text-blue-300 underline"
      href={`/runs/${encodeURIComponent(run.run_id)}/invocations/${encodeURIComponent(invocation.id)}`}>
      trace summary
    </Link>
  );
}

function Invocations({ run }: { run: RunDetail }) {
  return (
    <section id="invocations" className={panel}>
      <h2 className={heading}>Invocations</h2>
      {run.invocations.length === 0 ? <p>{notRecorded}</p> : (
        <FactsTable label="Invocations in begin order" columns={["Invocation", "Role / kind / gate", "Claims", "Effects", "Started", "Deadline", "Worker trace"]}
          rows={run.invocations.map(i => ({
            key: i.id,
            cells: [
              i.id, `${i.role} / ${i.kind} / ${i.gate ?? "no gate"}`,
              i.claims.length === 0 ? "no claim recorded" : <Lines key="claims" lines={claimLines(i)} />,
              i.effects.map(e => `${e.kind}: ${e.state}`).join(" · ") || "no effect recorded",
              i.started_at, i.deadline_at, <TraceCell key="trace" run={run} invocation={i} />
            ]
          }))} />
      )}
    </section>
  );
}

function Delivery({ run }: { run: RunDetail }) {
  const pr = run.recorded_pr;
  return (
    <section id="delivery" className={panel}>
      <h2 className={heading}>Delivery</h2>
      {pr === null ? <p>No reviewed PR recorded.</p> : (
        <Facts facts={[
          ["Pull request", pr.pr_url ?? "URL not recorded"],
          ["Base / head", `${pr.base_commit} / ${pr.head_commit}`],
          ["Handed off", pr.handed_off_at ?? "not recorded"],
          ["Required CI", pr.ci ? `${pr.ci.required_ci || "not recorded"}: ${pr.ci.result} (evidence ${pr.ci.evidence_id})` : "no CI result recorded"],
          ["Evidence", pr.evidence_id],
          ["Accepted as delivery", run.delivery ? "yes: the run succeeded" : `no: the run is ${run.state}`]
        ]} />
      )}
    </section>
  );
}

export function Run({ run }: { run: RunDetail }) {
  return (
    <div id="run" className="space-y-4">
      <Header run={run} />
      <Identity run={run} />
      <Requirements run={run} />
      <Tasks run={run} />
      <Timeline run={run} />
      <Money run={run} />
      <EvidenceTable run={run} />
      <Invocations run={run} />
      <Delivery run={run} />
    </div>
  );
}
