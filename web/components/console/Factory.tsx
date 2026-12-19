import type { ReactNode } from "react";

type Invocation = { run_id: string; invocation_id: string };

export type Effect = {
  operation_id: string;
  invocation_id: string;
  kind: string;
  state: string;
  intended_version: number;
  outcome_version: number | null;
};

type StopCause = {
  stop: { code: string; phase: string; message: string; task_id: string | null; attempt_id: string | null };
  version: number;
  effect: Effect | null;
};

type Spend = {
  runs: {
    run_id: string;
    accounting: string;
    model_cost_usd_cents: number | null;
    reserved_model_cost_usd_cents: number;
  }[];
  total: {
    included_runs: number;
    model_cost_usd_cents: number;
    reserved_model_cost_usd_cents: number;
    note: string;
  } | null;
};

export type FactoryView = {
  recorded: {
    held_slots: number;
    capacity: string;
    agents: (Invocation & {
      claim_epoch: number;
      claim_state: string;
      renewed_at: string | null;
      abort_state: string | null;
    })[];
    needs_attention: {
      run_id: string;
      reason: string;
      stop_cause: StopCause | null;
      effect: Effect | null;
    }[];
    spend: Spend;
    queue: {
      runs: { run_id: string; accepted_at: string }[];
      invocations: (Invocation & { kind: string; started_at: string })[];
    };
  };
  at_read_time: {
    read_at: string;
    expired_leases: (Invocation & { claim_epoch: number; lease_expires_at: string })[];
    past_deadline: { run_id: string; state: string; deadline_at: string }[];
  };
};

export const panel = "space-y-3 rounded-lg border border-app-border bg-app-panel p-4 text-sm [overflow-wrap:anywhere]";
export const heading = "text-lg font-semibold";
const list = "divide-y divide-app-border [&>li]:py-3";

export function FactsTable({ label, columns, rows }: {
  label: string;
  columns: string[];
  rows: { key: string; cells: ReactNode[] }[];
}) {
  return (
    <table aria-label={label} role="table" className="w-full text-left max-md:block">
      <thead role="rowgroup" className="text-app-muted max-md:sr-only">
        <tr role="row">
          {columns.map(column => <th key={column} scope="col" className="pb-2 pr-3 font-medium">{column}</th>)}
        </tr>
      </thead>
      <tbody role="rowgroup" className="max-md:block">
        {rows.map(({ key, cells }) => (
          <tr role="row" key={key} className="border-t border-app-border max-md:block max-md:py-2">
            {cells.map((cell, i) => (
              <td role="cell" key={columns[i]} className="py-1 align-top max-md:grid max-md:grid-cols-[35%_1fr] max-md:gap-2 md:py-3 md:pr-4">
                <span aria-hidden="true" className="text-app-muted md:hidden">{columns[i]}</span>
                {cell}
              </td>
            ))}
          </tr>
        ))}
      </tbody>
    </table>
  );
}

export function EffectFacts({ effect }: { effect: Effect }) {
  return (
    <div>
      <p>{effect.kind}: {effect.state} · invocation {effect.invocation_id}</p>
      <details>
        <summary className="cursor-pointer text-app-muted">Operation {effect.operation_id}</summary>
        Intended version {effect.intended_version} · outcome version {effect.outcome_version ?? "not recorded"}
      </details>
    </div>
  );
}

function StopFacts({ cause }: { cause: StopCause }) {
  const { stop, version, effect } = cause;
  return (
    <div>
      <p>
        Stop <code>{stop.code}</code> · phase {stop.phase} · version {version}
        {stop.task_id && ` · task ${stop.task_id}`}
        {stop.attempt_id && ` · attempt ${stop.attempt_id}`}
      </p>
      <p>{stop.message}</p>
      {effect && <EffectFacts effect={effect} />}
    </div>
  );
}

function Attention({ view }: { view: FactoryView }) {
  const { needs_attention } = view.recorded;
  const { read_at, expired_leases, past_deadline } = view.at_read_time;
  return (
    <section id="attention" className={panel}>
      <h2 className={heading}>Needs attention</h2>
      {needs_attention.length === 0 && <p>No recorded attention rows</p>}
      <ul className={list}>
        {needs_attention.map(({ run_id, reason, stop_cause, effect }) => (
          <li key={`${run_id}:${reason}:${effect?.operation_id}`} className="grid gap-2 md:grid-cols-[35%_1fr]">
            <div>
              <code>{reason}</code>
              <p className="text-app-muted">Run {run_id}</p>
            </div>
            {stop_cause && <StopFacts cause={stop_cause} />}
            {effect && <EffectFacts effect={effect} />}
          </li>
        ))}
      </ul>
      <h3 className="font-semibold">At server read time · <time>{read_at}</time></h3>
      <ul className={list}>
        {expired_leases.map(lease => (
          <li key={`${lease.run_id}:${lease.invocation_id}`}>
            Expired lease · {lease.lease_expires_at} · run {lease.run_id} · invocation {lease.invocation_id} · epoch {lease.claim_epoch}
          </li>
        ))}
        {past_deadline.map(run => (
          <li key={run.run_id}>Past deadline · {run.deadline_at} · run {run.run_id} · {run.state}</li>
        ))}
      </ul>
    </section>
  );
}

export function usd(cents: number | null) {
  return cents === null ? "unknown" : `US$${(cents / 100).toFixed(2)}`;
}

function Spending({ spend: { runs, total } }: { spend: Spend }) {
  return (
    <section id="spend" className={panel}>
      <h2 className={heading}>Spend</h2>
      {total && (
        <div>
          {total.included_runs === 0 ? <p>no run with known accounting</p> : (
            <p>
              Total with known accounting (runs: {total.included_runs}) · observed {usd(total.model_cost_usd_cents)}
              {" · "}reserved {usd(total.reserved_model_cost_usd_cents)}
            </p>
          )}
          <p className="text-app-muted">{total.note}</p>
        </div>
      )}
      <FactsTable label="Spend per run" columns={["Run", "Observed", "Reserved", "Accounting"]}
        rows={runs.map(run => ({
          key: run.run_id,
          cells: [run.run_id, usd(run.model_cost_usd_cents), usd(run.reserved_model_cost_usd_cents), run.accounting]
        }))} />
    </section>
  );
}

export function Factory({ view }: { view: FactoryView }) {
  const { agents, held_slots, capacity, spend, queue } = view.recorded;
  return (
    <>
      {!spend.total && <p>no runs recorded in this database</p>}
      <section id="agents" className={panel}>
        <h2 className={heading}>Agents</h2>
        <p>{held_slots} held slots · {capacity}</p>
        <FactsTable label="Held agent slots" columns={["Run", "Invocation", "Claim", "Lease renewed", "Abort"]}
          rows={agents.map(agent => ({
            key: `${agent.run_id}:${agent.invocation_id}`,
            cells: [agent.run_id, agent.invocation_id, `${agent.claim_state}, epoch ${agent.claim_epoch}`,
              agent.renewed_at ?? "not recorded", agent.abort_state ?? "none"]
          }))} />
      </section>
      <Attention view={view} />
      <Spending spend={spend} />
      <section id="queue" className={panel}>
        <h2 className={heading}>Queue</h2>
        <p>{held_slots} held slots</p>
        {!queue.runs.length && !queue.invocations.length && <p>No queued runs or unclaimed invocations</p>}
        <ul className={list}>
          {queue.runs.map(run => (
            <li key={run.run_id}>Queued run {run.run_id} · accepted {run.accepted_at}</li>
          ))}
          {queue.invocations.map(item => (
            <li key={`${item.run_id}:${item.invocation_id}`}>
              Unclaimed invocation {item.invocation_id} · {item.kind} · run {item.run_id} · started {item.started_at}
            </li>
          ))}
        </ul>
      </section>
    </>
  );
}
