import { heading, panel } from "@/components/console/Factory";
import { Facts, Lines, claimLines, traceText, type InvocationFacts } from "@/components/console/Run";

// TS1's figures as the operator API derives them from an accepted summary.
type Figures = {
  models: string[];
  calls: number;
  input_tokens: number;
  output_tokens: number;
  retries: number | null;
  tools: Record<string, { calls: number; by_outcome: Record<string, number>; not_recorded: number }>;
};

export type InvocationDetail = {
  run_id: string;
  invocation: InvocationFacts;
  figures: Figures | null;
};

function toolLines(tools: Figures["tools"]) {
  return Object.keys(tools).sort().map(name => {
    const tool = tools[name];
    const outcomes = Object.keys(tool.by_outcome).sort().map(outcome => `${outcome} ${tool.by_outcome[outcome]}`);
    if (tool.not_recorded > 0) outcomes.push(`not recorded ${tool.not_recorded}`);
    return `${name}: ${tool.calls} ${tool.calls === 1 ? "call" : "calls"} (${outcomes.join(", ")})`;
  });
}

function FiguresFacts({ figures }: { figures: Figures }) {
  const tools = toolLines(figures.tools);
  return (
    <Facts facts={[
      ["Models", figures.models.join(", ") || "none"],
      ["Call records", String(figures.calls)],
      ["Input tokens", String(figures.input_tokens)],
      ["Output tokens", String(figures.output_tokens)],
      ["Tool calls", tools.length === 0 ? "none" : <Lines key="tools" lines={tools} />],
      ["Retries", figures.retries === null ? "retries not recorded" : String(figures.retries)]
    ]} />
  );
}

export function Invocation({ detail }: { detail: InvocationDetail }) {
  const { invocation, figures } = detail;
  const accepted = invocation.trace.status === "accepted";
  return (
    <div id="invocation" className="space-y-4">
      <section id="control" className={panel}>
        <h2 className={heading}>Control facts</h2>
        <Facts facts={[
          ["Run", detail.run_id],
          ["Role / kind / gate", `${invocation.role} / ${invocation.kind} / ${invocation.gate ?? "no gate"}`],
          ["Claims", invocation.claims.length === 0 ? "no claim recorded" : <Lines key="claims" lines={claimLines(invocation)} />],
          ["Effects", invocation.effects.map(e => `${e.kind}: ${e.state}`).join(" · ") || "no effect recorded"],
          ["Started", invocation.started_at],
          ["Deadline", invocation.deadline_at]
        ]} />
      </section>
      <section id="trace" className={panel}>
        <h2 className={heading}>Worker trace</h2>
        {accepted && figures ? (
          <>
            <p id="trace-status">trace summary accepted · figures as the worker reported them</p>
            <FiguresFacts figures={figures} />
          </>
        ) : (
          <p id="trace-status">{traceText(invocation.trace)}</p>
        )}
      </section>
    </div>
  );
}
