// TS1 wire record. internal/observation owns the schema and derives the figures.
import { hasDuplicateKey } from "./protocol.ts";

const cap = 262144;
const semconv = "semantic-conventions-genai@v0.1.0";
const input = "gen_ai.usage.input_tokens";
const output = "gen_ai.usage.output_tokens";
const toolName = "gen_ai.tool.name";
const outcome = "granja.tool.outcome";
const op = "gen_ai.operation.name";
const duration = "granja.duration_ms";
export const validId = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;
const validName = /^[A-Za-z0-9][A-Za-z0-9._:/@-]{0,127}$/;

interface Tokens { [input]: number; [output]: number }
export interface TraceCall extends Tokens {
  [op]: "chat";
  "granja.call_id": string;
  "gen_ai.request.model": string;
  "gen_ai.provider.name"?: string;
  "granja.cost.source": "provider" | "catalog" | "unknown";
  "granja.cost.usd"?: number;
  "granja.retry"?: boolean;
  "error.type"?: string;
  [duration]?: number;
}
interface Tool { [toolName]: string; [outcome]?: "success" | "error" }
export interface TraceTool extends Tool {
  [op]: "execute_tool";
  "gen_ai.tool.call.id"?: string;
  [duration]?: number;
}
interface CallAggregate extends Tokens { count: number; models: string[]; retries?: number }
interface ToolCount extends Tool { count: number }
interface Root { [op]: "invoke_agent"; [duration]?: number }

// Keep prefixes in wire order. Halve the retained window until both tails,
// including their aggregates, fit. Never discard a figure for a tighter fit.
export function buildSummary(calls: TraceCall[], tools: TraceTool[], root: Root = { [op]: "invoke_agent" },
  callAggregate?: CallAggregate, toolAggregate?: ToolCount[]) {
  const summary = {
    command: "trace_summary", "granja.trace.schema": "1", "granja.trace.semconv": semconv,
    root, calls, tools, truncated: !!(callAggregate || toolAggregate),
    ...(callAggregate && { call_aggregate: callAggregate }), ...(toolAggregate && { tool_aggregate: toolAggregate }),
  };
  let size = Math.max(calls.length, tools.length);
  while (Buffer.byteLength(JSON.stringify(summary)) > cap) {
    if (!size || callAggregate || toolAggregate) throw new Error("trace aggregates exceed cap");
    size = Math.floor(size / 2);
    summary.truncated = true;
    if (calls.length > size) {
      summary.calls = calls.slice(0, size);
      const tail = calls.slice(size);
      summary.call_aggregate = {
        count: tail.length, models: [...new Set(tail.map(call => call["gen_ai.request.model"]))],
        [input]: tail.reduce((n, c) => n + c[input], 0), [output]: tail.reduce((n, c) => n + c[output], 0),
        ...(tail.every(c => c["granja.retry"] !== undefined) && { retries: tail.filter(c => c["granja.retry"]).length }),
      };
    }
    if (tools.length > size) {
      summary.tools = tools.slice(0, size);
      const counts = new Map<string, ToolCount>();
      for (const tool of tools.slice(size)) {
        const key = JSON.stringify([tool[toolName], tool[outcome]]);
        const entry = counts.get(key) ?? { count: 0, [toolName]: tool[toolName], ...(tool[outcome] && { [outcome]: tool[outcome] }) };
        entry.count++;
        counts.set(key, entry);
      }
      summary.tool_aggregate = [...counts.values()];
    }
  }
  return summary;
}

type ObjectValue = Record<string, unknown>;
function object(v: unknown): v is ObjectValue { return !!v && typeof v === "object" && !Array.isArray(v); }
function integer(v: unknown): v is number { return typeof v === "number" && Number.isSafeInteger(v) && v >= 0; }
function fields(value: ObjectValue, required: string[], optional: string[] = []) {
  return required.every(k => Object.hasOwn(value,k)) && Object.keys(value).every(k => required.includes(k) || optional.includes(k));
}
function unique(set: Set<string>, id: unknown) {
  if (typeof id !== "string" || !validId.test(id) || set.has(id)) return false;
  set.add(id);
  return true;
}

// Match DecodeTraceSummary's rejection precedence. The worker checks the exact
// serialized payload before sending; no diagnostic or unknown field gets out.
export function rejection(raw: string): string | undefined {
  if (Buffer.byteLength(raw) > cap) return "oversized";
  const malformed = "malformed";
  let s: unknown;
  try { s = JSON.parse(raw); } catch { return malformed; }
  if (!object(s) || hasDuplicateKey(raw)) return malformed;
  if (s["granja.trace.schema"] !== "1") return "unknown_schema";
  if (!fields(s, ["command", "granja.trace.schema", "granja.trace.semconv", "root", "calls", "tools", "truncated"], ["call_aggregate", "tool_aggregate"]) ||
      s.command !== "trace_summary" || s["granja.trace.semconv"] !== semconv ||
      s.truncated !== ("call_aggregate" in s || "tool_aggregate" in s) || !Array.isArray(s.calls) || !Array.isArray(s.tools)) return malformed;
  const timed = (v: ObjectValue) => !(duration in v) || integer(v[duration]);
  if (!object(s.root) || !fields(s.root,[op],[duration]) || s.root[op] !== "invoke_agent" || !timed(s.root)) return malformed;
  const names: string[] = [];
  function name(v: unknown) {
    if (typeof v !== "string" || !v) return false;
    names.push(v);
    return true;
  }
  const ids = new Set<string>();
  let inputs = 0, outputs = 0;
  function tokens(v: ObjectValue) {
    if (!integer(v[input]) || !integer(v[output])) return false;
    inputs += v[input]; outputs += v[output];
    return integer(inputs) && integer(outputs);
  }
  for (const c of s.calls as unknown[]) {
    if (!object(c) || !fields(c, [op, "granja.call_id", "gen_ai.request.model", input, output, "granja.cost.source"],
      ["gen_ai.provider.name", "granja.cost.usd", "granja.retry", "error.type", duration]) || c[op] !== "chat" ||
      !unique(ids,c["granja.call_id"]) || !tokens(c) || !timed(c) || !name(c["gen_ai.request.model"]) ||
      ("error.type" in c && !name(c["error.type"])) || ("gen_ai.provider.name" in c && !name(c["gen_ai.provider.name"])) ||
      ("granja.retry" in c && typeof c["granja.retry"] !== "boolean")) return malformed;
    const source = c["granja.cost.source"], usd = c["granja.cost.usd"];
    if (source !== "provider" && source !== "catalog" && source !== "unknown") return malformed;
    if (usd === undefined ? source !== "unknown" : typeof usd !== "number" || !Number.isFinite(usd) || usd < 0) return malformed;
  }
  const a = s.call_aggregate;
  if (a !== undefined && (!object(a) || !fields(a,["count","models",input,output],["retries"]) || !tokens(a) ||
      !integer(a.count) || !a.count || !integer(s.calls.length+a.count) || !Array.isArray(a.models) || !a.models.length ||
      !a.models.every(name) || new Set(a.models).size !== a.models.length ||
      ("retries" in a && (!integer(a.retries) || a.retries > a.count)))) return malformed;
  ids.clear();
  const totals = new Map<string,number>();
  function tool(v: ObjectValue, count: number) {
    const key = v[toolName];
    if (typeof key !== "string" || !name(key) || (outcome in v && v[outcome] !== "success" && v[outcome] !== "error")) return false;
    const total = (totals.get(key) ?? 0) + count;
    totals.set(key,total);
    return integer(total);
  }
  for (const t of s.tools as unknown[]) {
    if (!object(t) || !fields(t,[op,toolName],["gen_ai.tool.call.id",outcome,duration]) || !timed(t) || t[op] !== "execute_tool" ||
      !tool(t,1) || ("gen_ai.tool.call.id" in t && !unique(ids,t["gen_ai.tool.call.id"]))) return malformed;
  }
  if ("tool_aggregate" in s) {
    if (!Array.isArray(s.tool_aggregate) || !s.tool_aggregate.length) return malformed;
    const seen = new Set<string>();
    for (const t of s.tool_aggregate as unknown[]) {
      if (!object(t) || !fields(t,[toolName,"count"],[outcome]) || !integer(t.count) || !t.count || !tool(t,t.count)) return malformed;
      const key = JSON.stringify([t[toolName], t[outcome]]);
      if (seen.has(key)) return malformed;
      seen.add(key);
    }
  }
  return names.every(n => validName.test(n)) ? undefined : "free_text";
}
