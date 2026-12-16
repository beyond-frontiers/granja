import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { buildSummary, rejection, type TraceCall, type TraceTool } from "../src/summary.ts";
import { InvocationTrace, RetryMarkers, toolOutcome } from "../src/trace.ts";

const fixture = (file: string) => readFileSync(new URL(`../../internal/observation/testdata/${file}`, import.meta.url), "utf8");
const cases = JSON.parse(fixture("cases.json"));
for (const { file } of cases.accepted) {
  test(`TS1 accepts ${file}`, () => {
    const raw = fixture(file);
    assert.equal(rejection(raw), undefined);
    const { calls, tools, root, ...rest } = JSON.parse(raw);
    const rebuilt = buildSummary(calls, tools, root, rest.call_aggregate, rest.tool_aggregate);
    assert.deepEqual(rebuilt, JSON.parse(raw));
  });
}
for (const { file, reason } of cases.rejected) {
  test(`TS1 rejects ${file}`, () => assert.equal(rejection(fixture(file)), reason));
}

test("TS1 payload byte cap and folds preserve every figure", () => {
  const full = fixture("valid-two-models.json").padEnd(262144);
  assert.equal(rejection(full), undefined);
  assert.equal(rejection(full + " "), "oversized");
  const calls: TraceCall[] = Array.from({ length: 3000 }, (_, i) => ({
    "gen_ai.operation.name": "chat", "granja.call_id": `call-${i}`, "gen_ai.request.model": `m-${i%2}`,
    "gen_ai.usage.input_tokens": 7, "gen_ai.usage.output_tokens": 2, "granja.cost.source": "unknown",
    ...(i === 2999 ? {} : { "granja.retry": i%2 === 1 }),
  }));
  const tools: TraceTool[] = Array.from({ length: 3000 }, (_, i) => ({
    "gen_ai.operation.name": "execute_tool", "gen_ai.tool.name": "read", ...(i%2 ? { "granja.tool.outcome": "success" as const } : {}),
  }));
  const summary = buildSummary(calls, tools);
  assert.equal(rejection(JSON.stringify(summary)), undefined);
  assert.ok(summary.truncated && summary.call_aggregate && summary.tool_aggregate);
  const folded = summary.call_aggregate;
  assert.equal(folded.count + summary.calls.length, 3000);
  assert.equal(folded["gen_ai.usage.input_tokens"], folded.count*7);
  assert.equal(folded["gen_ai.usage.output_tokens"], folded.count*2);
  assert.equal(folded.retries, undefined);
  assert.deepEqual([...folded.models].sort(), ["m-0", "m-1"]);
  for (const outcome of ["success", undefined]) {
    const count: (typeof summary.tool_aggregate)[number] | undefined = summary.tool_aggregate.find(t => t["granja.tool.outcome"] === outcome);
    assert.equal(count?.["gen_ai.tool.name"], "read");
    assert.equal(count!.count + summary.tools.filter(t => t["granja.tool.outcome"] === outcome).length, 1500);
  }
  const marked = buildSummary(calls.slice(0,-1), []);
  assert.equal(marked.call_aggregate!.retries! + marked.calls.filter(c => c["granja.retry"]).length,1499);
});

test("true dominates unknown, unknown dominates first", () => {
  const markers = new RetryMarkers();
  const phase = { "task.id": 8, "task.name": "pi.generation", phase: "request", attempt: 1, resumed: false };
  assert.equal(markers.request(undefined), undefined);
  assert.equal(markers.request({ ...phase, attempt: undefined }), undefined);
  assert.equal(markers.request({ ...phase, "task.id": 7, resumed: undefined }), undefined);
  assert.equal(markers.request(phase), false);
  assert.equal(markers.request(phase), true);
  assert.equal(markers.request({ ...phase, "task.id": 9, resumed: true }), true);
  markers.observe({ ...phase, "task.id": 10, phase: "prepare", resumed: true });
  assert.equal(markers.request({ ...phase, "task.id": 10 }), undefined);
  assert.equal(markers.request({ ...phase, "task.id": 10 }), true);
  assert.equal(markers.request({ ...phase, "task.id": 10, attempt: 2 }), true);
});

test("meter amounts distinguish billed, estimated and unavailable; missing telemetry never implies first", async () => {
  const trace = new InvocationTrace();
  for (const [ref, cost] of [0, 0.05, undefined].entries()) {
    trace.record("faux", "model", undefined, {
      ref, call_id: `call-${ref}`, outcome: "completed",
      usage: { input: 1, output: 2, cache_read: 3, cache_write: 4, cost_from_provider: ref === 0 },
    }, cost);
  }
  const summary = await trace.summary({ entries: async () => ({ items: [] }) });
  assert.ok(summary);
  assert.deepEqual(summary.calls.map(call => call["granja.cost.source"]), ["provider", "catalog", "unknown"]);
  assert.deepEqual(summary.calls.map(call => call["granja.cost.usd"]), [0, 0.05, undefined]);
  assert.ok(summary.calls.every(call => !("granja.retry" in call)));
  assert.equal(rejection(JSON.stringify(summary)), undefined);
});

test("diagnostics, absent results and tool errors are not successes", () => {
  assert.equal(toolOutcome(undefined, []), undefined);
  assert.equal(toolOutcome(true, []), "error");
  assert.equal(toolOutcome(false, []), "success");
  for (const code of ["interrupted", "restart_limit", "blocked", "aborted", "invalid_arguments", "tool_unavailable"]) {
    assert.equal(toolOutcome(false, [{ code }]), "error");
  }
});
