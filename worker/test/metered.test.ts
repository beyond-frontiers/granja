import { testHome, testRunnerVariable } from "./allowlisted-env.ts";
import assert from "node:assert/strict";
import { readdirSync } from "node:fs";
import { homedir } from "node:os";
import { test } from "node:test";
import {
  createModels,
  fauxAssistantMessage,
  isRetryableAssistantError,
  type AssistantMessage,
  type ClassifierModel,
  type Context,
  type ImageModel,
  type Provider,
  type Usage,
} from "@earendil-works/pi-ai";
import { billedFaux, type ScriptedResponse } from "../src/billed-faux.ts";
import { dollarsToMicros, meteredProvider, modelRequestDenied, settlementOf, type Meter, type MeterAnswer, type Settlement } from "../src/metered.ts";

// A meter double: it records the order of reserves, faux arrivals and
// settlements, and answers each reserve with answer(ref).
class FakeMeter implements Meter {
  readonly events: string[] = [];
  readonly settlements: Settlement[] = [];
  #refs = 0;
  readonly answer: (ref: number) => MeterAnswer | Promise<MeterAnswer>;
  constructor(answer: (ref: number) => MeterAnswer | Promise<MeterAnswer>) {
    this.answer = answer;
  }
  async reserve(provider: string, modelId: string): Promise<MeterAnswer> {
    this.events.push(`reserve ${provider}/${modelId}`);
    return this.answer(++this.#refs);
  }
  settle(settlement: Settlement): void {
    this.events.push(`settle ${settlement.ref} ${settlement.call_id} ${settlement.outcome}`);
    this.settlements.push(settlement);
  }
}

const grantAll = (ref: number): MeterAnswer => ({ granted: true, ref, callId: `call-${ref}` });
const denyAll = (ref: number): MeterAnswer => ({ granted: false, ref, code: "budget" });

function setup(answer: (ref: number) => MeterAnswer | Promise<MeterAnswer> = grantAll, inner?: (provider: Provider) => Provider) {
  const meter = new FakeMeter(answer);
  const faux = billedFaux({ onArrival: async () => void meter.events.push("faux") });
  const provider = meteredProvider(inner ? inner(faux.provider) : faux.provider, meter);
  const models = createModels();
  models.setProvider(provider);
  return { meter, faux, provider, models, model: faux.model() };
}

const context: Context = { messages: [{ role: "user", content: "hello", timestamp: 0 }] };

const billedResponse = (dollars: number): ScriptedResponse => ({
  usage: { input: 10, output: 5, cache_read: 2, cache_write: 1, cost_total: dollars, total_from_provider: true },
});

test("the test process runs pi-ai in the allowlisted environment", () => {
  assert.deepEqual(Object.keys(process.env).filter((name) => name !== testRunnerVariable).sort(), ["HOME", "LANG", "PATH", "TMPDIR"]);
  assert.equal(homedir(), testHome);
  assert.deepEqual(readdirSync(testHome), []);
});

test("the metered provider exposes only the permitted keys", () => {
  const { provider, faux } = setup();
  const permitted = ["auth", "baseUrl", "getModels", "headers", "id", "name", "stream", "streamSimple"];
  assert.deepEqual(Object.keys(provider).filter((key) => !permitted.includes(key)), []);
  assert.equal(typeof provider.stream, "function");
  assert.equal(typeof provider.streamSimple, "function");
  for (const unmetered of ["fetchDeferred", "cancelDeferred", "generateImages", "classify", "refreshModels", "filterModels", "getAllModels", "filterAllModels"]) {
    assert.equal(unmetered in provider, false, unmetered);
  }
  // The inner faux does support deferred responses: leaving them out is what refuses them.
  assert.equal(typeof faux.provider.fetchDeferred, "function");
  assert.equal(typeof faux.provider.cancelDeferred, "function");
});

test("every request reserves first and settles after: stream, streamSimple and completeSimple", async () => {
  const { meter, faux, models, model } = setup();
  faux.script([billedResponse(0.0001), billedResponse(0.0123456), billedResponse(0.02)]);
  const results = [
    await models.stream(model, context).result(),
    await models.streamSimple(model, context).result(),
    await models.completeSimple(model, context),
  ];
  assert.deepEqual(results.map((message) => message.stopReason), ["stop", "stop", "stop"]);
  assert.deepEqual(meter.events, [
    "reserve faux/faux-1", "faux", "settle 1 call-1 completed",
    "reserve faux/faux-1", "faux", "settle 2 call-2 completed",
    "reserve faux/faux-1", "faux", "settle 3 call-3 completed",
  ]);
  assert.deepEqual(meter.settlements.map((settlement) => settlement.usage), [100, 12346, 20000].map((micros) => ({
    input: 10, output: 5, cache_read: 2, cache_write: 1, cost_usd_micros: micros, cost_from_provider: true,
  })));
});

test("maxRetries is forced to 0 and deferred is stripped before the faux", async () => {
  const { faux, models, model } = setup();
  faux.script([billedResponse(0.01), billedResponse(0.01)]);
  const simple = await models.streamSimple(model, context, { maxRetries: 3, deferred: { window: "1h" } }).result();
  const plain = await models.stream(model, context, { maxRetries: 2 }).result();
  assert.equal(simple.stopReason, "stop");
  assert.equal(plain.stopReason, "stop");
  assert.deepEqual(faux.received, [{ maxRetries: 0, deferred: false }, { maxRetries: 0, deferred: false }]);
});

test("a denied request never reaches the faux and fails with a fixed, non-retryable text", async () => {
  const { meter, faux, models, model } = setup(denyAll);
  faux.script([billedResponse(0.01)]);
  const result = await models.streamSimple(model, context).result();
  assert.equal(result.stopReason, "error");
  assert.equal(result.errorMessage, modelRequestDenied);
  assert.equal(modelRequestDenied, "model_request_denied");
  assert.equal(isRetryableAssistantError(result), false);
  assert.deepEqual(result.content, []);
  assert.equal(faux.state.callCount, 0);
  assert.deepEqual(meter.events, ["reserve faux/faux-1"]);
});

test("a request aborted while it awaits its grant is settled aborted and never sent", async () => {
  let grant: (answer: MeterAnswer) => void = () => {};
  const { meter, faux, models, model } = setup((ref) => new Promise((resolve) => (grant = () => resolve(grantAll(ref)))));
  faux.script([billedResponse(0.01)]);
  const controller = new AbortController();
  const pending = models.streamSimple(model, context, { signal: controller.signal }).result();
  while (meter.events.length === 0) await new Promise((resolve) => setImmediate(resolve));
  controller.abort();
  grant(grantAll(1));
  const result = await pending;
  assert.equal(result.stopReason, "aborted");
  assert.equal(faux.state.callCount, 0);
  assert.deepEqual(meter.settlements, [{ ref: 1, call_id: "call-1", outcome: "aborted" }]);
});

test("an inner provider that throws settles failed without usage", async () => {
  const { meter, models, model } = setup(grantAll, (faux) => ({
    ...faux,
    streamSimple: () => {
      throw new Error("inner failure text that must not leak");
    },
  }));
  const result = await models.streamSimple(model, context).result();
  assert.equal(result.stopReason, "error");
  assert.doesNotMatch(result.errorMessage ?? "", /must not leak/);
  assert.deepEqual(meter.settlements, [{ ref: 1, call_id: "call-1", outcome: "failed" }]);
});

test("the settlement maps the final message: billed, estimated, missing, failed, aborted", () => {
  const usage = (cost: Partial<Usage["cost"]>, tokens: Partial<Usage> = {}): Usage => ({
    input: 10, output: 5, cacheRead: 2, cacheWrite: 1, totalTokens: 18,
    cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0, ...cost },
    ...tokens,
  });
  const message = (stopReason: AssistantMessage["stopReason"], messageUsage: Usage): AssistantMessage => ({
    ...fauxAssistantMessage("x", { stopReason }), usage: messageUsage,
  });
  const tokens = { input: 10, output: 5, cache_read: 2, cache_write: 1 };
  const billedUsage = usage({ total: 0.0001, totalFromProvider: true });
  const { usage: _dropped, ...withoutUsage } = message("stop", billedUsage);
  for (const [name, final, want] of [
    ["billed", message("stop", billedUsage), { outcome: "completed", usage: { ...tokens, cost_usd_micros: 100, cost_from_provider: true } }],
    ["billed tool use", message("toolUse", billedUsage), { outcome: "completed", usage: { ...tokens, cost_usd_micros: 100, cost_from_provider: true } }],
    ["catalog estimate", message("stop", usage({ total: 0.002, totalFromProvider: false })), { outcome: "completed", usage: { ...tokens, cost_from_provider: false } }],
    ["amount without totalFromProvider", message("stop", usage({ total: 0.002 })), { outcome: "completed", usage: { ...tokens, cost_from_provider: false } }],
    ["billed amount that is not a number", message("stop", usage({ total: Number.NaN, totalFromProvider: true })), { outcome: "completed", usage: { ...tokens, cost_from_provider: false } }],
    ["negative billed amount", message("stop", usage({ total: -0.01, totalFromProvider: true })), { outcome: "completed", usage: { ...tokens, cost_from_provider: false } }],
    ["missing usage", withoutUsage as AssistantMessage, { outcome: "completed" }],
    ["fractional tokens", message("stop", usage({ total: 0.01, totalFromProvider: true }, { output: 1.5 })), { outcome: "completed" }],
    ["negative tokens", message("stop", usage({ total: 0.01, totalFromProvider: true }, { input: -1 })), { outcome: "completed" }],
    ["billed failure", message("error", billedUsage), { outcome: "failed", usage: { ...tokens, cost_usd_micros: 100, cost_from_provider: true } }],
    ["failure with an estimate", message("error", usage({ total: 0.002 })), { outcome: "failed", usage: { ...tokens, cost_from_provider: false } }],
    ["aborted", message("aborted", usage({ total: 0 })), { outcome: "aborted", usage: { ...tokens, cost_from_provider: false } }],
    ["deferred", message("deferred", billedUsage), { outcome: "failed", usage: { ...tokens, cost_usd_micros: 100, cost_from_provider: true } }],
    ["no final message", undefined, { outcome: "failed" }],
  ] as const) {
    assert.deepEqual(settlementOf(final), want, name);
  }
});

test("dollars convert exactly to micro-dollars, rounded up", () => {
  for (const [dollars, micros] of [
    [0, 0],
    [0.0001, 100],
    [0.000123, 123], // Math.ceil(0.000123 * 1e6) is 124
    [4.03, 4030000], // Math.ceil(4.03 * 1e6) is 4030001
    [0.000001, 1],
    [0.0000011, 2],
    [1e-7, 1],
    [5e-324, 1],
    [0.3, 300000],
    [0.1 + 0.2, 300001], // the double 0.30000000000000004, rounded up
    [1.23456789, 1234568],
    [0.0123456, 12346],
    [12, 12000000],
    [9007199254.74099, 9007199254740990], // near 2^53 micro-dollars, still exact
  ] as const) {
    assert.equal(dollarsToMicros(dollars), micros, String(dollars));
  }
  // 9007199254.740992 dollars is 2^53 micro-dollars, one past the largest safe integer.
  for (const unrepresentable of [Number.NaN, Number.POSITIVE_INFINITY, -0.01, 9007199254.740992, 1e21]) {
    assert.equal(dollarsToMicros(unrepresentable), undefined, String(unrepresentable));
  }
});

test("deferred, classifier and image requests are refused through Models without a reserve", async () => {
  const { meter, faux, models, model } = setup();
  faux.script([billedResponse(0.01)]);
  const handle = { provider: model.provider, modelId: model.id, api: model.api, id: "deferred-1" };
  assert.equal((await models.fetchDeferred(model, handle)).stopReason, "error");
  await assert.rejects(models.cancelDeferred(model, handle));
  const { id, name, api, provider, baseUrl, input, cost } = model;
  const classifier: ClassifierModel<string> = { id, name, api, provider, baseUrl, input, cost, type: "classifier", contextWindow: 1000 };
  assert.equal((await models.classify(classifier, { state: {}, questions: {} })).stopReason, "error");
  const images: ImageModel<string> = { id, name, api, provider, baseUrl, input, cost, type: "image", output: ["image"] };
  assert.equal((await models.generateImages(images, { input: [] })).stopReason, "error");
  assert.deepEqual(meter.events, []);
  assert.deepEqual([faux.state.callCount, faux.state.deferredFetchCount, faux.state.cancelledDeferred.length], [0, 0, 0]);
});
