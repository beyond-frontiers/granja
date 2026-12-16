// The money boundary of the worker (TASK-009 proposal §7): the only provider a
// worker's Models holds is meteredProvider(inner). Every model request asks the
// Go supervisor first (reserve), is forwarded to the inner provider only after
// a grant, and reports its outcome and usage afterwards (settle). Go decides;
// this file only asks and reports.
import {
  createAssistantMessageEventStream,
  type Api,
  type AssistantMessage,
  type AssistantMessageEventStream,
  type Model,
  type Provider,
  type StreamOptions,
  type Usage,
} from "@earendil-works/pi-ai";

import type { InvocationTrace } from "./trace.ts";

// The answer to a reserve: a grant carries the call ID Go minted.
export type MeterAnswer = { granted: true; ref: number; callId: string } | { granted: false; ref: number; code: string };

// The usage a settle reports (schema v1 settle.usage). cost_usd_micros is sent
// only with a billed cost (cost_from_provider).
export interface UsageReport {
  input: number;
  output: number;
  cache_read: number;
  cache_write: number;
  cost_usd_micros?: number;
  cost_from_provider: boolean;
}

export type Outcome = "completed" | "failed" | "aborted";

export interface Settlement {
  ref: number;
  call_id: string;
  outcome: Outcome;
  usage?: UsageReport;
}

export interface Meter {
  reserve(provider: string, modelId: string): Promise<MeterAnswer>;
  settle(settlement: Settlement): void;
}

// The error text of a denied request: fixed, with no provider or Go text, and
// not matched by pi-ai's retryable-error pattern.
export const modelRequestDenied = "model_request_denied";
const modelRequestFailed = "model_request_failed";

// meteredProvider is a new provider with only the inner provider's identity,
// auth and model list and the two metered request functions. Everything else
// (fetchDeferred, cancelDeferred, generateImages, classify, refreshModels,
// filterModels, ...) is left out, so Models refuses deferred responses,
// classifier and image models instead of sending them unmetered.
export function meteredProvider(inner: Provider, meter: Meter, trace?: InvocationTrace): Provider {
  return {
    id: inner.id,
    name: inner.name,
    baseUrl: inner.baseUrl,
    headers: inner.headers,
    auth: inner.auth,
    getModels: () => inner.getModels(),
    stream: (model, context, options) => metered(meter, trace, model, options, (forwarded) => inner.stream(model, context, forwarded)),
    streamSimple: (model, context, options) => metered(meter, trace, model, options, (forwarded) => inner.streamSimple(model, context, forwarded)),
  };
}

// metered runs one request: reserve, then (granted) the inner request with
// forwardedOptions, then settle with the final message's outcome and usage. An
// inner stream that throws or ends without a final message settles failed
// without usage.
function metered<O extends StreamOptions>(
  meter: Meter,
  trace: InvocationTrace | undefined,
  model: Model<Api>,
  options: O | undefined,
  request: (forwarded: O) => AssistantMessageEventStream,
): AssistantMessageEventStream {
  const outer = createAssistantMessageEventStream();
  const finish = (message: AssistantMessage) => {
    const { stopReason } = message;
    if (stopReason === "pending") return finish(failure(model, "error", modelRequestFailed));
    if (stopReason === "error" || stopReason === "aborted") outer.push({ type: "error", reason: stopReason, error: message });
    else outer.push({ type: "done", reason: stopReason, message });
    outer.end(message);
  };
  void (async () => {
    const answer = await meter.reserve(model.provider, model.id);
    if (!answer.granted) return finish(failure(model, "error", modelRequestDenied));
    const { ref, callId } = answer;
    const settle = (result: Omit<Settlement, "ref" | "call_id">, cost?: number) => {
      const settlement = { ref, call_id: callId, ...result };
      meter.settle(settlement);
      trace?.record(model.provider, model.id, options?.telemetry, settlement, cost);
    };
    if (options?.signal?.aborted) {
      settle({ outcome: "aborted" });
      return finish(failure(model, "aborted", "Request was aborted"));
    }
    let final: AssistantMessage | undefined;
    try {
      const inner = request(forwardedOptions(options));
      for await (const event of inner) {
        if (event.type === "done") final = event.message;
        else if (event.type === "error") final = event.error;
        else outer.push(event);
      }
    } catch {
      final = undefined;
    }
    settle(settlementOf(final), final?.usage?.cost?.total);
    finish(final ?? failure(model, "error", modelRequestFailed));
  })().catch(() => finish(failure(model, "error", modelRequestFailed)));
  return outer;
}

// forwardedOptions are the caller's options with provider/SDK client retries
// off (one reservation must cover one HTTP request) and without `deferred`
// (a deferred response would be polled unmetered).
function forwardedOptions<O extends StreamOptions>(options: O | undefined): O {
  const forwarded = { ...options, maxRetries: 0 } as O & { deferred?: unknown };
  delete forwarded.deferred;
  return forwarded;
}

function failure(model: Model<Api>, stopReason: "error" | "aborted", errorMessage: string): AssistantMessage {
  return {
    role: "assistant",
    content: [],
    api: model.api,
    provider: model.provider,
    model: model.id,
    usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, totalTokens: 0, cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } },
    stopReason,
    errorMessage,
    timestamp: Date.now(),
  };
}

// settlementOf maps the final message of a request to a settle's outcome and
// usage. Tokens are reported when the message carries valid counts. The cost
// is reported only when it is the provider's billed cost
// (usage.cost.totalFromProvider === true, D8): a catalog estimate or an
// unflagged amount is reported as not from the provider, without an amount.
export function settlementOf(final: AssistantMessage | undefined): Omit<Settlement, "ref" | "call_id"> {
  if (!final) return { outcome: "failed" };
  const outcome: Outcome = final.stopReason === "aborted" ? "aborted" : ["stop", "length", "toolUse"].includes(final.stopReason) ? "completed" : "failed";
  const usage = reportedUsage(final.usage);
  return usage ? { outcome, usage } : { outcome };
}

function reportedUsage(usage: Usage | undefined): UsageReport | undefined {
  if (!usage) return undefined;
  const tokens = [usage.input, usage.output, usage.cacheRead, usage.cacheWrite];
  if (!tokens.every((count) => Number.isSafeInteger(count) && count >= 0)) return undefined;
  const report = { input: usage.input, output: usage.output, cache_read: usage.cacheRead, cache_write: usage.cacheWrite };
  const micros = usage.cost?.totalFromProvider === true ? dollarsToMicros(usage.cost.total) : undefined;
  return micros === undefined ? { ...report, cost_from_provider: false } : { ...report, cost_usd_micros: micros, cost_from_provider: true };
}

// dollarsToMicros converts a provider's amount in dollars to whole
// micro-dollars, rounded up. The rule is exact: it takes the shortest decimal
// that reads back as the same double (Number#toString) and rounds that decimal
// up, so 0.000123 is 123 (Math.ceil(0.000123 * 1e6) would give 124) and the
// double 0.1 + 0.2, which is 0.30000000000000004, is 300001: never
// under-reported.
// A negative, non-finite or larger than 2^53-1 micro-dollars amount has no
// representation: undefined.
export function dollarsToMicros(dollars: number): number | undefined {
  if (!Number.isFinite(dollars) || dollars < 0) return undefined;
  const match = /^(\d+)(?:\.(\d+))?(?:e([+-]\d+))?$/.exec(String(dollars));
  if (!match) return undefined;
  const [, whole = "", fraction = "", exponent = "0"] = match;
  const digits = whole + fraction;
  // The number of leading digits that are whole micro-dollars.
  const point = whole.length + Number(exponent) + 6;
  let micros = 0n;
  let rest = digits;
  if (point >= digits.length) {
    micros = BigInt(digits + "0".repeat(point - digits.length));
    rest = "";
  } else if (point > 0) {
    micros = BigInt(digits.slice(0, point));
    rest = digits.slice(point);
  }
  if (/[1-9]/.test(rest)) micros += 1n;
  return micros <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(micros) : undefined;
}
