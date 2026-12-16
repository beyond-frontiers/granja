import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import type { StreamOptions } from "@earendil-works/pi-ai";
import { AssistantEntry, ToolResultEntry, type Conversation } from "@earendil-works/pi-durable";
import type { Settlement } from "./metered.ts";
import { buildSummary, validId, type TraceCall, type TraceTool } from "./summary.ts";

type Span = NonNullable<StreamOptions["telemetry"]>;
type Attributes = Record<string, unknown>;

export class RetryMarkers {
  readonly #seen = new Set<string>();
  readonly #loaded = new Set<unknown>();

  observe(attrs: Attributes) {
    // Pi marks only the first phase after a reload as resumed. A later
    // request in that generation could already have overflowed before reload.
    if (attrs.resumed === true && attrs["task.name"] === "pi.generation" && attrs.phase !== "request") {
      this.#loaded.add(attrs["task.id"]);
    }
  }

  request(attrs?: Attributes): boolean | undefined {
    if (!attrs) return undefined;
    const { attempt, resumed, "task.id": task } = attrs;
    const known = typeof attempt === "number" && attempt >= 1 && task !== undefined;
    const key = `${task}:${attempt}`;
    const repeated = known && this.#seen.has(key);
    if (known) this.#seen.add(key);
    // Overflow compaction re-enters request at the same task and attempt.
    if (resumed === true || (typeof attempt === "number" && attempt > 1) || repeated) return true;
    if (!known || resumed !== false || attempt !== 1 || this.#loaded.has(task)) return undefined;
    return false;
  }
}

// Only the phase attributes follow a request. Never retain status messages,
// errors, provider payloads or links from telemetry.
export class InvocationTrace {
  readonly #markers = new RetryMarkers();
  readonly #phases = new WeakMap<Span, Attributes>();
  readonly #calls: TraceCall[] = [];
  #missing = false;

  readonly telemetry: Pick<Span, "startSpan"> = {
    startSpan: async (options, run) => {
      const span: Span = {
        startSpan: this.telemetry.startSpan,
        addEvent() {}, addLink() {}, setStatus() {}, setAttributes() {},
      };
      if (options.name === "pi.durable.phase" && options.attributes) {
        const attrs = options.attributes;
        this.#markers.observe(attrs);
        this.#phases.set(span, attrs);
      }
      return run(span);
    },
  };

  record(provider: string, model: string, span: Span | undefined, settlement: Settlement, cost?: number) {
    const { usage, call_id, outcome } = settlement;
    if (!usage) { this.#missing = true; return; }
    const retry = this.#markers.request(span && this.#phases.get(span));
    const amount = cost !== undefined && Number.isFinite(cost) && cost >= 0 ? cost : undefined;
    this.#calls.push({
      "gen_ai.operation.name": "chat", "granja.call_id": call_id,
      "gen_ai.provider.name": provider, "gen_ai.request.model": model,
      "gen_ai.usage.input_tokens": usage.input + usage.cache_read + usage.cache_write,
      "gen_ai.usage.output_tokens": usage.output,
      "granja.cost.source": amount === undefined ? "unknown" : usage.cost_from_provider ? "provider" : "catalog",
      ...(amount !== undefined && { "granja.cost.usd": amount }),
      ...(retry !== undefined && { "granja.retry": retry }),
      ...(outcome !== "completed" && { "error.type": outcome === "aborted" ? "aborted" : "provider_error" }),
    });
  }

  async summary(root: Pick<Conversation, "entries">) {
    if (this.#missing) return undefined;
    return buildSummary(this.#calls, await transcriptTools(root));
  }
}

const errors = new Set(["tool_unavailable", "invalid_arguments", "blocked", "interrupted", "restart_limit", "aborted", "abandoned"]);
export function toolOutcome(isError: boolean | undefined, diagnostics: readonly { code?: string }[]) {
  if (isError || diagnostics.some(d => d.code && errors.has(d.code))) return "error";
  return isError === false ? "success" : undefined;
}

// Read raw committed history, not just the context left after compaction.
export async function transcriptTools(root: Pick<Conversation, "entries">): Promise<TraceTool[]> {
  const tools: TraceTool[] = [];
  const seen = new Set<string>();
  const pending = new Map<string, TraceTool>();
  let cursor;
  do {
    const page = await root.entries({ order: "ascending" }, 100, cursor, BACKGROUND_CONTEXT);
    for (const entry of page.items) {
      const message = entry.model?.[0];
      if (AssistantEntry.is(entry) && message?.role === "assistant") {
        for (const block of message.content) {
          if (block.type !== "toolCall") continue;
          const tool: TraceTool = { "gen_ai.operation.name": "execute_tool", "gen_ai.tool.name": block.name };
          if (validId.test(block.id) && !seen.has(block.id)) tool["gen_ai.tool.call.id"] = block.id;
          seen.add(block.id);
          pending.set(block.id, tool);
          tools.push(tool);
        }
      } else if (ToolResultEntry.is(entry) && message?.role === "toolResult") {
        const tool = pending.get(message.toolCallId);
        if (tool) tool["granja.tool.outcome"] = toolOutcome(message.isError, entry.data?.diagnostics ?? []);
        pending.delete(message.toolCallId);
      }
    }
    cursor = page.next;
  } while (cursor !== undefined);
  return tools;
}
