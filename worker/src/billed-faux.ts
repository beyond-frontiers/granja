// TEST-ONLY (TASK-009 proposal §7.4, finding F3): an inner provider for the
// qualification worker and the worker's tests. Production code must never
// import it (test/qualification.test.ts checks main.ts has no path to it).
//
// pi-ai's faux provider replaces the usage of every response with its own
// token estimate and no totalFromProvider (dist/providers/faux.js
// withUsageEstimate), so it could never report a billed cost. billedFaux wraps
// it and rewrites the final message of each request to a scripted usage:
// tokens, cost.total and totalFromProvider true or deliberately unset. A
// scripted error response carries its billed amount too, so a billed failure
// can settle known. It records the options each request reached it with, and
// announces each request's arrival at the faux's response factory.
import {
  createAssistantMessageEventStream,
  fauxAssistantMessage,
  fauxProvider,
  fauxText,
  fauxToolCall,
  type Api,
  type AssistantMessageEventStream,
  type FauxProviderState,
  type Model,
  type Provider,
  type SimpleStreamOptions,
  type StreamOptions,
  type ToolCall,
  type Usage,
} from "@earendil-works/pi-ai";

export interface ScriptedUsage {
  input: number;
  output: number;
  cache_read: number;
  cache_write: number;
  cost_total?: number;
  total_from_provider?: boolean; // left out: the amount is not flagged as billed
}

// One scripted response: text (default "ok"), tool calls (the response then
// stops with toolUse), or an error message that makes it a failed response;
// usage replaces the faux's estimate when given.
export interface ScriptedResponse {
  text?: string;
  tool_calls?: ScriptedToolCall[];
  error?: string;
  usage?: ScriptedUsage;
  missing_usage?: boolean;
}

export interface ScriptedToolCall {
  id: string;
  name: string;
  arguments: ToolCall["arguments"];
}

// What a request reached the faux with.
export interface ReceivedOptions {
  maxRetries: number | undefined;
  deferred: boolean; // the options carried a deferred key
}

export interface BilledFaux {
  provider: Provider;
  model(id?: string): Model<Api>;
  // script replaces the queued responses; each request takes the next one.
  script(responses: ScriptedResponse[]): void;
  readonly received: ReceivedOptions[];
  readonly state: FauxProviderState;
}

export interface BilledFauxOptions {
  models?: string[]; // model IDs of the faux provider; default ["faux-1"]
  // onArrival runs in the faux's response factory, before the response is
  // made: the request has arrived. The request waits for it.
  onArrival?: (options: SimpleStreamOptions | undefined) => Promise<void>;
}

export function billedFaux(options: BilledFauxOptions = {}): BilledFaux {
  const faux = fauxProvider({ models: (options.models ?? ["faux-1"]).map((id) => ({ id })) });
  let queue: ScriptedResponse[] = [];
  const received: ReceivedOptions[] = [];

  // respond queues the next scripted response, if any, and sends the request
  // to the faux; the final message then carries the scripted usage.
  const respond = <O extends StreamOptions>(requestOptions: O | undefined, request: (options: O | undefined) => AssistantMessageEventStream) => {
    received.push({ maxRetries: requestOptions?.maxRetries, deferred: requestOptions !== undefined && "deferred" in requestOptions });
    const response = queue.shift();
    if (response) {
      faux.appendResponses([
        async (_context, factoryOptions) => {
          await options.onArrival?.(factoryOptions);
          return scriptedMessage(response);
        },
      ]);
    }
    const stream = request(requestOptions);
    if (response?.missing_usage) {
      // Exercise a provider stream that ends without a final message.
      const incomplete = createAssistantMessageEventStream();
      void stream.result().then(() => incomplete.end());
      return incomplete;
    }
    return response?.usage ? withFinalUsage(stream, scriptedUsage(response.usage)) : stream;
  };

  return {
    provider: {
      ...faux.provider,
      stream: (model, context, requestOptions) => respond(requestOptions, (forwarded) => faux.provider.stream(model, context, forwarded)),
      streamSimple: (model, context, requestOptions) => respond(requestOptions, (forwarded) => faux.provider.streamSimple(model, context, forwarded)),
    },
    model: (id?: string) => {
      const model = id === undefined ? faux.getModel() : faux.getModel(id);
      if (!model) throw new Error(`billedFaux has no model ${id}`);
      return model;
    },
    script: (responses) => {
      queue = [...responses];
      faux.setResponses([]);
    },
    received,
    state: faux.state,
  };
}

function scriptedMessage(response: ScriptedResponse) {
  if (response.error !== undefined) return fauxAssistantMessage(response.text ?? "ok", { stopReason: "error", errorMessage: response.error });
  if (response.tool_calls === undefined) return fauxAssistantMessage(response.text ?? "ok");
  const calls = response.tool_calls.map((call) => fauxToolCall(call.name, call.arguments, { id: call.id }));
  return fauxAssistantMessage(response.text === undefined ? calls : [fauxText(response.text), ...calls], { stopReason: "toolUse" });
}

function scriptedUsage(usage: ScriptedUsage): Usage {
  return {
    input: usage.input,
    output: usage.output,
    cacheRead: usage.cache_read,
    cacheWrite: usage.cache_write,
    totalTokens: usage.input + usage.output + usage.cache_read + usage.cache_write,
    cost: {
      input: 0,
      output: 0,
      cacheRead: 0,
      cacheWrite: 0,
      total: usage.cost_total ?? 0,
      ...(usage.total_from_provider === undefined ? {} : { totalFromProvider: usage.total_from_provider }),
    },
  };
}

// withFinalUsage forwards a response stream with usage on its final message.
function withFinalUsage(inner: AssistantMessageEventStream, usage: Usage): AssistantMessageEventStream {
  const outer = createAssistantMessageEventStream();
  void (async () => {
    for await (const event of inner) {
      if (event.type === "done") outer.push({ ...event, message: { ...event.message, usage } });
      else if (event.type === "error") outer.push({ ...event, error: { ...event.error, usage } });
      else outer.push(event);
    }
    outer.end();
  })();
  return outer;
}
