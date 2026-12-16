// TEST-ONLY entrypoint (TASK-009 009c and 009d, proposal §3 and §7.4). The Go
// supervisor starts it instead of main.ts only when Options.Qualification is
// set, with the storage directory as its argument; production code has no
// import path to it (test/qualification.test.ts).
//
// It speaks the qualification-only messages: the faux's response factory
// sends q_arrival{call_id} when a granted request arrives and waits for
// q_gate{name: call_id}, so Go can read the spend row at that moment (or kill
// the worker there). Other q_gate names open the scenario's latches; a q_gate
// that arrives before its latch is awaited keeps it open.
//
// Two modes, by the start manifest's "qualification" member:
//
// Steps mode (009c, "steps"): a script against pi-ai's Models holding the
// production meteredProvider over the test-only billedFaux, then exit 0. A
// step whose expectation fails ends the worker with code 3 and a stderr
// diagnostic. Steps (JSON objects, in order):
//   {"request": "stream"|"streamSimple"|"completeSimple", "model"?, "response", "abort"?: "before_grant"}
//   {"request": "retry", "model"?, "responses": [...]}  pi-ai's retryAssistantCall, maxRetries 1 (Q1)
//   {"unsupported": "fetchDeferred"|"cancelDeferred"|"classify"|"generateImages"}  must be refused, unreserved
//   {"check": "environment"}  no credential variable, HOME is the given temporary home
// A response is a billed-faux.ts ScriptedResponse.
//
// Harness mode (009d, the manifest is a production one): the production
// DurableRun (conversation.ts) over the same metered billedFaux, with the
// test-only tools of qualification-tools.ts. The member holds:
//   responses: the faux's responses, one per model request in order; the
//     position survives restarts in <scratch>/faux-cursor
//   scratch: the test's directory for the tools' files and transcript.json
//   compaction_keep_recent_tokens?, after_run_latch?, wait_for_background?,
//   workspace? (the commit tool's)
// Once the conversation is idle the worker checks that every request reached
// the faux with maxRetries 0 and without deferred, and writes transcript.json:
// the active transcript's entry kinds and each tool result's diagnostic codes.
// With wait_for_background it then waits for the background tasks the tools
// started; q_gate "wait_cancel" cancels only that wait (<scratch>/wait-cancelled).
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { homedir } from "node:os";
import { isAbsolute, join } from "node:path";
import { BACKGROUND_CONTEXT, withCancel } from "@earendil-works/chord/context";
import { createModels, retryAssistantCall, type ClassifierModel, type Context, type ImageModel, type Provider } from "@earendil-works/pi-ai";
import { ToolResultEntry, type Conversation, type Harness } from "@earendil-works/pi-durable";
import { billedFaux, type BilledFaux, type ScriptedResponse } from "./billed-faux.ts";
import { WorkerChannel } from "./channel.ts";
import { DurableRun } from "./conversation.ts";
import { InvalidManifest, parseManifest } from "./manifest.ts";
import { meteredProvider, type Meter } from "./metered.ts";
import { messageTypes, type Message, type MessageTable } from "./protocol.ts";
import { transcriptTools } from "./trace.ts";
import { qualificationTools, type QualificationTools } from "./qualification-tools.ts";

const exitCodeExpectationFailed = 3;

const qualificationMessageTypes: MessageTable = {
  ...messageTypes,
  q_arrival: { from: "worker", fields: { call_id: "string" } },
  q_gate: { from: "go", fields: { name: "string" } },
};

type Step =
  | { request: "stream" | "streamSimple" | "completeSimple"; model?: string; response: ScriptedResponse; abort?: "before_grant" }
  | { request: "retry"; model?: string; responses: ScriptedResponse[] }
  | { unsupported: "fetchDeferred" | "cancelDeferred" | "classify" | "generateImages" }
  | { check: "environment" };

class ExpectationFailed extends Error {}

const channel = new WorkerChannel(qualificationMessageTypes);
const gates = new Map<string, () => void>();
const openedGates = new Set<string>();

// gate resolves once Go's q_gate of that name arrives, or at once if it came
// before.
function gate(name: string): Promise<void> {
  if (openedGates.delete(name)) return Promise.resolve();
  return new Promise((resolve) => gates.set(name, resolve));
}

// arrive announces that the request of callId reached the faux and waits for
// Go's q_gate.
function arrive(callId: string): Promise<void> {
  const released = gate(callId);
  channel.send({ type: "q_arrival", call_id: callId });
  return released;
}

function openGate(message: Message): boolean {
  if (message.type !== "q_gate") return false;
  const name = message.name as string;
  const open = gates.get(name);
  if (open) {
    gates.delete(name);
    open();
  } else openedGates.add(name);
  return true;
}

// meterRecordingGrants meters through the channel and remembers the last
// granted call, whose arrival the faux announces.
function meterRecordingGrants(onReserve: () => void = () => {}): { meter: Meter; lastGranted: () => string | undefined } {
  let lastGranted: string | undefined;
  const meter: Meter = {
    reserve: async (provider, modelId) => {
      const answer = channel.reserve(provider, modelId);
      onReserve();
      const result = await answer;
      if (result.granted) lastGranted = result.callId;
      return result;
    },
    settle: (settlement) => channel.settle(settlement),
  };
  return { meter, lastGranted: () => lastGranted };
}

const context: Context = { messages: [{ role: "user", content: "qualification request", timestamp: 0 }] };

async function runSteps(steps: Step[]): Promise<void> {
  let reserves = 0;
  let abortOnReserve: AbortController | undefined;
  const { meter, lastGranted } = meterRecordingGrants(() => {
    reserves++;
    abortOnReserve?.abort();
    abortOnReserve = undefined;
  });
  const modelIds = new Set(["faux-1", ...steps.flatMap((step) => ("model" in step && step.model ? [step.model] : []))]);
  const faux = billedFaux({ models: [...modelIds], onArrival: () => arrive(lastGranted() ?? "no-grant") });
  const models = createModels();
  models.setProvider(meteredProvider(faux.provider, meter));

  for (const step of steps) {
    if ("request" in step) {
      const model = faux.model(step.model);
      if (step.request === "retry") {
        faux.script(step.responses);
        await retryAssistantCall(() => models.completeSimple(model, context), { enabled: true, maxRetries: 1, baseDelayMs: 10 }, undefined);
      } else {
        faux.script([step.response]);
        const controller = new AbortController();
        if (step.abort === "before_grant") abortOnReserve = controller;
        const options = { signal: controller.signal };
        if (step.request === "stream") await models.stream(model, context, options).result();
        else if (step.request === "streamSimple") await models.streamSimple(model, context, options).result();
        else await models.completeSimple(model, context, options);
      }
      if (faux.received.some((received) => received.maxRetries !== 0 || received.deferred)) {
        throw new ExpectationFailed("a request reached the faux without maxRetries 0 or with deferred");
      }
    } else if ("unsupported" in step) {
      await requireRefused(step.unsupported, models, faux, () => reserves);
    } else {
      requireAllowlistedEnvironment();
    }
  }
}

// requireRefused calls an unsupported Models path: it must fail without a
// reserve and without any faux activity.
async function requireRefused(path: string, models: ReturnType<typeof createModels>, faux: BilledFaux, reserves: () => number): Promise<void> {
  const activity = () => [reserves(), faux.state.callCount, faux.state.deferredFetchCount, faux.state.cancelledDeferred.length].join(" ");
  const before = activity();
  const model = faux.model();
  const { id, name, api, provider, baseUrl, input, cost } = model;
  const handle = { provider, modelId: id, api, id: "deferred-1" };
  let refused: boolean;
  if (path === "fetchDeferred") refused = (await models.fetchDeferred(model, handle)).stopReason === "error";
  else if (path === "cancelDeferred") refused = await models.cancelDeferred(model, handle).then(() => false, () => true);
  else if (path === "classify") {
    const classifier: ClassifierModel<string> = { id, name, api, provider, baseUrl, input, cost, type: "classifier", contextWindow: 1000 };
    refused = (await models.classify(classifier, { state: {}, questions: {} })).stopReason === "error";
  } else if (path === "generateImages") {
    const images: ImageModel<string> = { id, name, api, provider, baseUrl, input, cost, type: "image", output: ["image"] };
    refused = (await models.generateImages(images, { input: [] })).stopReason === "error";
  } else throw new ExpectationFailed(`unknown unsupported path ${path}`);
  if (!refused || activity() !== before) {
    throw new ExpectationFailed(`${path} was not refused before any reserve or faux activity (${before} -> ${activity()})`);
  }
}

// requireAllowlistedEnvironment: the worker holds no credential variable and
// pi-ai's home directory is the supervisor's fresh temporary HOME, with none of
// the credential files pi-ai reads.
function requireAllowlistedEnvironment(): void {
  const credentials = Object.keys(process.env).filter((name) => /KEY|TOKEN|SECRET|CREDENTIAL|^AWS_|^AZURE|^GOOGLE|^ANTHROPIC|^OPENAI|^GEMINI/i.test(name));
  const home = process.env.HOME;
  const files = [".aws", join(".config", "gcloud", "application_default_credentials.json"), ".pi"].filter((file) => home && existsSync(join(home, file)));
  if (credentials.length > 0 || !home || homedir() !== home || files.length > 0) {
    throw new ExpectationFailed(`environment: credential variables ${credentials}, HOME ${home}, homedir ${homedir()}, credential files ${files}`);
  }
}

// The harness scenario, the manifest's "qualification" member in harness mode.
interface Scenario {
  responses: ScriptedResponse[];
  scratch: string;
  compaction_keep_recent_tokens?: number;
  after_run_latch?: boolean;
  block_tool?: string;
  wait_for_background?: boolean;
  workspace?: string;
}

// harnessRun builds the production DurableRun over the metered billedFaux with
// the test-only tools.
function harnessRun(storageDir: string, modelId: string, scenario: Scenario): DurableRun {
  const { scratch } = scenario;
  const { meter, lastGranted } = meterRecordingGrants();
  const faux = billedFaux({ models: [modelId], onArrival: () => arrive(lastGranted() ?? "no-grant") });
  const cursorPath = join(scratch, "faux-cursor");
  let taken = existsSync(cursorPath) ? Number(readFileSync(cursorPath, "utf8")) : 0;
  faux.script(scenario.responses.slice(taken));
  const take = () => writeFileSync(cursorPath, String(++taken));
  const inner: Provider = {
    ...faux.provider,
    stream: (model, context, options) => {
      take();
      return faux.provider.stream(model, context, options);
    },
    streamSimple: (model, context, options) => {
      take();
      return faux.provider.streamSimple(model, context, options);
    },
  };
  const tools = qualificationTools({
    scratch, gate, afterRunLatch: scenario.after_run_latch === true,
    workspace: scenario.workspace, blockTool: scenario.block_tool,
  });
  return new DurableRun(channel, {
    storageDir,
    providers: [inner],
    meter,
    extensions: [tools.extension],
    ...(scenario.compaction_keep_recent_tokens === undefined ? {} : { compaction: { keepRecentTokens: scenario.compaction_keep_recent_tokens } }),
    onIdle: async (harness, root) => {
      if (faux.received.some((received) => received.maxRetries !== 0 || received.deferred)) {
        throw new Error("a request reached the faux without maxRetries 0 or with deferred");
      }
      await writeTranscript(root, join(scratch, "transcript.json"));
      if (scenario.wait_for_background) waitForBackground(harness, tools, scratch);
    },
  });
}

async function writeTranscript(root: Conversation, path: string): Promise<void> {
  const view = await root.context(BACKGROUND_CONTEXT);
  const toolResults = view.entries.filter((entry) => ToolResultEntry.is(entry)).map((entry) => {
    const message = entry.model?.[0];
    const diagnostics = (entry.data as { diagnostics?: { code?: string }[] } | undefined)?.diagnostics ?? [];
    return {
      tool: message?.role === "toolResult" ? message.toolName : "",
      is_error: message?.role === "toolResult" && message.isError,
      codes: diagnostics.flatMap((diagnostic) => (diagnostic.code === undefined ? [] : [diagnostic.code])),
    };
  });
  writeFileSync(path, JSON.stringify({ entries: view.entries.map((entry) => entry.kind), tool_results: toolResults, trace_tools: await transcriptTools(root) }));
}

// waitForBackground waits for the background tasks the tools started until
// q_gate "wait_cancel" cancels the wait: only the wait, never the work.
function waitForBackground(harness: Harness, tools: QualificationTools, scratch: string): void {
  const { context, cancel } = withCancel(BACKGROUND_CONTEXT);
  void gate("wait_cancel").then(() => cancel(new Error("wait cancelled")));
  void Promise.all(tools.backgroundTasks.map((id) => harness.waitForTask(id, context))).then(
    () => {},
    () => writeFileSync(join(scratch, "wait-cancelled"), "cancelled\n"),
  );
}

const storageDir = process.argv[2] ?? "";
let durable: DurableRun | undefined;
let stepsStarted = false;

channel.serve({
  start: (manifest, start) => {
    const steps: Step[] | undefined = JSON.parse(manifest.toString("utf8")).qualification?.steps;
    if (steps !== undefined) {
      if (stepsStarted) return channel.refuse("a steps qualification runs once");
      stepsStarted = true;
      void runSteps(steps).then(
        () => channel.exit(0),
        (error: unknown) => {
          process.stderr.write(`qualification: ${error instanceof Error ? error.message : String(error)}\n`);
          channel.exit(exitCodeExpectationFailed);
        },
      );
      return;
    }
    if (!isAbsolute(storageDir)) return channel.fatal("internal", "the worker has no absolute storage directory argument");
    try {
      const parsed = parseManifest(manifest, ["qualification"]);
      const scenario = parsed.extra.qualification as Scenario;
      if (parsed.workspace) scenario.workspace = parsed.workspace.path;
      durable ??= harnessRun(storageDir, parsed.model.modelId, scenario);
      durable.start(parsed, start.operationId, start.invocationId);
    } catch (error) {
      if (!(error instanceof InvalidManifest)) throw error;
      channel.fatal("internal", `the manifest cannot run: ${error.message}`);
    }
  },
  abort: () => (durable ? durable.abort() : channel.refuse("abort is not expected")),
  close: async () => durable?.close(),
  other: openGate,
});
