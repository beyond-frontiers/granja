// The durable conversation of one invocation (TASK-009 proposal §4 and §6),
// on Pi Durable's Harness over Pi's own node:sqlite storage (pi.sqlite in the
// storage directory the Go supervisor owns and passes to the worker).
//
// A start opens the storage and the Harness (once per process), takes the root
// conversation and submits the manifest's prompt with the start's operation ID
// as Pi's requestId, so a repeated start, in this process or after a restart on
// the same storage, finds the same submission. It answers with attached, then
// lets Pi resume unfinished work and reports phases: answered or unanswered
// when the submission settles, idle once no ordinary work of the conversation
// is left (after-run tasks included). Phases are observations; nothing here
// says done or succeeded. An abort aborts the conversation with its owned
// background work and answers aborted; nothing is sent after it.
//
// Settings are fixed here and by the manifest, never by a personal Pi
// configuration: Pi's generation retry from the manifest (Q1), no provider or
// SDK retries inside one request (stream.maxRetries 0, also forced by
// meteredProvider), partial progress stored at once (persistWithinMs 0), the
// default restart limit. Every provider is metered; deferred responses,
// classifier and image models are refused by meteredProvider, and no code
// mode, tool search or image extension is installed.
import { join } from "node:path";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { createModels, type Provider } from "@earendil-works/pi-ai";
import {
  createRegistry,
  Harness,
  LiveDoc,
  type CompactionSettings,
  type Conversation,
  type ConversationId,
  type Extension,
  type LiveState,
  type Observation,
  type Storage,
  type Submission,
  type WatchCall,
} from "@earendil-works/pi-durable";
import { openNodeSqliteStorage } from "@earendil-works/pi-durable/storage/sqlite/node";
import { InvocationTrace } from "./trace.ts";
import { rejection } from "./summary.ts";
import { workTip } from "./workspace.ts";
import type { WorkerChannel } from "./channel.ts";
import type { Manifest } from "./manifest.ts";
import { meteredProvider, type Meter } from "./metered.ts";

const context = BACKGROUND_CONTEXT;

export interface DurableRunOptions {
  // The directory Go owns for this invocation; pi.sqlite lives in it.
  storageDir: string;
  // The model providers; each is wrapped in meteredProvider(provider, meter).
  providers: readonly Provider[];
  meter: Meter;
  // Installed in the Harness's registry (the production worker installs none).
  extensions?: readonly Extension[];
  // Over Pi's default compaction settings (the qualification worker only).
  compaction?: CompactionSettings;
  // Runs once the conversation is idle, before phase idle is sent.
  onIdle?: (harness: Harness, root: Conversation) => Promise<void>;
}

interface Opened {
  storage: Storage;
  harness: Harness;
  root: Conversation;
}

class StorageOpenFailed extends Error {}

export class DurableRun {
  readonly #channel: WorkerChannel;
  readonly #options: DurableRunOptions;
  #opened: Promise<Opened> | undefined;
  #attaching: Promise<void> = Promise.resolve();
  readonly #trace = new InvocationTrace();
  #following = false;
  #aborting = false;
  #closing = false;

  constructor(channel: WorkerChannel, options: DurableRunOptions) {
    this.#channel = channel;
    this.#options = options;
  }

  // start attaches the operation's submission; starts are handled one after
  // another.
  start(manifest: Manifest, operationId: string, invocationId: string): void {
    this.#attaching = this.#attaching.then(() => this.#attach(manifest, operationId, invocationId)).catch((error: unknown) => this.#fail(error));
  }

  // abort aborts the conversation, owned background work included, waits until
  // it is idle and answers aborted.
  abort(): void {
    this.#aborting = true;
    this.#attaching = this.#attaching
      .then(async () => {
        const { root } = await this.#open();
        await root.abort(context, { background: true });
        this.#channel.send({ type: "aborted" });
      })
      .catch((error: unknown) => this.#fail(error));
  }

  // close closes the Harness, once the attaching start or abort is through.
  // What fails because of the close is not reported.
  async close(): Promise<void> {
    await this.#attaching;
    const opened = await this.#opened?.catch(() => undefined);
    this.#closing = true;
    await opened?.harness.close(context);
  }

  #open(manifest?: Manifest): Promise<Opened> {
    if (this.#opened === undefined) {
      if (manifest === undefined) throw new Error("the conversation was never started");
      this.#opened = this.#openStorage(manifest);
    }
    return this.#opened;
  }

  async #openStorage(manifest: Manifest): Promise<Opened> {
    const { storageDir, providers, meter, extensions = [], compaction } = this.#options;
    const models = createModels();
    for (const provider of providers) models.setProvider(meteredProvider(provider, meter, this.#trace));
    const registry = createRegistry();
    for (const extension of extensions) registry.install(extension);
    let storage: Storage;
    let harness: Harness;
    try {
      storage = await openNodeSqliteStorage(join(storageDir, "pi.sqlite"));
      harness = await Harness.open(
        storage,
        {
          models,
          telemetry: this.#trace.telemetry,
          registry,
          settings: {
            retry: { enabled: true, maxRetries: manifest.retry.maxRetries, baseDelayMs: manifest.retry.baseDelayMs },
            stream: { maxRetries: 0 },
            progress: { persistWithinMs: 0 },
            ...(compaction === undefined ? {} : { compaction }),
          },
          onReport: (report) => process.stderr.write(`worker: pi report ${report.kind}\n`),
        },
        context,
      );
    } catch (error) {
      throw new StorageOpenFailed(error instanceof Error ? error.message : String(error));
    }
    const root = await harness.root(context, { agent: { model: manifest.model } });
    return { storage, harness, root };
  }

  async #attach(manifest: Manifest, operationId: string, invocationId: string): Promise<void> {
    const { storage, harness, root } = await this.#open(manifest);
    const existing = await harness.commit((tx) => tx.submissionByRequest(root.id, operationId), context);
    const content = manifest.workspace ? `${manifest.prompt}\nCommit on work inside ${manifest.workspace.path} (input ${manifest.workspace.inputCommit}). Never push, rewrite history or create other refs. Granja alone imports after confirmed end.` : manifest.prompt;
    const submission = await root.submit({ type: "input", content, requestId: operationId }, context);
    this.#channel.send({
      type: "attached",
      root_id: String(root.id),
      submission_id: String(submission.id),
      created: existing === undefined,
      submissions_total: await countSubmissions(storage),
    });
    if (this.#following) return;
    this.#following = true;
    // Continue what an earlier process left unfinished (submit and wait would
    // start Pi's scheduler too).
    harness.resume();
    void this.#follow(harness, root, submission, manifest, invocationId, existing === undefined).catch((error: unknown) => this.#fail(error));
  }

  async #follow(harness: Harness, root: Conversation, submission: Submission, manifest: Manifest, invocationId: string, fresh: boolean): Promise<void> {
    const record = await submission.wait(context);
    if (record.status === "done") this.#phase("answered", await afterRunPending(harness, root.id));
    else this.#phase("unanswered", 0, record.reason);
    await harness.waitForIdle(context);
    if (this.#aborting) return;
    await this.#options.onIdle?.(harness, root);
    this.#phase("idle", 0);
    if (this.#aborting || this.#closing) return;
    // On offline reattach the old worker's metered calls are gone. Never
    // present a suffix as a whole invocation (no worker trace, D5).
    if (fresh && (manifest.workspace || this.#options.providers.length)) await this.#summary(root, invocationId);
    if (!manifest.workspace || this.#aborting || this.#closing) return;
    const tip = await workTip(manifest.workspace.path);
    if (this.#aborting || this.#closing) return;
    if (tip !== manifest.workspace.inputCommit) {
      const report = { attempt_id: invocationId, candidate_commit: tip };
      this.#channel.agentMessage(`report_attempt:${invocationId}`, JSON.stringify({ command: "report_attempt", report }));
    }
    this.#channel.exit(0);
  }

  async #summary(root: Conversation, invocationId: string) {
    try {
      const summary = await this.#trace.summary(root);
      if (!summary || this.#aborting || this.#closing) return;
      const payload = JSON.stringify(summary);
      if (!rejection(payload)) this.#channel.agentMessage(`trace_summary:${invocationId}`, payload);
    } catch {
      // Observation failure cannot prevent the candidate report.
      process.stderr.write("worker: trace unavailable\n");
    }
  }

  // #phase reports a phase, unless an abort started: after aborted nothing is sent.
  #phase(state: "answered" | "unanswered" | "idle", afterRunPending: number, reason?: string): void {
    if (this.#aborting) return;
    this.#channel.send({ type: "phase", state, after_run_pending: afterRunPending, ...(reason === undefined ? {} : { reason }) });
  }

  #fail(error: unknown): void {
    if (this.#closing) return;
    const reason = error instanceof Error ? error.message : String(error);
    if (error instanceof StorageOpenFailed) this.#channel.fatal("storage_open_failed", `the storage did not open: ${reason}`);
    else this.#channel.fatal("internal", `the durable conversation failed: ${reason}`);
  }
}

// countSubmissions counts every submission in the storage, of any conversation.
async function countSubmissions(storage: Storage): Promise<number> {
  let total = 0;
  let cursor;
  do {
    const page = await storage.scanSubmissions({}, 100, cursor, context);
    total += page.items.length;
    cursor = page.next;
  } while (cursor !== undefined);
  return total;
}

// afterRunPending is the number of after-run tasks an answered run waits for.
// The answer settles the submission first; Pi lists the tasks its afterRun
// hooks asked for in pi.live a commit later, so this waits for that listing or
// for the run's end.
function afterRunPending(harness: Harness, conversationId: ConversationId): Promise<number> {
  const pending = (live: Readonly<LiveState> | undefined): number | undefined => {
    const run = live?.run;
    if (run?.afterRun === undefined) return 0;
    return run.afterRun.tasks?.length;
  };
  return new Promise((resolve, reject) => {
    let observation: Observation<Readonly<LiveState>> | undefined;
    let decided = false;
    const decide = (count: number | undefined) => {
      if (decided || count === undefined) return;
      decided = true;
      observation?.detach();
      resolve(count);
    };
    const observer = {
      advance: (call: WatchCall<Readonly<LiveState>>) => {
        if (call.kind === "value") decide(pending(call.value));
      },
      end: () => decide(0),
    };
    harness
      .observeDoc(LiveDoc, conversationId, observer, context)
      .then((attached) => {
        observation = attached;
        if (decided) attached?.detach();
        else decide(pending(attached?.value));
      }, reject);
  });
}
