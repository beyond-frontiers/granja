// TEST-ONLY (TASK-009 proposal §5): the tools, tasks and hooks the
// qualification worker installs in its Harness. Production code must never
// import this file (test/qualification.test.ts checks main.ts has no path to
// it). No bash, edit or write tool exists here; these only append to files in
// the test's scratch directory, or commit in the scenario's workspace.
//
// - echo (replay safe): appends "echo <text>" to the ledger and returns text.
// - effect (not replay safe): appends "effect <text>" to the ledger; with hold
//   it then waits for the gate "release", so a test can kill the worker inside
//   a tool call and observe the interrupted result after a restart.
// - commit (replay safe, idempotent): one commit on branch work in the
//   workspace, with a pinned identity and pinned dates; a rerun after a crash
//   finds the commit by the tip it memoized first and commits nothing more.
// - start_background: starts the ticker, a background task of the
//   conversation that appends "tick" to ticks until it is aborted, and then
//   writes ticker.stopped.
// - with afterRunLatch, an afterRun hook asks for one task that waits for the
//   gate "after_run" and then writes its result into the transcript.
import { git, workTip } from "./workspace.ts";
import { appendFileSync, mkdirSync, writeFileSync } from "node:fs";
import { dirname, isAbsolute, join, normalize } from "node:path";
import type { Context } from "@earendil-works/chord/context";
import { defineExtension, defineTask, defineTool, GenerationTask, hook, hookTask, ToolTask, type Extension, type TaskId } from "@earendil-works/pi-durable";

export const afterRunEntryKind = "granja.qualification.after-run";
export const pinnedGitDate = "2026-12-01T00:00:00+00:00";
const gitIdentity = ["-c", "user.name=Granja qualification", "-c", "user.email=qualification@granja.invalid"];
const tickMs = 20;

export interface QualificationToolsOptions {
  scratch: string;
  workspace?: string;
  blockTool?: string;
  // gate resolves once Go's q_gate of that name arrived (before or after).
  gate(name: string): Promise<void>;
  afterRunLatch: boolean;
}

export interface QualificationTools {
  extension: Extension;
  // The background tasks start_background started in this process.
  backgroundTasks: TaskId[];
}

const object = (properties: Record<string, object>, required: string[]) => ({ type: "object", properties, required, additionalProperties: false });
const text = (value: string) => [{ type: "text" as const, text: value }];

// untilAborted settles with promise, or rejects once signal aborts.
function untilAborted<T>(promise: Promise<T>, signal: AbortSignal | undefined): Promise<T> {
  if (!signal) return promise;
  return new Promise((resolve, reject) => {
    if (signal.aborted) return reject(signal.reason);
    signal.addEventListener("abort", () => reject(signal.reason), { once: true });
    promise.then(resolve, reject);
  });
}

export function qualificationTools(options: QualificationToolsOptions): QualificationTools {
  const { scratch, workspace, gate } = options;
  const ledger = (line: string) => appendFileSync(join(scratch, "ledger"), line + "\n");
  const backgroundTasks: TaskId[] = [];

  const echo = defineTool({
    name: "echo",
    description: "Return the text.",
    parameters: object({ text: { type: "string" } }, ["text"]),
    replay: "safe",
    execute: async (args: { text: string }) => {
      ledger(`echo ${args.text}`);
      return { output: text(args.text) };
    },
  });

  const effect = defineTool({
    name: "effect",
    description: "Record the text once.",
    parameters: object({ text: { type: "string" }, hold: { type: "boolean" } }, ["text"]),
    execute: async (args: { text: string; hold?: boolean }, _api, context: Context) => {
      ledger(`effect ${args.text}`);
      if (args.hold === true) await untilAborted(gate("release"), context.abortSignal);
      return { output: text("recorded") };
    },
  });

  const commit = defineTool({
    name: "commit",
    description: "Commit one file on branch work.",
    parameters: object({ path: { type: "string" }, content: { type: "string" }, message: { type: "string" } }, ["path", "content", "message"]),
    replay: "safe",
    execute: async (args: WorkChange, api, context: Context) => {
      if (workspace === undefined) return { output: text("no workspace"), isError: true };
      const base = await api.memo("commit.base", await workTip(workspace), context);
      return { output: text(await commitWork(workspace, args, base)) };
    },
  });

  const Ticker = defineTask<null, { phase: "tick" }, null>({
    name: "granja.qualification.ticker",
    version: 1,
    initial: () => ({ phase: "tick" }),
    phases: {
      tick: async (_task, runtime) => {
        while (!runtime.signal.aborted) {
          appendFileSync(join(scratch, "ticks"), "tick\n");
          await new Promise((resolve) => setTimeout(resolve, tickMs));
        }
        throw runtime.signal.reason;
      },
    },
    abort: async (_task, runtime, context) => {
      writeFileSync(join(scratch, "ticker.stopped"), "stopped\n");
      await runtime.commit(() => ({ status: "terminal", outcome: { status: "aborted" } }), context);
    },
  });

  const startBackground = defineTool({
    name: "start_background",
    description: "Start background work.",
    parameters: object({}, []),
    execute: async (_args, api, context: Context) => {
      const id = await api.commit((tx) => tx.createTask(Ticker, null, { ownership: { kind: "conversation" }, background: true }), context);
      backgroundTasks.push(id);
      return { output: text("started") };
    },
  });

  const AfterRun = defineTask<null, { phase: "hold" }, null>({
    name: "granja.qualification.after-run",
    version: 1,
    initial: () => ({ phase: "hold" }),
    phases: {
      hold: async (_task, runtime, context) => {
        await untilAborted(gate("after_run"), runtime.signal);
        const conversation = await runtime.conversation(runtime.conversationId, context);
        await runtime.commit(async (tx) => {
          await conversation?.admit(tx, { type: "write", entry: { kind: afterRunEntryKind, data: { released: true } } });
          return { status: "terminal", outcome: { status: "completed", result: null } };
        }, context);
      },
    },
    abort: async (_task, runtime, context) => {
      await runtime.commit(() => ({ status: "terminal", outcome: { status: "aborted" } }), context);
    },
  });

  const extension = defineExtension({
    name: "granja-qualification",
    tools: [echo, effect, commit, startBackground],
    tasks: [Ticker, AfterRun],
    hooks: [
      hook(ToolTask, { beforeTool: async call => call.name === options.blockTool ? { block: "qualification policy" } : {} }),
      ...(options.afterRunLatch ? [hook(GenerationTask, { afterRun: async () => ({ tasks: [hookTask(AfterRun, null)] }) })] : []),
    ],
  });
  return { extension, backgroundTasks };
}

export interface WorkChange {
  path: string;
  content: string;
  message: string;
}

// commitWork makes one commit of change on branch work, checked out in the
// workspace, unless work already moved past base: then the commit was made by
// an earlier run of the same call, and its tip is returned.
export async function commitWork(workspace: string, change: WorkChange, base: string): Promise<string> {
  const tip = await workTip(workspace);
  if (tip !== base) return tip;
  if ((await git(workspace, ["symbolic-ref", "HEAD"])) !== "refs/heads/work") throw new Error("the workspace is not on branch work");
  const path = normalize(change.path);
  if (isAbsolute(path) || path.startsWith("..")) throw new Error("the path leaves the workspace");
  mkdirSync(dirname(join(workspace, path)), { recursive: true });
  writeFileSync(join(workspace, path), change.content);
  await git(workspace, ["add", "--", path]);
  await git(workspace, [...gitIdentity, "commit", "--quiet", "--no-verify", "-m", change.message], {
    GIT_AUTHOR_DATE: pinnedGitDate,
    GIT_COMMITTER_DATE: pinnedGitDate,
  });
  return workTip(workspace);
}
