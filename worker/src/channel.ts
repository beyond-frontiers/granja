// The worker's side of the private channel with the Go supervisor
// (internal/piworker): the handshake (ready), start (idempotent: a repeated
// identical start is handed over again), abort, close, stdin EOF, and the
// money messages (reserve → grant or deny, settle). Any input the worker cannot
// accept ends it with a non-zero code, uninterpreted.
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import type { Meter, MeterAnswer, Settlement } from "./metered.ts";
import { LineReader, ProtocolViolation, decodeLine, encodeLine, messageTypes, protocolVersion, type Message, type MessageTable } from "./protocol.ts";

export const exitCodeFatal = 1;
export const exitCodeInvalidInput = 2;
// How long a clean exit waits for the close handler.
const closeBoundMs = 5000;

const strictBase64 = /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/;

// installedVersions reads, for each runtime dependency in the worker's
// package.json, the version of the installed package.
function installedVersions(): Record<string, string> {
  const readJson = (path: string) => JSON.parse(readFileSync(new URL(path, import.meta.url), "utf8"));
  const dependencies: Record<string, string> = readJson("../package.json").dependencies;
  return Object.fromEntries(Object.keys(dependencies).map((name) => [name, String(readJson(`../node_modules/${name}/package.json`).version)]));
}

// What the worker does with the messages the channel hands over.
export interface ChannelHandlers {
  // start receives the verified manifest of every start; a repeated start must
  // equal the first.
  start(manifest: Buffer, start: StartFields): void;
  // abort runs for Go's abort, at most once and only after a start.
  abort?(): void;
  // close runs before a clean exit (close or stdin EOF).
  close?(): Promise<void>;
  // other may accept a message the channel does not handle by returning true.
  other?(message: Message): boolean;
}

export interface StartFields {
  operationId: string;
  invocationId: string;
  runId: string;
}

export class WorkerChannel implements Meter {
  readonly #table: MessageTable;
  #exitCode: number | undefined;
  #startLine: string | undefined;
  #aborted = false;
  #beforeCleanExit: (() => Promise<void>) | undefined;
  #nextRef = 1;
  readonly #answers = new Map<number, (answer: MeterAnswer) => void>();

  constructor(table: MessageTable = messageTypes) {
    this.#table = table;
  }

  send(message: Message): void {
    process.stdout.write(encodeLine(message, this.#table));
  }

  // The trace cap and validation apply to these exact bytes. Splice them
  // into the envelope without parsing and serializing the payload again.
  agentMessage(eventId: string, payload: string): void {
    const line = `{"v":${protocolVersion},"type":"agent_message","event_id":${JSON.stringify(eventId)},"payload":${payload}}`;
    decodeLine(Buffer.from(line), "worker", this.#table);
    process.stdout.write(line + "\n");
  }

  // exit leaves once stderr and stdout have flushed what was written before it
  // (pipes are asynchronous on macOS). A fatal during close supersedes a
  // clean exit. A clean exit (0) first runs the close handler, for
  // at most closeBoundMs: a worker whose Go side is gone must still end.
  // Reserves still awaiting an answer are denied here: none can come any more.
  exit(code: number): void {
    if (this.#exitCode !== undefined) {
      if (this.#exitCode === 0 && code === exitCodeFatal) this.#exitCode = code;
      return;
    }
    this.#exitCode = code;
    process.stdin.pause();
    for (const [ref, answer] of this.#answers) answer({ granted: false, ref, code: "internal" });
    this.#answers.clear();
    const before = code === 0 && this.#beforeCleanExit ? this.#beforeCleanExit() : Promise.resolve();
    const bound = new Promise((resolve) => setTimeout(resolve, closeBoundMs).unref());
    void Promise.race([before, bound])
      .catch(() => {})
      .finally(() => process.stderr.write("", () => process.stdout.write("", () => process.exit(this.#exitCode))));
  }

  // fatal reports why the worker cannot go on, then exits non-zero.
  fatal(code: "storage_open_failed" | "internal", reason: string): void {
    process.stderr.write(`worker: fatal ${code}: ${reason}\n`);
    this.send({ type: "fatal", code });
    this.exit(exitCodeFatal);
  }

  refuse(reason: string): void {
    process.stderr.write(`worker: refused input: ${reason}\n`);
    this.exit(exitCodeInvalidInput);
  }

  // reserve asks Go for one model request and resolves with its grant or deny.
  // A worker that is exiting is answered at once with a deny.
  reserve(provider: string, modelId: string): Promise<MeterAnswer> {
    const ref = this.#nextRef++;
    if (this.#exitCode !== undefined) return Promise.resolve({ granted: false, ref, code: "internal" });
    return new Promise((resolve) => {
      this.#answers.set(ref, resolve);
      this.send({ type: "reserve", ref, provider, model_id: modelId });
    });
  }

  settle(settlement: Settlement): void {
    this.send({ type: "settle", ...settlement });
  }

  // serve sends ready and reads Go's messages, handing them to handlers.
  serve(handlers: ChannelHandlers): void {
    this.#beforeCleanExit = handlers.close;
    let versions: Record<string, string>;
    try {
      versions = installedVersions();
    } catch {
      this.send({ type: "fatal", code: "internal" });
      return this.exit(exitCodeFatal);
    }
    this.send({ type: "ready", protocol: protocolVersion, node: process.version, package_versions: versions, env_keys: Object.keys(process.env).sort() });
    const lines = new LineReader();
    process.stdin.on("data", (chunk: Buffer) => {
      if (this.#exitCode !== undefined) return;
      try {
        for (const line of lines.push(chunk)) {
          if (!this.#handle(decodeLine(line, "go", this.#table), handlers)) return;
        }
      } catch (error) {
        if (!(error instanceof ProtocolViolation)) throw error;
        this.refuse(error.message);
      }
    });
    // Go closed the channel (it ended or died): nothing more can arrive.
    process.stdin.on("end", () => this.exit(0));
  }

  // #handle returns false when the worker must stop reading.
  #handle(message: Message, handlers: ChannelHandlers): boolean {
    switch (message.type) {
      case "close":
        this.exit(0);
        return false;
      case "start":
        return this.#start(message, handlers);
      case "abort":
        if (this.#startLine === undefined || this.#aborted || !handlers.abort) {
          this.refuse("abort is not expected");
          return false;
        }
        this.#aborted = true;
        handlers.abort();
        return true;
      case "grant":
      case "deny": {
        const ref = message.ref as number;
        const answer = this.#answers.get(ref);
        if (!answer) {
          this.refuse(`${message.type} answers no reserve awaiting an answer`);
          return false;
        }
        this.#answers.delete(ref);
        answer(message.type === "grant" ? { granted: true, ref, callId: message.call_id as string } : { granted: false, ref, code: message.code as string });
        return true;
      }
    }
    if (handlers.other?.(message)) return true;
    this.refuse(`${message.type} is not expected`);
    return false;
  }

  #start(message: Message, handlers: ChannelHandlers): boolean {
    if (this.#aborted) {
      this.refuse("start after abort");
      return false;
    }
    const startLine = JSON.stringify(message);
    if (this.#startLine !== undefined && startLine !== this.#startLine) {
      this.refuse("a repeated start differs from the first");
      return false;
    }
    const manifestB64 = message.manifest_b64 as string;
    if (!strictBase64.test(manifestB64)) {
      this.refuse("manifest_b64 is not base64");
      return false;
    }
    const manifest = Buffer.from(manifestB64, "base64");
    if (createHash("sha256").update(manifest).digest("hex") !== message.manifest_sha256) {
      this.send({ type: "fatal", code: "manifest_mismatch" });
      this.exit(exitCodeFatal);
      return false;
    }
    this.#startLine = startLine;
    handlers.start(manifest, { operationId: message.operation_id as string, invocationId: message.invocation_id as string, runId: message.run_id as string });
    return true;
  }
}
