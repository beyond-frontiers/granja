import assert from "node:assert/strict";
import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { createHash } from "node:crypto";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { after, afterEach, test } from "node:test";

const workerRoot = new URL("..", import.meta.url);
const mainPath = new URL("../src/main.ts", import.meta.url).pathname;

// The worker runs as the Go supervisor runs it: an allowlisted environment with
// a temporary HOME and TMPDIR, so no credential variable or file reaches it.
const home = mkdtempSync(join(tmpdir(), "granja-worker-test-"));
after(() => rmSync(home, { recursive: true, force: true }));
const allowlistedEnv = { PATH: `${dirname(process.execPath)}:/usr/bin:/bin`, HOME: home, TMPDIR: home, LANG: "C.UTF-8" };

interface Run {
  child: ChildProcessWithoutNullStreams;
  lines: string[];
  nextLine: () => Promise<string>;
  exit: Promise<{ code: number | null; signal: NodeJS.Signals | null }>;
}

// A failed assertion must not leave a worker holding the test run open.
const running = new Set<ChildProcessWithoutNullStreams>();
afterEach(() => {
  for (const child of running) child.kill("SIGKILL");
  running.clear();
});

// Each worker gets its own storage directory, as the Go supervisor passes it.
const newStorage = () => mkdtempSync(join(home, "storage-"));

const startWorker = (storage: string = newStorage()): Run => {
  const child = spawn(process.execPath, ["--disable-warning=ExperimentalWarning", mainPath, storage], {
    cwd: workerRoot,
    env: allowlistedEnv,
    stdio: ["pipe", "pipe", "pipe"],
  });
  running.add(child);
  const lines: string[] = [];
  const waiting: ((line: string) => void)[] = [];
  let buffered = "";
  child.stdout.setEncoding("utf8");
  child.stdout.on("data", (chunk: string) => {
    buffered += chunk;
    for (let end = buffered.indexOf("\n"); end >= 0; end = buffered.indexOf("\n")) {
      const line = buffered.slice(0, end);
      buffered = buffered.slice(end + 1);
      const waiter = waiting.shift();
      if (waiter) waiter(line);
      else lines.push(line);
    }
  });
  child.stderr.resume();
  child.stdin.on("error", () => {}); // EPIPE once the worker refused the input and exited
  const nextLine = () => {
    const line = lines.shift();
    return line !== undefined ? Promise.resolve(line) : new Promise<string>((resolve) => waiting.push(resolve));
  };
  const exit = new Promise<{ code: number | null; signal: NodeJS.Signals | null }>((resolve) =>
    child.on("exit", (code, signal) => resolve({ code, signal })),
  );
  return { child, lines, nextLine, exit };
};

// within fails when the worker does not end in time, and kills it.
const within = async <T>(run: Run, promise: Promise<T>, ms = 10_000): Promise<T> => {
  let timer: NodeJS.Timeout | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(() => {
      run.child.kill("SIGKILL");
      reject(new Error(`the worker did not answer or end within ${ms} ms`));
    }, ms);
  });
  try {
    return await Promise.race([promise, timeout]);
  } finally {
    clearTimeout(timer);
  }
};

// A production manifest. The production worker has no model provider (paid
// execution is blocked), so its run ends unanswered with no_model, before any
// model request.
const manifest = Buffer.from(
  '{"schema":"granja.dispatch-manifest/v1","model":{"provider":"faux","model_id":"faux-1"},"prompt":"worker test","retry":{"max_retries":1,"base_delay_ms":10}}',
);
const operationId = "7a9c1e3f-2b4d-4c6e-8f0a-1b2c3d4e5f06";
const startLine = (digestOf: Buffer = manifest, content: Buffer = manifest, operation = operationId) =>
  JSON.stringify({
    v: 1,
    type: "start",
    operation_id: operation,
    invocation_id: "4f2b8c3e-1a6d-4e8b-b7c2-9d0e1f2a3b04",
    run_id: "0b1d0e8a-5c7e-4f43-9a51-6f0b2a9d1c01",
    manifest_b64: content.toString("base64"),
    manifest_sha256: createHash("sha256").update(digestOf).digest("hex"),
  }) + "\n";

const message = async (run: Run) => JSON.parse(await within(run, run.nextLine()));
const unansweredNoModel = { v: 1, type: "phase", state: "unanswered", after_run_pending: 0, reason: "no_model" };
const idle = { v: 1, type: "phase", state: "idle", after_run_pending: 0 };

test("ready reports the protocol, node, installed package versions and environment keys", async () => {
  const run = startWorker();
  const ready = JSON.parse(await within(run, run.nextLine()));
  const pins = JSON.parse(readFileSync(new URL("../package.json", import.meta.url), "utf8")).dependencies;
  for (const name of Object.keys(pins)) {
    const installed = JSON.parse(readFileSync(new URL(`../node_modules/${name}/package.json`, import.meta.url), "utf8")).version;
    assert.equal(ready.package_versions[name], installed, name);
  }
  // macOS CoreFoundation sets __CF_USER_TEXT_ENCODING inside every process that loads it; the parent never passes it.
  const envKeys = (ready.env_keys as string[]).filter((key) => !(process.platform === "darwin" && key === "__CF_USER_TEXT_ENCODING"));
  assert.deepEqual(envKeys, Object.keys(allowlistedEnv).sort());
  assert.deepEqual({ ...ready, env_keys: envKeys }, {
    v: 1,
    type: "ready",
    protocol: 1,
    node: process.version,
    package_versions: pins,
    env_keys: Object.keys(allowlistedEnv).sort(),
  });
  run.child.stdin.end();
  assert.deepEqual(await within(run, run.exit), { code: 0, signal: null });
});

test("a start opens the durable storage and submits the operation; close exits 0", async () => {
  const storage = newStorage();
  const run = startWorker(storage);
  await within(run, run.nextLine());
  run.child.stdin.write(startLine());
  const attached = await message(run);
  assert.deepEqual(attached, { v: 1, type: "attached", root_id: attached.root_id, submission_id: attached.submission_id, created: true, submissions_total: 1 });
  assert.match(attached.root_id, /^\d+$/);
  assert.match(attached.submission_id, /^\d+$/);
  assert.deepEqual(await message(run), unansweredNoModel);
  assert.deepEqual(await message(run), idle);
  run.child.stdin.write('{"v":1,"type":"close"}\n');
  assert.deepEqual(await within(run, run.exit), { code: 0, signal: null });
  assert.deepEqual(run.lines, []);
  assert.ok(existsSync(join(storage, "pi.sqlite")));
});

test("a repeated start returns the same root and submission; another start is refused", async () => {
  const storage = newStorage();
  const run = startWorker(storage);
  await within(run, run.nextLine());
  run.child.stdin.write(startLine());
  const first = await message(run);
  run.child.stdin.write(startLine());
  const replies = [await message(run), await message(run), await message(run)];
  const second = replies.find((reply) => reply.type === "attached");
  assert.deepEqual(second, { ...first, created: false });
  assert.deepEqual(replies.filter((reply) => reply.type === "phase"), [unansweredNoModel, idle]);
  run.child.stdin.write(startLine(manifest, manifest, "7a9c1e3f-2b4d-4c6e-8f0a-1b2c3d4e5f07"));
  assert.deepEqual(await within(run, run.exit), { code: 2, signal: null });
  assert.deepEqual(run.lines, []);

  // A new process on the same storage finds the same submission.
  const again = startWorker(storage);
  await within(again, again.nextLine());
  again.child.stdin.write(startLine());
  assert.deepEqual(await message(again), { ...first, created: false });
  again.child.stdin.end();
  assert.deepEqual(await within(again, again.exit), { code: 0, signal: null });
});

test("abort is acknowledged with aborted once the conversation is idle", async () => {
  const run = startWorker();
  await within(run, run.nextLine());
  run.child.stdin.write(startLine());
  assert.equal((await message(run)).type, "attached");
  run.child.stdin.write('{"v":1,"type":"abort"}\n');
  const replies: { type: string }[] = [];
  for (let reply = await message(run); ; reply = await message(run)) {
    replies.push(reply);
    if (reply.type === "aborted") break;
  }
  assert.ok(replies.every((reply) => reply.type === "phase" || reply.type === "aborted"), JSON.stringify(replies));
  run.child.stdin.write('{"v":1,"type":"close"}\n');
  assert.deepEqual(await within(run, run.exit), { code: 0, signal: null });
  assert.deepEqual(run.lines, []);
});

test("a start in the same chunk as abort is refused", async () => {
  const run = startWorker();
  await message(run);
  run.child.stdin.write(startLine());
  assert.equal((await message(run)).type, "attached");
  run.child.stdin.end('{"v":1,"type":"abort"}\n' + startLine());
  assert.deepEqual(await within(run, run.exit), { code: 2, signal: null });
  assert.ok(!run.lines.some((line) => JSON.parse(line).type === "attached"));
});

test("a manifest the worker cannot run is refused with fatal internal", async () => {
  for (const content of [
    '{"schema":"granja.dispatch-manifest/v1","fixture":"no model"}',
    manifest.toString().replace('"prompt"', '"unknown":1,"prompt"'),
    manifest.toString().replace('"schema":"granja.dispatch-manifest/v1"', '"schema":"granja.dispatch-manifest/v2"'),
    manifest.toString().replace('"max_retries":1', '"max_retries":1.5'),
    manifest.toString().replace('"prompt":"worker test"', '"prompt":"worker test","prompt":"again"'),
  ]) {
    const run = startWorker();
    await within(run, run.nextLine());
    run.child.stdin.write(startLine(Buffer.from(content), Buffer.from(content)));
    assert.deepEqual(await message(run), { v: 1, type: "fatal", code: "internal" }, content);
    assert.deepEqual(await within(run, run.exit), { code: 1, signal: null });
  }
});

test("storage that does not open is refused with fatal storage_open_failed", async () => {
  const storage = newStorage();
  writeFileSync(join(storage, "pi.sqlite"), "not a database ".repeat(400));
  const run = startWorker(storage);
  await within(run, run.nextLine());
  run.child.stdin.write(startLine());
  assert.deepEqual(await message(run), { v: 1, type: "fatal", code: "storage_open_failed" });
  assert.deepEqual(await within(run, run.exit), { code: 1, signal: null });
  assert.deepEqual(run.lines, []);
});

test("immediate close preserves a storage open failure", async () => {
  const storage = newStorage();
  writeFileSync(join(storage, "pi.sqlite"), "not a database ".repeat(400));
  const run = startWorker(storage);
  await message(run);
  run.child.stdin.write(startLine() + '{"v":1,"type":"close"}\n');
  assert.deepEqual(await within(run, run.exit), { code: 1, signal: null });
  assert.deepEqual(run.lines.map((line) => JSON.parse(line)), [{ v: 1, type: "fatal", code: "storage_open_failed" }]);
});

test("a start whose manifest does not match its digest is refused with fatal manifest_mismatch", async () => {
  const run = startWorker();
  await within(run, run.nextLine());
  run.child.stdin.write(startLine(Buffer.from("another manifest")));
  assert.deepEqual(JSON.parse(await within(run, run.nextLine())), { v: 1, type: "fatal", code: "manifest_mismatch" });
  assert.deepEqual(await within(run, run.exit), { code: 1, signal: null });
});

test("stdin EOF exits 0, before and after start", async () => {
  for (const before of [[], [startLine()]]) {
    const run = startWorker();
    await within(run, run.nextLine());
    for (const line of before) run.child.stdin.write(line);
    run.child.stdin.end();
    assert.deepEqual(await within(run, run.exit), { code: 0, signal: null });
    // After a start only the harness's own reports may have been sent.
    assert.ok(run.lines.every((line) => ["attached", "phase"].includes(JSON.parse(line).type)), run.lines.join("\n"));
  }
});

test("a start without a storage directory is refused with fatal internal", async () => {
  const run = startWorker("");
  await within(run, run.nextLine());
  run.child.stdin.write(startLine());
  assert.deepEqual(await message(run), { v: 1, type: "fatal", code: "internal" });
  assert.deepEqual(await within(run, run.exit), { code: 1, signal: null });
});

test("invalid or unexpected input exits non-zero without an answer", async () => {
  for (const input of [
    "not json\n",
    '{"v":1,"type":"close","type":"close"}\n',
    '{"v":1,"type":"close","succeeded":true}\n',
    '{"v":1,"type":"run_succeeded"}\n',
    '{"v":1,"type":"ready","protocol":1,"node":"v1","package_versions":{},"env_keys":[]}\n',
    '{"v":1,"type":"grant","ref":1,"call_id":"c"}\n',
    '{"v":1,"type":"abort"}\n',
    " ".repeat(1048577) + "\n",
    startLine().replace('"manifest_b64":"', '"manifest_b64":"!'),
  ]) {
    const run = startWorker();
    await within(run, run.nextLine());
    run.child.stdin.write(input);
    const { code } = await within(run, run.exit);
    assert.notEqual(code, 0, input.slice(0, 80));
    assert.deepEqual(run.lines, [], input.slice(0, 80));
  }
});
