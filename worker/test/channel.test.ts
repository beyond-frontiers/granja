// The channel's clean exit (close or stdin EOF), run in a child process since
// it ends the process.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { dirname } from "node:path";
import { test } from "node:test";

const channelURL = new URL("../src/channel.ts", import.meta.url).href;
const env = { PATH: `${dirname(process.execPath)}:/usr/bin:/bin`, LANG: "C.UTF-8" };

// runChannel runs a worker made of script (an ES module body with channel in
// scope), ends its stdin after its first stdout line and returns its exit code,
// stderr and how long it took to end after the EOF. A worker still running 10 s
// after the EOF is killed (code null).
async function runChannel(script: string): Promise<{ code: number | null; stderr: string; afterEOFMs: number }> {
  const child = spawn(process.execPath, ["--disable-warning=ExperimentalWarning", "--input-type=module", "-e",
    `import { WorkerChannel } from ${JSON.stringify(channelURL)};\nconst channel = new WorkerChannel();\n${script}`], { env, stdio: ["pipe", "pipe", "pipe"] });
  let stderr = "";
  child.stderr.setEncoding("utf8").on("data", (chunk: string) => (stderr += chunk));
  await new Promise((resolve) => child.stdout.once("data", resolve));
  const eof = Date.now();
  child.stdin.end();
  const deadline = setTimeout(() => child.kill("SIGKILL"), 10_000);
  const code = await new Promise<number | null>((resolve) => child.on("exit", (exitCode) => resolve(exitCode)));
  clearTimeout(deadline);
  return { code, stderr, afterEOFMs: Date.now() - eof };
}

test("a clean exit waits at most 5 s for a close handler that never ends", { timeout: 20_000 }, async () => {
  // The pending close keeps the process alive, as a Harness that does not close would.
  const { code, afterEOFMs } = await runChannel("channel.serve({ start() {}, close: () => new Promise(() => setInterval(() => {}, 1 << 30)) });");
  assert.equal(code, 0);
  assert.ok(afterEOFMs >= 4500 && afterEOFMs < 9000, `exited ${afterEOFMs} ms after EOF`);
});

test("a reserve still awaiting its answer at EOF is denied, and the close handler runs", { timeout: 20_000 }, async () => {
  const { code, stderr, afterEOFMs } = await runChannel(`channel.serve({ start() {}, close: async () => process.stderr.write("closed\\n") });
channel.reserve("faux", "faux-1").then((answer) => process.stderr.write(JSON.stringify(answer) + "\\n"));`);
  assert.equal(code, 0);
  assert.deepEqual(stderr.split("\n").sort(), ["", "closed", '{"granted":false,"ref":1,"code":"internal"}']);
  assert.ok(afterEOFMs < 2000, `exited ${afterEOFMs} ms after EOF`);
});
