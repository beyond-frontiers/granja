import "./allowlisted-env.ts";
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { test } from "node:test";
import { createModels, type Context } from "@earendil-works/pi-ai";
import { billedFaux } from "../src/billed-faux.ts";
import { commitWork, pinnedGitDate } from "../src/qualification-tools.ts";
import { testHome } from "./allowlisted-env.ts";

const sourceDir = new URL("../src/", import.meta.url);

// reachableFrom follows the static relative imports (./ and ../) of a source
// file in src/; it returns the files reached, named relative to src/.
function reachableFrom(entry: string): Set<string> {
  const reached = new Set<string>();
  const visit = (url: URL) => {
    const file = url.href.startsWith(sourceDir.href) ? url.href.slice(sourceDir.href.length) : url.href;
    if (reached.has(file)) return;
    reached.add(file);
    const text = readFileSync(url, "utf8");
    assert.doesNotMatch(text, /\bimport\s*\(/, `${file} has a dynamic import`);
    for (const [, target] of text.matchAll(/(?:^|\n)\s*(?:import|export)\b[^;]*?["'](\.\.?\/[^"']+)["']/g)) visit(new URL(target!, url));
  };
  visit(new URL(entry, sourceDir));
  return reached;
}

test("production code has no import path to the qualification worker", () => {
  const production = reachableFrom("main.ts");
  for (const productionFile of ["channel.ts", "protocol.ts", "conversation.ts", "manifest.ts", "metered.ts"]) {
    assert.ok(production.has(productionFile), `the walker found ${[...production]}, not ${productionFile}`);
  }
  for (const testOnly of ["qualification.ts", "billed-faux.ts", "qualification-tools.ts"]) assert.equal(production.has(testOnly), false, testOnly);
  assert.equal(reachableFrom("metered.ts").has("billed-faux.ts"), false);
  // The qualification entrypoint does reach the production modules it qualifies.
  const qualification = reachableFrom("qualification.ts");
  for (const file of ["metered.ts", "billed-faux.ts", "channel.ts", "conversation.ts", "qualification-tools.ts"]) assert.ok(qualification.has(file), file);
});

const context: Context = { messages: [{ role: "user", content: "hello", timestamp: 0 }] };

test("billedFaux rewrites the final message's usage to the scripted one", async () => {
  const faux = billedFaux();
  const models = createModels();
  models.setProvider(faux.provider);
  const model = faux.model();
  faux.script([
    { usage: { input: 7, output: 3, cache_read: 1, cache_write: 0, cost_total: 0.0001, total_from_provider: true } },
    { usage: { input: 7, output: 3, cache_read: 1, cache_write: 0, cost_total: 0.002 } },
    { error: "overloaded (scripted billed failure)", usage: { input: 7, output: 0, cache_read: 0, cache_write: 0, cost_total: 0.0002, total_from_provider: true } },
    { text: "estimated by the faux" },
  ]);
  const billed = await models.complete(model, context);
  assert.equal(billed.stopReason, "stop");
  assert.deepEqual(billed.usage, {
    input: 7, output: 3, cacheRead: 1, cacheWrite: 0, totalTokens: 11,
    cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0.0001, totalFromProvider: true },
  });
  const unflagged = await models.complete(model, context);
  assert.equal(unflagged.usage.cost.total, 0.002);
  assert.equal("totalFromProvider" in unflagged.usage.cost, false);
  const failed = await models.complete(model, context);
  assert.equal(failed.stopReason, "error");
  assert.equal(failed.errorMessage, "overloaded (scripted billed failure)");
  assert.equal(failed.usage.cost.totalFromProvider, true);
  // Without a scripted usage the faux's own estimate stays: never billed.
  const estimated = await models.complete(model, context);
  assert.equal(estimated.usage.cost.totalFromProvider, undefined);
  assert.ok(estimated.usage.input > 0);
  assert.equal(faux.state.callCount, 4);
});

// The faux answers a deferred request with a handle and never runs its response
// factory, so only the first request arrives; both are recorded as received.
test("billedFaux records the options it receives and announces each arrival at its factory", async () => {
  const arrivals: string[] = [];
  const faux = billedFaux({ models: ["faux-1", "faux-2"], onArrival: async (options) => void arrivals.push(String(options?.maxRetries)) });
  const models = createModels();
  models.setProvider(faux.provider);
  faux.script([{ text: "one" }, { text: "two" }]);
  await models.complete(faux.model("faux-2"), context, { maxRetries: 4 });
  await models.streamSimple(faux.model(), context, { deferred: true }).result();
  assert.deepEqual(arrivals, ["4"]);
  assert.deepEqual(faux.received, [{ maxRetries: 4, deferred: false }, { maxRetries: undefined, deferred: true }]);
});

test("billedFaux answers a scripted tool call with toolUse and the scripted usage", async () => {
  const faux = billedFaux();
  const models = createModels();
  models.setProvider(faux.provider);
  faux.script([{ tool_calls: [{ id: "call-1", name: "echo", arguments: { text: "hi" } }], usage: { input: 3, output: 2, cache_read: 0, cache_write: 0, cost_total: 0.001, total_from_provider: true } }]);
  const message = await models.complete(faux.model(), context);
  assert.equal(message.stopReason, "toolUse");
  assert.deepEqual(message.content, [{ type: "toolCall", id: "call-1", name: "echo", arguments: { text: "hi" } }]);
  assert.equal(message.usage.cost.total, 0.001);
});

const git = (workspace: string, ...args: string[]) =>
  execFileSync("git", ["-C", workspace, ...args], { encoding: "utf8", env: { ...process.env, GIT_CONFIG_NOSYSTEM: "1" } }).trim();

// A workspace as 008 hands it over: a standalone repository on branch work.
function workspace(): string {
  const dir = mkdtempSync(join(testHome, "workspace-"));
  git(dir, "init", "--quiet", "--initial-branch=work");
  execFileSync("git", ["-C", dir, "-c", "user.name=Input", "-c", "user.email=input@granja.invalid", "commit", "--quiet", "--allow-empty", "-m", "input"], {
    env: { ...process.env, GIT_CONFIG_NOSYSTEM: "1", GIT_AUTHOR_DATE: pinnedGitDate, GIT_COMMITTER_DATE: pinnedGitDate },
  });
  return dir;
}

test("the commit tool's work is idempotent: a rerun from the same base commits nothing more", async () => {
  const dir = workspace();
  const base = git(dir, "rev-parse", "refs/heads/work");
  const change = { path: "notes/result.txt", content: "qualified\n", message: "Record the result" };
  const tip = await commitWork(dir, change, base);
  assert.notEqual(tip, base);
  assert.equal(await commitWork(dir, change, base), tip);
  assert.equal(git(dir, "rev-list", "--count", "refs/heads/work"), "2");
  assert.equal(git(dir, "show", "-s", "--format=%an <%ae> %ad|%cn <%ce> %cd", "--date=iso-strict", tip),
    "Granja qualification <qualification@granja.invalid> 2026-12-01T00:00:00Z|Granja qualification <qualification@granja.invalid> 2026-12-01T00:00:00Z");
  assert.equal(git(dir, "show", "refs/heads/work:notes/result.txt"), "qualified");
  // The same change from the same base gives the same commit in another workspace: dates and identity are pinned.
  const other = workspace();
  assert.equal(await commitWork(other, change, git(other, "rev-parse", "refs/heads/work")), tip);
});
