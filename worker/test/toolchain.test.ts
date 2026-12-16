import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import * as chord from "@earendil-works/chord";
import * as piAi from "@earendil-works/pi-ai";
import * as piDurable from "@earendil-works/pi-durable";

test("node is the pinned worker version", () => {
  const pinned = readFileSync(new URL("../.node-version", import.meta.url), "utf8").trim();
  assert.equal(process.version, `v${pinned}`);
});

test("the runtime packages import by their exact names", () => {
  for (const [name, module] of Object.entries({ "@earendil-works/chord": chord, "@earendil-works/pi-ai": piAi, "@earendil-works/pi-durable": piDurable })) {
    assert.ok(Object.keys(module).length > 0, `${name} exports nothing`);
  }
});
