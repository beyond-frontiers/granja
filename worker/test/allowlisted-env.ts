// Imported first by every test file that runs pi-ai code. pi-ai reads provider
// credentials from environment variables and from files under HOME (AWS
// profiles, Google application default credentials: dist/env-api-keys.js), so
// those tests run with the Go supervisor's allowlisted environment: PATH, LANG
// and a fresh empty HOME and TMPDIR. The one other variable kept is the test
// runner's own NODE_TEST_CONTEXT, through which a test file reports to
// node --test. ES modules evaluate their imports in order, so this runs before
// any pi-ai module is evaluated.
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";

export const testHome = mkdtempSync(join(tmpdir(), "granja-worker-test-home-"));
process.on("exit", () => rmSync(testHome, { recursive: true, force: true }));

export const testRunnerVariable = "NODE_TEST_CONTEXT";
for (const name of Object.keys(process.env)) if (name !== testRunnerVariable) delete process.env[name];
Object.assign(process.env, { HOME: testHome, LANG: "C.UTF-8", PATH: `${dirname(process.execPath)}:/usr/bin:/bin`, TMPDIR: testHome });
