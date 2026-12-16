// The dispatch manifest as the worker reads it (TASK-009 proposal §3): Go
// composes it and binds its SHA-256 to the invocation's storage; the channel
// checked the digest. The worker reads only what runs the conversation and
// refuses anything else: an unknown or repeated member, another schema, or a
// value of the wrong shape.
import { isAbsolute } from "node:path";
import { hasDuplicateKey } from "./protocol.ts";

export const manifestSchema = "granja.dispatch-manifest/v1";

export interface Manifest {
  // The conversation's model, as pi-ai's Models names it.
  model: { provider: string; modelId: string };
  workspace?: { path: string; inputCommit: string };
  // The user input the invocation submits.
  prompt: string;
  // Pi Durable's generation retry (settings.retry; TASK-009 Q1 offline: 1).
  retry: { maxRetries: number; baseDelayMs: number };
  // Members the caller allowed besides these (the qualification worker's
  // "qualification"), unchecked.
  extra: Record<string, unknown>;
}

export class InvalidManifest extends Error {}

// Go's model price table: the supervisor reads it, the worker only allows it.
const goMembers = ["models"];

// parseManifest reads a manifest. extraMembers names the additional top-level
// members the caller accepts.
export function parseManifest(bytes: Buffer, extraMembers: readonly string[] = []): Manifest {
  const text = bytes.toString("utf8");
  let value: unknown;
  try {
    value = JSON.parse(text);
  } catch {
    throw new InvalidManifest("the manifest is not JSON");
  }
  if (hasDuplicateKey(text)) throw new InvalidManifest("the manifest repeats a key");
  const manifest = object(value, "manifest", ["schema", "model", "prompt", "retry"], [...goMembers, "workspace", ...extraMembers]);
  if (manifest.schema !== manifestSchema) throw new InvalidManifest(`the manifest's schema is not ${manifestSchema}`);
  const model = object(manifest.model, "model", ["provider", "model_id"]);
  const retry = object(manifest.retry, "retry", ["max_retries", "base_delay_ms"]);
  let workspace: Manifest["workspace"];
  if (manifest.workspace !== undefined) {
    const checkout = object(manifest.workspace, "workspace", ["path", "input_commit"]);
    const path = nonemptyString(checkout.path, "workspace.path");
    const inputCommit = nonemptyString(checkout.input_commit, "workspace.input_commit");
    if (!isAbsolute(path) || !/^[0-9a-f]{40}$/.test(inputCommit)) throw new InvalidManifest("invalid workspace");
    workspace = { path, inputCommit };
  }
  return {
    workspace,
    model: { provider: nonemptyString(model.provider, "model.provider"), modelId: nonemptyString(model.model_id, "model.model_id") },
    prompt: nonemptyString(manifest.prompt, "prompt"),
    retry: { maxRetries: count(retry.max_retries, "retry.max_retries"), baseDelayMs: count(retry.base_delay_ms, "retry.base_delay_ms") },
    extra: Object.fromEntries(extraMembers.filter((name) => Object.hasOwn(manifest, name)).map((name) => [name, manifest[name]])),
  };
}

// object checks a JSON object with exactly the required members and possibly
// the optional ones.
function object(value: unknown, path: string, required: readonly string[], optional: readonly string[] = []): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) throw new InvalidManifest(`${path} is not an object`);
  const members = value as Record<string, unknown>;
  for (const name of Object.keys(members)) {
    if (!required.includes(name) && !optional.includes(name)) throw new InvalidManifest(`${path} has an unknown member`);
  }
  for (const name of required) if (!Object.hasOwn(members, name)) throw new InvalidManifest(`${path}.${name} is missing`);
  return members;
}

function nonemptyString(value: unknown, path: string): string {
  if (typeof value !== "string" || value === "") throw new InvalidManifest(`${path} is not a nonempty string`);
  return value;
}

function count(value: unknown, path: string): number {
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0) throw new InvalidManifest(`${path} is not an integer of 0 or more`);
  return value;
}
