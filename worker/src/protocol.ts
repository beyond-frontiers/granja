// Schema v1 of the private channel between the Go supervisor and this worker
// (TASK-009 proposal §3): newline-delimited JSON, UTF-8, one object per line
// carrying "v":1 and a "type", at most maxLineBytes per line. The table below
// equals the Go supervisor's (internal/piworker/testdata/message-types.json,
// checked by test/protocol.test.ts). No message means done, succeeded or task
// complete.

export const protocolVersion = 1;
export const maxLineBytes = 1048576;

export type Direction = "go" | "worker";
export type Kind = "string" | "integer" | "boolean" | "string_list" | "string_map" | "json_object" | readonly string[] | Fields;
// A field name ending in "?" is optional.
export interface Fields {
  readonly [name: string]: Kind;
}

export type MessageTable = Readonly<Record<string, { readonly from: Direction; readonly fields: Fields }>>;

export const messageTypes: MessageTable = {
  start: {
    from: "go",
    fields: { operation_id: "string", invocation_id: "string", run_id: "string", manifest_b64: "string", manifest_sha256: "string" },
  },
  grant: { from: "go", fields: { ref: "integer", call_id: "string" } },
  deny: {
    from: "go",
    fields: { ref: "integer", code: ["budget", "unpriced_model", "stale_claim", "lease", "deadline", "terminal", "internal"] },
  },
  abort: { from: "go", fields: {} },
  close: { from: "go", fields: {} },
  ready: { from: "worker", fields: { protocol: "integer", node: "string", package_versions: "string_map", env_keys: "string_list" } },
  attached: { from: "worker", fields: { root_id: "string", submission_id: "string", created: "boolean", submissions_total: "integer" } },
  reserve: { from: "worker", fields: { ref: "integer", provider: "string", model_id: "string" } },
  settle: {
    from: "worker",
    fields: {
      ref: "integer",
      call_id: "string",
      outcome: ["completed", "failed", "aborted"],
      "usage?": {
        input: "integer",
        output: "integer",
        cache_read: "integer",
        cache_write: "integer",
        "cost_usd_micros?": "integer",
        cost_from_provider: "boolean",
      },
    },
  },
  phase: { from: "worker", fields: { state: ["answered", "unanswered", "idle"], after_run_pending: "integer", "reason?": "string" } },
  agent_message: { from: "worker", fields: { event_id: "string", payload: "json_object" } },
  aborted: { from: "worker", fields: {} },
  fatal: { from: "worker", fields: { code: ["storage_open_failed", "manifest_mismatch", "version_mismatch", "internal"] } },
};

export type ViolationKind =
  | "malformed"
  | "oversize"
  | "duplicate_key"
  | "unknown_version"
  | "unknown_type"
  | "wrong_direction"
  | "unknown_field"
  | "bad_field";

// A line refused without interpreting it. The message names schema fields and
// types only, never the line's text.
export class ProtocolViolation extends Error {
  readonly kind: ViolationKind;
  constructor(kind: ViolationKind, detail: string) {
    super(`protocol_violation ${kind}: ${detail}`);
    this.kind = kind;
  }
}

export interface Message {
  readonly type: string;
  readonly [field: string]: unknown;
}

const utf8 = new TextDecoder("utf-8", { fatal: true });

// decodeLine accepts one line (without its newline) sent by `from`, checking in
// the Go supervisor's order: JSON object in UTF-8, unique keys, version, type,
// direction, fields. The qualification worker passes its own table.
export function decodeLine(line: Uint8Array, from: Direction, table: MessageTable = messageTypes): Message {
  let text: string;
  let value: unknown;
  try {
    text = utf8.decode(line);
    value = JSON.parse(text);
  } catch {
    throw new ProtocolViolation("malformed", "not one JSON value in UTF-8");
  }
  if (!isObject(value)) throw new ProtocolViolation("malformed", "not a JSON object");
  if (hasDuplicateKey(text)) throw new ProtocolViolation("duplicate_key", "an object repeats a key");
  const { v, type, ...fields } = value;
  if (v !== protocolVersion) throw new ProtocolViolation("unknown_version", "v is not 1");
  if (typeof type !== "string") throw new ProtocolViolation("unknown_type", "type is absent or not a string");
  const spec = Object.hasOwn(table, type) ? table[type] : undefined;
  if (!spec) throw new ProtocolViolation("unknown_type", "type is not a schema v1 message type");
  if (spec.from !== from) throw new ProtocolViolation("wrong_direction", `${type} is sent by ${spec.from}, not by ${from}`);
  checkFields(fields, spec.fields, type);
  return { type, ...fields };
}

// encodeLine writes a message as one line with its newline, after checking it
// as the receiving side will.
export function encodeLine(message: Message, table: MessageTable = messageTypes): string {
  const { type, ...fields } = message;
  const line = JSON.stringify({ v: protocolVersion, type, ...fields });
  const spec = Object.hasOwn(table, type) ? table[type] : undefined;
  if (!spec) throw new ProtocolViolation("unknown_type", "type is not a schema v1 message type");
  if (Buffer.byteLength(line) > maxLineBytes) throw new ProtocolViolation("oversize", `${type} exceeds ${maxLineBytes} bytes`);
  decodeLine(Buffer.from(line), spec.from, table);
  return line + "\n";
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function checkFields(value: Record<string, unknown>, fields: Fields, path: string): void {
  for (const name of Object.keys(value)) {
    if (!Object.hasOwn(fields, name) && !Object.hasOwn(fields, `${name}?`)) {
      throw new ProtocolViolation("unknown_field", `${path} has a field schema v1 does not define`);
    }
  }
  for (const [declared, kind] of Object.entries(fields)) {
    const optional = declared.endsWith("?");
    const name = optional ? declared.slice(0, -1) : declared;
    if (!Object.hasOwn(value, name)) {
      if (optional) continue;
      throw new ProtocolViolation("bad_field", `${path}.${name} is missing`);
    }
    checkValue(value[name], kind, `${path}.${name}`);
  }
}

const isNonemptyString = (value: unknown): boolean => typeof value === "string" && value !== "";

function checkValue(value: unknown, kind: Kind, path: string): void {
  if (value === null) throw new ProtocolViolation("bad_field", `${path} is null`);
  const bad = (what: string) => new ProtocolViolation("bad_field", `${path} ${what}`);
  if (Array.isArray(kind)) {
    if (!isNonemptyString(value)) throw bad("is not a nonempty string");
    if (!kind.includes(value as string)) throw bad("is outside its enumeration");
    return;
  }
  switch (kind) {
    case "string":
      if (!isNonemptyString(value)) throw bad("is not a nonempty string");
      return;
    case "integer":
      if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0) throw bad("is not an integer from 0 to 9007199254740991");
      return;
    case "boolean":
      if (typeof value !== "boolean") throw bad("is not a boolean");
      return;
    case "string_list":
      if (!Array.isArray(value) || !value.every(isNonemptyString)) throw bad("is not a list of nonempty strings");
      return;
    case "string_map":
      if (!isObject(value) || !Object.entries(value).every(([key, item]) => key !== "" && isNonemptyString(item))) {
        throw bad("is not an object of nonempty strings");
      }
      return;
    case "json_object":
      if (!isObject(value)) throw bad("is not a JSON object");
      return;
  }
  if (!isObject(value)) throw bad("is not an object");
  checkFields(value, kind as Fields, path);
}

// hasDuplicateKey reports whether any object in a valid JSON text repeats a
// key at any depth. JSON.parse keeps the last duplicate silently, so the text
// is scanned: keys are compared after unescaping, as JSON.parse reads them.
export function hasDuplicateKey(text: string): boolean {
  const scopes: ({ keys: Set<string>; expectKey: boolean } | null)[] = [];
  for (let index = 0; index < text.length; index++) {
    const character = text[index];
    const scope = scopes.at(-1);
    if (character === '"') {
      let end = index + 1;
      while (text[end] !== '"') end += text[end] === "\\" ? 2 : 1;
      if (scope && scope.expectKey) {
        const key = JSON.parse(text.slice(index, end + 1)) as string;
        if (scope.keys.has(key)) return true;
        scope.keys.add(key);
        scope.expectKey = false;
      }
      index = end;
    } else if (character === "{") {
      scopes.push({ keys: new Set(), expectKey: true });
    } else if (character === "[") {
      scopes.push(null);
    } else if (character === "}" || character === "]") {
      scopes.pop();
    } else if (character === "," && scope) {
      scope.expectKey = true;
    }
  }
  return false;
}

// LineReader splits stdin into lines of at most maxLineBytes (newline
// excluded), keeping bytes until their line is complete so a multibyte
// character split across chunks stays whole.
export class LineReader {
  private pending: Buffer[] = [];
  private pendingBytes = 0;

  push(chunk: Buffer): Buffer[] {
    const lines: Buffer[] = [];
    let start = 0;
    for (let end = chunk.indexOf(0x0a); end >= 0; end = chunk.indexOf(0x0a, start)) {
      const part = chunk.subarray(start, end);
      if (this.pendingBytes + part.length > maxLineBytes) throw new ProtocolViolation("oversize", `a line exceeds ${maxLineBytes} bytes`);
      lines.push(Buffer.concat([...this.pending, part]));
      this.pending = [];
      this.pendingBytes = 0;
      start = end + 1;
    }
    const rest = chunk.subarray(start);
    if (this.pendingBytes + rest.length > maxLineBytes) throw new ProtocolViolation("oversize", `a line exceeds ${maxLineBytes} bytes`);
    if (rest.length > 0) {
      this.pending.push(rest);
      this.pendingBytes += rest.length;
    }
    return lines;
  }
}
