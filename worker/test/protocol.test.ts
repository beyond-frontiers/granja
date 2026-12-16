import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import {
  LineReader,
  ProtocolViolation,
  decodeLine,
  encodeLine,
  hasDuplicateKey,
  maxLineBytes,
  messageTypes,
  protocolVersion,
  type Message,
} from "../src/protocol.ts";

// Shared with the Go supervisor's tests (internal/piworker), so the two message
// tables and the strictness cases cannot drift apart.
const sharedFixture = (name: string): unknown =>
  JSON.parse(readFileSync(new URL(`../../internal/piworker/testdata/${name}`, import.meta.url), "utf8"));

interface TypeFixture {
  protocol: number;
  max_line_bytes: number;
  envelope: string[];
  messages: Record<string, unknown>;
}

interface ViolationFixture {
  from: string;
  cases: { name: string; line: string; kind: string }[];
}

const violationKind = (run: () => unknown): string | undefined => {
  try {
    run();
  } catch (error) {
    if (error instanceof ProtocolViolation) return error.kind;
    throw error;
  }
  return undefined;
};

const examples: Record<string, Message> = {
  start: {
    type: "start",
    operation_id: "7a9c1e3f-2b4d-4c6e-8f0a-1b2c3d4e5f06",
    invocation_id: "4f2b8c3e-1a6d-4e8b-b7c2-9d0e1f2a3b04",
    run_id: "0b1d0e8a-5c7e-4f43-9a51-6f0b2a9d1c01",
    manifest_b64: "e30=",
    manifest_sha256: "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a",
  },
  grant: { type: "grant", ref: 1, call_id: "c0ffee00-0000-4000-8000-000000000001" },
  deny: { type: "deny", ref: 2, code: "budget" },
  abort: { type: "abort" },
  close: { type: "close" },
  ready: { type: "ready", protocol: 1, node: "v22.24.0", package_versions: { "@earendil-works/pi-durable": "1.10.0" }, env_keys: ["HOME"] },
  attached: { type: "attached", root_id: "root-1", submission_id: "submission-1", created: true, submissions_total: 1 },
  reserve: { type: "reserve", ref: 3, provider: "faux", model_id: "faux-1" },
  settle: {
    type: "settle",
    ref: 3,
    call_id: "c0ffee00-0000-4000-8000-000000000001",
    outcome: "completed",
    usage: { input: 10, output: 5, cache_read: 0, cache_write: 0, cost_usd_micros: 1234, cost_from_provider: true },
  },
  phase: { type: "phase", state: "answered", after_run_pending: 1, reason: "stop" },
  agent_message: { type: "agent_message", event_id: "report_attempt:1", payload: { command: "report_attempt", report: { attempt_id: "a" } } },
  aborted: { type: "aborted" },
  fatal: { type: "fatal", code: "manifest_mismatch" },
};

test("the message table equals the shared fixture", () => {
  const fixture = sharedFixture("message-types.json") as TypeFixture;
  assert.equal(protocolVersion, fixture.protocol);
  assert.equal(maxLineBytes, fixture.max_line_bytes);
  assert.deepEqual(fixture.envelope, ["v", "type"]);
  assert.deepEqual(JSON.parse(JSON.stringify(messageTypes)), fixture.messages);
});

test("no message type claims completion or acceptance", () => {
  for (const name of Object.keys(messageTypes)) {
    assert.doesNotMatch(name, /done|succe|complet|accept|pass|finish|approv|merge|verdict|evidence/i);
  }
  assert.equal(violationKind(() => decodeLine(Buffer.from('{"v":1,"type":"run_succeeded"}'), "worker")), "unknown_type");
});

test("every message type encodes and decodes, from its own side only", () => {
  assert.deepEqual(Object.keys(examples).sort(), Object.keys(messageTypes).sort());
  for (const [name, spec] of Object.entries(messageTypes)) {
    const message = examples[name]!;
    const line = encodeLine(message);
    assert.ok(line.startsWith(`{"v":1,"type":"${name}"`), line);
    assert.ok(line.endsWith("\n") && line.indexOf("\n") === line.length - 1, line);
    assert.deepEqual(decodeLine(Buffer.from(line.slice(0, -1)), spec.from), message);
    const other = spec.from === "go" ? "worker" : "go";
    assert.equal(violationKind(() => decodeLine(Buffer.from(line.slice(0, -1)), other)), "wrong_direction", name);
  }
  assert.equal(violationKind(() => encodeLine({ type: "fatal", code: "done" })), "bad_field");
  assert.equal(violationKind(() => encodeLine({ type: "run_succeeded" })), "unknown_type");
});

test("every shared strictness case is a protocol violation of its kind", () => {
  const fixture = sharedFixture("protocol-violations.json") as ViolationFixture;
  assert.equal(fixture.from, "worker");
  assert.ok(fixture.cases.length > 0);
  for (const { name, line, kind } of fixture.cases) {
    assert.equal(violationKind(() => decodeLine(Buffer.from(line), "worker")), kind, name);
  }
  const invalidUtf8 = Buffer.concat([Buffer.from('{"v":1,"type":"agent_message","event_id":"e'), Buffer.from([0xff]), Buffer.from('","payload":{}}')]);
  assert.equal(violationKind(() => decodeLine(invalidUtf8, "worker")), "malformed");
});

test("Go-side messages are checked as strictly", () => {
  const start = examples.start!;
  const line = (message: object) => Buffer.from(JSON.stringify({ v: 1, ...message }));
  assert.equal(violationKind(() => decodeLine(line({ ...start, extra: true }), "go")), "unknown_field");
  assert.equal(violationKind(() => decodeLine(line({ ...start, run_id: null }), "go")), "bad_field");
  assert.equal(violationKind(() => decodeLine(line({ ...start, run_id: undefined }), "go")), "bad_field");
  assert.equal(violationKind(() => decodeLine(Buffer.from('{"v":1,"type":"close","type":"close"}'), "go")), "duplicate_key");
  assert.equal(violationKind(() => decodeLine(Buffer.from('{"v":1,"type":"deny","ref":1,"code":"granted"}'), "go")), "bad_field");
});

test("the duplicate-key detector reads keys as JSON does", () => {
  assert.equal(hasDuplicateKey('{"a":1,"b":{"a":2}}'), false);
  assert.equal(hasDuplicateKey('{"a":1,"a":2}'), true);
  assert.equal(hasDuplicateKey('{"a":"x","\\u0061":"y"}'), true);
  assert.equal(hasDuplicateKey('{"a":[{"k":1},{"k":1,"k":2}]}'), true);
  assert.equal(hasDuplicateKey('{"a":"{\\"k\\":1,\\"k\\":2}"}'), false);
  assert.equal(hasDuplicateKey('[{"k":1},{"k":2}]'), false);
  assert.equal(hasDuplicateKey('{"k":{},"j":[],"l":"\\"k\\""}'), false);
});

test("the line reader enforces the line limit", () => {
  const padded = (size: number) => {
    const line = '{"v":1,"type":"fatal","code":"internal"}';
    return line + " ".repeat(size - line.length);
  };
  const exact = new LineReader().push(Buffer.from(padded(maxLineBytes) + "\n"));
  assert.equal(exact.length, 1);
  assert.equal(exact[0]!.length, maxLineBytes);
  assert.equal(violationKind(() => new LineReader().push(Buffer.from(padded(maxLineBytes + 1) + "\n"))), "oversize");
  assert.equal(violationKind(() => new LineReader().push(Buffer.from(padded(maxLineBytes + 1)))), "oversize");

  const reader = new LineReader();
  assert.deepEqual(reader.push(Buffer.from(padded(maxLineBytes - 10))), []);
  assert.equal(violationKind(() => reader.push(Buffer.from(" ".repeat(11)))), "oversize");
});

test("the line reader joins chunks and keeps multibyte characters whole", () => {
  const reader = new LineReader();
  const bytes = Buffer.from('{"v":1,"type":"agent_message","event_id":"é","payload":{}}\n{"v":1,"type":"aborted"}\n');
  const split = bytes.indexOf(0xc3) + 1;
  assert.deepEqual(reader.push(bytes.subarray(0, split)), []);
  const lines = reader.push(bytes.subarray(split));
  assert.equal(lines.length, 2);
  assert.equal(decodeLine(lines[0]!, "worker").event_id, "é");
  assert.equal(decodeLine(lines[1]!, "worker").type, "aborted");
});
