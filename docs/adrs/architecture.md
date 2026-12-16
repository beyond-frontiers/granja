# Architecture decisions

Decisions that shape Granja's architecture, with the reason for each. Newest last. Source plans live under `.features/` and are not needed to read this file.

## ADR-1 — AI traces: terms, invariants and the trace summary record (2026-12-12)

Status: accepted. The user approved the AI traces plan (TD1–TD10) on 2026-12-11. This entry records TD2, TD3 (tier A), TD4 (summary message) and TD7 as built in TASK-020 (`internal/observation`).

### Terms

"Trace" and "manifest" each name several things. Code, docs and the console keep these names apart:

| Term | Meaning |
|---|---|
| **Run timeline** | The ordered control transitions of a run (`implementation_transitions`). |
| **Dispatch trace** | Everything recorded about one start or abort operation, found by its operation ID, used for reconciliation (`internal/repository/run_dispatch_trace.go`). It is not an AI trace. |
| **Trace summary** | The worker-reported summary of one invocation: models, tokens, call and tool counts, timings. One per invocation, stored as one row (table `implementation_trace_summaries`, TASK-026). |
| **Trace file, tier A / tier B** | The retained file of call and tool records for one invocation. Tier A is caller-safe: Go's identity wrapper around the accepted summary, unchanged. Tier B is the redacted, operator-only transcript. |
| **Dispatch manifest** | The instruction and configuration bytes sent to start an invocation (`connector.StartRequest.Manifest`, `manifest_sha256`). |
| **Artifact manifest** | The list of retained artifacts in a run snapshot (contract §7). |
| **Input manifest** | What an invocation is allowed to read (TASK-013's "fresh context" test). |

### Traces are observations; review stays independent

The five invariants of the plan's TD7:

- (i) **No Go control path reads trace data.** Transitions, claims, spend and acceptance never read it. All SQL stays in `internal/repository`, and only `internal/repository/run_trace_summaries.go` reads or writes the summaries table, which no control command calls. `internal/observation` holds the pure code: the record, the validator, the figures function, and later the ingest decision and the learning measures. `internal/dispatch` reaches ingest only through an interface it defines itself, so `go list -deps ./internal/dispatch` never includes `internal/observation`. Three checks guard this once those pieces exist: that `go list -deps` rule; a grep rule that no Go file other than `run_trace_summaries.go` and `_test.go` files names `implementation_trace_summaries`; and a test that a scripted run produces identical control rows with tracing absent, malformed, oversized, duplicated, replayed after takeover or failing to store.
- (ii) **Trace bytes never enter an input manifest.** No trace, summary or transcript ID or byte enters any invocation's input manifest. This includes repair implementers, who get the spec, the diff and the evidence, never earlier transcripts.
- (iii) **Worker credentials cannot read.** A worker holds only `attempt.report` (`internal/authority/authority.go`).
- (iv) **Storage is separate per invocation.** Each invocation's Pi Durable storage lives outside its working copy, and a reviewer's storage path differs from the implementer's.
- (v) **Past traces never reach a prompt automatically.** Improving a prompt means a human-reviewed new profile revision. The learning loop is a human loop.

### Vocabulary

The trace summary is a Granja-defined format with its own version (`granja.trace.schema`). Its attribute names follow the OpenTelemetry GenAI semantic conventions (`gen_ai.operation.name`, `gen_ai.request.model`, `gen_ai.usage.input_tokens`, `gen_ai.tool.name`, …), pinned to release `semantic-conventions-genai` v0.1.0 (written as `granja.trace.semconv` = `semantic-conventions-genai@v0.1.0`). Granja's own facts use `granja.*`. Cost uses `granja.cost.usd` with `granja.cost.source` = `provider | catalog | unknown`, because the conventions define no cost attribute. Granja copies the names and pins the release, and takes no OpenTelemetry dependency: the conventions have Development status and v0.1.0 already renamed attributes, so a later export is a mapping Granja owns.

### Unknown or incomplete is never shown as a complete number

A worker-reported figure the summary cannot state completely is shown as missing, never as a partial total or a zero:

- **Tool outcomes.** A tool record without `granja.tool.outcome` counts as "not recorded", never as success.
- **Retries.** Retries are counted only when every call record carries `granja.retry`, and, on a truncated summary, the call aggregate carries its `retries` count. Otherwise the figure reads "retries not recorded", never 0. A summary with no call records and no call aggregate has retries 0, recorded: no marker is missing (`valid-no-calls.json`). A worker that cannot tell whether a request was re-sent leaves the marker off; it never writes `false`.
- **Truncation.** Records beyond the size cap are folded into aggregates that keep every figure. The figures function adds them, so a truncated summary gives complete figures, never the kept records' partial sums.
- **Cost.** A worker without a cost amount leaves `granja.cost.usd` out and sends `granja.cost.source` = `unknown`; it never sends 0 in its place. The ledger in cents stays the only money authority.

`observation.InvocationFigures` is the only place these figures are derived. It returns `Retries == nil` for "retries not recorded" and `ToolFigures.NotRecorded` for calls without an outcome.

### The trace summary record, version 1

The record is the whole agent message payload (`connector.AgentMessage.Payload`), including `"command": "trace_summary"`. Ingest stores exactly these bytes. The shared fixtures in `internal/observation/testdata/` (listed with their expected outcome in `cases.json`) are the reference for the worker's TypeScript mirror.

- **Top level** (all required unless marked optional):
  - `command` = `trace_summary`;
  - `granja.trace.schema` = `"1"`;
  - `granja.trace.semconv` = `semantic-conventions-genai@v0.1.0`;
  - `truncated` (boolean);
  - `root`;
  - `calls` (array, may be empty);
  - `tools` (array, may be empty);
  - optional `call_aggregate` and `tool_aggregate`.
- **Root** (one, `invoke_agent`-style): `gen_ai.operation.name` = `invoke_agent`; optional `granja.duration_ms`.
- **Call record** (`chat`-style; the number of call records is the invocation's "turns"):
  - `gen_ai.operation.name` = `chat`;
  - `granja.call_id` (an ID, unique in the summary);
  - `gen_ai.request.model` (a name);
  - `gen_ai.usage.input_tokens`: the provider's uncached input plus cache reads plus cache writes, a sum, not a rename;
  - `gen_ai.usage.output_tokens`;
  - `granja.cost.source`;
  - optional `gen_ai.provider.name` (a name), `granja.cost.usd` (a finite number ≥ 0, required unless the source is `unknown`), `granja.retry` (boolean: true on an agent-level re-sent request, false on a first request, absent when unknown), `error.type` (a name: the fixed error category, never a message) and `granja.duration_ms`.
- **Tool record** (`execute_tool`-style): `gen_ai.operation.name` = `execute_tool`; `gen_ai.tool.name` (a name); optional `gen_ai.tool.call.id` (an ID, unique in the summary), `granja.tool.outcome` = `success | error` (absent means not recorded) and `granja.duration_ms`.
- **Call aggregate** (the call records beyond the cap):
  - `count` ≥ 1;
  - `models` (distinct names, at least one);
  - `gen_ai.usage.input_tokens` and `gen_ai.usage.output_tokens` (sums);
  - optional `retries` ≤ `count`, absent when any folded record lacked its marker.
- **Tool aggregate** (the tool records beyond the cap): a non-empty array of `{gen_ai.tool.name, optional granja.tool.outcome, count ≥ 1}`, one entry per tool name and outcome. An entry without an outcome counts records whose outcome was not recorded.
- **Truncation.** `truncated` is true exactly when at least one aggregate is present. The worker computes the aggregates; Go checks only their shape.
- **Values.**
  - Integers are whole numbers from 0 to 9007199254740991, so a JavaScript reader holds them exactly. Totals over records and aggregates stay in that range too.
  - Strings are never empty.
  - `null` is never a value.
  - An optional field is left out, never sent blank.
- **Patterns.**
  - An ID (`granja.call_id`, `gen_ai.tool.call.id`) matches `^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`. One that does not is `malformed`.
  - A name (model, provider, tool, `error.type`) matches `^[A-Za-z0-9][A-Za-z0-9._:/@-]{0,127}$`: ASCII, no spaces, at most 128 characters. One that does not is `free_text`.
  - Both patterns accept `_`, so Pi's error category `provider_error`, snake_case tool names and `toolu_…` tool-call IDs pass; names also accept `/` and `@` for model names such as `anthropic/claude-sonnet-4.5` and `claude-sonnet-4-5@20250929`. `valid-pi-names.json` pins these characters and the Go tests pin the 128-character limit. A provider tool-call ID that fails the ID pattern is left out or replaced by a worker-minted ID, never sent.
  - Tier A therefore holds no free text: every field is a number, a boolean, an ID, an enumerated value or a pattern-checked name.
- **Identity fields** are written by Go, never by the worker: `granja.run_id`, `granja.task_id`, `granja.attempt_id`, `granja.invocation_id`, `granja.role`, `granja.profile_id`, `granja.profile_revision`, `granja.claim_epoch`. Any of them, in any object of the payload, makes the record `malformed`. Go takes identity from the claim whose channel delivered the message.

**Rejection order.** `observation.DecodeTraceSummary` accepts a record or rejects it with exactly one reason. Reasons are checked in this order, and a payload that breaks two rules reports the earlier one:

1. `oversized`: the raw payload is longer than 262144 bytes. Exactly 262144 is accepted.
2. `malformed`: the payload is not one JSON object in UTF-8, or a key repeats at any depth.
3. `unknown_schema`: `granja.trace.schema` is absent, not a string or not a known version. This is checked before every other field rule, so a newer worker's record with new fields reads `unknown_schema`, not `malformed`.
4. `malformed`: every other shape rule. This covers an unknown field, an identity field, a wrong type, `null`, a missing required field, a value outside an enumeration, an ID failing its pattern, a repeated ID, model or aggregate entry, and the truncation and count rules.
5. `free_text`: a name in a record or in an aggregate fails the name pattern.

Rules 2 and 3 run on the raw object before any field is decoded. That is why the decoder reads the object and the schema first and only then applies the shape rules: one strict pass could not let the schema rule win over an unknown field.

**Consequences.** Any new field or enumeration value needs a new schema version, and Go must learn it before a worker sends it. A worker that sends a newer version gets `unknown_schema` until then. The rejection reason is the only diagnostic stored; `RejectionError` never repeats worker-supplied text other than known field names.

## ADR-2 — Pi Durable is an offline invocation adapter (2026-12-15)

**Workers report; Granja decides.** `internal/piworker` owns private NDJSON pipes and locks one sensitive SQLite directory per invocation. `worker/` pins Node 22.24.0 and Pi Durable, pi-ai and chord 1.10.0 (locked npm tree, install scripts disabled). Worker-dependent Go tests skip without that Node and `worker/node_modules`; qualification sets `GRANJA_REQUIRE_WORKER=1` to fail instead. Pure Go codec and dispatcher replay tests need neither.

Only a faux provider runs. Each request through `Models`, including retries and compaction, needs a Go ledger grant; only provider-billed cost settles known. Unknown stops the run. After idle, the adapter sends ADR-1 observations before reporting a changed `work` tip, never a model claim. Calls come from metering, retries from phase attributes and repeated task/attempt pairs, tools from committed history. Missing usage or lost pre-restart observations mean no worker trace. Reattachment is qualified offline only; factory process death still means C6. There is no C17 emission; binding valid evidence to the invocation and gate and providing a connector command path remain prerequisites to wiring.

**Limits.** Local process groups and allowlisted environments are not tool or network isolation. On macOS the worker inherited the advisory lock but its children did not and could outlive it. Linux, `setsid` escapees, the `indeterminate` termination verdict, power loss and container WAL are unverified. Faux lacks classify and image generation; the wrapper key allowlist, not refusal alone, guards those paths. No real billing, SDK retry or bypass guarantees: paid use stays blocked pending Go-held credentials, controlled egress, per-request reservations and real price bounds.
