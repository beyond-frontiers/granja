// Package observation holds the pure definition of what Granja observes about AI
// use: the worker-reported trace summary of one invocation, its validator and the
// only function that derives its figures. Nothing here reads files, the network
// or a database, and no control path reads its output (ADR docs/adrs/architecture.md).
package observation

import (
	"fmt"
	"regexp"
)

// MaxTraceSummaryBytes caps a trace summary payload; a longer one is oversized.
const MaxTraceSummaryBytes = 262144

// The fixed values a version 1 trace summary carries.
const (
	TraceSummaryCommand = "trace_summary"
	TraceSchemaV1       = "1"
	TraceSemconv        = "semantic-conventions-genai@v0.1.0"

	OperationInvokeAgent = "invoke_agent"
	OperationChat        = "chat"
	OperationExecuteTool = "execute_tool"
)

// TraceSummary is the whole agent message payload a worker sends once per
// invocation. It carries no identity field: Go adds run, task, attempt,
// invocation, role, profile and claim epoch from its own records.
type TraceSummary struct {
	Command   string       `json:"command"`
	Schema    string       `json:"granja.trace.schema"`
	Semconv   string       `json:"granja.trace.semconv"`
	Truncated bool         `json:"truncated"`
	Root      RootRecord   `json:"root"`
	Calls     []CallRecord `json:"calls"`
	Tools     []ToolRecord `json:"tools"`
	// The aggregates hold the records that did not fit under the size cap.
	// Truncated is true exactly when at least one of them is present.
	CallAggregate *CallAggregate `json:"call_aggregate,omitempty"`
	ToolAggregate []ToolCount    `json:"tool_aggregate,omitempty"`
}

// RootRecord is the invocation itself (an invoke_agent-style record).
type RootRecord struct {
	Operation  string `json:"gen_ai.operation.name"`
	DurationMS *int64 `json:"granja.duration_ms,omitempty"`
}

// CallRecord is one model request (a chat-style record). InputTokens is the
// provider's uncached input plus cache reads and cache writes. Retry is nil when
// the worker cannot tell whether the request was re-sent.
type CallRecord struct {
	Operation    string     `json:"gen_ai.operation.name"`
	CallID       string     `json:"granja.call_id"`
	Provider     string     `json:"gen_ai.provider.name,omitempty"`
	Model        string     `json:"gen_ai.request.model"`
	InputTokens  int64      `json:"gen_ai.usage.input_tokens"`
	OutputTokens int64      `json:"gen_ai.usage.output_tokens"`
	CostUSD      *float64   `json:"granja.cost.usd,omitempty"`
	CostSource   CostSource `json:"granja.cost.source"`
	Retry        *bool      `json:"granja.retry,omitempty"`
	ErrorType    string     `json:"error.type,omitempty"`
	DurationMS   *int64     `json:"granja.duration_ms,omitempty"`
}

// ToolRecord is one tool call (an execute_tool-style record). An empty Outcome
// means the outcome was not recorded, never that the call succeeded.
type ToolRecord struct {
	Operation  string      `json:"gen_ai.operation.name"`
	Name       string      `json:"gen_ai.tool.name"`
	ToolCallID string      `json:"gen_ai.tool.call.id,omitempty"`
	Outcome    ToolOutcome `json:"granja.tool.outcome,omitempty"`
	DurationMS *int64      `json:"granja.duration_ms,omitempty"`
}

// CallAggregate folds the call records left out of a truncated summary. Retries
// is nil when any folded record lacked its retry marker.
type CallAggregate struct {
	Count        int64    `json:"count"`
	Models       []string `json:"models"`
	InputTokens  int64    `json:"gen_ai.usage.input_tokens"`
	OutputTokens int64    `json:"gen_ai.usage.output_tokens"`
	Retries      *int64   `json:"retries,omitempty"`
}

// ToolCount counts the folded tool records of one tool name and outcome; an
// empty Outcome counts records whose outcome was not recorded.
type ToolCount struct {
	Name    string      `json:"gen_ai.tool.name"`
	Outcome ToolOutcome `json:"granja.tool.outcome,omitempty"`
	Count   int64       `json:"count"`
}

// CostSource says where a call's cost figure came from.
type CostSource string

const (
	CostSourceProvider CostSource = "provider"
	CostSourceCatalog  CostSource = "catalog"
	CostSourceUnknown  CostSource = "unknown"
)

// ToolOutcome is how a tool call ended, when the worker recorded it.
type ToolOutcome string

const (
	ToolOutcomeSuccess ToolOutcome = "success"
	ToolOutcomeError   ToolOutcome = "error"
)

// identityFields are written by Go from its own records, never by the worker.
var identityFields = map[string]bool{
	"granja.run_id":           true,
	"granja.task_id":          true,
	"granja.attempt_id":       true,
	"granja.invocation_id":    true,
	"granja.role":             true,
	"granja.profile_id":       true,
	"granja.profile_revision": true,
	"granja.claim_epoch":      true,
}

var (
	// idPattern is the shape of granja.call_id and gen_ai.tool.call.id; an ID
	// that fails it is malformed.
	idPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`)
	// namePattern is the shape of model, provider, tool and error-type names; a
	// name that fails it is free text.
	namePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:/@-]{0,127}$`)
)

// RejectionReason is why a trace summary was not accepted.
type RejectionReason string

const (
	RejectedOversized     RejectionReason = "oversized"
	RejectedMalformed     RejectionReason = "malformed"
	RejectedUnknownSchema RejectionReason = "unknown_schema"
	RejectedFreeText      RejectionReason = "free_text"
)

// RejectionError names the rule a payload broke. Path is a JSON pointer to the
// offending value or to the object holding an unknown field, and empty when the
// payload as a whole is rejected; neither Path nor Detail repeats
// worker-supplied text other than known field names.
type RejectionError struct {
	Reason RejectionReason
	Path   string
	Detail string
}

func (e *RejectionError) Error() string {
	return fmt.Sprintf("trace summary %s at %q: %s", e.Reason, e.Path, e.Detail)
}

func reject(reason RejectionReason, path, detail string) error {
	return &RejectionError{Reason: reason, Path: path, Detail: detail}
}
