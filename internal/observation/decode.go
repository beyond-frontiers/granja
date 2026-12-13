package observation

import (
	"bytes"
	"encoding/json"
	"math"
	"reflect"
	"strconv"
	"strings"
	"unicode/utf8"
)

// maxSafeInteger is the largest integer a JSON reader using IEEE doubles (the
// worker's TypeScript mirror) holds exactly.
const maxSafeInteger int64 = 9007199254740991

// DecodeTraceSummary accepts a worker's trace summary payload or rejects it with
// a *RejectionError. The rules are decided in this order, so a payload breaking
// two of them reports the earlier one:
//  1. oversized: longer than MaxTraceSummaryBytes;
//  2. malformed: not one JSON object in UTF-8, or a repeated key;
//  3. unknown_schema: granja.trace.schema absent, not a string or not "1",
//     before any field rule, so a newer record with new fields reads as such;
//  4. malformed: every other shape rule (unknown or identity field, wrong type,
//     missing field, value outside an enumeration, bad ID, truncation shape);
//  5. free_text: a model, provider, tool or error-type name fails its pattern.
func DecodeTraceSummary(payload []byte) (*TraceSummary, error) {
	if len(payload) > MaxTraceSummaryBytes {
		return nil, reject(RejectedOversized, "", "payload exceeds 262144 bytes")
	}
	top, err := readObject(payload)
	if err != nil {
		return nil, err
	}
	if err := checkSchema(top); err != nil {
		return nil, err
	}
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.UseNumber()
	if err := readShape(decoder, reflect.TypeFor[TraceSummary](), ""); err != nil {
		return nil, err
	}
	var summary TraceSummary
	if err := json.Unmarshal(payload, &summary); err != nil {
		return nil, reject(RejectedMalformed, "", "could not decode the checked shape")
	}
	if err := checkValues(&summary); err != nil {
		return nil, err
	}
	if err := checkNames(&summary); err != nil {
		return nil, err
	}
	return &summary, nil
}

// readObject checks rule 2 and returns the top-level members.
func readObject(payload []byte) (map[string]json.RawMessage, error) {
	if !utf8.Valid(payload) || !json.Valid(payload) {
		return nil, reject(RejectedMalformed, "", "expected one JSON value in UTF-8")
	}
	decoder := json.NewDecoder(bytes.NewReader(payload))
	if token, _ := decoder.Token(); token != json.Delim('{') {
		return nil, reject(RejectedMalformed, "", "expected an object")
	}
	if err := checkUniqueKeys(decoder); err != nil {
		return nil, err
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(payload, &top); err != nil {
		return nil, reject(RejectedMalformed, "", "could not decode the object")
	}
	return top, nil
}

// checkUniqueKeys walks the members of the object whose opening brace the
// decoder just read, and of every object nested in it. json.Valid already
// checked the syntax, so token errors cannot occur. The error names no path:
// a repeated key may sit under keys the schema does not define, which are
// worker text.
func checkUniqueKeys(decoder *json.Decoder) error {
	seen := map[string]bool{}
	for decoder.More() {
		key, _ := decoder.Token()
		name := key.(string)
		if seen[name] {
			return reject(RejectedMalformed, "", "repeated object key")
		}
		seen[name] = true
		if err := checkUniqueKeysIn(decoder); err != nil {
			return err
		}
	}
	_, _ = decoder.Token()
	return nil
}

func checkUniqueKeysIn(decoder *json.Decoder) error {
	token, _ := decoder.Token()
	switch token {
	case json.Delim('{'):
		return checkUniqueKeys(decoder)
	case json.Delim('['):
		for decoder.More() {
			if err := checkUniqueKeysIn(decoder); err != nil {
				return err
			}
		}
		_, _ = decoder.Token()
	}
	return nil
}

func checkSchema(top map[string]json.RawMessage) error {
	raw, ok := top["granja.trace.schema"]
	if !ok {
		return reject(RejectedUnknownSchema, "/granja.trace.schema", "schema version is missing")
	}
	var version string
	if err := json.Unmarshal(raw, &version); err != nil {
		return reject(RejectedUnknownSchema, "/granja.trace.schema", "schema version is not a string")
	}
	if version != TraceSchemaV1 {
		return reject(RejectedUnknownSchema, "/granja.trace.schema", "schema version is not known")
	}
	return nil
}

func pointerPath(parent, key string) string {
	return parent + "/" + strings.NewReplacer("~", "~0", "/", "~1").Replace(key)
}

// readShape checks one value against the field types of the record structs:
// exact keys, no unknown or identity field, no null, required fields present
// (omitempty marks the optional ones), no blank strings, and integers between 0
// and maxSafeInteger. Keys are already unique (readObject).
func readShape(decoder *json.Decoder, kind reflect.Type, path string) error {
	for kind.Kind() == reflect.Pointer {
		kind = kind.Elem()
	}
	token, _ := decoder.Token()
	switch kind.Kind() {
	case reflect.Struct:
		if token != json.Delim('{') {
			return reject(RejectedMalformed, path, "expected an object")
		}
		fields := make(map[string]reflect.StructField, kind.NumField())
		for index := 0; index < kind.NumField(); index++ {
			field := kind.Field(index)
			name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
			fields[name] = field
		}
		seen := make(map[string]bool, len(fields))
		for decoder.More() {
			key, _ := decoder.Token()
			name := key.(string)
			if identityFields[name] {
				return reject(RejectedMalformed, pointerPath(path, name), "identity fields are added by Go, never by the worker")
			}
			field, ok := fields[name]
			if !ok {
				return reject(RejectedMalformed, path, "unknown field")
			}
			seen[name] = true
			if err := readShape(decoder, field.Type, pointerPath(path, name)); err != nil {
				return err
			}
		}
		_, _ = decoder.Token()
		for index := 0; index < kind.NumField(); index++ {
			name, option, _ := strings.Cut(kind.Field(index).Tag.Get("json"), ",")
			if option != "omitempty" && !seen[name] {
				return reject(RejectedMalformed, pointerPath(path, name), "required field is missing")
			}
		}
	case reflect.Slice:
		if token != json.Delim('[') {
			return reject(RejectedMalformed, path, "expected an array")
		}
		for index := 0; decoder.More(); index++ {
			if err := readShape(decoder, kind.Elem(), pointerPath(path, strconv.Itoa(index))); err != nil {
				return err
			}
		}
		_, _ = decoder.Token()
	case reflect.String:
		if value, ok := token.(string); !ok || value == "" {
			return reject(RejectedMalformed, path, "expected a nonempty string")
		}
	case reflect.Bool:
		if _, ok := token.(bool); !ok {
			return reject(RejectedMalformed, path, "expected a boolean")
		}
	case reflect.Int64:
		number, ok := token.(json.Number)
		if !ok {
			return reject(RejectedMalformed, path, "expected an integer")
		}
		value, err := strconv.ParseInt(string(number), 10, 64)
		if err != nil || value < 0 || value > maxSafeInteger {
			return reject(RejectedMalformed, path, "expected an integer from 0 to 9007199254740991")
		}
	case reflect.Float64:
		number, ok := token.(json.Number)
		if !ok {
			return reject(RejectedMalformed, path, "expected a number")
		}
		value, err := strconv.ParseFloat(string(number), 64)
		if err != nil || math.IsInf(value, 0) || value < 0 {
			return reject(RejectedMalformed, path, "expected a finite non-negative number")
		}
	}
	return nil
}

// checkValues applies the malformed rules that need more than a field's type.
func checkValues(summary *TraceSummary) error {
	if summary.Command != TraceSummaryCommand {
		return reject(RejectedMalformed, "/command", "expected trace_summary")
	}
	if summary.Semconv != TraceSemconv {
		return reject(RejectedMalformed, "/granja.trace.semconv", "expected "+TraceSemconv)
	}
	if summary.Root.Operation != OperationInvokeAgent {
		return reject(RejectedMalformed, "/root/gen_ai.operation.name", "expected invoke_agent")
	}
	callIDs := map[string]bool{}
	for index, call := range summary.Calls {
		path := "/calls/" + strconv.Itoa(index)
		switch {
		case call.Operation != OperationChat:
			return reject(RejectedMalformed, path+"/gen_ai.operation.name", "expected chat")
		case !idPattern.MatchString(call.CallID):
			return reject(RejectedMalformed, path+"/granja.call_id", "call ID does not match "+idPattern.String())
		case callIDs[call.CallID]:
			return reject(RejectedMalformed, path+"/granja.call_id", "call ID repeats an earlier call record")
		case !validCostSource(call.CostSource):
			return reject(RejectedMalformed, path+"/granja.cost.source", "expected provider, catalog or unknown")
		case call.CostUSD == nil && call.CostSource != CostSourceUnknown:
			return reject(RejectedMalformed, path+"/granja.cost.usd", "a provider or catalog cost needs its amount")
		}
		callIDs[call.CallID] = true
	}
	toolCallIDs := map[string]bool{}
	for index, tool := range summary.Tools {
		path := "/tools/" + strconv.Itoa(index)
		switch {
		case tool.Operation != OperationExecuteTool:
			return reject(RejectedMalformed, path+"/gen_ai.operation.name", "expected execute_tool")
		case tool.ToolCallID != "" && !idPattern.MatchString(tool.ToolCallID):
			return reject(RejectedMalformed, path+"/gen_ai.tool.call.id", "tool call ID does not match "+idPattern.String())
		case tool.ToolCallID != "" && toolCallIDs[tool.ToolCallID]:
			return reject(RejectedMalformed, path+"/gen_ai.tool.call.id", "tool call ID repeats an earlier tool record")
		case !validOutcome(tool.Outcome):
			return reject(RejectedMalformed, path+"/granja.tool.outcome", "expected success or error")
		}
		if tool.ToolCallID != "" {
			toolCallIDs[tool.ToolCallID] = true
		}
	}
	if err := checkAggregates(summary); err != nil {
		return err
	}
	// Totals over records and aggregates must stay exact for a JavaScript reader.
	if _, err := InvocationFigures(summary); err != nil {
		return reject(RejectedMalformed, "", err.Error())
	}
	return nil
}

func checkAggregates(summary *TraceSummary) error {
	if summary.ToolAggregate != nil && len(summary.ToolAggregate) == 0 {
		return reject(RejectedMalformed, "/tool_aggregate", "a tool aggregate holds at least one count")
	}
	hasAggregate := summary.CallAggregate != nil || summary.ToolAggregate != nil
	if summary.Truncated != hasAggregate {
		return reject(RejectedMalformed, "/truncated", "truncated must be true exactly when an aggregate is present")
	}
	if aggregate := summary.CallAggregate; aggregate != nil {
		switch {
		case aggregate.Count < 1:
			return reject(RejectedMalformed, "/call_aggregate/count", "a call aggregate folds at least one call record")
		case len(aggregate.Models) == 0:
			return reject(RejectedMalformed, "/call_aggregate/models", "a call aggregate names its models")
		case aggregate.Retries != nil && *aggregate.Retries > aggregate.Count:
			return reject(RejectedMalformed, "/call_aggregate/retries", "more retries than folded call records")
		}
		models := map[string]bool{}
		for index, model := range aggregate.Models {
			if models[model] {
				return reject(RejectedMalformed, "/call_aggregate/models/"+strconv.Itoa(index), "model name repeats")
			}
			models[model] = true
		}
	}
	type toolKey struct {
		name    string
		outcome ToolOutcome
	}
	counted := map[toolKey]bool{}
	for index, count := range summary.ToolAggregate {
		path := "/tool_aggregate/" + strconv.Itoa(index)
		key := toolKey{count.Name, count.Outcome}
		switch {
		case !validOutcome(count.Outcome):
			return reject(RejectedMalformed, path+"/granja.tool.outcome", "expected success or error")
		case count.Count < 1:
			return reject(RejectedMalformed, path+"/count", "a tool count folds at least one tool record")
		case counted[key]:
			return reject(RejectedMalformed, path, "tool name and outcome repeat an earlier count")
		}
		counted[key] = true
	}
	return nil
}

// checkNames applies rule 5 to every name in records and aggregates.
func checkNames(summary *TraceSummary) error {
	type name struct{ path, value string }
	var names []name
	for index, call := range summary.Calls {
		path := "/calls/" + strconv.Itoa(index)
		names = append(names, name{path + "/gen_ai.request.model", call.Model})
		if call.Provider != "" {
			names = append(names, name{path + "/gen_ai.provider.name", call.Provider})
		}
		if call.ErrorType != "" {
			names = append(names, name{path + "/error.type", call.ErrorType})
		}
	}
	for index, tool := range summary.Tools {
		names = append(names, name{"/tools/" + strconv.Itoa(index) + "/gen_ai.tool.name", tool.Name})
	}
	if summary.CallAggregate != nil {
		for index, model := range summary.CallAggregate.Models {
			names = append(names, name{"/call_aggregate/models/" + strconv.Itoa(index), model})
		}
	}
	for index, count := range summary.ToolAggregate {
		names = append(names, name{"/tool_aggregate/" + strconv.Itoa(index) + "/gen_ai.tool.name", count.Name})
	}
	for _, name := range names {
		if !namePattern.MatchString(name.value) {
			return reject(RejectedFreeText, name.path, "name does not match "+namePattern.String())
		}
	}
	return nil
}

func validCostSource(source CostSource) bool {
	return source == CostSourceProvider || source == CostSourceCatalog || source == CostSourceUnknown
}

// validOutcome accepts an absent outcome, which reads "not recorded".
func validOutcome(outcome ToolOutcome) bool {
	return outcome == "" || outcome == ToolOutcomeSuccess || outcome == ToolOutcomeError
}
