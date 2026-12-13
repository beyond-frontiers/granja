package observation

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// testdata/cases.json lists every shared fixture with its expected outcome, so
// the worker's TypeScript mirror can run the same table.
type fixtureCases struct {
	Accepted []struct {
		File    string          `json:"file"`
		Proves  string          `json:"proves"`
		Figures expectedFigures `json:"figures"`
	} `json:"accepted"`
	Rejected []struct {
		File   string          `json:"file"`
		Proves string          `json:"proves"`
		Reason RejectionReason `json:"reason"`
	} `json:"rejected"`
}

// expectedFigures is Figures as cases.json writes it; retries null reads
// "retries not recorded".
type expectedFigures struct {
	Models       []string                `json:"models"`
	Calls        int64                   `json:"calls"`
	InputTokens  int64                   `json:"input_tokens"`
	OutputTokens int64                   `json:"output_tokens"`
	Retries      *int64                  `json:"retries"`
	Tools        map[string]expectedTool `json:"tools"`
}

type expectedTool struct {
	Calls       int64                 `json:"calls"`
	ByOutcome   map[ToolOutcome]int64 `json:"by_outcome"`
	NotRecorded int64                 `json:"not_recorded"`
}

func loadCases(t *testing.T) fixtureCases {
	t.Helper()
	decoder := json.NewDecoder(bytes.NewReader(readFixture(t, "cases.json")))
	decoder.DisallowUnknownFields()
	var cases fixtureCases
	if err := decoder.Decode(&cases); err != nil {
		t.Fatalf("decode cases.json: %v", err)
	}
	return cases
}

func readFixture(t *testing.T, name string) []byte {
	t.Helper()
	payload, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

func decodeValid(t *testing.T, payload []byte) *TraceSummary {
	t.Helper()
	summary, err := DecodeTraceSummary(payload)
	if err != nil {
		t.Fatalf("valid summary rejected: %v", err)
	}
	return summary
}

func rejectionReason(t *testing.T, payload []byte) RejectionReason {
	t.Helper()
	summary, err := DecodeTraceSummary(payload)
	var rejection *RejectionError
	if !errors.As(err, &rejection) {
		t.Fatalf("want a *RejectionError, got summary %v and error %v", summary != nil, err)
	}
	if summary != nil {
		t.Fatalf("a rejected payload returned a summary")
	}
	return rejection.Reason
}

func requireRejected(t *testing.T, payload []byte, want RejectionReason) {
	t.Helper()
	if got := rejectionReason(t, payload); got != want {
		_, err := DecodeTraceSummary(payload)
		t.Fatalf("reason %q, want %q (%v)", got, want, err)
	}
}

func figuresAsExpected(figures Figures) expectedFigures {
	tools := make(map[string]expectedTool, len(figures.Tools))
	for name, tool := range figures.Tools {
		tools[name] = expectedTool(tool)
	}
	return expectedFigures{Models: figures.Models, Calls: figures.Calls, InputTokens: figures.InputTokens,
		OutputTokens: figures.OutputTokens, Retries: figures.Retries, Tools: tools}
}

func describeFigures(figures expectedFigures) string {
	retries := "not recorded"
	if figures.Retries != nil {
		retries = strconv.FormatInt(*figures.Retries, 10)
	}
	return fmt.Sprintf("models %v, calls %d, tokens %d/%d, retries %s, tools %v",
		figures.Models, figures.Calls, figures.InputTokens, figures.OutputTokens, retries, figures.Tools)
}

func TestTraceSummaryFigures(t *testing.T) {
	cases := loadCases(t)
	if len(cases.Accepted) == 0 {
		t.Fatal("cases.json lists no accepted fixture")
	}
	for _, fixture := range cases.Accepted {
		t.Run(fixture.File, func(t *testing.T) {
			summary := decodeValid(t, readFixture(t, fixture.File))
			figures, err := InvocationFigures(summary)
			if err != nil {
				t.Fatalf("figures: %v", err)
			}
			got := figuresAsExpected(figures)
			if !reflect.DeepEqual(got, fixture.Figures) {
				t.Fatalf("%s\n got: %s\nwant: %s", fixture.Proves, describeFigures(got), describeFigures(fixture.Figures))
			}
		})
	}
}

func TestTraceSummaryRejections(t *testing.T) {
	cases := loadCases(t)
	if len(cases.Rejected) == 0 {
		t.Fatal("cases.json lists no rejected fixture")
	}
	for _, fixture := range cases.Rejected {
		t.Run(fixture.File, func(t *testing.T) {
			payload := readFixture(t, fixture.File)
			if got := rejectionReason(t, payload); got != fixture.Reason {
				_, err := DecodeTraceSummary(payload)
				t.Fatalf("%s: reason %q, want %q (%v)", fixture.Proves, got, fixture.Reason, err)
			}
		})
	}
}

// Every file in testdata is listed in cases.json exactly once.
func TestTraceSummaryFixtureManifest(t *testing.T) {
	cases := loadCases(t)
	listed := map[string]int{}
	for _, fixture := range cases.Accepted {
		listed[fixture.File]++
	}
	for _, fixture := range cases.Rejected {
		listed[fixture.File]++
	}
	entries, err := os.ReadDir("testdata")
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.Name() == "cases.json" {
			continue
		}
		if listed[entry.Name()] != 1 {
			t.Errorf("%s is listed %d times in cases.json", entry.Name(), listed[entry.Name()])
		}
		delete(listed, entry.Name())
	}
	for name := range listed {
		t.Errorf("cases.json lists %s, which is not in testdata", name)
	}
}

// document is a decoded fixture that tests edit by JSON pointer-like paths.
type document = map[string]any

func decodeDocument(t *testing.T, payload []byte) document {
	t.Helper()
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.UseNumber()
	var doc document
	if err := decoder.Decode(&doc); err != nil {
		t.Fatal(err)
	}
	return doc
}

// edit sets (or, with remove, deletes) the value at path in a fresh copy of
// payload and returns the re-encoded bytes. The parent of path must exist.
func edit(t *testing.T, payload []byte, path string, value any, remove bool) []byte {
	t.Helper()
	doc := decodeDocument(t, payload)
	steps := pathSteps(path)
	last := steps[len(steps)-1]
	switch node := nodeAt(doc, steps[:len(steps)-1]).(type) {
	case map[string]any:
		if _, ok := node[last]; !ok && remove {
			t.Fatalf("no field at %s", path)
		}
		if remove {
			delete(node, last)
		} else {
			node[last] = value
		}
	case []any:
		index, _ := strconv.Atoi(last)
		node[index] = value
	default:
		t.Fatalf("no object or array holds %s", path)
	}
	out, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// leaves lists the paths of every string, number and boolean in a document.
func leaves(node any, path string, into *[]string) {
	switch value := node.(type) {
	case map[string]any:
		for key, child := range value {
			leaves(child, path+"/"+key, into)
		}
	case []any:
		for index, child := range value {
			leaves(child, path+"/"+strconv.Itoa(index), into)
		}
	default:
		*into = append(*into, path)
	}
}

func pathSteps(path string) []string {
	return strings.Split(strings.TrimPrefix(path, "/"), "/")
}

// nodeAt follows object keys and array indexes from node.
func nodeAt(node any, steps []string) any {
	for _, step := range steps {
		switch value := node.(type) {
		case map[string]any:
			node = value[step]
		case []any:
			index, _ := strconv.Atoi(step)
			node = value[index]
		}
	}
	return node
}

// A wrong type or null anywhere is malformed, except in granja.trace.schema,
// whose rule comes first and reads unknown_schema.
func TestTraceSummaryWrongTypes(t *testing.T) {
	for _, file := range []string{"valid-two-models.json", "truncated-m-a-m-b.json"} {
		payload := readFixture(t, file)
		doc := decodeDocument(t, payload)
		var paths []string
		leaves(doc, "", &paths)
		sort.Strings(paths)
		for _, path := range paths {
			var wrong any
			switch value := nodeAt(doc, pathSteps(path)).(type) {
			case string:
				wrong = json.Number("7")
			case json.Number:
				wrong = string(value)
			case bool:
				wrong = strconv.FormatBool(value)
			}
			want := RejectedMalformed
			if path == "/granja.trace.schema" {
				want = RejectedUnknownSchema
			}
			t.Run(file+path+"/wrong-type", func(t *testing.T) {
				requireRejected(t, edit(t, payload, path, wrong, false), want)
			})
			t.Run(file+path+"/null", func(t *testing.T) {
				requireRejected(t, edit(t, payload, path, nil, false), want)
			})
		}
	}
}

// Required fields are malformed when absent; optional ones may be left out.
func TestTraceSummaryRequiredFields(t *testing.T) {
	required := map[string][]string{
		"valid-two-models.json": {"/command", "/granja.trace.semconv", "/truncated", "/root", "/calls", "/tools",
			"/root/gen_ai.operation.name", "/calls/0/gen_ai.operation.name", "/calls/0/granja.call_id",
			"/calls/0/gen_ai.request.model", "/calls/0/gen_ai.usage.input_tokens", "/calls/0/gen_ai.usage.output_tokens",
			"/calls/0/granja.cost.source", "/tools/0/gen_ai.operation.name", "/tools/0/gen_ai.tool.name"},
		"truncated-m-a-m-b.json": {"/call_aggregate/count", "/call_aggregate/models", "/call_aggregate/gen_ai.usage.input_tokens",
			"/call_aggregate/gen_ai.usage.output_tokens", "/tool_aggregate/0/gen_ai.tool.name", "/tool_aggregate/0/count"},
	}
	optional := map[string][]string{
		"valid-two-models.json": {"/root/granja.duration_ms", "/calls/0/gen_ai.provider.name", "/calls/0/granja.duration_ms",
			"/calls/1/error.type", "/calls/3/granja.cost.usd", "/calls/0/granja.retry", "/tools/0/gen_ai.tool.call.id",
			"/tools/0/granja.tool.outcome", "/tools/0/granja.duration_ms"},
		"truncated-m-a-m-b.json": {"/call_aggregate/retries", "/tool_aggregate/0/granja.tool.outcome", "/call_aggregate", "/tool_aggregate"},
	}
	for file, paths := range required {
		for _, path := range paths {
			t.Run("required"+path, func(t *testing.T) {
				requireRejected(t, edit(t, readFixture(t, file), path, nil, true), RejectedMalformed)
			})
		}
	}
	for file, paths := range optional {
		for _, path := range paths {
			t.Run("optional"+path, func(t *testing.T) {
				decodeValid(t, edit(t, readFixture(t, file), path, nil, true))
			})
		}
	}
}

// Every identity field is malformed in every object of a summary.
func TestTraceSummaryIdentityFields(t *testing.T) {
	payload := readFixture(t, "truncated-m-a-m-b.json")
	objects := []string{"", "/root", "/calls/0", "/tools/0", "/call_aggregate", "/tool_aggregate/1"}
	for field := range identityFields {
		for _, object := range objects {
			t.Run(object+"/"+field, func(t *testing.T) {
				forged := edit(t, payload, object+"/"+field, "id-1", false)
				requireRejected(t, forged, RejectedMalformed)
				_, err := DecodeTraceSummary(forged)
				if rejection := err.(*RejectionError); rejection.Path != object+"/"+field {
					t.Fatalf("rejected by another rule: %v", err)
				}
			})
		}
	}
	if len(identityFields) != 8 {
		t.Fatalf("identity fields %d, want the 8 Go adds", len(identityFields))
	}
}

func TestTraceSummaryEdges(t *testing.T) {
	valid := readFixture(t, "valid-two-models.json")
	padded := func(size int) []byte {
		return append(bytes.Clone(valid), bytes.Repeat([]byte(" "), size-len(valid))...)
	}
	twoHuge := edit(t, edit(t, valid, "/calls/0/gen_ai.usage.input_tokens", json.Number("9007199254740991"), false),
		"/calls/1/gen_ai.usage.input_tokens", json.Number("1"), false)

	t.Run("exactly 262144 bytes is accepted", func(t *testing.T) {
		payload := padded(MaxTraceSummaryBytes)
		if len(payload) != 262144 {
			t.Fatalf("payload %d bytes", len(payload))
		}
		decodeValid(t, payload)
	})
	rejections := []struct {
		name    string
		payload []byte
		want    RejectionReason
	}{
		{"262145 bytes is oversized", padded(MaxTraceSummaryBytes + 1), RejectedOversized},
		{"oversized is decided before malformed", bytes.Repeat([]byte("x"), MaxTraceSummaryBytes+1), RejectedOversized},
		{"empty payload", []byte(""), RejectedMalformed},
		{"empty object has no schema", []byte("{}"), RejectedUnknownSchema},
		{"two objects", append(bytes.Clone(valid), []byte("{}")...), RejectedMalformed},
		{"invalid UTF-8", bytes.Replace(valid, []byte("gpt-5-mini"), []byte("gpt-5-mini\xff"), 1), RejectedMalformed},
		{"string schema version with another value", edit(t, valid, "/granja.trace.schema", "1.0", false), RejectedUnknownSchema},
		{"unknown semconv", edit(t, valid, "/granja.trace.semconv", "semantic-conventions-genai@v0.2.0", false), RejectedMalformed},
		{"root operation", edit(t, valid, "/root/gen_ai.operation.name", "chat", false), RejectedMalformed},
		{"call operation", edit(t, valid, "/calls/0/gen_ai.operation.name", "execute_tool", false), RejectedMalformed},
		{"tool operation", edit(t, valid, "/tools/0/gen_ai.operation.name", "chat", false), RejectedMalformed},
		{"cost source outside the enumeration", edit(t, valid, "/calls/0/granja.cost.source", "estimate", false), RejectedMalformed},
		{"negative cost", edit(t, valid, "/calls/0/granja.cost.usd", json.Number("-0.5"), false), RejectedMalformed},
		{"negative tokens", edit(t, valid, "/calls/0/gen_ai.usage.input_tokens", json.Number("-1"), false), RejectedMalformed},
		{"fractional tokens", edit(t, valid, "/calls/0/gen_ai.usage.input_tokens", json.Number("1.5"), false), RejectedMalformed},
		{"tokens above the safe integer range", edit(t, valid, "/calls/0/gen_ai.usage.input_tokens", json.Number("9007199254740992"), false), RejectedMalformed},
		{"token total above the safe integer range", twoHuge, RejectedMalformed},
		{"blank optional string", edit(t, valid, "/calls/0/gen_ai.provider.name", "", false), RejectedMalformed},
		{"tool call ID failing the pattern", edit(t, valid, "/tools/0/gen_ai.tool.call.id", "tool call 1", false), RejectedMalformed},
		{"repeated tool call ID", edit(t, valid, "/tools/1/gen_ai.tool.call.id", "toolu-1", false), RejectedMalformed},
		{"name longer than 128 characters", edit(t, valid, "/calls/0/gen_ai.request.model", strings.Repeat("m", 129), false), RejectedFreeText},
		{"free-text provider name", edit(t, valid, "/calls/0/gen_ai.provider.name", "our provider", false), RejectedFreeText},
		{"free-text tool name in a record", edit(t, valid, "/tools/0/gen_ai.tool.name", "read the file", false), RejectedFreeText},
	}
	truncated := readFixture(t, "truncated-m-a-m-b.json")
	rejections = append(rejections, []struct {
		name    string
		payload []byte
		want    RejectionReason
	}{
		{"empty tool aggregate", edit(t, truncated, "/tool_aggregate", []any{}, false), RejectedMalformed},
		{"aggregate outcome outside the enumeration", edit(t, truncated, "/tool_aggregate/0/granja.tool.outcome", "ok", false), RejectedMalformed},
		{"zero tool count", edit(t, truncated, "/tool_aggregate/1/count", json.Number("0"), false), RejectedMalformed},
		{"repeated tool name and outcome", edit(t, truncated, "/tool_aggregate/1", map[string]any{"gen_ai.tool.name": "read", "granja.tool.outcome": "success", "count": json.Number("1")}, false), RejectedMalformed},
		{"no aggregate models", edit(t, truncated, "/call_aggregate/models", []any{}, false), RejectedMalformed},
		{"repeated aggregate model", edit(t, truncated, "/call_aggregate/models", []any{"m-a", "m-a"}, false), RejectedMalformed},
	}...)
	for _, test := range rejections {
		t.Run(test.name, func(t *testing.T) { requireRejected(t, test.payload, test.want) })
	}
	t.Run("name of exactly 128 characters is accepted", func(t *testing.T) {
		decodeValid(t, edit(t, valid, "/calls/0/gen_ai.request.model", strings.Repeat("m", 128), false))
	})
	t.Run("ID of exactly 128 characters is accepted", func(t *testing.T) {
		decodeValid(t, edit(t, valid, "/calls/0/granja.call_id", strings.Repeat("c", 128), false))
	})
	t.Run("retry count equal to the aggregate count is accepted", func(t *testing.T) {
		decodeValid(t, edit(t, truncated, "/call_aggregate/retries", json.Number("3"), false))
	})
	t.Run("a summary without calls or tools has zero figures and zero retries", func(t *testing.T) {
		empty := edit(t, edit(t, valid, "/calls", []any{}, false), "/tools", []any{}, false)
		figures, err := InvocationFigures(decodeValid(t, empty))
		if err != nil || figures.Calls != 0 || len(figures.Models) != 0 || len(figures.Tools) != 0 || figures.Retries == nil || *figures.Retries != 0 {
			t.Fatalf("figures %+v, error %v", figures, err)
		}
	})
}

// A rejection is stored and logged, so its text never repeats worker text.
func TestTraceSummaryRejectionRepeatsNoWorkerText(t *testing.T) {
	valid := readFixture(t, "valid-two-models.json")
	payloads := map[string][]byte{
		"unknown field": edit(t, valid, "/calls/0/sk-secret-1", "sk-secret-1", false),
		"repeated key under an unknown field": bytes.Replace(valid, []byte(`"truncated": false,`),
			[]byte(`"truncated": false, "sk-secret-2": {"sk-secret-2": 1, "sk-secret-2": 2},`), 1),
		"free-text name": edit(t, valid, "/calls/1/error.type", "sk-secret-3 leaked", false),
	}
	for name, payload := range payloads {
		t.Run(name, func(t *testing.T) {
			_, err := DecodeTraceSummary(payload)
			if err == nil || strings.Contains(err.Error(), "sk-secret") {
				t.Fatalf("rejection %v", err)
			}
		})
	}
}
