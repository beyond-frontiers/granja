package piworker

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// messageTypeFixture is testdata/message-types.json, which the worker's tests
// read too, so the Go and TypeScript message tables cannot drift apart.
type messageTypeFixture struct {
	Protocol     int      `json:"protocol"`
	MaxLineBytes int      `json:"max_line_bytes"`
	Envelope     []string `json:"envelope"`
	Messages     map[string]struct {
		From   string         `json:"from"`
		Fields map[string]any `json:"fields"`
	} `json:"messages"`
}

func readMessageTypeFixture(t *testing.T) messageTypeFixture {
	t.Helper()
	content, err := os.ReadFile(filepath.Join("testdata", "message-types.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture messageTypeFixture
	if err := json.Unmarshal(content, &fixture); err != nil {
		t.Fatalf("decode testdata/message-types.json: %v", err)
	}
	return fixture
}

// fieldNotation writes a message body type in the fixture's notation.
func fieldNotation(t *testing.T, body reflect.Type) map[string]any {
	t.Helper()
	fields := map[string]any{}
	for index := range body.NumField() {
		field := body.Field(index)
		name, option, _ := strings.Cut(field.Tag.Get("json"), ",")
		if option == "omitempty" {
			name += "?"
		}
		fields[name] = kindNotation(t, field.Type)
	}
	return fields
}

func kindNotation(t *testing.T, kind reflect.Type) any {
	t.Helper()
	if values, ok := enumValues[kind]; ok {
		list := make([]any, len(values))
		for index, value := range values {
			list[index] = value
		}
		return list
	}
	if kind == reflect.TypeFor[json.RawMessage]() {
		return "json_object"
	}
	for kind.Kind() == reflect.Pointer {
		kind = kind.Elem()
	}
	switch kind.Kind() {
	case reflect.String:
		return "string"
	case reflect.Int64:
		return "integer"
	case reflect.Bool:
		return "boolean"
	case reflect.Slice:
		return "string_list"
	case reflect.Map:
		return "string_map"
	case reflect.Struct:
		return fieldNotation(t, kind)
	}
	t.Fatalf("no notation for %v", kind)
	return nil
}

// The schema v1 message list of proposal §3, which has no message meaning
// done, succeeded or task complete.
var proposalMessageTypes = map[string][]string{
	"go":     {"abort", "close", "deny", "grant", "start"},
	"worker": {"aborted", "agent_message", "attached", "fatal", "phase", "ready", "reserve", "settle"},
}

func TestPiDurableMessageTypes(t *testing.T) {
	fixture := readMessageTypeFixture(t)

	t.Run("go table equals the shared fixture", func(t *testing.T) {
		if fixture.Protocol != protocolVersion || fixture.MaxLineBytes != maxLineBytes {
			t.Errorf("fixture protocol %d, line limit %d; Go has %d, %d", fixture.Protocol, fixture.MaxLineBytes, protocolVersion, maxLineBytes)
		}
		if !slices.Equal(fixture.Envelope, []string{"v", "type"}) {
			t.Errorf("fixture envelope = %v", fixture.Envelope)
		}
		if len(messageTypes) != len(fixture.Messages) {
			t.Errorf("Go has %d message types, the fixture %d", len(messageTypes), len(fixture.Messages))
		}
		for name, spec := range messageTypes {
			want, ok := fixture.Messages[name]
			if !ok {
				t.Errorf("Go message type %q is not in the fixture", name)
				continue
			}
			if got := spec.from.String(); got != want.From {
				t.Errorf("%s: from %q, fixture %q", name, got, want.From)
			}
			if got := fieldNotation(t, spec.body); !reflect.DeepEqual(normalize(t, got), normalize(t, want.Fields)) {
				t.Errorf("%s fields:\n Go      %v\n fixture %v", name, got, want.Fields)
			}
		}
	})

	t.Run("exactly the proposal's types and no acceptance authority", func(t *testing.T) {
		byDirection := map[string][]string{}
		for name, spec := range messageTypes {
			byDirection[spec.from.String()] = append(byDirection[spec.from.String()], name)
		}
		for direction, names := range byDirection {
			slices.Sort(names)
			if !slices.Equal(names, proposalMessageTypes[direction]) {
				t.Errorf("%s -> types %v, want exactly %v", direction, names, proposalMessageTypes[direction])
			}
		}
		acceptance := regexp.MustCompile(`(?i)done|succe|complet|accept|pass|finish|approv|merge|verdict|evidence`)
		for name := range messageTypes {
			if acceptance.MatchString(name) {
				t.Errorf("message type %q reads as an acceptance or completion claim", name)
			}
		}
		if _, err := decodeMessage([]byte(`{"v":1,"type":"run_succeeded"}`), fromWorker); violationKind(err) != ViolationUnknownType {
			t.Errorf("forged run_succeeded: %v, want %s", err, ViolationUnknownType)
		}
	})
}

// normalize round-trips a notation through JSON so Go-built and decoded
// values compare by content.
func normalize(t *testing.T, value any) any {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	var decoded any
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	return decoded
}

func violationKind(err error) ViolationKind {
	var violation *ProtocolViolation
	if errors.As(err, &violation) {
		return violation.Kind
	}
	return ""
}

func costMicros(value int64) *int64 { return &value }

// exampleBodies holds one valid body per message type.
var exampleBodies = map[string]any{
	"start": &startMessage{OperationID: testOperationID, InvocationID: testInvocationID, RunID: testRunID,
		ManifestB64: "e30=", ManifestSHA256: "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a"},
	"grant": &grantMessage{Ref: 1, CallID: "c0ffee00-0000-4000-8000-000000000001"},
	"deny":  &denyMessage{Ref: 2, Code: "budget"},
	"abort": &abortMessage{},
	"close": &closeMessage{},
	"ready": &readyMessage{Protocol: 1, Node: "v22.24.0", PackageVersions: map[string]string{"@earendil-works/pi-durable": "1.10.0"},
		EnvKeys: []string{"HOME", "LANG", "PATH", "TMPDIR"}},
	"attached": &attachedMessage{RootID: "root-1", SubmissionID: "submission-1", Created: true, SubmissionsTotal: 1},
	"reserve":  &reserveMessage{Ref: 3, Provider: "faux", ModelID: "faux-1"},
	"settle": &settleMessage{Ref: 3, CallID: "c0ffee00-0000-4000-8000-000000000001", Outcome: "completed",
		Usage: &usageReport{Input: 10, Output: 5, CacheRead: 0, CacheWrite: 0, CostUSDMicros: costMicros(1234), CostFromProvider: true}},
	"phase":         &phaseMessage{State: "answered", AfterRunPending: 1, Reason: "stop"},
	"agent_message": &agentMessage{EventID: "report_attempt:1", Payload: json.RawMessage(`{"command":"report_attempt","report":{"attempt_id":"a"}}`)},
	"aborted":       &abortedMessage{},
	"fatal":         &fatalMessage{Code: "manifest_mismatch"},
}

func TestPiDurableCodecRoundTrip(t *testing.T) {
	for name, spec := range messageTypes {
		t.Run(name, func(t *testing.T) {
			body, ok := exampleBodies[name]
			if !ok {
				t.Fatalf("no example body for %s", name)
			}
			line, err := encodeMessage(body)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.HasSuffix(line, []byte("\n")) || bytes.Count(line, []byte("\n")) != 1 {
				t.Fatalf("encoded %q is not one line", line)
			}
			prefix := `{"v":1,"type":"` + name + `"`
			if !bytes.HasPrefix(line, []byte(prefix)) {
				t.Errorf("encoded %q does not start with %s", line, prefix)
			}
			decoded, err := decodeMessage(bytes.TrimSuffix(line, []byte("\n")), spec.from)
			if err != nil {
				t.Fatalf("decode %s: %v", line, err)
			}
			if decoded.Type != name || !reflect.DeepEqual(decoded.Body, body) {
				t.Errorf("round trip of %s = %s %#v", line, decoded.Type, decoded.Body)
			}
			other := fromGo
			if spec.from == fromGo {
				other = fromWorker
			}
			if _, err := decodeMessage(bytes.TrimSuffix(line, []byte("\n")), other); violationKind(err) != ViolationWrongDirection {
				t.Errorf("%s from the other side: %v, want %s", name, err, ViolationWrongDirection)
			}
		})
	}
	if _, err := encodeMessage(&denyMessage{Ref: 1, Code: "done"}); violationKind(err) != ViolationBadField {
		t.Errorf("encoding a deny code outside the enumeration: %v, want %s", err, ViolationBadField)
	}
	if _, err := encodeMessage(struct{}{}); err == nil {
		t.Error("encoding a body that is no message type succeeded")
	}
}

type strictnessCase struct {
	Name string        `json:"name"`
	Line string        `json:"line"`
	Kind ViolationKind `json:"kind"`
}

// strictnessCases are worker lines that break schema v1, with the violation
// each must produce: testdata/protocol-violations.json (which the worker's
// decoder tests read too) plus two lines JSON cannot carry or the worker's
// JSON.parse cannot tell apart. The supervisor test sends them from a live
// worker process.
func strictnessCases(t *testing.T) []strictnessCase {
	t.Helper()
	content, err := os.ReadFile(filepath.Join("testdata", "protocol-violations.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		From  string           `json:"from"`
		Cases []strictnessCase `json:"cases"`
	}
	if err := json.Unmarshal(content, &fixture); err != nil || fixture.From != "worker" || len(fixture.Cases) == 0 {
		t.Fatalf("decode testdata/protocol-violations.json: %v", err)
	}
	return append(fixture.Cases,
		strictnessCase{"invalid UTF-8", "{\"v\":1,\"type\":\"agent_message\",\"event_id\":\"e\xff\",\"payload\":{}}", ViolationMalformed},
		strictnessCase{"version written 1.0", `{"v":1.0,"type":"aborted"}`, ViolationVersion},
	)
}

func TestPiDurableCodecStrictness(t *testing.T) {
	for _, tc := range strictnessCases(t) {
		t.Run(tc.Name, func(t *testing.T) {
			decoded, err := decodeMessage([]byte(tc.Line), fromWorker)
			if got := violationKind(err); got != tc.Kind {
				t.Fatalf("decode %q = %#v, %v; want %s", tc.Line, decoded, err, tc.Kind)
			}
			if strings.Contains(err.Error(), "succeeded") || strings.Contains(err.Error(), "billed") {
				t.Errorf("violation %q echoes worker text", err)
			}
		})
	}
}

func TestPiDurableLineLimit(t *testing.T) {
	padded := func(size int) string {
		line := `{"v":1,"type":"fatal","code":"internal"}`
		return line + strings.Repeat(" ", size-len(line))
	}
	t.Run("a line of exactly the limit is read", func(t *testing.T) {
		reader := newLineReader(strings.NewReader(padded(maxLineBytes) + "\n" + `{"v":1,"type":"aborted"}` + "\n"))
		line, err := reader.next()
		if err != nil || len(line) != maxLineBytes {
			t.Fatalf("next = %d bytes, %v; want %d bytes", len(line), err, maxLineBytes)
		}
		if _, err := decodeMessage(line, fromWorker); err != nil {
			t.Fatalf("decode the padded line: %v", err)
		}
		if line, err := reader.next(); err != nil || string(line) != `{"v":1,"type":"aborted"}` {
			t.Fatalf("second line = %q, %v", line, err)
		}
		if _, err := reader.next(); err != io.EOF {
			t.Fatalf("after the last line: %v, want io.EOF", err)
		}
	})
	t.Run("a line one byte over the limit is a violation", func(t *testing.T) {
		for _, input := range []string{padded(maxLineBytes+1) + "\n", padded(maxLineBytes + 1), padded(4 * maxLineBytes)} {
			reader := newLineReader(strings.NewReader(input))
			if line, err := reader.next(); violationKind(err) != ViolationOversize {
				t.Errorf("next over a %d-byte input = %d bytes, %v; want %s", len(input), len(line), err, ViolationOversize)
			}
		}
	})
	t.Run("a last line without its newline is a violation", func(t *testing.T) {
		reader := newLineReader(strings.NewReader(`{"v":1,"type":"aborted"}`))
		if _, err := reader.next(); violationKind(err) != ViolationMalformed {
			t.Fatalf("unterminated line: %v, want %s", err, ViolationMalformed)
		}
	})
}
