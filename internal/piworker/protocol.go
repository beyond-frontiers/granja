package piworker

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

// Schema v1 of the private channel between the supervisor and its worker
// (TASK-009 proposal §3): newline-delimited JSON on the worker's stdin
// (Go → worker) and stdout (worker → Go), UTF-8, one object per line carrying
// "v":1 and a "type", at most maxLineBytes per line. Every other line is a
// protocol violation. The message list is exactly proposal §3's; no message
// means done, succeeded or task complete. testdata/message-types.json is the
// same table for the worker's tests. A qualification supervisor alone also
// speaks q_arrival and q_gate (qualificationMessageTypes).
const (
	protocolVersion = 1
	maxLineBytes    = 1 << 20
)

// maxSafeInteger is the largest integer the worker's JSON numbers (IEEE
// doubles) hold exactly.
const maxSafeInteger int64 = 9007199254740991

type direction int

const (
	fromGo direction = iota + 1
	fromWorker
)

func (d direction) String() string {
	if d == fromGo {
		return "go"
	}
	return "worker"
}

// Go → worker bodies.
type startMessage struct {
	OperationID    string `json:"operation_id"`
	InvocationID   string `json:"invocation_id"`
	RunID          string `json:"run_id"`
	ManifestB64    string `json:"manifest_b64"`
	ManifestSHA256 string `json:"manifest_sha256"`
}

type grantMessage struct {
	Ref    int64  `json:"ref"`
	CallID string `json:"call_id"`
}

type denyMessage struct {
	Ref  int64    `json:"ref"`
	Code denyCode `json:"code"`
}

type abortMessage struct{}

type closeMessage struct{}

// Worker → Go bodies.
type readyMessage struct {
	Protocol        int64             `json:"protocol"`
	Node            string            `json:"node"`
	PackageVersions map[string]string `json:"package_versions"`
	EnvKeys         []string          `json:"env_keys"`
}

type attachedMessage struct {
	RootID           string `json:"root_id"`
	SubmissionID     string `json:"submission_id"`
	Created          bool   `json:"created"`
	SubmissionsTotal int64  `json:"submissions_total"`
}

type reserveMessage struct {
	Ref      int64  `json:"ref"`
	Provider string `json:"provider"`
	ModelID  string `json:"model_id"`
}

type settleMessage struct {
	Ref     int64         `json:"ref"`
	CallID  string        `json:"call_id"`
	Outcome settleOutcome `json:"outcome"`
	Usage   *usageReport  `json:"usage,omitempty"`
}

type usageReport struct {
	Input            int64  `json:"input"`
	Output           int64  `json:"output"`
	CacheRead        int64  `json:"cache_read"`
	CacheWrite       int64  `json:"cache_write"`
	CostUSDMicros    *int64 `json:"cost_usd_micros,omitempty"`
	CostFromProvider bool   `json:"cost_from_provider"`
}

type phaseMessage struct {
	State           phaseState `json:"state"`
	AfterRunPending int64      `json:"after_run_pending"`
	Reason          string     `json:"reason,omitempty"`
}

// agentMessage's payload is kept as the exact received bytes for the relay.
type agentMessage struct {
	EventID string          `json:"event_id"`
	Payload json.RawMessage `json:"payload"`
}

type abortedMessage struct{}

type fatalMessage struct {
	Code fatalCode `json:"code"`
}

// The qualification-only bodies (proposal §3). Only the test-only
// qualification worker sends q_arrival: its faux provider announces that the
// request of a granted call arrived and waits. Only a supervisor with
// Options.Qualification answers with q_gate, which releases that request.
type qArrivalMessage struct {
	CallID string `json:"call_id"`
}

type qGateMessage struct {
	Name string `json:"name"`
}

type (
	denyCode      string
	settleOutcome string
	phaseState    string
	fatalCode     string
)

// enumValues are the allowed values of each enumerated field type.
var enumValues = map[reflect.Type][]string{
	reflect.TypeFor[denyCode]():      {"budget", "unpriced_model", "stale_claim", "lease", "deadline", "terminal", "internal"},
	reflect.TypeFor[settleOutcome](): {"completed", "failed", "aborted"},
	reflect.TypeFor[phaseState]():    {"answered", "unanswered", "idle"},
	reflect.TypeFor[fatalCode]():     {"storage_open_failed", "manifest_mismatch", "version_mismatch", "internal"},
}

type messageSpec struct {
	from direction
	body reflect.Type
}

// messageTypes is the schema v1 table. Optional fields are the omitempty ones.
var messageTypes = map[string]messageSpec{
	"start":         {fromGo, reflect.TypeFor[startMessage]()},
	"grant":         {fromGo, reflect.TypeFor[grantMessage]()},
	"deny":          {fromGo, reflect.TypeFor[denyMessage]()},
	"abort":         {fromGo, reflect.TypeFor[abortMessage]()},
	"close":         {fromGo, reflect.TypeFor[closeMessage]()},
	"ready":         {fromWorker, reflect.TypeFor[readyMessage]()},
	"attached":      {fromWorker, reflect.TypeFor[attachedMessage]()},
	"reserve":       {fromWorker, reflect.TypeFor[reserveMessage]()},
	"settle":        {fromWorker, reflect.TypeFor[settleMessage]()},
	"phase":         {fromWorker, reflect.TypeFor[phaseMessage]()},
	"agent_message": {fromWorker, reflect.TypeFor[agentMessage]()},
	"aborted":       {fromWorker, reflect.TypeFor[abortedMessage]()},
	"fatal":         {fromWorker, reflect.TypeFor[fatalMessage]()},
}

// qualificationMessageTypes is the table a qualification supervisor decodes
// with: messageTypes plus q_arrival and q_gate. A production supervisor uses
// messageTypes, where they are unknown types.
var qualificationMessageTypes = func() map[string]messageSpec {
	table := maps.Clone(messageTypes)
	table["q_arrival"] = messageSpec{fromWorker, reflect.TypeFor[qArrivalMessage]()}
	table["q_gate"] = messageSpec{fromGo, reflect.TypeFor[qGateMessage]()}
	return table
}()

var messageTypeNames = func() map[reflect.Type]string {
	names := make(map[reflect.Type]string, len(qualificationMessageTypes))
	for name, spec := range qualificationMessageTypes {
		names[spec.body] = name
	}
	return names
}()

var rawMessageType = reflect.TypeFor[json.RawMessage]()

// ViolationKind names the rule a line broke.
type ViolationKind string

const (
	ViolationMalformed      ViolationKind = "malformed"          // not one JSON object in UTF-8, or no newline at the end
	ViolationOversize       ViolationKind = "oversize"           // longer than 1 MiB
	ViolationDuplicateKey   ViolationKind = "duplicate_key"      // a key repeated in any object, at any depth
	ViolationVersion        ViolationKind = "unknown_version"    // "v" absent or not the number 1
	ViolationUnknownType    ViolationKind = "unknown_type"       // "type" absent or not a schema v1 type
	ViolationWrongDirection ViolationKind = "wrong_direction"    // a type the other side sends
	ViolationUnknownField   ViolationKind = "unknown_field"      // a field the type does not define, at any depth
	ViolationBadField       ViolationKind = "bad_field"          // a field missing, null, of the wrong kind or out of range
	ViolationUnexpected     ViolationKind = "unexpected_message" // a valid message the supervisor does not accept now
)

// ProtocolViolation is a line the supervisor refused without interpreting it;
// the worker that sent it is terminated. Detail names schema fields and types
// only, never worker text.
type ProtocolViolation struct {
	Kind   ViolationKind
	Detail string
}

func (v *ProtocolViolation) Error() string {
	return fmt.Sprintf("piworker: protocol_violation %s: %s", v.Kind, v.Detail)
}

func violation(kind ViolationKind, detail string) *ProtocolViolation {
	return &ProtocolViolation{Kind: kind, Detail: detail}
}

// message is one decoded line: its type and a pointer to its body struct.
type message struct {
	Type string
	Body any
}

// decodeMessage accepts one schema v1 line (without its newline) sent by from,
// or returns a *ProtocolViolation.
func decodeMessage(line []byte, from direction) (message, error) {
	return decodeMessageIn(messageTypes, line, from)
}

// decodeMessageIn decodes a line against a message table. The rules are
// checked in this order: JSON object in UTF-8, unique keys, version, type,
// direction, fields.
func decodeMessageIn(table map[string]messageSpec, line []byte, from direction) (message, error) {
	if !utf8.Valid(line) || !json.Valid(line) {
		return message{}, violation(ViolationMalformed, "not one JSON value in UTF-8")
	}
	decoder := json.NewDecoder(bytes.NewReader(line))
	if token, _ := decoder.Token(); token != json.Delim('{') {
		return message{}, violation(ViolationMalformed, "not a JSON object")
	}
	if err := checkUniqueKeys(decoder); err != nil {
		return message{}, err
	}
	var envelope map[string]json.RawMessage
	if err := json.Unmarshal(line, &envelope); err != nil {
		return message{}, violation(ViolationMalformed, "not a JSON object")
	}
	if string(envelope["v"]) != strconv.Itoa(protocolVersion) {
		return message{}, violation(ViolationVersion, "v is not 1")
	}
	var name string
	if err := json.Unmarshal(envelope["type"], &name); err != nil {
		return message{}, violation(ViolationUnknownType, "type is absent or not a string")
	}
	spec, ok := table[name]
	if !ok {
		return message{}, violation(ViolationUnknownType, "type is not a schema v1 message type")
	}
	if spec.from != from {
		return message{}, violation(ViolationWrongDirection, name+" is sent by "+spec.from.String()+", not by "+from.String())
	}
	decoder = json.NewDecoder(bytes.NewReader(line))
	decoder.UseNumber()
	_, _ = decoder.Token()
	if err := checkObject(decoder, spec.body, name, true); err != nil {
		return message{}, err
	}
	body := reflect.New(spec.body)
	if err := json.Unmarshal(line, body.Interface()); err != nil {
		return message{}, violation(ViolationBadField, name+": the checked fields did not decode")
	}
	return message{Type: name, Body: body.Interface()}, nil
}

// encodeMessage writes body (a pointer to a message body struct of either
// table) as one line with its newline. It decodes its own output, so Go never
// sends a line its own decoder would refuse.
func encodeMessage(body any) ([]byte, error) {
	kind := reflect.TypeOf(body)
	if kind != nil && kind.Kind() == reflect.Pointer {
		kind = kind.Elem()
	}
	name, ok := messageTypeNames[kind]
	if !ok {
		return nil, fmt.Errorf("piworker: %T is not a schema v1 message body", body)
	}
	fields, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("piworker: encode %s: %w", name, err)
	}
	line := []byte(`{"v":` + strconv.Itoa(protocolVersion) + `,"type":"` + name + `"`)
	if len(fields) > 2 {
		line = append(append(line, ','), fields[1:]...)
	} else {
		line = append(line, '}')
	}
	if len(line) > maxLineBytes {
		return nil, violation(ViolationOversize, name+" exceeds 1048576 bytes")
	}
	if _, err := decodeMessageIn(qualificationMessageTypes, line, qualificationMessageTypes[name].from); err != nil {
		return nil, err
	}
	return append(line, '\n'), nil
}

// checkUniqueKeys walks the members of the object whose opening brace the
// decoder just read, and of every object nested in it (as
// internal/observation does for trace summaries). json.Valid already checked
// the syntax, so token errors cannot occur.
func checkUniqueKeys(decoder *json.Decoder) error {
	seen := map[string]bool{}
	for decoder.More() {
		key, _ := decoder.Token()
		name := key.(string)
		if seen[name] {
			return violation(ViolationDuplicateKey, "an object repeats a key")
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

// checkObject checks the members of the object whose opening brace the
// decoder just read against the fields of kind: no unknown field, every
// non-omitempty field present. The envelope's v and type are skipped at the
// top level (decodeMessage checked them). Keys are already unique.
func checkObject(decoder *json.Decoder, kind reflect.Type, path string, envelope bool) error {
	fields := make(map[string]reflect.StructField, kind.NumField())
	for index := range kind.NumField() {
		field := kind.Field(index)
		name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
		fields[name] = field
	}
	seen := make(map[string]bool, len(fields))
	for decoder.More() {
		key, _ := decoder.Token()
		name := key.(string)
		if envelope && (name == "v" || name == "type") {
			var skipped json.RawMessage
			_ = decoder.Decode(&skipped)
			continue
		}
		field, ok := fields[name]
		if !ok {
			return violation(ViolationUnknownField, path+" has a field schema v1 does not define")
		}
		seen[name] = true
		if err := checkValue(decoder, field.Type, path+"."+name); err != nil {
			return err
		}
	}
	_, _ = decoder.Token()
	for index := range kind.NumField() {
		name, option, _ := strings.Cut(kind.Field(index).Tag.Get("json"), ",")
		if option != "omitempty" && !seen[name] {
			return violation(ViolationBadField, path+"."+name+" is missing")
		}
	}
	return nil
}

// checkValue reads one value and checks it against kind: no null anywhere,
// nonempty strings inside their enumeration, integers from 0 to
// maxSafeInteger, a JSON object for a raw payload.
func checkValue(decoder *json.Decoder, kind reflect.Type, path string) error {
	if kind == rawMessageType {
		var payload json.RawMessage
		if err := decoder.Decode(&payload); err != nil || payload[0] != '{' {
			return violation(ViolationBadField, path+" is not a JSON object")
		}
		return nil
	}
	for kind.Kind() == reflect.Pointer {
		kind = kind.Elem()
	}
	token, _ := decoder.Token()
	if token == nil {
		return violation(ViolationBadField, path+" is null")
	}
	switch kind.Kind() {
	case reflect.Struct:
		if token != json.Delim('{') {
			return violation(ViolationBadField, path+" is not an object")
		}
		return checkObject(decoder, kind, path, false)
	case reflect.String:
		value, ok := token.(string)
		if !ok || value == "" {
			return violation(ViolationBadField, path+" is not a nonempty string")
		}
		if values, enumerated := enumValues[kind]; enumerated && !slices.Contains(values, value) {
			return violation(ViolationBadField, path+" is outside its enumeration")
		}
	case reflect.Int64:
		number, ok := token.(json.Number)
		if !ok {
			return violation(ViolationBadField, path+" is not an integer")
		}
		if value, err := strconv.ParseInt(string(number), 10, 64); err != nil || value < 0 || value > maxSafeInteger {
			return violation(ViolationBadField, path+" is not an integer from 0 to 9007199254740991")
		}
	case reflect.Bool:
		if _, ok := token.(bool); !ok {
			return violation(ViolationBadField, path+" is not a boolean")
		}
	case reflect.Slice:
		if token != json.Delim('[') {
			return violation(ViolationBadField, path+" is not a list")
		}
		for decoder.More() {
			if item, _ := decoder.Token(); !isNonemptyString(item) {
				return violation(ViolationBadField, path+" holds an item that is not a nonempty string")
			}
		}
		_, _ = decoder.Token()
	case reflect.Map:
		if token != json.Delim('{') {
			return violation(ViolationBadField, path+" is not an object")
		}
		for decoder.More() {
			key, _ := decoder.Token()
			if value, _ := decoder.Token(); !isNonemptyString(key) || !isNonemptyString(value) {
				return violation(ViolationBadField, path+" holds a member that is not a nonempty string")
			}
		}
		_, _ = decoder.Token()
	default:
		return violation(ViolationBadField, path+" has no schema kind")
	}
	return nil
}

func isNonemptyString(token json.Token) bool {
	value, ok := token.(string)
	return ok && value != ""
}

// lineReader reads the worker's stdout one line at a time and never holds more
// than maxLineBytes plus the newline.
type lineReader struct{ reader *bufio.Reader }

func newLineReader(r io.Reader) *lineReader {
	return &lineReader{reader: bufio.NewReaderSize(r, maxLineBytes+1)}
}

// next returns the next line without its newline, io.EOF after the last one,
// or a *ProtocolViolation for a line over the limit or a last line without
// its newline.
func (r *lineReader) next() ([]byte, error) {
	line, err := r.reader.ReadSlice('\n')
	switch {
	case err == nil:
		return bytes.Clone(line[:len(line)-1]), nil
	case errors.Is(err, bufio.ErrBufferFull):
		return nil, violation(ViolationOversize, "a line exceeds 1048576 bytes")
	case errors.Is(err, io.EOF) && len(line) == 0:
		return nil, io.EOF
	case errors.Is(err, io.EOF):
		return nil, violation(ViolationMalformed, "the last line has no newline")
	}
	return nil, err
}
