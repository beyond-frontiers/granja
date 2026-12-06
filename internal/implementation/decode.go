package implementation

import (
	"bytes"
	"encoding/json"
	"reflect"
	"strconv"
	"strings"
	"unicode/utf8"
)

// DecodeRequest validates the v1 wire shape and static references without executing
// commands or resolving projects, permissions, profiles, files or document meaning.
// The caller must bound input size and retain the original bytes for provenance and
// canonical hashing; marshaling these types is not a substitute for that input.
func DecodeRequest(body []byte) (*Request, error) {
	if !utf8.Valid(body) || !json.Valid(body) || !validUnicodeEscapes(body) {
		return nil, invalid("invalid_json", "", "expected one valid JSON value")
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	if err := readValue(decoder, reflect.TypeFor[Request](), ""); err != nil {
		return nil, err
	}
	var request Request
	if err := json.Unmarshal(body, &request); err != nil {
		return nil, invalid("invalid_json", "", "could not decode request")
	}
	if err := validateRequest(&request); err != nil {
		return nil, err
	}
	return &request, nil
}

// encoding/json replaces unpaired surrogates with U+FFFD. Reject them instead
// of changing binding text or accepting input that RFC 8785 cannot canonicalize.
// Called only after json.Valid, so every encountered escape has complete digits.
func validUnicodeEscapes(body []byte) bool {
	for index := 0; index < len(body); index++ {
		if body[index] != '\\' {
			continue
		}
		index++
		if body[index] != 'u' {
			continue
		}
		value, _ := strconv.ParseUint(string(body[index+1:index+5]), 16, 16)
		index += 4
		if value >= 0xdc00 && value <= 0xdfff {
			return false
		}
		if value >= 0xd800 && value <= 0xdbff {
			if index+6 >= len(body) || string(body[index+1:index+3]) != `\u` {
				return false
			}
			low, _ := strconv.ParseUint(string(body[index+3:index+7]), 16, 16)
			if low < 0xdc00 || low > 0xdfff {
				return false
			}
			index += 6
		}
	}
	return true
}

func pointerPath(parent, key string) string {
	return parent + "/" + strings.NewReplacer("~", "~0", "/", "~1").Replace(key)
}

// The wire fields are defined once, by the request types' JSON tags. Unlike the
// standard decoder this enforces exact case, required fields and no nulls, and
// detects duplicate keys before decoding would discard them. omitempty marks
// optional input fields; it does not permit explicit null or blank strings.
func readValue(decoder *json.Decoder, kind reflect.Type, path string) error {
	for kind.Kind() == reflect.Pointer {
		kind = kind.Elem()
	}
	token, err := decoder.Token()
	if err != nil {
		return invalid("invalid_json", path, "invalid JSON value")
	}
	switch kind.Kind() {
	case reflect.Struct:
		if token != json.Delim('{') {
			return invalid("invalid_request", path, "expected an object")
		}
		fields := make(map[string]reflect.StructField, kind.NumField())
		for index := 0; index < kind.NumField(); index++ {
			field := kind.Field(index)
			name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
			fields[name] = field
		}
		seen := make(map[string]bool, len(fields))
		for decoder.More() {
			key, err := decoder.Token()
			if err != nil {
				return invalid("invalid_json", path, "invalid object key")
			}
			name := key.(string)
			child := pointerPath(path, name)
			if seen[name] {
				return invalid("invalid_json", child, "duplicate object key")
			}
			seen[name] = true
			field, ok := fields[name]
			if !ok {
				return invalid("invalid_request", child, "unknown field")
			}
			if err := readValue(decoder, field.Type, child); err != nil {
				return err
			}
		}
		_, _ = decoder.Token() // json.Valid already checked closing delimiters.
		for index := 0; index < kind.NumField(); index++ {
			field := kind.Field(index)
			name, option, _ := strings.Cut(field.Tag.Get("json"), ",")
			if option != "omitempty" && !seen[name] {
				return invalid("invalid_request", pointerPath(path, name), "required field is missing")
			}
		}
	case reflect.Slice:
		if token != json.Delim('[') {
			return invalid("invalid_request", path, "expected an array")
		}
		for index := 0; decoder.More(); index++ {
			if err := readValue(decoder, kind.Elem(), pointerPath(path, strconv.Itoa(index))); err != nil {
				return err
			}
		}
		_, _ = decoder.Token()
	case reflect.String:
		value, ok := token.(string)
		if !ok || strings.TrimSpace(value) == "" {
			return invalid("invalid_request", path, "expected a nonblank string")
		}
	case reflect.Int64:
		number, ok := token.(json.Number)
		if !ok {
			return invalid("invalid_request", path, "expected an integer")
		}
		value, err := strconv.ParseInt(string(number), 10, 64)
		if err != nil || value < -9007199254740991 || value > 9007199254740991 {
			return invalid("invalid_request", path, "expected an interoperable JSON integer")
		}
	}
	return nil
}
