package implementation

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"unicode/utf8"
)

// RequestDigest validates original request bytes and returns sha256:<lowercase hex>
// over RFC 8785 canonical JSON. It hashes caller content, not resolved defaults or
// a marshaled Request (which could discard explicitly present optional fields).
//
// This is not a general-purpose JCS encoder: v1 admits only safe integers, strings,
// arrays and objects with fixed ASCII property names. Changes to that domain must
// revisit canonicalization. Input size limits and durable idempotency are separate.
func RequestDigest(body []byte) (string, error) {
	if _, err := DecodeRequest(body); err != nil {
		return "", err
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return "", err
	}
	canonical, err := appendCanonicalRequest(nil, value)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("sha256:%x", sha256.Sum256(canonical)), nil
}

func appendCanonicalRequest(dst []byte, value any) ([]byte, error) {
	switch value := value.(type) {
	case map[string]any:
		keys := make([]string, 0, len(value))
		for key := range value {
			keys = append(keys, key)
		}
		// For the v1 schema's ASCII names, byte and UTF-16 ordering coincide.
		sort.Strings(keys)
		dst = append(dst, '{')
		for index, key := range keys {
			if index != 0 {
				dst = append(dst, ',')
			}
			dst = appendCanonicalString(dst, key)
			dst = append(dst, ':')
			var err error
			dst, err = appendCanonicalRequest(dst, value[key])
			if err != nil {
				return nil, err
			}
		}
		return append(dst, '}'), nil
	case []any:
		dst = append(dst, '[')
		for index, element := range value {
			if index != 0 {
				dst = append(dst, ',')
			}
			var err error
			dst, err = appendCanonicalRequest(dst, element)
			if err != nil {
				return nil, err
			}
		}
		return append(dst, ']'), nil
	case string:
		return appendCanonicalString(dst, value), nil
	case json.Number:
		// Validated integers are exact in IEEE 754 and below 1e21, so JCS uses
		// decimal notation. Parsing also normalizes the permitted integer -0.
		integer, err := strconv.ParseInt(string(value), 10, 64)
		if err != nil {
			return nil, err
		}
		return strconv.AppendInt(dst, integer, 10), nil
	default:
		return nil, fmt.Errorf("unsupported canonical request value %T", value)
	}
}

// JCS leaves HTML and U+2028/U+2029 unescaped. encoding/json's string
// serialization does not, even with HTML escaping disabled.
func appendCanonicalString(dst []byte, value string) []byte {
	const hex = "0123456789abcdef"
	dst = append(dst, '"')
	for _, r := range value {
		switch r {
		case '"', '\\':
			dst = append(dst, '\\', byte(r))
		case '\b':
			dst = append(dst, '\\', 'b')
		case '\t':
			dst = append(dst, '\\', 't')
		case '\n':
			dst = append(dst, '\\', 'n')
		case '\f':
			dst = append(dst, '\\', 'f')
		case '\r':
			dst = append(dst, '\\', 'r')
		default:
			if r < 0x20 {
				dst = append(dst, '\\', 'u', '0', '0', hex[r>>4], hex[r&15])
			} else {
				dst = utf8.AppendRune(dst, r)
			}
		}
	}
	return append(dst, '"')
}
