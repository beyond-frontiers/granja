package implementation_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"testing"
	"time"

	"granja/internal/implementation"
)

func TestRequestDigestCanonicalVectors(t *testing.T) {
	const prefix = `{"api_version":"granja/v1","input":{"content":`
	const suffix = `,"format":"text","kind":"document"},"target":{"project_id":"project"}}`
	controls := "X"
	for r := rune(0); r < 32; r++ {
		controls += string(r)
	}
	tests := []struct{ name, content, canonicalString string }{
		{"ordinary", "Hello", `"Hello"`},
		{"Unicode without normalization or HTML escaping", "é e\u0301 😀 <>&/\u2028\u2029", `"é é 😀 <>&/` + "\u2028\u2029" + `"`},
		{"literal escape is not a separator", `\u2028`, `"\\u2028"`},
		{"quotes and slashes", "\"\\/", `"\"\\/"`},
		{"every ASCII control", controls, `"X\u0000\u0001\u0002\u0003\u0004\u0005\u0006\u0007\b\t\n\u000b\f\r\u000e\u000f\u0010\u0011\u0012\u0013\u0014\u0015\u0016\u0017\u0018\u0019\u001a\u001b\u001c\u001d\u001e\u001f"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			encoded, err := json.Marshal(tt.content)
			if err != nil {
				t.Fatal(err)
			}
			body := []byte(`{"target":{"project_id":"project"},"input":{"kind":"document","format":"text","content":` + string(encoded) + `},"api_version":"granja/v1"}`)
			original := bytes.Clone(body)
			actual, err := implementation.RequestDigest(body)
			if err != nil {
				t.Fatal(err)
			}
			canonical := prefix + tt.canonicalString + suffix
			expected := fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(canonical)))
			if actual != expected {
				t.Fatalf("digest does not match canonical bytes %q: got %s, want %s", canonical, actual, expected)
			}
			if !bytes.Equal(body, original) {
				t.Fatal("digest changed original request bytes")
			}
		})
	}
}

func TestRequestDigestEquivalentRepresentations(t *testing.T) {
	canonical := `{"api_version":"granja/v1","input":{"content":"Hello 😀","format":"text","kind":"document"},"limits":{"max_evaluation_retries":0,"model_cost_usd_cents":9007199254740991},"target":{"project_id":"project"}}`
	variants := []string{
		canonical,
		` { "target": {"project_id":"project"}, "limits":{"model_cost_usd_cents":9007199254740991,"max_evaluation_retries":-0},"input":{"kind":"document","format":"text","content":"\u0048ello \ud83d\ude00"},"api_version":"granja\/v1" } `,
		strings.Replace(canonical, `"api_version"`, `"\u0061pi_version"`, 1),
	}
	expected := fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(canonical)))
	for _, body := range variants {
		actual, err := implementation.RequestDigest([]byte(body))
		if err != nil || actual != expected {
			t.Fatalf("equivalent input has different identity: %s, %v", actual, err)
		}
	}
}

func TestRequestDigestPreservesCallerDistinctions(t *testing.T) {
	base, err := implementation.RequestDigest([]byte(briefJSON))
	if err != nil {
		t.Fatal(err)
	}
	changes := map[string][]byte{
		"explicit empty optional array":        payload(t, func(r map[string]any) { brief(r)["open_questions"] = []any{} }),
		"explicit zero instead of omission":    payload(t, func(r map[string]any) { r["limits"] = map[string]any{"max_evaluation_retries": 0} }),
		"explicit default instead of omission": payload(t, func(r map[string]any) { r["factory_profile_id"] = "default" }),
		"binding text":                         payload(t, func(r map[string]any) { brief(r)["goal"] = "Different goal" }),
		"trailing string whitespace":           payload(t, func(r map[string]any) { brief(r)["goal"] = "Add a health endpoint " }),
		"source metadata":                      payload(t, func(r map[string]any) { r["source"] = map[string]any{"system": "tracker", "reference": "42"} }),
	}
	for name, body := range changes {
		t.Run(name, func(t *testing.T) {
			actual, err := implementation.RequestDigest(body)
			if err != nil || actual == base {
				t.Fatalf("caller distinction lost: %s, %v", actual, err)
			}
		})
	}
	first := payload(t, func(r map[string]any) { r["plan"] = suppliedPlan() })
	second := payload(t, func(r map[string]any) {
		p := suppliedPlan()
		units := p["units"].([]any)
		units[0], units[1] = units[1], units[0]
		r["plan"] = p
	})
	a, err := implementation.RequestDigest(first)
	if err != nil {
		t.Fatal(err)
	}
	b, err := implementation.RequestDigest(second)
	if err != nil {
		t.Fatal(err)
	}
	if a == b {
		t.Fatal("array ordering was lost")
	}
	composed := strings.Replace(documentJSON, "# Implement", "é Implement", 1)
	decomposed := strings.Replace(documentJSON, "# Implement", "e\u0301 Implement", 1)
	a, err = implementation.RequestDigest([]byte(composed))
	if err != nil {
		t.Fatal(err)
	}
	b, err = implementation.RequestDigest([]byte(decomposed))
	if err != nil {
		t.Fatal(err)
	}
	if a == b {
		t.Fatal("Unicode string data was normalized")
	}
}

func TestRequestDigestRejectsInvalidRequests(t *testing.T) {
	for _, body := range []string{
		`{`, `{}`, strings.Replace(documentJSON, `"api_version":`, `"api_version":"granja/v1","api_version":`, 1),
		strings.Replace(documentJSON, `"markdown"`, `null`, 1),
		strings.Replace(documentJSON, `"markdown"`, `"\ud800"`, 1),
		strings.Replace(documentJSON, `"target":`, `"unknown":`, 1),
		strings.Replace(documentJSON, `"input":`, `"limits":{"max_task_attempts":1.0},"input":`, 1),
	} {
		_, decodeErr := implementation.DecodeRequest([]byte(body))
		digest, err := implementation.RequestDigest([]byte(body))
		var invalid *implementation.ValidationError
		if decodeErr == nil || digest != "" || !errors.As(err, &invalid) || err.Error() != decodeErr.Error() {
			t.Fatalf("invalid request received identity or different validation: %q, %v, %v", digest, err, decodeErr)
		}
	}
}

// The fixed vectors above always run; this independent RFC 8785 Appendix A
// comparison additionally runs when a local Node.js runtime is available.
func TestRequestDigestNodeInterop(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("optional Node.js interoperability check: runtime unavailable")
	}
	content := "é e\u0301 😀 <>&/\u2028\u2029 \\\" literal \\u2028 "
	for r := rune(0); r < 32; r++ {
		content += string(r)
	}
	complex := payload(t, func(r map[string]any) {
		brief(r)["goal"] = content
		r["plan"] = suppliedPlan()
		r["limits"] = map[string]any{"model_cost_usd_cents": int64(9007199254740991), "max_evaluation_retries": 0}
	})
	bodies := []string{briefJSON, documentJSON, string(complex), strings.Replace(string(complex), `"max_evaluation_retries":0`, `"max_evaluation_retries":-0`, 1)}
	const script = `
const fs = require("node:fs"), crypto = require("node:crypto");
const canonical = value => Array.isArray(value)
  ? "[" + value.map(canonical).join(",") + "]"
  : value !== null && typeof value === "object"
    ? "{" + Object.keys(value).sort().map(key => JSON.stringify(key) + ":" + canonical(value[key])).join(",") + "}"
    : JSON.stringify(value);
console.log(JSON.stringify(JSON.parse(fs.readFileSync(0, "utf8")).map(value =>
  "sha256:" + crypto.createHash("sha256").update(canonical(value), "utf8").digest("hex"))));
`
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, node, "-e", script)
	command.Stdin = strings.NewReader("[" + strings.Join(bodies, ",") + "]")
	var stderr bytes.Buffer
	command.Stderr = &stderr
	output, err := command.Output()
	if err != nil {
		t.Fatalf("Node.js canonicalization failed: %v: %s", err, stderr.String())
	}
	var expected []string
	if err := json.Unmarshal(output, &expected); err != nil {
		t.Fatal(err)
	}
	if len(expected) != len(bodies) {
		t.Fatalf("missing independent digest results: %s", output)
	}
	for index, body := range bodies {
		actual, err := implementation.RequestDigest([]byte(body))
		if err != nil || actual != expected[index] {
			t.Fatalf("request %d differs from Node.js JCS: %s, want %s, %v", index, actual, expected[index], err)
		}
	}
}

func FuzzRequestDigest(f *testing.F) {
	f.Add(briefJSON)
	f.Add(documentJSON)
	f.Add(`{}`)
	f.Fuzz(func(t *testing.T, body string) {
		digest, err := implementation.RequestDigest([]byte(body))
		_, decodeErr := implementation.DecodeRequest([]byte(body))
		if decodeErr != nil {
			if err == nil || digest != "" || err.Error() != decodeErr.Error() {
				t.Fatalf("invalid input got identity: %q, %v", digest, err)
			}
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		var compact bytes.Buffer
		if err := json.Compact(&compact, []byte(body)); err != nil {
			t.Fatal(err)
		}
		again, err := implementation.RequestDigest(compact.Bytes())
		if err != nil || digest != again || len(digest) != 71 || !strings.HasPrefix(digest, "sha256:") {
			t.Fatalf("unstable or malformed identity: %s, %s, %v", digest, again, err)
		}
	})
}
