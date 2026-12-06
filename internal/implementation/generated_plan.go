package implementation

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"reflect"
	"unicode/utf8"
)

// DecodeGeneratedPlan reads a generated plan (the detail of plan evidence) under the
// rules DecodeRequest applies to a supplied plan: the same byte pre-checks, the
// strict Plan wire shape, and the same plan validation against the brief of the
// stored request. request is the decoded stored request; it must not supply a plan.
func DecodeGeneratedPlan(request Request, body []byte) (*Plan, error) {
	if request.Plan != nil {
		return nil, invalid("invalid_plan", "/plan", "the request supplies its own plan")
	}
	plan, err := readPlan(body)
	if err != nil {
		return nil, err
	}
	request.Plan = plan
	if err := validateRequest(&request); err != nil {
		return nil, err
	}
	return plan, nil
}

// PlanDigest returns sha256:<lowercase hex> over the RFC 8785 canonical JSON of one
// plan value: a stored request's plan member or a generated plan. It accepts only
// the Plan wire shape, which keeps the value inside the canonicalizer's domain
// (strings, arrays and objects with ASCII member names).
func PlanDigest(body []byte) (string, error) {
	if _, err := readPlan(body); err != nil {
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

// readPlan applies DecodeRequest's pre-checks (UTF-8, one JSON value, no unpaired
// surrogate escapes) and its strict shape rules to a plan on its own.
func readPlan(body []byte) (*Plan, error) {
	if !utf8.Valid(body) || !json.Valid(body) || !validUnicodeEscapes(body) {
		return nil, invalid("invalid_json", "/plan", "expected one valid JSON value")
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	if err := readValue(decoder, reflect.TypeFor[Plan](), "/plan"); err != nil {
		return nil, err
	}
	var plan Plan
	if err := json.Unmarshal(body, &plan); err != nil {
		return nil, invalid("invalid_json", "/plan", "could not decode plan")
	}
	return &plan, nil
}
