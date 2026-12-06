package implementation_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"granja/internal/implementation"
)

// withRawPlan returns briefJSON with plan appended verbatim as its plan member.
func withRawPlan(plan string) []byte {
	body := strings.TrimSuffix(strings.TrimSpace(briefJSON), "}")
	return []byte(body + `,"plan":` + plan + "}")
}

func storedBriefRequest(t *testing.T) implementation.Request {
	t.Helper()
	request, err := implementation.DecodeRequest([]byte(briefJSON))
	if err != nil {
		t.Fatal(err)
	}
	return *request
}

func planJSON(t *testing.T, change func(map[string]any)) string {
	t.Helper()
	plan := suppliedPlan()
	if change != nil {
		change(plan)
	}
	body, err := json.Marshal(plan)
	if err != nil {
		t.Fatal(err)
	}
	return string(body)
}

func unit(plan map[string]any, index int) map[string]any {
	return plan["units"].([]any)[index].(map[string]any)
}

// A generated plan is decoded and validated exactly like a supplied plan:
// DecodeGeneratedPlan(stored request without a plan, plan) must agree with
// DecodeRequest(the same request with that plan supplied) on every input.
func TestGeneratedPlanDecodingMatchesSuppliedPlan(t *testing.T) {
	cases := map[string]string{
		"valid plan":                    planJSON(t, nil),
		"unknown unit member":           planJSON(t, func(p map[string]any) { unit(p, 0)["owner"] = "planner" }),
		"unknown plan member":           planJSON(t, func(p map[string]any) { p["notes"] = "x" }),
		"blank title":                   planJSON(t, func(p map[string]any) { unit(p, 0)["title"] = " " }),
		"missing title":                 planJSON(t, func(p map[string]any) { delete(unit(p, 0), "title") }),
		"null depends_on":               planJSON(t, func(p map[string]any) { unit(p, 0)["depends_on"] = nil }),
		"missing final acceptance":      planJSON(t, func(p map[string]any) { delete(p, "final_acceptance") }),
		"final gate misses a check":     planJSON(t, func(p map[string]any) { p["final_acceptance"].(map[string]any)["check_ids"] = []string{} }),
		"unknown scope":                 planJSON(t, func(p map[string]any) { unit(p, 0)["scope_ids"] = []string{"S9"} }),
		"unknown check":                 planJSON(t, func(p map[string]any) { unit(p, 1)["check_ids"] = []string{"C9"} }),
		"cycle":                         planJSON(t, func(p map[string]any) { unit(p, 0)["depends_on"] = []string{"U2"} }),
		"empty units":                   planJSON(t, func(p map[string]any) { p["units"] = []any{} }),
		"escaping likely file":          planJSON(t, func(p map[string]any) { unit(p, 1)["likely_files"] = []string{"../x"} }),
		"number title":                  strings.Replace(planJSON(t, nil), `"title":"Prepare"`, `"title":7`, 1),
		"duplicate member":              strings.Replace(planJSON(t, nil), `"title":"Prepare"`, `"title":"Prepare","title":"Again"`, 1),
		"array instead of object":       `[` + planJSON(t, nil) + `]`,
		"unpaired surrogate escape":     strings.Replace(planJSON(t, nil), `"title":"Prepare"`, `"title":"Prep\ud800are"`, 1),
		"paired surrogate escape":       strings.Replace(planJSON(t, nil), `"title":"Prepare"`, `"title":"Prep\ud83d\ude80are"`, 1),
		"trailing value":                planJSON(t, nil) + ` {}`,
		"invalid UTF-8":                 strings.Replace(planJSON(t, nil), `"title":"Prepare"`, "\"title\":\"Prep\xffare\"", 1),
		"whitespace and member order":   "\n{ \"final_acceptance\" : {\"check_ids\":[\"C1\"],\"acceptance_ids\":[\"AC1\"]},\n \"units\":" + mustMember(t, planJSON(t, nil), "units") + "}",
		"truncated":                     strings.TrimSuffix(planJSON(t, nil), "}"),
		"unit with blank likely file":   planJSON(t, func(p map[string]any) { unit(p, 1)["likely_files"] = []string{""} }),
		"unit without scope":            planJSON(t, func(p map[string]any) { unit(p, 0)["scope_ids"] = []string{} }),
		"self dependency":               planJSON(t, func(p map[string]any) { unit(p, 0)["depends_on"] = []string{"U1"} }),
		"duplicate unit id":             planJSON(t, func(p map[string]any) { unit(p, 1)["id"] = "U1" }),
		"final gate unknown acceptance": planJSON(t, func(p map[string]any) { p["final_acceptance"].(map[string]any)["acceptance_ids"] = []string{"AC9"} }),
	}
	accepted := 0
	for name, plan := range cases {
		t.Run(name, func(t *testing.T) {
			supplied, suppliedErr := implementation.DecodeRequest(withRawPlan(plan))
			generated, generatedErr := implementation.DecodeGeneratedPlan(storedBriefRequest(t), []byte(plan))
			if (suppliedErr == nil) != (generatedErr == nil) {
				t.Fatalf("supplied error %v, generated error %v", suppliedErr, generatedErr)
			}
			if suppliedErr != nil {
				if generated != nil {
					t.Fatal("rejected plan returned a value")
				}
				var want, got *implementation.ValidationError
				if !errors.As(suppliedErr, &want) || !errors.As(generatedErr, &got) || want.Code != got.Code {
					t.Fatalf("supplied error %v, generated error %v", suppliedErr, generatedErr)
				}
				// Pre-checks of the whole request report no path; the plan's own report /plan.
				if want.Path != got.Path && !(want.Path == "" && got.Path == "/plan") {
					t.Fatalf("supplied path %q, generated path %q", want.Path, got.Path)
				}
				return
			}
			if !reflect.DeepEqual(*supplied.Plan, *generated) {
				t.Fatalf("decoded plans differ:\nsupplied  %+v\ngenerated %+v", *supplied.Plan, *generated)
			}
		})
		if _, err := implementation.DecodeGeneratedPlan(storedBriefRequest(t), []byte(plan)); err == nil {
			accepted++
		}
	}
	if accepted != 3 { // valid plan, paired surrogate escape, whitespace and member order
		t.Fatalf("accepted %d plans; want 3", accepted)
	}
}

func mustMember(t *testing.T, object, name string) string {
	t.Helper()
	var members map[string]json.RawMessage
	if err := json.Unmarshal([]byte(object), &members); err != nil {
		t.Fatal(err)
	}
	return string(members[name])
}

func TestGeneratedPlanDecodingRequiresARequestWithoutPlan(t *testing.T) {
	stored, err := implementation.DecodeRequest(withRawPlan(planJSON(t, nil)))
	if err != nil {
		t.Fatal(err)
	}
	if plan, err := implementation.DecodeGeneratedPlan(*stored, []byte(planJSON(t, nil))); plan != nil || err == nil {
		t.Fatalf("a request that supplies a plan accepted a generated plan: %v", err)
	}
	if stored.Plan == nil || len(stored.Plan.Units) != 2 {
		t.Fatal("the stored request's plan changed")
	}
	document, err := implementation.DecodeRequest([]byte(documentJSON))
	if err != nil {
		t.Fatal(err)
	}
	if plan, err := implementation.DecodeGeneratedPlan(*document, []byte(planJSON(t, nil))); plan != nil || err == nil {
		t.Fatalf("document input accepted a generated plan: %v", err)
	}
	request := storedBriefRequest(t)
	if _, err := implementation.DecodeGeneratedPlan(request, []byte(planJSON(t, nil))); err != nil || request.Plan != nil {
		t.Fatalf("decoding changed the caller's request: plan=%v err=%v", request.Plan, err)
	}
}

func sha256Text(canonical string) string {
	sum := sha256.Sum256([]byte(canonical))
	return "sha256:" + hex.EncodeToString(sum[:])
}

// The plan digest is sha256 over RFC 8785 canonical JSON. The canonical texts are
// written by hand: members sorted, no whitespace, strings in shortest form.
func TestPlanDigestIsCanonical(t *testing.T) {
	const canonical = `{"final_acceptance":{"acceptance_ids":["AC1"],"check_ids":["C1"]},"units":[{"acceptance_ids":[],"check_ids":[],"depends_on":[],"id":"U1","likely_files":[],"scope_ids":["S1"],"title":"Prepare"},{"acceptance_ids":["AC1"],"check_ids":["C1"],"depends_on":["U1"],"id":"U2","likely_files":["internal/health.go"],"scope_ids":["S1"],"title":"Implement"}]}`
	for name, plan := range map[string]string{
		"canonical":                   canonical,
		"struct member order":         planJSON(t, nil),
		"whitespace and member order": "\n{ \"units\" : " + mustMember(t, canonical, "units") + " ,\"final_acceptance\":{\"check_ids\":[\"C1\"], \"acceptance_ids\":[\"AC1\"]}}\n",
		"escaped ASCII":               strings.Replace(canonical, `"Prepare"`, `"\u0050repare"`, 1),
	} {
		t.Run(name, func(t *testing.T) {
			digest, err := implementation.PlanDigest([]byte(plan))
			if err != nil || digest != sha256Text(canonical) {
				t.Fatalf("digest %q, %v; want %q", digest, err, sha256Text(canonical))
			}
		})
	}
	t.Run("JCS string form", func(t *testing.T) {
		plan := strings.Replace(canonical, `"Prepare"`, `"\u00e9 <&> \u2028 \/ \u001f \"q\""`, 1)
		want := strings.Replace(canonical, `"Prepare"`, "\"\u00e9 <&> \u2028 / \\u001f \\\"q\\\"\"", 1)
		if digest, err := implementation.PlanDigest([]byte(plan)); err != nil || digest != sha256Text(want) {
			t.Fatalf("digest %q, %v; want %q", digest, err, sha256Text(want))
		}
	})
	t.Run("content changes the digest", func(t *testing.T) {
		changed := strings.Replace(canonical, `"Prepare"`, `"Prepare it"`, 1)
		if digest, err := implementation.PlanDigest([]byte(changed)); err != nil || digest == sha256Text(canonical) {
			t.Fatalf("changed title kept the digest: %q %v", digest, err)
		}
	})
	for name, plan := range map[string]string{
		"invalid UTF-8":             strings.Replace(canonical, `"Prepare"`, "\"Prep\xffare\"", 1),
		"unpaired surrogate escape": strings.Replace(canonical, `"Prepare"`, `"Prep\udc00are"`, 1),
		"unknown member":            strings.Replace(canonical, `"title":"Prepare"`, `"title":"Prepare","x":"y"`, 1),
		"number":                    strings.Replace(canonical, `"title":"Prepare"`, `"title":1`, 1),
		"duplicate member":          strings.Replace(canonical, `"title":"Prepare"`, `"title":"Prepare","title":"Prepare"`, 1),
		"not JSON":                  canonical[:20],
	} {
		t.Run("rejects "+name, func(t *testing.T) {
			if digest, err := implementation.PlanDigest([]byte(plan)); err == nil || digest != "" {
				t.Fatalf("digest %q accepted", digest)
			}
		})
	}
}

// One effective-evidence rule for every consumer: rows of one run bound to exactly
// the key (purpose, task, base, head), latest recorded_version wins, commit IDs
// compared without regard to case.
func TestEffectiveEvidenceRule(t *testing.T) {
	const (
		base  = "0123456789abcdef0123456789abcdef01234567"
		head  = "89abcdef0123456789abcdef0123456789abcdef"
		other = "fedcba9876543210fedcba9876543210fedcba98"
	)
	row := func(run, purpose, task, b, h, result string, version int64) implementation.Evidence {
		return implementation.Evidence{RunID: run, Purpose: implementation.EvidencePurpose(purpose), TaskID: task,
			BaseCommit: b, CandidateHead: h, Result: implementation.EvidenceResult(result), RecordedVersion: version}
	}
	rows := []implementation.Evidence{
		row("A", "task_check", "U1", base, head, "pass", 5),
		row("A", "task_check", "U1", strings.ToUpper(base), strings.ToUpper(head), "fail", 7),
		row("A", "task_check", "U2", base, head, "pass", 9),
		row("A", "task_check", "", base, head, "pass", 10),
		row("A", "task_check", "U1", base, other, "pass", 11),
		row("A", "task_check", "U1", other, head, "pass", 12),
		row("A", "integration", "U1", base, head, "pass", 13),
		row("B", "task_check", "U1", base, head, "pass", 99),
		row("A", "plan", "", base, "", "pass", 3),
		row("A", "plan", "", base, "", "fail", 4),
	}
	key := func(purpose, task, b, h string) implementation.EvidenceKey {
		return implementation.EvidenceKey{Purpose: implementation.EvidencePurpose(purpose), TaskID: task, BaseCommit: b, CandidateHead: h}
	}
	for _, tt := range []struct {
		name    string
		run     string
		key     implementation.EvidenceKey
		version int64 // 0 = none
	}{
		{"latest row on the key, case-insensitive commits", "A", key("task_check", "U1", base, head), 7},
		{"key commits in upper case", "A", key("task_check", "U1", strings.ToUpper(base), strings.ToUpper(head)), 7},
		{"another task", "A", key("task_check", "U2", base, head), 9},
		{"run-level row has no task", "A", key("task_check", "", base, head), 10},
		{"another head", "A", key("task_check", "U1", base, other), 11},
		{"another base", "A", key("task_check", "U1", other, head), 12},
		{"another purpose", "A", key("integration", "U1", base, head), 13},
		{"other runs never count", "B", key("task_check", "U1", base, head), 99},
		{"purpose without a head", "A", key("plan", "", base, ""), 4},
		{"no row on the key", "A", key("task_check", "U3", base, head), 0},
		{"no run", "", key("task_check", "U1", base, head), 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			effective, found := implementation.EffectiveEvidence(rows, tt.run, tt.key)
			if found != (tt.version != 0) || effective.RecordedVersion != tt.version {
				t.Fatalf("effective row: found=%v version=%d; want version %d", found, effective.RecordedVersion, tt.version)
			}
		})
	}
}
