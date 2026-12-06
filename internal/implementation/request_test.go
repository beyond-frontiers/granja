package implementation_test

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"granja/internal/implementation"
)

const briefJSON = `{
  "api_version":"granja/v1",
  "target":{"project_id":"project"},
  "input":{"kind":"brief","brief":{
    "goal":"Add a health endpoint",
    "scope":[{"id":"S1","text":"Add GET /healthz"}],
    "constraints":[{"id":"N1","text":"Preserve existing routes"}],
    "decisions":[{"id":"D1","text":"Return JSON"}],
    "acceptance":[{"id":"AC1","scope_ids":["S1"],"decision_ids":["D1"],"constraint_ids":["N1"],"given":"An unauthenticated client","when":"It requests /healthz and existing routes","then":"Health returns 200 JSON and existing routes retain their behavior","verification":"api"}],
    "checks":[{"id":"C1","command":"go test ./...","cwd":".","source":{"path":"go.mod"},"timeout_seconds":60,"acceptance_ids":["AC1"]}]
  }}
}`

const documentJSON = `{"api_version":"granja/v1","target":{"project_id":"project"},"input":{"kind":"document","format":"markdown","content":"# Implement a health endpoint\nReturn 200 JSON and preserve existing routes."}}`

func payload(t *testing.T, change func(map[string]any)) []byte {
	t.Helper()
	var request map[string]any
	if err := json.Unmarshal([]byte(briefJSON), &request); err != nil {
		t.Fatal(err)
	}
	change(request)
	body, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func brief(request map[string]any) map[string]any {
	return request["input"].(map[string]any)["brief"].(map[string]any)
}

func scenario(request map[string]any) map[string]any {
	return brief(request)["acceptance"].([]any)[0].(map[string]any)
}

func check(request map[string]any) map[string]any {
	return brief(request)["checks"].([]any)[0].(map[string]any)
}

func suppliedPlan() map[string]any {
	return map[string]any{
		"units": []any{
			map[string]any{"id": "U1", "title": "Prepare", "scope_ids": []string{"S1"}, "depends_on": []string{}, "acceptance_ids": []string{}, "check_ids": []string{}, "likely_files": []string{}},
			map[string]any{"id": "U2", "title": "Implement", "scope_ids": []string{"S1"}, "depends_on": []string{"U1"}, "acceptance_ids": []string{"AC1"}, "check_ids": []string{"C1"}, "likely_files": []string{"internal/health.go"}},
		},
		"final_acceptance": map[string]any{"acceptance_ids": []string{"AC1"}, "check_ids": []string{"C1"}},
	}
}

func TestDecodeRequestValid(t *testing.T) {
	tests := map[string][]byte{
		"brief without external identity or plan": []byte(briefJSON),
		"document without plan":                   []byte(documentJSON),
		"plain text document":                     []byte(strings.Replace(documentJSON, `"markdown"`, `"text"`, 1)),
		"supplied plan and future check": payload(t, func(r map[string]any) {
			r["plan"] = suppliedPlan()
			check(r)["source"] = map[string]any{"path": "internal/check_test.go", "producer_unit_id": "U1"}
		}),
		"transitive producer dependency": payload(t, func(r map[string]any) {
			p := suppliedPlan()
			p["units"] = append(p["units"].([]any), map[string]any{"id": "U3", "title": "Verify", "scope_ids": []string{"S1"}, "depends_on": []string{"U2"}, "acceptance_ids": []string{"AC1"}, "check_ids": []string{"C1"}, "likely_files": []string{}})
			r["plan"] = p
			check(r)["source"] = map[string]any{"path": "new_test.go", "producer_unit_id": "U1"}
		}),
		"producer consumes its own check": payload(t, func(r map[string]any) {
			r["plan"] = suppliedPlan()
			check(r)["source"] = map[string]any{"path": "new_test.go", "producer_unit_id": "U2"}
		}),
		"explicit empty constraints and optional arrays": payload(t, func(r map[string]any) {
			brief(r)["constraints"] = []any{}
			delete(brief(r), "decisions")
			delete(brief(r), "checks")
			scenario(r)["constraint_ids"] = []string{}
			scenario(r)["decision_ids"] = []string{}
		}),
		"profile source and tighter limits": payload(t, func(r map[string]any) {
			r["factory_profile_id"] = "default"
			r["source"] = map[string]any{"system": "cli", "reference": "local-1", "revision": "2"}
			r["limits"] = map[string]any{"model_cost_usd_cents": 500, "max_final_repair_rounds": 0, "max_evaluation_retries": 0, "evaluation_timeout_seconds": 60}
			r["target"].(map[string]any)["base_branch"] = "release/next"
			r["target"].(map[string]any)["expected_base_commit"] = strings.Repeat("a", 40)
		}),
	}
	for name, body := range tests {
		t.Run(name, func(t *testing.T) {
			request, err := implementation.DecodeRequest(body)
			if err != nil {
				t.Fatal(err)
			}
			if request.APIVersion != "granja/v1" || request.Target.ProjectID != "project" {
				t.Fatalf("request identity changed: %+v", request)
			}
			if request.Input.Kind == "brief" && request.Input.Brief.Goal != "Add a health endpoint" {
				t.Fatal("binding goal changed")
			}
			if request.Input.Kind == "document" && !strings.HasPrefix(request.Input.Content, "# Implement") {
				t.Fatal("document content changed")
			}
		})
	}
}

func TestDecodeRequestPreservesUnicode(t *testing.T) {
	for encoded, decoded := range map[string]string{
		`\ud83d\ude80`: "🚀", `\uD83D\uDE80`: "🚀", `\\ud800`: `\ud800`, `\ufffd`: "�", `\u0041`: "A", "café": "café",
	} {
		t.Run(encoded, func(t *testing.T) {
			body := strings.Replace(documentJSON, "# Implement", encoded, 1)
			request, err := implementation.DecodeRequest([]byte(body))
			if err != nil {
				t.Fatal(err)
			}
			if request.Input.Content != decoded+" a health endpoint\nReturn 200 JSON and preserve existing routes." {
				t.Fatalf("changed document: %q", request.Input.Content)
			}
		})
	}
}

func TestDecodeRequestPreservesOmissionAndExplicitZero(t *testing.T) {
	request, err := implementation.DecodeRequest(payload(t, func(r map[string]any) {
		r["limits"] = map[string]any{"max_evaluation_retries": 0}
	}))
	if err != nil {
		t.Fatal(err)
	}
	if request.Limits.MaxEvaluationRetries == nil || *request.Limits.MaxEvaluationRetries != 0 || request.Limits.MaxTaskAttempts != nil {
		t.Fatal("omitted and zero limits were conflated")
	}
	if request.Plan != nil || request.Source != nil || request.FactoryProfileID != "" {
		t.Fatal("decoder invented a plan, external identity or factory defaults")
	}
}

func TestDecodeRequestRejectsInvalidJSONBoundary(t *testing.T) {
	tests := []struct{ name, body, code, path string }{
		{"empty", "", "invalid_json", ""},
		{"malformed", `{"api_version":`, "invalid_json", ""},
		{"trailing object", documentJSON + `{}`, "invalid_json", ""},
		{"root array", `[]`, "invalid_request", ""},
		{"duplicate root key", strings.Replace(documentJSON, `"api_version":"granja/v1"`, `"api_version":"granja/v1","api_version":"granja/v1"`, 1), "invalid_json", "/api_version"},
		{"duplicate nested key", strings.Replace(documentJSON, `"project_id":"project"`, `"project_id":"project","project_id":"other"`, 1), "invalid_json", "/target/project_id"},
		{"escaped duplicate", strings.Replace(documentJSON, `"project_id":"project"`, `"project_id":"project","project_\u0069d":"other"`, 1), "invalid_json", "/target/project_id"},
		{"case-folded field", strings.Replace(documentJSON, `"api_version"`, `"API_VERSION"`, 1), "invalid_request", "/API_VERSION"},
		{"unknown field", strings.Replace(documentJSON, `"target":`, `"agents":{},"target":`, 1), "invalid_request", "/agents"},
		{"nested unknown field", strings.Replace(documentJSON, `"project_id":"project"`, `"project_id":"project","repo_url":"secret"`, 1), "invalid_request", "/target/repo_url"},
		{"null optional field", strings.Replace(documentJSON, `"target":`, `"source":null,"target":`, 1), "invalid_request", "/source"},
		{"null root", `null`, "invalid_request", ""},
		{"unpaired high surrogate", strings.Replace(documentJSON, `# Implement`, `\ud800`, 1), "invalid_json", ""},
		{"unpaired low surrogate", strings.Replace(documentJSON, `# Implement`, `\udc00`, 1), "invalid_json", ""},
		{"high surrogate followed by non-low escape", strings.Replace(documentJSON, `# Implement`, `\ud800\u0041`, 1), "invalid_json", ""},
		{"invalid UTF-8", strings.Replace(documentJSON, "# Implement", string([]byte{0xff}), 1), "invalid_json", ""},
		{"JSON pointer escaping", strings.Replace(documentJSON, `"target":`, `"~/":{},"target":`, 1), "invalid_request", "/~0~1"},
		{"wrong type", strings.Replace(documentJSON, `"project_id":"project"`, `"project_id":true`, 1), "invalid_request", "/target/project_id"},
		{"blank optional string", strings.Replace(documentJSON, `"target":`, `"factory_profile_id":" ","target":`, 1), "invalid_request", "/factory_profile_id"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { reject(t, []byte(tt.body), tt.code, tt.path) })
	}
}

func reject(t *testing.T, body []byte, code, path string) {
	t.Helper()
	request, err := implementation.DecodeRequest(body)
	var invalid *implementation.ValidationError
	if request != nil || !errors.As(err, &invalid) {
		t.Fatalf("wanted no request and ValidationError; got %v, %v", request, err)
	}
	if invalid.Code != code || invalid.Path != path {
		t.Fatalf("wanted %s at %q, got %+v", code, path, invalid)
	}
	if invalid.Error() == "" || invalid.Message == "" {
		t.Fatal("missing diagnostic")
	}
}

func TestDecodeRequestRejectsInvalidContract(t *testing.T) {
	tests := []struct {
		name, code, path string
		change           func(map[string]any)
	}{
		{"unsupported version", "unsupported_version", "/api_version", func(r map[string]any) { r["api_version"] = "granja/v2" }},
		{"missing target", "invalid_request", "/target", func(r map[string]any) { delete(r, "target") }},
		{"unsupported input", "unsupported_input", "/input/kind", func(r map[string]any) { r["input"].(map[string]any)["kind"] = "url" }},
		{"mixed input forms", "invalid_request", "/input", func(r map[string]any) { r["input"].(map[string]any)["content"] = "Not another input" }},
		{"missing brief", "invalid_request", "/input", func(r map[string]any) { delete(r["input"].(map[string]any), "brief") }},
		{"plan on document", "invalid_request", "/input", func(r map[string]any) {
			r["input"] = map[string]any{"kind": "document", "format": "text", "content": "Build the requested behavior"}
			r["plan"] = suppliedPlan()
		}},
		{"brief on document", "invalid_request", "/input", func(r map[string]any) {
			i := r["input"].(map[string]any)
			i["kind"] = "document"
			i["format"] = "text"
			i["content"] = "Build the requested behavior"
		}},
		{"missing document format", "invalid_request", "/input/format", func(r map[string]any) {
			r["input"] = map[string]any{"kind": "document", "content": "Build the requested behavior"}
		}},
		{"missing document content", "invalid_request", "/input/content", func(r map[string]any) { r["input"] = map[string]any{"kind": "document", "format": "text"} }},
		{"unsupported document format", "invalid_request", "/input/format", func(r map[string]any) {
			r["input"] = map[string]any{"kind": "document", "format": "html", "content": "Build the requested behavior"}
		}},
		{"duplicate scenario id", "invalid_request", "/input/brief/acceptance/1/id", func(r map[string]any) { brief(r)["acceptance"] = append(brief(r)["acceptance"].([]any), scenario(r)) }},
		{"duplicate check id", "invalid_request", "/input/brief/checks/1/id", func(r map[string]any) { brief(r)["checks"] = append(brief(r)["checks"].([]any), check(r)) }},
		{"duplicate open question id", "invalid_request", "/input/brief/open_questions/1/id", func(r map[string]any) {
			brief(r)["open_questions"] = []any{map[string]any{"id": "Q1", "text": "One"}, map[string]any{"id": "Q1", "text": "Two"}}
		}},
		{"duplicate delegated choice id", "invalid_request", "/input/brief/delegated_choices/1/id", func(r map[string]any) {
			choice := map[string]any{"id": "DC1", "question": "Library", "bounds": "Existing dependencies"}
			brief(r)["delegated_choices"] = []any{choice, choice}
		}},
		{"missing reference array", "invalid_request", "/input/brief/acceptance/0/decision_ids", func(r map[string]any) { delete(scenario(r), "decision_ids") }},
		{"wrong array type", "invalid_request", "/input/brief/scope", func(r map[string]any) { brief(r)["scope"] = "not an array" }},
		{"nested null", "invalid_request", "/input/brief/scope/0", func(r map[string]any) { brief(r)["scope"] = []any{nil} }},
		{"uncovered decision", "invalid_request", "/input/brief/decisions/0", func(r map[string]any) { scenario(r)["decision_ids"] = []string{} }},
		{"uncovered scope", "invalid_request", "/input/brief/scope/0", func(r map[string]any) { scenario(r)["scope_ids"] = []string{} }},
		{"unknown check scenario", "invalid_request", "/input/brief/checks/0/acceptance_ids/0", func(r map[string]any) { check(r)["acceptance_ids"] = []string{"absent"} }},
		{"missing check timeout", "invalid_request", "/input/brief/checks/0/timeout_seconds", func(r map[string]any) { delete(check(r), "timeout_seconds") }},
		{"wrong limit type", "invalid_request", "/limits/max_task_attempts", func(r map[string]any) { r["limits"] = map[string]any{"max_task_attempts": "3"} }},
		{"integer outside int64", "invalid_request", "/limits/max_task_attempts", func(r map[string]any) {
			r["limits"] = map[string]any{"max_task_attempts": json.Number("9223372036854775808")}
		}},
		{"NUL path", "invalid_request", "/input/brief/checks/0/cwd", func(r map[string]any) { check(r)["cwd"] = "dir\x00/file" }},
		{"duplicate unit id", "invalid_plan", "/plan/units/1/id", func(r map[string]any) {
			p := suppliedPlan()
			p["units"].([]any)[1].(map[string]any)["id"] = "U1"
			r["plan"] = p
		}},
		{"empty unit scope", "invalid_plan", "/plan/units/0/scope_ids", func(r map[string]any) {
			p := suppliedPlan()
			p["units"].([]any)[0].(map[string]any)["scope_ids"] = []string{}
			r["plan"] = p
		}},
		{"unknown unit scope", "invalid_plan", "/plan/units/0/scope_ids/0", func(r map[string]any) {
			p := suppliedPlan()
			p["units"].([]any)[0].(map[string]any)["scope_ids"] = []string{"absent"}
			r["plan"] = p
		}},
		{"unassigned plan scope", "invalid_plan", "/plan/units", func(r map[string]any) {
			brief(r)["scope"] = append(brief(r)["scope"].([]any), map[string]any{"id": "S2", "text": "Another change"})
			scenario(r)["scope_ids"] = []string{"S1", "S2"}
			r["plan"] = suppliedPlan()
		}},
		{"duplicate likely file", "invalid_plan", "/plan/units/1/likely_files/1", func(r map[string]any) {
			p := suppliedPlan()
			p["units"].([]any)[1].(map[string]any)["likely_files"] = []string{"same.go", "same.go"}
			r["plan"] = p
		}},
		{"missing goal", "invalid_request", "/input/brief/goal", func(r map[string]any) { delete(brief(r), "goal") }},
		{"missing constraints array", "invalid_request", "/input/brief/constraints", func(r map[string]any) { delete(brief(r), "constraints") }},
		{"empty scope", "invalid_request", "/input/brief/scope", func(r map[string]any) { brief(r)["scope"] = []any{} }},
		{"empty acceptance", "invalid_request", "/input/brief/acceptance", func(r map[string]any) { brief(r)["acceptance"] = []any{} }},
		{"duplicate binding id", "invalid_request", "/input/brief/scope/1/id", func(r map[string]any) {
			brief(r)["scope"] = []any{map[string]any{"id": "S1", "text": "one"}, map[string]any{"id": "S1", "text": "two"}}
		}},
		{"unknown reference", "invalid_request", "/input/brief/acceptance/0/scope_ids/0", func(r map[string]any) { scenario(r)["scope_ids"] = []string{"missing"} }},
		{"duplicate reference", "invalid_request", "/input/brief/acceptance/0/scope_ids/1", func(r map[string]any) { scenario(r)["scope_ids"] = []string{"S1", "S1"} }},
		{"uncovered constraint", "invalid_request", "/input/brief/constraints/0", func(r map[string]any) { scenario(r)["constraint_ids"] = []string{} }},
		{"invalid verification", "invalid_request", "/input/brief/acceptance/0/verification", func(r map[string]any) { scenario(r)["verification"] = "guess" }},
		{"unbound scenario", "invalid_request", "/input/brief/acceptance/0", func(r map[string]any) {
			scenario(r)["scope_ids"] = []string{}
			scenario(r)["constraint_ids"] = []string{}
			scenario(r)["decision_ids"] = []string{}
		}},
		{"empty check references", "invalid_request", "/input/brief/checks/0/acceptance_ids", func(r map[string]any) { check(r)["acceptance_ids"] = []string{} }},
		{"escaping cwd", "invalid_request", "/input/brief/checks/0/cwd", func(r map[string]any) { check(r)["cwd"] = "a/../../outside" }},
		{"windows escape", "invalid_request", "/input/brief/checks/0/source/path", func(r map[string]any) { check(r)["source"] = map[string]any{"path": `..\outside`} }},
		{"absolute source", "invalid_request", "/input/brief/checks/0/source/path", func(r map[string]any) { check(r)["source"] = map[string]any{"path": "/etc/passwd"} }},
		{"drive source", "invalid_request", "/input/brief/checks/0/source/path", func(r map[string]any) { check(r)["source"] = map[string]any{"path": `C:\outside`} }},
		{"producer without plan", "invalid_plan", "/input/brief/checks/0/source/producer_unit_id", func(r map[string]any) {
			check(r)["source"] = map[string]any{"path": "new_test.go", "producer_unit_id": "U1"}
		}},
		{"zero check timeout", "invalid_request", "/input/brief/checks/0/timeout_seconds", func(r map[string]any) { check(r)["timeout_seconds"] = 0 }},
		{"check exceeds requested evaluator deadline", "invalid_request", "/input/brief/checks/0/timeout_seconds", func(r map[string]any) { r["limits"] = map[string]any{"evaluation_timeout_seconds": 30} }},
		{"zero attempts", "invalid_request", "/limits/max_task_attempts", func(r map[string]any) { r["limits"] = map[string]any{"max_task_attempts": 0} }},
		{"negative retries", "invalid_request", "/limits/max_evaluation_retries", func(r map[string]any) { r["limits"] = map[string]any{"max_evaluation_retries": -1} }},
		{"unsafe integer", "invalid_request", "/limits/model_cost_usd_cents", func(r map[string]any) {
			r["limits"] = map[string]any{"model_cost_usd_cents": json.Number("9007199254740992")}
		}},
		{"fraction", "invalid_request", "/limits/run_timeout_seconds", func(r map[string]any) { r["limits"] = map[string]any{"run_timeout_seconds": 1.5} }},
		{"unknown limit", "invalid_request", "/limits/total_cost", func(r map[string]any) { r["limits"] = map[string]any{"total_cost": 10} }},
		{"bad commit", "invalid_request", "/target/expected_base_commit", func(r map[string]any) { r["target"].(map[string]any)["expected_base_commit"] = "main" }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { reject(t, payload(t, tt.change), tt.code, tt.path) })
	}
}

func TestDecodeRequestRejectsInvalidPlan(t *testing.T) {
	tests := []struct {
		name, path string
		change     func(map[string]any, map[string]any)
	}{
		{"self dependency", "/plan/units/0/depends_on/0", func(_ map[string]any, p map[string]any) {
			p["units"].([]any)[0].(map[string]any)["depends_on"] = []string{"U1"}
		}},
		{"cycle", "/plan/units", func(_ map[string]any, p map[string]any) {
			p["units"].([]any)[0].(map[string]any)["depends_on"] = []string{"U2"}
		}},
		{"unknown dependency", "/plan/units/1/depends_on/0", func(_ map[string]any, p map[string]any) {
			p["units"].([]any)[1].(map[string]any)["depends_on"] = []string{"absent"}
		}},
		{"missing final check", "/plan/final_acceptance/check_ids", func(_ map[string]any, p map[string]any) {
			p["final_acceptance"].(map[string]any)["check_ids"] = []string{}
		}},
		{"duplicate final scenario", "/plan/final_acceptance/acceptance_ids/1", func(_ map[string]any, p map[string]any) {
			p["final_acceptance"].(map[string]any)["acceptance_ids"] = []string{"AC1", "AC1"}
		}},
		{"empty units", "/plan/units", func(_ map[string]any, p map[string]any) { p["units"] = []any{} }},
		{"escaping likely file", "/plan/units/1/likely_files/0", func(_ map[string]any, p map[string]any) {
			p["units"].([]any)[1].(map[string]any)["likely_files"] = []string{"../outside"}
		}},
		{"unknown producer", "/input/brief/checks/0/source/producer_unit_id", func(r map[string]any, _ map[string]any) {
			check(r)["source"] = map[string]any{"path": "check.go", "producer_unit_id": "missing"}
		}},
		{"consumer missing producer dependency", "/plan/units/1/check_ids/0", func(r map[string]any, p map[string]any) {
			check(r)["source"] = map[string]any{"path": "check.go", "producer_unit_id": "U1"}
			p["units"].([]any)[1].(map[string]any)["depends_on"] = []string{}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			body := payload(t, func(r map[string]any) { p := suppliedPlan(); tt.change(r, p); r["plan"] = p })
			reject(t, body, "invalid_plan", tt.path)
		})
	}
}

func FuzzDecodeRequest(f *testing.F) {
	f.Add([]byte(briefJSON))
	f.Add([]byte(documentJSON))
	f.Add([]byte(`{"input":null}`))
	f.Fuzz(func(t *testing.T, body []byte) {
		request, err := implementation.DecodeRequest(body)
		if (request == nil) != (err != nil) {
			t.Fatal("decode must return either a request or an error")
		}
	})
}
