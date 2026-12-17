package handler

import (
	"encoding/json"
	"testing"

	"granja/internal/implementation"
	"granja/internal/repository"
)

func TestOperatorRecordedEvidence(t *testing.T) {
	url, at := "https://fixture.invalid/pr/1", "2026-12-16T01:00:00Z"
	detail := repository.ConsoleRunDetail{
		State: implementation.RunStateRunning,
		Tasks: []repository.ConsoleTask{{ID: "task"}},
		Requirements: repository.ConsoleRequirements{Items: []repository.ConsoleItemOutcome{
			{TargetID: "S1", TargetType: implementation.ItemTargetScope},
		}},
		Evidence: []repository.ConsoleEvidence{{ID: "proof", FinalChecks: []repository.ConsoleItemOutcome{
			{TargetID: "unit", TargetType: implementation.ItemTargetCheck},
		}}},
		Delivery: &repository.ConsoleDelivery{
			EvidenceID: "pr", PRURL: &url, HandedOffAt: &at,
			CI: &repository.ConsoleCIResult{EvidenceID: "ci", RequiredCI: "passed"},
		},
	}
	type item struct {
		TargetType string `json:"target_type"`
	}
	var wire struct {
		Tasks    []map[string]json.RawMessage
		Outcomes []item
		Evidence []struct {
			Checks []item `json:"final_checks"`
		}
		RecordedPR struct {
			URL string `json:"pr_url"`
		} `json:"recorded_pr"`
		Delivery json.RawMessage
	}
	read := func() {
		t.Helper()
		body, err := json.Marshal(runDetail(&detail))
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(body, &wire); err != nil {
			t.Fatal(err)
		}
	}
	read()
	if string(wire.Delivery) != "null" || wire.RecordedPR.URL != url {
		t.Fatal("publication is not delivery")
	}
	if _, ok := wire.Tasks[0]["wait_reason"]; ok {
		t.Fatal("unrecorded wait reason")
	}
	checks := wire.Evidence[0].Checks
	if len(wire.Outcomes) != 1 || wire.Outcomes[0].TargetType != "scope" || len(checks) != 1 || checks[0].TargetType != "check" {
		t.Fatal("binding items and final checks must stay separate")
	}
	detail.State = implementation.RunStateSucceeded
	read()
	var delivery struct {
		Kind     string
		URL      string   `json:"pr_url"`
		CI       string   `json:"required_ci"`
		Evidence []string `json:"evidence_ids"`
	}
	if err := json.Unmarshal(wire.Delivery, &delivery); err != nil {
		t.Fatal(err)
	}
	if delivery.Kind != "reviewed_pr" || delivery.CI != "passed" || delivery.URL != url || len(delivery.Evidence) != 2 {
		t.Fatal("missing handoff evidence")
	}
}
