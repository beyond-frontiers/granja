package repository

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"granja/internal/implementation"
)

const (
	evidenceHead     = "89abcdef0123456789abcdef0123456789abcdef"
	evidenceArtifact = "sha256:00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"
)

var evidenceRunningPhases = []string{"preparing", "planning", "implementing", "integrating", "testing", "reviewing", "publishing_pr", "waiting_for_ci"}

// evidencePurposeRule is one row of proposal §3.1, transcribed: the producer, the
// phases the purpose is recorded in, whether a base and a candidate head are
// required (otherwise they are not allowed), and the phases that require a task.
type evidencePurposeRule struct {
	producer   string
	phases     []string
	base, head bool
	taskPhases []string
}

var evidencePurposeRules = map[string]evidencePurposeRule{
	"specification":              {"planner", []string{"planning"}, true, false, nil},
	"plan":                       {"planner", []string{"planning"}, true, false, nil},
	"task_check":                 {"tester", []string{"implementing"}, true, true, []string{"implementing"}},
	"integration":                {"integrator", []string{"implementing", "integrating"}, true, true, []string{"implementing"}},
	"final_proof":                {"tester", []string{"testing"}, true, true, nil},
	"review":                     {"reviewer", []string{"reviewing"}, true, true, nil},
	"pull_request":               {"publisher", []string{"publishing_pr"}, true, true, nil},
	"ci":                         {"publisher", []string{"waiting_for_ci"}, true, true, nil},
	"publication_reconciliation": {"publisher", []string{"waiting_for_ci"}, true, true, nil},
	"usage_settlement":           {"accountant", evidenceRunningPhases, false, false, nil},
}

func containsString(values []string, value string) bool {
	for _, v := range values {
		if v == value {
			return true
		}
	}
	return false
}

// wellFormedEvidence returns a record of the purpose that satisfies §3.1's field
// rules and the detail members success reads.
func wellFormedEvidence(purpose string) EvidenceRecord {
	rule := evidencePurposeRules[purpose]
	record := EvidenceRecord{
		Purpose:        implementation.EvidencePurpose(purpose),
		ProducerRole:   implementation.EvidenceProducer(rule.producer),
		Result:         implementation.EvidenceResult("pass"),
		ArtifactSHA256: evidenceArtifact,
		Detail:         []byte(`{}`),
	}
	if rule.base {
		record.BaseCommit = controlBase
	}
	if rule.head {
		record.CandidateHead = evidenceHead
	}
	switch purpose {
	case "ci":
		record.Detail = []byte(`{"required_ci":"passed"}`)
	case "usage_settlement":
		record.Detail = []byte(`{"accounting":"known","reserved":0}`)
	}
	return record
}

func evidenceItem(targetType, id, outcome string) implementation.EvidenceItem {
	return implementation.EvidenceItem{
		TargetType: implementation.ItemTargetType(targetType), TargetID: id, Outcome: implementation.ItemOutcome(outcome),
	}
}

// runInPhase admits a run and brings it to running/<phase>. Preparing and planning
// are reached through C1 and C2; later phases are entered by a direct-SQL fixture
// (with its transition record) because their commands arrive in 005d/005f.
func (f *runControlFixture) runInPhase(t *testing.T, key, phase string) (string, int64) {
	t.Helper()
	runID := f.admit(t, key, admissionRequest)
	mustStart(t, f.control, runID, 1)
	if phase == "preparing" {
		return runID, 2
	}
	mustPrepare(t, f.control, runID, 2, controlBase)
	if phase == "planning" {
		return runID, 3
	}
	insertFixtureTransition(t, f.db, runID, 4, [2]string{"running", "planning"}, [2]string{"running", phase})
	execFixture(t, f.db, `UPDATE implementation_run_control SET version = 4, phase = ? WHERE run_id = ?`, phase, runID)
	return runID, 4
}

func mustRecordEvidence(t *testing.T, repo *RunControlRepository, runID string, version int64, record EvidenceRecord) (*RunControl, *RecordedEvidence) {
	t.Helper()
	control, evidence, err := repo.RecordEvidence(admissionContext(t), runID, version, record)
	if err != nil || control == nil || evidence == nil {
		t.Fatalf("record %s evidence: control=%v evidence=%v error=%v", record.Purpose, control != nil, evidence != nil, err)
	}
	return control, evidence
}

// requireEvidenceRejected requires the typed rejection naming field and reason.
func requireEvidenceRejected(t *testing.T, err error, field, reason string) {
	t.Helper()
	var rejected *EvidenceError
	if !errors.As(err, &rejected) || !errors.Is(err, ErrInvalidEvidence) {
		t.Fatalf("want evidence rejection %s %q; got %v", field, reason, err)
	}
	if rejected.Field != field || rejected.Reason != reason {
		t.Fatalf("evidence rejection: got %s %q; want %s %q", rejected.Field, rejected.Reason, field, reason)
	}
}

func sortedItems(items []implementation.EvidenceItem) []implementation.EvidenceItem {
	sorted := append([]implementation.EvidenceItem(nil), items...)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].TargetType != sorted[j].TargetType {
			return sorted[i].TargetType < sorted[j].TargetType
		}
		return sorted[i].TargetID < sorted[j].TargetID
	})
	return sorted
}

// readStoredEvidence reads a run's evidence rows and items with plain SQL. Optional
// text columns must be NULL exactly when the value is empty.
func readStoredEvidence(t *testing.T, db *sql.DB, runID string) []RecordedEvidence {
	t.Helper()
	rows, err := db.QueryContext(admissionContext(t), `SELECT id, run_id, purpose, producer_role, task_id, attempt_id,
		base_commit, candidate_head, result, artifact_sha256, detail, recorded_version
		FROM implementation_evidence WHERE run_id = ? ORDER BY recorded_version`, runID)
	if err != nil {
		t.Fatal(err)
	}
	var out []RecordedEvidence
	for rows.Next() {
		var e RecordedEvidence
		var task, attempt, base, head sql.NullString
		if err := rows.Scan(&e.ID, &e.RunID, &e.Purpose, &e.ProducerRole, &task, &attempt, &base, &head,
			&e.Result, &e.ArtifactSHA256, &e.Detail, &e.RecordedVersion); err != nil {
			t.Fatal(err)
		}
		for _, column := range []sql.NullString{task, attempt, base, head} {
			if column.Valid && column.String == "" {
				t.Fatalf("evidence %s stores an empty string instead of NULL", e.ID)
			}
		}
		e.TaskID, e.AttemptID, e.BaseCommit, e.CandidateHead = task.String, attempt.String, base.String, head.String
		out = append(out, e)
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	for i := range out {
		items, err := db.QueryContext(admissionContext(t), `SELECT target_type, target_id, outcome
			FROM implementation_evidence_items WHERE evidence_id = ? ORDER BY target_type, target_id`, out[i].ID)
		if err != nil {
			t.Fatal(err)
		}
		for items.Next() {
			var item implementation.EvidenceItem
			if err := items.Scan(&item.TargetType, &item.TargetID, &item.Outcome); err != nil {
				t.Fatal(err)
			}
			out[i].Items = append(out[i].Items, item)
		}
		if err := items.Close(); err != nil {
			t.Fatal(err)
		}
	}
	return out
}

type evidenceCounts struct{ Evidence, Items int }

func countEvidence(t *testing.T, db *sql.DB) evidenceCounts {
	t.Helper()
	var c evidenceCounts
	if err := db.QueryRowContext(admissionContext(t), `SELECT (SELECT count(*) FROM implementation_evidence),
		(SELECT count(*) FROM implementation_evidence_items)`).Scan(&c.Evidence, &c.Items); err != nil {
		t.Fatal(err)
	}
	return c
}

// requireNoEvidenceChange asserts that a rejected recording left the control row,
// the transition log and every evidence table exactly as they were.
func requireNoEvidenceChange(t *testing.T, db *sql.DB, runID string, before storedControl, counts evidenceCounts) {
	t.Helper()
	requireUnchanged(t, db, runID, before)
	if after := countEvidence(t, db); after != counts {
		t.Fatalf("rejected recording changed evidence rows: before %+v after %+v", counts, after)
	}
}

// C17 at planning: one evidence row and its items per commit, version +1, one
// transition record, position unchanged, commit IDs stored normalized.
func TestRunEvidenceRecordsPlanningEvidence(t *testing.T) {
	f := newRunControlFixture(t)
	runID := f.admit(t, "key", requestWithExpectedBase(controlBase))
	mustStart(t, f.control, runID, 1)
	planning := mustPrepare(t, f.control, runID, 2, controlBase)
	f.now = f.now.Add(time.Minute)

	spec := wellFormedEvidence("specification")
	spec.BaseCommit = strings.ToUpper(controlBase) // stored lowercase
	spec.Detail = []byte(`{"summary":"fixture","nested":{"k":[1,2]}}`)
	spec.Items = []implementation.EvidenceItem{
		evidenceItem("scope", "S1", "verified"), evidenceItem("decision", "D1", "mismatch"),
		evidenceItem("constraint", "C1", "not_verified"), evidenceItem("check", "S1", "verified"),
	}
	control, recorded := mustRecordEvidence(t, f.control, runID, 3, spec)

	wantControl := *planning
	wantControl.Version = 4
	if !reflect.DeepEqual(control, &wantControl) {
		t.Fatalf("returned snapshot:\n got %+v\nwant %+v", control, &wantControl)
	}
	if loaded := mustLoadControl(t, f.control, runID); !reflect.DeepEqual(loaded, control) {
		t.Fatalf("loaded snapshot differs from command result:\n%+v\n%+v", loaded, control)
	}
	if recorded.ID == "" {
		t.Fatal("evidence has no id")
	}
	normalized := spec
	normalized.BaseCommit = controlBase
	wantEvidence := RecordedEvidence{ID: recorded.ID, RunID: runID, RecordedVersion: 4, EvidenceRecord: normalized}
	returned := *recorded
	returned.Items = sortedItems(returned.Items)
	wantEvidence.Items = sortedItems(wantEvidence.Items)
	if !reflect.DeepEqual(returned, wantEvidence) {
		t.Fatalf("returned evidence:\n got %+v\nwant %+v", returned, wantEvidence)
	}
	if stored := readStoredEvidence(t, f.db, runID); !reflect.DeepEqual(stored, []RecordedEvidence{wantEvidence}) {
		t.Fatalf("stored evidence:\n got %+v\nwant %+v", stored, []RecordedEvidence{wantEvidence})
	}
	at := f.now.UTC().Format(time.RFC3339Nano)
	log := readTransitions(t, f.db, runID)
	wantRecord := storedTransition{4, "RecordEvidence", "evidence_recorded", "running", "planning", "running", "planning",
		sql.NullString{}, sql.NullString{}, `["` + recorded.ID + `"]`, at}
	if len(log) != 3 || log[2] != wantRecord {
		t.Fatalf("transition log: %+v\nwant last %+v", log, wantRecord)
	}
	stored := readStoredControl(t, f.db, runID)
	if stored.Version != 4 || stored.State != "running" || stored.Phase != "planning" || stored.RunState != "running" ||
		stored.UpdatedAt != at || stored.BaseCommit.String != controlBase || stored.SpecStatus != "pending" {
		t.Fatalf("stored control after recording: %+v", stored)
	}

	// A second recording is its own commit: next version, new id, its own record.
	f.now = f.now.Add(time.Minute)
	plan := wellFormedEvidence("plan")
	plan.Result = "fail"
	control, second := mustRecordEvidence(t, f.control, runID, 4, plan)
	if control.Version != 5 || control.Position != controlPosition("running", "planning") || second.RecordedVersion != 5 || second.ID == recorded.ID {
		t.Fatalf("second recording: control=%+v evidence=%+v", control, second)
	}
	if loaded := mustLoadControl(t, f.control, runID); !reflect.DeepEqual(loaded, control) {
		t.Fatalf("loaded snapshot differs from second result:\n%+v\n%+v", loaded, control)
	}
	stored2 := readStoredEvidence(t, f.db, runID)
	if len(stored2) != 2 || !reflect.DeepEqual(stored2[1], *second) || len(stored2[1].Items) != 0 {
		t.Fatalf("stored evidence after second recording: %+v", stored2)
	}
	log = readTransitions(t, f.db, runID)
	if len(log) != 4 || log[3].Version != 5 || log[3].EvidenceIDs != `["`+second.ID+`"]` || log[3].Event != "evidence_recorded" ||
		log[3].FromPhase != "planning" || log[3].ToPhase != "planning" {
		t.Fatalf("second transition record: %+v", log)
	}
	if counts := countEvidence(t, f.db); counts != (evidenceCounts{2, 4}) {
		t.Fatalf("evidence counts: %+v", counts)
	}
}

// §3.1 "Recorded while": every purpose in every running phase. Purposes that need a
// task in that phase are rejected for the missing task (no tasks exist in 005c).
func TestRunEvidencePurposePhases(t *testing.T) {
	f := newRunControlFixture(t)
	purposes := make([]string, 0, len(evidencePurposeRules))
	for purpose := range evidencePurposeRules {
		purposes = append(purposes, purpose)
	}
	sort.Strings(purposes)
	legal := 0
	for _, phase := range evidenceRunningPhases {
		t.Run(phase, func(t *testing.T) {
			runID, version := f.runInPhase(t, "phase-"+phase, phase)
			for _, purpose := range purposes {
				rule := evidencePurposeRules[purpose]
				// In preparing the run has no base yet; C17 checks form, not equality.
				record := wellFormedEvidence(purpose)
				before, counts := readStoredControl(t, f.db, runID), countEvidence(t, f.db)
				control, evidence, err := f.control.RecordEvidence(admissionContext(t), runID, version, record)
				switch {
				case !containsString(rule.phases, phase):
					requireEvidenceRejected(t, err, "purpose", "is not recorded in the run's current phase")
					requireNoEvidenceChange(t, f.db, runID, before, counts)
				case containsString(rule.taskPhases, phase):
					requireEvidenceRejected(t, err, "task_id", "is required")
					requireNoEvidenceChange(t, f.db, runID, before, counts)
				default:
					if err != nil || control.Version != version+1 || control.Position != controlPosition("running", phase) || evidence.RecordedVersion != version+1 {
						t.Fatalf("%s in %s: control=%+v evidence=%+v error=%v", purpose, phase, control, evidence, err)
					}
					version++
					legal++
				}
			}
		})
	}
	// specification, plan (planning) + integration (integrating) + final_proof +
	// review + pull_request + ci + publication_reconciliation + usage_settlement ×8.
	if legal != 2+1+1+1+1+1+1+8 {
		t.Fatalf("legal recordings: %d", legal)
	}
}

// Malformed, missing and forbidden fields are rejected with the exact reason and
// change nothing; each fixture run still records a well-formed record afterwards.
func TestRunEvidenceRejectsMalformedRecords(t *testing.T) {
	f := newRunControlFixture(t)
	type fixtureRun struct {
		id      string
		version int64
		purpose string
	}
	runs := map[string]*fixtureRun{}
	for purpose, phase := range map[string]string{"specification": "planning", "final_proof": "testing", "usage_settlement": "preparing", "ci": "waiting_for_ci"} {
		id, version := f.runInPhase(t, "malformed-"+purpose, phase)
		runs[purpose] = &fixtureRun{id, version, purpose}
	}
	hex64 := strings.Repeat("ab", 32)
	cases := []struct {
		name, purpose string
		mutate        func(*EvidenceRecord)
		field, reason string
	}{
		{"unknown purpose", "specification", func(r *EvidenceRecord) { r.Purpose = "requirements" }, "purpose", "is not a known evidence purpose"},
		{"empty purpose", "specification", func(r *EvidenceRecord) { r.Purpose = "" }, "purpose", "is not a known evidence purpose"},
		{"purpose case", "specification", func(r *EvidenceRecord) { r.Purpose = "Specification" }, "purpose", "is not a known evidence purpose"},
		{"final_proof in planning", "specification", func(r *EvidenceRecord) { *r = wellFormedEvidence("final_proof") }, "purpose", "is not recorded in the run's current phase"},
		{"specification in testing", "final_proof", func(r *EvidenceRecord) { *r = wellFormedEvidence("specification") }, "purpose", "is not recorded in the run's current phase"},
		{"plan in preparing", "usage_settlement", func(r *EvidenceRecord) { *r = wellFormedEvidence("plan") }, "purpose", "is not recorded in the run's current phase"},
		{"final_proof in preparing", "usage_settlement", func(r *EvidenceRecord) { *r = wellFormedEvidence("final_proof") }, "purpose", "is not recorded in the run's current phase"},
		{"producer of another purpose", "specification", func(r *EvidenceRecord) { r.ProducerRole = "tester" }, "producer_role", "is not the producer of this purpose"},
		{"empty producer", "specification", func(r *EvidenceRecord) { r.ProducerRole = "" }, "producer_role", "is not the producer of this purpose"},
		{"producer case", "final_proof", func(r *EvidenceRecord) { r.ProducerRole = "Tester" }, "producer_role", "is not the producer of this purpose"},
		{"unknown producer", "usage_settlement", func(r *EvidenceRecord) { r.ProducerRole = "implementer" }, "producer_role", "is not the producer of this purpose"},
		{"ci by tester", "ci", func(r *EvidenceRecord) { r.ProducerRole = "tester" }, "producer_role", "is not the producer of this purpose"},
		{"task named", "specification", func(r *EvidenceRecord) { r.TaskID = "U1" }, "task_id", "is not allowed"},
		{"blank task named", "final_proof", func(r *EvidenceRecord) { r.TaskID = " " }, "task_id", "is not allowed"},
		{"attempt named", "specification", func(r *EvidenceRecord) { r.AttemptID = "attempt-1" }, "attempt_id", "is not allowed"},
		{"attempt named on usage", "usage_settlement", func(r *EvidenceRecord) { r.AttemptID = "attempt-1" }, "attempt_id", "is not allowed"},
		{"base missing", "specification", func(r *EvidenceRecord) { r.BaseCommit = "" }, "base_commit", "is required"},
		{"base missing on final proof", "final_proof", func(r *EvidenceRecord) { r.BaseCommit = "" }, "base_commit", "is required"},
		{"base short", "specification", func(r *EvidenceRecord) { r.BaseCommit = controlBase[:39] }, "base_commit", "is not a full Git object ID"},
		{"base branch name", "specification", func(r *EvidenceRecord) { r.BaseCommit = "main" }, "base_commit", "is not a full Git object ID"},
		{"base padded", "ci", func(r *EvidenceRecord) { r.BaseCommit = " " + controlBase }, "base_commit", "is not a full Git object ID"},
		{"base 65 hex", "final_proof", func(r *EvidenceRecord) { r.BaseCommit = hex64 + "a" }, "base_commit", "is not a full Git object ID"},
		{"base on usage", "usage_settlement", func(r *EvidenceRecord) { r.BaseCommit = controlBase }, "base_commit", "is not allowed"},
		{"head missing", "final_proof", func(r *EvidenceRecord) { r.CandidateHead = "" }, "candidate_head", "is required"},
		{"head missing on ci", "ci", func(r *EvidenceRecord) { r.CandidateHead = "" }, "candidate_head", "is required"},
		{"head malformed", "final_proof", func(r *EvidenceRecord) { r.CandidateHead = strings.Repeat("g", 40) }, "candidate_head", "is not a full Git object ID"},
		{"head with newline", "ci", func(r *EvidenceRecord) { r.CandidateHead = evidenceHead + "\n" }, "candidate_head", "is not a full Git object ID"},
		{"head on specification", "specification", func(r *EvidenceRecord) { r.CandidateHead = evidenceHead }, "candidate_head", "is not allowed"},
		{"head on usage", "usage_settlement", func(r *EvidenceRecord) { r.CandidateHead = evidenceHead }, "candidate_head", "is not allowed"},
		{"empty result", "specification", func(r *EvidenceRecord) { r.Result = "" }, "result", "is not pass, fail or unavailable"},
		{"result case", "final_proof", func(r *EvidenceRecord) { r.Result = "PASS" }, "result", "is not pass, fail or unavailable"},
		{"result passed", "ci", func(r *EvidenceRecord) { r.Result = "passed" }, "result", "is not pass, fail or unavailable"},
		{"result mismatch", "usage_settlement", func(r *EvidenceRecord) { r.Result = "mismatch" }, "result", "is not pass, fail or unavailable"},
		{"artifact empty", "specification", func(r *EvidenceRecord) { r.ArtifactSHA256 = "" }, "artifact_sha256", "is not sha256: followed by 64 lowercase hex digits"},
		{"artifact bare hex", "specification", func(r *EvidenceRecord) { r.ArtifactSHA256 = hex64 }, "artifact_sha256", "is not sha256: followed by 64 lowercase hex digits"},
		{"artifact 63 hex", "final_proof", func(r *EvidenceRecord) { r.ArtifactSHA256 = "sha256:" + hex64[:63] }, "artifact_sha256", "is not sha256: followed by 64 lowercase hex digits"},
		{"artifact 65 hex", "ci", func(r *EvidenceRecord) { r.ArtifactSHA256 = "sha256:" + hex64 + "a" }, "artifact_sha256", "is not sha256: followed by 64 lowercase hex digits"},
		{"artifact uppercase", "usage_settlement", func(r *EvidenceRecord) { r.ArtifactSHA256 = "sha256:" + strings.ToUpper(hex64) }, "artifact_sha256", "is not sha256: followed by 64 lowercase hex digits"},
		{"artifact prefix case", "specification", func(r *EvidenceRecord) { r.ArtifactSHA256 = "SHA256:" + hex64 }, "artifact_sha256", "is not sha256: followed by 64 lowercase hex digits"},
		{"artifact non-hex", "specification", func(r *EvidenceRecord) { r.ArtifactSHA256 = "sha256:" + strings.Repeat("g", 64) }, "artifact_sha256", "is not sha256: followed by 64 lowercase hex digits"},
		{"artifact other algorithm", "specification", func(r *EvidenceRecord) { r.ArtifactSHA256 = "sha512:" + hex64 }, "artifact_sha256", "is not sha256: followed by 64 lowercase hex digits"},
		{"detail missing", "specification", func(r *EvidenceRecord) { r.Detail = nil }, "detail", "is not one JSON object without repeated members"},
		{"detail array", "specification", func(r *EvidenceRecord) { r.Detail = []byte(`[]`) }, "detail", "is not one JSON object without repeated members"},
		{"detail string", "final_proof", func(r *EvidenceRecord) { r.Detail = []byte(`"x"`) }, "detail", "is not one JSON object without repeated members"},
		{"detail null", "final_proof", func(r *EvidenceRecord) { r.Detail = []byte(`null`) }, "detail", "is not one JSON object without repeated members"},
		{"detail truncated", "specification", func(r *EvidenceRecord) { r.Detail = []byte(`{"a":1`) }, "detail", "is not one JSON object without repeated members"},
		{"detail trailing value", "specification", func(r *EvidenceRecord) { r.Detail = []byte(`{"a":1}{}`) }, "detail", "is not one JSON object without repeated members"},
		{"detail duplicate member", "specification", func(r *EvidenceRecord) { r.Detail = []byte(`{"a":1,"a":1}`) }, "detail", "is not one JSON object without repeated members"},
		{"detail invalid UTF-8", "final_proof", func(r *EvidenceRecord) { r.Detail = []byte("{\"a\":\"\xff\"}") }, "detail", "is not one JSON object without repeated members"},
		{"ci required_ci missing", "ci", func(r *EvidenceRecord) { r.Detail = []byte(`{}`) }, "detail", "has no string member required_ci"},
		{"ci required_ci null", "ci", func(r *EvidenceRecord) { r.Detail = []byte(`{"required_ci":null}`) }, "detail", "has no string member required_ci"},
		{"ci required_ci number", "ci", func(r *EvidenceRecord) { r.Detail = []byte(`{"required_ci":1}`) }, "detail", "has no string member required_ci"},
		{"ci required_ci wrong name", "ci", func(r *EvidenceRecord) { r.Detail = []byte(`{"Required_CI":"passed"}`) }, "detail", "has no string member required_ci"},
		{"ci required_ci duplicate", "ci", func(r *EvidenceRecord) { r.Detail = []byte(`{"required_ci":"passed","required_ci":"passed"}`) }, "detail", "is not one JSON object without repeated members"},
		{"usage accounting missing", "usage_settlement", func(r *EvidenceRecord) { r.Detail = []byte(`{"reserved":0}`) }, "detail", "has no string member accounting"},
		{"usage accounting boolean", "usage_settlement", func(r *EvidenceRecord) { r.Detail = []byte(`{"accounting":true,"reserved":0}`) }, "detail", "has no string member accounting"},
		{"usage reserved missing", "usage_settlement", func(r *EvidenceRecord) { r.Detail = []byte(`{"accounting":"known"}`) }, "detail", "has no integer member reserved"},
		{"usage reserved string", "usage_settlement", func(r *EvidenceRecord) { r.Detail = []byte(`{"accounting":"known","reserved":"0"}`) }, "detail", "has no integer member reserved"},
		{"usage reserved fraction", "usage_settlement", func(r *EvidenceRecord) { r.Detail = []byte(`{"accounting":"known","reserved":0.5}`) }, "detail", "has no integer member reserved"},
		{"usage reserved exponent", "usage_settlement", func(r *EvidenceRecord) { r.Detail = []byte(`{"accounting":"known","reserved":0e0}`) }, "detail", "has no integer member reserved"},
		{"usage reserved null", "usage_settlement", func(r *EvidenceRecord) { r.Detail = []byte(`{"accounting":"known","reserved":null}`) }, "detail", "has no integer member reserved"},
		{"usage duplicate reserved", "usage_settlement", func(r *EvidenceRecord) { r.Detail = []byte(`{"accounting":"known","reserved":1,"reserved":0}`) }, "detail", "is not one JSON object without repeated members"},
		{"item unknown target type", "specification", func(r *EvidenceRecord) {
			r.Items = []implementation.EvidenceItem{evidenceItem("acceptance", "A1", "verified")}
		}, "items", "name an unknown target type"},
		{"item empty target type", "final_proof", func(r *EvidenceRecord) { r.Items = []implementation.EvidenceItem{evidenceItem("", "S1", "verified")} }, "items", "name an unknown target type"},
		{"item target type case", "final_proof", func(r *EvidenceRecord) {
			r.Items = []implementation.EvidenceItem{evidenceItem("Scope", "S1", "verified")}
		}, "items", "name an unknown target type"},
		{"item unknown outcome", "specification", func(r *EvidenceRecord) { r.Items = []implementation.EvidenceItem{evidenceItem("scope", "S1", "pass")} }, "items", "name an unknown outcome"},
		{"item empty outcome", "final_proof", func(r *EvidenceRecord) { r.Items = []implementation.EvidenceItem{evidenceItem("check", "C1", "")} }, "items", "name an unknown outcome"},
		{"item outcome case", "final_proof", func(r *EvidenceRecord) {
			r.Items = []implementation.EvidenceItem{evidenceItem("check", "C1", "VERIFIED")}
		}, "items", "name an unknown outcome"},
		{"item blank target", "specification", func(r *EvidenceRecord) {
			r.Items = []implementation.EvidenceItem{evidenceItem("scope", "", "verified")}
		}, "items", "name a blank target id"},
		{"item repeated", "final_proof", func(r *EvidenceRecord) {
			r.Items = []implementation.EvidenceItem{evidenceItem("scope", "S1", "verified"), evidenceItem("check", "S1", "verified"), evidenceItem("scope", "S1", "mismatch")}
		}, "items", "repeat a target"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			run := runs[tc.purpose]
			record := wellFormedEvidence(tc.purpose)
			tc.mutate(&record)
			before, counts := readStoredControl(t, f.db, run.id), countEvidence(t, f.db)
			control, evidence, err := f.control.RecordEvidence(admissionContext(t), run.id, run.version, record)
			if control != nil || evidence != nil {
				t.Fatalf("rejected recording returned a result: control=%+v evidence=%+v", control, evidence)
			}
			requireEvidenceRejected(t, err, tc.field, tc.reason)
			requireNoEvidenceChange(t, f.db, run.id, before, counts)
		})
	}
	for _, run := range runs {
		mustRecordEvidence(t, f.control, run.id, run.version, wellFormedEvidence(run.purpose))
	}
}

// Well-formed values that success later refuses are still recordable facts: C17
// checks shape, not the outcome or equality with the run's base and head.
func TestRunEvidenceAcceptsWellFormedVariants(t *testing.T) {
	f := newRunControlFixture(t)
	variants := []struct {
		name, phase, purpose string
		mutate               func(*EvidenceRecord)
		check                func(t *testing.T, stored RecordedEvidence)
	}{
		{"failing specification on another base", "planning", "specification", func(r *EvidenceRecord) {
			r.Result, r.BaseCommit = "fail", controlOtherBase
		}, nil},
		{"unavailable plan with 64-hex uppercase base", "planning", "plan", func(r *EvidenceRecord) {
			r.Result, r.BaseCommit = "unavailable", strings.Repeat("AB", 32)
		}, func(t *testing.T, stored RecordedEvidence) {
			if stored.BaseCommit != strings.Repeat("ab", 32) {
				t.Fatalf("base not normalized: %q", stored.BaseCommit)
			}
		}},
		{"uppercase head and base", "testing", "final_proof", func(r *EvidenceRecord) {
			r.BaseCommit, r.CandidateHead = strings.ToUpper(controlOtherBase), strings.ToUpper(evidenceHead)
		}, func(t *testing.T, stored RecordedEvidence) {
			if stored.BaseCommit != controlOtherBase || stored.CandidateHead != evidenceHead {
				t.Fatalf("commit IDs not normalized: %q %q", stored.BaseCommit, stored.CandidateHead)
			}
		}},
		{"ci outside the allowed required_ci set", "waiting_for_ci", "ci", func(r *EvidenceRecord) {
			r.Detail = []byte(`{"required_ci":"failed","run_url":"https://ci.example/1"}`)
		}, nil},
		{"ci empty required_ci", "waiting_for_ci", "ci", func(r *EvidenceRecord) { r.Detail = []byte(`{"required_ci":""}`) }, nil},
		{"unknown accounting and reserved amount", "implementing", "usage_settlement", func(r *EvidenceRecord) {
			r.Detail = []byte(`{"accounting":"unknown","reserved":250,"extra":{"x":1}}`)
		}, nil},
		{"pull request detail with extra members", "publishing_pr", "pull_request", func(r *EvidenceRecord) {
			r.Detail = []byte(` {"pr_url":"https://example.test/pr/1","handed_off_at":"2026-11-28T00:00:00Z"} `)
		}, nil},
		{"empty items", "waiting_for_ci", "publication_reconciliation", func(r *EvidenceRecord) { r.Items = []implementation.EvidenceItem{} }, nil},
		{"same id across target types", "reviewing", "review", func(r *EvidenceRecord) {
			r.Items = []implementation.EvidenceItem{evidenceItem("scope", "X", "verified"), evidenceItem("decision", "X", "mismatch"),
				evidenceItem("constraint", "X", "not_verified"), evidenceItem("check", "X", "verified")}
		}, func(t *testing.T, stored RecordedEvidence) {
			if len(stored.Items) != 4 {
				t.Fatalf("items: %+v", stored.Items)
			}
		}},
		{"run-level integration", "integrating", "integration", nil, nil},
	}
	for _, v := range variants {
		t.Run(v.name, func(t *testing.T) {
			runID, version := f.runInPhase(t, "variant-"+v.name, v.phase)
			record := wellFormedEvidence(v.purpose)
			if v.mutate != nil {
				v.mutate(&record)
			}
			_, recorded := mustRecordEvidence(t, f.control, runID, version, record)
			stored := readStoredEvidence(t, f.db, runID)
			returned := *recorded
			returned.Items = sortedItems(returned.Items) // nil when empty, as read back
			if len(stored) != 1 || !reflect.DeepEqual(stored[0], returned) {
				t.Fatalf("stored differs from returned:\n%+v\n%+v", stored[0], returned)
			}
			if string(stored[0].Detail) != string(record.Detail) {
				t.Fatalf("detail not stored verbatim: %q", stored[0].Detail)
			}
			if v.check != nil {
				v.check(t, stored[0])
			}
		})
	}
}

// Recording needs a running run: queued is illegal, terminal is terminal, and the
// position guard answers before any field is looked at.
func TestRunEvidenceRequiresRunningRun(t *testing.T) {
	f := newRunControlFixture(t)
	garbage := EvidenceRecord{Purpose: "nonsense", ProducerRole: "nobody", TaskID: "U1"}

	queued := f.admit(t, "queued", admissionRequest)
	before, counts := readStoredControl(t, f.db, queued), countEvidence(t, f.db)
	for _, record := range []EvidenceRecord{wellFormedEvidence("usage_settlement"), garbage} {
		control, evidence, err := f.control.RecordEvidence(admissionContext(t), queued, 1, record)
		if control != nil || evidence != nil || !errors.Is(err, implementation.ErrIllegalTransition) {
			t.Fatalf("queued run: control=%v evidence=%v error=%v", control != nil, evidence != nil, err)
		}
	}
	requireNoEvidenceChange(t, f.db, queued, before, counts)

	for code, mapping := range controlStopCodes {
		t.Run(code, func(t *testing.T) {
			runID, version := f.runInPhase(t, "terminal-"+code, "planning")
			mustRecordEvidence(t, f.control, runID, version, wellFormedEvidence("specification"))
			mustStop(t, f.control, runID, version+1, mapping[0], code, "stopped")
			before, counts := readStoredControl(t, f.db, runID), countEvidence(t, f.db)
			for _, record := range []EvidenceRecord{wellFormedEvidence("plan"), wellFormedEvidence("usage_settlement"), garbage} {
				control, evidence, err := f.control.RecordEvidence(admissionContext(t), runID, version+2, record)
				if control != nil || evidence != nil || !errors.Is(err, implementation.ErrTerminal) {
					t.Fatalf("terminal run: control=%v evidence=%v error=%v", control != nil, evidence != nil, err)
				}
			}
			requireNoEvidenceChange(t, f.db, runID, before, counts)
		})
	}
	if _, _, err := f.control.RecordEvidence(admissionContext(t), "missing-run", 1, wellFormedEvidence("plan")); !errors.Is(err, ErrRunNotFound) {
		t.Fatalf("unknown run: %v", err)
	}
}

// G-ver: two handles load version N; the first records; the second is stale.
func TestRunEvidenceStaleVersion(t *testing.T) {
	f := newRunControlFixture(t)
	runID, version := f.runInPhase(t, "key", "planning")
	first := f.repo(t, admissionDB(t, f.path, false))
	second := f.repo(t, admissionDB(t, f.path, false))
	if mustLoadControl(t, first, runID).Version != version || mustLoadControl(t, second, runID).Version != version {
		t.Fatal("both handles must load the same version")
	}
	mustRecordEvidence(t, first, runID, version, wellFormedEvidence("specification"))
	before, counts := readStoredControl(t, f.db, runID), countEvidence(t, f.db)
	for _, stale := range []int64{version, version + 2} {
		control, evidence, err := second.RecordEvidence(admissionContext(t), runID, stale, wellFormedEvidence("plan"))
		if control != nil || evidence != nil || !errors.Is(err, ErrVersionConflict) {
			t.Fatalf("expected version %d: control=%v evidence=%v error=%v", stale, control != nil, evidence != nil, err)
		}
	}
	requireNoEvidenceChange(t, f.db, runID, before, counts)
	if before.Version != version+1 || before.Transitions != int(version) || counts.Evidence != 1 {
		t.Fatalf("after one recording: control=%+v counts=%+v", before, counts)
	}
	// A recording also makes a stale snapshot of every other command.
	if _, err := second.Stop(admissionContext(t), runID, version, RunStopRequest{Event: "fail", Code: "internal_error", Message: "stale"}); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("stop with the pre-recording version: %v", err)
	}
}

// Concurrent recorders on one run, each on its own handle: exactly one winner.
func TestRunEvidenceConcurrentRecorders(t *testing.T) {
	f := newRunControlFixture(t)
	runID, version := f.runInPhase(t, "key", "planning")
	const contenders = 8
	repos := make([]*RunControlRepository, contenders)
	for i := range repos {
		repos[i] = f.repo(t, admissionDB(t, f.path, false))
	}
	errs := make([]error, contenders)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range repos {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			<-start
			purpose := "specification"
			if i%2 == 1 {
				purpose = "usage_settlement"
			}
			_, _, errs[i] = repos[i].RecordEvidence(ctx, runID, version, wellFormedEvidence(purpose))
		}(i)
	}
	close(start)
	wg.Wait()
	winners := 0
	for i, err := range errs {
		switch {
		case err == nil:
			winners++
		case !errors.Is(err, ErrVersionConflict):
			t.Fatalf("contender %d: unexpected error %v", i, err)
		}
	}
	stored := readStoredControl(t, f.db, runID)
	if winners != 1 || stored.Version != version+1 || stored.Transitions != int(version) || countEvidence(t, f.db).Evidence != 1 {
		t.Fatalf("winners=%d control=%+v counts=%+v", winners, stored, countEvidence(t, f.db))
	}
}

// G-time (D12): past the stored deadline recording is refused; Stop still works.
func TestRunEvidenceDeadline(t *testing.T) {
	f := newRunControlFixture(t)
	deadline := admissionTime().Add(time.Hour)
	runID, version := f.runInPhase(t, "key", "planning")
	f.now = deadline.Add(time.Nanosecond)
	before, counts := readStoredControl(t, f.db, runID), countEvidence(t, f.db)
	for _, purpose := range []string{"specification", "usage_settlement"} {
		if _, _, err := f.control.RecordEvidence(admissionContext(t), runID, version, wellFormedEvidence(purpose)); !errors.Is(err, ErrRunDeadlinePassed) {
			t.Fatalf("%s past deadline: %v", purpose, err)
		}
	}
	requireNoEvidenceChange(t, f.db, runID, before, counts)
	f.now = deadline // At the deadline the clock is not yet past it.
	control, _ := mustRecordEvidence(t, f.control, runID, version, wellFormedEvidence("specification"))
	f.now = deadline.Add(time.Hour)
	mustStop(t, f.control, runID, control.Version, "block", "requirements_incomplete", "late")
}

// Evidence and items are immutable and append-only, and a terminal run takes no
// evidence even through direct SQL (T3, T5).
func TestRunEvidenceIsImmutable(t *testing.T) {
	const (
		evidenceAppendOnly = "run evidence is append-only"
		itemsAppendOnly    = "run evidence items are append-only"
		terminalRun        = "terminal run takes no evidence"
	)
	f := newRunControlFixture(t)
	runID, version := f.runInPhase(t, "key", "planning")
	record := wellFormedEvidence("specification")
	record.Items = []implementation.EvidenceItem{evidenceItem("scope", "S1", "verified")}
	_, recorded := mustRecordEvidence(t, f.control, runID, version, record)
	before, counts := readStoredControl(t, f.db, runID), countEvidence(t, f.db)
	storedBefore := readStoredEvidence(t, f.db, runID)

	execAborts(t, f.db, evidenceAppendOnly, `UPDATE implementation_evidence SET result = 'fail' WHERE id = ?`, recorded.ID)
	execAborts(t, f.db, evidenceAppendOnly, `UPDATE implementation_evidence SET recorded_version = recorded_version + 10 WHERE id = ?`, recorded.ID)
	execAborts(t, f.db, evidenceAppendOnly, `DELETE FROM implementation_evidence WHERE id = ?`, recorded.ID)
	execAborts(t, f.db, itemsAppendOnly, `UPDATE implementation_evidence_items SET outcome = 'mismatch' WHERE evidence_id = ?`, recorded.ID)
	execAborts(t, f.db, itemsAppendOnly, `DELETE FROM implementation_evidence_items WHERE evidence_id = ?`, recorded.ID)
	requireNoEvidenceChange(t, f.db, runID, before, counts)
	if after := readStoredEvidence(t, f.db, runID); !reflect.DeepEqual(after, storedBefore) {
		t.Fatalf("evidence changed:\n%+v\n%+v", storedBefore, after)
	}

	insertEvidence := `INSERT INTO implementation_evidence (id, run_id, purpose, producer_role, base_commit, result,
		artifact_sha256, detail, recorded_version) VALUES (?, ?, 'plan', 'planner', ?, 'pass', ?, '{}', ?)`
	insertItem := `INSERT INTO implementation_evidence_items (evidence_id, target_type, target_id, outcome) VALUES (?, 'scope', 'S9', 'verified')`
	// Control: on a running run the same direct inserts pass T3, so the aborts below
	// are caused by terminality (bypassing C17 on a running run is a fixture here).
	other, _ := f.runInPhase(t, "running-control", "planning")
	execFixture(t, f.db, insertEvidence, "fixture-running", other, controlBase, evidenceArtifact, 99)
	execFixture(t, f.db, insertItem, "fixture-running")

	mustStop(t, f.control, runID, version+1, "block", "out_of_scope", "stopped")
	before, counts = readStoredControl(t, f.db, runID), countEvidence(t, f.db)
	execAborts(t, f.db, terminalRun, insertEvidence, "fixture-terminal", runID, controlBase, evidenceArtifact, 99)
	execAborts(t, f.db, terminalRun, insertItem, recorded.ID)
	requireNoEvidenceChange(t, f.db, runID, before, counts)
}

// G-atomic: a native COMMIT failure leaves no evidence, items, transition or
// version change, and discards the connection.
func TestRunEvidenceCommitFailureDiscardsConnection(t *testing.T) {
	f := newRunControlFixture(t)
	runID, version := f.runInPhase(t, "key", "planning")
	f.db.SetMaxOpenConns(1)
	independent := admissionDB(t, f.path, false)
	before, counts := readStoredControl(t, independent, runID), countEvidence(t, independent)
	execFixture(t, f.db, `CREATE TABLE evidence_commit_parent(id INTEGER PRIMARY KEY);
CREATE TABLE evidence_commit_probe(ref INTEGER REFERENCES evidence_commit_parent(id) DEFERRABLE INITIALLY DEFERRED);
CREATE TRIGGER evidence_commit_failure AFTER INSERT ON implementation_evidence_items BEGIN INSERT INTO evidence_commit_probe VALUES (123); END;`)
	record := wellFormedEvidence("specification")
	record.Items = []implementation.EvidenceItem{evidenceItem("scope", "S1", "verified"), evidenceItem("check", "C1", "mismatch")}
	control, evidence, err := f.control.RecordEvidence(admissionContext(t), runID, version, record)
	if control != nil || evidence != nil || err == nil || !strings.Contains(err.Error(), "commit ") {
		t.Fatalf("native commit failure: control=%v evidence=%v error=%v", control != nil, evidence != nil, err)
	}
	requireNoEvidenceChange(t, independent, runID, before, counts)
	var probes int
	if err := independent.QueryRow(`SELECT count(*) FROM evidence_commit_probe`).Scan(&probes); err != nil || probes != 0 {
		t.Fatalf("probe rows survived: %d %v", probes, err)
	}
	if _, err := independent.Exec(`DROP TRIGGER evidence_commit_failure`); err != nil {
		t.Fatal("writer lock leaked after failed commit:", err)
	}
	if control, _ := mustRecordEvidence(t, f.control, runID, version, record); control.Version != version+1 {
		t.Fatal("native transaction retained after failed commit")
	}
	if counts := countEvidence(t, independent); counts != (evidenceCounts{1, 2}) {
		t.Fatalf("evidence after retry: %+v", counts)
	}
}

// A database migrated before 006 keeps working; 006 is additive and re-runnable.
func TestRunEvidencePreMigrationDatabase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pre-006.db")
	db := admissionDB(t, path, false)
	for _, file := range migrationFiles(t) {
		if filepath.Base(file) >= "006" {
			continue
		}
		content, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		execFixture(t, db, string(content))
	}
	var tables int
	if err := db.QueryRow(`SELECT count(*) FROM sqlite_master WHERE name LIKE 'implementation_evidence%' OR name = 'implementation_binding_items'`).Scan(&tables); err != nil || tables != 0 {
		t.Fatalf("fixture is not a pre-006 schema: tables=%d err=%v", tables, err)
	}
	now := admissionTime()
	profiles := profileRegistry(t, db, profileConfig("revision-1"))
	publishProfile(t, profiles, admissionPolicy())
	runID := profileAdmit(t, profiles, "key", []byte(admissionRequest)).Receipt.RunID
	repo, err := NewRunControlRepository(db, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	mustStart(t, repo, runID, 1)
	mustPrepare(t, repo, runID, 2, controlBase)
	before := readStoredControl(t, db, runID)
	if _, _, err := repo.RecordEvidence(admissionContext(t), runID, 3, wellFormedEvidence("specification")); err == nil {
		t.Fatal("recording succeeded without the evidence tables")
	}
	requireUnchanged(t, db, runID, before)

	var schema []string
	for i := range 2 {
		if err := RunMigrations(admissionContext(t), db, "../../migrations"); err != nil {
			t.Fatal(err)
		}
		requireUnchanged(t, db, runID, before)
		if i == 1 && !reflect.DeepEqual(schema, schemaObjects(t, db)) {
			t.Fatal("re-running migrations changed the schema")
		}
		schema = schemaObjects(t, db)
	}
	for _, table := range []string{"implementation_binding_items", "implementation_evidence", "implementation_evidence_items"} {
		if !strings.Contains(strings.Join(schema, "\n"), "table "+table+" ") {
			t.Fatalf("migration 006 did not create %s", table)
		}
	}
	_, recorded := mustRecordEvidence(t, repo, runID, 3, wellFormedEvidence("specification"))
	stored := readStoredEvidence(t, db, runID)
	if err := RunMigrations(admissionContext(t), db, "../../migrations"); err != nil {
		t.Fatal(err)
	}
	if after := readStoredEvidence(t, db, runID); !reflect.DeepEqual(after, stored) || len(after) != 1 || after[0].ID != recorded.ID {
		t.Fatalf("re-running migrations changed evidence: %+v", after)
	}
	if got := readStoredControl(t, db, runID); got.Version != 4 || got.Phase != "planning" || got.Transitions != 3 {
		t.Fatalf("re-running migrations changed the run: %+v", got)
	}
	if !reflect.DeepEqual(schema, schemaObjects(t, db)) {
		t.Fatal("schema changed after recording and re-running migrations")
	}
}
