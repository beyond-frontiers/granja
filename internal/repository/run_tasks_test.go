package repository

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"granja/internal/implementation"
)

const (
	candidateX = "a1b2c3d4e5f60718293a4b5c6d7e8f9012345678"
	candidateY = "b2c3d4e5f60718293a4b5c6d7e8f9012345678a1"
	candidateZ = "c3d4e5f60718293a4b5c6d7e8f9012345678a1b2"
)

// taskBrief has scope S1, S2, decision D1, constraint N1 and checks C1, C2.
const taskBrief = `"input":{"kind":"brief","brief":{"goal":"Add a health endpoint",
"scope":[{"id":"S1","text":"Add GET /healthz"},{"id":"S2","text":"Report the build version"}],
"constraints":[{"id":"N1","text":"Preserve existing routes"}],
"decisions":[{"id":"D1","text":"Return JSON"}],
"acceptance":[{"id":"AC1","scope_ids":["S1","S2"],"decision_ids":["D1"],"constraint_ids":["N1"],"given":"A client","when":"It requests /healthz","then":"Health returns 200 JSON","verification":"api"}],
"checks":[{"id":"C1","command":"go test ./...","cwd":".","source":{"path":"go.mod"},"timeout_seconds":60,"acceptance_ids":["AC1"]},
{"id":"C2","command":"go vet ./...","cwd":".","source":{"path":"go.mod"},"timeout_seconds":60,"acceptance_ids":["AC1"]}]}}`

// taskPlan is written as a client would: struct member order and whitespace.
// U2 depends on U1; U3 is independent and has no checks.
const taskPlan = `{"units":[
 {"id":"U1","title":"Add the route","scope_ids":["S1"],"depends_on":[],"acceptance_ids":["AC1"],"check_ids":["C1"],"likely_files":["internal/api/router.go"]},
 {"id":"U2","title":"Report the version","scope_ids":["S2"],"depends_on":["U1"],"acceptance_ids":[],"check_ids":["C2"],"likely_files":[]},
 {"id":"U3","title":"Tidy the handler","scope_ids":["S1"],"depends_on":[],"acceptance_ids":[],"check_ids":[],"likely_files":[]}],
 "final_acceptance":{"acceptance_ids":["AC1"],"check_ids":["C1","C2"]}}`

// taskPlanCanonical is taskPlan in RFC 8785 form, written by hand.
const taskPlanCanonical = `{"final_acceptance":{"acceptance_ids":["AC1"],"check_ids":["C1","C2"]},"units":[` +
	`{"acceptance_ids":["AC1"],"check_ids":["C1"],"depends_on":[],"id":"U1","likely_files":["internal/api/router.go"],"scope_ids":["S1"],"title":"Add the route"},` +
	`{"acceptance_ids":[],"check_ids":["C2"],"depends_on":["U1"],"id":"U2","likely_files":[],"scope_ids":["S2"],"title":"Report the version"},` +
	`{"acceptance_ids":[],"check_ids":[],"depends_on":[],"id":"U3","likely_files":[],"scope_ids":["S1"],"title":"Tidy the handler"}]}`

// otherPlanCanonical is a different valid plan for the same brief, in RFC 8785 form.
const otherPlanCanonical = `{"final_acceptance":{"acceptance_ids":["AC1"],"check_ids":["C1","C2"]},"units":[` +
	`{"acceptance_ids":["AC1"],"check_ids":["C1","C2"],"depends_on":[],"id":"P1","likely_files":[],"scope_ids":["S1","S2"],"title":"Do everything"}]}`

func taskRequest(plan, limits string) string {
	body := `{"api_version":"granja/v1","target":{"project_id":"project"},` + taskBrief
	if limits != "" {
		body += `,"limits":` + limits
	}
	if plan != "" {
		body += `,"plan":` + plan
	}
	return body + "}"
}

func digestOf(canonical string) string {
	sum := sha256.Sum256([]byte(canonical))
	return "sha256:" + hex.EncodeToString(sum[:])
}

func specificationEvidence() EvidenceRecord { return wellFormedEvidence("specification") }

func planEvidence(detail, artifact string) EvidenceRecord {
	record := wellFormedEvidence("plan")
	record.Detail, record.ArtifactSHA256 = []byte(detail), artifact
	return record
}

func taskCheckEvidence(task, head, result string, checks ...string) EvidenceRecord {
	record := wellFormedEvidence("task_check")
	record.TaskID, record.CandidateHead, record.Result = task, head, implementation.EvidenceResult(result)
	for _, check := range checks {
		record.Items = append(record.Items, evidenceItem("check", check, "verified"))
	}
	return record
}

func integrationEvidence(task, head, result string) EvidenceRecord {
	record := wellFormedEvidence("integration")
	record.TaskID, record.CandidateHead, record.Result = task, head, implementation.EvidenceResult(result)
	return record
}

// taskRun drives one admitted run through the repository and tracks its version.
// Every successful command's returned snapshot must equal Load.
type taskRun struct {
	f       *runControlFixture
	repo    *RunControlRepository
	id      string
	version int64
}

func (f *runControlFixture) planningRun(t *testing.T, key, request string) *taskRun {
	t.Helper()
	run := &taskRun{f: f, repo: f.control, id: f.admit(t, key, request)}
	run.version = mustStart(t, f.control, run.id, 1).Version
	run.version = mustPrepare(t, f.control, run.id, run.version, controlBase).Version
	return run
}

// implementingRun brings a supplied-plan run (taskPlan) to running/implementing.
func (f *runControlFixture) implementingRun(t *testing.T, key, limits string) *taskRun {
	t.Helper()
	run := f.planningRun(t, key, taskRequest(taskPlan, limits))
	spec := run.record(t, specificationEvidence())
	plan := run.record(t, planEvidence(`{}`, digestOf(taskPlanCanonical)))
	run.acceptPlanning(t, spec.ID, plan.ID)
	return run
}

func (r *taskRun) accept(t *testing.T, control *RunControl, err error, what string) {
	t.Helper()
	if err != nil || control == nil {
		t.Fatalf("%s: present=%v error=%v", what, control != nil, err)
	}
	if control.Version != r.version+1 {
		t.Fatalf("%s: version %d after %d", what, control.Version, r.version)
	}
	if loaded := mustLoadControl(t, r.repo, r.id); !reflect.DeepEqual(loaded, control) {
		t.Fatalf("%s: returned snapshot differs from Load:\n%+v\n%+v", what, control, loaded)
	}
	r.version = control.Version
}

func (r *taskRun) record(t *testing.T, record EvidenceRecord) *RecordedEvidence {
	t.Helper()
	control, evidence, err := r.repo.RecordEvidence(admissionContext(t), r.id, r.version, record)
	r.accept(t, control, err, "record "+string(record.Purpose))
	return evidence
}

func (r *taskRun) acceptPlanning(t *testing.T, specID, planID string) *RunControl {
	t.Helper()
	control, err := r.repo.AcceptPlanning(admissionContext(t), r.id, r.version, specID, planID)
	r.accept(t, control, err, "accept planning")
	return control
}

func (r *taskRun) begin(t *testing.T, task string) *RunAttempt {
	t.Helper()
	control, attempt, err := r.repo.BeginTask(admissionContext(t), r.id, r.version, task)
	r.accept(t, control, err, "begin "+task)
	if attempt == nil || attempt.TaskID != task || attempt.Ordinal != 1 || attempt.ID == "" {
		t.Fatalf("begin %s attempt: %+v", task, attempt)
	}
	return attempt
}

func (r *taskRun) report(t *testing.T, attemptID, commit string) *RunControl {
	t.Helper()
	control, err := r.repo.ReportAttempt(admissionContext(t), r.id, r.version, attemptID, commit)
	r.accept(t, control, err, "report")
	return control
}

func (r *taskRun) fail(t *testing.T, attemptID string, cause AttemptEndCause) (*RunControl, *RunAttempt) {
	t.Helper()
	control, successor, err := r.repo.FailAttempt(admissionContext(t), r.id, r.version, attemptID, cause)
	r.accept(t, control, err, "fail attempt")
	return control, successor
}

func (r *taskRun) acceptCheck(t *testing.T, task, evidenceID string) *RunControl {
	t.Helper()
	control, err := r.repo.AcceptTaskCheck(admissionContext(t), r.id, r.version, task, evidenceID)
	r.accept(t, control, err, "accept task check")
	return control
}

func (r *taskRun) rejectCheck(t *testing.T, task, evidenceID string) (*RunControl, *RunAttempt) {
	t.Helper()
	control, successor, err := r.repo.RejectTaskCheck(admissionContext(t), r.id, r.version, task, evidenceID)
	r.accept(t, control, err, "reject task check")
	return control, successor
}

func (r *taskRun) acceptIntegration(t *testing.T, task, evidenceID string) *RunControl {
	t.Helper()
	control, err := r.repo.AcceptIntegration(admissionContext(t), r.id, r.version, task, evidenceID)
	r.accept(t, control, err, "accept integration")
	return control
}

func (r *taskRun) stop(t *testing.T, stop RunStopRequest) *RunControl {
	t.Helper()
	control, err := r.repo.Stop(admissionContext(t), r.id, r.version, stop)
	r.accept(t, control, err, "stop")
	return control
}

// finish takes a begun task through report, task check and integration to done.
func (r *taskRun) finish(t *testing.T, task string, attempt *RunAttempt, commit string, checks ...string) {
	t.Helper()
	r.report(t, attempt.ID, commit)
	r.acceptCheck(t, task, r.record(t, taskCheckEvidence(task, commit, "pass", checks...)).ID)
	r.acceptIntegration(t, task, r.record(t, integrationEvidence(task, commit, "pass")).ID)
}

type storedTask struct {
	TaskID, Title       string
	Position            int64
	DependsOn, CheckIDs string
	State               string
}

type storedAttempt struct {
	ID, TaskID, Role          string
	Ordinal                   int64
	State                     string
	CandidateCommit, EndCause sql.NullString
	StartedVersion            int64
	EndedVersion              sql.NullInt64
}

func readStoredTasks(t *testing.T, db *sql.DB, runID string) []storedTask {
	t.Helper()
	rows, err := db.QueryContext(admissionContext(t), `SELECT task_id, title, position, depends_on, check_ids, state
		FROM implementation_tasks WHERE run_id = ? ORDER BY position`, runID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []storedTask
	for rows.Next() {
		var task storedTask
		if err := rows.Scan(&task.TaskID, &task.Title, &task.Position, &task.DependsOn, &task.CheckIDs, &task.State); err != nil {
			t.Fatal(err)
		}
		out = append(out, task)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func readStoredAttempts(t *testing.T, db *sql.DB, runID string) []storedAttempt {
	t.Helper()
	rows, err := db.QueryContext(admissionContext(t), `SELECT id, task_id, role, ordinal, state, candidate_commit, end_cause,
		started_version, ended_version FROM implementation_attempts WHERE run_id = ? ORDER BY task_id, ordinal`, runID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []storedAttempt
	for rows.Next() {
		var a storedAttempt
		if err := rows.Scan(&a.ID, &a.TaskID, &a.Role, &a.Ordinal, &a.State, &a.CandidateCommit, &a.EndCause,
			&a.StartedVersion, &a.EndedVersion); err != nil {
			t.Fatal(err)
		}
		out = append(out, a)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func storedAttemptByID(t *testing.T, db *sql.DB, runID, id string) storedAttempt {
	t.Helper()
	for _, attempt := range readStoredAttempts(t, db, runID) {
		if attempt.ID == id {
			return attempt
		}
	}
	t.Fatalf("attempt %s not stored", id)
	return storedAttempt{}
}

func storedTaskState(t *testing.T, db *sql.DB, runID, task string) string {
	t.Helper()
	for _, stored := range readStoredTasks(t, db, runID) {
		if stored.TaskID == task {
			return stored.State
		}
	}
	t.Fatalf("task %s not stored", task)
	return ""
}

func readBindingItems(t *testing.T, db *sql.DB, runID string) []string {
	t.Helper()
	rows, err := db.QueryContext(admissionContext(t), `SELECT target_type || ':' || target_id FROM implementation_binding_items
		WHERE run_id = ? ORDER BY target_type, target_id`, runID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var item string
		if err := rows.Scan(&item); err != nil {
			t.Fatal(err)
		}
		out = append(out, item)
	}
	return out
}

// runSnapshot is everything a rejected task or attempt command must leave as it was.
type runSnapshot struct {
	Control  storedControl
	Tasks    []storedTask
	Attempts []storedAttempt
	Items    []string
	Evidence evidenceCounts
}

func snapshotRun(t *testing.T, db *sql.DB, runID string) runSnapshot {
	t.Helper()
	return runSnapshot{readStoredControl(t, db, runID), readStoredTasks(t, db, runID), readStoredAttempts(t, db, runID),
		readBindingItems(t, db, runID), countEvidence(t, db)}
}

func requireRunUnchanged(t *testing.T, db *sql.DB, runID string, before runSnapshot) {
	t.Helper()
	if after := snapshotRun(t, db, runID); !reflect.DeepEqual(after, before) {
		t.Fatalf("rejected command changed stored state:\nbefore %+v\nafter  %+v", before, after)
	}
}

// requireRejected requires err to match want (errors.Is) and mention reason, and
// the run to be unchanged.
func (r *taskRun) requireRejected(t *testing.T, before runSnapshot, err error, want error, reason string) {
	t.Helper()
	if !errors.Is(err, want) || !strings.Contains(errString(err), reason) {
		t.Fatalf("want %v (%q); got %v", want, reason, err)
	}
	requireRunUnchanged(t, r.f.db, r.id, before)
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func lastTransition(t *testing.T, db *sql.DB, runID string) storedTransition {
	t.Helper()
	transitions := readTransitions(t, db, runID)
	return transitions[len(transitions)-1]
}

func nullText(value string) sql.NullString { return sql.NullString{String: value, Valid: value != ""} }

func requireTransition(t *testing.T, got storedTransition, command, event, from, to, task, attempt string, evidence ...string) {
	t.Helper()
	ids, _ := json.Marshal(append([]string{}, evidence...))
	want := storedTransition{Version: got.Version, Command: command, Event: event,
		FromState: strings.Split(from, "/")[0], FromPhase: strings.Split(from, "/")[1],
		ToState: strings.Split(to, "/")[0], ToPhase: strings.Split(to, "/")[1],
		TaskID: nullText(task), AttemptID: nullText(attempt), EvidenceIDs: string(ids), At: got.At}
	if got != want {
		t.Fatalf("transition:\n got %+v\nwant %+v", got, want)
	}
}

// requireNoWriteAuthority requires that no attempt of the run is active or reported.
func requireNoWriteAuthority(t *testing.T, db *sql.DB, runID string) {
	t.Helper()
	for _, attempt := range readStoredAttempts(t, db, runID) {
		if attempt.State == "active" || attempt.State == "reported" {
			t.Fatalf("terminal run keeps a %s attempt: %+v", attempt.State, attempt)
		}
	}
}

// C3 with a supplied plan: tasks from the stored request, binding items from the
// stored brief, spec ready, plan_origin supplied, one transition naming both rows.
func TestRunTaskAcceptPlanningSuppliedPlan(t *testing.T) {
	f := newRunControlFixture(t)
	run := f.planningRun(t, "supplied", taskRequest(taskPlan, ""))
	spec := run.record(t, specificationEvidence())
	plan := run.record(t, planEvidence(`{"note":"the detail is not read for a supplied plan"}`, digestOf(taskPlanCanonical)))
	f.now = f.now.Add(time.Minute)
	control := run.acceptPlanning(t, spec.ID, plan.ID)
	want := &RunControl{RunID: run.id, Version: run.version, Position: controlPosition("running", "implementing"),
		SpecStatus: "ready", PlanOrigin: "supplied", BaseCommit: controlBase}
	if !reflect.DeepEqual(control, want) {
		t.Fatalf("snapshot:\n got %+v\nwant %+v", control, want)
	}
	stored := readStoredControl(t, f.db, run.id)
	if stored.SpecStatus != "ready" || stored.PlanOrigin != "supplied" || stored.Phase != "implementing" {
		t.Fatalf("stored control: %+v", stored)
	}
	wantTasks := []storedTask{
		{"U1", "Add the route", 0, `[]`, `["C1"]`, "pending"},
		{"U2", "Report the version", 1, `["U1"]`, `["C2"]`, "pending"},
		{"U3", "Tidy the handler", 2, `[]`, `[]`, "pending"},
	}
	if tasks := readStoredTasks(t, f.db, run.id); !reflect.DeepEqual(tasks, wantTasks) {
		t.Fatalf("tasks:\n got %+v\nwant %+v", tasks, wantTasks)
	}
	if items := readBindingItems(t, f.db, run.id); !reflect.DeepEqual(items, []string{"constraint:N1", "decision:D1", "scope:S1", "scope:S2"}) {
		t.Fatalf("binding items: %v", items)
	}
	if attempts := readStoredAttempts(t, f.db, run.id); len(attempts) != 0 {
		t.Fatalf("planning created attempts: %+v", attempts)
	}
	tr := lastTransition(t, f.db, run.id)
	requireTransition(t, tr, "AcceptPlanning", "planning_accepted", "running/planning", "running/implementing", "", "", spec.ID, plan.ID)
	if tr.At != f.now.UTC().Format(time.RFC3339Nano) {
		t.Fatalf("transition time %s", tr.At)
	}
}

// C3 without a supplied plan reads the plan from the plan evidence's detail, whose
// canonical digest must be its artifact_sha256.
func TestRunTaskAcceptPlanningGeneratedPlan(t *testing.T) {
	f := newRunControlFixture(t)
	run := f.planningRun(t, "generated", taskRequest("", ""))
	spec := run.record(t, specificationEvidence())
	plan := run.record(t, planEvidence(taskPlan, digestOf(taskPlanCanonical)))
	control := run.acceptPlanning(t, spec.ID, plan.ID)
	if control.PlanOrigin != "generated" || control.SpecStatus != "ready" || control.Position != controlPosition("running", "implementing") {
		t.Fatalf("snapshot: %+v", control)
	}
	tasks := readStoredTasks(t, f.db, run.id)
	if len(tasks) != 3 || tasks[1] != (storedTask{"U2", "Report the version", 1, `["U1"]`, `["C2"]`, "pending"}) {
		t.Fatalf("generated tasks: %+v", tasks)
	}
	if items := readBindingItems(t, f.db, run.id); !reflect.DeepEqual(items, []string{"constraint:N1", "decision:D1", "scope:S1", "scope:S2"}) {
		t.Fatalf("binding items: %v", items)
	}
}

// Every C3 rejection leaves the run, tasks, binding items and evidence unchanged.
func TestRunTaskAcceptPlanningRejects(t *testing.T) {
	f := newRunControlFixture(t)
	other := f.planningRun(t, "other-run", taskRequest("", ""))
	otherSpec := other.record(t, specificationEvidence())
	withPlan, withoutPlan := taskRequest(taskPlan, ""), taskRequest("", "")
	supplied := digestOf(taskPlanCanonical)
	canonicalWith := func(old, replacement string) string { return strings.Replace(otherPlanCanonical, old, replacement, 1) }
	unknownMember := canonicalWith(`"likely_files":[],`, `"likely_files":[],"owner":"planner",`)
	blankTitle := canonicalWith(`"Do everything"`, `" "`)
	noFinalGate := otherPlanCanonical[strings.Index(otherPlanCanonical, `"units"`)-1:]
	noFinalGate = "{" + noFinalGate[1:]
	missingCheck := canonicalWith(`"check_ids":["C1","C2"]},"units"`, `"check_ids":["C1"]},"units"`)
	surrogate := canonicalWith(`"Do everything"`, `"Do \ud800everything"`)
	for _, tt := range []struct {
		name    string
		request string
		setup   func(t *testing.T, run *taskRun) (spec, plan string)
		want    error
		reason  string
	}{
		{"document input", admissionRequest, func(t *testing.T, run *taskRun) (string, string) {
			return run.record(t, specificationEvidence()).ID, run.record(t, planEvidence(otherPlanCanonical, digestOf(otherPlanCanonical))).ID
		}, ErrDocumentInputUnsupported, ""},
		{"supplied plan swapped", withPlan, func(t *testing.T, run *taskRun) (string, string) {
			return run.record(t, specificationEvidence()).ID, run.record(t, planEvidence(`{}`, digestOf(otherPlanCanonical))).ID
		}, ErrPlanDigestMismatch, ""},
		{"generated plan offered although the request supplies one", withPlan, func(t *testing.T, run *taskRun) (string, string) {
			return run.record(t, specificationEvidence()).ID, run.record(t, planEvidence(otherPlanCanonical, digestOf(otherPlanCanonical))).ID
		}, ErrPlanDigestMismatch, ""},
		{"generated detail does not match its artifact", withoutPlan, func(t *testing.T, run *taskRun) (string, string) {
			return run.record(t, specificationEvidence()).ID, run.record(t, planEvidence(taskPlan, digestOf(otherPlanCanonical))).ID
		}, ErrPlanDigestMismatch, ""},
		{"generated detail with an unknown member", withoutPlan, func(t *testing.T, run *taskRun) (string, string) {
			return run.record(t, specificationEvidence()).ID, run.record(t, planEvidence(unknownMember, digestOf(unknownMember))).ID
		}, ErrInvalidGeneratedPlan, "unknown field"},
		{"generated detail with a blank title", withoutPlan, func(t *testing.T, run *taskRun) (string, string) {
			return run.record(t, specificationEvidence()).ID, run.record(t, planEvidence(blankTitle, digestOf(blankTitle))).ID
		}, ErrInvalidGeneratedPlan, "nonblank"},
		{"generated detail without final_acceptance", withoutPlan, func(t *testing.T, run *taskRun) (string, string) {
			return run.record(t, specificationEvidence()).ID, run.record(t, planEvidence(noFinalGate, digestOf(noFinalGate))).ID
		}, ErrInvalidGeneratedPlan, "required field is missing"},
		{"generated plan misses a final check", withoutPlan, func(t *testing.T, run *taskRun) (string, string) {
			return run.record(t, specificationEvidence()).ID, run.record(t, planEvidence(missingCheck, digestOf(missingCheck))).ID
		}, ErrInvalidGeneratedPlan, "final gate"},
		{"generated detail with an unpaired surrogate escape", withoutPlan, func(t *testing.T, run *taskRun) (string, string) {
			return run.record(t, specificationEvidence()).ID, run.record(t, planEvidence(surrogate, digestOf(surrogate))).ID
		}, ErrInvalidGeneratedPlan, "valid JSON"},
		{"generated detail with invalid UTF-8 (direct-SQL fixture row; C17 refuses it)", withoutPlan, func(t *testing.T, run *taskRun) (string, string) {
			spec := run.record(t, specificationEvidence()).ID
			invalid := canonicalWith(`"Do everything"`, "\"Do \xffeverything\"")
			execFixture(t, f.db, `INSERT INTO implementation_evidence (id, run_id, purpose, producer_role, base_commit, result,
				artifact_sha256, detail, recorded_version) VALUES ('fixture-utf8', ?, 'plan', 'planner', ?, 'pass', ?, ?, ?)`,
				run.id, controlBase, digestOf(invalid), []byte(invalid), run.version+1)
			return spec, "fixture-utf8"
		}, ErrInvalidGeneratedPlan, "valid JSON"},
		{"specification bound to another base", withPlan, func(t *testing.T, run *taskRun) (string, string) {
			record := specificationEvidence()
			record.BaseCommit = controlOtherBase
			return run.record(t, record).ID, run.record(t, planEvidence(`{}`, supplied)).ID
		}, ErrEvidenceNotUsable, "base"},
		{"plan bound to another base", withPlan, func(t *testing.T, run *taskRun) (string, string) {
			record := planEvidence(`{}`, supplied)
			record.BaseCommit = controlOtherBase
			return run.record(t, specificationEvidence()).ID, run.record(t, record).ID
		}, ErrEvidenceNotUsable, "base"},
		{"specification failed", withPlan, func(t *testing.T, run *taskRun) (string, string) {
			record := specificationEvidence()
			record.Result = "fail"
			return run.record(t, record).ID, run.record(t, planEvidence(`{}`, supplied)).ID
		}, ErrEvidenceNotUsable, "result"},
		{"plan unavailable", withPlan, func(t *testing.T, run *taskRun) (string, string) {
			record := planEvidence(`{}`, supplied)
			record.Result = "unavailable"
			return run.record(t, specificationEvidence()).ID, run.record(t, record).ID
		}, ErrEvidenceNotUsable, "result"},
		{"plan P1 pass superseded by plan P2 fail", withPlan, func(t *testing.T, run *taskRun) (string, string) {
			spec := run.record(t, specificationEvidence()).ID
			p1 := run.record(t, planEvidence(`{}`, supplied)).ID
			p2 := planEvidence(`{}`, supplied)
			p2.Result = "fail"
			run.record(t, p2)
			return spec, p1
		}, ErrEvidenceNotUsable, "effective"},
		{"specification pass superseded by a later fail", withPlan, func(t *testing.T, run *taskRun) (string, string) {
			spec := run.record(t, specificationEvidence()).ID
			later := specificationEvidence()
			later.Result = "fail"
			run.record(t, later)
			return spec, run.record(t, planEvidence(`{}`, supplied)).ID
		}, ErrEvidenceNotUsable, "effective"},
		{"specification argument names the plan row", withPlan, func(t *testing.T, run *taskRun) (string, string) {
			plan := run.record(t, planEvidence(`{}`, supplied)).ID
			return plan, plan
		}, ErrEvidenceNotUsable, "purpose"},
		{"unknown evidence", withPlan, func(t *testing.T, run *taskRun) (string, string) {
			return "missing", run.record(t, planEvidence(`{}`, supplied)).ID
		}, ErrEvidenceNotUsable, "not evidence of this run"},
		{"another run's evidence", withPlan, func(t *testing.T, run *taskRun) (string, string) {
			return otherSpec.ID, run.record(t, planEvidence(`{}`, supplied)).ID
		}, ErrEvidenceNotUsable, "not evidence of this run"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			run := f.planningRun(t, "reject-"+tt.name, tt.request)
			spec, plan := tt.setup(t, run)
			before := snapshotRun(t, f.db, run.id)
			control, err := f.control.AcceptPlanning(admissionContext(t), run.id, run.version, spec, plan)
			if control != nil {
				t.Fatal("rejected planning returned a snapshot")
			}
			run.requireRejected(t, before, err, tt.want, tt.reason)
			if stored := readStoredControl(t, f.db, run.id); stored.PlanOrigin != "pending" || stored.SpecStatus != "pending" {
				t.Fatalf("rejected planning set facts: %+v", stored)
			}
		})
	}
}

// Effective evidence is per run: run B's newer failing rows on the same base do
// not supersede run A's passing rows, and run B's own pass rows are superseded.
func TestRunTaskAcceptPlanningIgnoresOtherRuns(t *testing.T) {
	f := newRunControlFixture(t)
	a := f.planningRun(t, "run-a", taskRequest(taskPlan, ""))
	b := f.planningRun(t, "run-b", taskRequest(taskPlan, ""))
	aSpec := a.record(t, specificationEvidence())
	aPlan := a.record(t, planEvidence(`{}`, digestOf(taskPlanCanonical)))
	bSpec := b.record(t, specificationEvidence())
	bPlan := b.record(t, planEvidence(`{}`, digestOf(taskPlanCanonical)))
	for range 3 {
		failing := specificationEvidence()
		failing.Result = "fail"
		b.record(t, failing)
		failingPlan := planEvidence(`{}`, digestOf(taskPlanCanonical))
		failingPlan.Result = "fail"
		b.record(t, failingPlan)
	}
	if b.version <= a.version+2 {
		t.Fatalf("fixture: run B's failing rows (up to version %d) must be newer than run A's (%d)", b.version, a.version)
	}
	if control := a.acceptPlanning(t, aSpec.ID, aPlan.ID); control.SpecStatus != "ready" {
		t.Fatalf("run A: %+v", control)
	}
	before := snapshotRun(t, f.db, b.id)
	_, err := f.control.AcceptPlanning(admissionContext(t), b.id, b.version, bSpec.ID, bPlan.ID)
	b.requireRejected(t, before, err, ErrEvidenceNotUsable, "effective")
}

// C4: a pending task whose prerequisites are done gets attempt #1 as its current attempt.
func TestRunTaskBeginTask(t *testing.T) {
	f := newRunControlFixture(t)
	run := f.implementingRun(t, "begin", "")
	before := snapshotRun(t, f.db, run.id)
	_, attempt, err := f.control.BeginTask(admissionContext(t), run.id, run.version, "U2")
	if attempt != nil {
		t.Fatal("rejected begin returned an attempt")
	}
	run.requireRejected(t, before, err, ErrTaskDependencyNotDone, "")
	_, _, err = f.control.BeginTask(admissionContext(t), run.id, run.version, "U9")
	run.requireRejected(t, before, err, ErrTaskNotFound, "")

	first := run.begin(t, "U1")
	stored := readStoredAttempts(t, f.db, run.id)
	want := []storedAttempt{{ID: first.ID, TaskID: "U1", Role: "implementer", Ordinal: 1, State: "active", StartedVersion: run.version}}
	if !reflect.DeepEqual(stored, want) {
		t.Fatalf("attempts:\n got %+v\nwant %+v", stored, want)
	}
	if storedTaskState(t, f.db, run.id, "U1") != "implementing" || storedTaskState(t, f.db, run.id, "U2") != "pending" {
		t.Fatal("task states after begin")
	}
	requireTransition(t, lastTransition(t, f.db, run.id), "BeginTask", "begin_implementation",
		"running/implementing", "running/implementing", "U1", first.ID)

	before = snapshotRun(t, f.db, run.id)
	_, _, err = f.control.BeginTask(admissionContext(t), run.id, run.version, "U1")
	run.requireRejected(t, before, err, implementation.ErrIllegalTransition, "begin_implementation")
	_, _, err = f.control.BeginTask(admissionContext(t), run.id, run.version, "U2")
	run.requireRejected(t, before, err, ErrTaskDependencyNotDone, "")

	run.finish(t, "U1", first, candidateX, "C1")
	if storedTaskState(t, f.db, run.id, "U1") != "done" {
		t.Fatal("prerequisite not done")
	}
	dependent := run.begin(t, "U2")
	if storedTaskState(t, f.db, run.id, "U2") != "implementing" || dependent.Ordinal != 1 {
		t.Fatal("dependent did not begin once its prerequisite was done")
	}
}

// The full accepted path of one task: C4, C5, C7, C9, each a single commit.
func TestRunTaskLifecycleToDone(t *testing.T) {
	f := newRunControlFixture(t)
	run := f.implementingRun(t, "lifecycle", "")
	attempt := run.begin(t, "U1")
	started := run.version
	run.report(t, attempt.ID, strings.ToUpper(candidateX))
	requireTransition(t, lastTransition(t, f.db, run.id), "ReportAttempt", "implementation_reported",
		"running/implementing", "running/implementing", "U1", attempt.ID)
	if got := storedAttemptByID(t, f.db, run.id, attempt.ID); got.State != "reported" || got.CandidateCommit != nullText(candidateX) || got.EndedVersion.Valid {
		t.Fatalf("reported attempt: %+v", got)
	}
	if storedTaskState(t, f.db, run.id, "U1") != "testing" {
		t.Fatal("reported task is not testing")
	}
	check := run.record(t, taskCheckEvidence("U1", candidateX, "pass", "C1"))
	run.acceptCheck(t, "U1", check.ID)
	requireTransition(t, lastTransition(t, f.db, run.id), "AcceptTaskCheck", "task_check_passed",
		"running/implementing", "running/implementing", "U1", attempt.ID, check.ID)
	if storedTaskState(t, f.db, run.id, "U1") != "integrating" || storedAttemptByID(t, f.db, run.id, attempt.ID).State != "reported" {
		t.Fatal("task check pass")
	}
	integration := run.record(t, integrationEvidence("U1", candidateX, "pass"))
	run.acceptIntegration(t, "U1", integration.ID)
	requireTransition(t, lastTransition(t, f.db, run.id), "AcceptIntegration", "integration_accepted",
		"running/implementing", "running/implementing", "U1", attempt.ID, integration.ID)
	want := storedAttempt{ID: attempt.ID, TaskID: "U1", Role: "implementer", Ordinal: 1, State: "accepted",
		CandidateCommit: nullText(candidateX), StartedVersion: started, EndedVersion: sql.NullInt64{Int64: run.version, Valid: true}}
	if got := storedAttemptByID(t, f.db, run.id, attempt.ID); got != want {
		t.Fatalf("accepted attempt:\n got %+v\nwant %+v", got, want)
	}
	if storedTaskState(t, f.db, run.id, "U1") != "done" {
		t.Fatal("task not done")
	}
	// A task without checks still needs a recorded passing task check.
	u3 := run.begin(t, "U3")
	run.report(t, u3.ID, candidateY)
	run.acceptCheck(t, "U3", run.record(t, taskCheckEvidence("U3", candidateY, "pass")).ID)
	if storedTaskState(t, f.db, run.id, "U3") != "integrating" {
		t.Fatal("empty-check task")
	}
	if control := mustLoadControl(t, f.control, run.id); control.Position != controlPosition("running", "implementing") {
		t.Fatalf("task commands moved the run: %+v", control)
	}
}

// workerReport is what an implementer would send. Only candidate_commit is read; the
// attempt comes from the authenticated worker scope, never from the payload.
type workerReport struct {
	AttemptID       string `json:"attempt_id"`
	Role            string `json:"role"`
	OwnerID         string `json:"owner_id"`
	Status          string `json:"status"`
	CandidateCommit string `json:"candidate_commit"`
}

func decodeWorkerReport(t *testing.T, body string) workerReport {
	t.Helper()
	var report workerReport
	if err := json.Unmarshal([]byte(body), &report); err != nil {
		t.Fatal(err)
	}
	return report
}

// Stale attempt: once attempt-2 is current, attempt-1's report is rejected with no
// state change, whatever the payload claims.
func TestRunAttemptStaleReport(t *testing.T) {
	f := newRunControlFixture(t)
	run := f.implementingRun(t, "stale", "")
	first := run.begin(t, "U1")
	_, second := run.fail(t, first.ID, AttemptCauseTimeout)
	if second == nil || second.Ordinal != 2 || second.TaskID != "U1" {
		t.Fatalf("successor: %+v", second)
	}
	payload := decodeWorkerReport(t, `{"attempt_id":"`+second.ID+`","role":"implementer","owner_id":"caller","status":"PASS","candidate_commit":"`+candidateX+`"}`)
	for _, scoped := range []string{first.ID} {
		before := snapshotRun(t, f.db, run.id)
		control, err := f.control.ReportAttempt(admissionContext(t), run.id, run.version, scoped, payload.CandidateCommit)
		if control != nil {
			t.Fatal("stale report returned a snapshot")
		}
		run.requireRejected(t, before, err, implementation.ErrTerminal, "report")
	}
	for _, spoof := range []string{
		`{"attempt_id":"` + first.ID + `","role":"tester","owner_id":"someone-else","status":"PASS","candidate_commit":"` + candidateY + `"}`,
		`{"attempt_id":"` + second.ID + `","role":"reviewer","owner_id":"","status":"PASS","candidate_commit":"` + candidateY + `"}`,
	} {
		before := snapshotRun(t, f.db, run.id)
		_, err := f.control.ReportAttempt(admissionContext(t), run.id, run.version, first.ID, decodeWorkerReport(t, spoof).CandidateCommit)
		run.requireRejected(t, before, err, implementation.ErrTerminal, "report")
	}
	run.report(t, second.ID, payload.CandidateCommit)
	if got := storedAttemptByID(t, f.db, run.id, second.ID); got.State != "reported" || got.CandidateCommit != nullText(candidateX) {
		t.Fatalf("current attempt report: %+v", got)
	}
	if got := storedAttemptByID(t, f.db, run.id, first.ID); got.State != "failed" || got.CandidateCommit.Valid {
		t.Fatalf("stale attempt changed: %+v", got)
	}
	// After a rejected task check, the rejected attempt cannot report again either.
	_, third := run.rejectCheck(t, "U1", run.record(t, taskCheckEvidence("U1", candidateX, "fail")).ID)
	before := snapshotRun(t, f.db, run.id)
	_, err := f.control.ReportAttempt(admissionContext(t), run.id, run.version, second.ID, candidateY)
	run.requireRejected(t, before, err, implementation.ErrTerminal, "report")
	run.report(t, third.ID, candidateY)
}

func TestRunAttemptReportGuards(t *testing.T) {
	f := newRunControlFixture(t)
	run := f.implementingRun(t, "guards", "")
	other := f.implementingRun(t, "guards-other", "")
	otherAttempt := other.begin(t, "U1")
	attempt := run.begin(t, "U1")
	before := snapshotRun(t, f.db, run.id)
	for _, commit := range []string{"", "main", candidateX[:39], candidateX + "0", " " + candidateX, "g" + candidateX[1:]} {
		_, err := f.control.ReportAttempt(admissionContext(t), run.id, run.version, attempt.ID, commit)
		run.requireRejected(t, before, err, ErrInvalidCandidateCommit, "")
	}
	_, err := f.control.ReportAttempt(admissionContext(t), run.id, run.version, "missing", candidateX)
	run.requireRejected(t, before, err, ErrAttemptNotFound, "")
	// Another run's attempt is not this run's, whatever the caller claims.
	otherBefore := snapshotRun(t, f.db, other.id)
	_, err = f.control.ReportAttempt(admissionContext(t), run.id, run.version, otherAttempt.ID, candidateX)
	run.requireRejected(t, before, err, ErrAttemptNotFound, "")
	requireRunUnchanged(t, f.db, other.id, otherBefore)
	_, _, err = f.control.FailAttempt(admissionContext(t), run.id, run.version, otherAttempt.ID, AttemptCauseTimeout)
	run.requireRejected(t, before, err, ErrAttemptNotFound, "")
	requireRunUnchanged(t, f.db, other.id, otherBefore)
	for _, cause := range []AttemptEndCause{"", "crashed", "Timeout", "exit"} {
		_, _, err := f.control.FailAttempt(admissionContext(t), run.id, run.version, attempt.ID, cause)
		run.requireRejected(t, before, err, ErrInvalidAttemptEndCause, "")
	}
	// A non-implementer attempt (direct-SQL fixture: 005 never creates one).
	execFixture(t, f.db, `INSERT INTO implementation_attempts (id, run_id, task_id, role, ordinal, state, started_version)
		VALUES ('fixture-tester', ?, 'U3', 'tester', 1, 'active', ?)`, run.id, run.version)
	before = snapshotRun(t, f.db, run.id)
	_, err = f.control.ReportAttempt(admissionContext(t), run.id, run.version, "fixture-tester", candidateX)
	run.requireRejected(t, before, err, ErrAttemptRole, "")
	_, _, err = f.control.FailAttempt(admissionContext(t), run.id, run.version, "fixture-tester", AttemptCauseTimeout)
	run.requireRejected(t, before, err, ErrAttemptRole, "")

	run.report(t, attempt.ID, candidateX)
	before = snapshotRun(t, f.db, run.id)
	_, err = f.control.ReportAttempt(admissionContext(t), run.id, run.version, attempt.ID, candidateY)
	run.requireRejected(t, before, err, implementation.ErrIllegalTransition, "report")
	_, _, err = f.control.FailAttempt(admissionContext(t), run.id, run.version, attempt.ID, AttemptCauseProcessExit)
	run.requireRejected(t, before, err, implementation.ErrIllegalTransition, "fail")

	// Every listed cause is accepted and stored as end_cause.
	for _, cause := range []AttemptEndCause{AttemptCauseTimeout, AttemptCauseProcessExit, AttemptCauseInvalidOutput, AttemptCauseLostAuthority} {
		causeRun := f.implementingRun(t, "cause-"+string(cause), "")
		begun := causeRun.begin(t, "U1")
		causeRun.fail(t, begun.ID, cause)
		if got := storedAttemptByID(t, f.db, causeRun.id, begun.ID); got.State != "failed" || got.EndCause != nullText(string(cause)) ||
			got.EndedVersion != (sql.NullInt64{Int64: causeRun.version, Valid: true}) {
			t.Fatalf("failed attempt with %s: %+v", cause, got)
		}
		requireTransition(t, lastTransition(t, f.db, causeRun.id), "FailAttempt", "attempt_failed",
			"running/implementing", "running/implementing", "U1", begun.ID)
	}
}

// False completion: a worker's exit and "status":"PASS" report make the task testing,
// never done, and never move the run toward success.
func TestRunTaskFalseCompletion(t *testing.T) {
	f := newRunControlFixture(t)
	run := f.implementingRun(t, "false-completion", "")
	attempt := run.begin(t, "U1")
	report := decodeWorkerReport(t, `{"attempt_id":"`+attempt.ID+`","role":"implementer","owner_id":"caller","status":"PASS","candidate_commit":"`+candidateX+`"}`)
	run.report(t, attempt.ID, report.CandidateCommit)
	before := snapshotRun(t, f.db, run.id)
	_, err := f.control.AcceptIntegration(admissionContext(t), run.id, run.version, "U1", "")
	run.requireRejected(t, before, err, implementation.ErrIllegalTransition, "integration_accepted")
	for _, evidenceID := range []string{"", "PASS", attempt.ID} {
		_, err := f.control.AcceptTaskCheck(admissionContext(t), run.id, run.version, "U1", evidenceID)
		run.requireRejected(t, before, err, ErrEvidenceNotUsable, "")
	}
	if storedTaskState(t, f.db, run.id, "U1") != "testing" || storedAttemptByID(t, f.db, run.id, attempt.ID).State != "reported" {
		t.Fatal("a worker report alone advanced the task")
	}
	for _, tr := range readTransitions(t, f.db, run.id) {
		if tr.ToState == "succeeded" {
			t.Fatal("run reached succeeded")
		}
	}
	if stored := readStoredControl(t, f.db, run.id); stored.State != "running" || stored.RunState != "running" {
		t.Fatalf("run state: %+v", stored)
	}
}

// Task-level evidence binds to the task, the run base and the task's current
// candidate commit, and only the effective row on that key counts.
func TestRunTaskEvidenceBinding(t *testing.T) {
	// reportedTwice: attempt-1 reported X and was rejected; attempt-2 reported Y.
	reportedTwice := func(t *testing.T, f *runControlFixture, key string) *taskRun {
		run := f.implementingRun(t, key, "")
		first := run.begin(t, "U1")
		run.report(t, first.ID, candidateX)
		_, second := run.rejectCheck(t, "U1", run.record(t, taskCheckEvidence("U1", candidateX, "fail")).ID)
		run.report(t, second.ID, candidateY)
		run.begin(t, "U3")
		return run
	}
	otherBase := func(record EvidenceRecord) EvidenceRecord { record.BaseCommit = controlOtherBase; return record }
	type bindingCase struct {
		name   string
		record EvidenceRecord
		reason string
	}
	checkCases := func(result string) []bindingCase {
		return []bindingCase{
			{"another commit", taskCheckEvidence("U1", candidateZ, result, "C1"), "bound"},
			{"another attempt's commit", taskCheckEvidence("U1", candidateX, result, "C1"), "bound"},
			{"another base", otherBase(taskCheckEvidence("U1", candidateY, result, "C1")), "bound"},
			{"another task", taskCheckEvidence("U3", candidateY, result, "C1"), "bound"},
		}
	}

	t.Run("C7", func(t *testing.T) {
		f := newRunControlFixture(t)
		run := reportedTwice(t, f, "c7")
		reject := func(evidenceID, reason string) {
			t.Helper()
			before := snapshotRun(t, f.db, run.id)
			_, err := f.control.AcceptTaskCheck(admissionContext(t), run.id, run.version, "U1", evidenceID)
			run.requireRejected(t, before, err, ErrEvidenceNotUsable, reason)
		}
		for _, tt := range checkCases("pass") {
			reject(run.record(t, tt.record).ID, tt.reason)
		}
		reject(run.record(t, integrationEvidence("U1", candidateY, "pass")).ID, "purpose")
		reject(run.record(t, taskCheckEvidence("U1", candidateY, "pass", "C2")).ID, "check C1")
		mismatch := taskCheckEvidence("U1", candidateY, "pass")
		mismatch.Items = []implementation.EvidenceItem{evidenceItem("check", "C1", "mismatch")}
		reject(run.record(t, mismatch).ID, "check C1")
		// Direct-SQL fixture row from the wrong producer (C17 refuses it).
		// Its key (head Z) is used by no later row, and its recorded_version is unused by any commit.
		execFixture(t, f.db, `INSERT INTO implementation_evidence (id, run_id, purpose, producer_role, task_id, base_commit,
			candidate_head, result, artifact_sha256, detail, recorded_version) VALUES ('fixture-wrong-role', ?, 'task_check',
			'integrator', 'U1', ?, ?, 'pass', ?, '{}', ?)`, run.id, controlBase, candidateZ, evidenceArtifact, run.version+1000)
		execFixture(t, f.db, `INSERT INTO implementation_evidence_items (evidence_id, target_type, target_id, outcome)
			VALUES ('fixture-wrong-role', 'check', 'C1', 'verified')`)
		reject("fixture-wrong-role", "has producer integrator")
		p1 := run.record(t, taskCheckEvidence("U1", candidateY, "pass", "C1"))
		run.record(t, taskCheckEvidence("U1", candidateY, "fail", "C1"))
		reject(p1.ID, "effective")
		reject(run.record(t, taskCheckEvidence("U1", candidateY, "fail", "C1")).ID, "result")
		run.acceptCheck(t, "U1", run.record(t, taskCheckEvidence("U1", candidateY, "pass", "C1")).ID)
	})

	t.Run("C8", func(t *testing.T) {
		f := newRunControlFixture(t)
		run := reportedTwice(t, f, "c8")
		reject := func(evidenceID, reason string) {
			t.Helper()
			before := snapshotRun(t, f.db, run.id)
			_, successor, err := f.control.RejectTaskCheck(admissionContext(t), run.id, run.version, "U1", evidenceID)
			if successor != nil {
				t.Fatal("rejected command returned a successor")
			}
			run.requireRejected(t, before, err, ErrEvidenceNotUsable, reason)
		}
		for _, tt := range checkCases("fail") {
			reject(run.record(t, tt.record).ID, tt.reason)
		}
		p1 := run.record(t, taskCheckEvidence("U1", candidateY, "fail"))
		run.record(t, taskCheckEvidence("U1", candidateY, "pass", "C1"))
		reject(p1.ID, "effective")
		reject(run.record(t, taskCheckEvidence("U1", candidateY, "pass", "C1")).ID, "result")
		reject(run.record(t, taskCheckEvidence("U1", candidateY, "unavailable")).ID, "result")
		_, third := run.rejectCheck(t, "U1", run.record(t, taskCheckEvidence("U1", candidateY, "fail")).ID)
		if third == nil || third.Ordinal != 3 {
			t.Fatalf("successor after C8: %+v", third)
		}
	})

	t.Run("C9", func(t *testing.T) {
		f := newRunControlFixture(t)
		run := reportedTwice(t, f, "c9")
		run.acceptCheck(t, "U1", run.record(t, taskCheckEvidence("U1", candidateY, "pass", "C1")).ID)
		reject := func(evidenceID, reason string) {
			t.Helper()
			before := snapshotRun(t, f.db, run.id)
			_, err := f.control.AcceptIntegration(admissionContext(t), run.id, run.version, "U1", evidenceID)
			run.requireRejected(t, before, err, ErrEvidenceNotUsable, reason)
		}
		reject(run.record(t, integrationEvidence("U1", candidateZ, "pass")).ID, "bound")
		reject(run.record(t, integrationEvidence("U1", candidateX, "pass")).ID, "bound")
		reject(run.record(t, otherBase(integrationEvidence("U1", candidateY, "pass"))).ID, "bound")
		reject(run.record(t, integrationEvidence("U3", candidateY, "pass")).ID, "bound")
		reject(run.record(t, taskCheckEvidence("U1", candidateY, "pass", "C1")).ID, "purpose")
		p1 := run.record(t, integrationEvidence("U1", candidateY, "pass"))
		run.record(t, integrationEvidence("U1", candidateY, "fail"))
		reject(p1.ID, "effective")
		reject(run.record(t, integrationEvidence("U1", candidateY, "fail")).ID, "result")
		run.acceptIntegration(t, "U1", run.record(t, integrationEvidence("U1", candidateY, "pass")).ID)
		if storedTaskState(t, f.db, run.id, "U1") != "done" {
			t.Fatal("task not done")
		}
	})
}

// Freshness: evidence recorded before the task's current attempt started cannot be
// replayed against it, even when the attempt reports the same commit again.
func TestRunTaskEvidenceFreshness(t *testing.T) {
	t.Run("C8 replays attempt n's failing check against attempt n+1", func(t *testing.T) {
		f := newRunControlFixture(t)
		run := f.implementingRun(t, "fresh-c8", "")
		first := run.begin(t, "U1")
		run.report(t, first.ID, candidateX)
		old := run.record(t, taskCheckEvidence("U1", candidateX, "fail"))
		_, second := run.rejectCheck(t, "U1", old.ID)
		run.report(t, second.ID, candidateX)
		before := snapshotRun(t, f.db, run.id)
		_, _, err := f.control.RejectTaskCheck(admissionContext(t), run.id, run.version, "U1", old.ID)
		run.requireRejected(t, before, err, ErrEvidenceNotUsable, "before the task's current attempt started")
		_, err = f.control.AcceptTaskCheck(admissionContext(t), run.id, run.version, "U1", old.ID)
		run.requireRejected(t, before, err, ErrEvidenceNotUsable, "")
		run.rejectCheck(t, "U1", run.record(t, taskCheckEvidence("U1", candidateX, "fail")).ID)
	})
	t.Run("C9 replays attempt n's integration pass against attempt n+1", func(t *testing.T) {
		f := newRunControlFixture(t)
		run := f.implementingRun(t, "fresh-c9", "")
		first := run.begin(t, "U1")
		run.report(t, first.ID, candidateX)
		old := run.record(t, integrationEvidence("U1", candidateX, "pass"))
		_, second := run.rejectCheck(t, "U1", run.record(t, taskCheckEvidence("U1", candidateX, "fail")).ID)
		run.report(t, second.ID, candidateX)
		run.acceptCheck(t, "U1", run.record(t, taskCheckEvidence("U1", candidateX, "pass", "C1")).ID)
		before := snapshotRun(t, f.db, run.id)
		_, err := f.control.AcceptIntegration(admissionContext(t), run.id, run.version, "U1", old.ID)
		run.requireRejected(t, before, err, ErrEvidenceNotUsable, "before the task's current attempt started")
		run.acceptIntegration(t, "U1", run.record(t, integrationEvidence("U1", candidateX, "pass")).ID)
	})
}

func requireLimitStop(t *testing.T, f *runControlFixture, run *taskRun, control *RunControl, task, attempt string) {
	t.Helper()
	want := &RunControl{RunID: run.id, Version: run.version, Position: controlPosition("budget_exhausted", "done"),
		SpecStatus: "ready", PlanOrigin: "supplied", BaseCommit: controlBase,
		Stop: &RunStopRecord{Code: "budget_limit", Message: "task attempt allowance exhausted", Phase: "implementing", TaskID: task, AttemptID: attempt}}
	if !reflect.DeepEqual(control, want) {
		t.Fatalf("limit stop snapshot:\n got %+v %+v\nwant %+v %+v", control, control.Stop, want, want.Stop)
	}
	stored := readStoredControl(t, f.db, run.id)
	if stored.StopTaskID != nullText(task) || stored.StopAttemptID != nullText(attempt) || stored.RunState != "budget_exhausted" {
		t.Fatalf("stored stop: %+v", stored)
	}
	if storedTaskState(t, f.db, run.id, task) != "blocked" {
		t.Fatal("limit task not blocked")
	}
	requireNoWriteAuthority(t, f.db, run.id)
	for _, a := range readStoredAttempts(t, f.db, run.id) {
		if a.TaskID == task && a.Ordinal > storedAttemptByID(t, f.db, run.id, attempt).Ordinal {
			t.Fatalf("successor created at the limit: %+v", a)
		}
	}
}

// The attempt ceiling is max_task_attempts from the run's stored limits: the last
// allowed attempt may still succeed; its failure keeps its real outcome and stops
// the run budget_exhausted/budget_limit in the same commit.
func TestRunAttemptLimit(t *testing.T) {
	t.Run("last allowed attempt may succeed", func(t *testing.T) {
		f := newRunControlFixture(t)
		run := f.implementingRun(t, "last-allowed", `{"max_task_attempts":2}`)
		first := run.begin(t, "U1")
		_, second := run.fail(t, first.ID, AttemptCauseProcessExit)
		if second == nil || second.Ordinal != 2 {
			t.Fatalf("successor: %+v", second)
		}
		run.finish(t, "U1", second, candidateX, "C1")
		if storedTaskState(t, f.db, run.id, "U1") != "done" || mustLoadControl(t, f.control, run.id).Position.State != "running" {
			t.Fatal("last allowed attempt could not succeed")
		}
	})

	t.Run("C6 at the limit", func(t *testing.T) {
		f := newRunControlFixture(t)
		run := f.implementingRun(t, "c6-limit", `{"max_task_attempts":2}`)
		inFlight := run.begin(t, "U3")
		first := run.begin(t, "U1")
		_, second := run.fail(t, first.ID, AttemptCauseTimeout)
		control, successor := run.fail(t, second.ID, AttemptCauseInvalidOutput)
		if successor != nil {
			t.Fatalf("successor at the limit: %+v", successor)
		}
		requireLimitStop(t, f, run, control, "U1", second.ID)
		if got := storedAttemptByID(t, f.db, run.id, second.ID); got.State != "failed" || got.EndCause != nullText("invalid_output") ||
			got.EndedVersion != (sql.NullInt64{Int64: run.version, Valid: true}) {
			t.Fatalf("limit attempt: %+v", got)
		}
		if got := storedAttemptByID(t, f.db, run.id, inFlight.ID); got.State != "revoked" || got.EndedVersion != (sql.NullInt64{Int64: run.version, Valid: true}) {
			t.Fatalf("in-flight attempt: %+v", got)
		}
		if storedTaskState(t, f.db, run.id, "U3") != "implementing" || storedTaskState(t, f.db, run.id, "U2") != "pending" {
			t.Fatal("unnamed tasks moved")
		}
		requireTransition(t, lastTransition(t, f.db, run.id), "FailAttempt", "exhaust_budget",
			"running/implementing", "budget_exhausted/done", "U1", second.ID)
		before := snapshotRun(t, f.db, run.id)
		_, _, err := f.control.BeginTask(admissionContext(t), run.id, run.version, "U2")
		run.requireRejected(t, before, err, implementation.ErrTerminal, "")
	})

	t.Run("C8 at the limit", func(t *testing.T) {
		f := newRunControlFixture(t)
		run := f.implementingRun(t, "c8-limit", `{"max_task_attempts":2}`)
		inFlight := run.begin(t, "U3")
		run.report(t, inFlight.ID, candidateZ)
		first := run.begin(t, "U1")
		run.report(t, first.ID, candidateX)
		_, second := run.rejectCheck(t, "U1", run.record(t, taskCheckEvidence("U1", candidateX, "fail")).ID)
		run.report(t, second.ID, candidateY)
		failing := run.record(t, taskCheckEvidence("U1", candidateY, "fail"))
		control, successor := run.rejectCheck(t, "U1", failing.ID)
		if successor != nil {
			t.Fatalf("successor at the limit: %+v", successor)
		}
		requireLimitStop(t, f, run, control, "U1", second.ID)
		if got := storedAttemptByID(t, f.db, run.id, second.ID); got.State != "rejected" || got.EndedVersion != (sql.NullInt64{Int64: run.version, Valid: true}) {
			t.Fatalf("limit attempt: %+v", got)
		}
		if got := storedAttemptByID(t, f.db, run.id, inFlight.ID); got.State != "revoked" || got.CandidateCommit != nullText(candidateZ) {
			t.Fatalf("in-flight reported attempt: %+v", got)
		}
		if storedTaskState(t, f.db, run.id, "U3") != "testing" {
			t.Fatal("unnamed task moved")
		}
		requireTransition(t, lastTransition(t, f.db, run.id), "RejectTaskCheck", "exhaust_budget",
			"running/implementing", "budget_exhausted/done", "U1", second.ID, failing.ID)
	})

	t.Run("each run uses its stored limit", func(t *testing.T) {
		f := newRunControlFixture(t)
		one := f.implementingRun(t, "limit-1", `{"max_task_attempts":1}`)
		three := f.implementingRun(t, "limit-default", "") // profile default 3
		attempt := one.begin(t, "U1")
		control, successor := one.fail(t, attempt.ID, AttemptCauseTimeout)
		if successor != nil {
			t.Fatal("max 1 created a successor")
		}
		requireLimitStop(t, f, one, control, "U1", attempt.ID)
		attempt = three.begin(t, "U1")
		for ordinal := int64(2); ordinal <= 3; ordinal++ {
			_, attempt = three.fail(t, attempt.ID, AttemptCauseTimeout)
			if attempt == nil || attempt.Ordinal != ordinal {
				t.Fatalf("attempt %d: %+v", ordinal, attempt)
			}
		}
		control, successor = three.fail(t, attempt.ID, AttemptCauseTimeout)
		if successor != nil {
			t.Fatal("successor beyond the default limit")
		}
		requireLimitStop(t, f, three, control, "U1", attempt.ID)
	})
}

// C16 task/attempt effects: the named task is blocked, every active or reported
// attempt revoked, unnamed tasks stay put, all in the stop's commit.
func TestRunTaskStopEffects(t *testing.T) {
	setup := func(t *testing.T, f *runControlFixture, key string) (*taskRun, *RunAttempt, *RunAttempt) {
		run := f.implementingRun(t, key, "")
		u1 := run.begin(t, "U1")
		run.report(t, u1.ID, candidateX)
		u3 := run.begin(t, "U3")
		return run, u1, u3
	}
	t.Run("named task and attempt", func(t *testing.T) {
		f := newRunControlFixture(t)
		run, u1, u3 := setup(t, f, "named")
		control := run.stop(t, RunStopRequest{Event: "block", Code: "check_unavailable", Message: "tester is down", TaskID: "U1", AttemptID: u1.ID})
		want := &RunStopRecord{Code: "check_unavailable", Message: "tester is down", Phase: "implementing", TaskID: "U1", AttemptID: u1.ID}
		if control.Position != controlPosition("blocked", "done") || !reflect.DeepEqual(control.Stop, want) {
			t.Fatalf("stop: %+v %+v", control, control.Stop)
		}
		if stored := readStoredControl(t, f.db, run.id); stored.StopTaskID != nullText("U1") || stored.StopAttemptID != nullText(u1.ID) {
			t.Fatalf("stored stop: %+v", stored)
		}
		for task, state := range map[string]string{"U1": "blocked", "U2": "pending", "U3": "implementing"} {
			if got := storedTaskState(t, f.db, run.id, task); got != state {
				t.Fatalf("task %s is %s; want %s", task, got, state)
			}
		}
		for _, id := range []string{u1.ID, u3.ID} {
			if got := storedAttemptByID(t, f.db, run.id, id); got.State != "revoked" || got.EndedVersion != (sql.NullInt64{Int64: run.version, Valid: true}) {
				t.Fatalf("attempt not revoked: %+v", got)
			}
		}
		requireNoWriteAuthority(t, f.db, run.id)
		requireTransition(t, lastTransition(t, f.db, run.id), "Stop", "block", "running/implementing", "blocked/done", "U1", u1.ID)
	})
	t.Run("no task named", func(t *testing.T) {
		f := newRunControlFixture(t)
		run, _, u3 := setup(t, f, "unnamed")
		f.now = f.now.Add(2 * time.Hour) // past the deadline: only Stop is accepted
		control := run.stop(t, RunStopRequest{Event: "fail", Code: "internal_error", Message: "crash"})
		if control.Stop.TaskID != "" || control.Stop.AttemptID != "" {
			t.Fatalf("stop names a task: %+v", control.Stop)
		}
		for task, state := range map[string]string{"U1": "testing", "U2": "pending", "U3": "implementing"} {
			if got := storedTaskState(t, f.db, run.id, task); got != state {
				t.Fatalf("task %s is %s; want %s", task, got, state)
			}
		}
		if storedAttemptByID(t, f.db, run.id, u3.ID).State != "revoked" {
			t.Fatal("active attempt not revoked")
		}
		requireNoWriteAuthority(t, f.db, run.id)
		requireTransition(t, lastTransition(t, f.db, run.id), "Stop", "fail", "running/implementing", "failed/done", "", "")
	})
	t.Run("named task or attempt must belong to the run", func(t *testing.T) {
		f := newRunControlFixture(t)
		run, u1, u3 := setup(t, f, "invalid-names")
		other := f.implementingRun(t, "invalid-names-other", "")
		otherAttempt := other.begin(t, "U1")
		done := f.implementingRun(t, "invalid-names-done", "")
		doneAttempt := done.begin(t, "U1")
		done.finish(t, "U1", doneAttempt, candidateX, "C1")
		before := snapshotRun(t, f.db, run.id)
		for _, tt := range []struct {
			stop RunStopRequest
			want error
		}{
			{RunStopRequest{TaskID: "U9"}, ErrTaskNotFound},
			{RunStopRequest{AttemptID: "missing"}, ErrAttemptNotFound},
			{RunStopRequest{TaskID: "U1", AttemptID: otherAttempt.ID}, ErrAttemptNotFound},
			{RunStopRequest{AttemptID: otherAttempt.ID}, ErrAttemptNotFound},
			{RunStopRequest{TaskID: "U1", AttemptID: u3.ID}, ErrAttemptNotOfTask},
		} {
			tt.stop.Event, tt.stop.Code, tt.stop.Message = "block", "out_of_scope", "x"
			_, err := f.control.Stop(admissionContext(t), run.id, run.version, tt.stop)
			run.requireRejected(t, before, err, tt.want, "")
		}
		doneBefore := snapshotRun(t, f.db, done.id)
		_, err := f.control.Stop(admissionContext(t), done.id, done.version, RunStopRequest{Event: "block", Code: "out_of_scope", Message: "x", TaskID: "U1"})
		done.requireRejected(t, doneBefore, err, implementation.ErrTerminal, "block")
		run.stop(t, RunStopRequest{Event: "block", Code: "out_of_scope", Message: "x", TaskID: "U1", AttemptID: u1.ID})
	})
}

// Concurrent C5 on one attempt: exactly one report commits.
func TestRunAttemptConcurrentReports(t *testing.T) {
	f := newRunControlFixture(t)
	run := f.implementingRun(t, "concurrent", "")
	attempt := run.begin(t, "U1")
	const writers = 8
	repos := make([]*RunControlRepository, writers)
	for i := range repos {
		repos[i] = f.repo(t, admissionDB(t, f.path, false))
	}
	var wg sync.WaitGroup
	errs := make([]error, writers)
	start := make(chan struct{})
	ctx := admissionContext(t)
	for i := range repos {
		wg.Add(1)
		go func() {
			defer wg.Done()
			commit := candidateX
			if i%2 == 1 {
				commit = candidateY
			}
			<-start
			_, errs[i] = repos[i].ReportAttempt(ctx, run.id, run.version, attempt.ID, commit)
		}()
	}
	close(start)
	wg.Wait()
	winners := 0
	for _, err := range errs {
		switch {
		case err == nil:
			winners++
		case !errors.Is(err, ErrVersionConflict):
			t.Fatalf("loser error: %v", err)
		}
	}
	if winners != 1 {
		t.Fatalf("winners: %d", winners)
	}
	stored := storedAttemptByID(t, f.db, run.id, attempt.ID)
	if stored.State != "reported" || !stored.CandidateCommit.Valid {
		t.Fatalf("attempt after race: %+v", stored)
	}
	if got := readStoredControl(t, f.db, run.id); got.Version != run.version+1 || lastTransition(t, f.db, run.id).Command != "ReportAttempt" {
		t.Fatalf("control after race: %+v", got)
	}
}

// G-atomic on a multi-row command: C6 at the limit fails attempt, blocks the task,
// revokes another task's attempt and stops the run; a COMMIT failure leaves none of it.
func TestRunAttemptCommitFailureAtLimit(t *testing.T) {
	f := newRunControlFixture(t)
	run := f.implementingRun(t, "commit-failure", `{"max_task_attempts":1}`)
	run.begin(t, "U3")
	attempt := run.begin(t, "U1")
	f.db.SetMaxOpenConns(1)
	independent := admissionDB(t, f.path, false)
	before := snapshotRun(t, independent, run.id)
	execFixture(t, f.db, `CREATE TABLE attempt_commit_parent(id INTEGER PRIMARY KEY);
CREATE TABLE attempt_commit_probe(ref INTEGER REFERENCES attempt_commit_parent(id) DEFERRABLE INITIALLY DEFERRED);
CREATE TRIGGER attempt_commit_failure AFTER UPDATE ON implementation_attempts BEGIN INSERT INTO attempt_commit_probe VALUES (7); END;`)
	control, successor, err := f.control.FailAttempt(admissionContext(t), run.id, run.version, attempt.ID, AttemptCauseTimeout)
	if control != nil || successor != nil || err == nil || !strings.Contains(err.Error(), "commit ") {
		t.Fatalf("native commit failure: control=%v successor=%v error=%v", control != nil, successor != nil, err)
	}
	requireRunUnchanged(t, independent, run.id, before)
	var probes int
	if err := independent.QueryRow(`SELECT count(*) FROM attempt_commit_probe`).Scan(&probes); err != nil || probes != 0 {
		t.Fatalf("probe rows survived: %d %v", probes, err)
	}
	if _, err := independent.Exec(`DROP TRIGGER attempt_commit_failure`); err != nil {
		t.Fatal("writer lock leaked after failed commit:", err)
	}
	control, _ = run.fail(t, attempt.ID, AttemptCauseTimeout)
	requireLimitStop(t, f, run, control, "U1", attempt.ID)
}

// G-ver on every task and attempt command: a stale or future version is a
// conflict and changes nothing; two handles at one version have one winner.
func TestRunTaskStaleVersion(t *testing.T) {
	f := newRunControlFixture(t)
	run := f.planningRun(t, "stale-version", taskRequest(taskPlan, ""))
	spec := run.record(t, specificationEvidence())
	plan := run.record(t, planEvidence(`{}`, digestOf(taskPlanCanonical)))
	var first *RunAttempt
	commands := []struct {
		name string
		call func(version int64) error
		then func()
	}{
		{"AcceptPlanning", func(v int64) error {
			_, err := f.control.AcceptPlanning(admissionContext(t), run.id, v, spec.ID, plan.ID)
			return err
		}, func() { run.acceptPlanning(t, spec.ID, plan.ID) }},
		{"BeginTask", func(v int64) error {
			_, _, err := f.control.BeginTask(admissionContext(t), run.id, v, "U1")
			return err
		},
			func() { first = run.begin(t, "U1") }},
		{"FailAttempt", func(v int64) error {
			_, _, err := f.control.FailAttempt(admissionContext(t), run.id, v, first.ID, AttemptCauseTimeout)
			return err
		}, func() { _, first = run.fail(t, first.ID, AttemptCauseTimeout) }},
		{"ReportAttempt", func(v int64) error {
			_, err := f.control.ReportAttempt(admissionContext(t), run.id, v, first.ID, candidateX)
			return err
		}, func() { run.report(t, first.ID, candidateX) }},
	}
	for _, c := range commands {
		before := snapshotRun(t, f.db, run.id)
		for _, version := range []int64{run.version - 1, run.version + 1} {
			run.requireRejected(t, before, c.call(version), ErrVersionConflict, "")
		}
		c.then()
	}
	failing := run.record(t, taskCheckEvidence("U1", candidateX, "fail"))
	before := snapshotRun(t, f.db, run.id)
	_, _, err := f.control.RejectTaskCheck(admissionContext(t), run.id, run.version-1, "U1", failing.ID)
	run.requireRejected(t, before, err, ErrVersionConflict, "")
	_, second := run.rejectCheck(t, "U1", failing.ID)
	run.report(t, second.ID, candidateY)
	passing := run.record(t, taskCheckEvidence("U1", candidateY, "pass", "C1"))
	before = snapshotRun(t, f.db, run.id)
	_, err = f.control.AcceptTaskCheck(admissionContext(t), run.id, run.version+1, "U1", passing.ID)
	run.requireRejected(t, before, err, ErrVersionConflict, "")
	run.acceptCheck(t, "U1", passing.ID)
	integration := run.record(t, integrationEvidence("U1", candidateY, "pass"))
	before = snapshotRun(t, f.db, run.id)
	_, err = f.control.AcceptIntegration(admissionContext(t), run.id, run.version-1, "U1", integration.ID)
	run.requireRejected(t, before, err, ErrVersionConflict, "")

	// Two handles load version N; the first commits; the second, still at N, conflicts.
	second2 := f.repo(t, admissionDB(t, f.path, false))
	version := mustLoadControl(t, second2, run.id).Version
	run.acceptIntegration(t, "U1", integration.ID)
	before = snapshotRun(t, f.db, run.id)
	_, _, err = second2.BeginTask(admissionContext(t), run.id, version, "U3")
	run.requireRejected(t, before, err, ErrVersionConflict, "")
	if got := readStoredControl(t, f.db, run.id); got.Version != version+1 || got.Transitions != int(version) {
		t.Fatalf("one winner: version %d, %d transitions", got.Version, got.Transitions)
	}
}

// D12: every task and attempt command is refused past the stored deadline and
// accepted exactly at it; Stop still works past it.
func TestRunTaskDeadline(t *testing.T) {
	f := newRunControlFixture(t)
	deadline := f.now.Add(time.Hour) // run_timeout_seconds 3600
	run := f.planningRun(t, "deadline", taskRequest(taskPlan, ""))
	spec := run.record(t, specificationEvidence())
	plan := run.record(t, planEvidence(`{}`, digestOf(taskPlanCanonical)))
	late := func(name string, call func() error) {
		t.Helper()
		f.now = deadline.Add(time.Nanosecond)
		before := snapshotRun(t, f.db, run.id)
		if err := call(); !errors.Is(err, ErrRunDeadlinePassed) {
			t.Fatalf("%s past the deadline: %v", name, err)
		}
		requireRunUnchanged(t, f.db, run.id, before)
		f.now = deadline
	}
	ctx := admissionContext(t)
	late("AcceptPlanning", func() error {
		_, err := f.control.AcceptPlanning(ctx, run.id, run.version, spec.ID, plan.ID)
		return err
	})
	run.acceptPlanning(t, spec.ID, plan.ID)
	late("BeginTask", func() error { _, _, err := f.control.BeginTask(ctx, run.id, run.version, "U1"); return err })
	first := run.begin(t, "U1")
	late("ReportAttempt", func() error {
		_, err := f.control.ReportAttempt(ctx, run.id, run.version, first.ID, candidateX)
		return err
	})
	run.report(t, first.ID, candidateX)
	failing := run.record(t, taskCheckEvidence("U1", candidateX, "fail"))
	late("RejectTaskCheck", func() error {
		_, _, err := f.control.RejectTaskCheck(ctx, run.id, run.version, "U1", failing.ID)
		return err
	})
	_, second := run.rejectCheck(t, "U1", failing.ID)
	late("FailAttempt", func() error {
		_, _, err := f.control.FailAttempt(ctx, run.id, run.version, second.ID, AttemptCauseTimeout)
		return err
	})
	_, third := run.fail(t, second.ID, AttemptCauseTimeout)
	run.report(t, third.ID, candidateY)
	passing := run.record(t, taskCheckEvidence("U1", candidateY, "pass", "C1"))
	late("AcceptTaskCheck", func() error {
		_, err := f.control.AcceptTaskCheck(ctx, run.id, run.version, "U1", passing.ID)
		return err
	})
	run.acceptCheck(t, "U1", passing.ID)
	integration := run.record(t, integrationEvidence("U1", candidateY, "pass"))
	late("AcceptIntegration", func() error {
		_, err := f.control.AcceptIntegration(ctx, run.id, run.version, "U1", integration.ID)
		return err
	})
	run.acceptIntegration(t, "U1", integration.ID)
	u3 := run.begin(t, "U3")
	f.now = deadline.Add(time.Hour)
	run.stop(t, RunStopRequest{Event: "block", Code: "out_of_scope", Message: "late", TaskID: "U3", AttemptID: u3.ID})
}

// C3 needs running/planning; C4–C9 need running/implementing (keep-position path
// with a phase guard); a terminal run reports ErrTerminal.
func TestRunTaskPhaseGuard(t *testing.T) {
	f := newRunControlFixture(t)
	ctx := admissionContext(t)
	taskCommands := func(run *taskRun, attemptID, evidenceID string) map[string]func() error {
		return map[string]func() error{
			"BeginTask": func() error { _, _, err := f.control.BeginTask(ctx, run.id, run.version, "U2"); return err },
			"ReportAttempt": func() error {
				_, err := f.control.ReportAttempt(ctx, run.id, run.version, attemptID, candidateX)
				return err
			},
			"FailAttempt": func() error {
				_, _, err := f.control.FailAttempt(ctx, run.id, run.version, attemptID, AttemptCauseTimeout)
				return err
			},
			"AcceptTaskCheck": func() error {
				_, err := f.control.AcceptTaskCheck(ctx, run.id, run.version, "U1", evidenceID)
				return err
			},
			"RejectTaskCheck": func() error {
				_, _, err := f.control.RejectTaskCheck(ctx, run.id, run.version, "U1", evidenceID)
				return err
			},
			"AcceptIntegration": func() error {
				_, err := f.control.AcceptIntegration(ctx, run.id, run.version, "U1", evidenceID)
				return err
			},
		}
	}
	queued := &taskRun{f: f, repo: f.control, id: f.admit(t, "queued", taskRequest(taskPlan, "")), version: 1}
	preparing := &taskRun{f: f, repo: f.control, id: f.admit(t, "preparing", taskRequest(taskPlan, ""))}
	preparing.version = mustStart(t, f.control, preparing.id, 1).Version
	for _, run := range []*taskRun{queued, preparing} {
		before := snapshotRun(t, f.db, run.id)
		_, err := f.control.AcceptPlanning(ctx, run.id, run.version, "a", "b")
		run.requireRejected(t, before, err, implementation.ErrIllegalTransition, "")
		for name, call := range taskCommands(run, "a", "b") {
			if err := call(); !errors.Is(err, implementation.ErrIllegalTransition) {
				t.Fatalf("%s outside implementing: %v", name, err)
			}
			requireRunUnchanged(t, f.db, run.id, before)
		}
	}
	// A run with tasks moved past implementing (direct-SQL fixture: C10 is 005f).
	run := f.implementingRun(t, "integrating", "")
	attempt := run.begin(t, "U1")
	run.report(t, attempt.ID, candidateX)
	check := run.record(t, taskCheckEvidence("U1", candidateX, "fail"))
	insertFixtureTransition(t, f.db, run.id, run.version+1, [2]string{"running", "implementing"}, [2]string{"running", "integrating"})
	execFixture(t, f.db, `UPDATE implementation_run_control SET version = ?, phase = 'integrating' WHERE run_id = ?`, run.version+1, run.id)
	run.version++
	before := snapshotRun(t, f.db, run.id)
	_, err := f.control.AcceptPlanning(ctx, run.id, run.version, "a", "b")
	run.requireRejected(t, before, err, implementation.ErrIllegalTransition, "")
	for name, call := range taskCommands(run, attempt.ID, check.ID) {
		if err := call(); !errors.Is(err, implementation.ErrIllegalTransition) {
			t.Fatalf("%s in integrating: %v", name, err)
		}
		requireRunUnchanged(t, f.db, run.id, before)
	}
	run.stop(t, RunStopRequest{Event: "block", Code: "no_deliverable", Message: "x"})
	before = snapshotRun(t, f.db, run.id)
	for name, call := range taskCommands(run, attempt.ID, check.ID) {
		if err := call(); !errors.Is(err, implementation.ErrTerminal) {
			t.Fatalf("%s on a terminal run: %v", name, err)
		}
		requireRunUnchanged(t, f.db, run.id, before)
	}
	// C3 a second time, once implementing.
	again := f.planningRun(t, "again", taskRequest(taskPlan, ""))
	spec := again.record(t, specificationEvidence())
	plan := again.record(t, planEvidence(`{}`, digestOf(taskPlanCanonical)))
	again.acceptPlanning(t, spec.ID, plan.ID)
	before = snapshotRun(t, f.db, again.id)
	_, err = f.control.AcceptPlanning(ctx, again.id, again.version, spec.ID, plan.ID)
	again.requireRejected(t, before, err, implementation.ErrIllegalTransition, "")
}

// C17 from 005d: a task-scoped purpose names a task of this run.
func TestRunTaskEvidenceNamesRunTask(t *testing.T) {
	f := newRunControlFixture(t)
	run := f.implementingRun(t, "evidence-task", "")
	// Run B has a generated plan whose only task, P1, is not a task of run A.
	other := f.planningRun(t, "evidence-task-other", taskRequest("", ""))
	other.acceptPlanning(t, other.record(t, specificationEvidence()).ID,
		other.record(t, planEvidence(otherPlanCanonical, digestOf(otherPlanCanonical))).ID)
	other.record(t, taskCheckEvidence("P1", candidateX, "pass", "C1", "C2"))
	for _, task := range []string{"U9", "u1", " U1", "U1 ", "P1"} {
		for _, record := range []EvidenceRecord{taskCheckEvidence(task, candidateX, "pass"), integrationEvidence(task, candidateX, "pass")} {
			before := snapshotRun(t, f.db, run.id)
			_, _, err := f.control.RecordEvidence(admissionContext(t), run.id, run.version, record)
			requireEvidenceRejected(t, err, "task_id", "is not a task of this run")
			requireRunUnchanged(t, f.db, run.id, before)
		}
	}
	recorded := run.record(t, taskCheckEvidence("U1", candidateX, "pass", "C1"))
	stored := readStoredEvidence(t, f.db, run.id)
	if last := stored[len(stored)-1]; last.ID != recorded.ID || last.TaskID != "U1" {
		t.Fatalf("stored task evidence: %+v", last)
	}
	run.record(t, integrationEvidence("U3", candidateX, "pass"))
}

// Direct SQL cannot bypass the one-active index, the write-once candidate, T3 or T5.
func TestRunTaskTriggersRejectDirectSQL(t *testing.T) {
	const (
		terminalRun   = "terminal run's tasks and attempts are immutable"
		terminalItems = "terminal run's binding items are immutable"
		noDelete      = "are never deleted"
		candidateOnce = "attempt candidate commit is set once"
	)
	f := newRunControlFixture(t)
	run := f.implementingRun(t, "triggers", "")
	attempt := run.begin(t, "U1")
	insertAttempt := `INSERT INTO implementation_attempts (id, run_id, task_id, role, ordinal, state, started_version)
		VALUES (?, ?, ?, 'implementer', ?, ?, ?)`
	t.Run("one active attempt per task", func(t *testing.T) {
		before := snapshotRun(t, f.db, run.id)
		execAborts(t, f.db, "UNIQUE constraint failed", insertAttempt, "fixture-second", run.id, "U1", 2, "active", run.version)
		requireRunUnchanged(t, f.db, run.id, before)
		// Control: a non-active row for the same task and an active row for another task pass.
		execFixture(t, f.db, insertAttempt, "fixture-failed", run.id, "U1", 9, "failed", run.version)
		execFixture(t, f.db, insertAttempt, "fixture-u3", run.id, "U3", 1, "active", run.version)
		execAborts(t, f.db, "UNIQUE constraint failed", `UPDATE implementation_attempts SET state = 'active' WHERE id = 'fixture-failed'`)
	})
	t.Run("candidate commit is write-once", func(t *testing.T) {
		run.report(t, attempt.ID, candidateX)
		execAborts(t, f.db, candidateOnce, `UPDATE implementation_attempts SET candidate_commit = ? WHERE id = ?`, candidateY, attempt.ID)
		execAborts(t, f.db, candidateOnce, `UPDATE implementation_attempts SET candidate_commit = NULL WHERE id = ?`, attempt.ID)
		execFixture(t, f.db, `UPDATE implementation_attempts SET candidate_commit = ? WHERE id = ?`, candidateX, attempt.ID)
		if got := storedAttemptByID(t, f.db, run.id, attempt.ID); got.CandidateCommit != nullText(candidateX) {
			t.Fatalf("candidate changed: %+v", got)
		}
	})
	t.Run("no deletion", func(t *testing.T) {
		before := snapshotRun(t, f.db, run.id)
		execAborts(t, f.db, noDelete, `DELETE FROM implementation_attempts WHERE run_id = ?`, run.id)
		execAborts(t, f.db, noDelete, `DELETE FROM implementation_tasks WHERE run_id = ?`, run.id)
		requireRunUnchanged(t, f.db, run.id, before)
	})
	t.Run("T3 terminal run", func(t *testing.T) {
		// Control: on a running run these direct statements pass (fixtures).
		live := f.implementingRun(t, "triggers-live", "")
		execFixture(t, f.db, `UPDATE implementation_tasks SET title = title WHERE run_id = ?`, live.id)
		execFixture(t, f.db, `INSERT INTO implementation_tasks (run_id, task_id, title, position, depends_on, check_ids, state)
			VALUES (?, 'U9', 'x', 9, '[]', '[]', 'pending')`, live.id)
		execFixture(t, f.db, insertAttempt, "fixture-live", live.id, "U9", 1, "active", live.version)
		execFixture(t, f.db, `UPDATE implementation_attempts SET state = state WHERE run_id = ?`, live.id)
		execFixture(t, f.db, `INSERT INTO implementation_binding_items (run_id, target_type, target_id) VALUES (?, 'scope', 'S9')`, live.id)

		run.stop(t, RunStopRequest{Event: "block", Code: "out_of_scope", Message: "x"})
		before := snapshotRun(t, f.db, run.id)
		execAborts(t, f.db, terminalRun, `UPDATE implementation_tasks SET state = 'done' WHERE run_id = ?`, run.id)
		execAborts(t, f.db, terminalRun, `INSERT INTO implementation_tasks (run_id, task_id, title, position, depends_on, check_ids, state)
			VALUES (?, 'U9', 'x', 9, '[]', '[]', 'pending')`, run.id)
		execAborts(t, f.db, terminalRun, `UPDATE implementation_attempts SET state = 'active' WHERE id = ?`, attempt.ID)
		execAborts(t, f.db, terminalRun, insertAttempt, "fixture-terminal", run.id, "U2", 1, "active", run.version)
		execAborts(t, f.db, terminalItems, `INSERT INTO implementation_binding_items (run_id, target_type, target_id) VALUES (?, 'scope', 'S9')`, run.id)
		execAborts(t, f.db, terminalItems, `UPDATE implementation_binding_items SET target_id = target_id || 'x' WHERE run_id = ?`, run.id)
		requireRunUnchanged(t, f.db, run.id, before)
		// A task or binding item of a running run cannot be moved into a terminal run either.
		// 011's key guard (the newest trigger) may refuse the task move first.
		requireGuardAborts(t, f.db, "implementation_tasks", "run_id into a terminal run", []string{terminalRun, taskKeyImmutable},
			`UPDATE implementation_tasks SET run_id = ? WHERE run_id = ? AND task_id = 'U9'`, run.id, live.id)
		execAborts(t, f.db, terminalItems, `UPDATE implementation_binding_items SET run_id = ? WHERE run_id = ? AND target_id = 'S9'`, run.id, live.id)
		// Control: a running run's binding items stay updatable by direct SQL (fixture).
		execFixture(t, f.db, `UPDATE implementation_binding_items SET target_id = 'S8' WHERE run_id = ? AND target_id = 'S9'`, live.id)
		if items := strings.Join(readBindingItems(t, f.db, live.id), ","); !strings.Contains(items, "scope:S8") || strings.Contains(items, "scope:S9") {
			t.Fatalf("running run's binding item was not updated: %s", items)
		}
	})
}

// A database migrated before 007 keeps working; 005–007 are additive and re-runnable.
func TestRunTaskPreMigrationDatabase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pre-007.db")
	db := admissionDB(t, path, false)
	for _, file := range migrationFiles(t) {
		if filepath.Base(file) >= "007" {
			continue
		}
		content, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		execFixture(t, db, string(content))
	}
	var tables int
	if err := db.QueryRow(`SELECT count(*) FROM sqlite_master WHERE name IN ('implementation_tasks', 'implementation_attempts')`).Scan(&tables); err != nil || tables != 0 {
		t.Fatalf("fixture is not a pre-007 schema: tables=%d err=%v", tables, err)
	}
	f := &runControlFixture{path: path, db: db, now: admissionTime()}
	f.profiles = profileRegistry(t, db, profileConfig("revision-1"))
	publishProfile(t, f.profiles, admissionPolicy())
	f.control = f.repo(t, db)
	run := f.planningRun(t, "key", taskRequest(taskPlan, ""))
	spec := run.record(t, specificationEvidence())
	plan := run.record(t, planEvidence(`{}`, digestOf(taskPlanCanonical)))
	before := readStoredControl(t, db, run.id)
	if _, err := f.control.AcceptPlanning(admissionContext(t), run.id, run.version, spec.ID, plan.ID); err == nil {
		t.Fatal("planning accepted without the task tables")
	}
	requireUnchanged(t, db, run.id, before)
	var schema []string
	for i := range 2 {
		if err := RunMigrations(admissionContext(t), db, "../../migrations"); err != nil {
			t.Fatal(err)
		}
		requireUnchanged(t, db, run.id, before)
		if i == 1 && !reflect.DeepEqual(schema, schemaObjects(t, db)) {
			t.Fatal("re-running migrations changed the schema")
		}
		schema = schemaObjects(t, db)
	}
	joined := strings.Join(schema, "\n")
	for _, object := range []string{"table implementation_tasks ", "table implementation_attempts ", "index implementation_attempts_one_active "} {
		if !strings.Contains(joined, object) {
			t.Fatalf("migration 007 did not create %s", object)
		}
	}
	run.acceptPlanning(t, spec.ID, plan.ID)
	attempt := run.begin(t, "U1")
	snapshot := snapshotRun(t, db, run.id)
	if err := RunMigrations(admissionContext(t), db, "../../migrations"); err != nil {
		t.Fatal(err)
	}
	requireRunUnchanged(t, db, run.id, snapshot)
	if !reflect.DeepEqual(schema, schemaObjects(t, db)) {
		t.Fatal("schema changed after commands and re-running migrations")
	}
	run.report(t, attempt.ID, candidateX)
}
