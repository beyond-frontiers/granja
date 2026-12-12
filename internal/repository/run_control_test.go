package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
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
	controlBase      = "0123456789abcdef0123456789abcdef01234567"
	controlOtherBase = "fedcba9876543210fedcba9876543210fedcba98"
)

// Stop code → (event, terminal state), transcribed from proposal §2.2 (D2).
var controlStopCodes = map[string][2]string{
	"requirements_incomplete":  {"block", "blocked"},
	"invalid_plan":             {"block", "blocked"},
	"unsupported_verification": {"block", "blocked"},
	"check_unavailable":        {"block", "blocked"},
	"base_moved":               {"block", "blocked"},
	"stale_candidate":          {"block", "blocked"},
	"unsafe_recovery":          {"block", "blocked"},
	"out_of_scope":             {"block", "blocked"},
	"no_deliverable":           {"block", "blocked"},
	"verification_failed":      {"block", "blocked"},
	"integration_conflict":     {"block", "blocked"},
	"budget_limit":             {"exhaust_budget", "budget_exhausted"},
	"internal_error":           {"fail", "failed"},
}

type runControlFixture struct {
	path     string
	db       *sql.DB
	profiles *FactoryProfileRepository
	now      time.Time
	control  *RunControlRepository
}

func newRunControlFixture(t *testing.T) *runControlFixture {
	t.Helper()
	path := filepath.Join(t.TempDir(), "control.db")
	db := admissionDB(t, path, true)
	f := &runControlFixture{path: path, db: db, now: admissionTime()}
	f.profiles = profileRegistry(t, db, profileConfig("revision-1"))
	publishProfile(t, f.profiles, admissionPolicy())
	f.control = f.repo(t, db)
	return f
}

func (f *runControlFixture) repo(t *testing.T, db *sql.DB) *RunControlRepository {
	t.Helper()
	repo, err := NewRunControlRepository(db, func() time.Time { return f.now })
	if err != nil {
		t.Fatal(err)
	}
	return repo
}

// admit goes through the real FactoryProfileRepository.Admit path.
func (f *runControlFixture) admit(t *testing.T, key, body string) string {
	t.Helper()
	return profileAdmit(t, f.profiles, key, []byte(body)).Receipt.RunID
}

func requestWithExpectedBase(base string) string {
	return strings.Replace(admissionRequest, `"project_id":"project"`, `"project_id":"project","expected_base_commit":"`+base+`"`, 1)
}

// storedControl is read with plain SQL, independently of RunControlRepository.Load.
type storedControl struct {
	Version                              int64
	State, Phase, SpecStatus, PlanOrigin string
	BaseCommit, CandidateHead            sql.NullString
	StopCode, StopMessage, StopPhase     sql.NullString
	StopTaskID, StopAttemptID            sql.NullString
	UpdatedAt, RunState                  string
	Transitions                          int
}

func readStoredControl(t *testing.T, db *sql.DB, runID string) storedControl {
	t.Helper()
	var c storedControl
	err := db.QueryRowContext(admissionContext(t), `SELECT c.version, c.state, c.phase, c.spec_status, c.plan_origin,
		c.base_commit, c.candidate_head, c.stop_code, c.stop_message, c.stop_phase, c.stop_task_id, c.stop_attempt_id,
		c.updated_at, r.state, (SELECT count(*) FROM implementation_transitions t WHERE t.run_id = c.run_id)
		FROM implementation_run_control c JOIN implementation_runs r ON r.id = c.run_id WHERE c.run_id = ?`, runID).
		Scan(&c.Version, &c.State, &c.Phase, &c.SpecStatus, &c.PlanOrigin, &c.BaseCommit, &c.CandidateHead,
			&c.StopCode, &c.StopMessage, &c.StopPhase, &c.StopTaskID, &c.StopAttemptID, &c.UpdatedAt, &c.RunState, &c.Transitions)
	if err != nil {
		t.Fatalf("read control row of %s: %v", runID, err)
	}
	return c
}

func controlRowCount(t *testing.T, db *sql.DB) int {
	t.Helper()
	var count int
	if err := db.QueryRowContext(admissionContext(t), `SELECT count(*) FROM implementation_run_control`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

type storedTransition struct {
	Version                                int64
	Command, Event                         string
	FromState, FromPhase, ToState, ToPhase string
	TaskID, AttemptID                      sql.NullString
	EvidenceIDs, At                        string
}

func readTransitions(t *testing.T, db *sql.DB, runID string) []storedTransition {
	t.Helper()
	rows, err := db.QueryContext(admissionContext(t), `SELECT version, command, event, from_state, from_phase, to_state, to_phase,
		task_id, attempt_id, evidence_ids, at FROM implementation_transitions WHERE run_id = ? ORDER BY version`, runID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []storedTransition
	for rows.Next() {
		var tr storedTransition
		if err := rows.Scan(&tr.Version, &tr.Command, &tr.Event, &tr.FromState, &tr.FromPhase, &tr.ToState, &tr.ToPhase,
			&tr.TaskID, &tr.AttemptID, &tr.EvidenceIDs, &tr.At); err != nil {
			t.Fatal(err)
		}
		out = append(out, tr)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func mustLoadControl(t *testing.T, repo *RunControlRepository, runID string) *RunControl {
	t.Helper()
	control, err := repo.Load(admissionContext(t), runID)
	if err != nil || control == nil {
		t.Fatalf("load control: present=%v error=%v", control != nil, err)
	}
	return control
}

func mustStart(t *testing.T, repo *RunControlRepository, runID string, version int64) *RunControl {
	t.Helper()
	control, err := repo.Start(admissionContext(t), runID, version)
	if err != nil || control == nil {
		t.Fatalf("start: present=%v error=%v", control != nil, err)
	}
	return control
}

func mustPrepare(t *testing.T, repo *RunControlRepository, runID string, version int64, base string) *RunControl {
	t.Helper()
	control, err := repo.RecordPreparation(admissionContext(t), runID, version, base)
	if err != nil || control == nil {
		t.Fatalf("record preparation: present=%v error=%v", control != nil, err)
	}
	return control
}

func mustStop(t *testing.T, repo *RunControlRepository, runID string, version int64, event, code, message string) *RunControl {
	t.Helper()
	control, err := repo.Stop(admissionContext(t), runID, version, RunStopRequest{
		Event: implementation.RunEvent(event), Code: implementation.StopCode(code), Message: message,
	})
	if err != nil || control == nil {
		t.Fatalf("stop %s/%s: present=%v error=%v", event, code, control != nil, err)
	}
	return control
}

func controlPosition(state, phase string) implementation.RunPosition {
	return implementation.RunPosition{State: implementation.RunState(state), Phase: implementation.RunPhase(phase)}
}

// requireUnchanged asserts that a rejected command left the stored control row,
// mirror column and transition log exactly as they were.
func requireUnchanged(t *testing.T, db *sql.DB, runID string, before storedControl) {
	t.Helper()
	if after := readStoredControl(t, db, runID); after != before {
		t.Fatalf("rejected command changed stored state:\nbefore %+v\nafter  %+v", before, after)
	}
}

// execAborts requires that the statement fails with the named trigger message.
func execAborts(t *testing.T, db *sql.DB, wantMessage, query string, args ...any) {
	t.Helper()
	_, err := db.ExecContext(admissionContext(t), query, args...)
	if err == nil || !strings.Contains(err.Error(), wantMessage) {
		t.Fatalf("statement was not aborted with %q: %v\n%s", wantMessage, err, query)
	}
}

func execFixture(t *testing.T, db *sql.DB, query string, args ...any) {
	t.Helper()
	if _, err := db.ExecContext(admissionContext(t), query, args...); err != nil {
		t.Fatalf("fixture statement failed: %v\n%s", err, query)
	}
}

// insertFixtureTransition appends a transition record by direct SQL. It is a test
// fixture used to make a direct control update satisfy (or deliberately not satisfy) T2.
func insertFixtureTransition(t *testing.T, db *sql.DB, runID string, version int64, from, to [2]string) {
	t.Helper()
	execFixture(t, db, `INSERT INTO implementation_transitions
		(run_id, version, command, event, from_state, from_phase, to_state, to_phase, evidence_ids, at)
		VALUES (?, ?, 'fixture', 'fixture', ?, ?, ?, ?, '[]', 'fixture')`, runID, version, from[0], from[1], to[0], to[1])
}

func TestRunControlRepositoryRequiresDatabaseAndClock(t *testing.T) {
	db := admissionDB(t, filepath.Join(t.TempDir(), "control.db"), true)
	if repo, err := NewRunControlRepository(nil, time.Now); repo != nil || err == nil {
		t.Fatal("nil database accepted")
	}
	if repo, err := NewRunControlRepository(db, nil); repo != nil || err == nil {
		t.Fatal("nil clock accepted")
	}
}

// T1: every admission creates the control row inside Admit's own transaction.
func TestRunControlAdmissionCreatesControlRow(t *testing.T) {
	f := newRunControlFixture(t)
	runID := f.admit(t, "key", admissionRequest)
	stored := readStoredControl(t, f.db, runID)
	want := storedControl{Version: 1, State: "queued", Phase: "queued", SpecStatus: "pending", PlanOrigin: "pending",
		UpdatedAt: admissionTime().UTC().Format(time.RFC3339Nano), RunState: "queued"}
	if stored != want {
		t.Fatalf("admitted control row:\n got %+v\nwant %+v", stored, want)
	}
	loaded := mustLoadControl(t, f.control, runID)
	wantLoaded := &RunControl{RunID: runID, Version: 1, Position: controlPosition("queued", "queued"),
		SpecStatus: implementation.SpecStatus("pending"), PlanOrigin: implementation.PlanOrigin("pending")}
	if !reflect.DeepEqual(loaded, wantLoaded) {
		t.Fatalf("loaded snapshot:\n got %+v\nwant %+v", loaded, wantLoaded)
	}
	// A same-key replay returns the original record and creates no second row.
	if replay := f.admit(t, "key", admissionRequest); replay != runID {
		t.Fatal("replay admitted a new run")
	}
	other := f.admit(t, "other", admissionRequest)
	if controlRowCount(t, f.db) != 2 || readStoredControl(t, f.db, other).Version != 1 {
		t.Fatal("each admitted run needs exactly one version-1 control row")
	}
	if _, err := f.control.Load(admissionContext(t), "missing-run"); !errors.Is(err, ErrRunNotFound) {
		t.Fatalf("unknown run: %v", err)
	}
	if _, err := f.control.Start(admissionContext(t), "missing-run", 1); !errors.Is(err, ErrRunNotFound) {
		t.Fatalf("unknown run start: %v", err)
	}
}

// T1: admission rollback paths leave no control row.
func TestRunControlAdmissionRollbackLeavesNoControlRow(t *testing.T) {
	for _, atCommit := range []bool{false, true} {
		t.Run(fmt.Sprintf("commit=%v", atCommit), func(t *testing.T) {
			f := newRunControlFixture(t)
			trigger := `CREATE TRIGGER fail_binding BEFORE INSERT ON implementation_run_keys BEGIN SELECT RAISE(ABORT, 'fixture failure'); END`
			if atCommit {
				trigger = `CREATE TABLE commit_guard (missing_id TEXT REFERENCES implementation_runs(id) DEFERRABLE INITIALLY DEFERRED);
				CREATE TRIGGER fail_binding AFTER INSERT ON implementation_run_keys BEGIN INSERT INTO commit_guard VALUES ('missing'); END`
			}
			execFixture(t, f.db, trigger)
			if run, err := f.profiles.Admit(admissionContext(t), "caller", "key", []byte(admissionRequest), admissionTime()); run != nil || err == nil {
				t.Fatal("failed admission reported acceptance")
			}
			admissionCounts(t, f.db, 0)
			if controlRowCount(t, f.db) != 0 {
				t.Fatal("rolled-back admission left a control row")
			}
			execFixture(t, f.db, `DROP TRIGGER fail_binding`)
			runID := f.admit(t, "key", admissionRequest)
			if controlRowCount(t, f.db) != 1 || readStoredControl(t, f.db, runID).Version != 1 {
				t.Fatal("admission after rollback lacks its control row")
			}
		})
	}
}

func migrationFiles(t *testing.T) []string {
	t.Helper()
	files, err := filepath.Glob("../../migrations/*.sql")
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(files)
	return files
}

// A run admitted before migration 005 existed is backfilled at version 1.
func TestRunControlBackfillsPreMigrationRun(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pre-005.db")
	db := admissionDB(t, path, false)
	for _, file := range migrationFiles(t) {
		if filepath.Base(file) >= "005" {
			continue
		}
		content, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		execFixture(t, db, string(content))
	}
	var tables int
	if err := db.QueryRow(`SELECT count(*) FROM sqlite_master WHERE name = 'implementation_run_control'`).Scan(&tables); err != nil || tables != 0 {
		t.Fatalf("fixture is not a pre-005 schema: tables=%d err=%v", tables, err)
	}
	legacy := mustAdmit(t, NewRunAdmissionRepository(db), "caller", "legacy", []byte(admissionRequest), admissionPolicy(), admissionTime())
	runID := legacy.Receipt.RunID

	for range 2 {
		if err := RunMigrations(admissionContext(t), db, "../../migrations"); err != nil {
			t.Fatal(err)
		}
		want := storedControl{Version: 1, State: "queued", Phase: "queued", SpecStatus: "pending", PlanOrigin: "pending",
			UpdatedAt: legacy.Receipt.AcceptedAt.Format(time.RFC3339Nano), RunState: "queued"}
		if got := readStoredControl(t, db, runID); got != want {
			t.Fatalf("backfilled control row:\n got %+v\nwant %+v", got, want)
		}
	}
	now := admissionTime()
	repo, err := NewRunControlRepository(db, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	if started := mustStart(t, repo, runID, 1); started.Version != 2 {
		t.Fatal("backfilled run did not start at version 1")
	}
	if err := RunMigrations(admissionContext(t), db, "../../migrations"); err != nil {
		t.Fatal(err)
	}
	if got := readStoredControl(t, db, runID); got.Version != 2 || got.State != "running" || got.Phase != "preparing" || got.Transitions != 1 {
		t.Fatalf("re-running migrations reset a started run: %+v", got)
	}
}

func schemaObjects(t *testing.T, db *sql.DB) []string {
	t.Helper()
	rows, err := db.QueryContext(admissionContext(t), `SELECT type || ' ' || name || ' ' || coalesce(sql, '') FROM sqlite_master ORDER BY type, name`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var objects []string
	for rows.Next() {
		var object string
		if err := rows.Scan(&object); err != nil {
			t.Fatal(err)
		}
		objects = append(objects, object)
	}
	return objects
}

func TestRunControlMigrationsAreIdempotent(t *testing.T) {
	f := newRunControlFixture(t)
	runID := f.admit(t, "key", admissionRequest)
	mustStart(t, f.control, runID, 1)
	before := schemaObjects(t, f.db)
	stored := readStoredControl(t, f.db, runID)
	for range 2 {
		if err := RunMigrations(admissionContext(t), f.db, "../../migrations"); err != nil {
			t.Fatal(err)
		}
	}
	if after := schemaObjects(t, f.db); !reflect.DeepEqual(before, after) {
		t.Fatal("re-running migrations changed the schema")
	}
	requireUnchanged(t, f.db, runID, stored)
	if controlRowCount(t, f.db) != 1 {
		t.Fatal("re-running migrations duplicated control rows")
	}
}

// Every legal path reachable in 005b: queued → running/preparing → running/planning,
// and every stop code from queued, preparing and planning.
func TestRunControlLegalPaths(t *testing.T) {
	f := newRunControlFixture(t)
	runID := f.admit(t, "forward", requestWithExpectedBase(controlBase))
	started := mustStart(t, f.control, runID, 1)
	if started.Version != 2 || started.Position != controlPosition("running", "preparing") {
		t.Fatalf("start result: %+v", started)
	}
	f.now = f.now.Add(time.Minute)
	prepared := mustPrepare(t, f.control, runID, 2, controlBase)
	if prepared.Version != 3 || prepared.Position != controlPosition("running", "planning") || prepared.BaseCommit != controlBase {
		t.Fatalf("preparation result: %+v", prepared)
	}
	if loaded := mustLoadControl(t, f.control, runID); !reflect.DeepEqual(loaded, prepared) {
		t.Fatalf("loaded snapshot differs from command result:\n%+v\n%+v", loaded, prepared)
	}
	stored := readStoredControl(t, f.db, runID)
	if stored.RunState != "running" || stored.BaseCommit.String != controlBase || stored.UpdatedAt != f.now.UTC().Format(time.RFC3339Nano) {
		t.Fatalf("stored row after preparation: %+v", stored)
	}
	startAt := admissionTime().UTC().Format(time.RFC3339Nano)
	wantLog := []storedTransition{
		{2, "Start", "start", "queued", "queued", "running", "preparing", sql.NullString{}, sql.NullString{}, "[]", startAt},
		{3, "RecordPreparation", "preparation_ready", "running", "preparing", "running", "planning", sql.NullString{}, sql.NullString{}, "[]", f.now.UTC().Format(time.RFC3339Nano)},
	}
	if got := readTransitions(t, f.db, runID); !reflect.DeepEqual(got, wantLog) {
		t.Fatalf("transition log:\n got %+v\nwant %+v", got, wantLog)
	}

	for _, from := range []string{"queued", "preparing", "planning"} {
		for code, mapping := range controlStopCodes {
			t.Run(from+"/"+code, func(t *testing.T) {
				runID := f.admit(t, from+"-"+code, admissionRequest)
				version := int64(1)
				if from != "queued" {
					mustStart(t, f.control, runID, version)
					version++
				}
				if from == "planning" {
					mustPrepare(t, f.control, runID, version, controlBase)
					version++
				}
				fromState := "running"
				if from == "queued" {
					fromState = "queued"
				}
				stopped := mustStop(t, f.control, runID, version, mapping[0], code, "stopped by fixture")
				wantStop := &RunStopRecord{Code: implementation.StopCode(code), Message: "stopped by fixture", Phase: implementation.RunPhase(from)}
				if stopped.Version != version+1 || stopped.Position != controlPosition(mapping[1], "done") || !reflect.DeepEqual(stopped.Stop, wantStop) {
					t.Fatalf("stop result: %+v stop=%+v", stopped, stopped.Stop)
				}
				wantSpec := "pending"
				if code == "requirements_incomplete" {
					wantSpec = "blocked"
				}
				stored := readStoredControl(t, f.db, runID)
				if stored.State != mapping[1] || stored.Phase != "done" || stored.RunState != mapping[1] || stored.SpecStatus != wantSpec ||
					stored.StopCode.String != code || stored.StopMessage.String != "stopped by fixture" || stored.StopPhase.String != from ||
					stored.StopTaskID.Valid || stored.StopAttemptID.Valid || string(stopped.SpecStatus) != wantSpec {
					t.Fatalf("stored stop: %+v", stored)
				}
				log := readTransitions(t, f.db, runID)
				last := log[len(log)-1]
				if len(log) != int(version) || last.Version != version+1 || last.Command != "Stop" || last.Event != mapping[0] ||
					last.FromState != fromState || last.FromPhase != from || last.ToState != mapping[1] || last.ToPhase != "done" {
					t.Fatalf("stop transition record: %+v", log)
				}
			})
		}
	}
}

// G-ver: two handles load version N; the first commits; the second is stale.
func TestRunControlStaleVersion(t *testing.T) {
	f := newRunControlFixture(t)
	runID := f.admit(t, "key", admissionRequest)
	first := f.repo(t, admissionDB(t, f.path, false))
	second := f.repo(t, admissionDB(t, f.path, false))

	loadedFirst, loadedSecond := mustLoadControl(t, first, runID), mustLoadControl(t, second, runID)
	if loadedFirst.Version != 1 || loadedSecond.Version != 1 {
		t.Fatal("both handles must load version 1")
	}
	mustStart(t, first, runID, loadedFirst.Version)
	before := readStoredControl(t, f.db, runID)
	if control, err := second.Start(admissionContext(t), runID, loadedSecond.Version); control != nil || !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("stale start: present=%v error=%v", control != nil, err)
	}
	if control, err := second.Stop(admissionContext(t), runID, loadedSecond.Version, RunStopRequest{Event: "fail", Code: "internal_error", Message: "stale"}); control != nil || !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("stale stop: present=%v error=%v", control != nil, err)
	}
	requireUnchanged(t, f.db, runID, before)
	if before.Version != 2 || before.Transitions != 1 {
		t.Fatalf("after one commit: version=%d transitions=%d", before.Version, before.Transitions)
	}

	// The same at N=2, with different commands racing.
	loadedFirst, loadedSecond = mustLoadControl(t, first, runID), mustLoadControl(t, second, runID)
	mustStop(t, second, runID, loadedSecond.Version, "block", "base_moved", "base moved")
	before = readStoredControl(t, f.db, runID)
	if control, err := first.RecordPreparation(admissionContext(t), runID, loadedFirst.Version, controlBase); control != nil || !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("stale preparation: present=%v error=%v", control != nil, err)
	}
	requireUnchanged(t, f.db, runID, before)
	if before.Version != 3 || before.Transitions != 2 {
		t.Fatalf("after two commits: version=%d transitions=%d", before.Version, before.Transitions)
	}
	// A future version is as stale as a past one.
	if _, err := first.Stop(admissionContext(t), runID, 4, RunStopRequest{Event: "fail", Code: "internal_error", Message: "x"}); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("future version: %v", err)
	}
}

// G-pos: illegal and terminal positions reject every command with no change.
func TestRunControlRejectsIllegalAndTerminalPositions(t *testing.T) {
	f := newRunControlFixture(t)
	runID := f.admit(t, "key", admissionRequest)
	before := readStoredControl(t, f.db, runID)
	if _, err := f.control.RecordPreparation(admissionContext(t), runID, 1, controlBase); !errors.Is(err, implementation.ErrIllegalTransition) {
		t.Fatalf("preparation while queued: %v", err)
	}
	requireUnchanged(t, f.db, runID, before)

	mustStart(t, f.control, runID, 1)
	before = readStoredControl(t, f.db, runID)
	if _, err := f.control.Start(admissionContext(t), runID, 2); !errors.Is(err, implementation.ErrIllegalTransition) {
		t.Fatalf("second start: %v", err)
	}
	requireUnchanged(t, f.db, runID, before)

	mustPrepare(t, f.control, runID, 2, controlBase)
	before = readStoredControl(t, f.db, runID)
	if _, err := f.control.RecordPreparation(admissionContext(t), runID, 3, controlBase); !errors.Is(err, implementation.ErrIllegalTransition) {
		t.Fatalf("second preparation: %v", err)
	}
	if _, err := f.control.Start(admissionContext(t), runID, 3); !errors.Is(err, implementation.ErrIllegalTransition) {
		t.Fatalf("start while planning: %v", err)
	}
	requireUnchanged(t, f.db, runID, before)

	for code, mapping := range controlStopCodes {
		t.Run("terminal "+code, func(t *testing.T) {
			runID := f.admit(t, "terminal-"+code, admissionRequest)
			mustStop(t, f.control, runID, 1, mapping[0], code, "stopped")
			before := readStoredControl(t, f.db, runID)
			if _, err := f.control.Start(admissionContext(t), runID, 2); !errors.Is(err, implementation.ErrTerminal) {
				t.Errorf("start on terminal: %v", err)
			}
			if _, err := f.control.RecordPreparation(admissionContext(t), runID, 2, controlBase); !errors.Is(err, implementation.ErrTerminal) {
				t.Errorf("preparation on terminal: %v", err)
			}
			for otherCode, other := range controlStopCodes {
				// Terminal wins over a matching or mismatching code (handoff from 005a).
				for _, event := range []string{"block", "exhaust_budget", "fail"} {
					_, err := f.control.Stop(admissionContext(t), runID, 2, RunStopRequest{Event: implementation.RunEvent(event), Code: implementation.StopCode(otherCode), Message: "again"})
					if !errors.Is(err, implementation.ErrTerminal) {
						t.Errorf("stop %s/%s (pair legal=%v) on terminal: %v", event, otherCode, other[0] == event, err)
					}
				}
			}
			requireUnchanged(t, f.db, runID, before)
		})
	}
}

// G-time (D12): past the stored deadline only Stop is accepted.
func TestRunControlDeadline(t *testing.T) {
	f := newRunControlFixture(t)
	deadline := admissionTime().Add(time.Hour)
	runID := f.admit(t, "key", admissionRequest)
	f.now = deadline.Add(time.Nanosecond)
	before := readStoredControl(t, f.db, runID)
	if _, err := f.control.Start(admissionContext(t), runID, 1); !errors.Is(err, ErrRunDeadlinePassed) {
		t.Fatalf("start past deadline: %v", err)
	}
	requireUnchanged(t, f.db, runID, before)

	f.now = deadline // At the deadline the clock is not yet past it.
	mustStart(t, f.control, runID, 1)
	f.now = deadline.Add(time.Nanosecond)
	before = readStoredControl(t, f.db, runID)
	if _, err := f.control.RecordPreparation(admissionContext(t), runID, 2, controlBase); !errors.Is(err, ErrRunDeadlinePassed) {
		t.Fatalf("preparation past deadline: %v", err)
	}
	requireUnchanged(t, f.db, runID, before)
	f.now = deadline.Add(24 * time.Hour)
	stopped := mustStop(t, f.control, runID, 2, "block", "base_moved", "stopped after deadline")
	if stopped.Position != controlPosition("blocked", "done") || stopped.Stop.Phase != "preparing" {
		t.Fatalf("stop past deadline: %+v", stopped)
	}

	queued := f.admit(t, "queued", admissionRequest)
	f.now = admissionTime().Add(48 * time.Hour)
	mustStop(t, f.control, queued, 1, "exhaust_budget", "budget_limit", "deadline")
}

// C2: full object ID, equal to the request's expected base when present, set once.
func TestRunControlRecordPreparationGuards(t *testing.T) {
	f := newRunControlFixture(t)
	started := func(t *testing.T, key, body string) string {
		runID := f.admit(t, key, body)
		mustStart(t, f.control, runID, 1)
		return runID
	}
	free := started(t, "free", admissionRequest)
	invalid := []string{"", "main", " " + controlBase, controlBase + "\n", controlBase[:39], controlBase + "0",
		strings.Repeat("g", 40), strings.Repeat("a", 63), strings.Repeat("a", 65), "0x" + controlBase[:38]}
	before := readStoredControl(t, f.db, free)
	for _, base := range invalid {
		if control, err := f.control.RecordPreparation(admissionContext(t), free, 2, base); control != nil || !errors.Is(err, ErrInvalidBaseCommit) {
			t.Errorf("base %q: present=%v error=%v", base, control != nil, err)
		}
	}
	requireUnchanged(t, f.db, free, before)
	// Without an expected base any full ID is accepted, normalized to lowercase.
	sha256Base := strings.Repeat("AB", 32)
	if got := mustPrepare(t, f.control, free, 2, sha256Base); got.BaseCommit != strings.ToLower(sha256Base) {
		t.Fatalf("64-hex base not normalized: %q", got.BaseCommit)
	}
	if stored := readStoredControl(t, f.db, free); stored.BaseCommit.String != strings.ToLower(sha256Base) {
		t.Fatalf("stored base: %+v", stored)
	}

	expected := started(t, "expected", requestWithExpectedBase(strings.ToUpper(controlBase)))
	before = readStoredControl(t, f.db, expected)
	for _, base := range []string{controlOtherBase, strings.Repeat("a", 64), controlBase[:38] + "00"} {
		if control, err := f.control.RecordPreparation(admissionContext(t), expected, 2, base); control != nil || !errors.Is(err, ErrBaseCommitMismatch) {
			t.Errorf("mismatching base %q: present=%v error=%v", base, control != nil, err)
		}
	}
	requireUnchanged(t, f.db, expected, before)
	if got := mustPrepare(t, f.control, expected, 2, controlBase); got.BaseCommit != controlBase {
		t.Fatalf("case-insensitive match not accepted: %q", got.BaseCommit)
	}

	// Set once: a base already present (direct-SQL fixture while still preparing)
	// cannot be replaced by C2; T4 aborts the whole command.
	preset := started(t, "preset", admissionRequest)
	insertFixtureTransition(t, f.db, preset, 3, [2]string{"running", "preparing"}, [2]string{"running", "preparing"})
	execFixture(t, f.db, `UPDATE implementation_run_control SET version = 3, base_commit = ? WHERE run_id = ?`, controlBase, preset)
	before = readStoredControl(t, f.db, preset)
	if control, err := f.control.RecordPreparation(admissionContext(t), preset, 3, controlOtherBase); control != nil || err == nil {
		t.Fatal("C2 replaced a base commit that was already set")
	}
	requireUnchanged(t, f.db, preset, before)
}

// C16: code↔event per D2, non-empty message; nothing changes on rejection.
func TestRunControlStopGuards(t *testing.T) {
	f := newRunControlFixture(t)
	runID := f.admit(t, "key", admissionRequest)
	mustStart(t, f.control, runID, 1)
	before := readStoredControl(t, f.db, runID)
	for code, mapping := range controlStopCodes {
		for _, event := range []string{"block", "exhaust_budget", "fail", "start", "preparation_ready", "succeed", ""} {
			if event == mapping[0] {
				continue
			}
			_, err := f.control.Stop(admissionContext(t), runID, 2, RunStopRequest{Event: implementation.RunEvent(event), Code: implementation.StopCode(code), Message: "m"})
			var codeErr *implementation.StopCodeError
			if !errors.As(err, &codeErr) && !errors.Is(err, implementation.ErrIllegalTransition) {
				t.Errorf("event %q with code %q: %v", event, code, err)
			}
		}
	}
	for _, code := range []string{"", "BASE_MOVED", "deadline", "timeout"} {
		_, err := f.control.Stop(admissionContext(t), runID, 2, RunStopRequest{Event: "block", Code: implementation.StopCode(code), Message: "m"})
		var codeErr *implementation.StopCodeError
		if !errors.As(err, &codeErr) {
			t.Errorf("unknown code %q: %v", code, err)
		}
	}
	for _, message := range []string{"", " ", "\t\n"} {
		if _, err := f.control.Stop(admissionContext(t), runID, 2, RunStopRequest{Event: "block", Code: "base_moved", Message: message}); !errors.Is(err, ErrStopMessageRequired) {
			t.Errorf("message %q: %v", message, err)
		}
	}
	requireUnchanged(t, f.db, runID, before)
}

// A requirements_incomplete stop sets spec_status=blocked even when T4 has frozen
// a ready spec; any other stop leaves the ready spec alone.
func TestRunControlRequirementsIncompleteBlocksSpec(t *testing.T) {
	f := newRunControlFixture(t)
	readySpec := func(t *testing.T, key string) string {
		runID := f.admit(t, key, admissionRequest)
		mustStart(t, f.control, runID, 1)
		mustPrepare(t, f.control, runID, 2, controlBase)
		// Fixture: nothing in 005b sets a ready spec (C3 arrives in 005d).
		insertFixtureTransition(t, f.db, runID, 4, [2]string{"running", "planning"}, [2]string{"running", "planning"})
		execFixture(t, f.db, `UPDATE implementation_run_control SET version = 4, spec_status = 'ready' WHERE run_id = ?`, runID)
		return runID
	}
	blocked := readySpec(t, "requirements")
	stopped := mustStop(t, f.control, blocked, 4, "block", "requirements_incomplete", "requirement R2 is missing")
	if stopped.SpecStatus != "blocked" || readStoredControl(t, f.db, blocked).SpecStatus != "blocked" {
		t.Fatalf("requirements_incomplete did not block the spec: %+v", stopped)
	}
	other := readySpec(t, "other")
	if stopped := mustStop(t, f.control, other, 4, "block", "invalid_plan", "plan invalid"); stopped.SpecStatus != "ready" {
		t.Fatalf("other stop changed the spec: %+v", stopped)
	}
}

// Direct SQL cannot bypass T2–T6.
func TestRunControlTriggersRejectDirectSQL(t *testing.T) {
	const (
		lockStep  = "run control changes only with its transition record"
		terminal  = "terminal run control is immutable"
		onceSet   = "run control fact is set once"
		appendLog = "run transitions are append-only"
		noDelete  = "run control is never deleted"
		mirror    = "implementation_runs.state mirrors run control"
	)
	f := newRunControlFixture(t)

	t.Run("T2 lock-step", func(t *testing.T) {
		runID := f.admit(t, "t2", admissionRequest)
		before := readStoredControl(t, f.db, runID)
		execAborts(t, f.db, lockStep, `UPDATE implementation_run_control SET version = 2, state = 'running', phase = 'preparing' WHERE run_id = ?`, runID)
		execAborts(t, f.db, lockStep, `UPDATE implementation_run_control SET updated_at = 'changed' WHERE run_id = ?`, runID)
		insertFixtureTransition(t, f.db, runID, 3, [2]string{"queued", "queued"}, [2]string{"running", "preparing"})
		execAborts(t, f.db, lockStep, `UPDATE implementation_run_control SET version = 3, state = 'running', phase = 'preparing' WHERE run_id = ?`, runID)
		insertFixtureTransition(t, f.db, runID, 2, [2]string{"queued", "queued"}, [2]string{"running", "preparing"})
		execAborts(t, f.db, lockStep, `UPDATE implementation_run_control SET version = 2, state = 'running', phase = 'planning' WHERE run_id = ?`, runID)
		execAborts(t, f.db, lockStep, `UPDATE implementation_run_control SET version = 2, state = 'blocked', phase = 'done', stop_code = 'base_moved', stop_message = 'x', stop_phase = 'queued' WHERE run_id = ?`, runID)
		before.Transitions = 2
		requireUnchanged(t, f.db, runID, before)

		other := f.admit(t, "t2-from", admissionRequest)
		insertFixtureTransition(t, f.db, other, 2, [2]string{"running", "preparing"}, [2]string{"running", "preparing"})
		execAborts(t, f.db, lockStep, `UPDATE implementation_run_control SET version = 2, state = 'running', phase = 'preparing' WHERE run_id = ?`, other)
	})

	t.Run("T3 terminal", func(t *testing.T) {
		runID := f.admit(t, "t3", admissionRequest)
		mustStop(t, f.control, runID, 1, "block", "base_moved", "stopped")
		insertFixtureTransition(t, f.db, runID, 3, [2]string{"blocked", "done"}, [2]string{"blocked", "done"})
		before := readStoredControl(t, f.db, runID)
		execAborts(t, f.db, terminal, `UPDATE implementation_run_control SET version = 3, stop_message = 'rewritten' WHERE run_id = ?`, runID)
		requireUnchanged(t, f.db, runID, before)
	})

	t.Run("T4 once-set", func(t *testing.T) {
		planning := [2]string{"running", "planning"}
		// Each run is in planning at version 4 with base, a ready spec and a supplied
		// plan (the last two by fixture: setting a pending fact once is allowed), and
		// has a version-5 transition record to the given position.
		frozen := func(key string, next [2]string) string {
			runID := f.admit(t, key, admissionRequest)
			mustStart(t, f.control, runID, 1)
			mustPrepare(t, f.control, runID, 2, controlBase)
			insertFixtureTransition(t, f.db, runID, 4, planning, planning)
			execFixture(t, f.db, `UPDATE implementation_run_control SET version = 4, spec_status = 'ready', plan_origin = 'supplied' WHERE run_id = ?`, runID)
			insertFixtureTransition(t, f.db, runID, 5, planning, next)
			return runID
		}
		changes := []string{
			`base_commit = '` + controlOtherBase + `'`, `base_commit = NULL`,
			`spec_status = 'pending'`, `plan_origin = 'generated'`, `plan_origin = 'pending'`,
		}

		running := frozen("t4-running", planning)
		before := readStoredControl(t, f.db, running)
		for _, change := range append(changes, `spec_status = 'blocked'`) {
			execAborts(t, f.db, onceSet, `UPDATE implementation_run_control SET version = 5, `+change+` WHERE run_id = ?`, running)
		}
		requireUnchanged(t, f.db, running, before)

		// Inside a terminal commit the only permitted change is spec_status → blocked.
		stopped := frozen("t4-terminal", [2]string{"blocked", "done"})
		stop := `version = 5, state = 'blocked', phase = 'done', stop_code = 'requirements_incomplete', stop_message = 'fixture', stop_phase = 'planning'`
		before = readStoredControl(t, f.db, stopped)
		for _, change := range changes {
			execAborts(t, f.db, onceSet, `UPDATE implementation_run_control SET `+stop+`, `+change+` WHERE run_id = ?`, stopped)
		}
		requireUnchanged(t, f.db, stopped, before)
		execFixture(t, f.db, `UPDATE implementation_run_control SET `+stop+`, spec_status = 'blocked' WHERE run_id = ?`, stopped)
		if got := readStoredControl(t, f.db, stopped); got.SpecStatus != "blocked" || got.State != "blocked" {
			t.Fatalf("terminal commit could not block the spec: %+v", got)
		}
	})

	t.Run("T5 append-only", func(t *testing.T) {
		runID := f.admit(t, "t5", admissionRequest)
		mustStart(t, f.control, runID, 1)
		before := readStoredControl(t, f.db, runID)
		execAborts(t, f.db, appendLog, `UPDATE implementation_transitions SET event = 'rewritten' WHERE run_id = ?`, runID)
		execAborts(t, f.db, appendLog, `DELETE FROM implementation_transitions WHERE run_id = ?`, runID)
		execAborts(t, f.db, noDelete, `DELETE FROM implementation_run_control WHERE run_id = ?`, runID)
		requireUnchanged(t, f.db, runID, before)
	})

	t.Run("T6 mirror", func(t *testing.T) {
		runID := f.admit(t, "t6", admissionRequest)
		execAborts(t, f.db, mirror, `UPDATE implementation_runs SET state = 'running' WHERE id = ?`, runID)
		execAborts(t, f.db, mirror, `UPDATE implementation_runs SET state = 'succeeded' WHERE id = ?`, runID)
		execFixture(t, f.db, `UPDATE implementation_runs SET state = 'queued' WHERE id = ?`, runID)
		execFixture(t, f.db, `UPDATE implementation_runs SET id = id WHERE 0`) // lockAdmission's reservation
		mustStart(t, f.control, runID, 1)
		if stored := readStoredControl(t, f.db, runID); stored.RunState != "running" {
			t.Fatalf("mirror did not follow control: %+v", stored)
		}
		execAborts(t, f.db, mirror, `UPDATE implementation_runs SET state = 'queued' WHERE id = ?`, runID)
		mustStop(t, f.control, runID, 2, "fail", "internal_error", "crash")
		if stored := readStoredControl(t, f.db, runID); stored.RunState != "failed" {
			t.Fatalf("mirror did not follow the stop: %+v", stored)
		}
	})
}

// G-atomic: a native COMMIT failure leaves no partial state and discards the connection.
func TestRunControlCommitFailureDiscardsConnection(t *testing.T) {
	for _, command := range []string{"start", "preparation", "stop"} {
		t.Run(command, func(t *testing.T) {
			f := newRunControlFixture(t)
			runID := f.admit(t, "key", admissionRequest)
			version := int64(1)
			if command == "preparation" {
				mustStart(t, f.control, runID, 1)
				version = 2
			}
			f.db.SetMaxOpenConns(1)
			independent := admissionDB(t, f.path, false)
			before := readStoredControl(t, independent, runID)
			execFixture(t, f.db, `CREATE TABLE control_commit_parent(id INTEGER PRIMARY KEY);
CREATE TABLE control_commit_probe(ref INTEGER REFERENCES control_commit_parent(id) DEFERRABLE INITIALLY DEFERRED);
CREATE TRIGGER control_commit_failure AFTER UPDATE ON implementation_run_control BEGIN INSERT INTO control_commit_probe VALUES (123); END;`)
			run := func() (*RunControl, error) {
				switch command {
				case "start":
					return f.control.Start(admissionContext(t), runID, version)
				case "preparation":
					return f.control.RecordPreparation(admissionContext(t), runID, version, controlBase)
				}
				return f.control.Stop(admissionContext(t), runID, version, RunStopRequest{Event: "block", Code: "requirements_incomplete", Message: "m"})
			}
			if control, err := run(); control != nil || err == nil || !strings.Contains(err.Error(), "commit ") {
				t.Fatalf("native commit failure: present=%v error=%v", control != nil, err)
			}
			requireUnchanged(t, independent, runID, before)
			var probes int
			if err := independent.QueryRow(`SELECT count(*) FROM control_commit_probe`).Scan(&probes); err != nil || probes != 0 {
				t.Fatalf("probe rows survived: %d %v", probes, err)
			}
			if _, err := independent.Exec(`DROP TRIGGER control_commit_failure`); err != nil {
				t.Fatal("writer lock leaked after failed commit:", err)
			}
			if control, err := run(); err != nil || control.Version != version+1 {
				t.Fatal("native transaction retained after failed commit:", err)
			}
		})
	}
}

func TestRunControlReopenKeepsState(t *testing.T) {
	f := newRunControlFixture(t)
	runID := f.admit(t, "key", requestWithExpectedBase(controlBase))
	mustStart(t, f.control, runID, 1)
	prepared := mustPrepare(t, f.control, runID, 2, controlBase)
	stored := readStoredControl(t, f.db, runID)
	if err := f.db.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := admissionDB(t, f.path, false)
	if loaded := mustLoadControl(t, f.repo(t, reopened), runID); !reflect.DeepEqual(loaded, prepared) {
		t.Fatalf("reopened snapshot:\n got %+v\nwant %+v", loaded, prepared)
	}
	requireUnchanged(t, reopened, runID, stored)
	stopped := mustStop(t, f.repo(t, reopened), runID, 3, "block", "out_of_scope", "after reopen")
	if stopped.Version != 4 || stopped.BaseCommit != controlBase {
		t.Fatalf("command after reopen: %+v", stopped)
	}
}

// Concurrent writers on one run, each on its own handle: exactly one winner.
func TestRunControlConcurrentWriters(t *testing.T) {
	f := newRunControlFixture(t)
	runID := f.admit(t, "key", admissionRequest)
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
			if i%2 == 0 {
				_, errs[i] = repos[i].Start(ctx, runID, 1)
			} else {
				_, errs[i] = repos[i].Stop(ctx, runID, 1, RunStopRequest{Event: "block", Code: "base_moved", Message: fmt.Sprint("contender ", i)})
			}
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
	if winners != 1 || stored.Version != 2 || stored.Transitions != 1 {
		t.Fatalf("winners=%d version=%d transitions=%d", winners, stored.Version, stored.Transitions)
	}
}
