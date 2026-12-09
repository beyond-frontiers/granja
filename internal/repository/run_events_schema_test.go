package repository

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
)

// eventTriggers are the triggers migration 013 adds, by name, written by hand.
var eventTriggers = []string{
	"implementation_events_event_once",
	"implementation_events_no_delete",
	"implementation_events_no_update",
	"implementation_events_rowid_once",
	"implementation_events_terminal_insert",
}

// The 013 guard messages, written by hand.
const (
	eventRowidOnce      = "UNIQUE constraint failed: implementation_events.rowid"
	eventOnce           = "UNIQUE constraint failed: implementation_events.run_id, implementation_events.producer, implementation_events.event_id"
	eventTerminalInsert = "terminal run takes no events"
	eventAppendOnly     = "run events are append-only"
	eventInsertColumns  = `run_id, producer, event_id, content_sha256, command, outcome_version, outcome`
)

// eventGuardRuns are a running run with one recorded event and a stopped run.
type eventGuardRuns struct {
	running, stopped string
}

func (f *runControlFixture) eventGuardRuns(t *testing.T, key string) eventGuardRuns {
	t.Helper()
	run, _, claim := f.startedImplementer(t, key, "")
	run.deliver(t, eventOf(claim, "report-1", reportOf(candidateX)))
	stopped, _, _ := f.startedImplementer(t, key+"-stopped", "")
	stopped.stop(t, RunStopRequest{Event: "fail", Code: "internal_error", Message: "x"})
	return eventGuardRuns{running: run.id, stopped: stopped.id}
}

// Every 013 guard refuses every statement form that reaches it and leaves the
// table unchanged; each probe gets fresh rows.
func TestDispatchEventTriggersRejectDirectSQL(t *testing.T) {
	f := newBudgetFixture(t)
	insertForms := []struct{ name, verb, suffix string }{
		{"insert", "INSERT INTO", ""},
		{"insert_or_replace", "INSERT OR REPLACE INTO", ""},
		{"replace", "REPLACE INTO", ""},
		{"insert_or_ignore", "INSERT OR IGNORE INTO", ""},
		{"on_conflict_do_update", "INSERT INTO", " ON CONFLICT DO UPDATE SET content_sha256 = excluded.content_sha256"},
	}
	inserts := []struct {
		name, message, query string
		args                 func(g eventGuardRuns) []any
	}{
		{"event", eventOnce, `%s implementation_events (` + eventInsertColumns + `)
			SELECT run_id, producer, event_id, 'other', command, outcome_version, outcome FROM implementation_events WHERE run_id = ?`,
			func(g eventGuardRuns) []any { return []any{g.running} }},
		{"rowid", eventRowidOnce, `%s implementation_events (rowid, ` + eventInsertColumns + `)
			SELECT rowid, run_id, producer, 'fresh-event', content_sha256, command, outcome_version, outcome FROM implementation_events WHERE run_id = ?`,
			func(g eventGuardRuns) []any { return []any{g.running} }},
		{"terminal", eventTerminalInsert, `%s implementation_events (` + eventInsertColumns + `)
			SELECT ?, producer, 'fresh-event', content_sha256, command, outcome_version, outcome FROM implementation_events WHERE run_id = ?`,
			func(g eventGuardRuns) []any { return []any{g.stopped, g.running} }},
	}
	for i, probe := range inserts {
		for _, form := range insertForms {
			t.Run("insert/"+probe.name+"/"+form.name, func(t *testing.T) {
				g := f.eventGuardRuns(t, fmt.Sprintf("event-insert-%d-%s", i, form.name))
				requireGuardAborts(t, f.db, "implementation_events", probe.name+" "+form.name, []string{probe.message},
					fmt.Sprintf(probe.query, form.verb)+form.suffix, probe.args(g)...)
			})
		}
	}
	updates := []struct{ name, set string }{
		{"content_sha256", "content_sha256 = 'other'"},
		{"command", "command = 'fail_attempt'"},
		{"outcome_version", "outcome_version = outcome_version + 1"},
		{"outcome", "outcome = '{\"evidence_id\":\"other\"}'"},
		{"run_id", "run_id = 'other'"},
		{"producer", "producer = 'dispatcher'"},
		{"event_id", "event_id = 'other'"},
		{"free_rowid", "rowid = 1000000"},
	}
	for i, probe := range updates {
		for _, form := range dispatchUpdateForms {
			t.Run("update/"+probe.name+"/"+form.name, func(t *testing.T) {
				g := f.eventGuardRuns(t, fmt.Sprintf("event-update-%d-%s", i, form.name))
				requireGuardAborts(t, f.db, "implementation_events", probe.name+" "+form.name, []string{eventAppendOnly},
					form.verb+` implementation_events SET `+probe.set+` WHERE run_id = ?`, g.running)
			})
		}
	}
	t.Run("delete", func(t *testing.T) {
		g := f.eventGuardRuns(t, "event-delete")
		requireGuardAborts(t, f.db, "implementation_events", "delete", []string{eventAppendOnly},
			`DELETE FROM implementation_events WHERE run_id = ?`, g.running)
	})
}

// Migration 013 is idempotent: re-running every migration over a database with
// events changes no row and no schema object, and leaves exactly 013's triggers.
func TestDispatchEventMigrationIdempotent(t *testing.T) {
	f := newBudgetFixture(t)
	f.eventGuardRuns(t, "migrate")
	before := tableRows(t, f.db, "implementation_events")
	if len(before) != 1 {
		t.Fatalf("event rows: %v", before)
	}
	schema := schemaObjects(t, f.db)
	for range 2 {
		if err := RunMigrations(admissionContext(t), f.db, "../../migrations"); err != nil {
			t.Fatal(err)
		}
		if after := tableRows(t, f.db, "implementation_events"); !reflect.DeepEqual(after, before) {
			t.Fatalf("re-running migrations changed implementation_events:\nbefore %v\nafter  %v", before, after)
		}
		if !reflect.DeepEqual(schemaObjects(t, f.db), schema) {
			t.Fatal("re-running migrations changed the schema")
		}
	}
	var events []string
	for name := range triggerNames(t, f.db) {
		if strings.HasPrefix(name, "implementation_events_") {
			events = append(events, name)
		}
	}
	sort.Strings(events)
	if !reflect.DeepEqual(events, eventTriggers) {
		t.Fatalf("013 triggers:\n got %v\nwant %v", events, eventTriggers)
	}
}

// Old database (proposal §8 007c): a 001–012 database holding queued, running
// (claimed, start running) and terminal runs, all built by commands. Before 013
// DeliverEvent fails, is not a rejection and changes nothing, while a Stop (no
// event identity) still commits; applying 013 twice changes no row; afterwards
// DeliverEvent records and replays on the running run.
func TestDispatchEventOldDatabaseUpgrade(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pre-013.db")
	db := admissionDB(t, path, false)
	for _, file := range migrationFiles(t) {
		if filepath.Base(file) >= "013" {
			continue
		}
		content, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		execFixture(t, db, string(content))
	}
	f := &runControlFixture{path: path, db: db, now: admissionTime()}
	f.profiles = profileRegistry(t, db, profileConfig("revision-1"))
	publishProfile(t, f.profiles, admissionPolicy())
	f.control = f.repo(t, db)
	queued := f.admit(t, "old-queued", admissionRequest)
	stoppedLater := f.admit(t, "old-stopped-later", admissionRequest)
	running, x, claim := f.startedImplementer(t, "old-running", "")
	terminal, _, _ := f.startedImplementer(t, "old-terminal", "")
	terminal.stop(t, RunStopRequest{Event: "fail", Code: "internal_error", Message: "x"})

	tables := []string{"implementation_runs", "implementation_run_control", "implementation_transitions", "implementation_evidence",
		"implementation_evidence_items", "implementation_binding_items", "implementation_tasks", "implementation_attempts",
		"implementation_invocations", "implementation_allowance_uses", "implementation_spend", "implementation_claims",
		"implementation_effects"}
	before := map[string][]string{}
	for _, table := range tables {
		before[table] = tableRows(t, db, table)
	}
	requireRows := func(when string) {
		t.Helper()
		for _, table := range tables {
			if after := tableRows(t, db, table); !reflect.DeepEqual(after, before[table]) {
				t.Fatalf("%s changed %s:\nbefore %v\nafter  %v", when, table, before[table], after)
			}
		}
	}

	request := eventOf(claim, "report-1", reportOf(candidateX))
	_, _, err := f.control.DeliverEvent(admissionContext(t), request)
	var rejected *EventRejectedError
	if err == nil || errors.As(err, &rejected) || !strings.Contains(err.Error(), "implementation_events") {
		t.Fatalf("delivery before 013: %T %v", err, err)
	}
	requireRows("a delivery refused before 013")
	mustStop(t, f.control, stoppedLater, 1, "fail", "internal_error", "x")
	for _, table := range tables {
		before[table] = tableRows(t, db, table)
	}

	var schema []string
	for i := range 2 {
		if err := RunMigrations(admissionContext(t), db, "../../migrations"); err != nil {
			t.Fatal(err)
		}
		requireRows("migration 013")
		if i == 1 && !reflect.DeepEqual(schema, schemaObjects(t, db)) {
			t.Fatal("re-running migrations changed the schema")
		}
		schema = schemaObjects(t, db)
	}

	outcome := running.deliver(t, request)
	running.redeliver(t, request, outcome)
	if attempt := storedAttemptByID(t, db, running.id, x.ID); attempt.State != "reported" {
		t.Fatalf("attempt X after the upgrade: %+v", attempt)
	}
	if events := readEvents(t, db, running.id); len(events) != 1 || events[0].Producer != "invocation:"+x.ID {
		t.Fatalf("events after the upgrade: %+v", events)
	}
	mustStart(t, f.control, queued, 1)
	if stored := readStoredControl(t, db, terminal.id); stored.State != "failed" {
		t.Fatalf("terminal run after the upgrade: %+v", stored)
	}
}
