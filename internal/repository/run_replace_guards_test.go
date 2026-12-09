package repository

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

// Migration 010 guards every uniqueness constraint of the append-only and
// never-deleted 005–008 tables, the implicit rowid included, against
// REPLACE-style conflict resolution. Each duplicate-key guard raises the text
// SQLite itself reports for its constraint on a plain INSERT (run_control's
// run_id guard states its rule instead); the extended code
// SQLITE_CONSTRAINT_TRIGGER tells the guard apart from the native constraint.

// guardedRun is a running run holding real rows in every guarded table, all
// written through the repository commands: transitions and the control row, a
// planning invocation and its allowance use, specification, plan and task-check
// evidence (one item), binding items, tasks and an active attempt.
type guardedRun struct {
	*taskRun
	spec, check *RecordedEvidence
	attempt     *RunAttempt
}

func (f *runControlFixture) guardedRun(t *testing.T, key string) *guardedRun {
	t.Helper()
	run := f.planningRun(t, key, taskRequest(taskPlan, ""))
	run.invoke(t, planningInvocation("plan-1"))
	spec := run.record(t, specificationEvidence())
	run.acceptPlanning(t, spec.ID, run.record(t, planEvidence(`{}`, digestOf(taskPlanCanonical))).ID)
	attempt := run.begin(t, "U1")
	check := run.record(t, taskCheckEvidence("U1", candidateX, "pass", "C1"))
	return &guardedRun{taskRun: run, spec: spec, check: check, attempt: attempt}
}

func (r *guardedRun) runID() []any     { return []any{r.id} }
func (r *guardedRun) specID() []any    { return []any{r.spec.ID} }
func (r *guardedRun) checkID() []any   { return []any{r.check.ID} }
func (r *guardedRun) attemptID() []any { return []any{r.attempt.ID} }

// The guard messages, written by hand: SQLite's own text for each constraint,
// except run_control's, which states its rule.
const (
	controlRunIDOnce       = "run control is written once; only an identical re-insert is ignored"
	transitionVersionOnce  = "UNIQUE constraint failed: implementation_transitions.run_id, implementation_transitions.version"
	evidenceIDOnce         = "UNIQUE constraint failed: implementation_evidence.id"
	evidenceVersionOnce    = "UNIQUE constraint failed: implementation_evidence.run_id, implementation_evidence.recorded_version"
	evidenceItemTargetOnce = "UNIQUE constraint failed: implementation_evidence_items.evidence_id, implementation_evidence_items.target_type, implementation_evidence_items.target_id"
	taskOnce               = "UNIQUE constraint failed: implementation_tasks.run_id, implementation_tasks.task_id"
	attemptIDOnce          = "UNIQUE constraint failed: implementation_attempts.id"
	attemptOrdinalOnce     = "UNIQUE constraint failed: implementation_attempts.run_id, implementation_attempts.task_id, implementation_attempts.role, implementation_attempts.ordinal"
	attemptOneActiveOnce   = "UNIQUE constraint failed: implementation_attempts.run_id, implementation_attempts.task_id"
	invocationOnce         = "UNIQUE constraint failed: implementation_invocations.run_id, implementation_invocations.invocation_id"
	allowanceOrdinalOnce   = "UNIQUE constraint failed: implementation_allowance_uses.run_id, implementation_allowance_uses.allowance, implementation_allowance_uses.scope_key, implementation_allowance_uses.ordinal"
	allowanceUseOnce       = "UNIQUE constraint failed: implementation_allowance_uses.run_id, implementation_allowance_uses.allowance, implementation_allowance_uses.scope_key, implementation_allowance_uses.use_id"

	controlRowidOnce    = "UNIQUE constraint failed: implementation_run_control.rowid"
	transitionRowidOnce = "UNIQUE constraint failed: implementation_transitions.rowid"
	evidenceRowidOnce   = "UNIQUE constraint failed: implementation_evidence.rowid"
	itemRowidOnce       = "UNIQUE constraint failed: implementation_evidence_items.rowid"
	taskRowidOnce       = "UNIQUE constraint failed: implementation_tasks.rowid"
	attemptRowidOnce    = "UNIQUE constraint failed: implementation_attempts.rowid"
	invocationRowidOnce = "UNIQUE constraint failed: implementation_invocations.rowid"
	allowanceRowidOnce  = "UNIQUE constraint failed: implementation_allowance_uses.rowid"
)

const (
	controlInsertColumns = `run_id, version, state, phase, spec_status, plan_origin, base_commit, candidate_head,
		stop_code, stop_message, stop_phase, stop_task_id, stop_attempt_id, updated_at`
	transitionInsertColumns = `run_id, version, command, event, from_state, from_phase, to_state, to_phase, evidence_ids, at`
	evidenceInsertColumns   = `id, run_id, purpose, producer_role, task_id, attempt_id, base_commit, candidate_head, result,
		artifact_sha256, detail, recorded_version`
	itemInsertColumns       = `evidence_id, target_type, target_id, outcome`
	taskInsertColumns       = `run_id, task_id, title, position, depends_on, check_ids, state`
	attemptInsertColumns    = `id, run_id, task_id, role, ordinal, state, started_version`
	invocationInsertColumns = `run_id, invocation_id, kind, gate, started_version, started_at, deadline_at`
	allowanceInsertColumns  = `run_id, allowance, scope_key, ordinal, use_id, used_version`
)

// replaceProbe is a direct-SQL insert that rewrites one existing row of a
// guardedRun and conflicts with exactly one uniqueness constraint, so only one
// guard can fire; every CHECK stays satisfied. A rowid probe names the existing
// row's rowid with new declared keys, on a row no foreign key references, so on
// a database without its guard REPLACE overwrites the row in place.
type replaceProbe struct {
	table, constraint string
	message           string // the guard's RAISE(ABORT) text
	columns, source   string // source: VALUES (…) or SELECT … WHERE …
	set               string // ON CONFLICT DO UPDATE SET clause
	args              func(*guardedRun) []any
}

var replaceProbes = []replaceProbe{
	{"implementation_run_control", "primary_key", controlRunIDOnce, controlInsertColumns,
		`SELECT run_id, version, 'failed', 'done', spec_status, plan_origin, base_commit, candidate_head,
			'internal_error', 'rewritten', phase, NULL, NULL, updated_at FROM implementation_run_control WHERE run_id = ?`,
		"state = excluded.state", (*guardedRun).runID},
	{"implementation_transitions", "primary_key", transitionVersionOnce, transitionInsertColumns,
		`VALUES (?, 2, 'rewritten', 'rewritten', 'queued', 'queued', 'running', 'preparing', '[]', 'rewritten')`,
		"command = excluded.command", (*guardedRun).runID},
	{"implementation_evidence", "primary_key", evidenceIDOnce, evidenceInsertColumns,
		`SELECT id, run_id, purpose, producer_role, task_id, attempt_id, base_commit, candidate_head, 'fail',
			artifact_sha256, detail, recorded_version + 1000 FROM implementation_evidence WHERE id = ?`,
		"result = excluded.result", (*guardedRun).specID},
	{"implementation_evidence", "run_id_recorded_version", evidenceVersionOnce, evidenceInsertColumns,
		`SELECT 'fresh-evidence-' || run_id, run_id, purpose, producer_role, task_id, attempt_id, base_commit, candidate_head, 'fail',
			artifact_sha256, detail, recorded_version FROM implementation_evidence WHERE id = ?`,
		"result = excluded.result", (*guardedRun).specID},
	{"implementation_evidence_items", "primary_key", evidenceItemTargetOnce, itemInsertColumns,
		`SELECT evidence_id, target_type, target_id, 'mismatch' FROM implementation_evidence_items WHERE evidence_id = ?`,
		"outcome = excluded.outcome", (*guardedRun).checkID},
	{"implementation_tasks", "primary_key", taskOnce, taskInsertColumns,
		`SELECT run_id, task_id, 'rewritten', position, depends_on, check_ids, 'done'
			FROM implementation_tasks WHERE run_id = ? AND task_id = 'U1'`,
		"state = excluded.state", (*guardedRun).runID},
	{"implementation_attempts", "primary_key", attemptIDOnce, attemptInsertColumns,
		`SELECT id, run_id, task_id, role, ordinal + 1000, 'failed', started_version FROM implementation_attempts WHERE id = ?`,
		"state = excluded.state", (*guardedRun).attemptID},
	{"implementation_attempts", "run_id_task_id_role_ordinal", attemptOrdinalOnce, attemptInsertColumns,
		`SELECT 'fresh-attempt-' || run_id, run_id, task_id, role, ordinal, 'failed', started_version FROM implementation_attempts WHERE id = ?`,
		"state = excluded.state", (*guardedRun).attemptID},
	{"implementation_attempts", "one_active", attemptOneActiveOnce, attemptInsertColumns,
		`SELECT 'fresh-attempt-' || run_id, run_id, task_id, role, ordinal + 1000, 'active', started_version FROM implementation_attempts WHERE id = ?`,
		"ordinal = excluded.ordinal", (*guardedRun).attemptID},
	{"implementation_invocations", "primary_key", invocationOnce, invocationInsertColumns,
		`SELECT run_id, invocation_id, kind, gate, started_version, started_at, '2999-01-01T00:00:00Z'
			FROM implementation_invocations WHERE run_id = ? AND invocation_id = 'plan-1'`,
		"deadline_at = excluded.deadline_at", (*guardedRun).runID},
	{"implementation_allowance_uses", "primary_key", allowanceOrdinalOnce, allowanceInsertColumns,
		`SELECT run_id, allowance, scope_key, ordinal, 'rewritten', used_version
			FROM implementation_allowance_uses WHERE run_id = ? AND ordinal = 1`,
		"use_id = excluded.use_id", (*guardedRun).runID},
	{"implementation_allowance_uses", "use_id", allowanceUseOnce, allowanceInsertColumns,
		`SELECT run_id, allowance, scope_key, ordinal + 1000, use_id, used_version
			FROM implementation_allowance_uses WHERE run_id = ? AND ordinal = 1`,
		"ordinal = excluded.ordinal", (*guardedRun).runID},

	{"implementation_transitions", "rowid", transitionRowidOnce, "rowid, " + transitionInsertColumns,
		`SELECT rowid, run_id, version + 1000, 'rewritten', event, from_state, from_phase, to_state, to_phase, evidence_ids, at
			FROM implementation_transitions WHERE run_id = ? AND version = 2`,
		"command = excluded.command", (*guardedRun).runID},
	// The specification evidence has no items.
	{"implementation_evidence", "rowid", evidenceRowidOnce, "rowid, " + evidenceInsertColumns,
		`SELECT rowid, 'fresh-evidence-' || run_id, run_id, purpose, producer_role, task_id, attempt_id, base_commit, candidate_head, 'fail',
			artifact_sha256, detail, recorded_version + 1000 FROM implementation_evidence WHERE id = ?`,
		"result = excluded.result", (*guardedRun).specID},
	{"implementation_evidence_items", "rowid", itemRowidOnce, "rowid, " + itemInsertColumns,
		`SELECT rowid, evidence_id, target_type, 'C-rewritten', 'mismatch' FROM implementation_evidence_items WHERE evidence_id = ?`,
		"outcome = excluded.outcome", (*guardedRun).checkID},
	// U3 has no attempts.
	{"implementation_tasks", "rowid", taskRowidOnce, "rowid, " + taskInsertColumns,
		`SELECT rowid, run_id, 'U9', 'rewritten', position, depends_on, check_ids, 'done'
			FROM implementation_tasks WHERE run_id = ? AND task_id = 'U3'`,
		"state = excluded.state", (*guardedRun).runID},
	{"implementation_attempts", "rowid", attemptRowidOnce, "rowid, " + attemptInsertColumns,
		`SELECT rowid, 'fresh-attempt-' || run_id, run_id, task_id, role, ordinal + 1000, 'failed', started_version
			FROM implementation_attempts WHERE id = ?`,
		"state = excluded.state", (*guardedRun).attemptID},
	// plan-1 has no spend.
	{"implementation_invocations", "rowid", invocationRowidOnce, "rowid, " + invocationInsertColumns,
		`SELECT rowid, run_id, 'plan-rewritten', kind, gate, started_version, started_at, '2999-01-01T00:00:00Z'
			FROM implementation_invocations WHERE run_id = ? AND invocation_id = 'plan-1'`,
		"deadline_at = excluded.deadline_at", (*guardedRun).runID},
	{"implementation_allowance_uses", "rowid", allowanceRowidOnce, "rowid, " + allowanceInsertColumns,
		`SELECT rowid, run_id, allowance, scope_key, ordinal + 1000, 'rewritten', used_version
			FROM implementation_allowance_uses WHERE run_id = ? AND ordinal = 1`,
		"use_id = excluded.use_id", (*guardedRun).runID},
}

func (p replaceProbe) name() string { return p.table + "/" + p.constraint }

// conflictForms are every way an INSERT can meet an existing key.
var conflictForms = []struct{ name, verb string }{
	{"insert_or_replace", "INSERT OR REPLACE INTO"},
	{"replace", "REPLACE INTO"},
	{"insert_or_ignore", "INSERT OR IGNORE INTO"},
	{"insert", "INSERT INTO"},
	{"on_conflict_do_update", "INSERT INTO"},
}

func (p replaceProbe) statement(form, verb string) string {
	query := verb + " " + p.table + " (" + p.columns + ") " + p.source
	if form == "on_conflict_do_update" {
		query += " ON CONFLICT DO UPDATE SET " + p.set
	}
	return query
}

// tableRows is every row of a table, every column, in a stable order.
func tableRows(t *testing.T, db *sql.DB, table string) []string {
	t.Helper()
	rows, err := db.QueryContext(admissionContext(t), `SELECT * FROM `+table)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for rows.Next() {
		values := make([]any, len(columns))
		pointers := make([]any, len(columns))
		for i := range values {
			pointers[i] = &values[i]
		}
		if err := rows.Scan(pointers...); err != nil {
			t.Fatal(err)
		}
		for i, value := range values {
			if bytes, ok := value.([]byte); ok {
				values[i] = string(bytes)
			}
		}
		out = append(out, fmt.Sprintf("%#v", values))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	sort.Strings(out)
	return out
}

// triggerAbort reports whether err is a trigger's RAISE(ABORT) with one of messages.
func triggerAbort(err error, messages ...string) bool {
	var sqliteErr *sqlite.Error
	if !errors.As(err, &sqliteErr) || sqliteErr.Code() != sqlite3.SQLITE_CONSTRAINT_TRIGGER {
		return false
	}
	for _, message := range messages {
		if strings.HasSuffix(err.Error(), fmt.Sprintf(": %s (%d)", message, sqlite3.SQLITE_CONSTRAINT_TRIGGER)) {
			return true
		}
	}
	return false
}

// requireGuardAborts runs query and requires a trigger abort with one of
// messages that leaves every row of table as it was.
func requireGuardAborts(t *testing.T, db *sql.DB, table, what string, messages []string, query string, args ...any) {
	t.Helper()
	before := tableRows(t, db, table)
	_, err := db.ExecContext(admissionContext(t), query, args...)
	after := tableRows(t, db, table)
	if !triggerAbort(err, messages...) {
		t.Errorf("%s %s: statement was not aborted by the guard %q: %v; rows changed: %v (%d rows, then %d)\n%s",
			table, what, messages, err, !reflect.DeepEqual(before, after), len(before), len(after), query)
		return
	}
	if !reflect.DeepEqual(before, after) {
		t.Errorf("%s %s: aborted statement changed rows:\nbefore %v\nafter  %v", table, what, before, after)
	}
}

// Every guarded constraint, on a running run (so no terminal trigger can fire),
// rejects every conflict form and leaves its table unchanged. Each form gets a
// fresh run, so on a database without the guard one form's rewrite cannot hide
// the next form's.
func TestReplaceGuards(t *testing.T) {
	f := newBudgetFixture(t)
	for i, probe := range replaceProbes {
		t.Run(probe.name(), func(t *testing.T) {
			for _, form := range conflictForms {
				t.Run(form.name, func(t *testing.T) {
					run := f.guardedRun(t, fmt.Sprintf("guard-%d-%s", i, form.name))
					requireGuardAborts(t, f.db, probe.table, probe.constraint+" "+form.name, []string{probe.message},
						probe.statement(form.name, form.verb), probe.args(run)...)
				})
			}
		})
	}
}

// On a terminal run every conflict form still aborts, by the guard or by the
// table's terminal trigger (the order of BEFORE INSERT triggers is unspecified).
func TestReplaceGuardsTerminalRun(t *testing.T) {
	terminalMessages := map[string]string{
		"implementation_evidence":       "terminal run takes no evidence",
		"implementation_evidence_items": "terminal run takes no evidence",
		"implementation_tasks":          "terminal run's tasks and attempts are immutable",
		"implementation_attempts":       "terminal run's tasks and attempts are immutable",
		"implementation_invocations":    "terminal run takes no invocations",
		"implementation_allowance_uses": "terminal run takes no allowance uses",
	}
	f := newBudgetFixture(t)
	run := f.guardedRun(t, "terminal")
	run.stop(t, RunStopRequest{Event: "block", Code: "out_of_scope", Message: "x"})
	for _, probe := range replaceProbes {
		messages := []string{probe.message}
		if terminal, ok := terminalMessages[probe.table]; ok {
			messages = append(messages, terminal)
		}
		t.Run(probe.name(), func(t *testing.T) {
			for _, form := range conflictForms {
				requireGuardAborts(t, f.db, probe.table, probe.constraint+" "+form.name, messages,
					probe.statement(form.name, form.verb), probe.args(run)...)
			}
		})
	}
}

// Control: a REPLACE whose key is new to every constraint is a first write and
// succeeds like a plain INSERT, adding exactly its row.
func TestReplaceGuardsAllowNewRows(t *testing.T) {
	f := newBudgetFixture(t)
	run := f.guardedRun(t, "new-rows")
	for _, insert := range []struct {
		name, table, columns, source string
		args                         []any
	}{
		{"implementation_transitions", "implementation_transitions", transitionInsertColumns,
			`VALUES (?, 1000, 'fixture', 'fixture', 'running', 'implementing', 'running', 'implementing', '[]', 'fixture')`, run.runID()},
		{"implementation_evidence", "implementation_evidence", evidenceInsertColumns,
			`SELECT 'new-evidence', run_id, purpose, producer_role, task_id, attempt_id, base_commit, candidate_head, result,
				artifact_sha256, detail, 1000 FROM implementation_evidence WHERE id = ?`, run.specID()},
		{"implementation_evidence_items", "implementation_evidence_items", itemInsertColumns,
			`VALUES (?, 'check', 'C2', 'verified')`, run.checkID()},
		{"implementation_tasks", "implementation_tasks", taskInsertColumns,
			`VALUES (?, 'U9', 'fixture', 9, '[]', '[]', 'pending')`, run.runID()},
		{"implementation_attempts", "implementation_attempts", attemptInsertColumns,
			`VALUES ('new-attempt', ?, 'U3', 'implementer', 1, 'active', 1000)`, run.runID()},
		// U1 already has its active implementer attempt 1: only the ordinal is new.
		{"implementation_attempts_next_ordinal", "implementation_attempts", attemptInsertColumns,
			`VALUES ('next-attempt', ?, 'U1', 'implementer', 2, 'failed', 1000)`, run.runID()},
		{"implementation_invocations", "implementation_invocations", invocationInsertColumns,
			`VALUES (?, 'plan-new', 'planning', NULL, 1000, 'fixture', 'fixture')`, run.runID()},
		{"implementation_allowance_uses", "implementation_allowance_uses", allowanceInsertColumns,
			`VALUES (?, 'planning_attempt', '', 2, 'plan-new', 1000)`, run.runID()},
	} {
		t.Run(insert.name, func(t *testing.T) {
			before := tableRows(t, f.db, insert.table)
			execFixture(t, f.db, "INSERT OR REPLACE INTO "+insert.table+" ("+insert.columns+") "+insert.source, insert.args...)
			after := tableRows(t, f.db, insert.table)
			if len(after) != len(before)+1 {
				t.Fatalf("%s: %d rows after a first write, want %d", insert.table, len(after), len(before)+1)
			}
			for _, row := range before {
				if i := sort.SearchStrings(after, row); i == len(after) || after[i] != row {
					t.Fatalf("%s: a first write changed the existing row %s", insert.table, row)
				}
			}
		})
	}
}

// controlSelect selects a run's control row with some columns replaced by expressions.
func controlSelect(overrides map[string]string) string {
	var columns []string
	for _, column := range strings.Split(controlInsertColumns, ",") {
		column = strings.TrimSpace(column)
		if expression, ok := overrides[column]; ok {
			column = expression
		}
		columns = append(columns, column)
	}
	return "SELECT " + strings.Join(columns, ", ") + " FROM implementation_run_control WHERE run_id = ?"
}

type controlChange struct {
	name      string
	overrides map[string]string // each keeps every CHECK of the table satisfied
}

// run_control: a REPLACE that changes any column aborts on a queued, running or
// terminal run; an identical re-insert (what 005's backfill does on every start)
// changes nothing and is let through, so re-running the migrations keeps working.
func TestReplaceGuardsRunControl(t *testing.T) {
	f := newBudgetFixture(t)
	live := []controlChange{
		{"version", map[string]string{"version": "version + 5"}},
		{"state", map[string]string{"state": "'failed'", "phase": "'done'", "stop_code": "'internal_error'",
			"stop_message": "'rewritten'", "stop_phase": "phase"}},
		{"updated_at", map[string]string{"updated_at": "'rewritten'"}},
	}
	terminal := []controlChange{
		{"version", map[string]string{"version": "version + 5"}},
		{"state", map[string]string{"state": "'running'", "phase": "'planning'", "stop_code": "NULL",
			"stop_message": "NULL", "stop_phase": "NULL"}},
		{"stop_code", map[string]string{"stop_code": "'base_moved'"}},
	}
	newQueued := func(t *testing.T, key string) string { return f.admit(t, key, admissionRequest) }
	newRunning := func(t *testing.T, key string) string { return f.guardedRun(t, key).id }
	newTerminal := func(t *testing.T, key string) string {
		run := f.guardedRun(t, key)
		run.stop(t, RunStopRequest{Event: "block", Code: "out_of_scope", Message: "x"})
		return run.id
	}
	for _, target := range []struct {
		name    string
		newRun  func(t *testing.T, key string) string
		changes []controlChange
	}{
		{"queued", newQueued, live},
		{"running", newRunning, live},
		{"terminal", newTerminal, terminal},
	} {
		for _, change := range target.changes {
			t.Run(target.name+"/"+change.name, func(t *testing.T) {
				probe := replaceProbe{table: "implementation_run_control", columns: controlInsertColumns,
					source: controlSelect(change.overrides), set: "version = excluded.version"}
				for _, form := range conflictForms {
					t.Run(form.name, func(t *testing.T) {
						runID := target.newRun(t, "control-"+target.name+"-"+change.name+"-"+form.name)
						requireGuardAborts(t, f.db, probe.table, change.name+" "+form.name, []string{controlRunIDOnce},
							probe.statement(form.name, form.verb), runID)
					})
				}
			})
		}
		t.Run(target.name+"/identical", func(t *testing.T) {
			runID := target.newRun(t, "control-"+target.name+"-identical")
			before := tableRows(t, f.db, "implementation_run_control")
			identical := "implementation_run_control (" + controlInsertColumns + ") " + controlSelect(nil)
			execFixture(t, f.db, "INSERT OR IGNORE INTO "+identical, runID)
			execFixture(t, f.db, "INSERT OR REPLACE INTO "+identical, runID)
			// A plain identical INSERT still fails, on the primary key itself.
			_, err := f.db.ExecContext(admissionContext(t), "INSERT INTO "+identical, runID)
			var sqliteErr *sqlite.Error
			if !errors.As(err, &sqliteErr) || sqliteErr.Code() != sqlite3.SQLITE_CONSTRAINT_PRIMARYKEY {
				t.Fatalf("plain identical insert: %v", err)
			}
			if after := tableRows(t, f.db, "implementation_run_control"); !reflect.DeepEqual(before, after) {
				t.Fatalf("identical re-insert changed run control:\nbefore %v\nafter  %v", before, after)
			}
		})
	}

	// A REPLACE naming another run's rowid with an identical copy of its own row
	// passes the identical-row exemption; without the rowid guard it deletes the
	// other run's control row, terminal or not.
	for _, other := range []struct {
		name   string
		newRun func(t *testing.T, key string) string
	}{{"running", newRunning}, {"terminal", newTerminal}} {
		t.Run("other_run_rowid/"+other.name, func(t *testing.T) {
			probe := replaceProbe{table: "implementation_run_control", columns: "rowid, " + controlInsertColumns,
				source: "SELECT (SELECT rowid FROM implementation_run_control WHERE run_id = ?), " + controlInsertColumns +
					" FROM implementation_run_control WHERE run_id = ?",
				set: "version = excluded.version"}
			for _, form := range conflictForms {
				t.Run(form.name, func(t *testing.T) {
					key := "control-rowid-" + other.name + "-" + form.name
					copied := newRunning(t, key+"-copied")
					victim := other.newRun(t, key+"-victim")
					requireGuardAborts(t, f.db, probe.table, "other run's rowid "+form.name, []string{controlRowidOnce},
						probe.statement(form.name, form.verb), victim, copied)
				})
			}
		})
	}

	t.Run("restart re-runs the backfill", func(t *testing.T) {
		queued := newQueued(t, "restart-queued")
		newRunning(t, "restart-running")
		newTerminal(t, "restart-terminal")
		before := tableRows(t, f.db, "implementation_run_control")
		schema := schemaObjects(t, f.db)
		for range 2 {
			if err := RunMigrations(admissionContext(t), f.db, "../../migrations"); err != nil {
				t.Fatalf("re-running migrations with a queued run: %v", err)
			}
		}
		if after := tableRows(t, f.db, "implementation_run_control"); !reflect.DeepEqual(before, after) {
			t.Fatalf("re-running migrations changed run control:\nbefore %v\nafter  %v", before, after)
		}
		if !reflect.DeepEqual(schema, schemaObjects(t, f.db)) {
			t.Fatal("re-running migrations changed the schema")
		}
		mustStart(t, f.control, queued, 1)
	})
}

// A queued run's control row changed by direct SQL no longer equals what 005's
// backfill re-inserts on every start, so the start fails at 005 with the
// run_control guard's rule (unreachable through Go commands: a queued run only
// leaves queued).
func TestReplaceGuardsTamperedQueuedRunFailsStart(t *testing.T) {
	f := newBudgetFixture(t)
	queued := f.admit(t, "tampered", admissionRequest)
	insertFixtureTransition(t, f.db, queued, 2, [2]string{"queued", "queued"}, [2]string{"queued", "queued"})
	execFixture(t, f.db, `UPDATE implementation_run_control SET version = 2, updated_at = 'tampered' WHERE run_id = ?`, queued)
	err := RunMigrations(admissionContext(t), f.db, "../../migrations")
	if err == nil || !strings.HasPrefix(err.Error(), "migration 005_run_control.sql failed: ") || !triggerAbort(err, controlRunIDOnce) {
		t.Fatalf("start with a tampered queued control row: %v", err)
	}
}

// Characterization of the exclusion: 010 adds no binding-item guard. A REPLACE
// of an existing item on a running run re-inserts identical values, and the
// same REPLACE on a terminal run is rejected by 007's terminal trigger, which
// checks only the inserted row's run. REPLACE routes that delete a different
// item, including a terminal run's, are closed by 011's binding-item guards.
func TestReplaceGuardsBindingItemsExcluded(t *testing.T) {
	f := newBudgetFixture(t)
	run := f.guardedRun(t, "binding")
	replace := `INSERT OR REPLACE INTO implementation_binding_items (run_id, target_type, target_id) VALUES (?, 'scope', 'S1')`
	before := tableRows(t, f.db, "implementation_binding_items")
	execFixture(t, f.db, replace, run.id)
	if after := tableRows(t, f.db, "implementation_binding_items"); !reflect.DeepEqual(before, after) {
		t.Fatalf("REPLACE of an existing binding item changed the table:\nbefore %v\nafter  %v", before, after)
	}
	run.stop(t, RunStopRequest{Event: "block", Code: "out_of_scope", Message: "x"})
	requireGuardAborts(t, f.db, "implementation_binding_items", "terminal", []string{"terminal run's binding items are immutable"},
		replace, run.id)
}

// replaceGuardTriggers are the triggers migration 010 adds, by name, written by hand.
var replaceGuardTriggers = []string{
	"implementation_allowance_uses_ordinal_once",
	"implementation_allowance_uses_rowid_once",
	"implementation_allowance_uses_use_once",
	"implementation_attempts_id_once",
	"implementation_attempts_one_active_once",
	"implementation_attempts_ordinal_once",
	"implementation_attempts_rowid_once",
	"implementation_evidence_id_once",
	"implementation_evidence_items_rowid_once",
	"implementation_evidence_items_target_once",
	"implementation_evidence_rowid_once",
	"implementation_evidence_version_once",
	"implementation_invocations_invocation_once",
	"implementation_invocations_rowid_once",
	"implementation_run_control_rowid_once",
	"implementation_run_control_run_id_once",
	"implementation_tasks_rowid_once",
	"implementation_tasks_task_once",
	"implementation_transitions_rowid_once",
	"implementation_transitions_version_once",
}

func triggerNames(t *testing.T, db *sql.DB) map[string]bool {
	t.Helper()
	rows, err := db.QueryContext(admissionContext(t), `SELECT name FROM sqlite_master WHERE type = 'trigger'`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	names := map[string]bool{}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		names[name] = true
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return names
}

// A database built with 001–009 and holding queued, running and terminal runs
// takes migration 010 (twice) without a row changing, and is guarded after.
func TestReplaceGuardsMigrationUpgrade(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pre-010.db")
	db := admissionDB(t, path, false)
	for _, file := range migrationFiles(t) {
		if filepath.Base(file) >= "010" && !dispatchMigrations[filepath.Base(file)] {
			continue
		}
		content, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		execFixture(t, db, string(content))
	}
	pre := triggerNames(t, db)
	f := &runControlFixture{path: path, db: db, now: admissionTime()}
	f.profiles = profileRegistry(t, db, profileConfig("revision-1"))
	publishProfile(t, f.profiles, admissionPolicy())
	f.control = f.repo(t, db)
	f.admit(t, "upgrade-queued", admissionRequest)
	running := f.guardedRun(t, "upgrade-running")
	f.guardedRun(t, "upgrade-terminal").stop(t, RunStopRequest{Event: "fail", Code: "internal_error", Message: "x"})

	tables := []string{"implementation_run_control", "implementation_transitions", "implementation_evidence",
		"implementation_evidence_items", "implementation_binding_items", "implementation_tasks", "implementation_attempts",
		"implementation_invocations", "implementation_allowance_uses", "implementation_spend"}
	before := map[string][]string{}
	for _, table := range tables {
		before[table] = tableRows(t, db, table)
	}
	var schema []string
	for i := range 2 {
		if err := RunMigrations(admissionContext(t), db, "../../migrations"); err != nil {
			t.Fatal(err)
		}
		for _, table := range tables {
			if after := tableRows(t, db, table); !reflect.DeepEqual(before[table], after) {
				t.Fatalf("migration 010 changed %s:\nbefore %v\nafter  %v", table, before[table], after)
			}
		}
		if i == 1 && !reflect.DeepEqual(schema, schemaObjects(t, db)) {
			t.Fatal("re-running migrations changed the schema")
		}
		schema = schemaObjects(t, db)
	}
	// RunMigrations applies 011 too: its triggers must be there, and are not 010's.
	names := triggerNames(t, db)
	later := map[string]bool{}
	for _, name := range integrityGuardTriggers {
		if !names[name] {
			t.Fatalf("trigger %s of migration 011 is missing after the upgrade", name)
		}
		later[name] = true
	}
	var added []string
	for name := range names {
		if !pre[name] && !later[name] {
			added = append(added, name)
		}
	}
	sort.Strings(added)
	if !reflect.DeepEqual(added, replaceGuardTriggers) {
		t.Fatalf("triggers added by migration 010:\n got %v\nwant %v", added, replaceGuardTriggers)
	}
	for _, probe := range replaceProbes {
		requireGuardAborts(t, db, probe.table, probe.constraint, []string{probe.message},
			probe.statement("insert_or_replace", "INSERT OR REPLACE INTO"), probe.args(running)...)
	}
	running.report(t, running.attempt.ID, candidateX)
}
