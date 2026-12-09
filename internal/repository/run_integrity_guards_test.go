package repository

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"testing"

	"granja/internal/implementation"
)

// Migration 011 closes the direct-SQL holes left after 010 (TASK-018): a spend
// insert naming an existing rowid (A); an UPDATE that changes a key or the rowid
// of run control, tasks, attempts or spend rows, or makes a second attempt of a
// task active, which UPDATE OR REPLACE turns into a silent delete of the row it
// collides with (B); and DELETE of binding items, directly or through a REPLACE
// that names an item's rowid or moves an item onto another item's key (C). Guard
// messages are written by hand below.
const (
	spendRowidOnce         = "UNIQUE constraint failed: implementation_spend.rowid"
	spendRowidImmutable    = "a spend row keeps its rowid"
	controlKeyImmutable    = "run control keeps its run_id and rowid"
	taskKeyImmutable       = "a task keeps its run_id, task_id and rowid"
	attemptKeyImmutable    = "an attempt keeps its id, run_id, task_id, role, ordinal and rowid"
	attemptOneActiveUpdate = "UNIQUE constraint failed: implementation_attempts.run_id, implementation_attempts.task_id"
	bindingItemsNoDelete   = "binding items are never deleted"
	bindingRowidOnce       = "UNIQUE constraint failed: implementation_binding_items.rowid"
	bindingRowidImmutable  = "a binding item keeps its rowid"
	bindingKeyOnce         = "UNIQUE constraint failed: implementation_binding_items.run_id, " +
		"implementation_binding_items.target_type, implementation_binding_items.target_id"
)

// integrityGuardTriggers are the triggers migration 011 adds, by name, written by hand.
var integrityGuardTriggers = []string{
	"implementation_attempts_key_immutable",
	"implementation_attempts_one_active_update",
	"implementation_binding_items_key_once",
	"implementation_binding_items_no_delete",
	"implementation_binding_items_rowid_immutable",
	"implementation_binding_items_rowid_once",
	"implementation_run_control_key_immutable",
	"implementation_spend_rowid_immutable",
	"implementation_spend_rowid_once",
	"implementation_tasks_key_immutable",
}

// integrityRun is a running (implementing) run of taskPlan whose rows were all
// written by the repository commands: transitions and the control row, binding
// items, tasks U1–U3, U1's failed attempt 1 and active attempt 2, the implementer
// invocation of attempt 1, and two spend rows: call-1 settled known and call-2
// still reserved. The binding items are scope:S1, scope:S2, decision:D1 and
// constraint:N1. U2 and U3 have no attempts, and no spend, attempt or binding
// item row has a foreign-key child, so a REPLACE that deletes one of them is not
// stopped by a foreign key.
type integrityRun struct {
	*taskRun
	failed, active *RunAttempt
}

func (f *runControlFixture) integrityRun(t *testing.T, key string) *integrityRun {
	t.Helper()
	run, first := f.spendRun(t, key, "")
	run.reserve(t, PaidCall{InvocationID: first.ID, CallID: "call-1", MaxCents: 10})
	run.reserve(t, PaidCall{InvocationID: first.ID, CallID: "call-2", MaxCents: 10})
	run.settleKnown(t, first.ID, "call-1", 5)
	_, second := run.fail(t, first.ID, AttemptCauseTimeout)
	if second == nil || second.Ordinal != 2 {
		t.Fatalf("successor attempt: %+v", second)
	}
	return &integrityRun{taskRun: run, failed: first, active: second}
}

// integrityProbe is one direct-SQL UPDATE that bypasses a guard of 011 on a
// database without it, changing exactly one guarded column (or the state, for the
// becoming-active guard). statement has a %s for the form's verb; args receives
// the probed run and a source of a second running run, for probes that move a
// row to it or collide with its row.
type integrityProbe struct {
	table, name string
	message     string // the 011 guard's RAISE(ABORT) text
	statement   string
	args        func(run *integrityRun, other func() *integrityRun) []any
}

// spendRowidInsert names call-1's rowid with a new call ID in one of 010's
// conflictForms; on a database without the guard REPLACE overwrites the settled
// row with a fresh reservation.
func spendRowidInsert(form, verb string) string {
	query := verb + ` implementation_spend (rowid, run_id, invocation_id, call_id, reserved_cents, state,
		observed_cents, reserved_version, settled_version)
		SELECT rowid, run_id, invocation_id, 'call-forged', 1, 'reserved', NULL, reserved_version, NULL
		FROM implementation_spend WHERE run_id = ? AND call_id = 'call-1'`
	if form == "on_conflict_do_update" {
		query += " ON CONFLICT DO UPDATE SET reserved_cents = excluded.reserved_cents"
	}
	return query
}

var integrityUpdateProbes = []integrityProbe{
	// A legitimate settlement of call-2 that also moves its rowid: 009's
	// settle_once accepts it, so only the rowid guard can refuse it.
	{"implementation_spend", "rowid_of_other_row", spendRowidImmutable,
		`%s implementation_spend SET rowid = (SELECT rowid FROM implementation_spend WHERE run_id = ? AND call_id = 'call-1'),
			state = 'settled_known', observed_cents = 3, settled_version = reserved_version + 1000
			WHERE run_id = ? AND call_id = 'call-2'`,
		func(run *integrityRun, _ func() *integrityRun) []any { return []any{run.id, run.id} }},
	{"implementation_spend", "free_rowid", spendRowidImmutable,
		`%s implementation_spend SET rowid = 1000000, state = 'settled_known', observed_cents = 3,
			settled_version = reserved_version + 1000 WHERE run_id = ? AND call_id = 'call-2'`,
		func(run *integrityRun, _ func() *integrityRun) []any { return []any{run.id} }},

	{"implementation_run_control", "run_id", controlKeyImmutable,
		`%s implementation_run_control SET run_id = ?, version = version + 1 WHERE run_id = ?`,
		func(run *integrityRun, other func() *integrityRun) []any { return []any{other().id, run.id} }},
	{"implementation_run_control", "rowid", controlKeyImmutable,
		`%s implementation_run_control SET rowid = (SELECT rowid FROM implementation_run_control WHERE run_id = ?),
			version = version + 1 WHERE run_id = ?`,
		func(run *integrityRun, other func() *integrityRun) []any { return []any{other().id, run.id} }},

	{"implementation_tasks", "task_id", taskKeyImmutable,
		`%s implementation_tasks SET task_id = 'U3' WHERE run_id = ? AND task_id = 'U2'`,
		func(run *integrityRun, _ func() *integrityRun) []any { return []any{run.id} }},
	{"implementation_tasks", "run_id", taskKeyImmutable,
		`%s implementation_tasks SET run_id = ? WHERE run_id = ? AND task_id = 'U2'`,
		func(run *integrityRun, other func() *integrityRun) []any { return []any{other().id, run.id} }},
	{"implementation_tasks", "rowid", taskKeyImmutable,
		`%s implementation_tasks SET rowid = (SELECT rowid FROM implementation_tasks WHERE run_id = ? AND task_id = 'U3')
			WHERE run_id = ? AND task_id = 'U2'`,
		func(run *integrityRun, _ func() *integrityRun) []any { return []any{run.id, run.id} }},

	{"implementation_attempts", "ordinal", attemptKeyImmutable,
		`%s implementation_attempts SET ordinal = 1 WHERE id = ?`,
		func(run *integrityRun, _ func() *integrityRun) []any { return []any{run.active.ID} }},
	{"implementation_attempts", "id", attemptKeyImmutable,
		`%s implementation_attempts SET id = ? WHERE id = ?`,
		func(run *integrityRun, _ func() *integrityRun) []any { return []any{run.failed.ID, run.active.ID} }},
	{"implementation_attempts", "run_id", attemptKeyImmutable,
		`%s implementation_attempts SET run_id = ? WHERE id = ?`,
		func(run *integrityRun, other func() *integrityRun) []any { return []any{other().id, run.failed.ID} }},
	{"implementation_attempts", "task_id", attemptKeyImmutable,
		`%s implementation_attempts SET task_id = 'U3' WHERE id = ?`,
		func(run *integrityRun, _ func() *integrityRun) []any { return []any{run.failed.ID} }},
	{"implementation_attempts", "role", attemptKeyImmutable,
		`%s implementation_attempts SET role = 'reviewer' WHERE id = ?`,
		func(run *integrityRun, _ func() *integrityRun) []any { return []any{run.failed.ID} }},
	{"implementation_attempts", "rowid", attemptKeyImmutable,
		`%s implementation_attempts SET rowid = (SELECT rowid FROM implementation_attempts WHERE id = ?) WHERE id = ?`,
		func(run *integrityRun, _ func() *integrityRun) []any { return []any{run.failed.ID, run.active.ID} }},
	// U1's attempt 2 is active: making attempt 1 active again collides with it.
	{"implementation_attempts", "becomes_active", attemptOneActiveUpdate,
		`%s implementation_attempts SET state = 'active' WHERE id = ?`,
		func(run *integrityRun, _ func() *integrityRun) []any { return []any{run.failed.ID} }},

	{"implementation_binding_items", "rowid_of_other_row", bindingRowidImmutable,
		`%s implementation_binding_items SET rowid = (SELECT rowid FROM implementation_binding_items
			WHERE run_id = ? AND target_type = 'scope' AND target_id = 'S1')
			WHERE run_id = ? AND target_type = 'scope' AND target_id = 'S2'`,
		func(run *integrityRun, _ func() *integrityRun) []any { return []any{run.id, run.id} }},
	{"implementation_binding_items", "free_rowid", bindingRowidImmutable,
		`%s implementation_binding_items SET rowid = 1000000 WHERE run_id = ? AND target_type = 'scope' AND target_id = 'S2'`,
		func(run *integrityRun, _ func() *integrityRun) []any { return []any{run.id} }},
	{"implementation_binding_items", "target_id", bindingKeyOnce,
		`%s implementation_binding_items SET target_id = 'S1' WHERE run_id = ? AND target_type = 'scope' AND target_id = 'S2'`,
		func(run *integrityRun, _ func() *integrityRun) []any { return []any{run.id} }},
	{"implementation_binding_items", "run_id", bindingKeyOnce,
		`%s implementation_binding_items SET run_id = ? WHERE run_id = ? AND target_type = 'scope' AND target_id = 'S1'`,
		func(run *integrityRun, other func() *integrityRun) []any { return []any{other().id, run.id} }},
}

func (p integrityProbe) subtest() string { return p.table + "/" + p.name }

// updateForms are the UPDATE conflict clauses a guard must refuse alike.
var updateForms = []struct{ name, verb string }{
	{"update", "UPDATE"},
	{"update_or_replace", "UPDATE OR REPLACE"},
	{"update_or_ignore", "UPDATE OR IGNORE"},
}

// requireAborts runs the probe in form verb and requires one of messages and an
// unchanged table. A run-control probe first gets the transition record T2
// requires, so only 011 can refuse it.
func (p integrityProbe) requireAborts(t *testing.T, db *sql.DB, run *integrityRun, other func() *integrityRun, verb string, messages ...string) {
	t.Helper()
	if p.table == "implementation_run_control" {
		controlSelfTransition(t, db, run.id)
	}
	requireGuardAborts(t, db, p.table, p.name+" "+verb, messages, fmt.Sprintf(p.statement, verb), p.args(run, other)...)
}

// controlSelfTransition appends, unless it is there already, the transition
// record from the run's position to itself at the next version (a labelled
// fixture), so T2 accepts a direct control update that advances the version and
// only 011 can refuse it.
func controlSelfTransition(t *testing.T, db *sql.DB, runID string) {
	t.Helper()
	control := readStoredControl(t, db, runID)
	var recorded int
	if err := db.QueryRowContext(admissionContext(t), `SELECT count(*) FROM implementation_transitions WHERE run_id = ? AND version = ?`,
		runID, control.Version+1).Scan(&recorded); err != nil {
		t.Fatal(err)
	}
	if recorded == 0 {
		position := [2]string{control.State, control.Phase}
		insertFixtureTransition(t, db, runID, control.Version+1, position, position)
	}
}

// B: every key- or rowid-changing UPDATE and every UPDATE that makes a second
// attempt of a task active aborts with its guard's message in every form, on a
// running run (no terminal trigger can fire), leaving the table unchanged. Each
// form gets fresh runs, so no form probes rows an earlier form rewrote. The
// free_rowid probes share the fixed rowid 1000000, so on a database without the
// guard a later form can collide with the row an earlier form moved there (OR
// REPLACE deletes it, OR IGNORE skips); each form still fails, because each
// requires the guard's abort, not only an unchanged table.
func TestIntegrityGuardsUpdate(t *testing.T) {
	f := newBudgetFixture(t)
	for i, probe := range integrityUpdateProbes {
		t.Run(probe.subtest(), func(t *testing.T) {
			for _, form := range updateForms {
				t.Run(form.name, func(t *testing.T) {
					key := fmt.Sprintf("update-%d-%s", i, form.name)
					other := func() *integrityRun { return f.integrityRun(t, key+"-other") }
					probe.requireAborts(t, f.db, f.integrityRun(t, key), other, form.verb, probe.message)
				})
			}
		})
	}
}

// A: a spend insert naming an existing rowid with a new call ID aborts in every
// conflict form and leaves the ledger unchanged.
func TestIntegrityGuardsSpendRowidInsert(t *testing.T) {
	f := newBudgetFixture(t)
	for _, form := range conflictForms {
		t.Run(form.name, func(t *testing.T) {
			run := f.integrityRun(t, "spend-insert-"+form.name)
			requireGuardAborts(t, f.db, "implementation_spend", "rowid "+form.name, []string{spendRowidOnce},
				spendRowidInsert(form.name, form.verb), run.id)
		})
	}
}

// C: binding items are never deleted, on a running or a terminal run.
func TestIntegrityGuardsBindingItemsNoDelete(t *testing.T) {
	f := newBudgetFixture(t)
	running := f.integrityRun(t, "binding-running")
	terminal := f.integrityRun(t, "binding-terminal")
	terminal.stop(t, RunStopRequest{Event: "block", Code: "out_of_scope", Message: "x"})
	for _, run := range []*integrityRun{running, terminal} {
		requireGuardAborts(t, f.db, "implementation_binding_items", "delete", []string{bindingItemsNoDelete},
			`DELETE FROM implementation_binding_items WHERE run_id = ?`, run.id)
		requireGuardAborts(t, f.db, "implementation_binding_items", "delete one", []string{bindingItemsNoDelete},
			`DELETE FROM implementation_binding_items WHERE run_id = ? AND target_type = 'scope' AND target_id = 'S1'`, run.id)
	}
	if items := readBindingItems(t, f.db, running.id); len(items) == 0 {
		t.Fatal("running run has no binding items to protect")
	}
}

// A: a binding-item insert naming an existing item's rowid with a new key aborts
// in every conflict form and leaves the items unchanged.
func TestIntegrityGuardsBindingItemsRowidInsert(t *testing.T) {
	f := newBudgetFixture(t)
	for _, form := range conflictForms {
		t.Run(form.name, func(t *testing.T) {
			run := f.integrityRun(t, "binding-insert-"+form.name)
			requireGuardAborts(t, f.db, "implementation_binding_items", "rowid "+form.name, []string{bindingRowidOnce},
				bindingRowidInsert(form.name, form.verb), run.id, run.id)
		})
	}
}

// bindingRowidInsert names the rowid of the item scope:S1 of the second
// argument's run, inserting scope:S9 for the first argument's run, in one of
// 010's conflictForms. On a database without the guard REPLACE deletes the
// named item, whichever run it belongs to.
func bindingRowidInsert(form, verb string) string {
	query := verb + ` implementation_binding_items (rowid, run_id, target_type, target_id)
		SELECT rowid, ?, 'scope', 'S9' FROM implementation_binding_items
		WHERE run_id = ? AND target_type = 'scope' AND target_id = 'S1'`
	if form == "on_conflict_do_update" {
		query += " ON CONFLICT DO UPDATE SET target_id = excluded.target_id"
	}
	return query
}

// C: a running run cannot remove a terminal run's binding item through REPLACE:
// neither by an insert naming the item's rowid nor by moving one of its own items
// onto that rowid. 007's terminal triggers look only at the inserted or updated
// row's run, never at the row REPLACE deletes.
func TestIntegrityGuardsBindingItemsTerminalVictim(t *testing.T) {
	f := newBudgetFixture(t)
	terminalItems := []string{"constraint:N1", "decision:D1", "scope:S1", "scope:S2"}
	for _, form := range conflictForms {
		t.Run("insert/"+form.name, func(t *testing.T) {
			running := f.integrityRun(t, "victim-insert-running-"+form.name)
			terminal := f.integrityRun(t, "victim-insert-terminal-"+form.name)
			terminal.stop(t, RunStopRequest{Event: "block", Code: "out_of_scope", Message: "x"})
			requireGuardAborts(t, f.db, "implementation_binding_items", "terminal item's rowid "+form.name, []string{bindingRowidOnce},
				bindingRowidInsert(form.name, form.verb), running.id, terminal.id)
			if got := readBindingItems(t, f.db, terminal.id); !reflect.DeepEqual(got, terminalItems) {
				t.Errorf("terminal run's items: %v", got)
			}
		})
	}
	for _, form := range updateForms {
		t.Run("update/"+form.name, func(t *testing.T) {
			running := f.integrityRun(t, "victim-update-running-"+form.name)
			terminal := f.integrityRun(t, "victim-update-terminal-"+form.name)
			terminal.stop(t, RunStopRequest{Event: "block", Code: "out_of_scope", Message: "x"})
			requireGuardAborts(t, f.db, "implementation_binding_items", "onto terminal item's rowid "+form.name, []string{bindingRowidImmutable},
				form.verb+` implementation_binding_items SET rowid = (SELECT rowid FROM implementation_binding_items
					WHERE run_id = ? AND target_type = 'scope' AND target_id = 'S2')
					WHERE run_id = ? AND target_type = 'scope' AND target_id = 'S2'`, terminal.id, running.id)
			if got := readBindingItems(t, f.db, terminal.id); !reflect.DeepEqual(got, terminalItems) {
				t.Errorf("terminal run's items: %v", got)
			}
		})
	}
}

// Controls: on a running run the binding-item guards leave no-op writes, inserts
// that name no rowid or a free one, and key changes to a key no other item holds
// alone, including keys that differ from another item only in the run, the
// target type or the target ID.
func TestIntegrityGuardsBindingItemsAllowKeyChanges(t *testing.T) {
	f := newBudgetFixture(t)
	run := f.integrityRun(t, "binding-keys")
	other := f.integrityRun(t, "binding-keys-other")
	execFixture(t, f.db, `INSERT INTO implementation_binding_items (run_id, target_type, target_id) VALUES (?, 'scope', 'S7')`, other.id)
	for _, c := range []struct {
		name, query string
		want        []string
	}{
		{"no-op", `UPDATE OR REPLACE implementation_binding_items SET target_id = target_id, rowid = rowid WHERE run_id = ?`,
			[]string{"constraint:N1", "decision:D1", "scope:S1", "scope:S2"}},
		{"key of another run", `UPDATE implementation_binding_items SET target_id = 'S7' WHERE run_id = ? AND target_type = 'scope' AND target_id = 'S2'`,
			[]string{"constraint:N1", "decision:D1", "scope:S1", "scope:S7"}},
		{"key of another target type", `UPDATE implementation_binding_items SET target_id = 'D1' WHERE run_id = ? AND target_type = 'scope' AND target_id = 'S7'`,
			[]string{"constraint:N1", "decision:D1", "scope:D1", "scope:S1"}},
		{"free key", `UPDATE OR REPLACE implementation_binding_items SET target_id = 'S5' WHERE run_id = ? AND target_type = 'scope' AND target_id = 'D1'`,
			[]string{"constraint:N1", "decision:D1", "scope:S1", "scope:S5"}},
		{"insert without a rowid", `INSERT INTO implementation_binding_items (run_id, target_type, target_id) VALUES (?, 'scope', 'S6')`,
			[]string{"constraint:N1", "decision:D1", "scope:S1", "scope:S5", "scope:S6"}},
		{"insert naming a free rowid", `INSERT INTO implementation_binding_items (rowid, run_id, target_type, target_id) VALUES (1000000, ?, 'scope', 'S4')`,
			[]string{"constraint:N1", "decision:D1", "scope:S1", "scope:S4", "scope:S5", "scope:S6"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			execFixture(t, f.db, c.query, run.id)
			if got := readBindingItems(t, f.db, run.id); !reflect.DeepEqual(got, c.want) {
				t.Fatalf("items:\n got %v\nwant %v", got, c.want)
			}
		})
	}
	if got := readBindingItems(t, f.db, other.id); !reflect.DeepEqual(got, []string{"constraint:N1", "decision:D1", "scope:S1", "scope:S2", "scope:S7"}) {
		t.Fatalf("other run's items: %v", got)
	}
}

// On a terminal run every UPDATE probe and the spend rowid insert still abort,
// by the 011 guard or by the table's terminal trigger.
func TestIntegrityGuardsTerminalRun(t *testing.T) {
	terminalMessages := map[string]string{
		"implementation_spend":         "terminal run takes no spend change",
		"implementation_run_control":   "terminal run control is immutable",
		"implementation_tasks":         "terminal run's tasks and attempts are immutable",
		"implementation_attempts":      "terminal run's tasks and attempts are immutable",
		"implementation_binding_items": "terminal run's binding items are immutable",
	}
	f := newBudgetFixture(t)
	shared := f.integrityRun(t, "terminal-other")
	other := func() *integrityRun { return shared }
	for i, probe := range integrityUpdateProbes {
		t.Run(probe.subtest(), func(t *testing.T) {
			for _, form := range updateForms {
				run := f.integrityRun(t, fmt.Sprintf("terminal-%d-%s", i, form.name))
				run.stop(t, RunStopRequest{Event: "block", Code: "out_of_scope", Message: "x"})
				probe.requireAborts(t, f.db, run, other, form.verb, probe.message, terminalMessages[probe.table])
			}
		})
	}
	run := f.integrityRun(t, "terminal-insert")
	run.stop(t, RunStopRequest{Event: "block", Code: "out_of_scope", Message: "x"})
	for _, form := range conflictForms {
		requireGuardAborts(t, f.db, "implementation_spend", "rowid "+form.name,
			[]string{spendRowidOnce, terminalMessages["implementation_spend"]}, spendRowidInsert(form.name, form.verb), run.id)
	}
}

// Controls: the guards leave legitimate, no-op and genuinely new writes alone on
// a running run, and the becoming-active guard refuses only a collision.
func TestIntegrityGuardsAllowLegitimateWrites(t *testing.T) {
	f := newBudgetFixture(t)
	run := f.integrityRun(t, "allow")
	for _, query := range []string{
		`UPDATE implementation_tasks SET state = state WHERE run_id = ?`,
		`UPDATE OR REPLACE implementation_tasks SET title = title WHERE run_id = ?`,
		`UPDATE implementation_attempts SET state = state WHERE run_id = ?`,
		`UPDATE implementation_attempts SET rowid = rowid WHERE run_id = ?`,
		`UPDATE OR REPLACE implementation_attempts SET end_cause = end_cause WHERE run_id = ?`,
	} {
		before := tableRows(t, f.db, "implementation_tasks")
		attempts := tableRows(t, f.db, "implementation_attempts")
		execFixture(t, f.db, query, run.id)
		if !reflect.DeepEqual(before, tableRows(t, f.db, "implementation_tasks")) ||
			!reflect.DeepEqual(attempts, tableRows(t, f.db, "implementation_attempts")) {
			t.Fatalf("no-op statement changed rows: %s", query)
		}
	}

	// A REPLACE whose call ID and rowid are new adds exactly its row.
	before := tableRows(t, f.db, "implementation_spend")
	execFixture(t, f.db, `INSERT OR REPLACE INTO implementation_spend (run_id, invocation_id, call_id, reserved_cents, state,
		reserved_version) VALUES (?, ?, 'call-new', 1, 'reserved', 1000)`, run.id, run.failed.ID)
	if after := tableRows(t, f.db, "implementation_spend"); len(after) != len(before)+1 {
		t.Fatalf("new spend row: %d rows, then %d", len(before), len(after))
	}

	// U3's only attempt has ended: making it active collides with nothing, so 011
	// leaves it to Go (no Granja command does this).
	u3 := run.begin(t, "U3")
	run.finish(t, "U3", u3, candidateX)
	attempts := len(tableRows(t, f.db, "implementation_attempts"))
	execFixture(t, f.db, `UPDATE OR REPLACE implementation_attempts SET state = 'active' WHERE id = ?`, u3.ID)
	if got := storedAttemptByID(t, f.db, run.id, u3.ID); got.State != "active" || len(tableRows(t, f.db, "implementation_attempts")) != attempts {
		t.Fatalf("reactivating an attempt with no active sibling: %+v", got)
	}
}

// A guard-rejected statement inside an open transaction leaves the earlier
// statements of that transaction in place until it is rolled back.
func TestIntegrityGuardsInsideTransaction(t *testing.T) {
	f := newBudgetFixture(t)
	run := f.integrityRun(t, "tx")
	before := tableRows(t, f.db, "implementation_tasks")
	tx, err := f.db.BeginTx(admissionContext(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	txFixture(t, tx, `UPDATE implementation_tasks SET title = 'in-transaction' WHERE run_id = ? AND task_id = 'U3'`, run.id)
	_, err = tx.ExecContext(admissionContext(t), `UPDATE OR REPLACE implementation_tasks SET task_id = 'U3' WHERE run_id = ? AND task_id = 'U2'`, run.id)
	if !triggerAbort(err, taskKeyImmutable) {
		t.Fatalf("implementation_tasks task_id UPDATE OR REPLACE inside a transaction: %v", err)
	}
	var title string
	if err := tx.QueryRowContext(admissionContext(t), `SELECT title FROM implementation_tasks WHERE run_id = ? AND task_id = 'U3'`,
		run.id).Scan(&title); err != nil || title != "in-transaction" {
		t.Fatalf("earlier statement of the transaction: title %q, %v", title, err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if after := tableRows(t, f.db, "implementation_tasks"); !reflect.DeepEqual(before, after) {
		t.Fatalf("rolled-back transaction changed tasks:\nbefore %v\nafter  %v", before, after)
	}
}

// After 011 the real commands still drive every guarded table: task begin,
// report, check, integration and failure; reservation and settlement; run-control
// advance and stop.
func TestIntegrityGuardsKeepCommands(t *testing.T) {
	f := newBudgetFixture(t)
	names := triggerNames(t, f.db)
	for _, name := range integrityGuardTriggers {
		if !names[name] {
			t.Fatalf("trigger %s is missing", name)
		}
	}
	run := f.integrityRun(t, "commands")
	run.settleKnown(t, run.failed.ID, "call-2", 10)
	run.finish(t, "U1", run.active, candidateX, "C1")
	for _, task := range []string{"U2", "U3"} {
		attempt := run.begin(t, task)
		checks := map[string][]string{"U2": {"C2"}, "U3": nil}[task]
		run.finish(t, task, attempt, candidateX, checks...)
	}
	run.completeTasks(t)
	run.stop(t, RunStopRequest{Event: "block", Code: "out_of_scope", Message: "x"})
	for _, task := range readStoredTasks(t, f.db, run.id) {
		if task.State != "done" {
			t.Fatalf("task after the commands: %+v", task)
		}
	}
	if spend := readSpend(t, f.db, run.id); len(spend) != 2 || spend[1].State != "settled_known" || spend[1].ObservedCents != observed(10) {
		t.Fatalf("spend after the commands: %+v", spend)
	}
}

// Characterization (passes before and after 011): the five tables with a blanket
// no-update trigger already abort every UPDATE form, key or rowid, before any
// conflict resolution, so 011 adds nothing to them.
func TestIntegrityGuardsBlanketNoUpdateTables(t *testing.T) {
	f := newBudgetFixture(t)
	run := f.guardedRun(t, "blanket")
	for _, probe := range []struct {
		table, name, message, statement string
		args                            []any
	}{
		{"implementation_transitions", "version", "run transitions are append-only",
			`%s implementation_transitions SET version = 1 WHERE run_id = ? AND version = 2`, run.runID()},
		{"implementation_transitions", "rowid", "run transitions are append-only",
			`%s implementation_transitions SET rowid = (SELECT min(rowid) FROM implementation_transitions) WHERE run_id = ? AND version = 2`, run.runID()},
		{"implementation_evidence", "id", "run evidence is append-only",
			`%s implementation_evidence SET id = 'fresh' WHERE id = ?`, run.specID()},
		{"implementation_evidence", "rowid", "run evidence is append-only",
			`%s implementation_evidence SET rowid = (SELECT min(rowid) FROM implementation_evidence) WHERE id = ?`, run.checkID()},
		{"implementation_evidence_items", "target_id", "run evidence items are append-only",
			`%s implementation_evidence_items SET target_id = 'C9' WHERE evidence_id = ?`, run.checkID()},
		{"implementation_invocations", "invocation_id", "run invocations are append-only",
			`%s implementation_invocations SET invocation_id = 'plan-9' WHERE run_id = ?`, run.runID()},
		{"implementation_allowance_uses", "ordinal", "run allowance uses are append-only",
			`%s implementation_allowance_uses SET ordinal = 9 WHERE run_id = ?`, run.runID()},
	} {
		for _, form := range updateForms {
			requireGuardAborts(t, f.db, probe.table, probe.name+" "+form.name, []string{probe.message},
				fmt.Sprintf(probe.statement, form.verb), probe.args...)
		}
	}
}

// Characterization (passes before and after 011): binding items stay updatable
// and insertable by direct SQL on a running run, and refuse both on a terminal run.
func TestIntegrityGuardsBindingItemsWritable(t *testing.T) {
	const terminalItems = "terminal run's binding items are immutable"
	f := newBudgetFixture(t)
	run := f.integrityRun(t, "binding-writable")
	execFixture(t, f.db, `UPDATE implementation_binding_items SET target_id = 'S9' WHERE run_id = ? AND target_type = 'scope' AND target_id = 'S2'`, run.id)
	execFixture(t, f.db, `INSERT INTO implementation_binding_items (run_id, target_type, target_id) VALUES (?, 'scope', 'S8')`, run.id)
	run.stop(t, RunStopRequest{Event: "block", Code: "out_of_scope", Message: "x"})
	requireGuardAborts(t, f.db, "implementation_binding_items", "terminal update", []string{terminalItems},
		`UPDATE implementation_binding_items SET target_id = 'S7' WHERE run_id = ? AND target_id = 'S9'`, run.id)
	requireGuardAborts(t, f.db, "implementation_binding_items", "terminal insert", []string{terminalItems},
		`INSERT INTO implementation_binding_items (run_id, target_type, target_id) VALUES (?, 'scope', 'S7')`, run.id)
}

// A database built with 001–010 and holding queued, running and terminal runs
// takes migration 011 (twice) without a row changing, gains exactly the 011
// triggers, and is guarded after.
func TestIntegrityGuardsMigrationUpgrade(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pre-011.db")
	db := admissionDB(t, path, false)
	for _, file := range migrationFiles(t) {
		if filepath.Base(file) >= "011" && !dispatchMigrations[filepath.Base(file)] {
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
	running := f.integrityRun(t, "upgrade-running")
	f.integrityRun(t, "upgrade-terminal").stop(t, RunStopRequest{Event: "fail", Code: "internal_error", Message: "x"})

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
				t.Fatalf("migration 011 changed %s:\nbefore %v\nafter  %v", table, before[table], after)
			}
		}
		if i == 1 && !reflect.DeepEqual(schema, schemaObjects(t, db)) {
			t.Fatal("re-running migrations changed the schema")
		}
		schema = schemaObjects(t, db)
	}
	var added []string
	for name := range triggerNames(t, db) {
		if !pre[name] {
			added = append(added, name)
		}
	}
	sort.Strings(added)
	if !reflect.DeepEqual(added, integrityGuardTriggers) {
		t.Fatalf("triggers added by migration 011:\n got %v\nwant %v", added, integrityGuardTriggers)
	}
	shared := f.integrityRun(t, "upgrade-other")
	other := func() *integrityRun { return shared }
	for _, probe := range integrityUpdateProbes {
		probe.requireAborts(t, db, running, other, "UPDATE OR REPLACE", probe.message)
	}
	requireGuardAborts(t, db, "implementation_spend", "rowid", []string{spendRowidOnce},
		spendRowidInsert("insert_or_replace", "INSERT OR REPLACE INTO"), running.id)
	requireGuardAborts(t, db, "implementation_binding_items", "rowid", []string{bindingRowidOnce},
		bindingRowidInsert("insert_or_replace", "INSERT OR REPLACE INTO"), running.id, running.id)
	requireGuardAborts(t, db, "implementation_binding_items", "delete", []string{bindingItemsNoDelete},
		`DELETE FROM implementation_binding_items WHERE run_id = ?`, running.id)
	// The probes left a fixture transition on the running run; the other run takes a command.
	shared.report(t, shared.active.ID, candidateX)
}

// Decision 2 (TASK-006, approved for TASK-018): S9 also refuses a ledger whose
// settled_known row observed more than it reserved. No command leaves such a row
// on a running run (SettleKnown stops the run unsafe_recovery in the same
// commit), so the rows are labelled direct-SQL fixtures, as in
// TestBudgetSuccessFactsLedger.
const overspentReason = "spend ledger has a known settlement above its reservation"

// commitSpendFixture is insertSpendFixture committed, for the Succeed command.
func commitSpendFixture(t *testing.T, db *sql.DB, runID, invocationID string, reservedCents int64, observedCents int64) {
	t.Helper()
	tx, err := db.BeginTx(admissionContext(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	insertSpendFixture(t, tx, runID, invocationID, reservedCents, "settled_known", observed(observedCents))
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

// The loader and EvaluateSuccess refuse a settlement one cent above its
// reservation on an otherwise ready run, accept one equal to it, and ignore
// another run's overspent row; Succeed refuses and accepts the same way.
func TestBudgetSuccessOverspent(t *testing.T) {
	f := newBudgetFixture(t)
	a := f.readyRun(t, "overspent-a")
	b := f.readyRun(t, "overspent-b")
	for _, c := range []struct {
		name    string
		fixture func(tx *sql.Tx)
		reason  string // empty: run A may succeed
	}{
		{"observed one cent above the reservation", func(tx *sql.Tx) {
			insertSpendFixture(t, tx, a.id, "inv-a", 40, "settled_known", observed(41))
		}, overspentReason},
		{"observed equal to the reservation", func(tx *sql.Tx) {
			insertSpendFixture(t, tx, a.id, "inv-a", 40, "settled_known", observed(40))
		}, ""},
		{"other run overspent does not block", func(tx *sql.Tx) {
			insertSpendFixture(t, tx, b.id, "inv-b", 40, "settled_known", observed(41))
		}, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			err := implementation.EvaluateSuccess(loadFactsIn(t, f.db, a.id, c.fixture))
			if c.reason == "" {
				if err != nil {
					t.Fatalf("want success; got %v", err)
				}
				return
			}
			requireSuccessGuard(t, err, "usage_settled", c.reason)
		})
	}
	t.Run("Succeed refuses an overspent ledger", func(t *testing.T) {
		commitSpendFixture(t, f.db, a.id, "inv-a", 40, 41)
		a.requireNotSucceeded(t, "usage_settled", overspentReason)
	})
	t.Run("Succeed accepts observed equal to reserved", func(t *testing.T) {
		commitSpendFixture(t, f.db, b.id, "inv-b", 40, 40)
		if succeeded := b.succeed(t); succeeded.Position != controlPosition("succeeded", "done") {
			t.Fatalf("run: %+v", succeeded.Position)
		}
	})
}
