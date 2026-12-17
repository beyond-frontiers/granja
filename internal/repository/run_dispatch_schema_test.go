package repository

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"granja/internal/implementation"
)

// dispatchMigrations are TASK-007's migrations, TASK-008's 014 and TASK-026's 015.
// They reference only 001–009 objects and, for 014 and 015, 012's tables, which this map
// already holds, so the pre-010 and pre-011 upgrade tests apply them by name to
// their pre-migration fixture (TASK-007 proposal §6, D12; TASK-008 proposal §9):
// the current stop path then finds its tables, and their triggers are already
// there before the upgrade.
var dispatchMigrations = map[string]bool{"012_run_dispatch.sql": true, "013_run_events.sql": true, "015_run_trace_summaries.sql": true,
	"014_run_workspaces.sql": true}

// dispatchTriggers are the triggers migration 012 adds, by name, written by hand.
var dispatchTriggers = []string{
	"implementation_claims_claim_once",
	"implementation_claims_epoch_once",
	"implementation_claims_forward_only",
	"implementation_claims_key_immutable",
	"implementation_claims_no_delete",
	"implementation_claims_one_active_once",
	"implementation_claims_rowid_once",
	"implementation_claims_terminal_insert",
	"implementation_claims_terminal_update",
	"implementation_effects_key_immutable",
	"implementation_effects_kind_once",
	"implementation_effects_no_delete",
	"implementation_effects_operation_once",
	"implementation_effects_outcome_once",
	"implementation_effects_rowid_once",
	"implementation_effects_terminal_insert",
	"implementation_effects_terminal_update",
}

// The 012 guard messages, written by hand.
const (
	claimRowidOnce        = "UNIQUE constraint failed: implementation_claims.rowid"
	claimIDOnce           = "UNIQUE constraint failed: implementation_claims.claim_id"
	claimEpochOnce        = "UNIQUE constraint failed: implementation_claims.run_id, implementation_claims.invocation_id, implementation_claims.epoch"
	claimOneActiveOnce    = "UNIQUE constraint failed: implementation_claims.run_id"
	claimTerminalInsert   = "terminal run takes no claims"
	claimKeyImmutable     = "a claim keeps its claim_id, run_id, invocation_id, epoch, owner, claimed_at, claimed_version and rowid"
	claimForwardOnly      = "an ended or revoked claim never changes"
	claimTerminalUpdate   = "terminal run's claims are immutable"
	claimNoDelete         = "claims are never deleted"
	effectRowidOnce       = "UNIQUE constraint failed: implementation_effects.rowid"
	effectOperationOnce   = "UNIQUE constraint failed: implementation_effects.operation_id"
	effectKindOnce        = "UNIQUE constraint failed: implementation_effects.run_id, implementation_effects.invocation_id, implementation_effects.kind"
	effectTerminalInsert  = "terminal run takes no effects"
	effectKeyImmutable    = "an effect keeps its operation_id, run_id, invocation_id, claim_id, kind, manifest_sha256, connector, workspace_ref, intended_version and rowid"
	effectOutcomeOnce     = "an effect's dispatch and outcome are recorded once"
	effectTerminalUpdate  = "terminal run's start effects are immutable"
	effectNoDelete        = "effects are never deleted"
	claimInsertColumns    = `claim_id, run_id, invocation_id, epoch, owner, state, end_cause, claimed_at, renewed_at, lease_expires_at, claimed_version, ended_version`
	effectInsertColumns   = `operation_id, run_id, invocation_id, claim_id, kind, manifest_sha256, state, connector, workspace_ref, environment_ref, intended_version, dispatched_at, outcome_at, outcome_version, outcome_detail`
	claimProbeSelectTail  = `owner, 'revoked', 'taken_over', claimed_at, NULL, lease_expires_at, claimed_version, claimed_version FROM implementation_claims WHERE claim_id = ?`
	effectProbeSelectTail = `manifest_sha256, state, connector, workspace_ref, NULL, intended_version, NULL, NULL, NULL, NULL FROM implementation_effects WHERE operation_id = ?`
)

// dispatchGuardRun is a running planning run whose dispatch rows were all written
// by commands: plan-1's claim at epoch 1 (revoked taken_over) and epoch 2
// (active), its start effect succeeded (outcome recorded) and its abort
// dispatched (no outcome). The clock moves past the first lease for the takeover
// and back afterwards, since every run's deadline is fixed at admission.
type dispatchGuardRun struct {
	*taskRun
	revoked, active *DispatchClaim
	abort           string
}

func (f *runControlFixture) dispatchGuardRun(t *testing.T, key string) *dispatchGuardRun {
	t.Helper()
	run := f.planningClaimRun(t, key)
	first := run.started(t, claimRequest("plan-1", "owner-1"))
	claimedAt := f.now
	f.now = f.now.Add(time.Minute)
	second := run.takeOver(t, "plan-1", "owner-2")
	run.abortInvocation(t, second.Fence())
	abort, _ := abortOf(t, f.db, run.id, "plan-1")
	run.dispatch(t, second.Fence(), abort.OperationID)
	f.now = claimedAt
	return &dispatchGuardRun{taskRun: run, revoked: first, active: second, abort: abort.OperationID}
}

// stoppedDispatchRun is a stopped planning run whose start stayed dispatched (no
// outcome) and whose stop created an abort intent.
type stoppedDispatchRun struct {
	*taskRun
	claim *DispatchClaim
	abort string
}

func (f *runControlFixture) stoppedDispatchRun(t *testing.T, key string) *stoppedDispatchRun {
	t.Helper()
	run := f.planningClaimRun(t, key)
	claim := run.claim(t, claimRequest("plan-1", "owner-1"))
	run.dispatch(t, claim.Fence(), claim.StartOperationID)
	run.stop(t, RunStopRequest{Event: "fail", Code: "internal_error", Message: "x"})
	abort, _ := abortOf(t, f.db, run.id, "plan-1")
	return &stoppedDispatchRun{taskRun: run, claim: claim, abort: abort.OperationID}
}

// terminalWithActiveClaim is a run made terminal by direct SQL (a stop transition
// and control row, as run_control_test.go T4 does) while its claim is active,
// which no command can produce: the stop path revokes every claim.
func (f *runControlFixture) terminalWithActiveClaim(t *testing.T, key string) *DispatchClaim {
	t.Helper()
	run := f.planningClaimRun(t, key)
	claim := run.claim(t, claimRequest("plan-1", "owner-1"))
	insertFixtureTransition(t, f.db, run.id, run.version+1, [2]string{"running", "planning"}, [2]string{"failed", "done"})
	execFixture(t, f.db, `UPDATE implementation_run_control SET version = ?, state = 'failed', phase = 'done',
		stop_code = 'internal_error', stop_message = 'fixture', stop_phase = 'planning' WHERE run_id = ?`, run.version+1, run.id)
	return claim
}

type dispatchProbe struct {
	name     string
	messages []string
	query    string // %s takes the form's verb
	args     []any
}

var dispatchInsertForms = []struct{ name, verb, suffix string }{
	{"insert", "INSERT INTO", ""},
	{"insert_or_replace", "INSERT OR REPLACE INTO", ""},
	{"replace", "REPLACE INTO", ""},
	{"insert_or_ignore", "INSERT OR IGNORE INTO", ""},
	{"on_conflict_do_update", "INSERT INTO", " ON CONFLICT DO UPDATE SET state = excluded.state"},
}

var dispatchUpdateForms = []struct{ name, verb string }{
	{"update", "UPDATE"},
	{"update_or_replace", "UPDATE OR REPLACE"},
	{"update_or_ignore", "UPDATE OR IGNORE"},
}

// Every 012 guard refuses every statement form that reaches it and leaves its
// table unchanged; each probe gets fresh rows, so a guard missing from one form
// cannot hide another.
func TestClaimTriggersRejectDirectSQL(t *testing.T) {
	f := newBudgetFixture(t)
	insertProbes := func(g *dispatchGuardRun, stopped *stoppedDispatchRun) map[string][]dispatchProbe {
		start := g.revoked.StartOperationID
		return map[string][]dispatchProbe{
			"implementation_claims": {
				{"claim_id", []string{claimIDOnce}, `%s implementation_claims (` + claimInsertColumns + `)
					SELECT claim_id, run_id, invocation_id, epoch + 1000, ` + claimProbeSelectTail, []any{g.revoked.ClaimID}},
				{"epoch", []string{claimEpochOnce}, `%s implementation_claims (` + claimInsertColumns + `)
					SELECT 'fresh-claim', run_id, invocation_id, epoch, ` + claimProbeSelectTail, []any{g.revoked.ClaimID}},
				{"one_active", []string{claimOneActiveOnce}, `%s implementation_claims (` + claimInsertColumns + `)
					SELECT 'fresh-claim', run_id, invocation_id, epoch + 1000, owner, 'active', NULL, claimed_at, NULL, lease_expires_at,
					claimed_version, NULL FROM implementation_claims WHERE claim_id = ?`, []any{g.active.ClaimID}},
				{"rowid", []string{claimRowidOnce}, `%s implementation_claims (rowid, ` + claimInsertColumns + `)
					SELECT rowid, 'fresh-claim', run_id, invocation_id, epoch + 1000, ` + claimProbeSelectTail, []any{g.revoked.ClaimID}},
				{"terminal", []string{claimTerminalInsert}, `%s implementation_claims (` + claimInsertColumns + `)
					SELECT 'fresh-claim', run_id, invocation_id, epoch + 1000, ` + claimProbeSelectTail, []any{stopped.claim.ClaimID}},
			},
			"implementation_effects": {
				{"operation_id", []string{effectOperationOnce}, `%s implementation_effects (` + effectInsertColumns + `)
					SELECT operation_id, run_id, invocation_id, claim_id, 'probe', ` + effectProbeSelectTail, []any{start}},
				{"kind", []string{effectKindOnce}, `%s implementation_effects (` + effectInsertColumns + `)
					SELECT 'fresh-operation', run_id, invocation_id, claim_id, kind, ` + effectProbeSelectTail, []any{start}},
				{"rowid", []string{effectRowidOnce}, `%s implementation_effects (rowid, ` + effectInsertColumns + `)
					SELECT rowid, 'fresh-operation', run_id, invocation_id, claim_id, 'probe', ` + effectProbeSelectTail, []any{start}},
				{"terminal", []string{effectTerminalInsert}, `%s implementation_effects (` + effectInsertColumns + `)
					SELECT 'fresh-operation', run_id, invocation_id, claim_id, 'probe', ` + effectProbeSelectTail, []any{stopped.claim.StartOperationID}},
			},
		}
	}
	for _, table := range []string{"implementation_claims", "implementation_effects"} {
		names := insertProbes(&dispatchGuardRun{revoked: &DispatchClaim{}, active: &DispatchClaim{}},
			&stoppedDispatchRun{claim: &DispatchClaim{}})[table]
		for i := range names {
			for _, form := range dispatchInsertForms {
				t.Run(table+"/insert/"+names[i].name+"/"+form.name, func(t *testing.T) {
					key := fmt.Sprintf("%s-%d-%s", table, i, form.name)
					probe := insertProbes(f.dispatchGuardRun(t, key), f.stoppedDispatchRun(t, key+"-stopped"))[table][i]
					requireGuardAborts(t, f.db, table, probe.name+" "+form.name, probe.messages,
						fmt.Sprintf(probe.query, form.verb)+form.suffix, probe.args...)
				})
			}
		}
	}

	claimUpdates := func(g *dispatchGuardRun) []dispatchProbe {
		active, revoked := g.active.ClaimID, g.revoked.ClaimID
		key := []string{claimKeyImmutable}
		return []dispatchProbe{
			{"claim_id", key, `%s implementation_claims SET claim_id = 'other' WHERE claim_id = ?`, []any{active}},
			{"run_id", key, `%s implementation_claims SET run_id = 'other' WHERE claim_id = ?`, []any{active}},
			{"invocation_id", key, `%s implementation_claims SET invocation_id = 'plan-9' WHERE claim_id = ?`, []any{active}},
			{"epoch", key, `%s implementation_claims SET epoch = 1 WHERE claim_id = ?`, []any{active}},
			{"owner", key, `%s implementation_claims SET owner = 'owner-9' WHERE claim_id = ?`, []any{active}},
			{"claimed_at", key, `%s implementation_claims SET claimed_at = 'other' WHERE claim_id = ?`, []any{active}},
			{"claimed_version", key, `%s implementation_claims SET claimed_version = claimed_version + 1 WHERE claim_id = ?`, []any{active}},
			{"rowid_of_other_row", key, `%s implementation_claims SET rowid = (SELECT rowid FROM implementation_claims WHERE claim_id = ?)
				WHERE claim_id = ?`, []any{revoked, active}},
			{"free_rowid", key, `%s implementation_claims SET rowid = 1000000 WHERE claim_id = ?`, []any{active}},
			{"revoked_lease", []string{claimForwardOnly}, `%s implementation_claims SET lease_expires_at = 'other' WHERE claim_id = ?`, []any{revoked}},
			{"revoked_made_active", []string{claimForwardOnly}, `%s implementation_claims SET state = 'active', end_cause = NULL WHERE claim_id = ?`, []any{revoked}},
			{"delete", []string{claimNoDelete}, `DELETE FROM implementation_claims WHERE claim_id = ?`, []any{active}},
		}
	}
	effectUpdates := func(g *dispatchGuardRun, stopped *stoppedDispatchRun) []dispatchProbe {
		start, abort := g.revoked.StartOperationID, g.abort
		key := []string{effectKeyImmutable}
		return []dispatchProbe{
			{"operation_id", key, `%s implementation_effects SET operation_id = 'other' WHERE operation_id = ?`, []any{abort}},
			{"run_id", key, `%s implementation_effects SET run_id = 'other' WHERE operation_id = ?`, []any{abort}},
			{"invocation_id", key, `%s implementation_effects SET invocation_id = 'plan-9' WHERE operation_id = ?`, []any{abort}},
			{"claim_id", key, `%s implementation_effects SET claim_id = ? WHERE operation_id = ?`, []any{g.revoked.ClaimID, abort}},
			{"kind", key, `%s implementation_effects SET kind = 'start' WHERE operation_id = ?`, []any{abort}},
			{"manifest_sha256", key, `%s implementation_effects SET manifest_sha256 = 'other' WHERE operation_id = ?`, []any{abort}},
			{"connector", key, `%s implementation_effects SET connector = 'other' WHERE operation_id = ?`, []any{abort}},
			{"workspace_ref", key, `%s implementation_effects SET workspace_ref = 'other' WHERE operation_id = ?`, []any{abort}},
			{"intended_version", key, `%s implementation_effects SET intended_version = intended_version + 1 WHERE operation_id = ?`, []any{abort}},
			{"rowid_of_other_row", key, `%s implementation_effects SET rowid = (SELECT rowid FROM implementation_effects WHERE operation_id = ?)
				WHERE operation_id = ?`, []any{start, abort}},
			{"free_rowid", key, `%s implementation_effects SET rowid = 1000000 WHERE operation_id = ?`, []any{abort}},
			{"outcome_environment_ref", []string{effectOutcomeOnce}, `%s implementation_effects SET environment_ref = 'other' WHERE operation_id = ?`, []any{start}},
			{"outcome_state", []string{effectOutcomeOnce}, `%s implementation_effects SET state = 'failed' WHERE operation_id = ?`, []any{start}},
			{"outcome_cleared", []string{effectOutcomeOnce}, `%s implementation_effects SET outcome_at = NULL, state = 'dispatched' WHERE operation_id = ?`, []any{start}},
			{"dispatched_at", []string{effectOutcomeOnce}, `%s implementation_effects SET dispatched_at = 'other' WHERE operation_id = ?`, []any{abort}},
			{"terminal_start", []string{effectTerminalUpdate}, `%s implementation_effects SET state = 'succeeded' WHERE operation_id = ?`, []any{stopped.claim.StartOperationID}},
			{"delete", []string{effectNoDelete}, `DELETE FROM implementation_effects WHERE operation_id = ?`, []any{abort}},
		}
	}
	empty := &dispatchGuardRun{revoked: &DispatchClaim{}, active: &DispatchClaim{}}
	for i, probe := range claimUpdates(empty) {
		for _, form := range dispatchUpdateForms {
			if probe.name == "delete" && form.name != "update" {
				continue
			}
			t.Run("implementation_claims/update/"+probe.name+"/"+form.name, func(t *testing.T) {
				probe := claimUpdates(f.dispatchGuardRun(t, fmt.Sprintf("claim-update-%d-%s", i, form.name)))[i]
				requireGuardAborts(t, f.db, "implementation_claims", probe.name+" "+form.name, probe.messages,
					strings.Replace(probe.query, "%s", form.verb, 1), probe.args...)
			})
		}
	}
	for i, probe := range effectUpdates(empty, &stoppedDispatchRun{claim: &DispatchClaim{}}) {
		for _, form := range dispatchUpdateForms {
			if probe.name == "delete" && form.name != "update" {
				continue
			}
			t.Run("implementation_effects/update/"+probe.name+"/"+form.name, func(t *testing.T) {
				key := fmt.Sprintf("effect-update-%d-%s", i, form.name)
				probe := effectUpdates(f.dispatchGuardRun(t, key), f.stoppedDispatchRun(t, key+"-stopped"))[i]
				requireGuardAborts(t, f.db, "implementation_effects", probe.name+" "+form.name, probe.messages,
					strings.Replace(probe.query, "%s", form.verb, 1), probe.args...)
			})
		}
	}

	// Only the terminal guard refuses a change to an active claim of a terminal run.
	t.Run("implementation_claims/update/terminal", func(t *testing.T) {
		claim := f.terminalWithActiveClaim(t, "claim-terminal-update")
		for _, form := range dispatchUpdateForms {
			requireGuardAborts(t, f.db, "implementation_claims", "terminal "+form.name, []string{claimTerminalUpdate},
				form.verb+` implementation_claims SET lease_expires_at = 'other' WHERE claim_id = ?`, claim.ClaimID)
		}
	})
	// A stopped run's abort still progresses (D7): direct SQL may record its dispatch.
	t.Run("implementation_effects/update/terminal_abort_exempt", func(t *testing.T) {
		stopped := f.stoppedDispatchRun(t, "abort-exempt")
		execFixture(t, f.db, `UPDATE implementation_effects SET state = 'dispatched', dispatched_at = 'fixture' WHERE operation_id = ?`, stopped.abort)
		if abort := effectByOperation(t, f.db, stopped.abort); abort.State != "dispatched" || abort.DispatchedAt != nullText("fixture") {
			t.Fatalf("terminal abort update: %+v", abort)
		}
	})
}

// Migration 012 is idempotent: re-running every migration over a database with
// claims and effects changes no row and no schema object, and leaves exactly
// 012's triggers and partial index.
func TestClaimMigrationIdempotent(t *testing.T) {
	f := newBudgetFixture(t)
	f.dispatchGuardRun(t, "migrate")
	f.stoppedDispatchRun(t, "migrate-stopped")
	before := map[string][]string{}
	for _, table := range []string{"implementation_claims", "implementation_effects"} {
		before[table] = tableRows(t, f.db, table)
	}
	schema := schemaObjects(t, f.db)
	for range 2 {
		if err := RunMigrations(admissionContext(t), f.db, "../../migrations"); err != nil {
			t.Fatal(err)
		}
		for table, rows := range before {
			if after := tableRows(t, f.db, table); !reflect.DeepEqual(after, rows) {
				t.Fatalf("re-running migrations changed %s:\nbefore %v\nafter  %v", table, rows, after)
			}
		}
		if !reflect.DeepEqual(schemaObjects(t, f.db), schema) {
			t.Fatal("re-running migrations changed the schema")
		}
	}
	var dispatch []string
	for name := range triggerNames(t, f.db) {
		if strings.HasPrefix(name, "implementation_claims_") || strings.HasPrefix(name, "implementation_effects_") {
			dispatch = append(dispatch, name)
		}
	}
	sort.Strings(dispatch)
	if !reflect.DeepEqual(dispatch, dispatchTriggers) {
		t.Fatalf("012 triggers:\n got %v\nwant %v", dispatch, dispatchTriggers)
	}
	var index string
	if err := f.db.QueryRow(`SELECT sql FROM sqlite_master WHERE type = 'index' AND name = 'implementation_claims_one_active'`).Scan(&index); err != nil ||
		!strings.Contains(index, "WHERE state = 'active'") {
		t.Fatalf("partial index: %q %v", index, err)
	}
}

// Old database (proposal §8 007b): a 001–011 database holding queued, running
// (active attempt, begun implementer invocation, reserved spend row) and terminal
// runs, built by commands except two direct-SQL fixture rows: the terminal run's
// stop transition and control row (as run_control_test.go T4) and the reserved
// row (as TestReservationTriggersRejectDirectSQL). Before 012 a Stop fails and
// changes nothing; applying 012 twice changes no row; afterwards the running
// run's invocation is claimable and a Stop runs stopDispatch.
func TestClaimOldDatabaseUpgrade(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pre-012.db")
	db := admissionDB(t, path, false)
	for _, file := range migrationFiles(t) {
		if filepath.Base(file) >= "012" {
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
	running, attempt := f.spendRun(t, "old-running", "")
	execFixture(t, db, `INSERT INTO implementation_spend (run_id, invocation_id, call_id, reserved_cents, state, observed_cents, reserved_version)
		VALUES (?, ?, 'old-call', 10, 'reserved', NULL, ?)`, running.id, attempt.ID, running.version)
	terminal := f.admit(t, "old-terminal", admissionRequest)
	insertFixtureTransition(t, db, terminal, 2, [2]string{"queued", "queued"}, [2]string{"blocked", "done"})
	execFixture(t, db, `UPDATE implementation_run_control SET version = 2, state = 'blocked', phase = 'done',
		stop_code = 'base_moved', stop_message = 'fixture', stop_phase = 'queued' WHERE run_id = ?`, terminal)

	tables := []string{"implementation_runs", "implementation_run_control", "implementation_transitions", "implementation_evidence",
		"implementation_evidence_items", "implementation_binding_items", "implementation_tasks", "implementation_attempts",
		"implementation_invocations", "implementation_allowance_uses", "implementation_spend"}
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

	_, err := f.control.Stop(admissionContext(t), running.id, running.version, RunStopRequest{Event: "fail", Code: "internal_error", Message: "x"})
	if err == nil || !strings.Contains(err.Error(), "implementation_claims") {
		t.Fatalf("stop before 012: %v", err)
	}
	requireRows("a stop refused before 012")

	var schema []string
	for i := range 2 {
		if err := RunMigrations(admissionContext(t), db, "../../migrations"); err != nil {
			t.Fatal(err)
		}
		requireRows("migration 012")
		if i == 1 && !reflect.DeepEqual(schema, schemaObjects(t, db)) {
			t.Fatal("re-running migrations changed the schema")
		}
		schema = schemaObjects(t, db)
	}

	claim := running.claim(t, claimRequest(attempt.ID, "owner-1"))
	running.stop(t, RunStopRequest{Event: "fail", Code: "internal_error", Message: "x"})
	requireStopDispatch(t, running, claim, dispatchConnector, false)
	mustStart(t, f.control, queued, 1)
	if stored := readStoredControl(t, db, terminal); stored.Version != 2 || stored.State != "blocked" {
		t.Fatalf("terminal run after the upgrade: %+v", stored)
	}
}

// A native COMMIT failure (a deferred foreign key) leaves no partial state and
// discards the connection: through commit (Claim) and in the two writer
// transactions outside it (RenewClaim, RecordShutdown).
func TestClaimCommitFailureDiscardsConnection(t *testing.T) {
	for _, command := range []string{"claim", "renew", "shutdown"} {
		t.Run(command, func(t *testing.T) {
			f := newBudgetFixture(t)
			run := f.planningClaimRun(t, "commit-failure")
			var claim *DispatchClaim
			var abort string
			table, event := "implementation_claims", "INSERT"
			switch command {
			case "renew":
				claim = run.claim(t, claimRequest("plan-1", "owner-1"))
				event = "UPDATE"
			case "shutdown":
				claim = run.started(t, claimRequest("plan-1", "owner-1"))
				run.stop(t, RunStopRequest{Event: "fail", Code: "internal_error", Message: "x"})
				effect, _ := abortOf(t, f.db, run.id, "plan-1")
				abort, table, event = effect.OperationID, "implementation_effects", "UPDATE"
			}
			f.db.SetMaxOpenConns(1)
			independent := admissionDB(t, f.path, false)
			before := snapshotDispatch(t, independent, run.id)
			execFixture(t, f.db, `CREATE TABLE dispatch_commit_parent(id INTEGER PRIMARY KEY);
CREATE TABLE dispatch_commit_probe(ref INTEGER REFERENCES dispatch_commit_parent(id) DEFERRABLE INITIALLY DEFERRED);
CREATE TRIGGER dispatch_commit_failure AFTER `+event+` ON `+table+` BEGIN INSERT INTO dispatch_commit_probe VALUES (123); END;`)
			exec := func() error {
				switch command {
				case "claim":
					_, _, err := f.control.Claim(admissionContext(t), run.id, claimRequest("plan-1", "owner-1"))
					return err
				case "renew":
					_, err := f.control.RenewClaim(admissionContext(t), claim.Fence(), dispatchLease)
					return err
				}
				return f.control.RecordShutdown(admissionContext(t), abort, implementation.EffectEventDispatch)
			}
			if err := exec(); err == nil || !strings.Contains(err.Error(), "commit ") {
				t.Fatalf("native commit failure: %v", err)
			}
			requireDispatchUnchanged(t, independent, run.id, before)
			var probes int
			if err := independent.QueryRow(`SELECT count(*) FROM dispatch_commit_probe`).Scan(&probes); err != nil || probes != 0 {
				t.Fatalf("probe rows survived: %d %v", probes, err)
			}
			if _, err := independent.Exec(`DROP TRIGGER dispatch_commit_failure`); err != nil {
				t.Fatal("writer lock leaked after failed commit:", err)
			}
			if err := exec(); err != nil {
				t.Fatal("native transaction retained after failed commit:", err)
			}
		})
	}
}
