package repository

import (
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"testing"
)

var traceSummaryTriggers = []string{
	"implementation_trace_summaries_invocation_once",
	"implementation_trace_summaries_no_delete",
	"implementation_trace_summaries_no_update",
	"implementation_trace_summaries_rowid_once",
}

func TestTraceSummaryTriggersRejectDirectSQL(t *testing.T) {
	f := newBudgetFixture(t)
	_, _, first := f.startedImplementer(t, "first", "")
	_, _, fresh := f.startedImplementer(t, "fresh", "")
	if _, err := f.control.RecordTraceSummary(admissionContext(t), first.Fence(), acceptedTrace(t)); err != nil {
		t.Fatal(err)
	}
	const columns = `run_id, invocation_id, claim_epoch, status, reason, content_sha256, received_at`
	const values = `?, ?, ?, 'rejected', 'malformed', ?, received_at FROM implementation_trace_summaries WHERE run_id = ?`
	for _, collision := range []struct {
		name, prefix, message string
		claim                 *DispatchClaim
	}{
		{"key", "", "UNIQUE constraint failed: implementation_trace_summaries.run_id, implementation_trace_summaries.invocation_id", first},
		{"rowid", "rowid, ", "UNIQUE constraint failed: implementation_trace_summaries.rowid", fresh},
	} {
		probe := replaceProbe{table: traceTable, columns: collision.prefix + columns, source: "SELECT " + collision.prefix + values, set: "content_sha256 = excluded.content_sha256"}
		for _, form := range conflictForms {
			t.Run(collision.name+"/"+form.name, func(t *testing.T) {
				claim := collision.claim
				requireGuardAborts(t, f.db, traceTable, form.name, []string{collision.message}, probe.statement(form.name, form.verb),
					claim.RunID, claim.InvocationID, claim.Epoch, contentDigest("other"), first.RunID)
			})
		}
	}
	immutable := []string{"trace summaries are append-only"}
	for _, form := range dispatchUpdateForms {
		for _, set := range []string{"rowid = 1000000", "invocation_id = 'other'", "summary = X'01'", "claim_epoch = claim_epoch + 1"} {
			requireGuardAborts(t, f.db, traceTable, form.name, immutable, form.verb+" "+traceTable+" SET "+set)
		}
	}
	requireGuardAborts(t, f.db, traceTable, "delete", immutable, "DELETE FROM "+traceTable)
}

func TestTraceSummaryOldDatabaseUpgrade(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pre-015.db")
	db := admissionDB(t, path, false)
	for _, file := range migrationFiles(t) {
		if filepath.Base(file) >= "015" {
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
	run, _, claim := f.startedImplementer(t, "terminal", "")
	run.stop(t, RunStopRequest{Event: "fail", Code: "internal_error", Message: "x"})
	before := triggerNames(t, db)
	snapshot := map[string][]string{}
	for _, table := range []string{"implementation_run_control", "implementation_transitions", "implementation_attempts", "implementation_invocations", "implementation_claims", "implementation_effects", "implementation_spend", "implementation_evidence"} {
		snapshot[table] = tableRows(t, db, table)
	}
	ctx := admissionContext(t)
	if err := RunMigrations(ctx, db, "../../migrations"); err != nil {
		t.Fatal(err)
	}
	var added []string
	for name := range triggerNames(t, db) {
		if !before[name] {
			added = append(added, name)
		}
	}
	sort.Strings(added)
	if !reflect.DeepEqual(added, traceSummaryTriggers) {
		t.Fatalf("015 added %v, want %v", added, traceSummaryTriggers)
	}
	schema := schemaObjects(t, db)
	record := acceptedTrace(t)
	if got, err := f.control.RecordTraceSummary(ctx, claim.Fence(), record); err != nil || got != TraceStored {
		t.Fatalf("write after terminal stop revoked claim: %v, %v", got, err)
	}
	if err := RunMigrations(ctx, db, "../../migrations"); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(schema, schemaObjects(t, db)) {
		t.Fatal("re-running migrations changed the schema")
	}
	requireTrace(t, db, claim, record, f.now)
	for table, rows := range snapshot {
		if !reflect.DeepEqual(rows, tableRows(t, db, table)) {
			t.Errorf("upgrade or trace write changed %s", table)
		}
	}
}
