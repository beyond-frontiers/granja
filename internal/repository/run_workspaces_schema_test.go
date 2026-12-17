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

	"github.com/google/uuid"

	"granja/internal/implementation"
)

// workspaceTriggers are the triggers migration 014 adds, by name, written by hand.
var workspaceTriggers = []string{
	"implementation_workspaces_forward_only",
	"implementation_workspaces_import_candidate",
	"implementation_workspaces_import_once",
	"implementation_workspaces_insert_preparing",
	"implementation_workspaces_key_immutable",
	"implementation_workspaces_key_once",
	"implementation_workspaces_no_delete",
	"implementation_workspaces_removal",
	"implementation_workspaces_rowid_once",
	"implementation_workspaces_terminal_insert",
	"implementation_workspaces_terminal_update",
}

// The 014 guard messages, written by hand.
const (
	workspaceRowidOnce        = "UNIQUE constraint failed: implementation_workspaces.rowid"
	workspaceKeyOnce          = "UNIQUE constraint failed: implementation_workspaces.run_id, implementation_workspaces.attempt_id"
	workspaceInsertPreparing  = "a workspace is recorded preparing, with nothing imported or removed"
	workspaceTerminalInsert   = "terminal run takes no workspaces"
	workspaceKeyImmutable     = "a workspace keeps its run_id, attempt_id, task_id, workspace_ref, prerequisites, input_commit, prepared_version, prepared_at and rowid"
	workspaceForwardOnly      = "a workspace moves preparing → ready → removed, sets removed_at with the removal and never changes once removed"
	workspaceImportOnce       = "a workspace import is recorded once, candidate_commit and imported_at together"
	workspaceImportCandidate  = "a workspace imports its attempt's recorded candidate commit"
	workspaceRemoval          = "a workspace is removed only when no agent ever ran in it, or its agent is confirmed ended and its result imported"
	workspaceTerminalUpdate   = "terminal run's workspaces take only an import or a removal"
	workspaceNoDelete         = "workspaces are never deleted"
	workspaceInsertColumns    = `run_id, attempt_id, task_id, workspace_ref, state, prerequisites, input_commit, candidate_commit, imported_at, prepared_version, prepared_at, removed_at`
	workspaceWhereAttempt     = ` FROM implementation_workspaces WHERE run_id = ? AND attempt_id = ?`
	workspaceUpdateWhere      = ` WHERE run_id = ? AND attempt_id = ?`
	workspaceFixtureTime      = "2026-11-07T07:30:00Z"
	workspaceSelectUnchanged  = `task_id, workspace_ref, 'preparing', prerequisites, input_commit, NULL, NULL, prepared_version, prepared_at, NULL`
	workspacePreparingNewRow  = `'U1', 'ws/v1/fixture', 'preparing', '[]', input_commit, NULL, NULL, prepared_version, prepared_at, NULL`
	workspaceStoppedPreparing = "U1 is preparing on a stopped run"
)

// workspaceGuardRun is a running implementing run (taskPlan) with two ready
// workspaces, all built by commands: attempt X (U1) reported candidateX and its
// agent is confirmed ended by a drained relay, not yet imported; attempt Z (U3)
// is active and was never claimed. other is a second implementing run whose U1
// attempt has no workspace (a fresh key), and stopped a stopped run whose U1
// workspace is preparing and whose U3 attempt has none.
type workspaceGuardRun struct {
	*taskRun
	x, z          string
	other         *taskRun
	otherAttempt  string
	stopped       *taskRun
	stoppedX      string
	stoppedFreshZ string
}

func (f *runControlFixture) workspaceGuardRun(t *testing.T, key string) *workspaceGuardRun {
	t.Helper()
	run, x := f.readyWorkspace(t, key)
	claim := run.started(t, claimRequest(x.ID, "owner-1"))
	run.report(t, x.ID, candidateX)
	run.endClaim(t, claim.Fence(), true)
	z := run.begin(t, "U3")
	run.invoke(t, implementerInvocation(z.ID))
	run.beginWorkspace(t, z.ID, nil, workspaceOther)
	run.markReady(t, z.ID)
	other, otherAttempt := f.spendRun(t, key+"-other", "")
	stopped, stoppedX := f.spendRun(t, key+"-stopped", "")
	stopped.beginWorkspace(t, stoppedX.ID, nil, workspaceInput)
	stopped.report(t, stoppedX.ID, candidateY)
	stoppedZ := stopped.begin(t, "U3")
	stopped.stop(t, RunStopRequest{Event: "block", Code: "integration_conflict", Message: workspaceStoppedPreparing})
	return &workspaceGuardRun{taskRun: run, x: x.ID, z: z.ID, other: other, otherAttempt: otherAttempt.ID,
		stopped: stopped, stoppedX: stoppedX.ID, stoppedFreshZ: stoppedZ.ID}
}

type workspaceProbe struct {
	name     string
	message  string
	prepare  func(t *testing.T, g *workspaceGuardRun) // optional, by commands
	query    string                                   // %s is the statement verb
	args     func(g *workspaceGuardRun) []any
	terminal bool // the probe targets the stopped run's rows
}

// importAndRemoveX imports X's candidate and removes X's workspace by command.
func importAndRemoveX(t *testing.T, g *workspaceGuardRun) {
	g.recordImport(t, g.x, candidateX)
	g.recordRemoval(t, g.x)
}

func importX(t *testing.T, g *workspaceGuardRun) { g.recordImport(t, g.x, candidateX) }

// forgeAbortWithoutStart gives Z (active, never claimed) a succeeded abort, a
// reported candidate and its import by direct SQL (a labelled fixture: no
// command records an abort without a start). AgentConfirmedEnded reads a start
// trace, so with no start effect Z's agent is not confirmed ended and, its
// attempt active on a running run, its workspace is not removable.
func forgeAbortWithoutStart(t *testing.T, g *workspaceGuardRun) {
	claimID := uuid.NewString()
	execFixture(t, g.f.db, `INSERT INTO implementation_claims (claim_id, run_id, invocation_id, epoch, owner, state, end_cause,
		claimed_at, lease_expires_at, claimed_version, ended_version) VALUES (?, ?, ?, 1, 'owner-1', 'ended', 'aborted', ?, ?, ?, ?)`,
		claimID, g.id, g.z, claimTime, claimLeaseExpiry, g.version, g.version)
	execFixture(t, g.f.db, `INSERT INTO implementation_effects (operation_id, run_id, invocation_id, claim_id, kind, state, connector,
		intended_version) VALUES (?, ?, ?, ?, 'abort', 'succeeded', ?, ?)`, uuid.NewString(), g.id, g.z, claimID, dispatchConnector, g.version)
	importZ(t, g)
}

// forgeStartWithoutOwnClaim gives Z a succeeded start whose claim is X's, so Z
// has no claim of its own, and imports Z's candidate, by direct SQL (a labelled
// fixture: Claim records a start with the invocation's own claim). The removal
// guard's latest-claim read finds no row; it must fail closed (TraceStarts
// cannot even build this trace, so Go refuses too).
func forgeStartWithoutOwnClaim(t *testing.T, g *workspaceGuardRun) {
	var claimID string
	if err := g.f.db.QueryRow(`SELECT claim_id FROM implementation_claims WHERE run_id = ? AND invocation_id = ?`, g.id, g.x).
		Scan(&claimID); err != nil {
		t.Fatal(err)
	}
	execFixture(t, g.f.db, `INSERT INTO implementation_effects (operation_id, run_id, invocation_id, claim_id, kind, manifest_sha256,
		state, connector, workspace_ref, intended_version) VALUES (?, ?, ?, ?, 'start', ?, 'succeeded', ?, ?, ?)`,
		uuid.NewString(), g.id, g.z, claimID, dispatchManifest, dispatchConnector, "ws/v1/"+g.id+"/"+g.z, g.version)
	importZ(t, g)
}

// importZ records a candidate on Z's attempt and its import, by direct SQL.
func importZ(t *testing.T, g *workspaceGuardRun) {
	execFixture(t, g.f.db, `UPDATE implementation_attempts SET candidate_commit = ? WHERE id = ?`, candidateZ, g.z)
	execFixture(t, g.f.db, `UPDATE implementation_workspaces SET candidate_commit = ?, imported_at = ?`+workspaceUpdateWhere,
		candidateZ, workspaceFixtureTime, g.id, g.z)
}

// Every 014 guard refuses every statement form that reaches it and leaves the
// table unchanged (Identity: recorded values immutable; UPDATE, REPLACE and
// DELETE refused). Each probe gets fresh runs, so a guard missing for one probe
// cannot hide another; each probe is reached by its own guard only.
func TestWorkspaceRecordTriggersRejectDirectSQL(t *testing.T) {
	f := newBudgetFixture(t)
	onX := func(g *workspaceGuardRun) []any { return []any{g.id, g.x} }
	onZ := func(g *workspaceGuardRun) []any { return []any{g.id, g.z} }
	onStoppedX := func(g *workspaceGuardRun) []any { return []any{g.stopped.id, g.stoppedX} }
	freshKey := func(g *workspaceGuardRun) []any { return []any{g.other.id, g.otherAttempt, g.id, g.x} }

	inserts := []workspaceProbe{
		{name: "rowid_once", message: workspaceRowidOnce, query: `%s implementation_workspaces (rowid, ` + workspaceInsertColumns + `)
			SELECT rowid, ?, ?, ` + workspacePreparingNewRow + workspaceWhereAttempt, args: freshKey},
		{name: "key_once", message: workspaceKeyOnce, query: `%s implementation_workspaces (` + workspaceInsertColumns + `)
			SELECT run_id, attempt_id, ` + workspaceSelectUnchanged + workspaceWhereAttempt, args: onZ},
		{name: "insert_preparing/ready", message: workspaceInsertPreparing, query: `%s implementation_workspaces (` + workspaceInsertColumns + `)
			SELECT ?, ?, 'U1', 'ws/v1/fixture', 'ready', '[]', input_commit, NULL, NULL, prepared_version, prepared_at, NULL` + workspaceWhereAttempt, args: freshKey},
		{name: "insert_preparing/removed", message: workspaceInsertPreparing, query: `%s implementation_workspaces (` + workspaceInsertColumns + `)
			SELECT ?, ?, 'U1', 'ws/v1/fixture', 'removed', '[]', input_commit, NULL, NULL, prepared_version, prepared_at, '` + workspaceFixtureTime + `'` + workspaceWhereAttempt, args: freshKey},
		{name: "insert_preparing/imported", message: workspaceInsertPreparing, query: `%s implementation_workspaces (` + workspaceInsertColumns + `)
			SELECT ?, ?, 'U1', 'ws/v1/fixture', 'preparing', '[]', input_commit, '` + candidateX + `', '` + workspaceFixtureTime + `', prepared_version, prepared_at, NULL` + workspaceWhereAttempt, args: freshKey},
		{name: "terminal_insert", message: workspaceTerminalInsert, query: `%s implementation_workspaces (` + workspaceInsertColumns + `)
			SELECT run_id, ?, 'U3', 'ws/v1/fixture', 'preparing', prerequisites, input_commit, NULL, NULL, prepared_version, prepared_at, NULL` + workspaceWhereAttempt,
			args: func(g *workspaceGuardRun) []any { return []any{g.stoppedFreshZ, g.stopped.id, g.stoppedX} }, terminal: true},
	}
	for i, probe := range inserts {
		t.Run(probe.name, func(t *testing.T) {
			g := f.workspaceGuardRun(t, fmt.Sprintf("workspace-insert-%d", i))
			for _, form := range dispatchInsertForms {
				requireGuardAborts(t, f.db, "implementation_workspaces", probe.name+" "+form.name, []string{probe.message},
					fmt.Sprintf(probe.query, form.verb)+form.suffix, probe.args(g)...)
			}
		})
	}

	key := func(name, set string) workspaceProbe {
		return workspaceProbe{name: "key_immutable/" + name, message: workspaceKeyImmutable,
			query: `%s implementation_workspaces SET ` + set + workspaceUpdateWhere, args: onX}
	}
	updates := []workspaceProbe{
		key("run_id", `run_id = 'other'`),
		{name: "key_immutable/attempt_id", message: workspaceKeyImmutable, query: `%s implementation_workspaces SET attempt_id = ?` + workspaceUpdateWhere,
			args: func(g *workspaceGuardRun) []any { return []any{g.z, g.id, g.x} }},
		key("task_id", `task_id = 'U3'`),
		key("workspace_ref", `workspace_ref = 'ws/v1/other'`),
		key("prerequisites", `prerequisites = '[{"task_id":"U3","attempt_id":"other","head":"`+candidateZ+`"}]'`),
		key("input_commit", `input_commit = '`+workspaceOther+`'`),
		key("prepared_version", `prepared_version = prepared_version + 1`),
		key("prepared_at", `prepared_at = '`+workspaceFixtureTime+`'`),
		{name: "key_immutable/rowid_of_other_row", message: workspaceKeyImmutable,
			query: `%s implementation_workspaces SET rowid = (SELECT rowid FROM implementation_workspaces WHERE run_id = ? AND attempt_id = ?)` + workspaceUpdateWhere,
			args:  func(g *workspaceGuardRun) []any { return []any{g.id, g.z, g.id, g.x} }},
		key("free_rowid", `rowid = 1000000`),
		{name: "forward_only/ready_to_preparing", message: workspaceForwardOnly, query: `%s implementation_workspaces SET state = 'preparing'` + workspaceUpdateWhere, args: onX},
		{name: "forward_only/unknown_state", message: workspaceForwardOnly, query: `%s implementation_workspaces SET state = 'archived'` + workspaceUpdateWhere, args: onX},
		{name: "forward_only/removed_at_without_removal", message: workspaceForwardOnly,
			query: `%s implementation_workspaces SET removed_at = '` + workspaceFixtureTime + `'` + workspaceUpdateWhere, args: onX},
		{name: "forward_only/removal_without_removed_at", message: workspaceForwardOnly, prepare: importX,
			query: `%s implementation_workspaces SET state = 'removed'` + workspaceUpdateWhere, args: onX},
		{name: "forward_only/removed_row_changes", message: workspaceForwardOnly, prepare: importAndRemoveX,
			query: `%s implementation_workspaces SET removed_at = '` + workspaceFixtureTime + `'` + workspaceUpdateWhere, args: onX},
		{name: "forward_only/removed_row_made_ready", message: workspaceForwardOnly, prepare: importAndRemoveX,
			query: `%s implementation_workspaces SET state = 'ready', removed_at = NULL` + workspaceUpdateWhere, args: onX},
		{name: "import_once/candidate_without_time", message: workspaceImportOnce,
			query: `%s implementation_workspaces SET candidate_commit = '` + candidateX + `'` + workspaceUpdateWhere, args: onX},
		{name: "import_once/time_without_candidate", message: workspaceImportOnce,
			query: `%s implementation_workspaces SET imported_at = '` + workspaceFixtureTime + `'` + workspaceUpdateWhere, args: onX},
		{name: "import_once/imported_time_changes", message: workspaceImportOnce, prepare: importX,
			query: `%s implementation_workspaces SET imported_at = '` + workspaceFixtureTime + `'` + workspaceUpdateWhere, args: onX},
		{name: "import_once/import_cleared", message: workspaceImportOnce, prepare: importX,
			query: `%s implementation_workspaces SET candidate_commit = NULL, imported_at = NULL` + workspaceUpdateWhere, args: onX},
		{name: "import_candidate/other_commit", message: workspaceImportCandidate,
			query: `%s implementation_workspaces SET candidate_commit = '` + candidateY + `', imported_at = '` + workspaceFixtureTime + `'` + workspaceUpdateWhere, args: onX},
		{name: "import_candidate/attempt_without_candidate", message: workspaceImportCandidate,
			query: `%s implementation_workspaces SET candidate_commit = '` + candidateX + `', imported_at = '` + workspaceFixtureTime + `'` + workspaceUpdateWhere, args: onZ},
		{name: "removal/agent_ended_not_imported", message: workspaceRemoval,
			query: `%s implementation_workspaces SET state = 'removed', removed_at = '` + workspaceFixtureTime + `'` + workspaceUpdateWhere, args: onX},
		{name: "removal/attempt_active_never_claimed", message: workspaceRemoval,
			query: `%s implementation_workspaces SET state = 'removed', removed_at = '` + workspaceFixtureTime + `'` + workspaceUpdateWhere, args: onZ},
		{name: "removal/abort_without_start_imported", message: workspaceRemoval, prepare: forgeAbortWithoutStart,
			query: `%s implementation_workspaces SET state = 'removed', removed_at = '` + workspaceFixtureTime + `'` + workspaceUpdateWhere, args: onZ},
		{name: "removal/start_without_own_claim_imported", message: workspaceRemoval, prepare: forgeStartWithoutOwnClaim,
			query: `%s implementation_workspaces SET state = 'removed', removed_at = '` + workspaceFixtureTime + `'` + workspaceUpdateWhere, args: onZ},
		{name: "no_delete", message: workspaceNoDelete, query: `DELETE FROM implementation_workspaces` + workspaceUpdateWhere, args: onX},
		{name: "terminal_update/preparing_to_ready", message: workspaceTerminalUpdate,
			query: `%s implementation_workspaces SET state = 'ready'` + workspaceUpdateWhere, args: onStoppedX, terminal: true},
		{name: "terminal_update/import_and_removal_together", message: workspaceTerminalUpdate,
			query: `%s implementation_workspaces SET candidate_commit = '` + candidateY + `', imported_at = '` + workspaceFixtureTime + `',
				state = 'removed', removed_at = '` + workspaceFixtureTime + `'` + workspaceUpdateWhere, args: onStoppedX, terminal: true},
	}
	for i, probe := range updates {
		t.Run(probe.name, func(t *testing.T) {
			g := f.workspaceGuardRun(t, fmt.Sprintf("workspace-update-%d", i))
			if probe.prepare != nil {
				probe.prepare(t, g)
			}
			for _, form := range dispatchUpdateForms {
				if strings.HasPrefix(probe.query, "DELETE") && form.name != "update" {
					continue
				}
				requireGuardAborts(t, f.db, "implementation_workspaces", probe.name+" "+form.name, []string{probe.message},
					strings.Replace(probe.query, "%s", form.verb, 1), probe.args(g)...)
			}
		})
	}

	// The guards leave the legitimate writes alone, by direct SQL too: on a
	// stopped run the import of the reported candidate and the removal (no agent
	// ever ran in a workspace whose run is terminal).
	t.Run("terminal_update/import_then_removal_allowed", func(t *testing.T) {
		g := f.workspaceGuardRun(t, "workspace-terminal-allowed")
		execFixture(t, f.db, `UPDATE implementation_workspaces SET candidate_commit = ?, imported_at = ?`+workspaceUpdateWhere,
			candidateY, workspaceFixtureTime, g.stopped.id, g.stoppedX)
		execFixture(t, f.db, `UPDATE implementation_workspaces SET state = 'removed', removed_at = ?`+workspaceUpdateWhere,
			workspaceFixtureTime, g.stopped.id, g.stoppedX)
		row := readWorkspaceRow(t, f.db, g.stopped.id, g.stoppedX)
		if row.State != "removed" || row.CandidateCommit != nullText(candidateY) || row.RemovedAt != nullText(workspaceFixtureTime) {
			t.Fatalf("stopped run's workspace: %+v", row)
		}
	})
}

// removalFixture is one row of the Go/SQL parity table (proposal §8, §11 008d
// plant 14): a start trace as plain data (nil: no start effect), the attempt's
// state and whether the run is terminal, and the two answers written by hand:
// AgentConfirmedEnded and "no agent ever ran" (removal case 1).
type removalFixture struct {
	name     string
	start    *StartTrace
	takeover bool // the trace's claim is epoch 2; epoch 1 was revoked taken_over
	attempt  implementation.AttemptState
	terminal bool
	ended    bool
	neverRan bool
}

func traceOf(start, abort implementation.EffectState, claim implementation.ClaimState, cause implementation.ClaimEndCause) *StartTrace {
	trace := &StartTrace{State: start, Claim: ClaimTrace{State: claim, EndCause: cause}}
	if abort != "" {
		trace.AbortOperationID, trace.AbortState = "abort-fixture", abort
	}
	return trace
}

const (
	intended   = implementation.EffectStateIntended
	dispatched = implementation.EffectStateDispatched
	succeeded  = implementation.EffectStateSucceeded
	failed     = implementation.EffectStateFailed
	cancelled  = implementation.EffectStateCancelled
	unknown    = implementation.EffectStateUnknown
	active     = implementation.ClaimStateActive
	ended      = implementation.ClaimStateEnded
	revoked    = implementation.ClaimStateRevoked
	reported   = implementation.AttemptStateReported
)

var removalFixtures = []removalFixture{
	{name: "no start, attempt active", attempt: implementation.AttemptStateActive},
	{name: "no start, attempt failed", attempt: implementation.AttemptStateFailed, neverRan: true},
	{name: "no start, attempt revoked, run terminal", attempt: implementation.AttemptStateRevoked, terminal: true, neverRan: true},
	{name: "no start, attempt active, run terminal", attempt: implementation.AttemptStateActive, terminal: true, neverRan: true},
	{name: "start intended", start: traceOf(intended, "", active, ""), attempt: implementation.AttemptStateActive},
	{name: "start dispatched", start: traceOf(dispatched, "", active, ""), attempt: implementation.AttemptStateActive},
	{name: "start succeeded, claim active", start: traceOf(succeeded, "", active, ""), attempt: reported},
	{name: "start unknown, no abort", start: traceOf(unknown, "", active, ""), attempt: reported},
	{name: "start succeeded, claim ended process_ended", start: traceOf(succeeded, "", ended, implementation.ClaimEndProcessEnded), attempt: reported, ended: true},
	{name: "start succeeded, claim revoked taken_over then ended process_ended", start: traceOf(succeeded, "", ended, implementation.ClaimEndProcessEnded),
		takeover: true, attempt: reported, ended: true},
	{name: "start succeeded, claim revoked taken_over", start: traceOf(succeeded, "", revoked, implementation.ClaimRevokedTakenOver), attempt: reported},
	{name: "start cancelled, claim ended aborted", start: traceOf(cancelled, "", ended, implementation.ClaimEndAborted), attempt: implementation.AttemptStateFailed, neverRan: true},
	{name: "start cancelled, claim revoked run_stopped, run terminal", start: traceOf(cancelled, "", revoked, implementation.ClaimRevokedRunStopped),
		attempt: implementation.AttemptStateRevoked, terminal: true, neverRan: true},
	{name: "start failed, no abort", start: traceOf(failed, "", ended, implementation.ClaimEndStartFailed), attempt: implementation.AttemptStateFailed, ended: true, neverRan: true},
	{name: "start failed, abort succeeded", start: traceOf(failed, succeeded, active, ""), attempt: implementation.AttemptStateActive, ended: true, neverRan: true},
	{name: "start failed, abort unknown", start: traceOf(failed, unknown, revoked, implementation.ClaimRevokedRunStopped), attempt: implementation.AttemptStateRevoked, terminal: true},
	{name: "start failed, abort failed", start: traceOf(failed, failed, revoked, implementation.ClaimRevokedRunStopped), attempt: implementation.AttemptStateRevoked, terminal: true},
	{name: "start failed, abort intended", start: traceOf(failed, intended, active, ""), attempt: implementation.AttemptStateActive},
	{name: "start failed, abort dispatched", start: traceOf(failed, dispatched, active, ""), attempt: implementation.AttemptStateActive},
	{name: "start failed, abort unknown, claim ended start_failed", start: traceOf(failed, unknown, ended, implementation.ClaimEndStartFailed), attempt: implementation.AttemptStateFailed},
	{name: "start succeeded, abort succeeded, run terminal", start: traceOf(succeeded, succeeded, revoked, implementation.ClaimRevokedRunStopped),
		attempt: implementation.AttemptStateRevoked, terminal: true, ended: true},
	{name: "start succeeded, abort unknown, claim ended process_ended", start: traceOf(succeeded, unknown, ended, implementation.ClaimEndProcessEnded), attempt: reported},
	{name: "start succeeded, abort failed, run terminal", start: traceOf(succeeded, failed, revoked, implementation.ClaimRevokedRunStopped),
		attempt: implementation.AttemptStateRevoked, terminal: true},
	{name: "start dispatched, abort unknown, run terminal", start: traceOf(dispatched, unknown, revoked, implementation.ClaimRevokedRunStopped),
		attempt: implementation.AttemptStateRevoked, terminal: true},
	{name: "start unknown, abort succeeded", start: traceOf(unknown, succeeded, ended, implementation.ClaimEndAborted), attempt: reported, ended: true},
	{name: "start succeeded, abort intended, claim ended process_ended", start: traceOf(succeeded, intended, ended, implementation.ClaimEndProcessEnded), attempt: reported},
}

// forgeRemovalFixture writes fixture's dispatch rows, attempt state and run
// state by direct SQL (a labelled fixture: several rows, such as an unknown abort
// with a process_ended claim, no command sequence produces) onto a run whose
// workspace for attempt X was recorded and made ready by commands. X's attempt
// carries candidateX so the import can be recorded. It returns the start
// operation ID ("" without a start).
func forgeRemovalFixture(t *testing.T, run *taskRun, x string, fixture removalFixture, imported bool) string {
	t.Helper()
	db := run.f.db
	execFixture(t, db, `UPDATE implementation_attempts SET state = ?, candidate_commit = ? WHERE id = ?`, fixture.attempt, candidateX, x)
	operation := ""
	if start := fixture.start; start != nil {
		epoch := int64(1)
		if fixture.takeover {
			execFixture(t, db, `INSERT INTO implementation_claims (claim_id, run_id, invocation_id, epoch, owner, state, end_cause,
				claimed_at, lease_expires_at, claimed_version, ended_version) VALUES (?, ?, ?, 1, 'owner-0', 'revoked', 'taken_over', ?, ?, ?, ?)`,
				uuid.NewString(), run.id, x, claimTime, claimLeaseExpiry, run.version, run.version)
			epoch = 2
		}
		claimID := uuid.NewString()
		var endCause, endedVersion any
		if start.Claim.State != active {
			endCause, endedVersion = string(start.Claim.EndCause), run.version
		}
		execFixture(t, db, `INSERT INTO implementation_claims (claim_id, run_id, invocation_id, epoch, owner, state, end_cause,
			claimed_at, lease_expires_at, claimed_version, ended_version) VALUES (?, ?, ?, ?, 'owner-1', ?, ?, ?, ?, ?, ?)`,
			claimID, run.id, x, epoch, start.Claim.State, endCause, claimTime, claimLeaseExpiry, run.version, endedVersion)
		operation = uuid.NewString()
		execFixture(t, db, `INSERT INTO implementation_effects (operation_id, run_id, invocation_id, claim_id, kind, manifest_sha256,
			state, connector, workspace_ref, intended_version) VALUES (?, ?, ?, ?, 'start', ?, ?, ?, ?, ?)`,
			operation, run.id, x, claimID, dispatchManifest, start.State, dispatchConnector, "ws/v1/"+run.id+"/"+x, run.version)
		if start.AbortOperationID != "" {
			execFixture(t, db, `INSERT INTO implementation_effects (operation_id, run_id, invocation_id, claim_id, kind, state, connector,
				intended_version) VALUES (?, ?, ?, ?, 'abort', ?, ?, ?)`, uuid.NewString(), run.id, x, claimID, start.AbortState,
				dispatchConnector, run.version)
		}
	}
	if imported {
		execFixture(t, db, `UPDATE implementation_workspaces SET candidate_commit = ?, imported_at = ?`+workspaceUpdateWhere,
			candidateX, workspaceFixtureTime, run.id, x)
	}
	if fixture.terminal {
		insertFixtureTransition(t, db, run.id, run.version+1, [2]string{"running", "implementing"}, [2]string{"blocked", "done"})
		execFixture(t, db, `UPDATE implementation_run_control SET version = ?, state = 'blocked', phase = 'done',
			stop_code = 'unsafe_recovery', stop_message = 'fixture', stop_phase = 'implementing' WHERE run_id = ?`, run.version+1, run.id)
		run.version++
	}
	return operation
}

// Go/SQL parity of the removal rule (proposal §8, §11 008d plant 14): over one
// table of start traces, AgentConfirmedEnded and agentNeverRan give the answers
// written by hand, workspaceRemovable combines them, and the 014 removal trigger
// accepts a direct removal exactly when the Go rule allows it, with and without
// an import. The forged rows are read back through TraceStarts, so each SQL case
// is the trace the Go predicate was given.
func TestWorkspaceRecordRemovalParity(t *testing.T) {
	f := newBudgetFixture(t)
	for i, fixture := range removalFixtures {
		t.Run(fixture.name, func(t *testing.T) {
			if fixture.start != nil {
				if got := AgentConfirmedEnded(*fixture.start); got != fixture.ended {
					t.Errorf("AgentConfirmedEnded = %v, want %v", got, fixture.ended)
				}
			} else if fixture.ended {
				t.Fatal("fixture: a trace without a start cannot be ended")
			}
			if got := agentNeverRan(fixture.start, fixture.attempt, fixture.terminal); got != fixture.neverRan {
				t.Errorf("agentNeverRan = %v, want %v", got, fixture.neverRan)
			}
			for _, imported := range []bool{false, true} {
				want := fixture.neverRan || (imported && fixture.ended)
				if got := workspaceRemovable(fixture.start, fixture.attempt, fixture.terminal, imported); got != want {
					t.Errorf("imported=%v: workspaceRemovable = %v, want %v", imported, got, want)
				}
				run, x := f.readyWorkspace(t, fmt.Sprintf("parity-%d-%v", i, imported))
				operation := forgeRemovalFixture(t, run, x.ID, fixture, imported)
				requireForgedTrace(t, run, x.ID, operation, fixture)
				query := `UPDATE implementation_workspaces SET state = 'removed', removed_at = ?` + workspaceUpdateWhere
				if want {
					execFixture(t, f.db, query, workspaceFixtureTime, run.id, x.ID)
					if row := readWorkspaceRow(t, f.db, run.id, x.ID); row.State != "removed" {
						t.Errorf("imported=%v: removal accepted but row is %+v", imported, row)
					}
					continue
				}
				requireGuardAborts(t, f.db, "implementation_workspaces", fmt.Sprintf("removal imported=%v", imported),
					[]string{workspaceRemoval}, query, workspaceFixtureTime, run.id, x.ID)
			}
		})
	}
}

// requireForgedTrace reads the forged rows back (TraceStarts, the attempt row,
// the control row) and requires them to be the fixture's trace.
func requireForgedTrace(t *testing.T, run *taskRun, x, operation string, fixture removalFixture) {
	t.Helper()
	if attempt := storedAttemptByID(t, run.f.db, run.id, x); attempt.State != string(fixture.attempt) {
		t.Fatalf("forged attempt: %+v", attempt)
	}
	if terminal := readStoredControl(t, run.f.db, run.id).State != "running"; terminal != fixture.terminal {
		t.Fatalf("forged run terminal = %v", terminal)
	}
	if fixture.start == nil {
		return
	}
	traces, err := run.repo.TraceStarts(admissionContext(t), []string{operation})
	if err != nil {
		t.Fatal(err)
	}
	trace := traces[operation]
	want := *fixture.start
	if trace.State != want.State || trace.AbortState != want.AbortState || (trace.AbortOperationID != "") != (want.AbortOperationID != "") ||
		trace.Claim.State != want.Claim.State || trace.Claim.EndCause != want.Claim.EndCause ||
		trace.AttemptState != fixture.attempt || trace.RunTerminal != fixture.terminal {
		t.Fatalf("forged trace:\n got %+v\nwant %+v", trace, want)
	}
}

// Migration 014 is idempotent: re-running every migration over a database with
// workspaces in every state changes no row and no schema object, and leaves
// exactly 014's triggers.
func TestWorkspaceRecordMigrationIdempotent(t *testing.T) {
	f := newBudgetFixture(t)
	g := f.workspaceGuardRun(t, "migrate")
	importAndRemoveX(t, g)
	before := tableRows(t, f.db, "implementation_workspaces")
	if len(before) != 3 {
		t.Fatalf("fixture rows: %v", before)
	}
	schema := schemaObjects(t, f.db)
	for range 2 {
		if err := RunMigrations(admissionContext(t), f.db, "../../migrations"); err != nil {
			t.Fatal(err)
		}
		if after := tableRows(t, f.db, "implementation_workspaces"); !reflect.DeepEqual(after, before) {
			t.Fatalf("re-running migrations changed workspaces:\nbefore %v\nafter  %v", before, after)
		}
		if !reflect.DeepEqual(schemaObjects(t, f.db), schema) {
			t.Fatal("re-running migrations changed the schema")
		}
	}
	var names []string
	for name := range triggerNames(t, f.db) {
		if strings.HasPrefix(name, "implementation_workspaces_") {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	if !reflect.DeepEqual(names, workspaceTriggers) {
		t.Fatalf("014 triggers:\n got %v\nwant %v", names, workspaceTriggers)
	}
}

// Old database (proposal §9, §11 008d): a 001–013 database holding queued,
// running (an implementer started) and terminal runs, all built by commands.
// Before 014 BeginWorkspace fails, is not a typed refusal and changes nothing,
// while a Stop still commits (a stop writes nothing to the new table); applying
// 014 twice changes no row and adds exactly 014's triggers; afterwards the
// workspace commands work on the running run.
func TestWorkspaceRecordOldDatabaseUpgrade(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pre-014.db")
	db := admissionDB(t, path, false)
	for _, file := range migrationFiles(t) {
		if filepath.Base(file) >= "014" {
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
	running, x, claim := f.startedImplementer(t, "old-running", "")
	stoppedLater, y := f.spendRun(t, "old-stopped-later", "")
	terminal, _, _ := f.startedImplementer(t, "old-terminal", "")
	terminal.stop(t, RunStopRequest{Event: "fail", Code: "internal_error", Message: "x"})

	tables := []string{"implementation_runs", "implementation_run_control", "implementation_transitions", "implementation_evidence",
		"implementation_evidence_items", "implementation_binding_items", "implementation_tasks", "implementation_attempts",
		"implementation_invocations", "implementation_allowance_uses", "implementation_spend", "implementation_claims",
		"implementation_effects", "implementation_events"}
	before := map[string][]string{}
	snapshot := func() {
		for _, table := range tables {
			before[table] = tableRows(t, db, table)
		}
	}
	requireRows := func(when string) {
		t.Helper()
		for _, table := range tables {
			if after := tableRows(t, db, table); !reflect.DeepEqual(after, before[table]) {
				t.Fatalf("%s changed %s:\nbefore %v\nafter  %v", when, table, before[table], after)
			}
		}
	}
	snapshot()
	workspace, err := f.control.BeginWorkspace(admissionContext(t), stoppedLater.id, y.ID, nil, workspaceInput)
	if workspace != nil || err == nil || !strings.Contains(err.Error(), "implementation_workspaces") || errors.Is(err, ErrWorkspaceConflict) {
		t.Fatalf("begin workspace before 014: %+v, %v", workspace, err)
	}
	requireRows("a workspace refused before 014")
	stoppedLater.stop(t, RunStopRequest{Event: "fail", Code: "internal_error", Message: "x"})
	snapshot()

	pre := triggerNames(t, db)
	var schema []string
	for i := range 2 {
		if err := RunMigrations(admissionContext(t), db, "../../migrations"); err != nil {
			t.Fatal(err)
		}
		requireRows("migration 014")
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
	want := append(append([]string{}, workspaceTriggers...), traceSummaryTriggers...)
	sort.Strings(want)
	if !reflect.DeepEqual(added, want) {
		t.Fatalf("triggers added by migrations 014 and 015:\n got %v\nwant %v", added, want)
	}

	running.beginWorkspace(t, x.ID, nil, workspaceInput)
	running.markReady(t, x.ID)
	running.report(t, x.ID, candidateX)
	running.endClaim(t, claim.Fence(), true)
	running.recordImport(t, x.ID, candidateX)
	running.recordRemoval(t, x.ID)
	mustStart(t, f.control, queued, 1)
	if stored := readStoredControl(t, db, terminal.id); stored.State != "failed" {
		t.Fatalf("terminal run after the upgrade: %+v", stored)
	}
	var count int
	if err := db.QueryRow(`SELECT count(*) FROM implementation_workspaces`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("workspace rows after the upgrade: %d %v", count, err)
	}
}
