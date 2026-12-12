package repository

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"granja/internal/implementation"
)

// Workspace records (TASK-008 proposal §7, §8, §9; slice 008d). Expected values
// are written by hand: workspace_ref is "ws/v1/<run_id>/<attempt_id>", the
// prepared time is the fixture clock in UTC (claimTime), later times are set on
// the clock by each test, and prerequisites are JSON in plan order.
const (
	workspaceInput   = "d4e5f60718293a4b5c6d7e8f9012345678a1b2c3"
	workspaceOther   = "e5f60718293a4b5c6d7e8f9012345678a1b2c3d4"
	workspaceReadyAt = "2026-11-07T07:04:00Z"
	workspaceLaterAt = "2026-11-07T07:20:00Z"
)

// workspacePlan has two independent producers and a consumer whose depends_on
// lists them against plan order, so plan order is observable.
const workspacePlan = `{"units":[
 {"id":"W1","title":"First producer","scope_ids":["S1"],"depends_on":[],"acceptance_ids":["AC1"],"check_ids":["C1"],"likely_files":[]},
 {"id":"W2","title":"Second producer","scope_ids":["S2"],"depends_on":[],"acceptance_ids":[],"check_ids":["C2"],"likely_files":[]},
 {"id":"W3","title":"Consumer","scope_ids":["S1"],"depends_on":["W2","W1"],"acceptance_ids":[],"check_ids":[],"likely_files":[]}],
 "final_acceptance":{"acceptance_ids":["AC1"],"check_ids":["C1","C2"]}}`

// workspacePlanCanonical is workspacePlan in RFC 8785 form, written by hand.
const workspacePlanCanonical = `{"final_acceptance":{"acceptance_ids":["AC1"],"check_ids":["C1","C2"]},"units":[` +
	`{"acceptance_ids":["AC1"],"check_ids":["C1"],"depends_on":[],"id":"W1","likely_files":[],"scope_ids":["S1"],"title":"First producer"},` +
	`{"acceptance_ids":[],"check_ids":["C2"],"depends_on":[],"id":"W2","likely_files":[],"scope_ids":["S2"],"title":"Second producer"},` +
	`{"acceptance_ids":[],"check_ids":[],"depends_on":["W2","W1"],"id":"W3","likely_files":[],"scope_ids":["S1"],"title":"Consumer"}]}`

// workspaceRow is a workspace read with plain SQL.
type workspaceRow struct {
	RunID, AttemptID, TaskID, Ref, State string
	Prerequisites, InputCommit           string
	CandidateCommit, ImportedAt          sql.NullString
	PreparedVersion                      int64
	PreparedAt                           string
	RemovedAt                            sql.NullString
}

func readWorkspaceRows(t *testing.T, db *sql.DB, runID string) []workspaceRow {
	t.Helper()
	rows, err := db.QueryContext(admissionContext(t), `SELECT run_id, attempt_id, task_id, workspace_ref, state, prerequisites,
		input_commit, candidate_commit, imported_at, prepared_version, prepared_at, removed_at
		FROM implementation_workspaces WHERE run_id = ? ORDER BY rowid`, runID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []workspaceRow
	for rows.Next() {
		var w workspaceRow
		if err := rows.Scan(&w.RunID, &w.AttemptID, &w.TaskID, &w.Ref, &w.State, &w.Prerequisites, &w.InputCommit,
			&w.CandidateCommit, &w.ImportedAt, &w.PreparedVersion, &w.PreparedAt, &w.RemovedAt); err != nil {
			t.Fatal(err)
		}
		out = append(out, w)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func readWorkspaceRow(t *testing.T, db *sql.DB, runID, attemptID string) workspaceRow {
	t.Helper()
	for _, row := range readWorkspaceRows(t, db, runID) {
		if row.AttemptID == attemptID {
			return row
		}
	}
	t.Fatalf("no workspace row for attempt %s", attemptID)
	return workspaceRow{}
}

// preparingRow is the row BeginWorkspace records, written by hand.
func (r *taskRun) preparingRow(attemptID, taskID, prerequisites, input string, version int64) workspaceRow {
	return workspaceRow{RunID: r.id, AttemptID: attemptID, TaskID: taskID, Ref: "ws/v1/" + r.id + "/" + attemptID,
		State: "preparing", Prerequisites: prerequisites, InputCommit: input, PreparedVersion: version, PreparedAt: claimTime}
}

// workspaceSnapshot is everything a workspace command must leave as it was apart
// from its own row: the run (control row, transitions, tasks, attempts) and its
// claims and effects. A workspace command never bumps the version (D8).
type workspaceSnapshot struct {
	Dispatch   dispatchSnapshot
	Workspaces []workspaceRow
}

func snapshotWorkspaces(t *testing.T, db *sql.DB, runID string) workspaceSnapshot {
	t.Helper()
	return workspaceSnapshot{snapshotDispatch(t, db, runID), readWorkspaceRows(t, db, runID)}
}

// workspaceCommand runs a workspace command that must succeed: the run, its
// claims and effects are unchanged, Load returns the same snapshot, and the
// returned record equals the Workspace read.
func (r *taskRun) workspaceCommand(t *testing.T, what string, command func(ctx context.Context) (*Workspace, error)) *Workspace {
	t.Helper()
	before := snapshotDispatch(t, r.f.db, r.id)
	loaded := mustLoadControl(t, r.repo, r.id)
	workspace, err := command(admissionContext(t))
	if err != nil || workspace == nil {
		t.Fatalf("%s: present=%v error=%v", what, workspace != nil, err)
	}
	requireDispatchUnchanged(t, r.f.db, r.id, before)
	if after := mustLoadControl(t, r.repo, r.id); !reflect.DeepEqual(after, loaded) {
		t.Fatalf("%s changed the run snapshot:\nbefore %+v\nafter  %+v", what, loaded, after)
	}
	read, err := r.repo.Workspace(admissionContext(t), r.id, workspace.AttemptID)
	if err != nil || !reflect.DeepEqual(read, workspace) {
		t.Fatalf("%s returned %+v; Workspace reads %+v (%v)", what, workspace, read, err)
	}
	return workspace
}

func (r *taskRun) beginWorkspace(t *testing.T, attemptID string, prerequisites []WorkspacePrerequisite, input string) *Workspace {
	t.Helper()
	return r.workspaceCommand(t, "begin workspace "+attemptID, func(ctx context.Context) (*Workspace, error) {
		return r.repo.BeginWorkspace(ctx, r.id, attemptID, prerequisites, input)
	})
}

func (r *taskRun) markReady(t *testing.T, attemptID string) *Workspace {
	t.Helper()
	return r.workspaceCommand(t, "mark ready "+attemptID, func(ctx context.Context) (*Workspace, error) {
		return r.repo.MarkWorkspaceReady(ctx, r.id, attemptID)
	})
}

func (r *taskRun) recordImport(t *testing.T, attemptID, candidate string) *Workspace {
	t.Helper()
	return r.workspaceCommand(t, "import "+attemptID, func(ctx context.Context) (*Workspace, error) {
		return r.repo.RecordWorkspaceImport(ctx, r.id, attemptID, candidate)
	})
}

func (r *taskRun) recordRemoval(t *testing.T, attemptID string) *Workspace {
	t.Helper()
	return r.workspaceCommand(t, "remove "+attemptID, func(ctx context.Context) (*Workspace, error) {
		return r.repo.RecordWorkspaceRemoval(ctx, r.id, attemptID)
	})
}

// requireWorkspaceRefused requires err to match want (errors.Is) and the run, its
// dispatch rows and its workspaces to be unchanged.
func (r *taskRun) requireWorkspaceRefused(t *testing.T, before workspaceSnapshot, workspace *Workspace, err error, want error) {
	t.Helper()
	if workspace != nil || !errors.Is(err, want) {
		t.Fatalf("want %v and no record; got %+v, %v", want, workspace, err)
	}
	if after := snapshotWorkspaces(t, r.f.db, r.id); !reflect.DeepEqual(after, before) {
		t.Fatalf("refused workspace command changed stored state:\nbefore %+v\nafter  %+v", before, after)
	}
}

// readyWorkspace is an implementing run (taskPlan) whose task U1 has begun, with
// attempt X's implementer invocation begun and its workspace recorded ready.
func (f *runControlFixture) readyWorkspace(t *testing.T, key string) (*taskRun, *RunAttempt) {
	t.Helper()
	run, x := f.spendRun(t, key, "")
	run.beginWorkspace(t, x.ID, nil, workspaceInput)
	run.markReady(t, x.ID)
	return run, x
}

// workspacePlanRun brings a supplied-plan run (workspacePlan) to running/implementing.
func (f *runControlFixture) workspacePlanRun(t *testing.T, key string) *taskRun {
	t.Helper()
	run := f.planningRun(t, key, taskRequest(workspacePlan, ""))
	spec := run.record(t, specificationEvidence())
	plan := run.record(t, planEvidence(`{}`, digestOf(workspacePlanCanonical)))
	run.acceptPlanning(t, spec.ID, plan.ID)
	return run
}

// forceAttempt inserts an active implementer attempt by direct SQL (a labelled
// fixture: C4 refuses it while a prerequisite is not done).
func (r *taskRun) forceAttempt(t *testing.T, taskID, role string) string {
	t.Helper()
	id := uuid.NewString()
	execFixture(t, r.f.db, `INSERT INTO implementation_attempts (id, run_id, task_id, role, ordinal, state, started_version)
		VALUES (?, ?, ?, ?, 1, 'active', ?)`, id, r.id, taskID, role, r.version)
	return id
}

// BeginWorkspace records the intent once: a preparing row with the derived
// reference, the prerequisites and the normalized input commit, the run's
// current version and the server clock; no version, transition or snapshot
// change. The same values again return the stored record; other values are a
// conflict and change nothing.
func TestWorkspaceRecordBegin(t *testing.T) {
	f := newBudgetFixture(t)
	run, x := f.spendRun(t, "begin", "")
	got := run.beginWorkspace(t, x.ID, nil, strings.ToUpper(workspaceInput))
	want := &Workspace{RunID: run.id, AttemptID: x.ID, TaskID: "U1", Ref: "ws/v1/" + run.id + "/" + x.ID,
		State: WorkspaceStatePreparing, Prerequisites: []WorkspacePrerequisite{}, InputCommit: workspaceInput,
		PreparedVersion: run.version, PreparedAt: mustParseTime(t, claimTime)}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("begin workspace:\n got %+v\nwant %+v", got, want)
	}
	wantRows := []workspaceRow{run.preparingRow(x.ID, "U1", "[]", workspaceInput, run.version)}
	if rows := readWorkspaceRows(t, f.db, run.id); !reflect.DeepEqual(rows, wantRows) {
		t.Fatalf("workspace rows:\n got %+v\nwant %+v", rows, wantRows)
	}

	f.now = mustParseTime(t, workspaceReadyAt)
	for _, input := range []string{workspaceInput, strings.ToUpper(workspaceInput)} {
		if again := run.beginWorkspace(t, x.ID, []WorkspacePrerequisite{}, input); !reflect.DeepEqual(again, want) {
			t.Fatalf("repeated begin:\n got %+v\nwant %+v", again, want)
		}
	}
	before := snapshotWorkspaces(t, f.db, run.id)
	conflict, err := run.repo.BeginWorkspace(admissionContext(t), run.id, x.ID, nil, workspaceOther)
	run.requireWorkspaceRefused(t, before, conflict, err, ErrWorkspaceConflict)

	ready := run.markReady(t, x.ID)
	if again := run.beginWorkspace(t, x.ID, nil, workspaceInput); !reflect.DeepEqual(again, ready) || again.State != WorkspaceStateReady {
		t.Fatalf("begin after ready:\n got %+v\nwant %+v", again, ready)
	}

	for _, attemptID := range []string{uuid.NewString(), "not-a-uuid"} {
		if missing, err := run.repo.Workspace(admissionContext(t), run.id, attemptID); missing != nil || !errors.Is(err, ErrWorkspaceNotFound) {
			t.Fatalf("workspace of %s: %+v, %v", attemptID, missing, err)
		}
	}
}

// BeginWorkspace's guards: the inputs, then (in its transaction) the run running
// in implementing, the attempt being this run's active implementer attempt.
// Each refusal writes nothing.
func TestWorkspaceRecordBeginGuards(t *testing.T) {
	f := newBudgetFixture(t)
	run, x := f.spendRun(t, "guards", "")
	other, y := f.spendRun(t, "guards-other", "")
	planning := f.planningRun(t, "guards-planning", taskRequest(taskPlan, ""))
	failed, failedAttempt := f.spendRun(t, "guards-failed", "")
	failed.fail(t, failedAttempt.ID, AttemptCauseTimeout)
	reported, reportedAttempt := f.spendRun(t, "guards-reported", "")
	reported.report(t, reportedAttempt.ID, candidateX)
	stopped, stoppedAttempt := f.spendRun(t, "guards-stopped", "")
	stopped.stop(t, RunStopRequest{Event: "block", Code: "base_moved", Message: "moved"})
	forced := run.forceAttempt(t, "U3", "tester")

	cases := []struct {
		name          string
		run           *taskRun
		attemptID     string
		prerequisites []WorkspacePrerequisite
		input         string
		want          error
	}{
		{"input commit not an object ID", run, x.ID, nil, "abc", ErrInvalidWorkspace},
		{"empty input commit", run, x.ID, nil, "", ErrInvalidWorkspace},
		{"prerequisite head not an object ID", run, x.ID, []WorkspacePrerequisite{{TaskID: "U3", AttemptID: y.ID, Head: "HEAD"}}, workspaceInput, ErrInvalidWorkspace},
		{"prerequisite without a task", run, x.ID, []WorkspacePrerequisite{{AttemptID: y.ID, Head: candidateX}}, workspaceInput, ErrInvalidWorkspace},
		{"attempt ID not a UUID", run, "../x", nil, workspaceInput, ErrInvalidWorkspace},
		{"attempt ID in upper case", run, strings.ToUpper(x.ID), nil, workspaceInput, ErrInvalidWorkspace},
		{"unknown attempt", run, uuid.NewString(), nil, workspaceInput, ErrAttemptNotFound},
		{"attempt of another run", run, y.ID, nil, workspaceInput, ErrAttemptNotFound},
		{"not an implementer attempt (direct-SQL fixture)", run, forced, nil, workspaceInput, ErrAttemptRole},
		{"failed attempt", failed, failedAttempt.ID, nil, workspaceInput, ErrAttemptNotActive},
		{"reported attempt", reported, reportedAttempt.ID, nil, workspaceInput, ErrAttemptNotActive},
		{"run in planning", planning, uuid.NewString(), nil, workspaceInput, ErrWorkspaceRunNotImplementing},
		{"stopped run", stopped, stoppedAttempt.ID, nil, workspaceInput, ErrWorkspaceRunNotImplementing},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			before := snapshotWorkspaces(t, f.db, c.run.id)
			workspace, err := c.run.repo.BeginWorkspace(admissionContext(t), c.run.id, c.attemptID, c.prerequisites, c.input)
			c.run.requireWorkspaceRefused(t, before, workspace, err, c.want)
			if rows := readWorkspaceRows(t, f.db, c.run.id); len(rows) != 0 {
				t.Fatalf("refused begin left rows: %+v", rows)
			}
		})
	}
	t.Run("run ID not a UUID", func(t *testing.T) {
		if workspace, err := run.repo.BeginWorkspace(admissionContext(t), "run/1", x.ID, nil, workspaceInput); workspace != nil || !errors.Is(err, ErrInvalidWorkspace) {
			t.Fatalf("got %+v, %v", workspace, err)
		}
	})
	t.Run("unknown run", func(t *testing.T) {
		if workspace, err := run.repo.BeginWorkspace(admissionContext(t), uuid.NewString(), x.ID, nil, workspaceInput); workspace != nil || !errors.Is(err, ErrRunNotFound) {
			t.Fatalf("got %+v, %v", workspace, err)
		}
	})
	if rows := readWorkspaceRows(t, f.db, other.id); len(rows) != 0 {
		t.Fatalf("other run has workspace rows: %+v", rows)
	}
}

// Prerequisite order, database half (brief Test — prerequisite order): a
// consumer's workspace is refused until every direct dependency is done with an
// accepted attempt, even for an attempt row forced past C4 by direct SQL, and the
// caller's heads must be exactly the dependencies' accepted heads, in plan order.
func TestWorkspaceRecordPrerequisiteOrder(t *testing.T) {
	f := newBudgetFixture(t)
	head := func(task, attempt, commit string) WorkspacePrerequisite {
		return WorkspacePrerequisite{TaskID: task, AttemptID: attempt, Head: commit}
	}

	t.Run("consumer_before_producer_done", func(t *testing.T) {
		run := f.workspacePlanRun(t, "consumer-early")
		w1 := run.begin(t, "W1")
		if _, _, err := run.repo.BeginTask(admissionContext(t), run.id, run.version, "W3"); !errors.Is(err, ErrTaskDependencyNotDone) {
			t.Fatalf("C4 for the consumer: %v", err)
		}
		consumer := run.forceAttempt(t, "W3", implementerRole)
		for _, prerequisites := range [][]WorkspacePrerequisite{
			{head("W1", w1.ID, candidateX), head("W2", uuid.NewString(), candidateY)},
			nil,
		} {
			before := snapshotWorkspaces(t, f.db, run.id)
			workspace, err := run.repo.BeginWorkspace(admissionContext(t), run.id, consumer, prerequisites, workspaceInput)
			run.requireWorkspaceRefused(t, before, workspace, err, ErrTaskDependencyNotDone)
		}
		if rows := readWorkspaceRows(t, f.db, run.id); len(rows) != 0 {
			t.Fatalf("refused consumer left rows: %+v", rows)
		}
	})

	t.Run("producer_done_without_an_accepted_attempt", func(t *testing.T) {
		run := f.workspacePlanRun(t, "consumer-forced-done")
		w1 := run.begin(t, "W1")
		execFixture(t, f.db, `UPDATE implementation_tasks SET state = 'done' WHERE run_id = ? AND task_id IN ('W1', 'W2')`, run.id)
		consumer := run.forceAttempt(t, "W3", implementerRole)
		before := snapshotWorkspaces(t, f.db, run.id)
		workspace, err := run.repo.BeginWorkspace(admissionContext(t), run.id, consumer,
			[]WorkspacePrerequisite{head("W1", w1.ID, candidateX), head("W2", uuid.NewString(), candidateY)}, workspaceInput)
		run.requireWorkspaceRefused(t, before, workspace, err, ErrTaskDependencyNotDone)
	})

	run := f.workspacePlanRun(t, "consumer-after")
	w1 := run.begin(t, "W1")
	run.finish(t, "W1", w1, candidateX, "C1")
	w2 := run.begin(t, "W2")
	run.finish(t, "W2", w2, candidateY, "C2")
	w3 := run.begin(t, "W3")
	inPlanOrder := []WorkspacePrerequisite{head("W1", w1.ID, candidateX), head("W2", w2.ID, candidateY)}
	refused := map[string][]WorkspacePrerequisite{
		"depends_on_order":   {head("W2", w2.ID, candidateY), head("W1", w1.ID, candidateX)},
		"head_differs":       {head("W1", w1.ID, candidateZ), head("W2", w2.ID, candidateY)},
		"attempt_differs":    {head("W1", w3.ID, candidateX), head("W2", w2.ID, candidateY)},
		"missing_dependency": {head("W1", w1.ID, candidateX)},
		"no_prerequisites":   nil,
		"extra_task":         {head("W1", w1.ID, candidateX), head("W2", w2.ID, candidateY), head("W3", w3.ID, candidateZ)},
		"repeated_task":      {head("W1", w1.ID, candidateX), head("W1", w1.ID, candidateX), head("W2", w2.ID, candidateY)},
	}
	for name, prerequisites := range refused {
		t.Run(name, func(t *testing.T) {
			before := snapshotWorkspaces(t, f.db, run.id)
			workspace, err := run.repo.BeginWorkspace(admissionContext(t), run.id, w3.ID, prerequisites, workspaceInput)
			run.requireWorkspaceRefused(t, before, workspace, err, ErrWorkspacePrerequisites)
		})
	}
	t.Run("accepted_heads_in_plan_order", func(t *testing.T) {
		upper := []WorkspacePrerequisite{head("W1", w1.ID, strings.ToUpper(candidateX)), head("W2", w2.ID, candidateY)}
		workspace := run.beginWorkspace(t, w3.ID, upper, workspaceInput)
		if !reflect.DeepEqual(workspace.Prerequisites, inPlanOrder) {
			t.Fatalf("prerequisites:\n got %+v\nwant %+v", workspace.Prerequisites, inPlanOrder)
		}
		want := run.preparingRow(w3.ID, "W3", `[{"task_id":"W1","attempt_id":"`+w1.ID+`","head":"`+candidateX+`"},`+
			`{"task_id":"W2","attempt_id":"`+w2.ID+`","head":"`+candidateY+`"}]`, workspaceInput, run.version)
		if row := readWorkspaceRow(t, f.db, run.id, w3.ID); row != want {
			t.Fatalf("consumer row:\n got %+v\nwant %+v", row, want)
		}
	})
}

// The lifecycle of an attempt that ran (proposal §7, §8 case 2): preparing, ready,
// the agent started, reported and confirmed ended (a drained relay), the import of
// the reported candidate, then removal. Each step writes only its own columns,
// at the server clock, and is idempotent; nothing bumps the version.
func TestWorkspaceRecordLifecycle(t *testing.T) {
	f := newBudgetFixture(t)
	run, x := f.spendRun(t, "lifecycle", "")
	run.beginWorkspace(t, x.ID, nil, workspaceInput)
	want := run.preparingRow(x.ID, "U1", "[]", workspaceInput, run.version)

	f.now = mustParseTime(t, workspaceReadyAt)
	ready := run.markReady(t, x.ID)
	want.State = "ready"
	if row := readWorkspaceRow(t, f.db, run.id, x.ID); row != want || ready.State != WorkspaceStateReady {
		t.Fatalf("ready row:\n got %+v\nwant %+v", row, want)
	}
	if again := run.markReady(t, x.ID); !reflect.DeepEqual(again, ready) {
		t.Fatalf("repeated ready: %+v", again)
	}

	claim := run.started(t, claimRequest(x.ID, "owner-1"))
	run.report(t, x.ID, candidateX)
	before := snapshotWorkspaces(t, f.db, run.id)
	removal, err := run.repo.RecordWorkspaceRemoval(admissionContext(t), run.id, x.ID)
	run.requireWorkspaceRefused(t, before, removal, err, ErrWorkspaceNotRemovable)
	imported, err := run.repo.RecordWorkspaceImport(admissionContext(t), run.id, x.ID, candidateX)
	run.requireWorkspaceRefused(t, before, imported, err, ErrWorkspaceAgentNotEnded)

	run.endClaim(t, claim.Fence(), true)
	before = snapshotWorkspaces(t, f.db, run.id)
	removal, err = run.repo.RecordWorkspaceRemoval(admissionContext(t), run.id, x.ID)
	run.requireWorkspaceRefused(t, before, removal, err, ErrWorkspaceNotRemovable)

	f.now = mustParseTime(t, workspaceLaterAt)
	got := run.recordImport(t, x.ID, strings.ToUpper(candidateX))
	want.CandidateCommit, want.ImportedAt = nullText(candidateX), nullText(workspaceLaterAt)
	if row := readWorkspaceRow(t, f.db, run.id, x.ID); row != want || got.CandidateCommit != candidateX ||
		!got.ImportedAt.Equal(mustParseTime(t, workspaceLaterAt)) {
		t.Fatalf("imported row:\n got %+v\nwant %+v (record %+v)", row, want, got)
	}
	f.now = f.now.Add(time.Minute)
	if again := run.recordImport(t, x.ID, candidateX); !reflect.DeepEqual(again, got) {
		t.Fatalf("repeated import: %+v", again)
	}

	removed := run.recordRemoval(t, x.ID)
	want.State, want.RemovedAt = "removed", nullText("2026-11-07T07:21:00Z")
	if row := readWorkspaceRow(t, f.db, run.id, x.ID); row != want || removed.State != WorkspaceStateRemoved {
		t.Fatalf("removed row:\n got %+v\nwant %+v", row, want)
	}
	f.now = f.now.Add(time.Minute)
	if again := run.recordRemoval(t, x.ID); !reflect.DeepEqual(again, removed) {
		t.Fatalf("repeated removal: %+v", again)
	}
	before = snapshotWorkspaces(t, f.db, run.id)
	readyAgain, err := run.repo.MarkWorkspaceReady(admissionContext(t), run.id, x.ID)
	run.requireWorkspaceRefused(t, before, readyAgain, err, ErrWorkspaceRemoved)
}

// MarkWorkspaceReady: only a preparing row of an active attempt of a running,
// implementing run becomes ready.
func TestWorkspaceRecordMarkReadyGuards(t *testing.T) {
	f := newBudgetFixture(t)
	run, x := f.spendRun(t, "ready-guards", "")
	before := snapshotWorkspaces(t, f.db, run.id)
	workspace, err := run.repo.MarkWorkspaceReady(admissionContext(t), run.id, x.ID)
	run.requireWorkspaceRefused(t, before, workspace, err, ErrWorkspaceNotFound)

	run.beginWorkspace(t, x.ID, nil, workspaceInput)
	run.fail(t, x.ID, AttemptCauseTimeout)
	before = snapshotWorkspaces(t, f.db, run.id)
	workspace, err = run.repo.MarkWorkspaceReady(admissionContext(t), run.id, x.ID)
	run.requireWorkspaceRefused(t, before, workspace, err, ErrAttemptNotActive)

	stopped, y := f.spendRun(t, "ready-stopped", "")
	stopped.beginWorkspace(t, y.ID, nil, workspaceInput)
	stopped.stop(t, RunStopRequest{Event: "block", Code: "integration_conflict", Message: "U1 and U3 conflict"})
	before = snapshotWorkspaces(t, f.db, stopped.id)
	workspace, err = stopped.repo.MarkWorkspaceReady(admissionContext(t), stopped.id, y.ID)
	stopped.requireWorkspaceRefused(t, before, workspace, err, ErrWorkspaceRunNotImplementing)
}

// RecordWorkspaceImport records the attempt's own reported candidate, once, after
// its agent is confirmed ended, on a ready row only.
func TestWorkspaceRecordImport(t *testing.T) {
	f := newBudgetFixture(t)
	refused := func(t *testing.T, run *taskRun, attemptID, candidate string, want error) {
		t.Helper()
		before := snapshotWorkspaces(t, f.db, run.id)
		workspace, err := run.repo.RecordWorkspaceImport(admissionContext(t), run.id, attemptID, candidate)
		run.requireWorkspaceRefused(t, before, workspace, err, want)
	}
	// ended is a ready workspace whose agent reported candidateX and is confirmed
	// ended by a drained relay.
	ended := func(t *testing.T, key string) (*taskRun, *RunAttempt) {
		run, x := f.readyWorkspace(t, key)
		claim := run.started(t, claimRequest(x.ID, "owner-1"))
		run.report(t, x.ID, candidateX)
		run.endClaim(t, claim.Fence(), true)
		return run, x
	}

	t.Run("no record", func(t *testing.T) {
		run, x := f.spendRun(t, "import-none", "")
		refused(t, run, x.ID, candidateX, ErrWorkspaceNotFound)
	})
	t.Run("preparing", func(t *testing.T) {
		run, x := f.spendRun(t, "import-preparing", "")
		run.beginWorkspace(t, x.ID, nil, workspaceInput)
		run.report(t, x.ID, candidateX)
		refused(t, run, x.ID, candidateX, ErrWorkspaceNotReady)
	})
	t.Run("agent running", func(t *testing.T) {
		run, x := f.readyWorkspace(t, "import-running")
		run.started(t, claimRequest(x.ID, "owner-1"))
		run.report(t, x.ID, candidateX)
		refused(t, run, x.ID, candidateX, ErrWorkspaceAgentNotEnded)
	})
	t.Run("never started", func(t *testing.T) {
		run, x := f.readyWorkspace(t, "import-never")
		run.report(t, x.ID, candidateX)
		refused(t, run, x.ID, candidateX, ErrWorkspaceAgentNotEnded)
	})
	t.Run("not a full object ID", func(t *testing.T) {
		run, x := ended(t, "import-invalid")
		refused(t, run, x.ID, "HEAD", ErrInvalidCandidateCommit)
	})
	t.Run("not the reported candidate", func(t *testing.T) {
		run, x := ended(t, "import-other")
		refused(t, run, x.ID, candidateY, ErrWorkspaceCandidate)
	})
	t.Run("no reported candidate", func(t *testing.T) {
		run, x := f.readyWorkspace(t, "import-unreported")
		claim := run.claim(t, claimRequest(x.ID, "owner-1"))
		run.dispatch(t, claim.Fence(), claim.StartOperationID)
		run.observe(t, claim.Fence(), claim.StartOperationID, implementation.EffectObservationRefused, "")
		refused(t, run, x.ID, candidateX, ErrWorkspaceCandidate)
	})
	t.Run("once", func(t *testing.T) {
		run, x := ended(t, "import-once")
		run.recordImport(t, x.ID, candidateX)
		refused(t, run, x.ID, candidateY, ErrWorkspaceConflict)
	})
	t.Run("removed", func(t *testing.T) {
		run, x := f.readyWorkspace(t, "import-removed")
		claim := run.claim(t, claimRequest(x.ID, "owner-1"))
		run.abortInvocation(t, claim.Fence())
		run.recordRemoval(t, x.ID)
		refused(t, run, x.ID, candidateX, ErrWorkspaceRemoved)
	})
}

// Removal (proposal §8): allowed exactly when no agent ever ran — no start and
// none can come, a cancelled start, or a refused start with no abort or a
// succeeded one — or the agent is confirmed ended and its result imported. Every
// state below is built by commands; a refusal changes nothing.
func TestWorkspaceRecordRemoval(t *testing.T) {
	f := newBudgetFixture(t)
	refused := func(t *testing.T, run *taskRun, attemptID string) {
		t.Helper()
		before := snapshotWorkspaces(t, f.db, run.id)
		workspace, err := run.repo.RecordWorkspaceRemoval(admissionContext(t), run.id, attemptID)
		run.requireWorkspaceRefused(t, before, workspace, err, ErrWorkspaceNotRemovable)
	}
	removed := func(t *testing.T, run *taskRun, attemptID string) {
		t.Helper()
		f.now = mustParseTime(t, workspaceLaterAt)
		before := readWorkspaceRow(t, f.db, run.id, attemptID)
		workspace := run.recordRemoval(t, attemptID)
		want := before
		want.State, want.RemovedAt = "removed", nullText(workspaceLaterAt)
		if row := readWorkspaceRow(t, f.db, run.id, attemptID); row != want || workspace.State != WorkspaceStateRemoved ||
			!workspace.RemovedAt.Equal(mustParseTime(t, workspaceLaterAt)) {
			t.Fatalf("removed row:\n got %+v\nwant %+v", row, want)
		}
		f.now = admissionTime()
	}
	// refusedStart claims X, dispatches its start, requests an abort while the
	// start is dispatched, and records the start refused: a failed start with an
	// intended abort.
	refusedStart := func(t *testing.T, key string) (*taskRun, *RunAttempt, *DispatchClaim, string) {
		run, x := f.readyWorkspace(t, key)
		claim := run.claim(t, claimRequest(x.ID, "owner-1"))
		run.dispatch(t, claim.Fence(), claim.StartOperationID)
		run.abortInvocation(t, claim.Fence())
		run.observe(t, claim.Fence(), claim.StartOperationID, implementation.EffectObservationRefused, "")
		abort, ok := abortOf(t, f.db, run.id, x.ID)
		if !ok || abort.State != "intended" || effectByOperation(t, f.db, claim.StartOperationID).State != "failed" {
			t.Fatalf("fixture: start %+v abort %+v", effectByOperation(t, f.db, claim.StartOperationID), abort)
		}
		return run, x, claim, abort.OperationID
	}

	t.Run("no_start_attempt_active", func(t *testing.T) {
		run, x := f.readyWorkspace(t, "remove-active")
		refused(t, run, x.ID)
	})
	t.Run("no_start_attempt_failed", func(t *testing.T) {
		run, x := f.readyWorkspace(t, "remove-failed")
		run.fail(t, x.ID, AttemptCauseTimeout)
		removed(t, run, x.ID)
	})
	t.Run("no_start_preparing_attempt_failed", func(t *testing.T) {
		run, x := f.spendRun(t, "remove-preparing", "")
		run.beginWorkspace(t, x.ID, nil, workspaceInput)
		run.fail(t, x.ID, AttemptCauseTimeout)
		removed(t, run, x.ID)
	})
	t.Run("no_start_run_stopped", func(t *testing.T) {
		run, x := f.readyWorkspace(t, "remove-stopped")
		run.stop(t, RunStopRequest{Event: "block", Code: "base_moved", Message: "moved"})
		removed(t, run, x.ID)
	})
	t.Run("start_intended", func(t *testing.T) {
		run, x := f.readyWorkspace(t, "remove-intended")
		run.claim(t, claimRequest(x.ID, "owner-1"))
		refused(t, run, x.ID)
	})
	t.Run("start_cancelled", func(t *testing.T) {
		run, x := f.readyWorkspace(t, "remove-cancelled")
		claim := run.claim(t, claimRequest(x.ID, "owner-1"))
		run.abortInvocation(t, claim.Fence())
		if start := effectByOperation(t, f.db, claim.StartOperationID); start.State != "cancelled" {
			t.Fatalf("fixture: start %+v", start)
		}
		removed(t, run, x.ID)
	})
	t.Run("start_refused_no_abort", func(t *testing.T) {
		run, x := f.readyWorkspace(t, "remove-refused")
		claim := run.claim(t, claimRequest(x.ID, "owner-1"))
		run.dispatch(t, claim.Fence(), claim.StartOperationID)
		run.observe(t, claim.Fence(), claim.StartOperationID, implementation.EffectObservationRefused, "")
		removed(t, run, x.ID)
	})
	t.Run("start_refused_abort_succeeded", func(t *testing.T) {
		run, x, claim, abort := refusedStart(t, "remove-refused-abort-gone")
		refused(t, run, x.ID)
		run.dispatch(t, claim.Fence(), abort)
		refused(t, run, x.ID)
		run.observe(t, claim.Fence(), abort, implementation.EffectObservationGone, "")
		removed(t, run, x.ID)
	})
	t.Run("start_refused_abort_unknown", func(t *testing.T) {
		run, x, claim, abort := refusedStart(t, "remove-refused-abort-unknown")
		run.dispatch(t, claim.Fence(), abort)
		run.observe(t, claim.Fence(), abort, implementation.EffectObservationIndeterminate, "")
		if stored := readStoredControl(t, f.db, run.id); stored.State != "blocked" {
			t.Fatalf("fixture: an unknown abort stops the run: %+v", stored)
		}
		refused(t, run, x.ID)
	})
	t.Run("start_refused_abort_failed", func(t *testing.T) {
		run, x, claim, abort := refusedStart(t, "remove-refused-abort-failed")
		run.dispatch(t, claim.Fence(), abort)
		run.observe(t, claim.Fence(), abort, implementation.EffectObservationRefused, "")
		refused(t, run, x.ID)
	})
	t.Run("agent_running", func(t *testing.T) {
		run, x := f.readyWorkspace(t, "remove-running")
		run.started(t, claimRequest(x.ID, "owner-1"))
		run.report(t, x.ID, candidateX)
		refused(t, run, x.ID)
	})
	t.Run("agent_ended_not_imported", func(t *testing.T) {
		run, x := f.readyWorkspace(t, "remove-unimported")
		claim := run.started(t, claimRequest(x.ID, "owner-1"))
		run.report(t, x.ID, candidateX)
		run.endClaim(t, claim.Fence(), true)
		refused(t, run, x.ID)
	})
	t.Run("agent_ended_and_imported", func(t *testing.T) {
		run, x := f.readyWorkspace(t, "remove-imported")
		claim := run.started(t, claimRequest(x.ID, "owner-1"))
		run.report(t, x.ID, candidateX)
		run.endClaim(t, claim.Fence(), true)
		run.recordImport(t, x.ID, candidateX)
		removed(t, run, x.ID)
	})
	t.Run("no record", func(t *testing.T) {
		run, x := f.spendRun(t, "remove-none", "")
		before := snapshotWorkspaces(t, f.db, run.id)
		workspace, err := run.repo.RecordWorkspaceRemoval(admissionContext(t), run.id, x.ID)
		run.requireWorkspaceRefused(t, before, workspace, err, ErrWorkspaceNotFound)
	})
}

// Terminal-run rules (proposal §9): a stopped run takes no workspace and none of
// its workspaces becomes ready, but the import of a reported candidate and the
// removal still work once its abort confirmed the agent gone (TASK-007 D7). An
// abort that ends failed keeps the workspace forever.
func TestWorkspaceRecordTerminalRun(t *testing.T) {
	f := newBudgetFixture(t)
	// stoppedAfterReport stops a run whose agent reported candidateX while
	// running; the stop records an abort, which RecordShutdown dispatches.
	stoppedAfterReport := func(t *testing.T, key string) (*taskRun, *RunAttempt, string) {
		run, x := f.readyWorkspace(t, key)
		run.started(t, claimRequest(x.ID, "owner-1"))
		run.report(t, x.ID, candidateX)
		run.stop(t, RunStopRequest{Event: "block", Code: "integration_conflict", Message: "U1 and U3 conflict"})
		abort, ok := abortOf(t, f.db, run.id, x.ID)
		if !ok {
			t.Fatal("fixture: the stop recorded no abort")
		}
		if err := run.repo.RecordShutdown(admissionContext(t), abort.OperationID, implementation.EffectEventDispatch); err != nil {
			t.Fatal(err)
		}
		return run, x, abort.OperationID
	}

	t.Run("begin_refused", func(t *testing.T) {
		run, x := f.spendRun(t, "terminal-begin", "")
		run.stop(t, RunStopRequest{Event: "fail", Code: "internal_error", Message: "x"})
		before := snapshotWorkspaces(t, f.db, run.id)
		workspace, err := run.repo.BeginWorkspace(admissionContext(t), run.id, x.ID, nil, workspaceInput)
		run.requireWorkspaceRefused(t, before, workspace, err, ErrWorkspaceRunNotImplementing)
	})
	t.Run("import_and_removal_after_a_confirmed_abort", func(t *testing.T) {
		run, x, abort := stoppedAfterReport(t, "terminal-import")
		before := snapshotWorkspaces(t, f.db, run.id)
		workspace, err := run.repo.RecordWorkspaceImport(admissionContext(t), run.id, x.ID, candidateX)
		run.requireWorkspaceRefused(t, before, workspace, err, ErrWorkspaceAgentNotEnded)
		if err := run.repo.RecordShutdown(admissionContext(t), abort, implementation.Observed(implementation.EffectObservationGone)); err != nil {
			t.Fatal(err)
		}
		imported := run.recordImport(t, x.ID, candidateX)
		if imported.CandidateCommit != candidateX || imported.State != WorkspaceStateReady {
			t.Fatalf("terminal import: %+v", imported)
		}
		if removed := run.recordRemoval(t, x.ID); removed.State != WorkspaceStateRemoved {
			t.Fatalf("terminal removal: %+v", removed)
		}
	})
	t.Run("abort_failed_retained", func(t *testing.T) {
		run, x, abort := stoppedAfterReport(t, "terminal-abort-failed")
		if err := run.repo.RecordShutdown(admissionContext(t), abort, implementation.Observed(implementation.EffectObservationRefused)); err != nil {
			t.Fatal(err)
		}
		before := snapshotWorkspaces(t, f.db, run.id)
		workspace, err := run.repo.RecordWorkspaceImport(admissionContext(t), run.id, x.ID, candidateX)
		run.requireWorkspaceRefused(t, before, workspace, err, ErrWorkspaceAgentNotEnded)
		workspace, err = run.repo.RecordWorkspaceRemoval(admissionContext(t), run.id, x.ID)
		run.requireWorkspaceRefused(t, before, workspace, err, ErrWorkspaceNotRemovable)
	})
	t.Run("preparing_never_ready", func(t *testing.T) {
		run, x := f.spendRun(t, "terminal-preparing", "")
		run.beginWorkspace(t, x.ID, nil, workspaceInput)
		run.stop(t, RunStopRequest{Event: "exhaust_budget", Code: "budget_limit", Message: "x"})
		before := snapshotWorkspaces(t, f.db, run.id)
		workspace, err := run.repo.MarkWorkspaceReady(admissionContext(t), run.id, x.ID)
		run.requireWorkspaceRefused(t, before, workspace, err, ErrWorkspaceRunNotImplementing)
		if removed := run.recordRemoval(t, x.ID); removed.State != WorkspaceStateRemoved {
			t.Fatalf("removal of a stopped run's preparing workspace: %+v", removed)
		}
	})
}

// AcceptedHeads lists the run's done tasks in plan order with their accepted
// attempt's candidate, plan position and dependencies; a done task without
// exactly one accepted attempt is an error, never skipped.
func TestWorkspaceRecordAcceptedHeads(t *testing.T) {
	f := newBudgetFixture(t)
	run := f.workspacePlanRun(t, "heads")
	heads := func() []AcceptedHead {
		t.Helper()
		got, err := run.repo.AcceptedHeads(admissionContext(t), run.id)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	if got := heads(); len(got) != 0 {
		t.Fatalf("heads before any task is done: %+v", got)
	}
	w2 := run.begin(t, "W2")
	run.finish(t, "W2", w2, candidateY, "C2")
	w1 := run.begin(t, "W1")
	if got, want := heads(), []AcceptedHead{{TaskID: "W2", Position: 1, DependsOn: []string{}, AttemptID: w2.ID, Head: candidateY}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("heads with W2 done:\n got %+v\nwant %+v", got, want)
	}
	run.finish(t, "W1", w1, candidateX, "C1")
	w3 := run.begin(t, "W3")
	run.finish(t, "W3", w3, candidateZ)
	want := []AcceptedHead{
		{TaskID: "W1", Position: 0, DependsOn: []string{}, AttemptID: w1.ID, Head: candidateX},
		{TaskID: "W2", Position: 1, DependsOn: []string{}, AttemptID: w2.ID, Head: candidateY},
		{TaskID: "W3", Position: 2, DependsOn: []string{"W2", "W1"}, AttemptID: w3.ID, Head: candidateZ},
	}
	if got := heads(); !reflect.DeepEqual(got, want) {
		t.Fatalf("heads:\n got %+v\nwant %+v", got, want)
	}
	if got, err := run.repo.AcceptedHeads(admissionContext(t), uuid.NewString()); got != nil || !errors.Is(err, ErrRunNotFound) {
		t.Fatalf("unknown run: %+v, %v", got, err)
	}

	forced := f.workspacePlanRun(t, "heads-forced")
	forced.begin(t, "W1")
	execFixture(t, f.db, `UPDATE implementation_tasks SET state = 'done' WHERE run_id = ? AND task_id = 'W1'`, forced.id)
	if got, err := forced.repo.AcceptedHeads(admissionContext(t), forced.id); got != nil || err == nil ||
		!strings.Contains(err.Error(), "W1") {
		t.Fatalf("done task without an accepted attempt (direct-SQL fixture): %+v, %v", got, err)
	}
}

// Concurrent intents on separate handles (proposal §7: intent before effect):
// eight callers with the same values all get the one recorded row; two groups
// with different input commits leave exactly one value, and the other group's
// callers get ErrWorkspaceConflict.
func TestWorkspaceRecordConcurrentBegin(t *testing.T) {
	f := newBudgetFixture(t)
	race := func(t *testing.T, run *taskRun, attemptID string, inputs []string) ([]*Workspace, []error) {
		t.Helper()
		repos := make([]*RunControlRepository, len(inputs))
		for i := range repos {
			repos[i] = f.repo(t, admissionDB(t, f.path, false))
		}
		workspaces, errs := make([]*Workspace, len(inputs)), make([]error, len(inputs))
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := range repos {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				defer cancel()
				<-start
				workspaces[i], errs[i] = repos[i].BeginWorkspace(ctx, run.id, attemptID, nil, inputs[i])
			}(i)
		}
		close(start)
		wg.Wait()
		return workspaces, errs
	}

	t.Run("same values", func(t *testing.T) {
		run, x := f.spendRun(t, "concurrent-same", "")
		before := snapshotDispatch(t, f.db, run.id)
		inputs := make([]string, 8)
		for i := range inputs {
			inputs[i] = workspaceInput
		}
		workspaces, errs := race(t, run, x.ID, inputs)
		for i := range inputs {
			if errs[i] != nil || !reflect.DeepEqual(workspaces[i], workspaces[0]) {
				t.Fatalf("caller %d: %+v, %v (caller 0: %+v)", i, workspaces[i], errs[i], workspaces[0])
			}
		}
		if rows := readWorkspaceRows(t, f.db, run.id); len(rows) != 1 || rows[0] != run.preparingRow(x.ID, "U1", "[]", workspaceInput, run.version) {
			t.Fatalf("rows: %+v", rows)
		}
		requireDispatchUnchanged(t, f.db, run.id, before)
	})
	t.Run("different values", func(t *testing.T) {
		run, x := f.spendRun(t, "concurrent-different", "")
		inputs := []string{workspaceInput, workspaceOther, workspaceInput, workspaceOther, workspaceInput, workspaceOther, workspaceInput, workspaceOther}
		workspaces, errs := race(t, run, x.ID, inputs)
		rows := readWorkspaceRows(t, f.db, run.id)
		if len(rows) != 1 {
			t.Fatalf("rows: %+v", rows)
		}
		for i, input := range inputs {
			switch {
			case input == rows[0].InputCommit:
				if errs[i] != nil || workspaces[i] == nil || workspaces[i].InputCommit != input {
					t.Fatalf("winning caller %d: %+v, %v", i, workspaces[i], errs[i])
				}
			case workspaces[i] != nil || !errors.Is(errs[i], ErrWorkspaceConflict):
				t.Fatalf("losing caller %d: %+v, %v", i, workspaces[i], errs[i])
			}
		}
	})
}
