package repository

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"modernc.org/sqlite"

	"granja/internal/implementation"
)

// WorkspaceFacts (TASK-008 proposal §10 Amendment A1): the four facts an
// implementer attempt's workspace lifecycle reads — its task's dependencies
// whatever the task's state, its plan position, its C5 candidate before any
// import, and its start trace found by run and attempt — in one read
// transaction that writes nothing. Every read below goes through factsProbe,
// which also requires that.

// factsCounts is what one WorkspaceFacts call did on its connections.
type factsCounts struct {
	begins, commits, rollbacks int
	execs                      int
	queries, outsideTx         int
}

// factsProbe is a second handle on a fixture's database whose connections wrap
// real SQLite and count transactions, statements and queries outside a
// transaction. beforeSecondQuery, when set, runs once just before the call's
// second query, so a test can commit a write between two of its reads.
type factsProbe struct {
	f    *runControlFixture
	repo *RunControlRepository

	mu                sync.Mutex
	counts            factsCounts
	beforeSecondQuery func()
}

type factsConnector struct {
	path  string
	probe *factsProbe
}

func (c factsConnector) Driver() driver.Driver { return &sqlite.Driver{} }
func (c factsConnector) Connect(context.Context) (driver.Conn, error) {
	conn, err := c.Driver().Open(c.path)
	if err != nil {
		return nil, err
	}
	return &factsConn{Conn: conn, probe: c.probe}, nil
}

type factsConn struct {
	driver.Conn
	probe *factsProbe
	inTx  bool
}

func (c *factsConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.probe.mu.Lock()
	c.probe.counts.execs++
	c.probe.mu.Unlock()
	return c.Conn.(driver.ExecerContext).ExecContext(ctx, query, args)
}

func (c *factsConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.probe.mu.Lock()
	c.probe.counts.queries++
	if !c.inTx {
		c.probe.counts.outsideTx++
	}
	var hook func()
	if c.probe.counts.queries == 2 {
		hook, c.probe.beforeSecondQuery = c.probe.beforeSecondQuery, nil
	}
	c.probe.mu.Unlock()
	if hook != nil {
		hook()
	}
	return c.Conn.(driver.QueryerContext).QueryContext(ctx, query, args)
}

func (c *factsConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	c.probe.mu.Lock()
	c.probe.counts.begins++
	c.probe.mu.Unlock()
	tx, err := c.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	c.inTx = true
	return &factsTx{Tx: tx, conn: c}, nil
}

func (c *factsConn) ResetSession(ctx context.Context) error {
	return c.Conn.(driver.SessionResetter).ResetSession(ctx)
}
func (c *factsConn) IsValid() bool { return c.Conn.(driver.Validator).IsValid() }

type factsTx struct {
	driver.Tx
	conn *factsConn
}

func (tx *factsTx) Commit() error {
	tx.conn.probe.mu.Lock()
	tx.conn.probe.counts.commits++
	tx.conn.probe.mu.Unlock()
	tx.conn.inTx = false
	return tx.Tx.Commit()
}

func (tx *factsTx) Rollback() error {
	tx.conn.probe.mu.Lock()
	tx.conn.probe.counts.rollbacks++
	tx.conn.probe.mu.Unlock()
	tx.conn.inTx = false
	return tx.Tx.Rollback()
}

func (f *runControlFixture) factsProbe(t *testing.T) *factsProbe {
	t.Helper()
	probe := &factsProbe{f: f}
	db := sql.OpenDB(factsConnector{path: f.path, probe: probe})
	t.Cleanup(func() { _ = db.Close() })
	probe.repo = f.repo(t, db)
	return probe
}

// read calls WorkspaceFacts and requires that the call used exactly one
// transaction, rolled back, with every query inside it, no statement and no
// commit, and that every table of the database is unchanged (apart from what a
// beforeSecondQuery writer committed). These failures do not stop the test, so
// its own assertions on the facts still run.
func (p *factsProbe) read(t *testing.T, runID, attemptID string) (*WorkspaceFacts, error) {
	t.Helper()
	before := dumpDatabase(t, p.f.db)
	p.mu.Lock()
	p.counts = factsCounts{}
	if write := p.beforeSecondQuery; write != nil {
		p.beforeSecondQuery = func() {
			write()
			before = dumpDatabase(t, p.f.db)
		}
	}
	p.mu.Unlock()
	facts, err := p.repo.WorkspaceFacts(admissionContext(t), runID, attemptID)
	p.mu.Lock()
	counts := p.counts
	p.mu.Unlock()
	if counts.begins != 1 || counts.rollbacks != 1 || counts.commits != 0 || counts.execs != 0 || counts.outsideTx != 0 || counts.queries == 0 {
		t.Errorf("WorkspaceFacts(%s, %s) is not one rolled-back read transaction: %+v", runID, attemptID, counts)
	}
	if after := dumpDatabase(t, p.f.db); !reflect.DeepEqual(after, before) {
		t.Errorf("WorkspaceFacts(%s, %s) changed the database:\n%s", runID, attemptID, dumpDifference(before, after))
	}
	if (facts == nil) == (err == nil) {
		t.Fatalf("WorkspaceFacts(%s, %s): facts present=%v, error %v", runID, attemptID, facts != nil, err)
	}
	return facts, err
}

func (p *factsProbe) mustRead(t *testing.T, runID, attemptID string) *WorkspaceFacts {
	t.Helper()
	facts, err := p.read(t, runID, attemptID)
	if err != nil {
		t.Fatalf("WorkspaceFacts(%s, %s): %v", runID, attemptID, err)
	}
	return facts
}

// dumpDatabase is every row of every table, as text, by table: what a read must
// leave as it was.
func dumpDatabase(t *testing.T, db *sql.DB) map[string][]string {
	t.Helper()
	ctx := admissionContext(t)
	names, err := db.QueryContext(ctx, `SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name`)
	if err != nil {
		t.Fatal(err)
	}
	var tables []string
	for names.Next() {
		var name string
		if err := names.Scan(&name); err != nil {
			t.Fatal(err)
		}
		tables = append(tables, name)
	}
	if err := errors.Join(names.Err(), names.Close()); err != nil {
		t.Fatal(err)
	}
	dump := map[string][]string{}
	for _, table := range tables {
		rows, err := db.QueryContext(ctx, `SELECT * FROM "`+table+`"`)
		if err != nil {
			t.Fatal(err)
		}
		columns, err := rows.Columns()
		if err != nil {
			t.Fatal(err)
		}
		dump[table] = []string{}
		for rows.Next() {
			values := make([]any, len(columns))
			pointers := make([]any, len(columns))
			for i := range values {
				pointers[i] = &values[i]
			}
			if err := rows.Scan(pointers...); err != nil {
				t.Fatal(err)
			}
			dump[table] = append(dump[table], fmt.Sprintf("%q", values))
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			t.Fatal(err)
		}
		sort.Strings(dump[table])
	}
	return dump
}

func dumpDifference(before, after map[string][]string) string {
	var out strings.Builder
	for table, rows := range after {
		if !reflect.DeepEqual(rows, before[table]) {
			fmt.Fprintf(&out, "%s:\n before %v\n after  %v\n", table, before[table], rows)
		}
	}
	return out.String()
}

// startTraceOf is TraceStarts' trace for one start operation.
func startTraceOf(t *testing.T, run *taskRun, operationID string) *StartTrace {
	t.Helper()
	traces, err := run.repo.TraceStarts(admissionContext(t), []string{operationID})
	if err != nil {
		t.Fatal(err)
	}
	trace, ok := traces[operationID]
	if !ok {
		t.Fatalf("no start trace for %s", operationID)
	}
	return &trace
}

// requireFacts requires the facts to equal want (reflect.DeepEqual).
func requireFacts(t *testing.T, got, want *WorkspaceFacts) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("WorkspaceFacts:\n got %+v (start %+v)\nwant %+v (start %+v)", got, got.Start, want, want.Start)
	}
}

// Dependencies and plan position, whatever the task's state (Amendment A1 facts
// 1 and 4): depends_on as stored (W3 lists W2 before W1, against plan order) and
// the plan position, for a pending task with a forced attempt, a task being
// implemented, and a done task; and always the attempt's own run's task.
func TestWorkspaceRecordFactsDependenciesAndPosition(t *testing.T) {
	f := newBudgetFixture(t)
	probe := f.factsProbe(t)

	// Plan unit IDs are the client's, so another run can have a task with the
	// same ID at another position with other dependencies. Run A is the first
	// run of its own database, so a read that drops the run filter finds A's row.
	t.Run("same_task_id_in_an_earlier_run", func(t *testing.T) {
		f := newBudgetFixture(t)
		probe := f.factsProbe(t)
		runA := f.workspacePlanRun(t, "facts-earlier-run")
		// Labelled fixture: run A's W3 at another position with other dependencies.
		execFixture(t, f.db, `UPDATE implementation_tasks SET position = 7, depends_on = '["W1"]' WHERE run_id = ? AND task_id = 'W3'`, runA.id)
		runB := f.workspacePlanRun(t, "facts-later-run")
		runB.begin(t, "W1")
		consumer := runB.forceAttempt(t, "W3", implementerRole)
		requireFacts(t, probe.mustRead(t, runB.id, consumer),
			&WorkspaceFacts{RunID: runB.id, AttemptID: consumer, TaskID: "W3", DependsOn: []string{"W2", "W1"}, Position: 2})
	})

	t.Run("consumer_pending_forced_attempt", func(t *testing.T) {
		run := f.workspacePlanRun(t, "facts-pending")
		run.begin(t, "W1")
		consumer := run.forceAttempt(t, "W3", implementerRole)
		if task := storedTaskState(t, f.db, run.id, "W3"); task != "pending" {
			t.Fatalf("fixture: W3 is %s", task)
		}
		requireFacts(t, probe.mustRead(t, run.id, consumer),
			&WorkspaceFacts{RunID: run.id, AttemptID: consumer, TaskID: "W3", DependsOn: []string{"W2", "W1"}, Position: 2})
	})

	run := f.workspacePlanRun(t, "facts-tasks")
	w1 := run.begin(t, "W1")
	run.finish(t, "W1", w1, candidateX, "C1")
	w2 := run.begin(t, "W2")
	t.Run("producer_implementing_not_first", func(t *testing.T) {
		if task := storedTaskState(t, f.db, run.id, "W2"); task != "implementing" {
			t.Fatalf("fixture: W2 is %s", task)
		}
		requireFacts(t, probe.mustRead(t, run.id, w2.ID),
			&WorkspaceFacts{RunID: run.id, AttemptID: w2.ID, TaskID: "W2", DependsOn: []string{}, Position: 1})
	})
	run.finish(t, "W2", w2, candidateY, "C2")
	w3 := run.begin(t, "W3")
	t.Run("consumer_implementing", func(t *testing.T) {
		requireFacts(t, probe.mustRead(t, run.id, w3.ID),
			&WorkspaceFacts{RunID: run.id, AttemptID: w3.ID, TaskID: "W3", DependsOn: []string{"W2", "W1"}, Position: 2})
	})
	run.report(t, w3.ID, candidateZ)
	t.Run("consumer_testing", func(t *testing.T) {
		if task := storedTaskState(t, f.db, run.id, "W3"); task != "testing" {
			t.Fatalf("fixture: W3 is %s", task)
		}
		requireFacts(t, probe.mustRead(t, run.id, w3.ID),
			&WorkspaceFacts{RunID: run.id, AttemptID: w3.ID, TaskID: "W3", DependsOn: []string{"W2", "W1"}, Position: 2, CandidateCommit: candidateZ})
	})
	run.acceptCheck(t, "W3", run.record(t, taskCheckEvidence("W3", candidateZ, "pass")).ID)
	run.acceptIntegration(t, "W3", run.record(t, integrationEvidence("W3", candidateZ, "pass")).ID)
	t.Run("consumer_done", func(t *testing.T) {
		if task := storedTaskState(t, f.db, run.id, "W3"); task != "done" {
			t.Fatalf("fixture: W3 is %s", task)
		}
		requireFacts(t, probe.mustRead(t, run.id, w3.ID),
			&WorkspaceFacts{RunID: run.id, AttemptID: w3.ID, TaskID: "W3", DependsOn: []string{"W2", "W1"}, Position: 2, CandidateCommit: candidateZ})
	})
	t.Run("producer_done_first", func(t *testing.T) {
		requireFacts(t, probe.mustRead(t, run.id, w1.ID),
			&WorkspaceFacts{RunID: run.id, AttemptID: w1.ID, TaskID: "W1", DependsOn: []string{}, Position: 0, CandidateCommit: candidateX})
	})
}

// The attempt's recorded C5 candidate (Amendment A1 fact 2): "" before the
// report, the reported value after it — before the import, while the workspace
// row's candidate is still empty — and the same after RecordWorkspaceImport.
func TestWorkspaceRecordFactsCandidate(t *testing.T) {
	f := newBudgetFixture(t)
	probe := f.factsProbe(t)
	run, x := f.readyWorkspace(t, "facts-candidate")
	want := &WorkspaceFacts{RunID: run.id, AttemptID: x.ID, TaskID: "U1", DependsOn: []string{}, Position: 0}

	t.Run("before_report", func(t *testing.T) {
		requireFacts(t, probe.mustRead(t, run.id, x.ID), want)
	})
	claim := run.started(t, claimRequest(x.ID, "owner-1"))
	run.report(t, x.ID, strings.ToUpper(candidateX))
	run.endClaim(t, claim.Fence(), true)
	want.CandidateCommit = candidateX
	want.Start = startTraceOf(t, run, claim.StartOperationID)
	t.Run("reported_before_import", func(t *testing.T) {
		if row := readWorkspaceRow(t, f.db, run.id, x.ID); row.CandidateCommit.Valid {
			t.Fatalf("fixture: workspace row already imported: %+v", row)
		}
		requireFacts(t, probe.mustRead(t, run.id, x.ID), want)
	})
	run.recordImport(t, x.ID, candidateX)
	t.Run("after_import", func(t *testing.T) {
		requireFacts(t, probe.mustRead(t, run.id, x.ID), want)
	})
	t.Run("reported_without_a_workspace", func(t *testing.T) {
		other, y := f.spendRun(t, "facts-candidate-no-workspace", "")
		other.report(t, y.ID, candidateY)
		requireFacts(t, probe.mustRead(t, other.id, y.ID),
			&WorkspaceFacts{RunID: other.id, AttemptID: y.ID, TaskID: "U1", DependsOn: []string{}, Position: 0, CandidateCommit: candidateY})
	})
}

// The attempt's start trace found by run and attempt alone (Amendment A1 fact
// 3): nil without a start effect, otherwise exactly TraceStarts' trace for that
// start, for starts built by commands in every state, with and without an abort
// or a workspace row, and for 008d's forged trace fixtures.
func TestWorkspaceRecordFactsStartTrace(t *testing.T) {
	f := newBudgetFixture(t)
	probe := f.factsProbe(t)
	// requireStart requires the attempt's facts to carry operationID's trace, in
	// the start state and with the abort state written by hand.
	requireStart := func(t *testing.T, run *taskRun, attemptID, operationID string, state, abort implementation.EffectState) {
		t.Helper()
		facts := probe.mustRead(t, run.id, attemptID)
		if facts.Start == nil {
			t.Fatalf("no start trace for %s", attemptID)
		}
		if facts.Start.OperationID != operationID || facts.Start.RunID != run.id || facts.Start.InvocationID != attemptID ||
			facts.Start.State != state || facts.Start.AbortState != abort {
			t.Fatalf("start trace %+v; want operation %s of %s/%s, %s, abort %q", facts.Start, operationID, run.id, attemptID, state, abort)
		}
		if want := startTraceOf(t, run, operationID); !reflect.DeepEqual(facts.Start, want) {
			t.Fatalf("start trace:\n got %+v\nwant %+v (TraceStarts)", facts.Start, want)
		}
	}
	requireNoStart := func(t *testing.T, run *taskRun, attemptID string) {
		t.Helper()
		if facts := probe.mustRead(t, run.id, attemptID); facts.Start != nil {
			t.Fatalf("attempt %s has no start; facts carry %+v", attemptID, facts.Start)
		}
	}

	t.Run("no_start", func(t *testing.T) {
		run, x := f.readyWorkspace(t, "facts-no-start")
		requireNoStart(t, run, x.ID)
	})
	t.Run("intended", func(t *testing.T) {
		run, x := f.readyWorkspace(t, "facts-intended")
		claim := run.claim(t, claimRequest(x.ID, "owner-1"))
		requireStart(t, run, x.ID, claim.StartOperationID, implementation.EffectStateIntended, "")
	})
	t.Run("dispatched", func(t *testing.T) {
		run, x := f.readyWorkspace(t, "facts-dispatched")
		claim := run.claim(t, claimRequest(x.ID, "owner-1"))
		run.dispatch(t, claim.Fence(), claim.StartOperationID)
		requireStart(t, run, x.ID, claim.StartOperationID, implementation.EffectStateDispatched, "")
	})
	t.Run("failed", func(t *testing.T) {
		run, x := f.readyWorkspace(t, "facts-failed")
		claim := run.claim(t, claimRequest(x.ID, "owner-1"))
		run.dispatch(t, claim.Fence(), claim.StartOperationID)
		run.observe(t, claim.Fence(), claim.StartOperationID, implementation.EffectObservationRefused, "")
		requireStart(t, run, x.ID, claim.StartOperationID, implementation.EffectStateFailed, "")
	})
	t.Run("cancelled", func(t *testing.T) {
		run, x := f.readyWorkspace(t, "facts-cancelled")
		claim := run.claim(t, claimRequest(x.ID, "owner-1"))
		run.abortInvocation(t, claim.Fence())
		requireStart(t, run, x.ID, claim.StartOperationID, implementation.EffectStateCancelled, "")
	})
	t.Run("failed_with_abort", func(t *testing.T) {
		run, x := f.readyWorkspace(t, "facts-failed-abort")
		claim := run.claim(t, claimRequest(x.ID, "owner-1"))
		run.dispatch(t, claim.Fence(), claim.StartOperationID)
		run.abortInvocation(t, claim.Fence())
		run.observe(t, claim.Fence(), claim.StartOperationID, implementation.EffectObservationRefused, "")
		requireStart(t, run, x.ID, claim.StartOperationID, implementation.EffectStateFailed, implementation.EffectStateIntended)
		abort, _ := abortOf(t, f.db, run.id, x.ID)
		run.dispatch(t, claim.Fence(), abort.OperationID)
		run.observe(t, claim.Fence(), abort.OperationID, implementation.EffectObservationGone, "")
		requireStart(t, run, x.ID, claim.StartOperationID, implementation.EffectStateFailed, implementation.EffectStateSucceeded)
	})
	t.Run("claim_ended_process_ended", func(t *testing.T) {
		run, x := f.readyWorkspace(t, "facts-process-ended")
		claim := run.started(t, claimRequest(x.ID, "owner-1"))
		run.report(t, x.ID, candidateX)
		run.endClaim(t, claim.Fence(), true)
		requireStart(t, run, x.ID, claim.StartOperationID, implementation.EffectStateSucceeded, "")
		if facts := probe.mustRead(t, run.id, x.ID); facts.Start.Claim.State != implementation.ClaimStateEnded ||
			facts.Start.Claim.EndCause != implementation.ClaimEndProcessEnded {
			t.Fatalf("claim: %+v", facts.Start.Claim)
		}
	})
	t.Run("started_without_a_workspace_row", func(t *testing.T) {
		run, x := f.spendRun(t, "facts-no-row", "")
		claim := run.started(t, claimRequest(x.ID, "owner-1"))
		requireStart(t, run, x.ID, claim.StartOperationID, implementation.EffectStateSucceeded, "")
	})
	t.Run("another_attempt_of_the_run_started", func(t *testing.T) {
		run, x := f.spendRun(t, "facts-sibling", "")
		z := run.begin(t, "U3")
		run.invoke(t, implementerInvocation(z.ID))
		zClaim := run.started(t, claimRequest(z.ID, "owner-1"))
		requireNoStart(t, run, x.ID)
		run.report(t, z.ID, candidateZ)
		run.endClaim(t, zClaim.Fence(), true)
		xClaim := run.claim(t, claimRequest(x.ID, "owner-2"))
		requireStart(t, run, x.ID, xClaim.StartOperationID, implementation.EffectStateIntended, "")
		requireStart(t, run, z.ID, zClaim.StartOperationID, implementation.EffectStateSucceeded, "")
	})
	t.Run("another_run_invocation_with_the_attempt_id", func(t *testing.T) {
		run, x := f.spendRun(t, "facts-other-run", "")
		planning := f.planningRun(t, "facts-other-run-planning", taskRequest(taskPlan, ""))
		planning.invoke(t, planningInvocation(x.ID))
		planningClaim := planning.claim(t, claimRequest(x.ID, "owner-1"))
		if trace := startTraceOf(t, planning, planningClaim.StartOperationID); trace.InvocationID != x.ID || trace.RunID != planning.id {
			t.Fatalf("fixture: %+v", trace)
		}
		requireNoStart(t, run, x.ID)
		claim := run.claim(t, claimRequest(x.ID, "owner-2"))
		requireStart(t, run, x.ID, claim.StartOperationID, implementation.EffectStateIntended, "")
	})
	t.Run("forged_trace_fixtures", func(t *testing.T) {
		for i, fixture := range removalFixtures {
			t.Run(fixture.name, func(t *testing.T) {
				run, x := f.readyWorkspace(t, fmt.Sprintf("facts-forged-%d", i))
				operation := forgeRemovalFixture(t, run, x.ID, fixture, false)
				if fixture.start == nil {
					requireNoStart(t, run, x.ID)
					return
				}
				requireStart(t, run, x.ID, operation, fixture.start.State, fixture.start.AbortState)
			})
		}
	})
}

// A terminal run still answers (import and removal are allowed there), and an
// attempt in any state does.
func TestWorkspaceRecordFactsTerminalRun(t *testing.T) {
	f := newBudgetFixture(t)
	probe := f.factsProbe(t)
	run, x := f.readyWorkspace(t, "facts-stopped")
	claim := run.started(t, claimRequest(x.ID, "owner-1"))
	run.report(t, x.ID, candidateX)
	run.stop(t, RunStopRequest{Event: "block", Code: "integration_conflict", Message: "U1 and U3 conflict"})
	if stored := readStoredControl(t, f.db, run.id); stored.State != "blocked" {
		t.Fatalf("fixture: run is %+v", stored)
	}
	requireFacts(t, probe.mustRead(t, run.id, x.ID), &WorkspaceFacts{RunID: run.id, AttemptID: x.ID, TaskID: "U1",
		DependsOn: []string{}, Position: 0, CandidateCommit: candidateX, Start: startTraceOf(t, run, claim.StartOperationID)})

	failed, y := f.spendRun(t, "facts-failed-attempt", "")
	failed.fail(t, y.ID, AttemptCauseTimeout)
	failed.stop(t, RunStopRequest{Event: "fail", Code: "internal_error", Message: "x"})
	requireFacts(t, probe.mustRead(t, failed.id, y.ID),
		&WorkspaceFacts{RunID: failed.id, AttemptID: y.ID, TaskID: "U1", DependsOn: []string{}, Position: 0})
}

// Typed errors, and never another run's facts: an unknown or malformed run is
// ErrRunNotFound; an unknown or malformed attempt, another run's attempt and an
// invocation that is no attempt are ErrAttemptNotFound; a non-implementer attempt
// is ErrAttemptRole. Like Workspace, the read takes any ID and finds nothing for
// a malformed one.
func TestWorkspaceRecordFactsErrors(t *testing.T) {
	f := newBudgetFixture(t)
	probe := f.factsProbe(t)
	run, x := f.spendRun(t, "facts-errors", "")
	other, y := f.spendRun(t, "facts-errors-other", "")
	other.report(t, y.ID, candidateY)
	planning := f.planningRun(t, "facts-errors-planning", taskRequest(taskPlan, ""))
	planning.invoke(t, planningInvocation("plan-1"))
	tester := run.forceAttempt(t, "U3", "tester")

	cases := []struct {
		name             string
		runID, attemptID string
		want             error
	}{
		{"unknown_run", uuid.NewString(), x.ID, ErrRunNotFound},
		{"malformed_run", "run/1", x.ID, ErrRunNotFound},
		{"unknown_attempt", run.id, uuid.NewString(), ErrAttemptNotFound},
		{"malformed_attempt", run.id, "../x", ErrAttemptNotFound},
		{"attempt_in_upper_case", run.id, strings.ToUpper(x.ID), ErrAttemptNotFound},
		{"attempt_of_another_run", run.id, y.ID, ErrAttemptNotFound},
		{"planning_invocation", planning.id, "plan-1", ErrAttemptNotFound},
		{"not_an_implementer_attempt", run.id, tester, ErrAttemptRole},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			facts, err := probe.read(t, c.runID, c.attemptID)
			if facts != nil || !errors.Is(err, c.want) {
				t.Fatalf("want %v and no facts; got %+v, %v", c.want, facts, err)
			}
		})
	}
	requireFacts(t, probe.mustRead(t, other.id, y.ID),
		&WorkspaceFacts{RunID: other.id, AttemptID: y.ID, TaskID: "U1", DependsOn: []string{}, Position: 0, CandidateCommit: candidateY})
}

// The read writes nothing: no workspace row, no version bump, no row anywhere,
// even for an active attempt of an implementing run that BeginWorkspace would
// record, and the run snapshot Load returns is unchanged.
func TestWorkspaceRecordFactsWritesNothing(t *testing.T) {
	f := newBudgetFixture(t)
	probe := f.factsProbe(t)
	run, x := f.spendRun(t, "facts-no-write", "")
	loaded := mustLoadControl(t, run.repo, run.id)
	before := snapshotWorkspaces(t, f.db, run.id)
	for range 3 {
		requireFacts(t, probe.mustRead(t, run.id, x.ID),
			&WorkspaceFacts{RunID: run.id, AttemptID: x.ID, TaskID: "U1", DependsOn: []string{}, Position: 0})
	}
	if after := snapshotWorkspaces(t, f.db, run.id); !reflect.DeepEqual(after, before) || len(after.Workspaces) != 0 {
		t.Fatalf("facts read changed the run or recorded a workspace:\nbefore %+v\nafter  %+v", before, after)
	}
	if after := mustLoadControl(t, run.repo, run.id); !reflect.DeepEqual(after, loaded) {
		t.Fatalf("facts read changed the run snapshot:\nbefore %+v\nafter  %+v", loaded, after)
	}
}

// One read transaction: a writer that commits a report and a claim between the
// call's first and second queries is invisible to the call, which answers as of
// its first read (no candidate, no start); the next call sees both.
func TestWorkspaceRecordFactsOneReadTransaction(t *testing.T) {
	f := newBudgetFixture(t)
	probe := f.factsProbe(t)
	run, x := f.readyWorkspace(t, "facts-one-transaction")
	var claim *DispatchClaim
	probe.beforeSecondQuery = func() {
		claim = run.claim(t, claimRequest(x.ID, "owner-1"))
		run.report(t, x.ID, candidateX)
	}
	asOfFirstRead := &WorkspaceFacts{RunID: run.id, AttemptID: x.ID, TaskID: "U1", DependsOn: []string{}, Position: 0}
	got := probe.mustRead(t, run.id, x.ID)
	if claim == nil {
		t.Fatal("the writer did not run between the reads")
	}
	if !reflect.DeepEqual(got, asOfFirstRead) {
		t.Fatalf("the call saw a write committed after its first read:\n got %+v (start %+v)\nwant %+v", got, got.Start, asOfFirstRead)
	}
	afterWrite := *asOfFirstRead
	afterWrite.CandidateCommit, afterWrite.Start = candidateX, startTraceOf(t, run, claim.StartOperationID)
	requireFacts(t, probe.mustRead(t, run.id, x.ID), &afterWrite)
}
