package piworker

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"granja/internal/observation"
)

// The durable harness (TASK-009 slice 009d, proposal §4 and §6): the
// qualification worker (worker/src/qualification.ts, harness mode) runs the
// production conversation module (worker/src/conversation.ts) on the real Pi
// Durable Harness over node:sqlite in the invocation's storage directory,
// with meteredProvider over the test-only billedFaux and the test-only tools
// of worker/src/qualification-tools.ts. Every model request is metered by the
// run control database of meter_test.go's fixture.

// durableScenario is the manifest's "qualification" member in harness mode.
type durableScenario struct {
	// Responses are the faux's scripted responses (billed-faux.ts
	// ScriptedResponse), one per model request in order, across restarts.
	Responses []json.RawMessage `json:"responses"`
	// Scratch is where the test-only tools and the worker write what the test
	// reads: ledger, ticks, ticker.stopped, transcript.json, faux-cursor.
	Scratch string `json:"scratch"`
	// KeepRecentTokens, when set, lets an overflow find something to compact.
	KeepRecentTokens int    `json:"compaction_keep_recent_tokens,omitempty"`
	BlockTool        string `json:"block_tool,omitempty"`
	// AfterRunLatch adds an afterRun hook whose task waits for q_gate "after_run".
	AfterRunLatch bool `json:"after_run_latch,omitempty"`
	// WaitForBackground: once idle, the worker waits for the background task the
	// start_background tool started; q_gate "wait_cancel" cancels that wait only.
	WaitForBackground bool   `json:"wait_for_background,omitempty"`
	Checkout          string `json:"-"`
	InputCommit       string `json:"-"`
}

// durableManifest is a production dispatch manifest (model, prompt, retry Q1)
// with Go's price table and the qualification scenario.
func durableManifest(t *testing.T, models []pricedModel, modelID string, scenario durableScenario) []byte {
	t.Helper()
	manifest := map[string]any{
		"schema":        "granja.dispatch-manifest/v1",
		"models":        models,
		"model":         map[string]string{"provider": "faux", "model_id": modelID},
		"prompt":        "Run the qualification scenario.",
		"retry":         map[string]int{"max_retries": 1, "base_delay_ms": 10},
		"qualification": scenario,
	}
	if scenario.Checkout != "" {
		manifest["workspace"] = map[string]string{"path": scenario.Checkout, "input_commit": scenario.InputCommit}
	}
	encoded, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

func rawResponse(text string) json.RawMessage { return json.RawMessage(text) }

// billedText answers with text, billed dollars by the provider.
func billedText(text, dollars string) json.RawMessage {
	return rawResponse(fmt.Sprintf(`{"text":%q,"usage":{"input":10,"output":5,"cache_read":0,"cache_write":0,"cost_total":%s,"total_from_provider":true}}`, text, dollars))
}

// billedToolCall calls one tool, billed dollars by the provider.
func billedToolCall(id, tool, arguments, dollars string) json.RawMessage {
	return rawResponse(fmt.Sprintf(`{"tool_calls":[{"id":%q,"name":%q,"arguments":%s}],"usage":{"input":10,"output":5,"cache_read":0,"cache_write":0,"cost_total":%s,"total_from_provider":true}}`,
		id, tool, arguments, dollars))
}

// billedOverflow is a context overflow error (pi-ai's isContextOverflow
// pattern) with its billed amount, so it settles known (D8) and the run goes on
// to compaction.
func billedOverflow(dollars string) json.RawMessage {
	return rawResponse(`{"error":"prompt is too long: 999999 tokens > 1000 maximum","usage":{"input":10,"output":0,"cache_read":0,"cache_write":0,"cost_total":` +
		dollars + `,"total_from_provider":true}}`)
}

func storagePath(root, runID string) string {
	return filepath.Join(root, runID, testInvocationID, "pi.sqlite")
}

// piSubmissionCount counts the submissions in Pi's own storage, read only,
// with the repository's SQLite driver (modernc.org/sqlite): Pi 1.10.0 keeps
// one row per submission in its "submissions" table.
func piSubmissionCount(t *testing.T, path string) int {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+path+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var count int
	if err := db.QueryRowContext(meterContext(t), `SELECT count(*) FROM submissions`).Scan(&count); err != nil {
		t.Fatalf("count Pi's submissions in %s: %v", path, err)
	}
	return count
}

func requireAttached(t *testing.T, worker *Worker) Attached {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	attached, err := worker.Attached(ctx)
	if err != nil {
		t.Fatalf("attached: %v; exit so far: %+v", err, worker.exitSoFar())
	}
	return attached
}

// waitPhase waits until the worker reported a phase of state and returns the
// phases reported so far.
func waitPhase(t *testing.T, worker *Worker, state string) []Phase {
	t.Helper()
	reached := func() bool {
		return slices.ContainsFunc(worker.phaseLog(), func(phase Phase) bool { return phase.State == state })
	}
	if !eventually(20*time.Second, reached) {
		t.Fatalf("no phase %s within 20 s; phases %+v; exit so far: %+v", state, worker.phaseLog(), worker.exitSoFar())
	}
	return worker.phaseLog()
}

// lines reads a scratch file the worker appends to, one entry per line.
func lines(t *testing.T, path string) []string {
	t.Helper()
	content, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	return strings.Split(strings.TrimSuffix(string(content), "\n"), "\n")
}

func waitLines(t *testing.T, path string, want int) []string {
	t.Helper()
	if !eventually(20*time.Second, func() bool { return len(lines(t, path)) >= want }) {
		t.Fatalf("%s has %d lines within 20 s, want %d", path, len(lines(t, path)), want)
	}
	return lines(t, path)
}

// scenarioTranscript is transcript.json, which the qualification worker writes
// once its conversation is idle: the active transcript's entry kinds and every
// tool result with its diagnostic codes.
type scenarioTranscript struct {
	Entries     []string                 `json:"entries"`
	TraceTools  []observation.ToolRecord `json:"trace_tools"`
	ToolResults []struct {
		Tool    string   `json:"tool"`
		IsError bool     `json:"is_error"`
		Codes   []string `json:"codes"`
	} `json:"tool_results"`
}

func readTranscript(t *testing.T, scratch string) scenarioTranscript {
	t.Helper()
	var transcript scenarioTranscript
	content, err := os.ReadFile(filepath.Join(scratch, "transcript.json"))
	if err != nil || json.Unmarshal(content, &transcript) != nil {
		t.Fatalf("transcript.json %q: %v", content, err)
	}
	return transcript
}

func phaseStates(phases []Phase) []string {
	states := make([]string, len(phases))
	for index, phase := range phases {
		states[index] = phase.State
	}
	return states
}

// requireReservedAtArrival checks that every request the faux saw had exactly
// its own committed reservation row when it arrived (q_arrival).
func requireReservedAtArrival(t *testing.T, seen []arrival) {
	t.Helper()
	for index, arrived := range seen {
		if want := []spendRow{{CallID: arrived.CallID, ReservedCents: 5, State: "reserved"}}; !slices.Equal(arrived.Rows, want) {
			t.Errorf("request %d (%s) arrived with committed rows %+v, want %+v", index, arrived.CallID, arrived.Rows, want)
		}
	}
}

func TestPiDurableReattachAfterToolKill(t *testing.T) {
	requireWorkerToolchain(t)
	f := newMeterFixture(t)
	runID := f.planningRun(true)
	root, scratch := runtimeRoot(t), t.TempDir()
	log, onArrival := f.recordArrivals(runID, nil)
	supervisor := f.meteredSupervisor(t, root, onArrival)
	manifest := durableManifest(t, fauxPriced, "faux-1", durableScenario{Scratch: scratch, Responses: []json.RawMessage{
		billedToolCall("call-effect", "effect", `{"text":"one","hold":true}`, "0.01"),
		billedText("done after the tool", "0.02"),
	}})
	invocation := meterInvocation(runID, manifest)

	first := openWorker(t, supervisor, invocation)
	attached := requireAttached(t, first)
	if !attached.Created || attached.SubmissionsTotal != 1 || attached.RootID == "" || attached.SubmissionID == "" {
		t.Fatalf("first attached = %+v, want a created submission, 1 in storage", attached)
	}
	// The effect tool appended its ledger line and holds: the worker is inside
	// a tool call, between model calls.
	waitLines(t, filepath.Join(scratch, "ledger"), 1)
	if verdict := first.Terminate(); verdict != TerminationGone {
		t.Fatalf("SIGKILL during the tool call: %s", verdict)
	}
	killed := first.exit
	requireGranted(t, killed.Calls, 1)
	if killed.Calls[0].Outcome != "completed" || !killed.Calls[0].Usage.Known {
		t.Fatalf("the tool-calling request = %+v, want settled known before the tool ran", killed.Calls[0])
	}

	second := openWorker(t, supervisor, invocation)
	reattached := requireAttached(t, second)
	// Counted independently of the worker, in Pi's own storage.
	if count := piSubmissionCount(t, storagePath(root, runID)); count != 1 {
		t.Errorf("after the restart Pi's storage holds %d submissions, want 1", count)
	}
	if reattached.RootID != attached.RootID || reattached.SubmissionID != attached.SubmissionID || reattached.Created || reattached.SubmissionsTotal != 1 {
		t.Fatalf("after the restart attached = %+v, want the same root %s and submission %s, not created, 1 in storage",
			reattached, attached.RootID, attached.SubmissionID)
	}
	waitPhase(t, second, "idle")
	exit := second.Close()
	requireCleanExit(t, exit)
	if got := phaseStates(exit.Phases); !slices.Equal(got, []string{"answered", "idle"}) {
		t.Errorf("phases after the restart %+v, want answered then idle", exit.Phases)
	}
	// The next model request reserved normally.
	requireGranted(t, exit.Calls, 1)
	seen := log.list()
	if len(seen) != 2 || seen[1].CallID != exit.Calls[0].CallID {
		t.Fatalf("arrivals %+v, want the tool-calling request and the request after the restart", seen)
	}
	requireReservedAtArrival(t, seen)
	if rows := f.spend(runID); len(rows) != 2 || rows[0].State != "settled_known" || rows[1].State != "settled_known" {
		t.Errorf("spend rows %+v, want 2 settled_known", rows)
	}
	// The effect tool is not replay safe: it ran once and its call ended
	// interrupted.
	if ledger := lines(t, filepath.Join(scratch, "ledger")); !slices.Equal(ledger, []string{"effect one"}) {
		t.Errorf("ledger %q, want the effect run exactly once", ledger)
	}
	transcript := readTranscript(t, scratch)
	if len(exit.Messages) != 0 || len(transcript.TraceTools) != 1 || transcript.TraceTools[0].Name != "effect" || transcript.TraceTools[0].Outcome != "error" {
		t.Errorf("want interrupted effect mapped to error but no partial invocation summary: %+v, %+v", transcript.TraceTools, exit.Messages)
	}
	if len(transcript.ToolResults) != 1 || transcript.ToolResults[0].Tool != "effect" || !transcript.ToolResults[0].IsError ||
		!slices.Equal(transcript.ToolResults[0].Codes, []string{"interrupted"}) {
		t.Errorf("tool results %+v, want the effect call interrupted", transcript.ToolResults)
	}
	if count := piSubmissionCount(t, storagePath(root, runID)); count != 1 {
		t.Errorf("Pi's storage holds %d submissions, want 1", count)
	}
	if got := f.runState(runID); got != "running/planning" {
		t.Errorf("run = %s, want running/planning", got)
	}
}

func TestPiDurableMidRequestKill(t *testing.T) {
	requireWorkerToolchain(t)
	f := newMeterFixture(t)
	runID := f.planningRun(true)
	root, scratch := runtimeRoot(t), t.TempDir()
	log, onArrival := f.recordArrivals(runID, func(count int) bool { return count == 1 })
	supervisor := f.meteredSupervisor(t, root, onArrival)
	manifest := durableManifest(t, fauxPriced, "faux-1", durableScenario{Scratch: scratch, Responses: []json.RawMessage{
		billedText("never sent", "0.01"),
		billedText("never sent either", "0.01"),
	}})
	invocation := meterInvocation(runID, manifest)

	first := openWorker(t, supervisor, invocation)
	attached := requireAttached(t, first)
	killed := waitExit(t, first, 30*time.Second)
	if !killed.Terminated || killed.Violation != nil || killed.Group != TerminationGone {
		t.Fatalf("exit = %+v, want the worker killed at q_arrival", killed)
	}
	seen := log.list()
	if len(seen) != 1 {
		t.Fatalf("arrivals %+v, want one", seen)
	}
	requireReservedAtArrival(t, seen)
	requireGranted(t, killed.Calls, 1)
	if rows := f.spend(runID); len(rows) != 1 || rows[0].State != "settled_unknown" || rows[0].ObservedCents.Valid {
		t.Fatalf("spend rows %+v, want the in-flight call settled_unknown", rows)
	}
	if got := f.runState(runID); got != "blocked/done/unsafe_recovery" {
		t.Fatalf("run = %s, want blocked/done/unsafe_recovery", got)
	}

	second := openWorker(t, supervisor, invocation)
	reattached := requireAttached(t, second)
	if reattached.RootID != attached.RootID || reattached.SubmissionID != attached.SubmissionID || reattached.Created || reattached.SubmissionsTotal != 1 {
		t.Fatalf("after the restart attached = %+v, want the same root and submission (%+v), one in storage", reattached, attached)
	}
	waitPhase(t, second, "idle")
	exit := second.Close()
	requireCleanExit(t, exit)
	// Pi charges the interrupted request as a failed attempt and retries once
	// (Q1): exactly one reserve, denied terminal, and no answer.
	if len(exit.Calls) != 1 || exit.Calls[0].Deny != "terminal" {
		t.Fatalf("calls after the restart %+v, want exactly one reserve, denied terminal", exit.Calls)
	}
	if len(exit.Phases) != 2 || exit.Phases[0] != (Phase{State: "unanswered", Reason: "model_error"}) || exit.Phases[1].State != "idle" {
		t.Errorf("phases %+v, want unanswered (model_error) then idle, never answered", exit.Phases)
	}
	if len(log.list()) != 1 || len(f.spend(runID)) != 1 {
		t.Errorf("after the restart: arrivals %+v, rows %+v; want nothing new", log.list(), f.spend(runID))
	}
	if count := piSubmissionCount(t, storagePath(root, runID)); count != 1 {
		t.Errorf("Pi's storage holds %d submissions, want 1", count)
	}
}

func TestPiDurableFirstRequestDenied(t *testing.T) {
	requireWorkerToolchain(t)
	f := newMeterFixture(t)
	runID := f.planningRun(true)
	log, onArrival := f.recordArrivals(runID, nil)
	supervisor := f.meteredSupervisor(t, runtimeRoot(t), onArrival)
	scratch := t.TempDir()
	// The conversation's model has no price in the manifest: denied
	// unpriced_model at attempt 1, where Q1 would still allow a retry.
	manifest := durableManifest(t, fauxPriced, "unpriced-1", durableScenario{Scratch: scratch, Responses: []json.RawMessage{
		billedText("never sent", "0.01"), billedText("never sent", "0.01"),
	}})
	worker := openWorker(t, supervisor, meterInvocation(runID, manifest))
	requireAttached(t, worker)
	waitPhase(t, worker, "idle")
	exit := worker.Close()
	requireCleanExit(t, exit)
	if len(exit.Calls) != 1 || exit.Calls[0].Deny != "unpriced_model" {
		t.Fatalf("calls %+v, want exactly one reserve, denied unpriced_model, no retry", exit.Calls)
	}
	if got := phaseStates(exit.Phases); !slices.Equal(got, []string{"unanswered", "idle"}) || exit.Phases[0].Reason != "model_error" {
		t.Errorf("phases %+v, want unanswered (model_error) then idle", exit.Phases)
	}
	if len(log.list()) != 0 || len(f.spend(runID)) != 0 {
		t.Errorf("arrivals %+v, rows %+v; want none", log.list(), f.spend(runID))
	}
}

func TestPiDurableLostAcknowledgment(t *testing.T) {
	requireWorkerToolchain(t)
	f := newMeterFixture(t)
	runID := f.planningRun(true)
	root, scratch := runtimeRoot(t), t.TempDir()
	log, onArrival := f.recordArrivals(runID, nil)
	supervisor := f.meteredSupervisor(t, root, onArrival)
	supervisor.dropAttachedReplies = 1
	manifest := durableManifest(t, fauxPriced, "faux-1", durableScenario{Scratch: scratch, Responses: []json.RawMessage{billedText("answer", "0.01")}})
	worker := openWorker(t, supervisor, meterInvocation(runID, manifest))

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	_, err := worker.Attached(ctx)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Attached while the reply is dropped = %v, want the deadline", err)
	}
	dropped := worker.droppedAttached()
	if len(dropped) != 1 || !dropped[0].Created || dropped[0].SubmissionsTotal != 1 {
		t.Fatalf("dropped replies %+v, want the first attached (created, 1 in storage)", dropped)
	}
	// Go retries start with the same operation ID (Pi's requestId).
	if err := worker.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	again := requireAttached(t, worker)
	if again.RootID != dropped[0].RootID || again.SubmissionID != dropped[0].SubmissionID || again.Created || again.SubmissionsTotal != 1 {
		t.Fatalf("attached after the retried start = %+v, want the existing submission of %+v, not created, 1 in storage", again, dropped[0])
	}
	waitPhase(t, worker, "idle")
	exit := worker.Close()
	requireCleanExit(t, exit)
	requireGranted(t, exit.Calls, 1)
	requireSingleReservedArrival(t, log.list())
	if got := phaseStates(exit.Phases); !slices.Equal(got, []string{"answered", "idle"}) {
		t.Errorf("phases %+v, want one answered and one idle", exit.Phases)
	}
	if count := piSubmissionCount(t, storagePath(root, runID)); count != 1 {
		t.Errorf("Pi's storage holds %d submissions, want 1", count)
	}
}

func requireSingleReservedArrival(t *testing.T, seen []arrival) {
	t.Helper()
	if len(seen) != 1 {
		t.Fatalf("arrivals %+v, want exactly one", seen)
	}
	requireReservedAtArrival(t, seen)
}

func TestPiDurableAnswerAfterRun(t *testing.T) {
	requireWorkerToolchain(t)
	f := newMeterFixture(t)
	runID := f.planningRun(true)
	log, onArrival := f.recordArrivals(runID, nil)
	supervisor := f.meteredSupervisor(t, runtimeRoot(t), onArrival)
	scratch := t.TempDir()
	manifest := durableManifest(t, fauxPriced, "faux-1", durableScenario{Scratch: scratch, AfterRunLatch: true,
		Responses: []json.RawMessage{billedText("answered", "0.01")}})
	worker := openWorker(t, supervisor, meterInvocation(runID, manifest))
	requireAttached(t, worker)

	phases := waitPhase(t, worker, "answered")
	if len(phases) != 1 || phases[0] != (Phase{State: "answered", AfterRunPending: 1}) {
		t.Fatalf("phases %+v, want answered with one after-run task pending", phases)
	}
	// The latch holds the after-run task: answered is not complete.
	time.Sleep(500 * time.Millisecond)
	if phases := worker.phaseLog(); len(phases) != 1 {
		t.Fatalf("phases %+v while the after-run task is held, want only answered", phases)
	}
	if _, err := os.Stat(filepath.Join(scratch, "transcript.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("transcript.json written before idle: %v", err)
	}
	if err := worker.openGate("after_run"); err != nil {
		t.Fatal(err)
	}
	waitPhase(t, worker, "idle")
	exit := worker.Close()
	requireCleanExit(t, exit)
	requireSingleReservedArrival(t, log.list())
	if len(exit.Phases) != 2 || exit.Phases[1] != (Phase{State: "idle"}) {
		t.Errorf("phases %+v, want answered then idle", exit.Phases)
	}
	// The after-run task's result is retained in the transcript.
	if transcript := readTranscript(t, scratch); !slices.Contains(transcript.Entries, "granja.qualification.after-run") {
		t.Errorf("transcript entries %v, want the after-run task's result", transcript.Entries)
	}
}

func workerWithBlockedStart(t *testing.T, shutdownBound time.Duration) (*Worker, <-chan error) {
	t.Helper()
	requireWorkerToolchain(t)
	dir := fakeWorker(t, `ready();
await firstLine();
process.stdin.removeAllListeners("data");
process.stdin.pause();
send('{"v":1,"type":"attached","root_id":"1","submission_id":"2","created":true,"submissions_total":1}');
hang();`)
	invocation := testInvocation()
	invocation.Manifest = []byte(strings.Replace(string(testManifest), "fixture", strings.Repeat("x", 512<<10), 1))
	worker := openWorker(t, newTestSupervisor(t, Options{WorkerDir: dir, ShutdownBound: shutdownBound}), invocation)
	requireAttached(t, worker)
	// The repeat exceeds pipe capacity. Wait until it holds the writer.
	start := make(chan error, 1)
	go func() { start <- worker.Start(context.Background()) }()
	if !eventually(5*time.Second, func() bool { return workerWaitsToWrite("Start") }) {
		t.Fatal("repeated start did not block writing to stdin")
	}
	return worker, start
}

func requireStartUnblocked(t *testing.T, start <-chan error) {
	t.Helper()
	select {
	case err := <-start:
		if err == nil {
			t.Fatal("blocked Start succeeded")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Start still blocked after termination")
	}
}

func TestPiDurableCloseBackpressure(t *testing.T) {
	const bound = 500 * time.Millisecond
	worker, start := workerWithBlockedStart(t, bound)
	closed := make(chan Exit, 1)
	started := time.Now()
	go func() { closed <- worker.Close() }()
	select {
	case exit := <-closed:
		if elapsed := time.Since(started); elapsed < bound {
			t.Errorf("Close took %v, want at least %v", elapsed, bound)
		}
		if !exit.Terminated || exit.Group != TerminationGone || !processGone(worker.pid) {
			t.Fatalf("exit %+v, want terminated group", exit)
		}
	case <-time.After(bound + 2*time.Second):
		t.Fatal("Close stuck behind blocked Start")
	}
	requireStartUnblocked(t, start)
}

func TestPiDurableAbortBackpressure(t *testing.T) {
	requireWorkerToolchain(t)
	for _, tc := range []struct {
		name  string
		bound time.Duration
	}{{"deadline", 200 * time.Millisecond}, {"cancel", 0}} {
		t.Run(tc.name, func(t *testing.T) {
			worker, start := workerWithBlockedStart(t, 0)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			abort := make(chan error, 1)
			go func() { abort <- worker.Abort(ctx, tc.bound) }()
			if tc.bound == 0 {
				cancel()
			}
			select {
			case err := <-abort:
				if !errors.Is(err, ErrAbortUnacknowledged) {
					t.Fatalf("Abort = %v, want ErrAbortUnacknowledged", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("Abort stuck behind blocked Start")
			}
			requireStartUnblocked(t, start)
			if exit := waitExit(t, worker, time.Second); !exit.Terminated || exit.Group != TerminationGone || exit.Aborted {
				t.Fatalf("exit %+v, want terminated group without acknowledgment", exit)
			}
		})
	}
}

func TestPiDurableStartAfterAbortRequest(t *testing.T) {
	requireWorkerToolchain(t)
	dir := fakeWorker(t, `ready();
await firstLine();
send('{"v":1,"type":"attached","root_id":"1","submission_id":"2","created":true,"submissions_total":1}');
if (JSON.parse(await firstLine()).type === "abort") send('{"v":1,"type":"phase","state":"idle","after_run_pending":0}');
hang();`)
	worker := openWorker(t, newTestSupervisor(t, Options{WorkerDir: dir}), testInvocation())
	requireAttached(t, worker)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	abort := make(chan error, 1)
	go func() { abort <- worker.Abort(ctx, 0) }()
	waitPhase(t, worker, "idle") // Abort received but not acknowledged.
	if err := worker.Start(t.Context()); err == nil || errors.Is(err, errWorkerEnded) {
		t.Fatalf("Start while abort pending = %v, want refusal before worker exits", err)
	}
	cancel()
	if err := <-abort; !errors.Is(err, ErrAbortUnacknowledged) {
		t.Fatalf("Abort = %v, want ErrAbortUnacknowledged", err)
	}
}

func TestPiDurableStartAfterAbort(t *testing.T) {
	requireWorkerToolchain(t)
	worker := openWorker(t, newTestSupervisor(t, Options{}), testInvocation())
	requireAttached(t, worker)
	if err := worker.Abort(t.Context(), 0); err != nil {
		t.Fatal(err)
	}
	if err := worker.Start(t.Context()); err == nil {
		t.Fatal("Start accepted after aborted")
	}
	requireCleanExit(t, worker.Close())
}

func TestPiDurableAbort(t *testing.T) {
	requireWorkerToolchain(t)

	t.Run("cancelling the wait leaves owned background work running; abort stops it", func(t *testing.T) {
		f := newMeterFixture(t)
		runID := f.planningRun(true)
		log, onArrival := f.recordArrivals(runID, nil)
		supervisor := f.meteredSupervisor(t, runtimeRoot(t), onArrival)
		scratch := t.TempDir()
		manifest := durableManifest(t, fauxPriced, "faux-1", durableScenario{Scratch: scratch, WaitForBackground: true, Responses: []json.RawMessage{
			billedToolCall("call-bg", "start_background", `{}`, "0.01"),
			billedText("started", "0.01"),
		}})
		worker := openWorker(t, supervisor, meterInvocation(runID, manifest))
		requireAttached(t, worker)
		waitPhase(t, worker, "idle")
		ticks := filepath.Join(scratch, "ticks")
		waitLines(t, ticks, 3)

		if err := worker.openGate("wait_cancel"); err != nil {
			t.Fatal(err)
		}
		waitLines(t, filepath.Join(scratch, "wait-cancelled"), 1)
		before := len(lines(t, ticks))
		time.Sleep(400 * time.Millisecond)
		if after := len(lines(t, ticks)); after <= before {
			t.Fatalf("ticks %d → %d after the wait was cancelled, want the background task still running", before, after)
		}
		if _, err := os.Stat(filepath.Join(scratch, "ticker.stopped")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("the background task stopped when only the wait was cancelled: %v", err)
		}

		calls := len(worker.exitSoFar().Calls)
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		if err := worker.Abort(ctx, 10*time.Second); err != nil {
			t.Fatalf("Abort: %v", err)
		}
		if stopped := lines(t, filepath.Join(scratch, "ticker.stopped")); !slices.Equal(stopped, []string{"stopped"}) {
			t.Fatalf("ticker.stopped %q when aborted arrived, want the background task's report", stopped)
		}
		arrived, ticked := len(log.list()), len(lines(t, ticks))
		time.Sleep(400 * time.Millisecond)
		if now := len(lines(t, ticks)); now != ticked {
			t.Errorf("ticks %d → %d after aborted, want no tool activity", ticked, now)
		}
		exit := worker.Close()
		requireCleanExit(t, exit)
		if !exit.Aborted || len(exit.Calls) != calls || len(log.list()) != arrived {
			t.Errorf("exit %+v: aborted %v, calls %d → %d, arrivals %d → %d; want aborted and no reserve or provider request after it",
				exit, exit.Aborted, calls, len(exit.Calls), arrived, len(log.list()))
		}
	})

	t.Run("an abort during after-run work stops it; nothing follows aborted", func(t *testing.T) {
		f := newMeterFixture(t)
		runID := f.planningRun(true)
		_, onArrival := f.recordArrivals(runID, nil)
		supervisor := f.meteredSupervisor(t, runtimeRoot(t), onArrival)
		scratch := t.TempDir()
		manifest := durableManifest(t, fauxPriced, "faux-1", durableScenario{Scratch: scratch, AfterRunLatch: true,
			Responses: []json.RawMessage{billedText("answered", "0.01")}})
		worker := openWorker(t, supervisor, meterInvocation(runID, manifest))
		requireAttached(t, worker)
		waitPhase(t, worker, "answered")
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		if err := worker.Abort(ctx, 10*time.Second); err != nil {
			t.Fatalf("Abort: %v", err)
		}
		time.Sleep(300 * time.Millisecond)
		exit := worker.Close()
		requireCleanExit(t, exit)
		if !exit.Aborted || !slices.Equal(exit.Phases, []Phase{{State: "answered", AfterRunPending: 1}}) {
			t.Errorf("exit %+v, want aborted and no phase after answered", exit)
		}
		if _, err := os.Stat(filepath.Join(scratch, "transcript.json")); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("the run reached idle work after the abort: transcript.json %v", err)
		}
	})

	t.Run("a worker that does not acknowledge abort is terminated at the bound", func(t *testing.T) {
		dir := fakeWorker(t, "ready();\nawait firstLine();\nhang();\n")
		worker := openWorker(t, newTestSupervisor(t, Options{WorkerDir: dir}), testInvocation())
		const bound = 500 * time.Millisecond
		started := time.Now()
		err := worker.Abort(t.Context(), bound)
		elapsed := time.Since(started)
		if !errors.Is(err, ErrAbortUnacknowledged) {
			t.Fatalf("Abort = %v, want ErrAbortUnacknowledged", err)
		}
		if elapsed < bound || elapsed > bound+5*time.Second {
			t.Errorf("Abort took %v, want the bound %v plus the kill", elapsed, bound)
		}
		if exit := waitExit(t, worker, 10*time.Second); !exit.Terminated || exit.Group != TerminationGone || exit.Aborted {
			t.Errorf("exit %+v, want the worker terminated, not aborted", exit)
		}
	})
}

func TestPiDurableCorruptStorageImmediateClose(t *testing.T) {
	requireWorkerToolchain(t)
	root := runtimeRoot(t)
	supervisor := newTestSupervisor(t, Options{RuntimeRoot: root})
	worker := openWorker(t, supervisor, testInvocation())
	requireAttached(t, worker)
	requireCleanExit(t, worker.Close())
	if err := os.WriteFile(storagePath(root, testRunID), []byte(strings.Repeat("not a database ", 400)), 0o600); err != nil {
		t.Fatal(err)
	}
	exit := openWorker(t, supervisor, testInvocation()).Close()
	if exit.Fatal != "storage_open_failed" || exit.Code != 1 || exit.Verdict != VerdictUnsafeRecovery || exit.Terminated {
		t.Fatalf("immediate Close = %+v, want storage_open_failed, code 1 and unsafe recovery", exit)
	}
}

func TestPiDurableCorruptStorage(t *testing.T) {
	requireWorkerToolchain(t)
	for _, tc := range []struct {
		name    string
		corrupt func(t *testing.T, path string)
	}{
		{"truncated", func(t *testing.T, path string) {
			if err := os.Truncate(path, 2000); err != nil {
				t.Fatal(err)
			}
		}},
		{"garbled header", func(t *testing.T, path string) {
			file, err := os.OpenFile(path, os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			if _, err := file.WriteAt([]byte(strings.Repeat("garbled!", 8)), 0); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newMeterFixture(t)
			runID := f.planningRun(true)
			root, scratch := runtimeRoot(t), t.TempDir()
			_, onArrival := f.recordArrivals(runID, nil)
			supervisor := f.meteredSupervisor(t, root, onArrival)
			manifest := durableManifest(t, fauxPriced, "faux-1", durableScenario{Scratch: scratch,
				Responses: []json.RawMessage{billedText("answer", "0.01"), billedText("never", "0.01")}})
			invocation := meterInvocation(runID, manifest)
			worker := openWorker(t, supervisor, invocation)
			requireAttached(t, worker)
			waitPhase(t, worker, "idle")
			requireCleanExit(t, worker.Close())
			path := storagePath(root, runID)
			for _, sidecar := range []string{"-wal", "-shm"} {
				_ = os.Remove(path + sidecar)
			}
			tc.corrupt(t, path)
			before := fileSHA256(t, path)
			rowsBefore, runBefore := f.spend(runID), f.runState(runID)
			spawns := countSpawns(supervisor)

			reopened := openWorker(t, supervisor, invocation)
			exit := waitExit(t, reopened, 20*time.Second)
			if exit.Fatal != "storage_open_failed" || exit.Code != 1 || exit.Verdict != VerdictUnsafeRecovery || exit.Terminated {
				t.Fatalf("exit = %+v, want fatal storage_open_failed, code 1, verdict %s", exit, VerdictUnsafeRecovery)
			}
			if len(exit.Attached) != 0 || len(exit.Phases) != 0 || len(exit.Calls) != 0 {
				t.Errorf("exit %+v: something resumed (attached, phases or calls)", exit)
			}
			time.Sleep(500 * time.Millisecond)
			if got := spawns(); got != 1 {
				t.Errorf("spawns = %d, want 1: nothing is retried", got)
			}
			if after := fileSHA256(t, path); after != before {
				t.Errorf("pi.sqlite changed after the refused recovery")
			}
			if rows, run := f.spend(runID), f.runState(runID); !slices.Equal(rows, rowsBefore) || run != runBefore {
				t.Errorf("run state changed: rows %+v → %+v, run %s → %s", rowsBefore, rows, runBefore, run)
			}
		})
	}
}

func fileSHA256(t *testing.T, path string) string {
	t.Helper()
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(content)
	return hex.EncodeToString(sum[:])
}

// goldenCaptureVariable names a directory: when set, the overflow test writes
// the worker's lines there (evidence for 009e's golden file).
const goldenCaptureVariable = "GRANJA_PIWORKER_GOLDEN_CAPTURE"

func TestPiDurableOverflowAndRetry(t *testing.T) {
	requireWorkerToolchain(t)
	f := newMeterFixture(t)
	runID := f.planningRun(true)
	log, onArrival := f.recordArrivals(runID, nil)
	sequence := 0
	supervisor := f.meteredSupervisor(t, runtimeRoot(t), onArrival, func(opts *Options) {
		opts.NewCallID = func() string { sequence++; return fmt.Sprintf("call-%04d", sequence) }
	})
	var captureMu sync.Mutex
	var captured []string
	supervisor.onLine = func(line []byte) {
		captureMu.Lock()
		defer captureMu.Unlock()
		captured = append(captured, string(line))
	}
	scratch := t.TempDir()
	manifest := durableManifest(t, fauxPriced, "faux-1", durableScenario{Scratch: scratch, KeepRecentTokens: 10, Responses: []json.RawMessage{
		rawResponse(billedFailure("0.01")), // retried once (Q1)
		billedToolCall("call-echo", "echo", `{"text":"`+strings.Repeat("context ", 60)+`"}`, "0.02"),
		billedOverflow("0.03"),         // the context overflows: compaction
		billedText("summary", "0.04"),  // the compaction request
		billedText("answered", "0.05"), // the re-send
	}})
	worker := openWorker(t, supervisor, meterInvocation(runID, manifest))
	requireAttached(t, worker)
	waitPhase(t, worker, "idle")
	exit := worker.Close()
	requireCleanExit(t, exit)

	requireGranted(t, exit.Calls, 5)
	var outcomes []string
	for _, call := range exit.Calls {
		outcomes = append(outcomes, call.Outcome)
	}
	if want := []string{"failed", "completed", "failed", "completed", "completed"}; !slices.Equal(outcomes, want) {
		t.Errorf("outcomes %v, want %v (billed failure, its retry, overflow, compaction, re-send)", outcomes, want)
	}
	seen := log.list()
	if len(seen) != 5 {
		t.Fatalf("arrivals %+v, want 5", seen)
	}
	requireReservedAtArrival(t, seen)
	rows := f.spend(runID)
	want := []int64{1, 2, 3, 4, 5}
	if len(rows) != len(want) {
		t.Fatalf("spend rows %+v, want %d", rows, len(want))
	}
	for index, row := range rows {
		if row.CallID != fmt.Sprintf("call-%04d", index+1) || row.State != "settled_known" || row.ObservedCents != cents(want[index]) {
			t.Errorf("row %d = %+v, want call-%04d settled_known %d", index, row, index+1, want[index])
		}
	}
	if got := phaseStates(exit.Phases); !slices.Equal(got, []string{"answered", "idle"}) {
		t.Errorf("phases %+v, want answered then idle", exit.Phases)
	}
	if transcript := readTranscript(t, scratch); !slices.Contains(transcript.Entries, "pi.compaction") {
		t.Errorf("transcript entries %v, want a compaction", transcript.Entries)
	}
	if dir := os.Getenv(goldenCaptureVariable); dir != "" {
		captureMu.Lock()
		content := strings.Join(captured, "\n") + "\n"
		captureMu.Unlock()
		if err := os.WriteFile(filepath.Join(dir, "overflow-worker-lines.ndjson"), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

// TestPiDurableHarnessMessages: the supervisor's rules for attached, phase and
// aborted, with scripted workers.
func TestPiDurableHarnessMessages(t *testing.T) {
	requireWorkerToolchain(t)
	attachedLine := `{"v":1,"type":"attached","root_id":"1","submission_id":"8","created":true,"submissions_total":1}`
	for _, tc := range []struct {
		name   string
		script string
	}{
		{"a second attached for one start", writeBytes(attachedLine + "\n" + attachedLine + "\n")},
		{"aborted without an abort", writeBytes(`{"v":1,"type":"aborted"}` + "\n")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := fakeWorker(t, "ready();\nawait firstLine();\n"+tc.script+"hang();\n")
			worker := openWorker(t, newTestSupervisor(t, Options{WorkerDir: dir}), testInvocation())
			exit := waitExit(t, worker, 10*time.Second)
			if exit.Violation == nil || exit.Violation.Kind != ViolationUnexpected || !exit.Terminated {
				t.Fatalf("exit = %+v, want protocol_violation %s", exit, ViolationUnexpected)
			}
		})
	}

	t.Run("attached and phases are recorded as observations", func(t *testing.T) {
		dir := fakeWorker(t, "ready();\nawait firstLine();\n"+writeBytes(attachedLine+"\n"+
			`{"v":1,"type":"phase","state":"answered","after_run_pending":2}`+"\n"+
			`{"v":1,"type":"phase","state":"idle","after_run_pending":0}`+"\n")+"hang();\n")
		worker := openWorker(t, newTestSupervisor(t, Options{WorkerDir: dir, ShutdownBound: 500 * time.Millisecond}), testInvocation())
		attached := requireAttached(t, worker)
		if attached != (Attached{RootID: "1", SubmissionID: "8", Created: true, SubmissionsTotal: 1}) {
			t.Errorf("attached = %+v", attached)
		}
		waitPhase(t, worker, "idle")
		exit := worker.Close()
		if exit.Violation != nil || len(exit.Attached) != 1 ||
			!slices.Equal(exit.Phases, []Phase{{State: "answered", AfterRunPending: 2}, {State: "idle"}}) {
			t.Errorf("exit = %+v, want the attached and both phases recorded, no violation", exit)
		}
	})

	t.Run("a message after aborted is a violation", func(t *testing.T) {
		dir := fakeWorker(t, `ready();
let seen = 0;
process.stdin.on("data", (chunk) => {
  for (const line of String(chunk).split("\n").filter(Boolean)) {
    if (++seen === 2 && JSON.parse(line).type === "abort") {
      send('{"v":1,"type":"aborted"}');
      send('{"v":1,"type":"reserve","ref":1,"provider":"faux","model_id":"faux-1"}');
    }
  }
});
hang();
`)
		worker := openWorker(t, newTestSupervisor(t, Options{WorkerDir: dir}), testInvocation())
		if err := worker.Abort(t.Context(), 10*time.Second); err != nil {
			t.Fatalf("Abort: %v", err)
		}
		exit := waitExit(t, worker, 10*time.Second)
		if exit.Violation == nil || exit.Violation.Kind != ViolationUnexpected || !exit.Aborted || len(exit.Calls) != 0 {
			t.Fatalf("exit = %+v, want aborted, then the reserve refused as %s", exit, ViolationUnexpected)
		}
	})

	t.Run("start, Attached and gates of a worker that ended", func(t *testing.T) {
		dir := fakeWorker(t, "ready();\nhang();\n")
		worker := openWorker(t, newTestSupervisor(t, Options{WorkerDir: dir}), testInvocation())
		worker.Terminate()
		if err := worker.Start(t.Context()); err == nil {
			t.Error("Start on an ended worker succeeded")
		}
		if _, err := worker.Attached(t.Context()); err == nil {
			t.Error("Attached on an ended worker succeeded")
		}
		if err := worker.openGate("after_run"); err == nil {
			t.Error("a production worker accepted a q_gate")
		}
	})
}

// pidGuardHelperVariable makes the test binary the pid-guard helper (TestMain).
const pidGuardHelperVariable = "GRANJA_PIWORKER_TEST_PID_GUARD"

// TestPiDurablePIDGuard: a Worker without a process (pid 0) never signals a
// process group: kill(-0) would name the caller's own. The check runs in a
// helper process in its own process group, so a missing guard kills only the
// helper.
func TestPiDurablePIDGuard(t *testing.T) {
	helper := exec.Command(os.Args[0], "-test.run=^$")
	helper.Env = append(os.Environ(), pidGuardHelperVariable+"=1")
	helper.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	output, err := helper.Output()
	if err != nil || string(output) != "alive kill=indeterminate endGroup=indeterminate\n" {
		t.Fatalf("helper: %q, %v; want it alive with both verdicts indeterminate", output, err)
	}
}
