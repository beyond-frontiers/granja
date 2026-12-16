package piworker

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"granja/internal/observation"
)

func workCheckout(t *testing.T) (string, func(...string) string) {
	t.Helper()
	dir := t.TempDir()
	home := t.TempDir()
	git := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + home, "GIT_CONFIG_NOSYSTEM=1", "GIT_AUTHOR_DATE=2026-12-01T00:00:00+00:00", "GIT_COMMITTER_DATE=2026-12-01T00:00:00+00:00"}
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %s %v", args, out, err)
		}
		return strings.TrimSpace(string(out))
	}
	git("init", "--object-format=sha1", "-b", "work")
	git("-c", "user.name=Qualification", "-c", "user.email=test@granja.invalid", "commit", "--allow-empty", "-m", "base")
	return dir, git
}

// A reporting manifest runs through the same real Harness and ledger as the
// recovery tests. Wait for EOF, never send close to make a report finish.
func runReport(t *testing.T, responses []json.RawMessage, held bool) (Exit, string, scenarioTranscript) {
	t.Helper()
	requireWorkerToolchain(t)
	dir, git := workCheckout(t)
	base := git("rev-parse", "refs/heads/work")
	f := newMeterFixture(t)
	runID := f.planningRun(true)
	log, arrival := f.recordArrivals(runID, nil)
	seq := 0
	supervisor := f.meteredSupervisor(t, runtimeRoot(t), arrival, func(o *Options) { o.NewCallID = func() string { seq++; return fmt.Sprintf("call-%04d", seq) } })
	scratch := t.TempDir()
	raw := durableManifest(t, fauxPriced, "faux-1", durableScenario{
		Scratch: scratch, KeepRecentTokens: 10, Responses: responses, AfterRunLatch: held,
		Checkout: dir, InputCommit: base, BlockTool: "effect",
	})
	w := openWorker(t, supervisor, meterInvocation(runID, raw))
	requireAttached(t, w)
	if held {
		phases := waitPhase(t, w, "answered")
		if phases[0].AfterRunPending != 1 || len(w.exitSoFar().Messages) != 0 {
			t.Fatalf("while held: %+v", w.exitSoFar())
		}
		// HEAD no longer identifies the candidate. Neither does the model's answer.
		git("checkout", "--detach", base)
		if err := w.openGate("after_run"); err != nil {
			t.Fatal(err)
		}
	}
	exit := waitExit(t, w, 20*time.Second)
	requireCleanExit(t, exit)
	requireGranted(t, exit.Calls, len(responses))
	seen := log.list()
	if len(seen) != len(responses) {
		t.Fatalf("arrivals %+v", seen)
	}
	requireReservedAtArrival(t, seen)
	if len(exit.Phases) != 2 || exit.Phases[1].State != "idle" {
		t.Fatalf("phases %+v", exit.Phases)
	}
	transcript := readTranscript(t, scratch)
	if held && !slices.Contains(transcript.Entries, "granja.qualification.after-run") {
		t.Fatal("missing retained result")
	}
	return exit, git("rev-parse", "refs/heads/work"), transcript
}

const modelClaim = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

func commitRequest() json.RawMessage {
	return billedToolCall("commit-1", "commit", `{"path":"file","content":"candidate","message":"candidate"}`, "0.02")
}

func TestPiDurableMessages(t *testing.T) {
	exit, tip, transcript := runReport(t, []json.RawMessage{
		rawResponse(billedFailure("0.01")),
		billedToolCall("echo-1", "echo", `{"text":"`+strings.Repeat("context ", 60)+`"}`, "0.02"),
		billedOverflow("0.03"),
		billedText("summary", "0.04"),
		commitRequest(), // same task and attempt as the overflow
		rawResponse(`{"text":"` + modelClaim + `","usage":{"input":7,"cache_read":2,"cache_write":3,"output":6,"cost_total":0.06,"total_from_provider":true}}`),
	}, true)
	if !slices.Contains(transcript.Entries, "pi.compaction") {
		t.Fatal("no compaction")
	}
	m := exit.Messages
	if len(m) != 2 || m[0].EventID != "trace_summary:"+testInvocationID || m[1].EventID != "report_attempt:"+testInvocationID {
		t.Fatalf("want only summary then C5; got %+v", m)
	}
	want := `{"command":"report_attempt","report":{"attempt_id":"` + testInvocationID + `","candidate_commit":"` + tip + `"}}`
	if tip == modelClaim || string(m[1].Payload) != want {
		t.Fatalf("want work tip %s, got %s", tip, m[1].Payload)
	}
	s, err := observation.DecodeTraceSummary(m[0].Payload)
	if err != nil {
		t.Fatal(err)
	}
	figs, err := observation.InvocationFigures(s)
	retries := int64(2)
	ok := observation.ToolFigures{Calls: 1, ByOutcome: map[observation.ToolOutcome]int64{"success": 1}}
	expected := observation.Figures{Models: []string{"faux-1"}, Calls: 6, InputTokens: 62, OutputTokens: 21, Retries: &retries, Tools: map[string]observation.ToolFigures{"echo": ok, "commit": ok}}
	if err != nil || !reflect.DeepEqual(figs, expected) {
		t.Errorf("figures %+v %v; payload %s", figs, err, m[0].Payload)
	}
	if len(s.Calls) != 6 {
		t.Fatalf("calls %+v", s.Calls)
	}
	costs := []float64{.01, .02, .03, .04, .02, .06}
	categories := []string{"provider_error", "", "provider_error", "", "", ""}
	for i, retry := range []bool{false, true, false, false, true, false} {
		c := s.Calls[i]
		if c.Retry == nil || *c.Retry != retry || c.CallID != exit.Calls[i].CallID || c.Provider != "faux" ||
			c.CostSource != "provider" || c.CostUSD == nil || *c.CostUSD != costs[i] || c.ErrorType != categories[i] {
			t.Errorf("call %d want retry %v: %s", i, retry, m[0].Payload)
		}
	}
	// Preserve the worker's payload bytes, not the serialization of a decoded record.
	data := []byte(fmt.Sprintf("[{\"event_id\":%q,\"payload\":%s},{\"event_id\":%q,\"payload\":%s}]\n", m[0].EventID, m[0].Payload, m[1].EventID, m[1].Payload))
	if dir := os.Getenv(goldenCaptureVariable); dir != "" {
		if err := os.WriteFile(filepath.Join(dir, "worker-messages.json"), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	golden, err := os.ReadFile("../dispatch/testdata/worker-messages.json")
	if err != nil || !bytes.Equal(data, golden) {
		t.Fatalf("live != golden: %v\n%s", err, data)
	}
}

func TestPiDurableUnchangedWork(t *testing.T) {
	exit, _, transcript := runReport(t, []json.RawMessage{
		billedToolCall("bad|id", "echo", `{}`, "0.01"),
		billedToolCall("blocked-1", "effect", `{"text":"blocked by policy"}`, "0.02"),
		billedText(modelClaim, "0.01"),
	}, false)
	if len(transcript.ToolResults) != 2 || !slices.Contains(transcript.ToolResults[0].Codes, "invalid_arguments") || !slices.Contains(transcript.ToolResults[1].Codes, "blocked") {
		t.Fatalf("diagnostics %+v", transcript.ToolResults)
	}
	if len(exit.Messages) != 1 || exit.Messages[0].EventID != "trace_summary:"+testInvocationID {
		t.Fatalf("unchanged work must report only trace: %+v", exit.Messages)
	}
	s, err := observation.DecodeTraceSummary(exit.Messages[0].Payload)
	if err != nil {
		t.Fatal(err)
	}
	if len(s.Tools) != 2 || s.Tools[0].Outcome != "error" || s.Tools[0].ToolCallID != "" || s.Tools[1].Outcome != "error" || s.Tools[1].Name != "effect" {
		t.Fatalf("tools %+v", s.Tools)
	}
}

func TestPiDurableMissingUsage(t *testing.T) {
	exit, tip, _ := runReport(t, []json.RawMessage{commitRequest(), rawResponse(`{"missing_usage":true}`)}, false)
	if exit.Calls[1].Usage.Known || len(exit.Messages) != 1 || exit.Messages[0].EventID != "report_attempt:"+testInvocationID || !bytes.Contains(exit.Messages[0].Payload, []byte(tip)) {
		t.Fatalf("want unknown and C5 only: %+v", exit)
	}
}
