package dispatch

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	"granja/internal/connector"
	"granja/internal/connector/connectortest"
	"granja/internal/observation"
	"granja/internal/repository"
)

func workerMessages(t *testing.T) (connector.AgentMessage, connector.AgentMessage) {
	t.Helper()
	data, err := os.ReadFile("testdata/worker-messages.json")
	if err != nil {
		t.Fatal(err)
	}
	var messages []struct {
		EventID string          `json:"event_id"`
		Payload json.RawMessage `json:"payload"`
	}
	if err := json.Unmarshal(data, &messages); err != nil || len(messages) != 2 {
		t.Fatalf("worker messages: %v (%d)", err, len(messages))
	}
	return connector.AgentMessage{EventID: messages[0].EventID, Payload: messages[0].Payload}, connector.AgentMessage{EventID: messages[1].EventID, Payload: messages[1].Payload}
}

func (f *fixture) traceOptions(o *Options) {
	o.TraceIngest = observation.TraceIngest(f.control.RecordTraceSummary)
}

func (f *fixture) traceCount() int {
	f.t.Helper()
	var n int
	if err := f.db.QueryRow(`SELECT count(*) FROM implementation_trace_summaries`).Scan(&n); err != nil {
		f.t.Fatal(err)
	}
	return n
}

func (f *fixture) failTraces() {
	f.trigger("fail_trace", `BEFORE INSERT ON implementation_trace_summaries BEGIN SELECT RAISE(ABORT,'fixture storage failure'); END`)
}

func (f *fixture) requireSummary(runID, id string, payload []byte, reason string) []byte {
	f.t.Helper()
	requireEqual(f.t, "one decision", f.traceCount(), 1)
	var status, gotReason, digest string
	var raw []byte
	var epoch int64
	if err := f.db.QueryRow(`SELECT status,coalesce(reason,''),content_sha256,summary,claim_epoch FROM implementation_trace_summaries WHERE run_id=? AND invocation_id=?`, runID, id).Scan(&status, &gotReason, &digest, &raw, &epoch); err != nil {
		f.t.Fatal(err)
	}
	requireEqual(f.t, "original epoch", epoch, int64(1))
	requireEqual(f.t, "raw digest", digest, sha256Hex(string(payload)))
	requireEqual(f.t, "reason", gotReason, reason)
	if reason != "" {
		requireEqual(f.t, "status", status, "rejected")
		if raw != nil {
			f.t.Fatal("rejected summary retained")
		}
	} else {
		requireEqual(f.t, "status", status, "accepted")
		if !bytes.Equal(raw, payload) {
			f.t.Fatal("worker bytes changed")
		}
	}
	return raw
}

func TestTraceSummaryRelayBytes(t *testing.T) {
	f := newFixture(t)
	d := f.dispatcher(1, nil, f.traceOptions)
	r, id, _ := f.startedImplementer("", connectortest.Script{}, d)
	summary, _ := workerMessages(t)
	// ScriptManifest compacts JSON, so exercise deliver directly for whitespace.
	summary.Payload = append([]byte(" \n"), summary.Payload...)
	var report Report
	if !d.deliver(ctx(t), d.ownClaims()[0], summary, &report) {
		t.Fatal("trace blocked delivery")
	}
	f.requireSummary(r.id, id, summary.Payload, "")
}

func TestTraceSummaryWorkerFigures(t *testing.T) {
	summary, c5 := workerMessages(t)
	f := newFixture(t)
	d := f.dispatcher(1, nil, f.traceOptions)
	r, id, op := f.startedImplementer("", connectortest.Script{Messages: []connector.AgentMessage{summary, c5}}, d)
	if err := f.backend.RunToExit(op); err != nil {
		t.Fatal(err)
	}
	requireEqual(t, "worker", cleanTick(t, d).Traces, TraceCounts{Accepted: 1})
	requireEqual(t, "C5", f.events(r.id), []string{"invocation:" + id + " " + c5.EventID + " report_attempt"})
	stored, err := observation.DecodeTraceSummary(f.requireSummary(r.id, id, summary.Payload, ""))
	if err != nil {
		t.Fatal(err)
	}
	figures, err := observation.InvocationFigures(stored)
	retries := int64(2)
	success := observation.ToolFigures{Calls: 1, ByOutcome: map[observation.ToolOutcome]int64{"success": 1}}
	want := observation.Figures{Models: []string{"faux-1"}, Calls: 6, InputTokens: 62, OutputTokens: 21, Retries: &retries, Tools: map[string]observation.ToolFigures{"echo": success, "commit": success}}
	if err != nil || !reflect.DeepEqual(figures, want) {
		t.Fatalf("worker figures: %+v %v", figures, err)
	}
}

// Compare every column, including version links and timestamps. Independent
// fixtures mint different UUIDs; number them by first occurrence across tables
// so references (including transition evidence arrays) must still agree.
func (f *fixture) controlRows() string {
	f.t.Helper()
	var snapshot strings.Builder
	for _, table := range []string{"transitions", "attempts", "spend", "claims", "evidence"} {
		rows, err := f.db.Query(`SELECT * FROM implementation_` + table + ` ORDER BY rowid`)
		if err != nil {
			f.t.Fatal(err)
		}
		columns, err := rows.Columns()
		if err != nil {
			f.t.Fatal(err)
		}
		values := make([]any, len(columns))
		dest := make([]any, len(columns))
		for i := range values {
			dest[i] = &values[i]
		}
		for rows.Next() {
			if err := rows.Scan(dest...); err != nil {
				f.t.Fatal(err)
			}
			fmt.Fprintf(&snapshot, "%s %#v\n", table, values)
		}
		if err := rows.Err(); err != nil {
			f.t.Fatal(err)
		}
		rows.Close()
	}
	ids := map[string]string{}
	uuid := regexp.MustCompile(`[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}`)
	return uuid.ReplaceAllStringFunc(snapshot.String(), func(id string) string {
		if ids[id] == "" {
			ids[id] = fmt.Sprintf("id%d", len(ids))
		}
		return ids[id]
	})
}

func (f *fixture) charge(runID, id string) {
	f.t.Helper()
	_, err := f.control.Call(ctx(f.t), runID, repository.PaidCall{InvocationID: id, ClaimEpoch: 1, CallID: "call-0001", MaxCents: 10}, func(context.Context) (repository.ProviderUsage, error) {
		return repository.ProviderUsage{Known: true, Cents: 3}, nil
	})
	if err != nil {
		f.t.Fatal(err)
	}
}

func TestTraceSummaryControlInvariant(t *testing.T) {
	summary, c5 := workerMessages(t)
	valid := string(summary.Payload)
	runScript := func(t *testing.T, mode, payload, reason string) string {
		f := newFixture(t)
		tune := func(o *Options) {
			if mode != "absent" {
				f.traceOptions(o)
			}
		}
		if mode == "storage failure" {
			f.failTraces()
		}
		first := connector.AgentMessage{EventID: "not-an-identity", Payload: json.RawMessage(payload)}
		other := connector.AgentMessage{EventID: "other", Payload: json.RawMessage(`{"command":"trace_summary"}`)}
		d := f.dispatcher(1, nil, tune)
		r, id, op := f.startedImplementer("", connectortest.Script{Messages: []connector.AgentMessage{first, first, other, c5, evidenceMessage("check", "U1")}}, d)
		f.charge(r.id, id)
		if err := f.backend.Advance(op); err != nil {
			t.Fatal(err)
		}
		before := cleanTick(t, d)
		f.clock.Advance(lease + time.Second)
		if err := f.backend.RunToExit(op); err != nil {
			t.Fatal(err)
		}
		after := cleanTick(t, f.dispatcher(1, nil, tune))
		requireEqual(t, "delivery rejections", len(before.Rejected)+len(after.Rejected), 0)
		requireEqual(t, "takeover", f.claimStates(r.id), []string{id + " 1 revoked/taken_over", id + " 2 ended/process_ended"})
		requireEqual(t, "attempt", f.attempts(r.id, "U1"), []string{"1 reported"})
		requireEqual(t, "spend", f.spend(r.id), []string{"call-0001 settled_known"})
		requireEqual(t, "events", f.events(r.id), []string{"invocation:" + id + " " + c5.EventID + " report_attempt", "invocation:" + id + " check record_evidence"})
		var initial, replay TraceCounts
		switch mode {
		case "absent":
			requireEqual(t, "absent", f.traceCount(), 0)
		case "storage failure":
			initial.Errors = 1
			replay.Errors = 3
			requireEqual(t, "failed", f.traceCount(), 0)
		default:
			if reason == "" {
				initial.Accepted = 1
			} else {
				initial.Rejected = 1
			}
			replay = TraceCounts{Replayed: 2, Conflicts: 1}
			f.requireSummary(r.id, id, first.Payload, reason)
		}
		requireEqual(t, "initial", before.Traces, initial)
		requireEqual(t, "takeover replay", after.Traces, replay)
		return f.controlRows()
	}
	baseline := runScript(t, "absent", valid, "")
	for _, tc := range []struct{ name, payload, reason string }{
		{"duplicate", valid, ""},
		{"storage failure", valid, ""},
		{"malformed", `{"command":"trace_summary","granja.trace.schema":"1","report":42}`, "malformed"},
		{"identity", strings.Replace(valid, `{`, `{"granja.run_id":"forged","granja.invocation_id":"forged",`, 1), "malformed"},
		{"oversized", strings.Replace(valid, "faux-1", strings.Repeat("x", observation.MaxTraceSummaryBytes), 1), "oversized"},
		{"unknown schema", strings.Replace(valid, `"1"`, `"2"`, 1), "unknown_schema"},
		{"free text", strings.Replace(valid, "faux-1", "not a model", 1), "free_text"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requireEqual(t, "control rows", runScript(t, tc.name, tc.payload, tc.reason), baseline)
		})
	}
}

func TestTraceSummaryRelayBound(t *testing.T) {
	summary, c5 := workerMessages(t)
	extra := connector.AgentMessage{EventID: "extra", Payload: json.RawMessage(`{"command":"trace_summary"}`)}
	for _, tc := range []struct {
		name          string
		first, second TraceCounts
		rows          int
	}{
		{"absent", TraceCounts{}, TraceCounts{}, 0},
		{"enabled", TraceCounts{Accepted: 1, Replayed: 1}, TraceCounts{Conflicts: 1}, 1},
		{"storage failure", TraceCounts{Errors: 2}, TraceCounts{Errors: 1}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			if tc.name == "storage failure" {
				f.failTraces()
			}
			// Each trace slot pays for one repository write, including on error.
			writes := 0
			d := f.dispatcher(1, nil, func(o *Options) {
				o.RelayBatch = 2
				if tc.name != "absent" {
					o.TraceIngest = observation.TraceIngest(func(ctx context.Context, claim repository.ClaimFence, record repository.TraceSummaryRecord) (repository.TraceWriteOutcome, error) {
						writes++
						return f.control.RecordTraceSummary(ctx, claim, record)
					})
				}
			})
			r, id, op := f.startedImplementer("", connectortest.Script{Messages: []connector.AgentMessage{summary, summary, extra, c5}}, d)
			if err := f.backend.RunToExit(op); err != nil {
				t.Fatal(err)
			}
			// Three trace slots before C5: at batch two it must commit on relay tick two, even if every write fails.
			first := cleanTick(t, d)
			requireEqual(t, "tick one", f.events(r.id), []string{})
			firstWrites := writes
			second := cleanTick(t, d)
			requireEqual(t, "tick two", f.events(r.id), []string{"invocation:" + id + " " + c5.EventID + " report_attempt"})
			if tc.name != "absent" {
				requireEqual(t, "writes per batch", []int{firstWrites, writes - firstWrites}, []int{2, 1})
			}
			requireEqual(t, "first batch", first.Traces, tc.first)
			requireEqual(t, "second batch", second.Traces, tc.second)
			requireEqual(t, "delivery rejections", len(first.Rejected)+len(second.Rejected), 0)
			requireEqual(t, "rows", f.traceCount(), tc.rows)
		})
	}
}
