package main

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"granja/internal/repository"
)

func TestConsoleFixturePath(t *testing.T) {
	path := filepath.Join(t.TempDir(), "server.db")
	t.Setenv("GRANJA_DB_PATH", path)
	for _, args := range [][]string{nil, {"seed"}, {"advance"}, {"seed", ""}, {"other", path}, {"advance", path}, {"seed", "file:" + path + "?mode=rwc"}, {"seed", path, "extra"}} {
		if run(args, io.Discard) == nil {
			t.Fatalf("accepted %q", args)
		}
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("created server database: %v", err)
	}
	if err := os.WriteFile(path, []byte("existing"), 0600); err != nil {
		t.Fatal(err)
	}
	if run([]string{"seed", path}, io.Discard) == nil {
		t.Fatal("seed accepted existing file")
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "existing" {
		t.Fatal("existing file changed")
	}
}

func TestConsoleFixture(t *testing.T) {
	t.Chdir("../..")
	path := filepath.Join(t.TempDir(), "console.db")
	var out bytes.Buffer
	if err := run([]string{"seed", path}, &out); err != nil {
		t.Fatal(err)
	}
	var ids map[string]string
	if err := json.Unmarshal(out.Bytes(), &ids); err != nil {
		t.Fatal(err)
	}
	db, err := repository.OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	console, err := repository.NewRunConsole(db)
	if err != nil {
		t.Fatal(err)
	}
	detail := func(key string) *repository.ConsoleRunDetail {
		t.Helper()
		d, err := console.RunDetail(t.Context(), ids[key])
		if err != nil {
			t.Fatalf("%s: %v", key, err)
		}
		return d
	}
	factory := func() repository.ConsoleFactoryFacts {
		t.Helper()
		v, err := console.Factory(t.Context(), time.Now)
		if err != nil {
			t.Fatal(err)
		}
		return v.Recorded
	}
	running := detail("running")
	if running.State != "running" || running.Summary != "Implementing: T2 attempt 2 of 3" ||
		len(running.Tasks) != 2 || len(running.Tasks[1].Attempts) != 2 || running.Tasks[1].Attempts[0].State != "failed" ||
		running.Usage.Accounting != "known" || *running.Usage.ModelCostUSDCents != 25 || running.Usage.ReservedModelCostUSDCents != 10 {
		t.Fatalf("retry and money: %+v", running)
	}
	for key, state := range map[string]string{"budget": "budget_exhausted", "outstanding": "failed"} {
		d := detail(key)
		if string(d.State) != state || d.Usage.Accounting != "unknown" || d.Usage.ModelCostUSDCents != nil || d.Usage.ReservedModelCostUSDCents == 0 || d.Money.RemainingUSDCents != nil {
			t.Fatalf("%s terminal accounting: %+v", key, d.Usage)
		}
	}
	for _, key := range []string{"start", "settlement"} {
		d := detail(key)
		if d.State != "blocked" || d.Stop.Code != "unsafe_recovery" || d.StopCause == nil {
			t.Fatalf("%s: %+v", key, d.Stop)
		}
		e := d.StopCause.Effect
		if key == "start" && (e == nil || e.Kind != "start" || e.State != "unknown") {
			t.Fatalf("start cause: %+v", e)
		}
		if key == "settlement" && (e != nil || d.Usage.Accounting != "unknown") {
			t.Fatalf("settlement cause: %+v", e)
		}
	}
	done := detail("tasks_done")
	if done.State != "running" || len(done.Tasks) != 2 || done.Tasks[0].State != "done" || done.Tasks[1].State != "done" || done.Delivery != nil {
		t.Fatalf("done without PR: %+v", done)
	}
	proof := detail("proof")
	var proofs []repository.ConsoleEvidence
	for _, e := range proof.Evidence {
		if e.Purpose == "final_proof" {
			proofs = append(proofs, e)
		}
	}
	if len(proofs) != 3 || proofs[0].Result != "pass" || proofs[2].Result != "pass" ||
		*proofs[0].CandidateHead != *proof.Target.CandidateHead || *proofs[2].CandidateHead == *proof.Target.CandidateHead ||
		proof.Requirements.Proof == nil || proof.Requirements.Proof.EvidenceID != proofs[1].ID {
		t.Fatalf("proof order: %+v", proofs)
	}
	outcomes := map[string]string{}
	for _, item := range proof.Requirements.Items {
		outcomes[item.TargetID] = string(item.Outcome)
		if item.TargetID == "S1" && (item.Gap == nil || *item.Gap != "no evidence recorded") {
			t.Fatalf("S1 gap: %+v", item)
		}
	}
	if outcomes["D1"] != "verified" || outcomes["D2"] != "mismatch" || outcomes["S1"] != "not_verified" {
		t.Fatalf("proof items: %v", outcomes)
	}
	for _, i := range []int{0, 2} {
		var verified int
		if err := db.QueryRow(`SELECT count(*) FROM implementation_evidence_items WHERE evidence_id=? AND outcome='verified'`, proofs[i].ID).Scan(&verified); err != nil || verified != 7 {
			t.Fatalf("passing proof %d: %d verified, %v", i, verified, err)
		}
	}
	before := factory()
	if len(before.Queue.Runs) != 1 || before.Queue.Runs[0].RunID != ids["queued"] ||
		len(before.Queue.Invocations) != 1 || before.Queue.Invocations[0].RunID != ids["waiting"] {
		t.Fatalf("queue should contain only waiting work: %+v", before.Queue)
	}
	if before.HeldSlots != 4 || len(before.Agents) != 4 || before.Spend.Total.ModelCostUSDCents != 25 || before.Spend.Total.UnknownAccountingRuns != 3 {
		t.Fatalf("factory: %+v", before)
	}
	var settlementAbort, dispatched bool
	for _, n := range before.NeedsAttention {
		if n.Reason == "abort_not_confirmed_gone" {
			if n.RunID == ids["settlement"] && n.Effect.State == "intended" {
				settlementAbort = true
			}
			if n.RunID == ids["shutdown"] && n.Effect.State == "dispatched" {
				dispatched = true
			}
		}
	}
	if !settlementAbort || !dispatched {
		t.Fatalf("abort rows: %+v", before.NeedsAttention)
	}
	stopped := detail("shutdown")
	if err := run([]string{"advance", path}, io.Discard); err != nil {
		t.Fatal(err)
	}
	after := factory()
	if after.HeldSlots != before.HeldSlots-1 || len(after.Agents) != 3 || len(after.NeedsAttention) != len(before.NeedsAttention)-1 {
		t.Fatalf("slot not released: %+v", after)
	}
	for _, row := range after.Agents {
		if row.RunID == stopped.RunID {
			t.Fatal("shutdown still holds slot")
		}
	}
	for _, row := range after.NeedsAttention {
		if row.RunID == stopped.RunID {
			t.Fatal("shutdown still needs attention")
		}
	}
	advanced := detail("shutdown")
	if advanced.Version != stopped.Version || !reflect.DeepEqual(stopped.Timeline, advanced.Timeline) || advanced.Invocations[0].Effects[1].State != "succeeded" {
		t.Fatalf("shutdown changed control or missed gone: %+v", advanced)
	}
	t.Logf("held %d -> %d; attention %d -> %d; shutdown version %d -> %d", before.HeldSlots, after.HeldSlots, len(before.NeedsAttention), len(after.NeedsAttention), stopped.Version, advanced.Version)
	if run([]string{"advance", path}, io.Discard) == nil || !reflect.DeepEqual(factory(), after) {
		t.Fatal("second advance accepted or changed facts")
	}
}

// seed holds the four invocation trace states (console plan Verification →
// Screens): the running run's failed first attempt has an accepted summary whose
// bytes are a TS1 shared fixture and its second attempt's claim is active with
// no summary; the settlement run's revoked planner invocation has a rejected
// oversized summary; the shutdown run's revoked planner invocation has none.
func TestConsoleFixtureTraceStates(t *testing.T) {
	t.Chdir("../..")
	path := filepath.Join(t.TempDir(), "console.db")
	var out bytes.Buffer
	if err := run([]string{"seed", path}, &out); err != nil {
		t.Fatal(err)
	}
	var ids map[string]string
	if err := json.Unmarshal(out.Bytes(), &ids); err != nil {
		t.Fatal(err)
	}
	fixture, err := os.ReadFile(traceFixture)
	if err != nil {
		t.Fatal(err)
	}
	db, err := repository.OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	console, err := repository.NewRunConsole(db)
	if err != nil {
		t.Fatal(err)
	}
	type state struct {
		run         string
		invocation  int
		claim       string
		trace       repository.ConsoleTrace
		withSummary bool
	}
	for name, want := range map[string]state{
		"accepted": {"running", 0, "ended", repository.ConsoleTrace{Status: repository.TraceAccepted}, true},
		"awaiting": {"running", 1, "active", repository.ConsoleTrace{Status: repository.TraceAwaiting}, false},
		"rejected": {"settlement", 0, "revoked", repository.ConsoleTrace{Status: repository.TraceRejected, Reason: "oversized"}, false},
		"none":     {"shutdown", 0, "revoked", repository.ConsoleTrace{Status: repository.TraceNone}, false},
	} {
		detail, err := console.RunDetail(t.Context(), ids[want.run])
		if err != nil {
			t.Fatal(err)
		}
		invocation := detail.Invocations[want.invocation]
		if len(invocation.Claims) != 1 || string(invocation.Claims[0].State) != want.claim || invocation.Trace != want.trace {
			t.Fatalf("%s: %s invocation %+v", name, want.run, invocation)
		}
		read, err := console.Invocation(t.Context(), ids[want.run], invocation.ID)
		if err != nil {
			t.Fatal(err)
		}
		if read.Invocation.Trace != want.trace || bytes.Equal(read.Summary, fixture) != want.withSummary || (!want.withSummary && read.Summary != nil) {
			t.Fatalf("%s: endpoint read %s with %d summary bytes", name, read.Invocation.Trace.Status, len(read.Summary))
		}
	}
	for _, key := range []string{"start", "waiting"} {
		detail, err := console.RunDetail(t.Context(), ids[key])
		if err != nil {
			t.Fatal(err)
		}
		if trace := detail.Invocations[0].Trace; trace.Status != repository.TraceNone {
			t.Fatalf("%s: %+v", key, trace)
		}
	}
}
