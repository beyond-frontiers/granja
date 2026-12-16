package piworker

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"granja/internal/implementation"
	"granja/internal/repository"
)

// The money boundary at the Models level (TASK-009 slice 009c, proposal §7):
// the qualification worker (worker/src/qualification.ts) drives pi-ai's
// Models through meteredProvider over the test-only billedFaux, and the
// supervisor meters every reserve through repository.RunControlRepository.Call
// on a real database. Assertions read that database with plain SQL on their
// own handle, so a row they see was committed.

// meterFixture is a run control database with every migration, a published
// profile and runs admitted through the repository's commands (as
// internal/dispatch's fixture builds them).
type meterFixture struct {
	t        *testing.T
	path     string
	db       *sql.DB // the test's independent reads
	clock    *meterClock
	control  *repository.RunControlRepository // the fixture's own commands
	profiles *repository.FactoryProfileRepository
	runs     int
}

type meterClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *meterClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *meterClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// meterRequest is an admission request: a brief with one check, the run limit
// ModelCostUSDCents 100.
const meterRequest = `{"api_version":"granja/v1","target":{"project_id":"project"},"input":{"kind":"brief","brief":{"goal":"Add a health endpoint",
"scope":[{"id":"S1","text":"Add GET /healthz"}],"constraints":[],"decisions":[],
"acceptance":[{"id":"AC1","scope_ids":["S1"],"decision_ids":[],"constraint_ids":[],"given":"A client","when":"It requests /healthz","then":"Health returns 200","verification":"api"}],
"checks":[{"id":"C1","command":"go test ./...","cwd":".","source":{"path":"go.mod"},"timeout_seconds":60,"acceptance_ids":["AC1"]}]}}}`

const meterBaseCommit = "0123456789abcdef0123456789abcdef01234567"

func newMeterFixture(t *testing.T) *meterFixture {
	t.Helper()
	f := &meterFixture{t: t, path: filepath.Join(t.TempDir(), "runs.db"), clock: &meterClock{now: time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)}}
	f.db = f.open(true)
	profiles, err := repository.NewFactoryProfileRepository(f.open(false), map[string]repository.ProjectProfiles{
		"project": {DefaultProfileID: "fixture", Revisions: map[string]string{"fixture": "revision-1"}}})
	if err != nil {
		t.Fatal(err)
	}
	limits := implementation.ResolvedLimits{MaxPlanningAttempts: 5, MaxTaskAttempts: 3, ImplementationTimeoutSeconds: 600,
		EvaluationTimeoutSeconds: 600, RunTimeoutSeconds: 3600, ModelCostUSDCents: 100, CITimeoutSeconds: 60}
	if err := profiles.Publish(meterContext(t), repository.AdmissionPolicy{ProfileID: "fixture", Revision: "revision-1",
		Snapshot: json.RawMessage(`{"roles":{"planner":"<offline-fixture>"}}`), Defaults: limits, Ceilings: limits}); err != nil {
		t.Fatal(err)
	}
	f.profiles = profiles
	f.control = f.repo()
	return f
}

func meterContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func (f *meterFixture) open(migrate bool) *sql.DB {
	f.t.Helper()
	db, err := repository.OpenSQLite(f.path)
	if err != nil {
		f.t.Fatal(err)
	}
	f.t.Cleanup(func() { _ = db.Close() })
	if migrate {
		if err := repository.RunMigrations(context.Background(), db, "../../migrations"); err != nil {
			f.t.Fatal(err)
		}
	}
	return db
}

// repo is a run control repository on a new database handle: the supervisor's
// meter gets its own.
func (f *meterFixture) repo() *repository.RunControlRepository {
	f.t.Helper()
	repo, err := repository.NewRunControlRepository(f.open(false), f.clock.Now)
	if err != nil {
		f.t.Fatal(err)
	}
	return repo
}

// planningRun admits a run, moves it to running/planning and, when begin is
// set, begins the planning invocation testInvocationID. It returns the run ID.
func (f *meterFixture) planningRun(begin bool) string {
	f.t.Helper()
	f.runs++
	admission, err := f.profiles.Admit(meterContext(f.t), "caller", fmt.Sprintf("run-%d", f.runs), []byte(meterRequest), f.clock.Now())
	if err != nil {
		f.t.Fatal(err)
	}
	runID := admission.Receipt.RunID
	control, err := f.control.Start(meterContext(f.t), runID, 1)
	if err != nil {
		f.t.Fatal(err)
	}
	if control, err = f.control.RecordPreparation(meterContext(f.t), runID, control.Version, meterBaseCommit); err != nil {
		f.t.Fatal(err)
	}
	if begin {
		if _, _, err := f.control.BeginInvocation(meterContext(f.t), runID, control.Version,
			repository.InvocationRequest{ID: testInvocationID, Kind: repository.InvocationPlanning}); err != nil {
			f.t.Fatal(err)
		}
	}
	return runID
}

// spendRow is a row of implementation_spend read with plain SQL.
type spendRow struct {
	CallID        string
	ReservedCents int64
	State         string
	ObservedCents sql.NullInt64
}

func (f *meterFixture) spend(runID string) []spendRow {
	f.t.Helper()
	rows, err := f.db.QueryContext(meterContext(f.t), `SELECT call_id, reserved_cents, state, observed_cents FROM implementation_spend
		WHERE run_id = ? AND invocation_id = ? ORDER BY reserved_version`, runID, testInvocationID)
	if err != nil {
		f.t.Fatal(err)
	}
	defer rows.Close()
	var out []spendRow
	for rows.Next() {
		var row spendRow
		if err := rows.Scan(&row.CallID, &row.ReservedCents, &row.State, &row.ObservedCents); err != nil {
			f.t.Fatal(err)
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		f.t.Fatal(err)
	}
	return out
}

func (f *meterFixture) spendOf(runID, callID string) []spendRow {
	f.t.Helper()
	return slices.DeleteFunc(f.spend(runID), func(row spendRow) bool { return row.CallID != callID })
}

// runState is "state/phase", plus "/stop_code" once the run stopped.
func (f *meterFixture) runState(runID string) string {
	f.t.Helper()
	var state, phase string
	var stop sql.NullString
	if err := f.db.QueryRowContext(meterContext(f.t), `SELECT state, phase, stop_code FROM implementation_run_control WHERE run_id = ?`,
		runID).Scan(&state, &phase, &stop); err != nil {
		f.t.Fatal(err)
	}
	if stop.Valid {
		return state + "/" + phase + "/" + stop.String
	}
	return state + "/" + phase
}

// claim takes the invocation's claim with a 30 s lease: epoch 1.
func (f *meterFixture) claim(runID string, manifest []byte) {
	f.t.Helper()
	if _, _, err := f.control.Claim(meterContext(f.t), runID, repository.ClaimRequest{InvocationID: testInvocationID, Owner: "owner-1",
		Capacity: 1, Connector: "connector-a", WorkspaceRef: "workspace/1", ManifestSHA256: sha256Hex(manifest), Lease: 30 * time.Second}); err != nil {
		f.t.Fatal(err)
	}
}

// pricedModel is one entry of the manifest's model price table.
type pricedModel struct {
	Provider string `json:"provider"`
	ModelID  string `json:"model_id"`
	MaxCents int64  `json:"max_cents"`
}

var fauxPriced = []pricedModel{{Provider: "faux", ModelID: "faux-1", MaxCents: 5}}

// qualificationManifest is a dispatch manifest with the model price table Go
// composed and the qualification worker's script (each step a JSON object;
// see worker/src/qualification.ts).
func qualificationManifest(t *testing.T, models []pricedModel, steps ...string) []byte {
	t.Helper()
	manifest := fmt.Sprintf(`{"schema":"granja.dispatch-manifest/v1","models":%s,"qualification":{"steps":[%s]}}`,
		mustJSON(t, models), strings.Join(steps, ","))
	if !json.Valid([]byte(manifest)) {
		t.Fatalf("invalid manifest %s", manifest)
	}
	return []byte(manifest)
}

func mustJSON(t *testing.T, value any) string {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return string(encoded)
}

// Scripted faux responses (worker/src/billed-faux.ts): usage in dollars, as a
// provider reports it.
func billed(dollars string) string {
	return `{"usage":{"input":10,"output":5,"cache_read":0,"cache_write":0,"cost_total":` + dollars + `,"total_from_provider":true}}`
}

func billedFailure(dollars string) string {
	return `{"error":"overloaded (scripted billed failure)","usage":{"input":10,"output":0,"cache_read":0,"cache_write":0,"cost_total":` +
		dollars + `,"total_from_provider":true}}`
}

func step(request string, response string) string {
	return `{"request":"` + request + `","response":` + response + `}`
}

// arrival is what the test read through its own handle when the faux provider
// announced a request (q_arrival): the spend rows of that call.
type arrival struct {
	CallID string
	Rows   []spendRow
}

type arrivals struct {
	mu   sync.Mutex
	seen []arrival
}

func (a *arrivals) list() []arrival {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.seen)
}

// recordArrivals reads the call's rows at each arrival, then lets the request
// go on unless kill says otherwise.
func (f *meterFixture) recordArrivals(runID string, kill func(int) bool) (*arrivals, func(string) bool) {
	log := &arrivals{}
	return log, func(callID string) bool {
		rows := f.spendOf(runID, callID)
		log.mu.Lock()
		log.seen = append(log.seen, arrival{CallID: callID, Rows: rows})
		count := len(log.seen)
		log.mu.Unlock()
		return kill == nil || !kill(count)
	}
}

// meteredSupervisor is a supervisor of the real worker metered by the
// fixture's database. onArrival set makes it a qualification supervisor.
func (f *meterFixture) meteredSupervisor(t *testing.T, root string, onArrival func(string) bool, tune ...func(*Options)) *Supervisor {
	t.Helper()
	opts := Options{RuntimeRoot: root, Meter: f.repo(), ClaimEpoch: 1}
	if onArrival != nil {
		opts.Qualification = &Qualification{OnArrival: onArrival}
	}
	for _, change := range tune {
		change(&opts)
	}
	return newTestSupervisor(t, opts)
}

func meterInvocation(runID string, manifest []byte) Invocation {
	return Invocation{RunID: runID, InvocationID: testInvocationID, OperationID: testOperationID, Manifest: manifest}
}

// runQualification opens the qualification worker of a run and waits for it
// to end; its script ends it with code 0.
func runQualification(t *testing.T, supervisor *Supervisor, runID string, manifest []byte) Exit {
	t.Helper()
	worker := openWorker(t, supervisor, meterInvocation(runID, manifest))
	return waitExit(t, worker, 30*time.Second)
}

func requireCleanExit(t *testing.T, exit Exit) {
	t.Helper()
	if exit.Code != 0 || exit.Violation != nil || exit.Fatal != "" || exit.Terminated {
		t.Fatalf("exit = code %d, violation %v, fatal %q, terminated %v; stderr:\n%s", exit.Code, exit.Violation, exit.Fatal, exit.Terminated, exit.Stderr)
	}
}

func requireGranted(t *testing.T, calls []ModelCall, want int) {
	t.Helper()
	if len(calls) != want {
		t.Fatalf("calls = %+v, want %d", calls, want)
	}
	for _, call := range calls {
		if call.CallID == "" || call.Deny != "" {
			t.Fatalf("call %+v was not granted", call)
		}
	}
}

func cents(value int64) sql.NullInt64 { return sql.NullInt64{Int64: value, Valid: true} }

func TestPiDurableReservedBeforeEveryRequest(t *testing.T) {
	requireWorkerToolchain(t)
	f := newMeterFixture(t)
	runID := f.planningRun(true)
	log, onArrival := f.recordArrivals(runID, nil)
	supervisor := f.meteredSupervisor(t, runtimeRoot(t), onArrival)
	manifest := qualificationManifest(t, fauxPriced,
		step("stream", billed("0.0001")),
		step("stream", billed("0.0123456")),
		step("stream", billed("0.02")),
		step("streamSimple", billed("0.03")),
		`{"request":"retry","responses":[`+billedFailure("0.0400001")+`,`+billed("0.05")+`]}`,
		step("completeSimple", billed("0.01")),
	)
	exit := runQualification(t, supervisor, runID, manifest)
	requireCleanExit(t, exit)

	// Three plain requests, one streamSimple, a billed failure and its retry
	// (Q1: one retry), and a compaction-shaped completeSimple.
	requireGranted(t, exit.Calls, 7)
	seen := log.list()
	if len(seen) != len(exit.Calls) {
		t.Fatalf("the faux saw %d requests, the supervisor granted %d", len(seen), len(exit.Calls))
	}
	for index, arrived := range seen {
		if arrived.CallID != exit.Calls[index].CallID {
			t.Errorf("arrival %d is call %s, grant %d was %s", index, arrived.CallID, index, exit.Calls[index].CallID)
		}
		if want := []spendRow{{CallID: arrived.CallID, ReservedCents: 5, State: "reserved"}}; !slices.Equal(arrived.Rows, want) {
			t.Errorf("when request %d arrived at the faux its committed rows were %+v, want %+v", index, arrived.Rows, want)
		}
	}
	want := []sql.NullInt64{cents(1), cents(2), cents(2), cents(3), cents(5), cents(5), cents(1)}
	rows := f.spend(runID)
	if len(rows) != len(want) {
		t.Fatalf("spend rows %+v, want %d", rows, len(want))
	}
	for index, row := range rows {
		if row.CallID != exit.Calls[index].CallID || row.State != "settled_known" || row.ObservedCents != want[index] {
			t.Errorf("row %d = %+v, want call %s settled_known %v", index, row, exit.Calls[index].CallID, want[index])
		}
	}
	if outcome := exit.Calls[4].Outcome; outcome != "failed" {
		t.Errorf("the billed failure settled as %q, want failed", outcome)
	}
	if got := f.runState(runID); got != "running/planning" {
		t.Errorf("run = %s, want running/planning", got)
	}
}

func TestPiDurableDenyPath(t *testing.T) {
	requireWorkerToolchain(t)

	t.Run("an unpriced model is denied and the faux never runs", func(t *testing.T) {
		f := newMeterFixture(t)
		runID := f.planningRun(true)
		log, onArrival := f.recordArrivals(runID, nil)
		supervisor := f.meteredSupervisor(t, runtimeRoot(t), onArrival)
		manifest := qualificationManifest(t, fauxPriced,
			`{"request":"stream","model":"unpriced-1","response":`+billed("0.01")+`}`,
			step("stream", billed("0.01")),
		)
		exit := runQualification(t, supervisor, runID, manifest)
		requireCleanExit(t, exit)
		if len(exit.Calls) != 2 || exit.Calls[0].Deny != "unpriced_model" || exit.Calls[0].CallID != "" || exit.Calls[1].Deny != "" {
			t.Fatalf("calls = %+v, want the unpriced one denied unpriced_model, then one granted", exit.Calls)
		}
		if seen := log.list(); len(seen) != 1 || seen[0].CallID != exit.Calls[1].CallID {
			t.Errorf("the faux saw %+v, want only the granted request", seen)
		}
		if rows := f.spend(runID); len(rows) != 1 || rows[0].CallID != exit.Calls[1].CallID {
			t.Errorf("spend rows %+v, want only the granted call's", rows)
		}
	})

	t.Run("a denied first request is not retried", func(t *testing.T) {
		f := newMeterFixture(t)
		runID := f.planningRun(true)
		log, onArrival := f.recordArrivals(runID, nil)
		supervisor := f.meteredSupervisor(t, runtimeRoot(t), onArrival)
		manifest := qualificationManifest(t, fauxPriced,
			`{"request":"retry","model":"unpriced-1","responses":[`+billed("0.01")+`,`+billed("0.01")+`]}`)
		exit := runQualification(t, supervisor, runID, manifest)
		requireCleanExit(t, exit)
		if len(exit.Calls) != 1 || exit.Calls[0].Deny != "unpriced_model" {
			t.Fatalf("calls = %+v, want exactly one reserve, denied", exit.Calls)
		}
		if len(log.list()) != 0 || len(f.spend(runID)) != 0 {
			t.Errorf("the faux saw %+v and the ledger has %+v; want nothing", log.list(), f.spend(runID))
		}
	})
}

func TestPiDurableKillDuringRequest(t *testing.T) {
	requireWorkerToolchain(t)
	f := newMeterFixture(t)
	runID := f.planningRun(true)
	root := runtimeRoot(t)
	log, onArrival := f.recordArrivals(runID, func(int) bool { return true })
	supervisor := f.meteredSupervisor(t, root, onArrival)
	manifest := qualificationManifest(t, fauxPriced, step("stream", billed("0.01")))

	killed := runQualification(t, supervisor, runID, manifest)
	if !killed.Terminated || killed.Violation != nil || killed.Group != TerminationGone {
		t.Fatalf("exit = %+v, want the worker killed at q_arrival", killed)
	}
	seen := log.list()
	if len(seen) != 1 || len(seen[0].Rows) != 1 || seen[0].Rows[0].State != "reserved" {
		t.Fatalf("arrivals = %+v, want one request with its reservation committed", seen)
	}
	requireGranted(t, killed.Calls, 1)
	if call := killed.Calls[0]; call.Outcome != "" || call.Usage.Known {
		t.Errorf("the killed request = %+v, want no settle report and unknown usage", call)
	}
	if rows := f.spend(runID); len(rows) != 1 || rows[0].State != "settled_unknown" || rows[0].ObservedCents.Valid {
		t.Fatalf("spend rows %+v, want the in-flight call settled_unknown, never 0", rows)
	}
	if got := f.runState(runID); got != "blocked/done/unsafe_recovery" {
		t.Fatalf("run = %s, want blocked/done/unsafe_recovery", got)
	}

	// A restarted worker on the same storage and invocation: its next reserve is
	// denied terminal and nothing is sent to the faux.
	restarted := runQualification(t, supervisor, runID, manifest)
	requireCleanExit(t, restarted)
	if len(restarted.Calls) != 1 || restarted.Calls[0].Deny != "terminal" {
		t.Fatalf("calls after the restart = %+v, want exactly one reserve, denied terminal", restarted.Calls)
	}
	if len(log.list()) != 1 || len(f.spend(runID)) != 1 {
		t.Errorf("after the restart: arrivals %+v, rows %+v; want nothing new", log.list(), f.spend(runID))
	}
}

// moneyWorkerPrelude adds a sequential line reader to fakeWorkerPrelude:
// nextMessage resolves with Go's next message, exitAfterFlush exits once
// stdout is written.
const moneyWorkerPrelude = `const queued = [];
const waiting = [];
let pending = "";
process.stdin.on("data", (chunk) => {
  pending += chunk;
  for (let end = pending.indexOf("\n"); end >= 0; end = pending.indexOf("\n")) {
    const line = pending.slice(0, end);
    pending = pending.slice(end + 1);
    const waiter = waiting.shift();
    if (waiter) waiter(line); else queued.push(line);
  }
});
const nextMessage = async () => JSON.parse(queued.length ? queued.shift() : await new Promise((resolve) => waiting.push(resolve)));
const exitAfterFlush = (code) => process.stdout.write("", () => process.exit(code));
const reserve = (ref, extra = {}) => send(JSON.stringify({ v: 1, type: "reserve", ref, provider: "faux", model_id: "faux-1", ...extra }));
const settle = (fields) => send(JSON.stringify({ v: 1, type: "settle", ...fields }));
ready();
await nextMessage();
`

// moneyWorker is a scripted worker that speaks the money messages itself.
func moneyWorker(t *testing.T, script string) string {
	t.Helper()
	return fakeWorker(t, moneyWorkerPrelude+script)
}

func usageJSON(fields string) string {
	return `{ input: 10, output: 5, cache_read: 0, cache_write: 0, ` + fields + ` }`
}

func TestPiDurableSettlementRule(t *testing.T) {
	requireWorkerToolchain(t)

	// Through the qualification worker: what pi-ai reports in the final message.
	for _, tc := range []struct {
		name     string
		response string
		state    string
		cents    sql.NullInt64
		run      string
	}{
		{"billed 0.0001 USD is known and rounded up to 1 cent", billed("0.0001"), "settled_known", cents(1), "running/planning"},
		{"billed 0.0400001 USD is known as 5 cents", billed("0.0400001"), "settled_known", cents(5), "running/planning"},
		{"a catalog estimate is unknown", `{"usage":{"input":10,"output":5,"cache_read":0,"cache_write":0,"cost_total":0.002,"total_from_provider":false}}`,
			"settled_unknown", sql.NullInt64{}, "blocked/done/unsafe_recovery"},
		{"a billed amount without totalFromProvider is unknown", `{"usage":{"input":10,"output":5,"cache_read":0,"cache_write":0,"cost_total":0.002}}`,
			"settled_unknown", sql.NullInt64{}, "blocked/done/unsafe_recovery"},
		{"the faux's own estimate is unknown", `{}`, "settled_unknown", sql.NullInt64{}, "blocked/done/unsafe_recovery"},
		{"a failure without a billed amount is unknown", `{"error":"overloaded (scripted failure)"}`, "settled_unknown", sql.NullInt64{}, "blocked/done/unsafe_recovery"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newMeterFixture(t)
			runID := f.planningRun(true)
			_, onArrival := f.recordArrivals(runID, nil)
			exit := runQualification(t, f.meteredSupervisor(t, runtimeRoot(t), onArrival), runID,
				qualificationManifest(t, fauxPriced, step("stream", tc.response)))
			requireCleanExit(t, exit)
			requireGranted(t, exit.Calls, 1)
			if rows := f.spend(runID); len(rows) != 1 || rows[0].State != tc.state || rows[0].ObservedCents != tc.cents {
				t.Errorf("spend rows %+v, want %s %v", rows, tc.state, tc.cents)
			}
			if got := f.runState(runID); got != tc.run {
				t.Errorf("run = %s, want %s", got, tc.run)
			}
		})
	}

	// The supervisor's rule on the settle message itself.
	for _, tc := range []struct {
		name   string
		settle string
		state  string
		cents  sql.NullInt64
	}{
		{"100 micro-dollars billed is 1 cent", `outcome: "completed", usage: ` + usageJSON(`cost_usd_micros: 100, cost_from_provider: true`), "settled_known", cents(1)},
		{"10001 micro-dollars billed is 2 cents", `outcome: "completed", usage: ` + usageJSON(`cost_usd_micros: 10001, cost_from_provider: true`), "settled_known", cents(2)},
		{"a billed 0 is known 0", `outcome: "completed", usage: ` + usageJSON(`cost_usd_micros: 0, cost_from_provider: true`), "settled_known", cents(0)},
		{"a failure with a billed amount is known", `outcome: "failed", usage: ` + usageJSON(`cost_usd_micros: 50000, cost_from_provider: true`), "settled_known", cents(5)},
		{"an amount not from the provider is unknown", `outcome: "completed", usage: ` + usageJSON(`cost_usd_micros: 100, cost_from_provider: false`), "settled_unknown", sql.NullInt64{}},
		{"from the provider without an amount is unknown", `outcome: "completed", usage: ` + usageJSON(`cost_from_provider: true`), "settled_unknown", sql.NullInt64{}},
		{"no usage report is unknown", `outcome: "completed"`, "settled_unknown", sql.NullInt64{}},
		{"an abort without usage is unknown", `outcome: "aborted"`, "settled_unknown", sql.NullInt64{}},
	} {
		t.Run("supervisor rule: "+tc.name, func(t *testing.T) {
			f := newMeterFixture(t)
			runID := f.planningRun(true)
			dir := moneyWorker(t, "reserve(1);\nconst grant = await nextMessage();\nsettle({ ref: 1, call_id: grant.call_id, "+tc.settle+" });\nexitAfterFlush(0);\n")
			supervisor := f.meteredSupervisor(t, runtimeRoot(t), nil, func(opts *Options) { opts.WorkerDir = dir })
			worker := openWorker(t, supervisor, meterInvocation(runID, qualificationManifest(t, fauxPriced)))
			exit := waitExit(t, worker, 20*time.Second)
			requireCleanExit(t, exit)
			if rows := f.spend(runID); len(rows) != 1 || rows[0].State != tc.state || rows[0].ObservedCents != tc.cents {
				t.Errorf("spend rows %+v, want %s %v", rows, tc.state, tc.cents)
			}
		})
	}
}

func TestPiDurableCallIDs(t *testing.T) {
	requireWorkerToolchain(t)

	t.Run("Go mints every call ID from its source", func(t *testing.T) {
		f := newMeterFixture(t)
		runID := f.planningRun(true)
		_, onArrival := f.recordArrivals(runID, nil)
		minted := 0
		supervisor := f.meteredSupervisor(t, runtimeRoot(t), onArrival, func(opts *Options) {
			opts.NewCallID = func() string { minted++; return fmt.Sprintf("call-%04d", minted) }
		})
		exit := runQualification(t, supervisor, runID, qualificationManifest(t, fauxPriced,
			step("stream", billed("0.01")), step("stream", billed("0.01")), step("streamSimple", billed("0.01"))))
		requireCleanExit(t, exit)
		requireGranted(t, exit.Calls, 3)
		for index, row := range f.spend(runID) {
			want := fmt.Sprintf("call-%04d", index+1)
			if exit.Calls[index].CallID != want || row.CallID != want {
				t.Errorf("call %d = %s, row %s; want %s", index, exit.Calls[index].CallID, row.CallID, want)
			}
		}
	})

	t.Run("by default call IDs are distinct random UUIDs", func(t *testing.T) {
		f := newMeterFixture(t)
		runID := f.planningRun(true)
		_, onArrival := f.recordArrivals(runID, nil)
		exit := runQualification(t, f.meteredSupervisor(t, runtimeRoot(t), onArrival), runID, qualificationManifest(t, fauxPriced,
			step("stream", billed("0.01")), step("stream", billed("0.01")), step("stream", billed("0.01"))))
		requireCleanExit(t, exit)
		requireGranted(t, exit.Calls, 3)
		seen := map[string]bool{}
		for _, call := range exit.Calls {
			if !idPattern.MatchString(call.CallID) || seen[call.CallID] {
				t.Errorf("call ID %q is not a fresh canonical UUID (seen %v)", call.CallID, seen)
			}
			seen[call.CallID] = true
		}
	})

	t.Run("a call ID the source repeats is never granted twice", func(t *testing.T) {
		f := newMeterFixture(t)
		runID := f.planningRun(true)
		_, onArrival := f.recordArrivals(runID, nil)
		supervisor := f.meteredSupervisor(t, runtimeRoot(t), onArrival, func(opts *Options) {
			opts.NewCallID = func() string { return "call-repeated" }
		})
		exit := runQualification(t, supervisor, runID, qualificationManifest(t, fauxPriced,
			step("stream", billed("0.01")), step("stream", billed("0.01"))))
		requireCleanExit(t, exit)
		if len(exit.Calls) != 2 || exit.Calls[0].CallID != "call-repeated" || exit.Calls[1].Deny != "internal" {
			t.Fatalf("calls = %+v, want the repeated call ID denied internal", exit.Calls)
		}
		if rows := f.spend(runID); len(rows) != 1 {
			t.Errorf("spend rows %+v, want one", rows)
		}
	})

	t.Run("a reserve before ready", func(t *testing.T) {
		f := newMeterFixture(t)
		runID := f.planningRun(true)
		dir := fakeWorker(t, writeBytes(`{"v":1,"type":"reserve","ref":1,"provider":"faux","model_id":"faux-1"}`+"\n")+"ready();\nhang();\n")
		supervisor := f.meteredSupervisor(t, runtimeRoot(t), nil, func(opts *Options) { opts.WorkerDir = dir })
		worker, err := supervisor.Open(meterContext(t), meterInvocation(runID, qualificationManifest(t, fauxPriced)))
		if violationKind(err) != ViolationUnexpected {
			if worker != nil {
				worker.Terminate()
			}
			t.Fatalf("Open = %v, want protocol_violation %s", err, ViolationUnexpected)
		}
		if rows := f.spend(runID); len(rows) != 0 {
			t.Errorf("spend rows %+v, want none", rows)
		}
	})

	for _, tc := range []struct {
		name   string
		script string
		kind   ViolationKind
		rows   int
	}{
		{"a reserve naming its own call ID", `reserve(1, { call_id: "c0ffee00-0000-4000-8000-000000000001" });` + "\nawait nextMessage();\n", ViolationUnknownField, 0},
		{"a reserve naming its own amount", `reserve(1, { max_cents: 1 });` + "\nawait nextMessage();\n", ViolationUnknownField, 0},
		{"a reserve repeating a ref", "reserve(1);\nawait nextMessage();\nreserve(1);\nawait nextMessage();\n", ViolationUnexpected, 1},
		{"a settle for a call never granted", `settle({ ref: 1, call_id: "c0ffee00-0000-4000-8000-000000000001", outcome: "aborted" });` + "\nawait nextMessage();\n", ViolationUnexpected, 0},
		{"a forged duplicate settle", "reserve(1);\nconst grant = await nextMessage();\n" +
			`settle({ ref: 1, call_id: grant.call_id, outcome: "completed", usage: ` + usageJSON(`cost_usd_micros: 10000, cost_from_provider: true`) + ` });` + "\n" +
			`settle({ ref: 1, call_id: grant.call_id, outcome: "completed", usage: ` + usageJSON(`cost_usd_micros: 0, cost_from_provider: true`) + ` });` + "\nawait nextMessage();\n",
			ViolationUnexpected, 1},
		{"a settle naming another call's ref", "reserve(1);\nconst grant = await nextMessage();\n" +
			`settle({ ref: 2, call_id: grant.call_id, outcome: "aborted" });` + "\nawait nextMessage();\n", ViolationUnexpected, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newMeterFixture(t)
			runID := f.planningRun(true)
			supervisor := f.meteredSupervisor(t, runtimeRoot(t), nil, func(opts *Options) { opts.WorkerDir = moneyWorker(t, tc.script) })
			worker := openWorker(t, supervisor, meterInvocation(runID, qualificationManifest(t, fauxPriced)))
			exit := waitExit(t, worker, 20*time.Second)
			if exit.Violation == nil || exit.Violation.Kind != tc.kind || !exit.Terminated {
				t.Fatalf("exit = %+v, want the worker killed for protocol_violation %s", exit, tc.kind)
			}
			rows := f.spend(runID)
			if len(rows) != tc.rows {
				t.Fatalf("spend rows %+v, want %d", rows, tc.rows)
			}
			if tc.name == "a forged duplicate settle" && (rows[0].State != "settled_known" || rows[0].ObservedCents != cents(1)) {
				t.Errorf("row %+v, want the first settlement (1 cent) kept", rows[0])
			}
		})
	}
}

func TestPiDurableUnsupportedPaths(t *testing.T) {
	requireWorkerToolchain(t)
	f := newMeterFixture(t)
	runID := f.planningRun(true)
	log, onArrival := f.recordArrivals(runID, nil)
	manifest := qualificationManifest(t, fauxPriced,
		`{"unsupported":"fetchDeferred"}`, `{"unsupported":"cancelDeferred"}`,
		`{"unsupported":"classify"}`, `{"unsupported":"generateImages"}`)
	exit := runQualification(t, f.meteredSupervisor(t, runtimeRoot(t), onArrival), runID, manifest)
	requireCleanExit(t, exit)
	if len(exit.Calls) != 0 || len(log.list()) != 0 || len(f.spend(runID)) != 0 {
		t.Errorf("calls %+v, arrivals %+v, rows %+v; want no reserve, no request and no row", exit.Calls, log.list(), f.spend(runID))
	}
	if got := f.runState(runID); got != "running/planning" {
		t.Errorf("run = %s, want running/planning", got)
	}
}

func TestPiDurableAbortAwaitingGrant(t *testing.T) {
	requireWorkerToolchain(t)

	t.Run("a request aborted while its reserve awaits the grant", func(t *testing.T) {
		f := newMeterFixture(t)
		runID := f.planningRun(true)
		log, onArrival := f.recordArrivals(runID, nil)
		manifest := qualificationManifest(t, fauxPriced, `{"request":"streamSimple","abort":"before_grant","response":`+billed("0.01")+`}`)
		exit := runQualification(t, f.meteredSupervisor(t, runtimeRoot(t), onArrival), runID, manifest)
		requireCleanExit(t, exit)
		requireGranted(t, exit.Calls, 1)
		if call := exit.Calls[0]; call.Outcome != "aborted" || call.Usage.Known {
			t.Errorf("call = %+v, want settled aborted with unknown usage", call)
		}
		if len(log.list()) != 0 {
			t.Errorf("the faux saw %+v, want nothing", log.list())
		}
		if rows := f.spend(runID); len(rows) != 1 || rows[0].State != "settled_unknown" || rows[0].ObservedCents.Valid {
			t.Errorf("spend rows %+v, want settled_unknown", rows)
		}
		if got := f.runState(runID); got != "blocked/done/unsafe_recovery" {
			t.Errorf("run = %s, want blocked/done/unsafe_recovery", got)
		}
	})

	t.Run("a worker that exits while its reserve awaits the grant", func(t *testing.T) {
		f := newMeterFixture(t)
		runID := f.planningRun(true)
		supervisor := f.meteredSupervisor(t, runtimeRoot(t), nil, func(opts *Options) { opts.WorkerDir = moneyWorker(t, "reserve(1);\nexitAfterFlush(0);\n") })
		worker := openWorker(t, supervisor, meterInvocation(runID, qualificationManifest(t, fauxPriced)))
		exit := waitExit(t, worker, 20*time.Second)
		requireCleanExit(t, exit)
		if len(exit.Calls) != 1 || exit.Calls[0].Usage.Known {
			t.Errorf("calls = %+v, want one call with unknown usage", exit.Calls)
		}
		if rows := f.spend(runID); len(rows) != 1 || rows[0].State != "settled_unknown" {
			t.Errorf("spend rows %+v, want settled_unknown", rows)
		}
		if got := f.runState(runID); got != "blocked/done/unsafe_recovery" {
			t.Errorf("run = %s, want blocked/done/unsafe_recovery", got)
		}
	})
}

// TestPiDurableSettleBeforeExit: a settle that arrived before the worker ended
// settles its call even when grant only then learns that the worker ended. No
// worker process: grant's write of the grant is held in a full pipe until the
// settle is buffered and stopped is closed, so both are ready when grant
// selects. Go picks among ready cases at random, hence the rounds.
func TestPiDurableSettleBeforeExit(t *testing.T) {
	const rounds = 200
	unknown := 0
	for range rounds {
		if usage := settleThenStopDuringGrant(t); usage != (repository.ProviderUsage{Known: true, Cents: 3}) {
			unknown++
		}
	}
	if unknown != 0 {
		t.Errorf("%d of %d settles received before the worker ended were not settled known 3 cents", unknown, rounds)
	}
}

// settleThenStopDuringGrant runs grant for call-1 on a worker whose stdin pipe
// is full, and once grant waits to write, settles the call (30000 µ$ billed)
// and closes stopped, then lets the write through. It returns grant's usage.
func settleThenStopDuringGrant(t *testing.T) repository.ProviderUsage {
	t.Helper()
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	defer writer.Close()
	if err := writer.SetWriteDeadline(time.Now().Add(10 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	filled, err := writer.Write(make([]byte, 1<<20))
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("filling the pipe: %d bytes, %v; want it full", filled, err)
	}
	// No process: groupEnded keeps kill from ever signalling a process group
	// (pid 0 would name the test's own).
	w := &Worker{stdin: writer, answerWait: 5 * time.Second, groupEnded: true, exited: make(chan struct{}),
		calls: []ModelCall{{Ref: 1}}, granted: map[string]*grantedCall{}, stopped: make(chan struct{})}
	granted := make(chan repository.ProviderUsage, 1)
	go func() { granted <- w.grant(0, "call-1") }()
	for deadline := time.Now().Add(5 * time.Second); !workerWaitsToWrite("grant"); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("grant never waited to write the grant")
		}
	}
	billed := int64(30000)
	if refused := w.settle(settleMessage{Ref: 1, CallID: "call-1", Outcome: "completed",
		Usage: &usageReport{CostUSDMicros: &billed, CostFromProvider: true}}); refused != nil {
		t.Fatalf("settle: %v", refused)
	}
	close(w.stopped)
	if _, err := io.ReadFull(reader, make([]byte, filled)); err != nil {
		t.Fatal(err)
	}
	var usage repository.ProviderUsage
	select {
	case usage = <-granted:
	case <-time.After(5 * time.Second):
		t.Fatal("grant did not return")
	}
	if err := reader.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(reader).ReadString('\n')
	if err != nil || line != `{"v":1,"type":"grant","ref":1,"call_id":"call-1"}`+"\n" {
		t.Fatalf("grant wrote %q, %v", line, err)
	}
	return usage
}

// workerWaitsToWrite reports whether a goroutine in the named Worker method
// is parked on a write.
func workerWaitsToWrite(method string) bool {
	stacks := make([]byte, 1<<20)
	stacks = stacks[:runtime.Stack(stacks, true)]
	for goroutine := range strings.SplitSeq(string(stacks), "\n\n") {
		if strings.Contains(goroutine, "piworker.(*Worker)."+method+"(") && strings.Contains(goroutine, "waitWrite") {
			return true
		}
	}
	return false
}

// TestPiDurableAnswerWait: a worker that does not read its channel is killed
// once a grant, deny or q_gate waits answerWait to be written. The worker reads
// start, stops reading and floods reserves of an unpriced model: the denies
// fill its stdin.
func TestPiDurableAnswerWait(t *testing.T) {
	requireWorkerToolchain(t)
	if supervisor := newTestSupervisor(t, Options{}); supervisor.answerWait != 5*time.Second {
		t.Errorf("answerWait = %v by default, want 5s", supervisor.answerWait)
	}
	f := newMeterFixture(t)
	runID := f.planningRun(true)
	script := "ready();\nawait firstLine();\nprocess.stdin.removeAllListeners(\"data\");\nprocess.stdin.pause();\n" +
		`const reserves = [];
for (let ref = 1; ref <= 20000; ref++) reserves.push(JSON.stringify({ v: 1, type: "reserve", ref, provider: "faux", model_id: "unpriced" }));
send(reserves.join("\n"));
hang();
`
	supervisor := f.meteredSupervisor(t, runtimeRoot(t), nil, func(opts *Options) { opts.WorkerDir = fakeWorker(t, script) })
	supervisor.answerWait = 200 * time.Millisecond
	worker := openWorker(t, supervisor, meterInvocation(runID, qualificationManifest(t, fauxPriced)))
	exit := waitExit(t, worker, 15*time.Second)
	if !exit.Terminated || exit.Violation != nil || exit.Code != -1 || exit.Group != TerminationGone {
		t.Fatalf("exit = %+v, want the worker killed without a violation", exit)
	}
	if len(exit.Calls) == 0 || len(exit.Calls) == 20000 {
		t.Errorf("%d reserves answered, want the worker killed before all 20000", len(exit.Calls))
	}
	for _, call := range exit.Calls {
		if call.Deny != "unpriced_model" {
			t.Fatalf("call %+v, want denied unpriced_model", call)
		}
	}
	if rows := f.spend(runID); len(rows) != 0 {
		t.Errorf("spend rows %+v, want none", rows)
	}
}

func TestPiDurableDenyCodes(t *testing.T) {
	requireWorkerToolchain(t)
	for _, tc := range []struct {
		name    string
		models  []pricedModel
		prepare func(f *meterFixture, runID string, manifest []byte)
		begin   bool
		epoch   int64
		code    string
		run     string
	}{
		{"lease expired", fauxPriced, func(f *meterFixture, runID string, manifest []byte) {
			f.claim(runID, manifest)
			f.clock.Advance(31 * time.Second)
		}, true, 1, "lease", "running/planning"},
		{"stale claim", fauxPriced, func(f *meterFixture, runID string, manifest []byte) { f.claim(runID, manifest) }, true, 2, "stale_claim", "running/planning"},
		{"hard budget", []pricedModel{{Provider: "faux", ModelID: "faux-1", MaxCents: 101}}, nil, true, 1, "budget", "budget_exhausted/done/budget_limit"},
		// A planning invocation's deadline is its start + 600 s (EvaluationTimeoutSeconds), the run's 3600 s.
		{"invocation deadline passed", fauxPriced, func(f *meterFixture, _ string, _ []byte) { f.clock.Advance(11 * time.Minute) }, true, 1, "deadline", "running/planning"},
		{"run deadline passed", fauxPriced, func(f *meterFixture, _ string, _ []byte) { f.clock.Advance(2 * time.Hour) }, true, 1, "deadline", "running/planning"},
		{"run already stopped", fauxPriced, func(f *meterFixture, runID string, _ []byte) {
			control, err := f.control.Load(meterContext(f.t), runID)
			if err != nil {
				f.t.Fatal(err)
			}
			if _, err := f.control.Stop(meterContext(f.t), runID, control.Version, repository.RunStopRequest{Event: implementation.RunEventBlock,
				Code: implementation.StopUnsafeRecovery, Message: "stopped by the test"}); err != nil {
				f.t.Fatal(err)
			}
		}, true, 1, "terminal", "blocked/done/unsafe_recovery"},
		{"invocation never begun", fauxPriced, nil, false, 1, "internal", "running/planning"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newMeterFixture(t)
			runID := f.planningRun(tc.begin)
			manifest := qualificationManifest(t, tc.models, step("stream", billed("0.01")))
			if tc.prepare != nil {
				tc.prepare(f, runID, manifest)
			}
			log, onArrival := f.recordArrivals(runID, nil)
			supervisor := f.meteredSupervisor(t, runtimeRoot(t), onArrival, func(opts *Options) { opts.ClaimEpoch = tc.epoch })
			exit := runQualification(t, supervisor, runID, manifest)
			requireCleanExit(t, exit)
			if len(exit.Calls) != 1 || exit.Calls[0].Deny != tc.code || exit.Calls[0].CallID != "" {
				t.Fatalf("calls = %+v, want one reserve denied %s", exit.Calls, tc.code)
			}
			if len(log.list()) != 0 || len(f.spend(runID)) != 0 {
				t.Errorf("arrivals %+v, rows %+v; want no model request and no row", log.list(), f.spend(runID))
			}
			if got := f.runState(runID); got != tc.run {
				t.Errorf("run = %s, want %s", got, tc.run)
			}
		})
	}

	t.Run("no meter configured", func(t *testing.T) {
		f := newMeterFixture(t)
		runID := f.planningRun(true)
		script := "reserve(1);\nconst answer = await nextMessage();\n" +
			`if (answer.type !== "deny" || answer.code !== "internal") process.exit(5);` + "\nexitAfterFlush(0);\n"
		supervisor := f.meteredSupervisor(t, runtimeRoot(t), nil, func(opts *Options) { opts.Meter, opts.WorkerDir = nil, moneyWorker(t, script) })
		exit := waitExit(t, openWorker(t, supervisor, meterInvocation(runID, qualificationManifest(t, fauxPriced))), 20*time.Second)
		requireCleanExit(t, exit)
		if len(exit.Calls) != 1 || exit.Calls[0].Deny != "internal" || exit.Calls[0].CallID != "" {
			t.Fatalf("calls = %+v, want one reserve denied internal", exit.Calls)
		}
		if rows := f.spend(runID); len(rows) != 0 {
			t.Errorf("spend rows %+v, want none", rows)
		}
	})
}

func TestPiDurableQualificationEnvironment(t *testing.T) {
	requireWorkerToolchain(t)
	for _, name := range []string{"OPENAI_API_KEY", "ANTHROPIC_API_KEY", "AWS_ACCESS_KEY_ID", "GEMINI_API_KEY", "GOOGLE_APPLICATION_CREDENTIALS"} {
		t.Setenv(name, "planted-by-the-test")
	}
	realHome, err := os.UserHomeDir()
	if err != nil {
		t.Fatal(err)
	}
	f := newMeterFixture(t)
	runID := f.planningRun(true)
	_, onArrival := f.recordArrivals(runID, nil)

	for _, qualification := range []bool{false, true} {
		t.Run(fmt.Sprintf("qualification %v", qualification), func(t *testing.T) {
			var arrive func(string) bool
			entry := "main.ts"
			if qualification {
				arrive, entry = onArrival, "qualification.ts"
			}
			supervisor := f.meteredSupervisor(t, runtimeRoot(t), arrive)
			var spawned []*exec.Cmd
			var homeEntries []os.DirEntry
			start := supervisor.startProcess
			supervisor.startProcess = func(command *exec.Cmd) error {
				spawned = append(spawned, command)
				for _, variable := range command.Env {
					if home, ok := strings.CutPrefix(variable, "HOME="); ok {
						homeEntries, _ = os.ReadDir(home)
					}
				}
				return start(command)
			}
			worker := openWorker(t, supervisor, meterInvocation(runID, qualificationManifest(t, fauxPriced, `{"check":"environment"}`)))
			if qualification {
				requireCleanExit(t, waitExit(t, worker, 20*time.Second))
			} else {
				worker.Close()
			}
			// node --disable-warning=ExperimentalWarning <entry> <storage directory>
			if len(spawned) != 1 || len(spawned[0].Args) != 4 || filepath.Base(spawned[0].Args[2]) != entry {
				t.Fatalf("spawned %v, want one worker running src/%s", spawned, entry)
			}
			var keys []string
			for _, variable := range spawned[0].Env {
				name, value, _ := strings.Cut(variable, "=")
				keys = append(keys, name)
				if name == "HOME" && (value == realHome || !strings.HasPrefix(value, os.TempDir())) {
					t.Errorf("HOME = %s, want a private temporary directory, not %s", value, realHome)
				}
			}
			if !slices.Equal(keys, allowlistedEnvironment) || len(homeEntries) != 0 {
				t.Errorf("worker env %v with %d entries in HOME, want exactly %v and an empty HOME", spawned[0].Env, len(homeEntries), allowlistedEnvironment)
			}
			if !slices.Equal(reportedEnvironment(worker.ready.EnvKeys), allowlistedEnvironment) {
				t.Errorf("the worker reports env %v, want %v", worker.ready.EnvKeys, allowlistedEnvironment)
			}
		})
	}
}

func TestPiDurableQualificationMessages(t *testing.T) {
	t.Run("codec", func(t *testing.T) {
		arrivalLine := []byte(`{"v":1,"type":"q_arrival","call_id":"call-1"}`)
		if _, err := decodeMessage(arrivalLine, fromWorker); violationKind(err) != ViolationUnknownType {
			t.Errorf("production decode of q_arrival: %v, want %s", err, ViolationUnknownType)
		}
		if decoded, err := decodeMessageIn(qualificationMessageTypes, arrivalLine, fromWorker); err != nil || decoded.Type != "q_arrival" {
			t.Errorf("qualification decode of q_arrival = %+v, %v", decoded, err)
		}
		gateLine := []byte(`{"v":1,"type":"q_gate","name":"call-1"}`)
		if _, err := decodeMessageIn(qualificationMessageTypes, gateLine, fromWorker); violationKind(err) != ViolationWrongDirection {
			t.Errorf("q_gate from the worker: %v, want %s", err, ViolationWrongDirection)
		}
		line, err := encodeMessage(&qGateMessage{Name: "call-1"})
		if err != nil || string(line) != string(gateLine)+"\n" {
			t.Errorf("encode q_gate = %q, %v", line, err)
		}
		// The qualification table is the production table plus exactly these two.
		want := map[string]string{"q_arrival": `worker map[call_id:string]`, "q_gate": `go map[name:string]`}
		got := map[string]string{}
		for name, spec := range qualificationMessageTypes {
			if shared, ok := messageTypes[name]; ok {
				if shared != spec {
					t.Errorf("%s differs between the production and qualification tables", name)
				}
				continue
			}
			got[name] = spec.from.String() + " " + fmt.Sprint(fieldNotation(t, spec.body))
		}
		if fmt.Sprint(got) != fmt.Sprint(want) || len(qualificationMessageTypes) != len(messageTypes)+2 {
			t.Errorf("qualification-only messages = %v, want %v", got, want)
		}
	})

	requireWorkerToolchain(t)
	f := newMeterFixture(t)
	for _, tc := range []struct {
		name          string
		qualification bool
		script        string
		kind          ViolationKind
	}{
		{"the production supervisor refuses q_arrival", false, "reserve(1);\nconst grant = await nextMessage();\n" +
			`send(JSON.stringify({ v: 1, type: "q_arrival", call_id: grant.call_id }));` + "\nawait nextMessage();\n", ViolationUnknownType},
		{"the production supervisor refuses q_gate", false, `send(JSON.stringify({ v: 1, type: "q_gate", name: "x" }));` + "\nawait nextMessage();\n", ViolationUnknownType},
		{"q_arrival for a call that is not awaiting its settlement", true,
			`send(JSON.stringify({ v: 1, type: "q_arrival", call_id: "call-never-granted" }));` + "\nawait nextMessage();\n", ViolationUnexpected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runID := f.planningRun(true)
			var onArrival func(string) bool
			if tc.qualification {
				onArrival = func(string) bool { return true }
			}
			dir := moneyWorker(t, tc.script)
			if tc.qualification {
				// The qualification supervisor runs src/qualification.ts.
				if err := os.Rename(filepath.Join(dir, "src", "main.ts"), filepath.Join(dir, "src", "qualification.ts")); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(dir, "src", "main.ts"), nil, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			supervisor := f.meteredSupervisor(t, runtimeRoot(t), onArrival, func(opts *Options) { opts.WorkerDir = dir })
			worker := openWorker(t, supervisor, meterInvocation(runID, qualificationManifest(t, fauxPriced)))
			exit := waitExit(t, worker, 20*time.Second)
			if exit.Violation == nil || exit.Violation.Kind != tc.kind || !exit.Terminated {
				t.Fatalf("exit = %+v, want the worker killed for protocol_violation %s", exit, tc.kind)
			}
		})
	}
}

func TestPiDurableManifestPrices(t *testing.T) {
	requireWorkerToolchain(t)
	supervisor := newTestSupervisor(t, Options{})
	for _, tc := range []struct{ name, manifest string }{
		{"not a JSON object", `[]`},
		{"a model without a provider", `{"models":[{"model_id":"faux-1","max_cents":5}]}`},
		{"a price of 0", `{"models":[{"provider":"faux","model_id":"faux-1","max_cents":0}]}`},
		{"a model priced twice", `{"models":[{"provider":"faux","model_id":"faux-1","max_cents":5},{"provider":"faux","model_id":"faux-1","max_cents":6}]}`},
		{"a price that is not an integer", `{"models":[{"provider":"faux","model_id":"faux-1","max_cents":1.5}]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spawns := countSpawns(supervisor)
			worker, err := supervisor.Open(meterContext(t), meterInvocation(testRunID, []byte(tc.manifest)))
			if !errors.Is(err, ErrManifestPrices) {
				if worker != nil {
					worker.Terminate()
				}
				t.Fatalf("Open = %v, want ErrManifestPrices", err)
			}
			if spawns() != 0 {
				t.Errorf("a worker was started for a manifest with an invalid price table")
			}
		})
	}
}
