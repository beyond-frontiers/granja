package dispatch

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"granja/internal/config"
	"granja/internal/connector"
	"granja/internal/connector/connectortest"
	"granja/internal/implementation"
	"granja/internal/repository"
)

// The dispatcher's fixture (TASK-007 proposal §8 007d): a temporary SQLite
// database with every migration, runs built through the repository's commands,
// a fake clock shared by the repository and the dispatcher, the fake connector
// (connectortest) and a fixture LaunchSource. Every dispatcher runs on its own
// *sql.DB handle; assertions read with plain SQL on another one.

const (
	baseCommit      = "0123456789abcdef0123456789abcdef01234567"
	candidateCommit = "a1b2c3d4e5f60718293a4b5c6d7e8f9012345678"
	evidenceHead    = "89abcdef0123456789abcdef0123456789abcdef"
	evidenceSHA     = "sha256:00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"
	connectorA      = "connector-a"
	connectorB      = "connector-b"
	lease           = 30 * time.Second
	secretValue     = "s3cret-value-never-stored"
	serviceImage    = "postgres:fixture-16"
	egressHost      = "models.fixture.test:443"
)

// The brief has scope S1, S2 and checks C1, C2; the plan's three units are
// independent, so three attempts can be active at once.
const (
	brief = `"input":{"kind":"brief","brief":{"goal":"Add a health endpoint",
"scope":[{"id":"S1","text":"Add GET /healthz"},{"id":"S2","text":"Report the build version"}],
"constraints":[{"id":"N1","text":"Preserve existing routes"}],
"decisions":[{"id":"D1","text":"Return JSON"}],
"acceptance":[{"id":"AC1","scope_ids":["S1","S2"],"decision_ids":["D1"],"constraint_ids":["N1"],"given":"A client","when":"It requests /healthz","then":"Health returns 200 JSON","verification":"api"}],
"checks":[{"id":"C1","command":"go test ./...","cwd":".","source":{"path":"go.mod"},"timeout_seconds":60,"acceptance_ids":["AC1"]},
{"id":"C2","command":"go vet ./...","cwd":".","source":{"path":"go.mod"},"timeout_seconds":60,"acceptance_ids":["AC1"]}]}}`
	plan = `{"units":[
 {"id":"U1","title":"Add the route","scope_ids":["S1"],"depends_on":[],"acceptance_ids":["AC1"],"check_ids":["C1"],"likely_files":[]},
 {"id":"U2","title":"Report the version","scope_ids":["S2"],"depends_on":[],"acceptance_ids":[],"check_ids":["C2"],"likely_files":[]},
 {"id":"U3","title":"Tidy the handler","scope_ids":["S1"],"depends_on":[],"acceptance_ids":[],"check_ids":[],"likely_files":[]}],
 "final_acceptance":{"acceptance_ids":["AC1"],"check_ids":["C1","C2"]}}`
	// planCanonical is plan in RFC 8785 form, written by hand.
	planCanonical = `{"final_acceptance":{"acceptance_ids":["AC1"],"check_ids":["C1","C2"]},"units":[` +
		`{"acceptance_ids":["AC1"],"check_ids":["C1"],"depends_on":[],"id":"U1","likely_files":[],"scope_ids":["S1"],"title":"Add the route"},` +
		`{"acceptance_ids":[],"check_ids":["C2"],"depends_on":[],"id":"U2","likely_files":[],"scope_ids":["S2"],"title":"Report the version"},` +
		`{"acceptance_ids":[],"check_ids":[],"depends_on":[],"id":"U3","likely_files":[],"scope_ids":["S1"],"title":"Tidy the handler"}]}`
)

func request(withPlan bool, limits string) string {
	body := `{"api_version":"granja/v1","target":{"project_id":"project"},` + brief
	if limits != "" {
		body += `,"limits":` + limits
	}
	if withPlan {
		body += `,"plan":` + plan
	}
	return body + "}"
}

// clock is the server clock the repository and the dispatcher share.
type clock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *clock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

type fixture struct {
	t        *testing.T
	path     string
	db       *sql.DB // assertions: plain SQL on its own handle
	clock    *clock
	profiles *repository.FactoryProfileRepository
	control  *repository.RunControlRepository // the fixture's own commands, on its own handle
	backend  *connectortest.Backend
	launches *launchSource
	runs     int
}

func startTime() time.Time { return time.Date(2026, 12, 8, 9, 0, 0, 0, time.UTC) }

func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{t: t, path: filepath.Join(t.TempDir(), "dispatch.db"), clock: &clock{now: startTime()}}
	f.db = f.open(true)
	profiles, err := repository.NewFactoryProfileRepository(f.open(false), map[string]repository.ProjectProfiles{
		"project": {DefaultProfileID: "fixture", Revisions: map[string]string{"fixture": "revision-1"}}})
	if err != nil {
		t.Fatal(err)
	}
	limits := implementation.ResolvedLimits{MaxPlanningAttempts: 5, MaxTaskAttempts: 3, ImplementationTimeoutSeconds: 600,
		EvaluationTimeoutSeconds: 600, RunTimeoutSeconds: 3600, ModelCostUSDCents: 100, CITimeoutSeconds: 60}
	if err := profiles.Publish(ctx(t), repository.AdmissionPolicy{ProfileID: "fixture", Revision: "revision-1",
		Snapshot: json.RawMessage(`{"roles":{"implementer":"<offline-fixture>"}}`), Defaults: limits, Ceilings: limits}); err != nil {
		t.Fatal(err)
	}
	f.profiles = profiles
	f.control = f.repo()
	f.backend = connectortest.NewBackend(connectorA)
	f.launches = newLaunchSource()
	return f
}

func (f *fixture) open(migrate bool) *sql.DB {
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

// repo is a run control repository on a new database handle.
func (f *fixture) repo() *repository.RunControlRepository {
	f.t.Helper()
	repo, err := repository.NewRunControlRepository(f.open(false), f.clock.Now)
	if err != nil {
		f.t.Fatal(err)
	}
	return repo
}

func ctx(t *testing.T) context.Context {
	t.Helper()
	c, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return c
}

// defaultOptions bounds every connector and launch-source call by 5 s, generous
// under load and still inside the 15 s tick; the two held-call tests shorten it
// (shortCallTimeout).
func defaultOptions(now func() time.Time) Options {
	return Options{Lease: lease, CallTimeout: 5 * time.Second, RelayPollTimeout: 25 * time.Millisecond, RelayBatch: 10,
		TeardownBatch: 10, Now: now}
}

// dispatcher is a new dispatcher instance (new owner UUID, new database handle,
// new client of the connector) with capacity maxAgents.
func (f *fixture) dispatcher(maxAgents int, conn connector.Connector, tune ...func(*Options)) *Dispatcher {
	f.t.Helper()
	options := defaultOptions(f.clock.Now)
	for _, change := range tune {
		change(&options)
	}
	if conn == nil {
		conn = f.backend.Client()
	}
	d, err := New(config.MaxAgents{Value: maxAgents, Configured: true}, f.repo(), conn, f.launches, options)
	if err != nil {
		f.t.Fatal(err)
	}
	return d
}

// tick runs one tick under a test-bounded context and returns its report.
func tick(t *testing.T, d *Dispatcher) Report {
	t.Helper()
	c, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return d.Tick(c)
}

// cleanTick runs one tick that must report no error.
func cleanTick(t *testing.T, d *Dispatcher) Report {
	t.Helper()
	report := tick(t, d)
	if len(report.Errors) != 0 {
		t.Fatalf("tick reported errors: %v", report.Errors)
	}
	return report
}

// run is one admitted run driven through the fixture's commands.
type run struct {
	f       *fixture
	id      string
	version int64
}

func (r *run) accept(control *repository.RunControl, err error, what string) {
	r.f.t.Helper()
	if err != nil || control == nil {
		r.f.t.Fatalf("%s: present=%v error=%v", what, control != nil, err)
	}
	r.version = control.Version
}

// reload reads the run's current version (dispatcher commits move it).
func (r *run) reload() *run {
	r.f.t.Helper()
	control, err := r.f.control.Load(ctx(r.f.t), r.id)
	r.accept(control, err, "load")
	return r
}

// planningRun is a run in running/planning; limits overrides the profile's.
func (f *fixture) planningRun(withPlan bool, limits string) *run {
	f.t.Helper()
	f.runs++
	admission, err := f.profiles.Admit(ctx(f.t), "caller", fmt.Sprintf("run-%d", f.runs), []byte(request(withPlan, limits)), f.clock.Now())
	if err != nil {
		f.t.Fatal(err)
	}
	r := &run{f: f, id: admission.Receipt.RunID}
	control, err := f.control.Start(ctx(f.t), r.id, 1)
	r.accept(control, err, "start")
	control, err = f.control.RecordPreparation(ctx(f.t), r.id, r.version, baseCommit)
	r.accept(control, err, "prepare")
	return r
}

// implementingRun is a run in running/implementing with the three-unit plan.
func (f *fixture) implementingRun(limits string) *run {
	f.t.Helper()
	r := f.planningRun(true, limits)
	spec := r.record(repository.EvidenceRecord{Purpose: "specification", ProducerRole: "planner", BaseCommit: baseCommit,
		Result: "pass", ArtifactSHA256: evidenceSHA, Detail: []byte(`{}`)})
	planned := r.record(repository.EvidenceRecord{Purpose: "plan", ProducerRole: "planner", BaseCommit: baseCommit,
		Result: "pass", ArtifactSHA256: planDigest(), Detail: []byte(`{}`)})
	control, err := f.control.AcceptPlanning(ctx(f.t), r.id, r.version, spec, planned)
	r.accept(control, err, "accept planning")
	return r
}

func (r *run) record(record repository.EvidenceRecord) string {
	r.f.t.Helper()
	control, evidence, err := r.f.control.RecordEvidence(ctx(r.f.t), r.id, r.version, record)
	r.accept(control, err, "record "+string(record.Purpose))
	return evidence.ID
}

// begin begins a task and its attempt's implementer invocation; it returns the
// attempt ID, which is the invocation's ID.
func (r *run) begin(task string) string {
	r.f.t.Helper()
	r.reload()
	control, attempt, err := r.f.control.BeginTask(ctx(r.f.t), r.id, r.version, task)
	r.accept(control, err, "begin "+task)
	r.invoke(repository.InvocationRequest{ID: attempt.ID, Kind: repository.InvocationImplementer})
	return attempt.ID
}

// invoke begins an invocation at the run's current version.
func (r *run) invoke(request repository.InvocationRequest) {
	r.f.t.Helper()
	r.reload()
	control, _, err := r.f.control.BeginInvocation(ctx(r.f.t), r.id, r.version, request)
	r.accept(control, err, "begin invocation "+request.ID)
}

func (r *run) planning(id string) string {
	r.f.t.Helper()
	r.invoke(repository.InvocationRequest{ID: id, Kind: repository.InvocationPlanning})
	return id
}

func (r *run) stop(code, event string) {
	r.f.t.Helper()
	r.reload()
	control, err := r.f.control.Stop(ctx(r.f.t), r.id, r.version, repository.RunStopRequest{Event: implementation.RunEvent(event),
		Code: implementation.StopCode(code), Message: "stopped by the test"})
	r.accept(control, err, "stop")
}

// planDigest is the plan evidence's artifact digest: "sha256:" and the hex
// SHA-256 of the canonical plan.
func planDigest() string { return "sha256:" + sha256Hex(planCanonical) }

func sha256Hex(s string) string { return connector.ManifestSHA256([]byte(s)) }

// Agent messages, written as the relay's wire form (relay.go agentEvent).

func reportMessage(eventID, attemptID string) connector.AgentMessage {
	return connector.AgentMessage{EventID: eventID, Payload: json.RawMessage(
		`{"command":"report_attempt","report":{"attempt_id":"` + attemptID + `","candidate_commit":"` + candidateCommit + `"}}`)}
}

// evidenceMessage is task_check evidence from a tester for task; the relay does
// not bind a C17 to the invocation's kind (proposal §7, D13).
func evidenceMessage(eventID, task string) connector.AgentMessage {
	return connector.AgentMessage{EventID: eventID, Payload: json.RawMessage(`{"command":"record_evidence","evidence":{` +
		`"Purpose":"task_check","ProducerRole":"tester","TaskID":"` + task + `","BaseCommit":"` + baseCommit + `",` +
		`"CandidateHead":"` + evidenceHead + `","Result":"pass","ArtifactSHA256":"` + evidenceSHA + `","Detail":"e30="}}`)}
}

// specificationMessage is specification evidence from a planner.
func specificationMessage(eventID string) connector.AgentMessage {
	return connector.AgentMessage{EventID: eventID, Payload: json.RawMessage(`{"command":"record_evidence","evidence":{` +
		`"Purpose":"specification","ProducerRole":"planner","BaseCommit":"` + baseCommit + `","Result":"pass",` +
		`"ArtifactSHA256":"` + evidenceSHA + `","Detail":"e30="}}`)}
}

// launchSource is the fixture LaunchSource: per invocation a scripted agent
// (connectortest.Script, a silent agent by default), a workspace reference, a
// fixture credential, and optionally a service and an egress rule.
type launchSource struct {
	mu       sync.Mutex
	scripts  map[string]connectortest.Script
	failing  map[string]bool          // invocations whose Launch fails
	failNext bool                     // fail every Launch of the invocation asked for first
	firstAsk string                   // the invocation failNext fixed
	held     map[string]chan struct{} // invocations whose Launch blocks until closed or its context ends
	holdNext chan struct{}            // the first Launch call blocks until it closes or its context ends
	services []connector.ServiceSpec
	egress   []string
	asks     []string // invocation IDs in call order
}

func newLaunchSource() *launchSource {
	return &launchSource{scripts: map[string]connectortest.Script{}, failing: map[string]bool{}, held: map[string]chan struct{}{}}
}

func (s *launchSource) script(invocationID string, script connectortest.Script) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.scripts[invocationID] = script
}

func (s *launchSource) Launch(ctx context.Context, runID, invocationID string) (Launch, error) {
	s.mu.Lock()
	s.asks = append(s.asks, invocationID)
	if s.failNext && s.firstAsk == "" {
		s.firstAsk = invocationID
	}
	failing := s.failing[invocationID] || (s.failNext && s.firstAsk == invocationID)
	held := s.held[invocationID]
	if s.holdNext != nil {
		held, s.holdNext = s.holdNext, nil
	}
	script := s.scripts[invocationID]
	services, egress := slices.Clone(s.services), slices.Clone(s.egress)
	s.mu.Unlock()
	if held != nil {
		select {
		case <-held:
		case <-ctx.Done():
			return Launch{}, ctx.Err()
		}
	}
	if failing {
		return Launch{}, errors.New("fixture launch source: failing")
	}
	return Launch{WorkspaceRef: "workspace/" + invocationID, Manifest: connectortest.ScriptManifest(script),
		Credentials: []connector.ScopedCredential{{Name: "GATEWAY_TOKEN", Scope: "gateway:" + invocationID,
			ExpiresAt: startTime().Add(time.Hour), Secret: secretValue}},
		Services: services, Network: connector.NetworkPolicy{Egress: egress}}, nil
}

func (s *launchSource) asked() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.asks)
}

// Plain-SQL reads on the fixture's own handle.

type claimRow struct {
	ClaimID, InvocationID, Owner, State string
	EndCause                            sql.NullString
	Epoch                               int64
}

func (f *fixture) claims(runID string) []claimRow {
	f.t.Helper()
	rows, err := f.db.QueryContext(ctx(f.t), `SELECT claim_id, invocation_id, owner, state, end_cause, epoch
		FROM implementation_claims WHERE run_id = ? ORDER BY claimed_version, epoch`, runID)
	if err != nil {
		f.t.Fatal(err)
	}
	defer rows.Close()
	var out []claimRow
	for rows.Next() {
		var c claimRow
		if err := rows.Scan(&c.ClaimID, &c.InvocationID, &c.Owner, &c.State, &c.EndCause, &c.Epoch); err != nil {
			f.t.Fatal(err)
		}
		out = append(out, c)
	}
	return out
}

// claimStates lists a run's claims as "invocation epoch state[/cause]".
func (f *fixture) claimStates(runID string) []string {
	f.t.Helper()
	var out []string
	for _, c := range f.claims(runID) {
		state := fmt.Sprintf("%s %d %s", c.InvocationID, c.Epoch, c.State)
		if c.EndCause.Valid {
			state += "/" + c.EndCause.String
		}
		out = append(out, state)
	}
	return out
}

type effectRow struct {
	OperationID, InvocationID, Kind, State, Connector string
	WorkspaceRef, ManifestSHA256, EnvironmentRef      sql.NullString
	OutcomeDetail                                     sql.NullString
}

func (f *fixture) effects(runID string) []effectRow {
	f.t.Helper()
	rows, err := f.db.QueryContext(ctx(f.t), `SELECT operation_id, invocation_id, kind, state, connector, workspace_ref,
		manifest_sha256, environment_ref, outcome_detail FROM implementation_effects WHERE run_id = ?
		ORDER BY intended_version, kind = 'abort'`, runID)
	if err != nil {
		f.t.Fatal(err)
	}
	defer rows.Close()
	var out []effectRow
	for rows.Next() {
		var e effectRow
		if err := rows.Scan(&e.OperationID, &e.InvocationID, &e.Kind, &e.State, &e.Connector, &e.WorkspaceRef, &e.ManifestSHA256,
			&e.EnvironmentRef, &e.OutcomeDetail); err != nil {
			f.t.Fatal(err)
		}
		out = append(out, e)
	}
	return out
}

// effectStates lists a run's effects as "kind state".
func (f *fixture) effectStates(runID string) []string {
	f.t.Helper()
	var out []string
	for _, e := range f.effects(runID) {
		out = append(out, e.Kind+" "+e.State)
	}
	return out
}

// startOp is the operation ID of an invocation's start effect.
func (f *fixture) startOp(runID, invocationID string) string {
	f.t.Helper()
	for _, e := range f.effects(runID) {
		if e.InvocationID == invocationID && e.Kind == "start" {
			return e.OperationID
		}
	}
	f.t.Fatalf("no start effect for %s", invocationID)
	return ""
}

func (f *fixture) abortOp(runID, invocationID string) string {
	f.t.Helper()
	for _, e := range f.effects(runID) {
		if e.InvocationID == invocationID && e.Kind == "abort" {
			return e.OperationID
		}
	}
	f.t.Fatalf("no abort effect for %s", invocationID)
	return ""
}

// runState is "state/phase" and, once stopped, "/stop_code".
func (f *fixture) runState(runID string) string {
	f.t.Helper()
	var state, phase string
	var code sql.NullString
	if err := f.db.QueryRowContext(ctx(f.t), `SELECT state, phase, stop_code FROM implementation_run_control WHERE run_id = ?`, runID).
		Scan(&state, &phase, &code); err != nil {
		f.t.Fatal(err)
	}
	if code.Valid {
		return state + "/" + phase + "/" + code.String
	}
	return state + "/" + phase
}

// attempts lists a run's attempts of task as "ordinal state[/end_cause]".
func (f *fixture) attempts(runID, task string) []string {
	f.t.Helper()
	rows, err := f.db.QueryContext(ctx(f.t), `SELECT ordinal, state, end_cause FROM implementation_attempts
		WHERE run_id = ? AND task_id = ? ORDER BY ordinal`, runID, task)
	if err != nil {
		f.t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var ordinal int64
		var state string
		var cause sql.NullString
		if err := rows.Scan(&ordinal, &state, &cause); err != nil {
			f.t.Fatal(err)
		}
		entry := fmt.Sprintf("%d %s", ordinal, state)
		if cause.Valid {
			entry += "/" + cause.String
		}
		out = append(out, entry)
	}
	return out
}

func (f *fixture) attemptID(runID, task string, ordinal int) string {
	f.t.Helper()
	var id string
	if err := f.db.QueryRowContext(ctx(f.t), `SELECT id FROM implementation_attempts WHERE run_id = ? AND task_id = ? AND ordinal = ?`,
		runID, task, ordinal).Scan(&id); err != nil {
		f.t.Fatal(err)
	}
	return id
}

// events lists a run's event rows as "producer event_id command".
func (f *fixture) events(runID string) []string {
	f.t.Helper()
	rows, err := f.db.QueryContext(ctx(f.t), `SELECT producer, event_id, command FROM implementation_events WHERE run_id = ?
		ORDER BY outcome_version`, runID)
	if err != nil {
		f.t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var producer, eventID, command string
		if err := rows.Scan(&producer, &eventID, &command); err != nil {
			f.t.Fatal(err)
		}
		out = append(out, producer+" "+eventID+" "+command)
	}
	return out
}

// commands lists a run's transition commands in version order.
func (f *fixture) commands(runID string) []string {
	f.t.Helper()
	rows, err := f.db.QueryContext(ctx(f.t), `SELECT command FROM implementation_transitions WHERE run_id = ? ORDER BY version`, runID)
	if err != nil {
		f.t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var command string
		if err := rows.Scan(&command); err != nil {
			f.t.Fatal(err)
		}
		out = append(out, command)
	}
	return out
}

func count(values []string, value string) int {
	n := 0
	for _, v := range values {
		if v == value {
			n++
		}
	}
	return n
}

// calls lists the backend's call log entries for one operation as "method",
// Terminate calls matched by their start operation.
func calls(backend *connectortest.Backend, startOp string) []string {
	var out []string
	for _, call := range backend.Calls() {
		if call.OperationID == startOp || call.StartOperationID == startOp {
			out = append(out, call.Method)
		}
	}
	return out
}

func requireEqual[T any](t *testing.T, what string, got, want T) {
	t.Helper()
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("%s:\n got %v\nwant %v", what, got, want)
	}
}

// trigger creates a trigger on the fixture's handle; the returned function drops it.
func (f *fixture) trigger(name, body string) func() {
	f.t.Helper()
	if _, err := f.db.ExecContext(ctx(f.t), `CREATE TRIGGER `+name+` `+body); err != nil {
		f.t.Fatal(err)
	}
	dropped := false
	drop := func() {
		if !dropped {
			dropped = true
			if _, err := f.db.ExecContext(context.Background(), `DROP TRIGGER `+name); err != nil {
				f.t.Fatal(err)
			}
		}
	}
	f.t.Cleanup(drop)
	return drop
}

// wrapped is a connector over the fake whose Observe and Teardown can be made to
// fail (an error means "no observation"); everything else is the fake's.
type wrapped struct {
	*connectortest.Fake
	mu             sync.Mutex
	failObserves   int
	observeAs      implementation.EffectObservation // when set, Observe answers it without asking the fake
	failTeardownOf string
	beforeCall     func(method, operationID string)
}

func (w *wrapped) Observe(ctx context.Context, startOp string) (connector.Status, error) {
	w.note("Observe", startOp)
	w.mu.Lock()
	fail := w.failObserves > 0
	if fail {
		w.failObserves--
	}
	answer := w.observeAs
	w.mu.Unlock()
	if fail {
		return connector.Status{}, errors.New("wrapped connector: observe failed")
	}
	if answer != "" {
		return connector.Status{OperationID: startOp, Observation: answer}, nil
	}
	return w.Fake.Observe(ctx, startOp)
}

func (w *wrapped) Teardown(ctx context.Context, startOp string) error {
	w.note("Teardown", startOp)
	w.mu.Lock()
	fail := w.failTeardownOf == startOp
	w.mu.Unlock()
	if fail {
		return errors.New("wrapped connector: teardown failed")
	}
	return w.Fake.Teardown(ctx, startOp)
}

func (w *wrapped) Start(ctx context.Context, req connector.StartRequest) (connector.Status, error) {
	w.note("Start", req.OperationID)
	return w.Fake.Start(ctx, req)
}

func (w *wrapped) Attach(ctx context.Context, startOp string) (connector.AgentChannel, error) {
	w.note("Attach", startOp)
	return w.Fake.Attach(ctx, startOp)
}

func (w *wrapped) Terminate(ctx context.Context, abortOp, startOp string) (connector.Status, error) {
	w.note("Terminate", startOp)
	return w.Fake.Terminate(ctx, abortOp, startOp)
}

func (w *wrapped) List(ctx context.Context) ([]connector.Status, error) {
	w.note("List", "")
	return w.Fake.List(ctx)
}

func (w *wrapped) note(method, operationID string) {
	w.mu.Lock()
	before := w.beforeCall
	w.mu.Unlock()
	if before != nil {
		before(method, operationID)
	}
}

func joined(values []string) string { return strings.Join(values, ", ") }
