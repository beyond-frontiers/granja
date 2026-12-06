package middleware

import (
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"granja/internal/authority"
	"granja/internal/implementation"
	"granja/internal/repository"
)

// These tests compose the run control store's ResolveAttemptTarget with
// RequireCredential in a test-only handler (D11). There is no public route: the
// handler only records that authorization passed and never performs a report.

const (
	resolverBase     = "0123456789abcdef0123456789abcdef01234567"
	resolverCommit   = "a1b2c3d4e5f60718293a4b5c6d7e8f9012345678"
	resolverArtifact = "sha256:00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"
)

// resolverBrief and resolverPlan: tasks U1 and U3 are independent; U2 depends on U1.
const resolverBrief = `"input":{"kind":"brief","brief":{"goal":"Add a health endpoint",
"scope":[{"id":"S1","text":"Add GET /healthz"},{"id":"S2","text":"Report the build version"}],
"constraints":[{"id":"N1","text":"Preserve existing routes"}],
"decisions":[{"id":"D1","text":"Return JSON"}],
"acceptance":[{"id":"AC1","scope_ids":["S1","S2"],"decision_ids":["D1"],"constraint_ids":["N1"],"given":"A client","when":"It requests /healthz","then":"Health returns 200 JSON","verification":"api"}],
"checks":[{"id":"C1","command":"go test ./...","cwd":".","source":{"path":"go.mod"},"timeout_seconds":60,"acceptance_ids":["AC1"]},
{"id":"C2","command":"go vet ./...","cwd":".","source":{"path":"go.mod"},"timeout_seconds":60,"acceptance_ids":["AC1"]}]}}`

const resolverPlan = `{"units":[
 {"id":"U1","title":"Add the route","scope_ids":["S1"],"depends_on":[],"acceptance_ids":["AC1"],"check_ids":["C1"],"likely_files":[]},
 {"id":"U2","title":"Report the version","scope_ids":["S2"],"depends_on":["U1"],"acceptance_ids":[],"check_ids":["C2"],"likely_files":[]},
 {"id":"U3","title":"Tidy the handler","scope_ids":["S1"],"depends_on":[],"acceptance_ids":[],"check_ids":[],"likely_files":[]}],
 "final_acceptance":{"acceptance_ids":["AC1"],"check_ids":["C1","C2"]}}`

func resolverRequest(project, limits string) string {
	body := `{"api_version":"granja/v1","target":{"project_id":"` + project + `"},` + resolverBrief
	if limits != "" {
		body += `,"limits":` + limits
	}
	return body + `,"plan":` + resolverPlan + "}"
}

type resolverFixture struct {
	now         time.Time
	credentials *repository.CredentialRepository
	profiles    *repository.FactoryProfileRepository
	control     *repository.RunControlRepository // writer handle
	resolver    *repository.RunControlRepository // independent handle used only to resolve
	server      *httptest.Server

	mu         sync.Mutex
	authorized []string // addressed attempts whose request passed authorization
}

func openResolverDB(t *testing.T, path string) *sql.DB {
	t.Helper()
	db, err := repository.OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func newResolverFixture(t *testing.T) *resolverFixture {
	t.Helper()
	path := filepath.Join(t.TempDir(), "resolver.db")
	db := openResolverDB(t, path)
	if err := repository.RunMigrations(t.Context(), db, "../../../migrations"); err != nil {
		t.Fatal(err)
	}
	f := &resolverFixture{now: time.Date(2026, 11, 14, 16, 0, 0, 0, time.UTC)}
	clock := func() time.Time { return f.now }
	var err error
	if f.credentials, err = repository.NewCredentialRepository(db, clock); err != nil {
		t.Fatal(err)
	}
	if f.profiles, err = repository.NewFactoryProfileRepository(db, map[string]repository.ProjectProfiles{
		"project":       {DefaultProfileID: "fixture", Revisions: map[string]string{"fixture": "revision-1"}},
		"other-project": {DefaultProfileID: "other-profile", Revisions: map[string]string{"other-profile": "revision-1"}},
	}); err != nil {
		t.Fatal(err)
	}
	limits := implementation.ResolvedLimits{MaxPlanningAttempts: 2, MaxTaskAttempts: 3, ImplementationTimeoutSeconds: 120, EvaluationTimeoutSeconds: 60, RunTimeoutSeconds: 3600, ModelCostUSDCents: 100, CITimeoutSeconds: 60}
	for _, profile := range []string{"fixture", "other-profile"} {
		if err := f.profiles.Publish(t.Context(), repository.AdmissionPolicy{ProfileID: profile, Revision: "revision-1", Snapshot: json.RawMessage(`{"offline":true}`), Defaults: limits, Ceilings: limits}); err != nil {
			t.Fatal(err)
		}
	}
	if f.control, err = repository.NewRunControlRepository(db, clock); err != nil {
		t.Fatal(err)
	}
	if f.resolver, err = repository.NewRunControlRepository(openResolverDB(t, path), clock); err != nil {
		t.Fatal(err)
	}

	wrap, err := RequireCredential(f.credentials, authority.ReportAttempt, func(ctx context.Context, r *http.Request, _ authority.Principal) (authority.Target, error) {
		return f.resolver.ResolveAttemptTarget(ctx, r.PathValue("attempt"))
	})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle("POST /attempts/{attempt}/report", wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.authorized = append(f.authorized, r.PathValue("attempt"))
		f.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	})))
	f.server = httptest.NewServer(mux)
	t.Cleanup(f.server.Close)
	return f
}

func (f *resolverFixture) requireAuthorized(t *testing.T, want ...string) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if !reflect.DeepEqual(f.authorized, append([]string(nil), want...)) {
		t.Fatalf("authorized attempts %v, want %v", f.authorized, want)
	}
}

// post sends a report for attemptID with token; header and query hold extra
// (spoofed) claims. It returns the status code and body.
func (f *resolverFixture) post(t *testing.T, token, attemptID, body string, header http.Header, query url.Values) (int, string) {
	t.Helper()
	target := f.server.URL + "/attempts/" + url.PathEscape(attemptID) + "/report"
	if len(query) > 0 {
		target += "?" + query.Encode()
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, target, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for key, values := range header {
		req.Header[key] = values
	}
	req.Header.Set("Authorization", "Bearer "+token)
	response, err := f.server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	content, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	return response.StatusCode, string(content)
}

func (f *resolverFixture) status(t *testing.T, token, attemptID string) int {
	t.Helper()
	code, _ := f.post(t, token, attemptID, `{"candidate_commit":"`+resolverCommit+`"}`, nil, nil)
	return code
}

func (f *resolverFixture) worker(t *testing.T, scope authority.WorkerScope) *repository.IssuedCredential {
	t.Helper()
	scope.Operations = []authority.Operation{authority.ReportAttempt}
	issued, err := f.credentials.Issue(t.Context(), authority.Grant{SubjectID: "worker-" + scope.AttemptID, Kind: authority.Worker, ExpiresAt: f.now.Add(time.Hour), WorkerScope: &scope})
	if err != nil {
		t.Fatal(err)
	}
	return issued
}

// resolverRun drives one admitted run through the real run control commands.
type resolverRun struct {
	f                    *resolverFixture
	id, project, profile string
	version              int64
}

func (r *resolverRun) next(t *testing.T, control *repository.RunControl, err error, what string) {
	t.Helper()
	if err != nil || control == nil {
		t.Fatalf("%s: present=%v error=%v", what, control != nil, err)
	}
	r.version = control.Version
}

func (r *resolverRun) record(t *testing.T, record repository.EvidenceRecord) string {
	t.Helper()
	if record.ArtifactSHA256 == "" {
		record.ArtifactSHA256 = resolverArtifact
	}
	record.BaseCommit, record.Detail = resolverBase, []byte(`{}`)
	control, evidence, err := r.f.control.RecordEvidence(t.Context(), r.id, r.version, record)
	r.next(t, control, err, "record "+string(record.Purpose))
	return evidence.ID
}

// implementingRun admits the request as caller and brings it to running/implementing.
func (f *resolverFixture) implementingRun(t *testing.T, caller, key, project, profile, limits string) *resolverRun {
	t.Helper()
	admitted, err := f.profiles.Admit(t.Context(), caller, key, []byte(resolverRequest(project, limits)), f.now)
	if err != nil {
		t.Fatal(err)
	}
	run := &resolverRun{f: f, id: admitted.Receipt.RunID, project: project, profile: profile, version: 1}
	control, err := f.control.Start(t.Context(), run.id, run.version)
	run.next(t, control, err, "start")
	control, err = f.control.RecordPreparation(t.Context(), run.id, run.version, resolverBase)
	run.next(t, control, err, "prepare")
	digest, err := implementation.PlanDigest([]byte(resolverPlan))
	if err != nil {
		t.Fatal(err)
	}
	spec := run.record(t, repository.EvidenceRecord{Purpose: "specification", ProducerRole: "planner", Result: "pass"})
	plan := run.record(t, repository.EvidenceRecord{Purpose: "plan", ProducerRole: "planner", Result: "pass", ArtifactSHA256: digest})
	control, err = f.control.AcceptPlanning(t.Context(), run.id, run.version, spec, plan)
	run.next(t, control, err, "accept planning")
	return run
}

func (r *resolverRun) begin(t *testing.T, task string) string {
	t.Helper()
	control, attempt, err := r.f.control.BeginTask(t.Context(), r.id, r.version, task)
	r.next(t, control, err, "begin "+task)
	return attempt.ID
}

func (r *resolverRun) report(t *testing.T, attemptID string) {
	t.Helper()
	control, err := r.f.control.ReportAttempt(t.Context(), r.id, r.version, attemptID, resolverCommit)
	r.next(t, control, err, "report")
}

// fail fails an attempt and returns its successor ("" at the limit).
func (r *resolverRun) fail(t *testing.T, attemptID string) (*repository.RunControl, string) {
	t.Helper()
	control, successor, err := r.f.control.FailAttempt(t.Context(), r.id, r.version, attemptID, repository.AttemptCauseTimeout)
	r.next(t, control, err, "fail")
	if successor == nil {
		return control, ""
	}
	return control, successor.ID
}

// rejectCheck records a failing task check of the reported candidate and rejects it.
func (r *resolverRun) rejectCheck(t *testing.T, task string) string {
	t.Helper()
	evidence := r.record(t, repository.EvidenceRecord{Purpose: "task_check", ProducerRole: "tester", Result: "fail", TaskID: task, CandidateHead: resolverCommit})
	control, successor, err := r.f.control.RejectTaskCheck(t.Context(), r.id, r.version, task, evidence)
	r.next(t, control, err, "reject task check")
	return successor.ID
}

func (r *resolverRun) worker(t *testing.T, task, attemptID string) *repository.IssuedCredential {
	t.Helper()
	return r.f.worker(t, authority.WorkerScope{ProjectID: r.project, ProfileID: r.profile, RunID: r.id, TaskID: task, AttemptID: attemptID})
}

type reportCase struct {
	name    string
	token   string
	attempt string
	want    int
}

func (f *resolverFixture) requireStatuses(t *testing.T, cases []reportCase) {
	t.Helper()
	for _, c := range cases {
		if got := f.status(t, c.token, c.attempt); got != c.want {
			t.Fatalf("%s: status %d, want %d", c.name, got, c.want)
		}
	}
}

// Attempt-2 and attempt-3 become current through FailAttempt and RejectTaskCheck;
// each earlier credential is then denied on every attempt URL.
func TestRunResolverHTTPStaleAttempt(t *testing.T) {
	f := newResolverFixture(t)
	run := f.implementingRun(t, "alice", "stale", "project", "fixture", "")
	first := run.begin(t, "U1")
	firstWorker := run.worker(t, "U1", first)
	f.requireStatuses(t, []reportCase{{"current attempt-1", firstWorker.Token, first, 204}})

	_, second := run.fail(t, first)
	secondWorker := run.worker(t, "U1", second)
	f.requireStatuses(t, []reportCase{
		{"attempt-1 credential on its URL after attempt-2", firstWorker.Token, first, 403},
		{"attempt-1 credential on attempt-2 URL", firstWorker.Token, second, 403},
		{"attempt-2 credential on attempt-1 URL", secondWorker.Token, first, 403},
		{"current attempt-2", secondWorker.Token, second, 204},
	})

	run.report(t, second)
	third := run.rejectCheck(t, "U1")
	thirdWorker := run.worker(t, "U1", third)
	f.requireStatuses(t, []reportCase{
		{"attempt-2 credential on its URL after rejection", secondWorker.Token, second, 403},
		{"attempt-3 credential on attempt-2 URL", thirdWorker.Token, second, 403},
		{"attempt-2 credential on attempt-3 URL", secondWorker.Token, third, 403},
		{"attempt-1 credential on attempt-3 URL", firstWorker.Token, third, 403},
		{"current attempt-3", thirdWorker.Token, third, 204},
	})
	f.requireAuthorized(t, first, second, third)
}

// A task without an active attempt denies every report: after its attempt reported,
// after the last allowed attempt failed, and after a run stop revoked its attempts.
// An unknown attempt is denied exactly like a known one.
func TestRunResolverHTTPNoCurrentAttempt(t *testing.T) {
	t.Run("reported", func(t *testing.T) {
		f := newResolverFixture(t)
		run := f.implementingRun(t, "alice", "reported", "project", "fixture", "")
		attempt := run.begin(t, "U1")
		worker := run.worker(t, "U1", attempt)
		f.requireStatuses(t, []reportCase{{"before the report", worker.Token, attempt, 204}})
		run.report(t, attempt)
		f.requireStatuses(t, []reportCase{{"after the report", worker.Token, attempt, 403}})
		f.requireAuthorized(t, attempt)
	})
	t.Run("failed at the limit", func(t *testing.T) {
		f := newResolverFixture(t)
		run := f.implementingRun(t, "alice", "limit", "project", "fixture", `{"max_task_attempts":1}`)
		attempt := run.begin(t, "U1")
		worker := run.worker(t, "U1", attempt)
		f.requireStatuses(t, []reportCase{{"before the failure", worker.Token, attempt, 204}})
		control, successor := run.fail(t, attempt)
		if successor != "" || control.Position.State != implementation.RunStateBudgetExhausted {
			t.Fatalf("limit fixture: successor %q, position %+v", successor, control.Position)
		}
		f.requireStatuses(t, []reportCase{{"after the failure at the limit", worker.Token, attempt, 403}})
		f.requireAuthorized(t, attempt)
	})
	t.Run("revoked by a run stop", func(t *testing.T) {
		f := newResolverFixture(t)
		run := f.implementingRun(t, "alice", "stopped", "project", "fixture", "")
		u1, u3 := run.begin(t, "U1"), run.begin(t, "U3")
		u1Worker, u3Worker := run.worker(t, "U1", u1), run.worker(t, "U3", u3)
		f.requireStatuses(t, []reportCase{{"U1 before the stop", u1Worker.Token, u1, 204}, {"U3 before the stop", u3Worker.Token, u3, 204}})
		control, err := f.control.Stop(t.Context(), run.id, run.version, repository.RunStopRequest{Event: implementation.RunEventBlock, Code: implementation.StopNoDeliverable, Message: "stopped"})
		run.next(t, control, err, "stop")
		if control.Position.State != implementation.RunStateBlocked {
			t.Fatalf("stop fixture: position %+v", control.Position)
		}
		f.requireStatuses(t, []reportCase{{"U1 after the stop", u1Worker.Token, u1, 403}, {"U3 after the stop", u3Worker.Token, u3, 403}})
		f.requireAuthorized(t, u1, u3)
	})
	t.Run("unknown attempt", func(t *testing.T) {
		f := newResolverFixture(t)
		run := f.implementingRun(t, "alice", "unknown", "project", "fixture", "")
		attempt := run.begin(t, "U1")
		worker := run.worker(t, "U1", attempt)
		_, second := run.fail(t, attempt)
		_, staleBody := f.post(t, worker.Token, attempt, "{}", nil, nil)
		for _, id := range []string{"absent", "U1", run.id, strings.ToUpper(second)} {
			ghost := run.worker(t, "U1", id)
			for _, token := range []string{worker.Token, ghost.Token} {
				code, body := f.post(t, token, id, "{}", nil, nil)
				if code != 403 || body != staleBody {
					t.Fatalf("unknown attempt %q: status %d body %q, want 403 %q", id, code, body, staleBody)
				}
			}
		}
		f.requireAuthorized(t)
	})
}

// Payload, header and query claims about role, owner, attempt or current attempt
// change no decision: the target comes only from the store.
func TestRunResolverHTTPIgnoresSpoofedClaims(t *testing.T) {
	f := newResolverFixture(t)
	run := f.implementingRun(t, "alice", "spoof", "project", "fixture", "")
	first := run.begin(t, "U1")
	_, second := run.fail(t, first)
	firstWorker, secondWorker := run.worker(t, "U1", first), run.worker(t, "U1", second)
	cases := []struct {
		name               string
		token, credAttempt string
		attempt            string
		want               int
	}{
		{"attempt-1 credential on its URL", firstWorker.Token, first, first, 403},
		{"attempt-1 credential on attempt-2 URL", firstWorker.Token, first, second, 403},
		{"attempt-2 credential on attempt-1 URL", secondWorker.Token, second, first, 403},
		{"current attempt-2", secondWorker.Token, second, second, 204},
	}
	var authorized []string
	for _, c := range cases {
		// Claims that would make the request look authorized, and the opposite.
		for _, claim := range []struct{ role, owner, attempt, current string }{
			{"implementer", "alice", c.credAttempt, c.attempt},
			{"reviewer", "mallory", c.attempt, "none"},
		} {
			body := `{"candidate_commit":"` + resolverCommit + `","role":"` + claim.role + `","owner_id":"` + claim.owner +
				`","run_id":"` + run.id + `","task_id":"U1","attempt_id":"` + claim.attempt + `","current_attempt":"` + claim.current +
				`","current_attempt_id":"` + claim.current + `","status":"PASS"}`
			header := http.Header{"X-Role": {claim.role}, "X-Owner-Id": {claim.owner}, "X-Caller-Id": {claim.owner},
				"X-Attempt-Id": {claim.attempt}, "X-Current-Attempt": {claim.current}, "X-Current-Attempt-Id": {claim.current}}
			query := url.Values{"role": {claim.role}, "owner_id": {claim.owner}, "attempt": {claim.attempt}, "attempt_id": {claim.attempt},
				"current_attempt": {claim.current}, "current_attempt_id": {claim.current}}
			for _, variant := range []struct {
				name   string
				body   string
				header http.Header
				query  url.Values
			}{
				{"none", `{"candidate_commit":"` + resolverCommit + `"}`, nil, nil},
				{"body", body, nil, nil},
				{"headers", "{}", header, nil},
				{"query", "{}", nil, query},
				{"all", body, header, query},
			} {
				code, _ := f.post(t, c.token, c.attempt, variant.body, variant.header, variant.query)
				if code != c.want {
					t.Fatalf("%s with %s claims %+v: status %d, want %d", c.name, variant.name, claim, code, c.want)
				}
				if code == 204 {
					authorized = append(authorized, c.attempt)
				}
			}
		}
	}
	f.requireAuthorized(t, authorized...)
	if len(authorized) != 10 {
		t.Fatalf("positive control authorized %d requests, want 10", len(authorized))
	}
}

// Run, project and profile come from the addressed attempt's run, so a credential
// for another run, or naming the right attempt with another run's scope, is denied.
func TestRunResolverHTTPCrossRunAndOwner(t *testing.T) {
	f := newResolverFixture(t)
	runA := f.implementingRun(t, "alice", "cross-a", "project", "fixture", "")
	runB := f.implementingRun(t, "bob", "cross-b", "other-project", "other-profile", "")
	a, b := runA.begin(t, "U1"), runB.begin(t, "U1")

	for _, want := range []authority.Target{
		{ProjectID: "project", ProfileID: "fixture", OwnerID: "alice", RunID: runA.id, TaskID: "U1", AttemptID: a, CurrentAttemptID: a},
		{ProjectID: "other-project", ProfileID: "other-profile", OwnerID: "bob", RunID: runB.id, TaskID: "U1", AttemptID: b, CurrentAttemptID: b},
	} {
		got, err := f.resolver.ResolveAttemptTarget(t.Context(), want.AttemptID)
		if err != nil || got != want {
			t.Fatalf("target:\n got %+v (%v)\nwant %+v", got, err, want)
		}
	}

	workerA := runA.worker(t, "U1", a)
	runAScopeOnB := f.worker(t, authority.WorkerScope{ProjectID: "project", ProfileID: "fixture", RunID: runA.id, TaskID: "U1", AttemptID: b})
	projectAOnB := f.worker(t, authority.WorkerScope{ProjectID: "project", ProfileID: "fixture", RunID: runB.id, TaskID: "U1", AttemptID: b})
	profileAOnB := f.worker(t, authority.WorkerScope{ProjectID: "other-project", ProfileID: "fixture", RunID: runB.id, TaskID: "U1", AttemptID: b})
	workerB := runB.worker(t, "U1", b)
	alice, err := f.credentials.Issue(t.Context(), authority.Grant{SubjectID: "alice", Kind: authority.Caller, ExpiresAt: f.now.Add(time.Hour),
		CallerScopes: []authority.CallerScope{{ProjectID: "project", ProfileID: "fixture", Operations: []authority.Operation{authority.SubmitRun, authority.ReadRun}}}})
	if err != nil {
		t.Fatal(err)
	}
	f.requireStatuses(t, []reportCase{
		{"run A worker on run B attempt", workerA.Token, b, 403},
		{"run A scope naming run B attempt", runAScopeOnB.Token, b, 403},
		{"run B attempt with run A project", projectAOnB.Token, b, 403},
		{"run B attempt with run A profile", profileAOnB.Token, b, 403},
		{"run B worker on run A attempt", workerB.Token, a, 403},
		{"owner caller credential", alice.Token, a, 403},
		{"run A worker", workerA.Token, a, 204},
		{"run B worker", workerB.Token, b, 204},
	})
	f.requireAuthorized(t, a, b)
}
