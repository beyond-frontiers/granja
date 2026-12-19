package api

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"granja/internal/authority"
	"granja/internal/implementation"
	"granja/internal/observation"
	"granja/internal/repository"
)

// truncatedFigures are the figures TS1's test pins for truncated-m-a-m-b.json
// (internal/observation/testdata/cases.json): its two kept call records and
// one kept tool record plus its aggregates.
const truncatedFigures = `{"models":["m-a","m-b"],"calls":5,"input_tokens":900,"output_tokens":90,"retries":2,
	"tools":{"read":{"calls":3,"by_outcome":{"success":3},"not_recorded":0},"edit":{"calls":1,"by_outcome":{},"not_recorded":1}}}`

// Console plan Verification "Invocation trace states" at the endpoint: three
// ended planning invocations (accepted TS1 fixture summary, rejected oversized,
// none) and one whose claim is active (awaiting), both summaries written by
// trace ingest through RecordTraceSummary. Only the accepted invocation
// exposes figures, and they are TS1's exact values for its fixture.
func TestOperatorInvocationTraceStates(t *testing.T) {
	ctx := t.Context()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	db, err := repository.OpenSQLite(filepath.Join(t.TempDir(), "operator.db"))
	check(err)
	defer db.Close()
	check(repository.RunMigrations(ctx, db, "../../migrations"))
	now := time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	creds, err := repository.NewCredentialRepository(db, clock)
	check(err)
	console, err := repository.NewRunConsole(db)
	check(err)
	runs, err := repository.NewRunControlRepository(db, clock)
	check(err)
	router, err := NewRouter(slog.New(slog.DiscardHandler), Handlers{}, RunRepositories{Runs: runs, Credentials: creds, Console: console}, clock)
	check(err)
	issue := func(g authority.Grant) string {
		t.Helper()
		g.ExpiresAt = now.Add(time.Hour)
		c, err := creds.Issue(ctx, g)
		check(err)
		return c.Token
	}
	operator := issue(authority.Grant{Kind: authority.Operator, SubjectID: "observer",
		OperatorScope: &authority.OperatorScope{Operations: []authority.Operation{authority.ObserveFactory}}})
	caller := issue(authority.Grant{SubjectID: "owner", Kind: authority.Caller, CallerScopes: []authority.CallerScope{{
		ProjectID: "project", ProfileID: "fixture", Operations: []authority.Operation{authority.ReadRun},
	}}})

	limits := implementation.ResolvedLimits{
		MaxPlanningAttempts: 4, MaxTaskAttempts: 3, ImplementationTimeoutSeconds: 120,
		EvaluationTimeoutSeconds: 60, RunTimeoutSeconds: 3600, ModelCostUSDCents: 100, CITimeoutSeconds: 60,
	}
	policy := repository.AdmissionPolicy{ProfileID: "fixture", Revision: "r1", Defaults: limits, Ceilings: limits, Snapshot: []byte(`{}`)}
	raw := `{"api_version":"granja/v1","target":{"project_id":"project"},"input":{"kind":"document","format":"text","content":"brief"}}`
	admission, err := repository.NewRunAdmissionRepository(db).Admit(ctx, "owner", "traces", []byte(raw), policy, now)
	check(err)
	runID := admission.Receipt.RunID
	s, err := runs.Start(ctx, runID, 1)
	check(err)
	s, err = runs.RecordPreparation(ctx, runID, s.Version, "0123456789abcdef0123456789abcdef01234567")
	check(err)
	// claim begins a planning invocation and claims it; started also records its start running.
	claim := func(id string) *repository.DispatchClaim {
		t.Helper()
		s, _, err = runs.BeginInvocation(ctx, runID, s.Version, repository.InvocationRequest{ID: id, Kind: repository.InvocationPlanning})
		check(err)
		_, c, err := runs.Claim(ctx, runID, repository.ClaimRequest{
			InvocationID: id, Owner: "owner", Capacity: 10, Lease: 30 * time.Second, Connector: "fixture",
			WorkspaceRef: "workspace/fixture", ManifestSHA256: "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
		})
		check(err)
		_, err = runs.RecordDispatch(ctx, c.Fence(), c.StartOperationID)
		check(err)
		_, err = runs.RecordEffectOutcome(ctx, c.Fence(), c.StartOperationID, implementation.EffectObservationRunning, "env-"+id)
		check(err)
		return c
	}
	summary, err := os.ReadFile("../observation/testdata/truncated-m-a-m-b.json")
	check(err)
	ingest := observation.TraceIngest(runs.RecordTraceSummary)
	for id, payload := range map[string][]byte{
		"plan-accepted": summary,
		"plan-rejected": append(bytes.Repeat([]byte(" "), observation.MaxTraceSummaryBytes), summary...),
		"plan-none":     nil,
	} {
		c := claim(id)
		if payload != nil {
			outcome, _, err := ingest.IngestTraceSummary(ctx, c.Fence(), payload)
			if err != nil || outcome != repository.TraceStored {
				t.Fatalf("%s: %v, %v", id, outcome, err)
			}
		}
		s, err = runs.EndClaim(ctx, c.Fence(), true)
		check(err)
	}
	claim("plan-awaiting")

	get := func(path, token string, status int) []byte {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "/api/operator/v1/"+path, nil)
		req.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		if w.Code != status || w.Header().Get("Content-Type") != "application/json" || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("%s: status %d headers %v; want %d protected JSON\n%s", path, w.Code, w.Header(), status, w.Body)
		}
		return w.Body.Bytes()
	}
	type trace struct {
		Status string  `json:"status"`
		Reason *string `json:"reason"`
	}
	type invocationBody struct {
		APIVersion string `json:"api_version"`
		RunID      string `json:"run_id"`
		Invocation struct {
			ID     string `json:"id"`
			Kind   string `json:"kind"`
			Role   string `json:"role"`
			Claims []struct {
				State string `json:"state"`
			} `json:"claims"`
			Effects []json.RawMessage `json:"effects"`
			Trace   trace             `json:"trace"`
		} `json:"invocation"`
		Figures json.RawMessage `json:"figures"`
	}
	oversized := "oversized"
	want := map[string]struct {
		trace   trace
		claim   string
		figures string
	}{
		"plan-accepted": {trace{Status: "accepted"}, "ended", truncatedFigures},
		"plan-rejected": {trace{Status: "rejected", Reason: &oversized}, "ended", "null"},
		"plan-none":     {trace{Status: "none"}, "ended", "null"},
		"plan-awaiting": {trace{Status: "awaiting"}, "active", "null"},
	}

	snapshot := func() (changes int64) {
		check(db.QueryRow(`SELECT total_changes()`).Scan(&changes))
		return changes
	}
	db.SetMaxOpenConns(1)
	before := snapshot()

	var detail struct {
		Invocations []struct {
			ID    string `json:"id"`
			Trace trace  `json:"trace"`
		} `json:"invocations"`
	}
	check(json.Unmarshal(get("runs/"+runID, operator, http.StatusOK), &detail))
	if len(detail.Invocations) != len(want) {
		t.Fatalf("run detail invocations: %+v", detail.Invocations)
	}
	for _, i := range detail.Invocations {
		if !reflect.DeepEqual(i.Trace, want[i.ID].trace) {
			t.Fatalf("run detail %s trace %+v, want %+v", i.ID, i.Trace, want[i.ID].trace)
		}
	}

	for _, id := range []string{"plan-accepted", "plan-rejected", "plan-none", "plan-awaiting"} {
		w := want[id]
		var body invocationBody
		check(json.Unmarshal(get("runs/"+runID+"/invocations/"+id, operator, http.StatusOK), &body))
		if body.APIVersion != "granja/v1" || body.RunID != runID || body.Invocation.ID != id || body.Invocation.Kind != "planning" ||
			body.Invocation.Role != "planner" || len(body.Invocation.Claims) != 1 || body.Invocation.Claims[0].State != w.claim ||
			len(body.Invocation.Effects) != 1 {
			t.Fatalf("%s control facts: %+v", id, body)
		}
		if !reflect.DeepEqual(body.Invocation.Trace, w.trace) {
			t.Fatalf("%s trace %+v, want %+v", id, body.Invocation.Trace, w.trace)
		}
		if !sameJSON(t, body.Figures, []byte(w.figures)) {
			t.Fatalf("%s (%s) figures:\n got %s\nwant %s", id, w.trace.Status, body.Figures, w.figures)
		}
	}

	missing := get("runs/absent", operator, http.StatusNotFound)
	for _, path := range []string{"runs/" + runID + "/invocations/absent", "runs/absent/invocations/plan-accepted"} {
		if got := get(path, operator, http.StatusNotFound); !bytes.Equal(got, missing) {
			t.Fatalf("%s: %s, want the not-found body %s", path, got, missing)
		}
	}
	path := "runs/" + runID + "/invocations/plan-accepted"
	if got := get(path, caller, http.StatusNotFound); !bytes.Equal(got, missing) {
		t.Fatalf("caller credential: %s", got)
	}
	get(path, "", http.StatusUnauthorized)
	if after := snapshot(); after != before {
		t.Fatalf("GET wrote rows: total_changes %d -> %d", before, after)
	}
}

func sameJSON(t *testing.T, got, want []byte) bool {
	t.Helper()
	var a, b any
	if err := json.Unmarshal(got, &a); err != nil {
		t.Fatalf("decode %s: %v", got, err)
	}
	if err := json.Unmarshal(want, &b); err != nil {
		t.Fatalf("decode %s: %v", want, err)
	}
	return reflect.DeepEqual(a, b)
}
