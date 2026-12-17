package api

import (
	"crypto/sha256"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"granja/internal/authority"
	"granja/internal/implementation"
	"granja/internal/repository"
)

func TestOperatorHTTP(t *testing.T) {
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
	db.SetMaxOpenConns(1)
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
	issue := func(g authority.Grant) *repository.IssuedCredential {
		t.Helper()
		g.ExpiresAt = now.Add(time.Hour)
		c, err := creds.Issue(ctx, g)
		check(err)
		return c
	}
	grant := authority.Grant{Kind: authority.Operator, SubjectID: "observer", OperatorScope: &authority.OperatorScope{Operations: []authority.Operation{authority.ObserveFactory}}}
	operator := issue(grant)
	get := func(path, token string, status int) string {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "/api/operator/v1/"+path, nil)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		if w.Code != status {
			t.Fatalf("%s: got %d want %d", path, w.Code, status)
		}
		if w.Header().Get("Content-Type") != "application/json" || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("%s: missing protected JSON headers", path)
		}
		if status == 401 && w.Header().Get("WWW-Authenticate") != "Bearer" {
			t.Fatal("missing challenge")
		}
		var response struct {
			Version string `json:"api_version"`
			Error   *struct {
				Code, Message string
				Details       []json.RawMessage
			}
		}
		check(json.Unmarshal(w.Body.Bytes(), &response))
		if response.Version != "granja/v1" {
			t.Fatal("missing version")
		}
		if status != 200 {
			e := response.Error
			code := map[int]string{401: "unauthenticated", 404: "not_found", 422: "invalid_request", 503: "unavailable"}[status]
			if e == nil || e.Code != code || e.Message == "" || e.Details == nil || strings.Contains(w.Body.String(), "private") {
				t.Fatal("invalid or leaking error body")
			}
		}
		return w.Body.String()
	}
	if !strings.Contains(get("runs", operator.Token, 200), repository.NoRunsRecorded) {
		t.Fatal("empty DB message missing")
	}

	limits := implementation.ResolvedLimits{
		MaxPlanningAttempts: 2, MaxTaskAttempts: 3, ImplementationTimeoutSeconds: 120,
		EvaluationTimeoutSeconds: 60, RunTimeoutSeconds: 3600, ModelCostUSDCents: 100, CITimeoutSeconds: 60,
	}
	policy := repository.AdmissionPolicy{ProfileID: "fixture", Revision: "r1", Defaults: limits, Ceilings: limits, Snapshot: []byte(`{}`)}
	admission := repository.NewRunAdmissionRepository(db)
	admit := func(project string) string {
		t.Helper()
		raw := `{"api_version":"granja/v1","target":{"project_id":"` + project + `"},"input":{"kind":"document","format":"text","content":"private"}}`
		a, err := admission.Admit(ctx, "owner", project, []byte(raw), policy, now)
		check(err)
		return a.Receipt.RunID
	}
	id, other := admit("project"), admit("other")
	caller := issue(authority.Grant{SubjectID: "owner", Kind: authority.Caller, CallerScopes: []authority.CallerScope{{
		ProjectID: "project", ProfileID: "fixture", Operations: []authority.Operation{authority.ReadRun},
	}}})
	worker := issue(authority.Grant{SubjectID: "worker", Kind: authority.Worker, WorkerScope: &authority.WorkerScope{
		ProjectID: "project", ProfileID: "fixture", RunID: id, TaskID: "task", AttemptID: "attempt",
		Operations: []authority.Operation{authority.ReportAttempt},
	}})
	revoked := issue(grant)
	check(creds.Revoke(ctx, revoked.ID))
	corrupt := "granja_" + strings.Repeat("A", 43)
	hash := sha256.Sum256([]byte(corrupt))
	grant.ExpiresAt = now.Add(time.Hour)
	raw, err := json.Marshal(grant)
	check(err)
	_, err = db.Exec(`INSERT INTO factory_credentials(id,token_hash,grant_json) VALUES('bad',?,?)`, hash[:], append(raw[:len(raw)-1], []byte(`,"private":true}`)...))
	check(err)

	// The single connection's total_changes also detects writes outside the run tables.
	snapshot := func() (s [5]int64) {
		check(db.QueryRow(`SELECT total_changes(),
			(SELECT count(*) FROM implementation_transitions),
			(SELECT count(*) FROM implementation_effects),
			(SELECT count(*) FROM implementation_spend),version
			FROM implementation_run_control WHERE run_id=?`, id).Scan(&s[0], &s[1], &s[2], &s[3], &s[4]))
		return s
	}
	before := snapshot()
	missing := get("runs/absent", operator.Token, 404)
	for _, path := range []string{"runs", "runs/" + id, "factory"} {
		get(path, "", 401)
		get(path, revoked.Token, 401)
		get(path, corrupt, 503)
		for _, c := range []*repository.IssuedCredential{caller, worker} {
			if get(path, c.Token, 404) != missing {
				t.Fatalf("%s: distinguishable denial", path)
			}
		}
		for range 2 {
			body := get(path, operator.Token, 200)
			if !strings.Contains(body, id) || strings.Contains(body, "private") {
				t.Fatal("missing run or exposed input")
			}
		}
	}
	detail := get("runs/"+other, operator.Token, 200)
	for _, fragment := range []string{`"tasks":[]`, `"timeline":[]`, `"delivery":null`, `"outcomes":[]`, `"phase":"queued"`, `"base_commit":null`, `"model_cost_usd_cents":0`} {
		if !strings.Contains(detail, fragment) {
			t.Fatalf("missing %s", fragment)
		}
	}
	if body := get("runs?state=queued&project=other", operator.Token, 200); !strings.Contains(body, other) || strings.Contains(body, id) {
		t.Fatal("project filter")
	}
	if body := get("runs?state=running", operator.Token, 200); !strings.Contains(body, `"runs":[]`) || strings.Contains(body, repository.NoRunsRecorded) {
		t.Fatal("state filter")
	}
	get("runs?state=unknown", operator.Token, 422)
	get("runs?state=running&state=queued", operator.Token, 422)
	get("runs?state=unknown", caller.Token, 404)
	if body := get("factory", operator.Token, 200); !strings.Contains(body, `"read_at":"2026-12-16T00:00:00Z"`) || !strings.Contains(body, `"recorded":`) {
		t.Fatal("factory facts or read clock")
	}
	if after := snapshot(); after != before {
		t.Fatalf("GET wrote rows: %v -> %v", before, after)
	}
	now = now.Add(time.Hour)
	get("factory", operator.Token, 401)
	fresh := issue(grant)
	_, err = db.Exec(`ALTER TABLE implementation_transitions RENAME TO private`)
	check(err)
	for _, path := range []string{"runs", "runs/" + id, "factory"} {
		get(path, fresh.Token, 503)
	}
}
