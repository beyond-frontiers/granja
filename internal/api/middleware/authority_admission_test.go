package middleware

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"granja/internal/authority"
	"granja/internal/implementation"
	"granja/internal/repository"
)

// This is deliberately a test-only resource resolver/HTTP composition, not a
// production API or attempt state machine. Run ownership/profile come from real
// retained admission rows; task/current-attempt metadata are controlled fixtures.
func TestAuthorityHTTPAdmissionOwnershipReplayAndWorker(t *testing.T) {
	f := newAuthorityFixture(t)
	limits := implementation.ResolvedLimits{MaxPlanningAttempts: 2, MaxTaskAttempts: 3, MaxFinalRepairRounds: 0, MaxEvaluationRetries: 0, ImplementationTimeoutSeconds: 120, EvaluationTimeoutSeconds: 60, RunTimeoutSeconds: 3600, ModelCostUSDCents: 100, CITimeoutSeconds: 60}
	profiles, err := repository.NewFactoryProfileRepository(f.db, map[string]repository.ProjectProfiles{"project": {DefaultProfileID: "fixture", Revisions: map[string]string{"fixture": "revision-1"}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := profiles.Publish(t.Context(), repository.AdmissionPolicy{ProfileID: "fixture", Revision: "revision-1", Snapshot: json.RawMessage(`{"offline":true}`), Defaults: limits, Ceilings: limits}); err != nil {
		t.Fatal(err)
	}
	var currentProfiles atomic.Pointer[repository.FactoryProfileRepository]
	currentProfiles.Store(profiles)
	var currentAttempt atomic.Value
	currentAttempt.Store("attempt-1")
	var submitEffects, readEffects, workerEffects atomic.Int64
	body := `{"api_version":"granja/v1","target":{"project_id":"project"},"input":{"kind":"document","format":"markdown","content":"Offline authority fixture."}}`

	readTarget := func(ctx context.Context, runID string) (authority.Target, error) {
		var owner string
		var raw, policyRaw []byte
		err := f.db.QueryRowContext(ctx, `SELECT k.caller_id,r.request,r.policy FROM implementation_runs r JOIN implementation_run_keys k ON k.run_id=r.id WHERE r.id=?`, runID).Scan(&owner, &raw, &policyRaw)
		if errors.Is(err, sql.ErrNoRows) {
			return authority.Target{}, authority.ErrResourceNotFound
		}
		if err != nil {
			return authority.Target{}, err
		}
		request, err := implementation.DecodeRequest(raw)
		if err != nil {
			return authority.Target{}, err
		}
		var policy repository.AdmissionPolicy
		if err := json.Unmarshal(policyRaw, &policy); err != nil {
			return authority.Target{}, err
		}
		return authority.Target{ProjectID: request.Target.ProjectID, ProfileID: policy.ProfileID, OwnerID: owner, RunID: runID}, nil
	}
	resolve := func(ctx context.Context, r *http.Request, p authority.Principal) (authority.Target, error) {
		if r.URL.Path == "/submit" {
			raw, err := io.ReadAll(r.Body)
			if err != nil {
				return authority.Target{}, err
			}
			r.Body = io.NopCloser(bytes.NewReader(raw))
			request, err := implementation.DecodeRequest(raw)
			if err != nil {
				return authority.Target{}, err
			}
			digest, err := implementation.RequestDigest(raw)
			if err != nil {
				return authority.Target{}, err
			}
			var runID, oldDigest string
			err = f.db.QueryRowContext(ctx, `SELECT r.id,r.request_digest FROM implementation_run_keys k JOIN implementation_runs r ON r.id=k.run_id WHERE k.caller_id=? AND k.idempotency_key=?`, p.Grant.SubjectID, r.Header.Get("Idempotency-Key")).Scan(&runID, &oldDigest)
			if err == nil && digest == oldDigest {
				return readTarget(ctx, runID)
			}
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return authority.Target{}, err
			}
			profile := request.FactoryProfileID
			if profile == "" {
				profile = "fixture"
			}
			return authority.Target{ProjectID: request.Target.ProjectID, ProfileID: profile}, nil
		}
		target, err := readTarget(ctx, r.URL.Query().Get("run"))
		if err != nil {
			return authority.Target{}, err
		}
		switch r.URL.Path {
		case "/artifact":
			if r.URL.Query().Get("artifact") != "evidence" {
				return authority.Target{}, authority.ErrResourceNotFound
			}
			target.ArtifactID = "evidence"
		case "/worker":
			if r.URL.Query().Get("task") != "task" {
				return authority.Target{}, authority.ErrResourceNotFound
			}
			target.TaskID = "task"
			target.AttemptID = r.URL.Query().Get("attempt")
			target.CurrentAttemptID = currentAttempt.Load().(string)
			if target.AttemptID != "attempt-1" && target.AttemptID != "attempt-2" {
				return authority.Target{}, authority.ErrResourceNotFound
			}
		}
		return target, nil
	}
	mux := http.NewServeMux()
	mount := func(path string, op authority.Operation, next http.HandlerFunc) {
		t.Helper()
		wrap, err := RequireCredential(f.credentials, op, resolve)
		if err != nil {
			t.Fatal(err)
		}
		mux.Handle(path, wrap(next))
	}
	mount("/submit", authority.SubmitRun, func(w http.ResponseWriter, r *http.Request) {
		submitEffects.Add(1)
		p, ok := AuthenticatedPrincipal(r.Context())
		if !ok {
			http.Error(w, "fixture missing principal", 500)
			return
		}
		raw, _ := io.ReadAll(r.Body)
		run, err := currentProfiles.Load().Admit(r.Context(), p.Grant.SubjectID, r.Header.Get("Idempotency-Key"), raw, f.now)
		if err != nil {
			http.Error(w, "fixture admission failed", 500)
			return
		}
		_ = json.NewEncoder(w).Encode(run.Receipt)
	})
	for _, path := range []string{"/run", "/artifact"} {
		op := authority.ReadRun
		if path == "/artifact" {
			op = authority.ReadArtifact
		}
		mount(path, op, func(w http.ResponseWriter, r *http.Request) {
			readEffects.Add(1)
			_, _ = io.WriteString(w, "private retained evidence")
		})
	}
	mount("/worker", authority.ReportAttempt, func(w http.ResponseWriter, r *http.Request) { workerEffects.Add(1); w.WriteHeader(204) })
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	request := func(path, token, raw string) (int, []byte) {
		t.Helper()
		method := "GET"
		if path == "/submit" || strings.HasPrefix(path, "/worker") {
			method = "POST"
		}
		req, err := http.NewRequestWithContext(t.Context(), method, server.URL+path, strings.NewReader(raw))
		if err != nil {
			t.Fatal("build fixture request failed")
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		req.Header.Set("Idempotency-Key", "key")
		req.Header.Set("X-Caller-ID", "bob")
		req.Header.Set("X-Role", "admin")
		response, err := server.Client().Do(req)
		if err != nil {
			t.Fatal("fixture HTTP request failed")
		}
		defer response.Body.Close()
		content, err := io.ReadAll(response.Body)
		if err != nil {
			t.Fatal("read fixture response failed")
		}
		return response.StatusCode, content
	}
	alice := f.issue(t, "alice", authority.SubmitRun, authority.ReadRun, authority.ReadArtifact)
	bob := f.issue(t, "bob", authority.ReadRun, authority.ReadArtifact)
	code, content := request("/submit", alice.Token, body)
	if code != 200 {
		t.Fatal("authorized admission failed")
	}
	var receipt repository.AdmissionReceipt
	if err := json.Unmarshal(content, &receipt); err != nil || receipt.RunID == "" {
		t.Fatal("missing admission receipt")
	}
	var owner string
	if err := f.db.QueryRow(`SELECT caller_id FROM implementation_run_keys WHERE run_id=?`, receipt.RunID).Scan(&owner); err != nil || owner != "alice" {
		t.Fatal("payload/header caller spoofed admission ownership")
	}
	for _, path := range []string{"/run?run=" + receipt.RunID, "/artifact?run=" + receipt.RunID + "&artifact=evidence"} {
		if code, _ := request(path, alice.Token, ""); code != 200 {
			t.Fatal("owner read denied")
		}
		deniedCode, deniedBody := request(path+"&owner=bob&role=admin", bob.Token, `{"owner_id":"bob","role":"admin"}`)
		missingCode, missingBody := request(strings.Replace(path, receipt.RunID, "absent", 1), bob.Token, "")
		if deniedCode != 404 || missingCode != 404 || !bytes.Equal(deniedBody, missingBody) || bytes.Contains(deniedBody, []byte("private")) {
			t.Fatal("cross-owner or existence disclosure")
		}
	}
	for _, test := range []struct{ name, project, profile string }{{"project", "other", "fixture"}, {"profile", "project", "other"}} {
		grant := authority.Grant{SubjectID: "alice", Kind: authority.Caller, ExpiresAt: f.now.Add(time.Hour), CallerScopes: []authority.CallerScope{{ProjectID: test.project, ProfileID: test.profile, Operations: []authority.Operation{authority.SubmitRun, authority.ReadRun, authority.ReadArtifact}}}}
		issued, err := f.credentials.Issue(t.Context(), grant)
		if err != nil {
			t.Fatal(err)
		}
		if code, _ := request("/submit", issued.Token, body); code != 403 {
			t.Fatal("scope denied replay reached admission")
		}
		if code, _ := request("/run?run="+receipt.RunID, issued.Token, ""); code != 404 {
			t.Fatal("scope denied read reached handler")
		}
	}
	if code, _ := request("/submit", alice.Token, strings.Replace(body, `"project_id":"project"`, `"project_id":"other"`, 1)); code != 403 {
		t.Fatal("changed-key request escaped project scope")
	}
	if code, _ := request("/submit", "", body); code != 401 {
		t.Fatal("anonymous submission accepted")
	}
	if submitEffects.Load() != 1 || readEffects.Load() != 2 {
		t.Fatal("denied request caused downstream effect")
	}
	// Internal replay intentionally survives profile removal, but the opt-in
	// boundary still rechecks current credential authority before invoking it.
	emptyProfiles, err := repository.NewFactoryProfileRepository(f.db, map[string]repository.ProjectProfiles{})
	if err != nil {
		t.Fatal(err)
	}
	currentProfiles.Store(emptyProfiles)
	replacement, err := f.credentials.Rotate(t.Context(), alice.ID, f.now.Add(2*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if code, _ := request("/submit", alice.Token, body); code != 401 {
		t.Fatal("rotated credential replayed")
	}
	code, content = request("/submit", replacement.Token, body)
	var replay repository.AdmissionReceipt
	if code != 200 || json.Unmarshal(content, &replay) != nil || replay.RunID != receipt.RunID {
		t.Fatal("authorized replay did not preserve original receipt")
	}
	if err := f.credentials.Revoke(t.Context(), replacement.ID); err != nil {
		t.Fatal(err)
	}
	if code, _ := request("/submit", replacement.Token, body); code != 401 {
		t.Fatal("revoked credential replayed")
	}
	if submitEffects.Load() != 2 {
		t.Fatal("revoked replay reached handler")
	}

	worker := func(attempt string) *repository.IssuedCredential {
		t.Helper()
		issued, err := f.credentials.Issue(t.Context(), authority.Grant{SubjectID: "worker", Kind: authority.Worker, ExpiresAt: f.now.Add(time.Hour), WorkerScope: &authority.WorkerScope{ProjectID: "project", ProfileID: "fixture", RunID: receipt.RunID, TaskID: "task", AttemptID: attempt, Operations: []authority.Operation{authority.ReportAttempt}}})
		if err != nil {
			t.Fatal(err)
		}
		return issued
	}
	oldWorker, newWorker := worker("attempt-1"), worker("attempt-2")
	workerPath := func(attempt string) string { return "/worker?run=" + receipt.RunID + "&task=task&attempt=" + attempt }
	payload := `{"role":"reviewer","owner_id":"alice","status":"PASS","attempt_id":"attempt-2"}`
	if code, _ := request(workerPath("attempt-1"), oldWorker.Token, payload); code != 204 {
		t.Fatal("current worker denied")
	}
	currentAttempt.Store("attempt-2")
	for _, test := range []struct{ token, attempt string }{{oldWorker.Token, "attempt-1"}, {oldWorker.Token, "attempt-2"}, {newWorker.Token, "attempt-1"}, {bob.Token, "attempt-2"}} {
		if code, _ := request(workerPath(test.attempt), test.token, payload); code != 403 {
			t.Fatal("stale/cross-kind worker payload acquired authority")
		}
	}
	if code, _ := request(workerPath("attempt-2"), newWorker.Token, payload); code != 204 {
		t.Fatal("replacement worker denied")
	}
	if code, _ := request("/run?run="+receipt.RunID, newWorker.Token, ""); code != 404 {
		t.Fatal("worker read caller resource")
	}
	if workerEffects.Load() != 2 {
		t.Fatal("denied worker request caused effect")
	}
	var count int
	var state string
	if err := f.db.QueryRow(`SELECT count(*),min(state) FROM implementation_runs`).Scan(&count, &state); err != nil || count != 1 || state != "queued" {
		t.Fatal("authority created unauthorized run or accepted PASS as success")
	}
}
