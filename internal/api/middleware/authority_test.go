package middleware

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"granja/internal/authority"
	"granja/internal/repository"
)

type authorityFixture struct {
	db          *sql.DB
	credentials *repository.CredentialRepository
	now         time.Time
}

func newAuthorityFixture(t *testing.T) *authorityFixture {
	t.Helper()
	db, err := repository.OpenSQLite(filepath.Join(t.TempDir(), "authority.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := repository.RunMigrations(t.Context(), db, "../../../migrations"); err != nil {
		t.Fatal(err)
	}
	f := &authorityFixture{db: db, now: time.Date(2026, 11, 14, 16, 0, 0, 0, time.UTC)}
	f.credentials, err = repository.NewCredentialRepository(db, func() time.Time { return f.now })
	if err != nil {
		t.Fatal(err)
	}
	return f
}
func (f *authorityFixture) issue(t *testing.T, subject string, ops ...authority.Operation) *repository.IssuedCredential {
	t.Helper()
	issued, err := f.credentials.Issue(t.Context(), authority.Grant{SubjectID: subject, Kind: authority.Caller, ExpiresAt: f.now.Add(time.Hour), CallerScopes: []authority.CallerScope{{ProjectID: "project", ProfileID: "fixture", Operations: ops}}})
	if err != nil {
		t.Fatal(err)
	}
	return issued
}
func TestAuthorityHTTPHeadersAndFailureClosed(t *testing.T) {
	f := newAuthorityFixture(t)
	issued := f.issue(t, "alice", authority.ReadRun)
	effects, resolutions := 0, 0
	resolver := func(ctx context.Context, r *http.Request, p authority.Principal) (authority.Target, error) {
		resolutions++
		return authority.Target{ProjectID: "project", ProfileID: "fixture", RunID: "run", OwnerID: "alice"}, nil
	}
	wrap, err := RequireCredential(f.credentials, authority.ReadRun, resolver)
	if err != nil {
		t.Fatal(err)
	}
	handler := wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p, ok := AuthenticatedPrincipal(r.Context())
		if !ok || p.Grant.SubjectID != "alice" {
			t.Error("missing server principal")
		}
		effects++
		w.WriteHeader(http.StatusNoContent)
	}))
	for name, header := range map[string]http.Header{
		"missing": {}, "wrong scheme": {"Authorization": {"Basic " + issued.Token}}, "two values": {"Authorization": {"Bearer " + issued.Token, "Bearer " + issued.Token}},
		"two casings":  {"Authorization": {"Bearer " + issued.Token}, "authorization": {"Bearer " + issued.Token}},
		"comma joined": {"Authorization": {"Bearer " + issued.Token + ", Bearer " + issued.Token}}, "extra space": {"Authorization": {"Bearer  " + issued.Token}},
		"malformed": {"Authorization": {"Bearer bad"}},
	} {
		t.Run(name, func(t *testing.T) {
			req := httptest.NewRequest("GET", "/read?token=ignored", strings.NewReader(`{"role":"admin"}`))
			req.Header = header
			req.AddCookie(&http.Cookie{Name: "token", Value: issued.Token})
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != 401 || effects != 0 || resolutions != 0 || rec.Header().Get("WWW-Authenticate") != "Bearer" {
				t.Fatal("invalid credential reached resolver/handler or wrong response")
			}
		})
	}
	req := httptest.NewRequest("GET", "/read", nil)
	req.Header.Set("Authorization", "bEaReR "+issued.Token)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != 204 || effects != 1 {
		t.Fatal("valid request rejected")
	}
	if err := f.credentials.Revoke(t.Context(), issued.ID); err != nil {
		t.Fatal(err)
	}
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != 401 || effects != 1 || resolutions != 1 {
		t.Fatal("revocation did not block next request")
	}
	fresh := f.issue(t, "alice", authority.ReadRun)
	req.Header.Set("Authorization", "Bearer "+fresh.Token)
	f.now = f.now.Add(time.Hour)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != 401 || effects != 1 {
		t.Fatal("expired credential reached handler")
	}
	f.now = f.now.Add(-time.Hour)
	if err := f.db.Close(); err != nil {
		t.Fatal(err)
	}
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != 503 || effects != 1 || strings.Contains(rec.Body.String(), "database") {
		t.Fatal("store failure did not fail closed generically")
	}
}
func TestAuthorityHTTPResolverAndRevocationRace(t *testing.T) {
	f := newAuthorityFixture(t)
	issued := f.issue(t, "alice", authority.ReadRun)
	effects := 0
	for _, test := range []struct {
		name    string
		failure error
		revoke  bool
		want    int
	}{
		{"missing resource", authority.ErrResourceNotFound, false, 404}, {"storage fault", errors.New("private fixture error"), false, 503}, {"revoked during resolution", nil, true, 401},
	} {
		t.Run(test.name, func(t *testing.T) {
			resolver := func(ctx context.Context, r *http.Request, p authority.Principal) (authority.Target, error) {
				if test.revoke {
					if err := f.credentials.Revoke(ctx, issued.ID); err != nil {
						t.Error(err)
					}
				}
				return authority.Target{ProjectID: "project", ProfileID: "fixture", OwnerID: "alice", RunID: "run"}, test.failure
			}
			wrap, err := RequireCredential(f.credentials, authority.ReadRun, resolver)
			if err != nil {
				t.Fatal(err)
			}
			handler := wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { effects++ }))
			req := httptest.NewRequest("GET", "/read", nil)
			req.Header.Set("Authorization", "Bearer "+issued.Token)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != test.want || effects != 0 || strings.Contains(rec.Body.String(), "private") {
				t.Fatal("resolver failure/revocation leaked or reached handler")
			}
		})
	}
	if _, err := RequireCredential(f.credentials, authority.Operation("PASS"), nil); err == nil {
		t.Fatal("invalid middleware configuration accepted")
	}
}

func TestAuthorityHTTPOperationDenied(t *testing.T) {
	f := newAuthorityFixture(t)
	issued := f.issue(t, "alice", authority.ReadRun)
	for _, operation := range []authority.Operation{authority.SubmitRun, authority.ReadArtifact} {
		t.Run(string(operation), func(t *testing.T) {
			wrap, err := RequireCredential(f.credentials, operation, func(context.Context, *http.Request, authority.Principal) (authority.Target, error) {
				return authority.Target{ProjectID: "project", ProfileID: "fixture", RunID: "run", OwnerID: "alice", ArtifactID: "artifact"}, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			effects := 0
			handler := wrap(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { effects++ }))
			request := httptest.NewRequest("POST", "/fixture", nil)
			request.Header.Set("Authorization", "Bearer "+issued.Token)
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			want := http.StatusForbidden
			if operation.ReadOnly() {
				want = http.StatusNotFound
			}
			if response.Code != want || effects != 0 {
				t.Fatal("matching caller tuple bypassed operation scope")
			}
		})
	}
}

func TestAuthorityHTTPExpiryBetweenChecks(t *testing.T) {
	f := newAuthorityFixture(t)
	issued := f.issue(t, "alice", authority.ReadRun)
	reads := 0
	store, err := repository.NewCredentialRepository(f.db, func() time.Time {
		reads++
		if reads >= 3 {
			return f.now.Add(time.Hour)
		}
		return f.now
	})
	if err != nil {
		t.Fatal(err)
	}
	wrap, err := RequireCredential(store, authority.ReadRun, func(context.Context, *http.Request, authority.Principal) (authority.Target, error) {
		return authority.Target{ProjectID: "project", ProfileID: "fixture", RunID: "run", OwnerID: "alice"}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	effects := 0
	handler := wrap(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { effects++ }))
	request := httptest.NewRequest("GET", "/run", nil)
	request.Header.Set("Authorization", "Bearer "+issued.Token)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != 401 || effects != 0 {
		t.Fatalf("expiry between checks: status=%d effects=%d", response.Code, effects)
	}
}
