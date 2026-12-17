package middleware

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"granja/internal/authority"
)

func TestOperatorWriteDenied(t *testing.T) {
	f := newAuthorityFixture(t)
	c, err := f.credentials.Issue(t.Context(), authority.Grant{SubjectID: "observer", Kind: authority.Operator, ExpiresAt: f.now.Add(time.Hour), OperatorScope: &authority.OperatorScope{Operations: []authority.Operation{authority.ObserveFactory}}})
	if err != nil {
		t.Fatal(err)
	}
	for _, op := range []authority.Operation{authority.SubmitRun, authority.ReportAttempt} {
		wrap, err := RequireCredential(f.credentials, op, func(context.Context, *http.Request, authority.Principal) (authority.Target, error) {
			return authority.Target{ProjectID: "project", ProfileID: "fixture", RunID: "run"}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, "/write", nil)
		req.Header.Set("Authorization", "Bearer "+c.Token)
		w := httptest.NewRecorder()
		wrap(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Fatal("write reached") })).ServeHTTP(w, req)
		var body struct {
			Version string `json:"api_version"`
			Error   struct {
				Code, Message string
				Details       []json.RawMessage
			}
		}
		if w.Code != 403 || w.Header().Get("Content-Type") != "application/json" || json.Unmarshal(w.Body.Bytes(), &body) != nil || body.Version != "granja/v1" || body.Error.Code != "forbidden" || body.Error.Message == "" || body.Error.Details == nil {
			t.Fatalf("%s: expected §6 forbidden", op)
		}
	}
}
