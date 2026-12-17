package authority

import (
	"testing"
	"time"
)

func operatorGrant() Grant {
	return Grant{
		SubjectID: "observer", Kind: Operator, ExpiresAt: callerGrant().ExpiresAt,
		OperatorScope: &OperatorScope{Operations: []Operation{ObserveFactory}},
	}
}

func TestOperatorGrant(t *testing.T) {
	g := operatorGrant()
	now := g.ExpiresAt.Add(-time.Hour)
	if Operator != "operator" || ObserveFactory != "factory.observe" || !ObserveFactory.Valid() || !ObserveFactory.ReadOnly() {
		t.Fatal("operator must have a valid read-only factory.observe operation")
	}
	if err := ValidateGrant(g, now); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*Grant){
		"missing scope":    func(g *Grant) { g.OperatorScope = nil },
		"empty operations": func(g *Grant) { g.OperatorScope.Operations = nil },
		"caller scope":     func(g *Grant) { g.CallerScopes = callerGrant().CallerScopes },
		"worker scope":     func(g *Grant) { g.WorkerScope = workerGrant().WorkerScope },
		"no expiry":        func(g *Grant) { g.ExpiresAt = time.Time{} },
		"expired":          func(g *Grant) { g.ExpiresAt = now },
	} {
		t.Run(name, func(t *testing.T) {
			g := operatorGrant()
			change(&g)
			if ValidateGrant(g, now) != ErrInvalidGrant {
				t.Fatal("invalid operator accepted")
			}
		})
	}
	for _, op := range []Operation{SubmitRun, ReadRun, ReadArtifact, ReportAttempt, ObserveFactory, "transcript.read"} {
		t.Run(string(op), func(t *testing.T) {
			g := operatorGrant()
			g.OperatorScope.Operations = append(g.OperatorScope.Operations, op)
			if ValidateGrant(g, now) != ErrInvalidGrant {
				t.Fatal("extra operation accepted")
			}
			if op != ObserveFactory {
				g.OperatorScope.Operations = []Operation{op}
				if ValidateGrant(g, now) != ErrInvalidGrant {
					t.Fatal("wrong operation accepted")
				}
			}
		})
	}
	for _, other := range []Grant{callerGrant(), workerGrant()} {
		t.Run(string(other.Kind), func(t *testing.T) {
			other.OperatorScope = g.OperatorScope
			if ValidateGrant(other, now) != ErrInvalidGrant {
				t.Fatal("operator scope accepted")
			}
			other.OperatorScope = nil
			if other.Kind == Caller {
				other.CallerScopes[0].Operations = []Operation{ObserveFactory}
			} else {
				other.WorkerScope.Operations = []Operation{ObserveFactory}
			}
			if ValidateGrant(other, now) != ErrInvalidGrant {
				t.Fatal("operator operation accepted")
			}
		})
	}
}

func TestOperatorAuthorize(t *testing.T) {
	g := operatorGrant()
	now := g.ExpiresAt.Add(-time.Hour)
	matching := Target{ProjectID: "project", ProfileID: "profile", OwnerID: "alice", RunID: "run", TaskID: "task", AttemptID: "attempt", CurrentAttemptID: "attempt"}
	for _, tc := range []struct {
		name   string
		grant  Grant
		target Target
		want   error
	}{
		{"factory", g, Target{}, nil},
		{"no project", g, Target{RunID: "other"}, nil},
		{"other owner", g, matching, nil},
		{"caller", callerGrant(), Target{}, ErrForbidden},
		{"matching caller", callerGrant(), matching, ErrForbidden},
		{"matching worker", workerGrant(), matching, ErrForbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := Authorize(tc.grant, ObserveFactory, tc.target, now); err != tc.want {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
	for _, op := range []Operation{SubmitRun, ReadRun, ReadArtifact, ReportAttempt, "transcript.read"} {
		t.Run(string(op), func(t *testing.T) {
			if Authorize(g, op, matching, now) != ErrForbidden {
				t.Fatal("operator escaped observation scope")
			}
		})
	}
	if Authorize(g, ObserveFactory, Target{}, g.ExpiresAt) != ErrForbidden {
		t.Fatal("expired operator authorized")
	}
}
