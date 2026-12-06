package authority

import (
	"errors"
	"testing"
	"time"
)

func callerGrant() Grant {
	return Grant{SubjectID: "alice", Kind: Caller, ExpiresAt: time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC), CallerScopes: []CallerScope{{ProjectID: "project", ProfileID: "profile", Operations: []Operation{SubmitRun, ReadRun, ReadArtifact}}}}
}
func workerGrant() Grant {
	return Grant{SubjectID: "worker", Kind: Worker, ExpiresAt: callerGrant().ExpiresAt, WorkerScope: &WorkerScope{ProjectID: "project", ProfileID: "profile", RunID: "run", TaskID: "task", AttemptID: "attempt", Operations: []Operation{ReportAttempt}}}
}
func TestAuthorityScopeMatrix(t *testing.T) {
	now := time.Date(2026, 11, 14, 0, 0, 0, 0, time.UTC)
	base := Target{ProjectID: "project", ProfileID: "profile", RunID: "run", OwnerID: "alice", ArtifactID: "artifact", TaskID: "task", AttemptID: "attempt", CurrentAttemptID: "attempt"}
	readOnly := callerGrant()
	readOnly.CallerScopes[0].Operations = []Operation{ReadRun}
	for _, test := range []struct {
		name    string
		grant   Grant
		op      Operation
		target  Target
		allowed bool
	}{
		{"caller submit", callerGrant(), SubmitRun, base, true},
		{"read-only caller read", readOnly, ReadRun, base, true},
		{"read-only caller cannot submit", readOnly, SubmitRun, base, false},
		{"read-only caller cannot read artifact", readOnly, ReadArtifact, base, false},
		{"caller read", callerGrant(), ReadRun, base, true},
		{"caller artifact", callerGrant(), ReadArtifact, base, true},
		{"worker report", workerGrant(), ReportAttempt, base, true},
		{"caller not worker", callerGrant(), ReportAttempt, base, false},
		{"worker not caller", workerGrant(), ReadRun, base, false},
		{"unknown op", callerGrant(), Operation("PASS"), base, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := Authorize(test.grant, test.op, test.target, now)
			if (err == nil) != test.allowed {
				t.Fatalf("allowed=%v error=%v", test.allowed, err)
			}
		})
	}
	for name, change := range map[string]func(*Target){
		"project":          func(v *Target) { v.ProjectID = "other" },
		"profile":          func(v *Target) { v.ProfileID = "other" },
		"owner":            func(v *Target) { v.OwnerID = "bob" },
		"missing run":      func(v *Target) { v.RunID = "" },
		"missing artifact": func(v *Target) { v.ArtifactID = "" },
	} {
		t.Run("caller denied "+name, func(t *testing.T) {
			target := base
			change(&target)
			if err := Authorize(callerGrant(), ReadArtifact, target, now); !errors.Is(err, ErrForbidden) {
				t.Fatal("caller scope bypass")
			}
		})
	}
	for name, change := range map[string]func(*Target){
		"project": func(v *Target) { v.ProjectID = "other" }, "profile": func(v *Target) { v.ProfileID = "other" },
		"run": func(v *Target) { v.RunID = "other" }, "task": func(v *Target) { v.TaskID = "other" },
		"addressed attempt": func(v *Target) { v.AttemptID = "other" }, "current attempt": func(v *Target) { v.CurrentAttemptID = "other" },
	} {
		t.Run("worker denied "+name, func(t *testing.T) {
			target := base
			change(&target)
			if err := Authorize(workerGrant(), ReportAttempt, target, now); !errors.Is(err, ErrForbidden) {
				t.Fatal("worker scope bypass")
			}
		})
	}
}
func TestAuthorityInvalidGrant(t *testing.T) {
	now := time.Date(2026, 11, 14, 0, 0, 0, 0, time.UTC)
	for name, change := range map[string]func(*Grant){
		"subject": func(g *Grant) { g.SubjectID = " " }, "kind": func(g *Grant) { g.Kind = "reviewer" },
		"expired": func(g *Grant) { g.ExpiresAt = now }, "missing expiry": func(g *Grant) { g.ExpiresAt = time.Time{} },
		"invalid expiry": func(g *Grant) { g.ExpiresAt = time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC) },
		"empty scopes":   func(g *Grant) { g.CallerScopes = nil }, "mixed kind": func(g *Grant) { g.WorkerScope = workerGrant().WorkerScope },
		"unknown op": func(g *Grant) { g.CallerScopes[0].Operations = []Operation{"admin"} },
		"worker op":  func(g *Grant) { g.CallerScopes[0].Operations = []Operation{ReportAttempt} },
		"bad utf8":   func(g *Grant) { g.CallerScopes[0].ProfileID = string([]byte{255}) },
	} {
		t.Run(name, func(t *testing.T) {
			g := callerGrant()
			change(&g)
			if ValidateGrant(g, now) == nil {
				t.Fatal("invalid grant accepted")
			}
		})
	}
	g := workerGrant()
	g.WorkerScope.AttemptID = ""
	if ValidateGrant(g, now) == nil {
		t.Fatal("unbound worker accepted")
	}
}
