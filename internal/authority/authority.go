// Package authority defines internal credential grants, not work acceptance.
package authority

import (
	"errors"
	"strings"
	"time"
	"unicode/utf8"
)

type Kind string

const (
	Caller   Kind = "caller"
	Worker   Kind = "worker"
	Operator Kind = "operator"
)

type Operation string

const (
	SubmitRun      Operation = "run.submit"
	ReadRun        Operation = "run.read"
	ReadArtifact   Operation = "artifact.read"
	ReportAttempt  Operation = "attempt.report"
	ObserveFactory Operation = "factory.observe"
)

func (op Operation) kind() Kind {
	switch op {
	case SubmitRun, ReadRun, ReadArtifact:
		return Caller
	case ReportAttempt:
		return Worker
	case ObserveFactory:
		return Operator
	default:
		return ""
	}
}
func (op Operation) Valid() bool { return op.kind() != "" }
func (op Operation) ReadOnly() bool {
	return op == ReadRun || op == ReadArtifact || op == ObserveFactory
}

var (
	ErrForbidden        = errors.New("operation is not authorized")
	ErrUnauthenticated  = errors.New("credential is not valid")
	ErrResourceNotFound = errors.New("resource is not available")
	ErrInvalidGrant     = errors.New("credential grant is invalid")
)

type CallerScope struct {
	ProjectID  string      `json:"project_id"`
	ProfileID  string      `json:"profile_id"`
	Operations []Operation `json:"operations"`
}
type WorkerScope struct {
	ProjectID  string      `json:"project_id"`
	ProfileID  string      `json:"profile_id"`
	RunID      string      `json:"run_id"`
	TaskID     string      `json:"task_id"`
	AttemptID  string      `json:"attempt_id"`
	Operations []Operation `json:"operations"`
}
type OperatorScope struct {
	Operations []Operation `json:"operations"`
}
type Grant struct {
	SubjectID     string         `json:"subject_id"`
	Kind          Kind           `json:"kind"`
	ExpiresAt     time.Time      `json:"expires_at"`
	CallerScopes  []CallerScope  `json:"caller_scopes,omitempty"`
	WorkerScope   *WorkerScope   `json:"worker_scope,omitempty"`
	OperatorScope *OperatorScope `json:"operator_scope,omitempty"`
}
type Principal struct {
	CredentialID string
	Grant        Grant
}

// Target must be resolved by trusted server code from the addressed resource.
// AttemptID identifies the addressed attempt; CurrentAttemptID independently
// identifies the currently authorized attempt. Neither may come from role claims.
type Target struct {
	ProjectID, ProfileID, OwnerID, RunID, ArtifactID string
	TaskID, AttemptID, CurrentAttemptID              string
}

func validID(id string) bool { return utf8.ValidString(id) && strings.TrimSpace(id) != "" }
func validOperations(ops []Operation, kind Kind) bool {
	if len(ops) == 0 {
		return false
	}
	seen := make(map[Operation]bool, len(ops))
	for _, op := range ops {
		if op.kind() != kind || seen[op] {
			return false
		}
		seen[op] = true
	}
	return true
}
func ValidateGrant(g Grant, now time.Time) error {
	if !validID(g.SubjectID) || g.ExpiresAt.IsZero() || g.ExpiresAt.UTC().Year() > 9999 || !g.ExpiresAt.After(now) {
		return ErrInvalidGrant
	}
	switch g.Kind {
	case Caller:
		if g.OperatorScope != nil || g.WorkerScope != nil || len(g.CallerScopes) == 0 {
			return ErrInvalidGrant
		}
		for _, s := range g.CallerScopes {
			if !validID(s.ProjectID) || !validID(s.ProfileID) || !validOperations(s.Operations, Caller) {
				return ErrInvalidGrant
			}
		}
	case Worker:
		s := g.WorkerScope
		if g.OperatorScope != nil || len(g.CallerScopes) != 0 || s == nil || !validID(s.ProjectID) || !validID(s.ProfileID) || !validID(s.RunID) || !validID(s.TaskID) || !validID(s.AttemptID) || !validOperations(s.Operations, Worker) {
			return ErrInvalidGrant
		}
	case Operator:
		if len(g.CallerScopes) != 0 || g.WorkerScope != nil || g.OperatorScope == nil || !validOperations(g.OperatorScope.Operations, Operator) {
			return ErrInvalidGrant
		}
	default:
		return ErrInvalidGrant
	}
	return nil
}
func permits(ops []Operation, op Operation) bool {
	for _, allowed := range ops {
		if allowed == op {
			return true
		}
	}
	return false
}

// Authorize does not authenticate a self-asserted Grant. Use only a freshly
// authenticated grant and trusted resource metadata; it confers no success state.
func Authorize(g Grant, op Operation, target Target, now time.Time) error {
	if ValidateGrant(g, now) != nil || !op.Valid() {
		return ErrForbidden
	}
	if g.Kind == Operator {
		if permits(g.OperatorScope.Operations, op) {
			return nil
		}
		return ErrForbidden
	}
	if !validID(target.ProjectID) || !validID(target.ProfileID) {
		return ErrForbidden
	}
	if g.Kind == Caller {
		if op == ReportAttempt {
			return ErrForbidden
		}
		if op.ReadOnly() && (!validID(target.RunID) || target.OwnerID != g.SubjectID || (op == ReadArtifact && !validID(target.ArtifactID))) {
			return ErrForbidden
		}
		if op == SubmitRun && target.OwnerID != "" && target.OwnerID != g.SubjectID {
			return ErrForbidden
		}
		for _, scope := range g.CallerScopes {
			if scope.ProjectID == target.ProjectID && scope.ProfileID == target.ProfileID && permits(scope.Operations, op) {
				return nil
			}
		}
	} else if g.Kind == Worker {
		s := g.WorkerScope
		if op == ReportAttempt && s.ProjectID == target.ProjectID && s.ProfileID == target.ProfileID && s.RunID == target.RunID && s.TaskID == target.TaskID && s.AttemptID == target.AttemptID && s.AttemptID == target.CurrentAttemptID && permits(s.Operations, op) {
			return nil
		}
	}
	return ErrForbidden
}
