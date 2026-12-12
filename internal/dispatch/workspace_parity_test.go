package dispatch

import (
	"testing"

	"granja/internal/implementation"
	"granja/internal/repository"
)

// TestWorkspaceEndToEndDispatchParity: teardown's agentConfirmedEnded and the
// workspace package's repository.AgentConfirmedEnded are one predicate
// (TASK-008 proposal §8). Both run over the 26 rows of the 008d removal
// table (internal/repository/run_workspaces_schema_test.go
// removalFixtures, copied here as plain data because _test.go files cannot be
// shared across packages), and each must give the answer written by hand.
func TestWorkspaceEndToEndDispatchParity(t *testing.T) {
	const (
		intended   = implementation.EffectStateIntended
		dispatched = implementation.EffectStateDispatched
		succeeded  = implementation.EffectStateSucceeded
		failed     = implementation.EffectStateFailed
		cancelled  = implementation.EffectStateCancelled
		unknown    = implementation.EffectStateUnknown
		active     = implementation.ClaimStateActive
		ended      = implementation.ClaimStateEnded
		revoked    = implementation.ClaimStateRevoked

		processEnded = implementation.ClaimEndProcessEnded
		aborted      = implementation.ClaimEndAborted
		startFailed  = implementation.ClaimEndStartFailed
		takenOver    = implementation.ClaimRevokedTakenOver
		runStopped   = implementation.ClaimRevokedRunStopped
	)
	trace := func(start, abort implementation.EffectState, claim implementation.ClaimState, cause implementation.ClaimEndCause) repository.StartTrace {
		trace := repository.StartTrace{State: start, Claim: repository.ClaimTrace{State: claim, EndCause: cause}}
		if abort != "" {
			trace.AbortOperationID, trace.AbortState = "abort-fixture", abort
		}
		return trace
	}
	// "ended" is the 008d table's hand-written answer. Its four "no start" rows
	// have no trace; they are given the zero trace, which must never count as
	// ended either.
	var noStart repository.StartTrace
	fixtures := []struct {
		name  string
		trace repository.StartTrace
		ended bool
	}{
		{"no start, attempt active", noStart, false},
		{"no start, attempt failed", noStart, false},
		{"no start, attempt revoked, run terminal", noStart, false},
		{"no start, attempt active, run terminal", noStart, false},
		{"start intended", trace(intended, "", active, ""), false},
		{"start dispatched", trace(dispatched, "", active, ""), false},
		{"start succeeded, claim active", trace(succeeded, "", active, ""), false},
		{"start unknown, no abort", trace(unknown, "", active, ""), false},
		{"start succeeded, claim ended process_ended", trace(succeeded, "", ended, processEnded), true},
		{"start succeeded, claim revoked taken_over then ended process_ended", trace(succeeded, "", ended, processEnded), true},
		{"start succeeded, claim revoked taken_over", trace(succeeded, "", revoked, takenOver), false},
		{"start cancelled, claim ended aborted", trace(cancelled, "", ended, aborted), false},
		{"start cancelled, claim revoked run_stopped, run terminal", trace(cancelled, "", revoked, runStopped), false},
		{"start failed, no abort", trace(failed, "", ended, startFailed), true},
		{"start failed, abort succeeded", trace(failed, succeeded, active, ""), true},
		{"start failed, abort unknown", trace(failed, unknown, revoked, runStopped), false},
		{"start failed, abort failed", trace(failed, failed, revoked, runStopped), false},
		{"start failed, abort intended", trace(failed, intended, active, ""), false},
		{"start failed, abort dispatched", trace(failed, dispatched, active, ""), false},
		{"start failed, abort unknown, claim ended start_failed", trace(failed, unknown, ended, startFailed), false},
		{"start succeeded, abort succeeded, run terminal", trace(succeeded, succeeded, revoked, runStopped), true},
		{"start succeeded, abort unknown, claim ended process_ended", trace(succeeded, unknown, ended, processEnded), false},
		{"start succeeded, abort failed, run terminal", trace(succeeded, failed, revoked, runStopped), false},
		{"start dispatched, abort unknown, run terminal", trace(dispatched, unknown, revoked, runStopped), false},
		{"start unknown, abort succeeded", trace(unknown, succeeded, ended, aborted), true},
		{"start succeeded, abort intended, claim ended process_ended", trace(succeeded, intended, ended, processEnded), false},
	}
	if len(fixtures) != 26 {
		t.Fatalf("%d fixtures, want the 008d table's 26", len(fixtures))
	}
	for _, fixture := range fixtures {
		t.Run(fixture.name, func(t *testing.T) {
			if got := agentConfirmedEnded(fixture.trace); got != fixture.ended {
				t.Errorf("dispatch agentConfirmedEnded = %v, want %v", got, fixture.ended)
			}
			if got := repository.AgentConfirmedEnded(fixture.trace); got != fixture.ended {
				t.Errorf("repository.AgentConfirmedEnded = %v, want %v", got, fixture.ended)
			}
		})
	}
}
