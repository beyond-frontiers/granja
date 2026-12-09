package dispatch

import (
	"errors"
	"testing"
	"time"

	"granja/internal/connector"
	"granja/internal/connector/connectortest"
	"granja/internal/implementation"
	"granja/internal/repository"
)

// TestReconcileStale… : a stale owner against the fake connector (proposal §5,
// §8 007e). A stale owner's connector calls are deduplicated by operation ID and
// refused after the abort tombstone, not prevented (D10); its writes never
// commit. "Stale" is a dispatcher that is alive but no longer holds the claim:
// its client keeps its own identity in the backend's call log.

// startOperations lists the operation ID of every Start the backend received.
func startOperations(backend *connectortest.Backend) []string {
	var out []string
	for _, call := range backend.Calls() {
		if call.Method == connectortest.MethodStart {
			out = append(out, call.OperationID)
		}
	}
	return out
}

// clientCalls lists one client's calls for one operation as "method".
func clientCalls(backend *connectortest.Backend, client, startOp string) []string {
	var out []string
	for _, call := range backend.Calls() {
		if call.Client == client && (call.OperationID == startOp || call.StartOperationID == startOp) {
			out = append(out, call.Method)
		}
	}
	return out
}

// liveEnvironments lists the operation tags of the backend's live environments.
func (f *fixture) liveEnvironments() []string {
	f.t.Helper()
	statuses, err := f.backend.Client().List(ctx(f.t))
	if err != nil {
		f.t.Fatal(err)
	}
	var out []string
	for _, status := range statuses {
		out = append(out, status.OperationID)
	}
	return out
}

// startRequest is the Start a dispatcher sends for the invocation's start
// operation, built from the fixture launch source as sendStart builds it.
func (f *fixture) startRequest(runID, invocationID, op string) connector.StartRequest {
	f.t.Helper()
	launch, err := f.launches.Launch(ctx(f.t), runID, invocationID)
	if err != nil {
		f.t.Fatal(err)
	}
	return connector.StartRequest{OperationID: op, RunID: runID, InvocationID: invocationID, Workspace: launch.WorkspaceRef,
		Manifest: launch.Manifest, ManifestSHA256: connector.ManifestSHA256(launch.Manifest), Credentials: launch.Credentials,
		Services: launch.Services, Network: launch.Network}
}

// Stale worker against the connector (brief Feedback loop). Owner 1 claims
// attempt 1's invocation and dies inside Start (environment provisioned, no
// agent, reply lost) without dying for good.
//   - "agent started by the new owner": owner 2 takes over to epoch 2, observes
//     not_found and resumes the same Start. Owner 1's later tick writes nothing
//     and calls nothing for the invocation; its delayed Start of the same
//     operation is deduplicated (one environment, one agent) and its epoch-1
//     writes are refused. After a stop, owner 2's Terminate answers gone; owner
//     1's Start delivered after it starts nothing.
//   - "stopped before any agent": the run stops while the start is dispatched
//     with no agent; a fresh dispatcher terminates it (tombstone), and owner 1's
//     Start delivered after that Terminate is refused and runs nothing.
//
// Across both owners the invocation has one start operation ID, every Start
// either owner sent carries it, and at most one agent ever starts.
func TestReconcileStaleConnectorCalls(t *testing.T) {
	t.Run("agent started by the new owner", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		r := f.implementingRun("")
		attempt := r.begin("U1")
		staleClient := f.backend.Client()
		stale := f.dispatcher(1, staleClient)
		cleanTick(t, stale) // claim, epoch 1
		op := f.startOp(r.id, attempt)
		f.backend.CrashInsideStart(op)
		tick(t, stale) // RecordDispatch; Start provisions, starts no agent, loses the reply
		crashed := f.inspect(op)
		requireEqual(t, "after the crash: environments, agents", []int{crashed.Environments, crashed.AgentsStarted}, []int{1, 0})

		f.clock.Advance(lease + time.Second)
		current := f.dispatcher(1, nil)
		cleanTick(t, current)
		requireEqual(t, "claims", f.claimStates(r.id), []string{attempt + " 1 revoked/taken_over", attempt + " 2 active"})
		requireEqual(t, "effects", f.effectStates(r.id), []string{"start succeeded"})
		requireEqual(t, "start operation", f.startOp(r.id, attempt), op)
		requireEqual(t, "operations of every Start", startOperations(f.backend), []string{op, op})
		requireEqual(t, "live environments", f.liveEnvironments(), []string{op})
		resumed := f.inspect(op)
		requireEqual(t, "environments, agents", []int{resumed.Environments, resumed.AgentsStarted}, []int{1, 1})
		requireEqual(t, "environment", resumed.Ref, crashed.Ref)

		commands := f.commands(r.id)
		staleCalls := len(clientCalls(f.backend, staleClient.ClientID(), op))
		cleanTick(t, stale)
		requireEqual(t, "commands after the stale owner's tick", f.commands(r.id), commands)
		requireEqual(t, "the stale owner's calls for the start after its tick", len(clientCalls(f.backend, staleClient.ClientID(), op)), staleCalls)

		request := f.startRequest(r.id, attempt, op)
		status, err := staleClient.Start(ctx(t), request)
		if err != nil || status.Observation != implementation.EffectObservationRunning {
			t.Fatalf("the stale owner's delayed Start: %+v %v", status, err)
		}
		requireEqual(t, "agents after the stale Start", f.inspect(op).AgentsStarted, 1)
		requireEqual(t, "live environments after the stale Start", f.liveEnvironments(), []string{op})
		staleFence := repository.ClaimFence{RunID: r.id, InvocationID: attempt, Owner: stale.Owner(), Epoch: 1}
		repo := f.repo()
		if _, err := repo.RecordEffectOutcome(ctx(t), staleFence, op, implementation.EffectObservationRunning, status.Ref); !errors.Is(err, implementation.ErrStaleClaim) {
			t.Fatalf("the stale owner's outcome record: %v", err)
		}
		var rejected *repository.EventRejectedError
		_, _, err = repo.DeliverEvent(ctx(t), repository.EventRequest{RunID: r.id, InvocationID: attempt, Epoch: 1, EventID: "report-1",
			Payload: repository.AttemptReportEvent{CandidateCommit: candidateCommit}})
		if !errors.As(err, &rejected) || !errors.Is(err, implementation.ErrStaleClaim) {
			t.Fatalf("the stale owner's relayed report: %v", err)
		}
		requireEqual(t, "commands after the stale writes", f.commands(r.id), commands)

		r.stop("internal_error", "fail")
		cleanTick(t, current)
		requireEqual(t, "effects after the stop", f.effectStates(r.id), []string{"start succeeded", "abort succeeded"})
		if _, err := staleClient.Start(ctx(t), request); err != nil {
			t.Fatalf("the stale owner's Start after the Terminate: %v", err)
		}
		after := f.inspect(op)
		requireEqual(t, "agents started, running", []any{after.AgentsStarted, after.Running}, []any{1, false})
		requireEqual(t, "live environments at the end", len(f.liveEnvironments()), 0)
		requireEqual(t, "operations of every Start at the end", startOperations(f.backend), []string{op, op, op, op})
	})

	t.Run("stopped before any agent", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		r := f.implementingRun("")
		attempt := r.begin("U1")
		staleClient := f.backend.Client()
		stale := f.dispatcher(1, staleClient)
		cleanTick(t, stale)
		op := f.startOp(r.id, attempt)
		f.backend.CrashInsideStart(op)
		tick(t, stale)
		r.stop("internal_error", "fail")
		requireEqual(t, "effects at the stop", f.effectStates(r.id), []string{"start dispatched", "abort intended"})

		cleanTick(t, f.dispatcher(1, nil))
		requireEqual(t, "effects after the shutdown", f.effectStates(r.id), []string{"start dispatched", "abort succeeded"})
		status, err := staleClient.Start(ctx(t), f.startRequest(r.id, attempt, op))
		if err != nil || status.Observation != implementation.EffectObservationRefused {
			t.Fatalf("the stale owner's Start after the Terminate: %+v %v", status, err)
		}
		inspection := f.inspect(op)
		requireEqual(t, "agents started, running", []any{inspection.AgentsStarted, inspection.Running}, []any{0, false})
		requireEqual(t, "live environments", len(f.liveEnvironments()), 0)
		requireEqual(t, "operations of every Start", startOperations(f.backend), []string{op, op})
		commands := f.commands(r.id)
		cleanTick(t, stale)
		requireEqual(t, "commands after the stale owner's tick", f.commands(r.id), commands)
		requireEqual(t, "claims", f.claimStates(r.id), []string{attempt + " 1 revoked/run_stopped"})
	})
}
