package main

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"time"

	"granja/internal/implementation"
	"granja/internal/observation"
	"granja/internal/repository"
)

func seed(ctx context.Context, db *sql.DB, path string) (map[string]string, error) {
	// A past clock makes expired leases and deadlines visible at server read time.
	at := time.Now().UTC().Add(-2 * time.Hour)
	clock := func() time.Time { return at }
	control, err := repository.NewRunControlRepository(db, clock)
	if err != nil {
		return nil, err
	}
	profiles, err := repository.NewFactoryProfileRepository(db, map[string]repository.ProjectProfiles{
		"project": {DefaultProfileID: "fixture", Revisions: map[string]string{"fixture": "revision-1"}},
	})
	if err != nil {
		return nil, err
	}
	limits := implementation.ResolvedLimits{
		MaxPlanningAttempts: 2, MaxTaskAttempts: 3, ImplementationTimeoutSeconds: 120,
		EvaluationTimeoutSeconds: 60, RunTimeoutSeconds: 3600, ModelCostUSDCents: 100, CITimeoutSeconds: 60,
	}
	policy := repository.AdmissionPolicy{
		ProfileID: "fixture", Revision: "revision-1", Defaults: limits, Ceilings: limits,
		Snapshot: []byte(`{"roles":{"implementer":"offline-fixture"}}`),
	}
	if err := profiles.Publish(ctx, policy); err != nil {
		return nil, err
	}
	ids := map[string]string{}
	for _, key := range []string{"queued", "waiting", "start", "settlement", "budget", "outstanding", "shutdown", "tasks_done", "proof", "running"} {
		admission, err := profiles.Admit(ctx, "console-fixture", key, []byte(request), at.Add(-95*time.Second))
		if err != nil {
			return nil, err
		}
		id := admission.Receipt.RunID
		ids[key] = id
		if key == "queued" {
			continue
		}
		s, err := control.Start(ctx, id, 1)
		if err != nil {
			return nil, err
		}
		s, err = control.RecordPreparation(ctx, id, s.Version, base)
		if err != nil {
			return nil, err
		}
		switch key {
		case "tasks_done", "proof", "running":
			err = seedTasks(ctx, control, s, key, path, clock)
		default:
			err = seedPlanner(ctx, control, s, key, path, clock)
		}
		if err != nil {
			return nil, fmt.Errorf("%s: %w", key, err)
		}
	}
	return ids, shutdown(ctx, control, implementation.EffectEventDispatch)
}

func seedPlanner(ctx context.Context, control *repository.RunControlRepository, s *repository.RunControl, key, path string, clock func() time.Time) error {
	id := "console-fixture-" + key
	s, _, err := control.BeginInvocation(ctx, s.RunID, s.Version, repository.InvocationRequest{ID: id, Kind: repository.InvocationPlanning})
	if err != nil || key == "waiting" {
		return err
	}
	call := repository.PaidCall{InvocationID: id, CallID: "c-1", MaxCents: 40}
	if key == "budget" || key == "outstanding" {
		version, err := reserve(ctx, control, path, clock, s.RunID, call)
		if err != nil {
			return err
		}
		stop := repository.RunStopRequest{Event: "fail", Code: "internal_error", Message: "Fixture host lost"}
		if key == "budget" {
			stop = repository.RunStopRequest{Event: "exhaust_budget", Code: "budget_limit", Message: "Fixture budget exhausted"}
		}
		_, err = control.Stop(ctx, s.RunID, version, stop)
		return err
	}
	claim, err := dispatch(ctx, control, s.RunID, id)
	if err != nil {
		return err
	}
	if key == "start" {
		_, err = control.RecordEffectOutcome(ctx, claim.Fence(), claim.StartOperationID, implementation.EffectObservationIndeterminate, "")
		return err
	}
	s, err = started(ctx, control, claim)
	if err != nil {
		return err
	}
	if key == "shutdown" {
		_, err = control.Stop(ctx, s.RunID, s.Version, repository.RunStopRequest{Event: "fail", Code: "internal_error", Message: "Fixture host lost"})
		return err
	}
	call.ClaimEpoch = claim.Epoch
	_, err = control.Call(ctx, s.RunID, call, func(context.Context) (repository.ProviderUsage, error) { return repository.ProviderUsage{}, nil })
	if err != nil {
		return err
	}
	// The stop revoked the claim; the worker's summary still arrives, over the cap.
	summary, err := os.ReadFile(traceFixture)
	if err != nil {
		return err
	}
	return ingestTrace(ctx, control, claim.Fence(), append(bytes.Repeat([]byte(" "), observation.MaxTraceSummaryBytes), summary...))
}

// traceFixture is a TS1 shared fixture: a truncated summary whose figures need
// its aggregates. Paths are relative to the repository root, as migrations are.
const traceFixture = "internal/observation/testdata/truncated-m-a-m-b.json"

// ingestTrace stores a worker trace summary as the relay would: trace ingest
// decides accepted or rejected and writes through RecordTraceSummary.
func ingestTrace(ctx context.Context, control *repository.RunControlRepository, claim repository.ClaimFence, payload []byte) error {
	outcome, _, err := observation.TraceIngest(control.RecordTraceSummary).IngestTraceSummary(ctx, claim, payload)
	if err == nil && outcome != repository.TraceStored {
		err = fmt.Errorf("trace summary of %s: %s", claim.InvocationID, outcome)
	}
	return err
}

func dispatch(ctx context.Context, control *repository.RunControlRepository, runID, id string) (*repository.DispatchClaim, error) {
	_, claim, err := control.Claim(ctx, runID, repository.ClaimRequest{
		InvocationID: id, Owner: "fixture", Capacity: 10, Lease: 30 * time.Second,
		Connector: "console-fixture", WorkspaceRef: "workspace/fixture",
		ManifestSHA256: "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
	})
	if err != nil {
		return nil, err
	}
	_, err = control.RecordDispatch(ctx, claim.Fence(), claim.StartOperationID)
	return claim, err
}

func started(ctx context.Context, control *repository.RunControlRepository, claim *repository.DispatchClaim) (*repository.RunControl, error) {
	return control.RecordEffectOutcome(ctx, claim.Fence(), claim.StartOperationID, implementation.EffectObservationRunning, "env-"+claim.InvocationID)
}

// Call settles even on provider error or panic. Simulate losing the caller's
// database handle after reservation, then check the ledger on the surviving handle.
func reserve(ctx context.Context, control *repository.RunControlRepository, path string, clock func() time.Time, runID string, call repository.PaidCall) (int64, error) {
	db, err := repository.OpenSQLite(path)
	if err != nil {
		return 0, err
	}
	defer db.Close()
	caller, err := repository.NewRunControlRepository(db, clock)
	if err != nil {
		return 0, err
	}
	reserved, err := caller.Call(ctx, runID, call, func(context.Context) (repository.ProviderUsage, error) { return repository.ProviderUsage{}, db.Close() })
	if reserved == nil || err == nil {
		return 0, fmt.Errorf("expected interrupted settlement, got %v", err)
	}
	usage, err := control.Usage(ctx, runID)
	if err != nil {
		return 0, err
	}
	if usage.Version != reserved.Version || usage.ReservedCents != call.MaxCents {
		return 0, errors.New("reservation not outstanding")
	}
	return usage.Version, nil
}
