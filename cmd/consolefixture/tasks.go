package main

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"time"

	"granja/internal/implementation"
	"granja/internal/repository"
)

const (
	base      = "0123456789abcdef0123456789abcdef01234567"
	firstHead = "a1b2c3d4e5f60718293a4b5c6d7e8f9012345678"
	finalHead = "d4e5f60718293a4b5c6d7e8f9012345678a1b2c3"
	// Canonical JSON: the plan artifact digest must match the supplied plan.
	plan = `{"final_acceptance":{"acceptance_ids":["AC1"],"check_ids":["C1","C2"]},"units":[` +
		`{"acceptance_ids":["AC1"],"check_ids":["C1"],"depends_on":[],"id":"T1","likely_files":[],"scope_ids":["S1"],"title":"Add the route"},` +
		`{"acceptance_ids":[],"check_ids":["C2"],"depends_on":["T1"],"id":"T2","likely_files":[],"scope_ids":["S2"],"title":"Report the version"}]}`
	request = `{"api_version":"granja/v1","target":{"project_id":"project","base_branch":"main"},"input":{"kind":"brief","brief":{
"goal":"Add a health endpoint",
"scope":[{"id":"S1","text":"Add GET /healthz"},{"id":"S2","text":"Report the build version"}],
"constraints":[{"id":"N1","text":"Preserve existing routes"}],
"decisions":[{"id":"D1","text":"Return JSON"},{"id":"D2","text":"Log each request"}],
"acceptance":[{"id":"AC1","scope_ids":["S1","S2"],"decision_ids":["D1","D2"],"constraint_ids":["N1"],"given":"A client","when":"It requests /healthz","then":"Health returns 200 JSON","verification":"api"}],
"checks":[{"id":"C1","command":"go test ./...","cwd":".","source":{"path":"go.mod"},"timeout_seconds":60,"acceptance_ids":["AC1"]},
{"id":"C2","command":"go vet ./...","cwd":".","source":{"path":"go.mod"},"timeout_seconds":60,"acceptance_ids":["AC1"]}]}},"plan":` + plan + `}`
)

func evidence(purpose implementation.EvidencePurpose, role implementation.EvidenceProducer, task, head string, items ...implementation.EvidenceItem) repository.EvidenceRecord {
	artifact := string(purpose) + task + head
	if purpose == "plan" {
		artifact = plan
	}
	return repository.EvidenceRecord{
		Purpose: purpose, ProducerRole: role, TaskID: task, BaseCommit: base, CandidateHead: head,
		Result: "pass", Items: items, Detail: []byte(`{}`),
		ArtifactSHA256: fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(artifact))),
	}
}

func seedTasks(ctx context.Context, c *repository.RunControlRepository, s *repository.RunControl, key, path string, clock func() time.Time) error {
	id := s.RunID
	s, spec, err := c.RecordEvidence(ctx, id, s.Version, evidence("specification", "planner", "", ""))
	if err != nil {
		return err
	}
	s, p, err := c.RecordEvidence(ctx, id, s.Version, evidence("plan", "planner", "", ""))
	if err != nil {
		return err
	}
	s, err = c.AcceptPlanning(ctx, id, s.Version, spec.ID, p.ID)
	if err != nil {
		return err
	}
	for _, unit := range []struct{ task, head, check string }{{"T1", firstHead, "C1"}, {"T2", finalHead, "C2"}} {
		var attempt *repository.RunAttempt
		s, attempt, err = c.BeginTask(ctx, id, s.Version, unit.task)
		if err != nil {
			return err
		}
		if unit.task == "T2" && key == "running" {
			return retry(ctx, c, s, attempt.ID, path, clock)
		}
		s, err = c.ReportAttempt(ctx, id, s.Version, attempt.ID, unit.head)
		if err != nil {
			return err
		}
		check := evidence("task_check", "tester", unit.task, unit.head, implementation.EvidenceItem{TargetType: "check", TargetID: unit.check, Outcome: "verified"})
		var recorded *repository.RecordedEvidence
		s, recorded, err = c.RecordEvidence(ctx, id, s.Version, check)
		if err != nil {
			return err
		}
		s, err = c.AcceptTaskCheck(ctx, id, s.Version, unit.task, recorded.ID)
		if err != nil {
			return err
		}
		s, recorded, err = c.RecordEvidence(ctx, id, s.Version, evidence("integration", "integrator", unit.task, unit.head))
		if err != nil {
			return err
		}
		s, err = c.AcceptIntegration(ctx, id, s.Version, unit.task, recorded.ID)
		if err != nil {
			return err
		}
	}
	s, err = c.CompleteTasks(ctx, id, s.Version)
	if err != nil || key == "tasks_done" {
		return err
	}
	s, integration, err := c.RecordEvidence(ctx, id, s.Version, evidence("integration", "integrator", "", finalHead))
	if err != nil {
		return err
	}
	s, err = c.AcceptRunIntegration(ctx, id, s.Version, integration.ID)
	if err != nil {
		return err
	}
	return recordProofs(ctx, c, s)
}

func retry(ctx context.Context, c *repository.RunControlRepository, s *repository.RunControl, first, path string, clock func() time.Time) error {
	id := s.RunID
	_, _, err := c.BeginInvocation(ctx, id, s.Version, repository.InvocationRequest{ID: first, Kind: repository.InvocationImplementer})
	if err != nil {
		return err
	}
	firstClaim, err := dispatch(ctx, c, id, first)
	if err != nil {
		return err
	}
	if _, err = started(ctx, c, firstClaim); err != nil {
		return err
	}
	call := repository.PaidCall{InvocationID: first, CallID: "c-1", MaxCents: 30, ClaimEpoch: firstClaim.Epoch}
	s, err = c.Call(ctx, id, call, func(context.Context) (repository.ProviderUsage, error) {
		return repository.ProviderUsage{Known: true, Cents: 25}, nil
	})
	if err != nil {
		return err
	}
	_, second, err := c.FailAttempt(ctx, id, s.Version, first, repository.AttemptCauseProcessExit)
	if err != nil {
		return err
	}
	s, err = c.EndClaim(ctx, firstClaim.Fence(), true)
	if err != nil {
		return err
	}
	summary, err := os.ReadFile(traceFixture)
	if err != nil {
		return err
	}
	if err := ingestTrace(ctx, c, firstClaim.Fence(), summary); err != nil {
		return err
	}
	_, _, err = c.BeginInvocation(ctx, id, s.Version, repository.InvocationRequest{ID: second.ID, Kind: repository.InvocationImplementer})
	if err != nil {
		return err
	}
	claim, err := dispatch(ctx, c, id, second.ID)
	if err != nil {
		return err
	}
	if _, err = started(ctx, c, claim); err != nil {
		return err
	}
	if _, err = c.RenewClaim(ctx, claim.Fence(), 30*time.Second); err != nil {
		return err
	}
	_, err = reserve(ctx, c, path, clock, id, repository.PaidCall{InvocationID: second.ID, CallID: "c-2", MaxCents: 10, ClaimEpoch: claim.Epoch})
	return err
}

func recordProofs(ctx context.Context, c *repository.RunControlRepository, s *repository.RunControl) error {
	all := []implementation.EvidenceItem{
		{TargetType: "constraint", TargetID: "N1", Outcome: "verified"},
		{TargetType: "decision", TargetID: "D1", Outcome: "verified"},
		{TargetType: "decision", TargetID: "D2", Outcome: "verified"},
		{TargetType: "scope", TargetID: "S1", Outcome: "verified"},
		{TargetType: "scope", TargetID: "S2", Outcome: "verified"},
		{TargetType: "check", TargetID: "C1", Outcome: "verified"},
		{TargetType: "check", TargetID: "C2", Outcome: "verified"},
	}
	partial := evidence("final_proof", "tester", "", finalHead)
	partial.Result = "fail"
	partial.ArtifactSHA256 = fmt.Sprintf("sha256:%x", sha256.Sum256([]byte("mismatch D2")))
	for _, item := range all {
		switch item.TargetID {
		case "D2":
			item.Outcome = "mismatch"
		case "S1":
			continue
		}
		partial.Items = append(partial.Items, item)
	}
	for _, proof := range []repository.EvidenceRecord{
		evidence("final_proof", "tester", "", finalHead, all...),
		partial,
		evidence("final_proof", "tester", "", firstHead, all...),
	} {
		var err error
		s, _, err = c.RecordEvidence(ctx, s.RunID, s.Version, proof)
		if err != nil {
			return err
		}
	}
	return nil
}
