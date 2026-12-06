package repository

import (
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"granja/internal/authority"
	"granja/internal/implementation"
)

// newResolverFixture serves two projects with different default profiles, so a
// target's project and profile can only match when read from the run's own stored
// request and policy.
func newResolverFixture(t *testing.T) *runControlFixture {
	t.Helper()
	f := newRunControlFixture(t)
	f.profiles = profileRegistry(t, f.db, map[string]ProjectProfiles{
		"project":       {DefaultProfileID: "fixture", Revisions: map[string]string{"fixture": "revision-1"}},
		"other-project": {DefaultProfileID: "other-profile", Revisions: map[string]string{"other-profile": "revision-1"}},
	})
	other := admissionPolicy()
	other.ProfileID = "other-profile"
	publishProfile(t, f.profiles, other)
	return f
}

// implementingRunAs admits request as caller and brings it to running/implementing
// with the supplied plan taskPlan (tasks U1, U2, U3).
func (f *runControlFixture) implementingRunAs(t *testing.T, caller, key, request string) *taskRun {
	t.Helper()
	admitted, err := f.profiles.Admit(admissionContext(t), caller, key, []byte(request), admissionTime())
	if err != nil {
		t.Fatalf("admit as %s: %v", caller, err)
	}
	run := &taskRun{f: f, repo: f.control, id: admitted.Receipt.RunID}
	run.version = mustStart(t, f.control, run.id, 1).Version
	run.version = mustPrepare(t, f.control, run.id, run.version, controlBase).Version
	spec := run.record(t, specificationEvidence())
	plan := run.record(t, planEvidence(`{}`, digestOf(taskPlanCanonical)))
	run.acceptPlanning(t, spec.ID, plan.ID)
	return run
}

func otherProjectRequest(limits string) string {
	return strings.Replace(taskRequest(taskPlan, limits), `"project_id":"project"`, `"project_id":"other-project"`, 1)
}

func mustResolve(t *testing.T, repo *RunControlRepository, attemptID string) authority.Target {
	t.Helper()
	target, err := repo.ResolveAttemptTarget(admissionContext(t), attemptID)
	if err != nil {
		t.Fatalf("resolve %q: %v", attemptID, err)
	}
	return target
}

func requireTarget(t *testing.T, repo *RunControlRepository, attemptID string, want authority.Target) {
	t.Helper()
	if got := mustResolve(t, repo, attemptID); got != want {
		t.Fatalf("target of %s:\n got %+v\nwant %+v", attemptID, got, want)
	}
}

// Every field comes from the store: run and task of the addressed attempt, project
// from the stored request, profile from the stored policy, owner = the admitting
// caller, current attempt = the task's active attempt of the same run, or "".
func TestRunResolverTarget(t *testing.T) {
	f := newResolverFixture(t)
	resolver := f.repo(t, admissionDB(t, f.path, false))

	runA := f.implementingRunAs(t, "alice", "resolver-a", taskRequest(taskPlan, ""))
	a1 := runA.begin(t, "U1")
	requireTarget(t, resolver, a1.ID, authority.Target{ProjectID: "project", ProfileID: "fixture", OwnerID: "alice",
		RunID: runA.id, TaskID: "U1", AttemptID: a1.ID, CurrentAttemptID: a1.ID})

	_, a2 := runA.fail(t, a1.ID, AttemptCauseProcessExit)
	a3 := runA.begin(t, "U3")
	runB := f.implementingRunAs(t, "bob", "resolver-b", otherProjectRequest(""))
	b1 := runB.begin(t, "U1")

	// Run B's U1 attempt is active while run A's U1 has a successor: each run's
	// task resolves its own current attempt.
	requireTarget(t, resolver, a1.ID, authority.Target{ProjectID: "project", ProfileID: "fixture", OwnerID: "alice",
		RunID: runA.id, TaskID: "U1", AttemptID: a1.ID, CurrentAttemptID: a2.ID})
	requireTarget(t, resolver, a2.ID, authority.Target{ProjectID: "project", ProfileID: "fixture", OwnerID: "alice",
		RunID: runA.id, TaskID: "U1", AttemptID: a2.ID, CurrentAttemptID: a2.ID})
	requireTarget(t, resolver, a3.ID, authority.Target{ProjectID: "project", ProfileID: "fixture", OwnerID: "alice",
		RunID: runA.id, TaskID: "U3", AttemptID: a3.ID, CurrentAttemptID: a3.ID})
	requireTarget(t, resolver, b1.ID, authority.Target{ProjectID: "other-project", ProfileID: "other-profile", OwnerID: "bob",
		RunID: runB.id, TaskID: "U1", AttemptID: b1.ID, CurrentAttemptID: b1.ID})

	// Run A's U1 has no active attempt once a2 reported; run B's U1 still has one.
	runA.report(t, a2.ID, candidateX)
	for _, attempt := range []string{a1.ID, a2.ID} {
		requireTarget(t, resolver, attempt, authority.Target{ProjectID: "project", ProfileID: "fixture", OwnerID: "alice",
			RunID: runA.id, TaskID: "U1", AttemptID: attempt, CurrentAttemptID: ""})
	}
	requireTarget(t, resolver, b1.ID, authority.Target{ProjectID: "other-project", ProfileID: "other-profile", OwnerID: "bob",
		RunID: runB.id, TaskID: "U1", AttemptID: b1.ID, CurrentAttemptID: b1.ID})
}

// No active attempt ⇒ CurrentAttemptID "": a reported attempt, the failure of the
// last allowed attempt, and attempts revoked by a run stop.
func TestRunResolverNoCurrentAttempt(t *testing.T) {
	f := newResolverFixture(t)
	resolver := f.repo(t, admissionDB(t, f.path, false))
	target := func(run *taskRun, task, attempt string) authority.Target {
		return authority.Target{ProjectID: "project", ProfileID: "fixture", OwnerID: "alice",
			RunID: run.id, TaskID: task, AttemptID: attempt}
	}

	reported := f.implementingRunAs(t, "alice", "no-current-reported", taskRequest(taskPlan, ""))
	attempt := reported.begin(t, "U1")
	reported.report(t, attempt.ID, candidateX)
	requireTarget(t, resolver, attempt.ID, target(reported, "U1", attempt.ID))

	limit := f.implementingRunAs(t, "alice", "no-current-limit", taskRequest(taskPlan, `{"max_task_attempts":1}`))
	attempt = limit.begin(t, "U1")
	control, successor := limit.fail(t, attempt.ID, AttemptCauseTimeout)
	if successor != nil || control.Position.State != implementation.RunStateBudgetExhausted {
		t.Fatalf("limit fixture: successor %+v, position %+v", successor, control.Position)
	}
	requireTarget(t, resolver, attempt.ID, target(limit, "U1", attempt.ID))

	stopped := f.implementingRunAs(t, "alice", "no-current-stopped", taskRequest(taskPlan, ""))
	u1, u3 := stopped.begin(t, "U1"), stopped.begin(t, "U3")
	stopped.stop(t, RunStopRequest{Event: implementation.RunEventBlock, Code: implementation.StopNoDeliverable, Message: "stopped"})
	requireTarget(t, resolver, u1.ID, target(stopped, "U1", u1.ID))
	requireTarget(t, resolver, u3.ID, target(stopped, "U3", u3.ID))
}

func TestRunResolverUnknownAttempt(t *testing.T) {
	f := newResolverFixture(t)
	run := f.implementingRunAs(t, "alice", "unknown", taskRequest(taskPlan, ""))
	attempt := run.begin(t, "U1")
	for _, id := range []string{"", "absent", strings.ToUpper(attempt.ID), " " + attempt.ID, "U1", run.id} {
		got, err := f.control.ResolveAttemptTarget(admissionContext(t), id)
		if !errors.Is(err, authority.ErrResourceNotFound) || got != (authority.Target{}) {
			t.Fatalf("resolve %q: target %+v, error %v", id, got, err)
		}
	}
}

// Resolving changes nothing: the whole-run snapshot, version and transition log of
// every run stay as they were.
func TestRunResolverIsReadOnly(t *testing.T) {
	f := newResolverFixture(t)
	resolver := f.repo(t, admissionDB(t, f.path, false))
	run := f.implementingRunAs(t, "alice", "read-only", taskRequest(taskPlan, ""))
	first := run.begin(t, "U1")
	_, second := run.fail(t, first.ID, AttemptCauseTimeout)
	other := f.implementingRunAs(t, "bob", "read-only-other", otherProjectRequest(""))
	otherAttempt := other.begin(t, "U1")
	before, otherBefore := snapshotRun(t, f.db, run.id), snapshotRun(t, f.db, other.id)
	for range 3 {
		for _, id := range []string{first.ID, second.ID, otherAttempt.ID} {
			mustResolve(t, resolver, id)
		}
		_, _ = resolver.ResolveAttemptTarget(admissionContext(t), "absent")
	}
	requireRunUnchanged(t, f.db, run.id, before)
	requireRunUnchanged(t, f.db, other.id, otherBefore)
}

// Resolvers on their own handles keep returning a consistent target while a writer
// commits evidence and moves the task to a successor attempt: the current attempt is
// first, then second, never anything else and never back.
func TestRunResolverConcurrentWriter(t *testing.T) {
	f := newResolverFixture(t)
	run := f.implementingRunAs(t, "alice", "concurrent-writer", taskRequest(taskPlan, ""))
	first := run.begin(t, "U1")
	base := authority.Target{ProjectID: "project", ProfileID: "fixture", OwnerID: "alice", RunID: run.id, TaskID: "U1", AttemptID: first.ID}

	const writes, readers = 10, 4
	usage := wellFormedEvidence("usage_settlement")
	ctx := admissionContext(t)
	var second *RunAttempt
	done := make(chan struct{})
	var writerErr error
	go func() {
		defer close(done)
		version := run.version
		for i := range 2*writes + 1 {
			var control *RunControl
			var err error
			if i == writes {
				control, second, err = f.control.FailAttempt(ctx, run.id, version, first.ID, AttemptCauseTimeout)
			} else {
				control, _, err = f.control.RecordEvidence(ctx, run.id, version, usage)
			}
			if err != nil {
				writerErr = err
				return
			}
			version = control.Version
		}
	}()

	var wg sync.WaitGroup
	results := make([][]authority.Target, readers)
	errs := make([]error, readers)
	for i := range readers {
		repo := f.repo(t, admissionDB(t, f.path, false))
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				target, err := repo.ResolveAttemptTarget(ctx, first.ID)
				if err != nil {
					errs[i] = err
					return
				}
				results[i] = append(results[i], target)
				select {
				case <-done:
					return
				default:
					time.Sleep(time.Millisecond)
				}
			}
		}()
	}
	wg.Wait()
	<-done
	if writerErr != nil {
		t.Fatalf("writer: %v", writerErr)
	}
	if second == nil {
		t.Fatal("writer created no successor")
	}
	if got := readStoredControl(t, f.db, run.id); got.Version != run.version+2*writes+1 {
		t.Fatalf("version %d, want %d: resolving must not commit", got.Version, run.version+2*writes+1)
	}
	before, after := base, base
	before.CurrentAttemptID, after.CurrentAttemptID = first.ID, second.ID
	for i, targets := range results {
		if errs[i] != nil {
			t.Fatalf("reader %d: %v", i, errs[i])
		}
		moved := false
		for _, target := range targets {
			switch {
			case target == after:
				moved = true
			case target == before && !moved:
			default:
				t.Fatalf("reader %d saw %+v (moved=%v)", i, target, moved)
			}
		}
	}
	requireTarget(t, f.control, first.ID, after)
}

// The resolved target is a read, not a lock: an attempt that fails between resolve
// and report is rejected by C5's in-transaction re-check when the report carries
// the post-failure version, and by the version check when it carries the old one.
func TestRunResolverResolveCommitRace(t *testing.T) {
	f := newResolverFixture(t)
	credentials, err := NewCredentialRepository(f.db, func() time.Time { return f.now })
	if err != nil {
		t.Fatal(err)
	}
	resolver := f.repo(t, admissionDB(t, f.path, false))
	run := f.implementingRunAs(t, "alice", "race", taskRequest(taskPlan, ""))
	first := run.begin(t, "U1")
	worker, err := credentials.Issue(admissionContext(t), authority.Grant{SubjectID: "worker-1", Kind: authority.Worker,
		ExpiresAt: f.now.Add(time.Hour), WorkerScope: &authority.WorkerScope{ProjectID: "project", ProfileID: "fixture",
			RunID: run.id, TaskID: "U1", AttemptID: first.ID, Operations: []authority.Operation{authority.ReportAttempt}}})
	if err != nil {
		t.Fatal(err)
	}

	resolved := mustResolve(t, resolver, first.ID)
	if _, err := credentials.Authorize(admissionContext(t), worker.Token, authority.ReportAttempt, resolved); err != nil {
		t.Fatalf("current attempt not authorized before the failure: %v", err)
	}
	preFailure := run.version
	_, second := run.fail(t, first.ID, AttemptCauseLostAuthority)

	before := snapshotRun(t, f.db, run.id)
	control, err := f.control.ReportAttempt(admissionContext(t), run.id, run.version, first.ID, candidateX)
	var transition *implementation.AttemptTransitionError
	if control != nil || !errors.As(err, &transition) || transition.From != implementation.AttemptStateFailed ||
		transition.Event != implementation.AttemptEventReport || !errors.Is(err, implementation.ErrTerminal) ||
		errors.Is(err, ErrVersionConflict) {
		t.Fatalf("report after failure with the current version: control %v, error %v", control != nil, err)
	}
	requireRunUnchanged(t, f.db, run.id, before)

	control, err = f.control.ReportAttempt(admissionContext(t), run.id, preFailure, first.ID, candidateX)
	if control != nil || !errors.Is(err, ErrVersionConflict) || errors.As(err, &transition) {
		t.Fatalf("report after failure with the pre-failure version: control %v, error %v", control != nil, err)
	}
	requireRunUnchanged(t, f.db, run.id, before)

	// A fresh resolve now denies the stale credential.
	resolved = mustResolve(t, resolver, first.ID)
	if resolved.CurrentAttemptID != second.ID {
		t.Fatalf("current attempt after failure: %q, want %q", resolved.CurrentAttemptID, second.ID)
	}
	if _, err := credentials.Authorize(admissionContext(t), worker.Token, authority.ReportAttempt, resolved); !errors.Is(err, authority.ErrForbidden) {
		t.Fatalf("stale credential after re-resolve: %v", err)
	}
}
