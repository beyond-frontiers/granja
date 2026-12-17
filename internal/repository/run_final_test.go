package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"granja/internal/implementation"
)

// Candidate heads of the final stage. finalHead is the head C11 normally sets;
// staleHead is another full commit, used for evidence bound to a different head.
const (
	finalHead = "d4e5f60718293a4b5c6d7e8f9012345678a1b2c3"
	staleHead = "e5f60718293a4b5c6d7e8f9012345678a1b2c3d4"
)

const pullRequestDetail = `{"pr_url":"https://example.invalid/pr/1","handed_off_at":"2026-11-07T07:02:03Z"}`

// finalPlan is a supplied one-unit plan (P1 covers S1, S2 and checks C1, C2) for
// taskBrief, written in RFC 8785 form so its digest is the sha256 of the text.
const finalPlan = otherPlanCanonical

// proofItems verifies every binding item of taskBrief (scope S1, S2, decision D1,
// constraint N1) and every final check (C1, C2).
func proofItems() []implementation.EvidenceItem {
	return []implementation.EvidenceItem{
		evidenceItem("scope", "S1", "verified"), evidenceItem("scope", "S2", "verified"),
		evidenceItem("decision", "D1", "verified"), evidenceItem("constraint", "N1", "verified"),
		evidenceItem("check", "C1", "verified"), evidenceItem("check", "C2", "verified"),
	}
}

func headEvidence(purpose, head, result string) EvidenceRecord {
	record := wellFormedEvidence(purpose)
	record.CandidateHead, record.Result = head, implementation.EvidenceResult(result)
	return record
}

func finalProofEvidence(head, result string) EvidenceRecord {
	record := headEvidence("final_proof", head, result)
	record.Items = proofItems()
	return record
}

func pullRequestEvidence(head, result string) EvidenceRecord {
	record := headEvidence("pull_request", head, result)
	record.Detail = []byte(pullRequestDetail)
	return record
}

func ciEvidence(head, result, requiredCI string) EvidenceRecord {
	record := headEvidence("ci", head, result)
	record.Detail = []byte(`{"required_ci":"` + requiredCI + `"}`)
	return record
}

func usageEvidence(result, accounting string, reserved int) EvidenceRecord {
	record := wellFormedEvidence("usage_settlement")
	record.Result = implementation.EvidenceResult(result)
	record.Detail = []byte(fmt.Sprintf(`{"accounting":%q,"reserved":%d}`, accounting, reserved))
	return record
}

func onBase(record EvidenceRecord, base string) EvidenceRecord {
	record.BaseCommit = base
	return record
}

func (r *taskRun) completeTasks(t *testing.T) *RunControl {
	t.Helper()
	control, err := r.repo.CompleteTasks(admissionContext(t), r.id, r.version)
	r.accept(t, control, err, "complete tasks")
	return control
}

func (r *taskRun) acceptRunIntegration(t *testing.T, evidenceID string) *RunControl {
	t.Helper()
	control, err := r.repo.AcceptRunIntegration(admissionContext(t), r.id, r.version, evidenceID)
	r.accept(t, control, err, "accept run integration")
	return control
}

func (r *taskRun) acceptFinalProof(t *testing.T, evidenceID string) *RunControl {
	t.Helper()
	control, err := r.repo.AcceptFinalProof(admissionContext(t), r.id, r.version, evidenceID)
	r.accept(t, control, err, "accept final proof")
	return control
}

func (r *taskRun) acceptReview(t *testing.T, evidenceID string) *RunControl {
	t.Helper()
	control, err := r.repo.AcceptReview(admissionContext(t), r.id, r.version, evidenceID)
	r.accept(t, control, err, "accept review")
	return control
}

func (r *taskRun) recordPullRequest(t *testing.T, evidenceID string) *RunControl {
	t.Helper()
	control, err := r.repo.RecordPullRequest(admissionContext(t), r.id, r.version, evidenceID)
	r.accept(t, control, err, "record pull request")
	return control
}

func (r *taskRun) succeed(t *testing.T) *RunControl {
	t.Helper()
	control, err := r.repo.Succeed(admissionContext(t), r.id, r.version)
	r.accept(t, control, err, "succeed")
	return control
}

// finalRun drives one admitted run with finalPlan through the real commands; head
// is the candidate head its run-level integration evidence names.
type finalRun struct {
	*taskRun
	head    string
	attempt *RunAttempt
}

// finalRun admits a run and brings it to running/implementing through C1–C3.
func (f *runControlFixture) finalRun(t *testing.T, key string) *finalRun {
	t.Helper()
	run := f.planningRun(t, key, taskRequest(finalPlan, ""))
	run.acceptPlanning(t, run.record(t, specificationEvidence()).ID,
		run.record(t, planEvidence(`{}`, digestOf(finalPlan))).ID)
	return &finalRun{taskRun: run, head: finalHead}
}

func (r *finalRun) phase(t *testing.T) string {
	t.Helper()
	return string(mustLoadControl(t, r.repo, r.id).Position.Phase)
}

// advance moves the run forward through the real commands until it is in phase to,
// recording passing evidence bound to the run base and r.head on the way.
func (r *finalRun) advance(t *testing.T, to string) {
	t.Helper()
	for phase := r.phase(t); phase != to; phase = r.phase(t) {
		switch phase {
		case "implementing":
			r.attempt = r.begin(t, "P1")
			r.finish(t, "P1", r.attempt, candidateX, "C1", "C2")
			r.completeTasks(t)
		case "integrating":
			r.acceptRunIntegration(t, r.record(t, headEvidence("integration", r.head, "pass")).ID)
		case "testing":
			r.acceptFinalProof(t, r.record(t, finalProofEvidence(r.head, "pass")).ID)
		case "reviewing":
			r.acceptReview(t, r.record(t, headEvidence("review", r.head, "pass")).ID)
		case "publishing_pr":
			r.recordPullRequest(t, r.record(t, pullRequestEvidence(r.head, "pass")).ID)
		default:
			t.Fatalf("cannot advance from %s to %s", phase, to)
		}
	}
}

// settle records the passing waiting_for_ci evidence for each named purpose
// (ci, publication_reconciliation, usage_settlement).
func (r *finalRun) settle(t *testing.T, purposes ...string) {
	t.Helper()
	for _, purpose := range purposes {
		switch purpose {
		case "ci":
			r.record(t, ciEvidence(r.head, "pass", "passed"))
		case "publication_reconciliation":
			r.record(t, headEvidence("publication_reconciliation", r.head, "pass"))
		case "usage_settlement":
			r.record(t, usageEvidence("pass", "known", 0))
		default:
			t.Fatalf("unknown settlement purpose %s", purpose)
		}
	}
}

var allSettlements = []string{"ci", "publication_reconciliation", "usage_settlement"}

// readyRun is a run in waiting_for_ci with every success prerequisite recorded.
func (f *runControlFixture) readyRun(t *testing.T, key string) *finalRun {
	t.Helper()
	run := f.finalRun(t, key)
	run.advance(t, "waiting_for_ci")
	run.settle(t, allSettlements...)
	return run
}

// moveHeadFixture changes the run's candidate head by direct SQL (a labelled
// fixture: no 005 command changes a set head; TASK-013 may add one) together
// with the transition record T2 requires.
func (r *taskRun) moveHeadFixture(t *testing.T, head string) {
	t.Helper()
	control := readStoredControl(t, r.f.db, r.id)
	position := [2]string{control.State, control.Phase}
	insertFixtureTransition(t, r.f.db, r.id, r.version+1, position, position)
	execFixture(t, r.f.db, `UPDATE implementation_run_control SET version = ?, candidate_head = ? WHERE run_id = ?`,
		r.version+1, head, r.id)
	r.version++
}

// requireSuccessGuard requires the typed success rejection naming prerequisite
// and mentioning reason.
func requireSuccessGuard(t *testing.T, err error, prerequisite, reason string) {
	t.Helper()
	var guard *implementation.SuccessGuardError
	if !errors.As(err, &guard) || !errors.Is(err, implementation.ErrSuccessGuard) {
		t.Fatalf("want success guard %s (%q); got %v", prerequisite, reason, err)
	}
	if string(guard.Prerequisite) != prerequisite || !strings.Contains(guard.Reason, reason) {
		t.Fatalf("success guard: got %s %q; want %s %q", guard.Prerequisite, guard.Reason, prerequisite, reason)
	}
}

// requireNotSucceeded calls Succeed and requires the success guard and no change.
func (r *taskRun) requireNotSucceeded(t *testing.T, prerequisite, reason string) {
	t.Helper()
	before := snapshotRun(t, r.f.db, r.id)
	control, err := r.repo.Succeed(admissionContext(t), r.id, r.version)
	if control != nil {
		t.Fatalf("Succeed returned a snapshot with %v", err)
	}
	requireSuccessGuard(t, err, prerequisite, reason)
	requireRunUnchanged(t, r.f.db, r.id, before)
	if got := readStoredControl(t, r.f.db, r.id); got.State != "running" || got.RunState != "running" {
		t.Fatalf("run left running: %+v", got)
	}
}

// finalCommand is one of C10–C15 with its From phase (proposal §2.1).
type finalCommand struct {
	name, from string
	call       func(ctx context.Context, repo *RunControlRepository, runID string, version int64, evidenceID string) (*RunControl, error)
}

var finalCommands = []finalCommand{
	{"CompleteTasks", "implementing", func(ctx context.Context, repo *RunControlRepository, runID string, v int64, _ string) (*RunControl, error) {
		return repo.CompleteTasks(ctx, runID, v)
	}},
	{"AcceptRunIntegration", "integrating", func(ctx context.Context, repo *RunControlRepository, runID string, v int64, id string) (*RunControl, error) {
		return repo.AcceptRunIntegration(ctx, runID, v, id)
	}},
	{"AcceptFinalProof", "testing", func(ctx context.Context, repo *RunControlRepository, runID string, v int64, id string) (*RunControl, error) {
		return repo.AcceptFinalProof(ctx, runID, v, id)
	}},
	{"AcceptReview", "reviewing", func(ctx context.Context, repo *RunControlRepository, runID string, v int64, id string) (*RunControl, error) {
		return repo.AcceptReview(ctx, runID, v, id)
	}},
	{"RecordPullRequest", "publishing_pr", func(ctx context.Context, repo *RunControlRepository, runID string, v int64, id string) (*RunControl, error) {
		return repo.RecordPullRequest(ctx, runID, v, id)
	}},
	{"Succeed", "waiting_for_ci", func(ctx context.Context, repo *RunControlRepository, runID string, v int64, _ string) (*RunControl, error) {
		return repo.Succeed(ctx, runID, v)
	}},
}

// The whole line through the real commands, three tasks: C1, C2, C17, C3, then per
// task C4, C5, C17, C7, C17, C9; C10; C17, C11; C17, C12; C17, C13; C17, C14;
// C17 ×3; C15. Every returned snapshot equals Load; the transition log is exactly
// the hand-written sequence; a second Succeed is terminal.
func TestRunFinalLifecycleToSucceeded(t *testing.T) {
	f := newRunControlFixture(t)
	run := f.implementingRun(t, "lifecycle", "")
	u1 := run.begin(t, "U1")
	run.finish(t, "U1", u1, candidateX, "C1")
	u2 := run.begin(t, "U2")
	run.finish(t, "U2", u2, candidateY, "C2")
	u3 := run.begin(t, "U3")
	run.finish(t, "U3", u3, candidateZ)
	run.completeTasks(t)
	requireTransition(t, lastTransition(t, f.db, run.id), "CompleteTasks", "tasks_complete",
		"running/implementing", "running/integrating", "", "")
	integration := run.record(t, headEvidence("integration", strings.ToUpper(finalHead), "pass"))
	if control := run.acceptRunIntegration(t, integration.ID); control.CandidateHead != finalHead {
		t.Fatalf("C11 head: %q", control.CandidateHead)
	}
	requireTransition(t, lastTransition(t, f.db, run.id), "AcceptRunIntegration", "integration_ready",
		"running/integrating", "running/testing", "", "", integration.ID)
	if stored := readStoredControl(t, f.db, run.id); stored.CandidateHead != nullText(finalHead) {
		t.Fatalf("stored candidate_head: %+v", stored.CandidateHead)
	}
	proof := run.record(t, finalProofEvidence(finalHead, "pass"))
	run.acceptFinalProof(t, proof.ID)
	requireTransition(t, lastTransition(t, f.db, run.id), "AcceptFinalProof", "final_proof_accepted",
		"running/testing", "running/reviewing", "", "", proof.ID)
	review := run.record(t, headEvidence("review", finalHead, "pass"))
	run.acceptReview(t, review.ID)
	requireTransition(t, lastTransition(t, f.db, run.id), "AcceptReview", "review_accepted",
		"running/reviewing", "running/publishing_pr", "", "", review.ID)
	pullRequest := run.record(t, pullRequestEvidence(finalHead, "pass"))
	run.recordPullRequest(t, pullRequest.ID)
	requireTransition(t, lastTransition(t, f.db, run.id), "RecordPullRequest", "pr_published",
		"running/publishing_pr", "running/waiting_for_ci", "", "", pullRequest.ID)
	run.record(t, ciEvidence(finalHead, "pass", "not_required_by_policy"))
	run.record(t, headEvidence("publication_reconciliation", finalHead, "pass"))
	run.record(t, usageEvidence("pass", "known", 0))
	succeeded := run.succeed(t)
	requireTransition(t, lastTransition(t, f.db, run.id), "Succeed", "succeed",
		"running/waiting_for_ci", "succeeded/done", "", "")

	want := &RunControl{RunID: run.id, Version: 37, Position: controlPosition("succeeded", "done"),
		SpecStatus: "ready", PlanOrigin: "supplied", BaseCommit: controlBase, CandidateHead: finalHead}
	if !reflect.DeepEqual(succeeded, want) {
		t.Fatalf("final snapshot:\n got %+v\nwant %+v", succeeded, want)
	}
	if stored := readStoredControl(t, f.db, run.id); stored.RunState != "succeeded" || stored.State != "succeeded" {
		t.Fatalf("stored state: %+v", stored)
	}

	// Hand-written transition log: version, command, event, from → to.
	implementing := "running/implementing>running/implementing"
	taskSteps := []string{"BeginTask begin_implementation", "ReportAttempt implementation_reported",
		"RecordEvidence evidence_recorded", "AcceptTaskCheck task_check_passed",
		"RecordEvidence evidence_recorded", "AcceptIntegration integration_accepted"}
	wantLog := []string{
		"2 Start start queued/queued>running/preparing",
		"3 RecordPreparation preparation_ready running/preparing>running/planning",
		"4 RecordEvidence evidence_recorded running/planning>running/planning",
		"5 RecordEvidence evidence_recorded running/planning>running/planning",
		"6 AcceptPlanning planning_accepted running/planning>running/implementing",
	}
	for task := 0; task < 3; task++ {
		for step, label := range taskSteps {
			wantLog = append(wantLog, fmt.Sprintf("%d %s %s", 7+6*task+step, label, implementing))
		}
	}
	wantLog = append(wantLog,
		"25 CompleteTasks tasks_complete running/implementing>running/integrating",
		"26 RecordEvidence evidence_recorded running/integrating>running/integrating",
		"27 AcceptRunIntegration integration_ready running/integrating>running/testing",
		"28 RecordEvidence evidence_recorded running/testing>running/testing",
		"29 AcceptFinalProof final_proof_accepted running/testing>running/reviewing",
		"30 RecordEvidence evidence_recorded running/reviewing>running/reviewing",
		"31 AcceptReview review_accepted running/reviewing>running/publishing_pr",
		"32 RecordEvidence evidence_recorded running/publishing_pr>running/publishing_pr",
		"33 RecordPullRequest pr_published running/publishing_pr>running/waiting_for_ci",
		"34 RecordEvidence evidence_recorded running/waiting_for_ci>running/waiting_for_ci",
		"35 RecordEvidence evidence_recorded running/waiting_for_ci>running/waiting_for_ci",
		"36 RecordEvidence evidence_recorded running/waiting_for_ci>running/waiting_for_ci",
		"37 Succeed succeed running/waiting_for_ci>succeeded/done",
	)
	var gotLog []string
	for _, tr := range readTransitions(t, f.db, run.id) {
		gotLog = append(gotLog, fmt.Sprintf("%d %s %s %s/%s>%s/%s", tr.Version, tr.Command, tr.Event,
			tr.FromState, tr.FromPhase, tr.ToState, tr.ToPhase))
	}
	if !reflect.DeepEqual(gotLog, wantLog) {
		t.Fatalf("transition log:\n got %s\nwant %s", strings.Join(gotLog, "\n     "), strings.Join(wantLog, "\n     "))
	}

	// Terminal: a second Succeed and every other final command are rejected.
	before := snapshotRun(t, f.db, run.id)
	for _, command := range finalCommands {
		control, err := command.call(admissionContext(t), f.control, run.id, run.version, integration.ID)
		if control != nil || !errors.Is(err, implementation.ErrTerminal) {
			t.Fatalf("%s on a succeeded run: %v", command.name, err)
		}
		requireRunUnchanged(t, f.db, run.id, before)
	}
}

// C10: at least one task and every task done.
func TestRunFinalCompleteTasks(t *testing.T) {
	f := newRunControlFixture(t)
	run := f.implementingRun(t, "complete", "")
	reject := func(reason string) {
		t.Helper()
		before := snapshotRun(t, f.db, run.id)
		_, err := f.control.CompleteTasks(admissionContext(t), run.id, run.version)
		run.requireRejected(t, before, err, ErrTasksNotDone, reason)
	}
	reject("U1 is pending")
	u1 := run.begin(t, "U1")
	run.finish(t, "U1", u1, candidateX, "C1")
	reject("U2 is pending")
	u2 := run.begin(t, "U2")
	reject("U2 is implementing")
	run.report(t, u2.ID, candidateY)
	reject("U2 is testing")
	run.acceptCheck(t, "U2", run.record(t, taskCheckEvidence("U2", candidateY, "pass", "C2")).ID)
	reject("U2 is integrating")
	run.acceptIntegration(t, "U2", run.record(t, integrationEvidence("U2", candidateY, "pass")).ID)
	reject("U3 is pending")
	u3 := run.begin(t, "U3")
	run.finish(t, "U3", u3, candidateZ)
	run.completeTasks(t)

	// A run in implementing without any task (direct-SQL phase fixture: C3 always
	// creates at least one task, so only a fixture can reach this).
	runID, version := f.runInPhase(t, "no-tasks", "implementing")
	empty := &taskRun{f: f, repo: f.control, id: runID, version: version}
	before := snapshotRun(t, f.db, runID)
	_, err := f.control.CompleteTasks(admissionContext(t), runID, version)
	empty.requireRejected(t, before, err, ErrTasksNotDone, "no tasks")
}

// C11: run-level integration evidence (no task), pass, on the run base, effective
// on its (purpose, base) key; it sets the candidate head, once.
func TestRunFinalAcceptRunIntegration(t *testing.T) {
	f := newRunControlFixture(t)
	other := f.finalRun(t, "integration-other")
	other.advance(t, "integrating")
	otherRow := other.record(t, headEvidence("integration", finalHead, "pass"))

	run := f.finalRun(t, "integration")
	run.attempt = run.begin(t, "P1")
	run.report(t, run.attempt.ID, candidateX)
	taskCheck := run.record(t, taskCheckEvidence("P1", candidateX, "pass", "C1", "C2"))
	run.acceptCheck(t, "P1", taskCheck.ID)
	taskIntegration := run.record(t, integrationEvidence("P1", candidateX, "pass"))
	run.acceptIntegration(t, "P1", taskIntegration.ID)
	run.completeTasks(t)
	reject := func(evidenceID string, want error, reason string) {
		t.Helper()
		before := snapshotRun(t, f.db, run.id)
		_, err := f.control.AcceptRunIntegration(admissionContext(t), run.id, run.version, evidenceID)
		run.requireRejected(t, before, err, want, reason)
	}
	reject("absent", ErrEvidenceNotUsable, "is not evidence of this run")
	reject(otherRow.ID, ErrEvidenceNotUsable, "is not evidence of this run")
	reject(taskCheck.ID, ErrEvidenceNotUsable, "has purpose task_check")
	reject(taskIntegration.ID, ErrEvidenceNotUsable, "is task-level")
	reject(run.record(t, headEvidence("integration", finalHead, "fail")).ID, ErrEvidenceNotUsable, "has result fail")
	reject(run.record(t, headEvidence("integration", finalHead, "unavailable")).ID, ErrEvidenceNotUsable, "has result unavailable")
	reject(run.record(t, onBase(headEvidence("integration", finalHead, "pass"), controlOtherBase)).ID,
		ErrEvidenceNotUsable, "is not bound to the run base")
	// The key is (purpose, base): a later run-level row on the base supersedes an
	// earlier one whatever head either names.
	older := run.record(t, headEvidence("integration", staleHead, "pass"))
	newer := run.record(t, headEvidence("integration", strings.ToUpper(finalHead), "pass"))
	reject(older.ID, ErrEvidenceNotUsable, "superseded")
	if control := run.acceptRunIntegration(t, newer.ID); control.CandidateHead != finalHead {
		t.Fatalf("candidate head %q", control.CandidateHead)
	}
	before := snapshotRun(t, f.db, run.id)
	_, err := f.control.AcceptRunIntegration(admissionContext(t), run.id, run.version, newer.ID)
	run.requireRejected(t, before, err, implementation.ErrIllegalTransition, "")

	// Set once: a head already set in integrating (direct-SQL fixture; no 005
	// command sets a head before C11) is never replaced, by the same or another head.
	again := f.finalRun(t, "integration-again")
	again.advance(t, "integrating")
	again.moveHeadFixture(t, staleHead)
	for _, head := range []string{finalHead, staleHead} {
		row := again.record(t, headEvidence("integration", head, "pass"))
		before := snapshotRun(t, f.db, again.id)
		_, err := f.control.AcceptRunIntegration(admissionContext(t), again.id, again.version, row.ID)
		again.requireRejected(t, before, err, ErrCandidateHeadAlreadySet, "")
	}
	if stored := readStoredControl(t, f.db, again.id); stored.CandidateHead != nullText(staleHead) {
		t.Fatalf("head replaced: %+v", stored.CandidateHead)
	}
}

// rejectEntry calls a C12–C14 command and requires the rejection and no change.
func (r *finalRun) rejectEntry(t *testing.T, command finalCommand, evidenceID string, want error, reason string) {
	t.Helper()
	before := snapshotRun(t, r.f.db, r.id)
	control, err := command.call(admissionContext(t), r.repo, r.id, r.version, evidenceID)
	if control != nil {
		t.Fatalf("%s returned a snapshot", command.name)
	}
	r.requireRejected(t, before, err, want, reason)
}

func finalCommandNamed(name string) finalCommand {
	for _, command := range finalCommands {
		if command.name == name {
			return command
		}
	}
	panic(name)
}

// Shared entry-guard cases of C12, C13 and C14 (proposal §5 row 005f): missing and
// non-pass evidence, evidence bound to another head (recorded while the run head
// is finalHead), a case varying only the base, and a P1 pass superseded by a P2 fail.
func requireHeadBoundEntry(t *testing.T, f *runControlFixture, run *finalRun, command finalCommand, purpose string,
	build func(head, result string) EvidenceRecord) {
	t.Helper()
	other := f.readyRun(t, "entry-other-"+purpose)
	otherRow := other.record(t, usageEvidence("pass", "known", 0))
	run.rejectEntry(t, command, "absent", ErrEvidenceNotUsable, "is not evidence of this run")
	run.rejectEntry(t, command, otherRow.ID, ErrEvidenceNotUsable, "is not evidence of this run")
	run.rejectEntry(t, command, run.record(t, usageEvidence("pass", "known", 0)).ID, ErrEvidenceNotUsable, "has purpose usage_settlement")
	run.rejectEntry(t, command, run.record(t, build(finalHead, "fail")).ID, ErrEvidenceNotUsable, "has result fail")
	run.rejectEntry(t, command, run.record(t, build(finalHead, "unavailable")).ID, ErrEvidenceNotUsable, "has result unavailable")
	run.rejectEntry(t, command, run.record(t, build(staleHead, "pass")).ID, ErrEvidenceNotUsable, "candidate head")
	run.rejectEntry(t, command, run.record(t, onBase(build(finalHead, "pass"), controlOtherBase)).ID, ErrEvidenceNotUsable, "run base")
	p1 := run.record(t, build(finalHead, "pass"))
	run.record(t, build(finalHead, "fail"))
	run.rejectEntry(t, command, p1.ID, ErrEvidenceNotUsable, "superseded")
}

// requireHeadMovedEntry is the other order: evidence recorded while the run head
// was staleHead, then the head moved to finalHead (direct-SQL fixture); the old
// evidence is rejected and evidence on the new head is accepted.
func requireHeadMovedEntry(t *testing.T, f *runControlFixture, phase string, command finalCommand,
	build func(head, result string) EvidenceRecord) *finalRun {
	t.Helper()
	run := f.finalRun(t, "moved-"+phase)
	run.head = staleHead
	run.advance(t, phase)
	old := run.record(t, build(staleHead, "pass"))
	run.moveHeadFixture(t, finalHead)
	run.head = finalHead
	run.rejectEntry(t, command, old.ID, ErrEvidenceNotUsable, "candidate head")
	return run
}

// C12: effective final_proof pass from the tester on the run base and head,
// verifying every binding item and every final check.
func TestRunFinalAcceptFinalProof(t *testing.T) {
	f := newRunControlFixture(t)
	command := finalCommandNamed("AcceptFinalProof")
	run := f.finalRun(t, "proof")
	run.advance(t, "testing")
	requireHeadBoundEntry(t, f, run, command, "final_proof", finalProofEvidence)
	missing := func(targetType, id string) EvidenceRecord {
		record := finalProofEvidence(finalHead, "pass")
		record.Items = nil
		for _, item := range proofItems() {
			if string(item.TargetType) != targetType || item.TargetID != id {
				record.Items = append(record.Items, item)
			}
		}
		return record
	}
	for _, item := range [][2]string{{"scope", "S2"}, {"decision", "D1"}, {"constraint", "N1"}, {"check", "C2"}} {
		run.rejectEntry(t, command, run.record(t, missing(item[0], item[1])).ID, ErrEvidenceNotUsable,
			fmt.Sprintf("does not verify %s %q", item[0], item[1]))
	}
	mismatch := finalProofEvidence(finalHead, "pass")
	mismatch.Items[4] = evidenceItem("check", "C1", "mismatch")
	run.rejectEntry(t, command, run.record(t, mismatch).ID, ErrEvidenceNotUsable, `does not verify check "C1"`)
	notVerified := finalProofEvidence(finalHead, "pass")
	notVerified.Items[0] = evidenceItem("scope", "S1", "not_verified")
	run.rejectEntry(t, command, run.record(t, notVerified).ID, ErrEvidenceNotUsable, `does not verify scope "S1"`)
	proof := run.record(t, finalProofEvidence(finalHead, "pass"))
	run.acceptFinalProof(t, proof.ID)
	requireTransition(t, lastTransition(t, f.db, run.id), "AcceptFinalProof", "final_proof_accepted",
		"running/testing", "running/reviewing", "", "", proof.ID)

	moved := requireHeadMovedEntry(t, f, "testing", command, finalProofEvidence)
	moved.acceptFinalProof(t, moved.record(t, finalProofEvidence(finalHead, "pass")).ID)
}

// C13: effective review pass from the reviewer on the run base and head, with the
// final proof still bound to that head, and no attempt behind the review.
func TestRunFinalAcceptReview(t *testing.T) {
	f := newRunControlFixture(t)
	command := finalCommandNamed("AcceptReview")
	reviewOn := func(head, result string) EvidenceRecord { return headEvidence("review", head, result) }
	run := f.finalRun(t, "review")
	run.advance(t, "reviewing")
	requireHeadBoundEntry(t, f, run, command, "review", reviewOn)
	review := run.record(t, reviewOn(finalHead, "pass"))
	run.acceptReview(t, review.ID)
	requireTransition(t, lastTransition(t, f.db, run.id), "AcceptReview", "review_accepted",
		"running/reviewing", "running/publishing_pr", "", "", review.ID)

	// After the head moved, a review of the new head is still refused: the final
	// proof C12 accepted is bound to the old head.
	moved := requireHeadMovedEntry(t, f, "reviewing", command, reviewOn)
	moved.rejectEntry(t, command, moved.record(t, reviewOn(finalHead, "pass")).ID, ErrFinalProofNotCurrent, "")

	// A review row naming an attempt (direct-SQL fixture: C17 refuses attempt_id).
	attempted := f.finalRun(t, "review-attempt")
	attempted.advance(t, "reviewing")
	execFixture(t, f.db, `INSERT INTO implementation_evidence (id, run_id, purpose, producer_role, task_id, attempt_id,
		base_commit, candidate_head, result, artifact_sha256, detail, recorded_version)
		VALUES ('fixture-review-x', ?, 'review', 'reviewer', NULL, ?, ?, ?, 'pass', ?, '{}', 1000)`,
		attempted.id, attempted.attempt.ID, controlBase, finalHead, evidenceArtifact)
	attempted.rejectEntry(t, command, "fixture-review-x", ErrEvidenceNotUsable, "names attempt "+attempted.attempt.ID)
}

// C14: effective pull_request pass from the publisher on the run base and head
// whose detail has a non-empty pr_url and handed_off_at (C17 does not check them).
func TestRunFinalRecordPullRequest(t *testing.T) {
	f := newRunControlFixture(t)
	command := finalCommandNamed("RecordPullRequest")
	run := f.finalRun(t, "pull-request")
	run.advance(t, "publishing_pr")
	requireHeadBoundEntry(t, f, run, command, "pull_request", pullRequestEvidence)
	for detail, member := range map[string]string{
		`{"handed_off_at":"2026-11-07T07:02:03Z"}`:                       "pr_url",
		`{"pr_url":"","handed_off_at":"2026-11-07T07:02:03Z"}`:           "pr_url",
		`{"pr_url":"  ","handed_off_at":"2026-11-07T07:02:03Z"}`:         "pr_url",
		`{"pr_url":7,"handed_off_at":"2026-11-07T07:02:03Z"}`:            "pr_url",
		`{"pr_url":null,"handed_off_at":"2026-11-07T07:02:03Z"}`:         "pr_url",
		`{"pr_url":"https://example.invalid/pr/1"}`:                      "handed_off_at",
		`{"pr_url":"https://example.invalid/pr/1","handed_off_at":""}`:   "handed_off_at",
		`{"pr_url":"https://example.invalid/pr/1","handed_off_at":true}`: "handed_off_at",
	} {
		record := pullRequestEvidence(finalHead, "pass")
		record.Detail = []byte(detail)
		run.rejectEntry(t, command, run.record(t, record).ID, ErrEvidenceNotUsable, "detail has no non-empty "+member)
	}
	pullRequest := run.record(t, pullRequestEvidence(finalHead, "pass"))
	run.recordPullRequest(t, pullRequest.ID)
	requireTransition(t, lastTransition(t, f.db, run.id), "RecordPullRequest", "pr_published",
		"running/publishing_pr", "running/waiting_for_ci", "", "", pullRequest.ID)

	requireHeadMovedEntry(t, f, "publishing_pr", command, pullRequestEvidence)
}

// S7-ci through commands: each CI omission leaves the run not succeeded; then
// success exactly once and a second Succeed is terminal.
func TestRunFinalSucceedRequiresCI(t *testing.T) {
	f := newRunControlFixture(t)
	run := f.finalRun(t, "ci")
	run.advance(t, "waiting_for_ci")
	run.settle(t, "publication_reconciliation", "usage_settlement")
	const s7 = "reviewed_pr_delivery"
	run.requireNotSucceeded(t, s7, "no passing CI evidence")
	run.record(t, ciEvidence(finalHead, "fail", "passed"))
	run.requireNotSucceeded(t, s7, "no passing CI evidence")
	run.record(t, ciEvidence(finalHead, "unavailable", "passed"))
	run.requireNotSucceeded(t, s7, "no passing CI evidence")
	for _, requiredCI := range []string{"failed", "pending", "", "PASSED"} {
		run.record(t, ciEvidence(finalHead, "pass", requiredCI))
		run.requireNotSucceeded(t, s7, fmt.Sprintf("required_ci is %q", requiredCI))
	}
	// A passing row bound to another head or base does not count (the effective
	// row on the run's key is still the last one above).
	run.record(t, ciEvidence(staleHead, "pass", "passed"))
	run.requireNotSucceeded(t, s7, `required_ci is "PASSED"`)
	run.record(t, onBase(ciEvidence(finalHead, "pass", "passed"), controlOtherBase))
	run.requireNotSucceeded(t, s7, `required_ci is "PASSED"`)
	run.record(t, ciEvidence(finalHead, "pass", "passed"))
	if control := run.succeed(t); control.Position != controlPosition("succeeded", "done") {
		t.Fatalf("not succeeded: %+v", control)
	}
	before := snapshotRun(t, f.db, run.id)
	_, err := f.control.Succeed(admissionContext(t), run.id, run.version)
	run.requireRejected(t, before, err, implementation.ErrTerminal, "")
	var succeeded int
	for _, tr := range readTransitions(t, f.db, run.id) {
		if tr.ToState == "succeeded" {
			succeeded++
		}
	}
	if succeeded != 1 {
		t.Fatalf("succeeded transitions: %d", succeeded)
	}
}

// S9 through commands: missing, failing, unavailable, unknown accounting, a
// reservation, each leave the run not succeeded.
func TestRunFinalSucceedRequiresUsageSettlement(t *testing.T) {
	f := newRunControlFixture(t)
	run := f.finalRun(t, "usage")
	run.advance(t, "waiting_for_ci")
	run.settle(t, "ci", "publication_reconciliation")
	const s9 = "usage_settled"
	run.requireNotSucceeded(t, s9, "no passing usage settlement")
	run.record(t, usageEvidence("fail", "known", 0))
	run.requireNotSucceeded(t, s9, "no passing usage settlement")
	run.record(t, usageEvidence("unavailable", "known", 0))
	run.requireNotSucceeded(t, s9, "no passing usage settlement")
	run.record(t, usageEvidence("pass", "unknown", 0))
	run.requireNotSucceeded(t, s9, `usage accounting is "unknown"`)
	run.record(t, usageEvidence("pass", "known", 3))
	run.requireNotSucceeded(t, s9, "reserved=0")
	run.settle(t, "usage_settlement")
	run.succeed(t)
}

// S9 through commands: usage settled before the last attempt ended does not count.
func TestRunFinalSucceedRequiresUsageAfterLastAttempt(t *testing.T) {
	f := newRunControlFixture(t)
	run := f.finalRun(t, "usage-early")
	run.attempt = run.begin(t, "P1")
	run.report(t, run.attempt.ID, candidateX)
	run.acceptCheck(t, "P1", run.record(t, taskCheckEvidence("P1", candidateX, "pass", "C1", "C2")).ID)
	run.record(t, usageEvidence("pass", "known", 0))
	run.acceptIntegration(t, "P1", run.record(t, integrationEvidence("P1", candidateX, "pass")).ID)
	ended := storedAttemptByID(t, f.db, run.id, run.attempt.ID).EndedVersion.Int64
	run.completeTasks(t)
	run.advance(t, "waiting_for_ci")
	run.settle(t, "ci", "publication_reconciliation")
	run.requireNotSucceeded(t, "usage_settled", fmt.Sprintf("not after the last attempt ended at %d", ended))
	run.settle(t, "usage_settlement")
	run.succeed(t)
}

// S10 through commands: missing, failing, unavailable or stale-head reconciliation
// leaves the run not succeeded.
func TestRunFinalSucceedRequiresPublicationReconciliation(t *testing.T) {
	f := newRunControlFixture(t)
	run := f.finalRun(t, "reconciliation")
	run.advance(t, "waiting_for_ci")
	run.settle(t, "ci", "usage_settlement")
	const s10 = "publication_reconciled"
	run.requireNotSucceeded(t, s10, "no passing publication reconciliation")
	for _, result := range []string{"fail", "unavailable"} {
		run.record(t, headEvidence("publication_reconciliation", finalHead, result))
		run.requireNotSucceeded(t, s10, "no passing publication reconciliation")
	}
	run.record(t, headEvidence("publication_reconciliation", staleHead, "pass"))
	run.requireNotSucceeded(t, s10, "no passing publication reconciliation")
	run.record(t, onBase(headEvidence("publication_reconciliation", finalHead, "pass"), controlOtherBase))
	run.requireNotSucceeded(t, s10, "no passing publication reconciliation")
	run.settle(t, "publication_reconciliation")
	run.succeed(t)
}

// Two runs on the same base and head in one database: run B's passing ci,
// publication_reconciliation and usage_settlement never count for run A; run C's
// unfinished task and active attempt never block run A.
func TestRunFinalSucceedIgnoresOtherRuns(t *testing.T) {
	f := newRunControlFixture(t)
	a := f.finalRun(t, "two-runs-a")
	a.advance(t, "waiting_for_ci")
	b := f.readyRun(t, "two-runs-b")
	c := f.finalRun(t, "two-runs-c")
	c.begin(t, "P1")
	a.requireNotSucceeded(t, "reviewed_pr_delivery", "no passing CI evidence")
	a.settle(t, "ci")
	a.requireNotSucceeded(t, "usage_settled", "no passing usage settlement")
	a.settle(t, "usage_settlement")
	a.requireNotSucceeded(t, "publication_reconciled", "no passing publication reconciliation")
	a.settle(t, "publication_reconciliation")
	a.succeed(t)
	b.succeed(t)
	if got := storedTaskState(t, f.db, c.id, "P1"); got != "implementing" {
		t.Fatalf("run C task: %s", got)
	}
}

// fixtureEvidence is an evidence row inserted by direct SQL (a labelled fixture).
// Its recorded_version is one no commit of the run produced.
type fixtureEvidence struct {
	purpose, task, attempt, base, head, result, detail string
	version                                            int64
	items                                              []implementation.EvidenceItem
}

func insertEvidenceFixture(t *testing.T, tx *sql.Tx, runID string, row fixtureEvidence) {
	t.Helper()
	id := fmt.Sprintf("fixture-%s-%d", row.purpose, row.version)
	if row.detail == "" {
		row.detail = "{}"
	}
	txFixture(t, tx, `INSERT INTO implementation_evidence (id, run_id, purpose, producer_role, task_id, attempt_id,
		base_commit, candidate_head, result, artifact_sha256, detail, recorded_version)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, id, runID, row.purpose, evidencePurposeRules[row.purpose].producer,
		nullableText(row.task), nullableText(row.attempt), nullableText(row.base), nullableText(row.head), row.result,
		evidenceArtifact, []byte(row.detail), row.version)
	for _, item := range row.items {
		txFixture(t, tx, `INSERT INTO implementation_evidence_items (evidence_id, target_type, target_id, outcome)
			VALUES (?, ?, ?, ?)`, id, item.TargetType, item.TargetID, item.Outcome)
	}
}

func txFixture(t *testing.T, tx *sql.Tx, query string, args ...any) {
	t.Helper()
	if _, err := tx.ExecContext(admissionContext(t), query, args...); err != nil {
		t.Fatalf("fixture statement failed: %v\n%s", err, query)
	}
}

// txControlFixture changes control columns by direct SQL inside tx, with the
// transition record T2 requires (a labelled fixture).
func txControlFixture(t *testing.T, tx *sql.Tx, runID string, set string, args ...any) {
	t.Helper()
	var version int64
	var state, phase string
	if err := tx.QueryRowContext(admissionContext(t), `SELECT version, state, phase FROM implementation_run_control WHERE run_id = ?`,
		runID).Scan(&version, &state, &phase); err != nil {
		t.Fatal(err)
	}
	txFixture(t, tx, `INSERT INTO implementation_transitions
		(run_id, version, command, event, from_state, from_phase, to_state, to_phase, evidence_ids, at)
		VALUES (?, ?, 'fixture', 'fixture', ?, ?, ?, ?, '[]', 'fixture')`, runID, version+1, state, phase, state, phase)
	txFixture(t, tx, `UPDATE implementation_run_control SET version = ?, `+set+` WHERE run_id = ?`,
		append(append([]any{version + 1}, args...), runID)...)
}

// loadFactsIn loads run's success facts in a transaction that first applies
// fixture (direct SQL) and is rolled back afterwards.
func loadFactsIn(t *testing.T, db *sql.DB, runID string, fixture func(tx *sql.Tx)) implementation.SuccessFacts {
	t.Helper()
	tx, err := db.BeginTx(admissionContext(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if fixture != nil {
		fixture(tx)
	}
	facts, err := loadSuccessFacts(admissionContext(t), tx, runID)
	if err != nil {
		t.Fatalf("load success facts: %v", err)
	}
	return facts
}

// loadSuccessFacts over SQLite: the facts of a ready run are exactly its own rows
// (other runs' evidence, tasks and attempts excluded; TaskID filled), and each
// single-fact change made by a direct-SQL fixture (rolled back) is seen by
// EvaluateSuccess through the loader as the expected unmet prerequisite.
func TestRunFinalSuccessFacts(t *testing.T) {
	f := newRunControlFixture(t)
	a := f.readyRun(t, "facts-a")
	// Run B: same base and head, ready, then later failing rows with higher
	// versions than any of run A's; run C: an unfinished task with an active attempt.
	b := f.readyRun(t, "facts-b")
	b.record(t, usageEvidence("fail", "unknown", 9))
	b.record(t, ciEvidence(finalHead, "fail", "failed"))
	b.record(t, headEvidence("publication_reconciliation", finalHead, "fail"))
	c := f.finalRun(t, "facts-c")
	c.begin(t, "P1")

	ended := storedAttemptByID(t, f.db, a.id, a.attempt.ID).EndedVersion.Int64
	verified := func(targetType string, ids ...string) []implementation.EvidenceItem {
		var items []implementation.EvidenceItem
		for _, id := range ids {
			items = append(items, evidenceItem(targetType, id, "verified"))
		}
		return items
	}
	row := func(purpose, task, base, head, detail string, version int64, items []implementation.EvidenceItem) implementation.Evidence {
		return implementation.Evidence{RunID: a.id, Purpose: implementation.EvidencePurpose(purpose), TaskID: task,
			BaseCommit: base, CandidateHead: head, Result: "pass", Detail: []byte(detail), Items: items, RecordedVersion: version}
	}
	want := implementation.SuccessFacts{
		RunID: a.id, SpecStatus: "ready", PlanOrigin: "supplied", BaseCommit: controlBase, CandidateHead: finalHead,
		TaskStates: []implementation.TaskState{"done"},
		BindingItems: []implementation.BindingItem{{TargetType: "constraint", TargetID: "N1"},
			{TargetType: "decision", TargetID: "D1"}, {TargetType: "scope", TargetID: "S1"}, {TargetType: "scope", TargetID: "S2"}},
		FinalCheckIDs: []string{"C1", "C2"},
		Attempts:      []implementation.AttemptFact{{State: "accepted", EndedVersion: 12}},
		Evidence: []implementation.Evidence{
			row("specification", "", controlBase, "", "{}", 4, nil),
			row("plan", "", controlBase, "", "{}", 5, nil),
			row("task_check", "P1", controlBase, candidateX, "{}", 9, verified("check", "C1", "C2")),
			row("integration", "P1", controlBase, candidateX, "{}", 11, nil),
			row("integration", "", controlBase, finalHead, "{}", 14, nil),
			row("final_proof", "", controlBase, finalHead, "{}", 16, append(append(append(verified("check", "C1", "C2"),
				verified("constraint", "N1")...), verified("decision", "D1")...), verified("scope", "S1", "S2")...)),
			row("review", "", controlBase, finalHead, "{}", 18, nil),
			row("pull_request", "", controlBase, finalHead, pullRequestDetail, 20, nil),
			row("ci", "", controlBase, finalHead, `{"required_ci":"passed"}`, 22, nil),
			row("publication_reconciliation", "", controlBase, finalHead, "{}", 23, nil),
			row("usage_settlement", "", "", "", `{"accounting":"known","reserved":0}`, 24, nil),
		},
	}
	t.Run("ready run facts", func(t *testing.T) {
		got := loadFactsIn(t, f.db, a.id, nil)
		for i := range got.Evidence {
			got.Evidence[i].Items = sortedItems(got.Evidence[i].Items)
			if len(got.Evidence[i].Items) == 0 {
				got.Evidence[i].Items = nil
			}
		}
		if ended != 12 || !reflect.DeepEqual(got, want) {
			t.Fatalf("loaded facts:\n got %+v\nwant %+v", got, want)
		}
		if err := implementation.EvaluateSuccess(got); err != nil {
			t.Fatalf("ready run: %v", err)
		}
	})

	var version int64 = 10_000
	evidence := func(tx *sql.Tx, purpose, result, head, detail string, items ...implementation.EvidenceItem) {
		t.Helper()
		version++
		base := controlBase
		if purpose == "usage_settlement" {
			base = ""
		}
		insertEvidenceFixture(t, tx, a.id, fixtureEvidence{purpose: purpose, base: base, head: head, result: result,
			detail: detail, version: version, items: items})
	}
	proofWithout := func(targetType, id string) []implementation.EvidenceItem {
		var items []implementation.EvidenceItem
		for _, item := range proofItems() {
			if string(item.TargetType) != targetType || item.TargetID != id {
				items = append(items, item)
			}
		}
		return items
	}
	insertAttempt := `INSERT INTO implementation_attempts (id, run_id, task_id, role, ordinal, state, candidate_commit,
		started_version, ended_version) VALUES (?, ?, 'P1', 'implementer', 2, ?, ?, 10000, ?)`
	cases := []struct {
		name, prerequisite, reason string
		fixture                    func(tx *sql.Tx)
	}{
		{"S2 later failing plan row", "ready_plan", "no passing plan evidence", func(tx *sql.Tx) {
			evidence(tx, "plan", "fail", "", "{}")
		}},
		{"S3 a task not done", "tasks_done", `a task is "integrating"`, func(tx *sql.Tx) {
			txFixture(t, tx, `UPDATE implementation_tasks SET state = 'integrating' WHERE run_id = ?`, a.id)
		}},
		{"S3 an added pending task", "tasks_done", `a task is "pending"`, func(tx *sql.Tx) {
			txFixture(t, tx, `INSERT INTO implementation_tasks (run_id, task_id, title, position, depends_on, check_ids, state)
				VALUES (?, 'P9', 'x', 9, '[]', '[]', 'pending')`, a.id)
		}},
		{"S6 later failing final proof", "final_proof", "no passing final proof", func(tx *sql.Tx) {
			evidence(tx, "final_proof", "fail", finalHead, "{}")
		}},
		{"S6 task-scoped final proof row does not count as run-level", "", "", func(tx *sql.Tx) {
			version++
			insertEvidenceFixture(t, tx, a.id, fixtureEvidence{purpose: "final_proof", task: "P1", base: controlBase,
				head: finalHead, result: "fail", version: version})
		}},
		{"S4 binding item missing from the proof", "binding_items_verified", `decision "D1"`, func(tx *sql.Tx) {
			evidence(tx, "final_proof", "pass", finalHead, "{}", proofWithout("decision", "D1")...)
		}},
		{"S4 final check missing from the proof", "binding_items_verified", `check "C2"`, func(tx *sql.Tx) {
			evidence(tx, "final_proof", "pass", finalHead, "{}", proofWithout("check", "C2")...)
		}},
		{"S4 binding item mismatch", "binding_items_verified", `constraint "N1"`, func(tx *sql.Tx) {
			evidence(tx, "final_proof", "pass", finalHead, "{}", append(proofWithout("constraint", "N1"),
				evidenceItem("constraint", "N1", "mismatch"))...)
		}},
		{"S4 binding item added after the proof", "binding_items_verified", `scope "S3"`, func(tx *sql.Tx) {
			txFixture(t, tx, `INSERT INTO implementation_binding_items (run_id, target_type, target_id) VALUES (?, 'scope', 'S3')`, a.id)
		}},
		{"S5 later failing review", "fresh_review", "no passing review", func(tx *sql.Tx) {
			evidence(tx, "review", "fail", finalHead, "{}")
		}},
		{"S7 later failing pull request", "reviewed_pr_delivery", "no passing pull request", func(tx *sql.Tx) {
			evidence(tx, "pull_request", "fail", finalHead, pullRequestDetail)
		}},
		{"S7 later failing ci", "reviewed_pr_delivery", "no passing CI", func(tx *sql.Tx) {
			evidence(tx, "ci", "fail", finalHead, `{"required_ci":"passed"}`)
		}},
		{"S7 later unavailable ci", "reviewed_pr_delivery", "no passing CI", func(tx *sql.Tx) {
			evidence(tx, "ci", "unavailable", finalHead, `{"required_ci":"passed"}`)
		}},
		{"S7 ci required_ci failed", "reviewed_pr_delivery", `required_ci is "failed"`, func(tx *sql.Tx) {
			evidence(tx, "ci", "pass", finalHead, `{"required_ci":"failed"}`)
		}},
		{"S7 ci without required_ci", "reviewed_pr_delivery", `required_ci is ""`, func(tx *sql.Tx) {
			evidence(tx, "ci", "pass", finalHead, `{}`)
		}},
		{"S8 an active attempt", "no_write_authority", `an attempt is "active"`, func(tx *sql.Tx) {
			txFixture(t, tx, insertAttempt, "fixture-active", a.id, "active", nil, nil)
		}},
		{"S8 a reported attempt", "no_write_authority", `an attempt is "reported"`, func(tx *sql.Tx) {
			txFixture(t, tx, insertAttempt, "fixture-reported", a.id, "reported", candidateY, nil)
		}},
		{"S9 later failing usage", "usage_settled", "no passing usage settlement", func(tx *sql.Tx) {
			evidence(tx, "usage_settlement", "fail", "", `{"accounting":"known","reserved":0}`)
		}},
		{"S9 later unavailable usage", "usage_settled", "no passing usage settlement", func(tx *sql.Tx) {
			evidence(tx, "usage_settlement", "unavailable", "", `{"accounting":"known","reserved":0}`)
		}},
		{"S9 unknown accounting", "usage_settled", `usage accounting is "unknown"`, func(tx *sql.Tx) {
			evidence(tx, "usage_settlement", "pass", "", `{"accounting":"unknown","reserved":0}`)
		}},
		{"S9 a reservation", "usage_settled", "reserved=0", func(tx *sql.Tx) {
			evidence(tx, "usage_settlement", "pass", "", `{"accounting":"known","reserved":2}`)
		}},
		{"S9 an attempt ended after the usage", "usage_settled", "not after the last attempt ended at 20000", func(tx *sql.Tx) {
			txFixture(t, tx, insertAttempt, "fixture-ended", a.id, "failed", nil, 20_000)
		}},
		{"S10 later failing reconciliation", "publication_reconciled", "no passing publication reconciliation", func(tx *sql.Tx) {
			evidence(tx, "publication_reconciliation", "fail", finalHead, "{}")
		}},
		{"S10 reconciliation before the pull request", "publication_reconciled", "not after the pull request", func(tx *sql.Tx) {
			evidence(tx, "pull_request", "pass", finalHead, pullRequestDetail)
		}},
	}
	// Stale evidence per type: the head moves from finalHead to staleHead; each step
	// re-records the types before it on the new head, so exactly one type is stale.
	staleChain := []struct{ purpose, prerequisite, reason string }{
		{"final_proof", "final_proof", "no passing final proof"},
		{"review", "fresh_review", "no passing review"},
		{"pull_request", "reviewed_pr_delivery", "no passing pull request"},
		{"ci", "reviewed_pr_delivery", "no passing CI"},
		{"publication_reconciliation", "publication_reconciled", "no passing publication reconciliation"},
	}
	for step, stale := range staleChain {
		cases = append(cases, struct {
			name, prerequisite, reason string
			fixture                    func(tx *sql.Tx)
		}{"stale " + stale.purpose + " bound to the old head", stale.prerequisite, stale.reason, func(tx *sql.Tx) {
			txControlFixture(t, tx, a.id, "candidate_head = ?", staleHead)
			for _, fresh := range staleChain[:step] {
				switch fresh.purpose {
				case "final_proof":
					evidence(tx, "final_proof", "pass", staleHead, "{}", proofItems()...)
				case "pull_request":
					evidence(tx, "pull_request", "pass", staleHead, pullRequestDetail)
				case "ci":
					evidence(tx, "ci", "pass", staleHead, `{"required_ci":"passed"}`)
				default:
					evidence(tx, fresh.purpose, "pass", staleHead, "{}")
				}
			}
		}})
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := implementation.EvaluateSuccess(loadFactsIn(t, f.db, a.id, c.fixture))
			if c.prerequisite == "" {
				if err != nil {
					t.Fatalf("want success; got %v", err)
				}
				return
			}
			requireSuccessGuard(t, err, c.prerequisite, c.reason)
		})
	}

	// S1 and S2 on a run moved to waiting_for_ci by a direct-SQL phase fixture
	// without C3: the spec and plan origin are still pending.
	jumpID, _ := f.runInPhase(t, "facts-jump", "waiting_for_ci")
	t.Run("S1 specification pending", func(t *testing.T) {
		requireSuccessGuard(t, implementation.EvaluateSuccess(loadFactsIn(t, f.db, jumpID, nil)),
			"ready_specification", `specification status is "pending"`)
	})
	t.Run("S2 plan origin pending", func(t *testing.T) {
		requireSuccessGuard(t, implementation.EvaluateSuccess(loadFactsIn(t, f.db, jumpID, func(tx *sql.Tx) {
			txControlFixture(t, tx, jumpID, "spec_status = 'ready'")
		})), "ready_plan", `plan origin is "pending"`)
	})
	// The rolled-back fixtures left run A exactly ready.
	a.succeed(t)
}

// G-ver on C10–C15: a stale or future version is a conflict and changes nothing;
// two handles at one version have one winner.
func TestRunFinalStaleVersion(t *testing.T) {
	f := newRunControlFixture(t)
	run := f.finalRun(t, "stale")
	run.attempt = run.begin(t, "P1")
	run.finish(t, "P1", run.attempt, candidateX, "C1", "C2")
	steps := map[string]func() string{
		"integrating":    func() string { return run.record(t, headEvidence("integration", finalHead, "pass")).ID },
		"testing":        func() string { return run.record(t, finalProofEvidence(finalHead, "pass")).ID },
		"reviewing":      func() string { return run.record(t, headEvidence("review", finalHead, "pass")).ID },
		"publishing_pr":  func() string { return run.record(t, pullRequestEvidence(finalHead, "pass")).ID },
		"waiting_for_ci": func() string { run.settle(t, allSettlements...); return "" },
	}
	for _, command := range finalCommands {
		evidenceID := ""
		if step, ok := steps[command.from]; ok {
			evidenceID = step()
		}
		before := snapshotRun(t, f.db, run.id)
		for _, version := range []int64{run.version - 1, run.version + 1} {
			control, err := command.call(admissionContext(t), f.control, run.id, version, evidenceID)
			if control != nil {
				t.Fatalf("%s at version %d returned a snapshot", command.name, version)
			}
			run.requireRejected(t, before, err, ErrVersionConflict, "")
		}
		if command.name == "Succeed" {
			// Two handles load version N; the first commits; the second, still at N, conflicts.
			second := f.repo(t, admissionDB(t, f.path, false))
			version := mustLoadControl(t, second, run.id).Version
			run.succeed(t)
			before := snapshotRun(t, f.db, run.id)
			_, err := second.Succeed(admissionContext(t), run.id, version)
			run.requireRejected(t, before, err, ErrVersionConflict, "")
			continue
		}
		control, err := command.call(admissionContext(t), f.control, run.id, run.version, evidenceID)
		run.accept(t, control, err, command.name)
	}
	if got := readStoredControl(t, f.db, run.id); got.State != "succeeded" || got.Transitions != int(got.Version)-1 {
		t.Fatalf("after the stale-version walk: %+v", got)
	}
}

// G-pos on C10–C15: each command outside its From phase is an illegal transition
// that changes nothing; on a terminal run it is ErrTerminal.
func TestRunFinalPhaseGuard(t *testing.T) {
	f := newRunControlFixture(t)
	check := func(run *taskRun, phase string, want error) {
		t.Helper()
		before := snapshotRun(t, f.db, run.id)
		for _, command := range finalCommands {
			if command.from == phase {
				continue
			}
			control, err := command.call(admissionContext(t), f.control, run.id, run.version, "absent")
			var position *implementation.RunPositionError
			if control != nil || !errors.Is(err, want) || !errors.As(err, &position) {
				t.Fatalf("%s in %s: %v", command.name, phase, err)
			}
			requireRunUnchanged(t, f.db, run.id, before)
		}
	}
	queued := &taskRun{f: f, repo: f.control, id: f.admit(t, "phase-queued", taskRequest(finalPlan, "")), version: 1}
	check(queued, "queued", implementation.ErrIllegalTransition)
	preparing := &taskRun{f: f, repo: f.control, id: f.admit(t, "phase-preparing", taskRequest(finalPlan, ""))}
	preparing.version = mustStart(t, f.control, preparing.id, 1).Version
	check(preparing, "preparing", implementation.ErrIllegalTransition)
	check(f.planningRun(t, "phase-planning", taskRequest(finalPlan, "")), "planning", implementation.ErrIllegalTransition)

	run := f.finalRun(t, "phase-walk")
	for _, phase := range []string{"implementing", "integrating", "testing", "reviewing", "publishing_pr", "waiting_for_ci"} {
		run.advance(t, phase)
		check(run.taskRun, phase, implementation.ErrIllegalTransition)
	}
	run.settle(t, allSettlements...)
	run.stop(t, RunStopRequest{Event: "block", Code: "verification_failed", Message: "stopped while waiting for CI"})
	check(run.taskRun, "done", implementation.ErrTerminal)
}

// D12: C10–C15 are refused past the stored deadline and accepted exactly at it.
func TestRunFinalDeadline(t *testing.T) {
	f := newRunControlFixture(t)
	deadline := f.now.Add(time.Hour) // run_timeout_seconds 3600
	run := f.finalRun(t, "deadline")
	run.attempt = run.begin(t, "P1")
	run.finish(t, "P1", run.attempt, candidateX, "C1", "C2")
	evidence := map[string]func() string{
		"integrating":    func() string { return run.record(t, headEvidence("integration", finalHead, "pass")).ID },
		"testing":        func() string { return run.record(t, finalProofEvidence(finalHead, "pass")).ID },
		"reviewing":      func() string { return run.record(t, headEvidence("review", finalHead, "pass")).ID },
		"publishing_pr":  func() string { return run.record(t, pullRequestEvidence(finalHead, "pass")).ID },
		"waiting_for_ci": func() string { run.settle(t, allSettlements...); return "" },
	}
	for _, command := range finalCommands {
		evidenceID := ""
		if record, ok := evidence[command.from]; ok {
			evidenceID = record()
		}
		f.now = deadline.Add(time.Nanosecond)
		before := snapshotRun(t, f.db, run.id)
		control, err := command.call(admissionContext(t), f.control, run.id, run.version, evidenceID)
		if control != nil || !errors.Is(err, ErrRunDeadlinePassed) {
			t.Fatalf("%s past the deadline: %v", command.name, err)
		}
		requireRunUnchanged(t, f.db, run.id, before)
		f.now = deadline
		control, err = command.call(admissionContext(t), f.control, run.id, run.version, evidenceID)
		run.accept(t, control, err, command.name+" at the deadline")
	}
}

// G-atomic for C15: a native COMMIT failure leaves the run as it was and discards
// the connection; the retry commits.
func TestRunFinalSucceedCommitFailure(t *testing.T) {
	f := newRunControlFixture(t)
	run := f.readyRun(t, "commit-failure")
	f.db.SetMaxOpenConns(1)
	independent := admissionDB(t, f.path, false)
	before := snapshotRun(t, independent, run.id)
	execFixture(t, f.db, `CREATE TABLE final_commit_parent(id INTEGER PRIMARY KEY);
CREATE TABLE final_commit_probe(ref INTEGER REFERENCES final_commit_parent(id) DEFERRABLE INITIALLY DEFERRED);
CREATE TRIGGER final_commit_failure AFTER UPDATE ON implementation_run_control BEGIN INSERT INTO final_commit_probe VALUES (5); END;`)
	control, err := f.control.Succeed(admissionContext(t), run.id, run.version)
	if control != nil || err == nil || !strings.Contains(err.Error(), "commit ") {
		t.Fatalf("native commit failure: present=%v error=%v", control != nil, err)
	}
	requireRunUnchanged(t, independent, run.id, before)
	var probes int
	if err := independent.QueryRow(`SELECT count(*) FROM final_commit_probe`).Scan(&probes); err != nil || probes != 0 {
		t.Fatalf("probe rows survived: %d %v", probes, err)
	}
	if _, err := independent.Exec(`DROP TRIGGER final_commit_failure`); err != nil {
		t.Fatal("writer lock leaked after failed commit:", err)
	}
	if control := run.succeed(t); control.Position != controlPosition("succeeded", "done") {
		t.Fatalf("retry: %+v", control)
	}
}

// Concurrent C15 on one run, each on its own handle: exactly one succeeds.
func TestRunFinalConcurrentSucceed(t *testing.T) {
	f := newRunControlFixture(t)
	run := f.readyRun(t, "concurrent")
	const contenders = 8
	repos := make([]*RunControlRepository, contenders)
	for i := range repos {
		repos[i] = f.repo(t, admissionDB(t, f.path, false))
	}
	errs := make([]error, contenders)
	start := make(chan struct{})
	ctx := admissionContext(t)
	var wg sync.WaitGroup
	for i := range repos {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, errs[i] = repos[i].Succeed(ctx, run.id, run.version)
		}()
	}
	close(start)
	wg.Wait()
	winners := 0
	for i, err := range errs {
		switch {
		case err == nil:
			winners++
		case !errors.Is(err, ErrVersionConflict):
			t.Fatalf("contender %d: %v", i, err)
		}
	}
	got := readStoredControl(t, f.db, run.id)
	if winners != 1 || got.Version != run.version+1 || got.State != "succeeded" || lastTransition(t, f.db, run.id).Command != "Succeed" {
		t.Fatalf("winners=%d control=%+v", winners, got)
	}
}

// C15 reads its facts inside its own transaction: a writer that holds the lock
// while it records a failing CI row (direct-SQL fixture emulating a concurrent C17
// commit, version N+1) commits before Succeed's transaction starts, so Succeed at
// N+1 sees the failing row and refuses.
func TestRunFinalSucceedReadsFactsInsideTransaction(t *testing.T) {
	f := newRunControlFixture(t)
	run := f.readyRun(t, "in-transaction")
	holder := admissionDB(t, f.path, false)
	tx, err := holder.BeginTx(admissionContext(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	next := run.version + 1
	txFixture(t, tx, `INSERT INTO implementation_transitions
		(run_id, version, command, event, from_state, from_phase, to_state, to_phase, evidence_ids, at)
		VALUES (?, ?, 'RecordEvidence', 'evidence_recorded', 'running', 'waiting_for_ci', 'running', 'waiting_for_ci',
		'["fixture-ci-concurrent"]', 'fixture')`, run.id, next)
	txFixture(t, tx, `INSERT INTO implementation_evidence (id, run_id, purpose, producer_role, base_commit, candidate_head,
		result, artifact_sha256, detail, recorded_version)
		VALUES ('fixture-ci-concurrent', ?, 'ci', 'publisher', ?, ?, 'fail', ?, '{"required_ci":"passed"}', ?)`,
		run.id, controlBase, finalHead, evidenceArtifact, next)
	txFixture(t, tx, `UPDATE implementation_run_control SET version = ? WHERE run_id = ?`, next, run.id)
	result := make(chan error, 1)
	go func() {
		_, err := f.control.Succeed(admissionContext(t), run.id, next)
		result <- err
	}()
	time.Sleep(200 * time.Millisecond)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	run.version = next
	requireSuccessGuard(t, <-result, "reviewed_pr_delivery", "no passing CI evidence")
	if got := readStoredControl(t, f.db, run.id); got.Version != next || got.State != "running" {
		t.Fatalf("control after refused success: %+v", got)
	}
	run.settle(t, "ci")
	run.succeed(t)
}

// No path but C15 reaches succeeded: the repository's methods are the closed
// command set; on a ready run, a worker's exit 0 / "status":"PASS" has nowhere to
// go and every other command leaves the run running; direct SQL cannot set it.
func TestRunFinalFalseCompletion(t *testing.T) {
	wantMethods := []string{"AbortInvocation", "AcceptFinalProof", "AcceptIntegration", "AcceptPlanning", "AcceptReview",
		"AcceptRunIntegration", "AcceptTaskCheck", "AcceptedHeads", "Allowances", "BeginInvocation", "BeginTask", "BeginWorkspace",
		"Call", "Claim", "CompleteTasks", "DeliverEvent", "EndClaim", "ExpireRun", "FailAttempt", "Load", "MarkWorkspaceReady",
		"PendingWork", "RecordDispatch", "RecordEffectOutcome", "RecordEvidence", "RecordPreparation", "RecordPullRequest",
		"RecordShutdown", "RecordTraceSummary", "RecordUsageSettlement", "RecordWorkspaceImport", "RecordWorkspaceRemoval", "RejectTaskCheck",
		"RenewClaim", "ReportAttempt", "ResolveAttemptTarget", "SettleKnown", "SettleUnknown", "Start", "Stop", "Succeed",
		"TakeOverClaim", "TraceStarts", "Usage", "Workspace", "WorkspaceFacts"}
	var methods []string
	repoType := reflect.TypeOf(&RunControlRepository{})
	for i := 0; i < repoType.NumMethod(); i++ {
		methods = append(methods, repoType.Method(i).Name)
	}
	sort.Strings(methods)
	if !reflect.DeepEqual(methods, wantMethods) {
		t.Fatalf("RunControlRepository methods:\n got %v\nwant %v", methods, wantMethods)
	}

	f := newRunControlFixture(t)
	deadline := f.now.Add(time.Hour) // run_timeout_seconds 3600
	run := f.readyRun(t, "false-completion")
	report := decodeWorkerReport(t, `{"attempt_id":"`+run.attempt.ID+`","role":"implementer","status":"PASS","exit_code":0,"candidate_commit":"`+finalHead+`"}`)
	before := snapshotRun(t, f.db, run.id)
	ctx := admissionContext(t)
	attempts := []error{}
	_, err := f.control.ReportAttempt(ctx, run.id, run.version, report.AttemptID, report.CandidateCommit)
	attempts = append(attempts, err)
	_, _, err = f.control.FailAttempt(ctx, run.id, run.version, report.AttemptID, AttemptCauseProcessExit)
	attempts = append(attempts, err)
	_, _, err = f.control.DeliverEvent(ctx, EventRequest{RunID: run.id, InvocationID: report.AttemptID, Epoch: 1, EventID: "report-1",
		Payload: AttemptReportEvent{AttemptID: report.AttemptID, CandidateCommit: report.CandidateCommit}})
	attempts = append(attempts, err)
	_, _, err = f.control.DeliverEvent(ctx, EventRequest{RunID: run.id, InvocationID: report.AttemptID, Epoch: 1,
		EventID: "attempt_failed:" + report.AttemptID, Payload: AttemptFailureEvent{Cause: AttemptCauseProcessExit}})
	attempts = append(attempts, err)
	_, err = f.control.AcceptTaskCheck(ctx, run.id, run.version, "P1", "PASS")
	attempts = append(attempts, err)
	_, err = f.control.AcceptIntegration(ctx, run.id, run.version, "P1", "PASS")
	attempts = append(attempts, err)
	for _, command := range finalCommands[:5] {
		_, err := command.call(ctx, f.control, run.id, run.version, "PASS")
		attempts = append(attempts, err)
	}
	for i, err := range attempts {
		if !errors.Is(err, implementation.ErrIllegalTransition) {
			t.Fatalf("command %d at waiting_for_ci: %v", i, err)
		}
	}
	pass := ciEvidence(finalHead, "PASS", "passed")
	_, _, err = f.control.RecordEvidence(ctx, run.id, run.version, pass)
	requireEvidenceRejected(t, err, "result", "is not pass, fail or unavailable")
	requireRunUnchanged(t, f.db, run.id, before)
	execAborts(t, f.db, "implementation_runs.state mirrors run control",
		`UPDATE implementation_runs SET state = 'succeeded' WHERE id = ?`, run.id)
	execAborts(t, f.db, "run control changes only with its transition record",
		`UPDATE implementation_run_control SET version = version + 1, state = 'succeeded', phase = 'done' WHERE run_id = ?`, run.id)
	requireRunUnchanged(t, f.db, run.id, before)

	// Stop takes its event from the caller and is accepted past the deadline, and
	// succeed is a legal next position at waiting_for_ci: only the stop-code table
	// keeps Stop{succeed} from reaching succeeded, before and after the deadline.
	start := f.now
	for _, now := range []time.Time{start, deadline.Add(time.Nanosecond)} {
		f.now = now
		for _, code := range []implementation.StopCode{implementation.StopVerificationFailed,
			implementation.StopInternalError, implementation.StopBudgetLimit, ""} {
			control, err := f.control.Stop(ctx, run.id, run.version, RunStopRequest{
				Event: implementation.RunEventSucceed, Code: code, Message: "worker reported PASS"})
			var stopCode *implementation.StopCodeError
			if control != nil || !errors.As(err, &stopCode) || stopCode.Event != implementation.RunEventSucceed || stopCode.Code != code {
				t.Fatalf("Stop{succeed, %q} at %s: control %+v, err %v", code, now, control, err)
			}
			requireRunUnchanged(t, f.db, run.id, before)
		}
	}
	f.now = start

	run.succeed(t)
	for _, tr := range readTransitions(t, f.db, run.id) {
		if (tr.ToState == "succeeded") != (tr.Command == "Succeed") || (tr.ToState == "succeeded" && tr.FromPhase != "waiting_for_ci") {
			t.Fatalf("transition into succeeded: %+v", tr)
		}
	}
}
