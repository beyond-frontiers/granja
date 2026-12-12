package workspace

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"granja/internal/implementation"
	"granja/internal/repository"
)

// TASK-008 slice 008f: end to end over the lifecycle fixture (real SQLite, real
// temporary repositories, the repository's exported commands C2…C17 and the
// workspace entry points). The caller's part that TASK-011 will own (recording
// evidence, committing a stop) is played by the test with the existing commands.

// producedCheck is a check source that task ../x produces (contract §3: a
// source with producer_unit_id exists only after that unit's work).
var producedCheck = implementation.CheckSource{Path: "checks/x.sh", ProducerUnitID: producerX}

const producedCheckContent = "#!/bin/sh\necho produced by ../x\n"

// checkItems are the plan's check IDs per task (lifecyclePlan); Q has none.
var checkItems = map[string][]implementation.EvidenceItem{
	producerX: {{TargetType: implementation.ItemTargetCheck, TargetID: "C1", Outcome: implementation.ItemOutcomeVerified}},
	producer2: {{TargetType: implementation.ItemTargetCheck, TargetID: "C2", Outcome: implementation.ItemOutcomeVerified}},
}

// recordTaskCheck records the tester's task-check evidence for task's head.
func (r *lcRun) recordTaskCheck(task, head string, result implementation.EvidenceResult) string {
	r.l.t.Helper()
	return r.record(repository.EvidenceRecord{Purpose: implementation.EvidencePurposeTaskCheck, ProducerRole: implementation.EvidenceProducerTester,
		TaskID: task, BaseCommit: r.base, CandidateHead: head, Result: result, ArtifactSHA256: fixtureArtifact, Detail: []byte(`{}`),
		Items: checkItems[task]})
}

// recordIntegration records the integrator's evidence for head with the
// integration's heads as its detail; task is "" for the run-level row.
func (r *lcRun) recordIntegration(task, head string, integrated Integrated) string {
	r.l.t.Helper()
	return r.record(repository.EvidenceRecord{Purpose: implementation.EvidencePurposeIntegration, ProducerRole: implementation.EvidenceProducerIntegrator,
		TaskID: task, BaseCommit: r.base, CandidateHead: head, Result: implementation.EvidenceResultPass, ArtifactSHA256: fixtureArtifact,
		Detail: integrationDetail(r.l.t, integrated)})
}

// integrationDetail is the integration evidence's detail: the integrated head
// and the task heads it integrated, in plan order.
func integrationDetail(t *testing.T, integrated Integrated) []byte {
	t.Helper()
	type head struct {
		TaskID    string `json:"task_id"`
		AttemptID string `json:"attempt_id"`
		Head      string `json:"head"`
	}
	detail := struct {
		Head  string `json:"head"`
		Heads []head `json:"heads"`
	}{Head: integrated.Head}
	for _, h := range integrated.Heads {
		detail.Heads = append(detail.Heads, head{TaskID: h.TaskID, AttemptID: h.AttemptID, Head: h.Head})
	}
	encoded, err := json.Marshal(detail)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

func (r *lcRun) acceptTaskCheck(task, evidenceID string) error {
	r.l.t.Helper()
	r.reload()
	control, err := r.l.control.AcceptTaskCheck(r.l.ctx, r.id, r.version, task, evidenceID)
	if err == nil {
		r.accept(control, nil, "accept task check "+task)
	}
	return err
}

func (r *lcRun) acceptIntegration(task, evidenceID string) error {
	r.l.t.Helper()
	r.reload()
	control, err := r.l.control.AcceptIntegration(r.l.ctx, r.id, r.version, task, evidenceID)
	if err == nil {
		r.accept(control, nil, "accept integration "+task)
	}
	return err
}

// integrateTask is IntegrateTask for the attempt, which must succeed with
// exactly the heads want (plan order).
func (r *lcRun) integrateTask(attemptID string, want []IntegratedHead) Integrated {
	r.l.t.Helper()
	integrated, err := r.l.manager.IntegrateTask(r.l.ctx, r.id, attemptID, lifecycleProject, "trunk")
	if err != nil || !slices.Equal(integrated.Heads, want) {
		r.l.t.Fatalf("IntegrateTask(%s) = %+v, %v; want the accepted heads and the candidate %+v", attemptID, integrated, err, want)
	}
	return integrated
}

// acceptIntegrated commits C7 and C9 for task's candidate, the C9 evidence
// carrying the task-level integration IntegrateTask returned.
func (r *lcRun) acceptIntegrated(task, attemptID, candidate string, want []IntegratedHead) {
	r.l.t.Helper()
	if err := r.acceptTaskCheck(task, r.recordTaskCheck(task, candidate, implementation.EvidenceResultPass)); err != nil {
		r.l.t.Fatalf("C7 for %s: %v", task, err)
	}
	integrated := r.integrateTask(attemptID, want)
	if err := r.acceptIntegration(task, r.recordIntegration(task, candidate, integrated)); err != nil {
		r.l.t.Fatalf("C9 for %s: %v", task, err)
	}
}

// acceptedHead is the task's accepted head from AcceptedHeads, "" until it is done.
func (r *lcRun) acceptedHead(task string) string {
	r.l.t.Helper()
	heads, err := r.l.control.AcceptedHeads(r.l.ctx, r.id)
	if err != nil {
		r.l.t.Fatalf("AcceptedHeads: %v", err)
	}
	for _, head := range heads {
		if head.TaskID == task {
			return head.Head
		}
	}
	return ""
}

// requireBeginRefused: C4 refuses task while a dependency is not done, and no
// attempt directory appears.
func (r *lcRun) requireBeginRefused(task string) {
	r.l.t.Helper()
	entries := attemptsEntries(r.l.t, r)
	r.reload()
	_, _, err := r.l.control.BeginTask(r.l.ctx, r.id, r.version, task)
	requireIs(r.l.t, "BeginTask("+task+")", err, repository.ErrTaskDependencyNotDone)
	if after := attemptsEntries(r.l.t, r); !slices.Equal(after, entries) {
		r.l.t.Errorf("attempts directory went from %v to %v", entries, after)
	}
}

// stopFor commits, through C16, the block stop StopForBlock maps err to, and
// returns the run as Load reads it afterwards.
func (r *lcRun) stopFor(err error) (repository.RunStopRequest, *repository.RunControl) {
	r.l.t.Helper()
	stop, ok := StopForBlock(err)
	if !ok {
		r.l.t.Fatalf("StopForBlock(%v) is not a stop", err)
	}
	r.reload()
	control, stopErr := r.l.control.Stop(r.l.ctx, r.id, r.version, stop)
	r.accept(control, stopErr, "stop")
	loaded, loadErr := r.l.control.Load(r.l.ctx, r.id)
	r.accept(loaded, loadErr, "load")
	return stop, loaded
}

// requireBlocked: the run is blocked with the stop's code and message, stopped
// in phase implementing, its recorded base unchanged.
func (r *lcRun) requireBlocked(control *repository.RunControl, stop repository.RunStopRequest, code implementation.StopCode) {
	r.l.t.Helper()
	if control.Position.State != implementation.RunStateBlocked || control.Stop == nil || control.Stop.Code != code ||
		control.Stop.Message != stop.Message || control.Stop.Phase != implementation.RunPhaseImplementing || control.BaseCommit != r.base {
		r.l.t.Errorf("run after the stop: position %+v, stop %+v, base %s; want blocked/%s with message %q, stopped in implementing, base %s",
			control.Position, control.Stop, control.BaseCommit, code, stop.Message, r.base)
	}
}

// requireNoMergeState: Git left no merge state in the bare run repository.
func (r *lcRun) requireNoMergeState() {
	r.l.t.Helper()
	for _, name := range []string{"MERGE_HEAD", "AUTO_MERGE", "MERGE_MSG", "ORIG_HEAD", "index"} {
		assertAbsent(r.l.t, filepath.Join(r.repoDir(), name))
	}
}

func sha256Text(content string) string {
	sum := sha256.Sum256([]byte(content))
	return hex.EncodeToString(sum[:])
}

// One run from preparation to C11, with a second run beside it and a dirty
// source under it: prerequisite order, a produced check, stale evidence for an
// amended commit, task- and run-level integration evidence from accepted heads,
// and nothing written outside this run's own directories.
func TestWorkspaceEndToEndFlow(t *testing.T) {
	l := newLifecycle(t)
	sourceBefore := treeDigest(t, l.src.dir)
	sourceStatus := fixtureGitOK(t, l.src.dir, "status", "--porcelain")

	other := l.implementingRun()
	other.prepare(other.begin(producerX))
	otherDir := filepath.Join(l.root, "runs", other.id)
	otherRepoBefore := treeDigest(t, filepath.Join(otherDir, "repo.git"))
	otherAttemptsBefore := treeDigest(t, filepath.Join(otherDir, "attempts"))

	r := l.implementingRun()
	r.requireBeginRefused(consumerQ)

	// Producer ../x writes x.txt and the check it produces.
	ax := r.begin(producerX)
	r.prepare(ax)
	hx := r.runAgent(ax, map[string]string{"x.txt": "x\n", producedCheck.Path: producedCheckContent}, "work of ../x")
	r.importCandidate(ax)

	// The produced check before its producer is accepted, as ../x's own unit
	// gate would ask (Gate: its candidate; proposal §17.4): no commit to pin it
	// at (check_unavailable), and it does not exist at the base.
	commits := CheckCommits{Base: r.base, Gate: hx, ProducerUnitID: producedCheck.ProducerUnitID,
		ProducerAcceptedHead: r.acceptedHead(producedCheck.ProducerUnitID)}
	_, err := commits.SourceCommit()
	requireIs(t, "SourceCommit before acceptance", err, ErrProducerNotAccepted)
	if stop, ok := StopForBlock(err); !ok || stop.Code != implementation.StopCheckUnavailable {
		t.Errorf("StopForBlock(producer not accepted) = %+v, %v; want check_unavailable", stop, ok)
	}
	_, _, err = l.manager.PinSource(l.ctx, r.id, r.base, producedCheck.Path)
	requireIs(t, "PinSource at the base", err, ErrSourceMissing)

	r.acceptIntegrated(producerX, ax, hx, []IntegratedHead{{TaskID: producerX, AttemptID: ax, Head: hx}})
	r.requireBeginRefused(consumerQ) // P2 is not done yet

	// After acceptance the produced check is pinned at ../x's accepted head.
	commits.ProducerAcceptedHead = r.acceptedHead(producedCheck.ProducerUnitID)
	requirePinnedProducedCheck(t, r, commits, hx)

	// The ../x agent keeps writing after acceptance: an unaccepted commit on top
	// of the accepted head, which also rewrites the produced check. Its objects
	// are fetched into the run repository (no ref) so ancestry can be asked.
	unaccepted := r.agentCommit(ax, map[string]string{"x-later.txt": "unaccepted\n", producedCheck.Path: "#!/bin/sh\necho rewritten\n"},
		"later, unaccepted")
	fixtureGitOK(t, r.repoDir(), "fetch", "-q", "--no-tags", "--no-write-fetch-head", r.attemptDir(ax), "refs/heads/work")
	commits.ProducerAcceptedHead = r.acceptedHead(producedCheck.ProducerUnitID)
	requirePinnedProducedCheck(t, r, commits, hx)

	// Producer P2: its first candidate H1 fails its check (C8); the successor
	// rebuilds H1 and amends it to H2, which it reports.
	p1 := r.begin(producer2)
	r.prepare(p1)
	h1 := r.runAgent(p1, map[string]string{"p2.txt": "p2 first\n"}, "work of P2")
	r.importCandidate(p1)
	r.reload()
	control, successor, err := l.control.RejectTaskCheck(l.ctx, r.id, r.version, producer2,
		r.recordTaskCheck(producer2, h1, implementation.EvidenceResultFail))
	r.accept(control, err, "reject task check P2")
	if successor == nil {
		t.Fatal("C8 gave no successor attempt")
	}
	p2 := successor.ID
	r.invoke(p2)
	r.prepare(p2)
	claim := r.started(p2)
	if again := r.agentCommit(p2, map[string]string{"p2.txt": "p2 first\n"}, "work of P2"); again != h1 {
		t.Fatalf("the successor's commit before the amend = %s, want H1 %s (same tree, parent and fixed identity)", again, h1)
	}
	writeFile(t, filepath.Join(r.attemptDir(p2), "p2.txt"), "p2 amended\n", 0o644)
	fixtureGitOK(t, r.attemptDir(p2), "commit", "-q", "-a", "--amend", "--no-edit")
	h2 := fixtureGitOK(t, r.attemptDir(p2), "rev-parse", "HEAD")
	if parents := fixtureGitOK(t, r.attemptDir(p2), "rev-parse", h1+"^", h2+"^"); h2 == h1 || parents != r.base+"\n"+r.base {
		t.Fatalf("H2 %s is not an amend of H1 %s (parents %q)", h2, h1, parents)
	}
	r.report(p2, h2)
	r.endClaim(claim)
	r.importCandidate(p2)

	// Stale evidence: rows for H1, recorded after the successor began, are
	// refused for the candidate H2 by C7 and C9; rows for H2 are accepted.
	err = r.acceptTaskCheck(producer2, r.recordTaskCheck(producer2, h1, implementation.EvidenceResultPass))
	requireIs(t, "C7 with H1's evidence", err, repository.ErrEvidenceNotUsable)
	if err == nil || !strings.Contains(err.Error(), "candidate commit") {
		t.Errorf("C7 with H1's evidence: %v; want it refused for the candidate commit", err)
	}
	if err := r.acceptTaskCheck(producer2, r.recordTaskCheck(producer2, h2, implementation.EvidenceResultPass)); err != nil {
		t.Fatalf("C7 with H2's evidence: %v", err)
	}
	p2Heads := []IntegratedHead{{TaskID: producerX, AttemptID: ax, Head: hx}, {TaskID: producer2, AttemptID: p2, Head: h2}}
	integrated := r.integrateTask(p2, p2Heads)
	err = r.acceptIntegration(producer2, r.recordIntegration(producer2, h1, integrated))
	requireIs(t, "C9 with H1's evidence", err, repository.ErrEvidenceNotUsable)
	if err == nil || !strings.Contains(err.Error(), "candidate commit") {
		t.Errorf("C9 with H1's evidence: %v; want it refused for the candidate commit", err)
	}
	if err := r.acceptIntegration(producer2, r.recordIntegration(producer2, h2, integrated)); err != nil {
		t.Fatalf("C9 with H2's evidence: %v", err)
	}
	if head := r.acceptedHead(producer2); head != h2 {
		t.Fatalf("P2's accepted head = %s, want H2 %s", head, h2)
	}

	// Prerequisite order: the consumer starts from both accepted heads, not
	// from H1 or ../x's later commit.
	q := r.begin(consumerQ)
	w := r.prepare(q)
	consumerHead := fixtureGitOK(t, r.attemptDir(q), "rev-parse", "HEAD")
	if consumerHead != w.InputCommit || !slices.Equal(w.Prerequisites, []repository.WorkspacePrerequisite{
		{TaskID: producerX, AttemptID: ax, Head: hx}, {TaskID: producer2, AttemptID: p2, Head: h2}}) {
		t.Errorf("consumer workspace %+v, HEAD %s", w, consumerHead)
	}
	for _, c := range []struct {
		name, commit string
		want         int
	}{{"accepted ../x", hx, 0}, {"accepted P2 (H2)", h2, 0}, {"unaccepted ../x", unaccepted, 1}, {"rejected P2 (H1)", h1, 1}} {
		if code, _ := fixtureRun(t, r.repoDir(), "merge-base", "--is-ancestor", c.commit, consumerHead); code != c.want {
			t.Errorf("merge-base --is-ancestor %s %s (%s) = %d, want %d", c.commit, consumerHead, c.name, code, c.want)
		}
	}
	for name, want := range map[string]string{"x.txt": "x\n", "p2.txt": "p2 amended\n", producedCheck.Path: producedCheckContent} {
		if content, err := os.ReadFile(filepath.Join(r.attemptDir(q), name)); err != nil || string(content) != want {
			t.Errorf("consumer workspace %s = %q, %v; want %q", name, content, err, want)
		}
	}
	assertAbsent(t, filepath.Join(r.attemptDir(q), "x-later.txt"))

	hq := r.runAgent(q, map[string]string{"q.txt": "q\n"}, "work of Q")
	r.importCandidate(q)
	runHeads := append(slices.Clone(p2Heads), IntegratedHead{TaskID: consumerQ, AttemptID: q, Head: hq})
	r.acceptIntegrated(consumerQ, q, hq, runHeads)

	// C10, then the run head from the accepted heads (written once), then C17
	// and C11 with the run-level integration evidence.
	_, err = l.manager.IntegrateRun(l.ctx, r.id, lifecycleProject, "trunk")
	requireIs(t, "IntegrateRun before C10", err, ErrRunNotIntegrating)
	r.reload()
	control, err = l.control.CompleteTasks(l.ctx, r.id, r.version)
	r.accept(control, err, "complete tasks")
	want := Integrated{Head: hq, Heads: runHeads}
	var run Integrated
	for range 2 {
		run, err = l.manager.IntegrateRun(l.ctx, r.id, lifecycleProject, "trunk")
		if err != nil || run.Head != want.Head || !slices.Equal(run.Heads, want.Heads) {
			t.Fatalf("IntegrateRun = %+v, %v; want %+v", run, err, want)
		}
		if ref := r.readRef(integrationRef); ref != hq {
			t.Errorf("%s = %s, want %s", integrationRef, ref, hq)
		}
	}
	evidence := r.recordIntegration("", run.Head, run)
	r.reload()
	control, err = l.control.AcceptRunIntegration(l.ctx, r.id, r.version, evidence)
	r.accept(control, err, "accept run integration")
	if control.CandidateHead != hq || control.BaseCommit != r.base || control.Position.Phase != implementation.RunPhaseTesting {
		t.Errorf("after C11: %+v; want candidate head %s on base %s in testing", control, hq, r.base)
	}

	// Recorded identities are the reported commits; nothing outside this run's
	// directories changed.
	for attempt, candidate := range map[string]string{ax: hx, p1: h1, p2: h2, q: hq} {
		if got := r.workspace(attempt).CandidateCommit; got != candidate {
			t.Errorf("workspace %s candidate = %s, want %s", attempt, got, candidate)
		}
	}
	assertSameDigest(t, "source repository (working tree and .git)", sourceBefore, treeDigest(t, l.src.dir))
	if status := fixtureGitOK(t, l.src.dir, "status", "--porcelain"); status != sourceStatus {
		t.Errorf("source status = %q, want %q", status, sourceStatus)
	}
	assertSameDigest(t, "other run's repo.git", otherRepoBefore, treeDigest(t, filepath.Join(otherDir, "repo.git")))
	assertSameDigest(t, "other run's attempts", otherAttemptsBefore, treeDigest(t, filepath.Join(otherDir, "attempts")))
}

// requirePinnedProducedCheck: the produced check's source commit is the
// producer's accepted head and its pinned bytes are the ones ../x reported.
func requirePinnedProducedCheck(t *testing.T, r *lcRun, commits CheckCommits, acceptedHead string) {
	t.Helper()
	commit, err := commits.SourceCommit()
	if err != nil || commit != acceptedHead {
		t.Fatalf("SourceCommit = %s, %v; want the accepted head %s", commit, err, acceptedHead)
	}
	pinned, content, err := r.l.manager.PinSource(r.l.ctx, r.id, commit, producedCheck.Path)
	if err != nil || pinned.Commit != acceptedHead || pinned.SHA256 != sha256Text(producedCheckContent) || string(content) != producedCheckContent {
		t.Fatalf("PinSource = %+v, %q, %v; want %s's bytes at %s", pinned, content, err, producedCheck.Path, acceptedHead)
	}
}

// A base move found when the next attempt workspace is prepared blocks the run
// base_moved through C16 with StopForBlock's request; nothing is prepared.
func TestWorkspaceEndToEndBaseMoved(t *testing.T) {
	l := newLifecycle(t)
	r := l.implementingRun()
	r.produce(producerX, map[string]string{"x.txt": "x\n"})
	restore := moveTrunk(t, l)
	a2 := r.begin(producer2)
	_, err := l.manager.PrepareAttempt(l.ctx, r.id, a2, lifecycleProject, "trunk")
	requireIs(t, "PrepareAttempt after the move", err, ErrBaseMoved)

	stop, control := r.stopFor(err)
	r.requireBlocked(control, stop, implementation.StopBaseMoved)
	r.requireNoRow(a2)
	assertAbsent(t, r.attemptDir(a2))

	// The stop, not the move, now refuses the workspace: with the branch back
	// at the recorded base nothing is prepared either.
	restore()
	_, err = l.manager.PrepareAttempt(l.ctx, r.id, a2, lifecycleProject, "trunk")
	requireIs(t, "PrepareAttempt on the blocked run", err, repository.ErrWorkspaceRunNotImplementing)
	r.requireNoRow(a2)
	assertAbsent(t, r.attemptDir(a2))
}

// A produced check the agent committed behind a symlink that leaves the
// repository is not pinned: the run is blocked check_unavailable through C16
// with StopForBlock's request, and the outside file is never read.
func TestWorkspaceEndToEndSymlinkEscape(t *testing.T) {
	l := newLifecycle(t)
	outside := t.TempDir()
	writeFile(t, filepath.Join(outside, "x.sh"), "#!/bin/sh\necho outside\n", 0o755)

	for _, c := range []struct {
		name, link, target string
	}{
		{"the check file links outside", producedCheck.Path, filepath.Join(outside, "x.sh")},
		{"its directory links outside", filepath.Dir(producedCheck.Path), outside},
	} {
		t.Run(c.name, func(t *testing.T) {
			l := l.in(t)
			r := l.implementingRun()
			ax := r.begin(producerX)
			r.prepare(ax)
			claim := r.started(ax)
			link := filepath.Join(r.attemptDir(ax), c.link)
			if err := os.MkdirAll(filepath.Dir(link), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(c.target, link); err != nil {
				t.Fatal(err)
			}
			hx := r.agentCommit(ax, map[string]string{"x.txt": "x\n"}, "work of ../x")
			if mode := fixtureGitOK(t, r.attemptDir(ax), "ls-tree", "--format=%(objectmode)", hx, c.link); mode != "120000" {
				t.Fatalf("%s is committed with mode %q, want a symlink", c.link, mode)
			}
			r.report(ax, hx)
			r.endClaim(claim)
			r.importCandidate(ax)
			r.acceptTask(producerX, hx)

			commits := CheckCommits{Base: r.base, Gate: hx, ProducerUnitID: producedCheck.ProducerUnitID,
				ProducerAcceptedHead: r.acceptedHead(producedCheck.ProducerUnitID)}
			commit, err := commits.SourceCommit()
			if err != nil || commit != hx {
				t.Fatalf("SourceCommit = %s, %v; want the accepted head %s", commit, err, hx)
			}
			pinned, content, err := l.manager.PinSource(l.ctx, r.id, commit, producedCheck.Path)
			requireIs(t, "PinSource behind a symlink", err, ErrSourceNotRegular)
			if content != nil || pinned != (PinnedSource{}) {
				t.Errorf("PinSource returned %+v, %q; want nothing", pinned, content)
			}

			stop, control := r.stopFor(err)
			r.requireBlocked(control, stop, implementation.StopCheckUnavailable)
		})
	}
}

// Conflicting producers block the run integration_conflict through C16 with
// StopForBlock's request, wherever the conflict is found; no merge state, no
// ref and no consumer workspace are left, and the source is untouched.
func TestWorkspaceEndToEndConflict(t *testing.T) {
	l := newLifecycle(t)

	// The task-level check finds it when the second producer is accepted.
	t.Run("at the second producer's integration", func(t *testing.T) {
		l := l.in(t)
		sourceStatus := fixtureGitOK(t, l.src.dir, "status", "--porcelain")
		r := l.implementingRun()
		r.produce(producerX, map[string]string{"a.txt": "alpha from x\n"})
		a2 := r.begin(producer2)
		r.prepare(a2)
		r.runAgent(a2, map[string]string{"a.txt": "alpha from p2\n"}, "work of P2")
		r.importCandidate(a2)
		refsBefore := r.refs()
		_, err := l.manager.IntegrateTask(l.ctx, r.id, a2, lifecycleProject, "trunk")

		stop, control := r.stopFor(err)
		r.requireBlocked(control, stop, implementation.StopIntegrationConflict)
		requireConflictMessage(t, stop.Message, producer2, producerX)
		if head := r.acceptedHead(producer2); head != "" {
			t.Errorf("P2 accepted at %s", head)
		}
		requireConflictLeftNothing(t, r, refsBefore, sourceStatus)
	})

	// The caller accepted both producers without the task-level check: the
	// consumer's input conflicts before anything is recorded for it.
	t.Run("at the consumer's workspace", func(t *testing.T) {
		l := l.in(t)
		sourceStatus := fixtureGitOK(t, l.src.dir, "status", "--porcelain")
		r := l.implementingRun()
		r.produce(producerX, map[string]string{"a.txt": "alpha from x\n"})
		r.produce(producer2, map[string]string{"a.txt": "alpha from p2\n"})
		q := r.begin(consumerQ)
		entries := attemptsEntries(t, r)
		refsBefore := r.refs()
		_, err := l.manager.PrepareAttempt(l.ctx, r.id, q, lifecycleProject, "trunk")

		stop, control := r.stopFor(err)
		r.requireBlocked(control, stop, implementation.StopIntegrationConflict)
		requireConflictMessage(t, stop.Message, consumerQ, producer2, producerX)
		r.requireNoRow(q)
		if after := attemptsEntries(t, r); !slices.Equal(after, entries) {
			t.Errorf("attempts directory went from %v to %v", entries, after)
		}
		requireConflictLeftNothing(t, r, refsBefore, sourceStatus)
	})
}

func requireConflictMessage(t *testing.T, message string, tasks ...string) {
	t.Helper()
	for _, task := range tasks {
		if !strings.Contains(message, `"`+task+`"`) {
			t.Errorf("stop message %q does not name task %q", message, task)
		}
	}
	if strings.Contains(message, "a.txt") {
		t.Errorf("stop message %q names the conflicted path", message)
	}
}

// requireConflictLeftNothing: no ref and no merge state in the run repository,
// every producer workspace clean, the source's status as before.
func requireConflictLeftNothing(t *testing.T, r *lcRun, refsBefore []string, sourceStatus string) {
	t.Helper()
	if refs := r.refs(); !slices.Equal(refs, refsBefore) {
		t.Errorf("refs = %v, want %v", refs, refsBefore)
	}
	r.requireNoMergeState()
	for _, attempt := range attemptsEntries(t, r) {
		if status := fixtureGitOK(t, r.attemptDir(attempt), "status", "--porcelain"); status != "" {
			t.Errorf("workspace %s status = %q, want clean", attempt, status)
		}
	}
	if status := fixtureGitOK(t, r.l.src.dir, "status", "--porcelain"); status != sourceStatus {
		t.Errorf("source status = %q, want %q", status, sourceStatus)
	}
}
