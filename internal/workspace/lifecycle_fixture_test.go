package workspace

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"granja/internal/authority"
	"granja/internal/implementation"
	"granja/internal/repository"
)

// The attempt lifecycle fixture (TASK-008 slice 008e): a temporary SQLite
// database with every migration, runs built only through the repository's
// exported commands (Admit, Start, C2–C10, BeginInvocation, Claim and the
// effect commands, Stop), a dirty source repository, and a Manager whose git is
// a shell shim that can fail or pause one call on request. Plain-SQL reads are
// never needed: every assertion reads through the repository or the file system.

// lifecyclePlan has two independent producers with identical titles, one of
// them with the hostile task ID "../x", and a consumer whose depends_on lists
// them against plan order.
const lifecyclePlan = `{"units":[
 {"id":"../x","title":"Same title","scope_ids":["S1"],"depends_on":[],"acceptance_ids":["AC1"],"check_ids":["C1"],"likely_files":[]},
 {"id":"P2","title":"Same title","scope_ids":["S2"],"depends_on":[],"acceptance_ids":[],"check_ids":["C2"],"likely_files":[]},
 {"id":"Q","title":"Consumer","scope_ids":["S1"],"depends_on":["P2","../x"],"acceptance_ids":[],"check_ids":[],"likely_files":[]}],
 "final_acceptance":{"acceptance_ids":["AC1"],"check_ids":["C1","C2"]}}`

const lifecycleBrief = `"input":{"kind":"brief","brief":{"goal":"Add a health endpoint",
"scope":[{"id":"S1","text":"Add GET /healthz"},{"id":"S2","text":"Report the build version"}],
"constraints":[{"id":"N1","text":"Preserve existing routes"}],
"decisions":[{"id":"D1","text":"Return JSON"}],
"acceptance":[{"id":"AC1","scope_ids":["S1","S2"],"decision_ids":["D1"],"constraint_ids":["N1"],"given":"A client","when":"It requests /healthz","then":"Health returns 200 JSON","verification":"api"}],
"checks":[{"id":"C1","command":"sh dir/check.sh","cwd":".","source":{"path":"dir/check.sh"},"timeout_seconds":60,"acceptance_ids":["AC1"]},
{"id":"C2","command":"sh dir/check.sh","cwd":".","source":{"path":"dir/check.sh"},"timeout_seconds":60,"acceptance_ids":["AC1"]}]}}`

const (
	producerX = "../x"
	producer2 = "P2"
	consumerQ = "Q"
	// lifecycleProject is both the admitted project and the source resolver's key.
	lifecycleProject = "project"
	fixtureArtifact  = "sha256:00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"
	fixtureManifest  = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"
)

func lifecycleRequest() string {
	return `{"api_version":"granja/v1","target":{"project_id":"` + lifecycleProject + `"},` + lifecycleBrief + `,"plan":` + lifecyclePlan + `}`
}

type fixtureClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fixtureClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// lifecycle is one database, one source, one Manager on one root.
type lifecycle struct {
	t        *testing.T
	ctx      context.Context
	path     string
	clock    *fixtureClock
	profiles *repository.FactoryProfileRepository
	control  *repository.RunControlRepository // the fixture's commands and reads
	records  *recordsHook                     // what the Manager uses: control on its own handle, with hooks
	src      sourceFixture
	manager  *Manager
	root     string
	shim     gitShim
}

// gitShim is the Manager's git: it fails one call whose arguments contain
// failOn (once, while ctl/fail exists) or pauses one call whose arguments
// contain pauseOn (touching ctl/paused, until ctl/release exists, at most 60 s).
type gitShim struct {
	path string
	ctl  string
}

func newGitShim(t *testing.T) gitShim {
	t.Helper()
	ctl := t.TempDir()
	path := writeShim(t, `ctl='`+ctl+`'
if [ -e "$ctl/fail" ]; then case " $* " in *"$(cat "$ctl/fail")"*) rm -f "$ctl/fail"; echo "shim: failing $*" >&2; exit 3;; esac; fi
if [ -e "$ctl/pause" ]; then case " $* " in *"$(cat "$ctl/pause")"*) rm -f "$ctl/pause"; touch "$ctl/paused"; i=0
  while [ ! -e "$ctl/release" ]; do i=$((i+1)); [ $i -gt 1200 ] && exit 99; sleep 0.05; done;; esac; fi
exec '`+fixtureGit+`' "$@"`)
	return gitShim{path: path, ctl: ctl}
}

// failOnce makes the next call whose " args " contain fragment exit 3.
func (s gitShim) failOnce(t *testing.T, fragment string) {
	t.Helper()
	writeFile(t, filepath.Join(s.ctl, "fail"), fragment, 0o644)
}

// pauseOnce makes the next call whose " args " contain fragment wait for release.
func (s gitShim) pauseOnce(t *testing.T, fragment string) {
	t.Helper()
	writeFile(t, filepath.Join(s.ctl, "pause"), fragment, 0o644)
}

func (s gitShim) waitPaused(t *testing.T) {
	t.Helper()
	waitFor(t, filepath.Join(s.ctl, "paused"), 30*time.Second)
}

func (s gitShim) release(t *testing.T) {
	t.Helper()
	writeFile(t, filepath.Join(s.ctl, "release"), "", 0o644)
}

type lifecycleOptions struct {
	gitPath string // overrides the failing/pausing shim
}

func newLifecycle(t *testing.T, opts ...func(*lifecycleOptions)) *lifecycle {
	t.Helper()
	var options lifecycleOptions
	for _, apply := range opts {
		apply(&options)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	t.Cleanup(cancel)
	l := &lifecycle{t: t, ctx: ctx, path: filepath.Join(t.TempDir(), "workspace.db"),
		clock: &fixtureClock{now: time.Date(2026, 12, 11, 9, 0, 0, 0, time.UTC)}}
	l.open(true)
	profiles, err := repository.NewFactoryProfileRepository(l.open(false), map[string]repository.ProjectProfiles{
		lifecycleProject: {DefaultProfileID: "fixture", Revisions: map[string]string{"fixture": "revision-1"}}})
	if err != nil {
		t.Fatal(err)
	}
	limits := implementation.ResolvedLimits{MaxPlanningAttempts: 5, MaxTaskAttempts: 3, ImplementationTimeoutSeconds: 600,
		EvaluationTimeoutSeconds: 600, RunTimeoutSeconds: 3600, ModelCostUSDCents: 100, CITimeoutSeconds: 60}
	if err := profiles.Publish(ctx, repository.AdmissionPolicy{ProfileID: "fixture", Revision: "revision-1",
		Snapshot: json.RawMessage(`{"roles":{"implementer":"<offline-fixture>"}}`), Defaults: limits, Ceilings: limits}); err != nil {
		t.Fatal(err)
	}
	l.profiles = profiles
	l.control = l.repo()
	l.records = &recordsHook{Records: l.repo()}
	l.src = newDirtySource(t)
	l.shim = newGitShim(t)
	gitPath := l.shim.path
	if options.gitPath != "" {
		gitPath = options.gitPath
	}
	l.root = t.TempDir()
	l.manager, err = New(Options{Root: l.root, Sources: fixtureSources{lifecycleProject: {Path: l.src.dir, DefaultBranch: "trunk"}},
		Records: l.records, GitPath: gitPath})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return l
}

// in is the lifecycle reporting to t: helpers called inside a subtest must fail
// that subtest, not its parent.
func (l *lifecycle) in(t *testing.T) *lifecycle {
	c := *l
	c.t = t
	return &c
}

// in is the run reporting to t (see lifecycle.in). Every command that needs the
// run's version reloads it first, so copies never use a stale one.
func (r *lcRun) in(t *testing.T) *lcRun {
	c := *r
	c.l = r.l.in(t)
	return &c
}

func (l *lifecycle) open(migrate bool) *sql.DB {
	l.t.Helper()
	db, err := repository.OpenSQLite(l.path)
	if err != nil {
		l.t.Fatal(err)
	}
	l.t.Cleanup(func() { _ = db.Close() })
	if migrate {
		if err := repository.RunMigrations(context.Background(), db, "../../migrations"); err != nil {
			l.t.Fatal(err)
		}
	}
	return db
}

func (l *lifecycle) repo() *repository.RunControlRepository {
	l.t.Helper()
	repo, err := repository.NewRunControlRepository(l.open(false), l.clock.Now)
	if err != nil {
		l.t.Fatal(err)
	}
	return repo
}

// recordsHook is the Manager's Records: the real repository, with optional
// hooks a test sets before a call.
type recordsHook struct {
	Records
	mu sync.Mutex
	// failReady, when set, makes the next MarkWorkspaceReady return this error
	// without calling the repository (a crash after the rename).
	failReady error
	// beforeCall, when set, runs before every call with the method's name.
	beforeCall func(method string)
	// afterReady, when set, runs after every successful MarkWorkspaceReady.
	afterReady func(runID, attemptID string)
	// roleError, when set, replaces WorkspaceFacts' answer for this attempt ID.
	roleError map[string]error
}

func (h *recordsHook) before(method string) {
	h.mu.Lock()
	hook := h.beforeCall
	h.mu.Unlock()
	if hook != nil {
		hook(method)
	}
}

func (h *recordsHook) set(apply func(h *recordsHook)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	apply(h)
}

func (h *recordsHook) Load(ctx context.Context, runID string) (*repository.RunControl, error) {
	h.before("Load")
	return h.Records.Load(ctx, runID)
}

func (h *recordsHook) ResolveAttemptTarget(ctx context.Context, attemptID string) (authority.Target, error) {
	h.before("ResolveAttemptTarget")
	return h.Records.ResolveAttemptTarget(ctx, attemptID)
}

func (h *recordsHook) WorkspaceFacts(ctx context.Context, runID, attemptID string) (*repository.WorkspaceFacts, error) {
	h.before("WorkspaceFacts")
	h.mu.Lock()
	replaced, ok := h.roleError[attemptID]
	h.mu.Unlock()
	if ok {
		return nil, replaced
	}
	return h.Records.WorkspaceFacts(ctx, runID, attemptID)
}

func (h *recordsHook) Workspace(ctx context.Context, runID, attemptID string) (*repository.Workspace, error) {
	h.before("Workspace")
	return h.Records.Workspace(ctx, runID, attemptID)
}

func (h *recordsHook) AcceptedHeads(ctx context.Context, runID string) ([]repository.AcceptedHead, error) {
	h.before("AcceptedHeads")
	return h.Records.AcceptedHeads(ctx, runID)
}

func (h *recordsHook) BeginWorkspace(ctx context.Context, runID, attemptID string, prerequisites []repository.WorkspacePrerequisite,
	inputCommit string) (*repository.Workspace, error) {
	h.before("BeginWorkspace")
	return h.Records.BeginWorkspace(ctx, runID, attemptID, prerequisites, inputCommit)
}

func (h *recordsHook) MarkWorkspaceReady(ctx context.Context, runID, attemptID string) (*repository.Workspace, error) {
	h.before("MarkWorkspaceReady")
	h.mu.Lock()
	fail := h.failReady
	h.failReady = nil
	after := h.afterReady
	h.mu.Unlock()
	if fail != nil {
		return nil, fail
	}
	workspace, err := h.Records.MarkWorkspaceReady(ctx, runID, attemptID)
	if err == nil && after != nil {
		after(runID, attemptID)
	}
	return workspace, err
}

func (h *recordsHook) RecordWorkspaceImport(ctx context.Context, runID, attemptID, candidateCommit string) (*repository.Workspace, error) {
	h.before("RecordWorkspaceImport")
	return h.Records.RecordWorkspaceImport(ctx, runID, attemptID, candidateCommit)
}

func (h *recordsHook) RecordWorkspaceRemoval(ctx context.Context, runID, attemptID string) (*repository.Workspace, error) {
	h.before("RecordWorkspaceRemoval")
	return h.Records.RecordWorkspaceRemoval(ctx, runID, attemptID)
}

// lcRun is one admitted run driven through the fixture's commands.
type lcRun struct {
	l       *lifecycle
	id      string
	version int64
	base    string
}

func (r *lcRun) accept(control *repository.RunControl, err error, what string) {
	r.l.t.Helper()
	if err != nil || control == nil {
		r.l.t.Fatalf("%s: present=%v error=%v", what, control != nil, err)
	}
	r.version = control.Version
}

func (r *lcRun) reload() *lcRun {
	r.l.t.Helper()
	control, err := r.l.control.Load(r.l.ctx, r.id)
	r.accept(control, err, "load")
	return r
}

// planningRun is a run in running/planning whose base is recorded: PrepareRun's
// base of the source's trunk, through C2.
func (l *lifecycle) planningRun() *lcRun {
	l.t.Helper()
	admission, err := l.profiles.Admit(l.ctx, "caller", "run-"+uuid.NewString(), []byte(lifecycleRequest()), l.clock.Now())
	if err != nil {
		l.t.Fatal(err)
	}
	r := &lcRun{l: l, id: admission.Receipt.RunID}
	control, err := l.control.Start(l.ctx, r.id, 1)
	r.accept(control, err, "start")
	if r.base, err = l.manager.PrepareRun(l.ctx, r.id, lifecycleProject, "trunk"); err != nil {
		l.t.Fatalf("PrepareRun: %v", err)
	}
	if r.base != l.src.trunk {
		l.t.Fatalf("base = %s, want the source's trunk %s", r.base, l.src.trunk)
	}
	control, err = l.control.RecordPreparation(l.ctx, r.id, r.version, r.base)
	r.accept(control, err, "prepare")
	return r
}

// implementingRun is a run in running/implementing with lifecyclePlan.
func (l *lifecycle) implementingRun() *lcRun {
	l.t.Helper()
	r := l.planningRun()
	r.acceptPlanning()
	return r
}

// acceptPlanning records the specification and the supplied plan's evidence
// and commits C3: the run is implementing.
func (r *lcRun) acceptPlanning() {
	l := r.l
	l.t.Helper()
	spec := r.record(repository.EvidenceRecord{Purpose: "specification", ProducerRole: "planner", BaseCommit: r.base,
		Result: "pass", ArtifactSHA256: fixtureArtifact, Detail: []byte(`{}`)})
	digest, err := implementation.PlanDigest([]byte(lifecyclePlan))
	if err != nil {
		l.t.Fatal(err)
	}
	plan := r.record(repository.EvidenceRecord{Purpose: "plan", ProducerRole: "planner", BaseCommit: r.base,
		Result: "pass", ArtifactSHA256: digest, Detail: []byte(`{}`)})
	control, err := l.control.AcceptPlanning(l.ctx, r.id, r.version, spec, plan)
	r.accept(control, err, "accept planning")
}

func (r *lcRun) record(record repository.EvidenceRecord) string {
	r.l.t.Helper()
	r.reload()
	control, evidence, err := r.l.control.RecordEvidence(r.l.ctx, r.id, r.version, record)
	r.accept(control, err, "record "+string(record.Purpose))
	return evidence.ID
}

// begin begins a task and its attempt's implementer invocation and returns the
// attempt ID (the invocation's ID).
func (r *lcRun) begin(task string) string {
	r.l.t.Helper()
	r.reload()
	control, attempt, err := r.l.control.BeginTask(r.l.ctx, r.id, r.version, task)
	r.accept(control, err, "begin "+task)
	r.invoke(attempt.ID)
	return attempt.ID
}

func (r *lcRun) invoke(attemptID string) {
	r.l.t.Helper()
	r.reload()
	control, _, err := r.l.control.BeginInvocation(r.l.ctx, r.id, r.version,
		repository.InvocationRequest{ID: attemptID, Kind: repository.InvocationImplementer})
	r.accept(control, err, "begin invocation "+attemptID)
}

// prepare is a PrepareAttempt that must succeed with a ready workspace.
func (r *lcRun) prepare(attemptID string) *repository.Workspace {
	r.l.t.Helper()
	workspace, err := r.l.manager.PrepareAttempt(r.l.ctx, r.id, attemptID, lifecycleProject, "trunk")
	if err != nil || workspace == nil || workspace.State != repository.WorkspaceStateReady {
		r.l.t.Fatalf("PrepareAttempt(%s): %+v, %v", attemptID, workspace, err)
	}
	return workspace
}

func (r *lcRun) attemptDir(attemptID string) string {
	return filepath.Join(r.l.root, "runs", r.id, "attempts", attemptID)
}

func (r *lcRun) repoDir() string { return runRepository(r.l.root, r.id) }

// claim claims the attempt's invocation with the reference WorkspaceRef returns.
func (r *lcRun) claim(attemptID string) *repository.DispatchClaim {
	r.l.t.Helper()
	ref, err := r.l.manager.WorkspaceRef(r.l.ctx, r.id, attemptID)
	if err != nil {
		r.l.t.Fatalf("WorkspaceRef(%s): %v", attemptID, err)
	}
	control, claim, err := r.l.control.Claim(r.l.ctx, r.id, repository.ClaimRequest{InvocationID: attemptID, Owner: "dispatcher-1",
		Capacity: 100, Connector: "fixture-connector", WorkspaceRef: ref, ManifestSHA256: fixtureManifest, Lease: time.Hour})
	r.accept(control, err, "claim "+attemptID)
	return claim
}

func (r *lcRun) dispatch(claim *repository.DispatchClaim, operationID string) {
	r.l.t.Helper()
	control, err := r.l.control.RecordDispatch(r.l.ctx, claim.Fence(), operationID)
	r.accept(control, err, "dispatch "+operationID)
}

func (r *lcRun) observe(claim *repository.DispatchClaim, operationID string, observation implementation.EffectObservation) {
	r.l.t.Helper()
	control, err := r.l.control.RecordEffectOutcome(r.l.ctx, claim.Fence(), operationID, observation, "env-"+claim.InvocationID)
	r.accept(control, err, "outcome "+string(observation))
}

func (r *lcRun) abort(claim *repository.DispatchClaim) {
	r.l.t.Helper()
	control, err := r.l.control.AbortInvocation(r.l.ctx, claim.Fence())
	r.accept(control, err, "abort")
}

// abortOperation is the attempt's abort operation ID, read through WorkspaceFacts.
func (r *lcRun) abortOperation(attemptID string) string {
	r.l.t.Helper()
	facts, err := r.l.control.WorkspaceFacts(r.l.ctx, r.id, attemptID)
	if err != nil || facts.Start == nil || facts.Start.AbortOperationID == "" {
		r.l.t.Fatalf("abort of %s: %+v, %v", attemptID, facts, err)
	}
	return facts.Start.AbortOperationID
}

// started claims and starts the attempt's agent: start succeeded, claim active.
func (r *lcRun) started(attemptID string) *repository.DispatchClaim {
	r.l.t.Helper()
	claim := r.claim(attemptID)
	r.dispatch(claim, claim.StartOperationID)
	r.observe(claim, claim.StartOperationID, implementation.EffectObservationRunning)
	return claim
}

// agentCommit is the fixture agent committing files in its workspace with
// fixture git; it returns the new HEAD.
func (r *lcRun) agentCommit(attemptID string, files map[string]string, message string) string {
	r.l.t.Helper()
	dir := r.attemptDir(attemptID)
	for name, content := range files {
		writeFile(r.l.t, filepath.Join(dir, name), content, 0o644)
	}
	fixtureGitOK(r.l.t, dir, "add", "-A")
	fixtureGitOK(r.l.t, dir, "commit", "-q", "-m", message)
	return fixtureGitOK(r.l.t, dir, "rev-parse", "HEAD")
}

func (r *lcRun) report(attemptID, candidate string) {
	r.l.t.Helper()
	r.reload()
	control, err := r.l.control.ReportAttempt(r.l.ctx, r.id, r.version, attemptID, candidate)
	r.accept(control, err, "report "+attemptID)
}

func (r *lcRun) endClaim(claim *repository.DispatchClaim) {
	r.l.t.Helper()
	control, err := r.l.control.EndClaim(r.l.ctx, claim.Fence(), true)
	r.accept(control, err, "end claim")
}

// runAgent is an agent's whole run: claimed, started, commits files, reports
// its HEAD and ends with a drained relay (confirmed ended). It returns the
// reported candidate.
func (r *lcRun) runAgent(attemptID string, files map[string]string, message string) string {
	r.l.t.Helper()
	claim := r.started(attemptID)
	candidate := r.agentCommit(attemptID, files, message)
	r.report(attemptID, candidate)
	r.endClaim(claim)
	return candidate
}

func (r *lcRun) importCandidate(attemptID string) *repository.Workspace {
	r.l.t.Helper()
	workspace, err := r.l.manager.ImportCandidate(r.l.ctx, r.id, attemptID)
	if err != nil || workspace == nil || workspace.CandidateCommit == "" {
		r.l.t.Fatalf("ImportCandidate(%s): %+v, %v", attemptID, workspace, err)
	}
	return workspace
}

// acceptTask records passing task-check and integration evidence for the
// candidate and commits C7 and C9: the task is done, its attempt accepted.
func (r *lcRun) acceptTask(task, candidate string) {
	r.l.t.Helper()
	checks := map[string][]implementation.EvidenceItem{
		producerX: {{TargetType: implementation.ItemTargetCheck, TargetID: "C1", Outcome: implementation.ItemOutcomeVerified}},
		producer2: {{TargetType: implementation.ItemTargetCheck, TargetID: "C2", Outcome: implementation.ItemOutcomeVerified}},
	}
	check := r.record(repository.EvidenceRecord{Purpose: "task_check", ProducerRole: "tester", TaskID: task, BaseCommit: r.base,
		CandidateHead: candidate, Result: "pass", ArtifactSHA256: fixtureArtifact, Detail: []byte(`{}`), Items: checks[task]})
	control, err := r.l.control.AcceptTaskCheck(r.l.ctx, r.id, r.version, task, check)
	r.accept(control, err, "accept task check "+task)
	integration := r.record(repository.EvidenceRecord{Purpose: "integration", ProducerRole: "integrator", TaskID: task, BaseCommit: r.base,
		CandidateHead: candidate, Result: "pass", ArtifactSHA256: fixtureArtifact, Detail: []byte(`{}`)})
	control, err = r.l.control.AcceptIntegration(r.l.ctx, r.id, r.version, task, integration)
	r.accept(control, err, "accept integration "+task)
}

// produce takes a task from begin to done: workspace, agent, import, C7, C9.
func (r *lcRun) produce(task string, files map[string]string) (attemptID, candidate string) {
	r.l.t.Helper()
	attemptID = r.begin(task)
	r.prepare(attemptID)
	candidate = r.runAgent(attemptID, files, "work of "+task)
	r.importCandidate(attemptID)
	r.acceptTask(task, candidate)
	return attemptID, candidate
}

func (r *lcRun) stop(code implementation.StopCode) {
	r.l.t.Helper()
	r.reload()
	control, err := r.l.control.Stop(r.l.ctx, r.id, r.version, repository.RunStopRequest{Event: implementation.RunEventBlock,
		Code: code, Message: "stopped by the test"})
	r.accept(control, err, "stop")
}

// failAttempt commits C6 for the attempt and returns its successor.
func (r *lcRun) failAttempt(attemptID string) string {
	r.l.t.Helper()
	r.reload()
	control, successor, err := r.l.control.FailAttempt(r.l.ctx, r.id, r.version, attemptID, repository.AttemptCauseProcessExit)
	r.accept(control, err, "fail attempt")
	if successor == nil {
		r.l.t.Fatal("no successor attempt")
	}
	return successor.ID
}

func (r *lcRun) workspace(attemptID string) *repository.Workspace {
	r.l.t.Helper()
	workspace, err := r.l.control.Workspace(r.l.ctx, r.id, attemptID)
	if err != nil {
		r.l.t.Fatalf("Workspace(%s): %v", attemptID, err)
	}
	return workspace
}

func (r *lcRun) requireNoRow(attemptID string) {
	r.l.t.Helper()
	if workspace, err := r.l.control.Workspace(r.l.ctx, r.id, attemptID); !errors.Is(err, repository.ErrWorkspaceNotFound) {
		r.l.t.Errorf("workspace row of %s = %+v, %v; want none", attemptID, workspace, err)
	}
}

// refs lists the run repository's refs as "<name> <oid>", read with fixture git.
func (r *lcRun) refs() []string {
	r.l.t.Helper()
	out := fixtureGitOK(r.l.t, r.repoDir(), "for-each-ref", "--format=%(refname) %(objectname)")
	if out == "" {
		return nil
	}
	return strings.Split(out, "\n")
}

// hasObject is `git cat-file -e` in the run repository (no alternate).
func (r *lcRun) hasObject(oid string) bool {
	r.l.t.Helper()
	code, _ := fixtureRun(r.l.t, r.repoDir(), "cat-file", "-e", oid)
	return code == 0
}

// readRef is the run repository's ref value, or "" when absent.
func (r *lcRun) readRef(name string) string {
	r.l.t.Helper()
	code, out := fixtureRun(r.l.t, r.repoDir(), "rev-parse", "--verify", "-q", name)
	if code != 0 {
		return ""
	}
	return out
}

func requireIs(t *testing.T, what string, err, target error) {
	t.Helper()
	if !errors.Is(err, target) {
		t.Errorf("%s = %v, want %v", what, err, target)
	}
}

func attemptsEntries(t *testing.T, r *lcRun) []string {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(r.l.root, "runs", r.id, "attempts"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}
