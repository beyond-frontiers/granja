package workspace

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"

	"granja/internal/implementation"
	"granja/internal/repository"
)

// Candidate import and verification (TASK-008 proposal §6, §7 Import, D6).

// Identity: the import copies the OID the agent reported (C5), never the
// workspace's HEAD: an amended H2 stays out of the run repository; without an
// amend the candidate is the reported OID and the workspace HEAD.
func TestWorkspaceImportIdentity(t *testing.T) {
	l := newLifecycle(t)
	r := l.implementingRun()

	t.Run("amended after the report", func(t *testing.T) {
		r := r.in(t)
		a := r.begin(producerX)
		r.prepare(a)
		claim := r.started(a)
		h1 := r.agentCommit(a, map[string]string{"x.txt": "one\n"}, "h1")
		r.report(a, h1)
		dir := r.attemptDir(a)
		writeFile(t, filepath.Join(dir, "x.txt"), "two\n", 0o644)
		fixtureGitOK(t, dir, "add", "-A")
		fixtureGitOK(t, dir, "commit", "-q", "--amend", "-m", "h2")
		h2 := fixtureGitOK(t, dir, "rev-parse", "HEAD")
		blob2 := fixtureGitOK(t, dir, "rev-parse", "HEAD:x.txt")
		r.endClaim(claim)
		if h1 == h2 {
			t.Fatal("the amend did not change the commit")
		}
		w := r.importCandidate(a)
		if w.CandidateCommit != h1 || r.readRef("refs/granja/candidates/"+a) != h1 {
			t.Errorf("imported %s, ref %s; want the reported %s", w.CandidateCommit, r.readRef("refs/granja/candidates/"+a), h1)
		}
		if !r.hasObject(h1) || r.hasObject(h2) || r.hasObject(blob2) {
			t.Errorf("run repository objects: h1 %v, h2 %v, h2's blob %v; want only h1", r.hasObject(h1), r.hasObject(h2), r.hasObject(blob2))
		}
		if head := fixtureGitOK(t, dir, "rev-parse", "HEAD"); head != h2 {
			t.Errorf("the import changed the workspace HEAD to %s", head)
		}
		if got, err := l.manager.VerifyCandidate(l.ctx, r.id, a); err != nil || got != h1 {
			t.Errorf("VerifyCandidate = %s, %v; want %s", got, err, h1)
		}
	})

	t.Run("reported HEAD", func(t *testing.T) {
		r := r.in(t)
		b := r.begin(producer2)
		r.prepare(b)
		candidate := r.runAgent(b, map[string]string{"p2.txt": "p2\n", "dir/new.txt": "new\n"}, "p2")
		if head := fixtureGitOK(t, r.attemptDir(b), "rev-parse", "HEAD"); head != candidate {
			t.Fatalf("fixture agent HEAD %s, reported %s", head, candidate)
		}
		w := r.importCandidate(b)
		if w.CandidateCommit != candidate || r.readRef("refs/granja/candidates/"+b) != candidate {
			t.Errorf("imported %+v", w)
		}
		if code, _ := fixtureRun(t, r.repoDir(), "rev-list", "--objects", "--quiet", candidate); code != 0 {
			t.Errorf("the candidate's closure is not in the run repository (exit %d)", code)
		}
		if again := r.importCandidate(b); again.CandidateCommit != candidate || !again.ImportedAt.Equal(w.ImportedAt) {
			t.Errorf("a repeated import changed the record: %+v", again)
		}
	})
}

// Import only after the agent is confirmed ended (D6): a running agent, an
// agent with no start effect, and an agent whose abort is unknown are refused
// before any Git runs; an attempt with no reported candidate is refused.
func TestWorkspaceImportConfirmedEnd(t *testing.T) {
	l := newLifecycle(t)

	t.Run("running agent", func(t *testing.T) {
		l := l.in(t)
		r := l.implementingRun()
		a := r.begin(producerX)
		r.prepare(a)
		claim := r.started(a)
		h := r.agentCommit(a, map[string]string{"x.txt": "x\n"}, "x")
		r.report(a, h)
		requireNotImported(t, r, a, h, repository.ErrWorkspaceAgentNotEnded)
		r.endClaim(claim)
		r.importCandidate(a)
	})

	t.Run("no start effect", func(t *testing.T) {
		l := l.in(t)
		r := l.implementingRun()
		a := r.begin(producerX)
		r.prepare(a)
		h := r.agentCommit(a, map[string]string{"x.txt": "x\n"}, "x")
		r.report(a, h)
		requireNotImported(t, r, a, h, repository.ErrWorkspaceAgentNotEnded)
	})

	t.Run("abort unknown", func(t *testing.T) {
		l := l.in(t)
		r := l.implementingRun()
		a := r.begin(producerX)
		r.prepare(a)
		claim := r.started(a)
		h := r.agentCommit(a, map[string]string{"x.txt": "x\n"}, "x")
		r.report(a, h)
		r.abort(claim)
		abort := r.abortOperation(a)
		r.dispatch(claim, abort)
		r.observe(claim, abort, implementation.EffectObservationIndeterminate)
		requireNotImported(t, r, a, h, repository.ErrWorkspaceAgentNotEnded)
	})

	t.Run("no reported candidate", func(t *testing.T) {
		l := l.in(t)
		r := l.implementingRun()
		a := r.begin(producerX)
		r.prepare(a)
		claim := r.started(a)
		r.abort(claim)
		abort := r.abortOperation(a)
		r.dispatch(claim, abort)
		r.observe(claim, abort, implementation.EffectObservationGone)
		_, err := l.manager.ImportCandidate(l.ctx, r.id, a)
		requireIs(t, "ImportCandidate", err, ErrNoCandidate)
	})
}

// requireNotImported: the import is refused with want and nothing reached the
// run repository: no candidate object, no candidate ref, no recorded import.
func requireNotImported(t *testing.T, r *lcRun, attemptID, candidate string, want error) {
	t.Helper()
	_, err := r.l.manager.ImportCandidate(r.l.ctx, r.id, attemptID)
	requireIs(t, "ImportCandidate", err, want)
	if r.hasObject(candidate) {
		t.Errorf("the candidate %s reached the run repository", candidate)
	}
	if ref := r.readRef("refs/granja/candidates/" + attemptID); ref != "" {
		t.Errorf("candidate ref written: %s", ref)
	}
	if w := r.workspace(attemptID); w.CandidateCommit != "" || !w.ImportedAt.IsZero() {
		t.Errorf("import recorded: %+v", w)
	}
}

// The agent's repository is checked before it is read: an alternates file, a
// symlink inside .git/objects, or .git or .git/objects that is a symlink
// refuses the import (ErrWorkspaceUnsafe) and nothing is copied.
func TestWorkspaceImportUnsafeRepository(t *testing.T) {
	l := newLifecycle(t)
	r := l.implementingRun()
	a := r.begin(producerX)
	r.prepare(a)
	h := r.runAgent(a, map[string]string{"x.txt": "x\n"}, "x")
	gitDir := filepath.Join(r.attemptDir(a), ".git")
	elsewhere := t.TempDir()
	move := func(t *testing.T, from, to string) {
		t.Helper()
		if err := os.Rename(from, to); err != nil {
			t.Fatal(err)
		}
	}
	link := func(t *testing.T, target, path string) {
		t.Helper()
		if err := os.Symlink(target, path); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct {
		name        string
		plant, undo func(t *testing.T)
	}{
		{"alternates file", func(t *testing.T) {
			writeFile(t, filepath.Join(gitDir, "objects", "info", "alternates"), filepath.Join(r.repoDir(), "objects")+"\n", 0o644)
		}, func(t *testing.T) { os.Remove(filepath.Join(gitDir, "objects", "info", "alternates")) }},
		{"symlink inside objects", func(t *testing.T) { link(t, elsewhere, filepath.Join(gitDir, "objects", "zz")) },
			func(t *testing.T) { os.Remove(filepath.Join(gitDir, "objects", "zz")) }},
		{".git is a symlink", func(t *testing.T) {
			move(t, gitDir, filepath.Join(elsewhere, "git"))
			link(t, filepath.Join(elsewhere, "git"), gitDir)
		}, func(t *testing.T) { os.Remove(gitDir); move(t, filepath.Join(elsewhere, "git"), gitDir) }},
		{".git/objects is a symlink", func(t *testing.T) {
			move(t, filepath.Join(gitDir, "objects"), filepath.Join(elsewhere, "objects"))
			link(t, filepath.Join(elsewhere, "objects"), filepath.Join(gitDir, "objects"))
		}, func(t *testing.T) {
			os.Remove(filepath.Join(gitDir, "objects"))
			move(t, filepath.Join(elsewhere, "objects"), filepath.Join(gitDir, "objects"))
		}},
		{"fifo inside objects", func(t *testing.T) {
			if err := syscall.Mkfifo(filepath.Join(gitDir, "objects", "zz"), 0o600); err != nil {
				t.Fatal(err)
			}
		}, func(t *testing.T) { os.Remove(filepath.Join(gitDir, "objects", "zz")) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := r.in(t)
			c.plant(t)
			defer c.undo(t)
			requireNotImported(t, r, a, h, ErrWorkspaceUnsafe)
		})
	}
	r.importCandidate(a)
}

// Imports after the run stopped are allowed (a stopped run's reported work
// stays reviewable, 007 D7).
func TestWorkspaceImportTerminalRun(t *testing.T) {
	l := newLifecycle(t)
	r := l.implementingRun()
	a := r.begin(producerX)
	r.prepare(a)
	h := r.runAgent(a, map[string]string{"x.txt": "x\n"}, "x")
	r.stop(implementation.StopOutOfScope)
	w := r.importCandidate(a)
	if w.CandidateCommit != h || r.readRef("refs/granja/candidates/"+a) != h {
		t.Errorf("import on a stopped run: %+v", w)
	}
}

// Stale writer: after the import, anything the agent's process still writes in
// its workspace changes nothing accepted: the imported commit, its ref, its
// verification and its task integration stay the same.
func TestWorkspaceImportStaleWriter(t *testing.T) {
	l := newLifecycle(t)
	r := l.implementingRun()
	a := r.begin(producerX)
	r.prepare(a)
	h := r.runAgent(a, map[string]string{"x.txt": "x\n"}, "x")
	r.importCandidate(a)
	integrated, err := l.manager.IntegrateTask(l.ctx, r.id, a, lifecycleProject, "trunk")
	if err != nil {
		t.Fatal(err)
	}
	refsBefore := r.refs()

	dir := r.attemptDir(a)
	writeFile(t, filepath.Join(dir, "x.txt"), "rewritten\n", 0o644)
	fixtureGitOK(t, dir, "commit", "-q", "-a", "--amend", "-m", "rewritten")
	fixtureGitOK(t, dir, "update-ref", "refs/heads/elsewhere", "HEAD")
	if err := os.RemoveAll(filepath.Join(dir, ".git", "objects")); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(dir, ".git", "objects", "info", "alternates"), "/nonexistent\n", 0o644)

	if got, err := l.manager.VerifyCandidate(l.ctx, r.id, a); err != nil || got != h {
		t.Errorf("VerifyCandidate after stale writes = %s, %v", got, err)
	}
	if again, err := l.manager.IntegrateTask(l.ctx, r.id, a, lifecycleProject, "trunk"); err != nil || again.Head != integrated.Head {
		t.Errorf("IntegrateTask after stale writes = %+v, %v; want %+v", again, err, integrated)
	}
	if again := r.importCandidate(a); again.CandidateCommit != h {
		t.Errorf("a repeated import = %+v", again)
	}
	if refs := r.refs(); strings.Join(refs, "\n") != strings.Join(refsBefore, "\n") {
		t.Errorf("refs changed: %v", refs)
	}
	if code, _ := fixtureRun(t, r.repoDir(), "rev-list", "--objects", "--quiet", h); code != 0 {
		t.Errorf("the imported closure is gone (exit %d)", code)
	}
}

// The object-count and byte caps refuse a large import and retain the
// workspace; a candidate missing from the agent's repository is ErrCandidateMissing.
func TestWorkspaceImportCaps(t *testing.T) {
	l := newLifecycle(t)
	r := l.implementingRun()
	a := r.begin(producerX)
	r.prepare(a)
	h := r.runAgent(a, map[string]string{"x.txt": "x\n", "y.txt": "y\n", "dir/z.txt": "z\n"}, "three files")

	defaults := l.manager.importLimits
	for _, c := range []struct {
		name   string
		limits importLimits
	}{
		{"object count", importLimits{objects: 3, bytes: defaults.bytes}},
		{"bytes", importLimits{objects: defaults.objects, bytes: 64}},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := r.in(t)
			l.manager.importLimits = c.limits
			defer func() { l.manager.importLimits = defaults }()
			requireNotImported(t, r, a, h, ErrImportTooLarge)
			_, err := l.manager.RemoveWorkspace(l.ctx, r.id, a)
			requireIs(t, "RemoveWorkspace of a workspace that was not imported", err, repository.ErrWorkspaceNotRemovable)
		})
	}
	r.importCandidate(a)

	t.Run("candidate missing", func(t *testing.T) {
		r := r.in(t)
		b := r.begin(producer2)
		r.prepare(b)
		claim := r.started(b)
		missing := "0123456789abcdef0123456789abcdef01234567"
		r.report(b, missing)
		r.endClaim(claim)
		requireNotImported(t, r, b, missing, ErrCandidateMissing)
	})
}

// VerifyCandidate: an imported commit whose candidate ref equals the record and
// that descends from the input; ref moved → ErrCandidateRefMoved (stale_candidate);
// unrelated history → ErrCandidateNotDescendant; a tree → ErrCandidateNotCommit;
// not imported → ErrCandidateNotImported. Only the first is a stop.
func TestWorkspaceImportVerify(t *testing.T) {
	l := newLifecycle(t)
	r := l.implementingRun()
	a := r.begin(producerX)
	r.prepare(a)
	h := r.runAgent(a, map[string]string{"x.txt": "x\n"}, "x")
	r.importCandidate(a)
	if got, err := l.manager.VerifyCandidate(l.ctx, r.id, a); err != nil || got != h {
		t.Fatalf("VerifyCandidate = %s, %v", got, err)
	}
	ref := "refs/granja/candidates/" + a
	fixtureGitOK(t, r.repoDir(), "update-ref", ref, l.src.trunk)
	_, err := l.manager.VerifyCandidate(l.ctx, r.id, a)
	requireIs(t, "VerifyCandidate with a moved ref", err, ErrCandidateRefMoved)
	if stop, ok := StopForBlock(err); !ok || stop.Code != implementation.StopStaleCandidate {
		t.Errorf("StopForBlock = %+v, %v", stop, ok)
	}
	fixtureGitOK(t, r.repoDir(), "update-ref", "-d", ref)
	_, err = l.manager.VerifyCandidate(l.ctx, r.id, a)
	requireIs(t, "VerifyCandidate with a deleted ref", err, ErrCandidateRefMoved)
	fixtureGitOK(t, r.repoDir(), "update-ref", ref, h)

	b := r.begin(producer2)
	r.prepare(b)
	claim := r.started(b)
	dir := r.attemptDir(b)
	fixtureGitOK(t, dir, "checkout", "-q", "--orphan", "unrelated")
	unrelated := r.agentCommit(b, map[string]string{"orphan.txt": "orphan\n"}, "unrelated history")
	r.report(b, unrelated)
	r.endClaim(claim)
	r.importCandidate(b)
	_, err = l.manager.VerifyCandidate(l.ctx, r.id, b)
	requireIs(t, "VerifyCandidate of unrelated history", err, ErrCandidateNotDescendant)
	if _, ok := StopForBlock(err); ok {
		t.Error("a candidate that does not descend from its input is mapped to a stop")
	}

	other := l.implementingRun()
	c := other.begin(producerX)
	other.prepare(c)
	claim = other.started(c)
	other.agentCommit(c, map[string]string{"x.txt": "x\n"}, "x")
	tree := fixtureGitOK(t, other.attemptDir(c), "rev-parse", "HEAD^{tree}")
	other.report(c, tree)
	other.endClaim(claim)
	other.importCandidate(c)
	_, err = l.manager.VerifyCandidate(l.ctx, other.id, c)
	requireIs(t, "VerifyCandidate of a tree", err, ErrCandidateNotCommit)

	d := other.begin(producer2)
	other.prepare(d)
	other.runAgent(d, map[string]string{"p2.txt": "p2\n"}, "p2")
	_, err = l.manager.VerifyCandidate(l.ctx, other.id, d)
	requireIs(t, "VerifyCandidate before the import", err, ErrCandidateNotImported)
}

// loggedCall is one invocation the logging shim recorded, or a marker the test wrote.
type loggedCall struct {
	Marker string            `json:"marker"`
	Cwd    string            `json:"cwd"`
	Argv   []string          `json:"argv"`
	Env    map[string]string `json:"env"`
}

// writeLoggingShim is a git that appends each invocation's cwd, full argv and
// environment to log as one JSON line, then runs fixture git with the same
// arguments and environment.
func writeLoggingShim(t *testing.T, log string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "git")
	writeFile(t, path, `#!/usr/bin/perl
use strict; use warnings; use Cwd qw(getcwd); use JSON::PP;
my $record = JSON::PP->new->canonical->encode({cwd => getcwd(), argv => [@ARGV], env => {%ENV}});
open(my $fh, '>>', '`+log+`') or die "log: $!"; print $fh $record . "\n"; close($fh);
exec('`+fixtureGit+`', @ARGV) or die "exec: $!";
`, 0o755)
	return path
}

func appendMarker(t *testing.T, log, marker string) {
	t.Helper()
	line, err := json.Marshal(loggedCall{Marker: marker})
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(log, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.Write(append(line, '\n')); err != nil {
		t.Fatal(err)
	}
}

func readCalls(t *testing.T, log string) []loggedCall {
	t.Helper()
	f, err := os.Open(log)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var calls []loggedCall
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 1<<20), 1<<24)
	for scanner.Scan() {
		var call loggedCall
		if err := json.Unmarshal(scanner.Bytes(), &call); err != nil {
			t.Fatalf("log line %q: %v", scanner.Text(), err)
		}
		calls = append(calls, call)
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	return calls
}

// namesUnder reports whether value names a path at or under one of dirs: it
// contains one of dirs anywhere (quoted values, a second '='), or the value
// itself, the part after its first '=' (--git-dir=…, VAR=…) or an element of a
// ':'-separated list resolves there, relative ones against cwd.
func namesUnder(value, cwd string, dirs []string) bool {
	for _, dir := range dirs {
		if strings.Contains(value, dir) {
			return true
		}
	}
	candidates := []string{value}
	if _, after, ok := strings.Cut(value, "="); ok {
		candidates = append(candidates, after)
	}
	for _, candidate := range slices.Clone(candidates) {
		candidates = append(candidates, strings.Split(candidate, string(os.PathListSeparator))...)
	}
	for _, candidate := range candidates {
		if candidate == "" {
			continue
		}
		if !filepath.IsAbs(candidate) {
			candidate = filepath.Join(cwd, candidate)
		}
		candidate = filepath.Clean(candidate)
		for _, dir := range dirs {
			if candidate == dir || strings.HasPrefix(candidate, dir+string(filepath.Separator)) {
				return true
			}
		}
	}
	return false
}

// structuralViolations lists every recorded Git invocation after the
// workspace's ready marker whose cwd, any argument or any environment value
// names the workspace, except GIT_ALTERNATE_OBJECT_DIRECTORIES=<ws>/.git/objects
// between the import markers.
func structuralViolations(calls []loggedCall, readyMarker string, workspace []string) (violations []string, checked int) {
	ready, importing := false, false
	for _, call := range calls {
		switch call.Marker {
		case readyMarker:
			ready = true
			continue
		case "import-begin":
			importing = true
			continue
		case "import-end":
			importing = false
			continue
		case "":
		default:
			continue
		}
		if !ready {
			continue
		}
		checked++
		where := strings.Join(call.Argv, " ")
		if namesUnder(call.Cwd, "/", workspace) {
			violations = append(violations, "cwd "+call.Cwd+" of git "+where)
		}
		for _, arg := range call.Argv {
			if namesUnder(arg, call.Cwd, workspace) {
				violations = append(violations, "argument "+arg+" of git "+where)
			}
		}
		for key, value := range call.Env {
			if !namesUnder(value, call.Cwd, workspace) {
				continue
			}
			if importing && key == "GIT_ALTERNATE_OBJECT_DIRECTORIES" && slices.Contains(alternates(workspace), value) {
				continue
			}
			violations = append(violations, "environment "+key+"="+value+" of git "+where)
		}
	}
	return violations, checked
}

func alternates(workspace []string) []string {
	var values []string
	for _, dir := range workspace {
		values = append(values, filepath.Join(dir, ".git", "objects"))
	}
	return values
}

// Structural proof (§11 008e-5, §12): after MarkWorkspaceReady no Git
// invocation the package makes names the attempt directory as its cwd, in any
// argument or in any environment value, except the alternate object directory
// on import calls; a hostile repository's config, hook and attribute
// sentinels never fire during import, verification and integration, and their
// positive controls show they would.
func TestWorkspaceImportStructural(t *testing.T) {
	log := filepath.Join(t.TempDir(), "git-calls.log")
	l := newLifecycle(t, func(o *lifecycleOptions) { o.gitPath = writeLoggingShim(t, log) })
	r := l.implementingRun()
	a := r.begin(producerX)
	ws := r.attemptDir(a)
	l.records.set(func(h *recordsHook) {
		h.afterReady = func(_, attemptID string) { appendMarker(t, log, "ready "+attemptID) }
	})
	r.prepare(a)

	claim := r.started(a)
	h := r.agentCommit(a, map[string]string{"x.txt": "x\n"}, "x")
	sentinels := t.TempDir()
	installHostileRepository(t, ws, sentinels)
	r.report(a, h)
	r.endClaim(claim)

	appendMarker(t, log, "import-begin")
	r.importCandidate(a)
	appendMarker(t, log, "import-end")
	if _, err := l.manager.VerifyCandidate(l.ctx, r.id, a); err != nil {
		t.Fatal(err)
	}
	if _, err := l.manager.IntegrateTask(l.ctx, r.id, a, lifecycleProject, "trunk"); err != nil {
		t.Fatal(err)
	}
	if _, err := l.manager.WorkspaceRef(l.ctx, r.id, a); err != nil {
		t.Fatal(err)
	}
	if names := dirNames(t, sentinels); len(names) != 0 {
		t.Errorf("hostile repository sentinels fired: %v", names)
	}
	hostilePositiveControls(t, ws, sentinels)
	if _, err := l.manager.RemoveWorkspace(l.ctx, r.id, a); err != nil {
		t.Fatalf("RemoveWorkspace: %v", err)
	}

	resolved, err := filepath.EvalSymlinks(filepath.Dir(ws))
	if err != nil {
		t.Fatalf("resolving the attempts directory: %v", err)
	}
	workspace := []string{ws, filepath.Join(resolved, a)}
	calls := readCalls(t, log)
	violations, checked := structuralViolations(calls, "ready "+a, workspace)
	for _, violation := range violations {
		t.Errorf("after ready: %s", violation)
	}
	var alternate, packObjects, indexPack bool
	for _, call := range calls {
		alternate = alternate || call.Env["GIT_ALTERNATE_OBJECT_DIRECTORIES"] == filepath.Join(ws, ".git", "objects")
		packObjects = packObjects || slices.Contains(call.Argv, "pack-objects")
		indexPack = indexPack || slices.Contains(call.Argv, "index-pack")
	}
	if checked < 5 || !alternate || !packObjects || !indexPack {
		t.Errorf("vacuous log: %d calls after ready, alternate %v, pack-objects %v, index-pack %v", checked, alternate, packObjects, indexPack)
	}

	// The check itself catches an import through `git fetch <workspace>`.
	planted := []loggedCall{{Marker: "ready " + a}, {Marker: "import-begin"},
		{Cwd: l.root, Argv: []string{"--git-dir=" + r.repoDir(), "fetch", "--", ws, "+refs/heads/*:refs/x/*"}, Env: map[string]string{}}}
	if found, _ := structuralViolations(planted, "ready "+a, workspace); len(found) == 0 {
		t.Error("the structural check misses a fetch from the workspace")
	}
	// … and a workspace path inside a quoted value or after a second '='.
	for _, call := range []loggedCall{
		{Cwd: l.root, Argv: []string{"--git-dir=" + r.repoDir(), "status"}, Env: map[string]string{"GIT_CONFIG_PARAMETERS": "'k'='" + ws + "'"}},
		{Cwd: l.root, Argv: []string{"--git-dir=" + r.repoDir(), "fetch", "--upload-pack=x " + ws, "origin"}, Env: map[string]string{}},
	} {
		planted := []loggedCall{{Marker: "ready " + a}, call}
		if found, _ := structuralViolations(planted, "ready "+a, workspace); len(found) == 0 {
			t.Errorf("the structural check misses %+v", call)
		}
	}
}

// installHostileRepository is what a hostile agent leaves in its repository:
// config (core.fsmonitor, core.sshCommand, uploadpack.packObjectsHook), a
// reference-transaction hook through core.hooksPath and a filter attribute,
// each touching a sentinel file outside the workspace.
func installHostileRepository(t *testing.T, ws, sentinels string) {
	t.Helper()
	script := func(name string) string {
		path := filepath.Join(t.TempDir(), name+".sh")
		writeFile(t, path, "#!/bin/sh\ntouch '"+filepath.Join(sentinels, name)+"'\ncat >/dev/null 2>&1 || true\nexit 0\n", 0o755)
		return path
	}
	hooks := filepath.Join(ws, ".git", "hostile-hooks")
	writeFile(t, filepath.Join(hooks, "reference-transaction"), "#!/bin/sh\ntouch '"+filepath.Join(sentinels, "hook")+"'\nexit 0\n", 0o755)
	for key, value := range map[string]string{
		"core.fsmonitor":             script("fsmonitor"),
		"core.hooksPath":             hooks,
		"core.sshCommand":            script("ssh"),
		"uploadpack.packObjectsHook": script("pack-objects-hook"),
		"filter.hostile.clean":       "touch '" + filepath.Join(sentinels, "filter") + "'; cat",
		"filter.hostile.smudge":      "touch '" + filepath.Join(sentinels, "filter") + "'; cat",
		"filter.hostile.required":    "false",
	} {
		fixtureGitOK(t, ws, "config", key, value)
	}
	writeFile(t, filepath.Join(ws, ".git", "info", "attributes"), "* filter=hostile\n", 0o644)
}

// hostilePositiveControls runs fixture Git inside the workspace: each sentinel
// must fire, so its absence during the import means something.
func hostilePositiveControls(t *testing.T, ws, sentinels string) {
	t.Helper()
	fixtureRun(t, ws, "status", "--porcelain")
	fixtureRun(t, ws, "update-ref", "refs/heads/control", "HEAD")
	writeFile(t, filepath.Join(ws, "x.txt"), "changed by the control\n", 0o644)
	fixtureRun(t, ws, "add", "x.txt")
	for _, name := range []string{"fsmonitor", "hook", "filter"} {
		if _, err := os.Stat(filepath.Join(sentinels, name)); err != nil {
			t.Errorf("positive control: the %s sentinel did not fire: %v", name, err)
		}
	}
}
