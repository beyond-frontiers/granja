package workspace

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"

	"github.com/google/uuid"

	"granja/internal/implementation"
	"granja/internal/repository"
)

// Attempt workspaces (TASK-008 proposal §2, §7; slice 008e). Expected values
// are derived by hand from the layout rules: <root>/runs/<run_id>/attempts/
// <attempt_id>, ws/v1/<run_id>/<attempt_id>, refs/granja/inputs/<attempt_id>,
// and from fixture git reads of the repositories, never from the code under test.

var errCrash = errors.New("fixture: crash")

// Isolation: two independent tasks with identical titles, one with the task ID
// "../x", get their own standalone working copies named by attempt ID only;
// a file written in one is absent from the other; the dirty source is untouched.
func TestWorkspaceAttemptIsolation(t *testing.T) {
	l := newLifecycle(t)
	sourceBefore := treeDigest(t, l.src.dir)
	statusBefore := fixtureGitOK(t, l.src.dir, "status", "--porcelain")
	r := l.implementingRun()
	a := r.begin(producerX)
	b := r.begin(producer2)
	got := map[string]*repository.Workspace{a: r.prepare(a), b: r.prepare(b)}

	for attempt, task := range map[string]string{a: producerX, b: producer2} {
		w := got[attempt]
		if w.RunID != r.id || w.AttemptID != attempt || w.TaskID != task || w.Ref != "ws/v1/"+r.id+"/"+attempt ||
			w.State != repository.WorkspaceStateReady || len(w.Prerequisites) != 0 || w.InputCommit != l.src.trunk || w.CandidateCommit != "" {
			t.Errorf("workspace of %s: %+v", task, w)
		}
		dir := r.attemptDir(attempt)
		if head := fixtureGitOK(t, dir, "rev-parse", "HEAD"); head != l.src.trunk {
			t.Errorf("%s HEAD = %s, want the base %s", task, head, l.src.trunk)
		}
		if branch := fixtureGitOK(t, dir, "symbolic-ref", "HEAD"); branch != "refs/heads/work" {
			t.Errorf("%s HEAD is on %s", task, branch)
		}
		if remotes := fixtureGitOK(t, dir, "remote"); remotes != "" {
			t.Errorf("%s has remotes %q", task, remotes)
		}
		if status := fixtureGitOK(t, dir, "status", "--porcelain"); status != "" {
			t.Errorf("%s status = %q, want a clean checkout", task, status)
		}
		assertAbsent(t, filepath.Join(dir, ".git", "objects", "info", "alternates"))
		// The checkout is the base commit, not the source's dirty working tree or its HEAD branch.
		if content, err := os.ReadFile(filepath.Join(dir, "a.txt")); err != nil || string(content) != "alpha\n" {
			t.Errorf("%s a.txt = %q, %v", task, content, err)
		}
		assertAbsent(t, filepath.Join(dir, "u.txt"))
		assertAbsent(t, filepath.Join(dir, "f.txt"))
		if ref, err := l.manager.WorkspaceRef(l.ctx, r.id, attempt); err != nil || ref != w.Ref {
			t.Errorf("WorkspaceRef(%s) = %q, %v", task, ref, err)
		}
		if resolved, err := l.manager.Resolve(l.ctx, w.Ref); err != nil || resolved != dir {
			t.Errorf("Resolve(%s) = %q, %v; want %s", w.Ref, resolved, err, dir)
		}
	}

	want := []string{a, b}
	slices.Sort(want)
	if names := attemptsEntries(t, r); !slices.Equal(names, want) {
		t.Errorf("attempts directory holds %v, want %v", names, want)
	}
	if names := dirNames(t, filepath.Join(l.root, "runs", r.id)); strings.Join(names, ",") != "attempts,repo.git" {
		t.Errorf("run directory holds %v, want attempts and repo.git only", names)
	}
	if names := dirNames(t, l.root); strings.Join(names, ",") != "git-home,runs" {
		t.Errorf("root holds %v", names)
	}
	wantRefs := []string{"refs/granja/base " + l.src.trunk, "refs/granja/inputs/" + a + " " + l.src.trunk,
		"refs/granja/inputs/" + b + " " + l.src.trunk}
	slices.Sort(wantRefs)
	if refs := r.refs(); !slices.Equal(refs, wantRefs) {
		t.Errorf("run repository refs = %v, want %v", refs, wantRefs)
	}

	writeFile(t, filepath.Join(r.attemptDir(a), "only-in-a.txt"), "a\n", 0o644)
	assertAbsent(t, filepath.Join(r.attemptDir(b), "only-in-a.txt"))
	if status := fixtureGitOK(t, l.src.dir, "status", "--porcelain"); status != statusBefore {
		t.Errorf("source status = %q, want %q", status, statusBefore)
	}
	assertSameDigest(t, "source repository", sourceBefore, treeDigest(t, l.src.dir))
}

// Run and attempt IDs are canonical lowercase UUIDs before anything is read or created.
func TestWorkspaceAttemptIdentifiers(t *testing.T) {
	l := newLifecycle(t)
	r := l.implementingRun()
	a := r.begin(producerX)
	before := treeDigest(t, l.root)
	for _, attempt := range []string{"", "../x", strings.ToUpper(a), a + "/x", "not-a-uuid"} {
		if _, err := l.manager.PrepareAttempt(l.ctx, r.id, attempt, lifecycleProject, "trunk"); !errors.Is(err, ErrInvalidAttemptID) {
			t.Errorf("PrepareAttempt(%q) = %v, want ErrInvalidAttemptID", attempt, err)
		}
		if _, err := l.manager.ImportCandidate(l.ctx, r.id, attempt); !errors.Is(err, ErrInvalidAttemptID) {
			t.Errorf("ImportCandidate(%q) = %v", attempt, err)
		}
		if _, err := l.manager.RemoveWorkspace(l.ctx, r.id, attempt); !errors.Is(err, ErrInvalidAttemptID) {
			t.Errorf("RemoveWorkspace(%q) = %v", attempt, err)
		}
		if _, err := l.manager.VerifyCandidate(l.ctx, r.id, attempt); !errors.Is(err, ErrInvalidAttemptID) {
			t.Errorf("VerifyCandidate(%q) = %v", attempt, err)
		}
		if _, err := l.manager.IntegrateTask(l.ctx, r.id, attempt, lifecycleProject, "trunk"); !errors.Is(err, ErrInvalidAttemptID) {
			t.Errorf("IntegrateTask(%q) = %v", attempt, err)
		}
	}
	for _, run := range []string{"", "../x", strings.ToUpper(r.id)} {
		if _, err := l.manager.PrepareAttempt(l.ctx, run, a, lifecycleProject, "trunk"); !errors.Is(err, ErrInvalidRunID) {
			t.Errorf("PrepareAttempt(run %q) = %v, want ErrInvalidRunID", run, err)
		}
		if _, err := l.manager.IntegrateRun(l.ctx, run, lifecycleProject, "trunk"); !errors.Is(err, ErrInvalidRunID) {
			t.Errorf("IntegrateRun(run %q) = %v, want ErrInvalidRunID", run, err)
		}
	}
	r.requireNoRow(a)
	assertSameDigest(t, "root", before, treeDigest(t, l.root))
}

// A root whose path holds the path-list separator is refused: GIT_CEILING_DIRECTORIES
// and GIT_ALTERNATE_OBJECT_DIRECTORIES are path lists and would split it.
func TestWorkspaceAttemptRootSeparator(t *testing.T) {
	root := filepath.Join(t.TempDir(), "a"+string(os.PathListSeparator)+"b")
	if err := os.Mkdir(root, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := New(Options{Root: root, Sources: fixtureSources{}}); err == nil {
		t.Fatal("New accepted a root holding the path-list separator")
	}
	if names := dirNames(t, root); len(names) != 0 {
		t.Errorf("refused root holds %v", names)
	}
}

// Edge: anything at the final path before the intent (a file, a symlink, an
// empty or a non-empty directory) is ErrWorkspacePathExists with no row, no
// ref and no partial left, and the path is not deleted, replaced or modified;
// once the path is cleared the same attempt prepares normally.
func TestWorkspaceAttemptPathExists(t *testing.T) {
	l := newLifecycle(t)
	outside := t.TempDir()
	writeFile(t, filepath.Join(outside, "keep.txt"), "outside\n", 0o644)
	outsideBefore := treeDigest(t, outside)
	for _, c := range []struct {
		name  string
		plant func(t *testing.T, target string)
	}{
		{"file", func(t *testing.T, target string) { writeFile(t, target, "a file\n", 0o644) }},
		{"symlink", func(t *testing.T, target string) {
			if err := os.Symlink(outside, target); err != nil {
				t.Fatal(err)
			}
		}},
		{"empty directory", func(t *testing.T, target string) {
			if err := os.Mkdir(target, 0o700); err != nil {
				t.Fatal(err)
			}
		}},
		{"non-empty directory", func(t *testing.T, target string) {
			writeFile(t, filepath.Join(target, "inside.txt"), "inside\n", 0o644)
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			l := l.in(t)
			r := l.implementingRun()
			a := r.begin(producerX)
			target := r.attemptDir(a)
			attempts := filepath.Dir(target)
			if err := os.Mkdir(attempts, 0o700); err != nil {
				t.Fatal(err)
			}
			refsBefore := r.refs()
			c.plant(t, target)
			before := treeDigest(t, attempts)
			_, err := l.manager.PrepareAttempt(l.ctx, r.id, a, lifecycleProject, "trunk")
			requireIs(t, "PrepareAttempt", err, ErrWorkspacePathExists)
			r.requireNoRow(a)
			if refs := r.refs(); !slices.Equal(refs, refsBefore) {
				t.Errorf("refs = %v, want %v", refs, refsBefore)
			}
			assertSameDigest(t, "attempts directory", before, treeDigest(t, attempts))
			assertSameDigest(t, "symlink target", outsideBefore, treeDigest(t, outside))
			if err := os.RemoveAll(target); err != nil {
				t.Fatal(err)
			}
			r.prepare(a)
		})
	}

	// The attempts path checked at step 2 (absent) is a file when the build
	// creates it: the workspace is not verified; the run repository is not at fault.
	t.Run("attempts path not a directory at the build", func(t *testing.T) {
		l := l.in(t)
		r := l.implementingRun()
		a := r.begin(producerX)
		attempts := filepath.Dir(r.attemptDir(a))
		l.records.set(func(h *recordsHook) {
			h.beforeCall = func(method string) {
				if method == "BeginWorkspace" {
					writeFile(t, attempts, "a file\n", 0o644)
				}
			}
		})
		_, err := l.manager.PrepareAttempt(l.ctx, r.id, a, lifecycleProject, "trunk")
		l.records.set(func(h *recordsHook) { h.beforeCall = nil })
		requireIs(t, "PrepareAttempt", err, ErrWorkspaceUnverified)
		if errors.Is(err, ErrRunRepositoryInvalid) {
			t.Errorf("PrepareAttempt = %v; the run repository is not at fault", err)
		}
		if content, err := os.ReadFile(attempts); err != nil || string(content) != "a file\n" {
			t.Errorf("attempts path = %q, %v; want the file left as it was", content, err)
		}
	})
}

// Retry and crash recovery of a preparing row (proposal §7): a final directory
// is never deleted; a verified one is marked ready; anything else is left
// untouched; a crash before the rename is rebuilt from the recorded input, past
// an existing input ref, after removing only this attempt's partial siblings;
// the step-4 guard and CheckBase are re-read first.
func TestWorkspaceAttemptRecovery(t *testing.T) {
	l := newLifecycle(t)

	t.Run("crash after the rename", func(t *testing.T) {
		l := l.in(t)
		r := l.implementingRun()
		a := r.begin(producerX)
		l.records.set(func(h *recordsHook) { h.failReady = errCrash })
		if _, err := l.manager.PrepareAttempt(l.ctx, r.id, a, lifecycleProject, "trunk"); !errors.Is(err, errCrash) {
			t.Fatalf("PrepareAttempt = %v, want the crash", err)
		}
		if state := r.workspace(a).State; state != repository.WorkspaceStatePreparing {
			t.Fatalf("row is %s", state)
		}
		dir := r.attemptDir(a)
		writeFile(t, filepath.Join(dir, "untracked-marker.txt"), "kept\n", 0o644)
		before := treeDigest(t, dir)
		r.prepare(a)
		assertSameDigest(t, "final directory", before, treeDigest(t, dir))
	})

	t.Run("crash before the rename", func(t *testing.T) {
		l := l.in(t)
		r := l.implementingRun()
		a := r.begin(producerX)
		l.shim.failOnce(t, " reset ")
		if _, err := l.manager.PrepareAttempt(l.ctx, r.id, a, lifecycleProject, "trunk"); err == nil {
			t.Fatal("PrepareAttempt succeeded through a failing checkout")
		}
		if state := r.workspace(a).State; state != repository.WorkspaceStatePreparing {
			t.Fatalf("row is %s", state)
		}
		if ref := r.readRef("refs/granja/inputs/" + a); ref != l.src.trunk {
			t.Fatalf("input ref = %q, want %s written before the build", ref, l.src.trunk)
		}
		assertAbsent(t, r.attemptDir(a))
		other := uuid.NewString()
		attempts := filepath.Join(l.root, "runs", r.id, "attempts")
		writeFile(t, filepath.Join(attempts, a+".partial-left", "junk"), "left\n", 0o644)
		writeFile(t, filepath.Join(attempts, other+".partial-keep", "junk"), "other\n", 0o644)
		w := r.prepare(a)
		if w.InputCommit != l.src.trunk || fixtureGitOK(t, r.attemptDir(a), "rev-parse", "HEAD") != l.src.trunk {
			t.Errorf("recovered workspace %+v", w)
		}
		want := []string{a, other + ".partial-keep"}
		slices.Sort(want)
		if names := attemptsEntries(t, r); !slices.Equal(names, want) {
			t.Errorf("attempts directory holds %v, want %v", names, want)
		}
	})

	t.Run("final path not a verified directory", func(t *testing.T) {
		l := l.in(t)
		r := l.implementingRun()
		a := r.begin(producerX)
		l.shim.failOnce(t, " reset ")
		if _, err := l.manager.PrepareAttempt(l.ctx, r.id, a, lifecycleProject, "trunk"); err == nil {
			t.Fatal("PrepareAttempt succeeded through a failing checkout")
		}
		target := r.attemptDir(a)
		attempts := filepath.Dir(target)
		for _, obstacle := range unverifiedObstacles(t) {
			t.Run(obstacle.name, func(t *testing.T) {
				r := r.in(t)
				obstacle.plant(t, target)
				before := treeDigest(t, attempts)
				_, err := l.manager.PrepareAttempt(l.ctx, r.id, a, lifecycleProject, "trunk")
				requireIs(t, "PrepareAttempt", err, ErrWorkspaceUnverified)
				assertSameDigest(t, "attempts directory", before, treeDigest(t, attempts))
				if state := r.workspace(a).State; state != repository.WorkspaceStatePreparing {
					t.Errorf("row is %s, want preparing", state)
				}
				if err := os.RemoveAll(target); err != nil {
					t.Fatal(err)
				}
			})
		}
		r.prepare(a)
	})

	t.Run("run stopped before recovery", func(t *testing.T) {
		l := l.in(t)
		r := l.implementingRun()
		a := r.begin(producerX)
		l.shim.failOnce(t, " reset ")
		if _, err := l.manager.PrepareAttempt(l.ctx, r.id, a, lifecycleProject, "trunk"); err == nil {
			t.Fatal("PrepareAttempt succeeded through a failing checkout")
		}
		r.stop(implementation.StopOutOfScope)
		_, err := l.manager.PrepareAttempt(l.ctx, r.id, a, lifecycleProject, "trunk")
		requireIs(t, "PrepareAttempt", err, repository.ErrWorkspaceRunNotImplementing)
		if names := attemptsEntries(t, r); len(names) != 0 {
			t.Errorf("recovery for a stopped run built %v", names)
		}
	})

	t.Run("attempt replaced before recovery", func(t *testing.T) {
		l := l.in(t)
		r := l.implementingRun()
		a := r.begin(producerX)
		l.shim.failOnce(t, " reset ")
		if _, err := l.manager.PrepareAttempt(l.ctx, r.id, a, lifecycleProject, "trunk"); err == nil {
			t.Fatal("PrepareAttempt succeeded through a failing checkout")
		}
		r.failAttempt(a)
		_, err := l.manager.PrepareAttempt(l.ctx, r.id, a, lifecycleProject, "trunk")
		requireIs(t, "PrepareAttempt", err, repository.ErrAttemptNotActive)
		if names := attemptsEntries(t, r); len(names) != 0 {
			t.Errorf("recovery for a replaced attempt built %v", names)
		}
	})

	t.Run("base moved before recovery", func(t *testing.T) {
		l := l.in(t)
		r := l.implementingRun()
		a := r.begin(producerX)
		l.shim.failOnce(t, " reset ")
		if _, err := l.manager.PrepareAttempt(l.ctx, r.id, a, lifecycleProject, "trunk"); err == nil {
			t.Fatal("PrepareAttempt succeeded through a failing checkout")
		}
		restore := moveTrunk(t, l)
		defer restore()
		_, err := l.manager.PrepareAttempt(l.ctx, r.id, a, lifecycleProject, "trunk")
		requireIs(t, "PrepareAttempt", err, ErrBaseMoved)
		if names := attemptsEntries(t, r); len(names) != 0 {
			t.Errorf("recovery after a base move built %v", names)
		}
	})
}

// moveTrunk advances the source's trunk and returns the function that moves it back.
func moveTrunk(t *testing.T, l *lifecycle) func() {
	t.Helper()
	moved := advanceBranch(t, l.src.dir, "trunk")
	return func() { fixtureGitOK(t, l.src.dir, "update-ref", "refs/heads/trunk", l.src.trunk, moved) }
}

type obstacle struct {
	name  string
	plant func(t *testing.T, target string)
}

// unverifiedObstacles are final paths a preparing row cannot vouch for: a
// file, a symlink to a directory outside, and a Git directory whose HEAD tree
// is not the input's.
func unverifiedObstacles(t *testing.T) []obstacle {
	outside := t.TempDir()
	writeFile(t, filepath.Join(outside, "keep.txt"), "outside\n", 0o644)
	return []obstacle{
		{"file", func(t *testing.T, target string) { writeFile(t, target, "a file\n", 0o644) }},
		{"symlink", func(t *testing.T, target string) {
			if err := os.Symlink(outside, target); err != nil {
				t.Fatal(err)
			}
		}},
		{"directory with another HEAD tree", func(t *testing.T, target string) {
			fixtureGitOK(t, filepath.Dir(target), "init", "-q", "-b", "work", target)
			writeFile(t, filepath.Join(target, "other.txt"), "other\n", 0o644)
			fixtureGitOK(t, target, "add", "-A")
			fixtureGitOK(t, target, "commit", "-q", "-m", "not the input")
		}},
	}
}

// Base moved on the main path: no row, no ref, no directory; it maps to base_moved.
func TestWorkspaceAttemptBaseMoved(t *testing.T) {
	l := newLifecycle(t)
	r := l.implementingRun()
	a := r.begin(producerX)
	refsBefore := r.refs()
	restore := moveTrunk(t, l)
	defer restore()
	_, err := l.manager.PrepareAttempt(l.ctx, r.id, a, lifecycleProject, "trunk")
	requireIs(t, "PrepareAttempt", err, ErrBaseMoved)
	if stop, ok := StopForBlock(err); !ok || stop.Code != implementation.StopBaseMoved || stop.Event != implementation.RunEventBlock {
		t.Errorf("StopForBlock = %+v, %v", stop, ok)
	}
	r.requireNoRow(a)
	if refs := r.refs(); !slices.Equal(refs, refsBefore) {
		t.Errorf("refs = %v, want %v", refs, refsBefore)
	}
	if names := attemptsEntries(t, r); len(names) != 0 {
		t.Errorf("attempts directory holds %v", names)
	}
}

// Prerequisite order: the consumer's input integrates its direct dependencies'
// accepted heads in plan order; each accepted head is an ancestor of the
// input, and a later, unaccepted commit of a producer is not.
func TestWorkspaceAttemptPrerequisites(t *testing.T) {
	l := newLifecycle(t)
	r := l.implementingRun()
	ax, hx := r.produce(producerX, map[string]string{"x.txt": "x\n"})
	a2, h2 := r.produce(producer2, map[string]string{"p2.txt": "p2\n"})
	unaccepted := r.agentCommit(ax, map[string]string{"x-later.txt": "unaccepted\n"}, "later, unaccepted")
	fixtureGitOK(t, r.repoDir(), "fetch", "-q", "--no-tags", r.attemptDir(ax), "+refs/heads/work:refs/fixture/x-later")

	q := r.begin(consumerQ)
	w := r.prepare(q)
	wantPrerequisites := []repository.WorkspacePrerequisite{{TaskID: producerX, AttemptID: ax, Head: hx}, {TaskID: producer2, AttemptID: a2, Head: h2}}
	if !slices.Equal(w.Prerequisites, wantPrerequisites) {
		t.Errorf("prerequisites = %+v, want %+v (plan order)", w.Prerequisites, wantPrerequisites)
	}
	input := w.InputCommit
	if parents := fixtureGitOK(t, r.repoDir(), "rev-parse", input+"^1", input+"^2"); parents != hx+"\n"+h2 {
		t.Errorf("input %s parents = %q, want %s then %s", input, parents, hx, h2)
	}
	dir := r.attemptDir(q)
	if head := fixtureGitOK(t, dir, "rev-parse", "HEAD"); head != input {
		t.Errorf("consumer HEAD = %s, want the input %s", head, input)
	}
	for _, c := range []struct {
		commit string
		want   int
	}{{hx, 0}, {h2, 0}, {unaccepted, 1}} {
		if code, _ := fixtureRun(t, r.repoDir(), "merge-base", "--is-ancestor", c.commit, input); code != c.want {
			t.Errorf("merge-base --is-ancestor %s %s = %d, want %d", c.commit, input, code, c.want)
		}
	}
	for name, want := range map[string]bool{"x.txt": true, "p2.txt": true, "x-later.txt": false} {
		if _, err := os.Lstat(filepath.Join(dir, name)); (err == nil) != want {
			t.Errorf("consumer workspace has %s: %v, want %v", name, err == nil, want)
		}
	}
	if ref := r.readRef("refs/granja/inputs/" + q); ref != input {
		t.Errorf("input ref = %s, want %s", ref, input)
	}
}

// Conflicting producers: the consumer gets a typed conflict naming the tasks,
// mapped to integration_conflict without the conflicted paths; no row, no ref,
// no directory, no merge state.
func TestWorkspaceAttemptConflict(t *testing.T) {
	l := newLifecycle(t)
	r := l.implementingRun()
	r.produce(producerX, map[string]string{"a.txt": "alpha from x\n"})
	r.produce(producer2, map[string]string{"a.txt": "alpha from p2\n"})
	q := r.begin(consumerQ)
	refsBefore := r.refs()
	_, err := l.manager.PrepareAttempt(l.ctx, r.id, q, lifecycleProject, "trunk")
	var conflict *TaskConflictError
	if !errors.As(err, &conflict) {
		t.Fatalf("PrepareAttempt = %v, want a *TaskConflictError", err)
	}
	if conflict.TaskID != consumerQ || conflict.ConflictingTaskID != producer2 || !slices.Equal(conflict.EarlierTaskIDs, []string{producerX}) {
		t.Errorf("conflict = %+v", conflict)
	}
	var paths *IntegrationConflictError
	if !errors.As(err, &paths) || !slices.Equal(paths.Paths, []string{"a.txt"}) {
		t.Errorf("conflict paths = %+v", paths)
	}
	stop, ok := StopForBlock(err)
	if !ok || stop.Event != implementation.RunEventBlock || stop.Code != implementation.StopIntegrationConflict {
		t.Fatalf("StopForBlock = %+v, %v", stop, ok)
	}
	for _, name := range []string{`"Q"`, `"P2"`, `"../x"`} {
		if !strings.Contains(stop.Message, name) {
			t.Errorf("stop message %q does not name %s", stop.Message, name)
		}
	}
	if strings.Contains(stop.Message, "a.txt") || strings.Contains(stop.Message, err.Error()) {
		t.Errorf("stop message %q carries the conflicted paths or the error text", stop.Message)
	}
	r.requireNoRow(q)
	if refs := r.refs(); !slices.Equal(refs, refsBefore) {
		t.Errorf("refs = %v, want %v", refs, refsBefore)
	}
	assertAbsent(t, r.attemptDir(q))
	assertAbsent(t, filepath.Join(r.repoDir(), "MERGE_HEAD"))
}

// A successor attempt (after C6) gets its own new directory from the same input
// (Q4); the predecessor's directory is left as it is.
func TestWorkspaceAttemptSuccessor(t *testing.T) {
	l := newLifecycle(t)
	r := l.implementingRun()
	first := r.begin(producerX)
	w1 := r.prepare(first)
	writeFile(t, filepath.Join(r.attemptDir(first), "partial-work.txt"), "unreported\n", 0o644)
	before := treeDigest(t, r.attemptDir(first))
	second := r.failAttempt(first)
	r.invoke(second)
	w2 := r.prepare(second)
	if second == first || w2.InputCommit != w1.InputCommit || w2.Ref != "ws/v1/"+r.id+"/"+second {
		t.Errorf("successor workspace %+v, predecessor %+v", w2, w1)
	}
	assertAbsent(t, filepath.Join(r.attemptDir(second), "partial-work.txt"))
	assertSameDigest(t, "predecessor directory", before, treeDigest(t, r.attemptDir(first)))
	want := []string{first, second}
	slices.Sort(want)
	if names := attemptsEntries(t, r); !slices.Equal(names, want) {
		t.Errorf("attempts directory holds %v, want %v", names, want)
	}
}

// The workspace's objects are copies: no object file is a hard link (D9 §9:
// "copied, never hardlinked from the run repository").
func TestWorkspaceAttemptNoHardlinks(t *testing.T) {
	l := newLifecycle(t)
	r := l.implementingRun()
	a := r.begin(producerX)
	r.prepare(a)
	repoInodes := map[uint64]bool{}
	walkFiles(t, filepath.Join(r.repoDir(), "objects"), func(path string, stat *syscall.Stat_t) { repoInodes[stat.Ino] = true })
	files := 0
	walkFiles(t, filepath.Join(r.attemptDir(a), ".git", "objects"), func(path string, stat *syscall.Stat_t) {
		files++
		if stat.Nlink != 1 || repoInodes[stat.Ino] {
			t.Errorf("%s has %d links (shared with the run repository: %v)", path, stat.Nlink, repoInodes[stat.Ino])
		}
	})
	if files == 0 {
		t.Fatal("the workspace has no object files")
	}
}

func walkFiles(t *testing.T, root string, visit func(path string, stat *syscall.Stat_t)) {
	t.Helper()
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err != nil || !entry.Type().IsRegular() {
			return err
		}
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		visit(path, info.Sys().(*syscall.Stat_t))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// WorkspaceRef is LaunchSource's read: the ref only for a ready row,
// ErrWorkspaceNotReady while absent, preparing or removed, ErrNoWorkspace for an
// invocation that is not one of the run's implementer attempts; it creates
// nothing. Resolve refuses a preparing or removed row the same way.
func TestWorkspaceAttemptWorkspaceRef(t *testing.T) {
	l := newLifecycle(t)
	r := l.planningRun()
	planning := uuid.NewString()
	r.reload()
	control, _, err := l.control.BeginInvocation(l.ctx, r.id, r.version, repository.InvocationRequest{ID: planning, Kind: repository.InvocationPlanning})
	r.accept(control, err, "begin planning invocation")
	r.acceptPlanning()
	a := r.begin(producerX)
	other := l.implementingRun()
	otherAttempt := other.begin(producerX)
	other.prepare(otherAttempt)

	_, err = l.manager.WorkspaceRef(l.ctx, r.id, a)
	requireIs(t, "WorkspaceRef before preparation", err, ErrWorkspaceNotReady)
	l.records.set(func(h *recordsHook) { h.failReady = errCrash })
	if _, err := l.manager.PrepareAttempt(l.ctx, r.id, a, lifecycleProject, "trunk"); !errors.Is(err, errCrash) {
		t.Fatalf("PrepareAttempt = %v", err)
	}
	_, err = l.manager.WorkspaceRef(l.ctx, r.id, a)
	requireIs(t, "WorkspaceRef while preparing", err, ErrWorkspaceNotReady)
	_, err = l.manager.Resolve(l.ctx, "ws/v1/"+r.id+"/"+a)
	requireIs(t, "Resolve while preparing", err, ErrWorkspaceNotReady)
	r.prepare(a)

	before := treeDigest(t, l.root)
	refsBefore := r.refs()
	for range 3 {
		if ref, err := l.manager.WorkspaceRef(l.ctx, r.id, a); err != nil || ref != "ws/v1/"+r.id+"/"+a {
			t.Errorf("WorkspaceRef = %q, %v", ref, err)
		}
	}
	tester := uuid.NewString()
	l.records.set(func(h *recordsHook) { h.roleError = map[string]error{tester: repository.ErrAttemptRole} })
	for name, invocation := range map[string]string{"planning invocation": planning, "unknown ID": uuid.NewString(),
		"another run's attempt": otherAttempt, "evaluation (not an implementer attempt)": tester} {
		_, err := l.manager.WorkspaceRef(l.ctx, r.id, invocation)
		requireIs(t, "WorkspaceRef of a "+name, err, ErrNoWorkspace)
	}
	assertSameDigest(t, "root after reads", before, treeDigest(t, l.root))
	if refs := r.refs(); !slices.Equal(refs, refsBefore) {
		t.Errorf("refs = %v, want %v", refs, refsBefore)
	}

	r.failAttempt(a)
	if _, err := l.manager.RemoveWorkspace(l.ctx, r.id, a); err != nil {
		t.Fatalf("RemoveWorkspace: %v", err)
	}
	_, err = l.manager.WorkspaceRef(l.ctx, r.id, a)
	requireIs(t, "WorkspaceRef after removal", err, ErrWorkspaceNotReady)
	_, err = l.manager.Resolve(l.ctx, "ws/v1/"+r.id+"/"+a)
	requireIs(t, "Resolve after removal", err, ErrWorkspaceNotReady)
}

// Resolve maps a ready workspace's ref to its directory; it accepts only
// "ws/v1/<run UUID>/<attempt UUID>" and checks the row and the directory.
func TestWorkspaceAttemptResolve(t *testing.T) {
	l := newLifecycle(t)
	r := l.implementingRun()
	a := r.begin(producerX)
	w := r.prepare(a)
	if dir, err := l.manager.Resolve(l.ctx, w.Ref); err != nil || dir != r.attemptDir(a) {
		t.Errorf("Resolve = %q, %v", dir, err)
	}
	for _, ref := range []string{"", "ws/v1/" + r.id, "ws/v1/" + r.id + "/" + a + "/", "ws/v2/" + r.id + "/" + a,
		"ws/v1/" + strings.ToUpper(r.id) + "/" + a, "ws/v1/" + r.id + "/" + strings.ToUpper(a), "ws/v1/" + r.id + "/../" + a,
		"ws/v1/" + r.id + "/" + a + "/x", "ws/v1/../" + a, "/ws/v1/" + r.id + "/" + a, "ws/v1/" + r.id + "/" + producerX} {
		_, err := l.manager.Resolve(l.ctx, ref)
		requireIs(t, "Resolve("+ref+")", err, ErrInvalidWorkspaceRef)
	}
	b := r.begin(producer2)
	_, err := l.manager.Resolve(l.ctx, "ws/v1/"+r.id+"/"+b)
	requireIs(t, "Resolve of an attempt without a workspace", err, ErrWorkspaceNotReady)

	moved := filepath.Join(t.TempDir(), "moved")
	if err := os.Rename(r.attemptDir(a), moved); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(moved, r.attemptDir(a)); err != nil {
		t.Fatal(err)
	}
	_, err = l.manager.Resolve(l.ctx, w.Ref)
	requireIs(t, "Resolve of a swapped symlink", err, ErrWorkspaceUnverified)
}

// StopForBlock maps exactly the typed errors of D5 and §17.3 to block stops and
// nothing else.
func TestWorkspaceAttemptStopForBlock(t *testing.T) {
	conflict := &TaskConflictError{TaskID: "Q", ConflictingTaskID: "P2", EarlierTaskIDs: []string{"../x", "P1"},
		Conflict: &IntegrationConflictError{Left: "l", Right: "r", Paths: []string{"secret/path.txt"}}}
	for _, c := range []struct {
		name string
		err  error
		code implementation.StopCode
	}{
		{"base moved", errors.Join(errors.New("context"), ErrBaseMoved), implementation.StopBaseMoved},
		{"wrapped base moved", wrapf(ErrBaseMoved), implementation.StopBaseMoved},
		{"source not canonical", wrapf(ErrSourceNotCanonical), implementation.StopCheckUnavailable},
		{"source not regular", wrapf(ErrSourceNotRegular), implementation.StopCheckUnavailable},
		{"source missing", wrapf(ErrSourceMissing), implementation.StopCheckUnavailable},
		{"source too large", wrapf(ErrSourceTooLarge), implementation.StopCheckUnavailable},
		{"producer not accepted", wrapf(ErrProducerNotAccepted), implementation.StopCheckUnavailable},
		{"candidate ref moved", wrapf(ErrCandidateRefMoved), implementation.StopStaleCandidate},
		{"task conflict", wrapf(conflict), implementation.StopIntegrationConflict},
	} {
		t.Run(c.name, func(t *testing.T) {
			stop, ok := StopForBlock(c.err)
			if !ok || stop.Event != implementation.RunEventBlock || stop.Code != c.code || strings.TrimSpace(stop.Message) == "" ||
				stop.TaskID != "" || stop.AttemptID != "" {
				t.Fatalf("StopForBlock = %+v, %v; want block/%s with a message", stop, ok, c.code)
			}
			if _, _, err := implementation.StopRun(implementation.RunPosition{State: implementation.RunStateRunning,
				Phase: implementation.RunPhaseImplementing}, stop.Event, stop.Code); err != nil {
				t.Errorf("the stop is not a legal stop: %v", err)
			}
			if strings.Contains(stop.Message, c.err.Error()) || strings.Contains(stop.Message, "secret/path.txt") {
				t.Errorf("message %q carries the error text", stop.Message)
			}
		})
	}
	t.Run("conflict message names the tasks", func(t *testing.T) {
		stop, _ := StopForBlock(conflict)
		for _, name := range []string{`"Q"`, `"P2"`, `"../x"`, `"P1"`} {
			if !strings.Contains(stop.Message, name) {
				t.Errorf("message %q does not name %s", stop.Message, name)
			}
		}
	})
	for _, c := range []struct {
		name string
		err  error
	}{
		{"nil", nil}, {"plain error", errors.New("git exploded")}, {"unknown commit", wrapf(ErrUnknownCommit)},
		{"run repository invalid", wrapf(ErrRunRepositoryInvalid)}, {"git output limit", wrapf(ErrGitOutputLimit)},
		{"candidate missing", wrapf(ErrCandidateMissing)}, {"candidate not descendant", wrapf(ErrCandidateNotDescendant)},
		{"candidate not a commit", wrapf(ErrCandidateNotCommit)}, {"candidate not imported", wrapf(ErrCandidateNotImported)},
		{"bare integration conflict without task IDs", &IntegrationConflictError{Left: "l", Right: "r"}},
		{"context deadline", context.DeadlineExceeded},
	} {
		t.Run("not a stop: "+c.name, func(t *testing.T) {
			if stop, ok := StopForBlock(c.err); ok || stop != (repository.RunStopRequest{}) {
				t.Errorf("StopForBlock = %+v, %v; want no stop", stop, ok)
			}
		})
	}
}

func wrapf(err error) error { return errors.Join(errors.New("while preparing"), err) }

// Plant 20: every Granja ref is create-only. A repeated write with the same
// value is accepted (the recovery tests); another value is ErrRefConflict and
// nothing moves.
func TestWorkspaceAttemptRefs(t *testing.T) {
	l := newLifecycle(t)
	r := l.implementingRun()
	foreign := fixtureGitOK(t, r.repoDir(), "commit-tree", l.src.trunk+"^{tree}", "-m", "foreign")

	t.Run("input ref", func(t *testing.T) {
		r := r.in(t)
		a := r.begin(producerX)
		fixtureGitOK(t, r.repoDir(), "update-ref", "refs/granja/inputs/"+a, foreign)
		_, err := l.manager.PrepareAttempt(l.ctx, r.id, a, lifecycleProject, "trunk")
		requireIs(t, "PrepareAttempt", err, ErrRefConflict)
		if ref := r.readRef("refs/granja/inputs/" + a); ref != foreign {
			t.Errorf("input ref = %s, want it left at %s", ref, foreign)
		}
		if names := attemptsEntries(t, r); len(names) != 0 {
			t.Errorf("attempts directory holds %v", names)
		}
	})

	t.Run("candidate ref", func(t *testing.T) {
		r := r.in(t)
		b := r.begin(producer2)
		r.prepare(b)
		r.runAgent(b, map[string]string{"p2.txt": "p2\n"}, "p2")
		fixtureGitOK(t, r.repoDir(), "update-ref", "refs/granja/candidates/"+b, foreign)
		_, err := l.manager.ImportCandidate(l.ctx, r.id, b)
		requireIs(t, "ImportCandidate", err, ErrRefConflict)
		if ref := r.readRef("refs/granja/candidates/" + b); ref != foreign {
			t.Errorf("candidate ref = %s, want it left at %s", ref, foreign)
		}
		if w := r.workspace(b); w.CandidateCommit != "" {
			t.Errorf("import recorded %s", w.CandidateCommit)
		}
	})

	// A failed write of an absent ref (a stale lock, any Git failure) is Git's
	// error, not ErrRefConflict ("holds another value"); the retry recovers.
	t.Run("input ref write fails", func(t *testing.T) {
		l := l.in(t)
		r := l.implementingRun()
		a := r.begin(producerX)
		l.shim.failOnce(t, " update-ref ")
		_, err := l.manager.PrepareAttempt(l.ctx, r.id, a, lifecycleProject, "trunk")
		if err == nil || errors.Is(err, ErrRefConflict) || exitCode(err) != 3 {
			t.Fatalf("PrepareAttempt = %v; want the failing update-ref's error (exit 3), not ErrRefConflict", err)
		}
		if ref := r.readRef("refs/granja/inputs/" + a); ref != "" {
			t.Fatalf("input ref = %s after the failed write", ref)
		}
		w := r.prepare(a)
		if ref := r.readRef("refs/granja/inputs/" + a); ref != w.InputCommit || ref != r.base {
			t.Errorf("input ref = %s, want the recorded input %s (the base %s)", ref, w.InputCommit, r.base)
		}
	})
}

// IntegrateRun is refused (no ref) unless the run is running in integrating,
// runs CheckBase first, integrates every done task's accepted head in plan
// order, writes refs/granja/integration once and returns the heads in order.
func TestWorkspaceAttemptIntegrateRun(t *testing.T) {
	l := newLifecycle(t)
	r := l.implementingRun()
	ax, hx := r.produce(producerX, map[string]string{"x.txt": "x\n"})
	a2, h2 := r.produce(producer2, map[string]string{"p2.txt": "p2\n"})
	_, err := l.manager.IntegrateRun(l.ctx, r.id, lifecycleProject, "trunk")
	requireIs(t, "IntegrateRun while implementing", err, ErrRunNotIntegrating)
	if ref := r.readRef("refs/granja/integration"); ref != "" {
		t.Fatalf("integration ref written while implementing: %s", ref)
	}
	q := r.begin(consumerQ)
	r.prepare(q)
	hq := r.runAgent(q, map[string]string{"q.txt": "q\n"}, "work of Q")
	r.importCandidate(q)
	r.acceptTask(consumerQ, hq)
	r.reload()
	control, err := l.control.CompleteTasks(l.ctx, r.id, r.version)
	r.accept(control, err, "complete tasks")

	restore := moveTrunk(t, l)
	_, err = l.manager.IntegrateRun(l.ctx, r.id, lifecycleProject, "trunk")
	restore()
	requireIs(t, "IntegrateRun after a base move", err, ErrBaseMoved)
	if ref := r.readRef("refs/granja/integration"); ref != "" {
		t.Fatalf("integration ref written after a base move: %s", ref)
	}

	want := Integrated{Head: hq, Heads: []IntegratedHead{{TaskID: producerX, AttemptID: ax, Head: hx},
		{TaskID: producer2, AttemptID: a2, Head: h2}, {TaskID: consumerQ, AttemptID: q, Head: hq}}}
	for range 2 {
		got, err := l.manager.IntegrateRun(l.ctx, r.id, lifecycleProject, "trunk")
		if err != nil || got.Head != want.Head || !slices.Equal(got.Heads, want.Heads) {
			t.Fatalf("IntegrateRun = %+v, %v; want %+v", got, err, want)
		}
		if ref := r.readRef("refs/granja/integration"); ref != hq {
			t.Errorf("integration ref = %s, want %s", ref, hq)
		}
	}
	for _, head := range []string{hx, h2} {
		if code, _ := fixtureRun(t, r.repoDir(), "merge-base", "--is-ancestor", head, hq); code != 0 {
			t.Errorf("%s is not in the run head", head)
		}
	}

	fixtureGitOK(t, r.repoDir(), "update-ref", "refs/granja/integration", hx)
	_, err = l.manager.IntegrateRun(l.ctx, r.id, lifecycleProject, "trunk")
	requireIs(t, "IntegrateRun over another value", err, ErrRefConflict)
	if ref := r.readRef("refs/granja/integration"); ref != hx {
		t.Errorf("integration ref moved to %s", ref)
	}

	stopped := l.implementingRun()
	stopped.stop(implementation.StopOutOfScope)
	_, err = l.manager.IntegrateRun(l.ctx, stopped.id, lifecycleProject, "trunk")
	requireIs(t, "IntegrateRun of a stopped run", err, ErrRunNotIntegrating)
	if ref := stopped.readRef("refs/granja/integration"); ref != "" {
		t.Errorf("stopped run got an integration ref %s", ref)
	}
}

// IntegrateTask runs CheckBase, verifies the imported candidate and integrates
// the accepted heads so far and the candidate in plan order, without the
// task's own head; a conflict names the candidate's task.
func TestWorkspaceAttemptIntegrateTask(t *testing.T) {
	l := newLifecycle(t)

	t.Run("clean", func(t *testing.T) {
		l := l.in(t)
		r := l.implementingRun()
		ax, hx := r.produce(producerX, map[string]string{"x.txt": "x\n"})
		a2 := r.begin(producer2)
		r.prepare(a2)
		h2 := r.runAgent(a2, map[string]string{"p2.txt": "p2\n"}, "p2")
		_, err := l.manager.IntegrateTask(l.ctx, r.id, a2, lifecycleProject, "trunk")
		requireIs(t, "IntegrateTask before the import", err, ErrCandidateNotImported)
		r.importCandidate(a2)

		restore := moveTrunk(t, l)
		_, err = l.manager.IntegrateTask(l.ctx, r.id, a2, lifecycleProject, "trunk")
		restore()
		requireIs(t, "IntegrateTask after a base move", err, ErrBaseMoved)

		refsBefore := r.refs()
		got, err := l.manager.IntegrateTask(l.ctx, r.id, a2, lifecycleProject, "trunk")
		wantHeads := []IntegratedHead{{TaskID: producerX, AttemptID: ax, Head: hx}, {TaskID: producer2, AttemptID: a2, Head: h2}}
		if err != nil || !slices.Equal(got.Heads, wantHeads) {
			t.Fatalf("IntegrateTask = %+v, %v; want heads %+v", got, err, wantHeads)
		}
		if parents := fixtureGitOK(t, r.repoDir(), "rev-parse", got.Head+"^1", got.Head+"^2"); parents != hx+"\n"+h2 {
			t.Errorf("task integration %s parents = %q", got.Head, parents)
		}
		if refs := r.refs(); !slices.Equal(refs, refsBefore) {
			t.Errorf("IntegrateTask wrote refs: %v", refs)
		}
	})

	t.Run("conflict", func(t *testing.T) {
		l := l.in(t)
		r := l.implementingRun()
		r.produce(producerX, map[string]string{"a.txt": "alpha from x\n"})
		a2 := r.begin(producer2)
		r.prepare(a2)
		r.runAgent(a2, map[string]string{"a.txt": "alpha from p2\n"}, "p2")
		r.importCandidate(a2)
		_, err := l.manager.IntegrateTask(l.ctx, r.id, a2, lifecycleProject, "trunk")
		var conflict *TaskConflictError
		if !errors.As(err, &conflict) || conflict.TaskID != producer2 || conflict.ConflictingTaskID != producer2 ||
			!slices.Equal(conflict.EarlierTaskIDs, []string{producerX}) {
			t.Fatalf("IntegrateTask = %v (%+v), want the candidate's task in conflict with ../x", err, conflict)
		}
		if stop, ok := StopForBlock(err); !ok || stop.Code != implementation.StopIntegrationConflict ||
			!strings.Contains(stop.Message, `"P2"`) || !strings.Contains(stop.Message, `"../x"`) {
			t.Errorf("StopForBlock = %+v, %v", stop, ok)
		}
	})

	// The candidate's task (../x, plan position 0) comes before an accepted
	// head (P2): the heads keep plan order and each task's attempt and head.
	t.Run("candidate before an accepted head", func(t *testing.T) {
		l := l.in(t)
		r := l.implementingRun()
		a2, h2 := r.produce(producer2, map[string]string{"p2.txt": "p2\n"})
		ax := r.begin(producerX)
		r.prepare(ax)
		hx := r.runAgent(ax, map[string]string{"x.txt": "x\n"}, "x")
		r.importCandidate(ax)
		got, err := l.manager.IntegrateTask(l.ctx, r.id, ax, lifecycleProject, "trunk")
		wantHeads := []IntegratedHead{{TaskID: producerX, AttemptID: ax, Head: hx}, {TaskID: producer2, AttemptID: a2, Head: h2}}
		if err != nil || !slices.Equal(got.Heads, wantHeads) {
			t.Fatalf("IntegrateTask = %+v, %v; want heads %+v", got, err, wantHeads)
		}
		if parents := fixtureGitOK(t, r.repoDir(), "rev-parse", got.Head+"^1", got.Head+"^2"); parents != hx+"\n"+h2 {
			t.Errorf("task integration %s parents = %q, want %s then %s", got.Head, parents, hx, h2)
		}
	})

	// The accepted head that conflicts comes after the candidate in plan order
	// (Right is P2's head): the conflict and its stop message still name the
	// candidate's task as the task the integration was for (§17.5).
	t.Run("conflict with an accepted head after the candidate", func(t *testing.T) {
		l := l.in(t)
		r := l.implementingRun()
		r.produce(producer2, map[string]string{"a.txt": "alpha from p2\n"})
		ax := r.begin(producerX)
		r.prepare(ax)
		r.runAgent(ax, map[string]string{"a.txt": "alpha from x\n"}, "x")
		r.importCandidate(ax)
		_, err := l.manager.IntegrateTask(l.ctx, r.id, ax, lifecycleProject, "trunk")
		var conflict *TaskConflictError
		if !errors.As(err, &conflict) || conflict.TaskID != producerX || conflict.ConflictingTaskID != producer2 ||
			!slices.Equal(conflict.EarlierTaskIDs, []string{producerX}) {
			t.Fatalf("IntegrateTask = %v (%+v), want ../x's candidate in conflict with P2's accepted head", err, conflict)
		}
		const want = `integration conflict for task "../x": the accepted work of task "P2" does not merge with the work of tasks ["../x"] before it in plan order`
		if stop, ok := StopForBlock(err); !ok || stop.Code != implementation.StopIntegrationConflict || stop.Message != want {
			t.Errorf("StopForBlock = %+v, %v; want message %q", stop, ok, want)
		}
	})
}

// Another run's repository and workspaces are untouched by a whole lifecycle
// of this run: preparation, import, verification, integration and removal.
func TestWorkspaceAttemptOtherRunUntouched(t *testing.T) {
	l := newLifecycle(t)
	other := l.implementingRun()
	otherAttempt := other.begin(producerX)
	other.prepare(otherAttempt)
	otherDir := filepath.Join(l.root, "runs", other.id)
	repoBefore := treeDigest(t, filepath.Join(otherDir, "repo.git"))
	attemptsBefore := treeDigest(t, filepath.Join(otherDir, "attempts"))

	r := l.implementingRun()
	a := r.begin(producerX)
	r.prepare(a)
	r.runAgent(a, map[string]string{"x.txt": "x\n"}, "x")
	r.importCandidate(a)
	if _, err := l.manager.VerifyCandidate(l.ctx, r.id, a); err != nil {
		t.Fatalf("VerifyCandidate: %v", err)
	}
	if _, err := l.manager.IntegrateTask(l.ctx, r.id, a, lifecycleProject, "trunk"); err != nil {
		t.Fatalf("IntegrateTask: %v", err)
	}
	if _, err := l.manager.RemoveWorkspace(l.ctx, r.id, a); err != nil {
		t.Fatalf("RemoveWorkspace: %v", err)
	}
	assertSameDigest(t, "other run's repo.git", repoBefore, treeDigest(t, filepath.Join(otherDir, "repo.git")))
	assertSameDigest(t, "other run's attempts", attemptsBefore, treeDigest(t, filepath.Join(otherDir, "attempts")))
}
