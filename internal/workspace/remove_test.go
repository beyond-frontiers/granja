package workspace

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"granja/internal/implementation"
	"granja/internal/repository"
)

// Workspace removal (TASK-008 proposal §8, D9): allowed only when no agent ever
// ran in the workspace or its agent is confirmed ended and its result
// imported; it never follows a symlink, never deletes a directory it cannot
// vouch for, and never interleaves with a build of the same run.

// removalCase builds one attempt's state on its own run (a run has one active
// claim at a time) and returns the run and the attempt.
type removalCase struct {
	name  string
	build func(l *lifecycle) (*lcRun, string)
}

// readyAttempt is a run with producer ../x's attempt begun and its workspace ready.
func readyAttempt(l *lifecycle) (*lcRun, string) {
	r := l.implementingRun()
	a := r.begin(producerX)
	r.prepare(a)
	return r, a
}

// refusedStart is a start the connector refused (failed); when withAbort, an
// abort was requested while it was dispatched and finishes with outcome, or
// stays intended (outcome "") or dispatched (outcome "dispatch").
func refusedStart(l *lifecycle, withAbort bool, outcome implementation.EffectObservation) (*lcRun, string) {
	r, a := readyAttempt(l)
	claim := r.claim(a)
	r.dispatch(claim, claim.StartOperationID)
	if withAbort {
		r.abort(claim)
	}
	r.observe(claim, claim.StartOperationID, implementation.EffectObservationRefused)
	if !withAbort || outcome == "" {
		return r, a
	}
	abort := r.abortOperation(a)
	r.dispatch(claim, abort)
	if outcome != "dispatch" {
		r.observe(claim, abort, outcome)
	}
	return r, a
}

// The two allowed cases of §8: (1) no agent ever ran — a cancelled start, a
// refused start with no abort or a succeeded one, or no start while no claim
// can come (attempt replaced, run stopped); (2) the agent is confirmed ended and
// its result imported. The directory is gone, the row is removed and the run
// repository keeps everything.
func TestWorkspaceRemoveAllowed(t *testing.T) {
	l := newLifecycle(t)
	for _, c := range []removalCase{
		{"cancelled start", func(l *lifecycle) (*lcRun, string) {
			r, a := readyAttempt(l)
			r.abort(r.claim(a))
			return r, a
		}},
		{"refused start, no abort", func(l *lifecycle) (*lcRun, string) { return refusedStart(l, false, "") }},
		{"refused start, abort succeeded", func(l *lifecycle) (*lcRun, string) {
			return refusedStart(l, true, implementation.EffectObservationGone)
		}},
		{"no start, attempt replaced", func(l *lifecycle) (*lcRun, string) {
			r, a := readyAttempt(l)
			r.failAttempt(a)
			return r, a
		}},
		{"no start, run stopped", func(l *lifecycle) (*lcRun, string) {
			r, a := readyAttempt(l)
			r.stop(implementation.StopOutOfScope)
			return r, a
		}},
		{"agent ended and imported", func(l *lifecycle) (*lcRun, string) {
			r, a := readyAttempt(l)
			r.runAgent(a, map[string]string{"x.txt": "x\n"}, "x")
			r.importCandidate(a)
			return r, a
		}},
		{"agent ended and imported, run stopped", func(l *lifecycle) (*lcRun, string) {
			r, a := readyAttempt(l)
			r.runAgent(a, map[string]string{"x.txt": "x\n"}, "x")
			r.stop(implementation.StopOutOfScope)
			r.importCandidate(a)
			return r, a
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			r, a := c.build(l.in(t))
			repoBefore := treeDigest(t, r.repoDir())
			l.clock.mu.Lock()
			l.clock.now = l.clock.now.Add(time.Minute)
			removedAt := l.clock.now
			l.clock.mu.Unlock()
			w, err := l.manager.RemoveWorkspace(l.ctx, r.id, a)
			if err != nil || w.State != repository.WorkspaceStateRemoved || !w.RemovedAt.Equal(removedAt) {
				t.Fatalf("RemoveWorkspace = %+v, %v", w, err)
			}
			assertAbsent(t, r.attemptDir(a))
			if stored := r.workspace(a); stored.State != repository.WorkspaceStateRemoved {
				t.Errorf("stored row %+v", stored)
			}
			assertSameDigest(t, "run repository", repoBefore, treeDigest(t, r.repoDir()))
			if again, err := l.manager.RemoveWorkspace(l.ctx, r.id, a); err != nil || again.State != repository.WorkspaceStateRemoved {
				t.Errorf("a repeated removal = %+v, %v", again, err)
			}
		})
	}
}

// Refused cases (typed error, nothing deleted, row unchanged): an agent may
// have run and is not confirmed ended with its result imported, or a claim can
// still come.
func TestWorkspaceRemoveRefused(t *testing.T) {
	l := newLifecycle(t)
	for _, c := range []removalCase{
		{"no start, attempt active, run running", readyAttempt},
		{"start intended", func(l *lifecycle) (*lcRun, string) {
			r, a := readyAttempt(l)
			r.claim(a)
			return r, a
		}},
		{"start dispatched", func(l *lifecycle) (*lcRun, string) {
			r, a := readyAttempt(l)
			claim := r.claim(a)
			r.dispatch(claim, claim.StartOperationID)
			return r, a
		}},
		{"agent running", func(l *lifecycle) (*lcRun, string) {
			r, a := readyAttempt(l)
			r.started(a)
			return r, a
		}},
		{"agent ended, not imported", func(l *lifecycle) (*lcRun, string) {
			r, a := readyAttempt(l)
			r.runAgent(a, map[string]string{"x.txt": "x\n"}, "x")
			return r, a
		}},
		{"agent running, run stopped (abort intended)", func(l *lifecycle) (*lcRun, string) {
			r, a := readyAttempt(l)
			r.started(a)
			r.stop(implementation.StopOutOfScope)
			return r, a
		}},
		{"refused start, abort intended", func(l *lifecycle) (*lcRun, string) { return refusedStart(l, true, "") }},
		{"refused start, abort dispatched", func(l *lifecycle) (*lcRun, string) { return refusedStart(l, true, "dispatch") }},
		{"refused start, abort unknown", func(l *lifecycle) (*lcRun, string) {
			return refusedStart(l, true, implementation.EffectObservationIndeterminate)
		}},
		{"refused start, abort failed", func(l *lifecycle) (*lcRun, string) {
			return refusedStart(l, true, implementation.EffectObservationRefused)
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			r, a := c.build(l.in(t))
			before := treeDigest(t, r.attemptDir(a))
			row := r.workspace(a)
			_, err := l.manager.RemoveWorkspace(l.ctx, r.id, a)
			requireIs(t, "RemoveWorkspace", err, repository.ErrWorkspaceNotRemovable)
			assertSameDigest(t, "workspace", before, treeDigest(t, r.attemptDir(a)))
			if stored := r.workspace(a); stored.State != row.State || !stored.RemovedAt.IsZero() {
				t.Errorf("stored row %+v, was %+v", stored, row)
			}
		})
	}
}

// Removal never follows a symlink: a workspace directory or an attempts
// directory swapped for a symlink is refused and its target survives.
func TestWorkspaceRemoveSwappedSymlink(t *testing.T) {
	l := newLifecycle(t)
	r, a := readyAttempt(l)
	r.abort(r.claim(a))
	dir := r.attemptDir(a)
	attempts := filepath.Dir(dir)
	aside := t.TempDir()
	decoy := t.TempDir()
	writeFile(t, filepath.Join(decoy, a, "decoy.txt"), "decoy\n", 0o644)
	decoyBefore := treeDigest(t, decoy)
	rename := func(t *testing.T, from, to string) {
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
		name       string
		swap, undo func(t *testing.T)
	}{
		{"workspace directory", func(t *testing.T) { rename(t, dir, filepath.Join(aside, "ws")); link(t, filepath.Join(decoy, a), dir) },
			func(t *testing.T) { os.Remove(dir); rename(t, filepath.Join(aside, "ws"), dir) }},
		{"attempts directory", func(t *testing.T) { rename(t, attempts, filepath.Join(aside, "attempts")); link(t, decoy, attempts) },
			func(t *testing.T) { os.Remove(attempts); rename(t, filepath.Join(aside, "attempts"), attempts) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := r.in(t)
			c.swap(t)
			defer c.undo(t)
			_, err := l.manager.RemoveWorkspace(l.ctx, r.id, a)
			requireIs(t, "RemoveWorkspace", err, ErrWorkspaceUnverified)
			assertSameDigest(t, "decoy", decoyBefore, treeDigest(t, decoy))
			if state := r.workspace(a).State; state != repository.WorkspaceStateReady {
				t.Errorf("row is %s", state)
			}
		})
	}
	if _, err := l.manager.RemoveWorkspace(l.ctx, r.id, a); err != nil {
		t.Fatalf("RemoveWorkspace after the swaps were undone: %v", err)
	}
	assertAbsent(t, dir)
	assertSameDigest(t, "decoy", decoyBefore, treeDigest(t, decoy))
}

// Crash recovery of a removal (§8): a ready row whose directory is already gone
// is recorded removed; a preparing row has its partials removed and its final
// path removed only when it verifies, and stays preparing when it does not.
func TestWorkspaceRemoveRecovery(t *testing.T) {
	l := newLifecycle(t)

	t.Run("ready row, directory already gone", func(t *testing.T) {
		l := l.in(t)
		r, a := readyAttempt(l)
		r.abort(r.claim(a))
		if err := os.RemoveAll(r.attemptDir(a)); err != nil {
			t.Fatal(err)
		}
		if w, err := l.manager.RemoveWorkspace(l.ctx, r.id, a); err != nil || w.State != repository.WorkspaceStateRemoved {
			t.Fatalf("RemoveWorkspace = %+v, %v", w, err)
		}
	})

	// preparingAttempt is an attempt whose build crashed before the rename
	// (no final directory, its input ref written), now replaced (removable).
	preparingAttempt := func(t *testing.T) (*lcRun, string) {
		t.Helper()
		l := l.in(t)
		r := l.implementingRun()
		a := r.begin(producerX)
		l.shim.failOnce(t, " reset ")
		if _, err := l.manager.PrepareAttempt(l.ctx, r.id, a, lifecycleProject, "trunk"); err == nil {
			t.Fatal("PrepareAttempt succeeded through a failing checkout")
		}
		r.failAttempt(a)
		return r, a
	}

	t.Run("preparing row, verified final directory", func(t *testing.T) {
		l := l.in(t)
		r := l.implementingRun()
		a := r.begin(producerX)
		l.records.set(func(h *recordsHook) { h.failReady = errCrash })
		if _, err := l.manager.PrepareAttempt(l.ctx, r.id, a, lifecycleProject, "trunk"); !errors.Is(err, errCrash) {
			t.Fatalf("PrepareAttempt = %v", err)
		}
		r.failAttempt(a)
		other := uuid.NewString()
		attempts := filepath.Dir(r.attemptDir(a))
		writeFile(t, filepath.Join(attempts, a+".partial-left", "junk"), "left\n", 0o644)
		writeFile(t, filepath.Join(attempts, other+".partial-keep", "junk"), "other\n", 0o644)
		if w, err := l.manager.RemoveWorkspace(l.ctx, r.id, a); err != nil || w.State != repository.WorkspaceStateRemoved {
			t.Fatalf("RemoveWorkspace = %+v, %v", w, err)
		}
		if names := attemptsEntries(t, r); !slices.Equal(names, []string{other + ".partial-keep"}) {
			t.Errorf("attempts directory holds %v", names)
		}
	})

	t.Run("preparing row, nothing there", func(t *testing.T) {
		l := l.in(t)
		r, a := preparingAttempt(t)
		if w, err := l.manager.RemoveWorkspace(l.ctx, r.id, a); err != nil || w.State != repository.WorkspaceStateRemoved {
			t.Fatalf("RemoveWorkspace = %+v, %v", w, err)
		}
	})

	t.Run("preparing row, final path not verified", func(t *testing.T) {
		l := l.in(t)
		r, a := preparingAttempt(t)
		target := r.attemptDir(a)
		for _, obstacle := range unverifiedObstacles(t) {
			t.Run(obstacle.name, func(t *testing.T) {
				r := r.in(t)
				obstacle.plant(t, target)
				before := treeDigest(t, filepath.Dir(target))
				_, err := l.manager.RemoveWorkspace(l.ctx, r.id, a)
				requireIs(t, "RemoveWorkspace", err, ErrWorkspaceUnverified)
				assertSameDigest(t, "attempts directory", before, treeDigest(t, filepath.Dir(target)))
				if state := r.workspace(a).State; state != repository.WorkspaceStatePreparing {
					t.Errorf("row is %s, want preparing", state)
				}
				if err := os.RemoveAll(target); err != nil {
					t.Fatal(err)
				}
			})
		}
		if w, err := l.manager.RemoveWorkspace(l.ctx, r.id, a); err != nil || w.State != repository.WorkspaceStateRemoved {
			t.Fatalf("RemoveWorkspace = %+v, %v", w, err)
		}
	})
}

// Locking (§7, plant 18): a removal waits for the run lock that a recovering
// PrepareAttempt holds for its whole call: it reads nothing before the lock, its
// wait honors its context, and it runs only after PrepareAttempt returns.
func TestWorkspaceRemoveLock(t *testing.T) {
	l := newLifecycle(t)
	r := l.implementingRun()
	a := r.begin(producerX)
	l.shim.failOnce(t, " reset ")
	if _, err := l.manager.PrepareAttempt(l.ctx, r.id, a, lifecycleProject, "trunk"); err == nil {
		t.Fatal("PrepareAttempt succeeded through a failing checkout")
	}

	var order atomic.Int64
	type outcome struct {
		workspace *repository.Workspace
		err       error
		at        int64
	}
	l.shim.pauseOnce(t, " fetch ")
	prepared := make(chan outcome, 1)
	go func() {
		w, err := l.manager.PrepareAttempt(l.ctx, r.id, a, lifecycleProject, "trunk")
		prepared <- outcome{w, err, order.Add(1)}
	}()
	l.shim.waitPaused(t)
	r.stop(implementation.StopOutOfScope)

	var read atomic.Bool
	l.records.set(func(h *recordsHook) { h.beforeCall = func(string) { read.Store(true) } })
	short, cancel := context.WithTimeout(l.ctx, 300*time.Millisecond)
	_, err := l.manager.RemoveWorkspace(short, r.id, a)
	cancel()
	requireIs(t, "RemoveWorkspace while the build holds the lock", err, context.DeadlineExceeded)
	if read.Load() {
		t.Error("RemoveWorkspace read the records before it held the run lock")
	}
	l.records.set(func(h *recordsHook) { h.beforeCall = nil })

	removed := make(chan outcome, 1)
	var started sync.WaitGroup
	started.Add(1)
	go func() {
		started.Done()
		w, err := l.manager.RemoveWorkspace(l.ctx, r.id, a)
		removed <- outcome{w, err, order.Add(1)}
	}()
	started.Wait()
	l.shim.release(t)

	prep := <-prepared
	requireIs(t, "the recovering PrepareAttempt on a run stopped during its build", prep.err, repository.ErrWorkspaceRunNotImplementing)
	removal := <-removed
	if removal.err != nil || removal.workspace.State != repository.WorkspaceStateRemoved {
		t.Fatalf("RemoveWorkspace = %+v, %v", removal.workspace, removal.err)
	}
	if removal.at < prep.at {
		t.Errorf("the removal returned (%d) before the build it waited for (%d)", removal.at, prep.at)
	}
	assertAbsent(t, r.attemptDir(a))
	if names := attemptsEntries(t, r); len(names) != 0 {
		t.Errorf("attempts directory holds %v", names)
	}
}

// The no-agent-ever-ran rule with no start effect reads the run and the
// attempt's activity before the start trace. Just before the last of the three
// reads (Load, ResolveAttemptTarget, WorkspaceFacts), whatever their order, a
// claim starts the agent, the attempt fails and the run stops: the removal must
// still be refused and the workspace directory left in place.
func TestWorkspaceRemoveNeverRanReadOrder(t *testing.T) {
	l := newLifecycle(t)
	r, a := readyAttempt(l)
	dir := r.attemptDir(a)
	before := treeDigest(t, dir)
	var reads []string
	interleaved := false
	l.records.set(func(h *recordsHook) {
		h.beforeCall = func(method string) {
			if interleaved || (method != "Load" && method != "ResolveAttemptTarget" && method != "WorkspaceFacts") {
				return
			}
			reads = append(reads, method)
			if len(reads) != 3 {
				return
			}
			interleaved = true
			claim := r.claim(a)
			r.dispatch(claim, claim.StartOperationID)
			r.observe(claim, claim.StartOperationID, implementation.EffectObservationRunning)
			r.failAttempt(a)
			r.stop(implementation.StopOutOfScope)
		}
	})
	_, err := l.manager.RemoveWorkspace(l.ctx, r.id, a)
	l.records.set(func(h *recordsHook) { h.beforeCall = nil })
	if !interleaved {
		t.Fatalf("the removal made reads %v; the interleaving never ran", reads)
	}
	requireIs(t, "RemoveWorkspace", err, repository.ErrWorkspaceNotRemovable)
	if info, err := os.Lstat(dir); err != nil || !info.IsDir() {
		t.Fatalf("the workspace directory is gone after reads %v: %v", reads, err)
	}
	assertSameDigest(t, "workspace", before, treeDigest(t, dir))
	if state := r.workspace(a).State; state != repository.WorkspaceStateReady {
		t.Errorf("row is %s", state)
	}
}
