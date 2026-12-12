package workspace

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func sourcesFor(src sourceFixture) fixtureSources {
	return fixtureSources{
		"p":           {Path: src.dir, DefaultBranch: "trunk"},
		"no-default":  {Path: src.dir},
		"bad-default": {Path: src.dir, DefaultBranch: "-trunk"},
	}
}

// Identity: the recorded base is the named branch's tip, read from the run
// repository, not the source's checked-out HEAD; an empty branch uses the
// resolver's default; the run repository is bare, has no remote, no hooks, no
// FETCH_HEAD, an unborn HEAD and exactly one ref.
func TestWorkspaceBaseIdentity(t *testing.T) {
	src := newDirtySource(t)
	if src.trunk != goldenTrunk {
		t.Fatalf("fixture trunk = %s, want the golden %s", src.trunk, goldenTrunk)
	}
	manager, root := newTestManager(t, sourcesFor(src))
	ctx := context.Background()

	for _, c := range []struct {
		name, runID, branch, want string
	}{
		{"named default branch, HEAD elsewhere", runA, "trunk", goldenTrunk},
		{"empty branch uses the registered default", runB, "", goldenTrunk},
		{"named branch nobody has checked out", runC, "release", src.release},
	} {
		t.Run(c.name, func(t *testing.T) {
			base, err := manager.PrepareRun(ctx, c.runID, "p", c.branch)
			if err != nil {
				t.Fatalf("PrepareRun: %v", err)
			}
			if base != c.want {
				t.Errorf("base = %s, want %s", base, c.want)
			}
			if base == src.feature {
				t.Errorf("base is the source's checked-out HEAD %s", src.feature)
			}
			repo := runRepository(root, c.runID)
			if got := fixtureGitOK(t, root, "--git-dir="+repo, "for-each-ref", "--format=%(refname) %(objectname)"); got != "refs/granja/base "+c.want {
				t.Errorf("run repository refs = %q, want only refs/granja/base %s", got, c.want)
			}
			if got := fixtureGitOK(t, root, "--git-dir="+repo, "config", "--bool", "core.bare"); got != "true" {
				t.Errorf("core.bare = %s", got)
			}
			if code, _ := fixtureRun(t, root, "--git-dir="+repo, "rev-parse", "--verify", "-q", "HEAD"); code != 1 {
				t.Errorf("run repository HEAD resolves (exit %d), want unborn", code)
			}
			if code, out := fixtureRun(t, root, "--git-dir="+repo, "config", "--get-regexp", `^remote\.`); code != 1 {
				t.Errorf("run repository has remote config (exit %d): %s", code, out)
			}
			assertAbsent(t, filepath.Join(repo, "hooks"))
			assertAbsent(t, filepath.Join(repo, "FETCH_HEAD"))
			if names := dirNames(t, filepath.Join(root, "runs", c.runID)); strings.Join(names, ",") != "repo.git" {
				t.Errorf("run directory holds %v, want only repo.git", names)
			}
		})
	}
}

// Identity: the recorded value never changes — a rerun after the branch moved
// returns the existing base and leaves the run repository as it was.
func TestWorkspaceBaseRecordedOnce(t *testing.T) {
	src := newDirtySource(t)
	manager, root := newTestManager(t, sourcesFor(src))
	ctx := context.Background()

	first, err := manager.PrepareRun(ctx, runA, "p", "trunk")
	if err != nil || first != goldenTrunk {
		t.Fatalf("PrepareRun = %s, %v; want %s", first, err, goldenTrunk)
	}
	repoBefore := treeDigest(t, runRepository(root, runA))
	advanced := advanceBranch(t, src.dir, "trunk")

	for _, branch := range []string{"trunk", ""} {
		again, err := manager.PrepareRun(ctx, runA, "p", branch)
		if err != nil {
			t.Fatalf("rerun PrepareRun(%q): %v", branch, err)
		}
		if again != goldenTrunk {
			t.Errorf("rerun PrepareRun(%q) = %s, want the recorded %s (advanced tip %s)", branch, again, goldenTrunk, advanced)
		}
	}
	if got := fixtureGitOK(t, root, "--git-dir="+runRepository(root, runA), "rev-parse", "refs/granja/base"); got != goldenTrunk {
		t.Errorf("refs/granja/base = %s after rerun, want %s", got, goldenTrunk)
	}
	assertSameDigest(t, "run repository", repoBefore, treeDigest(t, runRepository(root, runA)))
	if err := manager.CheckBase(ctx, runA, "p", "trunk", first); !errors.Is(err, ErrBaseMoved) {
		t.Errorf("CheckBase after the move = %v, want ErrBaseMoved", err)
	}
}

// Base moved: CheckBase compares the source branch tip with the recorded base.
func TestWorkspaceBaseMoved(t *testing.T) {
	ctx := context.Background()
	setup := func(t *testing.T) (*Manager, sourceFixture, string) {
		src := newDirtySource(t)
		manager, _ := newTestManager(t, sourcesFor(src))
		base, err := manager.PrepareRun(ctx, runA, "p", "trunk")
		if err != nil || base != goldenTrunk {
			t.Fatalf("PrepareRun = %s, %v", base, err)
		}
		return manager, src, base
	}

	t.Run("unchanged tip", func(t *testing.T) {
		manager, _, base := setup(t)
		for _, c := range []struct{ branch, recorded string }{
			{"trunk", base}, {"", base}, {"trunk", strings.ToUpper(base)},
		} {
			if err := manager.CheckBase(ctx, runA, "p", c.branch, c.recorded); err != nil {
				t.Errorf("CheckBase(%q, %s) = %v, want nil", c.branch, c.recorded, err)
			}
		}
	})
	t.Run("recorded base differs from an unchanged tip", func(t *testing.T) {
		manager, src, _ := setup(t)
		if err := manager.CheckBase(ctx, runA, "p", "trunk", src.feature); !errors.Is(err, ErrBaseMoved) {
			t.Errorf("CheckBase(recorded=%s, tip=%s) = %v, want ErrBaseMoved", src.feature, goldenTrunk, err)
		}
	})
	t.Run("branch advanced", func(t *testing.T) {
		manager, src, base := setup(t)
		advanceBranch(t, src.dir, "trunk")
		for _, branch := range []string{"trunk", ""} {
			if err := manager.CheckBase(ctx, runA, "p", branch, base); !errors.Is(err, ErrBaseMoved) {
				t.Errorf("CheckBase(%q) = %v, want ErrBaseMoved", branch, err)
			}
		}
	})
	t.Run("branch deleted", func(t *testing.T) {
		manager, src, base := setup(t)
		fixtureGitOK(t, src.dir, "branch", "-D", "trunk")
		if err := manager.CheckBase(ctx, runA, "p", "trunk", base); !errors.Is(err, ErrBaseMoved) {
			t.Errorf("CheckBase = %v, want ErrBaseMoved", err)
		}
	})
	t.Run("git failure is a plain error", func(t *testing.T) {
		manager, _ := newTestManager(t, fixtureSources{"p": {Path: t.TempDir(), DefaultBranch: "trunk"}})
		err := manager.CheckBase(ctx, runA, "p", "trunk", goldenTrunk)
		if err == nil || errors.Is(err, ErrBaseMoved) {
			t.Errorf("CheckBase on a directory that is not a repository = %v, want a plain error", err)
		}
	})
	t.Run("source path inside a repository is not that repository", func(t *testing.T) {
		src := newDirtySource(t)
		manager, _ := newTestManager(t, fixtureSources{"p": {Path: filepath.Join(src.dir, "dir"), DefaultBranch: "trunk"}})
		err := manager.CheckBase(ctx, runA, "p", "trunk", goldenTrunk)
		if err == nil || errors.Is(err, ErrBaseMoved) {
			t.Errorf("CheckBase on a subdirectory of the source = %v, want a plain error (no discovery above the path)", err)
		}
		if _, err := manager.PrepareRun(ctx, runA, "p", "trunk"); err == nil {
			t.Errorf("PrepareRun from a subdirectory of the source succeeded")
		}
	})
	t.Run("recorded base of SHA-256 length is an object ID", func(t *testing.T) {
		manager, _, base := setup(t)
		sha256Length := base + strings.Repeat("0", 24)
		if err := manager.CheckBase(ctx, runA, "p", "trunk", sha256Length); !errors.Is(err, ErrBaseMoved) {
			t.Errorf("CheckBase(recorded=%s) = %v, want ErrBaseMoved", sha256Length, err)
		}
	})
	t.Run("recorded base that is not a full object ID", func(t *testing.T) {
		manager, _, base := setup(t)
		for _, recorded := range []string{"", base[:12], base + "0", "g" + base[1:]} {
			err := manager.CheckBase(ctx, runA, "p", "trunk", recorded)
			if err == nil || errors.Is(err, ErrBaseMoved) {
				t.Errorf("CheckBase(recorded=%q) = %v, want a plain error", recorded, err)
			}
		}
	})
}

// Other work untouched: preparing and checking runs leaves the dirty source's
// working tree and .git byte-identical, and preparing one run leaves another
// run's repository unchanged.
func TestWorkspaceBaseSourceUntouched(t *testing.T) {
	src := newDirtySource(t)
	sourceBefore := treeDigest(t, src.dir)
	statusBefore := fixtureGitOK(t, src.dir, "status", "--porcelain")
	manager, root := newTestManager(t, sourcesFor(src))
	ctx := context.Background()

	base, err := manager.PrepareRun(ctx, runA, "p", "trunk")
	if err != nil {
		t.Fatalf("PrepareRun: %v", err)
	}
	runABefore := treeDigest(t, runRepository(root, runA))
	if err := manager.CheckBase(ctx, runA, "p", "trunk", base); err != nil {
		t.Fatalf("CheckBase: %v", err)
	}
	if _, err := manager.PrepareRun(ctx, runA, "p", "trunk"); err != nil {
		t.Fatalf("rerun PrepareRun: %v", err)
	}
	if _, err := manager.PrepareRun(ctx, runB, "p", "release"); err != nil {
		t.Fatalf("PrepareRun run B: %v", err)
	}
	if err := manager.CheckBase(ctx, runB, "p", "release", src.release); err != nil {
		t.Fatalf("CheckBase run B: %v", err)
	}

	assertSameDigest(t, "source working tree and .git", sourceBefore, treeDigest(t, src.dir))
	if status := fixtureGitOK(t, src.dir, "status", "--porcelain"); status != statusBefore {
		t.Errorf("source status = %q, want %q", status, statusBefore)
	}
	assertSameDigest(t, "run A repository", runABefore, treeDigest(t, runRepository(root, runA)))
}

// Branch names are validated by Git's rules as refs/heads/<name>, with no
// leading '-', before anything is created; an empty name uses a default that is
// validated the same way.
func TestWorkspaceBaseBranchValidation(t *testing.T) {
	src := newDirtySource(t)
	manager, root := newTestManager(t, sourcesFor(src))
	ctx := context.Background()
	sentinel := filepath.Join(t.TempDir(), "upload-pack-ran")

	invalid := []struct{ name, project, branch string }{
		{"option injection", "p", "--upload-pack=touch " + sentinel},
		{"option injection without space", "p", "--upload-pack=/usr/bin/true"},
		{"leading dash", "p", "-trunk"},
		{"previous-branch syntax", "p", "@{-1}"},
		{"range", "p", "trunk..release"},
		{"refspec injection", "p", "trunk:refs/granja/base"},
		{"peel suffix", "p", "trunk^{commit}"},
		{"space", "p", "trunk x"},
		{"lock suffix", "p", "trunk.lock"},
		{"leading slash", "p", "/trunk"},
		{"NUL byte", "p", "trunk\x00x"},
		{"empty name and no default", "no-default", ""},
		{"empty name and an invalid default", "bad-default", ""},
	}
	for _, c := range invalid {
		t.Run(c.name, func(t *testing.T) {
			if _, err := manager.PrepareRun(ctx, runA, c.project, c.branch); !errors.Is(err, ErrInvalidBranch) {
				t.Errorf("PrepareRun(%q) = %v, want ErrInvalidBranch", c.branch, err)
			}
			if err := manager.CheckBase(ctx, runA, c.project, c.branch, goldenTrunk); !errors.Is(err, ErrInvalidBranch) {
				t.Errorf("CheckBase(%q) = %v, want ErrInvalidBranch", c.branch, err)
			}
			assertAbsent(t, filepath.Join(root, "runs"))
			assertAbsent(t, sentinel)
		})
	}
	t.Run("valid names accepted (control)", func(t *testing.T) {
		base, err := manager.PrepareRun(ctx, runB, "p", "release")
		if err != nil || base != src.release {
			t.Errorf("PrepareRun(release) = %s, %v; want %s", base, err, src.release)
		}
	})
}

// The resolver's source path must be clean, absolute and usable as one
// GIT_CEILING_DIRECTORIES entry, checked before anything is created.
func TestWorkspaceBaseSourceValidation(t *testing.T) {
	src := newDirtySource(t)
	ctx := context.Background()
	withSeparator := filepath.Join(t.TempDir(), "with"+string(os.PathListSeparator)+"separator")
	if err := os.Mkdir(withSeparator, 0o700); err != nil {
		t.Fatal(err)
	}
	separated := filepath.Join(withSeparator, "source")
	if err := os.Rename(newDirtySource(t).dir, separated); err != nil {
		t.Fatal(err)
	}

	invalid := []struct{ name, path string }{
		{"relative path", "source"},
		{"unclean path", "/a/../b"},
		{"unclean path to a real source", src.dir + "/../source"},
		{"empty path", ""},
		{"path list separator in a real source path", separated},
		{"NUL byte", src.dir + "\x00x"},
	}
	for _, c := range invalid {
		t.Run(c.name, func(t *testing.T) {
			manager, root := newTestManager(t, fixtureSources{"p": {Path: c.path, DefaultBranch: "trunk"}})
			if _, err := manager.PrepareRun(ctx, runA, "p", "trunk"); !errors.Is(err, ErrInvalidSource) {
				t.Errorf("PrepareRun(source %q) = %v, want ErrInvalidSource", c.path, err)
			}
			assertAbsent(t, filepath.Join(root, "runs"))
			if err := manager.CheckBase(ctx, runA, "p", "trunk", goldenTrunk); !errors.Is(err, ErrInvalidSource) {
				t.Errorf("CheckBase(source %q) = %v, want ErrInvalidSource", c.path, err)
			}
		})
	}
	t.Run("clean absolute path accepted (control)", func(t *testing.T) {
		manager, _ := newTestManager(t, sourcesFor(src))
		base, err := manager.PrepareRun(ctx, runA, "p", "trunk")
		if err != nil || base != goldenTrunk {
			t.Errorf("PrepareRun = %s, %v; want %s", base, err, goldenTrunk)
		}
	})
}

// Run IDs must be canonical lowercase UUIDs; anything else creates nothing.
func TestWorkspaceBaseRunID(t *testing.T) {
	src := newDirtySource(t)
	manager, root := newTestManager(t, sourcesFor(src))
	ctx := context.Background()
	for _, runID := range []string{
		"", "..", "../" + runA, runA + "/x", strings.ToUpper(runA), "{" + runA + "}", "urn:uuid:" + runA,
		runA + "\n", runA[:35], strings.ReplaceAll(runA, "-", ""),
	} {
		if _, err := manager.PrepareRun(ctx, runID, "p", "trunk"); !errors.Is(err, ErrInvalidRunID) {
			t.Errorf("PrepareRun(%q) = %v, want ErrInvalidRunID", runID, err)
		}
		if err := manager.CheckBase(ctx, runID, "p", "trunk", goldenTrunk); !errors.Is(err, ErrInvalidRunID) {
			t.Errorf("CheckBase(%q) = %v, want ErrInvalidRunID", runID, err)
		}
	}
	assertAbsent(t, filepath.Join(root, "runs"))
}

// Crash safety: a partial sibling is rebuilt; a final path that is not a run
// repository with a base is refused and left untouched.
func TestWorkspaceBaseRecovery(t *testing.T) {
	ctx := context.Background()
	setup := func(t *testing.T) (*Manager, string, string) {
		src := newDirtySource(t)
		manager, root := newTestManager(t, sourcesFor(src))
		runDir := filepath.Join(root, "runs", runA)
		if err := os.MkdirAll(runDir, 0o700); err != nil {
			t.Fatal(err)
		}
		return manager, root, runDir
	}

	t.Run("partial sibling left by a crash", func(t *testing.T) {
		manager, root, runDir := setup(t)
		writeFile(t, filepath.Join(runDir, "repo.git.partial-crashed", "objects", "junk"), "x", 0o644)
		base, err := manager.PrepareRun(ctx, runA, "p", "trunk")
		if err != nil || base != goldenTrunk {
			t.Fatalf("PrepareRun = %s, %v; want %s", base, err, goldenTrunk)
		}
		if names := dirNames(t, runDir); strings.Join(names, ",") != "repo.git" {
			t.Errorf("run directory holds %v, want only repo.git", names)
		}
		if got := fixtureGitOK(t, root, "--git-dir="+runRepository(root, runA), "rev-parse", "refs/granja/base"); got != goldenTrunk {
			t.Errorf("refs/granja/base = %s", got)
		}
	})

	refused := []struct {
		name  string
		plant func(t *testing.T, root, runDir string) string // returns the path whose digest must not change
	}{
		{"final path is a file", func(t *testing.T, root, runDir string) string {
			writeFile(t, filepath.Join(runDir, "repo.git"), "not a repository", 0o644)
			return runDir
		}},
		{"final path is a symlink to a valid run repository", func(t *testing.T, root, runDir string) string {
			other := filepath.Join(t.TempDir(), "other.git")
			fixtureGitOK(t, root, "init", "-q", "--bare", other)
			fixtureGitOK(t, root, "--git-dir="+other, "fetch", "-q", newDirtySource(t).dir, "+refs/heads/trunk:refs/granja/base")
			if err := os.Symlink(other, filepath.Join(runDir, "repo.git")); err != nil {
				t.Fatal(err)
			}
			return filepath.Dir(other)
		}},
		{"final repository without a base", func(t *testing.T, root, runDir string) string {
			fixtureGitOK(t, root, "init", "-q", "--bare", filepath.Join(runDir, "repo.git"))
			return runDir
		}},
		{"run directory is a symlink", func(t *testing.T, root, runDir string) string {
			outside := t.TempDir()
			if err := os.Remove(runDir); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(outside, runDir); err != nil {
				t.Fatal(err)
			}
			return outside
		}},
	}
	for _, c := range refused {
		t.Run(c.name, func(t *testing.T) {
			manager, root, runDir := setup(t)
			watched := c.plant(t, root, runDir)
			before := treeDigest(t, watched)
			if _, err := manager.PrepareRun(ctx, runA, "p", "trunk"); !errors.Is(err, ErrRunRepositoryInvalid) {
				t.Errorf("PrepareRun = %v, want ErrRunRepositoryInvalid", err)
			}
			assertSameDigest(t, c.name, before, treeDigest(t, watched))
		})
	}
}

// PrepareRun holds the run's lock for the whole call: concurrent calls for one
// run build one repository; a waiter honors its context; other runs proceed.
func TestWorkspaceBasePrepareRunLock(t *testing.T) {
	t.Run("concurrent calls for one run", func(t *testing.T) {
		src := newDirtySource(t)
		manager, root := newTestManager(t, sourcesFor(src))
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		const callers = 8
		bases := make([]string, callers)
		errs := make([]error, callers)
		var wg sync.WaitGroup
		for i := range callers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				bases[i], errs[i] = manager.PrepareRun(ctx, runA, "p", "trunk")
			}()
		}
		wg.Wait()
		for i := range callers {
			if errs[i] != nil || bases[i] != goldenTrunk {
				t.Errorf("caller %d: %s, %v; want %s", i, bases[i], errs[i], goldenTrunk)
			}
		}
		if names := dirNames(t, filepath.Join(root, "runs", runA)); strings.Join(names, ",") != "repo.git" {
			t.Errorf("run directory holds %v, want only repo.git", names)
		}
	})

	t.Run("a waiter honors its context and other runs proceed", func(t *testing.T) {
		src := newDirtySource(t)
		gate := t.TempDir()
		started, release, log := filepath.Join(gate, "started"), filepath.Join(gate, "release"), filepath.Join(gate, "calls.log")
		// The shim pauses run A's fetch until the test releases it (bounded: 30 s).
		shim := writeShim(t, "echo \"$*\" >> '"+log+"'\n"+
			"case \"$*\" in *"+runA+"*fetch*) touch '"+started+"'; i=0\n"+
			"  while [ ! -e '"+release+"' ]; do i=$((i+1)); [ $i -gt 600 ] && exit 99; sleep 0.05; done;; esac\n"+
			"exec '"+fixtureGit+"' \"$@\"")
		manager, err := New(Options{Root: t.TempDir(), Sources: sourcesFor(src), GitPath: shim})
		if err != nil {
			t.Fatalf("New: %v", err)
		}

		type result struct {
			base string
			err  error
		}
		first := make(chan result, 1)
		go func() {
			base, err := manager.PrepareRun(context.Background(), runA, "p", "trunk")
			first <- result{base, err}
		}()
		waitFor(t, started, 20*time.Second)

		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer cancel()
		if _, err := manager.PrepareRun(ctx, runA, "p", "trunk"); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("waiting PrepareRun = %v, want context.DeadlineExceeded", err)
		}
		other, err := manager.PrepareRun(context.Background(), runB, "p", "trunk")
		if err != nil || other != goldenTrunk {
			t.Errorf("PrepareRun for another run = %s, %v; want %s while run A is held", other, err, goldenTrunk)
		}
		select {
		case got := <-first:
			t.Fatalf("first PrepareRun returned before release: %+v", got)
		default:
		}

		writeFile(t, release, "", 0o644)
		select {
		case got := <-first:
			if got.err != nil || got.base != goldenTrunk {
				t.Errorf("first PrepareRun = %s, %v; want %s", got.base, got.err, goldenTrunk)
			}
		case <-time.After(30 * time.Second):
			t.Fatal("first PrepareRun did not return after release")
		}
		content, err := os.ReadFile(log)
		if err != nil {
			t.Fatal(err)
		}
		fetches := 0
		for _, line := range strings.Split(string(content), "\n") {
			if strings.Contains(line, runA) && strings.Contains(line, " fetch ") {
				fetches++
			}
		}
		if fetches != 1 {
			t.Errorf("run A fetched %d times, want 1:\n%s", fetches, content)
		}
	})
}

func waitFor(t *testing.T, path string, limit time.Duration) {
	t.Helper()
	deadline := time.Now().Add(limit)
	for {
		if _, err := os.Stat(path); err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s did not appear within %v", path, limit)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// New requires an absolute, existing, real root directory and a resolver, and
// gives Git an empty scratch home under it.
func TestWorkspaceBaseNew(t *testing.T) {
	sources := fixtureSources{}
	file := filepath.Join(t.TempDir(), "file")
	writeFile(t, file, "x", 0o644)
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(t.TempDir(), link); err != nil {
		t.Fatal(err)
	}
	dirty := t.TempDir()
	writeFile(t, filepath.Join(dirty, "git-home", "git", "attributes"), "* diff=decoy\n", 0o644)

	for _, c := range []struct {
		name string
		opts Options
	}{
		{"relative root", Options{Root: "relative/root", Sources: sources}},
		{"empty root", Options{Root: "", Sources: sources}},
		{"missing root", Options{Root: filepath.Join(t.TempDir(), "missing"), Sources: sources}},
		{"root is a file", Options{Root: file, Sources: sources}},
		{"root is a symlink", Options{Root: link, Sources: sources}},
		{"uncleaned root", Options{Root: t.TempDir() + "/./", Sources: sources}},
		{"no resolver", Options{Root: t.TempDir()}},
		{"git home not empty", Options{Root: dirty, Sources: sources}},
	} {
		t.Run(c.name, func(t *testing.T) {
			if _, err := New(c.opts); err == nil {
				t.Errorf("New(%+v) succeeded, want an error", c.opts)
			}
		})
	}
	t.Run("valid root", func(t *testing.T) {
		manager, root := newTestManager(t, sources)
		if names := dirNames(t, root); strings.Join(names, ",") != "git-home" {
			t.Errorf("root holds %v, want only git-home", names)
		}
		if names := dirNames(t, manager.git.home); len(names) != 0 {
			t.Errorf("git home holds %v", names)
		}
		again, err := New(Options{Root: root, Sources: sources})
		if err != nil || again.git.home != manager.git.home {
			t.Errorf("second New on the same root = %v", err)
		}
	})
}
