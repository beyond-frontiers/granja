package workspace

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"
)

// Expected literals (artifacts/loop/task-008/008c/golden.log: golden.sh builds the same
// fixture and applies proposal §4's recipe with shell Git, outside the code under test;
// identical over fresh repositories and on git 2.46.0 and 2.54.0).
const (
	integrateTrunk = "f52222bba7e221ea71662ebfc2905c6592b779ec"
	integrateP1    = "073dca0e832eb280e5e7674860b01afd7fb75713"
	integrateP2    = "7d48c43ddb838b7e354709efb6b78aa43ab88f75"
	integrateP3    = "849e23c14a30860494299aaaccab0355cf918add"
	integrateP1Tip = "0171a7b6004f630b60687f3500ef79f05bd4cbf5"
	integrateC1    = "d1e848904523b1143843d4414331a75ece90c132"
	integrateC2    = "dfce598eb4cd90bb2f71d787de7227d38927fa94"
	// goldenM1 = merge(p1, p2): Integrate(trunk, [p1, p2]).
	goldenM1 = "97eb03d983111bbcadfad677645fc981af69d838"
	// goldenM2 = merge(M1, p3): Integrate(trunk, [p1, p2, p3]), the golden commit ID.
	goldenM2 = "609e00571902fe99524793a60fe3e6e6d5b562ef"
	// goldenR1 = merge(p3, p2): Integrate(trunk, [p3, p2, p1]); p1 is skipped.
	goldenR1 = "f4ba9a1700f9494f84d0e9a12d36aa613d243df9"

	goldenM1Commit = "tree 1a82b0077fbd767194ef3c42d7260cf532c6eb1a\n" +
		"parent " + integrateP1 + "\n" +
		"parent " + integrateP2 + "\n" +
		"author Granja <granja@localhost> 1700000300 +0000\n" +
		"committer Granja <granja@localhost> 1700000300 +0000\n" +
		"\n" +
		"granja: integrate " + integrateP2
	goldenM2Commit = "tree 4141c1710c703c68580cf8c14ef6b6bb6adf41d3\n" +
		"parent " + goldenM1 + "\n" +
		"parent " + integrateP3 + "\n" +
		"author Granja <granja@localhost> 1700000300 +0000\n" +
		"committer Granja <granja@localhost> 1700000300 +0000\n" +
		"\n" +
		"granja: integrate " + integrateP3
)

// integration is a run repository prepared through PrepareRun from a source built exactly
// like golden.sh, with every source branch fetched into the test's own run repository
// under refs/fixture/<branch>:
//
//	trunk  seed (1700000000)
//	p1     trunk + p1.txt (…100)          p2  trunk + p2.txt (…300)
//	p3     p1 + p3.txt (…200)             p1-tip  p1 + p1-extra.txt (…400), never accepted
//	c1, c2 trunk with conflicting edits of shared.txt line 2 (…500, …600)
type integration struct {
	manager *Manager
	root    string
	repo    string
	source  string
}

func newIntegrationSource(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "source")
	fixtureGitOK(t, filepath.Dir(dir), "init", "-q", "-b", "trunk", dir)
	commit := func(branch, from string, date int64, message string, files map[string]string) {
		t.Helper()
		if branch != "trunk" {
			fixtureGitOK(t, dir, "checkout", "-q", "-b", branch, from)
		}
		for name, content := range files {
			writeFile(t, filepath.Join(dir, name), content, 0o644)
		}
		fixtureGitOK(t, dir, "add", "-A")
		cmd := exec.Command(fixtureGit, "commit", "-q", "-m", message)
		cmd.Dir = dir
		cmd.Env = append(fixtureEnv(), fmt.Sprintf("GIT_AUTHOR_DATE=%d +0000", date), fmt.Sprintf("GIT_COMMITTER_DATE=%d +0000", date))
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("fixture commit %s: %v\n%s", branch, err, out)
		}
	}
	commit("trunk", "", 1700000000, "seed", map[string]string{"README": "seed\n", "shared.txt": "line 1\nline 2\nline 3\n"})
	commit("p1", "trunk", 1700000100, "p1", map[string]string{"p1.txt": "p1\n"})
	commit("p2", "trunk", 1700000300, "p2", map[string]string{"p2.txt": "p2\n"})
	commit("p3", "p1", 1700000200, "p3", map[string]string{"p3.txt": "p3\n"})
	commit("p1-tip", "p1", 1700000400, "p1 unaccepted", map[string]string{"p1-extra.txt": "unaccepted\n"})
	commit("c1", "trunk", 1700000500, "c1", map[string]string{"shared.txt": "line 1\nline 2 from c1\nline 3\n"})
	commit("c2", "trunk", 1700000600, "c2", map[string]string{"shared.txt": "line 1\nline 2 from c2\nline 3\n"})
	fixtureGitOK(t, dir, "checkout", "-q", "trunk")
	return dir
}

func newIntegration(t *testing.T) integration {
	t.Helper()
	source := newIntegrationSource(t)
	manager, root := newTestManager(t, fixtureSources{"p": {Path: source, DefaultBranch: "trunk"}})
	base, err := manager.PrepareRun(context.Background(), runA, "p", "trunk")
	if err != nil {
		t.Fatalf("PrepareRun: %v", err)
	}
	if base != integrateTrunk {
		t.Fatalf("base = %s, want %s", base, integrateTrunk)
	}
	repo := runRepository(root, runA)
	fixtureGitOK(t, repo, "fetch", "-q", "--no-tags", source, "+refs/heads/*:refs/fixture/*")
	for branch, want := range map[string]string{
		"trunk": integrateTrunk, "p1": integrateP1, "p2": integrateP2, "p3": integrateP3,
		"p1-tip": integrateP1Tip, "c1": integrateC1, "c2": integrateC2,
	} {
		if got := fixtureGitOK(t, repo, "rev-parse", "refs/fixture/"+branch); got != want {
			t.Fatalf("fixture %s = %s, want the golden.sh literal %s", branch, got, want)
		}
	}
	return integration{manager: manager, root: root, repo: repo, source: source}
}

func (f integration) integrate(t *testing.T, base string, heads ...string) (Integration, error) {
	t.Helper()
	return Integrate(context.Background(), f.manager.git, f.repo, base, heads)
}

// isAncestorExit is `git merge-base --is-ancestor` run by fixture git: the brief's observation.
func (f integration) isAncestorExit(t *testing.T, ancestor, descendant string) int {
	t.Helper()
	code, _ := fixtureRun(t, f.repo, "merge-base", "--is-ancestor", ancestor, descendant)
	return code
}

// commitObjects lists every commit object in the repository, sorted.
func commitObjects(t *testing.T, repo string) []string {
	t.Helper()
	var commits []string
	for _, line := range strings.Split(fixtureGitOK(t, repo, "cat-file", "--batch-all-objects", "--batch-check=%(objecttype) %(objectname)"), "\n") {
		if kind, oid, _ := strings.Cut(line, " "); kind == "commit" {
			commits = append(commits, oid)
		}
	}
	sort.Strings(commits)
	return commits
}

// repositoryState digests everything in the run repository except its object store:
// HEAD, refs, packed-refs, logs, config and any merge state (MERGE_HEAD, index, …).
func repositoryState(t *testing.T, repo string) map[string]string {
	t.Helper()
	state := treeDigest(t, repo)
	for path := range state {
		if path == "objects" || strings.HasPrefix(path, "objects"+string(filepath.Separator)) {
			delete(state, path)
		}
	}
	return state
}

func added(before, after []string) []string {
	var out []string
	for _, oid := range after {
		if !slices.Contains(before, oid) {
			out = append(out, oid)
		}
	}
	return out
}

// Prerequisite order (ancestry half): a consumer's input is built from its producers'
// accepted heads only. The accepted head is an ancestor of the input (exit 0); the
// producer's later, unaccepted commit on top of it — present in the run repository under
// a ref — is not (exit 1).
func TestWorkspaceIntegratePrerequisiteOrder(t *testing.T) {
	f := newIntegration(t)
	if code := f.isAncestorExit(t, integrateP1, integrateP1Tip); code != 0 {
		t.Fatalf("fixture: p1-tip does not sit on top of p1 (exit %d)", code)
	}

	t.Run("one producer", func(t *testing.T) {
		input, err := f.integrate(t, integrateTrunk, integrateP1)
		if err != nil {
			t.Fatalf("Integrate: %v", err)
		}
		if input.Head != integrateP1 {
			t.Errorf("input = %s, want the accepted head %s (fast-forward)", input.Head, integrateP1)
		}
		if code := f.isAncestorExit(t, integrateP1, input.Head); code != 0 {
			t.Errorf("merge-base --is-ancestor <accepted head> <input> exit %d, want 0", code)
		}
		if code := f.isAncestorExit(t, integrateP1Tip, input.Head); code != 1 {
			t.Errorf("merge-base --is-ancestor <unaccepted head> <input> exit %d, want 1", code)
		}
	})
	t.Run("two producers", func(t *testing.T) {
		input, err := f.integrate(t, integrateTrunk, integrateP1, integrateP2)
		if err != nil {
			t.Fatalf("Integrate: %v", err)
		}
		if input.Head != goldenM1 {
			t.Errorf("input = %s, want %s", input.Head, goldenM1)
		}
		for _, accepted := range []string{integrateP1, integrateP2} {
			if code := f.isAncestorExit(t, accepted, input.Head); code != 0 {
				t.Errorf("merge-base --is-ancestor %s <input> exit %d, want 0", accepted, code)
			}
		}
		if code := f.isAncestorExit(t, integrateP1Tip, input.Head); code != 1 {
			t.Errorf("merge-base --is-ancestor <unaccepted head> <input> exit %d, want 1", code)
		}
		if parents := fixtureGitOK(t, f.repo, "rev-list", "--parents", "-n", "1", input.Head); parents != goldenM1+" "+integrateP1+" "+integrateP2 {
			t.Errorf("input commit and parents = %q, want %s with parents %s %s", parents, goldenM1, integrateP1, integrateP2)
		}
	})
	t.Run("no producers", func(t *testing.T) {
		input, err := f.integrate(t, integrateTrunk)
		if err != nil {
			t.Fatalf("Integrate: %v", err)
		}
		if input.Head != integrateTrunk || len(input.Heads) != 0 {
			t.Errorf("input = %+v, want the base %s and no heads", input, integrateTrunk)
		}
	})
}

// Conflict: conflicting heads give IntegrationConflictError{Left, Right, Paths}; nothing is
// written outside the object store (no ref, no MERGE_HEAD, no index, HEAD still unborn) and
// the source repository's status is unchanged.
func TestWorkspaceIntegrateConflict(t *testing.T) {
	f := newIntegration(t)
	sourceStatus := fixtureGitOK(t, f.source, "status", "--porcelain")
	sourceBefore := treeDigest(t, f.source)

	for _, tc := range []struct {
		name  string
		heads []string
		left  string
	}{
		{"two producers", []string{integrateC1, integrateC2}, integrateC1},
		{"after an integration commit", []string{integrateP1, integrateC1, integrateC2}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stateBefore := repositoryState(t, f.repo)
			refsBefore := fixtureGitOK(t, f.repo, "for-each-ref", "--format=%(refname) %(objectname)")

			result, err := f.integrate(t, integrateTrunk, tc.heads...)
			var conflict *IntegrationConflictError
			if !errors.As(err, &conflict) {
				t.Fatalf("Integrate = %+v, %v; want *IntegrationConflictError", result, err)
			}
			if result.Head != "" || result.Heads != nil {
				t.Errorf("result = %+v, want none", result)
			}
			left := tc.left
			if left == "" {
				// The integration so far: merge(p1, c1), a Granja commit.
				left = fixtureGitOK(t, f.repo, "rev-parse", conflict.Left)
				if parents := fixtureGitOK(t, f.repo, "rev-list", "--parents", "-n", "1", left); parents != left+" "+integrateP1+" "+integrateC1 {
					t.Errorf("conflict Left %s has parents %q, want p1 and c1", left, parents)
				}
			}
			if conflict.Left != left || conflict.Right != integrateC2 || !slices.Equal(conflict.Paths, []string{"shared.txt"}) {
				t.Errorf("conflict = %+v, want Left %s, Right %s, Paths [shared.txt]", *conflict, left, integrateC2)
			}

			for _, name := range []string{"MERGE_HEAD", "AUTO_MERGE", "ORIG_HEAD", "index", "MERGE_MSG"} {
				assertAbsent(t, filepath.Join(f.repo, name))
			}
			if code, _ := fixtureRun(t, f.repo, "rev-parse", "--verify", "-q", "HEAD"); code == 0 {
				t.Errorf("run repository HEAD resolves; want it unborn")
			}
			assertSameDigest(t, "run repository outside objects/", stateBefore, repositoryState(t, f.repo))
			if refs := fixtureGitOK(t, f.repo, "for-each-ref", "--format=%(refname) %(objectname)"); refs != refsBefore {
				t.Errorf("refs changed:\n%s\nwant:\n%s", refs, refsBefore)
			}
		})
	}
	if status := fixtureGitOK(t, f.source, "status", "--porcelain"); status != sourceStatus {
		t.Errorf("source status = %q, want %q", status, sourceStatus)
	}
	assertSameDigest(t, "source repository", sourceBefore, treeDigest(t, f.source))
}

// Determinism: Integrate(trunk, [p1, p2, p3]) — two heads sharing the base and a third that
// includes one of them — is the golden commit ID with the exact commit text golden.sh
// computed, on every repetition (heads in the order given), after a wall-clock second
// boundary, and in a fresh repository.
func TestWorkspaceIntegrateGolden(t *testing.T) {
	f := newIntegration(t)
	want := Integration{Head: goldenM2, Heads: []string{integrateP1, integrateP2, integrateP3}}
	check := func(t *testing.T, f integration, label string) {
		t.Helper()
		got, err := f.integrate(t, integrateTrunk, integrateP1, integrateP2, integrateP3)
		if err != nil {
			t.Fatalf("%s: Integrate: %v", label, err)
		}
		if got.Head != want.Head || !slices.Equal(got.Heads, want.Heads) {
			t.Fatalf("%s: Integrate = %+v, want %+v", label, got, want)
		}
	}

	t.Run("repeated runs", func(t *testing.T) {
		for i := range 20 {
			check(t, f, fmt.Sprintf("run %d", i+1))
		}
	})
	t.Run("commit text", func(t *testing.T) {
		check(t, f, "integrate")
		for oid, text := range map[string]string{goldenM1: goldenM1Commit, goldenM2: goldenM2Commit} {
			if got := fixtureGitOK(t, f.repo, "cat-file", "commit", oid); got != text {
				t.Errorf("commit %s:\n%s\nwant:\n%s", oid, got, text)
			}
		}
	})
	t.Run("across a second boundary", func(t *testing.T) {
		start := time.Now().Unix()
		for time.Now().Unix() == start {
			time.Sleep(10 * time.Millisecond)
		}
		check(t, f, "after the boundary")
	})
	t.Run("fresh repository", func(t *testing.T) {
		check(t, newIntegration(t), "fresh repository")
	})
}

// fixtureBranchAt commits <branch>.txt on a new source branch from trunk with raw author and
// committer date date, fetches it into the run repository and returns its ID.
func (f integration) fixtureBranchAt(t *testing.T, branch, date string) string {
	t.Helper()
	fixtureGitOK(t, f.source, "checkout", "-q", "-b", branch, "trunk")
	writeFile(t, filepath.Join(f.source, branch+".txt"), branch+"\n", 0o644)
	fixtureGitOK(t, f.source, "add", branch+".txt")
	cmd := exec.Command(fixtureGit, "commit", "-q", "-m", branch)
	cmd.Dir = f.source
	cmd.Env = append(fixtureEnv(), "GIT_AUTHOR_DATE="+date, "GIT_COMMITTER_DATE="+date)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("fixture commit %s: %v\n%s", branch, err, out)
	}
	fixtureGitOK(t, f.source, "checkout", "-q", "trunk")
	fixtureGitOK(t, f.repo, "fetch", "-q", "--no-tags", f.source, "+refs/heads/"+branch+":refs/fixture/"+branch)
	return fixtureGitOK(t, f.repo, "rev-parse", "refs/fixture/"+branch)
}

// Commit date: an integration commit is dated at the later parent's committer instant, in
// UTC, whatever that instant is: a small epoch (below Git's 100000000 "bare number is a
// timestamp" rule) must not be read as a calendar date, and a parent's timezone is not kept.
func TestWorkspaceIntegrateCommitDate(t *testing.T) {
	f := newIntegration(t)
	for _, tc := range []struct {
		name                   string
		leftDate, rightDate    string
		wantLeftRaw, wantMerge string
	}{
		{"backdated parents", "@5 +0000", "@20070606 +0000", "5 +0000", "20070606 +0000"},
		{"later parent in +0200", "@1700000700 +0200", "@1700000650 +0000", "1700000700 +0200", "1700000700 +0000"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prefix := strings.ReplaceAll(tc.name, " ", "-")
			left := f.fixtureBranchAt(t, prefix+"-left", tc.leftDate)
			right := f.fixtureBranchAt(t, prefix+"-right", tc.rightDate)
			if got := fixtureGitOK(t, f.repo, "log", "-1", "--format=%cd", "--date=raw", left); got != tc.wantLeftRaw {
				t.Fatalf("fixture: left parent's raw committer date = %q, want %q", got, tc.wantLeftRaw)
			}
			got, err := f.integrate(t, integrateTrunk, left, right)
			if err != nil {
				t.Fatalf("Integrate: %v", err)
			}
			want := "tree " + fixtureGitOK(t, f.repo, "rev-parse", got.Head+"^{tree}") + "\n" +
				"parent " + left + "\n" +
				"parent " + right + "\n" +
				"author Granja <granja@localhost> " + tc.wantMerge + "\n" +
				"committer Granja <granja@localhost> " + tc.wantMerge + "\n" +
				"\n" +
				"granja: integrate " + right
			if text := fixtureGitOK(t, f.repo, "cat-file", "commit", got.Head); text != want {
				t.Errorf("integration commit:\n%s\nwant:\n%s", text, want)
			}
		})
	}
}

// merge-tree's result is classified strictly: a conflict needs exit 1 and a tree ID first; a
// clean merge needs exit 0 and exactly one tree ID. Any other shape (exit 1 without a tree, as
// for an unknown object; exit 0 with extra output; exit 128) is a plain error, never a conflict,
// and nothing is committed. A shim answers merge-tree, log and commit-tree.
func TestWorkspaceIntegrateMergeTreeOutput(t *testing.T) {
	const tree = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
	committed := strings.Repeat("1", 40)
	left, right := integrateC1, integrateC2
	for _, tc := range []struct {
		name      string
		mergeTree string // the shim's answer to merge-tree
		want      string // "error", "conflict" or "commit"
	}{
		{"exit 1 with empty stdout", "exit 1", "error"},
		{"exit 1 without a tree ID", `printf 'not-a-tree\0shared.txt\0'; exit 1`, "error"},
		{"exit 0 with extra output", `printf '%s\0shared.txt\0' ` + tree + `; exit 0`, "error"},
		{"exit 128", `printf '%s\0shared.txt\0' ` + tree + `; exit 128`, "error"},
		{"control: exit 1 with a tree ID is a conflict", `printf '%s\0shared.txt\0' ` + tree + `; exit 1`, "conflict"},
		{"control: exit 0 with one tree ID is committed", `printf '%s\0' ` + tree + `; exit 0`, "commit"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			log := filepath.Join(t.TempDir(), "calls.log")
			git := newTestGit(t, writeShim(t, "case \"$1\" in --version) exec '"+fixtureGit+"' \"$@\";; esac\n"+
				"echo \"$2\" >> '"+log+"'\n"+
				"case \"$2\" in merge-tree) "+tc.mergeTree+";; log) echo 1700000000;; commit-tree) echo "+committed+";; *) exit 99;; esac"))
			commit, err := mergeCommit(context.Background(), git, "/nonexistent-run-repository", left, right)
			content, readErr := os.ReadFile(log)
			if readErr != nil {
				t.Fatal(readErr)
			}
			calls := strings.Fields(string(content))
			var conflict *IntegrationConflictError
			switch tc.want {
			case "error":
				if err == nil || errors.As(err, &conflict) {
					t.Errorf("mergeCommit = %q, %v; want a plain error, not a conflict", commit, err)
				}
				if !slices.Equal(calls, []string{"merge-tree"}) {
					t.Errorf("git calls = %v, want only merge-tree (no commit-tree)", calls)
				}
			case "conflict":
				if !errors.As(err, &conflict) || conflict.Left != left || conflict.Right != right || !slices.Equal(conflict.Paths, []string{"shared.txt"}) {
					t.Errorf("mergeCommit = %q, %v; want a conflict on shared.txt", commit, err)
				}
				if !slices.Equal(calls, []string{"merge-tree"}) {
					t.Errorf("git calls = %v, want only merge-tree (no commit-tree)", calls)
				}
			case "commit":
				if err != nil || commit != committed {
					t.Errorf("mergeCommit = %q, %v; want %s", commit, err, committed)
				}
				if !slices.Equal(calls, []string{"merge-tree", "log", "log", "commit-tree"}) {
					t.Errorf("git calls = %v, want merge-tree, log, log, commit-tree", calls)
				}
			}
		})
	}
}

// Order: nine independent heads are integrated in exactly the order given — the first
// fast-forwards, each later one is the second parent of the next commit on the first-parent
// chain — and every repetition gives the same commit. (Nine heads, because Go's map order
// matches insertion order for a handful of keys most of the time; for nine it almost never
// does (about 1% of runs, measured), so five repetitions cannot all match by luck.)
func TestWorkspaceIntegrateOrder(t *testing.T) {
	f := newIntegration(t)
	var heads []string
	for i := 1; i <= 9; i++ {
		branch := fmt.Sprintf("h%d", i)
		fixtureGitOK(t, f.source, "checkout", "-q", "-b", branch, "trunk")
		writeFile(t, filepath.Join(f.source, branch+".txt"), branch+"\n", 0o644)
		fixtureGitOK(t, f.source, "add", branch+".txt")
		fixtureGitOK(t, f.source, "commit", "-q", "-m", branch)
		fixtureGitOK(t, f.repo, "fetch", "-q", "--no-tags", f.source, "+refs/heads/"+branch+":refs/fixture/"+branch)
		heads = append(heads, fixtureGitOK(t, f.repo, "rev-parse", "refs/fixture/"+branch))
	}
	fixtureGitOK(t, f.source, "checkout", "-q", "trunk")

	var first string
	for run := 1; run <= 5; run++ {
		got, err := f.integrate(t, integrateTrunk, heads...)
		if err != nil {
			t.Fatalf("run %d: Integrate: %v", run, err)
		}
		if run == 1 {
			first = got.Head
			var merged []string
			for _, line := range strings.Split(fixtureGitOK(t, f.repo, "rev-list", "--first-parent", "--parents", got.Head, "^"+heads[0]), "\n") {
				if fields := strings.Fields(line); len(fields) == 3 {
					merged = append(merged, fields[2])
				} else {
					t.Fatalf("first-parent chain entry %q is not a two-parent commit", line)
				}
			}
			slices.Reverse(merged)
			if !slices.Equal(merged, heads[1:]) {
				t.Fatalf("second parents along the first-parent chain = %v, want the heads after the first in order %v", merged, heads[1:])
			}
		}
		if got.Head != first || !slices.Equal(got.Heads, heads) {
			t.Fatalf("run %d: Integrate = %+v, want head %s with the heads in order", run, got, first)
		}
	}
}

// Fast-forward and skip: a serial chain never creates a commit; a head the integration
// already contains is skipped; only diverged heads get a merge commit.
func TestWorkspaceIntegrateFastForward(t *testing.T) {
	f := newIntegration(t)
	for _, tc := range []struct {
		name       string
		heads      []string
		head       string
		newCommits []string
	}{
		{"serial chain", []string{integrateP1, integrateP3}, integrateP3, nil},
		{"contained head skipped", []string{integrateP3, integrateP1}, integrateP3, nil},
		{"same head twice", []string{integrateP2, integrateP2}, integrateP2, nil},
		{"base as a head", []string{integrateTrunk, integrateP1}, integrateP1, nil},
		{"one merge, contained head skipped", []string{integrateP3, integrateP2, integrateP1}, goldenR1, []string{goldenR1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := commitObjects(t, f.repo)
			got, err := f.integrate(t, integrateTrunk, tc.heads...)
			if err != nil {
				t.Fatalf("Integrate: %v", err)
			}
			if got.Head != tc.head || !slices.Equal(got.Heads, tc.heads) {
				t.Errorf("Integrate = %+v, want head %s with heads %v", got, tc.head, tc.heads)
			}
			if created := added(before, commitObjects(t, f.repo)); !slices.Equal(created, tc.newCommits) {
				t.Errorf("new commit objects = %v, want %v", created, tc.newCommits)
			}
		})
	}
}

// Ancestry: `merge-base --is-ancestor` exit 0 is an ancestor, 1 is not, and anything else
// (128 for an unknown object) is an error, never "not an ancestor".
func TestWorkspaceIntegrateAncestry(t *testing.T) {
	f := newIntegration(t)
	ctx := context.Background()
	absent := strings.Repeat("0", 39) + "1"
	if code := f.isAncestorExit(t, absent, integrateTrunk); code != 128 {
		t.Fatalf("positive control: fixture git exit %d for an unknown object, want 128", code)
	}
	for _, tc := range []struct {
		name, ancestor, descendant string
		want                       bool
		wantErr                    bool
	}{
		{"ancestor", integrateTrunk, integrateP1, true, false},
		{"same commit", integrateP1, integrateP1, true, false},
		{"not an ancestor", integrateP1, integrateTrunk, false, false},
		{"diverged", integrateP1, integrateP2, false, false},
		{"unknown ancestor", absent, integrateTrunk, false, true},
		{"unknown descendant", integrateTrunk, absent, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := isAncestor(ctx, f.manager.git, f.repo, tc.ancestor, tc.descendant)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("isAncestor = %v, nil; want an error", got)
				}
				if got := exitCode(err); got != 128 {
					t.Errorf("error %v has exit %d, want 128", err, got)
				}
				return
			}
			if err != nil || got != tc.want {
				t.Errorf("isAncestor = %v, %v; want %v, nil", got, err, tc.want)
			}
		})
	}
}

// Inputs are full IDs of commit objects in the run repository: names, abbreviations, absent
// objects, trees, blobs and annotated tags are ErrUnknownCommit, checked before anything is
// merged, so an invalid head after mergeable ones writes no commit.
func TestWorkspaceIntegrateInput(t *testing.T) {
	f := newIntegration(t)
	fixtureGitOK(t, f.repo, "tag", "-a", "fixture-tag", "-m", "tag", integrateP2)
	tag := fixtureGitOK(t, f.repo, "rev-parse", "refs/tags/fixture-tag")
	tree := fixtureGitOK(t, f.repo, "rev-parse", integrateP2+"^{tree}")
	blob := fixtureGitOK(t, f.repo, "rev-parse", integrateP2+":p2.txt")
	absent := strings.Repeat("0", 39) + "1"
	for _, tc := range []struct{ name, bad string }{
		{"ref name", "refs/fixture/p2"},
		{"HEAD", "HEAD"},
		{"abbreviated", integrateP2[:12]},
		{"absent object", absent},
		{"tree", tree},
		{"blob", blob},
		{"annotated tag", tag},
		{"empty", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := commitObjects(t, f.repo)
			_, err := f.integrate(t, integrateTrunk, integrateP1, integrateC1, tc.bad)
			wantError(t, err, ErrUnknownCommit)
			_, err = f.integrate(t, tc.bad, integrateP1)
			wantError(t, err, ErrUnknownCommit)
			if created := added(before, commitObjects(t, f.repo)); len(created) != 0 {
				t.Errorf("new commit objects %v, want none", created)
			}
		})
	}
	t.Run("upper-case IDs are normalized", func(t *testing.T) {
		got, err := f.integrate(t, strings.ToUpper(integrateTrunk), strings.ToUpper(integrateP1), strings.ToUpper(integrateP2))
		if err != nil {
			t.Fatalf("Integrate: %v", err)
		}
		if got.Head != goldenM1 || !slices.Equal(got.Heads, []string{integrateP1, integrateP2}) {
			t.Errorf("Integrate = %+v, want %s with lower-case heads", got, goldenM1)
		}
	})
}

// Task-level integration over recorded values: the candidate must be a commit in the run
// repository that descends from the attempt's input commit, and Integrate(base, accepted
// heads ∪ candidate in plan position order) must be conflict-free.
func TestWorkspaceIntegrateTask(t *testing.T) {
	f := newIntegration(t)
	ctx := context.Background()
	absent := strings.Repeat("0", 39) + "1"
	check := func(task taskCandidate, accepted ...planHead) (Integration, error) {
		return checkTaskIntegration(ctx, f.manager.git, f.repo, task, accepted)
	}

	for _, tc := range []struct {
		name     string
		task     taskCandidate
		accepted []planHead
		want     Integration
	}{
		{"first task", taskCandidate{base: integrateTrunk, input: integrateTrunk, candidate: integrateP1, position: 1}, nil,
			Integration{Head: integrateP1, Heads: []string{integrateP1}}},
		{"candidate between accepted heads in plan position order",
			taskCandidate{base: integrateTrunk, input: integrateTrunk, candidate: integrateP2, position: 2},
			[]planHead{{position: 3, head: integrateP3}, {position: 1, head: integrateP1}},
			Integration{Head: goldenM2, Heads: []string{integrateP1, integrateP2, integrateP3}}},
		{"consumer candidate on its producer's head",
			taskCandidate{base: integrateTrunk, input: integrateP1, candidate: integrateP3, position: 5},
			[]planHead{{position: 4, head: integrateP1}},
			Integration{Head: integrateP3, Heads: []string{integrateP1, integrateP3}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := check(tc.task, tc.accepted...)
			if err != nil {
				t.Fatalf("checkTaskIntegration: %v", err)
			}
			if got.Head != tc.want.Head || !slices.Equal(got.Heads, tc.want.Heads) {
				t.Errorf("checkTaskIntegration = %+v, want %+v", got, tc.want)
			}
		})
	}

	t.Run("candidate does not descend from its input", func(t *testing.T) {
		_, err := check(taskCandidate{base: integrateTrunk, input: integrateP2, candidate: integrateP1, position: 2})
		wantError(t, err, ErrCandidateNotDescendant)
	})
	t.Run("candidate not in the run repository", func(t *testing.T) {
		_, err := check(taskCandidate{base: integrateTrunk, input: integrateTrunk, candidate: absent, position: 1})
		wantError(t, err, ErrUnknownCommit)
	})
	t.Run("input not in the run repository", func(t *testing.T) {
		_, err := check(taskCandidate{base: integrateTrunk, input: absent, candidate: integrateP1, position: 1})
		wantError(t, err, ErrUnknownCommit)
	})
	t.Run("conflict with an accepted head", func(t *testing.T) {
		_, err := check(taskCandidate{base: integrateTrunk, input: integrateTrunk, candidate: integrateC2, position: 2},
			planHead{position: 1, head: integrateC1})
		var conflict *IntegrationConflictError
		if !errors.As(err, &conflict) {
			t.Fatalf("error = %v, want *IntegrationConflictError", err)
		}
		if conflict.Left != integrateC1 || conflict.Right != integrateC2 {
			t.Errorf("conflict = %+v, want Left c1, Right c2", *conflict)
		}
	})
	// The conflicting head after the candidate in plan order is an accepted head: Right is not
	// always the candidate.
	t.Run("conflict with an accepted head after the candidate", func(t *testing.T) {
		_, err := check(taskCandidate{base: integrateTrunk, input: integrateTrunk, candidate: integrateC1, position: 1},
			planHead{position: 2, head: integrateC2})
		var conflict *IntegrationConflictError
		if !errors.As(err, &conflict) {
			t.Fatalf("error = %v, want *IntegrationConflictError", err)
		}
		if conflict.Left != integrateC1 || conflict.Right != integrateC2 {
			t.Errorf("conflict = %+v, want Left c1 (the candidate), Right c2 (the accepted head)", *conflict)
		}
	})
	t.Run("two heads at one plan position", func(t *testing.T) {
		_, err := check(taskCandidate{base: integrateTrunk, input: integrateTrunk, candidate: integrateP2, position: 1},
			planHead{position: 1, head: integrateP1})
		if err == nil {
			t.Fatal("checkTaskIntegration accepted two heads at plan position 1")
		}
		var conflict *IntegrationConflictError
		if errors.Is(err, ErrUnknownCommit) || errors.As(err, &conflict) {
			t.Errorf("error = %v, want a plain error, neither ErrUnknownCommit nor a conflict", err)
		}
	})
}

// The runner adds the fixed Granja identity and date to commit-tree only; every other call
// of an integration keeps exactly the runner's environment (008a).
func TestWorkspaceIntegrateCommitEnvironment(t *testing.T) {
	f := newIntegration(t)
	log := filepath.Join(t.TempDir(), "calls.log")
	shim := writeShim(t, "{ echo \"=== $*\"; /usr/bin/env; } >> '"+log+"'\nexec '"+fixtureGit+"' \"$@\"")
	home := t.TempDir()
	git, err := newGit(shim, home)
	if err != nil {
		t.Fatalf("newGit: %v", err)
	}
	got, err := Integrate(context.Background(), git, f.repo, integrateTrunk, []string{integrateP1, integrateP2})
	if err != nil || got.Head != goldenM1 {
		t.Fatalf("Integrate = %+v, %v; want head %s", got, err, goldenM1)
	}

	runner := []string{
		"GIT_ALLOW_PROTOCOL=file",
		"GIT_ATTR_NOSYSTEM=1",
		"GIT_CEILING_DIRECTORIES=" + filepath.Dir(home),
		"GIT_CONFIG_GLOBAL=/dev/null",
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_NO_REPLACE_OBJECTS=1",
		"GIT_OPTIONAL_LOCKS=0",
		"GIT_TERMINAL_PROMPT=0",
		"HOME=" + home,
		"LC_ALL=C",
		"PATH=/usr/bin:/bin",
		"XDG_CONFIG_HOME=" + home,
	}
	identity := []string{
		"GIT_AUTHOR_DATE=@1700000300 +0000",
		"GIT_AUTHOR_EMAIL=granja@localhost",
		"GIT_AUTHOR_NAME=Granja",
		"GIT_COMMITTER_DATE=@1700000300 +0000",
		"GIT_COMMITTER_EMAIL=granja@localhost",
		"GIT_COMMITTER_NAME=Granja",
	}
	content, err := os.ReadFile(log)
	if err != nil {
		t.Fatal(err)
	}
	commitTrees := 0
	for _, call := range strings.Split(strings.TrimPrefix(string(content), "=== "), "\n=== ") {
		args, envText, _ := strings.Cut(call, "\n")
		var env []string
		for _, line := range strings.Split(strings.TrimSpace(envText), "\n") {
			name, _, _ := strings.Cut(line, "=")
			switch name {
			case "PWD", "SHLVL", "_", "OLDPWD": // added by the shim's shell
				continue
			}
			env = append(env, line)
		}
		want := slices.Clone(runner)
		if strings.Contains(" "+args+" ", " commit-tree ") {
			commitTrees++
			want = append(want, identity...)
		}
		sort.Strings(env)
		sort.Strings(want)
		if !slices.Equal(env, want) {
			t.Errorf("git %s environment:\n%s\nwant exactly:\n%s", args, strings.Join(env, "\n"), strings.Join(want, "\n"))
		}
	}
	if commitTrees != 1 {
		t.Errorf("commit-tree calls = %d, want 1", commitTrees)
	}
}
