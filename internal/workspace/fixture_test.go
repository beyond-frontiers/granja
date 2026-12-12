package workspace

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// fixtureGit is the system git the fixtures use, resolved before any test
// changes PATH. Fixtures run it with their own isolated environment, never
// through the code under test.
var fixtureGit string

func TestMain(m *testing.M) {
	path, err := exec.LookPath("git")
	if err != nil {
		fmt.Fprintln(os.Stderr, "workspace tests need git on PATH:", err)
		os.Exit(1)
	}
	fixtureGit = path
	os.Exit(m.Run())
}

// Fixed run IDs (canonical lowercase UUIDs).
const (
	runA = "0b6f6a3e-1c2d-4e5f-8a9b-00000000000a"
	runB = "0b6f6a3e-1c2d-4e5f-8a9b-00000000000b"
	runC = "0b6f6a3e-1c2d-4e5f-8a9b-00000000000c"
)

// goldenTrunk is the seed commit of every dirty source: fixture identities and
// dates are fixed, so it is a constant (git 2.46.0; the commit format is stable).
const goldenTrunk = "f07a84a85b415347172efc724c8e8b0a3cea5ece"

func fixtureEnv() []string {
	return []string{
		"GIT_CONFIG_GLOBAL=" + os.DevNull,
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_OPTIONAL_LOCKS=0",
		"HOME=/nonexistent-granja-fixture-home",
		"XDG_CONFIG_HOME=/nonexistent-granja-fixture-home",
		"LC_ALL=C",
		"PATH=/usr/bin:/bin",
		"GIT_AUTHOR_NAME=Fixture",
		"GIT_AUTHOR_EMAIL=fixture@example.invalid",
		"GIT_AUTHOR_DATE=1700000000 +0000",
		"GIT_COMMITTER_NAME=Fixture",
		"GIT_COMMITTER_EMAIL=fixture@example.invalid",
		"GIT_COMMITTER_DATE=1700000000 +0000",
	}
}

// fixtureRun runs fixture git in dir and returns its exit code and trimmed stdout.
func fixtureRun(t *testing.T, dir string, args ...string) (int, string) {
	t.Helper()
	cmd := exec.Command(fixtureGit, args...)
	cmd.Dir = dir
	cmd.Env = fixtureEnv()
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		if exit, ok := err.(*exec.ExitError); ok {
			return exit.ExitCode(), strings.TrimSpace(string(out))
		}
		t.Fatalf("fixture git %v: %v", args, err)
	}
	return 0, strings.TrimSpace(string(out))
}

// fixtureGitOK runs fixture git and fails the test unless it exits 0.
func fixtureGitOK(t *testing.T, dir string, args ...string) string {
	t.Helper()
	code, out := fixtureRun(t, dir, args...)
	if code != 0 {
		t.Fatalf("fixture git %v in %s: exit %d", args, dir, code)
	}
	return out
}

func writeFile(t *testing.T, path, content string, mode os.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), mode); err != nil {
		t.Fatal(err)
	}
}

// sourceFixture is an operator's source repository: default branch trunk,
// checked-out HEAD on feature (not the named branch), a release branch that
// nobody has checked out, no remote, and a dirty working tree (an unstaged edit
// and an untracked file).
type sourceFixture struct {
	dir     string
	trunk   string
	feature string
	release string
}

func newDirtySource(t *testing.T) sourceFixture {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "source")
	fixtureGitOK(t, filepath.Dir(dir), "init", "-q", "-b", "trunk", dir)
	writeFile(t, filepath.Join(dir, "a.txt"), "alpha\n", 0o644)
	writeFile(t, filepath.Join(dir, "dir", "check.sh"), "#!/bin/sh\nexit 0\n", 0o755)
	fixtureGitOK(t, dir, "add", "-A")
	fixtureGitOK(t, dir, "commit", "-q", "-m", "seed")
	fixtureGitOK(t, dir, "branch", "release")
	fixtureGitOK(t, dir, "checkout", "-q", "release")
	writeFile(t, filepath.Join(dir, "r.txt"), "release\n", 0o644)
	fixtureGitOK(t, dir, "add", "r.txt")
	fixtureGitOK(t, dir, "commit", "-q", "-m", "release")
	fixtureGitOK(t, dir, "checkout", "-q", "trunk")
	fixtureGitOK(t, dir, "checkout", "-q", "-b", "feature")
	writeFile(t, filepath.Join(dir, "f.txt"), "feature\n", 0o644)
	fixtureGitOK(t, dir, "add", "f.txt")
	fixtureGitOK(t, dir, "commit", "-q", "-m", "feature")
	writeFile(t, filepath.Join(dir, "a.txt"), "alpha\nunstaged edit\n", 0o644)
	writeFile(t, filepath.Join(dir, "u.txt"), "untracked\n", 0o644)

	src := sourceFixture{
		dir:     dir,
		trunk:   fixtureGitOK(t, dir, "rev-parse", "refs/heads/trunk"),
		feature: fixtureGitOK(t, dir, "rev-parse", "refs/heads/feature"),
		release: fixtureGitOK(t, dir, "rev-parse", "refs/heads/release"),
	}
	if head := fixtureGitOK(t, dir, "symbolic-ref", "HEAD"); head != "refs/heads/feature" {
		t.Fatalf("fixture HEAD is %s, want refs/heads/feature", head)
	}
	if remotes := fixtureGitOK(t, dir, "remote"); remotes != "" {
		t.Fatalf("fixture source has remotes: %q", remotes)
	}
	if status := fixtureGitOK(t, dir, "status", "--porcelain"); status != "M a.txt\n?? u.txt" {
		t.Fatalf("fixture source status = %q, want an unstaged edit and an untracked file", status)
	}
	if src.trunk == src.feature || src.trunk == src.release || src.feature == src.release {
		t.Fatalf("fixture branches are not distinct: %+v", src)
	}
	return src
}

// advanceBranch adds a commit on top of branch without touching the working
// tree, the index or HEAD, and returns the new tip.
func advanceBranch(t *testing.T, dir, branch string) string {
	t.Helper()
	old := fixtureGitOK(t, dir, "rev-parse", "refs/heads/"+branch)
	next := fixtureGitOK(t, dir, "commit-tree", old+"^{tree}", "-p", old, "-m", "advance "+branch)
	fixtureGitOK(t, dir, "update-ref", "refs/heads/"+branch, next, old)
	return next
}

// fixtureSources is the test-only SourceResolver (Q2): project ID → source.
type fixtureSources map[string]Source

func (s fixtureSources) Source(_ context.Context, projectID string) (Source, error) {
	source, ok := s[projectID]
	if !ok {
		return Source{}, fmt.Errorf("fixture: unknown project %q", projectID)
	}
	return source, nil
}

func newTestManager(t *testing.T, sources SourceResolver) (*Manager, string) {
	t.Helper()
	root := t.TempDir()
	manager, err := New(Options{Root: root, Sources: sources})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return manager, root
}

func runRepository(root, runID string) string {
	return filepath.Join(root, "runs", runID, "repo.git")
}

// treeDigest describes every entry under root, .git included: directories with
// their mode, symlinks with their target, files with their mode and SHA-256.
func treeDigest(t *testing.T, root string) map[string]string {
	t.Helper()
	digest := map[string]string{}
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		switch {
		case info.Mode()&fs.ModeSymlink != 0:
			target, err := os.Readlink(path)
			if err != nil {
				return err
			}
			digest[rel] = "link " + target
		case info.IsDir():
			digest[rel] = fmt.Sprintf("dir %v", info.Mode())
		default:
			content, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			sum := sha256.Sum256(content)
			digest[rel] = fmt.Sprintf("file %v %s", info.Mode(), hex.EncodeToString(sum[:]))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("digest %s: %v", root, err)
	}
	return digest
}

func assertSameDigest(t *testing.T, what string, before, after map[string]string) {
	t.Helper()
	var changes []string
	for path, was := range before {
		if now, ok := after[path]; !ok {
			changes = append(changes, "removed "+path)
		} else if now != was {
			changes = append(changes, "changed "+path)
		}
	}
	for path := range after {
		if _, ok := before[path]; !ok {
			changes = append(changes, "added "+path)
		}
	}
	sort.Strings(changes)
	if len(changes) != 0 {
		t.Errorf("%s changed: %s", what, strings.Join(changes, ", "))
	}
}

func dirNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read %s: %v", dir, err)
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

func assertAbsent(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Lstat(path); !os.IsNotExist(err) {
		t.Errorf("%s exists (err=%v), want absent", path, err)
	}
}

// writeShim writes an executable /bin/sh script named git into a new directory.
func writeShim(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "git")
	writeFile(t, path, "#!/bin/sh\n"+body+"\n", 0o755)
	return path
}
