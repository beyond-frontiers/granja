package workspace

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Expected literals (artifacts/loop/task-008/008b/literals.log: printf | git
// hash-object | shasum -a 256, computed outside the code under test).
const (
	checkExit0       = "#!/bin/sh\nexit 0\n"
	checkExit0Blob   = "039e4d0069c5c26909f86c505b9de66182e6d1f3"
	checkExit0SHA256 = "306c6ca7407560340797866e077e053627ad409277d1b9da58106fce4cf717cb"
	checkExit1       = "#!/bin/sh\nexit 1\n"
	checkExit1SHA256 = "275239824e00e61b0a220e61a41791c7e9b4bd726f8b0c27077a338f8131c9dc"
	runSh            = "run\n"
	runShBlob        = "f5bdd214e01603ecd6c83be9f66d88579c588ec6"
	runShSHA256      = "b5004f26a852b0d60ec1237432c1a33c2307ff2458c374d9d99749d045c7feb9"
	producedV1       = "#!/bin/sh\necho produced v1\n"
	producedV1Blob   = "24161aec9c0845a074c7a6f49c34a476fc6d1f42"
	producedV1SHA256 = "7b0c932d2710a8b7427b902a793d932b98b85deb38c8b08feef1cc73c2db419f"
	producedV2       = "#!/bin/sh\necho produced v2\n"
	producedV2SHA256 = "f1004d77e88cbaa0bcf93acee277022c014ecc564ce52516de6006d582faca33"
	capBlob          = "fc26db1cf2fd25ac90dbf93eef0ebb92b51e8850"
	capSHA256        = "8f990ba0b577b51cf009ea049368c16bbda1b21e1b93be07a824758bb253c39b"
	// sourceCap is the size cap, written independently of the code's constant.
	sourceCap = 1 << 20
	// gitlinkTarget is the commit a gitlink entry names; it exists nowhere.
	gitlinkTarget = "1111111111111111111111111111111111111111"
)

// containment is a run repository prepared through PrepareRun from a source
// whose trunk tree holds every entry kind the pinning rules distinguish:
//
//	check.sh      100644 checkExit0         a/b   100644      b 100644
//	checks/run.sh 100755 runSh              sub   160000 gitlink
//	leaf-out.sh   120000 -> <outside>/check.sh   (absolute, outside every repository)
//	leaf-in.sh    120000 -> check.sh             (inside the repository)
//	dir           120000 -> <outside>            (<outside>/check.sh exists on disk)
//	indir         120000 -> checks               (inside the repository)
//	cap/exact.bin 100644 sourceCap bytes    cap/over.bin 100644 sourceCap+1 bytes
//
// Two more commits reach the run repository through test-only fetches: the
// producer's accepted head (trunk + gen/check.sh producedV1) and a gate
// candidate on top of it that edits both check.sh (checkExit1) and
// gen/check.sh (producedV2).
type containment struct {
	manager  *Manager
	root     string
	repo     string
	outside  string
	base     string
	accepted string
	gate     string
}

func newContainment(t *testing.T) containment {
	t.Helper()
	outside := filepath.Join(t.TempDir(), "outside")
	writeFile(t, filepath.Join(outside, "check.sh"), checkExit0, 0o755)

	dir := filepath.Join(t.TempDir(), "source")
	fixtureGitOK(t, filepath.Dir(dir), "init", "-q", "-b", "trunk", dir)
	writeFile(t, filepath.Join(dir, "check.sh"), checkExit0, 0o644)
	writeFile(t, filepath.Join(dir, "checks", "run.sh"), runSh, 0o755)
	writeFile(t, filepath.Join(dir, "a", "b"), "a/b\n", 0o644)
	writeFile(t, filepath.Join(dir, "b"), "b\n", 0o644)
	writeFile(t, filepath.Join(dir, "cap", "exact.bin"), strings.Repeat("x", sourceCap), 0o644)
	writeFile(t, filepath.Join(dir, "cap", "over.bin"), strings.Repeat("x", sourceCap+1), 0o644)
	for link, target := range map[string]string{
		"leaf-out.sh": filepath.Join(outside, "check.sh"),
		"leaf-in.sh":  "check.sh",
		"dir":         outside,
		"indir":       "checks",
	} {
		if err := os.Symlink(target, filepath.Join(dir, link)); err != nil {
			t.Fatal(err)
		}
	}
	fixtureGitOK(t, dir, "add", "-A")
	fixtureGitOK(t, dir, "update-index", "--add", "--cacheinfo", "160000,"+gitlinkTarget+",sub")
	fixtureGitOK(t, dir, "commit", "-q", "-m", "seed")
	fixtureGitOK(t, dir, "checkout", "-q", "-b", "producer")
	writeFile(t, filepath.Join(dir, "gen", "check.sh"), producedV1, 0o755)
	fixtureGitOK(t, dir, "add", "gen/check.sh")
	fixtureGitOK(t, dir, "commit", "-q", "-m", "producer")
	fixtureGitOK(t, dir, "checkout", "-q", "-b", "gate")
	writeFile(t, filepath.Join(dir, "gen", "check.sh"), producedV2, 0o755)
	writeFile(t, filepath.Join(dir, "check.sh"), checkExit1, 0o644)
	fixtureGitOK(t, dir, "commit", "-q", "-a", "-m", "gate candidate")
	fixtureGitOK(t, dir, "checkout", "-q", "trunk")

	manager, root := newTestManager(t, fixtureSources{"p": {Path: dir, DefaultBranch: "trunk"}})
	base, err := manager.PrepareRun(context.Background(), runA, "p", "trunk")
	if err != nil {
		t.Fatalf("PrepareRun: %v", err)
	}
	repo := runRepository(root, runA)
	fixtureGitOK(t, repo, "fetch", "-q", "--no-tags", dir, "+refs/heads/producer:refs/fixture/producer", "+refs/heads/gate:refs/fixture/gate")
	c := containment{
		manager:  manager,
		root:     root,
		repo:     repo,
		outside:  outside,
		base:     base,
		accepted: fixtureGitOK(t, repo, "rev-parse", "refs/fixture/producer"),
		gate:     fixtureGitOK(t, repo, "rev-parse", "refs/fixture/gate"),
	}
	if trunk := fixtureGitOK(t, dir, "rev-parse", "refs/heads/trunk"); c.base != trunk {
		t.Fatalf("base = %s, want trunk %s", c.base, trunk)
	}
	for path, mode := range map[string]string{
		"check.sh": "100644", "checks": "040000", "leaf-out.sh": "120000", "leaf-in.sh": "120000",
		"dir": "120000", "indir": "120000", "sub": "160000",
	} {
		if got := strings.Fields(fixtureGitOK(t, repo, "ls-tree", c.base, "--", path)); len(got) == 0 || got[0] != mode {
			t.Fatalf("fixture entry %s = %v, want mode %s", path, got, mode)
		}
	}
	return c
}

func wantError(t *testing.T, err, target error) {
	t.Helper()
	if !errors.Is(err, target) {
		t.Fatalf("error = %v, want %v", err, target)
	}
}

// A regular file pins to its commit, canonical path, blob ID, SHA-256, size
// and bytes, read from Git objects; pinning reads only, so the run repository
// is byte-identical afterwards.
func TestWorkspaceSourcePinned(t *testing.T) {
	c := newContainment(t)
	ctx := context.Background()
	before := treeDigest(t, c.repo)

	for _, tc := range []struct {
		name, commit, path, blob, sha256, content string
	}{
		{"top-level file", c.base, "check.sh", checkExit0Blob, checkExit0SHA256, checkExit0},
		{"executable in a directory", c.base, "checks/run.sh", runShBlob, runShSHA256, runSh},
		{"upper-case commit ID", strings.ToUpper(c.base), "check.sh", checkExit0Blob, checkExit0SHA256, checkExit0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pinned, content, err := c.manager.PinSource(ctx, runA, tc.commit, tc.path)
			if err != nil {
				t.Fatalf("PinSource: %v", err)
			}
			want := PinnedSource{Commit: c.base, Path: tc.path, BlobOID: tc.blob, SHA256: tc.sha256, Size: int64(len(tc.content))}
			if pinned != want {
				t.Errorf("pinned = %+v, want %+v", pinned, want)
			}
			if string(content) != tc.content {
				t.Errorf("content = %q, want %q", content, tc.content)
			}
		})
	}
	assertSameDigest(t, "run repository", before, treeDigest(t, c.repo))
}

// Symlink escape: every symbolic link on the path is refused, at the leaf or
// in the middle, whether it points outside the repository or inside it.
func TestWorkspaceSourceSymlinkEscape(t *testing.T) {
	c := newContainment(t)
	ctx := context.Background()

	t.Run("leaf link outside the repository", func(t *testing.T) {
		_, content, err := c.manager.PinSource(ctx, runA, c.base, "leaf-out.sh")
		wantError(t, err, ErrSourceNotRegular)
		if content != nil {
			t.Errorf("content = %q, want none", content)
		}
	})
	t.Run("intermediate directory link outside the repository", func(t *testing.T) {
		// A path through the link is invisible to a plain object lookup (fact 5),
		// which would report it missing; the component walk reports the link.
		if out := fixtureGitOK(t, c.repo, "ls-tree", c.base, "--", "dir/check.sh"); out != "" {
			t.Fatalf("plain lookup of dir/check.sh printed %q, want nothing", out)
		}
		if _, err := os.Stat(filepath.Join(c.outside, "check.sh")); err != nil {
			t.Fatalf("the link's target on disk: %v", err)
		}
		_, _, err := c.manager.PinSource(ctx, runA, c.base, "dir/check.sh")
		wantError(t, err, ErrSourceNotRegular)
	})
	t.Run("leaf link inside the repository", func(t *testing.T) {
		_, _, err := c.manager.PinSource(ctx, runA, c.base, "leaf-in.sh")
		wantError(t, err, ErrSourceNotRegular)
	})
	t.Run("intermediate directory link inside the repository", func(t *testing.T) {
		_, _, err := c.manager.PinSource(ctx, runA, c.base, "indir/run.sh")
		wantError(t, err, ErrSourceNotRegular)
	})
}

// An absent entry is missing, including the pathspec-magic spelling :/check.sh
// while a top-level check.sh exists and no ":" directory does (fact 9).
func TestWorkspaceSourceMissing(t *testing.T) {
	c := newContainment(t)
	ctx := context.Background()
	for _, tc := range []struct{ name, path string }{
		{"absent file", "nope.sh"},
		{"absent directory", "nope/check.sh"},
		{"absent file in a directory", "checks/nope.sh"},
		{"pathspec magic :/check.sh", ":/check.sh"},
		{"glob", "*.sh"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := c.manager.PinSource(ctx, runA, c.base, tc.path)
			wantError(t, err, ErrSourceMissing)
		})
	}
}

// A gitlink, a directory where a file is expected, and a file where a
// directory is expected are not regular sources.
func TestWorkspaceSourceNotRegular(t *testing.T) {
	c := newContainment(t)
	ctx := context.Background()
	for _, tc := range []struct{ name, path string }{
		{"gitlink", "sub"},
		{"path through a gitlink", "sub/check.sh"},
		{"directory where a file is expected", "checks"},
		{"file where a directory is expected", "check.sh/x"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := c.manager.PinSource(ctx, runA, c.base, tc.path)
			wantError(t, err, ErrSourceNotRegular)
		})
	}
}

// Only the canonical spelling is pinned; anything admission would clean,
// convert or refuse is ErrSourceNotCanonical, even when a cleaned form exists
// (a/../b → b, a\b → a/b, ./check.sh → check.sh).
func TestWorkspaceSourceNotCanonical(t *testing.T) {
	c := newContainment(t)
	ctx := context.Background()
	for _, tc := range []struct{ name, path string }{
		{"a/../b", "a/../b"},
		{`a\b`, `a\b`},
		{"./a", "./a"},
		{"./check.sh", "./check.sh"},
		{"double slash", "checks//run.sh"},
		{"trailing slash", "check.sh/"},
		{"dot", "."},
		{"empty", ""},
		{"dot-dot", ".."},
		{"escape", "../check.sh"},
		{"absolute", "/etc/passwd"},
		{"drive prefix", `C:\check.sh`},
		{"drive prefix without a separator", "c:check.sh"},
		{"NUL", "check.sh\x00"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := c.manager.PinSource(ctx, runA, c.base, tc.path)
			wantError(t, err, ErrSourceNotCanonical)
		})
	}
}

// The size cap: a source of exactly 1 MiB is pinned, one byte more is refused.
func TestWorkspaceSourceSizeCap(t *testing.T) {
	c := newContainment(t)
	ctx := context.Background()
	t.Run("exactly the cap", func(t *testing.T) {
		pinned, content, err := c.manager.PinSource(ctx, runA, c.base, "cap/exact.bin")
		if err != nil {
			t.Fatalf("PinSource: %v", err)
		}
		if pinned.Size != sourceCap || pinned.BlobOID != capBlob || pinned.SHA256 != capSHA256 || len(content) != sourceCap {
			t.Errorf("pinned = %+v with %d bytes, want size %d, blob %s, sha256 %s", pinned, len(content), sourceCap, capBlob, capSHA256)
		}
	})
	t.Run("one byte over the cap", func(t *testing.T) {
		_, content, err := c.manager.PinSource(ctx, runA, c.base, "cap/over.bin")
		wantError(t, err, ErrSourceTooLarge)
		if content != nil {
			t.Errorf("returned %d bytes, want none", len(content))
		}
	})
}

// Which commit (§5): without a producer the source is pinned at the recorded
// base, with one at the producer's accepted head, never at the commit the gate
// runs on (here a candidate that edits both files); a named producer without
// an accepted head is refused.
func TestWorkspaceSourceCommit(t *testing.T) {
	c := newContainment(t)
	ctx := context.Background()

	pin := func(t *testing.T, commits CheckCommits, path string) PinnedSource {
		t.Helper()
		commit, err := commits.SourceCommit()
		if err != nil {
			t.Fatalf("SourceCommit: %v", err)
		}
		pinned, _, err := c.manager.PinSource(ctx, runA, commit, path)
		if err != nil {
			t.Fatalf("PinSource: %v", err)
		}
		return pinned
	}
	t.Run("no producer pins the base, not the gate candidate", func(t *testing.T) {
		pinned := pin(t, CheckCommits{Base: c.base, Gate: c.gate}, "check.sh")
		if pinned.Commit != c.base || pinned.SHA256 != checkExit0SHA256 {
			t.Errorf("pinned %s with sha256 %s, want the base %s with %s (the gate's copy is %s)",
				pinned.Commit, pinned.SHA256, c.base, checkExit0SHA256, checkExit1SHA256)
		}
	})
	t.Run("accepted producer pins its accepted head, not the gate candidate", func(t *testing.T) {
		pinned := pin(t, CheckCommits{Base: c.base, Gate: c.gate, ProducerUnitID: "U1", ProducerAcceptedHead: c.accepted}, "gen/check.sh")
		if pinned.Commit != c.accepted || pinned.SHA256 != producedV1SHA256 || pinned.BlobOID != producedV1Blob {
			t.Errorf("pinned %+v, want the accepted head %s with sha256 %s (the gate's copy is %s)",
				pinned, c.accepted, producedV1SHA256, producedV2SHA256)
		}
	})
	t.Run("producer not accepted is refused", func(t *testing.T) {
		commit, err := CheckCommits{Base: c.base, Gate: c.gate, ProducerUnitID: "U1"}.SourceCommit()
		wantError(t, err, ErrProducerNotAccepted)
		if commit != "" {
			t.Errorf("commit = %q, want none", commit)
		}
	})
	t.Run("the produced source does not exist at the base", func(t *testing.T) {
		_, _, err := c.manager.PinSource(ctx, runA, c.base, "gen/check.sh")
		wantError(t, err, ErrSourceMissing)
	})
}

// A check's cwd must name a directory by the same walk: "." is the root tree;
// a file, a link, a gitlink, an absent path or a non-canonical spelling is
// refused. It is checked at the commit the gate runs on.
func TestWorkspaceSourceCWD(t *testing.T) {
	c := newContainment(t)
	ctx := context.Background()
	for _, tc := range []struct {
		name, commit, cwd string
		want              error
	}{
		{"root", c.base, ".", nil},
		{"directory", c.base, "checks", nil},
		{"directory only in the gate candidate", c.gate, "gen", nil},
		{"same directory absent at the base", c.base, "gen", ErrSourceMissing},
		{"file", c.base, "check.sh", ErrSourceNotRegular},
		{"absent", c.base, "nope", ErrSourceMissing},
		{"link outside", c.base, "dir", ErrSourceNotRegular},
		{"link inside", c.base, "indir", ErrSourceNotRegular},
		{"gitlink", c.base, "sub", ErrSourceNotRegular},
		{"not canonical", c.base, "./checks", ErrSourceNotCanonical},
		{"empty", c.base, "", ErrSourceNotCanonical},
		{"escape", c.base, "..", ErrSourceNotCanonical},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := c.manager.CheckCWD(ctx, runA, tc.commit, tc.cwd)
			if tc.want == nil {
				if err != nil {
					t.Fatalf("CheckCWD: %v", err)
				}
				return
			}
			wantError(t, err, tc.want)
		})
	}
}

// The commit must be the full ID of a commit object in the run repository:
// names, abbreviations, absent objects, trees, blobs and annotated tags are
// refused (never resolved or peeled), as are a bad run ID and a run without a
// run repository.
func TestWorkspaceSourceCommitInput(t *testing.T) {
	c := newContainment(t)
	ctx := context.Background()
	tag := func() string {
		fixtureGitOK(t, c.repo, "tag", "-a", "fixture-tag", "-m", "tag", c.base)
		return fixtureGitOK(t, c.repo, "rev-parse", "refs/tags/fixture-tag")
	}()
	if tag == c.base {
		t.Fatalf("fixture tag %s is not a tag object", tag)
	}
	tree := fixtureGitOK(t, c.repo, "rev-parse", c.base+"^{tree}")
	if err := os.Mkdir(filepath.Join(c.root, "runs", runC), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(c.repo, runRepository(c.root, runC)); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, runID, commit string
		want                error
	}{
		{"ref name", runA, "refs/fixture/gate", ErrUnknownCommit},
		{"HEAD", runA, "HEAD", ErrUnknownCommit},
		{"abbreviated", runA, c.base[:12], ErrUnknownCommit},
		{"absent object", runA, strings.Repeat("0", 39) + "1", ErrUnknownCommit},
		{"tree", runA, tree, ErrUnknownCommit},
		{"blob", runA, checkExit0Blob, ErrUnknownCommit},
		{"annotated tag", runA, tag, ErrUnknownCommit},
		{"invalid run ID", "../" + runA, c.base, ErrInvalidRunID},
		{"run without a run repository", runB, c.base, ErrRunRepositoryInvalid},
		{"run repository is a symlink", runC, c.base, ErrRunRepositoryInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := c.manager.PinSource(ctx, tc.runID, tc.commit, "check.sh")
			wantError(t, err, tc.want)
			wantError(t, c.manager.CheckCWD(ctx, tc.runID, tc.commit, "."), tc.want)
		})
	}
}
