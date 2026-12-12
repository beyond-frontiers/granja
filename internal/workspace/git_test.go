package workspace

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"
)

func newTestGit(t *testing.T, path string) *Git {
	t.Helper()
	git, err := newGit(path, t.TempDir())
	if err != nil {
		t.Fatalf("newGit(%q): %v", path, err)
	}
	return git
}

// Setup: the version gate (≥ 2.38, fails closed) and the recorded version string.
func TestWorkspaceGitVersionGate(t *testing.T) {
	want := fixtureGitOK(t, t.TempDir(), "--version")
	t.Logf("git --version: %s", want)

	t.Run("system git accepted and its version exposed", func(t *testing.T) {
		git := newTestGit(t, "")
		if git.Version() != want {
			t.Errorf("Version() = %q, want %q", git.Version(), want)
		}
		manager, _ := newTestManager(t, fixtureSources{})
		if manager.GitVersion() != want {
			t.Errorf("Manager.GitVersion() = %q, want %q", manager.GitVersion(), want)
		}
	})

	// A refused binary that exits non-zero fails as a Git call, not as an unsupported version.
	cases := []struct {
		name           string
		script         string
		ok             bool
		wantVersionErr bool
	}{
		{"2.37.9 refused", "echo 'git version 2.37.9'", false, true},
		{"2.37 windows build refused", "echo 'git version 2.37.1.windows.1'", false, true},
		{"1.99 refused", "echo 'git version 1.99.0'", false, true},
		{"2.9 refused (numeric, not lexical)", "echo 'git version 2.9.5'", false, true},
		{"unparsable refused", "echo 'hello'", false, true},
		{"empty output refused", "exit 0", false, true},
		{"non-zero exit refused", "echo 'git version 2.46.0'; exit 3", false, false},
		{"2.38.0 accepted", "echo 'git version 2.38.0'", true, false},
		{"2.100.1 Apple build accepted", "echo 'git version 2.100.1 (Apple Git-200)'", true, false},
		{"3.0.0 accepted", "echo 'git version 3.0.0'", true, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			shim := writeShim(t, c.script)
			git, err := newGit(shim, t.TempDir())
			if c.ok {
				if err != nil {
					t.Fatalf("newGit: %v, want accepted", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("newGit accepted %q (version %q)", c.script, git.Version())
			}
			if c.wantVersionErr && !errors.Is(err, ErrGitVersion) {
				t.Errorf("newGit error = %v, want ErrGitVersion", err)
			}
		})
	}

	t.Run("New runs the gate", func(t *testing.T) {
		shim := writeShim(t, "echo 'git version 2.37.9'")
		_, err := New(Options{Root: t.TempDir(), Sources: fixtureSources{}, GitPath: shim})
		if !errors.Is(err, ErrGitVersion) {
			t.Fatalf("New with git 2.37.9 = %v, want ErrGitVersion", err)
		}
	})
}

// The git binary is resolved once at construction, from the injected path or
// from PATH, and every later call uses that binary.
func TestWorkspaceGitPathResolvedOnce(t *testing.T) {
	log := filepath.Join(t.TempDir(), "calls.log")
	shim := func(tag string) string {
		return writeShim(t, "echo \""+tag+" $*\" >> '"+log+"'\nexec '"+fixtureGit+"' \"$@\"")
	}
	first, second, injected, relative := shim("first"), shim("second"), shim("injected"), shim("relative")

	t.Setenv("PATH", filepath.Dir(first))
	fromPath := newTestGit(t, "")
	t.Setenv("PATH", filepath.Dir(second))
	if _, err := fromPath.run(context.Background(), fromPath.home, "check-ref-format", "refs/heads/x"); err != nil {
		t.Fatalf("run: %v", err)
	}
	named := newTestGit(t, injected)
	if _, err := named.run(context.Background(), named.home, "check-ref-format", "refs/heads/y"); err != nil {
		t.Fatalf("run: %v", err)
	}
	// A relative injected path is made absolute once; calls run in other directories.
	t.Chdir(filepath.Dir(filepath.Dir(relative)))
	fromRelative := newTestGit(t, filepath.Join(filepath.Base(filepath.Dir(relative)), "git"))
	if _, err := fromRelative.run(context.Background(), fromRelative.home, "check-ref-format", "refs/heads/z"); err != nil {
		t.Fatalf("run: %v", err)
	}

	content, err := os.ReadFile(log)
	if err != nil {
		t.Fatal(err)
	}
	got := strings.TrimSpace(string(content))
	want := "first --version\nfirst check-ref-format refs/heads/x\ninjected --version\ninjected check-ref-format refs/heads/y\n" +
		"relative --version\nrelative check-ref-format refs/heads/z"
	if got != want {
		t.Errorf("shim calls:\n%s\nwant:\n%s", got, want)
	}
}

// Setup (config isolation): nothing from the server's environment reaches Git —
// a GIT_DIR decoy, GIT_CONFIG_PARAMETERS and GIT_CONFIG_COUNT, a global, HOME
// and XDG config with core.hooksPath — and Git writes nothing into its scratch home.
func TestWorkspaceGitIsolatedEnvironment(t *testing.T) {
	src := newDirtySource(t)
	decoy := t.TempDir()
	hooks := filepath.Join(decoy, "hooks")
	sentinel := filepath.Join(decoy, "SENTINEL-hook")
	writeFile(t, filepath.Join(hooks, "reference-transaction"), "#!/bin/sh\ntouch '"+sentinel+"'\n", 0o755)
	hostileConfig := "[core]\n\thooksPath = " + hooks + "\n[user]\n\tname = decoy-config\n"
	globalConfig := filepath.Join(decoy, "global.gitconfig")
	writeFile(t, globalConfig, hostileConfig, 0o644)
	decoyHome := filepath.Join(decoy, "home")
	writeFile(t, filepath.Join(decoyHome, ".gitconfig"), hostileConfig, 0o644)
	decoyXDG := filepath.Join(decoy, "xdg")
	writeFile(t, filepath.Join(decoyXDG, "git", "config"), hostileConfig, 0o644)
	decoyRepo := filepath.Join(decoy, "decoy.git")
	fixtureGitOK(t, decoy, "init", "-q", "--bare", decoyRepo)
	decoyBefore := treeDigest(t, decoyRepo)

	t.Setenv("GIT_DIR", decoyRepo)
	t.Setenv("GIT_CONFIG_PARAMETERS", "'core.hookspath'='"+hooks+"' 'user.name'='decoy-parameters'")
	t.Setenv("GIT_CONFIG_COUNT", "1")
	t.Setenv("GIT_CONFIG_KEY_0", "user.email")
	t.Setenv("GIT_CONFIG_VALUE_0", "decoy@count.invalid")
	t.Setenv("GIT_CONFIG_GLOBAL", globalConfig)
	t.Setenv("HOME", decoyHome)
	t.Setenv("XDG_CONFIG_HOME", decoyXDG)
	t.Setenv("GIT_SSH_COMMAND", "touch '"+filepath.Join(decoy, "SENTINEL-ssh")+"'")
	t.Setenv("GIT_ALLOW_PROTOCOL", "file:https:http:git:ssh")

	// Positive control: a Git that inherited this environment would see every decoy.
	control := exec.Command(fixtureGit, "config", "--list")
	control.Dir = decoy
	control.Env = os.Environ()
	out, err := control.Output()
	if err != nil {
		t.Fatalf("positive control: %v", err)
	}
	for _, decoyValue := range []string{"decoy-parameters", "decoy@count.invalid", "core.hookspath=" + hooks} {
		if !strings.Contains(string(out), decoyValue) {
			t.Fatalf("positive control: inherited config lacks %q:\n%s", decoyValue, out)
		}
	}

	manager, root := newTestManager(t, fixtureSources{"p": {Path: src.dir, DefaultBranch: "trunk"}})
	ctx := context.Background()

	config, err := manager.git.run(ctx, manager.git.home, "config", "--list", "--show-origin")
	if err != nil {
		t.Fatalf("config --list: %v", err)
	}
	if strings.TrimSpace(string(config)) != "" {
		t.Errorf("runner sees configuration:\n%s", config)
	}

	base, err := manager.PrepareRun(ctx, runA, "p", "trunk")
	if err != nil {
		t.Fatalf("PrepareRun: %v", err)
	}
	if base != goldenTrunk {
		t.Errorf("base = %s, want %s", base, goldenTrunk)
	}
	if got := fixtureGitOK(t, root, "--git-dir="+runRepository(root, runA), "rev-parse", "refs/granja/base"); got != goldenTrunk {
		t.Errorf("run repository refs/granja/base = %s, want %s", got, goldenTrunk)
	}
	if err := manager.CheckBase(ctx, runA, "p", "trunk", base); err != nil {
		t.Errorf("CheckBase: %v", err)
	}
	assertAbsent(t, sentinel)
	assertAbsent(t, filepath.Join(decoy, "SENTINEL-ssh"))
	assertSameDigest(t, "decoy GIT_DIR repository", decoyBefore, treeDigest(t, decoyRepo))
	if names := dirNames(t, manager.git.home); len(names) != 0 {
		t.Errorf("git scratch home is not empty: %v", names)
	}
}

// Setup (§9): a Git call's environment is exactly the proposal's list plus the
// discovery ceiling at the parent of the call's directory — nothing else.
func TestWorkspaceGitEnvironment(t *testing.T) {
	shim := writeShim(t, "case \"$1\" in --version) exec '"+fixtureGit+"' \"$@\";; esac\nexec /usr/bin/env")
	home := t.TempDir()
	git, err := newGit(shim, home)
	if err != nil {
		t.Fatalf("newGit: %v", err)
	}
	parent := filepath.Join(t.TempDir(), "parent")
	callDir := filepath.Join(parent, "call")
	if err := os.MkdirAll(callDir, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GIT_DIR", "/decoy")
	t.Setenv("GRANJA_ENV_DECOY", "1")

	out, err := git.run(context.Background(), callDir, "status")
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	var got []string
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		name, _, _ := strings.Cut(line, "=")
		switch name {
		case "PWD", "SHLVL", "_", "OLDPWD": // added by the shim's shell
			continue
		}
		got = append(got, line)
	}
	want := []string{
		"GIT_ALLOW_PROTOCOL=file",
		"GIT_ATTR_NOSYSTEM=1",
		"GIT_CEILING_DIRECTORIES=" + parent,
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
	sort.Strings(got)
	sort.Strings(want)
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("git call environment:\n%s\nwant exactly:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// Setup: only the file protocol is allowed; network transports fail before any connection.
func TestWorkspaceGitProtocols(t *testing.T) {
	git := newTestGit(t, "")
	ctx := context.Background()
	for _, transport := range []struct{ scheme, url string }{
		{"https", "https://127.0.0.1:9/x.git"},
		{"http", "http://127.0.0.1:9/x.git"},
		{"git", "git://127.0.0.1:9/x.git"},
		{"ssh", "ssh://127.0.0.1:9/x.git"},
	} {
		t.Run(transport.scheme, func(t *testing.T) {
			_, err := git.run(ctx, git.home, "ls-remote", "--", transport.url)
			if err == nil || !strings.Contains(err.Error(), "transport '"+transport.scheme+"' not allowed") {
				t.Errorf("ls-remote %s = %v, want transport '%s' not allowed", transport.url, err, transport.scheme)
			}
		})
	}
	t.Run("local path allowed (positive control)", func(t *testing.T) {
		src := newDirtySource(t)
		out, err := git.run(ctx, git.home, "ls-remote", "--", src.dir, "refs/heads/trunk")
		if err != nil || !strings.HasPrefix(string(out), goldenTrunk) {
			t.Errorf("ls-remote local = %q, %v; want %s", out, err, goldenTrunk)
		}
	})
}

// Every call has a deadline, and the caller's cancellation stops it too.
func TestWorkspaceGitDeadline(t *testing.T) {
	shim := writeShim(t, "case \"$1\" in --version) exec '"+fixtureGit+"' \"$@\";; esac\nexec sleep 30")

	t.Run("call deadline", func(t *testing.T) {
		git := newTestGit(t, shim)
		git.timeout = 200 * time.Millisecond
		started := time.Now()
		_, err := git.run(context.Background(), git.home, "status")
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("run = %v, want context.DeadlineExceeded", err)
		}
		if elapsed := time.Since(started); elapsed > 10*time.Second {
			t.Errorf("run returned after %v", elapsed)
		}
	})
	t.Run("caller cancellation", func(t *testing.T) {
		git := newTestGit(t, shim)
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		started := time.Now()
		_, err := git.run(ctx, git.home, "status")
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("run = %v, want the caller's context.DeadlineExceeded", err)
		}
		if elapsed := time.Since(started); elapsed > 10*time.Second {
			t.Errorf("run returned after %v", elapsed)
		}
	})
}

// Every call has an output cap on stdout and stderr.
func TestWorkspaceGitOutputCap(t *testing.T) {
	shim := writeShim(t, "case \"$1\" in --version) exec '"+fixtureGit+"' \"$@\";; esac\n"+
		"case \"$1\" in big-out) head -c 3000000 /dev/zero;; big-err) head -c 3000000 /dev/zero >&2;; small) head -c 1000 /dev/zero;; esac")
	git := newTestGit(t, shim)
	git.maxOutput = 1 << 20
	ctx := context.Background()
	for _, command := range []string{"big-out", "big-err"} {
		if _, err := git.run(ctx, git.home, command); !errors.Is(err, ErrGitOutputLimit) {
			t.Errorf("%s: run = %v, want ErrGitOutputLimit", command, err)
		}
	}
	out, err := git.run(ctx, git.home, "small")
	if err != nil || len(out) != 1000 {
		t.Errorf("small: %d bytes, %v; want 1000 bytes", len(out), err)
	}
}
