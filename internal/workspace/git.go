package workspace

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	// minGitMajor.minGitMinor is the oldest Git with merge-tree --write-tree.
	minGitMajor = 2
	minGitMinor = 38

	defaultCallTimeout = 10 * time.Minute
	defaultMaxOutput   = 4 << 20
	// waitDelay bounds the wait for output pipes a killed Git's children still hold.
	waitDelay = 5 * time.Second
)

var (
	// ErrGitVersion: the git binary is older than 2.38 or its version is unreadable.
	ErrGitVersion = errors.New("workspace: unsupported git version")
	// ErrGitOutputLimit: a Git call wrote more than the output cap; it was stopped.
	ErrGitOutputLimit = errors.New("workspace: git output exceeded its cap")
)

var gitVersionPattern = regexp.MustCompile(`^git version (\d+)\.(\d+)(\.|$| )`)

// Git runs the system git binary (proposal §9, D3): an argument slice through
// os/exec, never a shell; an explicit environment that inherits nothing from
// the server; a deadline and an output cap on every call. The binary is
// resolved once, at construction.
type Git struct {
	path      string
	version   string
	home      string // empty scratch directory: HOME, XDG_CONFIG_HOME and the default working directory
	timeout   time.Duration
	maxOutput int
}

// newGit resolves path ("" means "git" on PATH) once, checks that home is an
// absolute empty directory, and runs `git --version`: Git older than 2.38 or
// output it cannot parse is refused (ErrGitVersion).
func newGit(path, home string) (*Git, error) {
	if path == "" {
		path = "git"
	}
	found, err := exec.LookPath(path)
	if err != nil {
		return nil, fmt.Errorf("workspace: find git %q: %w", path, err)
	}
	// Absolute, because a relative command path is resolved against each call's working directory.
	resolved, err := filepath.Abs(found)
	if err != nil {
		return nil, fmt.Errorf("workspace: find git %q: %w", path, err)
	}
	if err := requireEmptyDir(home); err != nil {
		return nil, fmt.Errorf("workspace: git home: %w", err)
	}
	git := &Git{path: resolved, home: home, timeout: defaultCallTimeout, maxOutput: defaultMaxOutput}
	out, err := git.run(context.Background(), home, "--version")
	if err != nil {
		return nil, fmt.Errorf("workspace: git --version: %w", err)
	}
	version := strings.TrimSpace(string(out))
	if err := checkGitVersion(version); err != nil {
		return nil, err
	}
	git.version = version
	return git, nil
}

// Version is the `git --version` line of the binary in use.
func (g *Git) Version() string { return g.version }

func checkGitVersion(version string) error {
	match := gitVersionPattern.FindStringSubmatch(version)
	if match == nil {
		return fmt.Errorf("%w: cannot parse %q", ErrGitVersion, version)
	}
	major, errMajor := strconv.Atoi(match[1])
	minor, errMinor := strconv.Atoi(match[2])
	if errMajor != nil || errMinor != nil {
		return fmt.Errorf("%w: cannot parse %q", ErrGitVersion, version)
	}
	if major < minGitMajor || (major == minGitMajor && minor < minGitMinor) {
		return fmt.Errorf("%w: %q, need %d.%d or later", ErrGitVersion, version, minGitMajor, minGitMinor)
	}
	return nil
}

func requireEmptyDir(path string) error {
	if !filepath.IsAbs(path) {
		return fmt.Errorf("%q is not an absolute path", path)
	}
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("%s is not a directory", path)
	}
	entries, err := os.ReadDir(path)
	if err != nil {
		return err
	}
	if len(entries) != 0 {
		return fmt.Errorf("%s is not empty", path)
	}
	return nil
}

// environment is the whole environment of a Git call in dir. Repository
// discovery stops at dir: Git never looks for a repository above it.
func (g *Git) environment(dir string) []string {
	return []string{
		"GIT_CONFIG_GLOBAL=" + os.DevNull,
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_ATTR_NOSYSTEM=1",
		"GIT_TERMINAL_PROMPT=0",
		"GIT_ALLOW_PROTOCOL=file",
		"GIT_OPTIONAL_LOCKS=0",
		"GIT_NO_REPLACE_OBJECTS=1",
		"GIT_CEILING_DIRECTORIES=" + filepath.Dir(dir),
		"HOME=" + g.home,
		"XDG_CONFIG_HOME=" + g.home,
		"LC_ALL=C",
		"PATH=/usr/bin:/bin",
	}
}

// gitError is a Git call that ran and exited non-zero.
type gitError struct {
	args     []string
	exitCode int
	stderr   string
}

func (e *gitError) Error() string {
	return fmt.Sprintf("git %s: exit %d: %s", strings.Join(e.args, " "), e.exitCode, e.stderr)
}

// exitCode is the exit code of a Git call that ran and failed, or -1.
func exitCode(err error) int {
	var failed *gitError
	if errors.As(err, &failed) {
		return failed.exitCode
	}
	return -1
}

// run runs git with args in dir and returns its stdout. A call that ran and
// exited non-zero returns a *gitError together with the stdout it wrote.
func (g *Git) run(ctx context.Context, dir string, args ...string) ([]byte, error) {
	return g.runWithEnv(ctx, dir, nil, args...)
}

// runWithEnv is run with extra variables appended to the call's environment:
// commit-tree's fixed identity and date (proposal §9), and the alternate object
// directory of an import's reading calls (§7 Import).
func (g *Git) runWithEnv(ctx context.Context, dir string, extraEnv []string, args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, g.timeout)
	defer cancel()
	stdout := &cappedBuffer{limit: g.maxOutput, exceeded: cancel}
	stderr := &cappedBuffer{limit: g.maxOutput, exceeded: cancel}
	cmd := exec.CommandContext(ctx, g.path, args...)
	cmd.Dir = dir
	cmd.Env = g.environment(dir)
	cmd.Env = append(cmd.Env, extraEnv...)
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	cmd.WaitDelay = waitDelay
	err := cmd.Run()
	switch {
	case stdout.over || stderr.over:
		return nil, fmt.Errorf("git %s: %w", strings.Join(args, " "), ErrGitOutputLimit)
	case err == nil:
		return stdout.buf.Bytes(), nil
	case ctx.Err() != nil:
		return nil, fmt.Errorf("git %s: %w", strings.Join(args, " "), ctx.Err())
	}
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		return stdout.buf.Bytes(), &gitError{args: args, exitCode: exit.ExitCode(), stderr: strings.TrimSpace(stderr.buf.String())}
	}
	return nil, fmt.Errorf("git %s: %w", strings.Join(args, " "), err)
}

// cappedBuffer keeps at most limit bytes; past that it stops the call.
type cappedBuffer struct {
	buf      bytes.Buffer
	limit    int
	over     bool
	exceeded context.CancelFunc
}

func (b *cappedBuffer) Write(p []byte) (int, error) {
	if b.buf.Len()+len(p) > b.limit {
		b.over = true
		b.exceeded()
		return 0, ErrGitOutputLimit
	}
	return b.buf.Write(p)
}

// errPipeLimit: more bytes passed between the two Git calls of a pipe than its cap.
var errPipeLimit = errors.New("workspace: git pipe exceeded its byte cap")

// gitCall is one Git process of a pipe: its directory, the variables appended
// to its environment and its arguments.
type gitCall struct {
	dir  string
	env  []string
	args []string
}

// pipe runs from with input on its stdin and feeds its stdout to to's stdin,
// as `from | to`, and returns to's stdout. Both calls share one deadline and
// the runner's isolated environment; both are stopped when more than limit
// bytes pass between them (errPipeLimit). A failure of either is a *gitError
// of that call.
func (g *Git) pipe(ctx context.Context, input []byte, limit int64, from, to gitCall) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, g.timeout)
	defer cancel()
	reader, writer := io.Pipe()
	transfer := &cappedPipe{writer: writer, limit: limit, exceeded: cancel}
	source := g.command(ctx, from)
	source.Stdin = bytes.NewReader(input)
	source.Stdout = transfer
	sourceErr := &cappedBuffer{limit: g.maxOutput, exceeded: cancel}
	source.Stderr = sourceErr
	sink := g.command(ctx, to)
	sink.Stdin = reader
	sinkOut := &cappedBuffer{limit: g.maxOutput, exceeded: cancel}
	sinkErr := &cappedBuffer{limit: g.maxOutput, exceeded: cancel}
	sink.Stdout, sink.Stderr = sinkOut, sinkErr

	if err := sink.Start(); err != nil {
		return nil, fmt.Errorf("git %s: %w", strings.Join(to.args, " "), err)
	}
	sinkDone := make(chan error, 1)
	go func() {
		err := sink.Wait()
		// A sink that stopped reading must not leave the source blocked on the pipe.
		reader.CloseWithError(io.ErrClosedPipe)
		sinkDone <- err
	}()
	var sourceRun error
	if err := source.Start(); err != nil {
		sourceRun = err
	} else {
		sourceRun = source.Wait()
	}
	writer.Close()
	sinkRun := <-sinkDone

	switch {
	case transfer.over:
		return nil, fmt.Errorf("git %s | git %s: %w", strings.Join(from.args, " "), strings.Join(to.args, " "), errPipeLimit)
	case sourceErr.over || sinkOut.over || sinkErr.over:
		return nil, fmt.Errorf("git %s | git %s: %w", strings.Join(from.args, " "), strings.Join(to.args, " "), ErrGitOutputLimit)
	case ctx.Err() != nil:
		return nil, fmt.Errorf("git %s | git %s: %w", strings.Join(from.args, " "), strings.Join(to.args, " "), ctx.Err())
	}
	if err := callError(from.args, sourceRun, sourceErr); err != nil {
		return nil, err
	}
	if err := callError(to.args, sinkRun, sinkErr); err != nil {
		return nil, err
	}
	return sinkOut.buf.Bytes(), nil
}

// command is an exec.Cmd for call with the runner's environment; the caller
// sets its streams.
func (g *Git) command(ctx context.Context, call gitCall) *exec.Cmd {
	cmd := exec.CommandContext(ctx, g.path, call.args...)
	cmd.Dir = call.dir
	cmd.Env = append(g.environment(call.dir), call.env...)
	cmd.WaitDelay = waitDelay
	return cmd
}

// callError is a pipe call's outcome: nil, a *gitError for a non-zero exit, or
// the error that kept it from running.
func callError(args []string, err error, stderr *cappedBuffer) error {
	if err == nil {
		return nil
	}
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		return &gitError{args: args, exitCode: exit.ExitCode(), stderr: strings.TrimSpace(stderr.buf.String())}
	}
	return fmt.Errorf("git %s: %w", strings.Join(args, " "), err)
}

// cappedPipe passes at most limit bytes to writer; past that it stops the calls.
type cappedPipe struct {
	writer   *io.PipeWriter
	limit    int64
	written  int64
	over     bool
	exceeded context.CancelFunc
}

func (p *cappedPipe) Write(b []byte) (int, error) {
	if p.written+int64(len(b)) > p.limit {
		p.over = true
		p.exceeded()
		return 0, errPipeLimit
	}
	n, err := p.writer.Write(b)
	p.written += int64(n)
	return n, err
}
