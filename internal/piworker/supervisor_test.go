package piworker

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

const (
	testRunID        = "0b1d0e8a-5c7e-4f43-9a51-6f0b2a9d1c01"
	testInvocationID = "4f2b8c3e-1a6d-4e8b-b7c2-9d0e1f2a3b04"
	testOperationID  = "7a9c1e3f-2b4d-4c6e-8f0a-1b2c3d4e5f06"
)

// testManifest is a valid production manifest (worker/src/manifest.ts). The
// production worker has no model provider (paid execution is blocked), so its
// run ends unanswered (no_model) without a model request.
var testManifest = []byte(`{"schema":"granja.dispatch-manifest/v1","model":{"provider":"faux","model_id":"faux-1"},` +
	`"prompt":"TASK-009 009b fixture","retry":{"max_retries":1,"base_delay_ms":10}}`)

func testInvocation() Invocation {
	return Invocation{RunID: testRunID, InvocationID: testInvocationID, OperationID: testOperationID, Manifest: testManifest}
}

func realWorkerDir(t *testing.T) string {
	t.Helper()
	dir, err := filepath.Abs(workerDir)
	if err != nil {
		t.Fatal(err)
	}
	return dir
}

// runtimeRoot is a fresh temporary directory of mode 0700 (t.TempDir's mode
// depends on the umask).
func runtimeRoot(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	if err := os.Chmod(root, 0o700); err != nil {
		t.Fatal(err)
	}
	return root
}

// newTestSupervisor fills WorkerDir (the real worker) and RuntimeRoot (a fresh
// 0700 temporary directory) when the options leave them empty.
func newTestSupervisor(t *testing.T, opts Options) *Supervisor {
	t.Helper()
	if opts.WorkerDir == "" {
		opts.WorkerDir = realWorkerDir(t)
	}
	if opts.RuntimeRoot == "" {
		opts.RuntimeRoot = runtimeRoot(t)
	}
	supervisor, err := New(opts)
	if err != nil {
		t.Fatalf("New(%+v): %v", opts, err)
	}
	return supervisor
}

func openWorker(t *testing.T, supervisor *Supervisor, invocation Invocation) *Worker {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	worker, err := supervisor.Open(ctx, invocation)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		// An unconfirmed end leaves the worker unreaped, so its pid is still its own.
		if worker.Terminate() != TerminationGone {
			_ = syscall.Kill(worker.pid, syscall.SIGKILL)
		}
	})
	return worker
}

func waitExit(t *testing.T, worker *Worker, bound time.Duration) Exit {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()
	exit, err := worker.Wait(ctx)
	if err != nil {
		t.Fatalf("the worker did not end within %v: %v", bound, err)
	}
	return exit
}

func processGone(pid int) bool { return errors.Is(syscall.Kill(pid, 0), syscall.ESRCH) }

// eventually polls condition for up to bound.
func eventually(bound time.Duration, condition func() bool) bool {
	for deadline := time.Now().Add(bound); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if condition() {
			return true
		}
	}
	return condition()
}

// countSpawns counts the worker processes the supervisors start.
func countSpawns(supervisors ...*Supervisor) (spawns func() int) {
	var count atomic.Int64
	for _, supervisor := range supervisors {
		start := supervisor.startProcess
		supervisor.startProcess = func(command *exec.Cmd) error {
			count.Add(1)
			return start(command)
		}
	}
	return func() int { return int(count.Load()) }
}

// fakeWorkerPrelude starts every scripted worker: send writes one line, ready
// sends a valid handshake (the overrides replace fields), firstLine resolves
// with Go's first line (the start message), hang keeps the process alive
// whatever arrives on stdin, including EOF.
const fakeWorkerPrelude = `import { readFileSync, writeFileSync } from "node:fs";
import { spawn } from "node:child_process";
const pins = JSON.parse(readFileSync(new URL("../package.json", import.meta.url), "utf8")).dependencies;
const send = (line) => process.stdout.write(line + "\n");
const ready = (overrides = {}) => send(JSON.stringify({ v: 1, type: "ready", protocol: 1, node: process.version,
  package_versions: pins, env_keys: Object.keys(process.env).sort(), ...overrides }));
const firstLine = () => new Promise((resolve) => {
  let buffered = "";
  process.stdin.on("data", (chunk) => { buffered += chunk; const end = buffered.indexOf("\n"); if (end >= 0) resolve(buffered.slice(0, end)); });
});
const hang = () => setInterval(() => {}, 1 << 30);
`

// fakeWorker writes a worker directory whose src/main.ts is the prelude
// followed by script, with the real worker's package.json and .node-version
// (so its pins match).
func fakeWorker(t *testing.T, script string) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "src"), 0o700); err != nil {
		t.Fatal(err)
	}
	copyWorkerPins(t, dir)
	if err := os.WriteFile(filepath.Join(dir, "src", "main.ts"), []byte(fakeWorkerPrelude+script), 0o600); err != nil {
		t.Fatal(err)
	}
	return dir
}

// copyWorkerPins copies the real worker's package.json and .node-version into dir.
func copyWorkerPins(t *testing.T, dir string) {
	t.Helper()
	for _, name := range []string{"package.json", ".node-version"} {
		if err := os.WriteFile(filepath.Join(dir, name), readWorkerFile(t, name), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

// writeBytes is a JavaScript statement writing exactly content to stdout.
func writeBytes(content string) string {
	return fmt.Sprintf("process.stdout.write(Buffer.from(%q, \"base64\"));\n", base64.StdEncoding.EncodeToString([]byte(content)))
}

// hashTree records the mode and SHA-256 of every entry under dir.
func hashTree(t *testing.T, dir string) map[string]string {
	t.Helper()
	tree := map[string]string{}
	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		record := info.Mode().String()
		if entry.Type().IsRegular() {
			content, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			sum := sha256.Sum256(content)
			record += " " + hex.EncodeToString(sum[:])
		}
		tree[strings.TrimPrefix(path, dir)] = record
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return tree
}

func invocationDir(root string) string { return filepath.Join(root, testRunID, testInvocationID) }

func TestPiDurableHandshake(t *testing.T) {
	requireWorkerToolchain(t)
	root := runtimeRoot(t)
	supervisor := newTestSupervisor(t, Options{RuntimeRoot: root})
	worker := openWorker(t, supervisor, testInvocation())

	var manifest packageManifest
	decodeWorkerJSON(t, "package.json", &manifest)
	ready := worker.ready
	if ready.Protocol != protocolVersion || ready.Node != pinnedNodeVersion || !maps.Equal(ready.PackageVersions, manifest.Dependencies) {
		t.Errorf("ready = %+v, want protocol 1, node %s, the package.json dependencies %v", ready, pinnedNodeVersion, manifest.Dependencies)
	}
	if pgid, err := syscall.Getpgid(worker.pid); err != nil || pgid != worker.pid {
		t.Errorf("worker %d runs in process group %d (%v), want its own group", worker.pid, pgid, err)
	}

	dir := invocationDir(root)
	for _, path := range []string{filepath.Join(root, testRunID), dir} {
		if info, err := os.Lstat(path); err != nil || !info.IsDir() || info.Mode().Perm() != 0o700 {
			t.Errorf("%s: %v %v, want a 0700 directory", path, info, err)
		}
	}
	if info, err := os.Lstat(filepath.Join(dir, "owner.lock")); err != nil || !info.Mode().IsRegular() {
		t.Errorf("owner.lock: %v %v", info, err)
	}
	var recorded map[string]any
	content, err := os.ReadFile(filepath.Join(dir, "binding.json"))
	if err != nil || json.Unmarshal(content, &recorded) != nil {
		t.Fatalf("binding.json %q: %v", content, err)
	}
	versions := map[string]any{}
	for name, version := range manifest.Dependencies {
		versions[name] = version
	}
	want := map[string]any{"invocation_id": testInvocationID, "operation_id": testOperationID,
		"manifest_sha256": sha256Hex(testManifest), "package_versions": versions, "node_version": pinnedNodeVersion}
	if fmt.Sprint(recorded) != fmt.Sprint(want) {
		t.Errorf("binding.json = %v, want %v", recorded, want)
	}

	exit := worker.Close()
	if exit.Code != 0 || exit.Violation != nil || exit.Fatal != "" || exit.Terminated || exit.Group != TerminationGone {
		t.Errorf("close: exit %+v, want code 0, no violation or fatal, not terminated, group gone", exit)
	}
	if !processGone(worker.pid) {
		t.Errorf("worker %d still exists after Close", worker.pid)
	}
}

func sha256Hex(content []byte) string {
	sum := sha256.Sum256(content)
	return hex.EncodeToString(sum[:])
}

func TestPiDurableEnvironmentAllowlist(t *testing.T) {
	requireWorkerToolchain(t)
	allowlist := []string{"HOME", "LANG", "PATH", "TMPDIR"}

	t.Run("the worker sees only the allowlisted variables", func(t *testing.T) {
		for _, name := range []string{"OPENAI_API_KEY", "ANTHROPIC_API_KEY", "AWS_ACCESS_KEY_ID", "GEMINI_API_KEY"} {
			t.Setenv(name, "planted-by-the-test")
		}
		t.Setenv("NODE_OPTIONS", "--max-old-space-size=4096")
		t.Setenv("GRANJA_TEST_MARKER", "x")
		supervisor := newTestSupervisor(t, Options{})
		worker := openWorker(t, supervisor, testInvocation())
		if !slices.Equal(reportedEnvironment(worker.ready.EnvKeys), allowlist) {
			t.Errorf("worker env_keys = %v, want exactly %v (plus %s on macOS)", worker.ready.EnvKeys, allowlist, darwinInjectedVariable)
		}
		if runtime.GOOS != "darwin" && slices.Contains(worker.ready.EnvKeys, darwinInjectedVariable) {
			t.Errorf("worker env_keys = %v: %s accepted off macOS", worker.ready.EnvKeys, darwinInjectedVariable)
		}
		worker.Close()
	})

	for _, tc := range []struct {
		name   string
		ready  string
		target error
	}{
		{"an extra variable reported", `{ env_keys: [...Object.keys(process.env), "OPENAI_API_KEY"].sort() }`, ErrEnvironmentMismatch},
		{"a variable missing", `{ env_keys: ["HOME", "PATH", "TMPDIR"] }`, ErrEnvironmentMismatch},
		{"NODE_OPTIONS reported", `{ env_keys: ["HOME", "LANG", "NODE_OPTIONS", "PATH", "TMPDIR"] }`, ErrEnvironmentMismatch},
		{"another node version", `{ node: "v22.23.0" }`, ErrVersionMismatch},
		{"another package version", `{ package_versions: { ...pins, "@earendil-works/pi-ai": "1.10.1" } }`, ErrVersionMismatch},
		{"another protocol", `{ protocol: 2 }`, ErrVersionMismatch},
	} {
		t.Run("refused: "+tc.name, func(t *testing.T) {
			dir := fakeWorker(t, "ready("+tc.ready+");\nhang();\n")
			supervisor := newTestSupervisor(t, Options{WorkerDir: dir})
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			worker, err := supervisor.Open(ctx, testInvocation())
			if !errors.Is(err, tc.target) {
				if worker != nil {
					worker.Terminate()
				}
				t.Fatalf("Open = %v, want %v", err, tc.target)
			}
		})
	}
}

func TestPiDurableSingleOwner(t *testing.T) {
	requireWorkerToolchain(t)
	root := runtimeRoot(t)
	first := newTestSupervisor(t, Options{RuntimeRoot: root})
	second := newTestSupervisor(t, Options{RuntimeRoot: root})
	spawns := countSpawns(first, second)
	owner := openWorker(t, first, testInvocation())
	if spawns() != 1 {
		t.Fatalf("spawns after the first Open = %d, want 1", spawns())
	}

	for name, supervisor := range map[string]*Supervisor{"same supervisor": first, "another supervisor": second} {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		worker, err := supervisor.Open(ctx, testInvocation())
		cancel()
		if !errors.Is(err, ErrStorageOwned) {
			if worker != nil {
				worker.Terminate()
			}
			t.Fatalf("%s: second Open = %v, want ErrStorageOwned", name, err)
		}
		if got := spawns(); got != 1 {
			t.Fatalf("%s: spawns after the refused Open = %d, want 1 (no worker may start)", name, got)
		}
	}
	select {
	case <-owner.done:
		t.Fatalf("the owning worker ended after a refused Open: %+v", owner.exit)
	default:
	}

	if exit := owner.Close(); exit.Code != 0 || exit.Group != TerminationGone {
		t.Fatalf("close the owner: %+v", exit)
	}
	again := openWorker(t, second, testInvocation())
	if spawns() != 2 {
		t.Errorf("spawns after reopening = %d, want 2", spawns())
	}
	again.Close()
}

// ownerHelperVariable makes the test binary a separate owner process (TestMain):
// it opens the invocation described by the variable's JSON, prints
// "opened <worker pid>" and waits to be killed.
const ownerHelperVariable = "GRANJA_PIWORKER_TEST_OWNER"

type ownerHelperSpec struct {
	WorkerDir   string `json:"worker_dir"`
	RuntimeRoot string `json:"runtime_root"`
}

func runOwnerHelper(spec string) int {
	var options ownerHelperSpec
	if err := json.Unmarshal([]byte(spec), &options); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	supervisor, err := New(Options{WorkerDir: options.WorkerDir, RuntimeRoot: options.RuntimeRoot})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	worker, err := supervisor.Open(ctx, testInvocation())
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	fmt.Printf("opened %d\n", worker.pid)
	time.Sleep(time.Hour)
	return 0
}

// startOwnerHelper runs an owner process, waits for its worker and returns the
// helper process and the worker's pid.
func startOwnerHelper(t *testing.T, workerDir, root string) (*exec.Cmd, int) {
	t.Helper()
	spec, err := json.Marshal(ownerHelperSpec{WorkerDir: workerDir, RuntimeRoot: root})
	if err != nil {
		t.Fatal(err)
	}
	helper := exec.Command(os.Args[0], "-test.run=^$")
	helper.Env = append(os.Environ(), ownerHelperVariable+"="+string(spec))
	helper.Stderr = os.Stderr
	stdout, err := helper.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := helper.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = helper.Process.Kill(); _ = helper.Wait() })
	lines := make(chan string, 1)
	go func() {
		line, _ := bufio.NewReader(stdout).ReadString('\n')
		lines <- line
	}()
	select {
	case line := <-lines:
		pid, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(line, "opened ")))
		if err != nil || !strings.HasPrefix(line, "opened ") {
			t.Fatalf("owner helper said %q", line)
		}
		t.Cleanup(func() { _ = syscall.Kill(-pid, syscall.SIGKILL); _ = syscall.Kill(pid, syscall.SIGKILL) })
		return helper, pid
	case <-time.After(30 * time.Second):
		t.Fatal("the owner helper did not open its worker")
	}
	return nil, 0
}

// killOwner kills the owner process only (its worker runs in its own group).
func killOwner(t *testing.T, helper *exec.Cmd) {
	t.Helper()
	if err := helper.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = helper.Wait()
}

func TestPiDurableOrphanKeepsLock(t *testing.T) {
	requireWorkerToolchain(t)
	root := runtimeRoot(t)
	hangingWorker := fakeWorker(t, "ready();\nhang();\n")
	helper, workerPID := startOwnerHelper(t, hangingWorker, root)
	killOwner(t, helper)
	if processGone(workerPID) {
		t.Fatal("the orphaned worker ended with its owner; the test needs it alive")
	}

	supervisor := newTestSupervisor(t, Options{RuntimeRoot: root})
	spawns := countSpawns(supervisor)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	if worker, err := supervisor.Open(ctx, testInvocation()); !errors.Is(err, ErrStorageOwned) {
		if worker != nil {
			worker.Terminate()
		}
		t.Fatalf("Open while the orphaned worker %d lives = %v, want ErrStorageOwned", workerPID, err)
	}
	if spawns() != 0 {
		t.Fatalf("a worker was started while the orphan owns the storage")
	}

	if err := syscall.Kill(-workerPID, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	if !eventually(10*time.Second, func() bool { return processGone(workerPID) }) {
		t.Fatalf("orphaned worker %d did not end after SIGKILL", workerPID)
	}
	worker := openWorker(t, supervisor, testInvocation())
	worker.Close()
}

func TestPiDurableStdinEOF(t *testing.T) {
	requireWorkerToolchain(t)

	t.Run("the worker exits 0 when its stdin ends", func(t *testing.T) {
		worker := openWorker(t, newTestSupervisor(t, Options{}), testInvocation())
		if err := worker.stdin.Close(); err != nil {
			t.Fatal(err)
		}
		exit := waitExit(t, worker, 10*time.Second)
		if exit.Code != 0 || exit.Terminated || exit.Violation != nil || exit.Group != TerminationGone {
			t.Errorf("exit after stdin EOF = %+v, want code 0, not terminated", exit)
		}
	})

	t.Run("the worker exits when its owner process dies", func(t *testing.T) {
		root := runtimeRoot(t)
		helper, workerPID := startOwnerHelper(t, realWorkerDir(t), root)
		killOwner(t, helper)
		if !eventually(10*time.Second, func() bool { return processGone(workerPID) }) {
			t.Fatalf("worker %d still runs 10 s after its owner died", workerPID)
		}
		worker := openWorker(t, newTestSupervisor(t, Options{RuntimeRoot: root}), testInvocation())
		worker.Close()
	})
}

func TestPiDurableBindingMismatch(t *testing.T) {
	requireWorkerToolchain(t)
	root := runtimeRoot(t)
	supervisor := newTestSupervisor(t, Options{RuntimeRoot: root})
	openWorker(t, supervisor, testInvocation()).Close()
	dir := invocationDir(root)
	before := hashTree(t, dir)
	bindingBefore, err := os.ReadFile(filepath.Join(dir, "binding.json"))
	if err != nil {
		t.Fatal(err)
	}

	changedPins := t.TempDir()
	if err := os.Mkdir(filepath.Join(changedPins, "src"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(changedPins, "src", "main.ts"), readWorkerFile(t, "src/main.ts"), 0o600); err != nil {
		t.Fatal(err)
	}
	copyWorkerPins(t, changedPins)
	pins := strings.Replace(string(readWorkerFile(t, "package.json")), `"@earendil-works/pi-ai": "1.10.0"`, `"@earendil-works/pi-ai": "1.10.1"`, 1)
	if err := os.WriteFile(filepath.Join(changedPins, "package.json"), []byte(pins), 0o600); err != nil {
		t.Fatal(err)
	}
	changedManifest := testInvocation()
	changedManifest.Manifest = append(slices.Clone(testManifest), ' ')
	changedOperation := testInvocation()
	changedOperation.OperationID = "7a9c1e3f-2b4d-4c6e-8f0a-1b2c3d4e5f07"
	otherPins := newTestSupervisor(t, Options{RuntimeRoot: root, WorkerDir: changedPins})
	spawns := countSpawns(supervisor, otherPins)

	for _, tc := range []struct {
		name       string
		supervisor *Supervisor
		invocation Invocation
	}{
		{"another manifest digest", supervisor, changedManifest},
		{"another operation ID", supervisor, changedOperation},
		{"another package version", otherPins, testInvocation()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			worker, err := tc.supervisor.Open(ctx, tc.invocation)
			if !errors.Is(err, ErrBindingMismatch) {
				if worker != nil {
					worker.Terminate()
				}
				t.Fatalf("Open = %v, want ErrBindingMismatch", err)
			}
			if got := spawns(); got != 0 {
				t.Errorf("spawns = %d, want 0: a mismatched binding must be refused before any worker starts", got)
			}
			if after := hashTree(t, dir); !maps.Equal(before, after) {
				t.Errorf("storage directory changed by a refused Open:\nbefore %v\nafter  %v", before, after)
			}
		})
	}

	reopened := openWorker(t, supervisor, testInvocation())
	reopened.Close()
	if spawns() != 1 {
		t.Errorf("spawns after reopening with the same binding = %d, want 1", spawns())
	}
	if bindingAfter, _ := os.ReadFile(filepath.Join(dir, "binding.json")); string(bindingAfter) != string(bindingBefore) {
		t.Errorf("binding.json rewritten by a reopen:\nbefore %s\nafter  %s", bindingBefore, bindingAfter)
	}
}

func TestPiDurableProtocolViolations(t *testing.T) {
	requireWorkerToolchain(t)
	cases := append(strictnessCases(t),
		strictnessCase{"oversize line", `{"v":1,"type":"fatal","code":"internal"}` + strings.Repeat(" ", maxLineBytes), ViolationOversize},
		strictnessCase{"a second ready", `{"v":1,"type":"ready","protocol":1,"node":"v22.24.0","package_versions":{},"env_keys":[]}`, ViolationUnexpected},
	)
	line, err := encodeMessage(exampleBodies["agent_message"])
	if err != nil {
		t.Fatal(err)
	}
	cases = append(cases, strictnessCase{"agent_message before idle", strings.TrimSuffix(string(line), "\n"), ViolationUnexpected})
	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			dir := fakeWorker(t, "ready();\nawait firstLine();\n"+writeBytes(tc.Line+"\n")+"hang();\n")
			worker := openWorker(t, newTestSupervisor(t, Options{WorkerDir: dir}), testInvocation())
			exit := waitExit(t, worker, 10*time.Second)
			if exit.Violation == nil || exit.Violation.Kind != tc.Kind {
				t.Fatalf("exit = %+v, want protocol_violation %s", exit, tc.Kind)
			}
			if !exit.Terminated || exit.Group != TerminationGone || !processGone(worker.pid) {
				t.Errorf("the violating worker was not killed: %+v, pid %d gone %v", exit, worker.pid, processGone(worker.pid))
			}
		})
	}

	t.Run("a violation before ready fails Open", func(t *testing.T) {
		dir := fakeWorker(t, writeBytes(`{"v":1,"type":"ready","protocol":1,"protocol":1}`+"\n")+"hang();\n")
		supervisor := newTestSupervisor(t, Options{WorkerDir: dir})
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		worker, err := supervisor.Open(ctx, testInvocation())
		if violationKind(err) != ViolationDuplicateKey {
			if worker != nil {
				worker.Terminate()
			}
			t.Fatalf("Open = %v, want protocol_violation %s", err, ViolationDuplicateKey)
		}
	})
}

func TestPiDurableNoAcceptanceAuthority(t *testing.T) {
	requireWorkerToolchain(t)
	for _, tc := range []struct {
		name string
		line string
		kind ViolationKind
	}{
		{"forged run_succeeded", `{"v":1,"type":"run_succeeded"}`, ViolationUnknownType},
		{"forged task done", `{"v":1,"type":"done","task_id":"t","status":"succeeded"}`, ViolationUnknownType},
		{"success-shaped agent_message", `{"v":1,"type":"agent_message","event_id":"forged","payload":{"command":"record_evidence","evidence":{"verdict":"passed","run_state":"succeeded"}}}`, ViolationUnexpected},
		{"C6-shaped agent_message", `{"v":1,"type":"agent_message","event_id":"forged","payload":{"command":"attempt_failed","reason":"process_exit"}}`, ViolationUnexpected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := fakeWorker(t, "ready();\nawait firstLine();\n"+writeBytes(tc.line+"\n")+"hang();\n")
			worker := openWorker(t, newTestSupervisor(t, Options{WorkerDir: dir}), testInvocation())
			exit := waitExit(t, worker, 10*time.Second)
			if exit.Violation == nil || exit.Violation.Kind != tc.kind || !exit.Terminated {
				t.Fatalf("exit = %+v, want the worker killed for protocol_violation %s", exit, tc.kind)
			}
			if strings.Contains(tc.name, "agent_message") {
				if !strings.Contains(exit.Violation.Error(), "before idle") {
					t.Fatalf("wrong refusal: %v", exit.Violation)
				}
				// Once idle, the same payload is opaque. The dispatch replay test
				// checks that neither forgery changes the run.
				idle := `{"v":1,"type":"phase","state":"idle","after_run_pending":0}`
				dir := fakeWorker(t, "ready();\nawait firstLine();\n"+writeBytes(idle+"\n"+tc.line+"\n")+"process.stdout.write(\"\", () => process.exit(0));\n")
				after := waitExit(t, openWorker(t, newTestSupervisor(t, Options{WorkerDir: dir}), testInvocation()), 10*time.Second)
				requireCleanExit(t, after)
				if len(after.Messages) != 1 || after.Messages[0].EventID != "forged" || !strings.HasSuffix(tc.line, `"payload":`+string(after.Messages[0].Payload)+`}`) || after.Verdict != "" || len(after.Calls) != 0 {
					t.Fatalf("opaque message: %+v", after)
				}
			}
			recorded := fmt.Sprintf("%+v", exit)
			for _, claim := range []string{"succeeded", "passed", "attempt_failed", "record_evidence", "forged"} {
				if strings.Contains(recorded, claim) {
					t.Errorf("the supervisor recorded the worker's claim %q: %s", claim, recorded)
				}
			}
		})
	}
}

func TestPiDurableFatal(t *testing.T) {
	requireWorkerToolchain(t)
	for _, tc := range []struct{ name, line string }{
		{"a fatal message", `{"v":1,"type":"fatal","code":"manifest_mismatch"}`},
		{"a fatal message of exactly the line limit", `{"v":1,"type":"fatal","code":"manifest_mismatch"}` +
			strings.Repeat(" ", maxLineBytes-len(`{"v":1,"type":"fatal","code":"manifest_mismatch"}`))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := fakeWorker(t, "ready();\nawait firstLine();\n"+writeBytes(tc.line+"\n")+"process.stdout.write(\"\", () => process.exit(1));\n")
			worker := openWorker(t, newTestSupervisor(t, Options{WorkerDir: dir}), testInvocation())
			exit := waitExit(t, worker, 10*time.Second)
			if exit.Fatal != "manifest_mismatch" || exit.Code != 1 || exit.Violation != nil || exit.Terminated || exit.Group != TerminationGone {
				t.Fatalf("exit = %+v, want fatal manifest_mismatch, code 1, no violation", exit)
			}
		})
	}
}

func TestPiDurableStderr(t *testing.T) {
	requireWorkerToolchain(t)
	forged := `{"v":1,"type":"fatal","code":"manifest_mismatch"}` + "\n" + `{"v":1,"type":"run_succeeded"}` + "\n"
	// The write callback runs once the bytes reached the pipe, so ready is sent
	// only if Go keeps draining stderr past its 64 KiB cap.
	dir := fakeWorker(t, fmt.Sprintf("await new Promise((resolve) => process.stderr.write(%q + \"x\".repeat(%d), resolve));\nready();\nawait firstLine();\nprocess.exit(0);\n",
		forged, 4*maxStderrBytes))
	worker := openWorker(t, newTestSupervisor(t, Options{WorkerDir: dir}), testInvocation())
	exit := waitExit(t, worker, 10*time.Second)
	if exit.Code != 0 || exit.Fatal != "" || exit.Violation != nil || exit.Terminated {
		t.Errorf("exit = code %d, fatal %q, violation %v, terminated %v; want code 0 and nothing read from stderr", exit.Code, exit.Fatal, exit.Violation, exit.Terminated)
	}
	if len(exit.Stderr) != maxStderrBytes || !strings.HasPrefix(exit.Stderr, forged) {
		t.Errorf("stderr kept %d bytes starting %.60q; want the first %d bytes as written", len(exit.Stderr), exit.Stderr, maxStderrBytes)
	}
}

func TestPiDurableTerminate(t *testing.T) {
	requireWorkerToolchain(t)

	t.Run("the real worker", func(t *testing.T) {
		worker := openWorker(t, newTestSupervisor(t, Options{}), testInvocation())
		if verdict := worker.Terminate(); verdict != TerminationGone {
			t.Fatalf("Terminate = %q, want %q", verdict, TerminationGone)
		}
		select {
		case <-worker.done:
		default:
			t.Fatal("Terminate returned before the worker was waited for")
		}
		if !errors.Is(syscall.Kill(-worker.pid, 0), syscall.ESRCH) {
			t.Errorf("process group %d not empty after Terminate", worker.pid)
		}
		if exit := worker.exit; !exit.Terminated || exit.Group != TerminationGone || exit.Code != -1 {
			t.Errorf("exit = %+v, want terminated by a signal, group gone", exit)
		}
		if again := worker.Terminate(); again != TerminationGone {
			t.Errorf("a second Terminate = %q", again)
		}
	})

	t.Run("a child in the worker's group", func(t *testing.T) {
		pidFile := filepath.Join(t.TempDir(), "child.pid")
		dir := fakeWorker(t, fmt.Sprintf("const child = spawn(\"sleep\", [\"600\"], { stdio: \"ignore\" });\nwriteFileSync(%q, String(child.pid));\nready();\nhang();\n", pidFile))
		worker := openWorker(t, newTestSupervisor(t, Options{WorkerDir: dir}), testInvocation())
		child := readPID(t, pidFile)
		if pgid, err := syscall.Getpgid(child); err != nil || pgid != worker.pid {
			t.Fatalf("child %d is in group %d (%v), want the worker's group %d", child, pgid, err, worker.pid)
		}
		if verdict := worker.Terminate(); verdict != TerminationGone {
			t.Fatalf("Terminate = %q, want %q", verdict, TerminationGone)
		}
		if !eventually(5*time.Second, func() bool { return processGone(child) }) {
			t.Errorf("child %d of the worker survived Terminate", child)
		}
	})

	t.Run("a child left behind by a worker that exits by itself", func(t *testing.T) {
		pidFile := filepath.Join(t.TempDir(), "child.pid")
		dir := fakeWorker(t, fmt.Sprintf("const child = spawn(\"sleep\", [\"600\"], { stdio: \"ignore\" });\nwriteFileSync(%q, String(child.pid));\nready();\nawait firstLine();\nprocess.exit(0);\n", pidFile))
		worker := openWorker(t, newTestSupervisor(t, Options{WorkerDir: dir}), testInvocation())
		child := readPID(t, pidFile)
		exit := waitExit(t, worker, 10*time.Second)
		if exit.Code != 0 || exit.Terminated || exit.Group != TerminationGone {
			t.Errorf("exit = %+v, want code 0, not terminated, group confirmed gone", exit)
		}
		if !processGone(child) {
			t.Errorf("child %d left in the worker's group survived the worker's end", child)
		}
	})

	t.Run("a child holding stdout, left behind by a worker that exits by itself", func(t *testing.T) {
		pidFile := filepath.Join(t.TempDir(), "child.pid")
		dir := fakeWorker(t, fmt.Sprintf("const child = spawn(\"sleep\", [\"600\"], { stdio: [\"ignore\", \"inherit\", \"ignore\"] });\nwriteFileSync(%q, String(child.pid));\nready();\nawait firstLine();\nprocess.exit(0);\n", pidFile))
		worker := openWorker(t, newTestSupervisor(t, Options{WorkerDir: dir}), testInvocation())
		child := readPID(t, pidFile)
		exit := waitExit(t, worker, 10*time.Second)
		if exit.Code != 0 || exit.Terminated || exit.Group != TerminationGone {
			t.Errorf("exit = %+v, want code 0, not terminated, group confirmed gone", exit)
		}
		if !processGone(child) {
			t.Errorf("child %d holding the worker's stdout survived the worker's end", child)
		}
	})

	t.Run("a partial line cut by the supervisor's kill is not a violation", func(t *testing.T) {
		written := filepath.Join(t.TempDir(), "written")
		// The write callback runs once the partial line reached the pipe.
		dir := fakeWorker(t, fmt.Sprintf("ready();\nawait firstLine();\nawait new Promise((resolve) => process.stdout.write(%q, resolve));\nwriteFileSync(%q, \"\");\nhang();\n",
			`{"v":1,"type":"fat`, written))
		worker := openWorker(t, newTestSupervisor(t, Options{WorkerDir: dir}), testInvocation())
		if !eventually(10*time.Second, func() bool { _, err := os.Stat(written); return err == nil }) {
			t.Fatal("the worker did not write its partial line")
		}
		if verdict := worker.Terminate(); verdict != TerminationGone {
			t.Fatalf("Terminate = %q, want %q", verdict, TerminationGone)
		}
		if exit := worker.exit; !exit.Terminated || exit.Violation != nil || exit.Group != TerminationGone {
			t.Errorf("exit = %+v, want terminated, no violation, group gone", exit)
		}
	})
}

// readPID reads a pid a scripted worker wrote and kills that process when the
// test ends if it still runs.
func readPID(t *testing.T, pidFile string) int {
	t.Helper()
	content, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(string(content))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if !processGone(pid) {
			_ = syscall.Kill(pid, syscall.SIGKILL)
		}
	})
	return pid
}

func TestPiDurableShutdownBound(t *testing.T) {
	requireWorkerToolchain(t)
	const bound = 500 * time.Millisecond

	t.Run("a worker that hangs after ready is terminated at the bound", func(t *testing.T) {
		dir := fakeWorker(t, "ready();\nhang();\n")
		worker := openWorker(t, newTestSupervisor(t, Options{WorkerDir: dir, ShutdownBound: bound}), testInvocation())
		started := time.Now()
		exit := worker.Close()
		elapsed := time.Since(started)
		if !exit.Terminated || exit.Group != TerminationGone || !processGone(worker.pid) {
			t.Errorf("exit = %+v, want the hanging worker terminated", exit)
		}
		if elapsed < bound || elapsed > bound+5*time.Second {
			t.Errorf("Close took %v, want the bound %v (plus the kill)", elapsed, bound)
		}
	})

	t.Run("Close spends one bound on both the send and the wait", func(t *testing.T) {
		const longBound = 2 * time.Second
		// The worker never reads stdin, so once its pipe is full the close message blocks.
		dir := fakeWorker(t, "ready();\nhang();\n")
		worker := openWorker(t, newTestSupervisor(t, Options{WorkerDir: dir, ShutdownBound: longBound}), testInvocation())
		if err := worker.stdin.SetWriteDeadline(time.Now().Add(200 * time.Millisecond)); err != nil {
			t.Fatal(err)
		}
		fill := make([]byte, 4*maxLineBytes)
		if written, err := worker.stdin.Write(fill); written == len(fill) || !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("filling the worker's stdin wrote %d bytes, %v; want a full pipe", written, err)
		}
		started := time.Now()
		exit := worker.Close()
		elapsed := time.Since(started)
		if !exit.Terminated || exit.Group != TerminationGone {
			t.Errorf("exit = %+v, want the worker terminated", exit)
		}
		if elapsed < longBound || elapsed > longBound+longBound*3/4 {
			t.Errorf("Close took %v, want one bound %v (plus the kill), not one for the send and another for the wait", elapsed, longBound)
		}
	})

	t.Run("a worker that never sends ready is terminated at Open's deadline", func(t *testing.T) {
		pidFile := filepath.Join(t.TempDir(), "worker.pid")
		dir := fakeWorker(t, fmt.Sprintf("writeFileSync(%q, String(process.pid));\nhang();\n", pidFile))
		root := runtimeRoot(t)
		supervisor := newTestSupervisor(t, Options{WorkerDir: dir, RuntimeRoot: root})
		ctx, cancel := context.WithTimeout(t.Context(), bound)
		defer cancel()
		started := time.Now()
		worker, err := supervisor.Open(ctx, testInvocation())
		if !errors.Is(err, context.DeadlineExceeded) || worker != nil {
			t.Fatalf("Open = %v, %v; want the context deadline", worker, err)
		}
		if elapsed := time.Since(started); elapsed > bound+5*time.Second {
			t.Errorf("Open took %v", elapsed)
		}
		if pid := readPID(t, pidFile); !processGone(pid) {
			t.Errorf("worker %d still runs after the refused Open", pid)
		}
		lock, err := os.OpenFile(filepath.Join(invocationDir(root), "owner.lock"), os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer lock.Close()
		if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
			t.Errorf("owner.lock still held after the refused Open: %v", err)
		}
	})
}

func TestPiDurableOptions(t *testing.T) {
	requireWorkerToolchain(t)
	worker := realWorkerDir(t)
	private := runtimeRoot
	for _, tc := range []struct {
		name string
		opts func(t *testing.T) Options
	}{
		{"relative runtime root", func(t *testing.T) Options { return Options{WorkerDir: worker, RuntimeRoot: "runtime"} }},
		{"unclean runtime root", func(t *testing.T) Options { return Options{WorkerDir: worker, RuntimeRoot: private(t) + "/."} }},
		{"missing runtime root", func(t *testing.T) Options {
			return Options{WorkerDir: worker, RuntimeRoot: filepath.Join(private(t), "absent")}
		}},
		{"runtime root not private", func(t *testing.T) Options {
			root := private(t)
			if err := os.Chmod(root, 0o750); err != nil {
				t.Fatal(err)
			}
			return Options{WorkerDir: worker, RuntimeRoot: root}
		}},
		{"runtime root is a symlink", func(t *testing.T) Options {
			link := filepath.Join(private(t), "link")
			if err := os.Symlink(private(t), link); err != nil {
				t.Fatal(err)
			}
			return Options{WorkerDir: worker, RuntimeRoot: link}
		}},
		{"runtime root inside the worker directory", func(t *testing.T) Options {
			dir := fakeWorker(t, "")
			root := filepath.Join(dir, "runtime")
			if err := os.Mkdir(root, 0o700); err != nil {
				t.Fatal(err)
			}
			return Options{WorkerDir: dir, RuntimeRoot: root}
		}},
		{"worker directory inside the runtime root", func(t *testing.T) Options {
			root := private(t)
			dir := filepath.Join(root, "worker")
			if err := os.CopyFS(dir, os.DirFS(fakeWorker(t, ""))); err != nil {
				t.Fatal(err)
			}
			return Options{WorkerDir: dir, RuntimeRoot: root}
		}},
		{"worker directory without src/main.ts", func(t *testing.T) Options {
			dir := fakeWorker(t, "")
			if err := os.Remove(filepath.Join(dir, "src", "main.ts")); err != nil {
				t.Fatal(err)
			}
			return Options{WorkerDir: dir, RuntimeRoot: private(t)}
		}},
		{"node not found", func(t *testing.T) Options {
			return Options{WorkerDir: worker, RuntimeRoot: private(t), NodePath: filepath.Join(private(t), "node")}
		}},
		{"worker directory without .node-version", func(t *testing.T) Options {
			dir := fakeWorker(t, "")
			if err := os.Remove(filepath.Join(dir, ".node-version")); err != nil {
				t.Fatal(err)
			}
			return Options{WorkerDir: dir, RuntimeRoot: private(t)}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := tc.opts(t)
			if supervisor, err := New(opts); err == nil {
				t.Fatalf("New accepted %+v: %+v", opts, supervisor)
			}
		})
	}

	t.Run("node not the pinned version", func(t *testing.T) {
		node := filepath.Join(t.TempDir(), "node")
		if err := os.WriteFile(node, []byte("#!/bin/sh\necho v23.11.0\n"), 0o700); err != nil {
			t.Fatal(err)
		}
		opts := Options{WorkerDir: worker, RuntimeRoot: private(t), NodePath: node}
		if supervisor, err := New(opts); !errors.Is(err, ErrVersionMismatch) {
			t.Fatalf("New with a node printing v23.11.0 = %+v, %v; want ErrVersionMismatch (worker/.node-version pins %s)", supervisor, err, pinnedNodeVersion)
		}
	})

	supervisor := newTestSupervisor(t, Options{})
	for _, tc := range []struct {
		name   string
		change func(*Invocation)
	}{
		{"run ID not a UUID", func(invocation *Invocation) { invocation.RunID = "../run" }},
		{"invocation ID not a UUID", func(invocation *Invocation) { invocation.InvocationID = strings.ToUpper(testInvocationID) }},
		{"operation ID not a UUID", func(invocation *Invocation) { invocation.OperationID = "op-1" }},
		{"empty manifest", func(invocation *Invocation) { invocation.Manifest = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			invocation := testInvocation()
			tc.change(&invocation)
			if worker, err := supervisor.Open(t.Context(), invocation); err == nil {
				worker.Terminate()
				t.Fatalf("Open accepted %+v", invocation)
			}
		})
	}
}
