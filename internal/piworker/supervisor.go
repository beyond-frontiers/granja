package piworker

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"

	"granja/internal/connector"
	"granja/internal/repository"
)

var (
	// ErrStorageOwned: another live process holds the invocation's owner.lock
	// (a worker of this or another supervisor, or an orphaned worker whose
	// owner died). No worker was started.
	ErrStorageOwned = errors.New("piworker: the invocation's storage is owned by a live worker")
	// ErrBindingMismatch: the invocation's binding.json records another
	// invocation, operation, manifest digest or toolchain. No worker was
	// started and the storage was not written.
	ErrBindingMismatch = errors.New("piworker: the invocation's storage is bound to another manifest, operation or toolchain")
	// ErrVersionMismatch: the node binary (New) or the worker's ready (Open)
	// reports another protocol, Node.js or package version than the pinned
	// ones. No supervisor was made, or the worker was terminated.
	ErrVersionMismatch = errors.New("piworker: a protocol, Node.js or package version differs from the pinned one")
	// ErrEnvironmentMismatch: the worker's ready reports environment variables
	// other than the allowlisted ones. The worker was terminated.
	ErrEnvironmentMismatch = errors.New("piworker: the worker's environment is not the allowlisted one")
	// ErrInvalidID: a run, invocation or operation ID that is not a canonical
	// lowercase UUID, so it could escape or alias a directory.
	ErrInvalidID = errors.New("piworker: ID is not a canonical lowercase UUID")
	// ErrManifestPrices: the manifest is not a JSON object or its model price
	// table is invalid. Nothing was opened or started.
	ErrManifestPrices = errors.New("piworker: the manifest's model price table is invalid")
)

// Meter runs one paid model request: it commits a reservation, calls provider,
// and settles the reservation with the usage provider returns.
// *repository.RunControlRepository satisfies it.
type Meter interface {
	Call(ctx context.Context, runID string, call repository.PaidCall, provider repository.ProviderFunc) (*repository.RunControl, error)
}

// Qualification configures the test-only qualification worker
// (worker/src/qualification.ts), which the supervisor then starts instead of
// src/main.ts and with which it also speaks q_arrival and q_gate. Production
// never sets it.
type Qualification struct {
	// OnArrival runs, on the worker's reading goroutine, when the worker's faux
	// provider announces that the request of callID arrived; that request waits
	// meanwhile. True releases it (q_gate); false kills the worker's process
	// group. Nil releases every request.
	OnArrival func(callID string) (release bool)
}

// defaultShutdownBound is the offline bound between close and the
// process-group kill (TASK-009 Q2); production sets its own.
const defaultShutdownBound = 10 * time.Second

var idPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// allowlistedEnvironment is the sorted list of the only variables a worker
// receives (proposal §3): nothing of the server's environment, so no provider
// credential and no NODE_OPTIONS.
var allowlistedEnvironment = []string{"HOME", "LANG", "PATH", "TMPDIR"}

// darwinInjectedVariable is set inside every macOS process that loads
// CoreFoundation, Node.js included, whatever its parent passed (its value is
// the user ID and text encoding). The worker reports it; Go never passes it.
const darwinInjectedVariable = "__CF_USER_TEXT_ENCODING"

// Options configure a Supervisor.
type Options struct {
	// WorkerDir is the absolute worker directory: package.json (its
	// dependencies are the pinned package versions), .node-version (the
	// pinned Node.js version) and src/main.ts.
	WorkerDir string
	// RuntimeRoot is an absolute, real directory of mode 0700 that only Granja
	// writes, disjoint from WorkerDir. It holds <run_id>/<invocation_id>/.
	RuntimeRoot string
	// NodePath is the node binary; "" means "node" on PATH. New resolves it once.
	NodePath string
	// ShutdownBound is how long Close waits for the worker to exit before
	// killing its process group; 0 means 10 s.
	ShutdownBound time.Duration
	// Meter reserves and settles each model request a worker asks for
	// (proposal §7). Without one every request is denied internal.
	Meter Meter
	// ClaimEpoch is the epoch of the invocation's active claim, presented with
	// every paid call. Offline it is fixed here; wiring the dispatcher's claim
	// is TASK-011/015.
	ClaimEpoch int64
	// NewCallID mints the call ID of each reservation; nil means a random UUID.
	// A qualification run injects a fixed sequence for golden output.
	NewCallID func() string
	// Qualification, when set, starts the test-only qualification worker.
	Qualification *Qualification
}

// Supervisor starts workers, one per invocation, each owning its storage
// directory <runtime_root>/<run_id>/<invocation_id>/ (proposal §4).
type Supervisor struct {
	workerDir       string
	root            string
	node            string
	nodeVersion     string
	packageVersions map[string]string
	shutdownBound   time.Duration
	entry           string // src/main.ts, or src/qualification.ts under Qualification
	meter           Meter
	claimEpoch      int64
	newCallID       func() string
	qualification   *Qualification
	// answerWait bounds the write of each grant, deny or q_gate:
	// defaultAnswerWait. Tests lower it.
	answerWait time.Duration
	// startProcess starts a worker process: (*exec.Cmd).Start. Tests wrap it
	// to count the processes started.
	startProcess func(*exec.Cmd) error
	// Test seams: dropAttachedReplies drops that many attached replies of each
	// worker (a lost acknowledgment); onLine sees every line a worker writes.
	dropAttachedReplies int
	onLine              func(line []byte)
}

// New checks the directories and the worker's entrypoint, reads the pinned
// package versions from the worker's package.json and the pinned Node.js
// version from its .node-version, and runs `node -v` once: another version is
// ErrVersionMismatch.
func New(opts Options) (*Supervisor, error) {
	if err := requirePrivateDir(opts.RuntimeRoot); err != nil {
		return nil, fmt.Errorf("piworker: runtime root: %w", err)
	}
	if err := requireRealDir(opts.WorkerDir); err != nil {
		return nil, fmt.Errorf("piworker: worker directory: %w", err)
	}
	if err := requireDisjoint(opts.RuntimeRoot, opts.WorkerDir); err != nil {
		return nil, err
	}
	entry := filepath.Join(opts.WorkerDir, "src", "main.ts")
	if opts.Qualification != nil {
		entry = filepath.Join(opts.WorkerDir, "src", "qualification.ts")
	}
	if info, err := os.Lstat(entry); err != nil || !info.Mode().IsRegular() {
		return nil, fmt.Errorf("piworker: worker directory %s has no %s file", opts.WorkerDir, entry)
	}
	versions, err := readPackageVersions(filepath.Join(opts.WorkerDir, "package.json"))
	if err != nil {
		return nil, err
	}
	pinnedNode, err := readNodeVersion(filepath.Join(opts.WorkerDir, ".node-version"))
	if err != nil {
		return nil, err
	}
	node, err := resolveNode(opts.NodePath)
	if err != nil {
		return nil, err
	}
	supervisor := &Supervisor{workerDir: opts.WorkerDir, root: opts.RuntimeRoot, node: node,
		packageVersions: versions, shutdownBound: opts.ShutdownBound, entry: entry, meter: opts.Meter,
		claimEpoch: opts.ClaimEpoch, newCallID: opts.NewCallID, qualification: opts.Qualification,
		answerWait: defaultAnswerWait, startProcess: (*exec.Cmd).Start}
	if supervisor.shutdownBound <= 0 {
		supervisor.shutdownBound = defaultShutdownBound
	}
	if supervisor.newCallID == nil {
		supervisor.newCallID = uuid.NewString
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, node, "-v")
	command.Env = supervisor.environment(os.TempDir())
	output, err := command.Output()
	if err != nil {
		return nil, fmt.Errorf("piworker: %s -v: %w", node, err)
	}
	if nodeVersion := strings.TrimSpace(string(output)); nodeVersion != pinnedNode {
		return nil, fmt.Errorf("%w: %s -v = %s, want %s (%s)",
			ErrVersionMismatch, node, nodeVersion, pinnedNode, filepath.Join(opts.WorkerDir, ".node-version"))
	}
	supervisor.nodeVersion = pinnedNode
	return supervisor, nil
}

// Invocation is one role invocation's identity and manifest.
type Invocation struct {
	RunID        string // names <runtime_root>/<run_id>
	InvocationID string // names the storage directory <run_id>/<invocation_id>
	OperationID  string // the start effect's operation ID (Pi's requestId)
	// Manifest is the dispatch manifest Go composed; its SHA-256 is bound to the
	// storage. The supervisor reads its model price table (manifestPrices).
	Manifest []byte
}

// modelRef names a model as a reserve does.
type modelRef struct{ provider, modelID string }

// manifestPrices reads the manifest's model price table: "models", a list of
// {provider, model_id, max_cents}, the declared maximum charge in integer USD
// cents of one request to that model (proposal §7.2). A worker names a model,
// never an amount; a model missing from the table is denied unpriced_model.
// No table means no priced model. Other members are not the supervisor's.
func manifestPrices(manifest []byte) (map[modelRef]int64, error) {
	var parsed struct {
		Models []struct {
			Provider string `json:"provider"`
			ModelID  string `json:"model_id"`
			MaxCents int64  `json:"max_cents"`
		} `json:"models"`
	}
	if err := json.Unmarshal(manifest, &parsed); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrManifestPrices, err)
	}
	prices := make(map[modelRef]int64, len(parsed.Models))
	for _, model := range parsed.Models {
		ref := modelRef{model.Provider, model.ModelID}
		switch _, repeated := prices[ref]; {
		case model.Provider == "" || model.ModelID == "":
			return nil, fmt.Errorf("%w: a model without a provider or model_id", ErrManifestPrices)
		case model.MaxCents < 1 || model.MaxCents > maxSafeInteger:
			return nil, fmt.Errorf("%w: %s/%s max_cents %d is outside 1..%d", ErrManifestPrices, model.Provider, model.ModelID, model.MaxCents, maxSafeInteger)
		case repeated:
			return nil, fmt.Errorf("%w: %s/%s is priced twice", ErrManifestPrices, model.Provider, model.ModelID)
		}
		prices[ref] = model.MaxCents
	}
	return prices, nil
}

// binding is binding.json: what the storage was first opened for. A later
// Open must match it byte for byte.
type binding struct {
	InvocationID    string            `json:"invocation_id"`
	OperationID     string            `json:"operation_id"`
	ManifestSHA256  string            `json:"manifest_sha256"`
	PackageVersions map[string]string `json:"package_versions"`
	NodeVersion     string            `json:"node_version"`
}

// Open starts the worker of one invocation. Before any worker is spawned it
// creates the storage directory, takes owner.lock (ErrStorageOwned if a live
// process holds it) and writes or checks binding.json (ErrBindingMismatch).
// The worker gets the storage directory as its argument and keeps its durable
// conversation there (pi.sqlite).
// The worker inherits the locked descriptor as fd 3, so the lock lasts while
// the worker process lives, even after this process dies. On macOS (measured
// in 009b; Linux not measured, behaviour may differ), processes the worker
// starts with node:child_process do not inherit it. Open then waits for the
// worker's ready, checks its versions and environment, and sends start. ctx
// bounds the handshake only; a worker that misses it is terminated. Open
// returns once start is sent; Attached waits for the worker's answer.
func (s *Supervisor) Open(ctx context.Context, invocation Invocation) (*Worker, error) {
	for _, id := range []string{invocation.RunID, invocation.InvocationID, invocation.OperationID} {
		if !idPattern.MatchString(id) {
			return nil, fmt.Errorf("%w: %q", ErrInvalidID, id)
		}
	}
	if len(invocation.Manifest) == 0 {
		return nil, errors.New("piworker: empty manifest")
	}
	prices, err := manifestPrices(invocation.Manifest)
	if err != nil {
		return nil, err
	}
	dir, err := s.storageDir(invocation)
	if err != nil {
		return nil, err
	}
	lock, err := lockStorage(dir)
	if err != nil {
		return nil, err
	}
	digest := connector.ManifestSHA256(invocation.Manifest)
	if err := bindStorage(dir, binding{InvocationID: invocation.InvocationID, OperationID: invocation.OperationID,
		ManifestSHA256: digest, PackageVersions: s.packageVersions, NodeVersion: s.nodeVersion}); err != nil {
		_ = lock.Close()
		return nil, err
	}
	worker, err := s.spawn(lock, invocation, prices)
	if err != nil {
		_ = lock.Close()
		return nil, err
	}
	select {
	case ready := <-worker.readyMessages:
		if err := s.checkReady(ready); err != nil {
			worker.Terminate()
			return nil, err
		}
		worker.ready = ready
	case <-worker.done:
		if worker.exit.Violation != nil {
			return nil, worker.exit.Violation
		}
		return nil, fmt.Errorf("piworker: the worker ended before ready: exit code %d, fatal %q", worker.exit.Code, worker.exit.Fatal)
	case <-ctx.Done():
		worker.Terminate()
		return nil, fmt.Errorf("piworker: waiting for ready: %w", ctx.Err())
	}
	deadline, _ := ctx.Deadline()
	worker.start = &startMessage{OperationID: invocation.OperationID, InvocationID: invocation.InvocationID, RunID: invocation.RunID,
		ManifestB64: base64.StdEncoding.EncodeToString(invocation.Manifest), ManifestSHA256: digest}
	if err := worker.sendStart(deadline); err != nil {
		worker.Terminate()
		return nil, fmt.Errorf("piworker: send start: %w", err)
	}
	return worker, nil
}

func (s *Supervisor) checkReady(ready readyMessage) error {
	switch {
	case ready.Protocol != protocolVersion:
		return fmt.Errorf("%w: protocol %d, want %d", ErrVersionMismatch, ready.Protocol, protocolVersion)
	case ready.Node != s.nodeVersion:
		return fmt.Errorf("%w: Node.js differs from %s", ErrVersionMismatch, s.nodeVersion)
	case !maps.Equal(ready.PackageVersions, s.packageVersions):
		return fmt.Errorf("%w: package versions differ from %v", ErrVersionMismatch, s.packageVersions)
	case !slices.Equal(reportedEnvironment(ready.EnvKeys), allowlistedEnvironment):
		return fmt.Errorf("%w: %d variables reported, want exactly %v", ErrEnvironmentMismatch, len(ready.EnvKeys), allowlistedEnvironment)
	}
	return nil
}

// reportedEnvironment drops the one variable macOS adds inside the worker.
func reportedEnvironment(keys []string) []string {
	if runtime.GOOS != "darwin" {
		return keys
	}
	return slices.DeleteFunc(slices.Clone(keys), func(key string) bool { return key == darwinInjectedVariable })
}

// environment is a worker's whole environment, in allowlistedEnvironment's
// order. home is a private temporary directory: HOME and TMPDIR.
func (s *Supervisor) environment(home string) []string {
	return []string{
		"HOME=" + home,
		"LANG=C.UTF-8",
		"PATH=" + filepath.Dir(s.node) + ":/usr/bin:/bin",
		"TMPDIR=" + home,
	}
}

// storageDir creates <root>/<run_id>/<invocation_id>/, each level 0700.
func (s *Supervisor) storageDir(invocation Invocation) (string, error) {
	dir := s.root
	for _, name := range []string{invocation.RunID, invocation.InvocationID} {
		dir = filepath.Join(dir, name)
		if err := os.Mkdir(dir, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
			return "", fmt.Errorf("piworker: create storage directory: %w", err)
		}
		if err := requirePrivateDir(dir); err != nil {
			return "", fmt.Errorf("piworker: storage directory: %w", err)
		}
	}
	return dir, nil
}

// lockStorage takes owner.lock's exclusive lock without waiting. The returned
// file holds the lock until every descriptor of it, including the worker's
// inherited one, is closed.
func lockStorage(dir string) (*os.File, error) {
	lock, err := os.OpenFile(filepath.Join(dir, "owner.lock"), os.O_RDWR|os.O_CREATE|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return nil, fmt.Errorf("piworker: open owner.lock: %w", err)
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = lock.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, ErrStorageOwned
		}
		return nil, fmt.Errorf("piworker: lock owner.lock: %w", err)
	}
	return lock, nil
}

// bindStorage writes binding.json on the first Open and afterwards requires
// the recorded bytes to equal want's.
func bindStorage(dir string, want binding) error {
	encoded, err := json.Marshal(want)
	if err != nil {
		return fmt.Errorf("piworker: encode binding: %w", err)
	}
	encoded = append(encoded, '\n')
	path := filepath.Join(dir, "binding.json")
	recorded, err := os.ReadFile(path)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return writeFileAtomic(dir, "binding.json", encoded)
	case err != nil:
		return fmt.Errorf("piworker: read binding.json: %w", err)
	case bytes.Equal(recorded, encoded):
		return nil
	}
	return fmt.Errorf("%w: %s", ErrBindingMismatch, bindingDifference(recorded, want))
}

// bindingDifference names the fields that differ, for the error message.
func bindingDifference(recorded []byte, want binding) string {
	var got binding
	if err := json.Unmarshal(recorded, &got); err != nil {
		return "binding.json is unreadable"
	}
	var differ []string
	if got.InvocationID != want.InvocationID {
		differ = append(differ, "invocation_id")
	}
	if got.OperationID != want.OperationID {
		differ = append(differ, "operation_id")
	}
	if got.ManifestSHA256 != want.ManifestSHA256 {
		differ = append(differ, "manifest_sha256")
	}
	if !maps.Equal(got.PackageVersions, want.PackageVersions) {
		differ = append(differ, "package_versions")
	}
	if got.NodeVersion != want.NodeVersion {
		differ = append(differ, "node_version")
	}
	if len(differ) == 0 {
		return "binding.json is not in its canonical form"
	}
	return strings.Join(differ, ", ") + " differ"
}

// writeFileAtomic writes dir/name through a synced temporary sibling and a
// rename, so a crash leaves either no file or the whole file.
func writeFileAtomic(dir, name string, content []byte) error {
	temporary, err := os.CreateTemp(dir, name+".partial-*")
	if err != nil {
		return fmt.Errorf("piworker: write %s: %w", name, err)
	}
	_, writeErr := temporary.Write(content)
	syncErr := temporary.Sync()
	closeErr := temporary.Close()
	if err := errors.Join(writeErr, syncErr, closeErr); err != nil {
		_ = os.Remove(temporary.Name())
		return fmt.Errorf("piworker: write %s: %w", name, err)
	}
	if err := os.Rename(temporary.Name(), filepath.Join(dir, name)); err != nil {
		_ = os.Remove(temporary.Name())
		return fmt.Errorf("piworker: write %s: %w", name, err)
	}
	parent, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("piworker: sync %s: %w", dir, err)
	}
	defer parent.Close()
	if err := parent.Sync(); err != nil {
		return fmt.Errorf("piworker: sync %s: %w", dir, err)
	}
	return nil
}

func readPackageVersions(path string) (map[string]string, error) {
	content, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("piworker: read the worker's package.json: %w", err)
	}
	var manifest struct {
		Dependencies map[string]string `json:"dependencies"`
	}
	if err := json.Unmarshal(content, &manifest); err != nil || len(manifest.Dependencies) == 0 {
		return nil, fmt.Errorf("piworker: %s has no readable dependencies", path)
	}
	return manifest.Dependencies, nil
}

// readNodeVersion reads the pinned Node.js version (.node-version holds it
// without the "v" that node -v prints).
func readNodeVersion(path string) (string, error) {
	content, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("piworker: read the worker's .node-version: %w", err)
	}
	pin := strings.TrimSpace(string(content))
	if pin == "" {
		return "", fmt.Errorf("piworker: %s is empty", path)
	}
	return "v" + pin, nil
}

func resolveNode(path string) (string, error) {
	if path == "" {
		path = "node"
	}
	found, err := exec.LookPath(path)
	if err != nil {
		return "", fmt.Errorf("piworker: find node %q: %w", path, err)
	}
	resolved, err := filepath.Abs(found)
	if err != nil {
		return "", fmt.Errorf("piworker: find node %q: %w", path, err)
	}
	return resolved, nil
}

// requireRealDir accepts an absolute, clean path to a directory that is not a
// symlink (as internal/workspace's root).
func requireRealDir(path string) error {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return fmt.Errorf("%q is not a clean absolute path", path)
	}
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("%s is not a directory", path)
	}
	return nil
}

// requirePrivateDir is requireRealDir plus mode 0700.
func requirePrivateDir(path string) error {
	if err := requireRealDir(path); err != nil {
		return err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if info.Mode().Perm() != 0o700 {
		return fmt.Errorf("%s has mode %v, want 0700", path, info.Mode().Perm())
	}
	return nil
}

// requireDisjoint refuses a runtime root and worker directory of which one
// contains the other, after resolving symlinks in their parents.
func requireDisjoint(root, workerDir string) error {
	resolvedRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		return fmt.Errorf("piworker: runtime root: %w", err)
	}
	resolvedWorker, err := filepath.EvalSymlinks(workerDir)
	if err != nil {
		return fmt.Errorf("piworker: worker directory: %w", err)
	}
	if contains(resolvedRoot, resolvedWorker) || contains(resolvedWorker, resolvedRoot) {
		return fmt.Errorf("piworker: runtime root %s and worker directory %s overlap", root, workerDir)
	}
	return nil
}

func contains(parent, path string) bool {
	relative, err := filepath.Rel(parent, path)
	return err == nil && relative != ".." && !strings.HasPrefix(relative, ".."+string(filepath.Separator))
}
