// Package connectortest holds the fake execution-environment connector and the
// reusable contract suite every connector must pass (TASK-007 proposal §3a).
package connectortest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"granja/internal/connector"
	"granja/internal/implementation"
)

// Method names in the call log.
const (
	MethodStart     = "Start"
	MethodAttach    = "Attach"
	MethodObserve   = "Observe"
	MethodTerminate = "Terminate"
	MethodList      = "List"
	MethodTeardown  = "Teardown"
	MethodClose     = "Close"
)

var (
	errReplyLost            = errors.New("fake connector: reply lost")
	errCrashInsideStart     = errors.New("fake connector: crashed inside Start (environment provisioned, agent not started)")
	errCrashInsideTerminate = errors.New("fake connector: crashed inside Terminate (tombstoned, verdict not reached)")
	errNoAgent              = errors.New("fake connector: no agent or environment for the operation")
	errAttachFailed         = errors.New("fake connector: attach failed")
	errChannelClosed        = errors.New("fake connector: channel closed")
	errChannelBroken        = errors.New("fake connector: channel broken")
	errEnvironmentLost      = errors.New("fake connector: environment lost")
)

// Call is one method call in the call log. For Terminate, OperationID is the
// abort operation and StartOperationID its start; otherwise OperationID is the
// start operation. List has none. No call holds a secret.
type Call struct {
	Client           string
	Method           string
	OperationID      string
	StartOperationID string
}

// Script is the fake's scripted agent, carried in StartRequest.Manifest
// (ScriptManifest). Each Advance releases the next message; the Advance after the
// last message makes the agent exit with ExitCode. With LeaveChild a child of the
// agent keeps running after the agent exits, until Terminate kills it. With Flood
// the agent emits a new message on every Next (EventID "<Flood.EventID>-<n>"),
// never exiting by itself; dispatcher tests use it, the contract does not.
type Script struct {
	Messages   []connector.AgentMessage `json:",omitempty"`
	ExitCode   int                      `json:",omitempty"`
	LeaveChild bool                     `json:",omitempty"`
	Flood      *connector.AgentMessage  `json:",omitempty"`
}

// ScriptManifest encodes a script as a manifest; it panics if a message payload
// is not valid JSON. A manifest that does not decode as a script starts a silent
// agent.
func ScriptManifest(script Script) []byte {
	manifest, err := json.Marshal(script)
	if err != nil {
		panic(err) // a Script always encodes
	}
	return manifest
}

// CredentialView is what the fake keeps of a scoped credential: never the secret.
type CredentialView struct {
	Name      string
	Scope     string
	ExpiresAt time.Time
}

// Inspection is what the backend holds for one start operation.
type Inspection struct {
	Environments  int // live environments tagged with the operation (0 or 1)
	Ref           string
	Tags          map[string]string
	Workspace     string
	Credentials   []CredentialView
	Variables     []string // names visible to the agent: exactly its credentials' names
	Services      []connector.ServiceSpec
	Egress        []string
	AgentsStarted int  // agent processes ever started for the operation
	Running       bool // a process of the agent's tree is running
	Record        string
}

// Barrier holds one Start inside the backend after it started the agent and
// before it returns, until Unblock. A caller whose context ends at the barrier
// gets the context's error; the backend operation stays in flight (contract rule
// 4) until Unblock.
type Barrier struct {
	reached     chan struct{}
	release     chan struct{}
	releaseOnce sync.Once
}

// Reached is closed when a Start arrives at the barrier.
func (b *Barrier) Reached() <-chan struct{} { return b.reached }

// Unblock lets the held Start finish.
func (b *Barrier) Unblock() { b.releaseOnce.Do(func() { close(b.release) }) }

// Backend is the fake's shared in-memory state, standing in for a connector's
// durable per-operation record (rule 3): it survives a dropped client, and
// several clients may share it. Per-operation serialization (rule 4) lives here.
type Backend struct {
	name string

	mu           sync.Mutex
	changed      chan struct{} // closed and replaced on every change that a waiting Next may need
	operations   map[string]*operation
	verdicts     map[string]connector.Status // Terminate verdicts by abort operation
	locks        map[string]chan struct{}    // per-operation serialization, shared by every client
	clients      int
	environments int
	missing      map[string]bool // service images not yet published
	faults       faultPoints
	hook         func(Call)
	calls        []Call
}

type faultPoints struct {
	lostReplies          map[string]bool // method + " " + start operation
	crashInsideStart     map[string]bool
	crashInsideTerminate map[string]bool
	unobservable         map[string]bool
	ignoreKill           map[string]bool
	breakChannel         map[string]bool
	failAttach           map[string]int
	holds                map[string]*Barrier
}

type operation struct {
	id               string
	first            *requestFields // the first StartRequest's non-secret fields
	tombstoned       bool
	refusal          string // non-empty: refused, final (rule 1)
	ref              string
	environment      *environment // nil before provisioning, after Teardown or once vanished
	agent            *agent       // nil until an agent was started
	agentsStarted    int
	vanished         bool
	vanishGuaranteed bool
}

type requestFields struct {
	RunID, InvocationID, Workspace, ManifestSHA256 string
	Services                                       []connector.ServiceSpec
	Egress                                         []string
}

type environment struct {
	tags        map[string]string
	workspace   string
	credentials []CredentialView
	services    []connector.ServiceSpec
	egress      []string
}

type agent struct {
	script       Script
	released     int
	messages     []connector.AgentMessage // emitted, in order
	exited       bool
	childRunning bool
	killed       bool
}

func (a *agent) treeEnded() bool { return a.killed || (a.exited && !a.childRunning) }

// agentMayRun reports whether a process of the agent's tree may still run. A
// vanished environment runs nothing only when the provider guarantees it.
func (op *operation) agentMayRun() bool {
	switch {
	case op.agent == nil:
		return false
	case op.vanished:
		return !op.vanishGuaranteed
	}
	return !op.agent.treeEnded()
}

// NewBackend returns an empty backend. Name must be unique among backends.
func NewBackend(name string) *Backend {
	return &Backend{
		name:       name,
		changed:    make(chan struct{}),
		operations: map[string]*operation{},
		verdicts:   map[string]connector.Status{},
		locks:      map[string]chan struct{}{},
		missing:    map[string]bool{},
		faults: faultPoints{
			lostReplies: map[string]bool{}, crashInsideStart: map[string]bool{}, crashInsideTerminate: map[string]bool{},
			unobservable: map[string]bool{}, ignoreKill: map[string]bool{}, breakChannel: map[string]bool{},
			failAttach: map[string]int{}, holds: map[string]*Barrier{},
		},
	}
}

// Client returns a new client on the backend, as a restarted dispatcher would.
func (b *Backend) Client() *Fake {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.clients++
	return &Fake{backend: b, client: b.name + "/client-" + strconv.Itoa(b.clients)}
}

// SetHook runs hook before every Start, Terminate and Teardown, before the
// backend acts, outside the backend's locks.
func (b *Backend) SetHook(hook func(Call)) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.hook = hook
}

// Calls returns the call log.
func (b *Backend) Calls() []Call {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.calls)
}

// Fault points. Each applies to one start operation; the reply-loss and crash
// points fire once.

// LoseReply makes the next Start, Terminate or Teardown of startOp apply its
// effect and then lose the reply (an error).
func (b *Backend) LoseReply(method, startOp string) {
	b.setFault(b.faults.lostReplies, method+" "+startOp)
}

// CrashInsideStart makes the next Start of startOp provision the environment,
// not start the agent, and lose the reply.
func (b *Backend) CrashInsideStart(startOp string) { b.setFault(b.faults.crashInsideStart, startOp) }

// CrashInsideTerminate makes the next Terminate of startOp tombstone it, reach no
// verdict and lose the reply.
func (b *Backend) CrashInsideTerminate(startOp string) {
	b.setFault(b.faults.crashInsideTerminate, startOp)
}

// Unobservable makes Start, Observe and Terminate of startOp answer indeterminate.
func (b *Backend) Unobservable(startOp string) { b.setFault(b.faults.unobservable, startOp) }

// IgnoreKill makes Terminate of startOp see the process tree survive (refused).
func (b *Backend) IgnoreKill(startOp string) { b.setFault(b.faults.ignoreKill, startOp) }

// BreakChannelOnce makes the next Next on an open channel of startOp fail; that
// channel stays broken, the environment stays, and a new Attach replays.
func (b *Backend) BreakChannelOnce(startOp string) { b.setFault(b.faults.breakChannel, startOp) }

// FailAttach makes the next times Attach calls of startOp fail, the environment kept.
func (b *Backend) FailAttach(startOp string, times int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.faults.failAttach[startOp] = times
}

// SetImageMissing makes every Start naming image in its services refused.
func (b *Backend) SetImageMissing(image string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.missing[image] = true
}

// PublishImage makes image available. Refusals already given stay final.
func (b *Backend) PublishImage(image string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.missing, image)
}

// HoldStart sets a barrier for the next Start of startOp.
func (b *Backend) HoldStart(startOp string) *Barrier {
	barrier := &Barrier{reached: make(chan struct{}), release: make(chan struct{})}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.faults.holds[startOp] = barrier
	return barrier
}

// Vanish removes startOp's environment outside the connector's control. With
// guaranteed, the provider guarantees a vanished environment runs nothing.
func (b *Backend) Vanish(startOp string, guaranteed bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	op := b.operation(startOp)
	op.vanished, op.vanishGuaranteed = true, guaranteed
	op.environment = nil
	b.notify()
}

// Advance opens the scripted agent's next gate: it emits the next message, or
// exits once every message was emitted.
func (b *Backend) Advance(startOp string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	op := b.operations[startOp]
	if op == nil || op.agent == nil {
		return fmt.Errorf("advance %s: %w", startOp, errNoAgent)
	}
	agent := op.agent
	if agent.exited || agent.killed {
		return fmt.Errorf("advance %s: the agent already ended", startOp)
	}
	if agent.released < len(agent.script.Messages) {
		agent.messages = append(agent.messages, agent.script.Messages[agent.released])
		agent.released++
	} else {
		agent.exited = true
		agent.childRunning = agent.script.LeaveChild
	}
	b.notify()
	return nil
}

// RunToExit emits every remaining message and makes the agent exit.
func (b *Backend) RunToExit(startOp string) error {
	for {
		b.mu.Lock()
		op := b.operations[startOp]
		exited := op != nil && op.agent != nil && op.agent.exited
		b.mu.Unlock()
		if exited {
			return nil
		}
		if err := b.Advance(startOp); err != nil {
			return err
		}
	}
}

// Inspect reports what the backend holds for startOp.
func (b *Backend) Inspect(startOp string) Inspection {
	b.mu.Lock()
	defer b.mu.Unlock()
	op := b.operations[startOp]
	if op == nil {
		return Inspection{}
	}
	inspection := Inspection{Ref: op.ref, AgentsStarted: op.agentsStarted, Running: op.agentMayRun()}
	if env := op.environment; env != nil {
		inspection.Environments = 1
		inspection.Tags = maps.Clone(env.tags)
		inspection.Workspace = env.workspace
		inspection.Credentials = slices.Clone(env.credentials)
		for _, credential := range env.credentials {
			inspection.Variables = append(inspection.Variables, credential.Name)
		}
		inspection.Services = slices.Clone(env.services)
		inspection.Egress = slices.Clone(env.egress)
	}
	var record strings.Builder
	fmt.Fprintf(&record, "operation %+v\nfirst %+v\n", *op, op.first)
	if op.environment != nil {
		fmt.Fprintf(&record, "environment %+v\n", *op.environment)
	}
	if op.agent != nil {
		fmt.Fprintf(&record, "agent %+v\n", *op.agent)
	}
	fmt.Fprintf(&record, "calls %+v\n", b.calls)
	inspection.Record = record.String()
	return inspection
}

// FakeHarness runs the contract against a fresh fake backend with every hook.
func FakeHarness(t *testing.T) Target {
	backend := NewBackend("fake-" + strings.ReplaceAll(t.Name(), "/", "-"))
	return Target{
		NewClient: func() connector.Connector { return backend.Client() },
		Manifest:  ScriptManifest,
		Advance: func(startOp string) {
			t.Helper()
			if err := backend.Advance(startOp); err != nil {
				t.Fatal(err)
			}
		},
		Inspect: backend.Inspect,
		Faults: Faults{
			LoseReply:            backend.LoseReply,
			CrashInsideStart:     backend.CrashInsideStart,
			CrashInsideTerminate: backend.CrashInsideTerminate,
			ImageMissing: func(image string) func() {
				backend.SetImageMissing(image)
				return func() { backend.PublishImage(image) }
			},
			Unobservable:     backend.Unobservable,
			IgnoreKill:       backend.IgnoreKill,
			Vanish:           backend.Vanish,
			BreakChannelOnce: backend.BreakChannelOnce,
			FailAttach:       backend.FailAttach,
			HoldStart: func(startOp string) (<-chan struct{}, func()) {
				barrier := backend.HoldStart(startOp)
				return barrier.Reached(), barrier.Unblock
			},
			Unenforceable: func(req *connector.StartRequest) { req.Network.Egress = []string{"*"} },
		},
	}
}

// Fake is one client of a Backend; it implements connector.Connector.
type Fake struct {
	backend *Backend
	client  string
}

var _ connector.Connector = (*Fake)(nil)

func (f *Fake) Name() string { return f.backend.name }

// ClientID names the client in the call log.
func (f *Fake) ClientID() string { return f.client }

func (f *Fake) Start(ctx context.Context, req connector.StartRequest) (connector.Status, error) {
	b := f.backend
	b.logCall(Call{Client: f.client, Method: MethodStart, OperationID: req.OperationID})
	unlock, err := f.lockOperation(ctx, req.OperationID)
	if err != nil {
		return connector.Status{}, err
	}
	status, barrier, err := b.start(req)
	if barrier != nil {
		close(barrier.reached)
		select {
		case <-barrier.release:
		case <-ctx.Done():
			// The caller gave up; the backend operation stays in flight until released.
			go func() { <-barrier.release; unlock() }()
			return connector.Status{}, ctx.Err()
		}
	}
	unlock()
	if err == nil && b.takeFault(b.faults.lostReplies, MethodStart+" "+req.OperationID) {
		return connector.Status{}, errReplyLost
	}
	return status, err
}

func (f *Fake) Attach(ctx context.Context, startOp string) (connector.AgentChannel, error) {
	b := f.backend
	b.logCall(Call{Client: f.client, Method: MethodAttach, OperationID: startOp})
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.faults.failAttach[startOp] > 0 {
		b.faults.failAttach[startOp]--
		return nil, errAttachFailed
	}
	op := b.operations[startOp]
	if op == nil || op.agent == nil || op.environment == nil {
		return nil, errNoAgent
	}
	channel := &agentChannel{fake: f, op: op}
	return channel, nil
}

func (f *Fake) Observe(ctx context.Context, startOp string) (connector.Status, error) {
	b := f.backend
	b.logCall(Call{Client: f.client, Method: MethodObserve, OperationID: startOp})
	unlock, err := f.lockOperation(ctx, startOp)
	if err != nil {
		return connector.Status{}, err
	}
	defer unlock()
	b.mu.Lock()
	defer b.mu.Unlock()
	op := b.operations[startOp]
	switch {
	case op == nil:
		return connector.Status{OperationID: startOp, Observation: implementation.EffectObservationNotFound}, nil
	case b.faults.unobservable[startOp]:
		return connector.Status{OperationID: startOp, Observation: implementation.EffectObservationIndeterminate, Ref: op.ref}, nil
	}
	return b.status(op), nil
}

func (f *Fake) Terminate(ctx context.Context, abortOp, startOp string) (connector.Status, error) {
	b := f.backend
	b.logCall(Call{Client: f.client, Method: MethodTerminate, OperationID: abortOp, StartOperationID: startOp})
	unlock, err := f.lockOperation(ctx, startOp)
	if err != nil {
		return connector.Status{}, err
	}
	defer unlock()
	status, err := b.terminate(abortOp, startOp)
	if err == nil && b.takeFault(b.faults.lostReplies, MethodTerminate+" "+startOp) {
		return connector.Status{}, errReplyLost
	}
	return status, err
}

func (f *Fake) List(ctx context.Context) ([]connector.Status, error) {
	b := f.backend
	b.logCall(Call{Client: f.client, Method: MethodList})
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	var live []connector.Status
	for _, op := range b.operations {
		if op.environment != nil {
			live = append(live, b.status(op))
		}
	}
	sort.Slice(live, func(i, j int) bool { return live[i].OperationID < live[j].OperationID })
	return live, nil
}

func (f *Fake) Teardown(ctx context.Context, startOp string) error {
	b := f.backend
	b.logCall(Call{Client: f.client, Method: MethodTeardown, OperationID: startOp})
	unlock, err := f.lockOperation(ctx, startOp)
	if err != nil {
		return err
	}
	defer unlock()
	if err := b.teardown(startOp); err != nil {
		return err
	}
	if b.takeFault(b.faults.lostReplies, MethodTeardown+" "+startOp) {
		return errReplyLost
	}
	return nil
}

// lockOperation serializes Start, Terminate, Teardown and Observe of one start
// operation across every client of the backend (rule 4). A caller whose context
// ends while it waits gets the context's error.
func (f *Fake) lockOperation(ctx context.Context, startOp string) (unlock func(), err error) {
	lock := f.backend.operationLock(startOp)
	select {
	case lock <- struct{}{}:
		return func() { <-lock }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (b *Backend) operationLock(key string) chan struct{} {
	b.mu.Lock()
	defer b.mu.Unlock()
	lock, ok := b.locks[key]
	if !ok {
		lock = make(chan struct{}, 1)
		b.locks[key] = lock
	}
	return lock
}

func (b *Backend) start(req connector.StartRequest) (connector.Status, *Barrier, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	op := b.operation(req.OperationID)
	fields := fieldsOf(req)
	if op.first == nil {
		op.first = &fields
	}
	if op.refusal != "" {
		return b.status(op), nil, nil
	}
	if op.agent != nil { // rule 3: once an agent was started, never refused or resumed
		return b.status(op), nil, nil
	}
	if op.tombstoned {
		return b.refuse(op, "operation tombstoned before an agent started"), nil, nil
	}
	if !sameFields(*op.first, fields) {
		return b.refuse(op, "resend differs from the first request"), nil, nil
	}
	if connector.ManifestSHA256(req.Manifest) != req.ManifestSHA256 {
		return b.refuse(op, "manifest digest mismatch"), nil, nil
	}
	if reason := unenforceable(req); reason != "" {
		return b.refuse(op, reason), nil, nil
	}
	for _, service := range req.Services {
		if b.missing[service.Image] {
			return b.refuse(op, "service image "+service.Image+" unavailable"), nil, nil
		}
	}
	if b.faults.unobservable[op.id] {
		return connector.Status{OperationID: op.id, Observation: implementation.EffectObservationIndeterminate}, nil, nil
	}
	if op.environment == nil {
		b.provision(op, req)
	}
	if b.faults.crashInsideStart[op.id] {
		delete(b.faults.crashInsideStart, op.id)
		return connector.Status{}, nil, errCrashInsideStart
	}
	op.environment.credentials = credentialViews(req.Credentials) // the request that starts the agent
	op.agent = &agent{script: decodeScript(req.Manifest)}
	op.agentsStarted++
	b.notify()
	barrier := b.faults.holds[op.id]
	delete(b.faults.holds, op.id)
	return b.status(op), barrier, nil
}

func (b *Backend) provision(op *operation, req connector.StartRequest) {
	b.environments++
	op.ref = b.name + "-env-" + strconv.Itoa(b.environments)
	op.environment = &environment{
		tags: map[string]string{
			connector.TagOperationID:  req.OperationID,
			connector.TagRunID:        req.RunID,
			connector.TagInvocationID: req.InvocationID,
		},
		workspace:   req.Workspace,
		credentials: credentialViews(req.Credentials),
		services:    slices.Clone(req.Services),
		egress:      slices.Clone(req.Network.Egress),
	}
}

func (b *Backend) refuse(op *operation, reason string) connector.Status {
	op.refusal = reason
	return b.status(op)
}

func (b *Backend) terminate(abortOp, startOp string) (connector.Status, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if verdict, ok := b.verdicts[abortOp]; ok {
		return verdict, nil
	}
	op := b.operation(startOp)
	op.tombstoned = true
	if b.faults.crashInsideTerminate[startOp] {
		delete(b.faults.crashInsideTerminate, startOp)
		return connector.Status{}, errCrashInsideTerminate
	}
	verdict := connector.Status{OperationID: abortOp, Observation: b.kill(op), Ref: op.ref}
	b.verdicts[abortOp] = verdict
	b.notify()
	return verdict, nil
}

// kill kills the agent's process tree, removes the scoped credentials and
// verifies (rule 6). Every gone answer leaves no credential in the environment.
func (b *Backend) kill(op *operation) implementation.EffectObservation {
	switch {
	case b.faults.unobservable[op.id]:
		return implementation.EffectObservationIndeterminate
	case op.vanished && !op.vanishGuaranteed:
		return implementation.EffectObservationIndeterminate
	case op.vanished:
		return implementation.EffectObservationGone // the environment and its credentials are gone
	case op.agent == nil: // never started, and the tombstone keeps it so
		removeCredentials(op)
		return implementation.EffectObservationGone
	case b.faults.ignoreKill[op.id] && !op.agent.treeEnded():
		return implementation.EffectObservationRefused
	}
	op.agent.killed = true
	op.agent.childRunning = false
	removeCredentials(op)
	return implementation.EffectObservationGone
}

func removeCredentials(op *operation) {
	if op.environment != nil {
		op.environment.credentials = nil
	}
}

func (b *Backend) teardown(startOp string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	op := b.operation(startOp)
	op.tombstoned = true
	if op.agentMayRun() {
		return connector.ErrAgentRunning
	}
	op.environment = nil
	return nil
}

// status answers for a start operation. Once an agent was started it is never
// not_found or refused (rule 3).
func (b *Backend) status(op *operation) connector.Status {
	status := connector.Status{OperationID: op.id, Ref: op.ref, Detail: op.refusal}
	switch {
	case op.vanished && op.vanishGuaranteed:
		status.Observation = implementation.EffectObservationExited
	case op.vanished:
		status.Observation = implementation.EffectObservationIndeterminate
	case op.agent != nil && op.agent.treeEnded():
		status.Observation = implementation.EffectObservationExited
		if !op.agent.killed {
			exitCode := op.agent.script.ExitCode
			status.ExitCode = &exitCode
		}
	case op.agent != nil:
		status.Observation = implementation.EffectObservationRunning
	case op.refusal != "":
		status.Observation = implementation.EffectObservationRefused
	case op.tombstoned:
		status.Observation = implementation.EffectObservationRefused // rule 4: tombstoned before any agent started
	default:
		status.Observation = implementation.EffectObservationNotFound // received, no agent started: a resend is safe
	}
	return status
}

// operation returns startOp's record, writing it when first received (rule 3).
func (b *Backend) operation(startOp string) *operation {
	op, ok := b.operations[startOp]
	if !ok {
		op = &operation{id: startOp}
		b.operations[startOp] = op
	}
	return op
}

func (b *Backend) logCall(call Call) {
	b.mu.Lock()
	b.calls = append(b.calls, call)
	hook := b.hook
	b.mu.Unlock()
	if hook != nil && (call.Method == MethodStart || call.Method == MethodTerminate || call.Method == MethodTeardown) {
		hook(call)
	}
}

func (b *Backend) setFault(points map[string]bool, key string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	points[key] = true
}

func (b *Backend) takeFault(points map[string]bool, key string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !points[key] {
		return false
	}
	delete(points, key)
	return true
}

func (b *Backend) notify() {
	close(b.changed)
	b.changed = make(chan struct{})
}

type agentChannel struct {
	fake   *Fake
	op     *operation
	cursor int
	closed bool
	broken bool
}

func (c *agentChannel) Next(ctx context.Context) (connector.AgentMessage, error) {
	b := c.fake.backend
	for {
		b.mu.Lock()
		message, ready, err := c.poll()
		wait := b.changed
		b.mu.Unlock()
		if ready {
			return message, err
		}
		select {
		case <-ctx.Done():
			return connector.AgentMessage{}, ctx.Err()
		case <-wait:
		}
	}
}

// poll runs under the backend lock; ready is false when nothing is ready yet.
func (c *agentChannel) poll() (message connector.AgentMessage, ready bool, err error) {
	b := c.fake.backend
	switch {
	case c.closed:
		return connector.AgentMessage{}, true, errChannelClosed
	case c.broken:
		return connector.AgentMessage{}, true, errChannelBroken
	case c.op.vanished:
		return connector.AgentMessage{}, true, errEnvironmentLost
	case b.faults.breakChannel[c.op.id]:
		delete(b.faults.breakChannel, c.op.id)
		c.broken = true
		return connector.AgentMessage{}, true, errChannelBroken
	}
	agent := c.op.agent
	if agent.script.Flood != nil && !agent.treeEnded() && c.cursor == len(agent.messages) {
		flood := *agent.script.Flood
		flood.EventID = fmt.Sprintf("%s-%d", flood.EventID, len(agent.messages)+1)
		agent.messages = append(agent.messages, flood)
	}
	if c.cursor < len(agent.messages) {
		c.cursor++
		return agent.messages[c.cursor-1], true, nil
	}
	if agent.treeEnded() {
		return connector.AgentMessage{}, true, io.EOF
	}
	return connector.AgentMessage{}, false, nil
}

func (c *agentChannel) Close() error {
	b := c.fake.backend
	b.logCall(Call{Client: c.fake.client, Method: MethodClose, OperationID: c.op.id})
	b.mu.Lock()
	defer b.mu.Unlock()
	c.closed = true
	b.notify()
	return nil
}

func fieldsOf(req connector.StartRequest) requestFields {
	return requestFields{
		RunID: req.RunID, InvocationID: req.InvocationID, Workspace: req.Workspace, ManifestSHA256: req.ManifestSHA256,
		Services: slices.Clone(req.Services), Egress: slices.Clone(req.Network.Egress),
	}
}

func sameFields(a, b requestFields) bool {
	return a.RunID == b.RunID && a.InvocationID == b.InvocationID && a.Workspace == b.Workspace &&
		a.ManifestSHA256 == b.ManifestSHA256 && slices.Equal(a.Services, b.Services) && slices.Equal(a.Egress, b.Egress)
}

// unenforceable names a spec the fake cannot enforce: an egress entry that is
// not an explicit host:port.
func unenforceable(req connector.StartRequest) string {
	for _, egress := range req.Network.Egress {
		host, port, err := net.SplitHostPort(egress)
		if err != nil || host == "" || port == "" || strings.Contains(host, "*") {
			return fmt.Sprintf("egress %q cannot be enforced", egress)
		}
	}
	return ""
}

func credentialViews(credentials []connector.ScopedCredential) []CredentialView {
	views := make([]CredentialView, 0, len(credentials))
	for _, credential := range credentials {
		views = append(views, CredentialView{Name: credential.Name, Scope: credential.Scope, ExpiresAt: credential.ExpiresAt})
	}
	return views
}

func decodeScript(manifest []byte) Script {
	var script Script
	if err := json.Unmarshal(manifest, &script); err != nil {
		return Script{}
	}
	return script
}
