package piworker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"granja/internal/connector"
	"granja/internal/implementation"
	"granja/internal/repository"
)

// Termination is whether a worker's process group was confirmed empty.
type Termination string

const (
	TerminationGone          Termination = "gone"
	TerminationIndeterminate Termination = "indeterminate"
)

const (
	// terminateWait bounds the wait for a killed worker to be reaped and for its
	// process group to empty.
	terminateWait = 5 * time.Second
	// defaultAnswerWait bounds the write of a grant, deny or q_gate. A worker
	// that does not read its channel for that long is killed.
	defaultAnswerWait = 5 * time.Second
	// stderrDrainWait bounds the wait for the last stderr bytes after an exit.
	stderrDrainWait = time.Second
	maxStderrBytes  = 64 << 10
)

// ErrAbortUnacknowledged: the worker did not acknowledge an abort within the
// bound, so its process group was killed.
var ErrAbortUnacknowledged = errors.New("piworker: the worker did not acknowledge abort within the bound and was terminated")

// errWorkerEnded: the worker ended, so nothing can be sent to or awaited from it.
var errWorkerEnded = errors.New("piworker: the worker ended")

// Verdict is the supervisor's judgement of a worker's end. It is a value only:
// it changes no run state.
type Verdict string

// VerdictUnsafeRecovery: the worker could not open its durable storage
// (fatal storage_open_failed), so its conversation cannot be recovered. The
// supervisor starts nothing further for it and never retries. Detection is
// what SQLite and Pi report when the storage opens: corruption that opens
// cleanly is not detected.
const VerdictUnsafeRecovery Verdict = "unsafe_recovery"

// Attached is the worker's report that its durable conversation is open
// (proposal §3): Pi's root conversation and the submission of the start's
// operation ID (Pi's requestId), with whether this start created it and how
// many submissions the worker counted in its storage.
type Attached struct {
	RootID           string
	SubmissionID     string
	Created          bool
	SubmissionsTotal int64
}

// Phase is one completion observation of the worker's run (proposal §6.1):
// answered (with the number of after-run tasks it still waits for),
// unanswered (with Pi's reason) or idle. The supervisor records phases and
// decides nothing from them.
type Phase struct {
	State           string
	AfterRunPending int64
	Reason          string
}

// Exit is what the supervisor observed when a worker ended.
type Exit struct {
	Code       int                // the exit code; -1 when a signal ended the worker
	Fatal      string             // the code of the worker's fatal message, "" if none
	Violation  *ProtocolViolation // the violation the worker was terminated for, nil if none
	Terminated bool               // the supervisor killed the worker's process group
	// Group is whether the process group was confirmed empty once the worker
	// ended (anything left in it is killed first). A descendant that left the
	// group (setsid) is not seen: confirmation beyond that is the connector's.
	Group  Termination
	Stderr string // the first 64 KiB of stderr: diagnostics, never interpreted
	// Calls are the model requests the worker asked for, in order, with what
	// the supervisor answered and handed to Meter.Call as the settlement. In
	// the exit of an ended worker no Call is running any more (Close's exit
	// for a worker whose group was not confirmed gone has no Calls). Whether
	// Call committed that settlement is not recorded here (a failed settlement
	// commit leaves the reservation outstanding in the database, which stays
	// the money truth).
	Calls []ModelCall
	// Attached are the worker's attached reports, one per start it answered.
	Attached []Attached
	// Phases are the worker's completion observations, in order.
	Phases []Phase
	// Messages are opaque relay inputs in wire order, never control decisions.
	Messages []connector.AgentMessage
	// Aborted: the worker acknowledged an abort.
	Aborted bool
	// Verdict is VerdictUnsafeRecovery when the worker could not open its
	// storage, "" otherwise.
	Verdict Verdict
}

// ModelCall is one reserve a worker sent and what became of it.
type ModelCall struct {
	Ref      int64
	Provider string
	ModelID  string
	// CallID is the ID the supervisor minted for the reservation, set once Call
	// committed it and the grant was due; "" when the request was denied.
	CallID string
	Deny   string // the deny code sent; "" when granted
	// Outcome is the outcome the worker's settle reported; "" without one.
	Outcome string
	// Usage is the settlement handed to Call: unknown unless the settle
	// reported the provider's billed cost (settlementUsage).
	Usage repository.ProviderUsage
}

// attachedReply is one attached the worker sent; dropped ones never reach
// Attached (a test seam for a lost acknowledgment).
type attachedReply struct {
	attached Attached
	dropped  bool
}

const microsPerCent = 10_000

// grantedCall is a granted call awaiting the worker's settle.
type grantedCall struct {
	ref      int64
	index    int // in Worker.calls
	settled  chan repository.ProviderUsage
	arrived  bool // the qualification faux announced its request
	settling bool // the settle arrived; the call is no longer awaiting one
}

// Worker is one running worker process: the leader of its own process group,
// talking schema v1 over its stdin and stdout.
type Worker struct {
	pid           int
	command       *exec.Cmd
	stdin         *os.File // Go → worker lines
	stdout        *os.File // worker → Go lines
	lock          *os.File // owner.lock, also held by the worker as fd 3
	home          string
	shutdownBound time.Duration
	answerWait    time.Duration

	sendMu sync.Mutex

	readyMessages chan readyMessage // the handshake, read by Open
	ready         readyMessage      // set by Open
	start         *startMessage     // the invocation's start: set by Open before it is sent

	// The durable conversation's reports. changed is closed and replaced at
	// every report, so waiters wake.
	harnessMu    sync.Mutex
	changed      chan struct{}
	startsSent   int
	replies      []attachedReply
	dropAttached int // test seam: how many attached replies to drop
	phases       []Phase
	messages     []connector.AgentMessage
	abortSent    bool
	aborted      bool
	onLine       func(line []byte) // test seam: every line the worker writes

	// The invocation's money: set before any goroutine starts, then read only.
	runID, invocationID string
	prices              map[modelRef]int64
	meter               Meter
	claimEpoch          int64
	newCallID           func() string
	qualification       *Qualification
	schema              map[string]messageSpec

	callsMu sync.Mutex
	calls   []ModelCall
	refs    map[int64]bool          // every ref a reserve used
	granted map[string]*grantedCall // by call ID, until settled
	paying  sync.WaitGroup          // the Call goroutines
	stopped chan struct{}           // closed when serve stops reading

	// Written by serve only, read by finish (same goroutine).
	fatal     string
	violation *ProtocolViolation

	terminated atomic.Bool
	groupMu    sync.Mutex
	groupEnded bool // the group was confirmed empty or given up on: never signal it again
	group      Termination

	stderr     cappedBuffer
	stderrDone chan struct{}
	exited     chan struct{} // closed once the process was waited for
	done       chan struct{} // closed once exit is final
	exit       Exit
}

// spawn starts the worker of invocation with the allowlisted environment, its
// own process group, stdin/stdout as the channel, stderr captured, and the
// locked owner.lock as fd 3.
func (s *Supervisor) spawn(lock *os.File, invocation Invocation, prices map[modelRef]int64) (*Worker, error) {
	home, err := os.MkdirTemp("", "granja-piworker-home-")
	if err != nil {
		return nil, fmt.Errorf("piworker: worker home: %w", err)
	}
	var pipes [3][2]*os.File // stdin, stdout, stderr: read end, write end
	for index := range pipes {
		if pipes[index][0], pipes[index][1], err = os.Pipe(); err != nil {
			closeAll(pipes[:index])
			_ = os.RemoveAll(home)
			return nil, fmt.Errorf("piworker: pipe: %w", err)
		}
	}
	storage := filepath.Join(s.root, invocation.RunID, invocation.InvocationID)
	command := exec.Command(s.node, "--disable-warning=ExperimentalWarning", s.entry, storage)
	command.Dir = s.workerDir
	command.Env = s.environment(home)
	command.Stdin, command.Stdout, command.Stderr = pipes[0][0], pipes[1][1], pipes[2][1]
	command.ExtraFiles = []*os.File{lock}
	command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := s.startProcess(command); err != nil {
		closeAll(pipes[:])
		_ = os.RemoveAll(home)
		return nil, fmt.Errorf("piworker: start the worker: %w", err)
	}
	_ = pipes[0][0].Close()
	_ = pipes[1][1].Close()
	_ = pipes[2][1].Close()
	worker := &Worker{pid: command.Process.Pid, command: command, stdin: pipes[0][1], stdout: pipes[1][0], lock: lock,
		changed: make(chan struct{}), dropAttached: s.dropAttachedReplies, onLine: s.onLine,
		home: home, shutdownBound: s.shutdownBound, readyMessages: make(chan readyMessage, 1),
		stderr: cappedBuffer{limit: maxStderrBytes}, stderrDone: make(chan struct{}), exited: make(chan struct{}), done: make(chan struct{}),
		runID: invocation.RunID, invocationID: invocation.InvocationID, prices: prices, meter: s.meter, claimEpoch: s.claimEpoch,
		newCallID: s.newCallID, qualification: s.qualification, schema: messageTypes, answerWait: s.answerWait,
		refs: map[int64]bool{}, granted: map[string]*grantedCall{}, stopped: make(chan struct{})}
	if s.qualification != nil {
		worker.schema = qualificationMessageTypes
	}
	go func() {
		_ = command.Wait()
		close(worker.exited)
		// Leftovers in the group die on any exit, also those still holding
		// stdout, which would otherwise keep serve, and so the exit, waiting.
		worker.endGroup()
	}()
	go func() {
		_, _ = io.Copy(&worker.stderr, pipes[2][0])
		close(worker.stderrDone)
	}()
	go worker.serve(pipes[2][0])
	return worker, nil
}

func closeAll(pipes [][2]*os.File) {
	for _, pair := range pipes {
		for _, file := range pair {
			if file != nil {
				_ = file.Close()
			}
		}
	}
}

// serve reads the worker's lines until EOF or the first violation. In this
// version the supervisor accepts ready (once, first), fatal, and after ready
// the money messages reserve and settle (and q_arrival from a qualification
// worker) and the durable conversation's attached, phase and aborted. Only
// after idle may the worker send agent messages; after aborted only fatal.
func (w *Worker) serve(stderr *os.File) {
	defer w.finish(stderr)
	lines := newLineReader(w.stdout)
	awaitingReady := true
	for {
		var decoded message
		line, err := lines.next()
		if err == nil && w.onLine != nil {
			w.onLine(line)
		}
		if err == nil {
			decoded, err = decodeMessageIn(w.schema, line, fromWorker)
		}
		if err == nil && awaitingReady && decoded.Type != "ready" && decoded.Type != "fatal" {
			err = violation(ViolationUnexpected, decoded.Type+" before ready")
		}
		if err == nil && w.isAborted() && decoded.Type != "fatal" {
			err = violation(ViolationUnexpected, decoded.Type+" after aborted")
		}
		if err != nil {
			var violation *ProtocolViolation
			if errors.As(err, &violation) {
				w.violate(violation)
			}
			return
		}
		switch body := decoded.Body.(type) {
		case *readyMessage:
			if !awaitingReady {
				w.violate(violation(ViolationUnexpected, "a second ready"))
				return
			}
			awaitingReady = false
			w.readyMessages <- *body
		case *fatalMessage:
			w.fatal = string(body.Code)
		case *reserveMessage:
			if refused := w.reserve(*body); refused != nil {
				w.violate(refused)
				return
			}
		case *settleMessage:
			if refused := w.settle(*body); refused != nil {
				w.violate(refused)
				return
			}
		case *qArrivalMessage:
			if refused := w.arrive(body.CallID); refused != nil {
				w.violate(refused)
				return
			}
		case *attachedMessage:
			if refused := w.attach(*body); refused != nil {
				w.violate(refused)
				return
			}
		case *phaseMessage:
			if refused := w.recordPhase(*body); refused != nil {
				w.violate(refused)
				return
			}
		case *agentMessage:
			w.harnessMu.Lock()
			if len(w.phases) == 0 || w.phases[len(w.phases)-1].State != "idle" {
				w.harnessMu.Unlock()
				w.violate(violation(ViolationUnexpected, "agent_message before idle"))
				return
			}
			w.messages = append(w.messages, connector.AgentMessage{EventID: body.EventID, Payload: body.Payload})
			w.harnessMu.Unlock()
		case *abortedMessage:
			if refused := w.acknowledgeAbort(); refused != nil {
				w.violate(refused)
				return
			}
		default:
			w.violate(violation(ViolationUnexpected, decoded.Type+" is not accepted by this supervisor"))
			return
		}
	}
}

// violate records the violation and kills the worker. Once the supervisor
// itself killed the worker, what it reads (such as a line cut by the kill) is
// not the worker's violation.
func (w *Worker) violate(violation *ProtocolViolation) {
	if w.terminated.Load() {
		return
	}
	w.violation = violation
	w.kill()
}

// finish runs once the worker stopped writing: it waits for the process,
// confirms the group is empty, waits for every reservation to be settled
// (those still awaiting the worker's settle settle unknown), releases
// owner.lock and the home directory, and makes the exit final.
func (w *Worker) finish(stderr *os.File) {
	close(w.stopped)
	<-w.exited
	group := w.endGroup()
	w.paying.Wait()
	select {
	case <-w.stderrDone:
	case <-time.After(stderrDrainWait):
	}
	_ = stderr.Close()
	_ = w.stdin.Close()
	_ = w.stdout.Close()
	_ = w.lock.Close()
	_ = os.RemoveAll(w.home)
	exit := w.exitSoFar()
	exit.Code, exit.Fatal, exit.Violation = w.command.ProcessState.ExitCode(), w.fatal, w.violation
	exit.Terminated, exit.Group = w.terminated.Load(), group
	if w.fatal == "storage_open_failed" {
		exit.Verdict = VerdictUnsafeRecovery
	}
	w.exit = exit
	close(w.done)
}

// exitSoFar is what the worker reported until now: its calls and durable
// conversation reports, and its stderr.
func (w *Worker) exitSoFar() Exit {
	w.callsMu.Lock()
	calls := slices.Clone(w.calls)
	w.callsMu.Unlock()
	w.harnessMu.Lock()
	defer w.harnessMu.Unlock()
	var attached []Attached
	for _, reply := range w.replies {
		if !reply.dropped {
			attached = append(attached, reply.attached)
		}
	}
	return Exit{Calls: calls, Attached: attached, Phases: slices.Clone(w.phases), Messages: slices.Clone(w.messages), Aborted: w.aborted, Stderr: w.stderr.String()}
}

// reported wakes the waiters of the durable conversation's reports. The
// caller holds harnessMu.
func (w *Worker) reported() {
	close(w.changed)
	w.changed = make(chan struct{})
}

// attach records the attached that answers the oldest unanswered start: each
// start is answered by exactly one attached.
func (w *Worker) attach(reply attachedMessage) *ProtocolViolation {
	w.harnessMu.Lock()
	defer w.harnessMu.Unlock()
	if len(w.replies) >= w.startsSent {
		return violation(ViolationUnexpected, "attached answers no start")
	}
	attached := Attached{RootID: reply.RootID, SubmissionID: reply.SubmissionID, Created: reply.Created, SubmissionsTotal: reply.SubmissionsTotal}
	dropped := w.dropAttached > 0
	if dropped {
		w.dropAttached--
	}
	w.replies = append(w.replies, attachedReply{attached: attached, dropped: dropped})
	w.reported()
	return nil
}

// recordPhase records a completion observation; it must follow a start.
func (w *Worker) recordPhase(report phaseMessage) *ProtocolViolation {
	w.harnessMu.Lock()
	defer w.harnessMu.Unlock()
	if w.startsSent == 0 {
		return violation(ViolationUnexpected, "phase before start")
	}
	w.phases = append(w.phases, Phase{State: string(report.State), AfterRunPending: report.AfterRunPending, Reason: report.Reason})
	w.reported()
	return nil
}

// acknowledgeAbort records aborted, which must answer the abort sent.
func (w *Worker) acknowledgeAbort() *ProtocolViolation {
	w.harnessMu.Lock()
	defer w.harnessMu.Unlock()
	if !w.abortSent || w.aborted {
		return violation(ViolationUnexpected, "aborted answers no abort")
	}
	w.aborted = true
	w.reported()
	return nil
}

func (w *Worker) isAborted() bool {
	w.harnessMu.Lock()
	defer w.harnessMu.Unlock()
	return w.aborted
}

// sendStart sends the invocation's start. It counts the start first, so the
// worker's attached can never arrive before the supervisor expects it.
func (w *Worker) sendStart(deadline time.Time) error {
	// Check under the writer lock so an accepted start cannot overtake abort.
	w.sendMu.Lock()
	defer w.sendMu.Unlock()
	w.harnessMu.Lock()
	if w.abortSent {
		w.harnessMu.Unlock()
		return errors.New("piworker: cannot start after abort was requested")
	}
	w.startsSent++
	w.harnessMu.Unlock()
	return w.sendLocked(w.start, deadline)
}

// Start sends the invocation's start again: for a start whose attached was
// lost. The worker answers with the same root conversation and submission,
// since its operation ID is Pi's requestId (proposal §4).
func (w *Worker) Start(ctx context.Context) error {
	select {
	case <-w.done:
		return errWorkerEnded
	default:
	}
	deadline, _ := ctx.Deadline()
	return w.sendStart(deadline)
}

// Attached waits for the attached that answers the latest start and returns
// it. It fails once ctx ends or the worker ended without that answer.
func (w *Worker) Attached(ctx context.Context) (Attached, error) {
	for {
		w.harnessMu.Lock()
		answered := len(w.replies) == w.startsSent && w.startsSent > 0
		latest := attachedReply{dropped: true}
		if answered {
			latest = w.replies[len(w.replies)-1]
		}
		changed := w.changed
		w.harnessMu.Unlock()
		if !latest.dropped {
			return latest.attached, nil
		}
		select {
		case <-changed:
		case <-w.done:
			return Attached{}, errWorkerEnded
		case <-ctx.Done():
			return Attached{}, ctx.Err()
		}
	}
}

// Abort asks the worker to abort its conversation, owned background work
// included (proposal §6.2), and waits for its aborted within bound (0 means
// the shutdown bound, TASK-009 Q2). When the bound passes, ctx ends or the
// worker ends first, it kills the worker's process group and returns
// ErrAbortUnacknowledged. After aborted the worker may send only fatal. Abort
// is sent at most once.
func (w *Worker) Abort(ctx context.Context, bound time.Duration) error {
	if bound <= 0 {
		bound = w.shutdownBound
	}
	deadline := time.Now().Add(bound)
	w.harnessMu.Lock()
	if w.abortSent {
		w.harnessMu.Unlock()
		return errors.New("piworker: abort was sent already")
	}
	w.abortSent = true
	w.harnessMu.Unlock()
	// A previous write may hold sendMu indefinitely. Keep the kill deadline
	// independent of both acquiring the writer and writing the abort itself.
	abortTimer := time.NewTimer(time.Until(deadline))
	defer abortTimer.Stop()
	sent := make(chan error, 1)
	go func() { sent <- w.send(&abortMessage{}, deadline) }()
	select {
	case err := <-sent:
		if err == nil {
			w.awaitAborted(ctx, abortTimer.C)
		}
	case <-ctx.Done():
	case <-abortTimer.C:
	}
	if w.isAborted() {
		return nil
	}
	w.Terminate()
	return ErrAbortUnacknowledged
}

// awaitAborted returns once the worker acknowledged the abort, ended, expired
// fired or ctx ended.
func (w *Worker) awaitAborted(ctx context.Context, expired <-chan time.Time) {
	for {
		w.harnessMu.Lock()
		aborted, changed := w.aborted, w.changed
		w.harnessMu.Unlock()
		if aborted {
			return
		}
		select {
		case <-changed:
		case <-w.done:
			return
		case <-expired:
			return
		case <-ctx.Done():
			return
		}
	}
}

// phaseLog returns the phases reported so far.
func (w *Worker) phaseLog() []Phase {
	w.harnessMu.Lock()
	defer w.harnessMu.Unlock()
	return slices.Clone(w.phases)
}

// droppedAttached returns the attached replies the test seam dropped.
func (w *Worker) droppedAttached() []Attached {
	w.harnessMu.Lock()
	defer w.harnessMu.Unlock()
	var dropped []Attached
	for _, reply := range w.replies {
		if reply.dropped {
			dropped = append(dropped, reply.attached)
		}
	}
	return dropped
}

// openGate sends q_gate{name} to a qualification worker: it releases the
// scripted latch of that name (worker/src/qualification.ts).
func (w *Worker) openGate(name string) error {
	if w.qualification == nil {
		return errors.New("piworker: q_gate is for qualification workers only")
	}
	select {
	case <-w.done:
		return errWorkerEnded
	default:
	}
	return w.send(&qGateMessage{Name: name}, time.Now().Add(w.answerWait))
}

// reserve answers one reserve (proposal §7.2). The maximum is the manifest's
// price of the named model: a model without one is denied unpriced_model.
// Otherwise a Call goroutine reserves under a call ID minted here; the grant
// is sent from inside Call's provider function, so it cannot reach the
// worker before the reservation is committed. A refused reservation is denied
// with the reason's code.
func (w *Worker) reserve(request reserveMessage) *ProtocolViolation {
	w.callsMu.Lock()
	if w.refs[request.Ref] {
		w.callsMu.Unlock()
		return violation(ViolationUnexpected, "reserve repeats a ref")
	}
	w.refs[request.Ref] = true
	index := len(w.calls)
	w.calls = append(w.calls, ModelCall{Ref: request.Ref, Provider: request.Provider, ModelID: request.ModelID})
	w.callsMu.Unlock()

	maxCents, priced := w.prices[modelRef{request.Provider, request.ModelID}]
	switch {
	case !priced:
		w.deny(index, "unpriced_model")
		return nil
	case w.meter == nil:
		w.deny(index, "internal")
		return nil
	}
	call := repository.PaidCall{InvocationID: w.invocationID, CallID: w.newCallID(), MaxCents: maxCents, ClaimEpoch: w.claimEpoch}
	w.paying.Add(1)
	go w.pay(index, call)
	return nil
}

// pay runs one paid call. Its context is not the worker's: a reservation Call
// commits is always settled, unknown when the worker ends first.
func (w *Worker) pay(index int, call repository.PaidCall) {
	defer w.paying.Done()
	invoked := false
	_, err := w.meter.Call(context.Background(), w.runID, call, func(context.Context) (repository.ProviderUsage, error) {
		invoked = true
		return w.grant(index, call.CallID), nil
	})
	if !invoked {
		w.deny(index, denyCodeFor(err))
	}
}

// grant runs inside Call once the reservation is committed: it sends the
// grant and returns the usage of the worker's settle, or unknown usage when
// the worker ends (or cannot be written to) first.
func (w *Worker) grant(index int, callID string) (usage repository.ProviderUsage) {
	w.callsMu.Lock()
	call := &grantedCall{ref: w.calls[index].Ref, index: index, settled: make(chan repository.ProviderUsage, 1)}
	w.granted[callID] = call
	w.calls[index].CallID = callID
	w.callsMu.Unlock()
	defer func() {
		w.callsMu.Lock()
		delete(w.granted, callID)
		w.calls[index].Usage = usage
		w.callsMu.Unlock()
	}()
	select {
	case <-w.stopped:
		return repository.ProviderUsage{}
	default:
	}
	if !w.answer(&grantMessage{Ref: call.ref, CallID: callID}) {
		return repository.ProviderUsage{}
	}
	select {
	case usage := <-call.settled:
		return usage
	case <-w.stopped:
		// serve stopped reading before closing stopped, so a settle it received
		// is already buffered; select may have picked this case over it.
		select {
		case usage := <-call.settled:
			return usage
		default:
			return repository.ProviderUsage{}
		}
	}
}

// deny records and sends a deny for the reserve of calls[index].
func (w *Worker) deny(index int, code denyCode) {
	w.callsMu.Lock()
	w.calls[index].Deny = string(code)
	ref := w.calls[index].Ref
	w.callsMu.Unlock()
	w.answer(&denyMessage{Ref: ref, Code: code})
}

// answer sends a grant, deny or q_gate within answerWait. A worker that does
// not read it in time is killed; one that already ended is left as it is.
func (w *Worker) answer(body any) bool {
	err := w.send(body, time.Now().Add(w.answerWait))
	if errors.Is(err, os.ErrDeadlineExceeded) {
		w.kill()
	}
	return err == nil
}

// denyCodeFor names why Call refused a reservation: the deny codes are an
// enumeration and carry no amounts.
func denyCodeFor(err error) denyCode {
	var spend *implementation.SpendDeniedError
	switch {
	case errors.As(err, &spend):
		return "budget"
	case errors.Is(err, implementation.ErrStaleClaim):
		return "stale_claim"
	case errors.Is(err, repository.ErrLeaseExpired):
		return "lease"
	case errors.Is(err, repository.ErrInvocationDeadlinePassed), errors.Is(err, repository.ErrRunDeadlinePassed):
		return "deadline"
	case errors.Is(err, implementation.ErrTerminal):
		return "terminal"
	}
	return "internal"
}

// settle hands the worker's settle report to the Call awaiting it. A settle
// must name a granted call awaiting its settlement, with that call's ref: a
// second settle of the same call or one for a call never granted is a
// violation.
func (w *Worker) settle(report settleMessage) *ProtocolViolation {
	w.callsMu.Lock()
	defer w.callsMu.Unlock()
	call, awaiting := w.granted[report.CallID]
	if !awaiting || call.settling || call.ref != report.Ref {
		return violation(ViolationUnexpected, "settle names no granted call awaiting its settlement")
	}
	call.settling = true
	w.calls[call.index].Outcome = string(report.Outcome)
	call.settled <- settlementUsage(report)
	return nil
}

// settlementUsage is the strict settlement rule (TASK-009 D8): the charge is
// known only when the worker reports the provider's billed cost
// (cost_from_provider with cost_usd_micros), in cents rounded up. Anything
// else (an estimate, no usage, a failure or abort without a billed amount) is
// unknown, never 0, and stops the run.
func settlementUsage(report settleMessage) repository.ProviderUsage {
	usage := report.Usage
	if usage == nil || !usage.CostFromProvider || usage.CostUSDMicros == nil {
		return repository.ProviderUsage{}
	}
	return repository.ProviderUsage{Known: true, Cents: (*usage.CostUSDMicros + microsPerCent - 1) / microsPerCent}
}

// arrive handles a qualification worker's q_arrival: the request of a granted
// call awaiting its settlement reached the faux provider. OnArrival (nil
// releases every request) decides whether to release it or to kill the worker.
func (w *Worker) arrive(callID string) *ProtocolViolation {
	w.callsMu.Lock()
	call, awaiting := w.granted[callID]
	if !awaiting || call.settling || call.arrived {
		w.callsMu.Unlock()
		return violation(ViolationUnexpected, "q_arrival names no granted call awaiting its request")
	}
	call.arrived = true
	w.callsMu.Unlock()
	if w.qualification.OnArrival == nil || w.qualification.OnArrival(callID) {
		w.answer(&qGateMessage{Name: callID})
	} else {
		w.kill()
	}
	return nil
}

// Terminate kills the worker's process group (SIGKILL), waits for the worker,
// and verifies the group is empty: gone, or indeterminate when the worker was
// not reaped or the group did not empty within the bound.
func (w *Worker) Terminate() Termination {
	verdict := w.kill()
	if verdict == TerminationGone {
		<-w.done
	}
	return verdict
}

// kill is Terminate without waiting for the exit to be final, so serve can
// call it. A Worker without a process (pid 0) signals nothing: kill(-0) would
// name the caller's own process group.
func (w *Worker) kill() Termination {
	if w.pid <= 0 {
		return TerminationIndeterminate
	}
	w.terminated.Store(true)
	w.groupMu.Lock()
	if !w.groupEnded {
		_ = syscall.Kill(-w.pid, syscall.SIGKILL)
	}
	w.groupMu.Unlock()
	select {
	case <-w.exited:
	case <-time.After(terminateWait):
		return TerminationIndeterminate
	}
	verdict := w.endGroup()
	// Unblocks serve if a process outside the group still holds stdout.
	_ = w.stdout.Close()
	return verdict
}

// endGroup runs once the worker was reaped: it kills whatever is left in the
// process group and confirms the group is empty (kill(-pgid, 0) → ESRCH)
// within terminateWait. Afterwards the group's ID is never signalled again,
// since it may then name another process.
func (w *Worker) endGroup() Termination {
	w.groupMu.Lock()
	defer w.groupMu.Unlock()
	if w.pid <= 0 {
		return TerminationIndeterminate
	}
	if w.groupEnded {
		return w.group
	}
	w.groupEnded = true
	w.group = TerminationIndeterminate
	for deadline := time.Now().Add(terminateWait); ; time.Sleep(10 * time.Millisecond) {
		_ = syscall.Kill(-w.pid, syscall.SIGKILL)
		if errors.Is(syscall.Kill(-w.pid, 0), syscall.ESRCH) {
			w.group = TerminationGone
			break
		}
		if time.Now().After(deadline) {
			break
		}
	}
	return w.group
}

// Close sends close and waits for the worker to exit, both within one
// shutdown bound; past the bound it terminates the worker.
func (w *Worker) Close() Exit {
	deadline := time.Now().Add(w.shutdownBound)
	// A repeated Start can hold sendMu until we terminate the worker.
	go w.send(&closeMessage{}, deadline)
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	select {
	case <-w.done:
		return w.exit
	case <-timer.C:
	}
	if verdict := w.Terminate(); verdict != TerminationGone {
		return Exit{Code: -1, Terminated: true, Group: verdict}
	}
	return w.exit
}

// Wait returns the worker's exit once it ended, or ctx's error first.
func (w *Worker) Wait(ctx context.Context) (Exit, error) {
	select {
	case <-w.done:
		return w.exit, nil
	case <-ctx.Done():
		return Exit{}, ctx.Err()
	}
}

// send writes one message to the worker; a zero deadline means none.
func (w *Worker) send(body any, deadline time.Time) error {
	w.sendMu.Lock()
	defer w.sendMu.Unlock()
	return w.sendLocked(body, deadline)
}

func (w *Worker) sendLocked(body any, deadline time.Time) error {
	line, err := encodeMessage(body)
	if err != nil {
		return err
	}
	if err := w.stdin.SetWriteDeadline(deadline); err != nil {
		return err
	}
	_, err = w.stdin.Write(line)
	return err
}

// cappedBuffer keeps the first limit bytes written and discards the rest, so
// the worker never blocks on a full stderr pipe.
type cappedBuffer struct {
	mu    sync.Mutex
	buf   bytes.Buffer
	limit int
}

func (b *cappedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if room := b.limit - b.buf.Len(); room > 0 {
		b.buf.Write(p[:min(len(p), room)])
	}
	return len(p), nil
}

func (b *cappedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}
