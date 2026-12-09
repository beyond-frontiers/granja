package connectortest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"granja/internal/connector"
	"granja/internal/implementation"
)

// Harness supplies a fresh backend for one contract case.
type Harness func(t *testing.T) Target

// Target is one backend under test.
type Target struct {
	// NewClient returns a new client on the backend (a second dispatcher, or one
	// restarted).
	NewClient func() connector.Connector
	// Manifest encodes a scripted test agent the connector can start.
	Manifest func(Script) []byte
	// Advance opens the started agent's next gate: its next message, or its exit.
	Advance func(startOp string)
	// Inspect reports what the backend and the scripted agent see for startOp.
	Inspect func(startOp string) Inspection
	Faults  Faults
}

// Faults are the optional fault hooks. A fault case whose hook is nil is
// reported as a named skip, never as a pass.
type Faults struct {
	LoseReply            func(method, startOp string)
	CrashInsideStart     func(startOp string)
	CrashInsideTerminate func(startOp string)
	// ImageMissing makes image unavailable; publish makes it available.
	ImageMissing     func(image string) (publish func())
	Unobservable     func(startOp string)
	IgnoreKill       func(startOp string)
	Vanish           func(startOp string, guaranteed bool)
	BreakChannelOnce func(startOp string)
	FailAttach       func(startOp string, times int)
	// HoldStart holds the next Start of startOp after it started the agent.
	HoldStart func(startOp string) (reached <-chan struct{}, release func())
	// Unenforceable changes req into a spec this connector cannot enforce.
	Unenforceable func(req *connector.StartRequest)
}

// RunContract runs every contract case of proposal §3a against fresh backends
// from harness: core cases always, fault cases when their hooks are supplied.
func RunContract(t *testing.T, harness Harness) {
	for _, group := range contractGroups {
		t.Run(group.name, func(t *testing.T) {
			for _, c := range group.cases {
				t.Run(c.name, func(t *testing.T) {
					target := harness(t)
					if missing := missingHooks(target.Faults, c.needs); len(missing) != 0 {
						t.Skip(skipReason(missing))
					}
					c.run(&contract{t: t, target: target, client: target.NewClient()})
				})
			}
		})
	}
}

type contractCase struct {
	name  string
	needs []string // Faults fields the case uses
	run   func(c *contract)
}

type contractGroup struct {
	name  string
	cases []contractCase
}

func missingHooks(faults Faults, needs []string) []string {
	var missing []string
	value := reflect.ValueOf(faults)
	for _, name := range needs {
		if field := value.FieldByName(name); !field.IsValid() || field.IsNil() {
			missing = append(missing, name)
		}
	}
	return missing
}

func skipReason(missing []string) string {
	return "fault hooks not supplied by the harness: " + strings.Join(missing, ", ")
}

const (
	// callTimeout bounds every contract call that must answer.
	callTimeout = 5 * time.Second
	// quietPeriod is how long a call that must not answer yet is watched.
	quietPeriod = 100 * time.Millisecond
	// pollTimeout bounds a Next that must find nothing ready.
	pollTimeout = 30 * time.Millisecond
)

var credentialExpiry = time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)

// contract is one case's view of the target and its first client.
type contract struct {
	t      *testing.T
	target Target
	client connector.Connector
}

func (c *contract) ctx() context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	c.t.Cleanup(cancel)
	return ctx
}

func scriptedMessage(eventID string) connector.AgentMessage {
	return connector.AgentMessage{EventID: eventID, Payload: json.RawMessage(`{"event":"` + eventID + `"}`)}
}

// twoMessages emits e1, e2, then exits with code 3.
var twoMessages = Script{Messages: []connector.AgentMessage{scriptedMessage("e1"), scriptedMessage("e2")}, ExitCode: 3}

func (c *contract) request(op string, script Script) connector.StartRequest {
	manifest := c.target.Manifest(script)
	return connector.StartRequest{
		OperationID:    op,
		RunID:          "run-" + op,
		InvocationID:   "inv-" + op,
		Workspace:      "workspaces/" + op,
		Manifest:       manifest,
		ManifestSHA256: connector.ManifestSHA256(manifest),
		Credentials: []connector.ScopedCredential{{
			Name: "MODEL_GATEWAY_TOKEN", Scope: "model gateway for inv-" + op, ExpiresAt: credentialExpiry, Secret: "secret-first-" + op,
		}},
		Services: []connector.ServiceSpec{{Name: "db", Image: "postgres:16"}},
		Network:  connector.NetworkPolicy{Egress: []string{"gateway.internal:443"}},
	}
}

func (c *contract) requireStatus(what string, status connector.Status, err error, want implementation.EffectObservation) connector.Status {
	c.t.Helper()
	if err != nil {
		c.t.Fatalf("%s: error %v, want %s as a status", what, err, want)
	}
	if status.Observation != want {
		c.t.Fatalf("%s = %q (%+v), want %q", what, status.Observation, status, want)
	}
	return status
}

func (c *contract) start(client connector.Connector, req connector.StartRequest, want implementation.EffectObservation) connector.Status {
	c.t.Helper()
	status, err := client.Start(c.ctx(), req)
	return c.requireStatus("Start("+req.OperationID+")", status, err, want)
}

func (c *contract) observe(client connector.Connector, op string, want implementation.EffectObservation) connector.Status {
	c.t.Helper()
	status, err := client.Observe(c.ctx(), op)
	return c.requireStatus("Observe("+op+")", status, err, want)
}

func (c *contract) terminate(client connector.Connector, abortOp, op string, want implementation.EffectObservation) connector.Status {
	c.t.Helper()
	status, err := client.Terminate(c.ctx(), abortOp, op)
	atAnswer := c.target.Inspect(op)
	what := "Terminate(" + abortOp + ", " + op + ")"
	status = c.requireStatus(what, status, err, want)
	if want == gone {
		c.requireNothingHeldAtGone(what, atAnswer)
	}
	return status
}

// requireNothingHeldAtGone checks what the backend held when Terminate answered
// gone: no process of the agent's tree runs and the environment holds no scoped
// credential (§3: gone; rule 6).
func (c *contract) requireNothingHeldAtGone(what string, atAnswer Inspection) {
	c.t.Helper()
	if atAnswer.Running {
		c.t.Fatalf("%s answered gone while an agent runs", what)
	}
	if len(atAnswer.Credentials) != 0 {
		c.t.Fatalf("%s answered gone while the environment holds credentials %+v", what, atAnswer.Credentials)
	}
}

func (c *contract) attach(client connector.Connector, op string) connector.AgentChannel {
	c.t.Helper()
	channel, err := client.Attach(c.ctx(), op)
	if err != nil {
		c.t.Fatalf("Attach(%s): %v", op, err)
	}
	c.t.Cleanup(func() { _ = channel.Close() })
	return channel
}

func (c *contract) requireMessage(channel connector.AgentChannel, eventID string) {
	c.t.Helper()
	got, err := channel.Next(c.ctx())
	if err != nil {
		c.t.Fatalf("Next: %v, want message %s", err, eventID)
	}
	want := scriptedMessage(eventID)
	if got.EventID != want.EventID || string(got.Payload) != string(want.Payload) {
		c.t.Fatalf("Next = %s %s, want %s %s", got.EventID, got.Payload, want.EventID, want.Payload)
	}
}

func (c *contract) requireNothingReady(channel connector.AgentChannel) {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), pollTimeout)
	defer cancel()
	if got, err := channel.Next(ctx); !errors.Is(err, context.DeadlineExceeded) {
		c.t.Fatalf("Next = %+v, %v; want nothing ready (the poll deadline)", got, err)
	}
}

func (c *contract) requireEOF(channel connector.AgentChannel) {
	c.t.Helper()
	if got, err := channel.Next(c.ctx()); !errors.Is(err, io.EOF) {
		c.t.Fatalf("Next = %+v, %v; want io.EOF", got, err)
	}
}

func (c *contract) requireChannelLost(channel connector.AgentChannel) {
	c.t.Helper()
	got, err := channel.Next(c.ctx())
	if err == nil || errors.Is(err, io.EOF) || errors.Is(err, context.DeadlineExceeded) {
		c.t.Fatalf("Next = %+v, %v; want a channel error, never io.EOF", got, err)
	}
}

func (c *contract) advance(op string, times int) {
	c.t.Helper()
	for range times {
		c.target.Advance(op)
	}
}

func (c *contract) requireAgents(op string, environments, agentsStarted int, running bool) Inspection {
	c.t.Helper()
	inspection := c.target.Inspect(op)
	if inspection.Environments != environments || inspection.AgentsStarted != agentsStarted || inspection.Running != running {
		c.t.Fatalf("%s holds %d environments, %d agents started, running %t; want %d, %d, %t",
			op, inspection.Environments, inspection.AgentsStarted, inspection.Running, environments, agentsStarted, running)
	}
	return inspection
}

// async runs call in a goroutine and returns a channel with its result.
func async[T any](call func() T) <-chan T {
	result := make(chan T, 1)
	go func() { result <- call() }()
	return result
}

type answer struct {
	status connector.Status
	err    error
	// atAnswer is what the backend held as a Terminate answered (Terminate only).
	atAnswer Inspection
}

// terminateAsync calls Terminate in a goroutine and inspects the backend as soon
// as it answers.
func (c *contract) terminateAsync(client connector.Connector, abortOp, op string) <-chan answer {
	return async(func() answer {
		status, err := client.Terminate(c.ctx(), abortOp, op)
		return answer{status, err, c.target.Inspect(op)}
	})
}

// awaitGone waits for an async Terminate, requires gone and checks what the
// backend held at that answer, not only afterwards.
func (c *contract) awaitGone(what string, answers <-chan answer) {
	c.t.Helper()
	select {
	case got := <-answers:
		c.requireStatus(what, got.status, got.err, gone)
		c.requireNothingHeldAtGone(what, got.atAnswer)
	case <-time.After(callTimeout):
		c.t.Fatalf("%s did not answer", what)
	}
}

func (c *contract) requireNoAnswer(what string, answers <-chan answer) {
	c.t.Helper()
	select {
	case got := <-answers:
		c.t.Fatalf("%s answered %+v, %v while the Start was held at the backend", what, got.status, got.err)
	case <-time.After(quietPeriod):
	}
}

func (c *contract) awaitAnswer(what string, answers <-chan answer, want implementation.EffectObservation) connector.Status {
	c.t.Helper()
	select {
	case got := <-answers:
		return c.requireStatus(what, got.status, got.err, want)
	case <-time.After(callTimeout):
		c.t.Fatalf("%s did not answer", what)
	}
	return connector.Status{}
}

func (c *contract) awaitReached(reached <-chan struct{}) {
	c.t.Helper()
	select {
	case <-reached:
	case <-time.After(callTimeout):
		c.t.Fatal("Start never reached the barrier")
	}
}

const (
	running       = implementation.EffectObservationRunning
	exited        = implementation.EffectObservationExited
	refused       = implementation.EffectObservationRefused
	gone          = implementation.EffectObservationGone
	notFound      = implementation.EffectObservationNotFound
	indeterminate = implementation.EffectObservationIndeterminate
)

var contractGroups = []contractGroup{
	{name: "core", cases: coreCases},
	{name: "fault", cases: faultCases},
}

var coreCases = []contractCase{
	{name: "start_twice_one_environment_one_agent", run: func(c *contract) {
		req := c.request("op-1", twoMessages)
		first := c.start(c.client, req, running)
		second := c.start(c.client, req, running)
		if first.Ref == "" || second.Ref != first.Ref || first.OperationID != "op-1" {
			c.t.Fatalf("refs %q and %q (operation %q), want one non-empty ref for op-1", first.Ref, second.Ref, first.OperationID)
		}
		c.requireAgents("op-1", 1, 1, true)
		live, err := c.client.List(c.ctx())
		if err != nil || len(live) != 1 || live[0].OperationID != "op-1" || live[0].Ref != first.Ref {
			c.t.Fatalf("List = %+v, %v; want op-1 alone", live, err)
		}
	}},
	{name: "resend_after_agent_started_answers_current_status", run: func(c *contract) {
		req := c.request("op-1", twoMessages)
		c.start(c.client, req, running)
		differing := c.request("op-1", twoMessages)
		differing.Workspace = "workspaces/elsewhere"
		differing.Network.Egress = []string{"other.internal:443"}
		c.start(c.client, differing, running)
		inspection := c.requireAgents("op-1", 1, 1, true)
		if inspection.Workspace != req.Workspace || !slices.Equal(inspection.Egress, req.Network.Egress) {
			c.t.Fatalf("a resend after the agent started changed the environment: %+v", inspection)
		}
		c.advance("op-1", 3)
		c.start(c.client, differing, exited)
		c.requireAgents("op-1", 1, 1, false)
	}},
	{name: "digest_mismatch_refused_final", run: func(c *contract) {
		req := c.request("op-1", twoMessages)
		mismatched := req
		mismatched.ManifestSHA256 = connector.ManifestSHA256([]byte("another manifest"))
		if status := c.start(c.client, mismatched, refused); status.Detail == "" {
			c.t.Fatal("a refusal carries no diagnostic")
		}
		c.start(c.client, req, refused)
		c.observe(c.client, "op-1", refused)
		c.requireAgents("op-1", 0, 0, false)
	}},
	{name: "tombstone_terminate_before_start", run: func(c *contract) {
		c.terminate(c.client, "abort-1", "op-1", gone)
		c.observe(c.client, "op-1", refused)
		c.start(c.client, c.request("op-1", twoMessages), refused)
		c.observe(c.client, "op-1", refused)
		c.requireAgents("op-1", 0, 0, false)
	}},
	{name: "tombstone_teardown_before_start", run: func(c *contract) {
		if err := c.client.Teardown(c.ctx(), "op-1"); err != nil {
			c.t.Fatalf("Teardown: %v", err)
		}
		c.observe(c.client, "op-1", refused)
		c.start(c.client, c.request("op-1", twoMessages), refused)
		c.observe(c.client, "op-1", refused)
		c.requireAgents("op-1", 0, 0, false)
	}},
	{name: "start_after_kill_answers_exited", run: func(c *contract) {
		req := c.request("op-1", twoMessages)
		c.start(c.client, req, running)
		c.terminate(c.client, "abort-1", "op-1", gone)
		c.start(c.client, req, exited)
		c.observe(c.client, "op-1", exited)
		c.requireAgents("op-1", 1, 1, false)
	}},
	{name: "tags_and_lookup_from_new_client", run: func(c *contract) {
		started := c.start(c.client, c.request("op-1", twoMessages), running)
		other := c.target.NewClient()
		if observed := c.observe(other, "op-1", running); observed.Ref != started.Ref {
			c.t.Fatalf("a new client observes ref %q, want %q", observed.Ref, started.Ref)
		}
		live, err := other.List(c.ctx())
		if err != nil || len(live) != 1 || live[0].OperationID != "op-1" || live[0].Ref != started.Ref || live[0].Observation != running {
			c.t.Fatalf("List from a new client = %+v, %v; want op-1 running", live, err)
		}
		want := map[string]string{connector.TagOperationID: "op-1", connector.TagRunID: "run-op-1", connector.TagInvocationID: "inv-op-1"}
		if tags := c.target.Inspect("op-1").Tags; !reflect.DeepEqual(tags, want) {
			c.t.Fatalf("tags %v, want %v", tags, want)
		}
	}},
	{name: "unknown_operation_not_found", run: func(c *contract) {
		c.observe(c.client, "never-sent", notFound)
		c.observe(c.target.NewClient(), "never-sent", notFound)
	}},
	{name: "started_operation_never_not_found", run: func(c *contract) {
		req := c.request("op-1", twoMessages)
		c.start(c.client, req, running)
		c.advance("op-1", 3)
		if status := c.observe(c.client, "op-1", exited); status.ExitCode == nil || *status.ExitCode != 3 {
			c.t.Fatalf("exit code %v, want 3", status.ExitCode)
		}
		if err := c.client.Teardown(c.ctx(), "op-1"); err != nil {
			c.t.Fatalf("Teardown: %v", err)
		}
		c.observe(c.client, "op-1", exited)
		c.observe(c.target.NewClient(), "op-1", exited)
		c.start(c.client, req, exited)
		c.requireAgents("op-1", 0, 1, false)
	}},
	{name: "eof_only_after_exit_and_every_message", run: func(c *contract) {
		c.start(c.client, c.request("op-1", twoMessages), running)
		channel := c.attach(c.client, "op-1")
		c.requireNothingReady(channel)
		c.advance("op-1", 1)
		c.requireMessage(channel, "e1")
		c.requireNothingReady(channel)
		c.advance("op-1", 2) // e2, then the exit
		c.observe(c.client, "op-1", exited)
		c.requireMessage(channel, "e2")
		c.requireEOF(channel)
		c.requireEOF(channel)
	}},
	{name: "cancelled_next_consumes_no_message", run: func(c *contract) {
		c.start(c.client, c.request("op-1", twoMessages), running)
		channel := c.attach(c.client, "op-1")
		cancelled, cancel := context.WithCancel(context.Background())
		cancel()
		if got, err := channel.Next(cancelled); !errors.Is(err, context.Canceled) {
			c.t.Fatalf("Next with a cancelled context = %+v, %v; want context.Canceled", got, err)
		}
		c.requireNothingReady(channel)
		c.advance("op-1", 1)
		c.requireMessage(channel, "e1")
		c.requireNothingReady(channel)
		c.advance("op-1", 1)
		c.requireMessage(channel, "e2")
		c.advance("op-1", 1)
		c.requireEOF(channel)
	}},
	{name: "channel_outlives_attach_context", run: func(c *contract) {
		c.start(c.client, c.request("op-1", twoMessages), running)
		attachContext, cancel := context.WithCancel(context.Background())
		channel, err := c.client.Attach(attachContext, "op-1")
		if err != nil {
			c.t.Fatalf("Attach: %v", err)
		}
		defer channel.Close()
		cancel()
		c.requireNothingReady(channel)
		c.advance("op-1", 1)
		c.requireMessage(channel, "e1")
		c.advance("op-1", 2)
		c.requireMessage(channel, "e2")
		c.requireEOF(channel)
	}},
	{name: "reattach_replays_from_first_message", run: func(c *contract) {
		c.start(c.client, c.request("op-1", twoMessages), running)
		c.advance("op-1", 3)
		first := c.attach(c.client, "op-1")
		c.requireMessage(first, "e1")
		c.requireMessage(first, "e2")
		c.requireEOF(first)
		if err := first.Close(); err != nil {
			c.t.Fatalf("Close: %v", err)
		}
		for _, client := range []connector.Connector{c.client, c.target.NewClient()} {
			replay := c.attach(client, "op-1")
			c.requireMessage(replay, "e1")
			c.requireMessage(replay, "e2")
			c.requireEOF(replay)
		}
	}},
	{name: "terminate_running_agent", run: func(c *contract) {
		c.start(c.client, c.request("op-1", twoMessages), running)
		channel := c.attach(c.client, "op-1")
		c.advance("op-1", 1)
		c.terminate(c.client, "abort-1", "op-1", gone)
		c.observe(c.client, "op-1", exited)
		if inspection := c.requireAgents("op-1", 1, 1, false); len(inspection.Credentials) != 0 {
			c.t.Fatalf("credentials left in the environment after Terminate: %+v", inspection.Credentials)
		}
		c.terminate(c.client, "abort-1", "op-1", gone)
		c.terminate(c.target.NewClient(), "abort-1", "op-1", gone)
		c.requireMessage(channel, "e1")
		c.requireEOF(channel)
	}},
	{name: "terminate_exited_agent", run: func(c *contract) {
		c.start(c.client, c.request("op-1", twoMessages), running)
		c.advance("op-1", 3)
		c.terminate(c.client, "abort-1", "op-1", gone)
		c.observe(c.client, "op-1", exited)
		c.requireAgents("op-1", 1, 1, false)
	}},
	{name: "child_left_running", run: func(c *contract) {
		script := twoMessages
		script.LeaveChild = true
		c.start(c.client, c.request("op-1", script), running)
		channel := c.attach(c.client, "op-1")
		c.advance("op-1", 3) // e1, e2, the agent's exit; its child keeps running
		c.observe(c.client, "op-1", running)
		c.requireMessage(channel, "e1")
		c.requireMessage(channel, "e2")
		c.requireNothingReady(channel)
		c.requireAgents("op-1", 1, 1, true)
		c.terminate(c.client, "abort-1", "op-1", gone)
		c.requireAgents("op-1", 1, 1, false)
		c.observe(c.client, "op-1", exited)
		c.requireEOF(channel)
	}},
	{name: "only_what_start_request_lists", run: func(c *contract) {
		req := c.request("op-1", twoMessages)
		c.start(c.client, req, running)
		inspection := c.target.Inspect("op-1")
		wantCredentials := []CredentialView{{Name: "MODEL_GATEWAY_TOKEN", Scope: "model gateway for inv-op-1", ExpiresAt: credentialExpiry}}
		if inspection.Workspace != "workspaces/op-1" ||
			!reflect.DeepEqual(inspection.Credentials, wantCredentials) ||
			!slices.Equal(inspection.Variables, []string{"MODEL_GATEWAY_TOKEN"}) ||
			!slices.Equal(inspection.Services, []connector.ServiceSpec{{Name: "db", Image: "postgres:16"}}) ||
			!slices.Equal(inspection.Egress, []string{"gateway.internal:443"}) {
			c.t.Fatalf("environment holds %+v, want exactly the request's workspace, credentials, services and egress", inspection)
		}
		closed := c.request("op-2", twoMessages)
		closed.Credentials, closed.Services, closed.Network = nil, nil, connector.NetworkPolicy{}
		c.start(c.client, closed, running)
		bare := c.target.Inspect("op-2")
		if len(bare.Credentials) != 0 || len(bare.Variables) != 0 || len(bare.Services) != 0 || len(bare.Egress) != 0 {
			c.t.Fatalf("an empty request's environment holds %+v, want no credential, variable, service or egress", bare)
		}
	}},
	{name: "no_secret_in_any_output", run: func(c *contract) {
		const secret = "contract-secret-7f3a9c"
		req := c.request("op-1", twoMessages)
		req.Credentials[0].Secret = secret
		for _, format := range []string{"%v", "%+v", "%#v", "%s"} {
			if out := fmt.Sprintf(format, req); strings.Contains(out, secret) {
				c.t.Fatalf("%s of a request shows the secret: %s", format, out)
			}
		}
		if encoded, err := json.Marshal(req); err != nil || strings.Contains(string(encoded), secret) {
			c.t.Fatalf("JSON of a request = %s, %v; shows the secret", encoded, err)
		}
		statuses := []connector.Status{c.start(c.client, req, running), c.observe(c.client, "op-1", running)}
		differing := c.request("op-2", twoMessages)
		differing.Credentials[0].Secret = secret
		differing.ManifestSHA256 = connector.ManifestSHA256([]byte("another manifest"))
		statuses = append(statuses, c.start(c.client, differing, refused))
		live, err := c.client.List(c.ctx())
		if err != nil {
			c.t.Fatalf("List: %v", err)
		}
		statuses = append(statuses, live...)
		statuses = append(statuses, c.terminate(c.client, "abort-1", "op-1", gone))
		for _, status := range statuses {
			if strings.Contains(fmt.Sprintf("%+v", status), secret) {
				c.t.Fatalf("a status shows the secret: %+v", status)
			}
		}
		for _, op := range []string{"op-1", "op-2"} {
			if record := c.target.Inspect(op).Record; strings.Contains(record, secret) {
				c.t.Fatalf("the backend's record of %s holds the secret: %s", op, record)
			}
		}
	}},
	{name: "teardown_never_kills", run: func(c *contract) {
		c.start(c.client, c.request("op-1", twoMessages), running)
		if err := c.client.Teardown(c.ctx(), "op-1"); !errors.Is(err, connector.ErrAgentRunning) {
			c.t.Fatalf("Teardown of a running agent = %v, want ErrAgentRunning", err)
		}
		c.requireAgents("op-1", 1, 1, true)
		c.observe(c.client, "op-1", running)
		if live, err := c.client.List(c.ctx()); err != nil || len(live) != 1 {
			c.t.Fatalf("List after a refused Teardown = %+v, %v; want the environment", live, err)
		}
	}},
	{name: "teardown_after_exit_removes_environment", run: func(c *contract) {
		c.start(c.client, c.request("op-1", twoMessages), running)
		c.advance("op-1", 3)
		for range 2 {
			if err := c.client.Teardown(c.ctx(), "op-1"); err != nil {
				c.t.Fatalf("Teardown after exit: %v", err)
			}
			if inspection := c.requireAgents("op-1", 0, 1, false); len(inspection.Services) != 0 {
				c.t.Fatalf("services left after Teardown: %+v", inspection.Services)
			}
			if live, err := c.client.List(c.ctx()); err != nil || len(live) != 0 {
				c.t.Fatalf("List after Teardown = %+v, %v; want none", live, err)
			}
		}
		c.observe(c.client, "op-1", exited)
		c.start(c.client, c.request("op-2", twoMessages), running)
		c.terminate(c.client, "abort-2", "op-2", gone)
		if err := c.client.Teardown(c.ctx(), "op-2"); err != nil {
			c.t.Fatalf("Teardown after gone: %v", err)
		}
		c.requireAgents("op-2", 0, 1, false)
	}},
}

var faultCases = []contractCase{
	{name: "lost_start_reply", needs: []string{"LoseReply"}, run: func(c *contract) {
		req := c.request("op-1", twoMessages)
		c.target.Faults.LoseReply(MethodStart, "op-1")
		if _, err := c.client.Start(c.ctx(), req); err == nil {
			c.t.Fatal("Start with a lost reply returned no error")
		}
		c.observe(c.client, "op-1", running)
		c.start(c.target.NewClient(), req, running)
		c.requireAgents("op-1", 1, 1, true)
	}},
	{name: "lost_terminate_reply", needs: []string{"LoseReply"}, run: func(c *contract) {
		c.start(c.client, c.request("op-1", twoMessages), running)
		c.target.Faults.LoseReply(MethodTerminate, "op-1")
		if _, err := c.client.Terminate(c.ctx(), "abort-1", "op-1"); err == nil {
			c.t.Fatal("Terminate with a lost reply returned no error")
		}
		c.terminate(c.client, "abort-1", "op-1", gone)
		c.requireAgents("op-1", 1, 1, false)
	}},
	{name: "crash_inside_start_resumes_environment", needs: []string{"CrashInsideStart"}, run: func(c *contract) {
		req := c.request("op-1", twoMessages)
		c.target.Faults.CrashInsideStart("op-1")
		if _, err := c.client.Start(c.ctx(), req); err == nil {
			c.t.Fatal("Start at the crash point returned no error")
		}
		c.observe(c.client, "op-1", notFound)
		provisioned := c.requireAgents("op-1", 1, 0, false)
		restarted := c.target.NewClient()
		c.observe(restarted, "op-1", notFound)
		if status := c.start(restarted, req, running); status.Ref != provisioned.Ref {
			c.t.Fatalf("the resent Start used environment %q, want the provisioned %q", status.Ref, provisioned.Ref)
		}
		c.requireAgents("op-1", 1, 1, true)
	}},
	{name: "crash_inside_start_then_terminate", needs: []string{"CrashInsideStart"}, run: func(c *contract) {
		req := c.request("op-1", twoMessages)
		c.target.Faults.CrashInsideStart("op-1")
		if _, err := c.client.Start(c.ctx(), req); err == nil {
			c.t.Fatal("Start at the crash point returned no error")
		}
		c.terminate(c.client, "abort-1", "op-1", gone)
		c.observe(c.client, "op-1", refused)
		c.start(c.client, req, refused)
		c.requireAgents("op-1", 1, 0, false)
	}},
	{name: "differing_resend_before_agent_refused", needs: []string{"CrashInsideStart"}, run: func(c *contract) {
		changes := []struct {
			field  string
			change func(*connector.StartRequest)
		}{
			{"workspace", func(r *connector.StartRequest) { r.Workspace = "workspaces/elsewhere" }},
			{"manifest", func(r *connector.StartRequest) {
				r.Manifest = []byte(`{"Messages":null}`)
				r.ManifestSHA256 = connector.ManifestSHA256(r.Manifest)
			}},
			{"services", func(r *connector.StartRequest) {
				r.Services = []connector.ServiceSpec{{Name: "db", Image: "postgres:17"}}
			}},
			{"network", func(r *connector.StartRequest) { r.Network.Egress = []string{"other.internal:443"} }},
		}
		for _, change := range changes {
			c.t.Run(change.field, func(t *testing.T) {
				c := &contract{t: t, target: c.target, client: c.client}
				op := "op-" + change.field
				req := c.request(op, twoMessages)
				c.target.Faults.CrashInsideStart(op)
				if _, err := c.client.Start(c.ctx(), req); err == nil {
					t.Fatal("Start at the crash point returned no error")
				}
				differing := c.request(op, twoMessages)
				change.change(&differing)
				if status := c.start(c.client, differing, refused); status.Detail == "" {
					t.Fatal("a refusal carries no diagnostic")
				}
				c.requireAgents(op, 1, 0, false)
				c.start(c.client, req, refused)
				c.observe(c.client, op, refused)
				c.requireAgents(op, 1, 0, false)
			})
		}
	}},
	{name: "resend_with_new_credentials_after_crash", needs: []string{"CrashInsideStart"}, run: func(c *contract) {
		req := c.request("op-1", twoMessages)
		c.target.Faults.CrashInsideStart("op-1")
		if _, err := c.client.Start(c.ctx(), req); err == nil {
			c.t.Fatal("Start at the crash point returned no error")
		}
		renewed := c.request("op-1", twoMessages)
		renewedExpiry := credentialExpiry.Add(time.Hour)
		renewed.Credentials = []connector.ScopedCredential{{
			Name: "MODEL_GATEWAY_TOKEN", Scope: "renewed model gateway for inv-op-1", ExpiresAt: renewedExpiry, Secret: "secret-renewed-op-1",
		}}
		c.start(c.target.NewClient(), renewed, running)
		inspection := c.requireAgents("op-1", 1, 1, true)
		want := []CredentialView{{Name: "MODEL_GATEWAY_TOKEN", Scope: "renewed model gateway for inv-op-1", ExpiresAt: renewedExpiry}}
		if !reflect.DeepEqual(inspection.Credentials, want) {
			c.t.Fatalf("the agent runs with %+v, want the resend's %+v", inspection.Credentials, want)
		}
		for _, secret := range []string{"secret-first-op-1", "secret-renewed-op-1"} {
			if strings.Contains(inspection.Record, secret) {
				c.t.Fatalf("the backend's record holds %s: %s", secret, inspection.Record)
			}
		}
	}},
	{name: "image_published_later_stays_refused", needs: []string{"ImageMissing"}, run: func(c *contract) {
		req := c.request("op-1", twoMessages)
		req.Services = []connector.ServiceSpec{{Name: "db", Image: "registry.internal/db:1"}}
		publish := c.target.Faults.ImageMissing("registry.internal/db:1")
		c.start(c.client, req, refused)
		publish()
		c.start(c.client, req, refused)
		c.start(c.target.NewClient(), req, refused)
		c.observe(c.client, "op-1", refused)
		c.requireAgents("op-1", 0, 0, false)
		other := c.request("op-2", twoMessages)
		other.Services = req.Services
		c.start(c.client, other, running) // the image is published now: a new operation starts
	}},
	{name: "crash_inside_terminate_resent_kills", needs: []string{"CrashInsideTerminate"}, run: func(c *contract) {
		c.start(c.client, c.request("op-1", twoMessages), running)
		c.target.Faults.CrashInsideTerminate("op-1")
		if _, err := c.client.Terminate(c.ctx(), "abort-1", "op-1"); err == nil {
			c.t.Fatal("Terminate at the crash point returned no error")
		}
		c.terminate(c.target.NewClient(), "abort-1", "op-1", gone)
		c.requireAgents("op-1", 1, 1, false)
		c.observe(c.client, "op-1", exited)
		c.terminate(c.client, "abort-1", "op-1", gone)
	}},
	{name: "crash_inside_terminate_tombstones", needs: []string{"CrashInsideTerminate"}, run: func(c *contract) {
		c.target.Faults.CrashInsideTerminate("op-1")
		if _, err := c.client.Terminate(c.ctx(), "abort-1", "op-1"); err == nil {
			c.t.Fatal("Terminate at the crash point returned no error")
		}
		c.start(c.client, c.request("op-1", twoMessages), refused)
		c.observe(c.client, "op-1", refused)
		c.requireAgents("op-1", 0, 0, false)
		c.terminate(c.client, "abort-1", "op-1", gone)
	}},
	{name: "held_start_serializes_terminate", needs: []string{"HoldStart"}, run: func(c *contract) {
		req := c.request("op-1", twoMessages)
		reached, release := c.target.Faults.HoldStart("op-1")
		started := async(func() answer { status, err := c.client.Start(c.ctx(), req); return answer{status: status, err: err} })
		c.awaitReached(reached)
		other := c.target.NewClient()
		terminated := c.terminateAsync(other, "abort-1", "op-1")
		c.requireNoAnswer("Terminate through a second client", terminated)
		release()
		c.awaitAnswer("the held Start", started, running)
		c.awaitGone("Terminate", terminated)
		c.requireAgents("op-1", 1, 1, false)
		c.start(c.client, req, exited)
		c.requireAgents("op-1", 1, 1, false)
	}},
	{name: "held_start_abandoned_serializes_terminate", needs: []string{"HoldStart"}, run: func(c *contract) {
		req := c.request("op-1", twoMessages)
		reached, release := c.target.Faults.HoldStart("op-1")
		startContext, giveUp := context.WithCancel(context.Background())
		defer giveUp()
		started := async(func() answer {
			status, err := c.client.Start(startContext, req)
			return answer{status: status, err: err}
		})
		c.awaitReached(reached)
		giveUp()
		select {
		case got := <-started:
			if !errors.Is(got.err, context.Canceled) {
				c.t.Fatalf("the abandoned Start = %+v, %v; want context.Canceled", got.status, got.err)
			}
		case <-time.After(callTimeout):
			c.t.Fatal("the abandoned Start did not return")
		}
		other := c.target.NewClient()
		terminated := c.terminateAsync(other, "abort-1", "op-1")
		c.requireNoAnswer("Terminate after the Start's client gave up", terminated)
		release()
		c.awaitGone("Terminate", terminated)
		c.requireAgents("op-1", 1, 1, false)
	}},
	{name: "held_start_serializes_observe", needs: []string{"HoldStart"}, run: func(c *contract) {
		reached, release := c.target.Faults.HoldStart("op-1")
		started := async(func() answer {
			status, err := c.client.Start(c.ctx(), c.request("op-1", twoMessages))
			return answer{status: status, err: err}
		})
		c.awaitReached(reached)
		other := c.target.NewClient()
		observed := async(func() answer { status, err := other.Observe(c.ctx(), "op-1"); return answer{status: status, err: err} })
		c.requireNoAnswer("Observe through a second client", observed)
		release()
		c.awaitAnswer("the held Start", started, running)
		c.awaitAnswer("Observe", observed, running)
	}},
	{name: "held_start_abandoned_serializes_observe", needs: []string{"HoldStart"}, run: func(c *contract) {
		reached, release := c.target.Faults.HoldStart("op-1")
		startContext, giveUp := context.WithCancel(context.Background())
		defer giveUp()
		started := async(func() answer {
			status, err := c.client.Start(startContext, c.request("op-1", twoMessages))
			return answer{status: status, err: err}
		})
		c.awaitReached(reached)
		giveUp()
		select {
		case got := <-started:
			if !errors.Is(got.err, context.Canceled) {
				c.t.Fatalf("the abandoned Start = %+v, %v; want context.Canceled", got.status, got.err)
			}
		case <-time.After(callTimeout):
			c.t.Fatal("the abandoned Start did not return")
		}
		other := c.target.NewClient()
		observed := async(func() answer { status, err := other.Observe(c.ctx(), "op-1"); return answer{status: status, err: err} })
		c.requireNoAnswer("Observe after the Start's client gave up", observed)
		release()
		c.awaitAnswer("Observe", observed, running)
		c.requireAgents("op-1", 1, 1, true)
	}},
	{name: "waiting_call_returns_its_context_error", needs: []string{"HoldStart"}, run: func(c *contract) {
		reached, release := c.target.Faults.HoldStart("op-1")
		started := async(func() answer {
			status, err := c.client.Start(c.ctx(), c.request("op-1", twoMessages))
			return answer{status: status, err: err}
		})
		c.awaitReached(reached)
		other := c.target.NewClient()
		for _, call := range []struct {
			name string
			call func(context.Context) error
		}{
			{"Terminate", func(ctx context.Context) error { _, err := other.Terminate(ctx, "abort-1", "op-1"); return err }},
			{"Observe", func(ctx context.Context) error { _, err := other.Observe(ctx, "op-1"); return err }},
		} {
			ctx, cancel := context.WithTimeout(context.Background(), pollTimeout)
			if err := call.call(ctx); !errors.Is(err, context.DeadlineExceeded) {
				c.t.Fatalf("%s waiting on the held Start = %v, want its own context's error", call.name, err)
			}
			cancel()
		}
		release()
		c.awaitAnswer("the held Start", started, running)
		c.observe(other, "op-1", running)
	}},
	{name: "kill_ignored_refused", needs: []string{"IgnoreKill"}, run: func(c *contract) {
		c.start(c.client, c.request("op-1", twoMessages), running)
		c.target.Faults.IgnoreKill("op-1")
		c.terminate(c.client, "abort-1", "op-1", refused)
		c.terminate(c.client, "abort-1", "op-1", refused)
		c.observe(c.client, "op-1", running)
		c.requireAgents("op-1", 1, 1, true)
	}},
	{name: "unobservable_indeterminate", needs: []string{"Unobservable"}, run: func(c *contract) {
		c.start(c.client, c.request("op-1", twoMessages), running)
		c.target.Faults.Unobservable("op-1")
		c.observe(c.client, "op-1", indeterminate)
		c.terminate(c.client, "abort-1", "op-1", indeterminate)
		c.terminate(c.client, "abort-1", "op-1", indeterminate)
		c.target.Faults.Unobservable("op-2")
		c.start(c.client, c.request("op-2", twoMessages), indeterminate)
	}},
	{name: "environment_vanishes_with_guarantee", needs: []string{"Vanish"}, run: func(c *contract) {
		c.start(c.client, c.request("op-1", twoMessages), running)
		channel := c.attach(c.client, "op-1")
		c.advance("op-1", 1)
		c.target.Faults.Vanish("op-1", true)
		c.observe(c.client, "op-1", exited)
		c.requireChannelLost(channel)
		if _, err := c.client.Attach(c.ctx(), "op-1"); err == nil {
			c.t.Fatal("Attach to a vanished environment returned a channel")
		}
		c.terminate(c.client, "abort-1", "op-1", gone)
		if live, err := c.client.List(c.ctx()); err != nil || len(live) != 0 {
			c.t.Fatalf("List = %+v, %v; want no vanished environment", live, err)
		}
		if err := c.client.Teardown(c.ctx(), "op-1"); err != nil {
			c.t.Fatalf("Teardown of a vanished environment that runs nothing: %v", err)
		}
		c.observe(c.client, "op-1", exited)
	}},
	{name: "environment_vanishes_without_guarantee", needs: []string{"Vanish"}, run: func(c *contract) {
		c.start(c.client, c.request("op-1", twoMessages), running)
		channel := c.attach(c.client, "op-1")
		c.target.Faults.Vanish("op-1", false)
		c.observe(c.client, "op-1", indeterminate)
		c.requireChannelLost(channel)
		c.terminate(c.client, "abort-1", "op-1", indeterminate)
		c.terminate(c.client, "abort-1", "op-1", indeterminate)
		if err := c.client.Teardown(c.ctx(), "op-1"); !errors.Is(err, connector.ErrAgentRunning) {
			c.t.Fatalf("Teardown with nothing guaranteeing the agent ended = %v, want ErrAgentRunning", err)
		}
	}},
	{name: "channel_breaks_once_reattach_replays", needs: []string{"BreakChannelOnce"}, run: func(c *contract) {
		c.start(c.client, c.request("op-1", twoMessages), running)
		channel := c.attach(c.client, "op-1")
		c.advance("op-1", 1)
		c.target.Faults.BreakChannelOnce("op-1")
		c.requireChannelLost(channel)
		c.observe(c.client, "op-1", running)
		reopened := c.attach(c.client, "op-1")
		c.requireMessage(reopened, "e1")
		c.advance("op-1", 2)
		c.requireMessage(reopened, "e2")
		c.requireEOF(reopened)
	}},
	{name: "attach_fails_then_recovers", needs: []string{"FailAttach"}, run: func(c *contract) {
		c.start(c.client, c.request("op-1", twoMessages), running)
		c.target.Faults.FailAttach("op-1", 2)
		for attempt := 1; attempt <= 2; attempt++ {
			if _, err := c.client.Attach(c.ctx(), "op-1"); err == nil {
				c.t.Fatalf("Attach %d returned a channel, want the scripted error", attempt)
			}
		}
		c.requireAgents("op-1", 1, 1, true)
		channel := c.attach(c.client, "op-1")
		c.advance("op-1", 1)
		c.requireMessage(channel, "e1")
	}},
	{name: "unenforceable_spec_refused", needs: []string{"Unenforceable"}, run: func(c *contract) {
		req := c.request("op-1", twoMessages)
		c.target.Faults.Unenforceable(&req)
		if status := c.start(c.client, req, refused); status.Detail == "" {
			c.t.Fatal("a refusal carries no diagnostic")
		}
		c.start(c.client, req, refused)
		c.observe(c.client, "op-1", refused)
		c.requireAgents("op-1", 0, 0, false)
	}},
}
