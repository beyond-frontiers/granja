package connectortest_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"granja/internal/connector"
	"granja/internal/connector/connectortest"
	"granja/internal/implementation"
)

// The contract suite against the fake: every core and fault case runs, none skips.
func TestDispatchConnectorContractFake(t *testing.T) {
	connectortest.RunContract(t, connectortest.FakeHarness)
}

func message(eventID string) connector.AgentMessage {
	return connector.AgentMessage{EventID: eventID, Payload: json.RawMessage(`{"event":"` + eventID + `"}`)}
}

func fakeRequest(op string, script connectortest.Script) connector.StartRequest {
	manifest := connectortest.ScriptManifest(script)
	return connector.StartRequest{
		OperationID:    op,
		RunID:          "run-" + op,
		InvocationID:   "inv-" + op,
		Workspace:      "workspace/" + op,
		Manifest:       manifest,
		ManifestSHA256: connector.ManifestSHA256(manifest),
		Credentials: []connector.ScopedCredential{{
			Name: "MODEL_GATEWAY_TOKEN", Scope: "model gateway", ExpiresAt: time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC), Secret: "secret-" + op,
		}},
	}
}

func bounded(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// The call log names every method call with its operation IDs and the client, in
// order, including each channel's Close, and holds no secret.
func TestDispatchConnectorFakeCallLog(t *testing.T) {
	backend := connectortest.NewBackend("fake-call-log")
	first, second := backend.Client(), backend.Client()
	ctx := bounded(t)
	request := fakeRequest("op-1", connectortest.Script{})
	if _, err := first.Start(ctx, request); err != nil {
		t.Fatal(err)
	}
	if _, err := second.Observe(ctx, "op-1"); err != nil {
		t.Fatal(err)
	}
	channel, err := second.Attach(ctx, "op-1")
	if err != nil {
		t.Fatal(err)
	}
	if err := channel.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := first.List(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := first.Terminate(ctx, "abort-1", "op-1"); err != nil {
		t.Fatal(err)
	}
	if err := first.Teardown(ctx, "op-1"); err != nil {
		t.Fatal(err)
	}
	want := []connectortest.Call{
		{Client: first.ClientID(), Method: "Start", OperationID: "op-1"},
		{Client: second.ClientID(), Method: "Observe", OperationID: "op-1"},
		{Client: second.ClientID(), Method: "Attach", OperationID: "op-1"},
		{Client: second.ClientID(), Method: "Close", OperationID: "op-1"},
		{Client: first.ClientID(), Method: "List"},
		{Client: first.ClientID(), Method: "Terminate", OperationID: "abort-1", StartOperationID: "op-1"},
		{Client: first.ClientID(), Method: "Teardown", OperationID: "op-1"},
	}
	got := backend.Calls()
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("calls:\n got %v\nwant %v", got, want)
	}
	if first.ClientID() == second.ClientID() {
		t.Fatal("two clients share an ID")
	}
	if strings.Contains(fmt.Sprintf("%#v", got), "secret-op-1") {
		t.Fatal("the call log holds a secret")
	}
}

// The hook runs before every Start, Terminate and Teardown, before the backend
// acts, with the call's operation IDs; it does not run for the other methods.
func TestDispatchConnectorFakeCallHook(t *testing.T) {
	backend := connectortest.NewBackend("fake-call-hook")
	client := backend.Client()
	ctx := bounded(t)
	var hooked []string
	backend.SetHook(func(call connectortest.Call) {
		observation := backend.Inspect("op-1").AgentsStarted
		hooked = append(hooked, fmt.Sprintf("%s %s %s agents=%d", call.Method, call.OperationID, call.StartOperationID, observation))
	})
	if _, err := client.Start(ctx, fakeRequest("op-1", connectortest.Script{})); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Observe(ctx, "op-1"); err != nil {
		t.Fatal(err)
	}
	if _, err := client.List(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Terminate(ctx, "abort-1", "op-1"); err != nil {
		t.Fatal(err)
	}
	if err := client.Teardown(ctx, "op-1"); err != nil {
		t.Fatal(err)
	}
	want := []string{"Start op-1  agents=0", "Terminate abort-1 op-1 agents=1", "Teardown op-1  agents=1"}
	if fmt.Sprint(hooked) != fmt.Sprint(want) {
		t.Fatalf("hook calls %q, want %q", hooked, want)
	}
}

// The backend survives a dropped client: a new client reaches the same
// operation, environment and agent by operation ID (a simulated restart).
func TestDispatchConnectorFakeSurvivesRestart(t *testing.T) {
	backend := connectortest.NewBackend("fake-restart")
	ctx := bounded(t)
	request := fakeRequest("op-1", connectortest.Script{Messages: []connector.AgentMessage{message("e1")}})
	if _, err := backend.Client().Start(ctx, request); err != nil {
		t.Fatal(err)
	}
	if err := backend.Advance("op-1"); err != nil {
		t.Fatal(err)
	}
	restarted := backend.Client()
	status, err := restarted.Start(ctx, request)
	if err != nil || status.Observation != implementation.EffectObservationRunning {
		t.Fatalf("resend after restart = %+v, %v; want running", status, err)
	}
	channel, err := restarted.Attach(ctx, "op-1")
	if err != nil {
		t.Fatal(err)
	}
	got, err := channel.Next(ctx)
	if err != nil || got.EventID != "e1" {
		t.Fatalf("Next = %+v, %v; want e1", got, err)
	}
	if inspection := backend.Inspect("op-1"); inspection.Environments != 1 || inspection.AgentsStarted != 1 {
		t.Fatalf("after restart: %d environments, %d agents; want 1 and 1", inspection.Environments, inspection.AgentsStarted)
	}
	if restarted.Name() != "fake-restart" {
		t.Fatalf("Name() = %q, want the backend name", restarted.Name())
	}
}

// A silent agent runs and emits nothing; a flooding agent has a new message on
// every Next; a scripted exit reports exited (with its exit code) before the
// relay has read the messages.
func TestDispatchConnectorFakeScripts(t *testing.T) {
	ctx := bounded(t)
	t.Run("silent agent", func(t *testing.T) {
		backend := connectortest.NewBackend("fake-silent")
		client := backend.Client()
		if _, err := client.Start(ctx, fakeRequest("op-1", connectortest.Script{})); err != nil {
			t.Fatal(err)
		}
		channel, err := client.Attach(ctx, "op-1")
		if err != nil {
			t.Fatal(err)
		}
		short, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
		defer cancel()
		if got, err := channel.Next(short); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Next on a silent agent = %+v, %v; want the poll deadline", got, err)
		}
	})
	t.Run("flooding agent", func(t *testing.T) {
		backend := connectortest.NewBackend("fake-flood")
		client := backend.Client()
		script := connectortest.Script{Flood: &connector.AgentMessage{EventID: "flood", Payload: json.RawMessage(`{"kind":"evidence"}`)}}
		if _, err := client.Start(ctx, fakeRequest("op-1", script)); err != nil {
			t.Fatal(err)
		}
		channel, err := client.Attach(ctx, "op-1")
		if err != nil {
			t.Fatal(err)
		}
		for index := 1; index <= 5; index++ {
			got, err := channel.Next(ctx)
			if err != nil || got.EventID != fmt.Sprintf("flood-%d", index) || string(got.Payload) != `{"kind":"evidence"}` {
				t.Fatalf("message %d = %+v, %v", index, got, err)
			}
		}
		replay, err := client.Attach(ctx, "op-1")
		if err != nil {
			t.Fatal(err)
		}
		if got, err := replay.Next(ctx); err != nil || got.EventID != "flood-1" {
			t.Fatalf("replay = %+v, %v; want flood-1", got, err)
		}
		if _, err := client.Terminate(ctx, "abort-1", "op-1"); err != nil {
			t.Fatal(err)
		}
		for {
			got, err := replay.Next(ctx)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatalf("after the kill: %+v, %v; want the remaining messages, then io.EOF", got, err)
			}
		}
	})
	t.Run("exit before the relay reads", func(t *testing.T) {
		backend := connectortest.NewBackend("fake-exit")
		client := backend.Client()
		script := connectortest.Script{Messages: []connector.AgentMessage{message("c5")}, ExitCode: 3}
		if _, err := client.Start(ctx, fakeRequest("op-1", script)); err != nil {
			t.Fatal(err)
		}
		if err := backend.RunToExit("op-1"); err != nil {
			t.Fatal(err)
		}
		status, err := client.Observe(ctx, "op-1")
		if err != nil || status.Observation != implementation.EffectObservationExited || status.ExitCode == nil || *status.ExitCode != 3 {
			t.Fatalf("Observe = %+v, %v; want exited with code 3", status, err)
		}
		channel, err := client.Attach(ctx, "op-1")
		if err != nil {
			t.Fatal(err)
		}
		if got, err := channel.Next(ctx); err != nil || got.EventID != "c5" {
			t.Fatalf("Next = %+v, %v; want the unread c5", got, err)
		}
		if _, err := channel.Next(ctx); !errors.Is(err, io.EOF) {
			t.Fatalf("Next after c5 = %v, want io.EOF", err)
		}
	})
}

// Concurrent Starts of one operation through many clients of one backend create
// one environment and one agent.
func TestDispatchConnectorFakeConcurrentStarts(t *testing.T) {
	backend := connectortest.NewBackend("fake-concurrent")
	ctx := bounded(t)
	request := fakeRequest("op-1", connectortest.Script{})
	var wait sync.WaitGroup
	errs := make(chan error, 8)
	for range 8 {
		wait.Add(1)
		go func() {
			defer wait.Done()
			status, err := backend.Client().Start(ctx, request)
			if err == nil && status.Observation != implementation.EffectObservationRunning {
				err = fmt.Errorf("observation %q", status.Observation)
			}
			errs <- err
		}()
	}
	wait.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if inspection := backend.Inspect("op-1"); inspection.Environments != 1 || inspection.AgentsStarted != 1 {
		t.Fatalf("%d environments, %d agents; want 1 and 1", inspection.Environments, inspection.AgentsStarted)
	}
}
