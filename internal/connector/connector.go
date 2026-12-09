// Package connector is the execution-environment connector contract (TASK-007
// proposal §3a, D10): the pluggable Go interface the dispatcher calls to start an
// agent in an isolated environment, read its private channel, observe it,
// terminate it with confirmation and tear its environment down. Real connectors
// (Docker, E2B, cloud machines) are separate tasks; each must pass
// connectortest.RunContract. Only the fake in connectortest runs in TASK-007.
//
// Every connector keeps one durable record per operation ID, never a secret.
// Refusals and indeterminate outcomes are Status observations, never errors: an
// error from any method means only "no observation this time", and the caller
// repeats the same operation ID later.
package connector

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"

	"granja/internal/implementation"
)

// Tags every environment, service and process carries (contract rule 2).
const (
	TagOperationID  = "granja.operation_id"
	TagRunID        = "granja.run_id"
	TagInvocationID = "granja.invocation_id"
)

// ErrAgentRunning: Teardown refuses while the agent's process tree runs; cleanup
// never kills (rule 8).
var ErrAgentRunning = errors.New("agent process tree still running: teardown never kills")

// Connector is one execution-environment backend. The rules it must keep are
// those of proposal §3a, checked by connectortest.RunContract:
//  1. Start, Terminate and Teardown are idempotent by operation ID; every refused
//     Start is recorded and final; a resend's non-secret fields must equal the
//     first request's while no agent was started.
//  2. Everything is tagged and found by operation ID, never by a remembered handle.
//  3. A durable per-operation record (no secret) outlives the environment; Name
//     identifies the backend that holds it.
//  4. Terminate or Teardown tombstones the start operation; Start, Terminate,
//     Teardown and Observe of one start operation are serialized across every
//     client of one backend, also when a caller gave up on an in-flight Start.
//  5. The agent channel is complete: io.EOF only after the process tree ended
//     and every message was returned; Attach replays from the first message.
//  6. Terminate kills and verifies the whole process tree before answering gone.
//  7. The environment gets only what StartRequest lists; an unenforceable spec
//     is refused.
//  8. Teardown never kills.
type Connector interface {
	// Name is stored on every effect intent as its connector. Two backends never
	// share a name.
	Name() string
	// Start provisions the environment, then starts the agent; idempotent.
	Start(ctx context.Context, req StartRequest) (Status, error)
	// Attach opens the agent's private channel; ctx limits only the opening.
	Attach(ctx context.Context, startOp string) (AgentChannel, error)
	// Observe reports a start operation. A dispatched abort is reconciled by
	// resending Terminate, never by Observe.
	Observe(ctx context.Context, startOp string) (Status, error)
	// Terminate tombstones startOp, kills the agent's process tree, removes the
	// scoped credentials and verifies: gone, refused or indeterminate.
	Terminate(ctx context.Context, abortOp, startOp string) (Status, error)
	// List reports live environments carrying a granja.operation_id tag.
	List(ctx context.Context) ([]Status, error)
	// Teardown removes the environment and its services once the agent ended
	// (ErrAgentRunning otherwise); it keeps the record and the tombstone.
	Teardown(ctx context.Context, startOp string) error
}

// StartRequest is everything an environment receives. Workspace, ManifestSHA256,
// Services and Network are the non-secret fields a resend must repeat.
type StartRequest struct {
	OperationID    string // the start effect's operation_id: idempotency key, environment name and tag
	RunID          string // tag
	InvocationID   string // tag; also the Pi Durable storage key (TASK-009)
	Workspace      string // the start effect's workspace_ref (TASK-008); opaque here
	Manifest       []byte
	ManifestSHA256 string // the start effect's digest; a mismatch is refused
	Credentials    []ScopedCredential
	Services       []ServiceSpec // per-task test services
	Network        NetworkPolicy
}

// ScopedCredential is one per-agent, short-lived credential. Its secret is
// redacted from JSON and from fmt output, as repository.IssuedCredential's is;
// read the Secret field explicitly to deliver it.
type ScopedCredential struct {
	Name      string // how the agent sees it (variable or file name)
	Scope     string // what it authorizes
	ExpiresAt time.Time
	Secret    string `json:"-"`
}

func (c ScopedCredential) String() string {
	return "credential " + c.Name + " (" + c.Scope + ", expires " + c.ExpiresAt.UTC().Format(time.RFC3339) + ") [secret redacted]"
}

func (c ScopedCredential) GoString() string { return c.String() }

type ServiceSpec struct{ Name, Image string }

// NetworkPolicy lists the allowed egress as host:port; empty means no egress.
type NetworkPolicy struct{ Egress []string }

// Status is a connector's answer about one operation.
type Status struct {
	OperationID string
	Observation implementation.EffectObservation
	Ref         string // connector-assigned environment ID, "" if none; stored as environment_ref
	ExitCode    *int   // with exited
	Detail      string // redacted diagnostic, never a secret
}

// AgentChannel is the agent's private channel. It stays usable until Close (or
// until the environment is lost), whatever happens to the context passed to
// Attach.
type AgentChannel interface {
	// Next returns the next message. It returns io.EOF only after the agent's
	// whole process tree ended and every message was returned. A Next ended by
	// its context returns the context's error and consumes no message.
	Next(ctx context.Context) (AgentMessage, error)
	Close() error
}

type AgentMessage struct {
	EventID string          // producer-minted
	Payload json.RawMessage // decoded by TASK-009's bridge
}

// ManifestSHA256 is the lowercase hex SHA-256 of a dispatch manifest, the value
// a start effect stores as manifest_sha256 and a StartRequest carries.
func ManifestSHA256(manifest []byte) string {
	sum := sha256.Sum256(manifest)
	return hex.EncodeToString(sum[:])
}
