package implementation_test

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"granja/internal/implementation"
	"granja/internal/repository"
)

func TestClaimPolicyAdmitClaim(t *testing.T) {
	cases := []struct {
		name     string
		load     int64
		capacity int64
		want     error
	}{
		{"empty factory", 0, 1, nil},
		{"at capacity of 1", 1, 1, implementation.ErrFactoryAtCapacity},
		{"capacity minus one of 3", 2, 3, nil},
		{"at capacity of 3", 3, 3, implementation.ErrFactoryAtCapacity},
		{"over capacity of 3", 4, 3, implementation.ErrFactoryAtCapacity},
		{"capacity minus one of 8", 7, 8, nil},
		{"at capacity of 8", 8, 8, implementation.ErrFactoryAtCapacity},
		{"zero capacity", 0, 0, implementation.ErrInvalidCapacity},
		{"negative capacity", 0, -1, implementation.ErrInvalidCapacity},
		{"negative load", -1, 3, implementation.ErrInvalidCapacity},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if err := implementation.AdmitClaim(c.load, c.capacity); err != c.want {
				t.Fatalf("AdmitClaim(%d, %d) = %v, want %v", c.load, c.capacity, err, c.want)
			}
		})
	}
}

func TestClaimPolicyLeaseExpired(t *testing.T) {
	expiresAt := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	cases := []struct {
		name string
		now  time.Time
		want bool
	}{
		{"one second before expiry", time.Date(2026, 12, 7, 9, 59, 59, 0, time.UTC), false},
		{"one nanosecond before expiry", time.Date(2026, 12, 7, 9, 59, 59, 999999999, time.UTC), false},
		{"exactly at expiry", time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC), false},
		{"exactly at expiry in another zone", time.Date(2026, 12, 7, 11, 0, 0, 0, time.FixedZone("CET", 3600)), false},
		{"one nanosecond after expiry", time.Date(2026, 12, 7, 10, 0, 0, 1, time.UTC), true},
		{"one hour after expiry", time.Date(2026, 12, 7, 11, 0, 0, 0, time.UTC), true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := implementation.LeaseExpired(c.now, expiresAt); got != c.want {
				t.Fatalf("LeaseExpired(%s, %s) = %t, want %t", c.now, expiresAt, got, c.want)
			}
		})
	}
}

// endCauseGrid is §2's end-cause precedence over every start state × abort state
// (none or one of six) × relayDrained, transcribed by hand. Codes:
//
//	U  ErrEffectsUnresolved (an intended/dispatched effect)
//	A  claim aborted, C6 timeout          (rule 1: abort succeeded or start cancelled)
//	S  claim start_failed, C6 process_exit (rule 2: start failed, Q2)
//	P  claim process_ended, C6 process_exit (rule 3: relay drained)
//	N  ErrInvocationNotEnded               (rule 4: no cause)
var endCauseGrid = []struct {
	start, abort string
	notDrained   string // code when the relay has not drained
	drained      string // code when the relay drained
}{
	{"intended", "none", "U", "U"},
	{"intended", "intended", "U", "U"},
	{"intended", "dispatched", "U", "U"},
	{"intended", "succeeded", "U", "U"},
	{"intended", "failed", "U", "U"},
	{"intended", "cancelled", "U", "U"},
	{"intended", "unknown", "U", "U"},

	{"dispatched", "none", "U", "U"},
	{"dispatched", "intended", "U", "U"},
	{"dispatched", "dispatched", "U", "U"},
	{"dispatched", "succeeded", "U", "U"},
	{"dispatched", "failed", "U", "U"},
	{"dispatched", "cancelled", "U", "U"},
	{"dispatched", "unknown", "U", "U"},

	{"succeeded", "none", "N", "P"},
	{"succeeded", "intended", "U", "U"},
	{"succeeded", "dispatched", "U", "U"},
	{"succeeded", "succeeded", "A", "A"},
	{"succeeded", "failed", "N", "P"},
	{"succeeded", "cancelled", "N", "P"},
	{"succeeded", "unknown", "N", "P"},

	{"failed", "none", "S", "S"},
	{"failed", "intended", "U", "U"},
	{"failed", "dispatched", "U", "U"},
	{"failed", "succeeded", "A", "A"},
	{"failed", "failed", "S", "S"},
	{"failed", "cancelled", "S", "S"},
	{"failed", "unknown", "S", "S"},

	{"cancelled", "none", "A", "A"},
	{"cancelled", "intended", "U", "U"},
	{"cancelled", "dispatched", "U", "U"},
	{"cancelled", "succeeded", "A", "A"},
	{"cancelled", "failed", "A", "A"},
	{"cancelled", "cancelled", "A", "A"},
	{"cancelled", "unknown", "A", "A"},

	{"unknown", "none", "N", "P"},
	{"unknown", "intended", "U", "U"},
	{"unknown", "dispatched", "U", "U"},
	{"unknown", "succeeded", "A", "A"},
	{"unknown", "failed", "N", "P"},
	{"unknown", "cancelled", "N", "P"},
	{"unknown", "unknown", "N", "P"},
}

func endCauseName(start, abort string, drained bool) string {
	return fmt.Sprintf("start=%s,abort=%s,drained=%t", start, abort, drained)
}

func requireInvocationEnd(t *testing.T, facts implementation.InvocationEndFacts, code string) {
	t.Helper()
	end, err := implementation.DeriveInvocationEnd(facts)
	var want implementation.InvocationEnd
	var wantErr error
	switch code {
	case "U":
		wantErr = implementation.ErrEffectsUnresolved
	case "N":
		wantErr = implementation.ErrInvocationNotEnded
	case "A":
		want = implementation.InvocationEnd{Claim: "aborted", Attempt: "timeout"}
	case "S":
		want = implementation.InvocationEnd{Claim: "start_failed", Attempt: "process_exit"}
	case "P":
		want = implementation.InvocationEnd{Claim: "process_ended", Attempt: "process_exit"}
	default:
		t.Fatalf("bad code %q", code)
	}
	if err != wantErr || end != want {
		t.Fatalf("DeriveInvocationEnd(%+v) = %+v, %v; want %+v, %v", facts, end, err, want, wantErr)
	}
}

func TestClaimPolicyEndCause(t *testing.T) {
	if len(endCauseGrid) != 42 {
		t.Fatalf("grid has %d rows, want 6 start states × 7 abort values = 42", len(endCauseGrid))
	}
	for _, row := range endCauseGrid {
		abort := row.abort
		if abort == "none" {
			abort = ""
		}
		for _, drained := range []bool{false, true} {
			code := row.notDrained
			if drained {
				code = row.drained
			}
			t.Run(endCauseName(row.start, row.abort, drained), func(t *testing.T) {
				requireInvocationEnd(t, implementation.InvocationEndFacts{
					Start:        implementation.EffectState(row.start),
					Abort:        implementation.EffectState(abort),
					RelayDrained: drained,
				}, code)
			})
		}
	}
}

// The overlap rows of proposal §8 007a, named so a plant fails a readable test.
func TestClaimPolicyEndCauseOverlaps(t *testing.T) {
	cases := []struct {
		name  string
		facts implementation.InvocationEndFacts
		code  string
	}{
		{"abort succeeded and start failed", implementation.InvocationEndFacts{Start: "failed", Abort: "succeeded"}, "A"},
		{"abort succeeded and relay drained", implementation.InvocationEndFacts{Start: "succeeded", Abort: "succeeded", RelayDrained: true}, "A"},
		{"start cancelled", implementation.InvocationEndFacts{Start: "cancelled"}, "A"},
		{"start failed without abort", implementation.InvocationEndFacts{Start: "failed"}, "S"},
		{"drained relay alone", implementation.InvocationEndFacts{Start: "succeeded", RelayDrained: true}, "P"},
		{"start succeeded, relay not drained", implementation.InvocationEndFacts{Start: "succeeded"}, "N"},
		{"start dispatched with drained relay", implementation.InvocationEndFacts{Start: "dispatched", RelayDrained: true}, "U"},
		{"abort dispatched over a drained relay", implementation.InvocationEndFacts{Start: "succeeded", Abort: "dispatched", RelayDrained: true}, "U"},
		{"abort intended over a cancelled start", implementation.InvocationEndFacts{Start: "cancelled", Abort: "intended"}, "U"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) { requireInvocationEnd(t, c.facts, c.code) })
	}
}

// The derivation reads outcome states and relayDrained only: no connector
// observation (in particular no "exited") is one of its inputs (§2 rule 3).
func TestClaimPolicyEndCauseInputs(t *testing.T) {
	facts := reflect.TypeOf(implementation.InvocationEndFacts{})
	want := []struct {
		name string
		typ  reflect.Type
	}{
		{"Start", reflect.TypeOf(implementation.EffectState(""))},
		{"Abort", reflect.TypeOf(implementation.EffectState(""))},
		{"RelayDrained", reflect.TypeOf(false)},
	}
	if facts.NumField() != len(want) {
		t.Fatalf("InvocationEndFacts has %d fields, want %d", facts.NumField(), len(want))
	}
	for index, field := range want {
		got := facts.Field(index)
		if got.Name != field.name || got.Type != field.typ {
			t.Fatalf("field %d = %s %s, want %s %s", index, got.Name, got.Type, field.name, field.typ)
		}
	}
}

func TestClaimPolicyEndCauseRejectsUnknownStates(t *testing.T) {
	for _, facts := range []implementation.InvocationEndFacts{
		{Start: ""},
		{Start: "running"},
		{Start: "succeeded", Abort: "gone"},
		{Start: "exited", RelayDrained: true},
	} {
		if end, err := implementation.DeriveInvocationEnd(facts); err != implementation.ErrInvalidEffectState {
			t.Errorf("DeriveInvocationEnd(%+v) = %+v, %v; want ErrInvalidEffectState", facts, end, err)
		}
	}
}

// The C6 causes the derivation yields are values FailAttempt accepts.
func TestClaimPolicyAttemptCauseMatchesRepository(t *testing.T) {
	if string(implementation.AttemptFailureTimeout) != string(repository.AttemptCauseTimeout) {
		t.Errorf("timeout: %q vs repository %q", implementation.AttemptFailureTimeout, repository.AttemptCauseTimeout)
	}
	if string(implementation.AttemptFailureProcessExit) != string(repository.AttemptCauseProcessExit) {
		t.Errorf("process_exit: %q vs repository %q", implementation.AttemptFailureProcessExit, repository.AttemptCauseProcessExit)
	}
}

func TestClaimPolicyVocabulary(t *testing.T) {
	pairs := [][2]string{
		{string(implementation.ClaimStateActive), "active"},
		{string(implementation.ClaimStateEnded), "ended"},
		{string(implementation.ClaimStateRevoked), "revoked"},
		{string(implementation.ClaimEndAborted), "aborted"},
		{string(implementation.ClaimEndStartFailed), "start_failed"},
		{string(implementation.ClaimEndProcessEnded), "process_ended"},
		{string(implementation.ClaimRevokedTakenOver), "taken_over"},
		{string(implementation.ClaimRevokedRunStopped), "run_stopped"},
		{string(implementation.AttemptFailureTimeout), "timeout"},
		{string(implementation.AttemptFailureProcessExit), "process_exit"},
	}
	for _, pair := range pairs {
		if pair[0] != pair[1] {
			t.Errorf("constant %q, want %q", pair[0], pair[1])
		}
	}
}

func TestClaimPolicyErrorsAreDistinct(t *testing.T) {
	sentinels := []error{
		implementation.ErrFactoryAtCapacity,
		implementation.ErrInvalidCapacity,
		implementation.ErrRunBusy,
		implementation.ErrStaleClaim,
		implementation.ErrEffectsUnresolved,
		implementation.ErrInvocationNotEnded,
		implementation.ErrInvalidEffectState,
		implementation.ErrAbortAlreadyRequested,
		implementation.ErrAttemptStillActive,
		implementation.ErrCallsOutstanding,
		implementation.ErrEventConflict,
		implementation.ErrInvalidEventContent,
	}
	messages := map[string]bool{}
	for i, a := range sentinels {
		if a == nil || a.Error() == "" {
			t.Fatalf("sentinel %d is nil or has no message", i)
		}
		if messages[a.Error()] {
			t.Errorf("message %q is shared", a.Error())
		}
		messages[a.Error()] = true
		for j, b := range sentinels {
			if i != j && errors.Is(a, b) {
				t.Errorf("sentinel %d (%v) matches sentinel %d (%v)", i, a, j, b)
			}
		}
	}
}

type reportPayload struct {
	CandidateCommit string `json:"candidate_commit"`
}

// literalDigest is SHA-256 of a hand-written canonical JSON text.
func literalDigest(canonical string) string {
	sum := sha256.Sum256([]byte(canonical))
	return hex.EncodeToString(sum[:])
}

func TestClaimPolicyEventDigest(t *testing.T) {
	report := implementation.EventDelivery{
		Command:    implementation.EventCommandReportAttempt,
		Payload:    reportPayload{CandidateCommit: "0123456789abcdef0123456789abcdef01234567"},
		RunVersion: 7,
		Epoch:      1,
	}
	want := literalDigest(`{"command":"report_attempt","payload":{"candidate_commit":"0123456789abcdef0123456789abcdef01234567"}}`)

	t.Run("literal digest of command and payload", func(t *testing.T) {
		if got, err := implementation.EventDigest(report); err != nil || got != want {
			t.Fatalf("EventDigest = %q, %v; want %q", got, err, want)
		}
	})

	t.Run("ignores the run version", func(t *testing.T) {
		moved := report
		moved.RunVersion = 42
		if digest, err := implementation.EventDigest(moved); err != nil || digest != want {
			t.Fatalf("digest at version 42 = %q, %v; want %q", digest, err, want)
		}
	})
	t.Run("ignores the epoch", func(t *testing.T) {
		takenOver := report
		takenOver.Epoch = 2
		if digest, err := implementation.EventDigest(takenOver); err != nil || digest != want {
			t.Fatalf("digest at epoch 2 = %q, %v; want %q", digest, err, want)
		}
	})
	t.Run("changed content changes the digest", func(t *testing.T) {
		changed := report
		changed.Payload = reportPayload{CandidateCommit: "1123456789abcdef0123456789abcdef01234567"}
		digest, err := implementation.EventDigest(changed)
		if err != nil || digest == want {
			t.Fatalf("changed payload digest = %q, %v; want a different digest", digest, err)
		}
		if digest != literalDigest(`{"command":"report_attempt","payload":{"candidate_commit":"1123456789abcdef0123456789abcdef01234567"}}`) {
			t.Fatalf("changed payload digest = %q", digest)
		}
	})
	t.Run("same payload under another command differs", func(t *testing.T) {
		other := report
		other.Command = implementation.EventCommandRecordEvidence
		digest, err := implementation.EventDigest(other)
		if err != nil || digest != literalDigest(`{"command":"record_evidence","payload":{"candidate_commit":"0123456789abcdef0123456789abcdef01234567"}}`) {
			t.Fatalf("record_evidence digest = %q, %v", digest, err)
		}
	})
	t.Run("failure command literal", func(t *testing.T) {
		failure := implementation.EventDelivery{
			Command: implementation.EventCommandFailAttempt,
			Payload: map[string]string{"cause": "process_exit", "attempt_id": "a-1"},
		}
		digest, err := implementation.EventDigest(failure)
		if err != nil || digest != literalDigest(`{"command":"fail_attempt","payload":{"attempt_id":"a-1","cause":"process_exit"}}`) {
			t.Fatalf("fail_attempt digest = %q, %v", digest, err)
		}
	})
	t.Run("lowercase hex of 64 characters", func(t *testing.T) {
		got, err := implementation.EventDigest(report)
		if err != nil || len(got) != 64 || got != fmt.Sprintf("%x", mustDecodeHex(t, got)) {
			t.Fatalf("digest %q is not 64 lowercase hex characters", got)
		}
	})
}

func mustDecodeHex(t *testing.T, value string) []byte {
	t.Helper()
	decoded, err := hex.DecodeString(value)
	if err != nil {
		t.Fatalf("decode %q: %v", value, err)
	}
	return decoded
}

func TestClaimPolicyEventDigestRejects(t *testing.T) {
	cases := []struct {
		name     string
		delivery implementation.EventDelivery
	}{
		{"unknown command", implementation.EventDelivery{Command: "accept_review", Payload: reportPayload{}}},
		{"empty command", implementation.EventDelivery{Payload: reportPayload{}}},
		{"nil payload", implementation.EventDelivery{Command: implementation.EventCommandReportAttempt}},
		{"payload that cannot be encoded", implementation.EventDelivery{Command: implementation.EventCommandReportAttempt, Payload: func() {}}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			digest, err := implementation.EventDigest(c.delivery)
			if !errors.Is(err, implementation.ErrInvalidEventContent) || digest != "" {
				t.Fatalf("EventDigest = %q, %v; want ErrInvalidEventContent", digest, err)
			}
		})
	}
}
