package implementation_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"granja/internal/implementation"
)

// effectEventColumns are the columns of effectStateGrid, in order. dispatch and
// cancel are Granja's events; the other six are connector observations
// (TASK-007 proposal §3).
var effectEventColumns = []implementation.EffectEvent{
	implementation.EffectEventDispatch,
	implementation.EffectEventCancel,
	implementation.Observed(implementation.EffectObservationRunning),
	implementation.Observed(implementation.EffectObservationExited),
	implementation.Observed(implementation.EffectObservationRefused),
	implementation.Observed(implementation.EffectObservationGone),
	implementation.Observed(implementation.EffectObservationNotFound),
	implementation.Observed(implementation.EffectObservationIndeterminate),
}

// effectStateGrid is the full kind × state × event table transcribed by hand from
// proposal §3's table. A cell is "-" when the event is refused as illegal, "T" when
// the state is an outcome state (terminal, ErrTerminal), otherwise the next state,
// with "!" when the same commit stops a running run block/unsafe_recovery.
var effectStateGrid = []struct {
	kind  string
	state string
	cells [8]string // dispatch, cancel, running, exited, refused, gone, not_found, indeterminate
}{
	{"start", "intended", [8]string{"dispatched", "cancelled", "-", "-", "-", "-", "-", "-"}},
	{"start", "dispatched", [8]string{"-", "-", "succeeded", "succeeded", "failed", "-", "dispatched", "unknown!"}},
	{"start", "succeeded", [8]string{"T", "T", "T", "T", "T", "T", "T", "T"}},
	{"start", "failed", [8]string{"T", "T", "T", "T", "T", "T", "T", "T"}},
	{"start", "cancelled", [8]string{"T", "T", "T", "T", "T", "T", "T", "T"}},
	{"start", "unknown", [8]string{"T", "T", "T", "T", "T", "T", "T", "T"}},
	{"abort", "intended", [8]string{"dispatched", "-", "-", "-", "-", "-", "-", "-"}},
	{"abort", "dispatched", [8]string{"-", "-", "-", "-", "failed!", "succeeded", "-", "unknown!"}},
	{"abort", "succeeded", [8]string{"T", "T", "T", "T", "T", "T", "T", "T"}},
	{"abort", "failed", [8]string{"T", "T", "T", "T", "T", "T", "T", "T"}},
	{"abort", "cancelled", [8]string{"T", "T", "T", "T", "T", "T", "T", "T"}},
	{"abort", "unknown", [8]string{"T", "T", "T", "T", "T", "T", "T", "T"}},
}

var unsafeRecoveryStop = implementation.RunStopCause{Event: implementation.RunEventBlock, Code: implementation.StopUnsafeRecovery}

func TestDispatchEffectStateTable(t *testing.T) {
	if got := len(effectStateGrid) * len(effectEventColumns); got != 96 {
		t.Fatalf("grid covers %d cells, want 2 kinds × 6 states × 8 events = 96", got)
	}
	for _, row := range effectStateGrid {
		for column, cell := range row.cells {
			event := effectEventColumns[column]
			t.Run(fmt.Sprintf("%s,%s,%s", row.kind, row.state, event), func(t *testing.T) {
				kind := implementation.EffectKind(row.kind)
				state := implementation.EffectState(row.state)
				transition, err := implementation.NextEffectState(kind, state, event)
				switch cell {
				case "-", "T":
					reason := implementation.ErrIllegalTransition
					if cell == "T" {
						reason = implementation.ErrTerminal
					}
					var transitionErr *implementation.EffectTransitionError
					if !errors.As(err, &transitionErr) || !errors.Is(err, reason) {
						t.Fatalf("NextEffectState = %+v, %v; want *EffectTransitionError wrapping %v", transition, err, reason)
					}
					if transitionErr.Kind != kind || transitionErr.From != state || transitionErr.Event != event {
						t.Fatalf("error names %q %q %q, want %q %q %q", transitionErr.Kind, transitionErr.From, transitionErr.Event, kind, state, event)
					}
					if transition != (implementation.EffectTransition{}) {
						t.Fatalf("a refusal returned a transition: %+v", transition)
					}
				default:
					if err != nil {
						t.Fatalf("NextEffectState: %v", err)
					}
					want := implementation.EffectTransition{Next: implementation.EffectState(strings.TrimSuffix(cell, "!"))}
					if strings.HasSuffix(cell, "!") {
						want.Stop = unsafeRecoveryStop
					}
					if transition != want {
						t.Fatalf("NextEffectState = %+v, want %+v", transition, want)
					}
				}
			})
		}
	}
}

// Outcome states never change (§3): every event on every outcome state of both
// kinds is refused with ErrTerminal, not only the ones that would be legal elsewhere.
func TestDispatchEffectStateOutcomesAreImmutable(t *testing.T) {
	outcomes := []implementation.EffectState{"succeeded", "failed", "cancelled", "unknown"}
	for _, kind := range []implementation.EffectKind{"start", "abort"} {
		for _, state := range outcomes {
			for _, event := range effectEventColumns {
				transition, err := implementation.NextEffectState(kind, state, event)
				if !errors.Is(err, implementation.ErrTerminal) {
					t.Errorf("%s %s + %s = %+v, %v; want ErrTerminal", kind, state, event, transition, err)
				}
			}
		}
	}
}

// A refused start never started (failed, no stop); a refused abort means the
// process may be alive (failed, and a running run stops unsafe_recovery).
func TestDispatchEffectStateRefusedDiffersByKind(t *testing.T) {
	refused := implementation.Observed(implementation.EffectObservationRefused)
	start, err := implementation.NextEffectState("start", "dispatched", refused)
	if err != nil || start != (implementation.EffectTransition{Next: "failed"}) {
		t.Fatalf("start refused = %+v, %v; want failed with no stop", start, err)
	}
	abort, err := implementation.NextEffectState("abort", "dispatched", refused)
	if err != nil || abort != (implementation.EffectTransition{Next: "failed", Stop: unsafeRecoveryStop}) {
		t.Fatalf("abort refused = %+v, %v; want failed with block/unsafe_recovery", abort, err)
	}
}

// Values outside the vocabularies are refused, never mapped onto a legal row.
func TestDispatchEffectStateRejectsUnknownValues(t *testing.T) {
	cases := []struct {
		kind  implementation.EffectKind
		state implementation.EffectState
		event implementation.EffectEvent
	}{
		{"publish", "intended", "dispatch"},
		{"", "intended", "dispatch"},
		{"start", "", "dispatch"},
		{"start", "running", "dispatch"},
		{"start", "intended", ""},
		{"start", "dispatched", "crashed"},
		{"abort", "dispatched", "Gone"},
	}
	for _, c := range cases {
		transition, err := implementation.NextEffectState(c.kind, c.state, c.event)
		if !errors.Is(err, implementation.ErrIllegalTransition) {
			t.Errorf("NextEffectState(%q, %q, %q) = %+v, %v; want ErrIllegalTransition", c.kind, c.state, c.event, transition, err)
		}
	}
}

// The vocabularies are the literal strings stored in 012 and passed by the connector.
func TestDispatchEffectStateVocabulary(t *testing.T) {
	literals := map[string]string{
		string(implementation.EffectKindStart):                "start",
		string(implementation.EffectKindAbort):                "abort",
		string(implementation.EffectStateIntended):            "intended",
		string(implementation.EffectStateDispatched):          "dispatched",
		string(implementation.EffectStateSucceeded):           "succeeded",
		string(implementation.EffectStateFailed):              "failed",
		string(implementation.EffectStateCancelled):           "cancelled",
		string(implementation.EffectStateUnknown):             "unknown",
		string(implementation.EffectObservationRunning):       "running",
		string(implementation.EffectObservationExited):        "exited",
		string(implementation.EffectObservationRefused):       "refused",
		string(implementation.EffectObservationGone):          "gone",
		string(implementation.EffectObservationNotFound):      "not_found",
		string(implementation.EffectObservationIndeterminate): "indeterminate",
		string(implementation.EffectEventDispatch):            "dispatch",
		string(implementation.EffectEventCancel):              "cancel",
	}
	for got, want := range literals {
		if got != want {
			t.Errorf("constant %q, want %q", got, want)
		}
	}
	if len(literals) != 16 {
		t.Fatalf("two constants share a value: %d distinct of 16", len(literals))
	}
}

func TestDispatchEffectStateTransitionError(t *testing.T) {
	_, err := implementation.NextEffectState("abort", "unknown", implementation.Observed(implementation.EffectObservationGone))
	want := `abort effect state "unknown" rejects event "gone": terminal state permits no event`
	if err == nil || err.Error() != want {
		t.Fatalf("error = %v, want %q", err, want)
	}
}
