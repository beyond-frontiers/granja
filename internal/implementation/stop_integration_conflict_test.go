package implementation_test

import (
	"errors"
	"testing"

	"granja/internal/implementation"
)

// TASK-008 D5: integration_conflict is a public block code, added the way
// verification_failed was. It blocks from implementing (a consumer's input
// conflicts) and from integrating (the run head conflicts), and belongs to no
// other event.
func TestWorkspaceRecordIntegrationConflictStopCode(t *testing.T) {
	if implementation.StopIntegrationConflict != "integration_conflict" {
		t.Fatalf("StopIntegrationConflict = %q", implementation.StopIntegrationConflict)
	}
	for _, from := range []implementation.RunPosition{runningImplementing, runningIntegrating} {
		next, stopPhase, err := implementation.StopRun(from, block, "integration_conflict")
		if err != nil || next != blockedDone || stopPhase != from.Phase {
			t.Errorf("block/integration_conflict on %v: got %v, stop phase %q, %v", from, next, stopPhase, err)
		}
		for _, event := range []implementation.RunEvent{exhaustBudget, fail} {
			next, stopPhase, err := implementation.StopRun(from, event, "integration_conflict")
			var codeErr *implementation.StopCodeError
			if !errors.As(err, &codeErr) || next != (implementation.RunPosition{}) || stopPhase != "" {
				t.Errorf("%s/integration_conflict on %v must be refused: %v, %q, %v", event, from, next, stopPhase, err)
			}
		}
	}
}
