package workspace

import (
	"errors"

	"granja/internal/implementation"
	"granja/internal/repository"
)

// StopForBlock maps a workspace error to the block stop its caller commits
// through C16 (proposal §3, §5, §6, D5, §17.3): ErrBaseMoved → base_moved; an
// unusable check source (ErrSourceNotCanonical, ErrSourceNotRegular,
// ErrSourceMissing, ErrSourceTooLarge, ErrProducerNotAccepted) →
// check_unavailable; ErrCandidateRefMoved → stale_candidate; a
// *TaskConflictError → integration_conflict, its message naming the tasks. Any
// other error, including a bare *IntegrationConflictError without task IDs, a
// missing or non-descendant candidate and every Git failure, is not a stop:
// ok is false. The message never carries the error's text. The request names
// no task; the caller adds one if the stop should block it.
func StopForBlock(err error) (stop repository.RunStopRequest, ok bool) {
	var conflict *TaskConflictError
	switch {
	case err == nil:
		return repository.RunStopRequest{}, false
	case errors.As(err, &conflict):
		return blockStop(implementation.StopIntegrationConflict, conflict.stopMessage()), true
	case errors.Is(err, ErrBaseMoved):
		return blockStop(implementation.StopBaseMoved, "the base branch no longer points at the run's recorded base commit"), true
	case errors.Is(err, ErrCandidateRefMoved):
		return blockStop(implementation.StopStaleCandidate, "the run repository's candidate ref no longer equals the attempt's recorded candidate commit"), true
	case errors.Is(err, ErrSourceNotCanonical), errors.Is(err, ErrSourceNotRegular), errors.Is(err, ErrSourceMissing),
		errors.Is(err, ErrSourceTooLarge), errors.Is(err, ErrProducerNotAccepted):
		return blockStop(implementation.StopCheckUnavailable, "a check source or working directory is unavailable or inadmissible at its pinned commit"), true
	}
	return repository.RunStopRequest{}, false
}

func blockStop(code implementation.StopCode, message string) repository.RunStopRequest {
	return repository.RunStopRequest{Event: implementation.RunEventBlock, Code: code, Message: message}
}
