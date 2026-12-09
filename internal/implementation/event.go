package implementation

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
)

// EventCommand is the closed set of commands a deduplicated event carries
// (TASK-007 proposal §3): the attempt report (C5), the attempt failure (C6) and
// evidence (C17).
type EventCommand string

const (
	EventCommandReportAttempt  EventCommand = "report_attempt"
	EventCommandFailAttempt    EventCommand = "fail_attempt"
	EventCommandRecordEvidence EventCommand = "record_evidence"
)

var (
	// ErrEventConflict: the event identity was already recorded with other content.
	ErrEventConflict       = errors.New("event identity already recorded with different content")
	ErrInvalidEventContent = errors.New("event content cannot be digested")
)

// EventDelivery is one event as delivered. Command and Payload are its content.
// RunVersion and Epoch are delivery context, not content: a redelivery after the
// run moved on or after a takeover carries the same content and must have the
// same digest.
type EventDelivery struct {
	Command EventCommand
	Payload any
	// RunVersion is the run's version when the event was delivered. It is never
	// a caller input: DeliverEvent takes no caller version (proposal §6).
	RunVersion int64
	Epoch      int64
}

// EventDigest is content_sha256: lowercase hex SHA-256 over the Go-canonical JSON
// {"command":…,"payload":…} (encoding/json: struct fields in declaration order,
// map keys sorted). It excludes the run version and the epoch.
func EventDigest(delivery EventDelivery) (string, error) {
	switch delivery.Command {
	case EventCommandReportAttempt, EventCommandFailAttempt, EventCommandRecordEvidence:
	default:
		return "", fmt.Errorf("%w: unknown command %q", ErrInvalidEventContent, delivery.Command)
	}
	if delivery.Payload == nil {
		return "", fmt.Errorf("%w: no payload", ErrInvalidEventContent)
	}
	content, err := json.Marshal(struct {
		Command EventCommand `json:"command"`
		Payload any          `json:"payload"`
	}{delivery.Command, delivery.Payload})
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrInvalidEventContent, err)
	}
	sum := sha256.Sum256(content)
	return hex.EncodeToString(sum[:]), nil
}
