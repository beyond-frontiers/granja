package dispatch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"granja/internal/connector"
	"granja/internal/implementation"
	"granja/internal/repository"
)

// Step 7: relay. For every own claim whose start succeeded, read what its agent
// channel has ready and deliver it through DeliverEvent with the claim's
// (invocation, epoch), in order (proposal §4 step 7):
//   - the channel is opened once per claim (at most one Attach per tick), kept
//     across ticks, and reopened, replaying from the first message, after a
//     takeover or a channel error;
//   - each Next has its own poll timeout: when it ends while the tick lives,
//     nothing is ready and the relay moves to the next claim; when the tick's
//     context ended, step 7 stops;
//   - a claim gets at most RelayBatch messages per tick;
//   - a message DeliverEvent rejects counts as handled; any other delivery error
//     keeps the message for the next tick and ends this claim's relay for this
//     tick; advisory trace messages never block delivery of the next message;
//   - io.EOF with every message read committed or rejected drains the relay.
func (d *Dispatcher) relay(ctx context.Context, report *Report) {
	if len(d.claims) == 0 {
		return
	}
	v, ok := d.read(ctx, report)
	if !ok {
		return
	}
	for _, own := range d.ownClaims() {
		if ctx.Err() != nil {
			return
		}
		if own.drained || v.traces[own.startOp].State != implementation.EffectStateSucceeded {
			continue
		}
		d.relayClaim(ctx, own, report)
	}
}

func (d *Dispatcher) relayClaim(ctx context.Context, own *ownClaim, report *Report) {
	if own.channel == nil {
		callCtx, cancel := d.call(ctx)
		channel, err := d.connector.Attach(callCtx, own.startOp)
		cancel()
		if err != nil {
			report.fail(fmt.Errorf("attach %s: %w", own.startOp, err))
			return
		}
		own.channel = channel
	}
	for read := 0; read < d.options.RelayBatch; read++ {
		message := own.kept
		if message == nil {
			next, done := d.next(ctx, own, report)
			if done {
				return
			}
			message = &next
		}
		own.kept = nil
		if !d.deliver(ctx, own, *message, report) {
			own.kept = message
			return
		}
	}
}

// next reads one message under the relay poll timeout; done reports that
// nothing more is read for this claim this tick.
func (d *Dispatcher) next(ctx context.Context, own *ownClaim, report *Report) (message connector.AgentMessage, done bool) {
	pollCtx, cancel := context.WithTimeout(ctx, d.options.RelayPollTimeout)
	defer cancel()
	message, err := own.channel.Next(pollCtx)
	switch {
	case err == nil:
		return message, false
	case errors.Is(err, io.EOF):
		own.drained = true
	case ctx.Err() != nil:
		// The tick's context ended: not "nothing ready"; the next tick resumes.
	case pollCtx.Err() != nil:
		// Nothing ready within the poll timeout; the channel stays open.
	default:
		report.fail(fmt.Errorf("read the channel of %s: %w", own.startOp, err))
		d.closeChannel(own)
	}
	return connector.AgentMessage{}, true
}

const traceSummaryCommand = "trace_summary"

// deliver commits or rejects one message; false means a failed delivery.
func (d *Dispatcher) deliver(ctx context.Context, own *ownClaim, message connector.AgentMessage, report *Report) bool {
	payload, ok := decodeAgentEvent(message.Payload)
	if !ok {
		if ingest := d.options.TraceIngest; ingest != nil && isTraceSummary(message.Payload) {
			report.Traces.record(ingest.IngestTraceSummary(ctx, own.fence, message.Payload))
		}
		return true
	}
	_, _, err := d.repo.DeliverEvent(ctx, repository.EventRequest{RunID: own.fence.RunID, InvocationID: own.fence.InvocationID,
		Epoch: own.fence.Epoch, EventID: message.EventID, Payload: payload})
	var rejected *repository.EventRejectedError
	switch {
	case err == nil:
		return true
	case errors.As(err, &rejected):
		report.Rejected = append(report.Rejected, fmt.Errorf("message %s of %s: %w", message.EventID, own.startOp, err))
		return true
	}
	report.fail(fmt.Errorf("deliver message %s of %s: %w", message.EventID, own.startOp, err))
	return false
}

func (counts *TraceCounts) record(outcome repository.TraceWriteOutcome, rejected bool, err error) {
	switch {
	case err != nil:
		counts.Errors++
	case outcome == repository.TraceReplay:
		counts.Replayed++
	case outcome == repository.TraceConflict:
		counts.Conflicts++
	case rejected:
		counts.Rejected++
	default:
		counts.Accepted++
	}
}

// Read only the command: even a malformed trace with an ill-typed report or
// evidence field must reach ingest for rejection.
func isTraceSummary(payload json.RawMessage) bool {
	var header struct {
		Command string `json:"command"`
	}
	return json.Unmarshal(payload, &header) == nil && header.Command == traceSummaryCommand
}

// agentEvent is the control payload of an agent message:
// {"command":"report_attempt","report":{"attempt_id":…,"candidate_commit":…}}
// for a C5 and {"command":"record_evidence","evidence":{…EvidenceRecord…}} for
// a C17. An agent never sends a C6: the dispatcher alone derives one.
type agentEvent struct {
	Command  implementation.EventCommand    `json:"command"`
	Report   *repository.AttemptReportEvent `json:"report"`
	Evidence *repository.EvidenceRecord     `json:"evidence"`
}

// decodeAgentEvent maps a message onto a C5 or C17 value payload; ok is false
// for anything else, a C6-shaped message included, which the relay passes over.
func decodeAgentEvent(payload json.RawMessage) (event repository.EventPayload, ok bool) {
	var message agentEvent
	if err := json.Unmarshal(payload, &message); err != nil {
		return nil, false
	}
	switch {
	case message.Command == implementation.EventCommandReportAttempt && message.Report != nil:
		return *message.Report, true
	case message.Command == implementation.EventCommandRecordEvidence && message.Evidence != nil:
		return repository.EvidenceEvent{Record: *message.Evidence}, true
	}
	return nil, false
}
