package observation

import (
	"context"
	"crypto/sha256"
	"fmt"

	"granja/internal/repository"
)

// TraceIngest adapts RunControlRepository.RecordTraceSummary for the relay.
type TraceIngest func(context.Context, repository.ClaimFence, repository.TraceSummaryRecord) (repository.TraceWriteOutcome, error)

// IngestTraceSummary reports a rejection only when it stored a new rejected row.
func (write TraceIngest) IngestTraceSummary(ctx context.Context, claim repository.ClaimFence, payload []byte) (outcome repository.TraceWriteOutcome, rejected bool, err error) {
	record := decideTraceSummary(payload)
	outcome, err = write(ctx, claim, record)
	return outcome, outcome == repository.TraceStored && record.Status == "rejected", err
}

func decideTraceSummary(payload []byte) repository.TraceSummaryRecord {
	record := repository.TraceSummaryRecord{ContentSHA256: fmt.Sprintf("%x", sha256.Sum256(payload))}
	summary, err := DecodeTraceSummary(payload)
	if err != nil {
		record.Status = "rejected"
		record.Reason = string(RejectedMalformed)
		if rejection, ok := err.(*RejectionError); ok {
			record.Reason = string(rejection.Reason)
		}
		return record
	}
	record.Status = "accepted"
	record.TraceSchema = summary.Schema
	record.Semconv = summary.Semconv
	record.Summary = payload
	return record
}
