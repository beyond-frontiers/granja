package observation

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"granja/internal/repository"
)

func TestTraceIngest(t *testing.T) {
	ctx := t.Context()
	claim := repository.ClaimFence{RunID: "relayed-run", InvocationID: "relayed-invocation", Owner: "relay", Epoch: 7}
	storageErr := errors.New("write failed")
	for _, tc := range []struct {
		name, file string
		outcome    repository.TraceWriteOutcome
		rejected   bool
		err        error
	}{
		{"accepted", "valid-two-models.json", repository.TraceStored, false, nil},
		{"forged run", "reject-identity-granja.run_id.json", repository.TraceStored, true, nil},
		{"forged invocation", "reject-identity-granja.invocation_id.json", repository.TraceStored, true, nil},
		{"forged epoch", "reject-identity-granja.claim_epoch.json", repository.TraceStored, true, nil},
		{"replay", "reject-free-text-model.json", repository.TraceReplay, false, nil},
		{"conflict", "reject-unknown-schema-version.json", repository.TraceConflict, false, nil},
		{"storage failure", "reject-unknown-field.json", "", false, storageErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload := readFixture(t, tc.file)
			want := decideTraceSummary(payload)
			writes := 0
			ingest := TraceIngest(func(gotCtx context.Context, fence repository.ClaimFence, record repository.TraceSummaryRecord) (repository.TraceWriteOutcome, error) {
				writes++
				if gotCtx != ctx || fence != claim || !reflect.DeepEqual(record, want) {
					t.Fatalf("writer received wrong context, fence (%+v) or decision", fence)
				}
				return tc.outcome, tc.err
			})
			outcome, rejected, err := ingest.IngestTraceSummary(ctx, claim, payload)
			if writes != 1 || outcome != tc.outcome || rejected != tc.rejected || !errors.Is(err, tc.err) {
				t.Fatalf("writes=%d outcome=%q rejected=%t err=%v", writes, outcome, rejected, err)
			}
		})
	}
}

func TestTraceIngestDecision(t *testing.T) {
	check := func(name string, payload []byte, reason RejectionReason) {
		t.Run(name, func(t *testing.T) {
			want := repository.TraceSummaryRecord{ContentSHA256: fmt.Sprintf("%x", sha256.Sum256(payload))}
			if reason == "" {
				want.Status, want.TraceSchema, want.Semconv = "accepted", TraceSchemaV1, TraceSemconv
				want.Summary = bytes.Clone(payload)
			} else {
				want.Status, want.Reason = "rejected", string(reason)
			}
			got := decideTraceSummary(payload)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("decision %q/%q schema=%q semconv=%q digest=%q bytes=%d; want %q/%q digest=%q and %d unchanged bytes",
					got.Status, got.Reason, got.TraceSchema, got.Semconv, got.ContentSHA256, len(got.Summary),
					want.Status, want.Reason, want.ContentSHA256, len(want.Summary))
			}
		})
	}
	cases := loadCases(t)
	for _, tc := range cases.Accepted {
		check(tc.File, readFixture(t, tc.File), "")
	}
	for _, tc := range cases.Rejected {
		check(tc.File, readFixture(t, tc.File), tc.Reason)
	}
	valid := readFixture(t, "valid-no-calls.json")
	padded := append(valid, bytes.Repeat([]byte(" "), MaxTraceSummaryBytes+1-len(valid))...)
	check("at cap", padded[:MaxTraceSummaryBytes], "")
	check("oversized", padded, RejectedOversized)
}
