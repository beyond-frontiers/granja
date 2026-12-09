package dispatch

import (
	"context"
	"fmt"
	"sort"

	"granja/internal/implementation"
	"granja/internal/repository"
)

// Step 11: tear down the environments of invocations whose agent is confirmed
// ended (proposal §4 step 11). It lists the connector's live environments and
// looks each up by its operation tag; nothing is written, so a crash between
// EndClaim and Teardown is healed by the next tick of any dispatcher with this
// connector. At most TeardownBatch calls per tick; environments whose Teardown
// failed in an earlier tick come after the others. An environment whose tag
// names no start effect is left alone and reported.
func (d *Dispatcher) tearDown(ctx context.Context, report *Report) {
	callCtx, cancel := d.call(ctx)
	live, err := d.connector.List(callCtx)
	cancel()
	if err != nil {
		report.fail(fmt.Errorf("list environments: %w", err))
		return
	}
	operations := make([]string, 0, len(live))
	for _, environment := range live {
		operations = append(operations, environment.OperationID)
	}
	traces, err := d.repo.TraceStarts(ctx, operations)
	if err != nil {
		report.fail(fmt.Errorf("read start traces: %w", err))
		return
	}
	var ready []string
	for _, operationID := range operations {
		trace, found := traces[operationID]
		switch {
		case !found:
			report.Untracked = append(report.Untracked, operationID)
		case trace.Connector == d.connector.Name() && agentConfirmedEnded(trace):
			ready = append(ready, operationID)
		}
	}
	sort.SliceStable(ready, func(i, j int) bool { return !d.failedTeardowns[ready[i]] && d.failedTeardowns[ready[j]] })
	for i := 0; i < len(ready) && i < d.options.TeardownBatch; i++ {
		callCtx, cancel := d.call(ctx)
		err := d.connector.Teardown(callCtx, ready[i])
		cancel()
		if err != nil {
			d.failedTeardowns[ready[i]] = true
			report.fail(fmt.Errorf("tear down %s: %w", ready[i], err))
			continue
		}
		delete(d.failedTeardowns, ready[i])
	}
}

// agentConfirmedEnded: the invocation's abort succeeded (also on a stopped run,
// whose start may stay frozen dispatched), or it has no abort and its start
// failed (never started) or its claim ended process_ended (a drained relay). An
// abort intended, dispatched, failed or unknown, or an unknown start without a
// succeeded abort, never qualifies.
func agentConfirmedEnded(trace repository.StartTrace) bool {
	if trace.AbortOperationID != "" {
		return trace.AbortState == implementation.EffectStateSucceeded
	}
	return trace.State == implementation.EffectStateFailed ||
		(trace.Claim.State == implementation.ClaimStateEnded && trace.Claim.EndCause == implementation.ClaimEndProcessEnded)
}
