package repository

import (
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"granja/internal/implementation"
)

// Slice 022c of the console read model: the runs list and the Factory view
// (console plan Screens → Factory view; Scenarios 4, 5, 7 and 10 as data).
// Every run is built through the real commands. Every Factory read goes through
// readFactory: two equal reads at the same clock, no row changed, and the
// Agents rows equal to the held-slot function's keys and its count.

// newConsoleFactoryFixture is newBudgetFixture whose profile registry also
// admits project "other", so the runs list can be filtered by project.
func newConsoleFactoryFixture(t *testing.T) *runControlFixture {
	t.Helper()
	path := filepath.Join(t.TempDir(), "console.db")
	db := admissionDB(t, path, true)
	f := &runControlFixture{path: path, db: db, now: admissionTime()}
	config := profileConfig("revision-1")
	config["other"] = config["project"]
	f.profiles = profileRegistry(t, db, config)
	policy := admissionPolicy()
	policy.Defaults.MaxEvaluationRetries, policy.Ceilings.MaxEvaluationRetries = 1, 1
	publishProfile(t, f.profiles, policy)
	f.control = f.repo(t, db)
	return f
}

// readFactory reads the Factory view twice at the clock reading at and requires
// equal results, no row of any table changed, the Agents rows equal to
// heldSlots' keys in its order, and HeldSlots equal to factoryLoad.
func readFactory(t *testing.T, f *runControlFixture, at time.Time) *ConsoleFactoryView {
	t.Helper()
	console := mustRunConsole(t, f)
	clock := func() time.Time { return at }
	before := dumpDatabase(t, f.db)
	first, err := console.Factory(admissionContext(t), clock)
	if err != nil || first == nil {
		t.Fatalf("factory view: present=%v error=%v", first != nil, err)
	}
	second, err := console.Factory(admissionContext(t), clock)
	if err != nil || !reflect.DeepEqual(first, second) {
		t.Fatalf("repeated read differs (error %v):\n%s\n%s", err, consoleJSON(first), consoleJSON(second))
	}
	if diff := dumpDifference(before, dumpDatabase(t, f.db)); diff != "" {
		t.Fatalf("factory read changed rows:\n%s", diff)
	}
	slots, load := heldSlotsAt(t, f)
	var keys []heldSlot
	for _, agent := range first.Recorded.Agents {
		keys = append(keys, heldSlot{runID: agent.RunID, invocationID: agent.InvocationID})
	}
	if !reflect.DeepEqual(keys, slots) || first.Recorded.HeldSlots != load {
		t.Fatalf("agents %+v (held slots %d); the held-slot function gives %+v (load %d)", keys, first.Recorded.HeldSlots, slots, load)
	}
	return first
}

// readRuns reads the runs list twice and requires equal results and no row changed.
func readRuns(t *testing.T, f *runControlFixture, filter ConsoleRunFilter) *ConsoleRunList {
	t.Helper()
	console := mustRunConsole(t, f)
	before := dumpDatabase(t, f.db)
	first, err := console.Runs(admissionContext(t), filter)
	if err != nil || first == nil {
		t.Fatalf("runs list: present=%v error=%v", first != nil, err)
	}
	second, err := console.Runs(admissionContext(t), filter)
	if err != nil || !reflect.DeepEqual(first, second) {
		t.Fatalf("repeated read differs (error %v):\n%s\n%s", err, consoleJSON(first), consoleJSON(second))
	}
	if diff := dumpDifference(before, dumpDatabase(t, f.db)); diff != "" {
		t.Fatalf("runs list read changed rows:\n%s", diff)
	}
	return first
}

func requireFactory(t *testing.T, got *ConsoleFactoryView, want ConsoleFactoryView) {
	t.Helper()
	if !equalJSON(got, &want) {
		t.Fatalf("factory view:\n got %s\nwant %s", consoleJSON(got), consoleJSON(want))
	}
}

// sortedByRun orders rows by run ID, keeping the order of one run's rows.
func sortedByRun[T any](rows []T, runID func(T) string) []T {
	sort.SliceStable(rows, func(i, j int) bool { return runID(rows[i]) < runID(rows[j]) })
	return rows
}

func agentsByRun(agents ...ConsoleAgent) []ConsoleAgent {
	return sortedByRun(agents, func(a ConsoleAgent) string { return a.RunID })
}

func needsByRun(needs ...ConsoleAttention) []ConsoleAttention {
	return sortedByRun(needs, func(a ConsoleAttention) string { return a.RunID })
}

func spendByRun(spend ...ConsoleRunSpend) []ConsoleRunSpend {
	return sortedByRun(spend, func(s ConsoleRunSpend) string { return s.RunID })
}

func agentRow(runID, invocationID string, epoch int64, claimState, renewedAt, abortState string) ConsoleAgent {
	agent := ConsoleAgent{RunID: runID, InvocationID: invocationID, ClaimEpoch: epoch,
		ClaimState: implementation.ClaimState(claimState), RenewedAt: optionalText(renewedAt)}
	if abortState != "" {
		agent.AbortState = pointer(implementation.EffectState(abortState))
	}
	return agent
}

func stopNeed(runID string, cause ConsoleStopCause) ConsoleAttention {
	return ConsoleAttention{Reason: "unsafe_recovery_stop", RunID: runID, StopCause: &cause}
}

func abortNeed(runID string, abort ConsoleEffect) ConsoleAttention {
	return ConsoleAttention{Reason: "abort_not_confirmed_gone", RunID: runID, Effect: &abort}
}

func startNeed(runID string, start ConsoleEffect) ConsoleAttention {
	return ConsoleAttention{Reason: "start_unknown", RunID: runID, Effect: &start}
}

func accountingNeed(runID string) ConsoleAttention {
	return ConsoleAttention{Reason: "usage_accounting_unknown", RunID: runID}
}

func runSpend(runID string, cost *int64, reserved int64, accounting string) ConsoleRunSpend {
	return ConsoleRunSpend{RunID: runID, ModelCostUSDCents: cost, ReservedModelCostUSDCents: reserved,
		Accounting: implementation.UsageAccounting(accounting)}
}

// knownZero is the spend of a run with an empty ledger.
func knownZero(runID string) ConsoleRunSpend { return runSpend(runID, cents(0), 0, "known") }

func factoryView(at string, recorded ConsoleFactoryFacts) ConsoleFactoryView {
	recorded.Capacity = "capacity not recorded"
	recorded.HeldSlots = int64(len(recorded.Agents))
	return ConsoleFactoryView{Recorded: recorded, AtReadTime: ConsoleReadTimeFacts{ReadAt: at}}
}

// Factory view facts (console plan Screens → Factory view), one database per case.
func TestConsoleFactory(t *testing.T) {
	// Scenario 10: 0 held slots, no spend total, nothing claims idle or healthy.
	t.Run("empty database", func(t *testing.T) {
		f := newConsoleFactoryFixture(t)
		got := readFactory(t, f, admissionTime())
		requireFactory(t, got, factoryView(consoleAcceptedAt, ConsoleFactoryFacts{}))
		if text := strings.ToLower(consoleJSON(got)); strings.Contains(text, "idle") || strings.Contains(text, "healthy") {
			t.Fatalf("an empty factory claims idle or healthy: %s", text)
		}
	})

	// Scenario 5: the cause effect (the unknown start) is shown; the abort intent
	// the stop wrote holds a slot and is listed on its own.
	t.Run("unknown start effect stop", func(t *testing.T) {
		f := newConsoleFactoryFixture(t)
		run, attempt := f.spendRun(t, "unknown-start", "")
		claim := run.claim(t, claimRequest(attempt.ID, "owner-1"))                                               // v9
		run.dispatch(t, claim.Fence(), claim.StartOperationID)                                                   // v10
		run.observe(t, claim.Fence(), claim.StartOperationID, implementation.EffectObservationIndeterminate, "") // v11: stop
		start := consoleEffect(claim.StartOperationID, attempt.ID, "start", "unknown", 9, pointer[int64](11))
		abort := consoleEffect(abortOperation(t, f, run.id, attempt.ID), attempt.ID, "abort", "intended", 11, nil)
		cause := ConsoleStopCause{Version: 11, Effect: &start,
			Stop: unsafeRecoveryStop("start effect " + claim.StartOperationID + " of invocation " + attempt.ID + " ended unknown")}

		requireFactory(t, readFactory(t, f, f.now), factoryView(consoleAcceptedAt, ConsoleFactoryFacts{
			Agents:         []ConsoleAgent{agentRow(run.id, attempt.ID, 1, "revoked", "", "intended")},
			NeedsAttention: []ConsoleAttention{stopNeed(run.id, cause), startNeed(run.id, start), abortNeed(run.id, abort)},
			Spend: ConsoleSpend{Runs: []ConsoleRunSpend{knownZero(run.id)},
				Total: &ConsoleSpendTotal{ModelCostUSDCents: 0, IncludedRuns: 1, Note: "0 runs with unknown accounting not included"}},
		}))
	})

	// Scenario 5: settlement stops have no cause effect, only the stop message.
	// The abort intent each stop wrote for its active claim is its own
	// needs-attention row (and an Agents row), never the cause.
	t.Run("settlement stops list their abort intent, not as the cause", func(t *testing.T) {
		f := newConsoleFactoryFixture(t)
		settled := func(key string, settle func(run *taskRun, invocationID string)) (*taskRun, string, ConsoleEffect) {
			run, attempt := f.spendRun(t, key, "")
			claim := run.started(t, claimRequest(attempt.ID, "owner-1"))                                             // v9–v11
			run.reserve(t, PaidCall{InvocationID: attempt.ID, CallID: "c-1", MaxCents: 10, ClaimEpoch: claim.Epoch}) // v12
			settle(run, attempt.ID)                                                                                  // v13: stop
			return run, attempt.ID, consoleEffect(abortOperation(t, f, run.id, attempt.ID), attempt.ID, "abort", "intended", 13, nil)
		}
		unknown, unknownAttempt, unknownAbort := settled("settle-unknown", func(run *taskRun, invocationID string) {
			run.settleUnknown(t, invocationID, "c-1")
		})
		above, aboveAttempt, aboveAbort := settled("settle-above", func(run *taskRun, invocationID string) {
			run.settleKnown(t, invocationID, "c-1", 30)
		})

		requireFactory(t, readFactory(t, f, f.now), factoryView(consoleAcceptedAt, ConsoleFactoryFacts{
			Agents: agentsByRun(agentRow(unknown.id, unknownAttempt, 1, "revoked", "", "intended"),
				agentRow(above.id, aboveAttempt, 1, "revoked", "", "intended")),
			NeedsAttention: needsByRun(
				stopNeed(unknown.id, ConsoleStopCause{Version: 13,
					Stop: unsafeRecoveryStop("usage of invocation " + unknownAttempt + " call c-1 is unknown")}),
				abortNeed(unknown.id, unknownAbort), accountingNeed(unknown.id),
				stopNeed(above.id, ConsoleStopCause{Version: 13,
					Stop: unsafeRecoveryStop("invocation " + aboveAttempt + " call c-1 observed 30 cents above its 10-cent reservation")}),
				abortNeed(above.id, aboveAbort)),
			Spend: ConsoleSpend{Runs: spendByRun(runSpend(unknown.id, nil, 0, "unknown"), runSpend(above.id, cents(30), 0, "known")),
				Total: &ConsoleSpendTotal{ModelCostUSDCents: 30, IncludedRuns: 1, UnknownAccountingRuns: 1,
					Note: "1 run with unknown accounting not included"}},
		}))
	})

	// Scenario 5: SettleUnknown on a paid call of the never-claimed implementer
	// invocation while check-1's claim holds an intended start. The stop (v12)
	// cancels that start with its own version: no cause effect, no abort intent
	// (the start was never sent), so the stop message is the only cause.
	t.Run("settlement on a never-claimed invocation", func(t *testing.T) {
		f := newConsoleFactoryFixture(t)
		run, attempt := f.spendRun(t, "never-claimed", "")
		run.invoke(t, evaluationInvocation("check-1", taskCheckGate("U1", candidateX), "")) // v9
		run.claim(t, claimRequest("check-1", "owner-1"))                                    // v10
		run.reserve(t, PaidCall{InvocationID: attempt.ID, CallID: "c-1", MaxCents: 10})     // v11
		run.settleUnknown(t, attempt.ID, "c-1")                                             // v12: stop

		requireFactory(t, readFactory(t, f, f.now), factoryView(consoleAcceptedAt, ConsoleFactoryFacts{
			NeedsAttention: []ConsoleAttention{
				stopNeed(run.id, ConsoleStopCause{Version: 12, Stop: unsafeRecoveryStop("usage of invocation " + attempt.ID + " call c-1 is unknown")}),
				accountingNeed(run.id)},
			Spend: ConsoleSpend{Runs: []ConsoleRunSpend{runSpend(run.id, nil, 0, "unknown")},
				Total: &ConsoleSpendTotal{UnknownAccountingRuns: 1, Note: "1 run with unknown accounting not included"}},
		}))
	})

	// Scenario 4 for the factory: the total covers only runs with known
	// accounting and says how many it leaves out. A terminal run's outstanding
	// reservation makes its accounting unknown (SummarizeUsage), with no
	// settled_unknown row.
	t.Run("spend total over known accounting only", func(t *testing.T) {
		f := newConsoleFactoryFixture(t)
		known, knownAttempt := f.spendRun(t, "known", "")
		known.callFunc(t, "c-1", PaidCall{InvocationID: knownAttempt.ID, CallID: "c-1", MaxCents: 30}, knownCharge(25)) // v9–v10
		known.reserve(t, PaidCall{InvocationID: knownAttempt.ID, CallID: "c-2", MaxCents: 10})                          // v11
		exhausted := f.implementingRun(t, "exhausted", "")
		a1 := exhausted.begin(t, "U1")
		_, a2 := exhausted.fail(t, a1.ID, AttemptCauseTimeout)
		_, a3 := exhausted.fail(t, a2.ID, AttemptCauseProcessExit)
		exhausted.fail(t, a3.ID, AttemptCauseInvalidOutput)
		outstanding, outstandingAttempt := f.spendRun(t, "outstanding", "")
		outstanding.reserve(t, PaidCall{InvocationID: outstandingAttempt.ID, CallID: "c-1", MaxCents: 40})
		outstanding.stop(t, RunStopRequest{Event: "fail", Code: "internal_error", Message: "fixture: worker host lost"})

		requireFactory(t, readFactory(t, f, f.now), factoryView(consoleAcceptedAt, ConsoleFactoryFacts{
			NeedsAttention: []ConsoleAttention{accountingNeed(outstanding.id)},
			Spend: ConsoleSpend{
				Runs: spendByRun(runSpend(known.id, cents(25), 10, "known"), knownZero(exhausted.id),
					runSpend(outstanding.id, nil, 40, "unknown")),
				Total: &ConsoleSpendTotal{ModelCostUSDCents: 25, ReservedModelCostUSDCents: 10, IncludedRuns: 2, UnknownAccountingRuns: 1,
					Note: "1 run with unknown accounting not included"}},
			// The outstanding run's implementer invocation was never claimed either,
			// but its run is terminal: only a running run's invocation waits.
			Queue: ConsoleQueue{Invocations: []ConsoleQueuedInvocation{
				{RunID: known.id, InvocationID: knownAttempt.ID, Kind: InvocationImplementer, StartedAt: consoleAcceptedAt}}},
		}))
	})

	// The queue: queued runs and begun, never-claimed invocations of running
	// runs, as PendingWork lists them, with no stated cause.
	t.Run("queue", func(t *testing.T) {
		f := newConsoleFactoryFixture(t)
		queued := f.admit(t, "queued", taskRequest(taskPlan, ""))
		waiting := f.planningClaimRun(t, "waiting")
		claimed := f.planningClaimRun(t, "claimed")
		claimed.claim(t, claimRequest("plan-1", "owner-1"))

		requireFactory(t, readFactory(t, f, f.now), factoryView(consoleAcceptedAt, ConsoleFactoryFacts{
			Agents: []ConsoleAgent{agentRow(claimed.id, "plan-1", 1, "active", "", "")},
			Spend: ConsoleSpend{Runs: spendByRun(knownZero(queued), knownZero(waiting.id), knownZero(claimed.id)),
				Total: &ConsoleSpendTotal{IncludedRuns: 3, Note: "0 runs with unknown accounting not included"}},
			Queue: ConsoleQueue{Runs: []ConsoleQueuedRun{{RunID: queued, AcceptedAt: consoleAcceptedAt}},
				Invocations: []ConsoleQueuedInvocation{{RunID: waiting.id, InvocationID: "plan-1", Kind: InvocationPlanning, StartedAt: consoleAcceptedAt}}},
		}))
		work, err := f.control.PendingWork(admissionContext(t))
		if err != nil || len(work.Unclaimed) != 1 || work.Unclaimed[0].RunID != waiting.id || work.Unclaimed[0].ID != "plan-1" {
			t.Fatalf("PendingWork's unclaimed invocations differ from the queue: %+v %v", work, err)
		}
	})

	// One Agents row per held slot. A (renewed) and T (taken over) each have an
	// active claim and a pending abort: one row each, showing the active claim.
	// S was taken over and then stopped: no claim is active, so its row shows the
	// claim that recorded its abort (epoch 1), not the latest one.
	t.Run("agents: one row per held slot", func(t *testing.T) {
		f := newConsoleFactoryFixture(t)
		start := f.now
		a := f.planningClaimRun(t, "agent-renewed")
		claimA := a.started(t, claimRequest("plan-1", "owner-a")) // v5–v7
		a.abortInvocation(t, claimA.Fence())                      // v8
		f.now = start.Add(10 * time.Second)
		if _, err := f.control.RenewClaim(admissionContext(t), claimA.Fence(), dispatchLease); err != nil {
			t.Fatal(err)
		}
		abortedRun := func(key string) *taskRun {
			run := f.planningClaimRun(t, key)
			claim := run.started(t, claimRequest("plan-1", "owner-1")) // v5–v7
			run.abortInvocation(t, claim.Fence())                      // v8
			return run
		}
		taken, stopped := abortedRun("agent-taken-over"), abortedRun("agent-stopped")
		f.now = start.Add(70 * time.Second)
		taken.takeOver(t, "plan-1", "owner-2")                                                    // v9
		stopped.takeOver(t, "plan-1", "owner-2")                                                  // v9
		stopped.stop(t, RunStopRequest{Event: "block", Code: "out_of_scope", Message: "fixture"}) // v10
		abort := func(run *taskRun) ConsoleEffect {
			return consoleEffect(abortOperation(t, f, run.id, "plan-1"), "plan-1", "abort", "intended", 8, nil)
		}

		view := factoryView("2026-11-07T07:03:13.456789012Z", ConsoleFactoryFacts{
			Agents: agentsByRun(agentRow(a.id, "plan-1", 1, "active", "2026-11-07T07:02:13.456789012Z", "intended"),
				agentRow(taken.id, "plan-1", 2, "active", "", "intended"),
				agentRow(stopped.id, "plan-1", 1, "revoked", "", "intended")),
			NeedsAttention: needsByRun(abortNeed(a.id, abort(a)), abortNeed(taken.id, abort(taken)), abortNeed(stopped.id, abort(stopped))),
			Spend: ConsoleSpend{Runs: spendByRun(knownZero(a.id), knownZero(taken.id), knownZero(stopped.id)),
				Total: &ConsoleSpendTotal{IncludedRuns: 3, Note: "0 runs with unknown accounting not included"}},
		})
		// A's renewed lease (to 07:02:43) has expired at the read time; T's new
		// claim holds its lease to 07:03:43.
		view.AtReadTime.ExpiredLeases = []ConsoleExpiredLease{
			{RunID: a.id, InvocationID: "plan-1", ClaimEpoch: 1, LeaseExpiresAt: "2026-11-07T07:02:43.456789012Z"}}
		requireFactory(t, readFactory(t, f, f.now), view)
	})
}

// The read-time part: lease expiry and run deadlines compared against the
// injected clock with PendingWork's predicates (a lease or deadline still holds
// at its instant), while the recorded part stays byte-identical across a clock
// advance.
func TestConsoleFactoryReadTime(t *testing.T) {
	f := newConsoleFactoryFixture(t)
	leased := f.planningClaimRun(t, "leased")
	leased.claim(t, claimRequest("plan-1", "owner-1")) // lease to claimLeaseExpiry
	queued := f.admit(t, "deadline-queued", taskRequest(taskPlan, ""))
	expiredLease := []ConsoleExpiredLease{{RunID: leased.id, InvocationID: "plan-1", ClaimEpoch: 1, LeaseExpiresAt: claimLeaseExpiry}}
	pastDeadline := sortedByRun([]ConsolePastDeadline{{RunID: leased.id, State: "running", DeadlineAt: budgetRunDeadline},
		{RunID: queued, State: "queued", DeadlineAt: budgetRunDeadline}}, func(p ConsolePastDeadline) string { return p.RunID })
	deadline := mustParseTime(t, budgetRunDeadline)

	var recorded string
	for _, tc := range []struct {
		name   string
		at     time.Time
		readAt string
		leases []ConsoleExpiredLease
		past   []ConsolePastDeadline
	}{
		{"at the claim", admissionTime(), consoleAcceptedAt, nil, nil},
		{"at the lease expiry instant", mustParseTime(t, claimLeaseExpiry), claimLeaseExpiry, nil, nil},
		{"just after the lease expiry", mustParseTime(t, claimLeaseExpiry).Add(time.Nanosecond), "2026-11-07T07:02:33.456789013Z", expiredLease, nil},
		{"at the deadline instant", deadline, budgetRunDeadline, expiredLease, nil},
		{"just after the deadline", deadline.Add(time.Nanosecond), "2026-11-07T08:02:03.456789013Z", expiredLease, pastDeadline},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := readFactory(t, f, tc.at)
			want := ConsoleReadTimeFacts{ReadAt: tc.readAt, ExpiredLeases: tc.leases, PastDeadline: tc.past}
			if !equalJSON(got.AtReadTime, want) {
				t.Fatalf("read-time facts:\n got %s\nwant %s", consoleJSON(got.AtReadTime), consoleJSON(want))
			}
			if recorded == "" {
				recorded = consoleJSON(got.Recorded)
			} else if consoleJSON(got.Recorded) != recorded {
				t.Fatalf("the recorded part changed with the clock:\n%s\n%s", recorded, consoleJSON(got.Recorded))
			}
			// Parity with the dispatcher's read at the same server clock.
			saved := f.now
			f.now = tc.at
			work, err := f.control.PendingWork(admissionContext(t))
			f.now = saved
			if err != nil {
				t.Fatal(err)
			}
			var leases, runs []string
			for _, claim := range work.Claims {
				if claim.LeaseExpired {
					leases = append(leases, claim.RunID+"/"+claim.InvocationID)
				}
			}
			for _, run := range work.ExpiredRuns {
				runs = append(runs, run.RunID)
			}
			var gotLeases, gotRuns []string
			for _, lease := range got.AtReadTime.ExpiredLeases {
				gotLeases = append(gotLeases, lease.RunID+"/"+lease.InvocationID)
			}
			for _, run := range got.AtReadTime.PastDeadline {
				gotRuns = append(gotRuns, run.RunID)
			}
			if !reflect.DeepEqual(gotLeases, leases) || !reflect.DeepEqual(gotRuns, runs) {
				t.Fatalf("read time differs from PendingWork: leases %v / %v, runs %v / %v", gotLeases, leases, gotRuns, runs)
			}
		})
	}
	if !strings.Contains(recorded, `"Queue"`) || !strings.Contains(recorded, queued) {
		t.Fatalf("recorded part: %s", recorded)
	}
}

// Scenario 7: RecordShutdown moves a stopped run's dispatched abort to
// succeeded with no version bump. The next read drops its Agents and
// needs-attention rows and one held slot, the run's version is unchanged, and
// the run detail shows the abort succeeded.
func TestConsoleFactoryWithoutVersionBump(t *testing.T) {
	f := newConsoleFactoryFixture(t)
	stopped := f.stoppedDispatchRun(t, "scenario-7") // v7: failed; its start stayed dispatched; abort intended
	if err := f.control.RecordShutdown(admissionContext(t), stopped.abort, implementation.EffectEventDispatch); err != nil {
		t.Fatal(err)
	}
	busy := f.planningClaimRun(t, "busy")
	busy.claim(t, claimRequest("plan-1", "owner-2"))
	busyAgent := agentRow(busy.id, "plan-1", 1, "active", "", "")
	runsBefore := readRuns(t, f, ConsoleRunFilter{})

	before := readFactory(t, f, f.now)
	wantAgents := agentsByRun(agentRow(stopped.id, "plan-1", 1, "revoked", "", "dispatched"), busyAgent)
	wantNeeds := []ConsoleAttention{abortNeed(stopped.id, consoleEffect(stopped.abort, "plan-1", "abort", "dispatched", 7, nil))}
	if !equalJSON(before.Recorded.Agents, wantAgents) || before.Recorded.HeldSlots != 2 || !equalJSON(before.Recorded.NeedsAttention, wantNeeds) {
		t.Fatalf("before the shutdown: %s", consoleJSON(before.Recorded))
	}

	if err := f.control.RecordShutdown(admissionContext(t), stopped.abort, implementation.Observed(implementation.EffectObservationGone)); err != nil {
		t.Fatal(err)
	}
	after := readFactory(t, f, f.now)
	if !equalJSON(after.Recorded.Agents, []ConsoleAgent{busyAgent}) || after.Recorded.HeldSlots != 1 || after.Recorded.NeedsAttention != nil {
		t.Fatalf("after the shutdown: %s", consoleJSON(after.Recorded))
	}
	if stored := readStoredControl(t, f.db, stopped.id); stored.Version != 7 {
		t.Fatalf("version %d after the shutdown; want 7", stored.Version)
	}
	if runsAfter := readRuns(t, f, ConsoleRunFilter{}); !equalJSON(runsAfter, runsBefore) {
		t.Fatalf("runs list changed:\n%s\n%s", consoleJSON(runsBefore), consoleJSON(runsAfter))
	}
	detail := readConsoleDetail(t, f, stopped.id)
	if detail.Version != 7 {
		t.Fatalf("detail version %d; want 7", detail.Version)
	}
	requireInvocations(t, detail, []ConsoleInvocation{
		consoleInvocation("plan-1", "planning", "", "planner", 4, evaluationDeadline, []ConsoleClaim{consoleClaim(1, "revoked", "run_stopped")},
			consoleEffect(stopped.claim.StartOperationID, "plan-1", "start", "dispatched", 5, nil),
			consoleEffect(stopped.abort, "plan-1", "abort", "succeeded", 7, nil)),
	})
}

// Factory refuses to read without a server clock.
func TestConsoleFactoryClockRequired(t *testing.T) {
	f := newConsoleFactoryFixture(t)
	if view, err := mustRunConsole(t, f).Factory(admissionContext(t), nil); view != nil || err == nil {
		t.Fatalf("factory view without a clock: present=%v error=%v", view != nil, err)
	}
}

// The runs list: one row per run with its computed summary, filtered by state
// and project; an empty database says so, a filter that matches nothing does not.
func TestConsoleRuns(t *testing.T) {
	f := newConsoleFactoryFixture(t)
	t.Run("empty database", func(t *testing.T) {
		if got := readRuns(t, f, ConsoleRunFilter{}); !equalJSON(got, &ConsoleRunList{Message: "no runs recorded in this database"}) {
			t.Fatalf("empty runs list: %s", consoleJSON(got))
		}
	})

	queued := f.admit(t, "listed-queued", taskRequest(taskPlan, ""))
	other := f.planningRun(t, "listed-other", strings.Replace(taskRequest(taskPlan, ""), `"project_id":"project"`, `"project_id":"other"`, 1))
	blocked := f.implementingRun(t, "listed-blocked", "")
	blocked.stop(t, RunStopRequest{Event: "block", Code: "out_of_scope", Message: "fixture: out of scope"})
	rows := map[string]ConsoleRunRow{
		"queued": {RunID: queued, State: "queued", Phase: "queued", ProjectID: "project", Version: 1, UpdatedAt: consoleAcceptedAt,
			Summary: "Queued: not started"},
		"other": {RunID: other.id, State: "running", Phase: "planning", ProjectID: "other", Version: 3, UpdatedAt: consoleAcceptedAt,
			Summary: "Planning"},
		"blocked": {RunID: blocked.id, State: "blocked", Phase: "done", ProjectID: "project", Version: 7, UpdatedAt: consoleAcceptedAt,
			Summary: "Blocked in implementing: stop code out_of_scope"},
	}
	listed := func(names ...string) *ConsoleRunList {
		list := &ConsoleRunList{}
		for _, name := range names {
			list.Runs = append(list.Runs, rows[name])
		}
		sortedByRun(list.Runs, func(r ConsoleRunRow) string { return r.RunID })
		return list
	}
	for _, tc := range []struct {
		name   string
		filter ConsoleRunFilter
		want   *ConsoleRunList
	}{
		{"every run", ConsoleRunFilter{}, listed("queued", "other", "blocked")},
		{"state queued", ConsoleRunFilter{State: "queued"}, listed("queued")},
		{"project other", ConsoleRunFilter{ProjectID: "other"}, listed("other")},
		{"state blocked in project", ConsoleRunFilter{State: "blocked", ProjectID: "project"}, listed("blocked")},
		{"no run matches", ConsoleRunFilter{State: "running", ProjectID: "project"}, listed()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := readRuns(t, f, tc.filter); !equalJSON(got, tc.want) {
				t.Fatalf("runs list:\n got %s\nwant %s", consoleJSON(got), consoleJSON(tc.want))
			}
		})
	}
	// Each row's summary is the run detail's.
	for _, row := range rows {
		if detail := readConsoleDetail(t, f, row.RunID); detail.Summary != row.Summary || detail.Version != row.Version {
			t.Fatalf("run %s: detail summary %q version %d; row %q version %d", row.RunID, detail.Summary, detail.Version, row.Summary, row.Version)
		}
	}
}

// Scenario 5's "unknown (an indeterminate start or abort)": an abort observed
// indeterminate is the cause effect, like a refused abort. In the Factory view
// that abort is the stop's cause and, still holding a slot, its own row.
func TestConsoleRunDetailStopCauseIndeterminateAbort(t *testing.T) {
	f := newBudgetFixture(t)
	run, attempt := f.spendRun(t, "indeterminate-abort", "")
	claim := run.started(t, claimRequest(attempt.ID, "owner-1")) // v9–v11
	run.abortInvocation(t, claim.Fence())                        // v12
	abortID := abortOperation(t, f, run.id, attempt.ID)
	run.dispatch(t, claim.Fence(), abortID)                                                   // v13
	run.observe(t, claim.Fence(), abortID, implementation.EffectObservationIndeterminate, "") // v14: stop
	start := consoleEffect(claim.StartOperationID, attempt.ID, "start", "succeeded", 9, pointer[int64](11))
	abort := consoleEffect(abortID, attempt.ID, "abort", "unknown", 12, pointer[int64](14))
	cause := ConsoleStopCause{Version: 14, Effect: &abort,
		Stop: unsafeRecoveryStop("abort effect " + abortID + " of invocation " + attempt.ID + " ended unknown")}

	got := readConsoleDetail(t, f, run.id)
	requireStopCause(t, got, cause)
	requireInvocations(t, got, []ConsoleInvocation{
		consoleInvocation(attempt.ID, "implementer", "", "implementer", 8, implementationDeadline,
			[]ConsoleClaim{consoleClaim(1, "revoked", "run_stopped")}, start, abort)})

	factory := readFactory(t, f, f.now)
	if !equalJSON(factory.Recorded.Agents, []ConsoleAgent{agentRow(run.id, attempt.ID, 1, "revoked", "", "unknown")}) ||
		!equalJSON(factory.Recorded.NeedsAttention, []ConsoleAttention{stopNeed(run.id, cause), abortNeed(run.id, abort)}) {
		t.Fatalf("factory view: %s", consoleJSON(factory.Recorded))
	}
}
