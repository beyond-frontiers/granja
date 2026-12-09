package repository

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"

	"granja/internal/implementation"
)

// Deduplicated events (TASK-007 proposal §3, §5, §6; slice 007c). Expected
// digests are SHA-256 of hand-written content JSON, expected outcomes are
// hand-written JSON, and producers are written out: invocation:<id> for what an
// invocation's channel relays (C5, C17), dispatcher for the dispatcher's C6.

// eventRow is an event read with plain SQL.
type eventRow struct {
	Producer, EventID, ContentSHA256, Command string
	OutcomeVersion                            int64
	Outcome                                   string
}

func readEvents(t *testing.T, db *sql.DB, runID string) []eventRow {
	t.Helper()
	rows, err := db.QueryContext(admissionContext(t), `SELECT producer, event_id, content_sha256, command, outcome_version, outcome
		FROM implementation_events WHERE run_id = ? ORDER BY outcome_version, producer, event_id`, runID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []eventRow
	for rows.Next() {
		var e eventRow
		if err := rows.Scan(&e.Producer, &e.EventID, &e.ContentSHA256, &e.Command, &e.OutcomeVersion, &e.Outcome); err != nil {
			t.Fatal(err)
		}
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func eventCount(t *testing.T, db *sql.DB) int {
	t.Helper()
	var count int
	if err := db.QueryRowContext(admissionContext(t), `SELECT count(*) FROM implementation_events`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

// contentDigest is the expected content_sha256 of hand-written content JSON.
func contentDigest(content string) string {
	sum := sha256.Sum256([]byte(content))
	return hex.EncodeToString(sum[:])
}

// eventSnapshot is everything a refused or replayed delivery must leave as it was.
type eventSnapshot struct {
	Dispatch dispatchSnapshot
	Events   []eventRow
	Evidence []RecordedEvidence
	AllRows  int
}

func snapshotEvents(t *testing.T, db *sql.DB, runID string) eventSnapshot {
	t.Helper()
	return eventSnapshot{snapshotDispatch(t, db, runID), readEvents(t, db, runID), readStoredEvidence(t, db, runID), eventCount(t, db)}
}

func requireEventsUnchanged(t *testing.T, db *sql.DB, runID string, before eventSnapshot) {
	t.Helper()
	if after := snapshotEvents(t, db, runID); !reflect.DeepEqual(after, before) {
		t.Fatalf("delivery changed stored state:\nbefore %+v\nafter  %+v", before, after)
	}
}

// requireEventRejected requires DeliverEvent's typed rejection, unwrapping to
// want, and the run, its dispatch rows, its events and its evidence unchanged.
func requireEventRejected(t *testing.T, db *sql.DB, runID string, before eventSnapshot, err error, want error) *EventRejectedError {
	t.Helper()
	var rejected *EventRejectedError
	if !errors.As(err, &rejected) || !errors.Is(err, want) || !errors.Is(rejected.Reason, want) {
		t.Fatalf("want an *EventRejectedError unwrapping to %v; got %T %v", want, err, err)
	}
	requireEventsUnchanged(t, db, runID, before)
	return rejected
}

func eventOf(claim *DispatchClaim, eventID string, payload EventPayload) EventRequest {
	return EventRequest{RunID: claim.RunID, InvocationID: claim.InvocationID, Epoch: claim.Epoch, EventID: eventID, Payload: payload}
}

func reportOf(commit string) AttemptReportEvent { return AttemptReportEvent{CandidateCommit: commit} }

func failureOf(cause AttemptEndCause) AttemptFailureEvent { return AttemptFailureEvent{Cause: cause} }

func evidenceOf(record EvidenceRecord) EvidenceEvent { return EvidenceEvent{Record: record} }

// deliver delivers a new event: one commit, the returned snapshot equals Load,
// and the outcome names the version it produced.
func (r *taskRun) deliver(t *testing.T, request EventRequest) *EventOutcome {
	t.Helper()
	control, outcome, err := r.repo.DeliverEvent(admissionContext(t), request)
	r.accept(t, control, err, "deliver "+request.EventID)
	if outcome == nil || outcome.Replayed || outcome.Version != r.version {
		t.Fatalf("deliver %s: outcome %+v at version %d", request.EventID, outcome, r.version)
	}
	return outcome
}

// redeliver delivers an event again: no commit, nothing changes, and the stored
// outcome comes back marked replayed.
func (r *taskRun) redeliver(t *testing.T, request EventRequest, original *EventOutcome) {
	t.Helper()
	before := snapshotEvents(t, r.f.db, r.id)
	control, outcome, err := r.repo.DeliverEvent(admissionContext(t), request)
	if err != nil || control == nil || outcome == nil {
		t.Fatalf("redeliver %s: control=%v outcome=%v error=%v", request.EventID, control != nil, outcome, err)
	}
	if control.Version != r.version {
		t.Fatalf("redeliver %s: version %d, want %d (no commit)", request.EventID, control.Version, r.version)
	}
	if loaded := mustLoadControl(t, r.repo, r.id); !reflect.DeepEqual(loaded, control) {
		t.Fatalf("redeliver %s: returned snapshot differs from Load:\n%+v\n%+v", request.EventID, control, loaded)
	}
	want := *original
	want.Replayed = true
	if !reflect.DeepEqual(*outcome, want) {
		t.Fatalf("redeliver %s: outcome\n got %+v\nwant %+v", request.EventID, *outcome, want)
	}
	requireEventsUnchanged(t, r.f.db, r.id, before)
}

// startedImplementer is an implementing run whose task U1 has begun, with attempt
// X's implementer invocation claimed by owner-1 and its start running.
func (f *runControlFixture) startedImplementer(t *testing.T, key, limits string) (*taskRun, *RunAttempt, *DispatchClaim) {
	t.Helper()
	run, attempt := f.spendRun(t, key, limits)
	return run, attempt, run.started(t, claimRequest(attempt.ID, "owner-1"))
}

const (
	reportContentX     = `{"command":"report_attempt","payload":{"attempt_id":"","candidate_commit":"a1b2c3d4e5f60718293a4b5c6d7e8f9012345678"}}`
	failureContent     = `{"command":"fail_attempt","payload":{"cause":"process_exit"}}`
	evidenceContentC17 = `{"command":"record_evidence","payload":{"purpose":"task_check","producer_role":"tester","task_id":"U1","attempt_id":"",` +
		`"base_commit":"0123456789abcdef0123456789abcdef01234567","candidate_head":"a1b2c3d4e5f60718293a4b5c6d7e8f9012345678",` +
		`"result":"pass","artifact_sha256":"sha256:00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff",` +
		`"detail":"e30=","items":[{"target_type":"check","target_id":"C1","outcome":"verified"}]}}`
)

// A relayed C5 commits once under ReportAttempt's label and records its event;
// the same event again returns the original outcome without a commit: right
// away, after the run version moved, and from the epoch-2 owner after a takeover
// (the content excludes version and epoch).
func TestDispatchEventReport(t *testing.T) {
	f := newBudgetFixture(t)
	run, x, claim := f.startedImplementer(t, "report", "")
	request := eventOf(claim, "report-1", reportOf(candidateX))
	outcome := run.deliver(t, request)
	if want := (EventOutcome{Command: implementation.EventCommandReportAttempt, Version: run.version}); !reflect.DeepEqual(*outcome, want) {
		t.Fatalf("outcome:\n got %+v\nwant %+v", *outcome, want)
	}
	requireTransition(t, lastTransition(t, f.db, run.id), "ReportAttempt", "implementation_reported", "running/implementing", "running/implementing", "U1", x.ID)
	if attempt := storedAttemptByID(t, f.db, run.id, x.ID); attempt.State != "reported" || attempt.CandidateCommit != nullText(candidateX) {
		t.Fatalf("attempt X: %+v", attempt)
	}
	if state := storedTaskState(t, f.db, run.id, "U1"); state != "testing" {
		t.Fatalf("task U1: %s", state)
	}
	wantEvents := []eventRow{{Producer: "invocation:" + x.ID, EventID: "report-1", ContentSHA256: contentDigest(reportContentX),
		Command: "report_attempt", OutcomeVersion: run.version, Outcome: `{}`}}
	if got := readEvents(t, f.db, run.id); !reflect.DeepEqual(got, wantEvents) {
		t.Fatalf("events:\n got %+v\nwant %+v", got, wantEvents)
	}

	run.redeliver(t, request, outcome)
	run.record(t, taskCheckEvidence("U1", candidateX, "pass", "C1"))
	run.redeliver(t, request, outcome)
	f.now = f.now.Add(time.Minute)
	taken := run.takeOver(t, x.ID, "owner-2")
	run.redeliver(t, eventOf(taken, "report-1", reportOf(candidateX)), outcome)
}

// No duplicate charge: the dispatcher's C6 delivered twice makes one transition
// and one successor attempt, and both deliveries return that successor.
func TestDispatchEventNoDuplicateCharge(t *testing.T) {
	f := newBudgetFixture(t)
	run, x, claim := f.startedImplementer(t, "no-duplicate", "")
	request := eventOf(claim, "attempt_failed:"+x.ID, failureOf(AttemptCauseProcessExit))
	outcome := run.deliver(t, request)
	successor := outcome.Successor
	if successor == nil || successor.TaskID != "U1" || successor.Ordinal != 2 {
		t.Fatalf("successor: %+v", successor)
	}
	if _, err := uuid.Parse(successor.ID); err != nil {
		t.Fatalf("successor ID %q: %v", successor.ID, err)
	}
	if want := (EventOutcome{Command: implementation.EventCommandFailAttempt, Version: run.version, Successor: successor}); !reflect.DeepEqual(*outcome, want) {
		t.Fatalf("outcome:\n got %+v\nwant %+v", *outcome, want)
	}
	requireTransition(t, lastTransition(t, f.db, run.id), "FailAttempt", "attempt_failed", "running/implementing", "running/implementing", "U1", x.ID)
	wantEvents := []eventRow{{Producer: "dispatcher", EventID: "attempt_failed:" + x.ID, ContentSHA256: contentDigest(failureContent),
		Command: "fail_attempt", OutcomeVersion: run.version,
		Outcome: `{"successor":{"attempt_id":"` + successor.ID + `","task_id":"U1","ordinal":2}}`}}
	if got := readEvents(t, f.db, run.id); !reflect.DeepEqual(got, wantEvents) {
		t.Fatalf("events:\n got %+v\nwant %+v", got, wantEvents)
	}
	transitions := readStoredControl(t, f.db, run.id).Transitions

	run.redeliver(t, request, outcome)
	attempts := readStoredAttempts(t, f.db, run.id)
	if len(attempts) != 2 || attempts[0].State != "failed" || attempts[0].EndCause != nullText("process_exit") ||
		attempts[1].ID != successor.ID || attempts[1].State != "active" {
		t.Fatalf("attempts after a duplicate C6: %+v", attempts)
	}
	if after := readStoredControl(t, f.db, run.id).Transitions; after != transitions {
		t.Fatalf("duplicate C6 wrote a transition: %d then %d", transitions, after)
	}
}

// A duplicate C17 records one evidence row; both deliveries return its ID.
func TestDispatchEventDuplicateEvidence(t *testing.T) {
	f := newBudgetFixture(t)
	run, x, claim := f.startedImplementer(t, "duplicate-evidence", "")
	request := eventOf(claim, "evidence-1", evidenceOf(taskCheckEvidence("U1", candidateX, "pass", "C1")))
	outcome := run.deliver(t, request)
	evidence := readStoredEvidence(t, f.db, run.id)
	if len(evidence) != 3 || evidence[2].Purpose != "task_check" || outcome.EvidenceID != evidence[2].ID || evidence[2].RecordedVersion != run.version {
		t.Fatalf("evidence %+v, outcome %+v", evidence, outcome)
	}
	if want := (EventOutcome{Command: implementation.EventCommandRecordEvidence, Version: run.version, EvidenceID: evidence[2].ID}); !reflect.DeepEqual(*outcome, want) {
		t.Fatalf("outcome:\n got %+v\nwant %+v", *outcome, want)
	}
	requireTransition(t, lastTransition(t, f.db, run.id), "RecordEvidence", "evidence_recorded", "running/implementing", "running/implementing", "", "", evidence[2].ID)
	wantEvents := []eventRow{{Producer: "invocation:" + x.ID, EventID: "evidence-1", ContentSHA256: contentDigest(evidenceContentC17),
		Command: "record_evidence", OutcomeVersion: run.version, Outcome: `{"evidence_id":"` + evidence[2].ID + `"}`}}
	if got := readEvents(t, f.db, run.id); !reflect.DeepEqual(got, wantEvents) {
		t.Fatalf("events:\n got %+v\nwant %+v", got, wantEvents)
	}
	run.redeliver(t, request, outcome)
	if after := readStoredEvidence(t, f.db, run.id); len(after) != 3 {
		t.Fatalf("a duplicate C17 recorded %d evidence rows", len(after)-2)
	}
}

// Changed content: the same event identity with another cause, commit or detail
// is ErrEventConflict, and nothing changes.
func TestDispatchEventChangedContent(t *testing.T) {
	f := newBudgetFixture(t)
	otherDetail := taskCheckEvidence("U1", candidateX, "pass", "C1")
	otherDetail.Detail = []byte(`{"note":"other"}`)
	cases := []struct {
		name          string
		first, second EventPayload
	}{
		{"report with another commit", reportOf(candidateX), reportOf(candidateY)},
		{"failure with another cause", failureOf(AttemptCauseProcessExit), failureOf(AttemptCauseTimeout)},
		{"evidence with another detail", evidenceOf(taskCheckEvidence("U1", candidateX, "pass", "C1")), evidenceOf(otherDetail)},
	}
	for i, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			run, _, claim := f.startedImplementer(t, "changed-"+string(rune('a'+i)), "")
			run.deliver(t, eventOf(claim, "event-1", c.first))
			before := snapshotEvents(t, f.db, run.id)
			control, outcome, err := run.repo.DeliverEvent(admissionContext(t), eventOf(claim, "event-1", c.second))
			if control != nil || outcome != nil {
				t.Fatalf("conflicting delivery returned %+v %+v", control, outcome)
			}
			requireEventRejected(t, f.db, run.id, before, err, implementation.ErrEventConflict)
		})
	}
}

// A C6 that stops the run at the attempt limit records its event row in the
// stop's commit, and its replay on the terminal run returns that outcome.
func TestDispatchEventLimitStop(t *testing.T) {
	f := newBudgetFixture(t)
	run, x, claim := f.startedImplementer(t, "limit", `{"max_task_attempts":1}`)
	request := eventOf(claim, "attempt_failed:"+x.ID, failureOf(AttemptCauseTimeout))
	outcome := run.deliver(t, request)
	if want := (EventOutcome{Command: implementation.EventCommandFailAttempt, Version: run.version}); !reflect.DeepEqual(*outcome, want) {
		t.Fatalf("outcome:\n got %+v\nwant %+v", *outcome, want)
	}
	stored := readStoredControl(t, f.db, run.id)
	if stored.State != "budget_exhausted" || stored.StopCode != nullText("budget_limit") || stored.StopAttemptID != nullText(x.ID) {
		t.Fatalf("run after the last allowed attempt failed: %+v", stored)
	}
	if claims := readClaims(t, f.db, run.id); len(claims) != 1 || claims[0].State != "revoked" || claims[0].EndCause != nullText("run_stopped") {
		t.Fatalf("claims: %+v", claims)
	}
	wantEvents := []eventRow{{Producer: "dispatcher", EventID: "attempt_failed:" + x.ID,
		ContentSHA256: contentDigest(`{"command":"fail_attempt","payload":{"cause":"timeout"}}`),
		Command:       "fail_attempt", OutcomeVersion: run.version, Outcome: `{}`}}
	if got := readEvents(t, f.db, run.id); !reflect.DeepEqual(got, wantEvents) {
		t.Fatalf("events:\n got %+v\nwant %+v", got, wantEvents)
	}
	run.redeliver(t, request, outcome)
}

// A replay is answered before the position and deadline guards: on a terminal
// run and past the run deadline the stored outcome comes back.
func TestDispatchEventReplayAfterGuards(t *testing.T) {
	f := newBudgetFixture(t)
	t.Run("terminal run", func(t *testing.T) {
		run, _, claim := f.startedImplementer(t, "replay-terminal", "")
		request := eventOf(claim, "report-1", reportOf(candidateX))
		outcome := run.deliver(t, request)
		run.stop(t, RunStopRequest{Event: "fail", Code: "internal_error", Message: "x"})
		run.redeliver(t, request, outcome)
	})
	t.Run("past the run deadline", func(t *testing.T) {
		run, _, claim := f.startedImplementer(t, "replay-deadline", "")
		request := eventOf(claim, "report-1", reportOf(candidateX))
		outcome := run.deliver(t, request)
		f.now = budgetDeadline().Add(time.Second)
		defer func() { f.now = admissionTime() }()
		run.redeliver(t, request, outcome)
	})
}

// A rejected first delivery is not recorded: the same event is judged afresh on
// the current state, with its content or once the state changed.
func TestDispatchEventRejectedFirstDelivery(t *testing.T) {
	f := newBudgetFixture(t)
	t.Run("accepted once the invocation is claimed", func(t *testing.T) {
		run, x := f.spendRun(t, "afresh-claim", "")
		request := EventRequest{RunID: run.id, InvocationID: x.ID, Epoch: 1, EventID: "report-1", Payload: reportOf(candidateX)}
		before := snapshotEvents(t, f.db, run.id)
		_, _, err := run.repo.DeliverEvent(admissionContext(t), request)
		requireEventRejected(t, f.db, run.id, before, err, implementation.ErrStaleClaim)
		run.started(t, claimRequest(x.ID, "owner-1"))
		run.deliver(t, request)
		if attempt := storedAttemptByID(t, f.db, run.id, x.ID); attempt.State != "reported" {
			t.Fatalf("attempt X: %+v", attempt)
		}
	})
	t.Run("accepted with corrected content", func(t *testing.T) {
		run, x, claim := f.startedImplementer(t, "afresh-content", "")
		before := snapshotEvents(t, f.db, run.id)
		_, _, err := run.repo.DeliverEvent(admissionContext(t), eventOf(claim, "report-1", reportOf("not-a-commit")))
		requireEventRejected(t, f.db, run.id, before, err, ErrInvalidCandidateCommit)
		run.deliver(t, eventOf(claim, "report-1", reportOf(candidateX)))
		if attempt := storedAttemptByID(t, f.db, run.id, x.ID); attempt.State != "reported" {
			t.Fatalf("attempt X: %+v", attempt)
		}
	})
}

// Producer scoping: the producer is built from the channel, never from the
// payload. The same event ID under the dispatcher and under each invocation is
// a different event.
func TestDispatchEventProducerScoping(t *testing.T) {
	f := newBudgetFixture(t)
	run, x, claim := f.startedImplementer(t, "scoping", "")
	record := taskCheckEvidence("U1", candidateX, "pass", "C1")
	run.deliver(t, eventOf(claim, "event-1", evidenceOf(record)))
	failed := run.deliver(t, eventOf(claim, "event-1", failureOf(AttemptCauseProcessExit)))
	run.endClaim(t, claim.Fence(), true)
	successor := failed.Successor
	run.invoke(t, implementerInvocation(successor.ID))
	next := run.started(t, claimRequest(successor.ID, "owner-1"))
	run.deliver(t, eventOf(next, "event-1", evidenceOf(record)))

	var producers []string
	for _, event := range readEvents(t, f.db, run.id) {
		producers = append(producers, event.Producer+" "+event.EventID+" "+event.Command)
	}
	want := []string{"invocation:" + x.ID + " event-1 record_evidence", "dispatcher event-1 fail_attempt",
		"invocation:" + successor.ID + " event-1 record_evidence"}
	if !reflect.DeepEqual(producers, want) {
		t.Fatalf("events:\n got %v\nwant %v", producers, want)
	}
	if evidence := readStoredEvidence(t, f.db, run.id); len(evidence) != 4 || evidence[2].Purpose != "task_check" || evidence[3].Purpose != "task_check" {
		t.Fatalf("evidence: %+v", evidence)
	}
}

// Attempt binding: a relayed C5 reports the producer's own attempt and a
// dispatcher's C6 fails the presented claim's attempt, never an attempt named
// in the payload, while another task's attempt Y stays active.
func TestDispatchEventAttemptBinding(t *testing.T) {
	f := newBudgetFixture(t)
	twoAttempts := func(t *testing.T, key string) (*taskRun, *RunAttempt, *RunAttempt, *DispatchClaim) {
		run := f.implementingRun(t, key, "")
		x := run.begin(t, "U1")
		y := run.begin(t, "U3")
		run.invoke(t, implementerInvocation(x.ID))
		return run, x, y, run.started(t, claimRequest(x.ID, "owner-1"))
	}
	requireState := func(t *testing.T, run *taskRun, attempt *RunAttempt, state string) {
		t.Helper()
		if stored := storedAttemptByID(t, f.db, run.id, attempt.ID); stored.State != state {
			t.Fatalf("attempt %s of %s: %+v, want %s", attempt.ID, attempt.TaskID, stored, state)
		}
	}
	for _, named := range []string{"Y", ""} {
		t.Run("report naming attempt "+named, func(t *testing.T) {
			run, x, y, claim := twoAttempts(t, "binding-report-"+named)
			report := reportOf(candidateX)
			if named == "Y" {
				report.AttemptID = y.ID
			}
			run.deliver(t, eventOf(claim, "report-1", report))
			requireState(t, run, x, "reported")
			requireState(t, run, y, "active")
			requireTransition(t, lastTransition(t, f.db, run.id), "ReportAttempt", "implementation_reported", "running/implementing", "running/implementing", "U1", x.ID)
		})
	}
	t.Run("dispatcher failure", func(t *testing.T) {
		run, x, y, claim := twoAttempts(t, "binding-failure")
		outcome := run.deliver(t, eventOf(claim, "attempt_failed:"+x.ID, failureOf(AttemptCauseProcessExit)))
		requireState(t, run, x, "failed")
		requireState(t, run, y, "active")
		if outcome.Successor == nil || outcome.Successor.TaskID != "U1" {
			t.Fatalf("successor: %+v", outcome.Successor)
		}
	})
}

// Kind check: an evaluation invocation whose ID equals active attempt X's (X's
// implementer invocation never begun), built by commands, cannot report or fail
// X: its C5, and the dispatcher's C6 on its claim, are refused with
// ErrAttemptNotFound; X, its task and the events are unchanged.
func TestDispatchEventKindCheck(t *testing.T) {
	f := newBudgetFixture(t)
	evaluation := func(t *testing.T, key string) (*taskRun, *RunAttempt, *DispatchClaim) {
		run := f.implementingRun(t, key, "")
		x := run.begin(t, "U1")
		run.invoke(t, evaluationInvocation(x.ID, taskCheckGate("U1", candidateX), ""))
		return run, x, run.claim(t, claimRequest(x.ID, "owner-1"))
	}
	t.Run("report", func(t *testing.T) {
		run, x, claim := evaluation(t, "kind-report")
		before := snapshotEvents(t, f.db, run.id)
		_, _, err := run.repo.DeliverEvent(admissionContext(t), eventOf(claim, "report-1", reportOf(candidateX)))
		requireEventRejected(t, f.db, run.id, before, err, ErrAttemptNotFound)
		if attempt := storedAttemptByID(t, f.db, run.id, x.ID); attempt.State != "active" {
			t.Fatalf("attempt X: %+v", attempt)
		}
	})
	t.Run("dispatcher failure", func(t *testing.T) {
		run, x, claim := evaluation(t, "kind-failure")
		run.dispatch(t, claim.Fence(), claim.StartOperationID)
		run.observe(t, claim.Fence(), claim.StartOperationID, implementation.EffectObservationRunning, "")
		before := snapshotEvents(t, f.db, run.id)
		_, _, err := run.repo.DeliverEvent(admissionContext(t), eventOf(claim, "attempt_failed:"+x.ID, failureOf(AttemptCauseProcessExit)))
		requireEventRejected(t, f.db, run.id, before, err, ErrAttemptNotFound)
		if attempt := storedAttemptByID(t, f.db, run.id, x.ID); attempt.State != "active" {
			t.Fatalf("attempt X: %+v", attempt)
		}
	})
}

// Stale epoch: after a takeover to epoch 2, a new event presented with epoch 1 is
// refused with ErrStaleClaim and nothing changes; what epoch 1 delivered before
// the takeover still replays, and epoch 2 delivers the refused event.
func TestDispatchEventStaleEpoch(t *testing.T) {
	f := newBudgetFixture(t)
	run, x, claim := f.startedImplementer(t, "stale-epoch", "")
	evidence := eventOf(claim, "evidence-1", evidenceOf(taskCheckEvidence("U1", candidateX, "pass", "C1")))
	recorded := run.deliver(t, evidence)
	f.now = f.now.Add(time.Minute)
	taken := run.takeOver(t, x.ID, "owner-2")
	if taken.Epoch != 2 {
		t.Fatalf("takeover epoch: %d", taken.Epoch)
	}
	before := snapshotEvents(t, f.db, run.id)
	_, _, err := run.repo.DeliverEvent(admissionContext(t), eventOf(claim, "report-1", reportOf(candidateX)))
	requireEventRejected(t, f.db, run.id, before, err, implementation.ErrStaleClaim)
	run.redeliver(t, evidence, recorded)
	run.deliver(t, eventOf(taken, "report-1", reportOf(candidateX)))
	if attempt := storedAttemptByID(t, f.db, run.id, x.ID); attempt.State != "reported" {
		t.Fatalf("attempt X: %+v", attempt)
	}
}

// The dispatcher's C6 is refused with ErrEffectsUnresolved while the invocation
// has an intended or dispatched effect, so its cause cannot change later;
// nothing is written. Once the abort is gone the C6 commits.
func TestDispatchEventEffectsUnresolved(t *testing.T) {
	f := newBudgetFixture(t)
	refuse := func(t *testing.T, run *taskRun, claim *DispatchClaim) {
		t.Helper()
		before := snapshotEvents(t, f.db, run.id)
		_, _, err := run.repo.DeliverEvent(admissionContext(t), eventOf(claim, "attempt_failed:"+claim.InvocationID, failureOf(AttemptCauseTimeout)))
		requireEventRejected(t, f.db, run.id, before, err, implementation.ErrEffectsUnresolved)
	}
	t.Run("start intended", func(t *testing.T) {
		run, x := f.spendRun(t, "unresolved-intended", "")
		refuse(t, run, run.claim(t, claimRequest(x.ID, "owner-1")))
	})
	t.Run("start dispatched", func(t *testing.T) {
		run, x := f.spendRun(t, "unresolved-dispatched", "")
		claim := run.claim(t, claimRequest(x.ID, "owner-1"))
		run.dispatch(t, claim.Fence(), claim.StartOperationID)
		refuse(t, run, claim)
	})
	t.Run("abort intended, then dispatched, then gone", func(t *testing.T) {
		run, x, claim := f.startedImplementer(t, "unresolved-abort", "")
		run.abortInvocation(t, claim.Fence())
		refuse(t, run, claim)
		abort, _ := abortOf(t, f.db, run.id, x.ID)
		run.dispatch(t, claim.Fence(), abort.OperationID)
		refuse(t, run, claim)
		run.observe(t, claim.Fence(), abort.OperationID, implementation.EffectObservationGone, "")
		run.deliver(t, eventOf(claim, "attempt_failed:"+x.ID, failureOf(AttemptCauseTimeout)))
		if attempt := storedAttemptByID(t, f.db, run.id, x.ID); attempt.State != "failed" || attempt.EndCause != nullText("timeout") {
			t.Fatalf("attempt X: %+v", attempt)
		}
	})
}

// eventRefusalCase builds, by commands unless it says otherwise, a run on which
// the request is refused with want.
type eventRefusalCase struct {
	name  string
	want  error
	typed func(error) bool // the typed error the rejection unwraps to, when the refusal has one
	setup func(t *testing.T, f *runControlFixture) (*taskRun, EventRequest)
}

func asRunPositionError(err error) bool {
	var target *implementation.RunPositionError
	return errors.As(err, &target)
}

func asAttemptTransitionError(err error) bool {
	var target *implementation.AttemptTransitionError
	return errors.As(err, &target)
}

func asTaskTransitionError(err error) bool {
	var target *implementation.TaskTransitionError
	return errors.As(err, &target)
}

func asEvidenceError(err error) bool {
	var target *EvidenceError
	return errors.As(err, &target)
}

// The refusal table (proposal §3, §8 007c): every refusal the three payloads can
// reach, each through a real DeliverEvent call, comes back as the typed rejection
// error unwrapping to its reason, with nothing written. Two fixtures need direct
// SQL because no command sequence reaches their state: an implementer attempt
// with another role (no command creates one, and BeginInvocation and Claim refuse
// it) and a task that left implementing while its attempt is active (every
// command moves both together).
var eventRefusalCases = []eventRefusalCase{
	{"commit guard: unknown run", ErrRunNotFound, nil, func(t *testing.T, f *runControlFixture) (*taskRun, EventRequest) {
		run, _, claim := f.startedImplementer(t, "refusal-run", "")
		request := eventOf(claim, "report-1", reportOf(candidateX))
		request.RunID = "no-such-run"
		return run, request
	}},
	{"commit guard: payload outside its phase", implementation.ErrIllegalTransition, asRunPositionError, func(t *testing.T, f *runControlFixture) (*taskRun, EventRequest) {
		run := f.planningClaimRun(t, "refusal-phase")
		return run, eventOf(run.started(t, claimRequest("plan-1", "owner-1")), "report-1", reportOf(candidateX))
	}},
	{"commit guard: terminal run", implementation.ErrTerminal, asRunPositionError, func(t *testing.T, f *runControlFixture) (*taskRun, EventRequest) {
		run, _, claim := f.startedImplementer(t, "refusal-terminal", "")
		run.stop(t, RunStopRequest{Event: "fail", Code: "internal_error", Message: "x"})
		return run, eventOf(claim, "report-1", reportOf(candidateX))
	}},
	{"commit guard: past the run deadline", ErrRunDeadlinePassed, nil, func(t *testing.T, f *runControlFixture) (*taskRun, EventRequest) {
		run, _, claim := f.startedImplementer(t, "refusal-deadline", "")
		f.now = budgetDeadline().Add(time.Second)
		return run, eventOf(claim, "evidence-1", evidenceOf(taskCheckEvidence("U1", candidateX, "pass", "C1")))
	}},
	{"C5: attempt not found (an evaluation invocation)", ErrAttemptNotFound, nil, func(t *testing.T, f *runControlFixture) (*taskRun, EventRequest) {
		run, _ := f.spendRun(t, "refusal-kind", "")
		run.invoke(t, evaluationInvocation("eval-1", taskCheckGate("U1", candidateX), ""))
		return run, eventOf(run.claim(t, claimRequest("eval-1", "owner-1")), "report-1", reportOf(candidateX))
	}},
	{"C5 body: attempt role (direct-SQL fixture)", ErrAttemptRole, nil, func(t *testing.T, f *runControlFixture) (*taskRun, EventRequest) {
		run := f.implementingRun(t, "refusal-role", "")
		execFixture(t, f.db, `INSERT INTO implementation_attempts (id, run_id, task_id, role, ordinal, state, started_version)
			VALUES ('reviewer-attempt', ?, 'U1', 'reviewer', 1, 'active', ?)`, run.id, run.version)
		execFixture(t, f.db, `INSERT INTO implementation_invocations (run_id, invocation_id, kind, gate, started_version, started_at, deadline_at)
			VALUES (?, 'reviewer-attempt', 'implementer', NULL, ?, ?, ?)`, run.id, run.version, claimTime, claimLeaseExpiry)
		execFixture(t, f.db, `INSERT INTO implementation_claims (claim_id, run_id, invocation_id, epoch, owner, state, claimed_at,
			lease_expires_at, claimed_version) VALUES ('reviewer-claim', ?, 'reviewer-attempt', 1, 'owner-1', 'active', ?, ?, ?)`,
			run.id, claimTime, claimLeaseExpiry, run.version)
		return run, EventRequest{RunID: run.id, InvocationID: "reviewer-attempt", Epoch: 1, EventID: "report-1", Payload: reportOf(candidateX)}
	}},
	{"C5 body: invalid candidate commit", ErrInvalidCandidateCommit, nil, func(t *testing.T, f *runControlFixture) (*taskRun, EventRequest) {
		run, _, claim := f.startedImplementer(t, "refusal-commit", "")
		return run, eventOf(claim, "report-1", reportOf("not-a-commit"))
	}},
	{"C6 body: invalid end cause", ErrInvalidAttemptEndCause, nil, func(t *testing.T, f *runControlFixture) (*taskRun, EventRequest) {
		run, x, claim := f.startedImplementer(t, "refusal-cause", "")
		return run, eventOf(claim, "attempt_failed:"+x.ID, failureOf("crashed"))
	}},
	{"C5 body: attempt transition", implementation.ErrIllegalTransition, asAttemptTransitionError, func(t *testing.T, f *runControlFixture) (*taskRun, EventRequest) {
		run, _, claim := f.startedImplementer(t, "refusal-attempt", "")
		run.deliver(t, eventOf(claim, "report-1", reportOf(candidateX)))
		return run, eventOf(claim, "report-2", reportOf(candidateY))
	}},
	{"C5 body: task transition (direct-SQL fixture)", implementation.ErrIllegalTransition, asTaskTransitionError, func(t *testing.T, f *runControlFixture) (*taskRun, EventRequest) {
		run, _, claim := f.startedImplementer(t, "refusal-task", "")
		execFixture(t, f.db, `UPDATE implementation_tasks SET state = 'testing' WHERE run_id = ? AND task_id = 'U1'`, run.id)
		return run, eventOf(claim, "report-1", reportOf(candidateX))
	}},
	{"C17 body: invalid evidence", ErrInvalidEvidence, asEvidenceError, func(t *testing.T, f *runControlFixture) (*taskRun, EventRequest) {
		run, _, claim := f.startedImplementer(t, "refusal-evidence", "")
		record := taskCheckEvidence("U1", candidateX, "pass", "C1")
		record.Purpose = "unknown"
		return run, eventOf(claim, "evidence-1", evidenceOf(record))
	}},
	{"fence: taken-over epoch", implementation.ErrStaleClaim, nil, func(t *testing.T, f *runControlFixture) (*taskRun, EventRequest) {
		run, x, claim := f.startedImplementer(t, "refusal-taken-over", "")
		f.now = f.now.Add(time.Minute)
		run.takeOver(t, x.ID, "owner-2")
		return run, eventOf(claim, "report-1", reportOf(candidateX))
	}},
	{"fence: ended claim", implementation.ErrStaleClaim, nil, func(t *testing.T, f *runControlFixture) (*taskRun, EventRequest) {
		run := f.planningClaimRun(t, "refusal-ended")
		claim := run.started(t, claimRequest("plan-1", "owner-1"))
		run.endClaim(t, claim.Fence(), true)
		return run, eventOf(claim, "evidence-1", evidenceOf(specificationEvidence()))
	}},
	{"fence: no claim", implementation.ErrStaleClaim, nil, func(t *testing.T, f *runControlFixture) (*taskRun, EventRequest) {
		run, x := f.spendRun(t, "refusal-no-claim", "")
		return run, EventRequest{RunID: run.id, InvocationID: x.ID, Epoch: 1, EventID: "report-1", Payload: reportOf(candidateX)}
	}},
	{"changed content", implementation.ErrEventConflict, nil, func(t *testing.T, f *runControlFixture) (*taskRun, EventRequest) {
		run, _, claim := f.startedImplementer(t, "refusal-conflict", "")
		run.deliver(t, eventOf(claim, "report-1", reportOf(candidateX)))
		return run, eventOf(claim, "report-1", reportOf(candidateY))
	}},
	{"dispatcher C6 with an unresolved effect", implementation.ErrEffectsUnresolved, nil, func(t *testing.T, f *runControlFixture) (*taskRun, EventRequest) {
		run, x := f.spendRun(t, "refusal-unresolved", "")
		return run, eventOf(run.claim(t, claimRequest(x.ID, "owner-1")), "attempt_failed:"+x.ID, failureOf(AttemptCauseTimeout))
	}},
	{"request: no event ID", ErrInvalidEvent, nil, func(t *testing.T, f *runControlFixture) (*taskRun, EventRequest) {
		run, _, claim := f.startedImplementer(t, "refusal-event-id", "")
		return run, eventOf(claim, " ", reportOf(candidateX))
	}},
}

func TestDispatchEventRefusals(t *testing.T) {
	var reasons []error
	for _, c := range eventRefusalCases {
		t.Run(c.name, func(t *testing.T) {
			f := newBudgetFixture(t)
			run, request := c.setup(t, f)
			before := snapshotEvents(t, f.db, run.id)
			control, outcome, err := run.repo.DeliverEvent(admissionContext(t), request)
			if control != nil || outcome != nil {
				t.Fatalf("refused delivery returned %+v %+v", control, outcome)
			}
			rejected := requireEventRejected(t, f.db, run.id, before, err, c.want)
			if c.typed != nil && (!c.typed(err) || !c.typed(rejected.Reason)) {
				t.Fatalf("rejection %v does not unwrap to the refusal's typed error", err)
			}
			if rejected.Error() == "" || !errors.Is(err, rejected.Reason) {
				t.Fatalf("rejection: %q, reason %v", rejected.Error(), rejected.Reason)
			}
			reasons = append(reasons, rejected.Reason)
		})
	}
	// The allowlist is the contract: each of its errors has a row of its own here.
	for _, refusal := range eventRefusalErrors {
		covered := false
		for _, reason := range reasons {
			covered = covered || errors.Is(reason, refusal)
		}
		if !covered {
			t.Errorf("refusal %v of DeliverEvent's allowlist has no row in the refusal table", refusal)
		}
	}
}

// A failed delivery is not a rejection: a driver error (here a trigger that
// aborts the event-row insert) comes back unwrapped, the command rolls back, and
// the same event commits once the trigger is gone.
func TestDispatchEventDeliveryFailureIsNotRejection(t *testing.T) {
	f := newBudgetFixture(t)
	run, x, claim := f.startedImplementer(t, "delivery-failure", "")
	request := eventOf(claim, "report-1", reportOf(candidateX))
	independent := admissionDB(t, f.path, false)
	execFixture(t, independent, `CREATE TRIGGER fixture_event_insert_fails BEFORE INSERT ON implementation_events
		BEGIN SELECT RAISE(ABORT, 'fixture: event insert refused'); END;`)
	before := snapshotEvents(t, f.db, run.id)
	control, outcome, err := run.repo.DeliverEvent(admissionContext(t), request)
	var rejected *EventRejectedError
	if err == nil || errors.As(err, &rejected) || control != nil || outcome != nil || !triggerAbort(err, "fixture: event insert refused") {
		t.Fatalf("want an unwrapped driver error; got %T %v (%v %v)", err, err, control, outcome)
	}
	requireEventsUnchanged(t, f.db, run.id, before)
	execFixture(t, independent, `DROP TRIGGER fixture_event_insert_fails`)
	run.deliver(t, request)
	if attempt := storedAttemptByID(t, f.db, run.id, x.ID); attempt.State != "reported" {
		t.Fatalf("attempt X: %+v", attempt)
	}
}

// A payload outside the closed set (none, or a pointer to a payload, which has
// the value's methods) is the caller's programming error, not a refusal: it
// comes back unwrapped, so the relay stalls rather than passing the message
// over, nothing is written, and the same event ID then commits with its value
// payload.
func TestDispatchEventUnsupportedPayloadIsNotRejection(t *testing.T) {
	cases := []struct {
		name        string
		unsupported func(x *RunAttempt) (string, EventPayload)
		supported   func(x *RunAttempt) EventPayload
	}{
		{"nil payload",
			func(*RunAttempt) (string, EventPayload) { return "report-1", nil },
			func(*RunAttempt) EventPayload { return reportOf(candidateX) }},
		{"pointer to a report",
			func(*RunAttempt) (string, EventPayload) {
				return "report-1", &AttemptReportEvent{CandidateCommit: candidateX}
			},
			func(*RunAttempt) EventPayload { return reportOf(candidateX) }},
		{"pointer to a failure",
			func(x *RunAttempt) (string, EventPayload) {
				return "attempt_failed:" + x.ID, &AttemptFailureEvent{Cause: AttemptCauseProcessExit}
			},
			func(*RunAttempt) EventPayload { return failureOf(AttemptCauseProcessExit) }},
		{"pointer to evidence",
			func(*RunAttempt) (string, EventPayload) {
				return "evidence-1", &EvidenceEvent{Record: taskCheckEvidence("U1", candidateX, "pass", "C1")}
			},
			func(*RunAttempt) EventPayload { return evidenceOf(taskCheckEvidence("U1", candidateX, "pass", "C1")) }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newBudgetFixture(t)
			run, x, claim := f.startedImplementer(t, "unsupported-payload", "")
			eventID, payload := c.unsupported(x)
			before := snapshotEvents(t, f.db, run.id)
			control, outcome, err := run.repo.DeliverEvent(admissionContext(t), eventOf(claim, eventID, payload))
			var rejected *EventRejectedError
			if err == nil || errors.As(err, &rejected) || eventRefusal(err) || control != nil || outcome != nil {
				t.Fatalf("want an unwrapped error that is no refusal; got %T %v (%v %v)", err, err, control, outcome)
			}
			requireEventsUnchanged(t, f.db, run.id, before)
			run.deliver(t, eventOf(claim, eventID, c.supported(x)))
		})
	}
}
