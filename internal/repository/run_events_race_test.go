package repository

import (
	"context"
	"reflect"
	"sync"
	"testing"
	"time"

	"granja/internal/implementation"
)

// No duplicate charge under contention (brief Feedback loop, proposal §8 007c):
// eight deliverers on separate handles deliver the same event at once. Exactly
// one commits (one version, one transition); every deliverer gets the same
// outcome, seven of them as a replay. For the dispatcher's C6 that is one failed
// attempt and one successor; for a relayed C17, one evidence row.
func TestDispatchEventConcurrentDuplicate(t *testing.T) {
	cases := []struct {
		name    string
		command implementation.EventCommand
		payload func(x *RunAttempt) EventPayload
		eventID func(x *RunAttempt) string
		check   func(t *testing.T, f *runControlFixture, run *taskRun, x *RunAttempt, outcome EventOutcome)
	}{
		{"dispatcher C6", implementation.EventCommandFailAttempt, func(*RunAttempt) EventPayload { return failureOf(AttemptCauseProcessExit) },
			func(x *RunAttempt) string { return "attempt_failed:" + x.ID },
			func(t *testing.T, f *runControlFixture, run *taskRun, x *RunAttempt, outcome EventOutcome) {
				attempts := readStoredAttempts(t, f.db, run.id)
				if len(attempts) != 2 || attempts[0].ID != x.ID || attempts[0].State != "failed" || outcome.Successor == nil ||
					attempts[1].ID != outcome.Successor.ID || attempts[1].Ordinal != 2 || attempts[1].State != "active" {
					t.Fatalf("attempts %+v, outcome %+v", attempts, outcome)
				}
			}},
		{"relayed C17", implementation.EventCommandRecordEvidence, func(*RunAttempt) EventPayload { return evidenceOf(taskCheckEvidence("U1", candidateX, "pass", "C1")) },
			func(*RunAttempt) string { return "evidence-1" },
			func(t *testing.T, f *runControlFixture, run *taskRun, _ *RunAttempt, outcome EventOutcome) {
				evidence := readStoredEvidence(t, f.db, run.id)
				if len(evidence) != 3 || evidence[2].ID != outcome.EvidenceID {
					t.Fatalf("evidence %+v, outcome %+v", evidence, outcome)
				}
			}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newBudgetFixture(t)
			run, x, claim := f.startedImplementer(t, "concurrent", "")
			before := readStoredControl(t, f.db, run.id)
			request := eventOf(claim, c.eventID(x), c.payload(x))
			const deliverers = 8
			repos := make([]*RunControlRepository, deliverers)
			for i := range repos {
				repos[i] = f.repo(t, admissionDB(t, f.path, false))
			}
			outcomes := make([]*EventOutcome, deliverers)
			errs := make([]error, deliverers)
			start := make(chan struct{})
			var wg sync.WaitGroup
			for i := range repos {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
					defer cancel()
					<-start
					_, outcomes[i], errs[i] = repos[i].DeliverEvent(ctx, request)
				}(i)
			}
			close(start)
			wg.Wait()

			first := -1
			for i, err := range errs {
				if err != nil || outcomes[i] == nil {
					t.Fatalf("deliverer %d: %v", i, err)
				}
				if !outcomes[i].Replayed {
					if first >= 0 {
						t.Fatalf("deliverers %d and %d both committed", first, i)
					}
					first = i
				}
			}
			if first < 0 {
				t.Fatal("no deliverer committed")
			}
			committed := *outcomes[first]
			for i, outcome := range outcomes {
				replayed := *outcome
				replayed.Replayed = false
				if !reflect.DeepEqual(replayed, committed) {
					t.Fatalf("deliverer %d outcome %+v differs from the committed %+v", i, *outcome, committed)
				}
			}
			independent := admissionDB(t, f.path, false)
			after := readStoredControl(t, independent, run.id)
			if after.Version != before.Version+1 || after.Transitions != before.Transitions+1 || committed.Version != after.Version {
				t.Fatalf("concurrent deliveries committed %d versions (%d transitions); outcome version %d",
					after.Version-before.Version, after.Transitions-before.Transitions, committed.Version)
			}
			if events := readEvents(t, independent, run.id); len(events) != 1 {
				t.Fatalf("events: %+v", events)
			}
			if committed.Command != c.command {
				t.Fatalf("committed command %q, want %q", committed.Command, c.command)
			}
			c.check(t, f, run, x, committed)
		})
	}
}
