package repository

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"granja/internal/implementation"
)

// eightTaskPlan has units U1–U8, independent, each covering S1 and S2, with no
// checks; written in RFC 8785 form, so its digest is digestOf of the same text.
func eightTaskPlan() string {
	units := make([]string, 0, 8)
	for i := 1; i <= 8; i++ {
		units = append(units, fmt.Sprintf(`{"acceptance_ids":[],"check_ids":[],"depends_on":[],"id":"U%d","likely_files":[],"scope_ids":["S1","S2"],"title":"Task %d"}`, i, i))
	}
	return `{"final_acceptance":{"acceptance_ids":["AC1"],"check_ids":["C1","C2"]},"units":[` + strings.Join(units, ",") + `]}`
}

// Serial work within a run (D1): eight contenders on separate handles each claim
// a distinct begun implementer invocation of one run (eight independent tasks
// with active attempts). Exactly one claim is active; every other contender is
// refused with ErrRunBusy and writes nothing.
func TestClaimSerialWithinRun(t *testing.T) {
	f := newBudgetFixture(t)
	plan := eightTaskPlan()
	run := f.planningRun(t, "serial", taskRequest(plan, ""))
	spec := run.record(t, specificationEvidence())
	run.acceptPlanning(t, spec.ID, run.record(t, planEvidence(`{}`, digestOf(plan))).ID)
	const contenders = 8
	invocations := make([]string, contenders)
	for i := range invocations {
		attempt := run.begin(t, fmt.Sprintf("U%d", i+1))
		run.invoke(t, implementerInvocation(attempt.ID))
		invocations[i] = attempt.ID
	}
	before := readStoredControl(t, f.db, run.id)

	repos := make([]*RunControlRepository, contenders)
	for i := range repos {
		repos[i] = f.repo(t, admissionDB(t, f.path, false))
	}
	claims := make([]*DispatchClaim, contenders)
	errs := make([]error, contenders)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range repos {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			request := claimRequest(invocations[i], fmt.Sprintf("owner-%d", i))
			request.Capacity = 100
			<-start
			_, claims[i], errs[i] = repos[i].Claim(ctx, run.id, request)
		}(i)
	}
	close(start)
	wg.Wait()

	winner := -1
	for i, err := range errs {
		switch {
		case err == nil:
			if winner >= 0 {
				t.Errorf("contenders %d and %d both claimed", winner, i)
			}
			winner = i
		case !errors.Is(err, implementation.ErrRunBusy):
			t.Errorf("contender %d: want ErrRunBusy, got %v", i, err)
		}
	}
	if winner < 0 || t.Failed() {
		t.Fatalf("serial claims: winner %d, errors %v", winner, errs)
	}
	independent := admissionDB(t, f.path, false)
	stored := readClaims(t, independent, run.id)
	if len(stored) != 1 || stored[0].State != "active" || stored[0].InvocationID != invocations[winner] || stored[0].ClaimID != claims[winner].ClaimID {
		t.Fatalf("claims of the run: %+v", stored)
	}
	if effects := readEffects(t, independent, run.id); len(effects) != 1 || effects[0].InvocationID != invocations[winner] {
		t.Fatalf("effects of the run: %+v", effects)
	}
	after := readStoredControl(t, independent, run.id)
	if after.Version != before.Version+1 || after.Transitions != before.Transitions+1 {
		t.Fatalf("serial claims committed %d versions", after.Version-before.Version)
	}
}

// Bounded factory capacity (D2): C+3 runs, each with one begun invocation, claim
// concurrently on separate handles with capacity C. An observer on its own handle
// never sees more than C active claims; exactly C claims commit and the other
// runs wait unclaimed with ErrFactoryAtCapacity and no rows.
func TestClaimFactoryCapacity(t *testing.T) {
	const capacity = 3
	const contenders = capacity + 3
	f := newBudgetFixture(t)
	runs := make([]*taskRun, contenders)
	for i := range runs {
		runs[i] = f.planningClaimRun(t, fmt.Sprintf("capacity-%d", i))
	}
	before := make([]dispatchSnapshot, contenders)
	for i, run := range runs {
		before[i] = snapshotDispatch(t, f.db, run.id)
	}
	repos := make([]*RunControlRepository, contenders)
	for i := range repos {
		repos[i] = f.repo(t, admissionDB(t, f.path, false))
	}

	observer := admissionDB(t, f.path, false)
	done := make(chan struct{})
	observed := make(chan int, 1)
	go func() {
		highest := 0
		for {
			var active int
			if err := observer.QueryRow(`SELECT count(*) FROM implementation_claims WHERE state = 'active'`).Scan(&active); err == nil && active > highest {
				highest = active
			}
			select {
			case <-done:
				observed <- highest
				return
			default:
			}
		}
	}()

	errs := make([]error, contenders)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range repos {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			request := claimRequest("plan-1", fmt.Sprintf("owner-%d", i))
			request.Capacity = capacity
			<-start
			_, _, errs[i] = repos[i].Claim(ctx, runs[i].id, request)
		}(i)
	}
	close(start)
	wg.Wait()
	close(done)
	if highest := <-observed; highest > capacity {
		t.Errorf("observer saw %d active claims; capacity is %d", highest, capacity)
	}

	independent := admissionDB(t, f.path, false)
	claimed := 0
	for i, err := range errs {
		switch {
		case err == nil:
			claimed++
			if claims := readClaims(t, independent, runs[i].id); len(claims) != 1 || claims[0].State != "active" {
				t.Errorf("run %d claims: %+v", i, claims)
			}
		case errors.Is(err, implementation.ErrFactoryAtCapacity):
			requireDispatchUnchanged(t, independent, runs[i].id, before[i])
		default:
			t.Errorf("contender %d: want ErrFactoryAtCapacity, got %v", i, err)
		}
	}
	var active int
	if err := independent.QueryRow(`SELECT count(*) FROM implementation_claims WHERE state = 'active'`).Scan(&active); err != nil {
		t.Fatal(err)
	}
	if claimed != capacity || active != capacity {
		t.Fatalf("claims committed %d, active %d; capacity %d", claimed, active, capacity)
	}
}
