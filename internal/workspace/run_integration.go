package workspace

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"granja/internal/implementation"
)

const integrationRef = "refs/granja/integration"

// ErrRunNotIntegrating: IntegrateRun needs the run running in phase
// integrating (C10 committed); refs/granja/integration can never change once
// written. Nothing was written.
var ErrRunNotIntegrating = errors.New("workspace: run is not running in phase integrating")

// IntegratedHead is a task's head as an integration used it.
type IntegratedHead struct {
	TaskID, AttemptID, Head string
}

// Integrated is an integration commit and the task heads it integrated, in
// plan order (a fast-forward head has no Git parents that show them).
type Integrated struct {
	Head  string
	Heads []IntegratedHead
}

// TaskConflictError is an integration conflict with the plan tasks it
// concerns: ConflictingTaskID's head did not merge with the integration of
// EarlierTaskIDs' heads (plan order). TaskID is the task the integration was
// for: the consumer whose input it is (PrepareAttempt) or the candidate's task
// (IntegrateTask, where ConflictingTaskID can be that task itself); it is ""
// for the run head (IntegrateRun). Conflict holds the commits and paths for
// the diagnostic; the stop message never carries them (agent-controlled bytes).
type TaskConflictError struct {
	TaskID            string
	ConflictingTaskID string
	EarlierTaskIDs    []string
	Conflict          *IntegrationConflictError
}

func (e *TaskConflictError) Error() string {
	return fmt.Sprintf("workspace: integration conflict for task %q: task %q does not merge with tasks %s: %v",
		e.TaskID, e.ConflictingTaskID, quotedList(e.EarlierTaskIDs), e.Conflict)
}

func (e *TaskConflictError) Unwrap() error { return e.Conflict }

// stopMessage names the tasks and nothing else (proposal §4, §17.5).
func (e *TaskConflictError) stopMessage() string {
	earlier := quotedList(e.EarlierTaskIDs)
	switch e.TaskID {
	case "":
		return fmt.Sprintf("integration conflict: the accepted work of task %q does not merge with the work of tasks %s before it in plan order",
			e.ConflictingTaskID, earlier)
	case e.ConflictingTaskID:
		return fmt.Sprintf("integration conflict: the candidate of task %q does not merge with the accepted work of tasks %s before it in plan order",
			e.TaskID, earlier)
	}
	return fmt.Sprintf("integration conflict for task %q: the accepted work of task %q does not merge with the work of tasks %s before it in plan order",
		e.TaskID, e.ConflictingTaskID, earlier)
}

func quotedList(values []string) string {
	quoted := make([]string, len(values))
	for i, value := range values {
		quoted[i] = strconv.Quote(value)
	}
	return "[" + strings.Join(quoted, ", ") + "]"
}

// integrateHeads is Integrate over task heads in the order given; a conflict
// becomes a *TaskConflictError naming the conflicting task and the tasks whose
// heads came before it, for task (the integration's subject).
func integrateHeads(ctx context.Context, git *Git, repo, base string, heads []IntegratedHead, task string) (Integrated, error) {
	commits := make([]string, len(heads))
	for i, head := range heads {
		commits[i] = head.Head
	}
	integration, err := Integrate(ctx, git, repo, base, commits)
	if err != nil {
		return Integrated{}, taskConflict(err, heads, task)
	}
	return Integrated{Head: integration.Head, Heads: normalizedHeads(heads, integration.Heads)}, nil
}

// taskConflict wraps an *IntegrationConflictError with the task IDs; other
// errors are returned as they are.
func taskConflict(err error, heads []IntegratedHead, task string) error {
	var conflict *IntegrationConflictError
	if !errors.As(err, &conflict) {
		return err
	}
	result := &TaskConflictError{TaskID: task, Conflict: conflict, EarlierTaskIDs: []string{}}
	for _, head := range heads {
		if strings.EqualFold(head.Head, conflict.Right) {
			result.ConflictingTaskID = head.TaskID
			return result
		}
		result.EarlierTaskIDs = append(result.EarlierTaskIDs, head.TaskID)
	}
	return err
}

func normalizedHeads(heads []IntegratedHead, normalized []string) []IntegratedHead {
	result := make([]IntegratedHead, len(heads))
	for i, head := range heads {
		result[i] = IntegratedHead{TaskID: head.TaskID, AttemptID: head.AttemptID, Head: normalized[i]}
	}
	return result
}

// IntegrateRun builds the run head (proposal §4): after C10 and before the
// run-level integration evidence, holding the run's lock. It is refused
// (ErrRunNotIntegrating, nothing written) unless the run is running in
// integrating; it runs CheckBase, integrates every done task's accepted head
// in plan order on the base, writes the create-only refs/granja/integration
// (the same value again is accepted) and returns the head with the heads it
// integrated.
func (m *Manager) IntegrateRun(ctx context.Context, runID, projectID, baseBranch string) (Integrated, error) {
	if err := validateRunID(runID); err != nil {
		return Integrated{}, err
	}
	if err := m.requireRecords(); err != nil {
		return Integrated{}, err
	}
	unlock, err := m.locks.lock(ctx, runID)
	if err != nil {
		return Integrated{}, err
	}
	defer unlock()

	control, err := m.records.Load(ctx, runID)
	if err != nil {
		return Integrated{}, err
	}
	if control.Position != (implementation.RunPosition{State: implementation.RunStateRunning, Phase: implementation.RunPhaseIntegrating}) {
		return Integrated{}, fmt.Errorf("%w: it is %s/%s", ErrRunNotIntegrating, control.Position.State, control.Position.Phase)
	}
	if err := m.CheckBase(ctx, runID, projectID, baseBranch, control.BaseCommit); err != nil {
		return Integrated{}, err
	}
	accepted, err := m.records.AcceptedHeads(ctx, runID)
	if err != nil {
		return Integrated{}, err
	}
	heads := make([]IntegratedHead, len(accepted))
	for i, head := range accepted {
		heads[i] = IntegratedHead{TaskID: head.TaskID, AttemptID: head.AttemptID, Head: head.Head}
	}
	repo, err := m.requireRunRepository(runID)
	if err != nil {
		return Integrated{}, err
	}
	integrated, err := integrateHeads(ctx, m.git, repo, control.BaseCommit, heads, "")
	if err != nil {
		return Integrated{}, err
	}
	if err := m.createRef(ctx, repo, integrationRef, integrated.Head); err != nil {
		return Integrated{}, err
	}
	return integrated, nil
}

// IntegrateTask is the task-level integration check for C9's evidence
// (proposal §4): CheckBase, VerifyCandidate's checks of the attempt's imported
// candidate, and the integration of the accepted heads so far (without the
// task's own) and the candidate in plan order, which must be conflict-free (a
// conflict is a *TaskConflictError for the candidate's task). It returns that
// integration; it writes objects only, no ref, and takes no lock.
func (m *Manager) IntegrateTask(ctx context.Context, runID, attemptID, projectID, baseBranch string) (Integrated, error) {
	if err := m.validateAttempt(runID, attemptID); err != nil {
		return Integrated{}, err
	}
	control, err := m.records.Load(ctx, runID)
	if err != nil {
		return Integrated{}, err
	}
	if err := m.CheckBase(ctx, runID, projectID, baseBranch, control.BaseCommit); err != nil {
		return Integrated{}, err
	}
	facts, err := m.records.WorkspaceFacts(ctx, runID, attemptID)
	if err != nil {
		return Integrated{}, err
	}
	recorded, err := m.records.Workspace(ctx, runID, attemptID)
	if err != nil {
		return Integrated{}, err
	}
	candidate, err := m.verifyCandidate(ctx, facts, recorded)
	if err != nil {
		return Integrated{}, err
	}
	accepted, err := m.records.AcceptedHeads(ctx, runID)
	if err != nil {
		return Integrated{}, err
	}
	type positioned struct {
		position int
		head     IntegratedHead
	}
	entries := []positioned{{int(facts.Position), IntegratedHead{TaskID: facts.TaskID, AttemptID: attemptID, Head: candidate}}}
	var others []planHead
	for _, head := range accepted {
		if head.TaskID == facts.TaskID {
			continue
		}
		others = append(others, planHead{position: int(head.Position), head: head.Head})
		entries = append(entries, positioned{int(head.Position), IntegratedHead{TaskID: head.TaskID, AttemptID: head.AttemptID, Head: head.Head}})
	}
	slices.SortStableFunc(entries, func(a, b positioned) int { return cmp.Compare(a.position, b.position) })
	ordered := make([]IntegratedHead, len(entries))
	for i, entry := range entries {
		ordered[i] = entry.head
	}
	repo, err := m.requireRunRepository(runID)
	if err != nil {
		return Integrated{}, err
	}
	task := taskCandidate{base: control.BaseCommit, input: recorded.InputCommit, candidate: candidate, position: int(facts.Position)}
	integration, err := checkTaskIntegration(ctx, m.git, repo, task, others)
	if err != nil {
		return Integrated{}, taskConflict(err, ordered, facts.TaskID)
	}
	return Integrated{Head: integration.Head, Heads: normalizedHeads(ordered, integration.Heads)}, nil
}
