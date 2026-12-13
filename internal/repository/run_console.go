package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"granja/internal/implementation"
)

// RunConsole is the operator console's read model (factory-console plan CD3,
// CD4): what a run is doing, from recorded facts only. Every public read runs in
// one read-only transaction that is always rolled back, so it writes nothing.
// Meanings come from the pure functions in internal/implementation
// (SummarizeUsage, EffectiveEvidence), never from a second interpretation here.
// A run that does not exist is ErrRunNotFound, the single not-found error.
type RunConsole struct {
	db *sql.DB
}

func NewRunConsole(db *sql.DB) (*RunConsole, error) {
	if db == nil {
		return nil, errors.New("run console requires a database")
	}
	return &RunConsole{db: db}, nil
}

// ConsoleRunDetail is one run as the console shows it. Field names follow the
// request contract §7 where it defines the field. Fields §7 defines as nullable
// are nil when not yet recorded; fields Granja never records (a task's
// wait_reason, repair-round use) have no field at all and read "not recorded
// yet". Summary and Money.Summary are computed from the other fields only.
type ConsoleRunDetail struct {
	RunID         string
	RequestDigest string
	Version       int64
	AcceptedAt    string // RFC 3339, as stored.
	UpdatedAt     string // RFC 3339, as stored.
	DeadlineAt    string // RFC 3339, as stored.
	State         implementation.RunState
	Phase         implementation.RunPhase
	Stop          *ConsoleStop // nil while queued, running or succeeded.
	Summary       string
	Target        ConsoleTarget
	Factory       ConsoleFactory
	Limits        implementation.ResolvedLimits
	Usage         ConsoleUsage
	Money         ConsoleMoney
	Allowances    RunAllowances
	Tasks         []ConsoleTask
	Timeline      []ConsoleTransition // In version order.
	Delivery      *ConsoleDelivery    // nil: no reviewed PR recorded. Not §7's delivery: see ConsoleDelivery.
	Requirements  ConsoleRequirements
	Evidence      []ConsoleEvidence   // In recorded order.
	Invocations   []ConsoleInvocation // In begin order.
	StopCause     *ConsoleStopCause   // Set only for a run stopped blocked/unsafe_recovery.
}

// ConsoleStop is the run's stop record. Phase is the phase the run stopped in
// (the stored phase is done); TaskID and AttemptID are nil when the stop names none.
type ConsoleStop struct {
	Code      implementation.StopCode
	Message   string
	Phase     implementation.RunPhase
	TaskID    *string
	AttemptID *string
}

// ConsoleTarget is what the run works on. BaseBranch is nil when the request
// names none; BaseCommit and CandidateHead are nil until preparation and run
// integration record them.
type ConsoleTarget struct {
	ProjectID     string
	BaseBranch    *string
	BaseCommit    *string
	CandidateHead *string
}

// ConsoleFactory is the factory profile and the revision pinned at admission.
type ConsoleFactory struct {
	ProfileID string
	Revision  string
}

// ConsoleUsage is the run's usage as SummarizeUsage derives it from the ledger.
// ElapsedSeconds is whole seconds from accepted_at to updated_at as stored, with
// no clock read. ModelCostUSDCents is nil whenever accounting is unknown.
type ConsoleUsage struct {
	ElapsedSeconds            int64
	ModelCostUSDCents         *int64
	ReservedModelCostUSDCents int64
	Accounting                implementation.UsageAccounting
}

// Remaining is not computed for these reasons.
const (
	RemainingNotComputedAccountingUnknown = "usage accounting is unknown"
	RemainingNotComputedBoundViolated     = "bound violated: a settlement exceeded its reservation"
)

// ConsoleMoney is what the console says about money beyond the usage facts.
// RemainingUSDCents is limit − observed − reserved, set only when accounting is
// known and no bound is violated; otherwise RemainingNotComputed says why.
type ConsoleMoney struct {
	BoundViolated        bool
	RemainingUSDCents    *int64
	RemainingNotComputed string
	Summary              string
}

// ConsoleTask is one task with its attempts. Attempt is the latest attempt's
// ordinal (0 before the first) and MaxAttempts the run's stored allowance.
type ConsoleTask struct {
	ID          string
	Title       string
	DependsOn   []string
	State       implementation.TaskState
	Attempt     int64
	MaxAttempts int64
	Attempts    []ConsoleAttempt // In ordinal order.
}

// ConsoleAttempt is one attempt as stored. CandidateCommit, EndCause and
// EndedVersion are nil until recorded.
type ConsoleAttempt struct {
	ID              string
	Role            string
	Ordinal         int64
	State           implementation.AttemptState
	CandidateCommit *string
	EndCause        *string
	StartedVersion  int64
	EndedVersion    *int64
}

// ConsoleTransition is one transition record. TaskID and AttemptID are nil when
// the record names none.
type ConsoleTransition struct {
	Version     int64
	Command     string
	Event       string
	From, To    implementation.RunPosition
	TaskID      *string
	AttemptID   *string
	EvidenceIDs []string
	At          string // RFC 3339, as stored.
}

// ConsoleDelivery is the reviewed pull request: the effective pull_request
// evidence for the run's base and candidate head, when it passed (success's S7
// reading). PRURL and HandedOffAt are its detail members as recorded, nil when
// missing. CI is the effective ci evidence for the same base and head, nil when
// none is recorded. Unlike contract §7's delivery, which is null unless the run
// succeeded, this is the recorded pull_request (and CI) evidence from
// publishing_pr on, before C14 accepts it, so TASK-015 must not reuse it
// unchanged as the public delivery field.
type ConsoleDelivery struct {
	EvidenceID  string
	PRURL       *string
	BaseCommit  string
	HeadCommit  string
	HandedOffAt *string
	CI          *ConsoleCIResult
}

// ConsoleCIResult is the CI evidence's result and its required_ci member as recorded.
type ConsoleCIResult struct {
	EvidenceID string
	Result     implementation.EvidenceResult
	RequiredCI string
}

// RunDetail reads one run in one read-only transaction.
func (c *RunConsole) RunDetail(ctx context.Context, runID string) (*ConsoleRunDetail, error) {
	tx, err := c.beginRead(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	return readRunDetail(ctx, tx, runID)
}

// beginRead starts a console read: a read-only transaction the caller always
// rolls back.
func (c *RunConsole) beginRead(ctx context.Context) (*sql.Tx, error) {
	tx, err := c.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, fmt.Errorf("begin console read: %w", err)
	}
	return tx, nil
}

// readRunDetail assembles one run's detail inside a console read.
func readRunDetail(ctx context.Context, tx *sql.Tx, runID string) (*ConsoleRunDetail, error) {
	control, _, err := loadRunControl(ctx, tx, runID)
	if err != nil {
		return nil, err
	}
	detail, err := consoleRunRecord(ctx, tx, *control)
	if err != nil {
		return nil, err
	}
	if detail.Tasks, err = consoleTasks(ctx, tx, runID, detail.Limits.MaxTaskAttempts); err != nil {
		return nil, err
	}
	if detail.Timeline, err = consoleTimeline(ctx, tx, runID); err != nil {
		return nil, err
	}
	if detail.Usage, detail.Money, err = consoleUsage(ctx, tx, *detail); err != nil {
		return nil, err
	}
	allowances, err := readAllowances(ctx, tx, runID, detail.Limits)
	if err != nil {
		return nil, err
	}
	detail.Allowances = *allowances
	if detail.Delivery, err = consoleDelivery(ctx, tx, *control); err != nil {
		return nil, err
	}
	if detail.Requirements, detail.Evidence, err = consoleEvidence(ctx, tx, *control); err != nil {
		return nil, err
	}
	if detail.Invocations, err = consoleInvocations(ctx, tx, runID); err != nil {
		return nil, err
	}
	if detail.StopCause, err = consoleStopCause(ctx, tx, *control); err != nil {
		return nil, err
	}
	detail.Requirements.Heading = requirementsHeading(detail.Requirements, detail.Target.CandidateHead)
	detail.Summary = runSummary(*detail)
	detail.Money.Summary = moneySummary(detail.Usage, detail.Money, detail.Limits.ModelCostUSDCents)
	return detail, nil
}

// consoleRunRecord reads the control snapshot's header and, from the admission
// record, the run's identity, factory profile and limits.
func consoleRunRecord(ctx context.Context, tx *sql.Tx, control RunControl) (*ConsoleRunDetail, error) {
	detail := &ConsoleRunDetail{
		RunID: control.RunID, Version: control.Version, State: control.Position.State, Phase: control.Position.Phase,
		Target: ConsoleTarget{BaseCommit: optionalText(control.BaseCommit), CandidateHead: optionalText(control.CandidateHead)},
	}
	if control.Stop != nil {
		stop := consoleStop(*control.Stop)
		detail.Stop = &stop
	}
	var stored, policy, limits []byte
	if err := tx.QueryRowContext(ctx, `SELECT c.updated_at, r.request_digest, r.accepted_at, r.deadline, r.request, r.policy, r.limits
		FROM implementation_run_control c JOIN implementation_runs r ON r.id = c.run_id WHERE c.run_id = ?`, control.RunID).
		Scan(&detail.UpdatedAt, &detail.RequestDigest, &detail.AcceptedAt, &detail.DeadlineAt, &stored, &policy, &limits); err != nil {
		return nil, fmt.Errorf("read run record: %w", err)
	}
	var profile AdmissionPolicy
	if err := json.Unmarshal(policy, &profile); err != nil {
		return nil, fmt.Errorf("decode retained policy: %w", err)
	}
	detail.Factory = ConsoleFactory{ProfileID: profile.ProfileID, Revision: profile.Revision}
	if err := json.Unmarshal(limits, &detail.Limits); err != nil {
		return nil, fmt.Errorf("decode retained limits: %w", err)
	}
	request, err := implementation.DecodeRequest(stored)
	if err != nil {
		return nil, fmt.Errorf("decode retained request: %w", err)
	}
	detail.Target.ProjectID, detail.Target.BaseBranch = request.Target.ProjectID, optionalText(request.Target.BaseBranch)
	return detail, nil
}

func consoleStop(stop RunStopRecord) ConsoleStop {
	return ConsoleStop{Code: stop.Code, Message: stop.Message, Phase: stop.Phase,
		TaskID: optionalText(stop.TaskID), AttemptID: optionalText(stop.AttemptID)}
}

// consoleUsage is the run's usage and money facts from its ledger through
// SummarizeUsage, as Usage reads them: a terminal run's outstanding reservation
// is unknown. The money summary is left to the caller.
func consoleUsage(ctx context.Context, tx *sql.Tx, d ConsoleRunDetail) (ConsoleUsage, ConsoleMoney, error) {
	ledger, err := loadSpendLedger(ctx, tx, d.RunID)
	if err != nil {
		return ConsoleUsage{}, ConsoleMoney{}, err
	}
	terminal := d.State != implementation.RunStateQueued && d.State != implementation.RunStateRunning
	facts, err := implementation.SummarizeUsage(ledger, terminal)
	if err != nil {
		return ConsoleUsage{}, ConsoleMoney{}, err
	}
	elapsed, err := elapsedSeconds(d.AcceptedAt, d.UpdatedAt)
	if err != nil {
		return ConsoleUsage{}, ConsoleMoney{}, err
	}
	usage := ConsoleUsage{ElapsedSeconds: elapsed, ModelCostUSDCents: facts.ModelCostCents,
		ReservedModelCostUSDCents: facts.ReservedCents, Accounting: facts.Accounting}
	money := ConsoleMoney{BoundViolated: facts.BoundViolated}
	money.RemainingUSDCents, money.RemainingNotComputed = remainingSpend(facts, d.Limits.ModelCostUSDCents)
	return usage, money, nil
}

// elapsedSeconds is whole seconds from accepted_at to updated_at, both as stored.
func elapsedSeconds(acceptedAt, updatedAt string) (int64, error) {
	accepted, err := time.Parse(time.RFC3339Nano, acceptedAt)
	if err != nil {
		return 0, fmt.Errorf("decode retained accepted_at: %w", err)
	}
	updated, err := time.Parse(time.RFC3339Nano, updatedAt)
	if err != nil {
		return 0, fmt.Errorf("decode retained updated_at: %w", err)
	}
	return int64(updated.Sub(accepted) / time.Second), nil
}

// consoleTasks reads the run's tasks in plan order with their attempts.
func consoleTasks(ctx context.Context, tx *sql.Tx, runID string, maxAttempts int64) ([]ConsoleTask, error) {
	attempts, err := consoleAttempts(ctx, tx, runID)
	if err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT task_id, title, depends_on, state FROM implementation_tasks
		WHERE run_id = ? ORDER BY position`, runID)
	if err != nil {
		return nil, fmt.Errorf("read run tasks: %w", err)
	}
	defer rows.Close()
	var tasks []ConsoleTask
	for rows.Next() {
		task := ConsoleTask{MaxAttempts: maxAttempts}
		var dependsOn []byte
		if err := rows.Scan(&task.ID, &task.Title, &dependsOn, &task.State); err != nil {
			return nil, fmt.Errorf("read run tasks: %w", err)
		}
		if err := json.Unmarshal(dependsOn, &task.DependsOn); err != nil {
			return nil, fmt.Errorf("decode task %s: %w", task.ID, err)
		}
		task.Attempts = attempts[task.ID]
		for _, attempt := range task.Attempts {
			task.Attempt = max(task.Attempt, attempt.Ordinal)
		}
		tasks = append(tasks, task)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read run tasks: %w", err)
	}
	return tasks, nil
}

// consoleAttempts reads the run's attempts by task, in ordinal order.
func consoleAttempts(ctx context.Context, tx *sql.Tx, runID string) (map[string][]ConsoleAttempt, error) {
	rows, err := tx.QueryContext(ctx, `SELECT id, task_id, role, ordinal, state, candidate_commit, end_cause,
		started_version, ended_version FROM implementation_attempts WHERE run_id = ? ORDER BY task_id, ordinal`, runID)
	if err != nil {
		return nil, fmt.Errorf("read run attempts: %w", err)
	}
	defer rows.Close()
	attempts := make(map[string][]ConsoleAttempt)
	for rows.Next() {
		var attempt ConsoleAttempt
		var taskID string
		var candidate, cause sql.NullString
		var ended sql.NullInt64
		if err := rows.Scan(&attempt.ID, &taskID, &attempt.Role, &attempt.Ordinal, &attempt.State, &candidate, &cause,
			&attempt.StartedVersion, &ended); err != nil {
			return nil, fmt.Errorf("read run attempts: %w", err)
		}
		attempt.CandidateCommit, attempt.EndCause = optionalText(candidate.String), optionalText(cause.String)
		if ended.Valid {
			attempt.EndedVersion = &ended.Int64
		}
		attempts[taskID] = append(attempts[taskID], attempt)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read run attempts: %w", err)
	}
	return attempts, nil
}

// consoleTimeline reads the run's transition records in version order.
func consoleTimeline(ctx context.Context, tx *sql.Tx, runID string) ([]ConsoleTransition, error) {
	rows, err := tx.QueryContext(ctx, `SELECT version, command, event, from_state, from_phase, to_state, to_phase,
		task_id, attempt_id, evidence_ids, at FROM implementation_transitions WHERE run_id = ? ORDER BY version`, runID)
	if err != nil {
		return nil, fmt.Errorf("read run transitions: %w", err)
	}
	defer rows.Close()
	var timeline []ConsoleTransition
	for rows.Next() {
		var transition ConsoleTransition
		var taskID, attemptID sql.NullString
		var evidenceIDs []byte
		if err := rows.Scan(&transition.Version, &transition.Command, &transition.Event, &transition.From.State,
			&transition.From.Phase, &transition.To.State, &transition.To.Phase, &taskID, &attemptID, &evidenceIDs,
			&transition.At); err != nil {
			return nil, fmt.Errorf("read run transitions: %w", err)
		}
		transition.TaskID, transition.AttemptID = optionalText(taskID.String), optionalText(attemptID.String)
		if err := json.Unmarshal(evidenceIDs, &transition.EvidenceIDs); err != nil {
			return nil, fmt.Errorf("decode transition %d evidence: %w", transition.Version, err)
		}
		timeline = append(timeline, transition)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read run transitions: %w", err)
	}
	return timeline, nil
}

// consoleDelivery reads the reviewed pull request and CI result for the run's
// base and candidate head, chosen by EffectiveEvidence.
func consoleDelivery(ctx context.Context, tx *sql.Tx, control RunControl) (*ConsoleDelivery, error) {
	if control.BaseCommit == "" || control.CandidateHead == "" {
		return nil, nil
	}
	rows, err := runEvidenceFacts(ctx, tx, control.RunID)
	if err != nil {
		return nil, err
	}
	key := implementation.EvidenceKey{BaseCommit: control.BaseCommit, CandidateHead: control.CandidateHead}
	key.Purpose = implementation.EvidencePurposePullRequest
	pullRequest, found := implementation.EffectiveEvidence(rows, control.RunID, key)
	if !found || pullRequest.Result != implementation.EvidenceResultPass {
		return nil, nil
	}
	delivery := &ConsoleDelivery{BaseCommit: pullRequest.BaseCommit, HeadCommit: pullRequest.CandidateHead}
	prURL, _ := implementation.EvidenceDetailString(pullRequest.Detail, "pr_url")
	handedOffAt, _ := implementation.EvidenceDetailString(pullRequest.Detail, "handed_off_at")
	delivery.PRURL, delivery.HandedOffAt = optionalText(prURL), optionalText(handedOffAt)
	if delivery.EvidenceID, err = evidenceIDAt(ctx, tx, control.RunID, pullRequest.RecordedVersion); err != nil {
		return nil, err
	}
	key.Purpose = implementation.EvidencePurposeCI
	if ci, found := implementation.EffectiveEvidence(rows, control.RunID, key); found {
		delivery.CI = &ConsoleCIResult{Result: ci.Result}
		delivery.CI.RequiredCI, _ = implementation.EvidenceDetailString(ci.Detail, "required_ci")
		if delivery.CI.EvidenceID, err = evidenceIDAt(ctx, tx, control.RunID, ci.RecordedVersion); err != nil {
			return nil, err
		}
	}
	return delivery, nil
}

// evidenceIDAt is the ID of the run's evidence row recorded at a version (one
// row per commit: UNIQUE (run_id, recorded_version)).
func evidenceIDAt(ctx context.Context, tx *sql.Tx, runID string, version int64) (string, error) {
	var id string
	if err := tx.QueryRowContext(ctx, `SELECT id FROM implementation_evidence WHERE run_id = ? AND recorded_version = ?`,
		runID, version).Scan(&id); err != nil {
		return "", fmt.Errorf("read evidence ID: %w", err)
	}
	return id, nil
}

func optionalText(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}
