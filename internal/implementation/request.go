// Package implementation defines the client-neutral implementation request boundary.
package implementation

const APIVersion = "granja/v1"

type Request struct {
	APIVersion       string  `json:"api_version"`
	Target           Target  `json:"target"`
	Input            Input   `json:"input"`
	Plan             *Plan   `json:"plan,omitempty"`
	FactoryProfileID string  `json:"factory_profile_id,omitempty"`
	Limits           *Limits `json:"limits,omitempty"`
	Source           *Source `json:"source,omitempty"`
}

type Target struct {
	ProjectID          string `json:"project_id"`
	BaseBranch         string `json:"base_branch,omitempty"`
	ExpectedBaseCommit string `json:"expected_base_commit,omitempty"`
}

type Input struct {
	Kind    string `json:"kind"`
	Brief   *Brief `json:"brief,omitempty"`
	Format  string `json:"format,omitempty"`
	Content string `json:"content,omitempty"`
}

type Brief struct {
	Goal             string            `json:"goal"`
	Scope            []Binding         `json:"scope"`
	Constraints      []Binding         `json:"constraints"`
	Decisions        []Binding         `json:"decisions,omitempty"`
	Acceptance       []Scenario        `json:"acceptance"`
	Checks           []Check           `json:"checks,omitempty"`
	DelegatedChoices []DelegatedChoice `json:"delegated_choices,omitempty"`
	OpenQuestions    []Binding         `json:"open_questions,omitempty"`
}

type Binding struct {
	ID   string `json:"id"`
	Text string `json:"text"`
}

type Scenario struct {
	ID            string   `json:"id"`
	ScopeIDs      []string `json:"scope_ids"`
	DecisionIDs   []string `json:"decision_ids"`
	ConstraintIDs []string `json:"constraint_ids"`
	Given         string   `json:"given"`
	When          string   `json:"when"`
	Then          string   `json:"then"`
	Verification  string   `json:"verification"`
}

type Check struct {
	ID             string      `json:"id"`
	Command        string      `json:"command"`
	CWD            string      `json:"cwd"`
	Source         CheckSource `json:"source"`
	TimeoutSeconds int64       `json:"timeout_seconds"`
	AcceptanceIDs  []string    `json:"acceptance_ids"`
}

type CheckSource struct {
	Path           string `json:"path"`
	ProducerUnitID string `json:"producer_unit_id,omitempty"`
}

type DelegatedChoice struct {
	ID       string `json:"id"`
	Question string `json:"question"`
	Bounds   string `json:"bounds"`
}

type Plan struct {
	Units           []Unit `json:"units"`
	FinalAcceptance Gate   `json:"final_acceptance"`
}

type Gate struct {
	AcceptanceIDs []string `json:"acceptance_ids"`
	CheckIDs      []string `json:"check_ids"`
}

type Unit struct {
	ID            string   `json:"id"`
	Title         string   `json:"title"`
	ScopeIDs      []string `json:"scope_ids"`
	DependsOn     []string `json:"depends_on"`
	AcceptanceIDs []string `json:"acceptance_ids"`
	CheckIDs      []string `json:"check_ids"`
	LikelyFiles   []string `json:"likely_files"`
}

// Pointers distinguish omitted limits from explicit zero retry/repair allowances.
// Defaults and policy ceilings must be resolved by the authorized factory profile.
type Limits struct {
	MaxPlanningAttempts          *int64 `json:"max_planning_attempts,omitempty"`
	MaxTaskAttempts              *int64 `json:"max_task_attempts,omitempty"`
	MaxFinalRepairRounds         *int64 `json:"max_final_repair_rounds,omitempty"`
	MaxEvaluationRetries         *int64 `json:"max_evaluation_retries,omitempty"`
	ImplementationTimeoutSeconds *int64 `json:"implementation_timeout_seconds,omitempty"`
	EvaluationTimeoutSeconds     *int64 `json:"evaluation_timeout_seconds,omitempty"`
	RunTimeoutSeconds            *int64 `json:"run_timeout_seconds,omitempty"`
	ModelCostUSDCents            *int64 `json:"model_cost_usd_cents,omitempty"`
	CITimeoutSeconds             *int64 `json:"ci_timeout_seconds,omitempty"`
}

type Source struct {
	System    string `json:"system"`
	Reference string `json:"reference"`
	Revision  string `json:"revision,omitempty"`
}

type ValidationError struct {
	Code    string `json:"code"`
	Path    string `json:"path"`
	Message string `json:"message"`
}

func (e *ValidationError) Error() string {
	return e.Code + " at " + e.Path + ": " + e.Message
}

func invalid(code, path, message string) error {
	return &ValidationError{Code: code, Path: path, Message: message}
}
