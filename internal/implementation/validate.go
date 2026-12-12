package implementation

import (
	"encoding/hex"
	"path"
	"strconv"
	"strings"
)

func validateRequest(request *Request) error {
	if request.APIVersion != APIVersion {
		return invalid("unsupported_version", "/api_version", "unsupported API version")
	}
	if commit := request.Target.ExpectedBaseCommit; commit != "" {
		if _, ok := NormalizeObjectID(commit); !ok {
			return invalid("invalid_request", "/target/expected_base_commit", "expected a full Git commit object ID")
		}
	}
	if err := validateLimits(request.Limits); err != nil {
		return err
	}
	switch request.Input.Kind {
	case "document":
		if request.Input.Brief != nil || request.Plan != nil {
			return invalid("invalid_request", "/input", "document input cannot contain a structured brief or plan")
		}
		if request.Input.Format != "text" && request.Input.Format != "markdown" {
			return invalid("invalid_request", "/input/format", "expected text or markdown")
		}
		if request.Input.Content == "" {
			return invalid("invalid_request", "/input/content", "document content is required")
		}
		return nil
	case "brief":
		if request.Input.Brief == nil || request.Input.Format != "" || request.Input.Content != "" {
			return invalid("invalid_request", "/input", "brief input requires only kind and brief")
		}
	default:
		return invalid("unsupported_input", "/input/kind", "unsupported input kind")
	}
	return validateBrief(request)
}

// NormalizeObjectID accepts a full Git object ID (40 hex digits for SHA-1, 64 for
// SHA-256) in either case and returns it in lowercase.
func NormalizeObjectID(value string) (string, bool) {
	if _, err := hex.DecodeString(value); err != nil || (len(value) != 40 && len(value) != 64) {
		return "", false
	}
	return strings.ToLower(value), true
}

func validateLimits(limits *Limits) error {
	if limits == nil {
		return nil
	}
	for _, limit := range []struct {
		name        string
		value       *int64
		zeroAllowed bool
	}{
		{"max_planning_attempts", limits.MaxPlanningAttempts, false},
		{"max_task_attempts", limits.MaxTaskAttempts, false},
		{"max_final_repair_rounds", limits.MaxFinalRepairRounds, true},
		{"max_evaluation_retries", limits.MaxEvaluationRetries, true},
		{"implementation_timeout_seconds", limits.ImplementationTimeoutSeconds, false},
		{"evaluation_timeout_seconds", limits.EvaluationTimeoutSeconds, false},
		{"run_timeout_seconds", limits.RunTimeoutSeconds, false},
		{"model_cost_usd_cents", limits.ModelCostUSDCents, false},
		{"ci_timeout_seconds", limits.CITimeoutSeconds, false},
	} {
		if limit.value != nil && (*limit.value < 0 || (*limit.value == 0 && !limit.zeroAllowed)) {
			return invalid("invalid_request", "/limits/"+limit.name, "limit is outside its permitted numeric range")
		}
	}
	return nil
}

func validateBrief(request *Request) error {
	brief := request.Input.Brief
	const root = "/input/brief"
	if len(brief.Scope) == 0 {
		return invalid("invalid_request", root+"/scope", "scope must not be empty")
	}
	if len(brief.Acceptance) == 0 {
		return invalid("invalid_request", root+"/acceptance", "acceptance must not be empty")
	}
	scope, err := bindingIDs(brief.Scope, root+"/scope")
	if err != nil {
		return err
	}
	decisions, err := bindingIDs(brief.Decisions, root+"/decisions")
	if err != nil {
		return err
	}
	constraints, err := bindingIDs(brief.Constraints, root+"/constraints")
	if err != nil {
		return err
	}
	if _, err := bindingIDs(brief.OpenQuestions, root+"/open_questions"); err != nil {
		return err
	}
	choiceIDs := make(map[string]bool)
	for index, choice := range brief.DelegatedChoices {
		if err := addID(choiceIDs, choice.ID, at(root+"/delegated_choices", index)+"/id", "invalid_request"); err != nil {
			return err
		}
	}

	acceptance := make(map[string]bool)
	usedScope, usedDecisions, usedConstraints := make(map[string]bool), make(map[string]bool), make(map[string]bool)
	for index, scenario := range brief.Acceptance {
		where := at(root+"/acceptance", index)
		if err := addID(acceptance, scenario.ID, where+"/id", "invalid_request"); err != nil {
			return err
		}
		if len(scenario.ScopeIDs)+len(scenario.DecisionIDs)+len(scenario.ConstraintIDs) == 0 {
			return invalid("invalid_request", where, "scenario must reference a binding item")
		}
		for _, group := range []struct {
			name        string
			values      []string
			known, used map[string]bool
		}{
			{"scope_ids", scenario.ScopeIDs, scope, usedScope},
			{"decision_ids", scenario.DecisionIDs, decisions, usedDecisions},
			{"constraint_ids", scenario.ConstraintIDs, constraints, usedConstraints},
		} {
			if err := references(group.values, group.known, where+"/"+group.name, "invalid_request"); err != nil {
				return err
			}
			for _, id := range group.values {
				group.used[id] = true
			}
		}
		switch scenario.Verification {
		case "api", "cli", "browser", "native", "inspection":
		default:
			return invalid("invalid_request", where+"/verification", "unsupported verification mode")
		}
	}
	for _, group := range []struct {
		name     string
		bindings []Binding
		used     map[string]bool
	}{
		{"scope", brief.Scope, usedScope},
		{"decisions", brief.Decisions, usedDecisions},
		{"constraints", brief.Constraints, usedConstraints},
	} {
		for index, binding := range group.bindings {
			if !group.used[binding.ID] {
				return invalid("invalid_request", at(root+"/"+group.name, index), "binding item has no acceptance coverage")
			}
		}
	}
	checks := make(map[string]bool)
	for index, check := range brief.Checks {
		where := at(root+"/checks", index)
		if err := addID(checks, check.ID, where+"/id", "invalid_request"); err != nil {
			return err
		}
		if len(check.AcceptanceIDs) == 0 {
			return invalid("invalid_request", where+"/acceptance_ids", "check must reference acceptance scenarios")
		}
		if err := references(check.AcceptanceIDs, acceptance, where+"/acceptance_ids", "invalid_request"); err != nil {
			return err
		}
		for _, field := range []struct{ name, value string }{{"cwd", check.CWD}, {"source/path", check.Source.Path}} {
			if !projectRelative(field.value) {
				return invalid("invalid_request", where+"/"+field.name, "expected a project-relative path")
			}
		}
		if check.TimeoutSeconds <= 0 || (request.Limits != nil && request.Limits.EvaluationTimeoutSeconds != nil && check.TimeoutSeconds > *request.Limits.EvaluationTimeoutSeconds) {
			return invalid("invalid_request", where+"/timeout_seconds", "check deadline must fit the evaluator deadline")
		}
		if check.Source.ProducerUnitID != "" && request.Plan == nil {
			return invalid("invalid_plan", where+"/source/producer_unit_id", "a producer reference requires a supplied plan")
		}
	}
	if request.Plan != nil {
		return validatePlan(request.Plan, brief.Checks, scope, acceptance, checks)
	}
	return nil
}

func bindingIDs(bindings []Binding, where string) (map[string]bool, error) {
	ids := make(map[string]bool, len(bindings))
	for index, binding := range bindings {
		if err := addID(ids, binding.ID, at(where, index)+"/id", "invalid_request"); err != nil {
			return nil, err
		}
	}
	return ids, nil
}

func addID(ids map[string]bool, id, where, code string) error {
	if ids[id] {
		return invalid(code, where, "duplicate ID")
	}
	ids[id] = true
	return nil
}

func references(values []string, allowed map[string]bool, where, code string) error {
	seen := make(map[string]bool, len(values))
	for index, id := range values {
		if seen[id] {
			return invalid(code, at(where, index), "duplicate reference")
		}
		if !allowed[id] {
			return invalid(code, at(where, index), "unknown reference")
		}
		seen[id] = true
	}
	return nil
}

func at(parent string, index int) string { return parent + "/" + strconv.Itoa(index) }

// ProjectRelative reports whether value passes admission's project-relative
// path rule. TASK-008 check-source pinning applies it before its stricter
// canonical-form rule.
func ProjectRelative(value string) bool { return projectRelative(value) }

func projectRelative(value string) bool {
	// Check both separators independent of the server OS. Actual source existence,
	// symlink containment and execution authority must be checked in the workspace.
	value = strings.ReplaceAll(value, `\`, "/")
	clean := path.Clean(value)
	return !strings.ContainsRune(value, 0) && !path.IsAbs(value) && !(len(value) > 1 && value[1] == ':') && clean != ".." && !strings.HasPrefix(clean, "../")
}
