package implementation

// ResolvedLimits is a complete value snapshot, independent of request pointers.
// It supplies no built-in defaults: the authorized factory policy owns them.
type ResolvedLimits struct {
	MaxPlanningAttempts          int64 `json:"max_planning_attempts"`
	MaxTaskAttempts              int64 `json:"max_task_attempts"`
	MaxFinalRepairRounds         int64 `json:"max_final_repair_rounds"`
	MaxEvaluationRetries         int64 `json:"max_evaluation_retries"`
	ImplementationTimeoutSeconds int64 `json:"implementation_timeout_seconds"`
	EvaluationTimeoutSeconds     int64 `json:"evaluation_timeout_seconds"`
	RunTimeoutSeconds            int64 `json:"run_timeout_seconds"`
	ModelCostUSDCents            int64 `json:"model_cost_usd_cents"`
	CITimeoutSeconds             int64 `json:"ci_timeout_seconds"`
}

// LimitPolicyError is a factory configuration failure, not invalid caller input.
// Admission must not translate it into a caller-validation response.
type LimitPolicyError struct {
	Path    string
	Message string
}

func (e *LimitPolicyError) Error() string {
	return "invalid factory limit policy at " + e.Path + ": " + e.Message
}

// ResolveRequestLimits resolves budgets for an already decoded request and checks
// supplied command deadlines against the resolved evaluator limit. It does not
// authorize/select a profile, admit a run, reserve cost or enforce live deadlines.
// The caller must supply the defaults and ceilings from the same pinned policy.
func ResolveRequestLimits(request Request, defaults, ceilings ResolvedLimits) (ResolvedLimits, error) {
	requested := request.Limits
	if requested == nil {
		requested = &Limits{}
	}
	var resolved ResolvedLimits
	fields := []struct {
		name        string
		requested   *int64
		fallback    int64
		ceiling     int64
		output      *int64
		zeroAllowed bool
	}{
		{"max_planning_attempts", requested.MaxPlanningAttempts, defaults.MaxPlanningAttempts, ceilings.MaxPlanningAttempts, &resolved.MaxPlanningAttempts, false},
		{"max_task_attempts", requested.MaxTaskAttempts, defaults.MaxTaskAttempts, ceilings.MaxTaskAttempts, &resolved.MaxTaskAttempts, false},
		{"max_final_repair_rounds", requested.MaxFinalRepairRounds, defaults.MaxFinalRepairRounds, ceilings.MaxFinalRepairRounds, &resolved.MaxFinalRepairRounds, true},
		{"max_evaluation_retries", requested.MaxEvaluationRetries, defaults.MaxEvaluationRetries, ceilings.MaxEvaluationRetries, &resolved.MaxEvaluationRetries, true},
		{"implementation_timeout_seconds", requested.ImplementationTimeoutSeconds, defaults.ImplementationTimeoutSeconds, ceilings.ImplementationTimeoutSeconds, &resolved.ImplementationTimeoutSeconds, false},
		{"evaluation_timeout_seconds", requested.EvaluationTimeoutSeconds, defaults.EvaluationTimeoutSeconds, ceilings.EvaluationTimeoutSeconds, &resolved.EvaluationTimeoutSeconds, false},
		{"run_timeout_seconds", requested.RunTimeoutSeconds, defaults.RunTimeoutSeconds, ceilings.RunTimeoutSeconds, &resolved.RunTimeoutSeconds, false},
		{"model_cost_usd_cents", requested.ModelCostUSDCents, defaults.ModelCostUSDCents, ceilings.ModelCostUSDCents, &resolved.ModelCostUSDCents, false},
		{"ci_timeout_seconds", requested.CITimeoutSeconds, defaults.CITimeoutSeconds, ceilings.CITimeoutSeconds, &resolved.CITimeoutSeconds, false},
	}

	// Validate the whole policy first. An override cannot conceal a broken default
	// or ceiling, even when that default would not be used by this request.
	for _, field := range fields {
		if !validLimitValue(field.fallback, field.zeroAllowed) {
			return ResolvedLimits{}, &LimitPolicyError{Path: "/defaults/" + field.name, Message: "default is outside its permitted numeric range"}
		}
		if !validLimitValue(field.ceiling, field.zeroAllowed) {
			return ResolvedLimits{}, &LimitPolicyError{Path: "/ceilings/" + field.name, Message: "ceiling is outside its permitted numeric range"}
		}
		if field.fallback > field.ceiling {
			return ResolvedLimits{}, &LimitPolicyError{Path: "/defaults/" + field.name, Message: "default exceeds ceiling"}
		}
	}

	for _, field := range fields {
		value := field.fallback
		if field.requested != nil {
			value = *field.requested
			if !validLimitValue(value, field.zeroAllowed) {
				return ResolvedLimits{}, invalid("invalid_request", "/limits/"+field.name, "limit is outside its permitted numeric range")
			}
			if value > field.ceiling {
				return ResolvedLimits{}, invalid("limit_exceeds_policy", "/limits/"+field.name, "requested limit exceeds factory ceiling")
			}
		}
		*field.output = value
	}

	if request.Input.Brief != nil {
		for index, check := range request.Input.Brief.Checks {
			if check.TimeoutSeconds <= 0 || check.TimeoutSeconds > resolved.EvaluationTimeoutSeconds {
				return ResolvedLimits{}, invalid("invalid_request", at("/input/brief/checks", index)+"/timeout_seconds", "check deadline must fit the evaluator deadline")
			}
		}
	}
	return resolved, nil
}

func validLimitValue(value int64, zeroAllowed bool) bool {
	return value <= 9007199254740991 && (value > 0 || (value == 0 && zeroAllowed))
}
