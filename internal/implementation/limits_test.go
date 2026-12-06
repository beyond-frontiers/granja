package implementation_test

import (
	"encoding/json"
	"errors"
	"math"
	"sync"
	"testing"

	"granja/internal/implementation"
)

// Deliberately different from the product proposal: policy is supplied by the
// factory, not installed as global defaults by the resolver.
func factoryLimits() (implementation.ResolvedLimits, implementation.ResolvedLimits) {
	defaults := implementation.ResolvedLimits{
		MaxPlanningAttempts: 1, MaxTaskAttempts: 2, MaxFinalRepairRounds: 1, MaxEvaluationRetries: 1,
		ImplementationTimeoutSeconds: 120, EvaluationTimeoutSeconds: 90,
		RunTimeoutSeconds: 1000, ModelCostUSDCents: 700, CITimeoutSeconds: 100,
	}
	ceilings := implementation.ResolvedLimits{
		MaxPlanningAttempts: 3, MaxTaskAttempts: 5, MaxFinalRepairRounds: 2, MaxEvaluationRetries: 2,
		ImplementationTimeoutSeconds: 300, EvaluationTimeoutSeconds: 180,
		RunTimeoutSeconds: 2000, ModelCostUSDCents: 1500, CITimeoutSeconds: 200,
	}
	return defaults, ceilings
}

func TestResolveRequestLimitsInheritsFactoryDefaults(t *testing.T) {
	defaults, ceilings := factoryLimits()
	for name, body := range map[string]string{"brief": briefJSON, "document": documentJSON} {
		t.Run(name, func(t *testing.T) {
			request, err := implementation.DecodeRequest([]byte(body))
			if err != nil {
				t.Fatal(err)
			}
			resolved, err := implementation.ResolveRequestLimits(*request, defaults, ceilings)
			if err != nil {
				t.Fatal(err)
			}
			if resolved != defaults {
				t.Fatalf("wanted factory defaults %+v, got %+v", defaults, resolved)
			}
			if request.Limits != nil {
				t.Fatal("resolver rewrote omitted caller limits")
			}
		})
	}
}

func TestResolveRequestLimitsOverridesEveryField(t *testing.T) {
	defaults, ceilings := factoryLimits()
	ceilingJSON, err := json.Marshal(ceilings)
	if err != nil {
		t.Fatal(err)
	}
	var maximums map[string]int64
	if err := json.Unmarshal(ceilingJSON, &maximums); err != nil {
		t.Fatal(err)
	}
	for field, maximum := range maximums {
		t.Run(field, func(t *testing.T) {
			request, err := implementation.DecodeRequest(payload(t, func(r map[string]any) {
				r["limits"] = map[string]any{field: maximum}
			}))
			if err != nil {
				t.Fatal(err)
			}
			resolved, err := implementation.ResolveRequestLimits(*request, defaults, ceilings)
			if err != nil {
				t.Fatal(err)
			}
			actualJSON, err := json.Marshal(resolved)
			if err != nil {
				t.Fatal(err)
			}
			var actual map[string]int64
			if err := json.Unmarshal(actualJSON, &actual); err != nil {
				t.Fatal(err)
			}
			defaultJSON, _ := json.Marshal(defaults)
			var expected map[string]int64
			if err := json.Unmarshal(defaultJSON, &expected); err != nil {
				t.Fatal(err)
			}
			expected[field] = maximum
			for key, value := range expected {
				if actual[key] != value {
					t.Fatalf("%s: wanted %d, got %d", key, value, actual[key])
				}
			}
			if len(actual) != 9 {
				t.Fatalf("resolved limits must contain all nine wire fields: %s", actualJSON)
			}
		})
		t.Run(field+" exceeds ceiling", func(t *testing.T) {
			request, err := implementation.DecodeRequest(payload(t, func(r map[string]any) {
				r["limits"] = map[string]any{field: maximum + 1}
			}))
			if err != nil {
				t.Fatal(err)
			}
			resolved, err := implementation.ResolveRequestLimits(*request, defaults, ceilings)
			var invalid *implementation.ValidationError
			if resolved != (implementation.ResolvedLimits{}) || !errors.As(err, &invalid) || invalid.Code != "limit_exceeds_policy" || invalid.Path != "/limits/"+field {
				t.Fatalf("wanted no resolved policy and ceiling diagnostic for %s, got %+v, %v", field, resolved, err)
			}
		})
	}
}

func TestResolveRequestLimitsPreservesZeroAndInputOwnership(t *testing.T) {
	defaults, ceilings := factoryLimits()
	beforeDefaults, beforeCeilings := defaults, ceilings
	request, err := implementation.DecodeRequest(payload(t, func(r map[string]any) {
		r["limits"] = map[string]any{"max_final_repair_rounds": 0, "max_evaluation_retries": 0, "max_task_attempts": 1}
	}))
	if err != nil {
		t.Fatal(err)
	}
	before, _ := json.Marshal(request)
	resolved, err := implementation.ResolveRequestLimits(*request, defaults, ceilings)
	if err != nil {
		t.Fatal(err)
	}
	if resolved.MaxFinalRepairRounds != 0 || resolved.MaxEvaluationRetries != 0 || resolved.MaxTaskAttempts != 1 {
		t.Fatalf("explicit overrides lost: %+v", resolved)
	}
	after, _ := json.Marshal(request)
	if string(before) != string(after) || defaults != beforeDefaults || ceilings != beforeCeilings {
		t.Fatal("resolver changed its inputs")
	}
	*request.Limits.MaxTaskAttempts = 4
	defaults.ModelCostUSDCents = 1
	if resolved.MaxTaskAttempts != 1 || resolved.ModelCostUSDCents != 700 {
		t.Fatal("resolved snapshot aliases mutable inputs")
	}
}

func TestResolveRequestLimitsRejectsInvalidFactoryPolicy(t *testing.T) {
	tests := []struct {
		name, path string
		change     func(*implementation.ResolvedLimits, *implementation.ResolvedLimits)
	}{
		{"missing defaults", "/defaults/max_planning_attempts", func(d, c *implementation.ResolvedLimits) { *d = implementation.ResolvedLimits{} }},
		{"missing ceilings", "/ceilings/max_planning_attempts", func(d, c *implementation.ResolvedLimits) { *c = implementation.ResolvedLimits{} }},
		{"negative default", "/defaults/model_cost_usd_cents", func(d, c *implementation.ResolvedLimits) { d.ModelCostUSDCents = -1 }},
		{"negative retry ceiling", "/ceilings/max_evaluation_retries", func(d, c *implementation.ResolvedLimits) { c.MaxEvaluationRetries = -1 }},
		{"unsafe default integer", "/defaults/run_timeout_seconds", func(d, c *implementation.ResolvedLimits) { d.RunTimeoutSeconds = 9007199254740992 }},
		{"unsafe ceiling integer", "/ceilings/run_timeout_seconds", func(d, c *implementation.ResolvedLimits) { c.RunTimeoutSeconds = math.MaxInt64 }},
		{"default above ceiling", "/defaults/model_cost_usd_cents", func(d, c *implementation.ResolvedLimits) { d.ModelCostUSDCents = c.ModelCostUSDCents + 1 }},
		{"invalid unused default", "/defaults/model_cost_usd_cents", func(d, c *implementation.ResolvedLimits) { d.ModelCostUSDCents = 0 }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defaults, ceilings := factoryLimits()
			tt.change(&defaults, &ceilings)
			validCost := int64(1)
			request := implementation.Request{Limits: &implementation.Limits{ModelCostUSDCents: &validCost}}
			resolved, err := implementation.ResolveRequestLimits(request, defaults, ceilings)
			var policy *implementation.LimitPolicyError
			var caller *implementation.ValidationError
			if resolved != (implementation.ResolvedLimits{}) || !errors.As(err, &policy) || policy.Path != tt.path || errors.As(err, &caller) {
				t.Fatalf("invalid server policy must not be reported as caller error: %+v, %v", resolved, err)
			}
			if policy.Message == "" || policy.Error() == "" {
				t.Fatal("missing policy diagnostic")
			}
		})
	}
}

func TestResolveRequestLimitsChecksEffectiveEvaluatorDeadline(t *testing.T) {
	request, err := implementation.DecodeRequest([]byte(briefJSON)) // Check timeout 60; caller omitted limits.
	if err != nil {
		t.Fatal(err)
	}
	defaults, ceilings := factoryLimits()
	defaults.EvaluationTimeoutSeconds = 30
	resolved, err := implementation.ResolveRequestLimits(*request, defaults, ceilings)
	var invalid *implementation.ValidationError
	if resolved != (implementation.ResolvedLimits{}) || !errors.As(err, &invalid) || invalid.Code != "invalid_request" || invalid.Path != "/input/brief/checks/0/timeout_seconds" {
		t.Fatalf("check exceeded inherited deadline without an error: %+v, %v", resolved, err)
	}
	defaults.EvaluationTimeoutSeconds = 60
	if _, err := implementation.ResolveRequestLimits(*request, defaults, ceilings); err != nil {
		t.Fatalf("equal check deadline must be allowed: %v", err)
	}
}

func TestResolveRequestLimitsIsSafeForConcurrentReadOnlyCalls(t *testing.T) {
	request, err := implementation.DecodeRequest([]byte(briefJSON))
	if err != nil {
		t.Fatal(err)
	}
	defaults, ceilings := factoryLimits()
	var workers sync.WaitGroup
	for range 16 {
		workers.Go(func() {
			resolved, err := implementation.ResolveRequestLimits(*request, defaults, ceilings)
			if err != nil || resolved != defaults {
				t.Errorf("resolution changed: %+v, %v", resolved, err)
			}
		})
	}
	workers.Wait()
}

func FuzzResolveRequestLimits(f *testing.F) {
	f.Add(int64(1), int64(0), int64(1))
	f.Add(int64(1500), int64(2), int64(2000))
	f.Add(int64(math.MaxInt64), int64(-1), int64(0))
	f.Fuzz(func(t *testing.T, cost, retries, timeout int64) {
		defaults, ceilings := factoryLimits()
		request := implementation.Request{Limits: &implementation.Limits{ModelCostUSDCents: &cost, MaxEvaluationRetries: &retries, RunTimeoutSeconds: &timeout}}
		resolved, err := implementation.ResolveRequestLimits(request, defaults, ceilings)
		allowed := cost > 0 && cost <= 1500 && retries >= 0 && retries <= 2 && timeout > 0 && timeout <= 2000
		if allowed {
			if err != nil || resolved.ModelCostUSDCents != cost || resolved.MaxEvaluationRetries != retries || resolved.RunTimeoutSeconds != timeout || resolved.MaxTaskAttempts != defaults.MaxTaskAttempts {
				t.Fatalf("valid override not preserved: %+v, %v", resolved, err)
			}
		} else {
			var invalid *implementation.ValidationError
			if resolved != (implementation.ResolvedLimits{}) || !errors.As(err, &invalid) {
				t.Fatalf("invalid overrides returned policy: %+v, %v", resolved, err)
			}
		}
	})
}
