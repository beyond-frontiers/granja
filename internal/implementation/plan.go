package implementation

func validatePlan(plan *Plan, checks []Check, scope, acceptance, checkIDs map[string]bool) error {
	const code = "invalid_plan"
	if len(plan.Units) == 0 {
		return invalid(code, "/plan/units", "plan units must not be empty")
	}
	unitIDs := make(map[string]bool, len(plan.Units))
	units := make(map[string]Unit, len(plan.Units))
	for index, unit := range plan.Units {
		if err := addID(unitIDs, unit.ID, at("/plan/units", index)+"/id", code); err != nil {
			return err
		}
		units[unit.ID] = unit
	}
	covered := make(map[string]bool)
	for index, unit := range plan.Units {
		where := at("/plan/units", index)
		if len(unit.ScopeIDs) == 0 {
			return invalid(code, where+"/scope_ids", "unit must cover scope")
		}
		for _, group := range []struct {
			name    string
			values  []string
			allowed map[string]bool
		}{
			{"scope_ids", unit.ScopeIDs, scope},
			{"depends_on", unit.DependsOn, unitIDs},
			{"acceptance_ids", unit.AcceptanceIDs, acceptance},
			{"check_ids", unit.CheckIDs, checkIDs},
		} {
			if err := references(group.values, group.allowed, where+"/"+group.name, code); err != nil {
				return err
			}
		}
		for depIndex, dependency := range unit.DependsOn {
			if dependency == unit.ID {
				return invalid(code, at(where+"/depends_on", depIndex), "unit cannot depend on itself")
			}
		}
		for _, id := range unit.ScopeIDs {
			covered[id] = true
		}
		files := make(map[string]bool)
		for fileIndex, file := range unit.LikelyFiles {
			filePath := at(where+"/likely_files", fileIndex)
			if !projectRelative(file) {
				return invalid(code, filePath, "expected a project-relative path")
			}
			if err := addID(files, file, filePath, code); err != nil {
				return err
			}
		}
	}
	if len(covered) != len(scope) {
		return invalid(code, "/plan/units", "plan must assign every scope item")
	}
	if hasCycle(plan.Units) {
		return invalid(code, "/plan/units", "dependency cycle")
	}
	for _, gate := range []struct {
		name    string
		values  []string
		allowed map[string]bool
	}{
		{"acceptance_ids", plan.FinalAcceptance.AcceptanceIDs, acceptance},
		{"check_ids", plan.FinalAcceptance.CheckIDs, checkIDs},
	} {
		where := "/plan/final_acceptance/" + gate.name
		if err := references(gate.values, gate.allowed, where, code); err != nil {
			return err
		}
		if len(gate.values) != len(gate.allowed) {
			return invalid(code, where, "final gate must include every required item")
		}
	}
	checkByID := make(map[string]Check, len(checks))
	for index, check := range checks {
		producer := check.Source.ProducerUnitID
		if producer != "" && !unitIDs[producer] {
			return invalid(code, at("/input/brief/checks", index)+"/source/producer_unit_id", "unknown producer unit")
		}
		checkByID[check.ID] = check
	}
	for index, unit := range plan.Units {
		for checkIndex, id := range unit.CheckIDs {
			producer := checkByID[id].Source.ProducerUnitID
			if producer != "" && producer != unit.ID && !dependsOn(units, unit.ID, producer) {
				return invalid(code, at(at("/plan/units", index)+"/check_ids", checkIndex), "check consumer must depend on its producer")
			}
		}
	}
	return nil
}

func hasCycle(units []Unit) bool {
	remaining := make(map[string]int, len(units))
	dependents := make(map[string][]string, len(units))
	var ready []string
	for _, unit := range units {
		remaining[unit.ID] = len(unit.DependsOn)
		if len(unit.DependsOn) == 0 {
			ready = append(ready, unit.ID)
		}
		for _, dependency := range unit.DependsOn {
			dependents[dependency] = append(dependents[dependency], unit.ID)
		}
	}
	processed := 0
	for len(ready) > 0 {
		id := ready[0]
		ready = ready[1:]
		processed++
		for _, dependent := range dependents[id] {
			remaining[dependent]--
			if remaining[dependent] == 0 {
				ready = append(ready, dependent)
			}
		}
	}
	return processed != len(units)
}

func dependsOn(units map[string]Unit, consumer, producer string) bool {
	pending := append([]string(nil), units[consumer].DependsOn...)
	seen := make(map[string]bool)
	for len(pending) > 0 {
		id := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if id == producer {
			return true
		}
		if !seen[id] {
			seen[id] = true
			pending = append(pending, units[id].DependsOn...)
		}
	}
	return false
}
