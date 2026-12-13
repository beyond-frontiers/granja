package observation

import (
	"errors"
	"sort"
)

// Figures are the worker-reported figures of one invocation. A figure the
// summary cannot state completely is absent, never a partial total.
type Figures struct {
	Models       []string // distinct model names, sorted
	Calls        int64    // call records (model requests), the invocation's turns
	InputTokens  int64
	OutputTokens int64
	Tools        map[string]ToolFigures // by tool name
	// Retries counts call records marked as re-sent requests. It is nil, read
	// "retries not recorded", when any call record or the call aggregate lacks
	// its retry marker; never 0 in its place.
	Retries *int64
}

// ToolFigures counts one tool name's calls by outcome. NotRecorded counts calls
// whose outcome the worker did not record.
type ToolFigures struct {
	Calls       int64
	ByOutcome   map[ToolOutcome]int64
	NotRecorded int64
}

var errFigureOutOfRange = errors.New("a figure total exceeds 9007199254740991")

// InvocationFigures derives the figures of a trace summary: its kept records
// plus, on a truncated summary, its aggregates. It is the only place these
// figures are computed. It fails only when a total leaves the safe integer
// range, which DecodeTraceSummary rejects as malformed.
func InvocationFigures(summary *TraceSummary) (Figures, error) {
	var total safeTotal
	figures := Figures{Tools: map[string]ToolFigures{}}
	models := map[string]bool{}
	retries, retriesRecorded := int64(0), true

	for _, call := range summary.Calls {
		models[call.Model] = true
		figures.Calls = total.add(figures.Calls, 1)
		figures.InputTokens = total.add(figures.InputTokens, call.InputTokens)
		figures.OutputTokens = total.add(figures.OutputTokens, call.OutputTokens)
		switch {
		case call.Retry == nil:
			retriesRecorded = false
		case *call.Retry:
			retries = total.add(retries, 1)
		}
	}
	if aggregate := summary.CallAggregate; aggregate != nil {
		for _, model := range aggregate.Models {
			models[model] = true
		}
		figures.Calls = total.add(figures.Calls, aggregate.Count)
		figures.InputTokens = total.add(figures.InputTokens, aggregate.InputTokens)
		figures.OutputTokens = total.add(figures.OutputTokens, aggregate.OutputTokens)
		if aggregate.Retries == nil {
			retriesRecorded = false
		} else {
			retries = total.add(retries, *aggregate.Retries)
		}
	}

	countTool := func(name string, outcome ToolOutcome, count int64) {
		tool := figures.Tools[name]
		if tool.ByOutcome == nil {
			tool.ByOutcome = map[ToolOutcome]int64{}
		}
		tool.Calls = total.add(tool.Calls, count)
		if outcome == "" {
			tool.NotRecorded = total.add(tool.NotRecorded, count)
		} else {
			tool.ByOutcome[outcome] = total.add(tool.ByOutcome[outcome], count)
		}
		figures.Tools[name] = tool
	}
	for _, tool := range summary.Tools {
		countTool(tool.Name, tool.Outcome, 1)
	}
	for _, count := range summary.ToolAggregate {
		countTool(count.Name, count.Outcome, count.Count)
	}

	figures.Models = make([]string, 0, len(models))
	for model := range models {
		figures.Models = append(figures.Models, model)
	}
	sort.Strings(figures.Models)
	if retriesRecorded {
		figures.Retries = &retries
	}
	if total.overflow {
		return Figures{}, errFigureOutOfRange
	}
	return figures, nil
}

// safeTotal adds non-negative figures and remembers whether any sum left the
// safe integer range.
type safeTotal struct{ overflow bool }

func (t *safeTotal) add(sum, value int64) int64 {
	if value > maxSafeInteger-sum {
		t.overflow = true
		return sum
	}
	return sum + value
}
