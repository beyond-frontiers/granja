package handler

import (
	"errors"
	"net/http"
	"net/url"
	"time"

	"github.com/go-chi/chi/v5"

	"granja/internal/api/middleware"
	"granja/internal/implementation"
	"granja/internal/observation"
	"granja/internal/repository"
)

type OperatorHandler struct {
	console *repository.RunConsole
	clock   func() time.Time
}

func NewOperatorHandler(console *repository.RunConsole, clock func() time.Time) *OperatorHandler {
	return &OperatorHandler{console: console, clock: clock}
}

func (h *OperatorHandler) Runs(w http.ResponseWriter, r *http.Request) {
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || len(q["state"]) > 1 || len(q["project"]) > 1 {
		middleware.WriteAPIError(w, http.StatusUnprocessableEntity)
		return
	}
	filter := repository.ConsoleRunFilter{State: implementation.RunState(q.Get("state")), ProjectID: q.Get("project")}
	switch filter.State {
	case "", implementation.RunStateQueued, implementation.RunStateRunning,
		implementation.RunStateSucceeded, implementation.RunStateBlocked,
		implementation.RunStateBudgetExhausted, implementation.RunStateFailed:
	default:
		middleware.WriteAPIError(w, http.StatusUnprocessableEntity)
		return
	}
	list, err := h.console.Runs(r.Context(), filter)
	if err != nil {
		middleware.WriteAPIError(w, http.StatusServiceUnavailable)
		return
	}
	runs := rows(list.Runs, func(row repository.ConsoleRunRow) object {
		return object{
			"run_id": row.RunID, "state": row.State, "phase": row.Phase, "project_id": row.ProjectID,
			"version": row.Version, "updated_at": row.UpdatedAt, "summary": row.Summary,
		}
	})
	respondJSON(w, http.StatusOK, object{"api_version": implementation.APIVersion, "message": list.Message, "runs": runs})
}

func (h *OperatorHandler) RunDetail(w http.ResponseWriter, r *http.Request) {
	detail, err := h.console.RunDetail(r.Context(), chi.URLParam(r, "id"))
	if errors.Is(err, repository.ErrRunNotFound) {
		middleware.WriteAPIError(w, http.StatusNotFound)
		return
	}
	if err != nil {
		middleware.WriteAPIError(w, http.StatusServiceUnavailable)
		return
	}
	respondJSON(w, http.StatusOK, runDetail(detail))
}

// Invocation returns one invocation's control facts and trace status, plus the
// figures of its accepted summary, derived here by TS1's figures function from
// the stored bytes. Any other trace status has no figures.
func (h *OperatorHandler) Invocation(w http.ResponseWriter, r *http.Request) {
	detail, err := h.console.Invocation(r.Context(), chi.URLParam(r, "id"), chi.URLParam(r, "invocation"))
	if errors.Is(err, repository.ErrRunNotFound) || errors.Is(err, repository.ErrInvocationNotFound) {
		middleware.WriteAPIError(w, http.StatusNotFound)
		return
	}
	if err != nil {
		middleware.WriteAPIError(w, http.StatusServiceUnavailable)
		return
	}
	var figures object
	if detail.Invocation.Trace.Status == repository.TraceAccepted {
		summary, err := observation.DecodeTraceSummary(detail.Summary)
		if err != nil {
			middleware.WriteAPIError(w, http.StatusServiceUnavailable)
			return
		}
		derived, err := observation.InvocationFigures(summary)
		if err != nil {
			middleware.WriteAPIError(w, http.StatusServiceUnavailable)
			return
		}
		figures = invocationFigures(derived)
	}
	respondJSON(w, http.StatusOK, object{"api_version": implementation.APIVersion, "run_id": detail.RunID,
		"invocation": invocation(detail.Invocation), "figures": figures})
}

func (h *OperatorHandler) Factory(w http.ResponseWriter, r *http.Request) {
	view, err := h.console.Factory(r.Context(), h.clock)
	if err != nil {
		middleware.WriteAPIError(w, http.StatusServiceUnavailable)
		return
	}
	respondJSON(w, http.StatusOK, factoryView(view))
}
