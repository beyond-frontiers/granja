package api

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	chimiddleware "github.com/go-chi/chi/v5/middleware"

	"granja/internal/api/handler"
	"granja/internal/api/middleware"
	"granja/internal/authority"
	"granja/internal/repository"
)

type Handlers struct {
	Project *handler.ProjectHandler
	Epic    *handler.EpicHandler
	Task    *handler.TaskHandler
	Worker  *handler.WorkerHandler
}

type RunRepositories struct {
	Runs        *repository.RunControlRepository
	Credentials *repository.CredentialRepository
	Console     *repository.RunConsole
}

func NewRouter(logger *slog.Logger, h Handlers, stores RunRepositories, clock func() time.Time) (http.Handler, error) {
	if stores.Console == nil || clock == nil {
		return nil, errors.New("operator routes require a console and clock")
	}
	observe, err := middleware.RequireCredential(stores.Credentials, authority.ObserveFactory, func(context.Context, *http.Request, authority.Principal) (authority.Target, error) {
		return authority.Target{}, nil
	})
	if err != nil {
		return nil, err
	}
	operator := handler.NewOperatorHandler(stores.Console, clock)
	r := chi.NewRouter()
	r.Use(chimiddleware.Recoverer)
	r.Use(middleware.Logging(logger))

	r.Get("/api/health", func(w http.ResponseWriter, r *http.Request) {
		handlerPayload := map[string]string{"status": "ok"}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
		_ = handlerPayload
	})

	r.Route("/api", func(api chi.Router) {
		api.Group(func(read chi.Router) {
			read.Use(observe)
			read.Get("/operator/v1/runs", operator.Runs)
			read.Get("/operator/v1/runs/{id}", operator.RunDetail)
			read.Get("/operator/v1/runs/{id}/invocations/{invocation}", operator.Invocation)
			read.Get("/operator/v1/factory", operator.Factory)
		})

		api.Get("/projects", h.Project.List)
		api.Post("/projects", h.Project.Create)

		api.Get("/epics", h.Epic.List)
		api.Post("/epics", h.Epic.Create)
		api.Get("/epics/{id}", h.Epic.Get)
		api.Get("/epics/{id}/tasks", h.Epic.ListTasks)

		api.Patch("/tasks/{id}", h.Task.Patch)
		api.Post("/tasks/{id}/complete", h.Task.Complete)
		api.Post("/tasks/{id}/fail", h.Task.Fail)

		api.Get("/workers", h.Worker.List)
		api.Get("/workers/{id}/logs", h.Worker.Logs)
	})

	return r, nil
}
