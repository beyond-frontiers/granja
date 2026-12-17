package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"granja/internal/api"
	"granja/internal/api/handler"
	"granja/internal/config"
	"granja/internal/repository"
	"granja/internal/service"
)

func main() {
	cfg := config.Load()
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))

	db, err := repository.OpenSQLite(cfg.DBPath)
	if err != nil {
		logger.Error("open database", "error", err)
		os.Exit(1)
	}
	defer db.Close()

	ctx := context.Background()
	if err := repository.RunMigrations(ctx, db, "migrations"); err != nil {
		logger.Error("run migrations", "error", err)
		os.Exit(1)
	}

	projectRepo := repository.NewProjectRepository(db)
	epicRepo := repository.NewEpicRepository(db)
	taskRepo := repository.NewTaskRepository(db)
	workerRepo := repository.NewWorkerRepository(db)

	projectSvc := service.NewProjectService(projectRepo)
	parserSvc := service.NewParserService(cfg.PiModel)
	epicSvc := service.NewEpicService(epicRepo, taskRepo, parserSvc)
	taskSvc := service.NewTaskService(taskRepo, epicRepo)

	dockerSvc, err := service.NewDockerService(cfg.DockerWorkerImage)
	if err != nil {
		logger.Error("init docker client", "error", err)
		os.Exit(1)
	}
	if err := dockerSvc.Ping(ctx); err != nil {
		logger.Warn("docker is not reachable, live container logs will be unavailable", "error", err)
	}

	runs, err := repository.NewRunControlRepository(db, time.Now)
	if err != nil {
		logger.Error("init run control", "error", err)
		os.Exit(1)
	}
	credentials, err := repository.NewCredentialRepository(db, time.Now)
	if err != nil {
		logger.Error("init credentials", "error", err)
		os.Exit(1)
	}
	console, err := repository.NewRunConsole(db)
	if err != nil {
		logger.Error("init run console", "error", err)
		os.Exit(1)
	}
	router, err := api.NewRouter(logger, api.Handlers{
		Project: handler.NewProjectHandler(projectSvc),
		Epic:    handler.NewEpicHandler(epicSvc, taskSvc),
		Task:    handler.NewTaskHandler(taskSvc),
		Worker:  handler.NewWorkerHandler(workerRepo, taskRepo, dockerSvc),
	}, api.RunRepositories{Runs: runs, Credentials: credentials, Console: console}, time.Now)
	if err != nil {
		logger.Error("init routes", "error", err)
		os.Exit(1)
	}

	server := &http.Server{
		Addr:              cfg.Addr,
		Handler:           router,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		logger.Info("server listening", "addr", cfg.Addr)
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("server failed", "error", err)
			os.Exit(1)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = server.Shutdown(shutdownCtx)
}
