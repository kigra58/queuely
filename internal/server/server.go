package server

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/jobqueue/job-distributed/internal/config"
	"github.com/jobqueue/job-distributed/internal/database"
	"github.com/jobqueue/job-distributed/internal/http/handlers"
	"github.com/jobqueue/job-distributed/internal/http/middleware"
	"github.com/jobqueue/job-distributed/internal/jobs"
	"github.com/jobqueue/job-distributed/internal/queue"
	"github.com/jobqueue/job-distributed/internal/repository"
	"github.com/jobqueue/job-distributed/internal/service"
	"github.com/jobqueue/job-distributed/internal/templates"
	"github.com/jobqueue/job-distributed/internal/worker"
)

// App ties together every component of the application.
type App struct {
	Cfg     *config.Config
	DB      *sql.DB
	Queue   *queue.Queue
	Pool    *worker.Pool
	HTTP    *http.Server
	Log     *slog.Logger
	reg     *jobs.Registry
	workers *repository.WorkerRepository
	tmpl    *templates.Manager
}

// New constructs the full application from configuration. It opens the
// database, applies migrations, builds the queue/workers and the HTTP server.
func New(cfg *config.Config, log *slog.Logger) (*App, error) {
	db, err := database.Open(cfg.DatabasePath)
	if err != nil {
		return nil, err
	}

	reg := jobs.DefaultRegistry()
	jobRepo := repository.NewJobRepository(db)
	workerRepo := repository.NewWorkerRepository(db)

	q := queue.New(jobRepo, workerRepo, reg, queue.ClaimConfig{
		DefaultMaxAttempts: cfg.JobDefaultMaxAttempts,
		RetryBaseDelay:     cfg.JobRetryBaseDelay,
		StaleTimeout:       cfg.WorkerStaleTimeout,
	}, db)

	pool := worker.New(worker.Options{
		ID:       "worker",
		Queues:   cfg.WorkerQueues,
		Count:    cfg.WorkerCount,
		Heartbeat: cfg.WorkerHeartbeatInterval,
		Queue:    q,
		Registry: reg,
		Workers:  workerRepo,
		Logger:   log,
	})

	tmpl, err := templates.New()
	if err != nil {
		db.Close()
		return nil, err
	}

	api := handlers.NewAPI(q, workerRepo, log)
	pages := handlers.NewPages(tmpl, q, reg, pool, workerRepo, cfg.WorkerQueues, log)

	mux := http.NewServeMux()
	pages.Routes(mux)
	api.Routes(mux)
	mux.HandleFunc("GET /static/", serveStatic)

	var handler http.Handler = mux
	handler = middleware.Recover(log)(handler)
	handler = middleware.Logger(log)(handler)
	handler = middleware.RequestID()(handler)
	handler = middleware.Security()(handler)

	httpSrv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	return &App{
		Cfg: cfg, DB: db, Queue: q, Pool: pool,
		HTTP: httpSrv, Log: log, reg: reg,
		workers: workerRepo, tmpl: tmpl,
	}, nil
}

// SeedDemo populates demo jobs when explicitly enabled (dev only).
func (a *App) SeedDemo(ctx context.Context) error {
	if !a.Cfg.Seed {
		return nil
	}
	return service.Seed(ctx, a.Queue, a.reg, a.Log)
}

// Run starts the worker pool and the HTTP server, then blocks until ctx is
// cancelled, orchestrating a graceful shutdown.
func (a *App) Run(ctx context.Context) error {
	// Start the worker pool in the background; it returns when ctx is cancelled.
	workerErr := make(chan error, 1)
	go func() {
		if err := a.Pool.Start(ctx); err != nil && !errors.Is(err, context.Canceled) {
			workerErr <- err
		}
		workerErr <- nil
	}()

	// Background recovery loop for stale workers / stuck jobs.
	recoveryDone := make(chan struct{})
	go a.recoveryLoop(ctx, recoveryDone)

	httpErr := make(chan error, 1)
	go func() {
		a.Log.Info("HTTP server listening", "addr", a.Cfg.HTTPAddr)
		if err := a.HTTP.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			httpErr <- err
		}
		httpErr <- nil
	}()

	select {
	case err := <-workerErr:
		if err != nil {
			a.Log.Error("worker pool error", "error", err)
			_ = a.HTTP.Shutdown(context.Background())
			return err
		}
	case err := <-httpErr:
		if err != nil {
			a.Log.Error("http server error", "error", err)
			return err
		}
	case <-ctx.Done():
		a.Log.Info("shutdown signal received")
	}

	// Graceful shutdown.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := a.HTTP.Shutdown(shutdownCtx); err != nil {
		a.Log.Error("http shutdown", "error", err)
	}
	<-recoveryDone
	close(recoveryDone)

	if err := a.DB.Close(); err != nil {
		a.Log.Error("close database", "error", err)
	}
	a.Log.Info("shutdown complete")
	return nil
}

// recoveryLoop periodically marks stale workers offline and re-queues stuck
// jobs until ctx is cancelled.
func (a *App) recoveryLoop(ctx context.Context, done chan<- struct{}) {
	defer func() { done <- struct{}{} }()
	t := time.NewTicker(10 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			rc, err := a.Queue.RecoverStale(ctx)
			if err != nil {
				a.Log.Error("stale recovery", "error", err)
				continue
			}
			if rc > 0 {
				a.Log.Info("recovered stuck jobs", "count", rc)
			}
		}
	}
}

func serveStatic(w http.ResponseWriter, r *http.Request) {
	file := r.URL.Path[len("/static/"):]
	path := "web/static/" + file
	data, err := os.ReadFile(path)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", contentTypeFor(file))
	w.Header().Set("Cache-Control", "public, max-age=86400")
	_, _ = w.Write(data)
}

func contentTypeFor(file string) string {
	switch {
	case len(file) > 4 && file[len(file)-4:] == ".css":
		return "text/css; charset=utf-8"
	case len(file) > 3 && file[len(file)-3:] == ".js":
		return "text/javascript; charset=utf-8"
	default:
		return "application/octet-stream"
	}
}
