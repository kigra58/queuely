package worker

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/jobqueue/job-distributed/internal/jobs"
	"github.com/jobqueue/job-distributed/internal/queue"
	"github.com/jobqueue/job-distributed/internal/repository"
	"github.com/jobqueue/job-distributed/internal/domain"
)

// Pool runs a fixed set of worker goroutines that claim and execute jobs.
type Pool struct {
	id        string
	hostname  string
	queues    []string
	count     int
	heartbeat time.Duration

	queue   *queue.Queue
	reg     *jobs.Registry
	workers *repository.WorkerRepository

	log *slog.Logger

	startedAt time.Time
	wg        sync.WaitGroup
	mu        sync.Mutex
	busy      int
}

// Options configures a worker pool.
type Options struct {
	ID         string
	Queues     []string
	Count      int
	Heartbeat  time.Duration
	Queue      *queue.Queue
	Registry   *jobs.Registry
	Workers    *repository.WorkerRepository
	Logger     *slog.Logger
}

// New creates a worker pool.
func New(opts Options) *Pool {
	return &Pool{
		id:        opts.ID,
		hostname:  hostname(),
		queues:    opts.Queues,
		count:     opts.Count,
		heartbeat: opts.Heartbeat,
		queue:     opts.Queue,
		reg:       opts.Registry,
		workers:   opts.Workers,
		log:       opts.Logger,
	}
}

func hostname() string {
	h, err := os.Hostname()
	if err != nil || h == "" {
		return "unknown"
	}
	return h
}

// ID returns the pool's worker ID prefix.
func (p *Pool) ID() string { return p.id }

// Busy returns the number of currently executing jobs.
func (p *Pool) Busy() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.busy
}

// Start launches all workers and their heartbeat. It registers each worker and
// begins polling. Blocks until ctx is cancelled.
func (p *Pool) Start(ctx context.Context) error {
	p.startedAt = time.Now().UTC()
	p.log.Info("starting worker pool", "pool", p.id, "workers", p.count, "queues", p.queues)

	// Register each physical worker.
	workerIDs := make([]string, 0, p.count)
	for i := 0; i < p.count; i++ {
		wid := fmt.Sprintf("%s-%02d", p.id, i)
		workerIDs = append(workerIDs, wid)
		if err := p.register(ctx, wid); err != nil {
			return err
		}
	}

	// Startup recovery: this process may be restarting. No in-memory worker owns
	// any in-flight job, so re-queue any running jobs previously assigned to our
	// worker IDs before they begin polling.
	recovered, err := p.queue.ReleaseStuckForWorkers(ctx, workerIDs)
	if err != nil {
		return fmt.Errorf("startup recovery: %w", err)
	}
	if recovered > 0 {
		p.log.Info("released jobs left running from previous process", "count", recovered)
	}

	// Start worker goroutines.
	for i := 0; i < p.count; i++ {
		wid := fmt.Sprintf("%s-%02d", p.id, i)
		p.wg.Add(1)
		go p.runWorker(ctx, wid)
	}

	// Start the heartbeat loop (one per worker).
	for i := 0; i < p.count; i++ {
		wid := fmt.Sprintf("%s-%02d", p.id, i)
		p.wg.Add(1)
		go p.heartbeatLoop(ctx, wid)
	}

	p.wg.Wait()
	return nil
}

// register inserts a worker record and marks it online.
func (p *Pool) register(ctx context.Context, wid string) error {
	w := domain.Worker{
		ID:            wid,
		Hostname:      p.hostname,
		Status:        domain.WorkerOnline,
		StartedAt:     time.Now().UTC(),
		LastHeartbeat: time.Now().UTC(),
	}
	if err := p.workers.Upsert(ctx, w); err != nil {
		return err
	}
	p.log.Info("worker registered", "worker_id", wid)
	return nil
}

// heartbeatLoop periodically updates the worker's liveness.
func (p *Pool) heartbeatLoop(ctx context.Context, wid string) {
	defer p.wg.Done()
	t := time.NewTicker(p.heartbeat)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			p.markDown(wid)
			return
		case <-t.C:
			var current *int64
			status := domain.WorkerOnline
			// Determine if this worker is currently executing (best-effort via
			// per-worker busy state is complex; keep it simple: online).
			_ = p.workers.Heartbeat(ctx, wid, current, status)
		}
	}
}

func (p *Pool) markDown(wid string) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = p.workers.Heartbeat(ctx, wid, nil, domain.WorkerOffline)
	p.log.Info("worker went offline", "worker_id", wid)
}

// runWorker polls for jobs and executes them until the context is cancelled.
func (p *Pool) runWorker(ctx context.Context, wid string) {
	defer p.wg.Done()
	p.log.Info("worker loop started", "worker_id", wid)

	poll := time.NewTicker(500 * time.Millisecond)
	defer poll.Stop()

	for {
		select {
		case <-ctx.Done():
			p.log.Info("worker loop stopping", "worker_id", wid)
			return
		case <-poll.C:
			p.processOne(ctx, wid)
		}
	}
}

// processOne claims and executes a single job for `wid`.
func (p *Pool) processOne(ctx context.Context, wid string) {
	res, err := p.queue.ClaimNext(ctx, wid, p.queues)
	if err != nil {
		if err == domain.ErrNoAvailableJob {
			return
		}
		p.log.Error("claim failed", "worker_id", wid, "error", err)
		return
	}

	p.markBusy(wid, res.Job.ID)
	defer p.markIdle(wid)

	job := res.Job
	attempt := res.Attempt
	actCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()

	start := time.Now()
	handler, err := p.reg.Handler(job.JobType)
	var execErr error
	if err != nil {
		execErr = err
	} else {
		execErr = handler.Handle(actCtx, *job)
	}
	duration := time.Since(start)

	rec := repository.AttemptRecord{
		JobID:         job.ID,
		WorkerID:      wid,
		AttemptNumber: attempt.AttemptNumber,
		StartedAt:     attempt.StartedAt,
	}

	if execErr == nil {
		if err := p.queue.Complete(actCtx, wid, job.ID, rec, duration.Milliseconds()); err != nil {
			p.log.Error("failed to mark job complete", "job_id", job.ID, "error", err)
			return
		}
		p.log.Info("job completed", "job_id", job.ID, "worker_id", wid,
			"job_type", job.JobType, "queue", job.QueueName,
			"attempt", job.Attempts, "duration_ms", duration.Milliseconds())
		return
	}

	if err := p.queue.Fail(actCtx, wid, *job, rec, execErr.Error(), duration.Milliseconds()); err != nil {
		p.log.Error("failed to record job failure", "job_id", job.ID, "error", err)
		return
	}

	if job.Attempts >= job.MaxAttempts {
		p.log.Warn("job permanently failed", "job_id", job.ID, "worker_id", wid,
			"job_type", job.JobType, "error", execErr.Error())
	} else {
		p.log.Warn("job attempt failed, will retry", "job_id", job.ID, "worker_id", wid,
			"job_type", job.JobType, "attempt", job.Attempts, "error", execErr.Error())
	}
}

func (p *Pool) markBusy(wid string, jobID int64) {
	p.mu.Lock()
	p.busy++
	p.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = p.workers.Heartbeat(ctx, wid, &jobID, domain.WorkerBusy)
}

func (p *Pool) markIdle(wid string) {
	p.mu.Lock()
	p.busy--
	p.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = p.workers.Heartbeat(ctx, wid, nil, domain.WorkerOnline)
}
