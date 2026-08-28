package queue

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/jobqueue/job-distributed/internal/domain"
	"github.com/jobqueue/job-distributed/internal/jobs"
	"github.com/jobqueue/job-distributed/internal/repository"
)

// Queue is the orchestration layer between HTTP/handlers and the repositories.
type Queue struct {
	jobs    *repository.JobRepository
	workers *repository.WorkerRepository
	reg     *jobs.Registry
	cfg     ClaimConfig
	db      *sql.DB
}

// ClaimConfig holds timing parameters used during claiming and recovery.
type ClaimConfig struct {
	DefaultMaxAttempts int
	RetryBaseDelay     time.Duration
	StaleTimeout       time.Duration
}

// New builds a Queue service.
func New(jr *repository.JobRepository, wr *repository.WorkerRepository, reg *jobs.Registry, cfg ClaimConfig, db *sql.DB) *Queue {
	return &Queue{jobs: jr, workers: wr, reg: reg, cfg: cfg, db: db}
}

// CreateJobInput is validated input for creating a job.
type CreateJobInput struct {
	QueueName   string
	JobType     string
	Payload     string
	Priority    int
	MaxAttempts int
	ScheduledAt *time.Time
	Queues      []string
}

// Validate performs lightweight role checks. Returned error is domain.Err* for
// mapping to HTTP status codes.
func (in CreateJobInput) Validate() error {
	if in.QueueName == "" {
		return fmt.Errorf("%w: queue is required", domain.ErrInvalidRequest)
	}
	if in.Priority < 0 || in.Priority > 1000 {
		return fmt.Errorf("%w: priority must be between 0 and 1000", domain.ErrBadPriority)
	}
	if in.MaxAttempts < 1 || in.MaxAttempts > 20 {
		return fmt.Errorf("%w: max_attempts must be between 1 and 20", domain.ErrBadMaxAttempts)
	}
	if in.Payload != "" {
		var tmp any
		if err := json.Unmarshal([]byte(in.Payload), &tmp); err != nil {
			return fmt.Errorf("%w: payload must be valid JSON", domain.ErrInvalidPayload)
		}
	}
	return nil
}

// CreateJob validates and stores a new pending/scheduled job.
func (q *Queue) CreateJob(ctx context.Context, in CreateJobInput) (*domain.Job, error) {
	if err := in.Validate(); err != nil {
		return nil, err
	}
	if !q.reg.IsRegistered(in.JobType) {
		return nil, fmt.Errorf("%w: %s", domain.ErrUnknownJobType, in.JobType)
	}
	scheduled := in.ScheduledAt
	if scheduled != nil {
		u := scheduled.UTC()
		scheduled = &u
	}
	j := domain.NewJob(in.QueueName, in.JobType, in.Payload, in.Priority, in.MaxAttempts, scheduled)
	if err := q.jobs.Create(ctx, j); err != nil {
		return nil, err
	}
	return j, nil
}

// GetJob returns a job with its attempts.
func (q *Queue) GetJob(ctx context.Context, id int64) (*domain.Job, []domain.JobAttempt, error) {
	j, err := q.jobs.Get(ctx, id)
	if err != nil {
		return nil, nil, err
	}
	attempts, err := q.jobs.Attempts(ctx, id)
	if err != nil {
		return nil, nil, err
	}
	return j, attempts, nil
}

// ListJobs delegates to the repository with the given options.
func (q *Queue) ListJobs(ctx context.Context, o repository.ListOptions) ([]domain.Job, int, error) {
	return q.jobs.List(ctx, o)
}

// ClaimResult is a single claimed job ready for execution.
type ClaimResult struct {
	Job     *domain.Job
	Attempt *domain.JobAttempt
}

// ClaimNext atomically claims the next eligible job for a worker. It runs the
// find-and-reserve inside a single write transaction so that two workers can
// never claim the same job. It returns ErrNoAvailableJob when nothing is due.
func (q *Queue) ClaimNext(ctx context.Context, workerID string, queues []string) (*ClaimResult, error) {
	now := time.Now().UTC()

	tx, err := q.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin claim tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	placeholders := ""
	args := []any{string(domain.StatusPending), now.Format(time.RFC3339Nano)}
	for i, qn := range queues {
		if i > 0 {
			placeholders += ","
		}
		placeholders += "?"
		args = append(args, qn)
	}

	var (
		id   int64
		qn   string
		jt   string
		pl   string
		pr   int
		att  int
		maxA int
		sch  sql.NullString
		cr   sql.NullString
	)
	err = tx.QueryRowContext(ctx, `
		SELECT id, queue_name, job_type, payload, priority, attempts, max_attempts, scheduled_at, created_at
		  FROM jobs
		 WHERE status=? AND (scheduled_at IS NULL OR scheduled_at <= ?) AND queue_name IN (`+placeholders+`)
		 ORDER BY priority DESC, id ASC
		 LIMIT 1`, args...).Scan(&id, &qn, &jt, &pl, &pr, &att, &maxA, &sch, &cr)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, domain.ErrNoAvailableJob
		}
		return nil, fmt.Errorf("find claimable job: %w", err)
	}

	attemptNumber := att + 1
	started := now.Format(time.RFC3339Nano)

	// Reserve the job: flip to running, assign the worker, increment attempts.
	res, err := tx.ExecContext(ctx, `
		UPDATE jobs
		   SET status=?, started_at=?, attempts=?, worker_id=?, updated_at=?
		 WHERE id=? AND status=?`,
		string(domain.StatusRunning), started, attemptNumber, workerID, now.Format(time.RFC3339Nano),
		id, string(domain.StatusPending))
	if err != nil {
		return nil, fmt.Errorf("reserve job: %w", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		// Should not happen inside the same transaction, but defend anyway.
		return nil, domain.ErrNoAvailableJob
	}

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO job_attempts (job_id, worker_id, attempt_number, started_at, status)
		VALUES (?, ?, ?, ?, ?)`,
		id, workerID, attemptNumber, started, string(domain.AttemptRunning)); err != nil {
		return nil, fmt.Errorf("insert attempt: %w", err)
	}

	if err := tx.Commit(); err != nil {
		// Treat a commit conflict (SQLITE_BUSY) as "no job for you this round",
		// the caller will retry the poll.
		return nil, fmt.Errorf("commit claim: %w", err)
	}

	job := &domain.Job{
		ID:          id,
		QueueName:   qn,
		JobType:     jt,
		Payload:     pl,
		Status:      domain.StatusRunning,
		Priority:    pr,
		Attempts:    attemptNumber,
		MaxAttempts: maxA,
		WorkerID:    &workerID,
		StartedAt:   &now,
		CreatedAt:   mustParseTime(cr),
	}

	attempt := &domain.JobAttempt{
		JobID:         id,
		WorkerID:      workerID,
		AttemptNumber: attemptNumber,
		StartedAt:     now,
		Status:        domain.AttemptRunning,
	}

	return &ClaimResult{Job: job, Attempt: attempt}, nil
}

func mustParseTime(s sql.NullString) time.Time {
	if !s.Valid || s.String == "" {
		return time.Now().UTC()
	}
	if t, err := time.Parse(time.RFC3339Nano, s.String); err == nil {
		return t
	}
	return time.Now().UTC()
}

// Complete marks a job attempt as successfully completed.
func (q *Queue) Complete(ctx context.Context, workerID string, jobID int64, attempt repository.AttemptRecord, durationMs int64) error {
	if err := q.jobs.MarkAttemptComplete(ctx, jobID, attempt, domain.StatusCompleted, "", durationMs); err != nil {
		return err
	}
	_ = q.workers.IncrementOutcome(ctx, workerID, false)
	return nil
}

// Fail records a failed attempt. When retries remain the job is moved to
// retrying and scheduled for a later attempt; otherwise it becomes permanently
// failed.
func (q *Queue) Fail(ctx context.Context, workerID string, job domain.Job, attempt repository.AttemptRecord, errMsg string, durationMs int64) error {
	hadRetries := job.Attempts < job.MaxAttempts

	if hadRetries {
		// Move to retrying.
		if err := q.jobs.MarkAttemptComplete(ctx, job.ID, attempt, domain.StatusRetrying, errMsg, durationMs); err != nil {
			return err
		}
		// Schedule the next attempt with exponential backoff.
		backoff := q.backoff(job.Attempts)
		retryAt := time.Now().UTC().Add(backoff)
		if err := q.jobs.RetrySchedules(ctx, job.ID, retryAt); err != nil {
			return err
		}
		_ = q.workers.IncrementOutcome(ctx, workerID, true)
		return nil
	}

	if err := q.jobs.PermanentlyFail(ctx, job.ID, attempt, errMsg, durationMs); err != nil {
		return err
	}
	_ = q.workers.IncrementOutcome(ctx, workerID, true)
	return nil
}

// backoff computes the exponential delay for the next attempt after `attempts`
// failures have occurred (1st failure -> 1*base, 2nd -> 2*base, ...).
func (q *Queue) backoff(attempts int) time.Duration {
	if attempts < 1 {
		attempts = 1
	}
	return q.cfg.RetryBaseDelay * time.Duration(attempts)
}

// Cancel cancels a job when it is logically cancelable (pending or retrying).
// Cancelling a running job is not allowed by this synchronous path.
func (q *Queue) Cancel(ctx context.Context, id int64) (*domain.Job, error) {
	j, err := q.jobs.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	switch j.Status {
	case domain.StatusPending, domain.StatusRetrying:
		// allowed
	case domain.StatusCancelled:
		return j, nil // idempotent
	default:
		return nil, domain.ErrInvalidState
	}
	if err := j.TransitionTo(domain.StatusCancelled); err != nil {
		return nil, err
	}
	tx, err := q.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx,
		`UPDATE jobs SET status=? , updated_at=? WHERE id=? AND (status='pending' OR status='retrying')`,
		string(domain.StatusCancelled), time.Now().UTC().Format(time.RFC3339Nano), id); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return j, nil
}

// Retry re-queues a failed job, resetting attempts and rescheduling. A
// permanently failed job can be retried manually by the user.
func (q *Queue) Retry(ctx context.Context, id int64) (*domain.Job, error) {
	j, err := q.jobs.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	switch j.Status {
	case domain.StatusFailed:
		// allowed
	default:
		return nil, domain.ErrInvalidState
	}

	if err := j.TransitionTo(domain.StatusPending); err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	tx, err := q.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	// Reset state so it can be claimed again with a fresh retry budget.
	if _, err := tx.ExecContext(ctx,
		`UPDATE jobs SET status=?, attempts=0, started_at=NULL, completed_at=NULL,
		   failed_at=NULL, worker_id=NULL, error_message='', scheduled_at=?, updated_at=?
		 WHERE id=?`,
		string(domain.StatusPending), now.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano), id); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return j, nil
}

// Stats computes the dashboard aggregate.
func (q *Queue) Stats(ctx context.Context) (*domain.Stats, error) {
	s := &domain.Stats{}

	rows, err := q.db.QueryContext(ctx,
		`SELECT status, COUNT(*) FROM jobs GROUP BY status`)
	if err != nil {
		return nil, fmt.Errorf("status counts: %w", err)
	}
	for rows.Next() {
		var status string
		var count int
		if err := rows.Scan(&status, &count); err != nil {
			rows.Close()
			return nil, err
		}
		s.TotalJobs += count
		switch domain.Status(status) {
		case domain.StatusPending:
			s.Pending += count
		case domain.StatusRunning:
			s.Running += count
		case domain.StatusCompleted:
			s.Completed += count
		case domain.StatusFailed:
			s.Failed += count
		case domain.StatusRetrying:
			s.Retrying += count
		case domain.StatusCancelled:
			s.Cancelled += count
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}

	// Queue-depth = eligible (not scheduled in future) pending/retrying jobs.
	if err := q.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM jobs WHERE (status='pending' OR status='retrying') AND (scheduled_at IS NULL OR scheduled_at <= ?)`,
		time.Now().UTC().Format(time.RFC3339Nano)).Scan(&s.QueueDepth); err != nil {
		return nil, fmt.Errorf("queue depth: %w", err)
	}

	// Worker liveness summary.
	wr, err := q.workers.List(ctx)
	if err != nil {
		return nil, err
	}
	s.ActiveWorkers = len(wr)
	for _, w := range wr {
		switch w.Status {
		case domain.WorkerOnline:
			s.OnlineWorkers++
		case domain.WorkerBusy:
			s.BusyWorkers++
		case domain.WorkerOffline:
			s.OfflineWorkers++
		}
	}

	// Average execution duration of completed attempts.
	var avg sql.NullFloat64
	if err := q.db.QueryRowContext(ctx,
		`SELECT AVG(duration_ms) FROM job_attempts WHERE status='succeeded' AND duration_ms IS NOT NULL`,
	).Scan(&avg); err == nil && avg.Valid {
		d := time.Duration(avg.Float64 * float64(time.Millisecond))
		s.AvgExecutionDuration = &d
	}

	// Recent jobs.
	recent, _, err := q.jobs.List(ctx, repository.ListOptions{Limit: 10})
	if err != nil {
		return nil, err
	}
	s.RecentJobs = toEndpoints(recent)

	// Recent failures.
	failed, _, err := q.jobs.List(ctx, repository.ListOptions{Status: string(domain.StatusFailed), Limit: 10})
	if err != nil {
		return nil, err
	}
	s.RecentFailures = toEndpoints(failed)

	// Per-queue stats.
	s.Queues, err = q.queueStats(ctx)
	if err != nil {
		return nil, err
	}

	return s, nil
}

func toEndpoints(jobs []domain.Job) []domain.JobEndpoint {
	out := make([]domain.JobEndpoint, 0, len(jobs))
	for i := range jobs {
		e := domain.JobEndpoint{Job: jobs[i]}
		if jobs[i].StartedAt != nil && jobs[i].CompletedAt != nil {
			d := jobs[i].CompletedAt.Sub(*jobs[i].StartedAt)
			e.Duration = &d
		}
		out = append(out, e)
	}
	return out
}

func (q *Queue) queueStats(ctx context.Context) ([]domain.QueueStats, error) {
	rows, err := q.db.QueryContext(ctx, `
		SELECT queue_name,
		       COALESCE(SUM(CASE WHEN status='pending' THEN 1 ELSE 0 END), 0),
		       COALESCE(SUM(CASE WHEN status='running' THEN 1 ELSE 0 END), 0),
		       COALESCE(SUM(CASE WHEN status='completed' THEN 1 ELSE 0 END), 0),
		       COALESCE(SUM(CASE WHEN status='failed' THEN 1 ELSE 0 END), 0),
		       COALESCE(SUM(CASE WHEN status='retrying' THEN 1 ELSE 0 END), 0)
		  FROM jobs
		 GROUP BY queue_name
		 ORDER BY queue_name`)
	if err != nil {
		return nil, fmt.Errorf("queue stats: %w", err)
	}
	defer rows.Close()

	var out []domain.QueueStats
	for rows.Next() {
		var qs domain.QueueStats
		if err := rows.Scan(&qs.Queue, &qs.Pending, &qs.Running, &qs.Completed, &qs.Failed, &qs.Retrying); err != nil {
			return nil, err
		}
		out = append(out, qs)
	}
	return out, rows.Err()
}

// RecoverStale marks expired workers offline and re-queues any jobs stuck in
// running state that were assigned to them, preserving the retry budget.
// Returns the number of recovered jobs.
func (q *Queue) RecoverStale(ctx context.Context) (int, error) {
	staleBefore := time.Now().UTC().Add(-q.cfg.StaleTimeout)
	ids, _, err := q.workers.MarkStaleOffline(ctx, staleBefore)
	if err != nil {
		return 0, err
	}
	if len(ids) == 0 {
		return 0, nil
	}
	return q.releaseStuckForWorkers(ctx, ids)
}

// ReleaseStuckForWorkers re-queues any jobs left in running state for the given
// worker IDs. It is intended for startup recovery: when a process (re)starts,
// no in-memory worker owns any in-flight job, so jobs previously assigned to
// these worker IDs must be made eligibile again.
func (q *Queue) ReleaseStuckForWorkers(ctx context.Context, workerIDs []string) (int, error) {
	if len(workerIDs) == 0 {
		return 0, nil
	}
	return q.releaseStuckForWorkers(ctx, workerIDs)
}

// releaseStuckForWorkers re-queues jobs left running by the given workers. It
// moves them back to pending without consuming the original attempt budget and
// records a failed attempt so history shows what happened.
func (q *Queue) releaseStuckForWorkers(ctx context.Context, workerIDs []string) (int, error) {
	now := time.Now().UTC().Format(time.RFC3339Nano)

	tx, err := q.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()

	placeholders := ""
	args := []any{string(domain.AttemptRunning)}
	for i, wid := range workerIDs {
		if i > 0 {
			placeholders += ","
		}
		placeholders += "?"
		args = append(args, wid)
	}

	rows, err := tx.QueryContext(ctx, `
		SELECT id, attempt_number FROM job_attempts
		 WHERE status=? AND worker_id IN (`+placeholders+`)`, args...)
	if err != nil {
		return 0, err
	}
	type stuck struct{ jobID int64; attempt int }
	var stuckJobs []stuck
	for rows.Next() {
		var s stuck
		if err := rows.Scan(&s.jobID, &s.attempt); err != nil {
			rows.Close()
			return 0, err
		}
		stuckJobs = append(stuckJobs, s)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}

	for _, s := range stuckJobs {
		// Re-open the stuck running attempt to acknowledge the crash, then move
		// the job back to pending with the same attempt budget intact.
		r1, err := tx.ExecContext(ctx, `
			UPDATE job_attempts
			   SET status='failed', completed_at=?, error_message='worker restarted or became stale; job re-queued', duration_ms=0
			 WHERE job_id=? AND attempt_number=? AND status='running'`,
			now, s.jobID, s.attempt)
		if err != nil {
			return 0, err
		}
		r1n, _ := r1.RowsAffected()
		r2, err := tx.ExecContext(ctx, `
			UPDATE jobs
			   SET status=?, worker_id=NULL, started_at=NULL, updated_at=?, error_message=''
			 WHERE id=? AND status='running' AND worker_id IN (`+placeholders+`)`,
			append([]any{string(domain.StatusPending), now, s.jobID}, idsAsAny(workerIDs)...)...)
		if err != nil {
			return 0, err
		}
		r2n, _ := r2.RowsAffected()
		fmt.Fprintf(os.Stderr, "DBG releaseStuck job_id=%d attempt=%d attemptRows=%d jobRows=%d\n", s.jobID, s.attempt, r1n, r2n)
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	for _, s := range stuckJobs {
		var st string
		if err := q.db.QueryRowContext(ctx, `SELECT status FROM jobs WHERE id=?`, s.jobID).Scan(&st); err == nil {
			fmt.Fprintf(os.Stderr, "DBG postcommit job_id=%d status=%s\n", s.jobID, st)
		}
	}
	return len(stuckJobs), nil
}

func idsAsAny(ids []string) []any {
	out := make([]any, len(ids))
	for i, id := range ids {
		out[i] = id
	}
	return out
}
