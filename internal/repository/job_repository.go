package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/jobqueue/job-distributed/internal/domain"
)

// constValue can be used to build time.Time scan helpers.
const timeLayout = time.RFC3339Nano

// JobRepository provides persistence for jobs and job attempts.
type JobRepository struct {
	db *sql.DB
}

// NewJobRepository builds a JobRepository backed by the given database.
func NewJobRepository(db *sql.DB) *JobRepository {
	return &JobRepository{db: db}
}

// timePtr returns a scanned nullable time pointer.
func timePtr(t sql.NullString) *time.Time {
	if !t.Valid || t.String == "" {
		return nil
	}
	parsed, err := time.Parse(timeLayout, t.String)
	if err != nil {
		return nil
	}
	return &parsed
}

func strPtr(s sql.NullString) *string {
	if !s.Valid {
		return nil
	}
	return &s.String
}

func intPtr(n sql.NullInt64) *int64 {
	if !n.Valid {
		return nil
	}
	return &n.Int64
}

// scanJob scans a full job row using the column order defined by jobColumns.
func scanJob(row interface{ Scan(...any) error }) (*domain.Job, error) {
	var (
		j                                  domain.Job
		scheduled, started, completed, failed, created, updated sql.NullString
		workerID                                                    sql.NullString
	)
	if err := row.Scan(
		&j.ID, &j.QueueName, &j.JobType, &j.Payload, &j.Status,
		&j.Priority, &j.Attempts, &j.MaxAttempts,
		&scheduled, &started, &completed, &failed, &workerID,
		&j.ErrorMessage, &created, &updated,
	); err != nil {
		return nil, err
	}
	j.ScheduledAt = timePtr(scheduled)
	j.StartedAt = timePtr(started)
	j.CompletedAt = timePtr(completed)
	j.FailedAt = timePtr(failed)
	j.WorkerID = strPtr(workerID)
	if t := timePtr(created); t != nil {
		j.CreatedAt = *t
	}
	if t := timePtr(updated); t != nil {
		j.UpdatedAt = *t
	}
	return &j, nil
}

const jobColumns = `id, queue_name, job_type, payload, status, priority, attempts,
	max_attempts, scheduled_at, started_at, completed_at, failed_at, worker_id,
	error_message, created_at, updated_at`

// Create inserts a new job and returns the assigned ID.
func (r *JobRepository) Create(ctx context.Context, j *domain.Job) error {
	now := time.Now().UTC().Format(timeLayout)
	res, err := r.db.ExecContext(ctx, `
		INSERT INTO jobs (
			queue_name, job_type, payload, status, priority, attempts, max_attempts,
			scheduled_at, started_at, completed_at, failed_at, worker_id, error_message,
			created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		j.QueueName, j.JobType, j.Payload, string(j.Status), j.Priority, j.Attempts, j.MaxAttempts,
		nullOrTime(j.ScheduledAt), nullOrTime(j.StartedAt), nullOrTime(j.CompletedAt),
		nullOrTime(j.FailedAt), nullOrString(j.WorkerID), j.ErrorMessage,
		now, now,
	)
	if err != nil {
		return fmt.Errorf("create job: %w", err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		return fmt.Errorf("create job id: %w", err)
	}
	j.ID = id
	return nil
}

// Get fetches a single job by ID.
func (r *JobRepository) Get(ctx context.Context, id int64) (*domain.Job, error) {
	row := r.db.QueryRowContext(ctx, `SELECT `+jobColumns+` FROM jobs WHERE id = ?`, id)
	j, err := scanJob(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, domain.ErrJobNotFound
		}
		return nil, fmt.Errorf("get job: %w", err)
	}
	return j, nil
}

func nullOrString(p *string) any {
	if p == nil {
		return nil
	}
	return *p
}

func nullOrTime(p *time.Time) any {
	if p == nil {
		return nil
	}
	return p.UTC().Format(timeLayout)
}

// ListOptions controls job listing/filtering.
type ListOptions struct {
	Status    string
	Queue     string
	JobType   string
	Search    string
	WorkerID  string
	Offset    int
	Limit     int
}

// List returns jobs matching the given filters, newest first.
func (r *JobRepository) List(ctx context.Context, o ListOptions) ([]domain.Job, int, error) {
	where := []string{"1=1"}
	args := []any{}

	if o.Status != "" {
		if !domain.ValidStatus(domain.Status(o.Status)) {
			return nil, 0, fmt.Errorf("%w: status %q", domain.ErrInvalidRequest, o.Status)
		}
		where = append(where, "status = ?")
		args = append(args, o.Status)
	}
	if o.Queue != "" {
		where = append(where, "queue_name = ?")
		args = append(args, o.Queue)
	}
	if o.JobType != "" {
		where = append(where, "job_type = ?")
		args = append(args, o.JobType)
	}
	if o.Search != "" {
		where = append(where, "(payload LIKE ? OR json_extract(payload, '$') LIKE ?)")
		like := "%" + o.Search + "%"
		args = append(args, like, like)
	}
	if o.WorkerID != "" {
		where = append(where, "worker_id = ?")
		args = append(args, o.WorkerID)
	}

	whereSQL := " WHERE " + joinWhere(where)

	var total int
	if err := r.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM jobs`+whereSQL, args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count jobs: %w", err)
	}

	limit := o.Limit
	if limit <= 0 {
		limit = 20
	}
	if limit > 200 {
		limit = 200
	}
	if o.Offset < 0 {
		o.Offset = 0
	}

	rows, err := r.db.QueryContext(ctx,
		`SELECT `+jobColumns+` FROM jobs`+whereSQL+
			` ORDER BY created_at DESC, id DESC LIMIT ? OFFSET ?`,
		append(args, limit, o.Offset)...)
	if err != nil {
		return nil, 0, fmt.Errorf("list jobs: %w", err)
	}
	defer rows.Close()

	jobs := make([]domain.Job, 0, limit)
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, 0, fmt.Errorf("scan job: %w", err)
		}
		jobs = append(jobs, *j)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("list jobs rows: %w", err)
	}
	return jobs, total, nil
}

func joinWhere(parts []string) string {
	out := parts[0]
	for _, p := range parts[1:] {
		out += " AND " + p
	}
	return out
}

// UpdateStatusAndReschedule atomically updates a job's status and error message,
// marking an attempt record as complete in the same transaction.
type AttemptRecord struct {
	JobID         int64
	WorkerID      string
	AttemptNumber int
	StartedAt     time.Time
}

// MarkAttemptComplete transitions a job to a new status and closes the attempt.
// It is used for completed / failed-with-more-retries outcomes.
func (r *JobRepository) MarkAttemptComplete(ctx context.Context, jobID int64, attempt AttemptRecord, newStatus domain.Status, errorMessage string, durationMs int64) error {
	now := time.Now().UTC()
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// Optimistic concurrency guard: only proceed if the job is actually running.
	res, err := tx.ExecContext(ctx,
		`UPDATE jobs SET status=?, updated_at=?, error_message=?,
		   completed_at=CASE WHEN ?=1 THEN ? ELSE completed_at END,
		   failed_at=CASE WHEN ?=2 THEN ? ELSE failed_at END,
		   worker_id=NULL
		 WHERE id=? AND status='running'`,
		string(newStatus), now.Format(timeLayout), errorMessage,
		boolInt(newStatus == domain.StatusCompleted), now.Format(timeLayout),
		boolInt(newStatus == domain.StatusFailed), now.Format(timeLayout),
		jobID,
	)
	if err != nil {
		return fmt.Errorf("update job: %w", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		// Not running anymore (e.g. cancelled concurrently). Don't touch attempts.
		return domain.ErrInvalidState
	}

	if _, err := tx.ExecContext(ctx, `
		UPDATE job_attempts
		   SET completed_at=?, status=?, error_message=?, duration_ms=?
		 WHERE job_id=? AND attempt_number=?`,
		now.Format(timeLayout), string(attemptStatusFor(newStatus)), errorMessage,
		durationMs, jobID, attempt.AttemptNumber); err != nil {
		return fmt.Errorf("update attempt: %w", err)
	}

	return tx.Commit()
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func attemptStatusFor(s domain.Status) domain.AttemptStatus {
	switch s {
	case domain.StatusCompleted:
		return domain.AttemptSucceeded
	case domain.StatusFailed:
		return domain.AttemptFailed
	case domain.StatusRetrying:
		return domain.AttemptFailed
	default:
		return domain.AttemptFailed
	}
}

// PermanentlyFail marks a job as permanently failed after exhausting retries.
func (r *JobRepository) PermanentlyFail(ctx context.Context, jobID int64, attempt AttemptRecord, errorMessage string, durationMs int64) error {
	now := time.Now().UTC().Format(timeLayout)
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	res, err := tx.ExecContext(ctx,
		`UPDATE jobs SET status=?, updated_at=?, failed_at=?, error_message=?, worker_id=NULL
		 WHERE id=? AND status='running'`,
		string(domain.StatusFailed), now, now, errorMessage, jobID)
	if err != nil {
		return fmt.Errorf("update job: %w", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return domain.ErrInvalidState
	}

	if _, err := tx.ExecContext(ctx, `
		UPDATE job_attempts SET completed_at=?, status='failed', error_message=?, duration_ms=?
		 WHERE job_id=? AND attempt_number=?`,
		now, errorMessage, durationMs, jobID, attempt.AttemptNumber); err != nil {
		return fmt.Errorf("update attempt: %w", err)
	}

	return tx.Commit()
}

// RetrySchedules marks a job as retrying at the given time. The job is assumed
// to already be in running status at the time of failure.
func (r *JobRepository) RetrySchedules(ctx context.Context, jobID int64, retryAt time.Time) error {
	now := time.Now().UTC().Format(timeLayout)
	res, err := r.db.ExecContext(ctx,
		`UPDATE jobs SET status=?, updated_at=?, scheduled_at=?, worker_id=NULL
		 WHERE id=? AND status='retrying'`,
		string(domain.StatusPending), now, retryAt.UTC().Format(timeLayout), jobID)
	if err != nil {
		return fmt.Errorf("schedule retry: %w", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return domain.ErrInvalidState
	}
	return nil
}

// CreateAttempt records the start of a job execution attempt.
func (r *JobRepository) CreateAttempt(ctx context.Context, a domain.JobAttempt) error {
	_, err := r.db.ExecContext(ctx, `
		INSERT INTO job_attempts (job_id, worker_id, attempt_number, started_at, status)
		VALUES (?, ?, ?, ?, ?)`,
		a.JobID, a.WorkerID, a.AttemptNumber, a.StartedAt.UTC().Format(timeLayout),
		string(domain.AttemptRunning))
	if err != nil {
		return fmt.Errorf("create attempt: %w", err)
	}
	return nil
}

// Attempts returns the execution history for a job, oldest first.
func (r *JobRepository) Attempts(ctx context.Context, jobID int64) ([]domain.JobAttempt, error) {
	rows, err := r.db.QueryContext(ctx, `
		SELECT id, job_id, worker_id, attempt_number, started_at, completed_at,
		       status, error_message, duration_ms
		  FROM job_attempts WHERE job_id=? ORDER BY attempt_number ASC`, jobID)
	if err != nil {
		return nil, fmt.Errorf("list attempts: %w", err)
	}
	defer rows.Close()

	var out []domain.JobAttempt
	for rows.Next() {
		var (
			a         domain.JobAttempt
			started   sql.NullString
			completed sql.NullString
			dur       sql.NullInt64
		)
		if err := rows.Scan(&a.ID, &a.JobID, &a.WorkerID, &a.AttemptNumber,
			&started, &completed, &a.Status, &a.ErrorMessage, &dur); err != nil {
			return nil, fmt.Errorf("scan attempt: %w", err)
		}
		if t := timePtr(started); t != nil {
			a.StartedAt = *t
		}
		if t := timePtr(completed); t != nil {
			a.CompletedAt = t
		}
		if dur.Valid {
			a.DurationMs = &dur.Int64
		}
		out = append(out, a)
	}
	return out, rows.Err()
}
