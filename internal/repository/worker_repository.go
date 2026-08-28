package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/jobqueue/job-distributed/internal/domain"
)

// WorkerRepository provides persistence for worker registrations.
type WorkerRepository struct {
	db *sql.DB
}

// NewWorkerRepository builds a WorkerRepository over the given database.
func NewWorkerRepository(db *sql.DB) *WorkerRepository {
	return &WorkerRepository{db: db}
}

// Upsert registers or refreshes a worker's liveness record.
func (r *WorkerRepository) Upsert(ctx context.Context, w domain.Worker) error {
	_, err := r.db.ExecContext(ctx, `
		INSERT INTO workers (id, hostname, status, started_at, last_heartbeat_at,
		                     current_job_id, jobs_processed, jobs_failed)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			hostname=excluded.hostname,
			status=excluded.status,
			last_heartbeat_at=excluded.last_heartbeat_at,
			current_job_id=excluded.current_job_id,
			jobs_processed=excluded.jobs_processed,
			jobs_failed=excluded.jobs_failed`,
		w.ID, w.Hostname, string(w.Status), w.StartedAt.UTC().Format(timeLayout),
		w.LastHeartbeat.UTC().Format(timeLayout), nullOrInt64(w.CurrentJobID),
		w.JobsProcessed, w.JobsFailed)
	if err != nil {
		return fmt.Errorf("upsert worker: %w", err)
	}
	return nil
}

func nullOrInt64(p *int64) any {
	if p == nil {
		return nil
	}
	return *p
}

// Heartbeat updates a worker's liveness timestamp and current job.
func (r *WorkerRepository) Heartbeat(ctx context.Context, workerID string, currentJobID *int64, status domain.WorkerStatus) error {
	_, err := r.db.ExecContext(ctx, `
		UPDATE workers SET last_heartbeat_at=?, current_job_id=?, status=?
		 WHERE id=?`,
		time.Now().UTC().Format(timeLayout), nullOrInt64(currentJobID), string(status), workerID)
	if err != nil {
		return fmt.Errorf("heartbeat: %w", err)
	}
	return nil
}

// MarkOffline flags all workers whose heartbeats are older than the timeout as offline.
// It returns the number marked and any IDs of workers previously marked busy/online.
func (r *WorkerRepository) MarkStaleOffline(ctx context.Context, staleBefore time.Time) ([]string, int, error) {
	var ids []string
	var count int
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, 0, fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	rows, err := tx.QueryContext(ctx, `
		SELECT id FROM workers
		 WHERE (status='online' OR status='busy') AND last_heartbeat_at < ?`,
		staleBefore.UTC().Format(timeLayout))
	if err != nil {
		return nil, 0, fmt.Errorf("select stale: %w", err)
	}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, 0, fmt.Errorf("scan stale: %w", err)
		}
		ids = append(ids, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}

	if len(ids) > 0 {
		placeholders := ""
		args := []any{string(domain.WorkerOffline), time.Now().UTC().Format(timeLayout)}
		for i, id := range ids {
			if i > 0 {
				placeholders += ","
			}
			placeholders += "?"
			args = append(args, id)
		}
		res, err := tx.ExecContext(ctx,
			`UPDATE workers SET status=?, last_heartbeat_at=? WHERE id IN (`+placeholders+`)`,
			args...)
		if err != nil {
			return nil, 0, fmt.Errorf("mark offline: %w", err)
		}
		if n, err := res.RowsAffected(); err == nil {
			count = int(n)
		}
	}

	if err := tx.Commit(); err != nil {
		return nil, 0, fmt.Errorf("commit: %w", err)
	}
	return ids, count, nil
}

func scanWorker(row interface{ Scan(...any) error }) (*domain.Worker, error) {
	var (
		w       domain.Worker
		lastHB  sql.NullString
		started sql.NullString
		current sql.NullInt64
	)
	if err := row.Scan(&w.ID, &w.Hostname, &w.Status, &started,
		&lastHB, &current, &w.JobsProcessed, &w.JobsFailed); err != nil {
		return nil, err
	}
	if t := timePtr(started); t != nil {
		w.StartedAt = *t
	}
	if t := timePtr(lastHB); t != nil {
		w.LastHeartbeat = *t
	}
	w.CurrentJobID = intPtr(current)
	return &w, nil
}

const workerColumns = `id, hostname, status, started_at, last_heartbeat_at,
	current_job_id, jobs_processed, jobs_failed`

// List returns all registered workers.
func (r *WorkerRepository) List(ctx context.Context) ([]domain.Worker, error) {
	rows, err := r.db.QueryContext(ctx, `SELECT `+workerColumns+` FROM workers ORDER BY started_at ASC`)
	if err != nil {
		return nil, fmt.Errorf("list workers: %w", err)
	}
	defer rows.Close()

	var out []domain.Worker
	for rows.Next() {
		w, err := scanWorker(rows)
		if err != nil {
			return nil, fmt.Errorf("scan worker: %w", err)
		}
		out = append(out, *w)
	}
	return out, rows.Err()
}

// Get returns a single worker by ID.
func (r *WorkerRepository) Get(ctx context.Context, id string) (*domain.Worker, error) {
	row := r.db.QueryRowContext(ctx, `SELECT `+workerColumns+` FROM workers WHERE id=?`, id)
	w, err := scanWorker(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, domain.ErrWorkerNotFound
		}
		return nil, fmt.Errorf("get worker: %w", err)
	}
	return w, nil
}

// IncrementOutcome increments the processed or failed counter for a worker.
func (r *WorkerRepository) IncrementOutcome(ctx context.Context, workerID string, failed bool) error {
	col := "jobs_processed"
	if failed {
		col = "jobs_failed"
	}
	if _, err := r.db.ExecContext(ctx,
		`UPDATE workers SET `+col+` = `+col+` + 1 WHERE id=?`, workerID); err != nil {
		return fmt.Errorf("increment %s: %w", col, err)
	}
	return nil
}
