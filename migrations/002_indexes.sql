-- 002_indexes.sql
-- Indexes supporting the job queue hot paths.

-- Pending + scheduled jobs, ordered by priority then creation time,
-- scoped per queue. This powers the atomic claim query.
CREATE INDEX IF NOT EXISTS idx_jobs_claim
    ON jobs (status, queue_name, scheduled_at, priority DESC, id ASC);

-- Status filtering for list pages / dashboards.
CREATE INDEX IF NOT EXISTS idx_jobs_status ON jobs (status);
CREATE INDEX IF NOT EXISTS idx_jobs_queue   ON jobs (queue_name);
CREATE INDEX IF NOT EXISTS idx_jobs_type    ON jobs (job_type);
CREATE INDEX IF NOT EXISTS idx_jobs_created ON jobs (created_at DESC);

-- Lookup of jobs currently assigned to a worker (stale worker recovery).
CREATE INDEX IF NOT EXISTS idx_jobs_worker  ON jobs (worker_id, status);

-- Execution history lookup.
CREATE INDEX IF NOT EXISTS idx_attempts_job  ON job_attempts (job_id, attempt_number);

-- Recent heartbeat lookup for worker liveness.
CREATE INDEX IF NOT EXISTS idx_workers_heartbeat ON workers (last_heartbeat_at);
