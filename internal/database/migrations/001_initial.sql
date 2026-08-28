-- 001_initial.sql
-- Initial schema for the distributed job queue.

CREATE TABLE IF NOT EXISTS jobs (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    queue_name    TEXT    NOT NULL,
    job_type      TEXT    NOT NULL,
    payload       TEXT    NOT NULL,
    status        TEXT    NOT NULL,
    priority      INTEGER NOT NULL DEFAULT 0,
    attempts      INTEGER NOT NULL DEFAULT 0,
    max_attempts  INTEGER NOT NULL DEFAULT 3,
    scheduled_at  TEXT,
    started_at    TEXT,
    completed_at  TEXT,
    failed_at     TEXT,
    worker_id     TEXT,
    error_message TEXT    NOT NULL DEFAULT '',
    created_at    TEXT    NOT NULL,
    updated_at    TEXT    NOT NULL
);

CREATE TABLE IF NOT EXISTS job_attempts (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id         INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    worker_id      TEXT    NOT NULL,
    attempt_number INTEGER NOT NULL,
    started_at     TEXT    NOT NULL,
    completed_at   TEXT,
    status         TEXT    NOT NULL,
    error_message  TEXT    NOT NULL DEFAULT '',
    duration_ms    INTEGER
);

CREATE TABLE IF NOT EXISTS workers (
    id                TEXT    PRIMARY KEY,
    hostname          TEXT    NOT NULL,
    status            TEXT    NOT NULL DEFAULT 'online',
    started_at        TEXT    NOT NULL,
    last_heartbeat_at TEXT    NOT NULL,
    current_job_id    INTEGER,
    jobs_processed    INTEGER NOT NULL DEFAULT 0,
    jobs_failed       INTEGER NOT NULL DEFAULT 0
);
