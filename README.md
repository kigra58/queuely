# Job Distributed

A distributed job queue built in Go with SQLite persistence, concurrent workers,
retry/recovery behavior, a JSON HTTP API, and a Datastar server-driven web UI.

It is a developer/infrastructure tool: create jobs, queue them, execute them through
a worker pool, retry failures, cancel queued work, inspect execution history, and
watch queue/worker health in a single dashboard.

## Table of Contents

- [What it does](#what-it-does)
- [Architecture](#architecture)
- [How jobs move through the system](#how-jobs-move-through-the-system)
- [Worker architecture](#worker-architecture)
- [Job states](#job-states)
- [Retry mechanism](#retry-mechanism)
- [Stale worker recovery](#stale-worker-recovery)
- [Database schema](#database-schema)
- [HTTP API](#http-api)
- [Configuration](#configuration)
- [Getting started](#getting-started)
- [Running tests](#running-tests)
- [Project structure](#project-structure)
- [Future improvements](#future-improvements)

---

## What it does

- **Create jobs** with a JSON payload, priority, retry budget, named queue, optional
  scheduled time, and one of several registered job types.
- **Execute jobs** through a configurable worker pool that claims work atomically.
- **Retry failed jobs** automatically with exponential backoff, or manually.
- **Cancel queued jobs** when it is logically valid.
- **Track everything** — every attempt is recorded, so you can see which worker ran a
  job, how long it took, and why it failed.
- **Recover from crashes** — stale workers are detected, stuck jobs are re-queued, and
  restarts release jobs left `running` by a previous process.
- **Operate it** via a JSON API and a Datastar-driven web dashboard.

### Job types

| Type               | Description                                                          |
| ------------------ | -------------------------------------------------------------------- |
| `email`            | Simulates sending an email.                                          |
| `report`           | Simulates generating a report; set `fail_with` to force a failure.   |
| `image_processing` | Simulates resizing / processing an image.                            |
| `webhook`          | Simulates delivering an HTTP webhook.                                |
| `sleep`            | Development/testing job that waits for a configurable duration (ms). |

Job handlers implement a single interface and are registered by type in a registry —
HTTP handlers contain no job-specific execution logic.

```go
type JobHandler interface {
    Handle(ctx context.Context, job domain.Job) error
}
```

---

## Architecture

Layered, with a clear separation of concerns:

```mermaid
flowchart TB
    subgraph HTTP
        API[JSON API<br/>/api/*]
        Pages[Web UI<br/>/jobs, /workers, /queues]
        Middleware[Recover / Logger / RequestID / Security]
    end

    Queue[Queue service<br/>create, claim, complete, fail, cancel, retry, stats]

    Pool[Worker Pool<br/>N goroutines + heartbeat]
    Registry[Job Handler Registry]

    subgraph Data
        JobRepo[(Job Repository)]
        WorkerRepo[(Worker Repository)]
        SQLite[(SQLite / WAL)]
    end

    HTTP --> Middleware
    Middleware --> API
    Middleware --> Pages
    API --> Queue
    Pages --> Queue
    Queue --> JobRepo
    Queue --> WorkerRepo
    Pool --> Queue
    Pool --> Registry
    JobRepo --> SQLite
    WorkerRepo --> SQLite
```

The layers:

1. **HTTP** — handlers and middleware. HTTP handlers never touch SQL.
2. **Handlers** — map requests to domain operations and map domain errors to HTTP
   status codes.
3. **Queue service** — the orchestration layer: create/claim/complete/fail/cancel/retry
   and stats, including the atomic claim transaction and recovery.
4. **Worker pool** — registers workers, sends heartbeats, claims jobs, executes them
   through the handler registry, and updates job state.
5. **Repositories** — persistence only; no business logic.
6. **SQLite** — the single durable source of truth.

Key properties:

- Workers know nothing about HTTP.
- Job handlers know nothing about the database.
- The server is the source of truth; Datastar UI is server-driven.

---

## How jobs move through the system

```mermaid
stateDiagram-v2
    [*] --> pending: create
    pending --> running: worker claims
    pending --> cancelled: cancel
    running --> completed: handler succeeds
    running --> retrying: handler fails, retries remain
    running --> failed: handler fails, no retries left
    retrying --> pending: backoff elapsed
    retrying --> cancelled: cancel
    failed --> pending: manual retry
    completed --> [*]
    failed --> [*]
    cancelled --> [*]
```

Transitions are enforced by a typed state machine (`internal/domain/models.go`); invalid
transitions are rejected with `ErrInvalidState`. A scheduled job (`scheduled_at` in the
future) is only claimed once `scheduled_at <= now`.

Claiming is atomic: a worker finds an eligible job, reserves it, assigns itself, and
increments the attempt counter inside a **single SQLite write transaction**. Two workers
can never execute the same job — the second transaction can only see the job after the
first has committed the `running` state, and the guarded `UPDATE ... WHERE status='pending'`
cannot match it.

---

## Worker architecture

- A fixed **worker pool** (`WORKER_COUNT`, default 4) runs `N` pollers, each in its own
  goroutine — concurrency is bounded, not one-goroutine-per-job.
- Each physical worker registers itself in the `workers` table and sends a **heartbeat**
  every `WORKER_HEARTBEAT_INTERVAL` (default 5s).
- Pollers claim the next eligible job for their configured queues
  (`WORKER_QUEUES`, e.g. `default,emails`), ordered by `priority DESC, id ASC`
  while scheduled-at is respected, so priority influences selection without starving
  low-priority jobs.
- On context cancellation, workers mark themselves offline, stop polling, and let
  in-flight jobs finish before exiting.
- On startup, the pool releases any jobs left `running` by its own worker IDs from a
  previous process before polling begins (see [Stale worker recovery](#stale-worker-recovery)).

---

## Database schema

SQLite is used with WAL journal mode, foreign keys enabled, a 5s busy timeout, and a
small connection pool sized for concurrent transactions (`internal/database/database.go`).
Migrations are embedded in the binary and applied automatically at startup, tracked
in a `schema_migrations` table.

| Table         | Purpose                                                          |
| ------------- | ---------------------------------------------------------------- |
| `jobs`        | The job record: queue, type, JSON payload, status, priority, attempts, `max_attempts`, timestamps, `worker_id`, error message. |
| `job_attempts`| Execution history — one row per attempt: worker, times, status, error, duration. |
| `workers`     | Worker registrations: hostname, status, heartbeat, current job, processed/failed counters. |

Indexes (migration `002_indexes.sql`) support the hot paths: the atomic claim query
(`status, queue_name, scheduled_at, priority DESC, id ASC`), status/queue/type/created
filtering, worker lookup for recovery, attempt history, and heartbeat-based liveness.

---

## Retry mechanism

```text
max_attempts = 3

attempt 1 fails  -> status=retrying, scheduled_at = now + 1 * base_delay
attempt 2 fails  -> status=retrying, scheduled_at = now + 2 * base_delay
attempt 3 fails  -> status=failed (permanently)
```

- Backoff is exponential-multiplicative in the attempt count
  (`JOB_RETRY_BASE_DELAY`, default 1s, so delays are 1s, 2s, 3s, ...).
- Retries are schedulable, never busy-looped: the job returns to `pending` with a future
  `scheduled_at` and workers ignore it until that time.
- Each failed attempt is recorded in `job_attempts` so execution history remains.
- A permanently failed job can be manually retried from the UI or API
  (`POST /api/jobs/{id}/retry`), which resets the retry budget.
- Cancellation is only allowed for `pending` and `retrying` jobs.

---

## Stale worker recovery

Workers only hold in-memory state; jobs are the durable truth. If a worker crashes:

1. Its heartbeat stops updating `last_heartbeat_at`.
2. The recovery loop (every 10s) marks any worker whose heartbeat is older than
   `WORKER_STALE_TIMEOUT` (default 15s) as `offline`.
3. Jobs left in `running` state for those workers are re-queued back to `pending`
   **without consuming the attempt budget**, and a `failed` attempt row records what
   happened (`worker restarted or became stale; job re-queued`).
4. On restart, the pool performs the same release for its own worker IDs before polling,
   so a crashed process can never permanently block a job.

Recovery runs inside a transaction to keep the worker/attempt/job updates consistent.

---

## HTTP API

JSON endpoints (HTML pages live under the same paths without `/api`):

```text
GET    /api/jobs                 List jobs (filters: status, queue, type, search, limit, offset)
POST   /api/jobs                 Create a job
GET    /api/jobs/{id}            Job detail + attempt history
POST   /api/jobs/{id}/retry      Re-queue a failed job
POST   /api/jobs/{id}/cancel     Cancel a pending/retrying job
GET    /api/workers              List workers
GET    /api/workers/{id}         Single worker
GET    /api/stats                Dashboard aggregates
```

Example create request:

```bash
curl -X POST http://localhost:8080/api/jobs \
  -H 'Content-Type: application/json' \
  -d '{
        "queue": "emails",
        "type": "email",
        "payload": {"to": "user@example.com", "subject": "Welcome", "body": "Hello"},
        "priority": 100,
        "max_attempts": 3
      }'
```

Errors are structured `{"error": "..."}` with appropriate status codes; internal/SQL
errors are never leaked to callers.

---

## Configuration

All configuration is via environment variables with sensible defaults; invalid config
fails fast at startup.

| Variable                      | Default    | Description                                    |
| ----------------------------- | ---------- | ---------------------------------------------- |
| `APP_ENV`                     | development| Application environment.                        |
| `HTTP_ADDR`                   | `:8080`    | HTTP listen address.                           |
| `DATABASE_PATH`               | `./data/jobs.db` | SQLite database file.                   |
| `WORKER_COUNT`                | `4`        | Number of worker goroutines.                   |
| `WORKER_QUEUES`               | `default`  | Comma-separated queues workers poll.           |
| `WORKER_HEARTBEAT_INTERVAL`   | `5s`       | Heartbeat interval.                            |
| `WORKER_STALE_TIMEOUT`        | `15s`      | Heartbeat age before a worker is stale.        |
| `JOB_POLL_INTERVAL`           | `500ms`    | Worker polling interval.                       |
| `JOB_DEFAULT_MAX_ATTEMPTS`    | `3`        | Default retry budget for new jobs.             |
| `JOB_RETRY_BASE_DELAY`        | `1s`       | Base delay for exponential backoff.            |
| `SEED_DATA`                   | *(off)*    | `true` to insert demo jobs (dev only).         |

---

## Getting started

Requirements: Go 1.27+ (matching `go.mod`). No other runtime dependencies; the SQLite
driver is pure Go (`modernc.org/sqlite`).

```bash
# Install / verify dependencies
go mod download

# Run with seed data and demo jobs (development)
SEED_DATA=true go run ./cmd/server

# Run without seed data
go run ./cmd/server
```

Then open http://localhost:8080.

The dashboard shows queue health at a glance (job counts by state, worker liveness,
per-queue depth, recent jobs, recent failures) with full list/detail/create pages behind
the **Jobs**, **Queues**, and **Workers** navigation.

> Note: a `Makefile` and `.env.example` are planned but not yet present; the commands
> above are the direct equivalents.

---

## Running tests

```bash
go test ./...
go test -race ./...
```

The race detector is a hard requirement for this project — tests must pass clean under
`go test -race ./...`.

---

## Project structure

```text
cmd/
    server/
        main.go            # entrypoint: config, app, signals, graceful shutdown
    q/
        main.go            # small read-only DB inspector (dev helper)
internal/
    config/                # env-driven configuration + validation
    database/              # SQLite open, pool, embedded migrations
    domain/                # models, statuses, state machine, domain errors
    jobs/                  # JobHandler interface + registry + demo handlers
    queue/                 # orchestration: create/claim/complete/fail/retry/stats/recovery
    worker/                # worker pool, heartbeat, polling, execution
    repository/            # job + worker persistence
    service/               # demo seed data
    http/
        handlers/          # JSON API + HTML page handlers
        middleware/        # recover, logger, request ID, security headers
    templates/             # Go html/template files (dashboard, jobs, workers, queues)
web/
    static/                # CSS
migrations/                # versioned SQL migrations (embedded copy in internal/database/migrations)
data/                      # runtime SQLite files (gitignored / local)
prd.md                     # original product requirements
```

---

## Future improvements

- Proper `Makefile` targets (`make run`, `test`, `race`, `fmt`, `lint`, `migrate`) and a
  `.env.example`.
- Worker file descriptor / graceful job-drain configuration and per-worker concurrency caps.
- Metrics endpoint (e.g. Prometheus) on top of the existing aggregates.
- Queues beyond the current hard-coded set surfaced as first-class records.
- Authentication/authorization before exposing the server beyond localhost.
- More job types and richer payload validation per type.
- CLI tool for managing the queue from the terminal (replacing the `cmd/q` inspector).