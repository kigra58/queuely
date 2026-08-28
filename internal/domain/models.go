package domain

import (
	"errors"
	"fmt"
	"time"
)

// Job Status is a typed representation of the job lifecycle state.
type Status string

const (
	StatusPending   Status = "pending"
	StatusRunning   Status = "running"
	StatusCompleted Status = "completed"
	StatusFailed    Status = "failed"
	StatusRetrying  Status = "retrying"
	StatusCancelled Status = "cancelled"
)

// AllStatuses lists every valid status for filtering and validation.
var AllStatuses = []Status{
	StatusPending,
	StatusRunning,
	StatusCompleted,
	StatusFailed,
	StatusRetrying,
	StatusCancelled,
}

// ValidStatus reports whether s is a recognised job status.
func ValidStatus(s Status) bool {
	for _, v := range AllStatuses {
		if s == v {
			return true
		}
	}
	return false
}

// String returns the string form of the status.
func (s Status) String() string { return string(s) }

// Domain errors used across the application.
var (
	ErrJobNotFound     = errors.New("job not found")
	ErrWorkerNotFound  = errors.New("worker not found")
	ErrInvalidState    = errors.New("invalid state transition")
	ErrInvalidPayload  = errors.New("invalid payload")
	ErrUnknownJobType  = errors.New("unknown job type")
	ErrNoAvailableJob  = errors.New("no available job")
	ErrInvalidRequest  = errors.New("invalid request")
	ErrConflict        = errors.New("conflict")
	ErrBadQueue        = errors.New("invalid queue name")
	ErrBadPriority     = errors.New("invalid priority")
	ErrBadMaxAttempts  = errors.New("invalid max attempts")
	ErrCancelled       = errors.New("job is cancelled")
	ErrPayloadTooLarge = errors.New("payload too large")
)

// jobStateMachine defines the allowed transitions between job states.
var jobStateMachine = map[Status]map[Status]bool{
	StatusPending: {
		StatusRunning:   true, // claimed by worker
		StatusCancelled: true, // user cancelled before execution
	},
	StatusRunning: {
		StatusCompleted: true, // handler succeeded
		StatusFailed:    true, // handler failed, no more retries
		StatusRetrying:  true, // handler failed, will retry later
		StatusCancelled: false,
	},
	StatusRetrying: {
		StatusPending: true, // scheduled for another attempt
		StatusCancelled: true,
	},
	StatusFailed:    {},
	StatusCompleted: {},
	StatusCancelled: {},
}

// canTransition reports whether a job may move from `from` to `to`.
func canTransition(from, to Status) bool {
	if from == to {
		// Idempotent transitions are allowed (e.g. re-marking pending).
		return true
	}
	allowed, ok := jobStateMachine[from]
	if !ok {
		return false
	}
	return allowed[to]
}

// Job is the core persistent record of a unit of work.
type Job struct {
	ID            int64
	QueueName     string
	JobType       string
	Payload       string // raw JSON
	Status        Status
	Priority      int
	Attempts      int
	MaxAttempts   int
	ScheduledAt   *time.Time
	StartedAt     *time.Time
	CompletedAt   *time.Time
	FailedAt      *time.Time
	WorkerID      *string
	ErrorMessage  string
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

// JobEndpoint is a lightweight projection used in list views.
type JobEndpoint struct {
	Job
	Duration *time.Duration
}

// AttemptStatus reflects the outcome of a single execution attempt.
type AttemptStatus string

const (
	AttemptRunning   AttemptStatus = "running"
	AttemptSucceeded AttemptStatus = "succeeded"
	AttemptFailed    AttemptStatus = "failed"
	AttemptCancelled AttemptStatus = "cancelled"
)

// JobAttempt records a single execution of a job.
type JobAttempt struct {
	ID            int64
	JobID         int64
	WorkerID      string
	AttemptNumber int
	StartedAt     time.Time
	CompletedAt   *time.Time
	Status        AttemptStatus
	ErrorMessage  string
	DurationMs    *int64
}

// WorkerStatus describes the current liveness of a worker.
type WorkerStatus string

const (
	WorkerOnline  WorkerStatus = "online"
	WorkerBusy    WorkerStatus = "busy"
	WorkerOffline WorkerStatus = "offline"
)

// Worker is a registered execution unit that claims and processes jobs.
type Worker struct {
	ID             string
	Hostname       string
	Status         WorkerStatus
	StartedAt      time.Time
	LastHeartbeat  time.Time
	CurrentJobID   *int64
	JobsProcessed  int
	JobsFailed     int
}

// QueueStats summarises aggregate counters for a single named queue.
type QueueStats struct {
	Queue     string
	Pending   int
	Running   int
	Completed int
	Failed    int
	Retrying  int
	Workers   int
}

// Stats is the overall dashboard aggregate.
type Stats struct {
	TotalJobs             int
	Pending               int
	Running               int
	Completed             int
	Failed                int
	Retrying              int
	Cancelled             int
	ActiveWorkers         int
	OnlineWorkers         int
	BusyWorkers           int
	OfflineWorkers        int
	QueueDepth            int
	AvgExecutionDuration  *time.Duration
	RecentJobs            []JobEndpoint
	RecentFailures        []JobEndpoint
	Queues                []QueueStats
}

// NewJob creates a Job value from validated input fields.
func NewJob(queueName, jobType, payload string, priority, maxAttempts int, scheduledAt *time.Time) *Job {
	now := time.Now().UTC()
	return &Job{
		QueueName:   queueName,
		JobType:     jobType,
		Payload:     payload,
		Status:      StatusPending,
		Priority:    priority,
		Attempts:    0,
		MaxAttempts: maxAttempts,
		ScheduledAt: scheduledAt,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
}

// transition mutates the job's status if the transition is legal.
func (j *Job) transition(to Status) error {
	if !canTransition(j.Status, to) {
		return fmt.Errorf("%w: %s -> %s", ErrInvalidState, j.Status, to)
	}
	j.Status = to
	j.UpdatedAt = time.Now().UTC()
	return nil
}

// TransitionTo exposes legal state transitions to the queue/worker layers.
func (j *Job) TransitionTo(to Status) error { return j.transition(to) }

// IsTerminal reports whether the job can no longer execute.
func (j *Job) IsTerminal() bool {
	switch j.Status {
	case StatusCompleted, StatusFailed, StatusCancelled:
		return true
	}
	return false
}
