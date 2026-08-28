package handlers

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jobqueue/job-distributed/internal/domain"
	"github.com/jobqueue/job-distributed/internal/queue"
	"github.com/jobqueue/job-distributed/internal/repository"
)

// API holds the dependencies for JSON API handlers.
type API struct {
	queue   *queue.Queue
	workers *repository.WorkerRepository
	log     *slog.Logger
	raw     http.Handler // for fallback JSON rendering tests
}

// NewAPI builds an API handler group.
func NewAPI(q *queue.Queue, wr *repository.WorkerRepository, log *slog.Logger) *API {
	return &API{queue: q, workers: wr, log: log}
}

// Routes registers all API routes on the given ServeMux.
func (a *API) Routes(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/jobs", a.listJobs)
	mux.HandleFunc("POST /api/jobs", a.createJob)
	mux.HandleFunc("GET /api/jobs/{id}", a.getJob)
	mux.HandleFunc("POST /api/jobs/{id}/retry", a.retryJob)
	mux.HandleFunc("POST /api/jobs/{id}/cancel", a.cancelJob)

	mux.HandleFunc("GET /api/workers", a.listWorkers)
	mux.HandleFunc("GET /api/workers/{id}", a.getWorker)

	mux.HandleFunc("GET /api/stats", a.stats)
}

type errorResponse struct {
	Error string `json:"error"`
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, errorResponse{Error: msg})
}

// statusFor maps domain errors to HTTP status codes.
func statusFor(err error) int {
	switch {
	case errors.Is(err, domain.ErrJobNotFound), errors.Is(err, domain.ErrWorkerNotFound):
		return http.StatusNotFound
	case errors.Is(err, domain.ErrInvalidState), errors.Is(err, domain.ErrConflict):
		return http.StatusConflict
	case errors.Is(err, domain.ErrInvalidPayload),
		errors.Is(err, domain.ErrInvalidRequest),
		errors.Is(err, domain.ErrUnknownJobType),
		errors.Is(err, domain.ErrBadQueue),
		errors.Is(err, domain.ErrBadPriority),
		errors.Is(err, domain.ErrBadMaxAttempts),
		errors.Is(err, domain.ErrPayloadTooLarge):
		return http.StatusBadRequest
	case errors.Is(err, domain.ErrCancelled):
		return http.StatusConflict
	default:
		return http.StatusInternalServerError
	}
}

func parseID(w http.ResponseWriter, r *http.Request) (int64, bool) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id < 1 {
		writeError(w, http.StatusBadRequest, "invalid job id")
		return 0, false
	}
	return id, true
}

// createInput is the JSON request body for creating a job.
type createInput struct {
	QueueName   string     `json:"queue"`
	JobType     string     `json:"type"`
	Payload     json.RawMessage `json:"payload"`
	Priority    *int       `json:"priority"`
	MaxAttempts *int       `json:"max_attempts"`
	ScheduledAt *time.Time `json:"scheduled_at"`
}

func (a *API) createJob(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()

	var in createInput
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&in); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}

	payload := string(in.Payload)
	if payload == "null" {
		payload = ""
	}

	priority := 0
	if in.Priority != nil {
		priority = *in.Priority
	}
	maxAttempts := 3
	if in.MaxAttempts != nil {
		maxAttempts = *in.MaxAttempts
	}

	job, err := a.queue.CreateJob(r.Context(), queue.CreateJobInput{
		QueueName:   in.QueueName,
		JobType:     in.JobType,
		Payload:     payload,
		Priority:    priority,
		MaxAttempts: maxAttempts,
		ScheduledAt: in.ScheduledAt,
	})
	if err != nil {
		writeError(w, statusFor(err), safeError(err))
		return
	}

	writeJSON(w, http.StatusCreated, job)
}

func (a *API) listJobs(w http.ResponseWriter, r *http.Request) {
	limit := atoiDefault(r.URL.Query().Get("limit"), 20)
	offset := atoiDefault(r.URL.Query().Get("offset"), 0)
	search := strings.TrimSpace(r.URL.Query().Get("search"))

	jobs, total, err := a.queue.ListJobs(r.Context(), repository.ListOptions{
		Status:  r.URL.Query().Get("status"),
		Queue:   r.URL.Query().Get("queue"),
		JobType: r.URL.Query().Get("type"),
		Search:  search,
		Limit:   limit,
		Offset:  offset,
	})
	if err != nil {
		writeError(w, statusFor(err), safeError(err))
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"jobs":   jobsToEndpoint(jobs),
		"total":  total,
		"limit":  limit,
		"offset": offset,
	})
}

func jobsToEndpoint(jobs []domain.Job) []domain.JobEndpoint {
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

func (a *API) getJob(w http.ResponseWriter, r *http.Request) {
	id, ok := parseID(w, r)
	if !ok {
		return
	}
	job, attempts, err := a.queue.GetJob(r.Context(), id)
	if err != nil {
		writeError(w, statusFor(err), safeError(err))
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"job":      job,
		"attempts": attempts,
	})
}

func (a *API) retryJob(w http.ResponseWriter, r *http.Request) {
	id, ok := parseID(w, r)
	if !ok {
		return
	}
	job, err := a.queue.Retry(r.Context(), id)
	if err != nil {
		writeError(w, statusFor(err), safeError(err))
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func (a *API) cancelJob(w http.ResponseWriter, r *http.Request) {
	id, ok := parseID(w, r)
	if !ok {
		return
	}
	job, err := a.queue.Cancel(r.Context(), id)
	if err != nil {
		writeError(w, statusFor(err), safeError(err))
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func (a *API) listWorkers(w http.ResponseWriter, r *http.Request) {
	ws, err := a.workers.List(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to list workers")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"workers": ws})
}

func (a *API) getWorker(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		writeError(w, http.StatusBadRequest, "invalid worker id")
		return
	}
	worker, err := a.workers.Get(r.Context(), id)
	if err != nil {
		writeError(w, statusFor(err), safeError(err))
		return
	}
	writeJSON(w, http.StatusOK, worker)
}

func (a *API) stats(w http.ResponseWriter, r *http.Request) {
	s, err := a.queue.Stats(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to compute stats")
		return
	}
	writeJSON(w, http.StatusOK, s)
}

func safeError(err error) string {
	msg := err.Error()
	for _, prefix := range []string{
		"invalid job type:", "job not found", "worker not found", "invalid state",
		"invalid request", "invalid payload:", "payload must be valid JSON", "conflict",
		"queue is required", "priority must", "max_attempts must", "invalid worker id",
		"invalid job id",
	} {
		if strings.Contains(msg, prefix) {
			return msg
		}
	}
	return "internal error"
}

func atoiDefault(s string, def int) int {
	if s == "" {
		return def
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < 0 {
		return def
	}
	if n > 200 {
		return 200
	}
	return n
}
