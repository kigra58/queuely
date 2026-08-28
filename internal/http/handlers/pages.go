package handlers

import (
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jobqueue/job-distributed/internal/domain"
	"github.com/jobqueue/job-distributed/internal/jobs"
	"github.com/jobqueue/job-distributed/internal/queue"
	"github.com/jobqueue/job-distributed/internal/repository"
	"github.com/jobqueue/job-distributed/internal/templates"
	"github.com/jobqueue/job-distributed/internal/worker"
)

// Page carries the shared layout metadata injected into every rendered page.
// Content templates reference this metadata (Title, Active, Flash, ...) and the
// page-specific data fields. Because Go templates promote embedded-struct
// fields, each page data struct embeds Page so both coexist at the root.
type Page struct {
	Title      string
	Subtitle   string
	Active     string
	ShowCreate bool
	Flash      *Flash
}

// Flash is a one-shot success/error message surfaced in the UI.
type Flash struct {
	Type    string
	Message string
}

// Pages renders the HTML server-side views.
type Pages struct {
	tmpl     *templates.Manager
	queue    *queue.Queue
	registry *jobs.Registry
	workers  *worker.Pool
	wr       *repository.WorkerRepository
	queues   []string
	log      *slog.Logger
}

// NewPages builds the HTML page renderer.
func NewPages(t *templates.Manager, q *queue.Queue, reg *jobs.Registry, wp *worker.Pool, wr *repository.WorkerRepository, queues []string, log *slog.Logger) *Pages {
	return &Pages{tmpl: t, queue: q, registry: reg, workers: wp, wr: wr, queues: queues, log: log}
}

// Routes registers all HTML page routes.
func (p *Pages) Routes(mux *http.ServeMux) {
	mux.HandleFunc("GET /", p.dashboard)
	mux.HandleFunc("GET /jobs", p.jobsList)
	mux.HandleFunc("GET /jobs/create", p.jobCreate)
	mux.HandleFunc("POST /jobs", p.jobCreateSubmit)
	mux.HandleFunc("GET /jobs/{id}", p.jobDetail)
	mux.HandleFunc("POST /jobs/{id}/retry", p.jobRetry)
	mux.HandleFunc("POST /jobs/{id}/cancel", p.jobCancel)
	mux.HandleFunc("GET /workers", p.workersList)
	mux.HandleFunc("GET /workers/{id}", p.workerDetail)
	mux.HandleFunc("GET /queues", p.queuesList)
}

func (p *Pages) render(w http.ResponseWriter, page string, data any) {
	if err := p.tmpl.Render(w, page, data); err != nil {
		p.log.Error("render page", "page", page, "error", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
	}
}

// Dashboard page data.
type dashboardData struct {
	Page
	Stats *domain.Stats
}

// JobsList page data.
type jobsListData struct {
	Page
	Jobs        []domain.JobEndpoint
	AllStatuses []domain.Status
	Queues      []string
	JobTypes    []string
	Filters     filters
	Pagination  pagination
}

// JobDetail page data.
type jobDetailData struct {
	Page
	Job      *domain.Job
	Attempts []domain.JobAttempt
}

// JobCreate page data.
type jobCreateData struct {
	Page
	FormError string
	createFormData
}

// WorkersList page data.
type workersListData struct {
	Page
	Workers []domain.Worker
}

// WorkerDetail page data.
type workerDetailData struct {
	Page
	Worker *domain.Worker
	Jobs   []domain.JobEndpoint
}

// QueuesList page data.
type queuesListData struct {
	Page
	Queues []domain.QueueStats
}

func (p *Pages) dashboard(w http.ResponseWriter, r *http.Request) {
	s, err := p.queue.Stats(r.Context())
	if err != nil {
		p.log.Error("dashboard stats", "error", err)
		http.Error(w, "failed to load stats", http.StatusInternalServerError)
		return
	}
	p.render(w, "dashboard", dashboardData{
		Page:  Page{Title: "Dashboard", Subtitle: "Queue health at a glance", Active: "dashboard"},
		Stats: s,
	})
}

func (p *Pages) jobsList(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit := 25
	page := atoiDefault(q.Get("page"), 1)
	if page < 1 {
		page = 1
	}
	offset := (page - 1) * limit

	status := q.Get("status")
	queueName := q.Get("queue")
	jobType := q.Get("type")
	search := strings.TrimSpace(q.Get("search"))

	jobs, total, err := p.queue.ListJobs(r.Context(), repository.ListOptions{
		Status: status, Queue: queueName, JobType: jobType, Search: search,
		Limit: limit, Offset: offset,
	})
	if err != nil {
		p.log.Error("list jobs", "error", err)
		http.Error(w, "failed to load jobs", http.StatusInternalServerError)
		return
	}
	endpoints := toEndpoints(jobs)

	totalPages := (total + limit - 1) / limit
	if totalPages < 1 {
		totalPages = 1
	}
	endOfPage := offset + len(endpoints)
	if endOfPage > total {
		endOfPage = total
	}

	p.render(w, "jobs-list", jobsListData{
		Page:        Page{Title: "Jobs", Subtitle: "All work items in the queue", Active: "jobs", ShowCreate: true},
		Jobs:        endpoints,
		AllStatuses: domain.AllStatuses,
		Queues:      p.queues,
		JobTypes:    p.jobTypeNames(),
		Filters:     filters{Status: status, Queue: queueName, Type: jobType, Search: search},
		Pagination: pagination{
			Current: page, TotalPages: totalPages, TotalItems: total,
			Offset: offset + 1, EndOfPage: endOfPage, Query: buildQuery(r),
		},
	})
}

func (p *Pages) jobDetail(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id < 1 {
		http.NotFound(w, r)
		return
	}
	job, attempts, err := p.queue.GetJob(r.Context(), id)
	if err != nil {
		if err == domain.ErrJobNotFound {
			http.NotFound(w, r)
			return
		}
		p.log.Error("get job", "error", err)
		http.Error(w, "failed to load job", http.StatusInternalServerError)
		return
	}
	p.render(w, "jobs-detail", jobDetailData{
		Page:     Page{Title: "Job #" + strconv.FormatInt(id, 10), Subtitle: "Execution details", Active: "jobs"},
		Job:      job,
		Attempts: attempts,
	})
}

// jobTypeOption is used by the payload fragment to rebuild the select.
type jobTypeOption struct {
	Type string
}

func (p *Pages) jobCreate(w http.ResponseWriter, r *http.Request) {
	p.render(w, "jobs-create", jobCreateData{
		Page:           Page{Title: "Create Job", Subtitle: "Enqueue a new unit of work", Active: "jobs"},
		createFormData: createPageData(p, formState{MaxAttempts: "3", Priority: "0", Queue: "default"}),
	})
}

func (p *Pages) jobCreateSubmit(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	if err := r.ParseForm(); err != nil {
		p.renderCreateWithError(w, r, "Invalid form submission")
		return
	}

	queueName := strings.TrimSpace(r.FormValue("queue"))
	jobType := strings.TrimSpace(r.FormValue("type"))
	payload := strings.TrimSpace(r.FormValue("payload"))
	priority := atoiDefault(r.FormValue("priority"), 0)
	maxAttempts := atoiDefault(r.FormValue("max_attempts"), 3)
	if maxAttempts < 1 {
		maxAttempts = 3
	}

	var scheduledAt *time.Time
	if s := strings.TrimSpace(r.FormValue("scheduled_at")); s != "" {
		t, err := time.Parse("2006-01-02T15:04", s)
		if err != nil {
			p.renderCreateWithError(w, r, "Invalid scheduled_at value")
			return
		}
		scheduledAt = &t
	}

	job, err := p.queue.CreateJob(r.Context(), queue.CreateJobInput{
		QueueName: queueName, JobType: jobType, Payload: payload,
		Priority: priority, MaxAttempts: maxAttempts, ScheduledAt: scheduledAt,
	})
	if err != nil {
		p.renderCreateWithError(w, r, friendlyCreateError(err))
		return
	}
	http.Redirect(w, r, fmt.Sprintf("/jobs/%d", job.ID), http.StatusSeeOther)
}

func (p *Pages) renderCreateWithError(w http.ResponseWriter, r *http.Request, msg string) {
	fs := formState{
		Queue:       r.FormValue("queue"),
		Type:        r.FormValue("type"),
		Priority:    r.FormValue("priority"),
		MaxAttempts: r.FormValue("max_attempts"),
		ScheduledAt: r.FormValue("scheduled_at"),
		Payload:     r.FormValue("payload"),
	}
	p.render(w, "jobs-create", jobCreateData{
		Page:           Page{Title: "Create Job", Subtitle: "Enqueue a new unit of work", Active: "jobs"},
		FormError:      msg,
		createFormData: createPageData(p, fs),
	})
}

func (p *Pages) jobRetry(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id < 1 {
		http.NotFound(w, r)
		return
	}
	if _, err := p.queue.Retry(r.Context(), id); err != nil {
		p.log.Error("retry job", "job_id", id, "error", err)
	}
	http.Redirect(w, r, fmt.Sprintf("/jobs/%d", id), http.StatusSeeOther)
}

func (p *Pages) jobCancel(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id < 1 {
		http.NotFound(w, r)
		return
	}
	if _, err := p.queue.Cancel(r.Context(), id); err != nil {
		p.log.Error("cancel job", "job_id", id, "error", err)
	}
	http.Redirect(w, r, fmt.Sprintf("/jobs/%d", id), http.StatusSeeOther)
}

func (p *Pages) workersList(w http.ResponseWriter, r *http.Request) {
	ws, err := p.wr.List(r.Context())
	if err != nil {
		p.log.Error("list workers", "error", err)
		http.Error(w, "failed to load workers", http.StatusInternalServerError)
		return
	}
	p.render(w, "workers-list", workersListData{
		Page:    Page{Title: "Workers", Subtitle: "Active execution units", Active: "workers"},
		Workers: ws,
	})
}

func (p *Pages) workerDetail(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	worker, err := p.wr.Get(r.Context(), id)
	if err != nil {
		if err == domain.ErrWorkerNotFound {
			http.NotFound(w, r)
			return
		}
		p.log.Error("get worker", "error", err)
		http.Error(w, "failed to load worker", http.StatusInternalServerError)
		return
	}
	jobs, _, err := p.queue.ListJobs(r.Context(), repository.ListOptions{WorkerID: id, Limit: 50})
	if err != nil {
		p.log.Error("list worker jobs", "error", err)
		http.Error(w, "failed to load worker jobs", http.StatusInternalServerError)
		return
	}
	p.render(w, "workers-detail", workerDetailData{
		Page:   Page{Title: "Worker " + id, Subtitle: "Worker details", Active: "workers"},
		Worker: worker,
		Jobs:   toEndpoints(jobs),
	})
}

func (p *Pages) queuesList(w http.ResponseWriter, r *http.Request) {
	s, err := p.queue.Stats(r.Context())
	if err != nil {
		p.log.Error("queue stats", "error", err)
		http.Error(w, "failed to load queues", http.StatusInternalServerError)
		return
	}
	p.render(w, "queues-list", queuesListData{
		Page:   Page{Title: "Queues", Subtitle: "Named queues and their depth", Active: "queues"},
		Queues: s.Queues,
	})
}

// --- view helpers ---

func (p *Pages) jobTypeNames() []string {
	var names []string
	for _, k := range p.registry.Kinds() {
		names = append(names, k.Type)
	}
	sort.Strings(names)
	return names
}

func (p *Pages) kindFor(typ string) *jobs.JobKind {
	for _, k := range p.registry.Kinds() {
		if k.Type == typ {
			kk := k
			return &kk
		}
	}
	return nil
}

func buildQuery(r *http.Request) string {
	q := r.URL.Query()
	q.Del("page")
	return q.Encode()
}

func friendlyCreateError(err error) string {
	msg := err.Error()
	for _, pfx := range []string{
		"invalid job type", "queue is required", "payload must be valid JSON",
		"priority must", "max_attempts must",
	} {
		if strings.Contains(msg, pfx) {
			return msg
		}
	}
	return "Failed to create job"
}

// formState preserves user input when rendering the create form after an error.
type formState struct {
	Queue       string
	Type        string
	Priority    string
	MaxAttempts string
	ScheduledAt string
	Payload     string
}

type createFormData struct {
	JobTypes     []jobTypeOption
	Form         formState
	Queues       []string
	SelectedKind *jobs.JobKind
}

func createPageData(p *Pages, fs formState) createFormData {
	d := createFormData{
		Form:   fs,
		Queues: p.queues,
	}
	for _, k := range p.registry.Kinds() {
		d.JobTypes = append(d.JobTypes, jobTypeOption{Type: k.Type})
		if fs.Type == k.Type {
			kk := k
			d.SelectedKind = &kk
		}
	}
	return d
}
