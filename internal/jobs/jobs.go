package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/jobqueue/job-distributed/internal/domain"
)

// JobHandler executes a single job of a specific type.
type JobHandler interface {
	Handle(ctx context.Context, job domain.Job) error
}

// JobKind describes a registered job type.
type JobKind struct {
	Type        string
	Description string
	// PayloadSchema is a human-readable hint for the UI form.
	PayloadSchema string
}

// Registry maps job types to their handlers and metadata.
type Registry struct {
	mu      sync.RWMutex
	handlers map[string]JobHandler
	kinds    map[string]JobKind
}

// NewRegistry creates an empty registry.
func NewRegistry() *Registry {
	return &Registry{
		handlers: make(map[string]JobHandler),
		kinds:    make(map[string]JobKind),
	}
}

// Register adds a handler + metadata for a job type.
func (r *Registry) Register(kind JobKind, h JobHandler) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.handlers[kind.Type] = h
	r.kinds[kind.Type] = kind
}

// Handler returns the handler for the given job type, or ErrUnknownJobType.
func (r *Registry) Handler(jobType string) (JobHandler, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	h, ok := r.handlers[jobType]
	if !ok {
		return nil, fmt.Errorf("%w: %s", domain.ErrUnknownJobType, jobType)
	}
	return h, nil
}

// IsRegistered reports whether a job type is known.
func (r *Registry) IsRegistered(jobType string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	_, ok := r.handlers[jobType]
	return ok
}

// Kinds returns the list of registered job types, sorted by name.
func (r *Registry) Kinds() []JobKind {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]JobKind, 0, len(r.kinds))
	for _, k := range r.kinds {
		out = append(out, k)
	}
	return out
}

// SleepPayload is the input for the sleep demo job.
type SleepPayload struct {
	DurationMS int `json:"duration_ms"`
}

// emailPayload is the input for the email demo job.
type emailPayload struct {
	To      string `json:"to"`
	Subject string `json:"subject"`
	Body    string `json:"body"`
}

// reportPayload is the input for the report demo job.
type reportPayload struct {
	ReportID string `json:"report_id"`
	Seed     int    `json:"seed"`
	FailWith string `json:"fail_with,omitempty"`
}

// imagePayload is the input for the image processing demo job.
type imagePayload struct {
	ImageURL   string `json:"image_url"`
	Width      int    `json:"width"`
	Height     int    `json:"height"`
	Format     string `json:"format"`
}

// webhookPayload is the input for the webhook demo job.
type webhookPayload struct {
	URL    string          `json:"url"`
	Method string          `json:"method"`
	Headers map[string]string `json:"headers"`
	Body   json.RawMessage `json:"body"`
}

// sleepHandler simulates a job that waits for a configurable duration.
type sleepHandler struct{}

func (sleepHandler) Handle(ctx context.Context, job domain.Job) error {
	var p SleepPayload
	if err := json.Unmarshal([]byte(job.Payload), &p); err != nil {
		return fmt.Errorf("parse payload: %w", err)
	}
	if p.DurationMS < 0 {
		return errors.New("duration_ms must be >= 0")
	}
	d := time.Duration(p.DurationMS) * time.Millisecond
	if d == 0 {
		d = 100 * time.Millisecond
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// emailHandler simulates sending an email.
type emailHandler struct{}

func (emailHandler) Handle(ctx context.Context, job domain.Job) error {
	var p emailPayload
	if err := json.Unmarshal([]byte(job.Payload), &p); err != nil {
		return fmt.Errorf("parse payload: %w", err)
	}
	if p.To == "" {
		return errors.New("missing required field: to")
	}
	if p.Subject == "" {
		return errors.New("missing required field: subject")
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(50 * time.Millisecond):
	}
	return nil
}

// reportHandler simulates generating a report.
type reportHandler struct{}

func (reportHandler) Handle(ctx context.Context, job domain.Job) error {
	var p reportPayload
	if err := json.Unmarshal([]byte(job.Payload), &p); err != nil {
		return fmt.Errorf("parse payload: %w", err)
	}
	if p.ReportID == "" {
		return errors.New("missing required field: report_id")
	}
	if p.FailWith != "" {
		return fmt.Errorf("report generation failed: %s", p.FailWith)
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(150 * time.Millisecond):
	}
	return nil
}

// imageHandler simulates image processing.
type imageHandler struct{}

func (imageHandler) Handle(ctx context.Context, job domain.Job) error {
	var p imagePayload
	if err := json.Unmarshal([]byte(job.Payload), &p); err != nil {
		return fmt.Errorf("parse payload: %w", err)
	}
	if p.ImageURL == "" {
		return errors.New("missing required field: image_url")
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(200 * time.Millisecond):
	}
	return nil
}

// webhookHandler simulates delivering a webhook.
type webhookHandler struct{}

func (webhookHandler) Handle(ctx context.Context, job domain.Job) error {
	var p webhookPayload
	if err := json.Unmarshal([]byte(job.Payload), &p); err != nil {
		return fmt.Errorf("parse payload: %w", err)
	}
	if p.URL == "" {
		return errors.New("missing required field: url")
	}
	method := p.Method
	if method == "" {
		method = "POST"
	}
	if method != "POST" && method != "GET" && method != "PUT" && method != "PATCH" {
		return fmt.Errorf("unsupported method: %s", method)
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(80 * time.Millisecond):
	}
	return nil
}

// DefaultRegistry builds and returns the registry with all demo job types.
func DefaultRegistry() *Registry {
	r := NewRegistry()

	r.Register(JobKind{
		Type:        "email",
		Description: "Simulate sending an email message.",
		PayloadSchema: `{"to":"user@example.com","subject":"Welcome","body":"Hello"}`,
	}, &emailHandler{})

	r.Register(JobKind{
		Type:        "report",
		Description: "Simulate generating a report (set fail_with to force failure).",
		PayloadSchema: `{"report_id":"R-1001","seed":42,"fail_with":""}`,
	}, &reportHandler{})

	r.Register(JobKind{
		Type:        "image_processing",
		Description: "Simulate resizing / processing an image.",
		PayloadSchema: `{"image_url":"https://example.com/a.png","width":800,"height":600,"format":"webp"}`,
	}, &imageHandler{})

	r.Register(JobKind{
		Type:        "webhook",
		Description: "Simulate delivering an HTTP webhook.",
		PayloadSchema: `{"url":"https://hooks.example.com/evt","method":"POST","headers":{},"body":{} }`,
	}, &webhookHandler{})

	r.Register(JobKind{
		Type:        "sleep",
		Description: "Development job that waits for a configurable duration (ms).",
		PayloadSchema: `{"duration_ms":1000}`,
	}, &sleepHandler{})

	return r
}
