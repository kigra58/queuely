package service

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/jobqueue/job-distributed/internal/jobs"
	"github.com/jobqueue/job-distributed/internal/queue"
)

// Seed populates the queue with a representative mix of jobs to demonstrate
// every state. It is only invoked when explicitly enabled, never in production
// by default.
func Seed(ctx context.Context, q *queue.Queue, reg *jobs.Registry, log *slog.Logger) error {
	now := time.Now().UTC()

	type spec struct {
		queue       string
		typ         string
		payload     any
		priority    int
		maxAttempts int
		scheduledAt *time.Time
	}

	emailP := map[string]any{"to": "ops@example.com", "subject": "Welcome", "body": "Hello from the queue."}
	reportFail := map[string]any{"report_id": "R-9001", "seed": 1, "fail_with": "data source timed out"}
	reportOK := map[string]any{"report_id": "R-9002", "seed": 2}
	imgP := map[string]any{"image_url": "https://example.com/photo.png", "width": 800, "height": 600, "format": "webp"}
	whP := map[string]any{"url": "https://hooks.example.com/evt", "method": "POST", "headers": map[string]any{}, "body": map[string]any{}}

	future := now.Add(2 * time.Minute)

	specs := []spec{
		{queue: "default", typ: "sleep", payload: map[string]any{"duration_ms": 300}, priority: 50},
		{queue: "emails", typ: "email", payload: emailP, priority: 100},
		{queue: "reports", typ: "report", payload: reportOK, priority: 20},
		{queue: "webhooks", typ: "webhook", payload: whP, priority: 40},
		{queue: "default", typ: "image_processing", payload: imgP, priority: 60},
		{queue: "reports", typ: "report", payload: reportFail, priority: 30, maxAttempts: 3},
		{queue: "emails", typ: "email", payload: map[string]any{"to": "nightly@example.com", "subject": "Nightly digest"}, priority: 10, scheduledAt: &future},
	}

	for _, s := range specs {
		data, err := json.Marshal(s.payload)
		if err != nil {
			return fmt.Errorf("marshal seed payload: %w", err)
		}
		ma := s.maxAttempts
		if ma == 0 {
			ma = 3
		}
		if _, err := q.CreateJob(ctx, queue.CreateJobInput{
			QueueName:   s.queue,
			JobType:     s.typ,
			Payload:     string(data),
			Priority:    s.priority,
			MaxAttempts: ma,
			ScheduledAt: s.scheduledAt,
		}); err != nil {
			return fmt.Errorf("seed job %s/%s: %w", s.queue, s.typ, err)
		}
	}

	log.Info("seeded demo jobs",
		"types", "email,report,image_processing,webhook,sleep,scheduled",
		"queues", "default,emails,reports,webhooks")
	return nil
}
