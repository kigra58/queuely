package handlers

import (
	"time"

	"github.com/jobqueue/job-distributed/internal/domain"
)

// filters carries the active list filters for the jobs page.
type filters struct {
	Status string
	Queue  string
	Type   string
	Search string
}

// pagination carries paging state for list views.
type pagination struct {
	Current    int
	TotalPages int
	TotalItems int
	Offset     int
	EndOfPage  int
	Query      string
}

// toEndpoints converts jobs to light endpoints carrying a computed duration.
func toEndpoints(jobs []domain.Job) []domain.JobEndpoint {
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

var _ = time.Second
