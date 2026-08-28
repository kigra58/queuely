package templates

import (
	"embed"
	"fmt"
	"html/template"
	"io"
	"time"

	"github.com/jobqueue/job-distributed/internal/domain"
)

//go:embed *.html partials/*.html jobs/*.html workers/*.html queues/*.html
var fs embed.FS

// Manager parses and executes HTML templates.
type Manager struct {
	pages map[string]*template.Template
	funcs template.FuncMap
}

// pageNames maps a logical page key to its content template file.
var pageNames = map[string]string{
	"dashboard":      "dashboard.html",
	"jobs-list":      "jobs/list.html",
	"jobs-detail":    "jobs/detail.html",
	"jobs-create":    "jobs/create.html",
	"workers-list":   "workers/list.html",
	"workers-detail": "workers/detail.html",
	"queues-list":    "queues/list.html",
}

// New builds a template Manager, parsing each page with the shared layout and
// partials.
func New() (*Manager, error) {
	m := &Manager{
		pages: make(map[string]*template.Template),
		funcs: template.FuncMap{
			"formatTime":     formatTime,
			"formatTimeAgo":  formatTimeAgo,
			"formatDuration": formatDuration,
			"jsonPretty":     jsonPrettyInt,
			"add":            func(a, b int) int { return a + b },
			"sub":            func(a, b int) int { return a - b },
			"deref":          derefString,
			"notNil":         notNil,
			"statusLabel":    StatusLabel,
		},
	}

	base := []string{
		"layout.html",
		"partials/sidebar.html",
		"partials/topbar.html",
		"partials/flash.html",
		"partials/pagination.html",
		"partials/status.html",
		"partials/job_row.html",
	}

	for key, file := range pageNames {
		files := append(append([]string(nil), base...), file)
		t, err := template.New("_").Funcs(m.funcs).ParseFS(fs, files...)
		if err != nil {
			return nil, fmt.Errorf("parse page %s: %w", key, err)
		}
		m.pages[key] = t
	}

	return m, nil
}

// Render writes a full page (layout + selected content) to w.
func (m *Manager) Render(w io.Writer, key string, data any) error {
	t, ok := m.pages[key]
	if !ok {
		return fmt.Errorf("unknown page template: %s", key)
	}
	return t.ExecuteTemplate(w, "layout.html", data)
}

func formatTime(t *time.Time) string {
	if t == nil {
		return "—"
	}
	return t.Local().Format("2006-01-02 15:04:05")
}

func formatTimeAgo(t time.Time) string {
	d := time.Since(t)
	switch {
	case d < time.Minute:
		return fmt.Sprintf("%ds ago", int(d.Seconds()))
	case d < time.Hour:
		return fmt.Sprintf("%dm ago", int(d.Minutes()))
	case d < 24*time.Hour:
		return fmt.Sprintf("%dh ago", int(d.Hours()))
	default:
		return fmt.Sprintf("%dd ago", int(d.Hours()/24))
	}
}

func formatDuration(d *time.Duration) string {
	if d == nil {
		return "—"
	}
	if *d < time.Millisecond {
		return fmt.Sprintf("%dµs", d.Microseconds())
	}
	if *d < time.Second {
		return fmt.Sprintf("%dms", d.Milliseconds())
	}
	return d.Round(time.Millisecond).String()
}

// jsonPrettyInt is a no-op placeholder; reserved for future pretty printing of
// payloads done server-side before render.
func jsonPrettyInt(s string) string {
	if s == "" {
		return "{}"
	}
	return s
}

func derefString(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func notNil(v any) bool {
	switch t := v.(type) {
	case nil:
		return false
	case *string:
		return t != nil
	case *time.Time:
		return t != nil
	case *int64:
		return t != nil
	default:
		return true
	}
}

// StatusLabel renders a human friendly label for a job status.
func StatusLabel(s domain.Status) string {
	switch s {
	case domain.StatusPending:
		return "Pending"
	case domain.StatusRunning:
		return "Running"
	case domain.StatusCompleted:
		return "Completed"
	case domain.StatusFailed:
		return "Failed"
	case domain.StatusRetrying:
		return "Retrying"
	case domain.StatusCancelled:
		return "Cancelled"
	default:
		return string(s)
	}
}
