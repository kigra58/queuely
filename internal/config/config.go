package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds all runtime configuration for the application.
type Config struct {
	AppEnv       string
	HTTPAddr     string
	DatabasePath string

	WorkerCount            int
	WorkerQueues           []string
	WorkerHeartbeatInterval time.Duration
	WorkerStaleTimeout      time.Duration

	JobPollInterval       time.Duration
	JobDefaultMaxAttempts int
	JobRetryBaseDelay     time.Duration

	Seed        bool
	MaxBodyBytes int64
}

// Load reads configuration from environment variables, applying sensible
// defaults for any values not present.
func Load() (*Config, error) {
	cfg := &Config{}

	cfg.AppEnv = getEnv("APP_ENV", "development")
	cfg.HTTPAddr = getEnv("HTTP_ADDR", ":8080")
	cfg.DatabasePath = getEnv("DATABASE_PATH", "./data/jobs.db")

	var err error

	if cfg.WorkerCount, err = getInt("WORKER_COUNT", 4); err != nil {
		return nil, err
	}
	if cfg.WorkerHeartbeatInterval, err = getDuration("WORKER_HEARTBEAT_INTERVAL", 5*time.Second); err != nil {
		return nil, err
	}
	if cfg.WorkerStaleTimeout, err = getDuration("WORKER_STALE_TIMEOUT", 15*time.Second); err != nil {
		return nil, err
	}
	if cfg.JobPollInterval, err = getDuration("JOB_POLL_INTERVAL", 500*time.Millisecond); err != nil {
		return nil, err
	}
	if cfg.JobDefaultMaxAttempts, err = getInt("JOB_DEFAULT_MAX_ATTEMPTS", 3); err != nil {
		return nil, err
	}
	if cfg.JobRetryBaseDelay, err = getDuration("JOB_RETRY_BASE_DELAY", time.Second); err != nil {
		return nil, err
	}

	queues := strings.Split(getEnv("WORKER_QUEUES", "default"), ",")
	for i, q := range queues {
		queues[i] = strings.TrimSpace(q)
		if queues[i] == "" {
			return nil, fmt.Errorf("invalid WORKER_QUEUES: empty queue name")
		}
	}
	cfg.WorkerQueues = queues

	cfg.Seed = strings.EqualFold(getEnv("SEED_DATA", ""), "true")
	cfg.MaxBodyBytes = 1 << 20 // 1 MiB

	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	return cfg, nil
}

// Validate checks that the configuration is coherent and fails fast otherwise.
func (c *Config) Validate() error {
	if c.WorkerCount < 1 {
		return fmt.Errorf("WORKER_COUNT must be >= 1, got %d", c.WorkerCount)
	}
	if c.WorkerHeartbeatInterval <= 0 {
		return fmt.Errorf("WORKER_HEARTBEAT_INTERVAL must be positive")
	}
	if c.WorkerStaleTimeout <= c.WorkerHeartbeatInterval {
		return fmt.Errorf("WORKER_STALE_TIMEOUT must be greater than WORKER_HEARTBEAT_INTERVAL")
	}
	if c.JobPollInterval <= 0 {
		return fmt.Errorf("JOB_POLL_INTERVAL must be positive")
	}
	if c.JobDefaultMaxAttempts < 1 {
		return fmt.Errorf("JOB_DEFAULT_MAX_ATTEMPTS must be >= 1")
	}
	if c.JobRetryBaseDelay < 0 {
		return fmt.Errorf("JOB_RETRY_BASE_DELAY must be >= 0")
	}
	if len(c.WorkerQueues) == 0 {
		return fmt.Errorf("WORKER_QUEUES must not be empty")
	}
	if c.HTTPAddr == "" {
		return fmt.Errorf("HTTP_ADDR must not be empty")
	}
	return nil
}

func getEnv(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return fallback
}

func getInt(key string, fallback int) (int, error) {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("invalid %s: %q", key, v)
	}
	return n, nil
}

func getDuration(key string, fallback time.Duration) (time.Duration, error) {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("invalid %s: %q", key, v)
	}
	return d, nil
}
