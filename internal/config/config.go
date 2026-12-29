// Package config reads and validates Meliora Signals' environment.
package config

import (
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/lonexd3vil/meliora-signals/internal/model"
)

// Sink kinds.
const (
	SinkWorker = "worker"
	SinkLog    = "log"
)

// Config is the whole environment contract.
type Config struct {
	Env      string
	Host     string
	Port     string
	LogLevel string

	// IngestTokens are the bearer tokens apps send telemetry with. A list
	// because revocation is a deploy: drop one, keep the rest.
	IngestTokens []string

	Sink       string
	SinkURL    string
	SinkSecret string

	// QueueSize bounds memory. A full queue answers 429; it does not drop
	// silently and it does not grow.
	QueueSize int
	// BatchSize and FlushInterval are the batching policy.
	BatchSize     int
	FlushInterval time.Duration

	// MaxEventsPerRequest and MaxEventBytes bound one call.
	MaxEventsPerRequest int
	MaxEventBytes       int

	// MaxAttempts is how many times one batch is retried before it is
	// abandoned and counted.
	MaxAttempts int

	// RequestTimeout bounds one sink call.
	RequestTimeout time.Duration
}

// Load reads and validates the environment.
func Load() (Config, error) {
	cfg := Config{
		Env:                 env("ENV", "development"),
		Host:                env("HOST", "0.0.0.0"),
		Port:                env("PORT", "8080"),
		LogLevel:            strings.ToLower(env("LOG_LEVEL", "info")),
		IngestTokens:        splitList(env("SIGNALS_INGEST_TOKENS", "")),
		Sink:                strings.ToLower(env("SIGNALS_SINK", SinkWorker)),
		SinkURL:             strings.TrimRight(env("SIGNALS_SINK_URL", ""), "/"),
		SinkSecret:          env("SIGNALS_SINK_SECRET", ""),
		QueueSize:           int(envInt64("SIGNALS_QUEUE_SIZE", 5000)),
		BatchSize:           int(envInt64("SIGNALS_BATCH_SIZE", 50)),
		FlushInterval:       envDuration("SIGNALS_FLUSH_INTERVAL", 2*time.Second),
		MaxEventsPerRequest: int(envInt64("SIGNALS_MAX_EVENTS", 100)),
		MaxEventBytes:       int(envInt64("SIGNALS_MAX_EVENT_BYTES", 16<<10)),
		MaxAttempts:         int(envInt64("SIGNALS_MAX_ATTEMPTS", 5)),
		RequestTimeout:      envDuration("SIGNALS_REQUEST_TIMEOUT", 10*time.Second),
	}

	if err := cfg.validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func (c Config) validate() error {
	if len(c.IngestTokens) == 0 && c.Env != "development" {
		return fmt.Errorf("SIGNALS_INGEST_TOKENS is required outside development")
	}
	switch c.Sink {
	case SinkWorker:
		if c.SinkURL == "" {
			return fmt.Errorf("SIGNALS_SINK_URL is required when SIGNALS_SINK=%s", c.Sink)
		}
		parsed, err := url.Parse(c.SinkURL)
		if err != nil || parsed.Scheme != "https" {
			return fmt.Errorf("SIGNALS_SINK_URL must be an https:// Worker endpoint")
		}
		if c.SinkSecret == "" && c.Env != "development" {
			return fmt.Errorf("SIGNALS_SINK_SECRET is required when SIGNALS_SINK=%s", c.Sink)
		}
	case SinkLog:
	default:
		return fmt.Errorf("SIGNALS_SINK must be %q or %q", SinkWorker, SinkLog)
	}
	if c.QueueSize < 1 {
		return fmt.Errorf("SIGNALS_QUEUE_SIZE must be at least 1")
	}
	if c.BatchSize > model.MaxPoints {
		return fmt.Errorf("SIGNALS_BATCH_SIZE must be at most %d, or the sink refuses the batch", model.MaxPoints)
	}
	if c.BatchSize < 1 || c.BatchSize > c.QueueSize {
		return fmt.Errorf("SIGNALS_BATCH_SIZE must be positive and at most SIGNALS_QUEUE_SIZE")
	}
	if c.FlushInterval < 100*time.Millisecond {
		return fmt.Errorf("SIGNALS_FLUSH_INTERVAL must be at least 100ms")
	}
	if c.MaxEventsPerRequest < 1 {
		return fmt.Errorf("SIGNALS_MAX_EVENTS must be at least 1")
	}
	if c.MaxEventBytes < 256 {
		return fmt.Errorf("SIGNALS_MAX_EVENT_BYTES must be at least 256")
	}
	if c.MaxAttempts < 1 {
		return fmt.Errorf("SIGNALS_MAX_ATTEMPTS must be at least 1")
	}
	return nil
}

// Addr is the listen address.
func (c Config) Addr() string { return c.Host + ":" + c.Port }

func env(name, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(name)); value != "" {
		return value
	}
	return fallback
}

func splitList(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func envInt64(name string, fallback int64) int64 {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return fallback
	}
	parsed, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return fallback
	}
	return parsed
}

func envDuration(name string, fallback time.Duration) time.Duration {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return fallback
	}
	parsed, err := time.ParseDuration(raw)
	if err != nil {
		return fallback
	}
	return parsed
}
