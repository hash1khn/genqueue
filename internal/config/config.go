// Package config loads service configuration from environment variables.
package config

import (
	"fmt"
	"log/slog"
	"time"

	"github.com/caarlos0/env/v11"
)

// Config holds the settings for all three binaries; each one reads the fields
// it needs. Each field is filled from the environment variable named in its
// `env` tag; `envDefault` applies when the variable is unset, and
// `required,notEmpty` makes a missing or empty variable an error.
type Config struct {
	// Shared
	DatabaseURL string     `env:"DATABASE_URL,required,notEmpty"`
	DBSchema    string     `env:"DB_SCHEMA"   envDefault:"genqueue"`
	RedisURL    string     `env:"REDIS_URL,required,notEmpty"`
	LogLevel    slog.Level `env:"LOG_LEVEL"   envDefault:"info"`
	// Tracing: empty endpoint turns it off. Each binary reports as
	// "<service name>-api", "-relay" or "-worker".
	OTelEndpoint    string `env:"OTEL_EXPORTER_OTLP_ENDPOINT"`
	OTelServiceName string `env:"OTEL_SERVICE_NAME" envDefault:"genqueue"`
	// PprofAddr serves net/http/pprof (CPU, heap, goroutine profiles) when set.
	// Off by default; bind it to localhost, the profiles expose internals.
	PprofAddr string `env:"PPROF_ADDR"`
	// LeaseTTL is how long a worker's claim on a job lasts without a heartbeat.
	// Workers and the reconciler must agree on it, so it lives here.
	LeaseTTL time.Duration `env:"LEASE_TTL" envDefault:"30s"`

	// API
	HTTPAddr        string        `env:"HTTP_ADDR"        envDefault:":8080"`
	ShutdownTimeout time.Duration `env:"SHUTDOWN_TIMEOUT" envDefault:"10s"`
	// Admission control: a lane whose stream holds this many messages is full,
	// and new jobs for it get 429 queue_full (ADR-0005).
	QueueMaxBacklogHigh int64 `env:"QUEUE_MAX_BACKLOG_HIGH" envDefault:"2000"`
	QueueMaxBacklogLow  int64 `env:"QUEUE_MAX_BACKLOG_LOW"  envDefault:"1000"`
	// AdminAPIKey guards /admin (DLQ replay). Empty: the /admin routes are off.
	AdminAPIKey string `env:"ADMIN_API_KEY"`

	// Worker
	WorkerID          string        `env:"WORKER_ID"` // empty: a random one is generated
	Workers           int           `env:"WORKERS"            envDefault:"4"`
	WorkerBlockMS     int           `env:"WORKER_BLOCK_MS"    envDefault:"2000"`
	AutoclaimInterval time.Duration `env:"AUTOCLAIM_INTERVAL" envDefault:"15s"`
	AutoclaimMinIdle  time.Duration `env:"AUTOCLAIM_MIN_IDLE" envDefault:"60s"`
	ShutdownGrace     time.Duration `env:"WORKER_SHUTDOWN_GRACE" envDefault:"30s"`
	// Prometheus scrapes the worker here. A second worker on the same machine
	// needs its own port, e.g. WORKER_METRICS_ADDR=:9093.
	WorkerMetricsAddr string `env:"WORKER_METRICS_ADDR" envDefault:":9091"`
	// Mock provider knobs, so load tests can make it slower or flakier.
	MockLatencyScale float64 `env:"MOCK_LATENCY_SCALE" envDefault:"1"`
	MockFailureScale float64 `env:"MOCK_FAILURE_SCALE" envDefault:"1"`

	// Relay
	RelayInterval        time.Duration `env:"RELAY_INTERVAL"         envDefault:"100ms"`
	ReconcileInterval    time.Duration `env:"RECONCILE_INTERVAL"     envDefault:"30s"`
	ReconcileQueuedAfter time.Duration `env:"RECONCILE_QUEUED_AFTER" envDefault:"15m"`
	ReconcileLeaseAfter  time.Duration `env:"RECONCILE_LEASE_AFTER"  envDefault:"10m"`
	RelayMetricsAddr     string        `env:"RELAY_METRICS_ADDR"     envDefault:":9092"`

	// Object storage (S3 API): RustFS locally, R2 for the hosted demo.
	S3Endpoint        string        `env:"S3_ENDPOINT"`
	S3Region          string        `env:"S3_REGION"      envDefault:"us-east-1"`
	S3Bucket          string        `env:"S3_BUCKET"      envDefault:"genqueue-outputs"`
	S3AccessKeyID     string        `env:"S3_ACCESS_KEY_ID"`
	S3SecretAccessKey string        `env:"S3_SECRET_ACCESS_KEY"`
	OutputURLTTL      time.Duration `env:"OUTPUT_URL_TTL" envDefault:"15m"`
}

// Load reads Config from the environment.
func Load() (Config, error) {
	cfg, err := env.ParseAs[Config]()
	if err != nil {
		return Config{}, fmt.Errorf("load config: %w", err)
	}
	return cfg, nil
}
