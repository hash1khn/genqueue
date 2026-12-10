package telemetry

// Prometheus metrics (docs/ARCHITECTURE.md §7). Each one is a package-level
// variable registered with the default registry by promauto, which also holds
// the Go runtime and process metrics (go_goroutines, process_cpu_seconds...).
// /metrics serves the default registry with promhttp.Handler().
//
// Labels stay low-cardinality: a label value becomes its own time series, so
// tenant IDs, job IDs and raw URL paths never go in a label. Routes are chi
// patterns ("/v1/generations/{id}"), and tenants appear only as their tier.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/hash1khn/genqueue/internal/models"
)

// Admission rejection reasons, the values of genqueue_jobs_rejected_total's label.
const (
	RejectRateLimited       = "rate_limited"
	RejectTenantConcurrency = "tenant_concurrency"
	RejectQueueFull         = "queue_full"
)

var (
	HTTPDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "genqueue_http_request_duration_seconds",
		Help:    "HTTP request latency, by chi route pattern.",
		Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10},
	}, []string{"route", "method", "code"})

	JobsAdmitted = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "genqueue_jobs_admitted_total",
		Help: "Jobs accepted by POST /v1/generations (202).",
	}, []string{"lane", "model"})

	JobsRejected = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "genqueue_jobs_rejected_total",
		Help: "Submissions turned away with 429, by reason.",
	}, []string{"reason"})

	// --- worker -----------------------------------------------------------

	JobWait = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "genqueue_job_wait_seconds",
		Help:    "Time a job spent queued (queued_at to claim), by lane. Measured by Postgres's clock.",
		Buckets: jobBuckets,
	}, []string{"lane"})

	JobRun = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "genqueue_job_run_seconds",
		Help:    "Wall time of one attempt (provider call and upload), by model and attempt outcome.",
		Buckets: jobBuckets,
	}, []string{"model", "outcome"})

	JobE2E = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "genqueue_job_e2e_seconds",
		Help:    "Time from submission to a succeeded result, retries included.",
		Buckets: jobBuckets,
	}, []string{"lane", "model"})

	Retries = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "genqueue_retries_total",
		Help: "Attempts that ended in a scheduled retry, by model and reason (transient_error, timeout).",
	}, []string{"model", "reason"})

	DLQ = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "genqueue_dlq_total",
		Help: "Jobs failed for good and copied to the dead-letter stream, by model and reason.",
	}, []string{"model", "reason"})

	GPUSeconds = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "genqueue_gpu_seconds_total",
		Help: "GPU time spent, by model, tenant tier and attempt outcome. Everything but outcome=succeeded is waste.",
	}, []string{"model", "tenant_tier", "outcome"})

	WorkersBusy = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "genqueue_workers_busy",
		Help: "Jobs running right now in this process.",
	})

	LeaseLost = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "genqueue_lease_lost_total",
		Help: "Attempts whose worker lost the lease, so its result was discarded (fenced) or it crashed.",
	}, []string{"model"})

	// --- relay ------------------------------------------------------------

	ReconcilerReenqueued = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "genqueue_reconciler_reenqueued_total",
		Help: "Jobs the reconciler put back in the queue, by reason (lost_message, redis_restart, abandoned_lease).",
	}, []string{"reason"})
)

// jobBuckets span a fast image (1s) to a slow video with retries (several minutes).
var jobBuckets = []float64{.05, .1, .25, .5, 1, 2, 4, 8, 15, 30, 60, 120, 300, 600}

// TierOfLane is the tenant tier a lane serves. The API picks the lane from
// the tier at submission (pro → high), so the lane is the tier the job was
// submitted under, and the worker doesn't need a join to label GPU time.
func TierOfLane(lane string) string {
	if lane == "high" {
		return "pro"
	}
	return "free"
}

func init() {
	// Create each reason's series at 0. A counter that doesn't exist until its
	// first increment makes rate() blind to that first increment, and leaves
	// dashboards showing "no data" instead of 0.
	for _, r := range []string{RejectRateLimited, RejectTenantConcurrency, RejectQueueFull} {
		JobsRejected.WithLabelValues(r)
	}
	for _, r := range []string{"lost_message", "redis_restart", "abandoned_lease"} {
		ReconcilerReenqueued.WithLabelValues(r)
	}
	// The same for the per-model failure counters: these are the rare events
	// (a crashed worker's lost lease happens once in a run) whose first
	// increment would otherwise never show up in increase() or rate().
	for _, m := range models.Names() {
		LeaseLost.WithLabelValues(m)
		for _, r := range []string{"transient_error", "timeout"} {
			Retries.WithLabelValues(m, r)
		}
		for _, r := range []string{"transient_error", "permanent_error", "timeout", "lease_lost"} {
			DLQ.WithLabelValues(m, r)
		}
	}
}

// Gauges read from Postgres and Redis at scrape time (see StateCollector).
var (
	queueDepthDesc = prometheus.NewDesc("genqueue_queue_depth",
		"Messages in the lane's stream (XLEN): waiting plus running.", []string{"lane"}, nil)
	outboxLagDesc = prometheus.NewDesc("genqueue_outbox_lag_seconds",
		"Age of the oldest due outbox row; grows if the relay falls behind.", nil, nil)
)

// StateCollector reads queue depth and outbox lag when Prometheus scrapes,
// instead of polling on a timer: no scrape, no Redis or Postgres commands
// (which matters on a hosted Redis billed per command), and every scrape sees
// fresh values. A value that can't be read is left out of that scrape, which
// Prometheus shows as a gap rather than a wrong number.
type StateCollector struct {
	Depth func(ctx context.Context, lane string) (int64, error)
	Lag   func(ctx context.Context) (time.Duration, error)
	Log   *slog.Logger
}

func (c StateCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- queueDepthDesc
	ch <- outboxLagDesc
}

func (c StateCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for _, lane := range []string{"high", "low"} {
		n, err := c.Depth(ctx, lane)
		if err != nil {
			c.Log.Warn("metrics: read queue depth", "lane", lane, "err", err)
			continue
		}
		ch <- prometheus.MustNewConstMetric(queueDepthDesc, prometheus.GaugeValue, float64(n), lane)
	}
	lag, err := c.Lag(ctx)
	if err != nil {
		c.Log.Warn("metrics: read outbox lag", "err", err)
		return
	}
	ch <- prometheus.MustNewConstMetric(outboxLagDesc, prometheus.GaugeValue, lag.Seconds())
}

// ServeMetrics serves /metrics on addr until ctx ends. The worker and relay
// have no HTTP API, so this is their only listener; the API serves /metrics on
// its own router instead.
func ServeMetrics(ctx context.Context, addr string, log *slog.Logger) error {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	return serve(ctx, "metrics", addr, mux, log)
}

// ServePprof serves the runtime profiles (net/http/pprof) on addr until ctx
// ends. Its own mux and port: pprof registers itself on http.DefaultServeMux,
// which nothing here serves, so profiles never leak onto the API's port.
func ServePprof(ctx context.Context, addr string, log *slog.Logger) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index) // also serves heap, goroutine, allocs, block, mutex...
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	return serve(ctx, "pprof", addr, mux, log)
}

func serve(ctx context.Context, name, addr string, h http.Handler, log *slog.Logger) error {
	srv := &http.Server{Addr: addr, Handler: h, ReadHeaderTimeout: 5 * time.Second}

	ln, err := net.Listen("tcp", addr) // listen now, so a port clash fails startup instead of being logged later
	if err != nil {
		return fmt.Errorf("%s listener: %w", name, err)
	}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		srv.Shutdown(shutdownCtx) //nolint:errcheck
	}()
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error(name+" server", "err", err)
		}
	}()
	log.Info(name+" listening", "addr", addr)
	return nil
}
