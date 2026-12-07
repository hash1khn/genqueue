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
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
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
)

func init() {
	// Create each reason's series at 0. A counter that doesn't exist until its
	// first increment makes rate() blind to that first increment, and leaves
	// dashboards showing "no data" instead of 0.
	for _, r := range []string{RejectRateLimited, RejectTenantConcurrency, RejectQueueFull} {
		JobsRejected.WithLabelValues(r)
	}
}
