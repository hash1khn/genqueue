// Package api is the HTTP layer: routing, middleware and handlers.
package api

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/hash1khn/genqueue/internal/auth"
)

// Deps are the things handlers need. Passing them in explicitly (instead of
// using globals) is what makes handlers easy to test with fakes.
type Deps struct {
	Logger       *slog.Logger
	Checks       map[string]Check // dependency name → readiness check, for /readyz
	Auth         *auth.Authenticator
	Generations  GenerationStore
	Outputs      OutputSigner     // optional; without it output_url stays null
	OutputURLTTL time.Duration    // how long a presigned output link works
	Cancels      CancelPublisher  // optional; without it running jobs stop at their next heartbeat
	Events       EventPublisher   // optional; without it no live events are published
	Subscriber   EventSubscriber  // optional; without it GET /v1/generations/{id}/events doesn't exist
	SSEKeepAlive time.Duration    // SSE ping interval; 0 means 15s
	Shutdown     <-chan struct{}  // closed when the server starts shutting down, to end SSE streams
	RateLimiter  RateLimiter      // optional; without it submissions aren't rate limited
	Admission    Admitter         // optional; without it there's no admission control
	MaxBacklog   map[string]int64 // lane → queue depth at which new jobs get 429 queue_full
	LeaseTTL     time.Duration    // the workers' lease length, to estimate a dead worker's GPU time on cancel
	AdminKey     string           // ADMIN_API_KEY; empty turns the /admin routes off
	DLQ          DLQReplayer      // needed for /admin/dlq/replay
}

// NewRouter builds the HTTP handler for the API.
func NewRouter(d Deps) http.Handler {
	h := &health{checks: d.Checks, timeout: 2 * time.Second, log: d.Logger}
	g := &generations{
		store: d.Generations, outputs: d.Outputs, urlTTL: d.OutputURLTTL,
		cancels: d.Cancels, events: d.Events, limiter: d.RateLimiter, leaseTTL: d.LeaseTTL, log: d.Logger,
		admission: d.Admission, maxBacklog: d.MaxBacklog,
		subscriber: d.Subscriber, keepAlive: d.SSEKeepAlive, shutdown: d.Shutdown,
	}
	if g.keepAlive <= 0 {
		g.keepAlive = defaultKeepAlive
	}

	r := chi.NewRouter()
	// Order matters: each middleware wraps the ones after it. The logger sits
	// outside Recoverer, so a panic that Recoverer turns into a 500 still gets logged.
	r.Use(requestID)
	r.Use(traceRequests) // outside the logger, so its log line carries the trace_id
	r.Use(requestLogger(d.Logger))
	r.Use(middleware.Recoverer)

	r.Get("/healthz", h.live)
	r.Get("/readyz", h.ready)
	r.Handle("/metrics", promhttp.Handler()) // Prometheus scrapes this; no auth, like /healthz

	// Everything under /v1 needs an API key.
	r.Route("/v1", func(r chi.Router) {
		r.Use(requireTenant(d.Auth, d.Logger))
		r.Post("/generations", g.create)
		r.Get("/generations/{id}", g.get)
		r.Delete("/generations/{id}", g.cancel)
		if d.Subscriber != nil {
			r.Get("/generations/{id}/events", g.stream)
		}
	})

	// Operator endpoints. Without an admin key they don't exist (404), so an
	// unset ADMIN_API_KEY can never mean "no key needed".
	if d.AdminKey != "" && d.DLQ != nil {
		a := &admin{dlq: d.DLQ, log: d.Logger}
		r.Route("/admin", func(r chi.Router) {
			r.Use(requireAdmin(d.AdminKey))
			r.Post("/dlq/replay", a.replayDLQ)
		})
	}

	return r
}

// writeJSON sends v as a JSON response with the given status code.
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v) // the client may have gone; nothing useful to do on error
}
