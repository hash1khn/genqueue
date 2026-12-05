// Package api is the HTTP layer: routing, middleware and handlers.
package api

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
)

// Deps are the things handlers need. Passing them in explicitly (instead of
// using globals) is what makes handlers easy to test with fakes.
type Deps struct {
	Logger *slog.Logger
	Checks map[string]Check // dependency name → readiness check, for /readyz
}

// NewRouter builds the HTTP handler for the API.
func NewRouter(d Deps) http.Handler {
	h := &health{checks: d.Checks, timeout: 2 * time.Second, log: d.Logger}

	r := chi.NewRouter()
	// Order matters: each middleware wraps the ones after it. The logger sits
	// outside Recoverer, so a panic that Recoverer turns into a 500 still gets logged.
	r.Use(middleware.RequestID)
	r.Use(requestLogger(d.Logger))
	r.Use(middleware.Recoverer)

	r.Get("/healthz", h.live)
	r.Get("/readyz", h.ready)

	return r
}

// requestLogger logs one line per request. It's a middleware: a function that
// takes the next handler and returns a new handler wrapping it.
func requestLogger(log *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			// http.ResponseWriter doesn't expose the status code, so wrap it to record it.
			ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)

			next.ServeHTTP(ww, r)

			status := ww.Status()
			if status == 0 { // handler wrote nothing: net/http sends 200
				status = http.StatusOK
			}
			log.LogAttrs(r.Context(), slog.LevelInfo, "http request",
				slog.String("method", r.Method),
				slog.String("path", r.URL.Path),
				slog.Int("status", status),
				slog.Float64("duration_ms", float64(time.Since(start).Microseconds())/1000),
				slog.String("request_id", middleware.GetReqID(r.Context())),
			)
		})
	}
}

// writeJSON sends v as a JSON response with the given status code.
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v) // the client may have gone; nothing useful to do on error
}
