package api

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"

	"github.com/hash1khn/genqueue/internal/auth"
	"github.com/hash1khn/genqueue/internal/store"
	"github.com/hash1khn/genqueue/internal/telemetry"
)

type requestIDKey struct{}

// requestID gives every request a random ID, returns it in the X-Request-Id
// header, and stores it in the context so logs and error responses can include it.
func requestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := uuid.NewString()
		w.Header().Set("X-Request-Id", id)
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), requestIDKey{}, id)))
	})
}

func requestIDFrom(ctx context.Context) string {
	id, _ := ctx.Value(requestIDKey{}).(string)
	return id
}

// requestLogger logs one line per request and records its duration in
// genqueue_http_request_duration_seconds. It's a middleware: a function that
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
			telemetry.HTTPDuration.
				WithLabelValues(routeOf(r), r.Method, strconv.Itoa(status)).
				Observe(time.Since(start).Seconds())
			log.LogAttrs(r.Context(), slog.LevelInfo, "http request",
				slog.String("method", r.Method),
				slog.String("path", r.URL.Path),
				slog.Int("status", status),
				slog.Float64("duration_ms", float64(time.Since(start).Microseconds())/1000),
				slog.String("request_id", requestIDFrom(r.Context())),
			)
		})
	}
}

// routeOf is the chi pattern the request matched, such as
// "/v1/generations/{id}". Labelling metrics with r.URL.Path instead would make
// every job ID its own time series. chi fills the pattern in while routing, so
// it's complete by the time the handler has returned.
func routeOf(r *http.Request) string {
	if rc := chi.RouteContext(r.Context()); rc != nil {
		if p := rc.RoutePattern(); p != "" {
			return p
		}
	}
	return "unmatched" // a 404 for a path no route matches
}

// requireTenant rejects requests without a valid API key and puts the caller's
// tenant in the request context for the handlers.
func requireTenant(a *auth.Authenticator, log *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			key, ok := auth.BearerToken(r.Header.Get("Authorization"))
			if !ok {
				unauthorized(w, "missing or malformed Authorization header; expected: Bearer <api key>")
				return
			}

			tenant, err := a.Tenant(r.Context(), key)
			if errors.Is(err, store.ErrNotFound) {
				unauthorized(w, "invalid API key")
				return
			}
			if err != nil {
				internalError(w, r, log, err)
				return
			}

			next.ServeHTTP(w, r.WithContext(auth.WithTenant(r.Context(), tenant)))
		})
	}
}

func unauthorized(w http.ResponseWriter, message string) {
	w.Header().Set("WWW-Authenticate", `Bearer realm="genqueue"`) // required on 401s by RFC 7235
	writeError(w, http.StatusUnauthorized, codeUnauthorized, message)
}

// tenantFrom returns the tenant requireTenant stored. It panics if there isn't
// one, because that can only mean a route was registered without requireTenant:
// a programming bug, which Recoverer turns into a 500.
func tenantFrom(r *http.Request) store.Tenant {
	t, ok := auth.TenantFrom(r.Context())
	if !ok {
		panic("api: handler reached without requireTenant middleware")
	}
	return t
}
