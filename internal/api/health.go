package api

import (
	"context"
	"log/slog"
	"net/http"
	"sync"
	"time"
)

// Check reports whether one dependency is reachable. Any function with this
// signature works, which is how Postgres and Redis plug in without this package
// importing either of them.
type Check func(ctx context.Context) error

type health struct {
	checks  map[string]Check
	timeout time.Duration
	log     *slog.Logger
}

type readyResponse struct {
	Status string            `json:"status"`
	Checks map[string]string `json:"checks"`
}

// live answers "is the process running?". It never touches dependencies: if
// Postgres is down, restarting the API won't fix it, so liveness must stay green.
func (h *health) live(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// ready answers "can this instance serve traffic right now?". It runs every
// check concurrently under one shared timeout, so a hung dependency costs at
// most h.timeout in total instead of h.timeout per check.
func (h *health) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), h.timeout)
	defer cancel()

	var (
		mu      sync.Mutex
		wg      sync.WaitGroup
		results = make(map[string]string, len(h.checks))
		healthy = true
	)
	for name, check := range h.checks {
		wg.Go(func() {
			err := check(ctx)

			mu.Lock() // maps aren't safe for concurrent writes
			defer mu.Unlock()
			if err != nil {
				// Log the real error, but don't put it in the response: it can
				// contain hostnames and other details a public endpoint shouldn't leak.
				h.log.WarnContext(ctx, "readiness check failed", "check", name, "err", err)
				results[name] = "unavailable"
				healthy = false
				return
			}
			results[name] = "ok"
		})
	}
	wg.Wait()

	if !healthy {
		writeJSON(w, http.StatusServiceUnavailable, readyResponse{Status: "unavailable", Checks: results})
		return
	}
	writeJSON(w, http.StatusOK, readyResponse{Status: "ok", Checks: results})
}
