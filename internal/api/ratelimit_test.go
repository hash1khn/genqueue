package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/hash1khn/genqueue/internal/ratelimit"
)

// fakeLimiter allows the first `allow` requests per tenant, then denies with
// retryAfter. With err set, every call fails as if Redis were down.
type fakeLimiter struct {
	mu         sync.Mutex
	allow      int
	retryAfter time.Duration
	err        error
	calls      map[string]int
}

func (f *fakeLimiter) Allow(_ context.Context, tenantID string, _ ratelimit.Limit) (ratelimit.Decision, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.calls == nil {
		f.calls = map[string]int{}
	}
	f.calls[tenantID]++
	if f.err != nil {
		return ratelimit.Decision{}, f.err
	}
	if f.calls[tenantID] > f.allow {
		return ratelimit.Decision{RetryAfter: f.retryAfter}, nil
	}
	return ratelimit.Decision{Allowed: true}, nil
}

func withLimiter(l RateLimiter) func(*Deps) { return func(d *Deps) { d.RateLimiter = l } }

func TestRateLimited(t *testing.T) {
	lim := &fakeLimiter{allow: 1, retryAfter: 2300 * time.Millisecond}
	router, _ := testServer(t, withLimiter(lim))

	if rec := do(router, http.MethodPost, "/v1/generations", "pro-key", "k1", validBody); rec.Code != http.StatusAccepted {
		t.Fatalf("first request: %d, want 202", rec.Code)
	}

	rec := do(router, http.MethodPost, "/v1/generations", "pro-key", "k2", validBody)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("second request: %d, want 429 (body: %s)", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Retry-After"); got != "3" { // 2.3s rounded up
		t.Errorf("Retry-After = %q, want \"3\"", got)
	}
	var body errorBody
	if err := json.NewDecoder(rec.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if body.Error.Code != codeRateLimited || body.Error.RetryAfterS != 3 {
		t.Errorf("error = %+v, want rate_limited with retry_after_s 3", body.Error)
	}
}

// Retrying a request that already succeeded must not be limited, and must not
// spend a token: the replay is answered before the limiter is asked.
func TestReplayIsNotRateLimited(t *testing.T) {
	lim := &fakeLimiter{allow: 1}
	router, _ := testServer(t, withLimiter(lim))

	for i := range 3 {
		rec := do(router, http.MethodPost, "/v1/generations", "pro-key", "same-key", validBody)
		want := http.StatusOK
		if i == 0 {
			want = http.StatusAccepted
		}
		if rec.Code != want {
			t.Fatalf("attempt %d: %d, want %d", i+1, rec.Code, want)
		}
	}
	if n := lim.calls["tenant-pro"]; n != 1 {
		t.Errorf("limiter asked %d times, want once (replays are free)", n)
	}
}

// Each tenant has its own bucket.
func TestRateLimitIsPerTenant(t *testing.T) {
	lim := &fakeLimiter{allow: 1, retryAfter: time.Second}
	router, _ := testServer(t, withLimiter(lim))

	do(router, http.MethodPost, "/v1/generations", "pro-key", "a1", validBody)
	if rec := do(router, http.MethodPost, "/v1/generations", "pro-key", "a2", validBody); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("pro tenant's second request: %d, want 429", rec.Code)
	}
	if rec := do(router, http.MethodPost, "/v1/generations", "free-key", "b1", validBody); rec.Code != http.StatusAccepted {
		t.Errorf("free tenant's first request: %d, want 202", rec.Code)
	}
}

// If Redis is down the limiter can't answer; the request goes through.
func TestRateLimiterDownFailsOpen(t *testing.T) {
	router, _ := testServer(t, withLimiter(&fakeLimiter{err: errors.New("redis: connection refused")}))
	if rec := do(router, http.MethodPost, "/v1/generations", "pro-key", "k1", validBody); rec.Code != http.StatusAccepted {
		t.Errorf("status = %d, want 202 (fail open)", rec.Code)
	}
}
