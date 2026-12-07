package ratelimit_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/hash1khn/genqueue/internal/ratelimit"
	"github.com/hash1khn/genqueue/internal/testutil"
)

func TestForTenant(t *testing.T) {
	for _, tt := range []struct{ perMin, burst int }{{600, 100}, {60, 10}, {6, 1}, {1, 1}} {
		if got := ratelimit.ForTenant(tt.perMin); got.Burst != tt.burst || got.PerMinute != tt.perMin {
			t.Errorf("ForTenant(%d) = %+v, want burst %d", tt.perMin, got, tt.burst)
		}
	}
}

func TestRetryAfterSeconds(t *testing.T) {
	for _, tt := range []struct {
		d    time.Duration
		want int
	}{{0, 1}, {10 * time.Millisecond, 1}, {time.Second, 1}, {1001 * time.Millisecond, 2}, {59500 * time.Millisecond, 60}} {
		if got := (ratelimit.Decision{RetryAfter: tt.d}).RetryAfterSeconds(); got != tt.want {
			t.Errorf("RetryAfterSeconds(%s) = %d, want %d", tt.d, got, tt.want)
		}
	}
}

// newLimiter returns a limiter and a fresh tenant ID whose bucket is deleted
// when the test ends.
func newLimiter(t *testing.T) (*ratelimit.Limiter, *redis.Client, string) {
	t.Helper()
	rdb := testutil.Redis(t)
	tenant := uuid.NewString()
	t.Cleanup(func() { rdb.Del(context.Background(), ratelimit.Key(tenant)) })
	return ratelimit.New(rdb), rdb, tenant
}

func allow(t *testing.T, l *ratelimit.Limiter, tenant string, lim ratelimit.Limit) ratelimit.Decision {
	t.Helper()
	d, err := l.Allow(context.Background(), tenant, lim)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// A new tenant can send a full burst at once; the next request is refused
// with the time until the next token (1/rate = 1s at 60 per minute).
func TestBurstThenDenied(t *testing.T) {
	l, _, tenant := newLimiter(t)
	lim := ratelimit.Limit{PerMinute: 60, Burst: 10}

	for i := range 10 {
		if d := allow(t, l, tenant, lim); !d.Allowed {
			t.Fatalf("request %d of the burst denied: %+v", i+1, d)
		}
	}
	d := allow(t, l, tenant, lim)
	if d.Allowed {
		t.Fatalf("request 11 allowed, want denied: %+v", d)
	}
	if d.RetryAfter <= 900*time.Millisecond || d.RetryAfter > time.Second {
		t.Errorf("RetryAfter = %s, want just under 1s", d.RetryAfter)
	}
	if d.RetryAfterSeconds() != 1 {
		t.Errorf("RetryAfterSeconds = %d, want 1", d.RetryAfterSeconds())
	}
}

// Tokens come back at the configured rate, and never beyond the burst.
func TestRefill(t *testing.T) {
	l, _, tenant := newLimiter(t)
	lim := ratelimit.Limit{PerMinute: 6000, Burst: 5} // 100 tokens a second

	for range 5 {
		allow(t, l, tenant, lim)
	}
	if allow(t, l, tenant, lim).Allowed {
		t.Fatal("empty bucket allowed a request")
	}
	time.Sleep(30 * time.Millisecond) // ~3 tokens
	if d := allow(t, l, tenant, lim); !d.Allowed || d.Remaining < 1 || d.Remaining > 3 {
		t.Errorf("after 30ms: %+v, want allowed with ~2 left", d)
	}

	time.Sleep(200 * time.Millisecond) // 20 tokens' worth, capped at 5
	if d := allow(t, l, tenant, lim); d.Remaining > 4.0001 {
		t.Errorf("remaining = %.2f after a long wait, want at most burst-1 = 4", d.Remaining)
	}
}

// The reason the bucket is a Lua script: 50 requests at the same moment against
// a bucket of 10 must let exactly 10 through. A read-then-write done from Go
// would let several requests read the same token count and all spend it.
func TestConcurrentRequestsCannotOverspend(t *testing.T) {
	l, _, tenant := newLimiter(t)
	lim := ratelimit.Limit{PerMinute: 1, Burst: 10} // refill is negligible during the test

	const requests = 50
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		allowed int
	)
	start := make(chan struct{})
	for range requests {
		wg.Go(func() {
			<-start
			d, err := l.Allow(context.Background(), tenant, lim)
			if err != nil {
				t.Errorf("Allow: %v", err)
				return
			}
			if d.Allowed {
				mu.Lock()
				allowed++
				mu.Unlock()
			}
		})
	}
	close(start)
	wg.Wait()
	if allowed != 10 {
		t.Errorf("%d of %d concurrent requests allowed, want exactly the burst (10)", allowed, requests)
	}
}

func TestTenantsAreIndependent(t *testing.T) {
	l, _, a := newLimiter(t)
	_, _, b := newLimiter(t)
	lim := ratelimit.Limit{PerMinute: 1, Burst: 1}
	allow(t, l, a, lim)
	if allow(t, l, a, lim).Allowed {
		t.Fatal("tenant a allowed twice with a burst of 1")
	}
	if !allow(t, l, b, lim).Allowed {
		t.Error("tenant b was limited by tenant a's requests")
	}
}

// An idle bucket expires (it would be full again by then anyway), so tenants
// that stop sending don't leave keys in Redis forever.
func TestBucketExpires(t *testing.T) {
	l, rdb, tenant := newLimiter(t)
	allow(t, l, tenant, ratelimit.Limit{PerMinute: 60, Burst: 10}) // full again after 10s
	ttl := rdb.PTTL(context.Background(), ratelimit.Key(tenant)).Val()
	if ttl < 10*time.Second || ttl > 12*time.Second {
		t.Errorf("bucket TTL = %s, want the full-refill time (10s) plus a margin", ttl)
	}
}

func TestInvalidLimit(t *testing.T) {
	l, _, tenant := newLimiter(t)
	if _, err := l.Allow(context.Background(), tenant, ratelimit.Limit{PerMinute: 0, Burst: 1}); err == nil {
		t.Error("a zero rate was accepted")
	}
}
