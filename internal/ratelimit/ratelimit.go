// Package ratelimit is a per-tenant token bucket in Redis. The bucket logic
// is a Lua script (token_bucket.lua), embedded into the binary at build time,
// so a check is one atomic round trip however many API instances share Redis.
// See docs/ARCHITECTURE.md §4.1.
package ratelimit

import (
	"context"
	_ "embed"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

//go:embed token_bucket.lua
var tokenBucketLua string

// NewScript sends the script by its SHA1 (EVALSHA) and falls back to sending
// the whole source (EVAL) the first time Redis hasn't seen it.
var tokenBucket = redis.NewScript(tokenBucketLua)

// Limit is one tenant's allowance.
type Limit struct {
	PerMinute int // the sustained rate
	Burst     int // how many requests may arrive back to back after a quiet spell
}

// ForTenant turns a tenant's rate_limit_per_min into a Limit. The burst is ten
// seconds' worth of the rate (at least 1): enough for a client that batches a
// few submissions, not enough to send a whole minute's quota in one instant.
func ForTenant(perMinute int) Limit {
	return Limit{PerMinute: perMinute, Burst: max(1, perMinute/6)}
}

// Decision is the outcome of one check.
type Decision struct {
	Allowed    bool
	RetryAfter time.Duration // when denied: how long until a token is available
	Remaining  float64       // tokens left after this request
}

// RetryAfterSeconds is RetryAfter rounded up to whole seconds, at least 1:
// the unit of the HTTP Retry-After header. Rounding down could tell a client
// to retry before a token exists.
func (d Decision) RetryAfterSeconds() int {
	return max(1, int(math.Ceil(d.RetryAfter.Seconds())))
}

// Limiter checks tenants against their buckets.
type Limiter struct {
	rdb redis.Scripter
}

func New(rdb redis.Scripter) *Limiter { return &Limiter{rdb: rdb} }

// Key is the Redis key of a tenant's bucket.
func Key(tenantID string) string { return "rl:" + tenantID }

// Allow takes one token from the tenant's bucket if there is one.
func (l *Limiter) Allow(ctx context.Context, tenantID string, lim Limit) (Decision, error) {
	if lim.PerMinute <= 0 || lim.Burst <= 0 {
		return Decision{}, fmt.Errorf("invalid limit %+v", lim)
	}
	rate := float64(lim.PerMinute) / 60
	res, err := tokenBucket.Run(ctx, l.rdb, []string{Key(tenantID)}, rate, lim.Burst).Slice()
	if err != nil {
		return Decision{}, fmt.Errorf("token bucket: %w", err)
	}
	if len(res) != 3 {
		return Decision{}, fmt.Errorf("token bucket: unexpected reply %v", res)
	}
	allowed, _ := res[0].(int64)
	wait, err1 := strconv.ParseFloat(fmt.Sprint(res[1]), 64)
	left, err2 := strconv.ParseFloat(fmt.Sprint(res[2]), 64)
	if err1 != nil || err2 != nil {
		return Decision{}, fmt.Errorf("token bucket: unexpected reply %v", res)
	}
	return Decision{
		Allowed:    allowed == 1,
		RetryAfter: time.Duration(wait * float64(time.Second)),
		Remaining:  left,
	}, nil
}
