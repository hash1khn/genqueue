// Package admission decides whether the system can take a new job (ADR-0005):
// is the lane's queue already too deep, and does the tenant already have
// max_in_flight jobs in progress? Rejecting early, with a Retry-After, keeps
// latency bounded for the jobs that are accepted instead of letting every
// job wait longer. See docs/ARCHITECTURE.md §4.1.
//
// The state lives in Redis:
//
//	inflight:{tenant}   jobs admitted and not yet finished (a fast approximation;
//	                    Postgres is authoritative and the reconciler resyncs it)
//	tput:{lane}:{sec}   messages finished on the lane during that second
package admission

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/redis/go-redis/v9"

	"github.com/hash1khn/genqueue/internal/queue"
)

const (
	// ThroughputWindow is how many recent seconds the throughput estimate averages.
	ThroughputWindow = 30
	// MaxRetryAfterS caps queue_full's Retry-After, and is used when there is
	// no throughput to estimate from (cold start, no workers).
	MaxRetryAfterS = 120
	// TenantRetryAfterS is tenant_concurrency's Retry-After. When one of the
	// tenant's own jobs will finish is unknown; a few seconds is a fair guess.
	TenantRetryAfterS = 5
)

// InFlightKey is the Redis key of a tenant's in-flight counter.
func InFlightKey(tenantID string) string { return "inflight:" + tenantID }

// "If below the limit, take a slot", as one script. Done as a GET and then an
// INCR from Go, concurrent requests would all read the same count and all pass.
// Returns the new count, or -1 if the tenant is at its limit.
var acquireScript = redis.NewScript(`
local n = tonumber(redis.call('GET', KEYS[1]) or '0')
if n >= tonumber(ARGV[1]) then return -1 end
return redis.call('INCR', KEYS[1])
`)

// DECR, but never below 0. The counter can be low after a resync (a job
// admitted while Postgres was being counted), and a negative count would let
// the tenant run more than its limit.
var releaseScript = redis.NewScript(`
local n = redis.call('DECR', KEYS[1])
if n < 0 then redis.call('SET', KEYS[1], 0) return 0 end
return n
`)

// Count one finished message in the current second's bucket, by Redis's clock.
// (These two scripts build key names from TIME instead of receiving them in
// KEYS. That is fine on a single Redis, which is all genqueue uses; Redis
// Cluster would need every key declared.)
var recordScript = redis.NewScript(`
local now = redis.call('TIME')[1]
local k = KEYS[1] .. ':' .. now
redis.call('INCR', k)
redis.call('EXPIRE', k, ARGV[1])
return 1
`)

// Average finished messages per second over the last ARGV[1] complete seconds
// (the current, partial second is left out). A string: Redis would truncate a
// Lua float to an integer.
var rateScript = redis.NewScript(`
local now = tonumber(redis.call('TIME')[1])
local w = tonumber(ARGV[1])
local sum = 0
for s = now - w, now - 1 do
  sum = sum + tonumber(redis.call('GET', KEYS[1] .. ':' .. s) or '0')
end
return tostring(sum / w)
`)

// Admission talks to Redis for admission decisions.
type Admission struct {
	rdb *redis.Client
}

func New(rdb *redis.Client) *Admission { return &Admission{rdb: rdb} }

// Acquire takes one of the tenant's in-flight slots if it has one free.
func (a *Admission) Acquire(ctx context.Context, tenantID string, maxInFlight int) (bool, error) {
	n, err := acquireScript.Run(ctx, a.rdb, []string{InFlightKey(tenantID)}, maxInFlight).Int64()
	if err != nil {
		return false, fmt.Errorf("acquire in-flight slot: %w", err)
	}
	return n >= 0, nil
}

// Release gives a slot back. Call it exactly once per admitted job, when the
// job reaches succeeded, failed or cancelled, or when it was never created.
func (a *Admission) Release(ctx context.Context, tenantID string) error {
	if err := releaseScript.Run(ctx, a.rdb, []string{InFlightKey(tenantID)}).Err(); err != nil {
		return fmt.Errorf("release in-flight slot: %w", err)
	}
	return nil
}

// Readmit takes a slot without checking the limit, for a job that was admitted
// once already and is being replayed from the DLQ. Refusing it would leave the
// job queued in Postgres but uncounted; going over the limit for a while is
// the smaller problem, and it corrects itself as jobs finish.
func (a *Admission) Readmit(ctx context.Context, tenantID string) error {
	if err := a.rdb.Incr(ctx, InFlightKey(tenantID)).Err(); err != nil {
		return fmt.Errorf("readmit: %w", err)
	}
	return nil
}

// Drift is a counter Resync found wrong.
type Drift struct {
	TenantID string
	Was, Now int // Redis's count before, Postgres's count it was set to
}

// Counters reads every tenant's in-flight counter, without changing any.
// make verify compares them with Postgres.
func (a *Admission) Counters(ctx context.Context) (map[string]int, error) {
	out := map[string]int{}
	iter := a.rdb.Scan(ctx, 0, InFlightKey("*"), 500).Iterator()
	for key := range iter.Vals(ctx) {
		n, err := a.rdb.Get(ctx, key).Int()
		if err != nil && !errors.Is(err, redis.Nil) { // deleted since the scan: 0
			return nil, fmt.Errorf("read %s: %w", key, err)
		}
		out[strings.TrimPrefix(key, InFlightKey(""))] = n
	}
	if err := iter.Err(); err != nil {
		return nil, fmt.Errorf("scan in-flight counters: %w", err)
	}
	return out, nil
}

// For each key, "if it still holds the value we read, set it to the count"
// (ARGV holds pairs: the value read, "" for no key; then the count, where 0
// deletes the key). Returns the 1-based indexes of the keys it wrote.
var resyncScript = redis.NewScript(`
local written = {}
for i, key in ipairs(KEYS) do
  if (redis.call('GET', key) or '') == ARGV[2*i-1] then
    if ARGV[2*i] == '0' then redis.call('DEL', key) else redis.call('SET', key, ARGV[2*i]) end
    written[#written+1] = i
  end
end
return written
`)

// Resync sets every tenant's in-flight counter to the authoritative count from
// Postgres (count returns tenant → jobs in flight; a tenant missing has none)
// and reports the counters it corrected.
//
// The counter drifts when something dies between a Postgres commit and the
// Redis call that should follow it (an API crash after Acquire, a worker
// crash after Finish), or when Redis loses recent writes. Resync bounds the
// damage to one reconciler interval.
//
// Under load, Acquire and Release run while Resync does, so the order matters.
// It reads the counters first, then counts Postgres, then writes each counter
// only if nobody changed it since it was read. Writing blindly would undo a
// release that landed after the count (the job was counted as running, then
// finished and released its slot): the counter would stay one too high, with
// nothing left to release it, until the next resync (seen in the priority
// load test). A counter that changed is skipped and fixed next cycle.
//
// What remains: a job admitted (INCR) before the read but committed after the
// count is missing from the new value until the next resync, so the tenant can
// briefly run one job over its limit. Release never goes below 0, so this never
// outlives the jobs in flight. The alternative would be making every admission
// wait on Postgres.
func (a *Admission) Resync(ctx context.Context, count func(context.Context) (map[string]int, error)) ([]Drift, error) {
	// 1. The counters as they are now. SCAN, not KEYS: it walks the keyspace
	//    in pages instead of blocking Redis.
	read := map[string]string{} // tenant → counter value; no entry for no key
	var keys []string
	iter := a.rdb.Scan(ctx, 0, InFlightKey("*"), 500).Iterator()
	for key := range iter.Vals(ctx) { // a range-over-func iterator (Go 1.23+)
		keys = append(keys, key)
	}
	if err := iter.Err(); err != nil {
		return nil, fmt.Errorf("scan in-flight counters: %w", err)
	}
	if len(keys) > 0 {
		vals, err := a.rdb.MGet(ctx, keys...).Result()
		if err != nil {
			return nil, fmt.Errorf("read in-flight counters: %w", err)
		}
		for i, key := range keys {
			if s, ok := vals[i].(string); ok { // nil: deleted since the SCAN
				read[strings.TrimPrefix(key, InFlightKey(""))] = s
			}
		}
	}

	// 2. The truth.
	counts, err := count(ctx)
	if err != nil {
		return nil, err
	}

	// 3. The counters that differ, written only if unchanged since step 1.
	var drifts []Drift
	var writeKeys []string
	var args []any
	seen := map[string]bool{}
	check := func(id string) {
		if seen[id] {
			return
		}
		seen[id] = true
		was, _ := strconv.Atoi(read[id]) // no key reads as 0
		if want := counts[id]; was != want {
			drifts = append(drifts, Drift{TenantID: id, Was: was, Now: want})
			writeKeys = append(writeKeys, InFlightKey(id))
			args = append(args, read[id], want)
		}
	}
	for id := range read {
		check(id)
	}
	for id := range counts {
		check(id)
	}
	if len(drifts) == 0 {
		return nil, nil
	}
	written, err := resyncScript.Run(ctx, a.rdb, writeKeys, args...).Int64Slice()
	if err != nil {
		return nil, fmt.Errorf("write in-flight counters: %w", err)
	}
	corrected := make([]Drift, 0, len(written))
	for _, i := range written {
		corrected = append(corrected, drifts[i-1])
	}
	return corrected, nil
}

func throughputKey(lane string) string { return "tput:" + lane }

// RecordFinished counts one message a worker finished with on the lane (any
// outcome that acks it), for the throughput estimate.
func (a *Admission) RecordFinished(ctx context.Context, lane string) error {
	err := recordScript.Run(ctx, a.rdb, []string{throughputKey(lane)}, 2*ThroughputWindow).Err()
	if err != nil {
		return fmt.Errorf("record throughput: %w", err)
	}
	return nil
}

// Throughput is the lane's recent rate of finished messages per second.
func (a *Admission) Throughput(ctx context.Context, lane string) (float64, error) {
	s, err := rateScript.Run(ctx, a.rdb, []string{throughputKey(lane)}, ThroughputWindow).Text()
	if err != nil {
		return 0, fmt.Errorf("read throughput: %w", err)
	}
	return strconv.ParseFloat(s, 64)
}

// Backlog is the result of a queue-depth check.
type Backlog struct {
	Full        bool
	Depth       int64   // messages in the lane's stream: waiting plus being worked on
	Throughput  float64 // finished per second, recently
	RetryAfterS int     // when Full
}

// CheckBacklog reports whether the lane already holds maxDepth messages or
// more. It changes nothing, so it runs before Acquire.
func (a *Admission) CheckBacklog(ctx context.Context, lane string, maxDepth int64) (Backlog, error) {
	depth, err := a.rdb.XLen(ctx, queue.StreamFor(lane)).Result()
	if err != nil {
		return Backlog{}, fmt.Errorf("xlen: %w", err)
	}
	b := Backlog{Depth: depth}
	if depth < maxDepth {
		return b, nil
	}
	b.Full = true
	b.Throughput, err = a.Throughput(ctx, lane)
	if err != nil {
		return Backlog{}, err
	}
	b.RetryAfterS = RetryAfter(depth, b.Throughput)
	return b, nil
}

// RetryAfter estimates how long the queue needs to drain: depth / throughput
// seconds, rounded up and clamped to 1..MaxRetryAfterS. With no throughput
// (no workers, or a cold start) there's nothing to estimate from, so it
// answers the maximum.
func RetryAfter(depth int64, throughput float64) int {
	if throughput <= 0 {
		return MaxRetryAfterS
	}
	s := math.Ceil(float64(depth) / throughput)
	return int(min(max(s, 1), MaxRetryAfterS))
}
