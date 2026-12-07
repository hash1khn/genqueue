// Package verify checks the invariants a load test must leave intact
// (docs/ARCHITECTURE.md §8). `make verify` runs it after a k6 run, once the
// system has drained:
//
//   - every admitted job ended in a terminal state
//   - no attempt row is left open (outcome IS NULL)
//   - the outbox is empty, and the lanes hold no messages, pending or not
//   - each tenant's in-flight counter in Redis matches Postgres
//   - each job's gpu_ms_total equals the sum of its attempts' gpu_ms
//
// A load test that "passes" on latency but breaks one of these has lost or
// double-counted work, which is worse than being slow.
package verify

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/hash1khn/genqueue/internal/admission"
	"github.com/hash1khn/genqueue/internal/queue"
	"github.com/hash1khn/genqueue/internal/store"
)

// Result is one invariant's outcome.
type Result struct {
	Name   string
	OK     bool
	Detail string // what was wrong; empty when OK
}

// Verifier checks the invariants for one tenant, or all of them when Tenant
// is "". The stream checks only make sense for the whole system, so they run
// only then.
type Verifier struct {
	DB     *store.Store
	Redis  *redis.Client
	Tenant string
}

// WaitIdle polls until no job is in flight and the outbox is empty, or until
// timeout. After a load test, retries with backoff can keep jobs busy for a
// while after k6 has stopped sending.
func (v Verifier) WaitIdle(ctx context.Context, timeout, every time.Duration) (bool, error) {
	deadline := time.Now().Add(timeout)
	for {
		inv, err := v.DB.Invariants(ctx, v.Tenant)
		if err != nil {
			return false, err
		}
		if inv.Idle() {
			return true, nil
		}
		if time.Now().After(deadline) {
			return false, nil
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(every):
		}
	}
}

// Check evaluates every invariant once.
func (v Verifier) Check(ctx context.Context) ([]Result, error) {
	inv, err := v.DB.Invariants(ctx, v.Tenant)
	if err != nil {
		return nil, err
	}
	results := []Result{
		check("every admitted job is terminal", len(inv.InFlight) == 0, "still in flight: %s", formatCounts(inv.InFlight)),
		check("no attempt is left open", inv.OpenAttempts == 0, "%d attempt rows have no outcome", inv.OpenAttempts),
		check("the outbox is empty", inv.OutboxRows == 0, "%d outbox rows", inv.OutboxRows),
		check("gpu_ms_total = sum of attempts' gpu_ms", len(inv.GPUMismatches) == 0, "jobs: %s", strings.Join(inv.GPUMismatches, ", ")),
	}

	counters, err := v.counterDrift(ctx)
	if err != nil {
		return nil, err
	}
	results = append(results, check("in-flight counters match Postgres", len(counters) == 0, "%s", strings.Join(counters, "; ")))

	if v.Tenant == "" {
		r, err := v.streams(ctx)
		if err != nil {
			return nil, err
		}
		results = append(results, r)
	}
	return results, nil
}

// counterDrift lists the tenants whose Redis counter differs from Postgres.
func (v Verifier) counterDrift(ctx context.Context) ([]string, error) {
	want, err := v.DB.InFlightCounts(ctx)
	if err != nil {
		return nil, err
	}
	got, err := admission.New(v.Redis).Counters(ctx)
	if err != nil {
		return nil, err
	}
	tenants := map[string]bool{} // every tenant with a counter, a count, or both
	for id := range want {
		tenants[id] = true
	}
	for id := range got {
		tenants[id] = true
	}
	var drift []string
	for _, id := range slices.Sorted(maps.Keys(tenants)) {
		if v.Tenant != "" && id != v.Tenant {
			continue
		}
		if got[id] != want[id] { // a missing key reads as 0 on both sides
			drift = append(drift, fmt.Sprintf("tenant %s: redis %d, postgres %d", id, got[id], want[id]))
		}
	}
	return drift, nil
}

// streams checks that both lanes are empty and nothing is pending. Workers
// XDEL every message they ack, so leftovers are messages nobody finished.
func (v Verifier) streams(ctx context.Context) (Result, error) {
	var problems []string
	for _, s := range []string{queue.StreamHigh, queue.StreamLow} {
		n, err := v.Redis.XLen(ctx, s).Result()
		if err != nil {
			return Result{}, fmt.Errorf("xlen %s: %w", s, err)
		}
		p, err := v.Redis.XPending(ctx, s, queue.Group).Result()
		if err != nil && !strings.HasPrefix(err.Error(), "NOGROUP") {
			return Result{}, fmt.Errorf("xpending %s: %w", s, err)
		}
		pending := int64(0)
		if p != nil {
			pending = p.Count
		}
		if n != 0 || pending != 0 {
			problems = append(problems, fmt.Sprintf("%s: %d entries, %d pending", s, n, pending))
		}
	}
	return check("the lanes are drained", len(problems) == 0, "%s", strings.Join(problems, "; ")), nil
}

func check(name string, ok bool, format string, args ...any) Result {
	r := Result{Name: name, OK: ok}
	if !ok {
		r.Detail = fmt.Sprintf(format, args...)
	}
	return r
}

func formatCounts(m map[string]int) string {
	var parts []string
	for _, k := range slices.Sorted(maps.Keys(m)) {
		parts = append(parts, fmt.Sprintf("%d %s", m[k], k))
	}
	return strings.Join(parts, ", ")
}
