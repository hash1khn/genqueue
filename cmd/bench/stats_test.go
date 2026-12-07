package main

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/hash1khn/genqueue/internal/testutil"
)

// The report's numbers come from these queries, so they are checked against
// jobs with known timings: the run's own jobs only, per lane and in total.
func TestQueryStats(t *testing.T) {
	_, db := testutil.Postgres(t)
	tn := testutil.Tenant(t, db, "pro")
	ctx := context.Background()
	t0 := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	at := func(s float64) time.Time { return t0.Add(time.Duration(s * float64(time.Second))) }

	type attempt struct {
		started, finished float64
		outcome           string
		gpuMs             int64
	}
	job := func(key, lane, status string, created, finished float64, attempts ...attempt) {
		t.Helper()
		var id string
		if err := db.QueryRow(ctx, `
			INSERT INTO generations (tenant_id, idempotency_key, request_hash, model, prompt, lane, status, attempts, created_at, finished_at)
			VALUES ($1, $2, '\x00', 'mock-image-fast', 'p', $3, $4, $5, $6, $7) RETURNING id`,
			tn.ID, key, lane, status, len(attempts), at(created), at(finished)).Scan(&id); err != nil {
			t.Fatal(err)
		}
		for i, a := range attempts {
			if _, err := db.Exec(ctx, `
				INSERT INTO generation_attempts (generation_id, attempt, worker_id, started_at, finished_at, outcome, gpu_ms)
				VALUES ($1, $2, 'w', $3, $4, $5, $6)`,
				id, i+1, at(a.started), at(a.finished), a.outcome, a.gpuMs); err != nil {
				t.Fatal(err)
			}
		}
	}
	// high: waits 1s and 2s; end-to-end 3s and 5s (the second after losing its first attempt to a crash).
	// Run IDs are unique per test tenant: other packages' tests share the database.
	run1, run2 := tn.ID+"-run1-", tn.ID+"-run2-"
	job(run1+"a", "high", "succeeded", 0, 3, attempt{1, 3, "succeeded", 2000})
	job(run1+"b", "high", "succeeded", 0, 5, attempt{2, 2.5, "lease_lost", 500}, attempt{3, 5, "succeeded", 1000})
	// low: waits 4s, then fails for good.
	job(run1+"c", "low", "failed", 1, 6, attempt{5, 6, "permanent_error", 300})
	// Another run's job: must not count.
	job(run2+"a", "low", "succeeded", 0, 100, attempt{50, 100, "succeeded", 9000})

	st, err := queryStats(ctx, db, run1)
	if err != nil {
		t.Fatal(err)
	}
	if tot := st.Total; tot.Jobs != 3 || tot.Succeeded != 2 || tot.Failed != 1 {
		t.Errorf("total = %d jobs, %d succeeded, %d failed; want 3, 2, 1", tot.Jobs, tot.Succeeded, tot.Failed)
	}
	high, low := st.Lanes["high"], st.Lanes["low"]
	if high.Jobs != 2 || low.Jobs != 1 || len(st.Lanes) != 2 {
		t.Errorf("lanes = %+v; want high 2 jobs, low 1", st.Lanes)
	}
	// percentile_cont interpolates: p95 of {1, 2} is 1 + 0.95 × (2 − 1).
	approx := func(name string, got, want float64) {
		t.Helper()
		if math.Abs(got-want) > 1e-6 {
			t.Errorf("%s = %v, want %v", name, got, want)
		}
	}
	approx("high wait p50", high.WaitP50, 1.5)
	approx("high wait p95", high.WaitP95, 1.95)
	approx("high e2e p95", high.E2EP95, 4.9)
	approx("low wait p95", low.WaitP95, 4)
	approx("low e2e p95 (no job succeeded)", low.E2EP95, 0)
	approx("total wait p95", st.Total.WaitP95, 2+0.9*2) // {1, 2, 4}: rank 0.95 × 2 = 1.9, between 2 and 4
	approx("total e2e p95 (succeeded only)", st.Total.E2EP95, 4.9)
	if st.Attempts != 4 {
		t.Errorf("attempts = %d, want 4", st.Attempts)
	}
	approx("gpu seconds", st.GPUSeconds, 3.8)
	approx("wasted gpu seconds", st.WastedGPUSecond, 0.8)
	approx("throughput", st.ThroughputPerS, 2.0/6) // 2 succeeded between t0 and t0+6s

	affected, recovery, err := crashStats(ctx, db, run1, at(1.5))
	if err != nil {
		t.Fatal(err)
	}
	if affected != 1 || recovery != 3500*time.Millisecond {
		t.Errorf("crash stats = %d jobs, %s; want 1, 3.5s", affected, recovery)
	}
	if affected, _, err := crashStats(ctx, db, run2, at(0)); err != nil || affected != 0 {
		t.Errorf("crash stats for a run without a crash = %d, %v", affected, err)
	}
}
