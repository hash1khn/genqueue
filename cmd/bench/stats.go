package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// laneStats are one lane's numbers for a run, computed from Postgres: the
// source of truth for what happened to every job, unlike client-side timings.
type laneStats struct {
	Lane                       string
	Jobs, Succeeded, Failed    int
	WaitP50, WaitP95, E2EP95   float64 // seconds; wait = created → first attempt started
	FirstCreated, LastFinished time.Time
}

// runStats are a run's numbers: per lane, and totals.
type runStats struct {
	Lanes           map[string]laneStats
	Total           laneStats // Lane is ""
	Attempts        int
	GPUSeconds      float64
	WastedGPUSecond float64 // attempts that didn't succeed
	ThroughputPerS  float64 // succeeded jobs / (last finished − first created)
}

// queryStats computes the stats of the jobs whose Idempotency-Key starts with prefix.
func queryStats(ctx context.Context, db *pgxpool.Pool, prefix string) (runStats, error) {
	st := runStats{Lanes: map[string]laneStats{}}
	// GROUPING SETS ((lane), ()): one row per lane, plus a row for all lanes
	// together, where lane is NULL. percentile_cont interpolates, like Prometheus does.
	rows, err := db.Query(ctx, `
		WITH j AS (
		  SELECT g.lane, g.status, g.created_at, g.finished_at,
		         extract(epoch FROM a.started_at - g.created_at)::float8 AS wait_s,
		         extract(epoch FROM g.finished_at - g.created_at)::float8 AS e2e_s
		    FROM generations g
		    LEFT JOIN generation_attempts a ON a.generation_id = g.id AND a.attempt = 1
		   WHERE starts_with(g.idempotency_key, $1)
		)
		SELECT COALESCE(lane, ''), count(*),
		       count(*) FILTER (WHERE status = 'succeeded'),
		       count(*) FILTER (WHERE status = 'failed'),
		       COALESCE(percentile_cont(0.5)  WITHIN GROUP (ORDER BY wait_s), 0),
		       COALESCE(percentile_cont(0.95) WITHIN GROUP (ORDER BY wait_s), 0),
		       COALESCE(percentile_cont(0.95) WITHIN GROUP (ORDER BY e2e_s) FILTER (WHERE status = 'succeeded'), 0),
		       min(created_at), COALESCE(max(finished_at), min(created_at))
		  FROM j GROUP BY GROUPING SETS ((lane), ())`, prefix)
	if err != nil {
		return st, fmt.Errorf("lane stats: %w", err)
	}
	for rows.Next() {
		var l laneStats
		if err := rows.Scan(&l.Lane, &l.Jobs, &l.Succeeded, &l.Failed, &l.WaitP50, &l.WaitP95, &l.E2EP95,
			&l.FirstCreated, &l.LastFinished); err != nil {
			rows.Close()
			return st, fmt.Errorf("scan lane stats: %w", err)
		}
		if l.Lane == "" {
			st.Total = l
		} else {
			st.Lanes[l.Lane] = l
		}
	}
	if err := rows.Err(); err != nil {
		return st, fmt.Errorf("lane stats: %w", err)
	}

	var gpuMs, wastedMs int64
	if err := db.QueryRow(ctx, `
		SELECT count(*), COALESCE(sum(a.gpu_ms), 0)::bigint,
		       COALESCE(sum(a.gpu_ms) FILTER (WHERE a.outcome IS DISTINCT FROM 'succeeded'), 0)::bigint
		  FROM generation_attempts a JOIN generations g ON g.id = a.generation_id
		 WHERE starts_with(g.idempotency_key, $1)`, prefix,
	).Scan(&st.Attempts, &gpuMs, &wastedMs); err != nil {
		return st, fmt.Errorf("attempt stats: %w", err)
	}
	st.GPUSeconds, st.WastedGPUSecond = float64(gpuMs)/1000, float64(wastedMs)/1000
	if span := st.Total.LastFinished.Sub(st.Total.FirstCreated).Seconds(); span > 0 {
		st.ThroughputPerS = float64(st.Total.Succeeded) / span
	}
	return st, nil
}

// crashStats: of the jobs that lost an attempt to the killed worker, how many,
// and how long after the kill the last of them finished.
func crashStats(ctx context.Context, db *pgxpool.Pool, prefix string, killedAt time.Time) (affected int, slowest time.Duration, err error) {
	var lastFinished *time.Time
	err = db.QueryRow(ctx, `
		SELECT count(DISTINCT g.id), max(g.finished_at)
		  FROM generations g JOIN generation_attempts a ON a.generation_id = g.id
		 WHERE starts_with(g.idempotency_key, $1) AND a.outcome = 'lease_lost'`, prefix,
	).Scan(&affected, &lastFinished)
	if err != nil || lastFinished == nil {
		return affected, 0, err
	}
	return affected, lastFinished.Sub(killedAt), nil
}

// k6Summary is the part of k6's end-of-test summary the report uses.
type k6Summary struct {
	Requests, Accepted, Replayed, Conflicts   int
	RateLimited, TenantConcurrency, QueueFull int
	Unexpected                                int
	PostP95ms                                 float64
}

func (k k6Summary) Rejected() int { return k.RateLimited + k.TenantConcurrency + k.QueueFull }

// readK6 parses the JSON that loadtest/lib.js's handleSummary wrote.
func readK6(path string) (k6Summary, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return k6Summary{}, err
	}
	var raw struct {
		Metrics map[string]struct {
			Values map[string]float64 `json:"values"`
		} `json:"metrics"`
	}
	if err := json.Unmarshal(b, &raw); err != nil {
		return k6Summary{}, fmt.Errorf("parse %s: %w", path, err)
	}
	count := func(name string) int { return int(raw.Metrics[name].Values["count"]) }
	return k6Summary{
		Requests: count("http_reqs"), Accepted: count("accepted"), Replayed: count("replayed"),
		Conflicts: count("conflict"), RateLimited: count("rejected_rate_limited"),
		TenantConcurrency: count("rejected_tenant_concurrency"), QueueFull: count("rejected_queue_full"),
		Unexpected: count("unexpected"), PostP95ms: raw.Metrics["http_req_duration"].Values["p(95)"],
	}, nil
}
