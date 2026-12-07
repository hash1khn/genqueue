package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// ReplayAttempts is how many more attempts a replayed job gets: the same
// budget a new job starts with (the max_attempts column default).
const ReplayAttempts = 4

// Replayed is a failed job that ReplayFailed put back in the queue.
type Replayed struct {
	TenantID string
	Lane     string
}

// ReplayFailed puts a failed job back in the queue, for the admin DLQ replay
// (docs/ARCHITECTURE.md §6, Ops). In one transaction the job becomes queued
// with ReplayAttempts more attempts, and gets an outbox row so the relay
// publishes it. ok is false, and nothing changes, if the job doesn't exist or
// isn't failed: already replayed, for example.
//
// attempts is not reset to 0. Attempt numbers key the generation_attempts
// history and fence the workers, so they only ever go up: a reset would make
// the next claim collide with the first attempt's row. max_attempts moves
// instead. One side effect: backoff grows with the attempt number, so a
// replayed job's retries start with longer waits (still capped at 60s).
//
// last_error, gpu_ms_total and the old attempt rows are kept as history.
func (s *Store) ReplayFailed(ctx context.Context, id string) (r Replayed, ok bool, err error) {
	// DLQ entries come from Redis; a malformed ID would be a Postgres error.
	if _, err := uuid.Parse(id); err != nil {
		return Replayed{}, false, nil
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Replayed{}, false, fmt.Errorf("begin: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	// "AND status = 'failed'" is what makes two concurrent replays of the same
	// job safe: the second waits for the first's row lock, re-checks the
	// condition, finds the job queued and updates nothing.
	err = tx.QueryRow(ctx, `
		UPDATE generations
		   SET status = 'queued', max_attempts = attempts + $2, cancel_requested = false,
		       queued_at = now(), finished_at = NULL
		 WHERE id = $1 AND status = 'failed'
		RETURNING tenant_id, lane`, id, ReplayAttempts,
	).Scan(&r.TenantID, &r.Lane)
	if errors.Is(err, pgx.ErrNoRows) {
		return Replayed{}, false, nil
	}
	if err != nil {
		return Replayed{}, false, fmt.Errorf("requeue failed job: %w", err)
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO outbox (generation_id, lane) VALUES ($1, $2)`, id, r.Lane); err != nil {
		return Replayed{}, false, fmt.Errorf("insert outbox row: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return Replayed{}, false, fmt.Errorf("commit replay: %w", err)
	}
	return r, true, nil
}
