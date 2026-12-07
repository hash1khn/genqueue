package store

// Relay and reconciler SQL. See docs/ARCHITECTURE.md §4.2.

import (
	"context"
	"fmt"
	"time"
)

// OutboxRow is one "please publish me" row, joined with what the message needs.
type OutboxRow struct {
	ID           int64
	GenerationID string
	Lane         string
	Traceparent  string
	Attempt      int       // the attempt this delivery will start
	AvailableAt  time.Time // when it became due: the start of its wait in the outbox
}

// RelayOutbox publishes up to limit due outbox rows, calling publish (an XADD)
// for each, and deletes the rows that were published, all in one transaction.
//
// FOR UPDATE SKIP LOCKED makes concurrent relays safe: each skips rows another
// relay has locked instead of waiting for them. If the process dies after an
// XADD but before COMMIT, the rows survive and are published again; workers
// treat the duplicate as stale. That's at-least-once delivery.
func (s *Store) RelayOutbox(ctx context.Context, limit int, publish func(context.Context, OutboxRow) error) (int, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	rows, err := tx.Query(ctx, `
		SELECT o.id, o.generation_id, o.lane, COALESCE(o.traceparent, ''), g.attempts + 1, o.available_at
		  FROM outbox o
		  JOIN generations g ON g.id = o.generation_id
		 WHERE o.available_at <= now()
		 ORDER BY o.available_at
		 LIMIT $1
		   FOR UPDATE OF o SKIP LOCKED`, limit) // OF o: lock outbox rows only, not the jobs
	if err != nil {
		return 0, fmt.Errorf("select outbox: %w", err)
	}
	var due []OutboxRow
	for rows.Next() {
		var r OutboxRow
		if err := rows.Scan(&r.ID, &r.GenerationID, &r.Lane, &r.Traceparent, &r.Attempt, &r.AvailableAt); err != nil {
			rows.Close()
			return 0, fmt.Errorf("scan outbox: %w", err)
		}
		due = append(due, r)
	}
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("read outbox: %w", err)
	}

	// Delayed retries become queued *before* their messages go out. An idle
	// worker receives a message the instant it's published, while this
	// transaction is still open. Because this UPDATE already holds the job's
	// row lock, the worker's claim (SELECT … FOR UPDATE) waits for the commit
	// and then sees queued. Published first, the worker would see
	// retry_scheduled, drop the message as stale, and the job would sit queued
	// with no message. If a publish fails below, its job stays queued and keeps
	// its outbox row, so it goes out next round like any new job.
	ids := make([]string, len(due))
	for i, r := range due {
		ids[i] = r.GenerationID
	}
	if _, err := tx.Exec(ctx, `
		UPDATE generations SET status = 'queued', queued_at = now()
		 WHERE id = ANY($1) AND status = 'retry_scheduled'`, ids); err != nil {
		return 0, fmt.Errorf("requeue retries: %w", err)
	}

	// Publish one by one. If Redis fails partway, keep what was published (delete
	// those rows) and leave the rest for the next round.
	var published []int64
	var publishErr error
	for _, r := range due {
		if err := publish(ctx, r); err != nil {
			publishErr = err
			break
		}
		published = append(published, r.ID)
	}

	if len(published) > 0 {
		if _, err := tx.Exec(ctx, `DELETE FROM outbox WHERE id = ANY($1)`, published); err != nil {
			return 0, fmt.Errorf("delete outbox rows: %w", err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit relay batch: %w", err)
	}
	if publishErr != nil {
		return len(published), fmt.Errorf("publish: %w", publishErr)
	}
	return len(published), nil
}

// RequeueStaleQueued gives a new outbox row to every queued job that has waited
// longer than olderThan and has no outbox row: its stream message was probably
// lost (Redis lost data). It also resets queued_at, so the same job isn't
// re-enqueued again on the next cycle while it waits for a worker.
// olderThan = 0 re-enqueues every queued job (used after a Redis restart).
func (s *Store) RequeueStaleQueued(ctx context.Context, olderThan time.Duration) (int64, error) {
	tag, err := s.pool.Exec(ctx, `
		WITH stale AS (
		  UPDATE generations g SET queued_at = now()
		   WHERE g.status = 'queued'
		     AND g.queued_at <= now() - $1::bigint * interval '1 millisecond'
		     AND NOT EXISTS (SELECT 1 FROM outbox o WHERE o.generation_id = g.id)
		  RETURNING g.id, g.lane
		)
		INSERT INTO outbox (generation_id, lane) SELECT id, lane FROM stale`, ms(olderThan))
	if err != nil {
		return 0, fmt.Errorf("requeue stale queued: %w", err)
	}
	return tag.RowsAffected(), nil
}

// OutboxLag is the age of the oldest outbox row that is due (available_at in
// the past), or 0 if none is. A growing lag means the relay isn't keeping up
// or isn't running. Rows scheduled for later (delayed retries) don't count.
func (s *Store) OutboxLag(ctx context.Context) (time.Duration, error) {
	var lagS float64
	err := s.pool.QueryRow(ctx, `
		SELECT COALESCE(extract(epoch FROM now() - min(available_at)), 0)
		  FROM outbox WHERE available_at <= now()`).Scan(&lagS)
	if err != nil {
		return 0, fmt.Errorf("outbox lag: %w", err)
	}
	return seconds(lagS), nil
}

// Recovered is a job the reconciler moved out of an abandoned lease.
type Recovered struct {
	ID        string
	TenantID  string
	Model     string
	Lane      string
	Status    string // queued, failed or cancelled
	LastError string
	LostGPUMs int64 // estimated GPU time of the dead worker's attempt
}

// RecoverAbandoned handles running jobs whose lease expired more than
// expiredFor ago and that no worker reclaimed. That happens when the stream
// message is gone too (Redis lost it), so XAUTOCLAIM will never find it. Each
// job's open attempt is closed as lease_lost, then the same rules as the claim
// table apply: cancel requested → cancelled, attempts exhausted → failed,
// otherwise → queued with a fresh outbox row.
func (s *Store) RecoverAbandoned(ctx context.Context, expiredFor, leaseTTL time.Duration) ([]Recovered, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	rows, err := tx.Query(ctx, `
		SELECT id, tenant_id, model, lane, attempts, max_attempts, cancel_requested
		  FROM generations
		 WHERE status = 'running'
		   AND lease_expires_at < now() - $1::bigint * interval '1 millisecond'
		 LIMIT 100
		   FOR UPDATE SKIP LOCKED`, ms(expiredFor))
	if err != nil {
		return nil, fmt.Errorf("select abandoned: %w", err)
	}
	type abandoned struct {
		id, tenantID, model, lane string
		claimRow
	}
	var found []abandoned
	for rows.Next() {
		a := abandoned{claimRow: claimRow{Status: StatusRunning, LeaseExpired: true}}
		if err := rows.Scan(&a.id, &a.tenantID, &a.model, &a.lane, &a.Attempts, &a.MaxAttempts, &a.CancelRequested); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan abandoned: %w", err)
		}
		found = append(found, a)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read abandoned: %w", err)
	}

	var out []Recovered
	for _, a := range found {
		lost, err := closeLostAttempt(ctx, tx, a.id, leaseTTL)
		if err != nil {
			return nil, err
		}
		rec := Recovered{ID: a.id, TenantID: a.tenantID, Model: a.model, Lane: a.lane, LostGPUMs: lost}
		action, _ := decideClaim(a.claimRow)
		switch action {
		case ClaimCancelled:
			if err := setTerminal(ctx, tx, a.id, StatusCancelled, ""); err != nil {
				return nil, err
			}
			rec.Status = StatusCancelled
			out = append(out, rec)
		case ClaimFailed:
			const msg = "attempts exhausted (lease lost)"
			if err := setTerminal(ctx, tx, a.id, StatusFailed, msg); err != nil {
				return nil, err
			}
			rec.Status, rec.LastError = StatusFailed, msg
			out = append(out, rec)
		default: // ClaimRun: put it back in the queue
			if _, err := tx.Exec(ctx, `
				WITH requeued AS (
				  UPDATE generations
				     SET status = 'queued', queued_at = now(), lease_owner = NULL, lease_expires_at = NULL
				   WHERE id = $1
				  RETURNING id, lane
				)
				INSERT INTO outbox (generation_id, lane) SELECT id, lane FROM requeued`, a.id); err != nil {
				return nil, fmt.Errorf("requeue abandoned: %w", err)
			}
			rec.Status = StatusQueued
			out = append(out, rec)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit recovery: %w", err)
	}
	return out, nil
}

// WithAdvisoryLock runs fn only if this process gets the Postgres advisory
// lock key, so with several relays only one reconciles at a time. It reports
// whether fn ran. The lock belongs to a database session, so one connection is
// held for the duration (this is why the hosted setup needs Supabase's session
// pooler, not the transaction pooler).
func (s *Store) WithAdvisoryLock(ctx context.Context, key int64, fn func(context.Context) error) (bool, error) {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return false, fmt.Errorf("acquire connection: %w", err)
	}
	defer conn.Release()

	var got bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, key).Scan(&got); err != nil {
		return false, fmt.Errorf("try advisory lock: %w", err)
	}
	if !got {
		return false, nil // another relay is reconciling
	}
	defer func() {
		// WithoutCancel: unlock even if ctx was cancelled during fn. If unlocking
		// fails, close the connection: the session ending releases the lock, and
		// the pool must not hand out a connection that still holds it.
		if _, err := conn.Exec(context.WithoutCancel(ctx), `SELECT pg_advisory_unlock($1)`, key); err != nil {
			conn.Conn().Close(context.WithoutCancel(ctx)) //nolint:errcheck
		}
	}()
	return true, fn(ctx)
}
