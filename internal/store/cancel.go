package store

// API-side SQL for DELETE /v1/generations/{id}. See docs/ARCHITECTURE.md §4.4.

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// ErrAlreadyTerminal means the job already succeeded, failed or was cancelled.
var ErrAlreadyTerminal = errors.New("job already finished")

// CancelResult is what a cancel did.
type CancelResult int

const (
	// CancelledNow: nothing was running the job (queued, waiting for a retry,
	// or its worker is dead), so it is cancelled in this transaction.
	CancelledNow CancelResult = iota
	// CancelRequested: a live worker holds the lease. The job is flagged and
	// the worker stops it; the caller should signal the worker (gen:cancel).
	CancelRequested
)

func (r CancelResult) String() string {
	return [...]string{"cancelled", "requested"}[r]
}

// decideCancel is the cancel decision table as a pure function. closeLost
// reports whether a dead worker's open attempt must be closed first.
func decideCancel(status string, leaseExpired bool) (result CancelResult, closeLost bool, err error) {
	switch {
	case status == StatusQueued || status == StatusRetryScheduled:
		return CancelledNow, false, nil
	case status == StatusRunning && leaseExpired:
		return CancelledNow, true, nil // the worker is dead: nobody else will finish this attempt
	case status == StatusRunning:
		return CancelRequested, false, nil
	default:
		return 0, false, ErrAlreadyTerminal
	}
}

// Cancel cancels one of the tenant's jobs, or asks its worker to.
//
// The row is locked (FOR UPDATE) for the whole decision, the same lock Claim
// takes, so a cancel and a claim can't interleave: either the cancel runs
// first and the claim finds a cancelled job (stale), or the claim runs first
// and the cancel finds a running job (CancelRequested).
//
// A job belonging to another tenant is ErrNotFound, as in GetGeneration.
func (s *Store) Cancel(ctx context.Context, tenantID, id string, leaseTTL time.Duration) (CancelResult, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	var (
		status       string
		leaseExpired bool
	)
	err = tx.QueryRow(ctx, `
		SELECT status, COALESCE(lease_expires_at < now(), false)
		  FROM generations WHERE id = $1 AND tenant_id = $2 FOR UPDATE`, id, tenantID,
	).Scan(&status, &leaseExpired)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, ErrNotFound
	}
	if err != nil {
		return 0, fmt.Errorf("lock generation: %w", err)
	}

	result, closeLost, err := decideCancel(status, leaseExpired)
	if err != nil {
		return 0, err
	}

	if closeLost {
		// The estimate goes into gpu_ms_total; it isn't in the GPU-seconds
		// metric, which counts what workers and the reconciler observe.
		if _, err := closeLostAttempt(ctx, tx, id, leaseTTL); err != nil {
			return 0, err
		}
	}
	if result == CancelledNow {
		if err := setTerminal(ctx, tx, id, StatusCancelled, ""); err != nil {
			return 0, err
		}
		// A pending outbox row (a queued job not yet published, or a scheduled
		// retry) would only publish a message the claim then skips. Drop it.
		if _, err := tx.Exec(ctx, `DELETE FROM outbox WHERE generation_id = $1`, id); err != nil {
			return 0, fmt.Errorf("delete outbox rows: %w", err)
		}
	}
	// Recorded in both cases: on a running job it is how the worker's
	// heartbeat finds out if the gen:cancel signal is missed.
	if _, err := tx.Exec(ctx, `UPDATE generations SET cancel_requested = true WHERE id = $1`, id); err != nil {
		return 0, fmt.Errorf("set cancel_requested: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit cancel: %w", err)
	}
	return result, nil
}
