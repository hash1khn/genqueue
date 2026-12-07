package store

// Worker-side SQL: claiming a job, heartbeating its lease, and recording the
// outcome. See docs/ARCHITECTURE.md §4.3.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// ErrLeaseLost means this worker no longer owns the job: its lease expired and
// another worker (or the reconciler) took over. The caller must not ack the
// message or publish anything; the new owner does that.
var ErrLeaseLost = errors.New("lease lost")

// Job statuses (the gen_status enum).
const (
	StatusQueued         = "queued"
	StatusRunning        = "running"
	StatusRetryScheduled = "retry_scheduled"
	StatusSucceeded      = "succeeded"
	StatusFailed         = "failed"
	StatusCancelled      = "cancelled"
)

// Attempt outcomes (generation_attempts.outcome).
const (
	OutcomeSucceeded      = "succeeded"
	OutcomeTransientError = "transient_error"
	OutcomePermanentError = "permanent_error"
	OutcomeTimeout        = "timeout"
	OutcomeCancelled      = "cancelled"
	OutcomeLeaseLost      = "lease_lost"
)

// ClaimAction is what a worker should do with a stream message, decided from
// the job's row in Postgres. This is where at-least-once delivery becomes
// exactly-once processing: duplicates and stale messages land on ClaimStale
// or ClaimBusy instead of running the job again.
type ClaimAction int

const (
	ClaimRun       ClaimAction = iota // claimed: run the job
	ClaimBusy                         // another worker holds a live lease: leave the message pending
	ClaimStale                        // retry_scheduled or terminal: duplicate/stale message, ack it
	ClaimFailed                       // dead worker, attempts exhausted: now failed; dead-letter and ack
	ClaimCancelled                    // dead worker, cancel requested: now cancelled; ack
)

func (a ClaimAction) String() string {
	return [...]string{"run", "busy", "stale", "failed", "cancelled"}[a]
}

// claimRow is the part of a job's row the decision needs.
type claimRow struct {
	Status          string
	Attempts        int
	MaxAttempts     int
	CancelRequested bool
	LeaseExpired    bool
}

// decideClaim is the claim decision table as a pure function, so every row of
// the table has a unit test. closeLost reports whether a dead worker's attempt
// must be closed as lease_lost first.
func decideClaim(r claimRow) (action ClaimAction, closeLost bool) {
	switch {
	case r.Status == StatusQueued:
		return ClaimRun, false
	case r.Status == StatusRunning && !r.LeaseExpired:
		return ClaimBusy, false
	case r.Status == StatusRunning && r.CancelRequested:
		return ClaimCancelled, true
	case r.Status == StatusRunning && r.Attempts >= r.MaxAttempts:
		// The poison-job guard: a job that kills its worker every time stops here.
		return ClaimFailed, true
	case r.Status == StatusRunning:
		return ClaimRun, true // reclaim from a dead worker
	default:
		return ClaimStale, false
	}
}

// ClaimedJob is what a worker needs to run a job it just claimed. ID,
// TenantID, Model, Lane and LostGPUMs are also set for ClaimFailed and
// ClaimCancelled, so the worker can release the tenant's in-flight slot and
// record metrics.
type ClaimedJob struct {
	ID          string
	TenantID    string
	Attempt     int // 1-based number of this attempt
	MaxAttempts int
	Model       string
	Prompt      string
	Params      json.RawMessage
	Lane        string

	Waited    time.Duration // how long it was queued before this claim; 0 when it was reclaimed from a dead worker
	Age       time.Duration // time since it was created
	LostGPUMs int64         // estimated GPU time of a dead worker's attempt this claim closed (lease_lost)
}

// seconds converts Postgres's extract(epoch ...) to a Duration.
func seconds(s float64) time.Duration { return time.Duration(s * float64(time.Second)) }

// ms converts a duration to milliseconds for SQL like `$2::bigint * interval '1 millisecond'`.
func ms(d time.Duration) int64 { return d.Milliseconds() }

// Claim locks the job's row, decides what the message means, and applies the
// decision, all in one transaction. With ClaimRun it returns the job.
func (s *Store) Claim(ctx context.Context, id, workerID string, leaseTTL time.Duration) (ClaimAction, ClaimedJob, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, ClaimedJob{}, fmt.Errorf("begin: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	// FOR UPDATE: two workers holding the same message (a duplicate, or one
	// taken over by XAUTOCLAIM) queue up here, one at a time. The second sees
	// the first one's committed claim and gets ClaimBusy.
	// Expiry is computed by Postgres (now()), so worker clocks don't matter.
	var (
		r   claimRow
		job = ClaimedJob{ID: id}
	)
	err = tx.QueryRow(ctx, `
		SELECT tenant_id, model, lane, status, attempts, max_attempts, cancel_requested,
		       COALESCE(lease_expires_at < now(), false)
		  FROM generations WHERE id = $1 FOR UPDATE`, id,
	).Scan(&job.TenantID, &job.Model, &job.Lane, &r.Status, &r.Attempts, &r.MaxAttempts, &r.CancelRequested, &r.LeaseExpired)
	if errors.Is(err, pgx.ErrNoRows) {
		return ClaimStale, ClaimedJob{}, nil // a message for a job that doesn't exist
	}
	if err != nil {
		return 0, ClaimedJob{}, fmt.Errorf("lock generation: %w", err)
	}

	action, closeLost := decideClaim(r)
	if closeLost {
		if job.LostGPUMs, err = closeLostAttempt(ctx, tx, id, leaseTTL); err != nil {
			return 0, ClaimedJob{}, err
		}
	}

	switch action {
	case ClaimRun:
		// Durations are measured by Postgres's clock, the same one that set
		// queued_at and created_at. The UPDATE's RETURNING sees the new row, but
		// queued_at and created_at aren't changed by it.
		var waitedS, ageS float64
		err = tx.QueryRow(ctx, `
			UPDATE generations
			   SET status = 'running', attempts = attempts + 1, lease_owner = $2,
			       lease_expires_at = now() + $3::bigint * interval '1 millisecond',
			       started_at = COALESCE(started_at, now())
			 WHERE id = $1
			RETURNING attempts, max_attempts, prompt, params,
			          extract(epoch FROM now() - queued_at), extract(epoch FROM now() - created_at)`,
			id, workerID, ms(leaseTTL),
		).Scan(&job.Attempt, &job.MaxAttempts, &job.Prompt, &job.Params, &waitedS, &ageS)
		if err != nil {
			return 0, ClaimedJob{}, fmt.Errorf("claim: %w", err)
		}
		job.Age = seconds(ageS)
		if r.Status == StatusQueued { // a reclaimed job's queued_at is from before its earlier attempt
			job.Waited = seconds(waitedS)
		}
		// Written at claim time, so a worker that crashes mid-job still leaves a record.
		if _, err := tx.Exec(ctx, `
			INSERT INTO generation_attempts (generation_id, attempt, worker_id, started_at)
			VALUES ($1, $2, $3, now())`, id, job.Attempt, workerID); err != nil {
			return 0, ClaimedJob{}, fmt.Errorf("insert attempt: %w", err)
		}
	case ClaimFailed:
		if err := setTerminal(ctx, tx, id, StatusFailed, "attempts exhausted (lease lost)"); err != nil {
			return 0, ClaimedJob{}, err
		}
	case ClaimCancelled:
		if err := setTerminal(ctx, tx, id, StatusCancelled, ""); err != nil {
			return 0, ClaimedJob{}, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, ClaimedJob{}, fmt.Errorf("commit claim: %w", err)
	}
	return action, job, nil
}

// closeLostAttempt closes the open attempt a dead worker left behind. It never
// reported how long it ran, so the GPU time is estimated up to its last
// heartbeat (lease_expires_at − leaseTTL) and flagged gpu_ms_estimated. That
// time is added to gpu_ms_total: GPU time lost to a crash still counts as
// waste. It returns that estimate (0 if there was no open attempt).
func closeLostAttempt(ctx context.Context, tx pgx.Tx, id string, leaseTTL time.Duration) (lostGPUMs int64, err error) {
	err = tx.QueryRow(ctx, `
		WITH open_attempt AS (
		  -- The last heartbeat was one lease length before the lease ran out.
		  -- GREATEST guards against a worker that died before its first heartbeat.
		  SELECT a.attempt, a.started_at,
		         GREATEST(a.started_at, g.lease_expires_at - $2::bigint * interval '1 millisecond') AS last_beat
		    FROM generation_attempts a
		    JOIN generations g ON g.id = a.generation_id
		   WHERE g.id = $1 AND a.attempt = g.attempts AND a.outcome IS NULL
		),
		closed AS (
		  UPDATE generation_attempts a
		     SET outcome          = 'lease_lost',
		         error            = 'worker stopped heartbeating (crashed or partitioned)',
		         finished_at      = o.last_beat,
		         gpu_ms           = (extract(epoch FROM o.last_beat - o.started_at) * 1000)::bigint,
		         gpu_ms_estimated = true
		    FROM open_attempt o
		   WHERE a.generation_id = $1 AND a.attempt = o.attempt
		  RETURNING a.gpu_ms
		)
		UPDATE generations
		   SET gpu_ms_total = gpu_ms_total + COALESCE((SELECT gpu_ms FROM closed), 0)
		 WHERE id = $1
		RETURNING COALESCE((SELECT gpu_ms FROM closed), 0)`, id, ms(leaseTTL),
	).Scan(&lostGPUMs)
	if err != nil {
		return 0, fmt.Errorf("close lost attempt: %w", err)
	}
	return lostGPUMs, nil
}

// setTerminal moves a job to failed or cancelled and clears its lease.
func setTerminal(ctx context.Context, tx pgx.Tx, id, status, lastError string) error {
	_, err := tx.Exec(ctx, `
		UPDATE generations
		   SET status = $2::gen_status, last_error = COALESCE(NULLIF($3, ''), last_error),
		       finished_at = now(), lease_owner = NULL, lease_expires_at = NULL
		 WHERE id = $1`, id, status, lastError)
	if err != nil {
		return fmt.Errorf("set %s: %w", status, err)
	}
	return nil
}

// Heartbeat extends this worker's lease. It returns ErrLeaseLost if the worker
// no longer owns the job, and reports whether a cancel was requested (the
// fallback for a missed Pub/Sub cancel message).
func (s *Store) Heartbeat(ctx context.Context, id, workerID string, leaseTTL time.Duration) (cancelRequested bool, err error) {
	err = s.pool.QueryRow(ctx, `
		UPDATE generations SET lease_expires_at = now() + $3::bigint * interval '1 millisecond'
		 WHERE id = $1 AND lease_owner = $2 AND status = 'running'
		RETURNING cancel_requested`, id, workerID, ms(leaseTTL),
	).Scan(&cancelRequested)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, ErrLeaseLost
	}
	if err != nil {
		return false, fmt.Errorf("heartbeat: %w", err)
	}
	return cancelRequested, nil
}

// Outcome is the result of one attempt, as the worker reports it.
type Outcome struct {
	GenerationID string
	WorkerID     string
	Attempt      int
	Status       string // new job status: succeeded | retry_scheduled | failed | cancelled
	Outcome      string // attempt outcome: succeeded | transient_error | ...
	Error        string
	GPUMs        int64
	OutputKey    string        // with succeeded
	RetryAfter   time.Duration // with retry_scheduled: delay before the job is re-published
	Traceparent  string        // with retry_scheduled: the retry continues this trace
}

// Finish records an attempt's outcome. The job update is fenced: it only
// applies while this worker still owns the lease. If it doesn't, nothing about
// the job changes, the attempt is recorded as lease_lost with its measured GPU
// time, and Finish returns a *LeaseLostError (which matches ErrLeaseLost).
func (s *Store) Finish(ctx context.Context, o Outcome) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	terminal := o.Status != StatusRetryScheduled
	var lane string
	err = tx.QueryRow(ctx, `
		UPDATE generations
		   SET status = $3::gen_status, last_error = NULLIF($4, ''),
		       output_key = COALESCE(NULLIF($5, ''), output_key),
		       gpu_ms_total = gpu_ms_total + $6,
		       finished_at = CASE WHEN $7 THEN now() END,
		       lease_owner = NULL, lease_expires_at = NULL
		 WHERE id = $1 AND lease_owner = $2 AND status = 'running'   -- the fence
		RETURNING lane`,
		o.GenerationID, o.WorkerID, o.Status, o.Error, o.OutputKey, o.GPUMs, terminal,
	).Scan(&lane)
	if errors.Is(err, pgx.ErrNoRows) {
		tx.Rollback(ctx) //nolint:errcheck
		lost, err := s.RecordLeaseLost(ctx, o)
		if err != nil {
			return err
		}
		return &LeaseLostError{lost}
	}
	if err != nil {
		return fmt.Errorf("update generation: %w", err)
	}

	if _, err := tx.Exec(ctx, `
		UPDATE generation_attempts
		   SET finished_at = now(), outcome = $3, error = NULLIF($4, ''), gpu_ms = $5
		 WHERE generation_id = $1 AND attempt = $2`,
		o.GenerationID, o.Attempt, o.Outcome, o.Error, o.GPUMs); err != nil {
		return fmt.Errorf("close attempt: %w", err)
	}

	if o.Status == StatusRetryScheduled {
		// A durable delayed retry: the relay publishes this row once available_at passes.
		if _, err := tx.Exec(ctx, `
			INSERT INTO outbox (generation_id, lane, available_at, traceparent)
			VALUES ($1, $2, now() + $3::bigint * interval '1 millisecond', NULLIF($4, ''))`,
			o.GenerationID, lane, ms(o.RetryAfter), o.Traceparent); err != nil {
			return fmt.Errorf("insert retry outbox row: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit outcome: %w", err)
	}
	return nil
}

// LostAttempt is what RecordLeaseLost changed, so the worker's metrics count
// each attempt's GPU time once, the same as gpu_ms_total does.
type LostAttempt struct {
	AddedGPUMs int64 // added to gpu_ms_total: the measured time, or measured − the estimate it replaced
	Closed     bool  // this call closed the attempt; false if the new owner had already closed it
}

// LeaseLostError is Finish's error when the fence rejected the write. It
// carries what RecordLeaseLost changed; errors.Is(err, ErrLeaseLost) matches it.
type LeaseLostError struct{ LostAttempt }

func (e *LeaseLostError) Error() string        { return ErrLeaseLost.Error() }
func (e *LeaseLostError) Is(target error) bool { return target == ErrLeaseLost }

// RecordLeaseLost records an attempt that ended after its worker lost the
// lease: either Finish was fenced out, or the heartbeat found the lease gone.
// The worker's measured GPU time is better than the estimate the new owner
// may have written, so it replaces it. The job itself is not touched.
func (s *Store) RecordLeaseLost(ctx context.Context, o Outcome) (LostAttempt, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return LostAttempt{}, fmt.Errorf("begin: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	// Lock the job row before the attempt row: the same order Claim uses, so the
	// two can never deadlock waiting for each other.
	if _, err := tx.Exec(ctx, `SELECT 1 FROM generations WHERE id = $1 FOR UPDATE`, o.GenerationID); err != nil {
		return LostAttempt{}, fmt.Errorf("lock generation: %w", err)
	}

	var (
		outcome   *string
		prevGPUMs int64
		estimated bool
	)
	err = tx.QueryRow(ctx, `
		SELECT outcome, gpu_ms, gpu_ms_estimated FROM generation_attempts
		 WHERE generation_id = $1 AND attempt = $2 FOR UPDATE`, o.GenerationID, o.Attempt,
	).Scan(&outcome, &prevGPUMs, &estimated)
	if err != nil {
		return LostAttempt{}, fmt.Errorf("read attempt: %w", err)
	}

	var res LostAttempt
	switch {
	case outcome == nil: // nobody closed it yet
		res = LostAttempt{AddedGPUMs: o.GPUMs, Closed: true}
	case *outcome == OutcomeLeaseLost && estimated: // closed with an estimate: replace it
		res = LostAttempt{AddedGPUMs: o.GPUMs - prevGPUMs}
	default:
		return LostAttempt{}, nil // already closed with real numbers
	}

	if _, err := tx.Exec(ctx, `
		UPDATE generation_attempts
		   SET outcome = 'lease_lost', finished_at = COALESCE(finished_at, now()),
		       gpu_ms = $3, gpu_ms_estimated = false,
		       error = COALESCE(error, 'lease lost before the result was recorded')
		 WHERE generation_id = $1 AND attempt = $2`, o.GenerationID, o.Attempt, o.GPUMs); err != nil {
		return LostAttempt{}, fmt.Errorf("record lost attempt: %w", err)
	}
	if _, err := tx.Exec(ctx,
		`UPDATE generations SET gpu_ms_total = gpu_ms_total + $2 WHERE id = $1`, o.GenerationID, res.AddedGPUMs,
	); err != nil {
		return LostAttempt{}, fmt.Errorf("adjust gpu_ms_total: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return LostAttempt{}, fmt.Errorf("commit lost attempt: %w", err)
	}
	return res, nil
}
