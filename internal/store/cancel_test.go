package store

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestDecideCancel(t *testing.T) {
	tests := []struct {
		status       string
		leaseExpired bool
		want         CancelResult
		wantClose    bool
		wantErr      error
	}{
		{StatusQueued, false, CancelledNow, false, nil},
		{StatusRetryScheduled, false, CancelledNow, false, nil},
		{StatusRunning, false, CancelRequested, false, nil},
		{StatusRunning, true, CancelledNow, true, nil}, // dead worker
		{StatusSucceeded, false, 0, false, ErrAlreadyTerminal},
		{StatusFailed, false, 0, false, ErrAlreadyTerminal},
		{StatusCancelled, false, 0, false, ErrAlreadyTerminal},
	}
	for _, tt := range tests {
		got, gotClose, err := decideCancel(tt.status, tt.leaseExpired)
		if !errors.Is(err, tt.wantErr) || (err == nil && (got != tt.want || gotClose != tt.wantClose)) {
			t.Errorf("decideCancel(%s, expired=%v) = (%v, close=%v, %v), want (%v, close=%v, %v)",
				tt.status, tt.leaseExpired, got, gotClose, err, tt.want, tt.wantClose, tt.wantErr)
		}
	}
}

func cancelJob(t *testing.T, s *Store, tenantID, id string, want CancelResult) {
	t.Helper()
	got, err := s.Cancel(context.Background(), tenantID, id, ttl)
	if err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	if got != want {
		t.Fatalf("Cancel = %v, want %v", got, want)
	}
}

func cancelRequested(t *testing.T, s *Store, id string) bool {
	t.Helper()
	var b bool
	if err := s.pool.QueryRow(context.Background(), `SELECT cancel_requested FROM generations WHERE id = $1`, id).Scan(&b); err != nil {
		t.Fatal(err)
	}
	return b
}

func TestCancel(t *testing.T) {
	s, tn := newTestStore(t)
	ctx := context.Background()

	t.Run("queued: cancelled now, its outbox row dropped, and a late message is stale", func(t *testing.T) {
		g := create(t, s, tn.ID, "queued")
		cancelJob(t, s, tn.ID, g.ID, CancelledNow)
		if st := state(t, s, g.ID); st.Status != StatusCancelled {
			t.Errorf("status = %s, want cancelled", st.Status)
		}
		if n := outboxRows(t, s, g.ID); n != 0 {
			t.Errorf("outbox rows = %d, want 0", n)
		}
		claim(t, s, g.ID, "w1", ClaimStale) // the stream message, if it was already published
	})

	t.Run("retry_scheduled: cancelled now and the retry never happens", func(t *testing.T) {
		g := create(t, s, tn.ID, "retry")
		exec(t, s, `DELETE FROM outbox WHERE generation_id = $1`, g.ID) // as if published
		j := claim(t, s, g.ID, "w1", ClaimRun)
		if err := s.Finish(ctx, Outcome{GenerationID: g.ID, WorkerID: "w1", Attempt: j.Attempt,
			Status: StatusRetryScheduled, Outcome: OutcomeTransientError, Error: "flaky", RetryAfter: time.Hour}); err != nil {
			t.Fatal(err)
		}
		cancelJob(t, s, tn.ID, g.ID, CancelledNow)
		if n := outboxRows(t, s, g.ID); n != 0 {
			t.Errorf("the scheduled retry's outbox row survived the cancel (%d rows)", n)
		}
		if st := state(t, s, g.ID); st.Status != StatusCancelled || deref(st.LastError) != "flaky" {
			t.Errorf("job = %+v, want cancelled with the last real error kept", st)
		}
	})

	t.Run("running on a live worker: only flagged, and the heartbeat sees it", func(t *testing.T) {
		g := create(t, s, tn.ID, "live")
		claim(t, s, g.ID, "w1", ClaimRun)
		cancelJob(t, s, tn.ID, g.ID, CancelRequested)
		if st := state(t, s, g.ID); st.Status != StatusRunning || deref(st.LeaseOwner) != "w1" {
			t.Errorf("job = %+v, want still running on w1", st)
		}
		if cancel, err := s.Heartbeat(ctx, g.ID, "w1", ttl); err != nil || !cancel {
			t.Errorf("Heartbeat = (%v, %v), want (true, nil)", cancel, err)
		}
		// Asking again is harmless.
		cancelJob(t, s, tn.ID, g.ID, CancelRequested)
	})

	t.Run("running on a dead worker: cancelled now, lost attempt closed with an estimate", func(t *testing.T) {
		g := create(t, s, tn.ID, "dead")
		claim(t, s, g.ID, "w1", ClaimRun)
		// Ran 50s; with a 30s lease its last heartbeat was ~19s in, so the estimate is > 0.
		expireLease(t, s, g.ID, 50*time.Second)
		cancelJob(t, s, tn.ID, g.ID, CancelledNow)

		st := state(t, s, g.ID)
		if st.Status != StatusCancelled || st.LeaseOwner != nil {
			t.Errorf("job = %+v, want cancelled with the lease cleared", st)
		}
		a := attemptRow(t, s, g.ID, 1)
		if deref(a.Outcome) != OutcomeLeaseLost || !a.Estimated || a.GPUMs <= 0 || st.GPUMsTotal != a.GPUMs {
			t.Errorf("attempt = %+v, job gpu_ms_total = %d; want lease_lost, estimated, counted once", a, st.GPUMsTotal)
		}
		// The dead worker's message, picked up later by XAUTOCLAIM, is stale.
		claim(t, s, g.ID, "w2", ClaimStale)
	})

	t.Run("finished jobs can't be cancelled", func(t *testing.T) {
		g := create(t, s, tn.ID, "done")
		j := claim(t, s, g.ID, "w1", ClaimRun)
		if err := s.Finish(ctx, Outcome{GenerationID: g.ID, WorkerID: "w1", Attempt: j.Attempt,
			Status: StatusSucceeded, Outcome: OutcomeSucceeded, OutputKey: "outputs/x.png"}); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Cancel(ctx, tn.ID, g.ID, ttl); !errors.Is(err, ErrAlreadyTerminal) {
			t.Errorf("Cancel(succeeded) err = %v, want ErrAlreadyTerminal", err)
		}
		if cancelRequested(t, s, g.ID) {
			t.Error("a refused cancel still set cancel_requested")
		}
	})

	t.Run("another tenant's job is not found", func(t *testing.T) {
		g := create(t, s, tn.ID, "mine")
		_, other := newTestStore(t)
		if _, err := s.Cancel(ctx, other.ID, g.ID, ttl); !errors.Is(err, ErrNotFound) {
			t.Errorf("err = %v, want ErrNotFound", err)
		}
		if st := state(t, s, g.ID); st.Status != StatusQueued {
			t.Errorf("status = %s, want untouched (queued)", st.Status)
		}
	})
}
