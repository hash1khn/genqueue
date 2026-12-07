package store

import (
	"context"
	"errors"
	"testing"
	"time"
)

// An idle worker gets a message the moment the relay XADDs it, before the
// relay's transaction commits. For a delayed retry, the job must already look
// runnable to that worker. When the relay published first and only then set
// retry_scheduled → queued, the worker saw retry_scheduled, dropped the
// message as stale, and the job sat queued with no message until the
// reconciler's stale-queue sweep (15 minutes).
func TestRetryPublishedToAnIdleWorker(t *testing.T) {
	s, tn := newTestStore(t)
	ctx := context.Background()
	g := create(t, s, tn.ID, "k1")
	exec(t, s, `DELETE FROM outbox WHERE generation_id = $1`, g.ID)
	j := claim(t, s, g.ID, "w1", ClaimRun)
	if err := s.Finish(ctx, Outcome{GenerationID: g.ID, WorkerID: "w1", Attempt: j.Attempt,
		Status: StatusRetryScheduled, Outcome: OutcomeTransientError, RetryAfter: 0}); err != nil {
		t.Fatal(err)
	}

	type result struct {
		action ClaimAction
		err    error
	}
	claimed := make(chan result, 1)
	if _, err := s.RelayOutbox(ctx, 100, func(_ context.Context, r OutboxRow) error {
		if r.GenerationID != g.ID {
			return nil
		}
		// The XADD has happened: a worker receives the message and claims.
		go func() {
			a, _, err := s.Claim(ctx, g.ID, "w2", ttl)
			claimed <- result{a, err}
		}()
		// Give that claim time to finish if nothing makes it wait for us.
		time.Sleep(200 * time.Millisecond)
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	res := <-claimed
	if res.err != nil || res.action != ClaimRun {
		t.Fatalf("claim during publish = (%v, %v), want run", res.action, res.err)
	}
	if st := state(t, s, g.ID); st.Status != StatusRunning || st.Attempts != 2 {
		t.Errorf("job = %+v, want running attempt 2", st)
	}
}

func TestRelayOutboxPartialFailure(t *testing.T) {
	s, tn := newTestStore(t)
	ctx := context.Background()
	ids := map[string]bool{}
	for _, k := range []string{"a", "b", "c"} {
		ids[create(t, s, tn.ID, k).ID] = true
	}
	remaining := func() int {
		n := 0
		for id := range ids {
			n += outboxRows(t, s, id)
		}
		return n
	}

	// Redis fails on the second XADD: the first row is published and deleted,
	// the other two stay for the next round.
	calls := 0
	n, err := s.RelayOutbox(ctx, 100, func(context.Context, OutboxRow) error {
		calls++
		if calls == 2 {
			return errors.New("redis down")
		}
		return nil
	})
	if err == nil || n != 1 {
		t.Fatalf("RelayOutbox = (%d, %v), want (1, error)", n, err)
	}
	if got := remaining(); got != 2 {
		t.Fatalf("outbox rows left = %d, want 2", got)
	}

	var published []OutboxRow
	if _, err := s.RelayOutbox(ctx, 100, func(_ context.Context, r OutboxRow) error {
		published = append(published, r)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(published) != 2 || remaining() != 0 {
		t.Errorf("second round published %d, left %d; want 2 and 0", len(published), remaining())
	}
	for _, r := range published {
		if r.Lane != "high" || r.Attempt != 1 || !ids[r.GenerationID] {
			t.Errorf("unexpected row %+v", r)
		}
	}
}

func TestRequeueStaleQueued(t *testing.T) {
	s, tn := newTestStore(t)
	ctx := context.Background()

	// A job whose stream message was lost 20 minutes ago.
	lost := create(t, s, tn.ID, "lost")
	exec(t, s, `DELETE FROM outbox WHERE generation_id = $1`, lost.ID)
	exec(t, s, `UPDATE generations SET queued_at = now() - interval '20 minutes' WHERE id = $1`, lost.ID)
	// A job that has only been waiting a minute.
	recent := create(t, s, tn.ID, "recent")
	exec(t, s, `DELETE FROM outbox WHERE generation_id = $1`, recent.ID)
	exec(t, s, `UPDATE generations SET queued_at = now() - interval '1 minute' WHERE id = $1`, recent.ID)

	if _, err := s.RequeueStaleQueued(ctx, 15*time.Minute); err != nil {
		t.Fatal(err)
	}
	if outboxRows(t, s, lost.ID) != 1 || outboxRows(t, s, recent.ID) != 0 {
		t.Fatalf("after first pass: lost has %d rows (want 1), recent has %d (want 0)",
			outboxRows(t, s, lost.ID), outboxRows(t, s, recent.ID))
	}

	// Simulate the relay publishing it, then run again: queued_at was reset,
	// so the job isn't re-enqueued every cycle while it waits for a worker.
	exec(t, s, `DELETE FROM outbox WHERE generation_id = $1`, lost.ID)
	if _, err := s.RequeueStaleQueued(ctx, 15*time.Minute); err != nil {
		t.Fatal(err)
	}
	if n := outboxRows(t, s, lost.ID); n != 0 {
		t.Errorf("re-enqueued again on the next cycle (%d rows)", n)
	}

	// After a Redis restart (threshold 0) every queued job is re-enqueued.
	if _, err := s.RequeueStaleQueued(ctx, 0); err != nil {
		t.Fatal(err)
	}
	if outboxRows(t, s, lost.ID) != 1 || outboxRows(t, s, recent.ID) != 1 {
		t.Errorf("threshold 0 should re-enqueue every queued job")
	}
}

func TestRecoverAbandoned(t *testing.T) {
	s, tn := newTestStore(t)
	ctx := context.Background()

	// abandon claims a job and makes its lease look expired `ago`, with the
	// attempt having started 15 minutes ago.
	abandon := func(key string, ago time.Duration, setup string) string {
		g := create(t, s, tn.ID, key)
		exec(t, s, `DELETE FROM outbox WHERE generation_id = $1`, g.ID)
		if setup != "" {
			exec(t, s, setup, g.ID)
		}
		claim(t, s, g.ID, "dead-worker", ClaimRun)
		exec(t, s, `UPDATE generation_attempts SET started_at = now() - interval '15 minutes' WHERE generation_id = $1`, g.ID)
		exec(t, s, `UPDATE generations SET lease_expires_at = now() - $2::bigint * interval '1 millisecond' WHERE id = $1`,
			g.ID, ago.Milliseconds())
		return g.ID
	}
	requeue := abandon("requeue", 11*time.Minute, "")
	exhausted := abandon("exhausted", 11*time.Minute, `UPDATE generations SET max_attempts = 1 WHERE id = $1`)
	cancelled := abandon("cancelled", 11*time.Minute, `UPDATE generations SET cancel_requested = true WHERE id = $1`)
	recent := abandon("recent", time.Minute, "") // XAUTOCLAIM's job, not the reconciler's

	rec, err := s.RecoverAbandoned(ctx, 10*time.Minute, ttl)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, r := range rec {
		got[r.ID] = r.Status
	}
	want := map[string]string{requeue: StatusQueued, exhausted: StatusFailed, cancelled: StatusCancelled}
	for id, status := range want {
		if got[id] != status {
			t.Errorf("job %s recovered as %q, want %q", id, got[id], status)
		}
		if st := state(t, s, id); st.Status != status || st.LeaseOwner != nil {
			t.Errorf("job %s in db: %+v, want %s with no lease", id, st, status)
		}
	}
	if _, ok := got[recent]; ok {
		t.Error("recently expired lease should be left for XAUTOCLAIM")
	}
	if outboxRows(t, s, requeue) != 1 {
		t.Error("requeued job has no outbox row")
	}

	// Estimate: started 15m ago, last heartbeat 11m30s ago → 3m30s of GPU time.
	a := attemptRow(t, s, requeue, 1)
	if deref(a.Outcome) != OutcomeLeaseLost || !a.Estimated || a.GPUMs < 209_000 || a.GPUMs > 211_000 {
		t.Errorf("abandoned attempt = %+v, want lease_lost, estimated, ~210000ms", a)
	}
}

func TestAdvisoryLock(t *testing.T) {
	s, _ := newTestStore(t)
	ctx := context.Background()
	const key = 4242

	ran, err := s.WithAdvisoryLock(ctx, key, func(ctx context.Context) error {
		// While held, a second attempt (on another connection) must not run.
		inner, err := s.WithAdvisoryLock(ctx, key, func(context.Context) error {
			t.Error("ran while the lock was held")
			return nil
		})
		if inner || err != nil {
			t.Errorf("inner = (%v, %v), want (false, nil)", inner, err)
		}
		return nil
	})
	if !ran || err != nil {
		t.Fatalf("outer = (%v, %v), want (true, nil)", ran, err)
	}

	// Released afterwards.
	if ran, err := s.WithAdvisoryLock(ctx, key, func(context.Context) error { return nil }); !ran || err != nil {
		t.Errorf("after release = (%v, %v), want (true, nil)", ran, err)
	}
}
