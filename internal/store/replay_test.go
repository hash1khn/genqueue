package store

import (
	"context"
	"sync"
	"testing"
	"time"
)

// failJob runs a job's first attempt and fails it with a permanent error.
func failJob(t *testing.T, s *Store, tenantID, key string) Generation {
	t.Helper()
	g := create(t, s, tenantID, key)
	exec(t, s, `DELETE FROM outbox WHERE generation_id = $1`, g.ID) // the relay published it
	j := claim(t, s, g.ID, "w1", ClaimRun)
	if err := s.Finish(context.Background(), Outcome{GenerationID: g.ID, WorkerID: "w1", Attempt: j.Attempt,
		Status: StatusFailed, Outcome: OutcomePermanentError, Error: "content policy"}); err != nil {
		t.Fatal(err)
	}
	return g
}

type replayState struct {
	MaxAttempts     int
	CancelRequested bool
	Finished        bool
}

func replayFields(t *testing.T, s *Store, id string) replayState {
	t.Helper()
	var r replayState
	if err := s.pool.QueryRow(context.Background(), `
		SELECT max_attempts, cancel_requested, finished_at IS NOT NULL FROM generations WHERE id = $1`, id,
	).Scan(&r.MaxAttempts, &r.CancelRequested, &r.Finished); err != nil {
		t.Fatal(err)
	}
	return r
}

func TestReplayFailed(t *testing.T) {
	s, tn := newTestStore(t)
	ctx := context.Background()
	g := failJob(t, s, tn.ID, "failed")
	// A cancel that arrived too late to matter must not cancel the replay.
	exec(t, s, `UPDATE generations SET cancel_requested = true WHERE id = $1`, g.ID)

	r, ok, err := s.ReplayFailed(ctx, g.ID)
	if err != nil || !ok {
		t.Fatalf("ReplayFailed = (%v, %v)", ok, err)
	}
	if r.TenantID != tn.ID || r.Lane != "high" {
		t.Errorf("replayed = %+v, want tenant %s, lane high", r, tn.ID)
	}
	st := state(t, s, g.ID)
	if st.Status != StatusQueued || st.Attempts != 1 || deref(st.LastError) != "content policy" {
		t.Errorf("job = %+v, want queued, attempts still 1, last_error kept", st)
	}
	if f := replayFields(t, s, g.ID); f.MaxAttempts != 1+ReplayAttempts || f.CancelRequested || f.Finished {
		t.Errorf("job = %+v, want max_attempts %d, no cancel request, not finished", f, 1+ReplayAttempts)
	}
	if n := outboxRows(t, s, g.ID); n != 1 {
		t.Errorf("outbox rows = %d, want 1", n)
	}

	// The next delivery runs as attempt 2. Resetting attempts to 0 would make
	// it attempt 1 again, which already has a history row.
	if j := claim(t, s, g.ID, "w2", ClaimRun); j.Attempt != 2 {
		t.Errorf("attempt after replay = %d, want 2", j.Attempt)
	}
	if a := attemptRow(t, s, g.ID, 1); deref(a.Outcome) != OutcomePermanentError {
		t.Errorf("first attempt = %s, want its history kept", deref(a.Outcome))
	}

	t.Run("a poison job gets a fresh budget", func(t *testing.T) {
		p := create(t, s, tn.ID, "poison")
		for range 4 {
			claim(t, s, p.ID, "w", ClaimRun)
			expireLease(t, s, p.ID, time.Second)
		}
		claim(t, s, p.ID, "w", ClaimFailed)
		if _, ok, err := s.ReplayFailed(ctx, p.ID); err != nil || !ok {
			t.Fatalf("ReplayFailed = (%v, %v)", ok, err)
		}
		if f := replayFields(t, s, p.ID); f.MaxAttempts != 4+ReplayAttempts {
			t.Errorf("max_attempts = %d, want %d", f.MaxAttempts, 4+ReplayAttempts)
		}
		if j := claim(t, s, p.ID, "w", ClaimRun); j.Attempt != 5 {
			t.Errorf("attempt after replay = %d, want 5", j.Attempt)
		}
	})

	t.Run("only failed jobs", func(t *testing.T) {
		done := create(t, s, tn.ID, "done")
		j := claim(t, s, done.ID, "w", ClaimRun)
		if err := s.Finish(ctx, Outcome{GenerationID: done.ID, WorkerID: "w", Attempt: j.Attempt,
			Status: StatusSucceeded, Outcome: OutcomeSucceeded}); err != nil {
			t.Fatal(err)
		}
		queued := create(t, s, tn.ID, "queued")
		for name, id := range map[string]string{
			"succeeded":                 done.ID,
			"queued":                    queued.ID,
			"running (replayed before)": g.ID,
			"missing":                   "00000000-0000-0000-0000-000000000000",
			"not a uuid":                "nope",
		} {
			if _, ok, err := s.ReplayFailed(ctx, id); err != nil || ok {
				t.Errorf("%s: ReplayFailed = (%v, %v), want (false, nil)", name, ok, err)
			}
		}
		if st := state(t, s, done.ID); st.Status != StatusSucceeded {
			t.Errorf("succeeded job is now %s", st.Status)
		}
	})
}

// Two admins replaying at once: each job is replayed exactly once, so it gets
// one outbox row and its tenant's in-flight counter is raised once.
func TestConcurrentReplayOnlyOnce(t *testing.T) {
	s, tn := newTestStore(t)
	ctx := context.Background()
	g := failJob(t, s, tn.ID, "failed")

	// Hold the row lock so every replay is mid-transaction at once (as in
	// TestConcurrentClaimOnlyOneRuns).
	holder, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := holder.Exec(ctx, `SELECT 1 FROM generations WHERE id = $1 FOR UPDATE`, g.ID); err != nil {
		t.Fatal(err)
	}

	const admins = 5
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		replayed int
	)
	for range admins {
		wg.Go(func() {
			_, ok, err := s.ReplayFailed(ctx, g.ID)
			if err != nil {
				t.Errorf("ReplayFailed: %v", err)
				return
			}
			if ok {
				mu.Lock()
				replayed++
				mu.Unlock()
			}
		})
	}
	time.Sleep(300 * time.Millisecond) // let every replay reach the lock
	if err := holder.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	wg.Wait()

	if replayed != 1 {
		t.Errorf("replayed %d times, want 1", replayed)
	}
	if n := outboxRows(t, s, g.ID); n != 1 {
		t.Errorf("outbox rows = %d, want 1", n)
	}
}
