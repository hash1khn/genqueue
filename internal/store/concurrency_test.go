package store

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

// Many workers receive the same job at the same moment (a duplicate message,
// or a delivery racing an XAUTOCLAIM). FOR UPDATE serialises them: exactly one
// runs it, the rest see a live lease and back off, and only one attempt row exists.
func TestConcurrentClaimOnlyOneRuns(t *testing.T) {
	s, tn := newTestStore(t)
	ctx := context.Background()
	g := create(t, s, tn.ID, "race")

	// Hold the row lock ourselves so every claimer is mid-transaction at the
	// same moment, then let go. Without this the race window is microseconds
	// wide and the test would pass even if Claim forgot FOR UPDATE: each
	// claimer would read 'queued' and all of them would run the job.
	holder, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := holder.Exec(ctx, `SELECT 1 FROM generations WHERE id = $1 FOR UPDATE`, g.ID); err != nil {
		t.Fatal(err)
	}

	const workers = 10
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		actions = map[ClaimAction]int{}
	)
	for i := range workers {
		wg.Go(func() {
			a, _, err := s.Claim(ctx, g.ID, fmt.Sprintf("w%d", i), ttl)
			if err != nil {
				t.Errorf("Claim: %v", err)
				return
			}
			mu.Lock()
			actions[a]++
			mu.Unlock()
		})
	}
	time.Sleep(300 * time.Millisecond) // let every claimer reach the lock
	if err := holder.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	wg.Wait()

	if actions[ClaimRun] != 1 || actions[ClaimBusy] != workers-1 {
		t.Fatalf("claim results = %v, want 1 run and %d busy", actions, workers-1)
	}
	if st := state(t, s, g.ID); st.Status != StatusRunning || st.Attempts != 1 {
		t.Errorf("job = %+v, want running with 1 attempt", st)
	}
	var attempts int
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM generation_attempts WHERE generation_id = $1`, g.ID).Scan(&attempts); err != nil {
		t.Fatal(err)
	}
	if attempts != 1 {
		t.Errorf("attempt rows = %d, want 1", attempts)
	}
}

// The same race after a crash: several workers find the dead worker's message
// at once. Exactly one reclaims it, and the dead attempt is closed exactly once,
// so its estimated GPU time is counted once, not once per racing worker.
func TestConcurrentReclaimClosesLostAttemptOnce(t *testing.T) {
	s, tn := newTestStore(t)
	ctx := context.Background()
	g := create(t, s, tn.ID, "reclaim-race")
	claim(t, s, g.ID, "dead", ClaimRun)
	expireLease(t, s, g.ID, 10*time.Second)

	// Same trick as above: hold the row lock so all claimers race for real.
	holder, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := holder.Exec(ctx, `SELECT 1 FROM generations WHERE id = $1 FOR UPDATE`, g.ID); err != nil {
		t.Fatal(err)
	}

	const workers = 8
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		runs int
	)
	for i := range workers {
		wg.Go(func() {
			a, _, err := s.Claim(ctx, g.ID, fmt.Sprintf("w%d", i), ttl)
			if err != nil {
				t.Errorf("Claim: %v", err)
				return
			}
			if a == ClaimRun {
				mu.Lock()
				runs++
				mu.Unlock()
			}
		})
	}
	time.Sleep(300 * time.Millisecond)
	if err := holder.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	wg.Wait()

	if runs != 1 {
		t.Fatalf("%d workers reclaimed the job, want 1", runs)
	}
	lost := attemptRow(t, s, g.ID, 1)
	if deref(lost.Outcome) != OutcomeLeaseLost || !lost.Estimated {
		t.Errorf("attempt 1 = %+v, want lease_lost, estimated", lost)
	}
	if st := state(t, s, g.ID); st.Attempts != 2 || st.GPUMsTotal != lost.GPUMs {
		t.Errorf("job = %+v; want 2 attempts and gpu_ms_total = %d (the lost attempt, counted once)", st, lost.GPUMs)
	}
}

// A DELETE and a worker's claim reach a queued job at the same moment. Both
// lock the row, so one goes first and the other sees its result: either the
// claim wins and the cancel only flags the running job, or the cancel wins and
// the claim finds a cancelled job. Never a job that is both claimed (a worker
// is running it) and marked cancelled behind that worker's back.
func TestConcurrentCancelAndClaim(t *testing.T) {
	for _, claimFirst := range []bool{true, false} {
		t.Run(fmt.Sprintf("claim first %v", claimFirst), func(t *testing.T) {
			s, tn := newTestStore(t)
			ctx := context.Background()
			g := create(t, s, tn.ID, "race")

			holder, err := s.pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := holder.Exec(ctx, `SELECT 1 FROM generations WHERE id = $1 FOR UPDATE`, g.ID); err != nil {
				t.Fatal(err)
			}

			var (
				wg                  sync.WaitGroup
				action              ClaimAction
				result              CancelResult
				claimErr, cancelErr error
			)
			doClaim := func() { action, _, claimErr = s.Claim(ctx, g.ID, "w1", ttl) }
			doCancel := func() { result, cancelErr = s.Cancel(ctx, tn.ID, g.ID, ttl) }
			first, second := doClaim, doCancel
			if !claimFirst {
				first, second = doCancel, doClaim
			}
			// Queue both on the held lock, in a known order, then let go.
			wg.Go(first)
			time.Sleep(150 * time.Millisecond)
			wg.Go(second)
			time.Sleep(150 * time.Millisecond)
			if err := holder.Rollback(ctx); err != nil {
				t.Fatal(err)
			}
			wg.Wait()
			if claimErr != nil || cancelErr != nil {
				t.Fatalf("claim err = %v, cancel err = %v", claimErr, cancelErr)
			}

			st := state(t, s, g.ID)
			if claimFirst {
				if action != ClaimRun || result != CancelRequested || st.Status != StatusRunning || !cancelRequested(t, s, g.ID) {
					t.Errorf("claim = %v, cancel = %v, job = %+v; want run, requested, still running with cancel_requested", action, result, st)
				}
			} else {
				if action != ClaimStale || result != CancelledNow || st.Status != StatusCancelled || st.Attempts != 0 {
					t.Errorf("claim = %v, cancel = %v, job = %+v; want stale, cancelled, never attempted", action, result, st)
				}
			}
		})
	}
}

// Two relays poll at the same time. SKIP LOCKED means each row goes to exactly
// one of them: every job is published once, none twice, none missed.
func TestConcurrentRelaysPublishEachRowOnce(t *testing.T) {
	s, tn := newTestStore(t)
	ctx := context.Background()

	const jobs = 40
	want := map[string]bool{}
	for i := range jobs {
		want[create(t, s, tn.ID, fmt.Sprintf("k%d", i)).ID] = true
	}

	var (
		mu        sync.Mutex
		published = map[string]int{}
		byRelay   = map[int]int{}
		wg        sync.WaitGroup
	)
	start := make(chan struct{})
	for relay := range 2 {
		wg.Go(func() {
			<-start
			for {
				// Small batches, and a slow "XADD", so the two relays overlap.
				n, err := s.RelayOutbox(ctx, 5, func(_ context.Context, r OutboxRow) error {
					time.Sleep(2 * time.Millisecond)
					mu.Lock()
					published[r.GenerationID]++
					byRelay[relay]++
					mu.Unlock()
					return nil
				})
				if err != nil {
					t.Errorf("relay %d: %v", relay, err)
					return
				}
				if n == 0 {
					return
				}
			}
		})
	}
	close(start)
	wg.Wait()

	for id := range want {
		if published[id] != 1 {
			t.Errorf("job %s published %d times, want 1", id, published[id])
		}
		if n := outboxRows(t, s, id); n != 0 {
			t.Errorf("job %s still has %d outbox rows", id, n)
		}
	}
	if len(published) != jobs {
		t.Errorf("published %d distinct jobs, want %d", len(published), jobs)
	}
	// Not a correctness requirement, but if one relay did everything the test
	// didn't actually exercise SKIP LOCKED.
	t.Logf("rows per relay: %v", byRelay)
}
