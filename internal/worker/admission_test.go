package worker

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/hash1khn/genqueue/internal/provider"
	"github.com/hash1khn/genqueue/internal/queue"
	"github.com/hash1khn/genqueue/internal/store"
)

// holdOtherSlot takes a slot as if the tenant had another job in flight. A
// test that ends with the counter at exactly 1 then proves its own job's slot
// was released once: never would leave 2, twice would leave 0.
func (e *env) holdOtherSlot(t *testing.T) {
	t.Helper()
	if ok, err := e.adm.Acquire(context.Background(), e.tn.ID, 1000); err != nil || !ok {
		t.Fatalf("acquire: (%v, %v)", ok, err)
	}
}

func (e *env) waitInflight(t *testing.T, want int) {
	t.Helper()
	waitFor(t, 2*time.Second, fmt.Sprintf("in-flight counter = %d", want), func() bool { return e.inflight(t) == want })
	time.Sleep(100 * time.Millisecond) // and it stays there (no late second release)
	if n := e.inflight(t); n != want {
		t.Errorf("in-flight counter = %d, want %d", n, want)
	}
}

// Every way a job finishes for good gives its slot back exactly once; a retry
// in between doesn't.
func TestFinishedJobsReleaseTheirSlotOnce(t *testing.T) {
	transientOnce := func(_ context.Context, req provider.Request, call int) (provider.Result, error) {
		if call == 1 {
			return provider.Result{}, fmt.Errorf("gpu busy: %w", provider.ErrTransient)
		}
		return (&fakeProvider{}).Generate(context.Background(), req, nil)
	}
	permanent := func(context.Context, provider.Request, int) (provider.Result, error) {
		return provider.Result{}, fmt.Errorf("prompt rejected: %w", provider.ErrPermanent)
	}

	for _, tt := range []struct {
		name string
		fn   func(context.Context, provider.Request, int) (provider.Result, error)
		want string
	}{
		{"succeeded", nil, store.StatusSucceeded},
		{"failed", permanent, store.StatusFailed},
		{"retried, then succeeded", transientOnce, store.StatusSucceeded},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newEnv(t)
			e.startRelay(t) // the retry goes back through the outbox
			e.holdOtherSlot(t)
			cfg := fastConfig("w1")
			e.startPool(t, cfg, &fakeProvider{fn: tt.fn}, &memUploader{})

			id := e.submit(t, "mock-image-fast", "k")
			e.waitStatus(t, id, tt.want, 10*time.Second)
			e.waitInflight(t, 1)
		})
	}

	t.Run("cancelled while running", func(t *testing.T) {
		e := newEnv(t)
		e.holdOtherSlot(t)
		id, _ := e.startRunning(t, fastConfig("w1"))
		e.cancel(t, id, true)
		e.waitStatus(t, id, store.StatusCancelled, 2*time.Second)
		e.waitInflight(t, 1)
	})

	// The worker died holding a job that was then cancelled: the next worker to
	// claim the message finishes the cancel (ClaimCancelled) and frees the slot.
	t.Run("dead worker's job cancelled at claim", func(t *testing.T) {
		e := newEnv(t)
		ctx := context.Background()
		e.holdOtherSlot(t)
		id := e.submit(t, "mock-image-fast", "k")

		cfg := fastConfig("survivor")
		msgs, err := e.q.ReadNow(ctx, "doomed", queue.StreamHigh)
		if err != nil || len(msgs) != 1 {
			t.Fatalf("read: %v, %d messages", err, len(msgs))
		}
		if a, _, err := e.s.Claim(ctx, id, "doomed", cfg.LeaseTTL); err != nil || a != store.ClaimRun {
			t.Fatalf("claim = (%v, %v)", a, err)
		}
		if res := e.cancel(t, id, true); res != store.CancelRequested { // nobody hears the signal
			t.Fatalf("cancel = %v, want requested (the lease is still live)", res)
		}
		// "doomed" never heartbeats. Once its lease and the message's idle time
		// run out, the survivor's XAUTOCLAIM takes the message over.
		e.startPool(t, cfg, &fakeProvider{}, &memUploader{})
		e.waitStatus(t, id, store.StatusCancelled, 3*time.Second)
		e.waitInflight(t, 1)
	})
}

// Messages a worker finishes with count toward the lane's throughput, which
// queue_full's Retry-After is computed from.
func TestFinishedMessagesFeedThroughput(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	before := e.tputTotal(t)

	e.startPool(t, fastConfig("w1"), &fakeProvider{}, &memUploader{})
	for i := range 3 {
		e.waitStatus(t, e.submit(t, "mock-image-fast", fmt.Sprintf("k%d", i)), store.StatusSucceeded, 5*time.Second)
	}
	waitFor(t, 2*time.Second, "3 finished messages recorded", func() bool { return e.tputTotal(t)-before == 3 })

	// Wait for the current second to be complete, then the estimate sees them.
	time.Sleep(1100 * time.Millisecond)
	if tp, err := e.adm.Throughput(ctx, "high"); err != nil || tp <= 0 {
		t.Errorf("Throughput = (%v, %v), want > 0", tp, err)
	}
}

// tputTotal sums every per-second throughput counter of the high lane.
func (e *env) tputTotal(t *testing.T) int {
	t.Helper()
	ctx := context.Background()
	keys, err := e.rdb.Keys(ctx, "tput:high:*").Result()
	if err != nil {
		t.Fatal(err)
	}
	total := 0
	for _, k := range keys {
		n, err := e.rdb.Get(ctx, k).Int()
		if err != nil {
			continue // expired between KEYS and GET
		}
		total += n
	}
	return total
}
