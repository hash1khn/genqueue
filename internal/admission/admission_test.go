package admission_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/hash1khn/genqueue/internal/admission"
	"github.com/hash1khn/genqueue/internal/queue"
	"github.com/hash1khn/genqueue/internal/testutil"
)

func TestRetryAfter(t *testing.T) {
	for _, tt := range []struct {
		depth      int64
		throughput float64
		want       int
	}{
		{100, 0, 120},      // no workers: nothing to estimate from
		{100, 10, 10},      // 100 messages at 10/s
		{5, 2, 3},          // 2.5s rounds up
		{1, 100, 1},        // never below 1
		{100000, 1, 120},   // never above the cap
		{100, -1, 120},     // nonsense in, the safe answer out
		{1000, 8.5, 118},   // 117.6 rounds up
		{1200, 0.001, 120}, // a trickle is as good as nothing
	} {
		if got := admission.RetryAfter(tt.depth, tt.throughput); got != tt.want {
			t.Errorf("RetryAfter(%d, %v) = %d, want %d", tt.depth, tt.throughput, got, tt.want)
		}
	}
}

func newAdmission(t *testing.T) (*admission.Admission, *redis.Client) {
	t.Helper()
	rdb := testutil.Redis(t) // also clears the lane streams
	return admission.New(rdb), rdb
}

func newTenant(t *testing.T, rdb *redis.Client) string {
	t.Helper()
	id := uuid.NewString()
	t.Cleanup(func() { rdb.Del(context.Background(), admission.InFlightKey(id)) })
	return id
}

func inflight(t *testing.T, rdb *redis.Client, tenant string) int {
	t.Helper()
	n, err := rdb.Get(context.Background(), admission.InFlightKey(tenant)).Int()
	if err != nil && err != redis.Nil {
		t.Fatal(err)
	}
	return n
}

func TestAcquireAndRelease(t *testing.T) {
	a, rdb := newAdmission(t)
	tenant := newTenant(t, rdb)
	ctx := context.Background()

	for i := range 3 {
		if ok, err := a.Acquire(ctx, tenant, 3); err != nil || !ok {
			t.Fatalf("acquire %d = (%v, %v), want a slot", i+1, ok, err)
		}
	}
	if ok, _ := a.Acquire(ctx, tenant, 3); ok {
		t.Fatal("a 4th slot was given out with max_in_flight 3")
	}
	if err := a.Release(ctx, tenant); err != nil {
		t.Fatal(err)
	}
	if ok, _ := a.Acquire(ctx, tenant, 3); !ok {
		t.Error("no slot after a release")
	}
	if n := inflight(t, rdb, tenant); n != 3 {
		t.Errorf("counter = %d, want 3", n)
	}
}

// A release with nothing to release (the counter was resynced low) leaves 0,
// not -1: a negative count would let the tenant run one job over its limit.
func TestReleaseNeverGoesNegative(t *testing.T) {
	a, rdb := newAdmission(t)
	tenant := newTenant(t, rdb)
	for range 2 {
		if err := a.Release(context.Background(), tenant); err != nil {
			t.Fatal(err)
		}
	}
	if n := inflight(t, rdb, tenant); n != 0 {
		t.Errorf("counter = %d, want 0", n)
	}
}

// A replayed job was admitted once already, so it's counted even when the
// tenant is at its limit.
func TestReadmitIgnoresTheLimit(t *testing.T) {
	a, rdb := newAdmission(t)
	tenant := newTenant(t, rdb)
	ctx := context.Background()
	for range 2 {
		if ok, err := a.Acquire(ctx, tenant, 2); err != nil || !ok {
			t.Fatalf("acquire = (%v, %v)", ok, err)
		}
	}
	if err := a.Readmit(ctx, tenant); err != nil {
		t.Fatal(err)
	}
	if n := inflight(t, rdb, tenant); n != 3 {
		t.Errorf("counter = %d, want 3", n)
	}
}

// Why "check and take" is one script: 50 submissions at the same moment from a
// tenant with max_in_flight 5 must admit exactly 5.
func TestConcurrentAcquireCannotOvershoot(t *testing.T) {
	a, rdb := newAdmission(t)
	tenant := newTenant(t, rdb)

	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		admitted int
	)
	start := make(chan struct{})
	for range 50 {
		wg.Go(func() {
			<-start
			ok, err := a.Acquire(context.Background(), tenant, 5)
			if err != nil {
				t.Errorf("Acquire: %v", err)
				return
			}
			if ok {
				mu.Lock()
				admitted++
				mu.Unlock()
			}
		})
	}
	close(start)
	wg.Wait()
	if admitted != 5 || inflight(t, rdb, tenant) != 5 {
		t.Errorf("admitted %d, counter %d; want exactly 5 of 50", admitted, inflight(t, rdb, tenant))
	}
}

func TestThroughput(t *testing.T) {
	a, rdb := newAdmission(t)
	ctx := context.Background()
	lane := "test-" + uuid.NewString() // its own tput keys; they expire by themselves

	if tp, err := a.Throughput(ctx, lane); err != nil || tp != 0 {
		t.Fatalf("Throughput of an idle lane = (%v, %v), want 0", tp, err)
	}
	// 60 messages finish within one second. Once that second is complete it
	// counts toward the 30s window: 60 / 30 = 2 per second.
	// Start right after a second begins, so all 60 (a few ms) land in it.
	for prev := redisSecond(t, rdb); redisSecond(t, rdb) == prev; {
		time.Sleep(2 * time.Millisecond)
	}
	sec := redisSecond(t, rdb)
	for range 60 {
		if err := a.RecordFinished(ctx, lane); err != nil {
			t.Fatal(err)
		}
	}
	if redisSecond(t, rdb) != sec {
		t.Fatal("60 records took over a second")
	}
	for redisSecond(t, rdb) == sec { // wait for the second to complete
		time.Sleep(20 * time.Millisecond)
	}
	if tp, err := a.Throughput(ctx, lane); err != nil || tp != 2 {
		t.Errorf("Throughput = (%v, %v), want 2/s", tp, err)
	}
}

func redisSecond(t *testing.T, rdb *redis.Client) int64 {
	t.Helper()
	now, err := rdb.Time(context.Background()).Result()
	if err != nil {
		t.Fatal(err)
	}
	return now.Unix()
}

func TestCheckBacklog(t *testing.T) {
	a, rdb := newAdmission(t)
	ctx := context.Background()
	q := queue.New(rdb)

	for i := range 3 {
		if b, err := a.CheckBacklog(ctx, "high", 3); err != nil || b.Full {
			t.Fatalf("with %d messages: (%+v, %v), want room", i, b, err)
		}
		if _, err := q.Publish(ctx, queue.Job{GenerationID: uuid.NewString(), Lane: "high"}); err != nil {
			t.Fatal(err)
		}
	}
	b, err := a.CheckBacklog(ctx, "high", 3)
	if err != nil {
		t.Fatal(err)
	}
	// No worker has finished anything on this lane, so there's no estimate.
	if !b.Full || b.Depth != 3 || b.RetryAfterS != admission.MaxRetryAfterS {
		t.Errorf("backlog = %+v, want full at depth 3 with the maximum Retry-After", b)
	}
	// Lanes are separate.
	if b, _ := a.CheckBacklog(ctx, "low", 3); b.Full {
		t.Error("the low lane is full because the high lane is")
	}
}
