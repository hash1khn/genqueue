package queue_test

// Integration tests against the Redis DB that `make test` provides
// (TEST_REDIS_URL). Skipped when it isn't set.

import (
	"context"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/hash1khn/genqueue/internal/queue"
	"github.com/hash1khn/genqueue/internal/testutil"
)

func newQueue(t *testing.T) (*queue.Queue, *redis.Client, context.Context) {
	t.Helper()
	rdb := testutil.Redis(t)
	q := queue.New(rdb)
	ctx := context.Background()
	if err := q.EnsureGroups(ctx); err != nil {
		t.Fatal(err)
	}
	// Calling it twice must be fine: every worker and relay calls it on startup.
	if err := q.EnsureGroups(ctx); err != nil {
		t.Fatalf("EnsureGroups is not idempotent: %v", err)
	}
	return q, rdb, ctx
}

func readOne(t *testing.T, q *queue.Queue, ctx context.Context, consumer, stream string) queue.Message {
	t.Helper()
	msgs, err := q.ReadNow(ctx, consumer, stream)
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 1 {
		t.Fatalf("ReadNow(%s) returned %d messages, want 1", stream, len(msgs))
	}
	return msgs[0]
}

func TestPublishReadAck(t *testing.T) {
	q, rdb, ctx := newQueue(t)

	if _, err := q.Publish(ctx, queue.Job{GenerationID: "gen-1", Lane: "low", Attempt: 2, Traceparent: "tp"}); err != nil {
		t.Fatal(err)
	}

	// The lane decides the stream: nothing on high.
	if msgs, _ := q.ReadNow(ctx, "w1", queue.StreamHigh); len(msgs) != 0 {
		t.Fatalf("high lane got %d messages, want 0", len(msgs))
	}
	m := readOne(t, q, ctx, "w1", queue.StreamLow)
	if m.GenerationID != "gen-1" || m.Attempt != 2 || m.Traceparent != "tp" || m.Stream != queue.StreamLow {
		t.Errorf("parsed message = %+v", m)
	}

	// ">" means "never delivered": a second read gets nothing while m is pending.
	if msgs, _ := q.ReadNow(ctx, "w2", queue.StreamLow); len(msgs) != 0 {
		t.Fatalf("pending message was delivered again")
	}
	if n := rdb.XPending(ctx, queue.StreamLow, queue.Group).Val().Count; n != 1 {
		t.Fatalf("pending = %d, want 1", n)
	}

	// Ack removes it from the pending list and from the stream itself.
	if err := q.Ack(ctx, m); err != nil {
		t.Fatal(err)
	}
	if n := rdb.XPending(ctx, queue.StreamLow, queue.Group).Val().Count; n != 0 {
		t.Errorf("pending after ack = %d, want 0", n)
	}
	if n := rdb.XLen(ctx, queue.StreamLow).Val(); n != 0 {
		t.Errorf("XLEN after ack = %d, want 0", n)
	}
}

// ReadNow must return at once on an empty stream. go-redis treats Block: 0 as
// "block forever", so getting this wrong hangs the worker.
func TestReadNowDoesNotBlock(t *testing.T) {
	q, _, ctx := newQueue(t)
	start := time.Now()
	msgs, err := q.ReadNow(ctx, "w1", queue.StreamHigh)
	if err != nil || len(msgs) != 0 {
		t.Fatalf("ReadNow on empty stream = (%v, %v)", msgs, err)
	}
	if d := time.Since(start); d > 500*time.Millisecond {
		t.Errorf("ReadNow took %s on an empty stream; it must not block", d)
	}
}

func TestReadBlockingSeesEitherLane(t *testing.T) {
	q, _, ctx := newQueue(t)
	go func() {
		time.Sleep(100 * time.Millisecond)
		q.Publish(ctx, queue.Job{GenerationID: "late", Lane: "low"}) //nolint:errcheck
	}()
	msgs, err := q.ReadBlocking(ctx, "w1", 2*time.Second, queue.StreamHigh, queue.StreamLow)
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 1 || msgs[0].GenerationID != "late" {
		t.Fatalf("ReadBlocking = %+v, want the low-lane message", msgs)
	}
}

// Touch is what stops XAUTOCLAIM from handing a long-running job to a second
// worker (ARCHITECTURE §4.3, interview question 9). Without it, a job running
// longer than AutoclaimMinIdle would be taken over while still running.
func TestTouchPreventsAutoClaim(t *testing.T) {
	q, _, ctx := newQueue(t)
	const minIdle = 300 * time.Millisecond

	if _, err := q.Publish(ctx, queue.Job{GenerationID: "long", Lane: "high"}); err != nil {
		t.Fatal(err)
	}
	m := readOne(t, q, ctx, "alive", queue.StreamHigh)

	// The owner heartbeats more often than minIdle, for well over minIdle in total.
	for range 4 {
		time.Sleep(minIdle / 2)
		if err := q.Touch(ctx, "alive", m); err != nil {
			t.Fatal(err)
		}
		got, err := q.AutoClaim(ctx, "thief", queue.StreamHigh, minIdle, 10)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 0 {
			t.Fatalf("message was auto-claimed while its owner kept touching it")
		}
	}

	// The owner dies: no more touches. After minIdle the message moves.
	time.Sleep(minIdle + 100*time.Millisecond)
	got, err := q.AutoClaim(ctx, "rescuer", queue.StreamHigh, minIdle, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].ID != m.ID || got[0].GenerationID != "long" {
		t.Fatalf("AutoClaim after owner died = %+v, want the message", got)
	}
}

func TestAutoClaimRespectsMax(t *testing.T) {
	q, _, ctx := newQueue(t)
	for range 5 {
		if _, err := q.Publish(ctx, queue.Job{GenerationID: "x", Lane: "high"}); err != nil {
			t.Fatal(err)
		}
		readOne(t, q, ctx, "dead", queue.StreamHigh)
	}
	got, err := q.AutoClaim(ctx, "w", queue.StreamHigh, 0, 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 {
		t.Errorf("AutoClaim(max=3) returned %d", len(got))
	}
}

func TestDeadLetter(t *testing.T) {
	q, rdb, ctx := newQueue(t)
	if err := q.DeadLetter(ctx, "gen-9", "permanent_error", "bad prompt"); err != nil {
		t.Fatal(err)
	}
	entries := rdb.XRange(ctx, queue.StreamDead, "-", "+").Val()
	if len(entries) != 1 {
		t.Fatalf("DLQ has %d entries, want 1", len(entries))
	}
	v := entries[0].Values
	if v["generation_id"] != "gen-9" || v["reason"] != "permanent_error" || v["last_error"] != "bad prompt" {
		t.Errorf("DLQ entry = %v", v)
	}
}

func TestRunID(t *testing.T) {
	q, _, ctx := newQueue(t)
	id, err := q.RunID(ctx)
	if err != nil || len(id) != 40 { // Redis run_id is 40 hex characters
		t.Fatalf("RunID = (%q, %v)", id, err)
	}
}
