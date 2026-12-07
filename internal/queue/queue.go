// Package queue is the Redis Streams transport: publish, consume, ack,
// idle-time reset, crash recovery (XAUTOCLAIM) and the dead-letter stream.
//
// Redis only carries "job X is ready" notices. Postgres decides what a notice
// means when a worker receives it, so a duplicate or stale message is harmless.
package queue

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	StreamHigh = "gen:q:high"
	StreamLow  = "gen:q:low"
	StreamDead = "gen:q:dead"
	// Group is the single consumer group all workers join. Each message is
	// delivered to one consumer in the group.
	Group = "workers"
)

// StreamFor returns the stream for a lane ("high" or "low").
func StreamFor(lane string) string {
	if lane == "high" {
		return StreamHigh
	}
	return StreamLow
}

// LaneOf is the inverse of StreamFor.
func LaneOf(stream string) string {
	if stream == StreamHigh {
		return "high"
	}
	return "low"
}

// Job is what the relay publishes.
type Job struct {
	GenerationID string
	Lane         string
	Attempt      int // the attempt this delivery is expected to start (informational)
	Traceparent  string
}

// Message is one delivered stream entry.
type Message struct {
	ID           string // stream entry ID, e.g. "1733390000000-0"
	Stream       string
	GenerationID string
	Attempt      int
	Traceparent  string
	EnqueuedAt   time.Time // when the relay published it (the relay's clock); zero if missing
}

// Queue wraps a Redis client.
type Queue struct {
	rdb *redis.Client
}

func New(rdb *redis.Client) *Queue { return &Queue{rdb: rdb} }

// EnsureGroups creates the consumer group on both lanes if it doesn't exist.
// MKSTREAM creates the stream too. Start ID "0" (not "$") means messages
// published before the group existed are still delivered.
func (q *Queue) EnsureGroups(ctx context.Context) error {
	for _, s := range []string{StreamHigh, StreamLow} {
		err := q.rdb.XGroupCreateMkStream(ctx, s, Group, "0").Err()
		if err != nil && !strings.HasPrefix(err.Error(), "BUSYGROUP") { // BUSYGROUP = already exists
			return fmt.Errorf("create group on %s: %w", s, err)
		}
	}
	return nil
}

// Publish appends a job notice to its lane's stream (XADD).
func (q *Queue) Publish(ctx context.Context, j Job) (string, error) {
	id, err := q.rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: StreamFor(j.Lane),
		Values: map[string]any{
			"generation_id": j.GenerationID,
			"attempt":       j.Attempt,
			"traceparent":   j.Traceparent,
			"enqueued_at":   time.Now().UTC().Format(time.RFC3339Nano),
		},
	}).Result()
	if err != nil {
		return "", fmt.Errorf("xadd %s: %w", StreamFor(j.Lane), err)
	}
	return id, nil
}

// ReadNow does a non-blocking read of at most one new message from stream.
// It returns no messages (and no error) when the stream has nothing new.
func (q *Queue) ReadNow(ctx context.Context, consumer, stream string) ([]Message, error) {
	return q.read(ctx, &redis.XReadGroupArgs{
		Group: Group, Consumer: consumer, Count: 1,
		Streams: []string{stream, ">"}, // ">" = only messages never delivered to anyone
		Block:   -1,                    // go-redis: negative = no BLOCK argument. Zero would mean "block forever"!
	})
}

// ReadBlocking waits up to block for a new message on any of the streams.
// COUNT applies per stream, so it can return one message from each.
func (q *Queue) ReadBlocking(ctx context.Context, consumer string, block time.Duration, streams ...string) ([]Message, error) {
	args := append([]string{}, streams...)
	for range streams {
		args = append(args, ">")
	}
	return q.read(ctx, &redis.XReadGroupArgs{
		Group: Group, Consumer: consumer, Count: 1, Streams: args, Block: block,
	})
}

func (q *Queue) read(ctx context.Context, a *redis.XReadGroupArgs) ([]Message, error) {
	res, err := q.rdb.XReadGroup(ctx, a).Result()
	if errors.Is(err, redis.Nil) { // nothing arrived
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("xreadgroup: %w", err)
	}
	var msgs []Message
	for _, s := range res {
		for _, m := range s.Messages {
			msgs = append(msgs, parse(s.Stream, m))
		}
	}
	return msgs, nil
}

func parse(stream string, m redis.XMessage) Message {
	str := func(k string) string { v, _ := m.Values[k].(string); return v }
	attempt, _ := strconv.Atoi(str("attempt"))
	enqueued, _ := time.Parse(time.RFC3339Nano, str("enqueued_at"))
	return Message{
		ID: m.ID, Stream: stream,
		GenerationID: str("generation_id"), Attempt: attempt, Traceparent: str("traceparent"), EnqueuedAt: enqueued,
	}
}

// Ack acknowledges the message for the group and deletes it from the stream,
// so finished jobs don't accumulate and XLEN reflects the real backlog.
func (q *Queue) Ack(ctx context.Context, m Message) error {
	_, err := q.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.XAck(ctx, m.Stream, Group, m.ID)
		p.XDel(ctx, m.Stream, m.ID)
		return nil
	})
	if err != nil {
		return fmt.Errorf("ack %s %s: %w", m.Stream, m.ID, err)
	}
	return nil
}

// Touch resets the message's idle time (XCLAIM to ourselves with JUSTID), so
// XAUTOCLAIM elsewhere doesn't treat a long-running job as abandoned.
func (q *Queue) Touch(ctx context.Context, consumer string, m Message) error {
	err := q.rdb.XClaimJustID(ctx, &redis.XClaimArgs{
		Stream: m.Stream, Group: Group, Consumer: consumer, MinIdle: 0, Messages: []string{m.ID},
	}).Err()
	if err != nil && !errors.Is(err, redis.Nil) {
		return fmt.Errorf("xclaim %s %s: %w", m.Stream, m.ID, err)
	}
	return nil
}

// AutoClaim takes over messages that have been pending (delivered but not
// acked) for longer than minIdle, which means their worker died. It returns
// at most max messages.
func (q *Queue) AutoClaim(ctx context.Context, consumer, stream string, minIdle time.Duration, max int) ([]Message, error) {
	var out []Message
	start := "0-0"
	for len(out) < max {
		msgs, next, err := q.rdb.XAutoClaim(ctx, &redis.XAutoClaimArgs{
			Stream: stream, Group: Group, Consumer: consumer,
			MinIdle: minIdle, Start: start, Count: int64(max - len(out)),
		}).Result()
		if err != nil {
			return out, fmt.Errorf("xautoclaim %s: %w", stream, err)
		}
		for _, m := range msgs {
			out = append(out, parse(stream, m))
		}
		if next == "0-0" { // scanned the whole pending list
			break
		}
		start = next
	}
	return out, nil
}

// DeadLetter records a permanently failed job on the DLQ stream. Postgres
// already says "failed"; this stream is the list for an admin to inspect and
// replay (package dlq).
func (q *Queue) DeadLetter(ctx context.Context, generationID, reason, lastError string) error {
	err := q.rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: StreamDead,
		Values: map[string]any{
			"generation_id": generationID,
			"reason":        reason,
			"last_error":    lastError,
			"failed_at":     time.Now().UTC().Format(time.RFC3339Nano),
		},
	}).Err()
	if err != nil {
		return fmt.Errorf("xadd %s: %w", StreamDead, err)
	}
	return nil
}

// DeadLetterEntry is one entry on the DLQ stream.
type DeadLetterEntry struct {
	ID           string // stream entry ID
	GenerationID string
	Reason       string
	LastError    string
}

// DeadLetters returns up to count DLQ entries, oldest first. It only reads:
// entries stay until DeleteDeadLetter removes them.
func (q *Queue) DeadLetters(ctx context.Context, count int64) ([]DeadLetterEntry, error) {
	msgs, err := q.rdb.XRangeN(ctx, StreamDead, "-", "+", count).Result()
	if err != nil {
		return nil, fmt.Errorf("xrange %s: %w", StreamDead, err)
	}
	out := make([]DeadLetterEntry, 0, len(msgs))
	for _, m := range msgs {
		str := func(k string) string { v, _ := m.Values[k].(string); return v }
		out = append(out, DeadLetterEntry{
			ID: m.ID, GenerationID: str("generation_id"), Reason: str("reason"), LastError: str("last_error"),
		})
	}
	return out, nil
}

// DeleteDeadLetter removes one DLQ entry. Deleting one that's already gone is
// not an error.
func (q *Queue) DeleteDeadLetter(ctx context.Context, id string) error {
	if err := q.rdb.XDel(ctx, StreamDead, id).Err(); err != nil {
		return fmt.Errorf("xdel %s %s: %w", StreamDead, id, err)
	}
	return nil
}

// Len is the number of entries in a lane's stream (XLEN). Workers XDEL a
// message when they ack it, so this is the lane's backlog: waiting plus running.
func (q *Queue) Len(ctx context.Context, lane string) (int64, error) {
	n, err := q.rdb.XLen(ctx, StreamFor(lane)).Result()
	if err != nil {
		return 0, fmt.Errorf("xlen %s: %w", StreamFor(lane), err)
	}
	return n, nil
}

// DeadLetterCount is the number of entries on the DLQ stream.
func (q *Queue) DeadLetterCount(ctx context.Context) (int64, error) {
	n, err := q.rdb.XLen(ctx, StreamDead).Result()
	if err != nil {
		return 0, fmt.Errorf("xlen %s: %w", StreamDead, err)
	}
	return n, nil
}

// RunID returns the Redis server's run_id, which changes on every restart.
// The reconciler uses it to notice that Redis may have lost stream data.
func (q *Queue) RunID(ctx context.Context) (string, error) {
	info, err := q.rdb.Info(ctx, "server").Result()
	if err != nil {
		return "", fmt.Errorf("info server: %w", err)
	}
	for line := range strings.Lines(info) {
		if v, ok := strings.CutPrefix(line, "run_id:"); ok {
			return strings.TrimSpace(v), nil
		}
	}
	return "", errors.New("run_id not found in INFO server")
}
