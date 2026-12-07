package queue

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"
)

// CancelChannel is the Pub/Sub channel that tells workers to stop a job.
//
// Pub/Sub is fire-and-forget: a worker that is disconnected when the message
// is published never sees it. That's acceptable because it is only the fast
// path. The job's cancel_requested flag in Postgres is the durable record,
// and the worker's heartbeat checks it every LeaseTTL/3.
const CancelChannel = "gen:cancel"

// PublishCancel asks whichever worker is running the job to stop it.
func (q *Queue) PublishCancel(ctx context.Context, generationID string) error {
	if err := q.rdb.Publish(ctx, CancelChannel, generationID).Err(); err != nil {
		return fmt.Errorf("publish %s: %w", CancelChannel, err)
	}
	return nil
}

// SubscribeCancels subscribes to CancelChannel and returns the IDs of jobs to
// cancel. It returns once Redis has confirmed the subscription, so nothing
// published after that is missed (while connected). The channel closes when
// ctx ends. go-redis reconnects by itself after a dropped connection.
func (q *Queue) SubscribeCancels(ctx context.Context) (<-chan string, error) {
	ps := q.rdb.Subscribe(ctx, CancelChannel)
	if _, err := ps.Receive(ctx); err != nil { // the subscribe confirmation
		ps.Close()
		return nil, fmt.Errorf("subscribe %s: %w", CancelChannel, err)
	}

	out := make(chan string)
	go func() {
		defer close(out)
		defer ps.Close()
		msgs := ps.Channel()
		for {
			var m *redis.Message
			select {
			case <-ctx.Done():
				return
			case msg, ok := <-msgs:
				if !ok {
					return
				}
				m = msg
			}
			select {
			case out <- m.Payload:
			case <-ctx.Done():
				return
			}
		}
	}()
	return out, nil
}
