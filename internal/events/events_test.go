package events

import (
	"context"
	"testing"
	"time"

	"github.com/hash1khn/genqueue/internal/testutil"
)

// Events published after Subscribe returns arrive in order, only on the job
// they were published for, and stop closes the channel.
func TestPublishSubscribe(t *testing.T) {
	rdb := testutil.Redis(t)
	ctx := context.Background()
	pub, sub := NewPublisher(rdb), NewSubscriber(rdb)

	ch, stop, err := sub.Subscribe(ctx, "job-a")
	if err != nil {
		t.Fatal(err)
	}
	defer stop()

	sent := []Event{Status("running", 1, ""), Progress(40), Done("succeeded", "")}
	for i, e := range sent {
		if i == 1 { // another job's event must not show up on job-a's channel
			if err := pub.Publish(ctx, "job-b", Progress(99)); err != nil {
				t.Fatal(err)
			}
		}
		if err := pub.Publish(ctx, "job-a", e); err != nil {
			t.Fatal(err)
		}
	}
	for _, want := range sent {
		select {
		case got := <-ch:
			if got != want {
				t.Fatalf("got %+v, want %+v", got, want)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for %+v", want)
		}
	}

	stop()
	select {
	case _, open := <-ch:
		if open {
			t.Error("received an event after stop")
		}
	case <-time.After(2 * time.Second):
		t.Error("channel still open 2s after stop")
	}
}
