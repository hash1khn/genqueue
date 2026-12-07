package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/hash1khn/genqueue/internal/events"
	"github.com/hash1khn/genqueue/internal/provider"
	"github.com/hash1khn/genqueue/internal/store"
)

// eventLog records every job event published while the test runs. It
// subscribes to the pattern gen:events:* before any job exists, so it can't
// miss a job's first event the way subscribing after the submit could.
type eventLog struct {
	mu   sync.Mutex
	byID map[string][]events.Event
}

func watchEvents(t *testing.T, rdb *redis.Client) *eventLog {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	ps := rdb.PSubscribe(ctx, events.Channel("*"))
	if _, err := ps.Receive(ctx); err != nil { // wait for the subscription to be confirmed
		t.Fatal(err)
	}
	l := &eventLog{byID: map[string][]events.Event{}}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for m := range ps.Channel() {
			var e events.Event
			if err := json.Unmarshal([]byte(m.Payload), &e); err != nil {
				t.Errorf("bad event on %s: %q", m.Channel, m.Payload) // not t.Fatal: this isn't the test's goroutine
				continue
			}
			id := strings.TrimPrefix(m.Channel, events.Channel(""))
			l.mu.Lock()
			l.byID[id] = append(l.byID[id], e)
			l.mu.Unlock()
		}
	}()
	t.Cleanup(func() { cancel(); ps.Close(); <-done })
	return l
}

func (l *eventLog) of(id string) []events.Event {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]events.Event(nil), l.byID[id]...)
}

// waitDone waits for the job's done event, which is published after its
// outcome is committed, so it can trail the status the test saw in Postgres.
func (l *eventLog) waitDone(t *testing.T, id string) []events.Event {
	t.Helper()
	var got []events.Event
	waitFor(t, 2*time.Second, "done event", func() bool {
		got = l.of(id)
		return len(got) > 0 && got[len(got)-1].Type == events.TypeDone
	})
	return got
}

// A job that fails once and then succeeds announces each step, in order:
// running, retry_scheduled (with the error), running again, its progress, done.
func TestEventsFollowTheJob(t *testing.T) {
	e := newEnv(t)
	evs := watchEvents(t, e.rdb)
	e.startRelay(t)
	prov := &fakeProvider{progress: []int{50}, fn: func(_ context.Context, _ provider.Request, call int) (provider.Result, error) {
		if call == 1 {
			return provider.Result{}, fmt.Errorf("GPU out of memory: %w", provider.ErrTransient)
		}
		return provider.Result{Data: bytes.NewReader([]byte("img")), ContentType: "image/png", GPUTime: time.Millisecond}, nil
	}}
	e.startPool(t, fastConfig("w1"), prov, &memUploader{})

	id := e.submit(t, "mock-image-fast", "events")
	e.waitStatus(t, id, store.StatusSucceeded, 6*time.Second) // backoff for attempt 1 is up to 2s

	want := []events.Event{
		events.Status(store.StatusRunning, 1, ""),
		events.Progress(50),
		events.Status(store.StatusRetryScheduled, 1, "GPU out of memory: transient"),
		events.Status(store.StatusRunning, 2, ""),
		events.Progress(50),
		events.Done(store.StatusSucceeded, ""),
	}
	if got := evs.waitDone(t, id); !reflect.DeepEqual(got, want) {
		t.Errorf("events:\n got %+v\nwant %+v", got, want)
	}
}

// A permanent failure ends with a done event that carries the error.
func TestFailedJobPublishesDone(t *testing.T) {
	e := newEnv(t)
	evs := watchEvents(t, e.rdb)
	prov := &fakeProvider{fn: func(context.Context, provider.Request, int) (provider.Result, error) {
		return provider.Result{}, fmt.Errorf("content policy: %w", provider.ErrPermanent)
	}}
	e.startPool(t, fastConfig("w1"), prov, &memUploader{})

	id := e.submit(t, "mock-image-fast", "events-failed")
	got := evs.waitDone(t, id)
	if last := got[len(got)-1]; last != events.Done(store.StatusFailed, "content policy: permanent") {
		t.Errorf("last event = %+v", last)
	}
}
