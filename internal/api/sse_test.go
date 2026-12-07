package api

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/hash1khn/genqueue/internal/events"
	"github.com/hash1khn/genqueue/internal/store"
)

// fakeHub is an in-memory Pub/Sub: like Redis, an event reaches only the
// subscribers present when it is published.
type fakeHub struct {
	mu   sync.Mutex
	subs map[string]map[chan events.Event]struct{}
}

func newFakeHub() *fakeHub { return &fakeHub{subs: map[string]map[chan events.Event]struct{}{}} }

func (h *fakeHub) Subscribe(_ context.Context, id string) (<-chan events.Event, func(), error) {
	ch := make(chan events.Event, 16)
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.subs[id] == nil {
		h.subs[id] = map[chan events.Event]struct{}{}
	}
	h.subs[id][ch] = struct{}{}
	var once sync.Once
	return ch, func() {
		once.Do(func() {
			h.mu.Lock()
			defer h.mu.Unlock()
			delete(h.subs[id], ch)
			close(ch)
		})
	}, nil
}

func (h *fakeHub) publish(id string, e events.Event) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for ch := range h.subs[id] {
		ch <- e
	}
}

type frame struct {
	event string // "" for a comment line such as ": ping"
	data  string
}

// sseServer runs the real router over a real HTTP connection, because a
// stream has to be read while it is still open, which a ResponseRecorder can't do.
func sseServer(t *testing.T, opts ...func(*Deps)) (*httptest.Server, *fakeStore, *fakeHub) {
	t.Helper()
	hub := newFakeHub()
	router, fs := testServer(t, append([]func(*Deps){func(d *Deps) { d.Subscriber = hub }}, opts...)...)
	srv := httptest.NewServer(router)
	t.Cleanup(srv.Close)
	return srv, fs, hub
}

// newJobIn creates a job through the API and sets its status.
func newJobIn(t *testing.T, srv *httptest.Server, fs *fakeStore, status string) string {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/generations", strings.NewReader(validBody))
	req.Header.Set("Authorization", "Bearer pro-key")
	req.Header.Set("Idempotency-Key", uuid.NewString())
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var created createResponse
	if err := json.NewDecoder(resp.Body).Decode(&created); err != nil {
		t.Fatal(err)
	}
	fs.setStatus(created.ID, status)
	return created.ID
}

// openStream starts GET .../events. The 3s client timeout covers reading the
// body too, so a stream that never ends fails the test instead of hanging it.
func openStream(t *testing.T, srv *httptest.Server, id, apiKey string) *http.Response {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/v1/generations/"+id+"/events", nil)
	req.Header.Set("Authorization", "Bearer "+apiKey)
	resp, err := (&http.Client{Timeout: 3 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

// readFrames reads frames until the server ends the stream, or until stop
// returns true for a frame.
func readFrames(t *testing.T, body io.Reader, stop func(frame) bool) []frame {
	t.Helper()
	var out []frame
	var cur frame
	sc := bufio.NewScanner(body)
	for sc.Scan() {
		line := sc.Text()
		switch {
		case line == "": // a blank line ends a frame
			out = append(out, cur)
			if stop != nil && stop(cur) {
				return out
			}
			cur = frame{}
		case strings.HasPrefix(line, ":"):
			cur.data = strings.TrimSpace(strings.TrimPrefix(line, ":"))
		case strings.HasPrefix(line, "event: "):
			cur.event = strings.TrimPrefix(line, "event: ")
		case strings.HasPrefix(line, "data: "):
			cur.data = strings.TrimPrefix(line, "data: ")
		}
	}
	if err := sc.Err(); err != nil {
		t.Fatalf("stream did not end (got %+v): %v", out, err)
	}
	return out
}

func eventNames(fs []frame) []string {
	var names []string
	for _, f := range fs {
		names = append(names, f.event)
	}
	return names
}

func TestStreamFollowsAJobToTheEnd(t *testing.T) {
	srv, fs, hub := sseServer(t)
	id := newJobIn(t, srv, fs, store.StatusRunning)

	resp := openStream(t, srv, id, "pro-key")
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("status %d, content type %q", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	// The headers arrive after the handler subscribed, so these are delivered.
	hub.publish(id, events.Progress(40))
	hub.publish(id, events.Done(store.StatusSucceeded, ""))

	frames := readFrames(t, resp.Body, nil)
	if got := strings.Join(eventNames(frames), ","); got != "snapshot,progress,done" {
		t.Fatalf("events = %s, want snapshot,progress,done", got)
	}
	var snap generationResponse
	if err := json.Unmarshal([]byte(frames[0].data), &snap); err != nil || snap.ID != id || snap.Status != store.StatusRunning {
		t.Errorf("snapshot = %s (%v)", frames[0].data, err)
	}
	if frames[1].data != `{"type":"progress","pct":40}` {
		t.Errorf("progress data = %s", frames[1].data)
	}
}

// A finished job gets its snapshot and done at once; nothing is waited for.
func TestStreamOfAFinishedJobEndsAtOnce(t *testing.T) {
	srv, fs, _ := sseServer(t)
	id := newJobIn(t, srv, fs, store.StatusFailed)

	frames := readFrames(t, openStream(t, srv, id, "pro-key").Body, nil)
	if got := strings.Join(eventNames(frames), ","); got != "snapshot,done" {
		t.Fatalf("events = %s, want snapshot,done", got)
	}
	if !strings.Contains(frames[1].data, `"status":"failed"`) {
		t.Errorf("done data = %s", frames[1].data)
	}
}

// The job finishes just after the handler reads its row. The handler must
// already be subscribed then, or the done event goes to nobody and the stream
// never ends. Reading before subscribing makes this test time out.
func TestStreamSubscribesBeforeReading(t *testing.T) {
	srv, fs, hub := sseServer(t)
	id := newJobIn(t, srv, fs, store.StatusRunning)
	fs.afterRead = func(id string) {
		fs.setStatus(id, store.StatusSucceeded)
		hub.publish(id, events.Done(store.StatusSucceeded, ""))
	}

	frames := readFrames(t, openStream(t, srv, id, "pro-key").Body, nil)
	if got := strings.Join(eventNames(frames), ","); got != "snapshot,done" {
		t.Fatalf("events = %s, want snapshot,done", got)
	}
}

func TestStreamSendsKeepAlivePings(t *testing.T) {
	srv, fs, _ := sseServer(t, func(d *Deps) { d.SSEKeepAlive = 20 * time.Millisecond })
	id := newJobIn(t, srv, fs, store.StatusQueued)

	resp := openStream(t, srv, id, "pro-key")
	frames := readFrames(t, resp.Body, func(f frame) bool { return f.data == "ping" })
	if last := frames[len(frames)-1]; last.event != "" || last.data != "ping" {
		t.Errorf("frames = %+v, want a ping comment", frames)
	}
}

func TestStreamEndsOnShutdown(t *testing.T) {
	shutdown := make(chan struct{})
	srv, fs, _ := sseServer(t, func(d *Deps) { d.Shutdown = shutdown })
	id := newJobIn(t, srv, fs, store.StatusRunning)

	resp := openStream(t, srv, id, "pro-key")
	close(shutdown)
	if got := eventNames(readFrames(t, resp.Body, nil)); len(got) != 1 || got[0] != "snapshot" {
		t.Errorf("events = %v, want just the snapshot before the stream ends", got)
	}
}

func TestStreamNotFound(t *testing.T) {
	srv, fs, _ := sseServer(t)
	id := newJobIn(t, srv, fs, store.StatusQueued)

	for name, tc := range map[string]struct{ id, key string }{
		"unknown job":      {uuid.NewString(), "pro-key"},
		"another tenant's": {id, "free-key"},
		"not a uuid":       {"nope", "pro-key"},
	} {
		t.Run(name, func(t *testing.T) {
			if resp := openStream(t, srv, tc.id, tc.key); resp.StatusCode != http.StatusNotFound {
				t.Errorf("status = %d, want 404", resp.StatusCode)
			}
		})
	}
}
