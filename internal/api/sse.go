package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/hash1khn/genqueue/internal/events"
	"github.com/hash1khn/genqueue/internal/store"
)

// defaultKeepAlive is how often an idle stream gets a ": ping" comment. Proxies
// and load balancers close connections that stay silent for too long (often 60s).
const defaultKeepAlive = 15 * time.Second

// EventSubscriber follows a job's live events. *events.Subscriber implements it.
type EventSubscriber interface {
	Subscribe(ctx context.Context, generationID string) (_ <-chan events.Event, stop func(), _ error)
}

// stream handles GET /v1/generations/{id}/events with Server-Sent Events: a
// response that stays open while the server writes "event:/data:" frames.
//
//	event: snapshot   the job as GET returns it, sent first
//	event: status     it moved to running, retry_scheduled or queued
//	event: progress   the provider reported progress
//	event: done       it reached succeeded, failed or cancelled; the stream ends
//
// The events come from Redis Pub/Sub, so a worker on any machine reaches a
// client connected to any API instance. See docs/ARCHITECTURE.md §4.5.
func (h *generations) stream(w http.ResponseWriter, r *http.Request) {
	tenant := tenantFrom(r)
	id := chi.URLParam(r, "id")
	if _, err := uuid.Parse(id); err != nil {
		writeError(w, http.StatusNotFound, codeNotFound, "generation not found")
		return
	}
	ctx := r.Context()

	// Subscribe first, then read the row. The other way round loses events:
	// a job that finishes between the read and the subscribe publishes its
	// done to nobody, and the client waits forever. In this order an event can
	// at worst arrive twice (published after we subscribed, and already in the
	// row we read), which is harmless (TestStreamSubscribesBeforeReading).
	evs, stop, err := h.subscriber.Subscribe(ctx, id)
	if err != nil {
		h.log.WarnContext(ctx, "subscribe to job events", "generation_id", id, "err", err)
		writeError(w, http.StatusServiceUnavailable, codeUnavailable,
			"live events are unavailable right now; poll GET "+generationsPathPrefix+id)
		return
	}
	defer stop()

	g, err := h.store.GetGeneration(ctx, tenant.ID, id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, codeNotFound, "generation not found")
		return
	}
	if err != nil {
		internalError(w, r, h.log, err)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no") // tells nginx-style proxies not to buffer the stream
	w.WriteHeader(http.StatusOK)

	// net/http buffers what a handler writes. Flush pushes each frame to the
	// client now. ResponseController finds the Flush method even through the
	// logging middleware's wrapper, which plain w.(http.Flusher) might not.
	rc := http.NewResponseController(w)
	send := func(event string, v any) error {
		data, err := json.Marshal(v)
		if err != nil {
			return err
		}
		if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, data); err != nil {
			return err // the client has gone
		}
		return rc.Flush()
	}

	if send("snapshot", h.view(ctx, g)) != nil {
		return
	}
	if isTerminal(g.Status) { // nothing more will happen to it
		send(events.TypeDone, events.Done(g.Status, deref(g.LastError))) //nolint:errcheck // closing anyway
		return
	}

	ping := time.NewTicker(h.keepAlive)
	defer ping.Stop()
	for {
		select {
		case <-ctx.Done(): // the client disconnected
			return
		case <-h.shutdown: // the server is stopping; the client reconnects elsewhere
			return
		case <-ping.C:
			// A line starting with ":" is a comment: clients ignore it, but it
			// keeps the connection from looking idle.
			if _, err := fmt.Fprint(w, ": ping\n\n"); err != nil || rc.Flush() != nil {
				return
			}
		case e, ok := <-evs:
			if !ok { // the Redis subscription dropped; EventSource clients reconnect by themselves
				return
			}
			if send(e.Type, e) != nil || e.Type == events.TypeDone {
				return
			}
		}
	}
}

func isTerminal(status string) bool {
	return status == store.StatusSucceeded || status == store.StatusFailed || status == store.StatusCancelled
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
