// Package events carries a job's live status over Redis Pub/Sub, on one
// channel per job (gen:events:{id}). Workers, the API and the reconciler
// publish; the API's SSE endpoint subscribes and forwards to the client.
//
// Pub/Sub is fire-and-forget: a subscriber that isn't connected when an event
// is published never sees it, and nothing is stored. That's acceptable because
// Postgres has the real state. The SSE handler reads the job's row first and
// only then follows events, so a client never depends on an event it missed.
package events

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/redis/go-redis/v9"
)

// Event types, also used as the SSE "event:" field.
const (
	TypeStatus   = "status"   // the job moved to a non-terminal status (running, retry_scheduled, queued)
	TypeProgress = "progress" // the provider reported progress
	TypeDone     = "done"     // the job reached succeeded, failed or cancelled; nothing follows
)

// Event is one message on a job's channel, sent as JSON.
type Event struct {
	Type    string `json:"type"`
	Status  string `json:"status,omitempty"`  // status and done events
	Attempt int    `json:"attempt,omitempty"` // status "running": which attempt started
	Pct     int    `json:"pct,omitempty"`     // progress events, 1–100
	Error   string `json:"error,omitempty"`   // why the job is retrying or failed
}

// Status, Progress and Done build the three kinds of event.
func Status(status string, attempt int, errMsg string) Event {
	return Event{Type: TypeStatus, Status: status, Attempt: attempt, Error: errMsg}
}

func Progress(pct int) Event { return Event{Type: TypeProgress, Pct: pct} }

func Done(status, errMsg string) Event { return Event{Type: TypeDone, Status: status, Error: errMsg} }

// Channel is the Pub/Sub channel for one job's events.
func Channel(generationID string) string { return "gen:events:" + generationID }

// Publisher publishes job events.
type Publisher struct{ rdb *redis.Client }

func NewPublisher(rdb *redis.Client) *Publisher { return &Publisher{rdb: rdb} }

// Publish sends e on the job's channel. A job nobody is watching costs one
// PUBLISH that reaches zero subscribers.
func (p *Publisher) Publish(ctx context.Context, generationID string, e Event) error {
	b, err := json.Marshal(e)
	if err != nil {
		return err
	}
	if err := p.rdb.Publish(ctx, Channel(generationID), b).Err(); err != nil {
		return fmt.Errorf("publish %s: %w", Channel(generationID), err)
	}
	return nil
}
