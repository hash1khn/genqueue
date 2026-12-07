// Package worker runs jobs: it fetches messages from the lanes, claims each
// job in Postgres, runs it on a provider while heartbeating the lease, uploads
// the output and records the outcome. See docs/ARCHITECTURE.md §4.3.
package worker

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/hash1khn/genqueue/internal/events"
	"github.com/hash1khn/genqueue/internal/provider"
	"github.com/hash1khn/genqueue/internal/queue"
	"github.com/hash1khn/genqueue/internal/store"
)

// Config tunes one worker process.
type Config struct {
	ID                string        // consumer name in the group and lease_owner in Postgres
	Concurrency       int           // jobs run at the same time
	Block             time.Duration // how long one blocking read waits for a message
	LeaseTTL          time.Duration // heartbeats run every LeaseTTL/3
	AutoclaimInterval time.Duration
	AutoclaimMinIdle  time.Duration // pending this long = its worker is dead
	ShutdownGrace     time.Duration // how long running jobs get to finish on shutdown
}

// Uploader stores a job's output. *storage.Client implements it; tests use a fake.
type Uploader interface {
	Put(ctx context.Context, key, contentType string, body io.Reader) error
}

// Admission is the admission state a worker keeps up to date.
// *admission.Admission implements it.
type Admission interface {
	Release(ctx context.Context, tenantID string) error    // a job finished for good: free the tenant's slot
	RecordFinished(ctx context.Context, lane string) error // a message left the lane: feeds Retry-After
}

// Events publishes a job's live status for SSE. *events.Publisher implements it.
type Events interface {
	Publish(ctx context.Context, generationID string, e events.Event) error
}

// Deps are what a pool talks to.
type Deps struct {
	DB        *store.Store
	Queue     *queue.Queue
	Provider  provider.Provider
	Outputs   Uploader
	Admission Admission // optional: nil means no in-flight slots or throughput to update
	Events    Events    // optional: nil means no live events
	Log       *slog.Logger
}

// Pool is one worker process: two producers (the fetch loop and the autoclaim
// loop) feeding Concurrency job goroutines through one channel.
type Pool struct {
	cfg  Config
	db   *store.Store
	q    *queue.Queue
	prov provider.Provider
	out  Uploader
	adm  Admission // nil: nothing to update
	ev   Events    // nil: no events
	log  *slog.Logger

	// watches holds the cancel function of every job this process is handling,
	// by job ID, so a gen:cancel message can stop it. Usually one per ID; a
	// duplicate message can briefly add a second, hence the inner set.
	mu      sync.Mutex
	watches map[string]map[*watch]struct{}
}

type watch struct{ cancel context.CancelCauseFunc }

func New(cfg Config, d Deps) *Pool {
	return &Pool{
		cfg: cfg, db: d.DB, q: d.Queue, prov: d.Provider, out: d.Outputs, adm: d.Admission, ev: d.Events,
		log: d.Log.With("worker_id", cfg.ID), watches: map[string]map[*watch]struct{}{},
	}
}

// watchCancel registers cancel to be called if a gen:cancel message names id.
// Call the returned function when the job is done.
func (p *Pool) watchCancel(id string, cancel context.CancelCauseFunc) (unwatch func()) {
	w := &watch{cancel: cancel}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.watches[id] == nil {
		p.watches[id] = map[*watch]struct{}{}
	}
	p.watches[id][w] = struct{}{}
	return func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		delete(p.watches[id], w)
		if len(p.watches[id]) == 0 {
			delete(p.watches, id)
		}
	}
}

// cancelLoop stops jobs named on gen:cancel. Most IDs belong to jobs running
// on other workers; those aren't in watches and are ignored.
func (p *Pool) cancelLoop(ids <-chan string) {
	for id := range ids {
		p.mu.Lock()
		for w := range p.watches[id] {
			w.cancel(errCancelRequested)
		}
		found := len(p.watches[id]) > 0
		p.mu.Unlock()
		if found {
			p.log.Info("cancel signal received", "generation_id", id)
		}
	}
}

// Run processes jobs until ctx is cancelled, then shuts down gracefully: it
// stops fetching at once, gives running jobs ShutdownGrace to finish, and then
// cancels them. A cancelled job's lease expires and another worker reruns it.
func (p *Pool) Run(ctx context.Context) error {
	// Jobs get their own context, detached from ctx, so a shutdown signal stops
	// fetching immediately without killing jobs that are about to finish.
	jobCtx, cancelJobs := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelJobs()

	// Subscribe before taking any job, and keep listening (on jobCtx) through
	// the shutdown grace period: a job being drained can still be cancelled.
	cancels, err := p.q.SubscribeCancels(jobCtx)
	if err != nil {
		return err
	}
	go p.cancelLoop(cancels)

	// Unbuffered: a producer can only hand over a message when a job goroutine
	// is free, so this process never sits on messages it can't start yet.
	msgs := make(chan queue.Message)

	var producers sync.WaitGroup
	producers.Go(func() { p.fetchLoop(ctx, msgs) })
	producers.Go(func() { p.autoclaimLoop(ctx, msgs) })
	go func() {
		producers.Wait()
		close(msgs) // ends the job goroutines' range loops once they finish
	}()

	var workers sync.WaitGroup
	for range p.cfg.Concurrency {
		workers.Go(func() {
			for m := range msgs {
				if ctx.Err() != nil {
					continue // shutting down: don't start anything new; the message stays pending
				}
				p.handle(jobCtx, m)
			}
		})
	}
	done := make(chan struct{})
	go func() {
		workers.Wait()
		close(done)
	}()

	p.log.Info("worker started", "concurrency", p.cfg.Concurrency)
	<-ctx.Done()
	p.log.Info("shutting down: waiting for running jobs", "grace", p.cfg.ShutdownGrace.String())

	select {
	case <-done:
	case <-time.After(p.cfg.ShutdownGrace):
		p.log.Warn("grace period over: cancelling running jobs")
		cancelJobs()
		<-done
	}
	p.log.Info("worker stopped")
	return nil
}

// laneOrder implements the weighted round-robin (ADR-0004): of every 5 fetches,
// 4 try the high lane first and 1 tries the low lane first.
func laneOrder(n int) (first, second string) {
	if n%5 == 4 {
		return queue.StreamLow, queue.StreamHigh
	}
	return queue.StreamHigh, queue.StreamLow
}

func (p *Pool) fetchLoop(ctx context.Context, out chan<- queue.Message) {
	for n := 0; ctx.Err() == nil; n++ {
		msgs, err := p.fetch(ctx, n)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			p.log.Error("fetch failed", "err", err)
			sleep(ctx, time.Second) // don't spin while Redis is down
			continue
		}
		for _, m := range msgs {
			select {
			case out <- m:
			case <-ctx.Done():
				return // m stays pending; XAUTOCLAIM elsewhere picks it up
			}
		}
	}
}

// fetch tries the preferred lane, then the other, without blocking; if both
// are empty it blocks on both at once. Blocking on one lane only would make
// the other lane's messages wait up to Block whenever the first is empty.
func (p *Pool) fetch(ctx context.Context, n int) ([]queue.Message, error) {
	first, second := laneOrder(n)
	for _, s := range []string{first, second} {
		msgs, err := p.q.ReadNow(ctx, p.cfg.ID, s)
		if err != nil || len(msgs) > 0 {
			return msgs, err
		}
	}
	return p.q.ReadBlocking(ctx, p.cfg.ID, p.cfg.Block, queue.StreamHigh, queue.StreamLow)
}

// autoclaimLoop periodically takes over messages whose worker died. Live
// workers reset their messages' idle time on every heartbeat, so anything idle
// longer than AutoclaimMinIdle belongs to a dead worker. The claim table then
// decides what each one means.
func (p *Pool) autoclaimLoop(ctx context.Context, out chan<- queue.Message) {
	t := time.NewTicker(p.cfg.AutoclaimInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		for _, s := range []string{queue.StreamHigh, queue.StreamLow} {
			msgs, err := p.q.AutoClaim(ctx, p.cfg.ID, s, p.cfg.AutoclaimMinIdle, p.cfg.Concurrency)
			if err != nil {
				if ctx.Err() == nil {
					p.log.Error("autoclaim failed", "stream", s, "err", err)
				}
				continue
			}
			for _, m := range msgs {
				p.log.Info("took over abandoned message", "stream", s, "msg_id", m.ID, "generation_id", m.GenerationID)
				select {
				case out <- m:
				case <-ctx.Done():
					return
				}
			}
		}
	}
}

// sleep waits for d or until ctx is cancelled, whichever comes first.
func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
	}
}
