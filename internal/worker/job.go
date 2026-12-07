package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/hash1khn/genqueue/internal/events"
	"github.com/hash1khn/genqueue/internal/models"
	"github.com/hash1khn/genqueue/internal/provider"
	"github.com/hash1khn/genqueue/internal/queue"
	"github.com/hash1khn/genqueue/internal/store"
	"github.com/hash1khn/genqueue/internal/telemetry"
)

// Causes attached to a job's context when the heartbeat stops it, so the
// outcome code can tell "lease lost" from "cancel requested" from a timeout.
var (
	errLeaseLost       = errors.New("lease lost")
	errCancelRequested = errors.New("cancel requested")
)

// handle processes one message: claim, then act on the decision.
func (p *Pool) handle(ctx context.Context, m queue.Message) {
	log := p.log.With("generation_id", m.GenerationID, "stream", m.Stream, "msg_id", m.ID)

	if uuid.Validate(m.GenerationID) != nil { // garbage on the stream: drop it rather than retry forever
		log.Warn("dropping malformed message")
		p.ack(ctx, log, m)
		return
	}

	// Continue the trace the relay put on the message. Every span below, and
	// the traceparent of a retry this attempt schedules, joins it.
	ctx = telemetry.WithTraceparent(ctx, m.Traceparent)
	if !m.EnqueuedAt.IsZero() {
		_, wait := telemetry.Tracer().Start(ctx, "queue.wait", trace.WithTimestamp(m.EnqueuedAt))
		wait.End()
	}
	ctx, span := telemetry.Tracer().Start(ctx, "job.handle", trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(attribute.String("generation_id", m.GenerationID), attribute.String("worker_id", p.cfg.ID)))
	defer span.End()
	if sc := span.SpanContext(); sc.IsValid() {
		log = log.With("trace_id", sc.TraceID().String())
	}

	// The job's context exists, and is watched for gen:cancel, before the
	// claim. Registering after the claim would leave a gap: a DELETE landing
	// between our claim's commit and the registration would publish a signal
	// nobody is listening for, and only the heartbeat would catch it.
	// jobCtx is cancelled by that signal or by the heartbeat, with a cause.
	jobCtx, cancelJob := context.WithCancelCause(ctx)
	defer cancelJob(nil)
	defer p.watchCancel(m.GenerationID, cancelJob)()

	claimCtx, claimSpan := telemetry.Tracer().Start(ctx, "store.claim")
	action, job, err := p.db.Claim(claimCtx, m.GenerationID, p.cfg.ID, p.cfg.LeaseTTL)
	claimSpan.SetAttributes(attribute.String("action", action.String()))
	telemetry.EndSpan(claimSpan, err)
	span.SetAttributes(attribute.String("claim", action.String()))
	if err != nil {
		// Not acked: the message stays pending and XAUTOCLAIM retries it later.
		log.Error("claim failed", "err", err)
		return
	}
	if job.LostGPUMs > 0 { // this claim closed a dead worker's attempt: its GPU time was wasted
		telemetry.GPUSeconds.WithLabelValues(job.Model, telemetry.TierOfLane(job.Lane), store.OutcomeLeaseLost).
			Add(float64(job.LostGPUMs) / 1000)
		telemetry.LeaseLost.WithLabelValues(job.Model).Inc()
	}

	switch action {
	case store.ClaimRun:
		p.run(ctx, jobCtx, cancelJob, log, m, job)
	case store.ClaimBusy:
		// Another worker holds a live lease. Leave the message pending: XACK is
		// per group, so the lease holder acks it when it finishes.
		log.Debug("job is running elsewhere; leaving message pending")
	case store.ClaimStale:
		log.Debug("stale or duplicate message")
		p.ack(ctx, log, m)
	case store.ClaimFailed:
		const lastError = "attempts exhausted (lease lost)"
		log.Warn("dead worker's job has no attempts left: failed")
		p.deadLetter(ctx, log, m.GenerationID, store.OutcomeLeaseLost, lastError)
		telemetry.DLQ.WithLabelValues(job.Model, store.OutcomeLeaseLost).Inc()
		p.ack(ctx, log, m)
		p.release(ctx, log, job.TenantID)
		p.publish(ctx, log, m.GenerationID, events.Done(store.StatusFailed, lastError))
	case store.ClaimCancelled:
		log.Info("dead worker's job was cancel-requested: cancelled")
		p.ack(ctx, log, m)
		p.release(ctx, log, job.TenantID)
		p.publish(ctx, log, m.GenerationID, events.Done(store.StatusCancelled, ""))
	}
}

// publish sends a live event for SSE. Events are best effort: a client
// that misses one still gets the real state from Postgres, so a failure is
// only logged.
func (p *Pool) publish(ctx context.Context, log *slog.Logger, id string, e events.Event) {
	if p.ev == nil {
		return
	}
	if err := p.ev.Publish(ctx, id, e); err != nil {
		log.Debug("publish event", "type", e.Type, "err", err)
	}
}

// outcomeEvent is the event announcing a recorded outcome: done for a
// terminal status, a status event for a scheduled retry.
func outcomeEvent(o store.Outcome) events.Event {
	if o.Status == store.StatusRetryScheduled {
		return events.Status(o.Status, o.Attempt, o.Error)
	}
	return events.Done(o.Status, o.Error)
}

// release frees the tenant's in-flight slot. Call it only from the code that
// moved the job to succeeded, failed or cancelled: that transition happens
// once (it's fenced, or under FOR UPDATE), so the slot is released once.
// If it fails (or we crash first) the counter stays one too high until the
// reconciler's next resync.
func (p *Pool) release(ctx context.Context, log *slog.Logger, tenantID string) {
	if p.adm == nil {
		return
	}
	if err := p.adm.Release(ctx, tenantID); err != nil {
		log.Warn("release in-flight slot; the reconciler will resync it", "err", err)
	}
}

func (p *Pool) recordFinished(ctx context.Context, log *slog.Logger, lane string) {
	if p.adm == nil {
		return
	}
	if err := p.adm.RecordFinished(ctx, lane); err != nil {
		log.Debug("record throughput", "err", err) // only feeds an estimate
	}
}

// run executes a claimed job and records its outcome. jobCtx is the job's own
// context (see handle); ctx outlives it and is used to record the outcome.
func (p *Pool) run(ctx, jobCtx context.Context, cancelJob context.CancelCauseFunc, log *slog.Logger, m queue.Message, job store.ClaimedJob) {
	log = log.With("attempt", job.Attempt, "model", job.Model)
	log.Info("job started")
	p.publish(ctx, log, job.ID, events.Status(store.StatusRunning, job.Attempt, ""))
	began := time.Now()
	telemetry.WorkersBusy.Inc()
	defer telemetry.WorkersBusy.Dec()
	if job.Waited > 0 {
		telemetry.JobWait.WithLabelValues(job.Lane).Observe(job.Waited.Seconds())
	}

	timeout := time.Minute
	if model, ok := models.Lookup(job.Model); ok {
		timeout = model.Timeout
	}

	// runCtx adds the model's timeout on top of jobCtx.
	hbDone := make(chan struct{})
	go func() {
		defer close(hbDone)
		p.heartbeat(jobCtx, log, m, job.ID, cancelJob)
	}()
	runCtx, cancelRun := context.WithTimeout(jobCtx, timeout)

	var params map[string]any
	_ = json.Unmarshal(job.Params, &params) // validated by the API; a bad value just means defaults

	start := time.Now()
	genCtx, genSpan := telemetry.Tracer().Start(runCtx, "provider.generate", trace.WithAttributes(
		attribute.String("model", job.Model), attribute.Int("attempt", job.Attempt)))
	res, err := p.prov.Generate(genCtx, provider.Request{
		GenerationID: job.ID, Model: job.Model, Prompt: job.Prompt, Params: params,
	}, func(pct int) { p.publish(ctx, log, job.ID, events.Progress(pct)) })
	telemetry.EndSpan(genSpan, err)
	gpu := time.Since(start)

	var outputKey string
	if err == nil {
		gpu = res.GPUTime
		// Deterministic key: if this job ever runs twice, the second upload
		// overwrites the first instead of leaving a duplicate.
		outputKey = "outputs/" + job.ID + extension(res.ContentType)
		upCtx, upSpan := telemetry.Tracer().Start(runCtx, "storage.put", trace.WithAttributes(attribute.String("key", outputKey)))
		upErr := p.out.Put(upCtx, outputKey, res.ContentType, res.Data)
		telemetry.EndSpan(upSpan, upErr)
		if upErr != nil {
			err = fmt.Errorf("upload output: %w: %w", upErr, provider.ErrTransient)
		}
	}

	// Read what happened before tearing the contexts down.
	cause := context.Cause(jobCtx)
	timedOut := errors.Is(runCtx.Err(), context.DeadlineExceeded) && jobCtx.Err() == nil
	cancelRun()
	cancelJob(nil)
	<-hbDone // the heartbeat must stop before we write the outcome

	if ctx.Err() != nil {
		// The shutdown grace period ran out. Write nothing: the lease expires and
		// another worker reclaims the job, recording this attempt as lease_lost.
		log.Warn("job interrupted by shutdown; another worker will rerun it")
		return
	}

	o := store.Outcome{GenerationID: job.ID, WorkerID: p.cfg.ID, Attempt: job.Attempt, GPUMs: gpu.Milliseconds()}

	if errors.Is(cause, errLeaseLost) {
		// Another worker owns the job now. Don't ack, don't touch the job; just
		// record our measured GPU time on our attempt.
		lost, err := p.db.RecordLeaseLost(ctx, o)
		if err != nil {
			log.Error("record lease lost", "err", err)
		}
		observeLeaseLost(job, lost, time.Since(began))
		log.Warn("lease lost mid-job; result discarded")
		return
	}

	switch {
	case err == nil:
		o.Status, o.Outcome, o.OutputKey = store.StatusSucceeded, store.OutcomeSucceeded, outputKey
	case errors.Is(cause, errCancelRequested):
		o.Status, o.Outcome, o.Error = store.StatusCancelled, store.OutcomeCancelled, "cancelled by request"
	case timedOut:
		retryOrFail(&o, job, store.OutcomeTimeout, fmt.Sprintf("timed out after %s", timeout))
	case errors.Is(err, provider.ErrPermanent):
		o.Status, o.Outcome, o.Error = store.StatusFailed, store.OutcomePermanentError, err.Error()
	default: // transient, or unclassified: assume a retry might help
		retryOrFail(&o, job, store.OutcomeTransientError, err.Error())
	}

	// A retry's outbox row carries this attempt's trace, so the next attempt
	// shows up in the same trace, under this one.
	o.Traceparent = telemetry.Traceparent(ctx)
	trace.SpanFromContext(ctx).SetAttributes(
		attribute.Int("attempt", job.Attempt), attribute.String("status", o.Status), attribute.String("outcome", o.Outcome))
	finCtx, finSpan := telemetry.Tracer().Start(ctx, "store.finish")
	err = p.db.Finish(finCtx, o)
	telemetry.EndSpan(finSpan, err)
	if err != nil {
		var lost *store.LeaseLostError
		if errors.As(err, &lost) {
			observeLeaseLost(job, lost.LostAttempt, time.Since(began))
			log.Warn("lease lost before the result was saved; result discarded (fenced)")
			return
		}
		// Not acked: our lease expires, and the job is reclaimed and rerun.
		log.Error("record outcome failed", "err", err)
		return
	}

	// Postgres first, then Redis. If we crash in between, the message is
	// redelivered and the claim sees a finished job: stale, acked, done.
	if o.Status == store.StatusFailed {
		p.deadLetter(ctx, log, job.ID, o.Outcome, o.Error)
	}
	p.ack(ctx, log, m)
	p.recordFinished(ctx, log, job.Lane)
	if o.Status != store.StatusRetryScheduled { // a job waiting for its retry is still in flight
		p.release(ctx, log, job.TenantID)
	}
	p.publish(ctx, log, job.ID, outcomeEvent(o))

	observeAttempt(job, o.Outcome, gpu, time.Since(began))
	switch o.Status {
	case store.StatusRetryScheduled:
		telemetry.Retries.WithLabelValues(job.Model, o.Outcome).Inc()
	case store.StatusFailed:
		telemetry.DLQ.WithLabelValues(job.Model, o.Outcome).Inc()
	case store.StatusSucceeded:
		// Age was measured by Postgres at the claim; the rest by this process's
		// monotonic clock, so neither machine's wall clock matters.
		telemetry.JobE2E.WithLabelValues(job.Lane, job.Model).Observe((job.Age + time.Since(began)).Seconds())
	}

	attrs := []any{"status", o.Status, "gpu_ms", o.GPUMs}
	if o.Error != "" {
		attrs = append(attrs, "err", o.Error)
	}
	if o.Status == store.StatusRetryScheduled {
		attrs = append(attrs, "retry_in", o.RetryAfter.Round(time.Millisecond).String())
	}
	log.Info("job finished", attrs...)
}

// observeAttempt records one finished attempt: its run time, and its GPU time
// under its outcome (anything but succeeded is wasted GPU time).
func observeAttempt(job store.ClaimedJob, outcome string, gpu, ran time.Duration) {
	telemetry.JobRun.WithLabelValues(job.Model, outcome).Observe(ran.Seconds())
	telemetry.GPUSeconds.WithLabelValues(job.Model, telemetry.TierOfLane(job.Lane), outcome).Add(gpu.Seconds())
}

// observeLeaseLost records an attempt this worker lost the lease on. The new
// owner's claim may already have counted it, with an estimate of its GPU
// time; lost says what this worker's record added on top, so each attempt is
// counted once, exactly as in gpu_ms_total.
func observeLeaseLost(job store.ClaimedJob, lost store.LostAttempt, ran time.Duration) {
	telemetry.JobRun.WithLabelValues(job.Model, store.OutcomeLeaseLost).Observe(ran.Seconds())
	if lost.AddedGPUMs > 0 { // a counter can't go down; a measurement just under the estimate is dropped
		telemetry.GPUSeconds.WithLabelValues(job.Model, telemetry.TierOfLane(job.Lane), store.OutcomeLeaseLost).
			Add(float64(lost.AddedGPUMs) / 1000)
	}
	if lost.Closed {
		telemetry.LeaseLost.WithLabelValues(job.Model).Inc()
	}
}

// retryOrFail schedules a retry if the job has attempts left, else fails it.
func retryOrFail(o *store.Outcome, job store.ClaimedJob, outcome, msg string) {
	o.Outcome, o.Error = outcome, msg
	if job.Attempt < job.MaxAttempts {
		o.Status, o.RetryAfter = store.StatusRetryScheduled, backoff(job.Attempt)
		return
	}
	o.Status, o.Error = store.StatusFailed, fmt.Sprintf("attempts exhausted: %s", msg)
}

// backoff is "full jitter": a random delay between 0 and min(60s, 1s × 2^attempt).
// The randomness spreads retries out, so jobs that failed together (say, the
// provider had an outage) don't all retry at the same moment.
func backoff(attempt int) time.Duration {
	ceiling := min(60*time.Second, time.Second<<min(attempt, 6)) // cap the shift so it can't overflow
	return rand.N(ceiling)
}

// heartbeat extends the lease every LeaseTTL/3 until ctx ends. If the lease is
// gone, or a cancel was requested, it cancels the job with that cause.
func (p *Pool) heartbeat(ctx context.Context, log *slog.Logger, m queue.Message, id string, cancel context.CancelCauseFunc) {
	t := time.NewTicker(p.cfg.LeaseTTL / 3)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}

		cancelRequested, err := p.db.Heartbeat(ctx, id, p.cfg.ID, p.cfg.LeaseTTL)
		switch {
		case errors.Is(err, store.ErrLeaseLost):
			cancel(errLeaseLost)
			return
		case err != nil:
			if ctx.Err() != nil {
				return
			}
			// One failed heartbeat isn't fatal: the lease has two more intervals left.
			log.Warn("heartbeat failed", "err", err)
			continue
		case cancelRequested:
			cancel(errCancelRequested)
			return
		}

		// Reset the message's idle time, so XAUTOCLAIM on another worker doesn't
		// mistake this long-running job for an abandoned one.
		if err := p.q.Touch(ctx, p.cfg.ID, m); err != nil && ctx.Err() == nil {
			log.Warn("reset message idle time failed", "err", err)
		}
	}
}

func (p *Pool) ack(ctx context.Context, log *slog.Logger, m queue.Message) {
	if err := p.q.Ack(ctx, m); err != nil {
		log.Error("ack failed", "err", err) // redelivered later; the claim table makes that harmless
	}
}

func (p *Pool) deadLetter(ctx context.Context, log *slog.Logger, id, reason, lastError string) {
	if err := p.q.DeadLetter(ctx, id, reason, lastError); err != nil {
		log.Error("dead-letter failed", "err", err) // Postgres already says failed; this is the inspection copy
	}
}

func extension(contentType string) string {
	switch contentType {
	case "image/png":
		return ".png"
	case "video/mp4":
		return ".mp4"
	default:
		return ".bin"
	}
}
