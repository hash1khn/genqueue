package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/hash1khn/genqueue/internal/admission"
	"github.com/hash1khn/genqueue/internal/events"
	"github.com/hash1khn/genqueue/internal/models"
	"github.com/hash1khn/genqueue/internal/ratelimit"
	"github.com/hash1khn/genqueue/internal/store"
	"github.com/hash1khn/genqueue/internal/telemetry"
)

const (
	maxBodyBytes          = 64 << 10 // 64 KiB: `<<` is a bit shift, 64 × 1024
	maxIdempotencyKeyLen  = 255
	maxPromptChars        = 2000
	defaultSize           = 1024
	minSize, maxSize      = 256, 2048
	sizeStep              = 64
	laneHigh, laneLow     = "high", "low"
	idempotencyKeyHeader  = "Idempotency-Key"
	generationsPathPrefix = "/v1/generations/"
)

// GenerationStore is what these handlers need from the database. It's declared
// here, where it's used, rather than in the store package: *store.Store
// satisfies it automatically, and tests can pass a small in-memory fake.
type GenerationStore interface {
	GetByIdempotencyKey(ctx context.Context, tenantID, key string) (store.Generation, error)
	CreateGeneration(ctx context.Context, n store.NewGeneration) (store.Generation, bool, error)
	GetGeneration(ctx context.Context, tenantID, id string) (store.Generation, error)
	Cancel(ctx context.Context, tenantID, id string, leaseTTL time.Duration) (store.CancelResult, error)
	CountInFlight(ctx context.Context, tenantID string) (int, error)
}

// Admitter makes admission decisions. *admission.Admission implements it.
type Admitter interface {
	CheckBacklog(ctx context.Context, lane string, maxDepth int64) (admission.Backlog, error)
	Acquire(ctx context.Context, tenantID string, maxInFlight int) (bool, error)
	Release(ctx context.Context, tenantID string) error
}

// OutputSigner turns a stored output's key into a temporary download URL.
// *storage.Client implements it.
type OutputSigner interface {
	PresignGet(ctx context.Context, key string, ttl time.Duration) (string, error)
}

// RateLimiter takes a token from a tenant's bucket. *ratelimit.Limiter implements it.
type RateLimiter interface {
	Allow(ctx context.Context, tenantID string, lim ratelimit.Limit) (ratelimit.Decision, error)
}

// CancelPublisher tells workers to stop a running job (PUBLISH gen:cancel).
// *queue.Queue implements it.
type CancelPublisher interface {
	PublishCancel(ctx context.Context, generationID string) error
}

// EventPublisher sends a job's live events to SSE clients (gen:events:{id}).
// *events.Publisher implements it.
type EventPublisher interface {
	Publish(ctx context.Context, generationID string, e events.Event) error
}

type generations struct {
	store   GenerationStore
	outputs OutputSigner // nil: output_url is always null
	urlTTL  time.Duration
	cancels CancelPublisher // nil: running jobs stop at their worker's next heartbeat
	events  EventPublisher  // nil: no live events

	subscriber EventSubscriber // SSE; the /events route exists only when it's set
	keepAlive  time.Duration   // SSE ping interval
	shutdown   <-chan struct{} // closed when the server stops: ends open SSE streams
	limiter    RateLimiter     // nil: no rate limit
	leaseTTL   time.Duration
	log        *slog.Logger

	admission  Admitter         // nil: no admission control
	maxBacklog map[string]int64 // lane → queue depth at which it's full; a lane missing here is unlimited
}

// --- request -----------------------------------------------------------------

type createRequest struct {
	Model  string `json:"model"`
	Prompt string `json:"prompt"`
	Params params `json:"params"`
}

type params struct {
	Width  int    `json:"width"`
	Height int    `json:"height"`
	Seed   *int64 `json:"seed,omitempty"` // pointer so "not given" differs from 0
}

// normalize fills in defaults and validates. Defaults are applied before
// hashing, so {} and {"width":1024,"height":1024} count as the same request.
func (req *createRequest) normalize() error {
	if _, ok := models.Lookup(req.Model); !ok {
		return fmt.Errorf("unknown model %q; available: %s", req.Model, strings.Join(models.Names(), ", "))
	}
	if strings.TrimSpace(req.Prompt) == "" {
		return errors.New("prompt is required")
	}
	if n := utf8.RuneCountInString(req.Prompt); n > maxPromptChars { // characters, not bytes
		return fmt.Errorf("prompt is %d characters; the maximum is %d", n, maxPromptChars)
	}

	if req.Params.Width == 0 {
		req.Params.Width = defaultSize
	}
	if req.Params.Height == 0 {
		req.Params.Height = defaultSize
	}
	// A slice, not a map: map iteration order is random, and the error message
	// should be the same every time for the same input.
	sizes := []struct {
		name  string
		value int
	}{{"width", req.Params.Width}, {"height", req.Params.Height}}
	for _, s := range sizes {
		if s.value < minSize || s.value > maxSize || s.value%sizeStep != 0 {
			return fmt.Errorf("params.%s must be a multiple of %d between %d and %d", s.name, sizeStep, minSize, maxSize)
		}
	}
	if req.Params.Seed != nil && *req.Params.Seed < 0 {
		return errors.New("params.seed must be zero or positive")
	}
	return nil
}

// fingerprint returns the canonical request hash and the params as JSON.
// Re-encoding the parsed struct is what makes it canonical: field order is the
// struct's, whitespace is gone, and key order in the client's JSON doesn't matter.
func (req createRequest) fingerprint() (hash []byte, paramsJSON []byte, err error) {
	canonical, err := json.Marshal(req)
	if err != nil {
		return nil, nil, err
	}
	sum := sha256.Sum256(canonical)

	paramsJSON, err = json.Marshal(req.Params)
	if err != nil {
		return nil, nil, err
	}
	return sum[:], paramsJSON, nil
}

// decodeJSON reads exactly one JSON object from the body into dst, rejecting
// unknown fields, trailing data and bodies over maxBodyBytes.
func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) (status int, err error) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields() // a typo like "promt" becomes a 400, not a silently ignored field

	if err := dec.Decode(dst); err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			return http.StatusRequestEntityTooLarge, fmt.Errorf("body is larger than %d bytes", maxBodyBytes)
		}
		return http.StatusBadRequest, fmt.Errorf("invalid JSON body: %w", err)
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return http.StatusBadRequest, errors.New("body must contain a single JSON object")
	}
	return 0, nil
}

// --- responses ---------------------------------------------------------------

type createResponse struct {
	ID     string `json:"id"`
	Status string `json:"status"`
	Lane   string `json:"lane"`
	Links  links  `json:"links"`
}

type links struct {
	Self   string `json:"self"`
	Events string `json:"events"`
}

type generationResponse struct {
	ID         string     `json:"id"`
	Status     string     `json:"status"`
	Model      string     `json:"model"`
	Lane       string     `json:"lane"`
	Attempts   int        `json:"attempts"`
	CreatedAt  time.Time  `json:"created_at"`
	StartedAt  *time.Time `json:"started_at"` // nil pointer → JSON null
	FinishedAt *time.Time `json:"finished_at"`
	OutputURL  *string    `json:"output_url"` // presigned download link, set once the job succeeds
	Cost       cost       `json:"cost"`
	LastError  *string    `json:"last_error"`
}

type cost struct {
	GPUSeconds       float64 `json:"gpu_seconds"`
	WastedGPUSeconds float64 `json:"wasted_gpu_seconds"`
	USD              float64 `json:"usd"`
}

func toCreateResponse(g store.Generation) createResponse {
	self := generationsPathPrefix + g.ID
	return createResponse{
		ID: g.ID, Status: g.Status, Lane: g.Lane,
		Links: links{Self: self, Events: self + "/events"},
	}
}

func toGenerationResponse(g store.Generation) generationResponse {
	gpuSeconds := float64(g.GPUMsTotal) / 1000
	var usd float64
	if m, ok := models.Lookup(g.Model); ok {
		usd = round(gpuSeconds*m.USDPerGPUSecond, 6)
	}
	return generationResponse{
		ID: g.ID, Status: g.Status, Model: g.Model, Lane: g.Lane, Attempts: g.Attempts,
		CreatedAt: g.CreatedAt, StartedAt: g.StartedAt, FinishedAt: g.FinishedAt,
		Cost: cost{
			GPUSeconds:       gpuSeconds,
			WastedGPUSeconds: float64(g.WastedGPUMs) / 1000,
			USD:              usd,
		},
		LastError: g.LastError,
	}
}

func round(x float64, places int) float64 {
	p := math.Pow10(places)
	return math.Round(x*p) / p
}

func laneFor(tier string) string {
	if tier == store.TierPro {
		return laneHigh
	}
	return laneLow
}

// --- handlers ----------------------------------------------------------------

// create handles POST /v1/generations.
func (h *generations) create(w http.ResponseWriter, r *http.Request) {
	tenant := tenantFrom(r)

	key := r.Header.Get(idempotencyKeyHeader)
	if key == "" {
		writeError(w, http.StatusBadRequest, codeInvalidRequest, "the Idempotency-Key header is required")
		return
	}
	if utf8.RuneCountInString(key) > maxIdempotencyKeyLen {
		writeError(w, http.StatusBadRequest, codeInvalidRequest,
			fmt.Sprintf("Idempotency-Key must be at most %d characters", maxIdempotencyKeyLen))
		return
	}

	var req createRequest
	if status, err := decodeJSON(w, r, &req); err != nil {
		code := codeInvalidRequest
		if status == http.StatusRequestEntityTooLarge {
			code = codeRequestTooLarge
		}
		writeError(w, status, code, err.Error())
		return
	}
	if err := req.normalize(); err != nil {
		writeError(w, http.StatusBadRequest, codeInvalidRequest, err.Error())
		return
	}
	reqHash, paramsJSON, err := req.fingerprint()
	if err != nil {
		internalError(w, r, h.log, err)
		return
	}

	// Fast path for retries: if the key is already used, answer without writing.
	existing, err := h.store.GetByIdempotencyKey(r.Context(), tenant.ID, key)
	switch {
	case err == nil:
		h.replay(w, existing, reqHash)
		return
	case !errors.Is(err, store.ErrNotFound):
		internalError(w, r, h.log, err)
		return
	}

	// After the replay check on purpose: a client retrying a request it
	// already made gets its answer without spending a token.
	if !h.allow(w, r, tenant) {
		return
	}

	lane := laneFor(tenant.Tier)
	ok, holdsSlot := h.admit(w, r, tenant, lane)
	if !ok {
		return
	}
	// From here on, every way out that doesn't create a job gives the slot back.
	giveBack := func() {
		if holdsSlot {
			h.release(r, tenant.ID)
		}
	}

	ctx, span := telemetry.Tracer().Start(r.Context(), "store.create_generation")
	g, created, err := h.store.CreateGeneration(ctx, store.NewGeneration{
		TenantID:       tenant.ID,
		IdempotencyKey: key,
		RequestHash:    reqHash,
		Model:          req.Model,
		Prompt:         req.Prompt,
		Params:         paramsJSON,
		Lane:           lane,
		// This request's span: the relay and the worker continue its trace.
		Traceparent: telemetry.Traceparent(r.Context()),
	})
	telemetry.EndSpan(span, err)
	if err != nil {
		giveBack()
		internalError(w, r, h.log, err)
		return
	}
	if !created { // lost a race with a concurrent identical request: the winner holds a slot
		giveBack()
		h.replay(w, g, reqHash)
		return
	}

	telemetry.JobsAdmitted.WithLabelValues(lane, req.Model).Inc()
	w.Header().Set("Location", generationsPathPrefix+g.ID)
	writeJSON(w, http.StatusAccepted, toCreateResponse(g))
}

// allow applies the tenant's rate limit. It writes the 429 itself and reports
// whether the request may continue.
//
// If Redis can't be reached it lets the request through (fails open). The
// limit protects capacity; it isn't needed for correctness, and the outbox
// lets the API keep accepting jobs while Redis is down. Refusing every request
// because the limiter is unavailable would turn a Redis blip into an outage.
func (h *generations) allow(w http.ResponseWriter, r *http.Request, tenant store.Tenant) bool {
	if h.limiter == nil {
		return true
	}
	d, err := h.limiter.Allow(r.Context(), tenant.ID, ratelimit.ForTenant(tenant.RateLimitPerMin))
	if err != nil {
		h.log.WarnContext(r.Context(), "rate limiter unavailable; allowing request", "tenant_id", tenant.ID, "err", err)
		return true
	}
	if !d.Allowed {
		telemetry.JobsRejected.WithLabelValues(telemetry.RejectRateLimited).Inc()
		writeRetryLater(w, codeRateLimited, d.RetryAfterSeconds(),
			fmt.Sprintf("rate limit of %d requests per minute exceeded", tenant.RateLimitPerMin))
		return false
	}
	return true
}

// admit is admission control (ADR-0005). It writes the 429 itself and reports
// whether the request may continue, and whether it took an in-flight slot in
// Redis (which the caller must give back if no job ends up created).
//
//  1. Queue depth: if the lane's stream already holds maxBacklog messages,
//     429 queue_full, with Retry-After from the lane's recent throughput.
//     Checked first because it changes nothing.
//  2. Tenant concurrency: take one of the tenant's max_in_flight slots, or
//     429 tenant_concurrency.
//
// With Redis down, the depth check is skipped: the per-tenant limits still
// bound how much can pile up in the outbox. The tenant limit falls back to a
// Postgres count. That isn't atomic (two requests can both see a free slot),
// but it keeps the limit roughly in force until Redis is back.
func (h *generations) admit(w http.ResponseWriter, r *http.Request, tenant store.Tenant, lane string) (ok, holdsSlot bool) {
	if h.admission == nil {
		return true, false
	}
	ctx := r.Context()

	if maxDepth, limited := h.maxBacklog[lane]; limited {
		b, err := h.admission.CheckBacklog(ctx, lane, maxDepth)
		switch {
		case err != nil:
			h.log.WarnContext(ctx, "queue depth check unavailable; skipping it", "lane", lane, "err", err)
		case b.Full:
			telemetry.JobsRejected.WithLabelValues(telemetry.RejectQueueFull).Inc()
			writeRetryLater(w, codeQueueFull, b.RetryAfterS,
				fmt.Sprintf("the %s queue is full (%d jobs waiting); retry later", lane, b.Depth))
			return false, false
		}
	}

	got, err := h.admission.Acquire(ctx, tenant.ID, tenant.MaxInFlight)
	if err != nil {
		h.log.WarnContext(ctx, "in-flight counter unavailable; counting in Postgres", "tenant_id", tenant.ID, "err", err)
		n, err := h.store.CountInFlight(ctx, tenant.ID)
		if err != nil {
			internalError(w, r, h.log, err)
			return false, false
		}
		got, holdsSlot = n < tenant.MaxInFlight, false
	} else {
		holdsSlot = got
	}
	if !got {
		telemetry.JobsRejected.WithLabelValues(telemetry.RejectTenantConcurrency).Inc()
		writeRetryLater(w, codeTenantConcurrency, admission.TenantRetryAfterS,
			fmt.Sprintf("%d jobs already in flight, the most this account may have", tenant.MaxInFlight))
		return false, false
	}
	return true, holdsSlot
}

// release gives back an in-flight slot. It runs even if the client has gone
// (WithoutCancel): a slot lost to a hung-up client would block the tenant
// until the next resync.
func (h *generations) release(r *http.Request, tenantID string) {
	if h.admission == nil {
		return
	}
	if err := h.admission.Release(context.WithoutCancel(r.Context()), tenantID); err != nil {
		h.log.WarnContext(r.Context(), "release in-flight slot; the reconciler will resync it", "tenant_id", tenantID, "err", err)
	}
}

// publish sends a live event. Like release it outlives the request; a failure
// is only logged, because SSE clients read the real state from Postgres.
func (h *generations) publish(r *http.Request, id string, e events.Event) {
	if h.events == nil {
		return
	}
	if err := h.events.Publish(context.WithoutCancel(r.Context()), id, e); err != nil {
		h.log.DebugContext(r.Context(), "publish event", "generation_id", id, "type", e.Type, "err", err)
	}
}

// replay answers a request whose idempotency key was already used: the
// original job if the body matches, 409 if the key is being reused for
// something different.
func (h *generations) replay(w http.ResponseWriter, g store.Generation, reqHash []byte) {
	if !bytes.Equal(g.RequestHash, reqHash) {
		writeError(w, http.StatusConflict, codeIdempotencyKeyReused,
			"this Idempotency-Key was already used with a different request body")
		return
	}
	writeJSON(w, http.StatusOK, toCreateResponse(g))
}

// get handles GET /v1/generations/{id}.
func (h *generations) get(w http.ResponseWriter, r *http.Request) {
	tenant := tenantFrom(r)
	id := chi.URLParam(r, "id")

	// Not a UUID → it can't exist. Answer 404 here rather than sending
	// Postgres a value it would reject with an error.
	if _, err := uuid.Parse(id); err != nil {
		writeError(w, http.StatusNotFound, codeNotFound, "generation not found")
		return
	}

	g, err := h.store.GetGeneration(r.Context(), tenant.ID, id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, codeNotFound, "generation not found")
		return
	}
	if err != nil {
		internalError(w, r, h.log, err)
		return
	}

	writeJSON(w, http.StatusOK, h.view(r.Context(), g))
}

// view is the job as the API shows it, with a download link once it has output.
func (h *generations) view(ctx context.Context, g store.Generation) generationResponse {
	resp := toGenerationResponse(g)
	if g.OutputKey != nil && h.outputs != nil {
		// A fresh link on every read: the bucket stays private, and a leaked link
		// stops working after urlTTL.
		url, err := h.outputs.PresignGet(ctx, *g.OutputKey, h.urlTTL)
		if err != nil {
			h.log.ErrorContext(ctx, "presign output", "generation_id", g.ID, "err", err)
		} else {
			resp.OutputURL = &url
		}
	}
	return resp
}

// cancel handles DELETE /v1/generations/{id}. See docs/ARCHITECTURE.md §4.4.
//
//	200: cancelled now (it was queued, waiting for a retry, or its worker is dead)
//	202: a live worker is running it; it has been asked to stop
func (h *generations) cancel(w http.ResponseWriter, r *http.Request) {
	tenant := tenantFrom(r)
	id := chi.URLParam(r, "id")
	if _, err := uuid.Parse(id); err != nil {
		writeError(w, http.StatusNotFound, codeNotFound, "generation not found")
		return
	}

	result, err := h.store.Cancel(r.Context(), tenant.ID, id, h.leaseTTL)
	switch {
	case errors.Is(err, store.ErrNotFound):
		writeError(w, http.StatusNotFound, codeNotFound, "generation not found")
		return
	case errors.Is(err, store.ErrAlreadyTerminal):
		writeError(w, http.StatusConflict, codeAlreadyTerminal, "generation has already finished")
		return
	case err != nil:
		internalError(w, r, h.log, err)
		return
	}

	status := http.StatusOK
	if result == store.CancelledNow {
		h.release(r, tenant.ID) // the job is finished: its slot is free
		h.publish(r, id, events.Done(store.StatusCancelled, ""))
	}
	if result == store.CancelRequested { // the worker releases the slot when it stops
		status = http.StatusAccepted
		// The fast path. If it fails (or no worker is subscribed right now),
		// cancel_requested is already committed, and the worker's heartbeat
		// stops the job within LeaseTTL/3. So log it and still answer 202.
		if h.cancels != nil {
			if err := h.cancels.PublishCancel(r.Context(), id); err != nil {
				h.log.WarnContext(r.Context(), "publish cancel; the heartbeat will catch it", "generation_id", id, "err", err)
			}
		}
	}

	g, err := h.store.GetGeneration(r.Context(), tenant.ID, id)
	if err != nil {
		internalError(w, r, h.log, err)
		return
	}
	writeJSON(w, status, toGenerationResponse(g))
}
