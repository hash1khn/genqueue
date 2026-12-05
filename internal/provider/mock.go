package provider

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"math/rand/v2"
	"time"
)

// Profile is how one mock model behaves.
type Profile struct {
	MinLatency, MaxLatency time.Duration
	TransientRate          float64 // probability an attempt fails with ErrTransient
	PermanentRate          float64 // probability an attempt fails with ErrPermanent
	Progress               bool    // report progress every 10%
}

// DefaultProfiles follow docs/ARCHITECTURE.md §5. mock-image-slow runs past the
// 60s XAUTOCLAIM threshold, to prove a long job is never run twice.
var DefaultProfiles = map[string]Profile{
	"mock-image-fast": {MinLatency: 1 * time.Second, MaxLatency: 2 * time.Second, TransientRate: 0.03, PermanentRate: 0.005},
	"mock-image-hq":   {MinLatency: 4 * time.Second, MaxLatency: 8 * time.Second, TransientRate: 0.05, PermanentRate: 0.005},
	"mock-video-5s":   {MinLatency: 15 * time.Second, MaxLatency: 30 * time.Second, TransientRate: 0.08, PermanentRate: 0.01, Progress: true},
	"mock-image-slow": {MinLatency: 85 * time.Second, MaxLatency: 95 * time.Second, Progress: true},
}

// Mock pretends to be a GPU: it waits a random time, sometimes fails, and
// otherwise returns a real PNG (a gradient whose colours come from the prompt).
type Mock struct {
	profiles     map[string]Profile
	latencyScale float64
	failureScale float64
	rand         func() float64 // in [0,1); replaceable in tests
}

// NewMock returns a mock with DefaultProfiles. latencyScale multiplies every
// latency (0.01 makes jobs 100x faster); failureScale multiplies every failure
// rate (0 disables failures, 4 makes them 4x likelier).
func NewMock(latencyScale, failureScale float64) *Mock {
	return &Mock{profiles: DefaultProfiles, latencyScale: latencyScale, failureScale: failureScale, rand: rand.Float64}
}

func (m *Mock) Generate(ctx context.Context, req Request, progress func(pct int)) (Result, error) {
	p, ok := m.profiles[req.Model]
	if !ok {
		return Result{}, fmt.Errorf("mock: unknown model %q: %w", req.Model, ErrPermanent)
	}

	latency := p.MinLatency + time.Duration(m.rand()*float64(p.MaxLatency-p.MinLatency))
	latency = time.Duration(float64(latency) * m.latencyScale)

	// Decide the outcome up front. A failing attempt fails halfway through,
	// so failed attempts still burn (and report) GPU time, like real ones do.
	roll := m.rand()
	var fail error
	switch {
	case roll < p.PermanentRate*m.failureScale:
		fail = fmt.Errorf("mock: content policy violation: %w", ErrPermanent)
	case roll < (p.PermanentRate+p.TransientRate)*m.failureScale:
		fail = fmt.Errorf("mock: GPU out of memory: %w", ErrTransient)
	}
	if fail != nil {
		latency /= 2
	}

	start := time.Now()
	if err := m.work(ctx, latency, p.Progress, progress); err != nil {
		return Result{}, err
	}
	if fail != nil {
		return Result{}, fail
	}

	w, h := intParam(req.Params, "width", 1024), intParam(req.Params, "height", 1024)
	data, err := renderPNG(req.Prompt, w, h)
	if err != nil {
		return Result{}, fmt.Errorf("mock: render: %w", err)
	}
	return Result{Data: bytes.NewReader(data), ContentType: "image/png", GPUTime: time.Since(start)}, nil
}

// work "computes" for d, reporting progress every 10% if asked, and returns
// ctx's error as soon as ctx is cancelled. This is how every blocking wait in
// Go should look: select on the work and on ctx.Done() together.
func (m *Mock) work(ctx context.Context, d time.Duration, reportProgress bool, progress func(int)) error {
	if !reportProgress || progress == nil {
		select {
		case <-time.After(d):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	step := time.NewTicker(max(d/10, time.Millisecond))
	defer step.Stop()
	for pct := 10; pct <= 100; pct += 10 {
		select {
		case <-step.C:
			progress(pct)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// intParam reads a number from decoded JSON params. encoding/json decodes
// every JSON number into float64 when the target is map[string]any.
func intParam(params map[string]any, key string, def int) int {
	if v, ok := params[key].(float64); ok && v > 0 {
		return int(v)
	}
	return def
}

// renderPNG draws a diagonal gradient between two colours taken from the
// prompt's SHA-256, so the same prompt always gives the same image.
func renderPNG(prompt string, w, h int) ([]byte, error) {
	sum := sha256.Sum256([]byte(prompt))
	from := color.RGBA{sum[0], sum[1], sum[2], 255}
	to := color.RGBA{sum[3], sum[4], sum[5], 255}

	img := image.NewRGBA(image.Rect(0, 0, w, h))
	span := w + h - 2
	for y := range h {
		for x := range w {
			t := float64(x+y) / float64(max(span, 1))
			img.Pix[img.PixOffset(x, y)+0] = lerp(from.R, to.R, t)
			img.Pix[img.PixOffset(x, y)+1] = lerp(from.G, to.G, t)
			img.Pix[img.PixOffset(x, y)+2] = lerp(from.B, to.B, t)
			img.Pix[img.PixOffset(x, y)+3] = 255
		}
	}

	var buf bytes.Buffer
	enc := png.Encoder{CompressionLevel: png.BestSpeed}
	if err := enc.Encode(&buf, img); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func lerp(a, b uint8, t float64) uint8 {
	return uint8(float64(a) + (float64(b)-float64(a))*t)
}
