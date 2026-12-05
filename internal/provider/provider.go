// Package provider is the boundary to whatever actually runs the model: a mock
// GPU for development and load tests, and (M5) a real hosted provider.
package provider

import (
	"context"
	"errors"
	"io"
	"time"
)

// Request is one generation to run.
type Request struct {
	GenerationID string
	Model        string
	Prompt       string
	Params       map[string]any
}

// Result is a finished generation.
type Result struct {
	Data        io.Reader
	ContentType string        // image/png, video/mp4
	GPUTime     time.Duration // what we'd be billed for
}

// Errors are classified by wrapping one of these sentinels, e.g.
// fmt.Errorf("replicate 503: %w", ErrTransient), and checked with errors.Is.
var (
	ErrTransient = errors.New("transient") // timeouts, 429, 5xx, OOM → retry
	ErrPermanent = errors.New("permanent") // invalid params, content policy → don't retry
)

// Provider runs generations. Generate must return promptly once ctx is
// cancelled. progress, if the model reports it, receives 0–100.
type Provider interface {
	Generate(ctx context.Context, req Request, progress func(pct int)) (Result, error)
}
