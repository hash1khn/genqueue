// Package models is the registry of generation models genqueue accepts.
package models

import (
	"slices"
	"time"
)

// Kind is what a model produces.
type Kind string

const (
	KindImage Kind = "image"
	KindVideo Kind = "video"
)

// Model describes one model: what it outputs, what it costs, and how long a
// single attempt may run before it's treated as a timeout.
type Model struct {
	Name            string
	Kind            Kind
	USDPerGPUSecond float64 // illustrative pricing, used for cost reporting
	Timeout         time.Duration
}

// registry is unexported so callers can't modify it; they go through Lookup.
var registry = map[string]Model{
	"mock-image-fast": {Name: "mock-image-fast", Kind: KindImage, USDPerGPUSecond: 0.0004, Timeout: 30 * time.Second},
	"mock-image-hq":   {Name: "mock-image-hq", Kind: KindImage, USDPerGPUSecond: 0.0006, Timeout: 60 * time.Second},
	"mock-video-5s":   {Name: "mock-video-5s", Kind: KindVideo, USDPerGPUSecond: 0.0012, Timeout: 120 * time.Second},
	// Runs ~90s, past the 60s XAUTOCLAIM threshold: proves a long job isn't run twice.
	"mock-image-slow": {Name: "mock-image-slow", Kind: KindImage, USDPerGPUSecond: 0.0004, Timeout: 150 * time.Second},
}

// Lookup returns the model with the given name. The second result reports
// whether it exists (the same "comma ok" shape as a map lookup).
func Lookup(name string) (Model, bool) {
	m, ok := registry[name]
	return m, ok
}

// Names returns all model names, sorted, for error messages.
func Names() []string {
	names := make([]string, 0, len(registry))
	for name := range registry {
		names = append(names, name)
	}
	slices.Sort(names) // map iteration order is random in Go; sort for stable output
	return names
}
