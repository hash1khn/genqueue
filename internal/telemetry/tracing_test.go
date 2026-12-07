package telemetry

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
)

const parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

// A traceparent read from one process and written by the next keeps the
// trace ID: that's the whole chain from the API to the worker.
func TestTraceparentRoundTrip(t *testing.T) {
	ctx := WithTraceparent(context.Background(), parent)
	if got := Traceparent(ctx); got != parent {
		t.Errorf("Traceparent = %q, want %q", got, parent)
	}
	if got := Traceparent(WithTraceparent(context.Background(), "")); got != "" {
		t.Errorf("no traceparent in, got %q out", got)
	}
	if got := Traceparent(WithTraceparent(context.Background(), "garbage")); got != "" {
		t.Errorf("malformed traceparent in, got %q out", got)
	}
}

func TestLogLinesCarryTheTraceID(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(traceHandler{slog.NewJSONHandler(&buf, nil)}).With("service", "test")

	log.InfoContext(WithTraceparent(context.Background(), parent), "with span")
	log.InfoContext(context.Background(), "without span")

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	var with, without map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &with); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(lines[1]), &without); err != nil {
		t.Fatal(err)
	}
	if with["trace_id"] != "4bf92f3577b34da6a3ce929d0e0e4736" || with["span_id"] != "00f067aa0ba902b7" || with["service"] != "test" {
		t.Errorf("line with a span = %v", with)
	}
	if _, ok := without["trace_id"]; ok {
		t.Errorf("line without a span has a trace_id: %v", without)
	}
}
