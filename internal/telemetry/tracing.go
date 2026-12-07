package telemetry

// Tracing (docs/ARCHITECTURE.md §7). One job is one trace across three
// processes: the API starts it, the outbox row and the stream message carry
// its W3C traceparent, and the relay and the worker continue it:
//
//	POST /v1/generations (api)
//	├── store.create_generation
//	├── outbox.wait          (relay: available_at → publish)
//	│   queue.publish
//	│   ├── queue.wait       (worker: enqueued_at → read)
//	│   └── job.handle       (one per attempt)
//	│       ├── store.claim
//	│       ├── provider.generate
//	│       ├── storage.put
//	│       ├── store.finish
//	│       └── outbox.wait, queue.publish → ... (a retry continues the same trace)

import (
	"context"
	"fmt"
	"log/slog"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// InitTracing installs the global tracer provider, exporting spans over OTLP
// HTTP to endpoint (Jaeger locally, Grafana Cloud hosted). The exporter reads
// OTEL_EXPORTER_OTLP_ENDPOINT and OTEL_EXPORTER_OTLP_HEADERS itself.
//
// With endpoint "" tracing is off: the global provider stays the no-op one,
// spans cost almost nothing, and an incoming traceparent is still passed along.
// Call shutdown before exiting: spans are sent in batches, and it flushes the
// last one.
func InitTracing(ctx context.Context, serviceName, endpoint string) (shutdown func(context.Context) error, err error) {
	if endpoint == "" {
		return func(context.Context) error { return nil }, nil
	}
	exp, err := otlptracehttp.New(ctx)
	if err != nil {
		return nil, fmt.Errorf("otlp exporter: %w", err)
	}
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exp), // export in the background, never on the request path
		sdktrace.WithResource(resource.NewSchemaless(attribute.String("service.name", serviceName))),
		// Keep a trace if its parent was kept; record every new one. At real
		// volume you'd sample a fraction (TraceIDRatioBased) instead.
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.AlwaysSample())),
	)
	otel.SetTracerProvider(tp)
	return tp.Shutdown, nil
}

// Tracer returns genqueue's tracer from the current global provider. It's
// looked up on each call, rather than kept in a package variable, so a test
// that installs its own provider gets its spans.
func Tracer() trace.Tracer { return otel.Tracer("github.com/hash1khn/genqueue") }

// traceContext is the W3C Trace Context format: one "traceparent" value such
// as 00-<32 hex trace id>-<16 hex span id>-01.
var traceContext = propagation.TraceContext{}

// Traceparent is ctx's current span as a traceparent value, or "" if ctx has
// no span. It's what the outbox row and the stream message store.
func Traceparent(ctx context.Context) string {
	c := propagation.MapCarrier{}
	traceContext.Inject(ctx, c)
	return c["traceparent"]
}

// WithTraceparent returns ctx continuing the trace in tp, so spans started
// from it become children of the span that wrote tp in another process. An
// empty or malformed tp leaves ctx as it was (the next span starts a new trace).
func WithTraceparent(ctx context.Context, tp string) context.Context {
	if tp == "" {
		return ctx
	}
	return traceContext.Extract(ctx, propagation.MapCarrier{"traceparent": tp})
}

// FromHeaders continues a trace from an incoming HTTP request's traceparent header.
func FromHeaders(ctx context.Context, h propagation.HeaderCarrier) context.Context {
	return traceContext.Extract(ctx, h)
}

// EndSpan ends span, marking it failed if err is set.
func EndSpan(span trace.Span, err error) {
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	span.End()
}

// traceHandler adds trace_id and span_id to every log record whose context
// carries a span, so a log line leads straight to its trace in Jaeger. Only
// the *Context logging calls (InfoContext, LogAttrs...) pass a context.
type traceHandler struct{ slog.Handler }

func (h traceHandler) Handle(ctx context.Context, r slog.Record) error {
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		r.AddAttrs(slog.String("trace_id", sc.TraceID().String()), slog.String("span_id", sc.SpanID().String()))
	}
	return h.Handler.Handle(ctx, r)
}

func (h traceHandler) WithAttrs(as []slog.Attr) slog.Handler {
	return traceHandler{h.Handler.WithAttrs(as)}
}
func (h traceHandler) WithGroup(name string) slog.Handler {
	return traceHandler{h.Handler.WithGroup(name)}
}
