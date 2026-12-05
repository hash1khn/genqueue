// Package telemetry sets up logging (and, from M4, metrics and tracing).
package telemetry

import (
	"context"
	"fmt"
	"log/slog"
	"os"
)

// NewLogger returns a JSON logger writing to stdout at the given level.
func NewLogger(level slog.Level) *slog.Logger {
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level}))
}

// RedisLogger adapts slog to go-redis's logging interface, so the library's
// own messages (e.g. "connection pool: failed to dial") come out as JSON log
// lines instead of plain text mixed into the stream.
//
// go-redis only asks for one method, Printf(ctx, format, args...). Any type
// with that method satisfies its interface; this one forwards to slog.
type RedisLogger struct {
	Log *slog.Logger
}

func (l RedisLogger) Printf(ctx context.Context, format string, v ...any) {
	l.Log.WarnContext(ctx, fmt.Sprintf(format, v...), "component", "go-redis")
}
