// Package store is the Postgres repository: every SQL query lives here.
package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrNotFound is returned when a lookup matches no row. Callers check it with
// errors.Is, so they never depend on pgx's own error values.
var ErrNotFound = errors.New("not found")

// querier is the one method shared by *pgxpool.Pool and pgx.Tx, so a helper
// can run either inside or outside a transaction.
type querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Store wraps a connection pool. Query methods (CreateGeneration, ClaimJob, ...)
// will be added as methods on Store, so callers never touch SQL or pgx directly.
type Store struct {
	pool *pgxpool.Pool
}

// New opens a connection pool, points every connection at schema, and checks
// that Postgres is reachable before returning.
func New(ctx context.Context, databaseURL, schema string) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse database url: %w", err)
	}

	// Run on every new physical connection, so unqualified table names resolve to
	// our schema. Identifier.Sanitize quotes the name, so it can't inject SQL.
	setSearchPath := "SET search_path TO " + pgx.Identifier{schema}.Sanitize()
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, setSearchPath)
		return err
	}

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("create pool: %w", err)
	}

	// The pool connects lazily; Ping forces one connection so a bad URL or a
	// stopped database fails at startup instead of on the first request.
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}

	return &Store{pool: pool}, nil
}

// Ping reports whether Postgres is reachable. Used by /readyz.
func (s *Store) Ping(ctx context.Context) error {
	return s.pool.Ping(ctx)
}

// Close waits for in-use connections to be returned, then closes the pool.
func (s *Store) Close() {
	s.pool.Close()
}
