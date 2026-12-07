package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// Generation is one job: a request to generate an image or video.
type Generation struct {
	ID             string
	TenantID       string
	IdempotencyKey string
	RequestHash    []byte
	Model          string
	Prompt         string
	Params         json.RawMessage // stored as jsonb; kept as raw bytes, the store doesn't interpret it
	Lane           string
	Status         string
	Attempts       int
	MaxAttempts    int
	OutputKey      *string // pointer = nullable: nil until the job succeeds
	LastError      *string
	GPUMsTotal     int64
	WastedGPUMs    int64 // derived: gpu_ms of attempts that didn't succeed (only filled by GetGeneration)
	CreatedAt      time.Time
	StartedAt      *time.Time
	FinishedAt     *time.Time
}

// NewGeneration is what the API passes in to create a job.
type NewGeneration struct {
	TenantID       string
	IdempotencyKey string
	RequestHash    []byte
	Model          string
	Prompt         string
	Params         json.RawMessage
	Lane           string
	Traceparent    string // the submitting request's trace, carried on the outbox row; "" for none
}

// generationColumns must stay in the same order as Generation.scanDest.
const generationColumns = `
	id, tenant_id, idempotency_key, request_hash, model, prompt, params, lane,
	status, attempts, max_attempts, output_key, last_error, gpu_ms_total,
	created_at, started_at, finished_at`

// scanDest returns pointers to g's fields, in generationColumns order, for Row.Scan.
func (g *Generation) scanDest() []any {
	return []any{
		&g.ID, &g.TenantID, &g.IdempotencyKey, &g.RequestHash, &g.Model, &g.Prompt, &g.Params, &g.Lane,
		&g.Status, &g.Attempts, &g.MaxAttempts, &g.OutputKey, &g.LastError, &g.GPUMsTotal,
		&g.CreatedAt, &g.StartedAt, &g.FinishedAt,
	}
}

// CreateGeneration inserts a job and its outbox row in one transaction.
//
// If the tenant already has a job with this idempotency key, nothing is
// inserted and the existing job is returned with created == false. That holds
// even when two requests race: Postgres makes the second INSERT wait for the
// first transaction, then skips it (ON CONFLICT DO NOTHING), and we read the
// winner's row.
func (s *Store) CreateGeneration(ctx context.Context, n NewGeneration) (g Generation, created bool, err error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Generation{}, false, fmt.Errorf("begin: %w", err)
	}
	// Rollback after a successful Commit is a no-op, so this is safe to defer
	// unconditionally: on any early return, the transaction is undone.
	defer tx.Rollback(ctx) //nolint:errcheck

	err = tx.QueryRow(ctx, `
		INSERT INTO generations (tenant_id, idempotency_key, request_hash, model, prompt, params, lane)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
		RETURNING `+generationColumns,
		n.TenantID, n.IdempotencyKey, n.RequestHash, n.Model, n.Prompt, n.Params, n.Lane,
	).Scan(g.scanDest()...)

	if errors.Is(err, pgx.ErrNoRows) {
		// DO NOTHING returned no row: the key already exists. Under READ COMMITTED
		// each statement sees everything committed before it started, so this
		// SELECT sees the row that beat us.
		existing, err := getByIdempotencyKey(ctx, tx, n.TenantID, n.IdempotencyKey)
		if err != nil {
			return Generation{}, false, err
		}
		return existing, false, nil
	}
	if err != nil {
		return Generation{}, false, fmt.Errorf("insert generation: %w", err)
	}

	// The "please publish me" row commits atomically with the job (ADR-0002).
	if _, err := tx.Exec(ctx,
		`INSERT INTO outbox (generation_id, lane, traceparent) VALUES ($1, $2, NULLIF($3, ''))`, g.ID, g.Lane, n.Traceparent,
	); err != nil {
		return Generation{}, false, fmt.Errorf("insert outbox: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return Generation{}, false, fmt.Errorf("commit: %w", err)
	}
	return g, true, nil
}

// GetByIdempotencyKey returns the tenant's job with this idempotency key, or ErrNotFound.
func (s *Store) GetByIdempotencyKey(ctx context.Context, tenantID, key string) (Generation, error) {
	return getByIdempotencyKey(ctx, s.pool, tenantID, key)
}

func getByIdempotencyKey(ctx context.Context, q querier, tenantID, key string) (Generation, error) {
	var g Generation
	err := q.QueryRow(ctx, `
		SELECT `+generationColumns+`
		  FROM generations
		 WHERE tenant_id = $1 AND idempotency_key = $2`, tenantID, key,
	).Scan(g.scanDest()...)

	if errors.Is(err, pgx.ErrNoRows) {
		return Generation{}, ErrNotFound
	}
	if err != nil {
		return Generation{}, fmt.Errorf("query generation by idempotency key: %w", err)
	}
	return g, nil
}

// GetGeneration returns one of the tenant's jobs, including wasted GPU time.
// A job belonging to another tenant is reported as ErrNotFound, exactly like a
// job that doesn't exist, so tenants can't probe each other's IDs.
func (s *Store) GetGeneration(ctx context.Context, tenantID, id string) (Generation, error) {
	var g Generation
	err := s.pool.QueryRow(ctx, `
		SELECT `+generationColumns+`,
		       COALESCE((SELECT sum(a.gpu_ms)
		                   FROM generation_attempts a
		                  WHERE a.generation_id = generations.id
		                    AND a.outcome <> 'succeeded'), 0)::bigint
		  FROM generations
		 WHERE id = $1 AND tenant_id = $2`, id, tenantID,
	).Scan(append(g.scanDest(), &g.WastedGPUMs)...)

	if errors.Is(err, pgx.ErrNoRows) {
		return Generation{}, ErrNotFound
	}
	if err != nil {
		return Generation{}, fmt.Errorf("query generation: %w", err)
	}
	return g, nil
}
