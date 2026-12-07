package store

import (
	"context"
	"fmt"
)

// Invariants is the Postgres half of what `make verify` checks after a load
// test (docs/ARCHITECTURE.md §8). Every field is zero (or empty) on a healthy,
// idle system.
type Invariants struct {
	InFlight      map[string]int // status → jobs in queued, retry_scheduled or running
	OpenAttempts  int            // attempt rows with outcome IS NULL
	OutboxRows    int            // rows the relay hasn't published (including scheduled retries)
	GPUMismatches []string       // up to 10 jobs whose gpu_ms_total ≠ the sum of their attempts' gpu_ms
}

// Idle reports whether no job is in flight and nothing waits in the outbox.
func (i Invariants) Idle() bool { return len(i.InFlight) == 0 && i.OutboxRows == 0 }

// Invariants reads the invariants for one tenant, or for every tenant when
// tenantID is "".
func (s *Store) Invariants(ctx context.Context, tenantID string) (Invariants, error) {
	inv := Invariants{InFlight: map[string]int{}}
	// tenant_id::text = $1 rather than tenant_id = $1: '' isn't a valid uuid.
	const scope = `($1 = '' OR g.tenant_id::text = $1)`

	rows, err := s.pool.Query(ctx, `
		SELECT g.status::text, count(*) FROM generations g
		 WHERE g.status IN `+inFlightStatuses+` AND `+scope+`
		 GROUP BY g.status`, tenantID)
	if err != nil {
		return inv, fmt.Errorf("count jobs in flight: %w", err)
	}
	for rows.Next() {
		var (
			status string
			n      int
		)
		if err := rows.Scan(&status, &n); err != nil {
			rows.Close()
			return inv, fmt.Errorf("scan jobs in flight: %w", err)
		}
		inv.InFlight[status] = n
	}
	if err := rows.Err(); err != nil {
		return inv, fmt.Errorf("count jobs in flight: %w", err)
	}

	if err := s.pool.QueryRow(ctx, `
		SELECT count(*) FROM generation_attempts a JOIN generations g ON g.id = a.generation_id
		 WHERE a.outcome IS NULL AND `+scope, tenantID).Scan(&inv.OpenAttempts); err != nil {
		return inv, fmt.Errorf("count open attempts: %w", err)
	}
	if err := s.pool.QueryRow(ctx, `
		SELECT count(*) FROM outbox o JOIN generations g ON g.id = o.generation_id
		 WHERE `+scope, tenantID).Scan(&inv.OutboxRows); err != nil {
		return inv, fmt.Errorf("count outbox rows: %w", err)
	}

	// gpu_ms_total is maintained incrementally (each outcome adds its attempt's
	// time, a replaced estimate adds the difference). If any of those paths
	// double-counted or skipped one, the total and the sum part ways.
	rows, err = s.pool.Query(ctx, `
		SELECT g.id FROM generations g
		  LEFT JOIN generation_attempts a ON a.generation_id = g.id
		 WHERE `+scope+`
		 GROUP BY g.id, g.gpu_ms_total
		HAVING g.gpu_ms_total <> COALESCE(sum(a.gpu_ms), 0)
		 LIMIT 10`, tenantID)
	if err != nil {
		return inv, fmt.Errorf("compare gpu totals: %w", err)
	}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return inv, fmt.Errorf("scan gpu mismatch: %w", err)
		}
		inv.GPUMismatches = append(inv.GPUMismatches, id)
	}
	return inv, rows.Err()
}
