package store

import (
	"context"
	"fmt"
)

// inFlightStatuses are the statuses that hold one of a tenant's max_in_flight
// slots: the job has been admitted and hasn't finished.
const inFlightStatuses = `('queued', 'retry_scheduled', 'running')`

// CountInFlight is the authoritative number of the tenant's jobs in flight.
// Admission normally reads a Redis counter instead (one atomic check, no
// Postgres load); this is the fallback when Redis is unreachable.
func (s *Store) CountInFlight(ctx context.Context, tenantID string) (int, error) {
	var n int
	err := s.pool.QueryRow(ctx, `
		SELECT count(*) FROM generations
		 WHERE tenant_id = $1 AND status IN `+inFlightStatuses, tenantID,
	).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("count in-flight jobs: %w", err)
	}
	return n, nil
}

// InFlightCounts is CountInFlight for every tenant with at least one job in
// flight, for the reconciler's counter resync. A tenant missing from the map
// has none.
func (s *Store) InFlightCounts(ctx context.Context) (map[string]int, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT tenant_id, count(*) FROM generations
		 WHERE status IN `+inFlightStatuses+`
		 GROUP BY tenant_id`)
	if err != nil {
		return nil, fmt.Errorf("count in-flight jobs: %w", err)
	}
	defer rows.Close()
	counts := map[string]int{}
	for rows.Next() {
		var (
			tenant string
			n      int
		)
		if err := rows.Scan(&tenant, &n); err != nil {
			return nil, fmt.Errorf("scan in-flight count: %w", err)
		}
		counts[tenant] = n
	}
	return counts, rows.Err()
}
