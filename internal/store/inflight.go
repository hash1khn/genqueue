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
