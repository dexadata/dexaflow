package storage

import (
	"context"
	"fmt"
)

// FailStoppedTenantTaskInstances fails the queued and running task instances
// of the tenant while it is suspended in stop mode, and returns how many it
// failed (scheduler.TenantStopper, #2181). Once the suspension is lifted or
// changed to another mode it fails nothing.
func (s *SchedulerStore) FailStoppedTenantTaskInstances(ctx context.Context, tenantID string) (int64, error) {
	tid, err := parseUUID(tenantID)
	if err != nil {
		return 0, err
	}
	n, err := s.q.FailStoppedTenantTaskInstances(ctx, tid)
	if err != nil {
		return 0, fmt.Errorf("failing the task instances of a stopped tenant: %w", err)
	}
	return n, nil
}
