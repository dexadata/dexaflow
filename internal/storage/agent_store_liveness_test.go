package storage

import (
	"context"
	"testing"

	"github.com/dexadata/dexaflow/internal/auth"
)

// TestIsTaskInstanceLiveUnparsableTokenIsNotLive: a token whose tenant or run
// id is not a UUID names no attempt, so it is reported not live with no error.
// An error would read as an inconclusive check, which delivers secrets.
func TestIsTaskInstanceLiveUnparsableTokenIsNotLive(t *testing.T) {
	s := &ExecutionStore{}
	for _, id := range []auth.AgentIdentity{
		{TenantID: "not-a-uuid", RunID: "00000000-0000-0000-0000-000000000001", TaskID: "t"},
		{TenantID: "00000000-0000-0000-0000-000000000001", RunID: "not-a-uuid", TaskID: "t"},
	} {
		live, err := s.IsTaskInstanceLive(context.Background(), id)
		if err != nil || live {
			t.Errorf("IsTaskInstanceLive(%+v) = %v, %v; want false, nil", id, live, err)
		}
	}
}
