package storage

import (
	"context"
	"fmt"
	"time"

	"github.com/dexadata/dexaflow/internal/storage/queries"
)

// CapabilityDagCallbacks is the capability a replica reports when it handles
// callback attempts (ADR 0113, section 6).
const CapabilityDagCallbacks = "dag_callbacks"

// ControlPlaneReplicas records which release and capabilities each scheduler
// and API replica runs, and answers whether every replica seen recently
// reports a capability (ADR 0113, section 6).
type ControlPlaneReplicas struct {
	q *queries.Queries
}

// NewControlPlaneReplicas builds the registry over pg.
func NewControlPlaneReplicas(pg *Postgres) *ControlPlaneReplicas {
	return &ControlPlaneReplicas{q: pg.Queries}
}

// Record stores that replica runs release with capabilities, now, and forgets
// the replicas not seen for a day.
func (r *ControlPlaneReplicas) Record(ctx context.Context, replica, release string, capabilities []string) error {
	if capabilities == nil {
		capabilities = []string{}
	}
	if err := r.q.UpsertControlPlaneReplica(ctx, queries.UpsertControlPlaneReplicaParams{
		Replica: replica, Release: release, Capabilities: capabilities,
	}); err != nil {
		return fmt.Errorf("recording the control plane replica: %w", err)
	}
	if err := r.q.PruneControlPlaneReplicas(ctx); err != nil {
		return fmt.Errorf("pruning control plane replicas: %w", err)
	}
	return nil
}

// AllReport reports whether at least one replica was seen within window and
// every replica seen within it reports capability.
func (r *ControlPlaneReplicas) AllReport(ctx context.Context, capability string, window time.Duration) (bool, error) {
	row, err := r.q.ReplicasLackingCapability(ctx, queries.ReplicasLackingCapabilityParams{
		Capability: capability, WindowSeconds: window.Seconds(),
	})
	if err != nil {
		return false, fmt.Errorf("reading the control plane replicas: %w", err)
	}
	return row.Seen > 0 && row.Lacking == 0, nil
}

// ReplicaWindow is how recently a replica must have recorded itself to count
// for a capability: a few of its beats, so a replica that stopped (a finished
// rollout, a crashed pod) stops counting within a minute.
const ReplicaWindow = time.Minute

// CallbacksEnabled reports whether every replica seen within ReplicaWindow
// handles callback attempts (ADR 0113, section 6). It is the scheduler's
// callback gate.
func (r *ControlPlaneReplicas) CallbacksEnabled(ctx context.Context) (bool, error) {
	return r.AllReport(ctx, CapabilityDagCallbacks, ReplicaWindow)
}
