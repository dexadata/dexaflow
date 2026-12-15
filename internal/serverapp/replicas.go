package serverapp

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/dexadata/dexaflow/internal/storage"
)

// replicaBeat is how often a replica records itself in the control plane
// replica registry: well inside storage.ReplicaWindow, so a live replica is
// never missed by the callback gate.
const replicaBeat = 15 * time.Second

// replicaCapabilities is what this release handles that an older one does
// not, as the replica registry records it (ADR 0113, section 6).
var replicaCapabilities = []string{storage.CapabilityDagCallbacks}

// replicaRecorder records a replica's release and capabilities.
type replicaRecorder interface {
	Record(ctx context.Context, replica, release string, capabilities []string) error
}

// heartbeatReplica records this replica now and every interval until ctx
// ends. A failed record is logged and retried on the next beat: until it
// lands, the replica may be missing from the registry, which can only open
// the callback gate early if every other replica is of this release too.
func heartbeatReplica(ctx context.Context, rec replicaRecorder, replica, release string, every time.Duration, logger *slog.Logger) {
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		if err := rec.Record(ctx, replica, release, replicaCapabilities); err != nil && ctx.Err() == nil {
			logger.Warn("recording this replica in the control plane registry", "replica", replica, "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// replicaName names this process in the replica registry: the host name (the
// pod name on Kubernetes) and the process id, so two processes on one host
// are two replicas.
func replicaName() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "unknown-host"
	}
	return fmt.Sprintf("%s/%d", host, os.Getpid())
}
