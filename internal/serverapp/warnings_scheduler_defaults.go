package serverapp

import (
	"strconv"

	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/domain"
)

// clusterProfileHint ends every warning of schedulerDefaultWarnings: the
// chart's cluster profile (#2323) sets each of these values, and a release
// installed before 0.5.10 keeps the legacy profile on every upgrade unless
// its values name a profile.
const clusterProfileHint = "; with the Helm chart, set profile: cluster (read the 0.5.10 version notes first) or set this value on its own"

// schedulerDefaultWarnings names the server defaults a Kubernetes scheduler
// runs with when nothing sets the values the chart's cluster profile renders.
// They are the defaults of releases before the profile existed, and the chart
// keeps them under the legacy profile, which an upgrade of such a release
// inherits without a word. Each one leaves out a fix of a reliability or
// security review, so boot says so.
func schedulerDefaultWarnings(cfg *config.ServerConfig) []configWarning {
	if cfg.Executor.Type != "kubernetes" {
		return nil
	}
	var out []configWarning
	if !cfg.Scheduler.LeaseFencing {
		out = append(out, configWarning{
			Msg:   "scheduler.lease_fencing is off: a scheduler that lost its lease can still write until it notices, so a standby (replicaCount 2) and a leader change are not fenced in the database (ADR 0106)" + clusterProfileHint,
			Key:   "scheduler.lease_fencing",
			Value: "false",
		})
	}
	if cfg.Scheduler.Dispatch.BufferSize == 0 {
		out = append(out, configWarning{
			Msg:   "scheduler.dispatch.buffer_size is 0: the tick creates every pod itself at the Kubernetes client's rate, so one wide fan-out delays every tenant's tasks and cron runs (ADR 0031)" + clusterProfileHint,
			Key:   "scheduler.dispatch.buffer_size",
			Value: "0",
		})
	}
	if cfg.Executor.PendingTimeoutSeconds == 0 {
		out = append(out, configWarning{
			Msg:   "executor.pending_timeout_seconds is 0: a task pod no node can take waits in Pending with no bound" + clusterProfileHint,
			Key:   "executor.pending_timeout_seconds",
			Value: strconv.Itoa(cfg.Executor.PendingTimeoutSeconds),
		})
	}
	if cfg.Tenancy.Mode == domain.TenancyMulti && !cfg.Scheduler.Alerts.BlockPrivateDestinations {
		out = append(out, configWarning{
			Msg:   "scheduler.alerts.block_private_destinations is off in a multi-tenant install: an alert URL from a tenant's connection can reach private and metadata addresses from the control plane" + clusterProfileHint,
			Key:   "scheduler.alerts.block_private_destinations",
			Value: "false",
		})
	}
	return out
}
