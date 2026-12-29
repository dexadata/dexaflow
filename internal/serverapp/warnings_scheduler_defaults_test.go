package serverapp

import (
	"slices"
	"strings"
	"testing"

	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/domain"
)

// clusterDefaults is a Kubernetes server with the values the chart's cluster
// profile renders (#2323).
func clusterDefaults() *config.ServerConfig {
	cfg := &config.ServerConfig{}
	cfg.Executor.Type = "kubernetes"
	cfg.Scheduler.LeaseFencing = true
	cfg.Scheduler.Dispatch.BufferSize = 512
	cfg.Scheduler.Dispatch.Workers = 16
	cfg.Executor.PendingTimeoutSeconds = 900
	cfg.Scheduler.Alerts.BlockPrivateDestinations = true
	return cfg
}

// A release installed before 0.5.10 keeps the legacy profile on every
// upgrade, so it runs the server defaults the cluster profile replaced. Boot
// names each one, so the operator learns what the profile would change.
func TestSchedulerDefaultWarningsNameTheLegacyDefaults(t *testing.T) {
	t.Parallel()
	cfg := &config.ServerConfig{}
	cfg.Executor.Type = "kubernetes"
	cfg.Tenancy.Mode = domain.TenancyMulti
	got := keysOf(schedulerDefaultWarnings(cfg))
	want := []string{
		"scheduler.lease_fencing",
		"scheduler.dispatch.buffer_size",
		"executor.pending_timeout_seconds",
		"scheduler.alerts.block_private_destinations",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("warned keys %v, want %v", got, want)
	}
	for _, w := range schedulerDefaultWarnings(cfg) {
		if !strings.Contains(w.Msg, "profile: cluster") {
			t.Errorf("%s: message %q does not point at the chart's cluster profile", w.Key, w.Msg)
		}
	}
}

func TestSchedulerDefaultWarningsQuietUnderTheClusterProfile(t *testing.T) {
	t.Parallel()
	cfg := clusterDefaults()
	cfg.Tenancy.Mode = domain.TenancyMulti
	if ws := schedulerDefaultWarnings(cfg); len(ws) != 0 {
		t.Errorf("warnings %v under the cluster profile's values, want none", keysOf(ws))
	}
}

// The alert egress guard matters when tenants that do not trust each other
// share the server; a single tenant install writes its own alert URLs.
func TestSchedulerDefaultWarningsAlertGuardOnlyWhenMultiTenant(t *testing.T) {
	t.Parallel()
	cfg := clusterDefaults()
	cfg.Scheduler.Alerts.BlockPrivateDestinations = false
	if ws := schedulerDefaultWarnings(cfg); len(ws) != 0 {
		t.Errorf("single tenant: warnings %v, want none", keysOf(ws))
	}
	cfg.Tenancy.Mode = domain.TenancyMulti
	if got := keysOf(schedulerDefaultWarnings(cfg)); !slices.Equal(got, []string{"scheduler.alerts.block_private_destinations"}) {
		t.Errorf("multi tenant: warned keys %v, want the alert guard", got)
	}
}

// Lite and the subprocess executor run one process on one host: no standby,
// no pods, so none of these defaults applies.
func TestSchedulerDefaultWarningsOnlyForKubernetes(t *testing.T) {
	t.Parallel()
	cfg := &config.ServerConfig{}
	cfg.Executor.Type = "subprocess"
	cfg.Tenancy.Mode = domain.TenancyMulti
	if ws := schedulerDefaultWarnings(cfg); len(ws) != 0 {
		t.Errorf("subprocess executor: warnings %v, want none", keysOf(ws))
	}
}
