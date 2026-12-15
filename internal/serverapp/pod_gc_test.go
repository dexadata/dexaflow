package serverapp

import (
	"strings"
	"testing"

	"github.com/dexadata/dexaflow/internal/config"
)

// The server defaults split the clients: maintenance gets its own token
// bucket (ADR 0115 section 6).
func TestServerDefaultsGiveMaintenanceItsOwnClient(t *testing.T) {
	cfg, err := config.LoadServer("", nil)
	if err != nil {
		t.Fatalf("LoadServer: %v", err)
	}
	clients, err := newK8sClients(testBaseConfig(), cfg.Executor.KubeClient)
	if err != nil {
		t.Fatalf("newK8sClients: %v", err)
	}
	d, m := limiterOf(t, clients.dispatch), limiterOf(t, clients.maintenance)
	if d == m {
		t.Fatal("with the server defaults, maintenance shares the dispatch client's limiter")
	}
	if d.QPS() != 5 || m.QPS() != 100 {
		t.Errorf("dispatch QPS %v, maintenance QPS %v; want 5 and 100", d.QPS(), m.QPS())
	}
}

// The per-sweep budget is the configured share of what the maintenance
// bucket refills in one sweep interval: 1800 deletes per 30 s at the
// defaults, 90 on a shared client of 5 QPS.
func TestPodGCBudget(t *testing.T) {
	cfg, err := config.LoadServer("", nil)
	if err != nil {
		t.Fatalf("LoadServer: %v", err)
	}
	if got := podGCBudget(cfg.Executor, reconcileInterval); got != 1800 {
		t.Errorf("budget at the defaults = %d, want 1800", got)
	}
	cfg.Executor.KubeClient.MaintenanceQPS = 0
	if got := podGCBudget(cfg.Executor, reconcileInterval); got != 90 {
		t.Errorf("budget on a shared 5 QPS client = %d, want 90", got)
	}
}

// Sharing the dispatch client is still allowed, with a warning that the
// collection's budget then comes out of dispatch.
func TestSharedMaintenanceClientWarns(t *testing.T) {
	if got := maintenanceClientWarnings(config.KubeClientSection{QPS: 5, MaintenanceQPS: 100}); len(got) != 0 {
		t.Errorf("warnings with a separate client = %v, want none", got)
	}
	got := maintenanceClientWarnings(config.KubeClientSection{QPS: 5})
	if len(got) != 1 || got[0].Key != "executor.kube_client.maintenance_qps" || !strings.Contains(got[0].Msg, "dispatch") {
		t.Errorf("warnings with a shared client = %+v, want one naming executor.kube_client.maintenance_qps and dispatch", got)
	}
}

// The sweep options carry the configuration to the reconciler.
func TestSweepOptionsFromConfig(t *testing.T) {
	cfg, err := config.LoadServer("", nil)
	if err != nil {
		t.Fatalf("LoadServer: %v", err)
	}
	o := newSweepOptions(cfg.Executor, nil, nil)
	if o.gcBudget != 1800 || o.gcWorkers != 4 {
		t.Errorf("sweep options = budget %d workers %d, want 1800 and 4", o.gcBudget, o.gcWorkers)
	}
}
