package config_test

import (
	"testing"

	"github.com/dexadata/dexaflow/internal/config"
)

// The dispatch client keeps client-go's limits (QPS 5, burst 10), and
// maintenance gets its own client of 100 QPS and a burst of 200 by default
// (ADR 0115 section 6), so the sweep's deletes never take a token pod
// creation needs. A zero maintenance QPS still means "share the dispatch
// client".
func TestKubeClientDefaults(t *testing.T) {
	c, err := config.LoadServer("", nil)
	if err != nil {
		t.Fatalf("LoadServer: %v", err)
	}
	k := c.Executor.KubeClient
	if k.QPS != 5 || k.Burst != 10 {
		t.Errorf("dispatch client limits = qps %v burst %d, want client-go's 5/10", k.QPS, k.Burst)
	}
	if k.MaintenanceQPS != 100 || k.MaintenanceBurst != 200 {
		t.Errorf("maintenance limits = qps %v burst %d, want a separate client at 100/200", k.MaintenanceQPS, k.MaintenanceBurst)
	}
	if k.ExchangeQPS != 0 || k.ExchangeBurst != 0 {
		t.Errorf("exchange limits = qps %v burst %d, want 0/0 (the dispatch limits)", k.ExchangeQPS, k.ExchangeBurst)
	}
}

// MaintenanceRate is the refill rate of the bucket the maintenance work
// spends: its own client's QPS when set, the dispatch client's when shared,
// and client-go's 5 for a non-positive dispatch QPS.
func TestKubeClientMaintenanceRate(t *testing.T) {
	cases := []struct {
		k    config.KubeClientSection
		want float64
	}{
		{config.KubeClientSection{QPS: 5, MaintenanceQPS: 100}, 100},
		{config.KubeClientSection{QPS: 50, MaintenanceQPS: 0}, 50},
		{config.KubeClientSection{QPS: 0, MaintenanceQPS: 0}, 5},
	}
	for _, c := range cases {
		if got := c.k.MaintenanceRate(); got != c.want {
			t.Errorf("MaintenanceRate(%+v) = %v, want %v", c.k, got, c.want)
		}
	}
}

// The token exchange's client takes its own limits when ExchangeQPS is set,
// and the dispatch limits otherwise, as before the setting existed (#1623).
func TestKubeClientExchangeLimits(t *testing.T) {
	k := config.KubeClientSection{QPS: 50, Burst: 100, MaintenanceQPS: 20, MaintenanceBurst: 40}
	if got := k.ExchangeLimits(); got.QPS != 50 || got.Burst != 100 {
		t.Errorf("unset exchange limits = %v/%d, want the dispatch 50/100", got.QPS, got.Burst)
	}
	k.ExchangeQPS = 30
	if got := k.ExchangeLimits(); got.QPS != 30 || got.Burst != 100 {
		t.Errorf("exchange QPS alone = %v/%d, want 30 with the dispatch burst 100", got.QPS, got.Burst)
	}
	k.ExchangeBurst = 60
	if got := k.ExchangeLimits(); got.QPS != 30 || got.Burst != 60 {
		t.Errorf("exchange limits = %v/%d, want 30/60", got.QPS, got.Burst)
	}
}

// Every limit is reachable from the environment under both names, the current
// DEXAFLOW_* and the pre-rename LEOFLOW_*.
func TestKubeClientLimitsBindFromEnv(t *testing.T) {
	t.Setenv("DEXAFLOW_EXECUTOR_KUBE_CLIENT_QPS", "50")
	t.Setenv("DEXAFLOW_EXECUTOR_KUBE_CLIENT_BURST", "100")
	t.Setenv("LEOFLOW_EXECUTOR_KUBE_CLIENT_MAINTENANCE_QPS", "20.5")
	t.Setenv("LEOFLOW_EXECUTOR_KUBE_CLIENT_MAINTENANCE_BURST", "40")
	t.Setenv("DEXAFLOW_EXECUTOR_KUBE_CLIENT_EXCHANGE_QPS", "30")
	t.Setenv("LEOFLOW_EXECUTOR_KUBE_CLIENT_EXCHANGE_BURST", "60")
	c, err := config.LoadServer("", nil)
	if err != nil {
		t.Fatalf("LoadServer: %v", err)
	}
	k := c.Executor.KubeClient
	if k.QPS != 50 || k.Burst != 100 {
		t.Errorf("DEXAFLOW_EXECUTOR_KUBE_CLIENT_QPS/_BURST did not bind: got qps %v burst %d", k.QPS, k.Burst)
	}
	if k.MaintenanceQPS != 20.5 || k.MaintenanceBurst != 40 {
		t.Errorf("LEOFLOW_EXECUTOR_KUBE_CLIENT_MAINTENANCE_QPS/_BURST did not bind: got qps %v burst %d", k.MaintenanceQPS, k.MaintenanceBurst)
	}
	if k.ExchangeQPS != 30 || k.ExchangeBurst != 60 {
		t.Errorf("KUBE_CLIENT_EXCHANGE_QPS/_BURST did not bind: got qps %v burst %d", k.ExchangeQPS, k.ExchangeBurst)
	}
}
