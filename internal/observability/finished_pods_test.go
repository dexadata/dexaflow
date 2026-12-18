package observability

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

// dexaflow_executor_finished_pods reports the finished task pods the last
// sweep saw (ADR 0115 section 6); a fresh registry serves no constant zero.
func TestExecutorFinishedPodsGauge(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := NewMetrics(reg)
	if v, ok := gaugeValue(t, reg, "dexaflow_executor_finished_pods"); ok {
		t.Fatalf("a fresh registry serves dexaflow_executor_finished_pods %v before any sweep", v)
	}
	m.SetExecutorFinishedPods(1500)
	if v, ok := gaugeValue(t, reg, "dexaflow_executor_finished_pods"); !ok || v != 1500 {
		t.Errorf("dexaflow_executor_finished_pods = %v (served %v), want 1500", v, ok)
	}
	var nilMetrics *Metrics
	nilMetrics.SetExecutorFinishedPods(1) // metrics off: a no-op
}

// gaugeValue reads a plain gauge from reg.
func gaugeValue(t *testing.T, reg *prometheus.Registry, name string) (float64, bool) {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, mf := range mfs {
		if mf.GetName() == name && len(mf.GetMetric()) > 0 {
			return mf.GetMetric()[0].GetGauge().GetValue(), true
		}
	}
	return 0, false
}
