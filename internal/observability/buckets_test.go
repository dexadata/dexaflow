package observability

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// histogramUpperBound returns the largest finite bucket bound of the named
// histogram family after one observation.
func histogramUpperBound(t *testing.T, reg *prometheus.Registry, name string) float64 {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, mf := range mfs {
		if mf.GetName() != name || mf.GetType() != dto.MetricType_HISTOGRAM {
			continue
		}
		var top float64
		for _, b := range mf.GetMetric()[0].GetHistogram().GetBucket() {
			top = max(top, b.GetUpperBound())
		}
		return top
	}
	t.Fatalf("histogram %s not gathered", name)
	return 0
}

// Tasks run for minutes and pods wait in Pending for minutes too: with the
// client default buckets (5 ms to 10 s) every observation landed in +Inf and
// any quantile read the top bucket. Each family's buckets reach the range its
// observations live in.
func TestDurationHistogramsCoverTheirRange(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := NewMetrics(reg)
	touchAll(m)
	m.DispatchLatency.Observe(1)
	for name, atLeast := range map[string]float64{
		"dexaflow_task_duration_seconds":              6 * 3600,
		"dexaflow_task_cold_start_seconds":            600,
		"dexaflow_pod_pending_duration_seconds":       600,
		"dexaflow_task_pod_creation_duration_seconds": 60,
		"dexaflow_dispatch_latency_seconds":           60,
	} {
		if got := histogramUpperBound(t, reg, name); got < atLeast {
			t.Errorf("%s: top bucket %vs, want at least %vs", name, got, atLeast)
		}
	}
}
