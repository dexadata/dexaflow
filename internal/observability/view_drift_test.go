package observability

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/dexadata/dexaflow/internal/scheduler"
)

var _ scheduler.ViewDriftRecorder = (*Metrics)(nil)

// The incremental tick's drift (ADR 0115 sections 3 and 4): the resync's by
// field, shadow mode's by kind. Drift is a bug, so both are counters an
// alert can hold at zero.
func TestViewDriftCounters(t *testing.T) {
	m := NewMetrics(prometheus.NewRegistry())
	m.RecordSchedulerResyncDrift("states")
	m.RecordSchedulerResyncDrift("states")
	m.RecordSchedulerShadowDrift("plan_missed")
	if got := counterValue(t, m.SchedulerResyncDrift.WithLabelValues("states")); got != 2 {
		t.Errorf("resync drift{field=states} = %v, want 2", got)
	}
	if got := counterValue(t, m.SchedulerShadowDrift.WithLabelValues("plan_missed")); got != 1 {
		t.Errorf("shadow drift{kind=plan_missed} = %v, want 1", got)
	}
	var nilMetrics *Metrics
	nilMetrics.RecordSchedulerResyncDrift("states")
	nilMetrics.RecordSchedulerShadowDrift("view")
}
