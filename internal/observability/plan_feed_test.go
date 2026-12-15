package observability

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// The plan feed's health (ADR 0115 section 2): the age of the watermark's
// xmin and the feed's rows. A process whose tick does not read the feed
// (incremental_tick off) serves neither.
func TestPlanFeedGauges(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := NewMetrics(reg)
	for _, name := range []string{"dexaflow_scheduler_plan_feed_xmin_age_seconds", "dexaflow_scheduler_plan_feed_rows"} {
		if v, ok := gaugeValue(t, reg, name); ok {
			t.Fatalf("a fresh registry serves %s %v", name, v)
		}
	}
	m.SetPlanFeedXminAge(90 * time.Second)
	m.SetPlanFeedRows(1234)
	if v, ok := gaugeValue(t, reg, "dexaflow_scheduler_plan_feed_xmin_age_seconds"); !ok || v != 90 {
		t.Errorf("xmin age = %v (served %v), want 90", v, ok)
	}
	if v, ok := gaugeValue(t, reg, "dexaflow_scheduler_plan_feed_rows"); !ok || v != 1234 {
		t.Errorf("rows = %v (served %v), want 1234", v, ok)
	}
	var nilMetrics *Metrics
	nilMetrics.SetPlanFeedXminAge(time.Second)
	nilMetrics.SetPlanFeedRows(1)
}
