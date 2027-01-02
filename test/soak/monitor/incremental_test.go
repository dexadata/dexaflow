package main

import (
	"math"
	"strings"
	"testing"
	"time"
)

// TestParseCountersReadsTheIncrementalTickFamilies pins the scrape of the
// families ADR 0115 publishes: both drift counters summed across their labels
// and the two scheduler decisions the soak reports.
func TestParseCountersReadsTheIncrementalTickFamilies(t *testing.T) {
	const page = `dexaflow_scheduler_shadow_drift_total{kind="plan_missed"} 2
dexaflow_scheduler_shadow_drift_total{kind="view"} 1
dexaflow_scheduler_resync_drift_total{field="state"} 4
dexaflow_scheduler_decisions_total{decision_type="database_failover"} 1
dexaflow_scheduler_decisions_total{decision_type="view_not_ready"} 7
dexaflow_scheduler_decisions_total{decision_type="run_started"} 99
leoflow_scheduler_shadow_drift_total{kind="view"} 1
`
	sc := parseCounters(strings.NewReader(page))
	if sc.ShadowDrift != 3 || sc.ResyncDrift != 4 {
		t.Errorf("drift = shadow %v resync %v, want 3 and 4", sc.ShadowDrift, sc.ResyncDrift)
	}
	if sc.Failovers != 1 || sc.ViewNotReady != 7 {
		t.Errorf("decisions = failover %v view_not_ready %v, want 1 and 7 (no other decision type)", sc.Failovers, sc.ViewNotReady)
	}
}

// TestParseCountersAbsentIncrementalFamiliesAreZero pins that a page read from
// a control plane with nothing to report gives zero drift (an unincremented
// CounterVec has no series).
func TestParseCountersAbsentIncrementalFamiliesAreZero(t *testing.T) {
	sc := parseCounters(strings.NewReader("dexaflow_scheduler_step_downs_total 0\n"))
	if sc.ShadowDrift != 0 || sc.ResyncDrift != 0 {
		t.Errorf("scraped = %+v, want zero drift", sc)
	}
}

// shadowChecker is a checker for --incremental-tick shadow.
func shadowChecker() *checker {
	o := defaultOptions()
	o.incrementalTick = "shadow"
	return newChecker(o)
}

// incrementalSample is a healthy sample of a live shadow leader, elapsed past
// the start-up grace, with the plan feed switch set.
func incrementalSample(at time.Time, shadow, resync float64) sample {
	s := healthySample()
	s.At = at
	s.ElapsedS = (incrementalGrace + 10*time.Minute).Seconds()
	s.ShadowDrift, s.ResyncDrift = metric(shadow), metric(resync)
	s.PlanFeed = true
	return s
}

func checkHits(vs []violation, name string) (n int, value float64) {
	for _, v := range vs {
		if v.Check == name {
			n++
			value += v.Value
		}
	}
	return n, value
}

// TestViewDriftIsReportedPerEventAcrossRestarts pins that every new drift is a
// violation, once: a counter that stays put is not re-reported, and a lower
// reading (the control plane restarted, its counters began again) counts what
// the new process saw.
func TestViewDriftIsReportedPerEventAcrossRestarts(t *testing.T) {
	c := shadowChecker()
	t0 := time.Now()
	steps := []struct {
		shadow, resync float64
		want           float64
	}{
		{0, 0, 0},
		{2, 0, 2},
		{2, 0, 0},
		{2, 1, 1},
		{1, 0, 1}, // restart: the new process counted one
		{1, 0, 0},
	}
	var total float64
	for i, st := range steps {
		vs := c.Check(incrementalSample(t0.Add(time.Duration(i)*10*time.Second), st.shadow, st.resync))
		n, v := checkHits(vs, "view_drift")
		if v != st.want || (st.want == 0) != (n == 0) {
			t.Errorf("step %d (shadow %v resync %v): view_drift %d violations worth %v, want %v", i, st.shadow, st.resync, n, v, st.want)
		}
		total += st.want
	}
	if c.DriftTotal() != total {
		t.Errorf("DriftTotal = %v, want %v", c.DriftTotal(), total)
	}
}

// TestViewDriftHoldsInsideAFaultWindow pins that a declared fault never
// excuses drift: a restart may cost the view a reload, never a wrong plan.
func TestViewDriftHoldsInsideAFaultWindow(t *testing.T) {
	c := shadowChecker()
	t0 := time.Now()
	ws := []faultWindow{{Kind: "pgrestart", Start: t0.Add(-time.Minute), End: t0.Add(time.Minute)}}
	s := incrementalSample(t0, 0, 0)
	c.CheckInWindows(&s, ws)
	s = incrementalSample(t0.Add(10*time.Second), 1, 0)
	if n, _ := checkHits(c.CheckInWindows(&s, ws), "view_drift"); n != 1 {
		t.Errorf("view_drift inside a pgrestart window: %d violations, want 1", n)
	}
}

// TestViewDriftIsOffWithTheFullTick pins that a run of the default tick does
// not judge counters the leader never feeds.
func TestViewDriftIsOffWithTheFullTick(t *testing.T) {
	o := defaultOptions()
	o.incrementalTick = "off"
	c := newChecker(o)
	s := incrementalSample(time.Now(), 5, 5)
	s.PlanFeed = false
	vs := c.Check(s)
	for _, name := range []string{"view_drift", "incremental_tick_inactive"} {
		if n, _ := checkHits(vs, name); n != 0 {
			t.Errorf("%s with --incremental-tick off: %d violations, want 0", name, n)
		}
	}
}

// TestViewDriftSkipsAnUnreadPage pins that a failed scrape (NaN) is no
// reading: it neither fires nor moves the baseline.
func TestViewDriftSkipsAnUnreadPage(t *testing.T) {
	c := shadowChecker()
	t0 := time.Now()
	c.Check(incrementalSample(t0, 1, 0))
	nan := incrementalSample(t0.Add(10*time.Second), math.NaN(), math.NaN())
	if n, _ := checkHits(c.Check(nan), "view_drift"); n != 0 {
		t.Errorf("view_drift on an unread page: %d violations, want 0", n)
	}
	if n, v := checkHits(c.Check(incrementalSample(t0.Add(20*time.Second), 2, 0)), "view_drift"); n != 1 || v != 1 {
		t.Errorf("view_drift after the unread page: %d violations worth %v, want 1 worth 1", n, v)
	}
}

// TestIncrementalTickInactiveWhenThePlanFeedIsMissing pins the guard against a
// soak that claims shadow and runs the full tick: past the grace, a sample
// with the plan feed switch off is reported, once per gap, and a sample whose
// read failed is no reading.
func TestIncrementalTickInactiveWhenThePlanFeedIsMissing(t *testing.T) {
	c := shadowChecker()
	t0 := time.Now()
	missing := func(i int) sample {
		s := incrementalSample(t0.Add(time.Duration(i)*10*time.Second), 0, 0)
		s.PlanFeed = false
		return s
	}
	if n, _ := checkHits(c.Check(missing(0)), "incremental_tick_inactive"); n != 1 {
		t.Fatalf("first sample without the plan feed: %d violations, want 1", n)
	}
	if n, _ := checkHits(c.Check(missing(1)), "incremental_tick_inactive"); n != 0 {
		t.Errorf("the same gap reported again: %d violations, want 0", n)
	}
	c.Check(incrementalSample(t0.Add(20*time.Second), 0, 0))
	failed := missing(3)
	failed.SampleError = "plan feed switch: timeout"
	if n, _ := checkHits(c.Check(failed), "incremental_tick_inactive"); n != 0 {
		t.Errorf("a sample whose read failed: %d violations, want 0", n)
	}
	if n, _ := checkHits(c.Check(missing(3)), "incremental_tick_inactive"); n != 1 {
		t.Errorf("a new gap after the gauge came back: %d violations, want 1", n)
	}
}

// TestIncrementalTickInactiveWaitsOutStartAndFaults pins the grace: a leader
// that just booted, or just came back from a declared fault, may still be
// waiting for older transactions before it loads its view.
func TestIncrementalTickInactiveWaitsOutStartAndFaults(t *testing.T) {
	c := shadowChecker()
	t0 := time.Now()
	early := incrementalSample(t0, 0, 0)
	early.PlanFeed, early.ElapsedS = false, 30
	if n, _ := checkHits(c.Check(early), "incremental_tick_inactive"); n != 0 {
		t.Errorf("30 s after the start: %d violations, want 0", n)
	}
	ws := []faultWindow{{Kind: "restart", Start: t0.Add(time.Minute), End: t0.Add(2 * time.Minute)}}
	// The last sample the window (with its recovery budget) covers.
	in := incrementalSample(t0.Add(2*time.Minute+defaultOptions().recoveryBudget-time.Second), 0, 0)
	in.PlanFeed = false
	c.CheckInWindows(&in, ws)
	if !in.InFaultWindow {
		t.Fatal("fixture: the sample meant to be in the window is not")
	}
	after := incrementalSample(in.At.Add(incrementalGrace/2), 0, 0)
	after.PlanFeed = false
	if n, _ := checkHits(c.CheckInWindows(&after, ws), "incremental_tick_inactive"); n != 0 {
		t.Errorf("inside the grace after a fault: %d violations, want 0", n)
	}
	late := incrementalSample(after.At.Add(incrementalGrace), 0, 0)
	late.PlanFeed = false
	if n, _ := checkHits(c.CheckInWindows(&late, ws), "incremental_tick_inactive"); n != 1 {
		t.Errorf("past the grace after a fault: %d violations, want 1", n)
	}
}

// TestValidateRefusesAnUnknownIncrementalTick pins the flag's values.
func TestValidateRefusesAnUnknownIncrementalTick(t *testing.T) {
	o := options{dbURL: "postgres://x", interval: time.Second, duration: time.Minute, maxDuration: time.Hour,
		metricsURL: "http://127.0.0.1:1", slotJudgeLag: time.Minute, incrementalTick: "shdow"}
	if err := o.validate(); err == nil {
		t.Error("validate accepted --incremental-tick shdow")
	}
	o.incrementalTick = "shadow"
	if err := o.validate(); err != nil {
		t.Errorf("validate refused --incremental-tick shadow: %v", err)
	}
}
