package main

import (
	"fmt"
	"math"
	"time"
)

// The incremental tick checks (ADR 0115 section 4). With
// --incremental-tick shadow the leader plans every tick twice, once from its
// kept view and the plan_changes feed and once from a full read, applies the
// full read's plan, and counts each run the two plan differently in
// dexaflow_scheduler_shadow_drift_total. With on it plans from the view and
// counts what each resync repaired in dexaflow_scheduler_resync_drift_total.
// The ADR flips the default only once both stay at zero, so here a drift is a
// violation wherever it happens, inside a fault window too: a restart may make
// the leader reload its view, it may never make the view wrong.
//
// A soak that runs the full tick while claiming to run shadow would pass these
// checks forever, so incremental_tick_inactive also requires the proof that the
// mode is live: the plan_changes switch set into the future, which only a
// leader in shadow or on renews.

// incrementalGrace is how long after the start, or after a declared fault
// window, the plan feed switch may be off: a new leader sets it before it
// waits for older transactions, but the leadership itself may take a lease
// period to change hands, and the switch lapses five minutes after the last
// renewal only.
const incrementalGrace = 3 * time.Minute

// incrementalModes are the values --incremental-tick takes.
var incrementalModes = map[string]bool{"off": true, "shadow": true, "on": true}

// incrementalState is the checker's memory for the incremental tick checks.
type incrementalState struct {
	// lastDrift is the previous reading of shadow plus resync drift; the
	// counters belong to one process, so a lower reading is a restart.
	lastDrift float64
	seenDrift bool
	// driftTotal sums the drift events over the run, across restarts.
	driftTotal float64
	// inactive latches while the switch is off, so one gap is reported
	// once and not on every sample.
	inactive bool
	// lastFault is when the most recent declared fault window ended.
	lastFault time.Time
}

// DriftTotal returns the drift the run saw, across restarts.
func (c *checker) DriftTotal() float64 { return c.inc.driftTotal }

// checkDrift reports every new shadow or resync drift. It holds in fault
// windows and with the API down, as long as the page was read.
func (c *checker) checkDrift(s sample, add addFunc) {
	if c.o.incrementalTick == "" || c.o.incrementalTick == "off" {
		return
	}
	sd, rd := float64(s.ShadowDrift), float64(s.ResyncDrift)
	if math.IsNaN(sd) || math.IsNaN(rd) {
		return
	}
	cur := sd + rd
	since := cur
	if c.inc.seenDrift && cur >= c.inc.lastDrift {
		since = cur - c.inc.lastDrift
	}
	c.inc.lastDrift, c.inc.seenDrift = cur, true
	if since <= 0 {
		return
	}
	c.inc.driftTotal += since
	add("view_drift",
		fmt.Sprintf("the incremental tick (%s) counted %.0f new differences against a full read (shadow %.0f, resync %.0f in this process); drift is a bug: read the leader's warnings in lite.log for the run and field",
			c.o.incrementalTick, since, sd, rd), since, 0)
}

// checkIncrementalActive reports a leader that is not running the mode under
// test: the plan feed switch off, outside the start-up grace and every fault
// window's. It runs only on a sample whose database answered.
func (c *checker) checkIncrementalActive(s sample, add addFunc) {
	if c.o.incrementalTick == "" || c.o.incrementalTick == "off" {
		return
	}
	if s.InFaultWindow {
		c.inc.lastFault = s.At
		return
	}
	if s.ElapsedS < incrementalGrace.Seconds() || s.At.Sub(c.inc.lastFault) < incrementalGrace {
		return
	}
	if s.SampleError != "" {
		return // a read failed: no reading, not a switch that is off
	}
	if s.PlanFeed {
		c.inc.inactive = false
		return
	}
	if c.inc.inactive {
		return
	}
	c.inc.inactive = true
	add("incremental_tick_inactive",
		fmt.Sprintf("--incremental-tick %s, but plan_changes_switch is not set into the future: no leader is keeping the plan feed, so the drift checks cannot fire",
			c.o.incrementalTick), 0, 1)
}
