package config

import (
	"strings"
	"testing"
	"time"
)

// scheduler.incremental_tick defaults to off, today's tick (ADR 0115
// section 4).
func TestIncrementalTickDefaultsOff(t *testing.T) {
	c, err := LoadServer("", nil)
	if err != nil {
		t.Fatalf("LoadServer: %v", err)
	}
	if got := c.Scheduler.IncrementalTick; got != IncrementalTickOff {
		t.Errorf("incremental_tick = %q, want %q", got, IncrementalTickOff)
	}
}

func TestIncrementalTickEnvBindsUnderBothPrefixes(t *testing.T) {
	for _, prefix := range []string{"DEXAFLOW_", "LEOFLOW_"} {
		t.Run(prefix, func(t *testing.T) {
			t.Setenv(prefix+"SCHEDULER_INCREMENTAL_TICK", "shadow")
			c, err := LoadServer("", nil)
			if err != nil {
				t.Fatalf("LoadServer: %v", err)
			}
			if c.Scheduler.IncrementalTick != IncrementalTickShadow {
				t.Errorf("incremental_tick = %q, want shadow", c.Scheduler.IncrementalTick)
			}
		})
	}
}

// Any value but off, shadow and on fails boot.
func TestIncrementalTickRefusesAnUnknownMode(t *testing.T) {
	c := validServerConfig(t)
	c.Scheduler.IncrementalTick = "fast"
	c.Scheduler.LeaseFencing = true
	err := c.Validate()
	if err == nil || !strings.Contains(err.Error(), "scheduler.incremental_tick") {
		t.Fatalf("Validate() = %v, want an error naming scheduler.incremental_tick", err)
	}
}

// shadow and on need scheduler.lease_fencing: only a term-tagged session is
// fenced in SQL, and the feed's prune and every write planned from a kept
// view rely on that fence (ADR 0115 section 2).
func TestIncrementalTickRequiresLeaseFencing(t *testing.T) {
	for _, mode := range []string{IncrementalTickShadow, IncrementalTickOn} {
		t.Run(mode, func(t *testing.T) {
			c := validServerConfig(t)
			c.Scheduler.IncrementalTick = mode
			err := c.Validate()
			if err == nil || !strings.Contains(err.Error(), "scheduler.lease_fencing") {
				t.Fatalf("Validate() = %v, want an error naming scheduler.lease_fencing", err)
			}
			c.Scheduler.LeaseFencing = true
			if err := c.Validate(); err != nil {
				t.Errorf("with lease fencing: Validate() = %v, want nil", err)
			}
		})
	}
	c := validServerConfig(t)
	c.Scheduler.IncrementalTick = IncrementalTickOff
	if err := c.Validate(); err != nil {
		t.Errorf("off without lease fencing: Validate() = %v, want nil", err)
	}
}

// scheduler.resync_interval defaults to one minute (ADR 0115 section 3).
func TestResyncIntervalDefaultsToAMinute(t *testing.T) {
	c, err := LoadServer("", nil)
	if err != nil {
		t.Fatalf("LoadServer: %v", err)
	}
	if got := c.Scheduler.ResyncInterval; got != time.Minute {
		t.Errorf("resync_interval = %s, want 1m", got)
	}
}

func TestResyncIntervalEnvBindsUnderBothPrefixes(t *testing.T) {
	for _, prefix := range []string{"DEXAFLOW_", "LEOFLOW_"} {
		t.Run(prefix, func(t *testing.T) {
			t.Setenv(prefix+"SCHEDULER_RESYNC_INTERVAL", "30s")
			c, err := LoadServer("", nil)
			if err != nil {
				t.Fatalf("LoadServer: %v", err)
			}
			if c.Scheduler.ResyncInterval != 30*time.Second {
				t.Errorf("resync_interval = %s, want 30s", c.Scheduler.ResyncInterval)
			}
		})
	}
}

// A negative resync interval or one under one second fails boot: the resync
// reads every active run, so a shorter one would cost more than the full
// tick it bounds. 0 reads as the default.
func TestResyncIntervalRefusesLessThanASecond(t *testing.T) {
	for _, d := range []time.Duration{-time.Second, 500 * time.Millisecond} {
		c := validServerConfig(t)
		c.Scheduler.ResyncInterval = d
		err := c.Validate()
		if err == nil || !strings.Contains(err.Error(), "scheduler.resync_interval") {
			t.Errorf("resync_interval %s: Validate() = %v, want an error naming scheduler.resync_interval", d, err)
		}
	}
	for _, d := range []time.Duration{0, time.Second} {
		c := validServerConfig(t)
		c.Scheduler.ResyncInterval = d
		if err := c.Validate(); err != nil {
			t.Errorf("resync_interval %s: Validate() = %v, want nil", d, err)
		}
	}
}
