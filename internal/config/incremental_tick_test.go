package config

import (
	"strings"
	"testing"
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
