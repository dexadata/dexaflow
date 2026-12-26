package config

import (
	"strings"
	"testing"
)

// scheduler.pools.connection_slots (ADR 0128 item 4): the slots of the pool
// the register creates for a connection a stream reads, when the tenant has
// none. 4 by default; 0 creates none; negative fails boot.

func TestConnectionPoolSlotsDefault(t *testing.T) {
	c, err := LoadServer("", nil)
	if err != nil {
		t.Fatalf("LoadServer: %v", err)
	}
	if c.Scheduler.Pools.ConnectionSlots != 4 {
		t.Errorf("default = %d, want 4", c.Scheduler.Pools.ConnectionSlots)
	}
}

func TestConnectionPoolSlotsEnvBinds(t *testing.T) {
	for _, env := range []string{"DEXAFLOW_SCHEDULER_POOLS_CONNECTION_SLOTS", "LEOFLOW_SCHEDULER_POOLS_CONNECTION_SLOTS"} {
		t.Run(env, func(t *testing.T) {
			t.Setenv(env, "0")
			c, err := LoadServer("", nil)
			if err != nil {
				t.Fatalf("LoadServer: %v", err)
			}
			if c.Scheduler.Pools.ConnectionSlots != 0 {
				t.Errorf("connection_slots = %d, want 0 from %s", c.Scheduler.Pools.ConnectionSlots, env)
			}
		})
	}
}

func TestConnectionPoolSlotsRejectsNegative(t *testing.T) {
	c := validWarmConfig()
	c.Scheduler.Pools.ConnectionSlots = -1
	if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "scheduler.pools.connection_slots") {
		t.Errorf("Validate() = %v, want an error naming scheduler.pools.connection_slots", err)
	}
}
