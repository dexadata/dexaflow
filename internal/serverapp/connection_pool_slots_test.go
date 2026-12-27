package serverapp

import (
	"testing"

	"github.com/dexadata/dexaflow/internal/config"
)

// The register creates connection pools (ADR 0128 item 4) only while pools
// are on and tenants may own them: with pools off no gate reads a pool, and
// with server.pools_read_only the platform sizes every pool, so a pool a
// register created would be a budget outside the tenant's default_pool.
func TestConnectionPoolSlotsFollowsThePoolSwitches(t *testing.T) {
	on, off := true, false
	cases := map[string]struct {
		enabled  *bool
		readOnly bool
		want     int
	}{
		"pools on":        {enabled: &on, want: 6},
		"pools off":       {enabled: &off, want: 0},
		"pools read only": {enabled: &on, readOnly: true, want: 0},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			cfg := &config.ServerConfig{}
			cfg.Scheduler.Pools.Enabled = tc.enabled
			cfg.Scheduler.Pools.ConnectionSlots = 6
			cfg.Server.PoolsReadOnly = tc.readOnly
			if got := connectionPoolSlots(cfg); got != tc.want {
				t.Errorf("connectionPoolSlots = %d, want %d", got, tc.want)
			}
		})
	}
}
