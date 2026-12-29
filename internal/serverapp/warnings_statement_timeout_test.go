package serverapp

import (
	"testing"

	"github.com/dexadata/dexaflow/internal/config"
)

// A statement timeout bounds the main pool, so a scheduler that shares it (no
// lease fencing, no scheduler_max_conns) has its tick and reaper queries
// cancelled at the API's bound. Boot names that; a scheduler on a pool of its
// own, or a process that runs no scheduler, is quiet.
func TestStatementTimeoutWarningWhenTheSchedulerSharesTheMainPool(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name               string
		timeout, schedPool int
		enabled, fencing   bool
		want               bool
	}{
		{name: "shared main pool", timeout: 30000, enabled: true, want: true},
		{name: "fenced pool", timeout: 30000, enabled: true, fencing: true},
		{name: "scheduler pool", timeout: 30000, enabled: true, schedPool: 4},
		{name: "no scheduler", timeout: 30000},
		{name: "no timeout", enabled: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := &config.ServerConfig{}
			cfg.Database.StatementTimeoutMS = tc.timeout
			cfg.Database.SchedulerMaxConns = tc.schedPool
			cfg.Scheduler.Enabled = tc.enabled
			cfg.Scheduler.LeaseFencing = tc.fencing
			ws := statementTimeoutWarnings(cfg)
			if got := len(ws) == 1 && ws[0].Key == "database.statement_timeout_ms"; got != tc.want {
				t.Errorf("warnings = %v, want one for database.statement_timeout_ms: %v", keysOf(ws), tc.want)
			}
		})
	}
}
