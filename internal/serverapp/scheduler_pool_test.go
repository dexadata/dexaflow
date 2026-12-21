package serverapp

import (
	"testing"

	"github.com/dexadata/dexaflow/internal/config"
)

// The dedicated scheduler pool is opened only by a process that runs the
// scheduler, as the docs say: with scheduler.enabled=false the janitors keep
// to the main pool and no extra connections are held.
func TestSchedulerPoolOnlyWhenTheSchedulerRuns(t *testing.T) {
	for _, tc := range []struct {
		enabled bool
		conns   int
		want    int
	}{
		{enabled: true, conns: 4, want: 4},
		{enabled: false, conns: 4, want: 0},
		{enabled: true, conns: 0, want: 0},
	} {
		cfg := &config.ServerConfig{}
		cfg.Scheduler.Enabled = tc.enabled
		cfg.Database.SchedulerMaxConns = tc.conns
		cfg.Database.StatementTimeoutMS = 30000
		got := schedulerDatabase(cfg)
		if got.SchedulerMaxConns != tc.want {
			t.Errorf("scheduler.enabled=%v scheduler_max_conns=%d: pool size %d, want %d", tc.enabled, tc.conns, got.SchedulerMaxConns, tc.want)
		}
		if got.StatementTimeoutMS != 30000 {
			t.Errorf("schedulerDatabase changed statement_timeout_ms to %d", got.StatementTimeoutMS)
		}
	}
}

// The boot connection budget counts only the pools the process opens: an
// API-only pod with scheduler_max_conns set opens no scheduler pool, and a
// role that does not serve the scheduler side opens no agent pool (#1620).
func TestOpenedPoolsCountsOnlyThePoolsTheProcessOpens(t *testing.T) {
	for _, tc := range []struct {
		name             string
		role             string
		enabled          bool
		sched, agent     int
		wantSched, wantA int
	}{
		{name: "all in one with the scheduler", role: "", enabled: true, sched: 20, agent: 10, wantSched: 20, wantA: 10},
		{name: "scheduler off", role: "", enabled: false, sched: 20, agent: 10, wantSched: 0, wantA: 10},
		{name: "api only", role: "api", enabled: true, sched: 20, agent: 10, wantSched: 0, wantA: 0},
	} {
		cfg := &config.ServerConfig{}
		cfg.Server.Role = tc.role
		cfg.Scheduler.Enabled = tc.enabled
		cfg.Database.SchedulerMaxConns = tc.sched
		cfg.Database.AgentMaxConns = tc.agent
		got := openedPools(cfg)
		if got.SchedulerMaxConns != tc.wantSched || got.AgentMaxConns != tc.wantA {
			t.Errorf("%s: scheduler %d agent %d, want %d and %d", tc.name, got.SchedulerMaxConns, got.AgentMaxConns, tc.wantSched, tc.wantA)
		}
	}
}
