package serverapp

import (
	"strconv"

	"github.com/dexadata/dexaflow/internal/config"
)

// statementTimeoutWarnings names a statement timeout the scheduler shares:
// database.statement_timeout_ms bounds the main pool, and a scheduler without
// a pool of its own (no lease fencing, no database.scheduler_max_conns) runs
// its tick, reapers and janitors there, so a slow one of their queries is
// cancelled at the API's bound and the tick that ran it fails.
func statementTimeoutWarnings(cfg *config.ServerConfig) []configWarning {
	db := cfg.Database
	if db.StatementTimeoutMS <= 0 || !cfg.Scheduler.Enabled || cfg.Scheduler.LeaseFencing || db.SchedulerMaxConns > 0 {
		return nil
	}
	return []configWarning{{
		Msg:   "database.statement_timeout_ms is set while the scheduler shares the main pool (no scheduler.lease_fencing, no database.scheduler_max_conns): its tick and reaper queries are cancelled at the same bound as the API's; set database.scheduler_max_conns or turn lease fencing on",
		Key:   "database.statement_timeout_ms",
		Value: strconv.Itoa(db.StatementTimeoutMS),
	}}
}
