package serverapp

import (
	"log/slog"

	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/observability"
	"github.com/dexadata/dexaflow/internal/planfeed"
	"github.com/dexadata/dexaflow/internal/scheduler"
	"github.com/dexadata/dexaflow/internal/storage"
)

// wireIncrementalTick sets the scheduler's tick from
// scheduler.incremental_tick (ADR 0115). Off keeps the full tick and wires
// nothing. Shadow and on read through the plan_changes feed on pg, which must
// be the primary's term-fenced scheduler pool (validation refuses either mode
// without scheduler.lease_fencing); a failover the feed detects runs the
// scheduler's failover hooks (Scheduler.OnDatabaseFailover). It returns the
// source, nil when off.
func wireIncrementalTick(sec config.SchedulerSection, sched *scheduler.Scheduler, pg *storage.Postgres, store *storage.SchedulerStore, logger *slog.Logger, metrics *observability.Metrics) *planfeed.Source {
	mode := scheduler.IncrementalMode(sec.IncrementalTickMode())
	if mode == scheduler.IncrementalOff {
		return nil
	}
	var rec planfeed.Recorder
	if metrics != nil {
		rec = metrics
	}
	feed := planfeed.New(storage.NewPlanFeedStore(pg), rec)
	feed.SetLogger(logger)
	feed.OnFailover(sched.DatabaseFailover)
	src := planfeed.NewSource(feed, store)
	sched.SetIncrementalTick(mode, src)
	sched.SetResyncInterval(sec.ResyncInterval)
	logger.Info("the scheduler reads active runs through the plan_changes feed (scheduler.incremental_tick, ADR 0115)",
		"config_key", "scheduler.incremental_tick", "value", mode)
	return src
}
