package serverapp

import (
	"context"
	"log/slog"
	"time"

	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/gatedtick"
	"github.com/dexadata/dexaflow/internal/planfeed"
	"github.com/dexadata/dexaflow/internal/storage"
)

// planFeedJanitorInterval is how often a leader in incremental_tick off
// checks whether its leadership still owes the feed a cleanup pass.
const planFeedJanitorInterval = time.Minute

// planFeedLapser clears the plan_changes switch and prunes what the triggers
// left; *planfeed.Feed implements it.
type planFeedLapser interface {
	Lapse(ctx context.Context) (done bool, err error)
}

// planFeedJanitor is a leader's care of the plan_changes feed while
// scheduler.incremental_tick is off (ADR 0115): after a rollback from shadow
// or on, the switch must not stay set and the rows left must not grow
// forever. It runs one pass per leadership and repeats only while the last
// pass left rows, so a steady off costs one switch write and one empty
// delete per leadership.
type planFeedJanitor struct {
	lapser      planFeedLapser
	leaderSince func() time.Time
	logger      *slog.Logger
	doneFor     time.Time
}

func newPlanFeedJanitor(lapser planFeedLapser, leaderSince func() time.Time, logger *slog.Logger) *planFeedJanitor {
	return &planFeedJanitor{lapser: lapser, leaderSince: leaderSince, logger: logger}
}

// cycle runs a pass when this replica leads and its leadership has not been
// cleaned up yet.
func (j *planFeedJanitor) cycle(ctx context.Context) {
	since := j.leaderSince()
	if since.IsZero() || since.Equal(j.doneFor) {
		return
	}
	done, err := j.lapser.Lapse(ctx)
	if err != nil {
		if !storage.IsStaleLeaderTerm(err) {
			j.logger.Warn("plan feed cleanup failed; retrying next cycle", "err", err)
		}
		return
	}
	if done {
		j.doneFor = since
	}
}

// startPlanFeedJanitor starts the janitor when scheduler.incremental_tick is
// off. pg must be the primary's term-fenced scheduler pool.
func startPlanFeedJanitor(ctx context.Context, sec config.SchedulerSection, pg *storage.Postgres, leaderSince func() time.Time, logger *slog.Logger) bool {
	if sec.IncrementalTickMode() != config.IncrementalTickOff {
		return false
	}
	j := newPlanFeedJanitor(planfeed.New(storage.NewPlanFeedStore(pg), nil), leaderSince, logger)
	gatedtick.Start(ctx, "plan-feed-janitor", planFeedJanitorInterval, nil, logger, func() { j.cycle(ctx) })
	return true
}
