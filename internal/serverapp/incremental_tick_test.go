package serverapp

import (
	"io"
	"log/slog"
	"testing"
	"time"

	"k8s.io/client-go/kubernetes/fake"

	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/executor"
	"github.com/dexadata/dexaflow/internal/scheduler"
	"github.com/dexadata/dexaflow/internal/storage"
)

// scheduler.incremental_tick off wires no source and keeps the full tick;
// shadow and on read through the feed.
func TestWireIncrementalTickFollowsTheMode(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	for mode, want := range map[string]scheduler.IncrementalMode{
		config.IncrementalTickOff:    scheduler.IncrementalOff,
		config.IncrementalTickShadow: scheduler.IncrementalShadow,
		config.IncrementalTickOn:     scheduler.IncrementalOn,
	} {
		sched := scheduler.NewScheduler(nil, logger, time.Second)
		src := wireIncrementalTick(config.SchedulerSection{IncrementalTick: mode}, sched, &storage.Postgres{}, nil, logger, nil)
		if got := sched.IncrementalTick(); got != want {
			t.Errorf("mode %s: tick = %s, want %s", mode, got, want)
		}
		if (src == nil) != (want == scheduler.IncrementalOff) {
			t.Errorf("mode %s: source = %v", mode, src)
		}
	}
}

// The sweep's memory of settled pods is cleared by a database failover the
// scheduler reports (ADR 0115 sections 2 and 5).
func TestSweepOptionsRegisterTheFailoverClear(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	sched := scheduler.NewScheduler(nil, logger, time.Second)
	registered := 0
	o := sweepOptions{}.withFailover(func(fn func()) {
		registered++
		sched.OnDatabaseFailover(fn)
	})
	o.wire(executor.NewReconciler(fake.NewClientset(), "tasks", nil))
	if registered != 1 {
		t.Fatalf("wire registered %d failover hooks, want 1", registered)
	}
	sched.DatabaseFailover()
}

// scheduler.resync_interval reaches the scheduler in shadow and on.
func TestWireIncrementalTickSetsTheResyncInterval(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	sched := scheduler.NewScheduler(nil, logger, time.Second)
	sec := config.SchedulerSection{IncrementalTick: config.IncrementalTickOn, ResyncInterval: 30 * time.Second}
	wireIncrementalTick(sec, sched, &storage.Postgres{}, nil, logger, nil)
	if got := sched.ResyncInterval(); got != 30*time.Second {
		t.Errorf("resync interval = %s, want 30s", got)
	}
}
