package scheduler

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

// ErrViewNotReady is what a ViewSource's Load answers while the change feed
// cannot be trusted yet: its switch is set, but a transaction that read it
// as off may still be running. The tick then reads every active run, as the
// full tick does, and the next tick tries the load again, so a long
// transaction delays the incremental tick but never scheduling.
var ErrViewNotReady = errors.New("the change feed is not ready yet")

// incrementalView is the leader's state for scheduler.incremental_tick
// shadow and on (ADR 0115 section 2). The zero value is off.
type incrementalView struct {
	mode   IncrementalMode
	source ViewSource
	// loaded reports that the feed's watermark matches what the tick holds:
	// false before the first load of a leadership, after a tick error, a
	// lapsed switch or a failover, so the next tick loads in full.
	loaded bool
}

// on reports whether the tick reads through the change feed.
func (v *incrementalView) on() bool {
	return v.mode != "" && v.mode != IncrementalOff && v.source != nil
}

// SetIncrementalTick selects the tick of ADR 0115 (scheduler.incremental_tick)
// and the source it reads through. Off, or a nil source, keeps the full
// tick. Call before the scheduler starts ticking.
func (s *Scheduler) SetIncrementalTick(mode IncrementalMode, source ViewSource) {
	s.view = incrementalView{mode: mode, source: source}
}

// IncrementalTick reports the tick's mode.
func (s *Scheduler) IncrementalTick() IncrementalMode {
	if !s.view.on() {
		return IncrementalOff
	}
	return s.view.mode
}

// forgetView drops what the leader holds of the view, so the next leadership
// starts with a full load.
func (s *Scheduler) forgetView() {
	s.view.loaded = false
}

// stepIncremental is Step for incremental_tick shadow and on: it reads the
// active runs through the change feed, plans them, and prunes the feed. A
// tick error drops the watermark, so the next tick loads the view in full.
func (s *Scheduler) stepIncremental(ctx context.Context) error {
	runs, err := s.readView(ctx)
	if errors.Is(err, ErrViewNotReady) {
		s.record("view_not_ready")
		runs, err = s.store.ActiveRuns(ctx)
		if err != nil {
			return fmt.Errorf("listing active runs: %w", err)
		}
		return s.stepRuns(ctx, runs)
	}
	if err != nil {
		s.view.loaded = false
		return err
	}
	if err := s.stepRuns(ctx, runs); err != nil {
		s.view.loaded = false
		return err
	}
	if err := s.view.source.Prune(ctx); err != nil {
		s.logger.Warn("pruning the change feed; retrying after the next tick", "error", err)
		s.record("plan_feed_prune_error")
	}
	return nil
}

// readView returns this tick's active runs: the full load on the first tick
// of a leadership or after a gap, else every active run read in the
// snapshot of the feed's read.
func (s *Scheduler) readView(ctx context.Context) ([]RunState, error) {
	if s.view.loaded {
		set, err := s.view.source.Changes(ctx, ChangeRequest{Full: true})
		if err != nil {
			return nil, fmt.Errorf("reading the change feed: %w", err)
		}
		if !set.Reload {
			return set.Full, nil
		}
		s.record("view_reload")
	}
	runs, err := s.view.source.Load(ctx)
	if err != nil {
		if errors.Is(err, ErrViewNotReady) {
			return nil, err
		}
		return nil, fmt.Errorf("loading the scheduler view: %w", err)
	}
	s.view.loaded = true
	return runs, nil
}

// failoverHooks are the memories a database failover invalidates.
type failoverHooks struct {
	mu    sync.Mutex
	hooks []func()
}

// OnDatabaseFailover registers fn to run when the incremental tick's source
// detects a database failover (ADR 0115 section 2): the pod sweep's memory of
// settled pods is cleared then, since the settles it remembers may be among
// the commits the failover lost (section 5). Safe for concurrent use.
func (s *Scheduler) OnDatabaseFailover(fn func()) {
	s.failover.mu.Lock()
	defer s.failover.mu.Unlock()
	s.failover.hooks = append(s.failover.hooks, fn)
}

// DatabaseFailover runs the hooks OnDatabaseFailover registered. The source
// calls it when it sees the transaction counter move back or the server's
// identity change.
func (s *Scheduler) DatabaseFailover() {
	s.failover.mu.Lock()
	hooks := append([]func(){}, s.failover.hooks...)
	s.failover.mu.Unlock()
	s.record("database_failover")
	for _, fn := range hooks {
		fn()
	}
}
