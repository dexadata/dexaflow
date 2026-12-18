package scheduler

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// ErrViewNotReady is what a ViewSource's Load answers while the change feed
// cannot be trusted yet: its switch is set, but a transaction that read it
// as off may still be running. The tick then reads every active run, as the
// full tick does, and the next tick tries the load again, so a long
// transaction delays the incremental tick but never scheduling.
var ErrViewNotReady = errors.New("the change feed is not ready yet")

// ViewDriftRecorder is an optional Recorder extension: the differences the
// resync found between the kept view and a fresh read
// (dexaflow_scheduler_resync_drift_total, by field) and the differences shadow
// mode found between the incremental and the full tick
// (dexaflow_scheduler_shadow_drift_total, by kind). Drift is a bug.
type ViewDriftRecorder interface {
	RecordSchedulerResyncDrift(field string)
	RecordSchedulerShadowDrift(kind string)
}

// incrementalView is the leader's state for scheduler.incremental_tick
// shadow and on (ADR 0115 section 2). The zero value is off.
type incrementalView struct {
	mode   IncrementalMode
	source ViewSource
	// kept is the view between ticks; nil before the first load of a
	// leadership, and after a tick error, a lapsed switch or a failover, so
	// the next tick loads in full.
	kept *keptView
	// resyncEvery is scheduler.resync_interval; lastResync is when the
	// view was last loaded or compared in full.
	resyncEvery time.Duration
	lastResync  time.Time
	// since is the leadership the view and the source's state belong to
	// (Scheduler.LeaderSince).
	since time.Time
}

// viewForgetter is an optional ViewSource extension: Forget drops what the
// source holds of one leadership (the feed's horizon and watermark) and
// zeroes the gauges it exports.
type viewForgetter interface {
	Forget()
}

// on reports whether the tick reads through the change feed.
func (v *incrementalView) on() bool {
	return v.mode != "" && v.mode != IncrementalOff && v.source != nil
}

// SetIncrementalTick selects the tick of ADR 0115 (scheduler.incremental_tick)
// and the source it reads through. Off, or a nil source, keeps the full
// tick. Call before the scheduler starts ticking.
func (s *Scheduler) SetIncrementalTick(mode IncrementalMode, source ViewSource) {
	every := s.view.resyncEvery
	s.view = incrementalView{mode: mode, source: source, resyncEvery: every}
}

// SetResyncInterval sets scheduler.resync_interval, how often the tick in
// incremental_tick on compares its view with a fresh read of every active
// run (ADR 0115 section 3). 0 or less keeps DefaultResyncInterval. Call
// before the scheduler starts ticking.
func (s *Scheduler) SetResyncInterval(d time.Duration) {
	s.view.resyncEvery = d
}

// ResyncInterval reports how often the tick in incremental_tick on resyncs
// its kept view, DefaultResyncInterval when unset.
func (s *Scheduler) ResyncInterval() time.Duration {
	return s.view.resyncInterval()
}

func (v *incrementalView) resyncInterval() time.Duration {
	if v.resyncEvery <= 0 {
		return DefaultResyncInterval
	}
	return v.resyncEvery
}

// IncrementalTick reports the tick's mode.
func (s *Scheduler) IncrementalTick() IncrementalMode {
	if !s.view.on() {
		return IncrementalOff
	}
	return s.view.mode
}

// forgetView drops what the leader holds of the view and what its source
// holds of the leadership, so the next leadership starts with a new horizon
// and a full load.
func (s *Scheduler) forgetView() {
	s.view.kept = nil
	if f, ok := s.view.source.(viewForgetter); ok && s.view.on() {
		f.Forget()
	}
}

// stepIncremental is Step for incremental_tick shadow and on. A tick error
// drops the view, so the next tick loads it in full (the source does not
// wait for a new horizon when its switch stayed on); the feed is pruned
// after a tick that planned from it.
func (s *Scheduler) stepIncremental(ctx context.Context) error {
	// A leadership lost and regained between two ticks is a new one all the
	// same: no follower tick forgot the old one's view.
	if since := s.LeaderSince(); !since.Equal(s.view.since) {
		s.forgetView()
		s.view.since = since
	}
	var err error
	if s.view.mode == IncrementalShadow {
		err = s.stepShadow(ctx)
	} else {
		err = s.stepOn(ctx)
	}
	if errors.Is(err, ErrViewNotReady) {
		return s.stepWithoutView(ctx)
	}
	if err != nil {
		s.view.kept = nil
		return err
	}
	if err := s.view.source.Prune(ctx); err != nil {
		s.logger.Warn("pruning the change feed; retrying after the next tick", "error", err)
		s.record("plan_feed_prune_error")
	}
	return nil
}

// stepWithoutView is the full tick of a leader whose feed is not ready yet.
func (s *Scheduler) stepWithoutView(ctx context.Context) error {
	s.record("view_not_ready")
	runs, err := s.store.ActiveRuns(ctx)
	if err != nil {
		return fmt.Errorf("listing active runs: %w", err)
	}
	return s.stepRuns(ctx, &tickRuns{runs: runs})
}

// load loads the view in full and starts it, every run pending.
func (s *Scheduler) load(ctx context.Context, now time.Time) error {
	runs, err := s.view.source.Load(ctx)
	if err != nil {
		if errors.Is(err, ErrViewNotReady) {
			return err
		}
		return fmt.Errorf("loading the scheduler view: %w", err)
	}
	budgets, err := s.viewBudgets(ctx)
	if err != nil {
		return err
	}
	s.view.kept = newKeptView(runs, s.poolsEnabled, s.confineUndefinedPools, budgets)
	s.view.lastResync = now
	return nil
}

// viewBudgets reads the pool budgets for the view, nil with the pool gate
// off, as loadPoolBudget.
func (s *Scheduler) viewBudgets(ctx context.Context) (map[string]int, error) {
	if !s.poolsEnabled {
		return nil, nil //nolint:nilnil // no budgets with the pool gate off, as loadPoolBudget
	}
	budgets, err := s.store.PoolBudgets(ctx)
	if err != nil {
		return nil, fmt.Errorf("loading pool budgets: %w", err)
	}
	return budgets, nil
}

// changes reads the feed and folds what it names into the view. reloaded is
// true when the view was loaded again instead.
func (s *Scheduler) changes(ctx context.Context, req ChangeRequest, now time.Time) (set ChangeSet, reloaded bool, err error) {
	set, err = s.view.source.Changes(ctx, req)
	if err != nil {
		return ChangeSet{}, false, fmt.Errorf("reading the change feed: %w", err)
	}
	if set.Reload {
		s.record("view_reload")
		return ChangeSet{}, true, s.load(ctx, now)
	}
	s.view.kept.apply(set)
	if set.PoolsChanged && s.poolsEnabled {
		budgets, berr := s.viewBudgets(ctx)
		if berr != nil {
			return ChangeSet{}, false, berr
		}
		s.view.kept.setBudgets(budgets)
	}
	return set, false, nil
}

// stepOn is the tick of incremental_tick on (ADR 0115 section 2): it reads
// the feed, reloads what it names, and plans the pending runs against the
// kept view of all the others. Every resync_interval the same read compares
// the whole view with a fresh one (section 3).
func (s *Scheduler) stepOn(ctx context.Context) error {
	now := s.clock()
	if s.view.kept == nil {
		if err := s.load(ctx, now); err != nil {
			return err
		}
	} else {
		req := ChangeRequest{Reload: s.view.kept.reloadIDs()}
		var rs *resync
		if now.Sub(s.view.lastResync) >= s.view.resyncInterval() {
			rs = newResync(s.view.kept)
			req.Resync = rs.page
		}
		set, reloaded, err := s.changes(ctx, req, now)
		if err != nil {
			return err
		}
		if rs != nil && !reloaded {
			if err := s.finishResync(ctx, rs, set); err != nil {
				return err
			}
			s.view.lastResync = now
		}
	}
	in := s.view.kept.selection(now)
	if err := s.stepRuns(ctx, in); err != nil {
		return err
	}
	s.view.kept.settle(in, now)
	return nil
}

// stepShadow is the tick of incremental_tick shadow (ADR 0115 section 4): it
// keeps the view and selects the runs the incremental tick would plan, reads
// every active run in the same snapshot, compares the two ticks' plans and
// the view with the fresh read, then applies the full tick.
func (s *Scheduler) stepShadow(ctx context.Context) error {
	now := s.clock()
	var full []RunState
	if s.view.kept == nil {
		if err := s.load(ctx, now); err != nil {
			return err
		}
		full = cloneRuns(s.view.kept.runs)
	} else {
		set, reloaded, err := s.changes(ctx, ChangeRequest{Reload: s.view.kept.reloadIDs(), Full: true}, now)
		if err != nil {
			return err
		}
		full = set.Full
		if reloaded {
			full = cloneRuns(s.view.kept.runs)
		}
	}
	kept := s.view.kept
	sel := kept.selection(now)
	if err := s.compareShadow(ctx, kept, sel, full, now); err != nil {
		return err
	}
	in := &tickRuns{runs: full, track: true}
	if err := s.stepRuns(ctx, in); err != nil {
		return err
	}
	sel.advanced, sel.failed = in.advanced, in.failed
	kept.settle(sel, now)
	return nil
}

// cloneRuns copies the run headers, so the full tick of a shadow load does
// not share its slice with the view.
func cloneRuns(runs []RunState) []RunState {
	return append([]RunState(nil), runs...)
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
