// Package planfeed is the scheduler leader's side of the plan_changes feed
// (ADR 0115 sections 1 and 2, #2332): it keeps the switch the database's
// triggers read, reads the planner writes committed since its watermark,
// detects the gaps that force a full reload (a lapsed switch, a failover that
// moved the xid counter back) and prunes the feed below its watermark's xmin.
// It decides nothing about planning: the incremental tick consumes what it
// returns, and with scheduler.incremental_tick off only Lapse runs, which
// clears the switch and empties the feed after a rollback to off.
//
// Its store must be the primary's (never database.read_url, whose snapshot
// and xid counter are not the primary's), on the term-fenced scheduler pool,
// so a deposed leader can neither prune nor switch the feed.
package planfeed

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/dexadata/dexaflow/internal/storage"
)

// Timing and batch sizes of ADR 0115 section 2.
const (
	// SwitchLease is how far ahead the leader sets the switch: recording
	// stops within it once no leader renews it.
	SwitchLease = 5 * time.Minute
	// RenewEvery is how often the leader renews the switch.
	RenewEvery = 30 * time.Second
	// HorizonPoll is how often Start checks the horizon.
	HorizonPoll = 50 * time.Millisecond
	// PruneBatch is the rows one prune statement deletes at most.
	PruneBatch = 5000
	// MaxPruneBatches bounds the prune statements of one tick.
	MaxPruneBatches = 20
	// SizeCountLimit bounds the count behind the size metric.
	SizeCountLimit = 10_000_000
)

// Store is the database side of the feed; *storage.PlanFeedStore implements
// it.
type Store interface {
	EnableRecording(ctx context.Context, until time.Time) (wasOn bool, xid uint64, err error)
	DisableRecording(ctx context.Context) (bool, error)
	HorizonPassed(ctx context.Context, xid uint64) (bool, error)
	Read(ctx context.Context, prev storage.FeedSnapshot) ([]storage.PlanChange, storage.FeedSnapshot, error)
	Prune(ctx context.Context, watermark storage.FeedSnapshot, limit int) (int64, error)
	PruneLapsed(ctx context.Context, limit int) (int64, error)
	Size(ctx context.Context, limit int) (int64, error)
}

// Recorder receives the feed's health: the age of the watermark's xmin
// (dexaflow_scheduler_plan_feed_xmin_age_seconds) and the feed's rows
// (dexaflow_scheduler_plan_feed_rows).
type Recorder interface {
	SetPlanFeedXminAge(d time.Duration)
	SetPlanFeedRows(n int64)
}

// Feed is one leadership's reader of the feed. It is not safe for
// concurrent use; the tick owns it.
type Feed struct {
	store      Store
	rec        Recorder
	now        func() time.Time
	sleep      func(context.Context, time.Duration) error
	wm         storage.FeedWatermark
	ready      bool
	renewedAt  time.Time
	onFailover func()
	mu         sync.Mutex
}

// New builds a feed on store; a nil rec records nothing.
func New(store Store, rec Recorder) *Feed {
	return &Feed{store: store, rec: rec, now: time.Now, sleep: sleepCtx}
}

// OnFailover sets the hook run when Next detects a failover, which clears
// the memories that may hold lost commits (the pod sweep's settled pods).
func (f *Feed) OnFailover(fn func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.onFailover = fn
}

// Start sets the switch on becoming leader and waits until the horizon has
// passed the transaction that set it, so no transaction that read the
// switch as off is still running. The caller then loads its full view and
// hands its snapshot to Reset.
func (f *Feed) Start(ctx context.Context) error {
	f.ready = false
	_, xid, err := f.store.EnableRecording(ctx, f.now().Add(SwitchLease))
	if err != nil {
		return err
	}
	f.renewedAt = f.now()
	for {
		passed, err := f.store.HorizonPassed(ctx, xid)
		if err != nil {
			return err
		}
		if passed {
			return nil
		}
		if err := f.sleep(ctx, HorizonPoll); err != nil {
			return err
		}
	}
}

// Reset makes snap, the snapshot of the full view's load, the watermark.
func (f *Feed) Reset(snap storage.FeedSnapshot) {
	f.wm = storage.FeedWatermark{}
	f.wm.Advance(snap, f.now())
	f.ready = true
}

// Next renews the switch when due and reads the changes committed since the
// watermark, which moves to the read's snapshot. reload is true when the
// changes cannot be trusted to be complete and the caller must load its full
// view again (Start, then Reset): no watermark yet, a switch that had lapsed
// (its gap lost feed rows), or a failover (the xid counter went backwards).
func (f *Feed) Next(ctx context.Context) (changes []storage.PlanChange, reload bool, err error) {
	if !f.ready {
		return nil, true, nil
	}
	lapsed, err := f.renew(ctx)
	if err != nil || lapsed {
		return nil, lapsed, err
	}
	changes, snap, err := f.store.Read(ctx, f.wm.Snapshot())
	if err != nil {
		return nil, false, err
	}
	if f.wm.Advance(snap, f.now()) {
		f.ready = false
		f.mu.Lock()
		hook := f.onFailover
		f.mu.Unlock()
		if hook != nil {
			hook()
		}
		return nil, true, nil
	}
	return changes, false, nil
}

// renew sets the switch SwitchLease ahead when RenewEvery has passed since
// the last write. lapsed is true when the switch had expired before it, so
// the feed has a gap and the watermark is dropped.
func (f *Feed) renew(ctx context.Context) (lapsed bool, err error) {
	if !f.renewedAt.IsZero() && f.now().Sub(f.renewedAt) < RenewEvery {
		return false, nil
	}
	wasOn, _, err := f.store.EnableRecording(ctx, f.now().Add(SwitchLease))
	if err != nil {
		return false, err
	}
	f.renewedAt = f.now()
	if !wasOn {
		f.ready = false
		return true, nil
	}
	return false, nil
}

// Prune deletes the feed rows below the watermark's xmin, in batches of
// PruneBatch and at most MaxPruneBatches per call, and exports the feed's
// size and the watermark's xmin age.
func (f *Feed) Prune(ctx context.Context) error {
	if !f.ready {
		return nil
	}
	wm := f.wm.Snapshot()
	for range MaxPruneBatches {
		n, err := f.store.Prune(ctx, wm, PruneBatch)
		if err != nil {
			return err
		}
		if n < PruneBatch {
			break
		}
	}
	return f.export(ctx)
}

func (f *Feed) export(ctx context.Context) error {
	if f.rec == nil {
		return nil
	}
	f.rec.SetPlanFeedXminAge(f.wm.XminAge(f.now()))
	n, err := f.store.Size(ctx, SizeCountLimit)
	if err != nil {
		return err
	}
	f.rec.SetPlanFeedRows(n)
	return nil
}

// Lapse is a leader's work in incremental_tick off: it clears the switch, so
// the triggers stop recording, and deletes the rows left below the horizon,
// up to MaxPruneBatches batches. done is false while rows may remain.
func (f *Feed) Lapse(ctx context.Context) (done bool, err error) {
	if _, err := f.store.DisableRecording(ctx); err != nil {
		return false, err
	}
	for range MaxPruneBatches {
		n, err := f.store.PruneLapsed(ctx, PruneBatch)
		if err != nil {
			return false, err
		}
		if n < PruneBatch {
			return true, nil
		}
	}
	return false, nil
}

// sleepCtx waits d or until ctx ends.
func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return fmt.Errorf("waiting for the transaction horizon: %w", ctx.Err())
	case <-t.C:
		return nil
	}
}
