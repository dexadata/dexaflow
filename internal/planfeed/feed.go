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
	"errors"
	"log/slog"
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
	// PruneBatch is the rows one prune statement deletes at most.
	PruneBatch = 5000
	// MaxPruneBatches bounds the prune statements of one tick.
	MaxPruneBatches = 20
	// SizeCountLimit bounds the count behind the size metric.
	SizeCountLimit = 10_000_000
	// SizeEvery is how often the feed's rows are counted for the size
	// metric: the count reads every row up to SizeCountLimit, too much for
	// every tick.
	SizeEvery = 30 * time.Second
)

// Store is the database side of the feed; *storage.PlanFeedStore implements
// it.
type Store interface {
	EnableRecording(ctx context.Context, until time.Time) (wasOn bool, err error)
	DisableRecording(ctx context.Context) (bool, error)
	HorizonXid(ctx context.Context) (uint64, error)
	HorizonPassed(ctx context.Context, xid uint64) (bool, error)
	Prune(ctx context.Context, watermark storage.FeedSnapshot, limit int) (int64, error)
	PruneLapsed(ctx context.Context, limit int) (int64, error)
	Size(ctx context.Context, limit int) (int64, error)
	ServerIdentity(ctx context.Context) (storage.ServerIdentity, error)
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
	wm         storage.FeedWatermark
	ready      bool
	renewedAt  time.Time
	onFailover func()
	mu         sync.Mutex
	// identity is the server's current timeline, start time and system
	// identifier when the horizon passed, compared on every read while the
	// role may read them (control). refusedLogged and sysRefusedLogged keep
	// the log of a refusal to one line per process.
	identity storage.ServerIdentity
	control  bool
	// pendingXid is the transaction id Begin waits for the horizon to pass,
	// taken after the switch committed, at waitSince; 0 when none is
	// pending.
	pendingXid uint64
	waitSince  time.Time
	// trusted is true once the horizon passed in this leadership and while
	// the switch has stayed on since: no writer that read it as off can
	// still run, so a load after a tick error needs no new horizon. A lapse,
	// a failover and Forget clear it.
	trusted bool
	// sizeAt is when the feed's rows were last counted (SizeEvery).
	sizeAt           time.Time
	refusedLogged    bool
	sysRefusedLogged bool
	logger           *slog.Logger
}

// New builds a feed on store; a nil rec records nothing.
func New(store Store, rec Recorder) *Feed {
	return &Feed{store: store, rec: rec, now: time.Now, logger: slog.Default()}
}

// SetLogger sets where the feed logs a refused failover check.
func (f *Feed) SetLogger(l *slog.Logger) {
	if l != nil {
		f.logger = l
	}
}

// OnFailover sets the hook run when Prepare or Accept detects a failover, which clears
// the memories that may hold lost commits (the pod sweep's settled pods).
func (f *Feed) OnFailover(fn func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.onFailover = fn
}

// Begin starts the feed on becoming leader without waiting: it sets the
// switch when this leadership has not, renews it when due, and checks the
// horizon once. Once the horizon has passed it reads the server's identity,
// the failover check beside the transaction counter; a role refused it logs
// that once and relies on the counter alone. The caller then loads its full
// view and hands its snapshot to Reset.
//
// The horizon is a transaction id taken in a transaction of its own after
// the switch's committed, not the switch's own id: a READ COMMITTED writer
// given an id after the switch's can run its trigger before the switch
// commits, read it as off and write no feed row, and the horizon can pass
// the switch's id while that writer still runs. Every writer whose trigger
// read the switch as off was given its id before the switch committed, so
// below the one taken after (PlanFeedHorizonXid). ready is false while such
// a writer may still run; the caller tries again later, and the horizon it
// waits for stays the first switch's, so a stream of short transactions
// cannot hold it back. While it waits it exports how long the wait has
// lasted as the xmin age, and the feed's rows.
//
// Once the horizon has passed in this leadership, a later Begin (the load
// after a tick error dropped the view) is ready at once while the switch
// has stayed on: it only renews the switch when due. A lapse, a failover or
// Forget asks for a new horizon.
func (f *Feed) Begin(ctx context.Context) (ready bool, err error) {
	f.ready = false
	if f.trusted {
		lapsed, rerr := f.renew(ctx)
		if rerr != nil || !lapsed {
			return rerr == nil, rerr
		}
		// The switch lapsed: a writer may have read it as off since.
		if herr := f.setHorizon(ctx); herr != nil {
			return false, herr
		}
	} else if f.pendingXid == 0 || f.now().Sub(f.renewedAt) >= RenewEvery {
		wasOn, serr := f.store.EnableRecording(ctx, f.now().Add(SwitchLease))
		if serr != nil {
			return false, serr
		}
		f.renewedAt = f.now()
		// The first switch of this attempt, or a switch that lapsed while
		// waiting, sets the horizon to wait for.
		if f.pendingXid == 0 || !wasOn {
			if herr := f.setHorizon(ctx); herr != nil {
				return false, herr
			}
		}
	}
	passed, err := f.store.HorizonPassed(ctx, f.pendingXid)
	if err != nil {
		return false, err
	}
	if !passed {
		return false, f.exportWaiting(ctx)
	}
	f.pendingXid, f.trusted = 0, true
	return true, f.probeIdentity(ctx)
}

// setHorizon takes the transaction id Begin waits for the horizon to pass,
// once the switch's transaction has committed.
func (f *Feed) setHorizon(ctx context.Context) error {
	f.pendingXid, f.trusted = 0, false
	xid, err := f.store.HorizonXid(ctx)
	if err != nil {
		return err
	}
	f.pendingXid, f.waitSince = xid, f.now()
	return nil
}

// Forget drops what the feed holds of a leadership: the switch's horizon,
// the watermark, the server's identity. The scheduler calls it on a
// follower's tick and when it finds a new leadership, so the next leadership
// sets the switch and waits for a horizon of its own. It also zeroes the
// gauges: a replica that does not lead has no feed to report.
func (f *Feed) Forget() {
	f.ready, f.trusted, f.pendingXid = false, false, 0
	f.renewedAt, f.waitSince, f.sizeAt = time.Time{}, time.Time{}, time.Time{}
	f.wm = storage.FeedWatermark{}
	f.identity, f.control = storage.ServerIdentity{}, false
	if f.rec != nil {
		f.rec.SetPlanFeedXminAge(0)
		f.rec.SetPlanFeedRows(0)
	}
}

// probeIdentity records the server's identity, or turns the check off when
// the role may not read it.
func (f *Feed) probeIdentity(ctx context.Context) error {
	id, err := f.store.ServerIdentity(ctx)
	switch {
	case errors.Is(err, storage.ErrControlRefused):
		f.control = false
		if !f.refusedLogged {
			f.refusedLogged = true
			f.logger.Warn("the database role may not read the server's timeline or start time; the scheduler detects a failover by the transaction counter alone",
				"error", err)
		}
		return nil
	case err != nil:
		return err
	}
	if id.SystemIdentifier == "" && !f.sysRefusedLogged {
		f.sysRefusedLogged = true
		f.logger.Warn("the database role may not call pg_control_system; the scheduler detects a failover by the timeline, the server start time and the transaction counter")
	}
	f.identity, f.control = id, true
	return nil
}

// Reset makes snap, the snapshot of the full view's load, the watermark.
func (f *Feed) Reset(snap storage.FeedSnapshot) {
	f.wm = storage.FeedWatermark{}
	f.wm.Advance(snap, f.now())
	f.ready = true
}

// Prepare is the first half of a read: it renews the switch when due and
// checks the server's identity. reload is true when the caller must load its
// full view again before reading: no watermark yet, a lapsed switch, or a
// failover, for which it has run the failover hook.
func (f *Feed) Prepare(ctx context.Context) (reload bool, err error) {
	if !f.ready {
		return true, nil
	}
	lapsed, err := f.renew(ctx)
	if err != nil || lapsed {
		return lapsed, err
	}
	if !f.control {
		return false, nil
	}
	id, err := f.store.ServerIdentity(ctx)
	if err != nil {
		return false, err
	}
	if !id.Equal(f.identity) {
		f.logger.Warn("the database server changed under the scheduler (a failover or a restart); reloading its view",
			"system_identifier", id.SystemIdentifier, "timeline", id.Timeline, "started_at", id.StartedAt,
			"was_system_identifier", f.identity.SystemIdentifier, "was_timeline", f.identity.Timeline,
			"was_started_at", f.identity.StartedAt)
		f.failover()
		return true, nil
	}
	return false, nil
}

// Watermark is the snapshot the next read starts from.
func (f *Feed) Watermark() storage.FeedSnapshot { return f.wm.Snapshot() }

// Accept is the second half of a read: snap, the read's snapshot, becomes the
// watermark. It reports a failover, the xid counter gone backwards, after
// running the failover hook; the caller then loads its full view again.
func (f *Feed) Accept(snap storage.FeedSnapshot) (failover bool) {
	if f.wm.Advance(snap, f.now()) {
		f.failover()
		return true
	}
	return false
}

// failover drops the watermark and runs the failover hook. The next load
// waits for a new horizon.
func (f *Feed) failover() {
	f.ready, f.trusted = false, false
	f.mu.Lock()
	hook := f.onFailover
	f.mu.Unlock()
	if hook != nil {
		hook()
	}
}

// renew sets the switch SwitchLease ahead when RenewEvery has passed since
// the last write. lapsed is true when the switch had expired before it, so
// the feed has a gap and the watermark is dropped.
func (f *Feed) renew(ctx context.Context) (lapsed bool, err error) {
	if !f.renewedAt.IsZero() && f.now().Sub(f.renewedAt) < RenewEvery {
		return false, nil
	}
	wasOn, err := f.store.EnableRecording(ctx, f.now().Add(SwitchLease))
	if err != nil {
		return false, err
	}
	f.renewedAt = f.now()
	if !wasOn {
		f.ready, f.trusted = false, false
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

// export sets the gauges from the watermark: its xmin age and the feed's
// rows.
func (f *Feed) export(ctx context.Context) error {
	if f.rec == nil {
		return nil
	}
	f.rec.SetPlanFeedXminAge(f.wm.XminAge(f.now()))
	return f.exportSize(ctx)
}

// exportWaiting sets the gauges while Begin waits on the horizon: the xmin
// age is how long the wait has lasted, since what holds it back is what
// holds an xmin back, and the feed's rows, which grow while nothing prunes
// them.
func (f *Feed) exportWaiting(ctx context.Context) error {
	if f.rec == nil {
		return nil
	}
	f.rec.SetPlanFeedXminAge(f.now().Sub(f.waitSince))
	return f.exportSize(ctx)
}

// exportSize counts the feed's rows, at most every SizeEvery.
func (f *Feed) exportSize(ctx context.Context) error {
	if !f.sizeAt.IsZero() && f.now().Sub(f.sizeAt) < SizeEvery {
		return nil
	}
	n, err := f.store.Size(ctx, SizeCountLimit)
	if err != nil {
		return err
	}
	f.sizeAt = f.now()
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
