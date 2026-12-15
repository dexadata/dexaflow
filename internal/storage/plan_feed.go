package storage

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/dexadata/dexaflow/internal/storage/queries"
)

// The scheduler's change feed (ADR 0115 sections 1 and 2, #2332). Triggers
// of migration 068 record, in the writing transaction, the run, DAG, pool or
// tenant each planner write touched, while the switch is on. The leader in
// incremental_tick shadow or on reads the rows committed since its previous
// read by transaction id and snapshot, and prunes below its watermark's xmin
// on its term-fenced pool. Every call goes to the pool the store was built
// on, which must be the primary's: a read replica's snapshot and xid counter
// are not the primary's, and its lag would read as missing rows.

// PlanChangeKind is what a feed row names.
type PlanChangeKind int16

// Kinds of feed rows, as migration 068 writes them.
const (
	// PlanChangeRun names a run: a write to the run or to one of its task
	// instances.
	PlanChangeRun PlanChangeKind = 1
	// PlanChangeDag names a DAG: its pause, max_active_runs or current
	// version.
	PlanChangeDag PlanChangeKind = 2
	// PlanChangePool names a pool: its slots.
	PlanChangePool PlanChangeKind = 3
	// PlanChangeTenant names a tenant: its suspension.
	PlanChangeTenant PlanChangeKind = 4
)

// PlanChange is one feed row: the kind and the id of what changed.
type PlanChange struct {
	Kind PlanChangeKind
	Key  string
}

// FeedSnapshot is a Postgres snapshot (pg_snapshot): every transaction below
// Xmin has ended, none at or above Xmax had started, and Xip lists the ones
// in between that were still in flight.
type FeedSnapshot struct {
	Xmin, Xmax uint64
	Xip        []uint64
}

// ParseFeedSnapshot reads a snapshot in Postgres' text form, xmin:xmax:xip.
func ParseFeedSnapshot(s string) (FeedSnapshot, error) {
	parts := strings.Split(s, ":")
	if len(parts) != 3 {
		return FeedSnapshot{}, fmt.Errorf("snapshot %q: want xmin:xmax:xip", s)
	}
	var snap FeedSnapshot
	var err error
	if snap.Xmin, err = strconv.ParseUint(parts[0], 10, 64); err != nil {
		return FeedSnapshot{}, fmt.Errorf("snapshot %q: xmin: %w", s, err)
	}
	if snap.Xmax, err = strconv.ParseUint(parts[1], 10, 64); err != nil {
		return FeedSnapshot{}, fmt.Errorf("snapshot %q: xmax: %w", s, err)
	}
	if snap.Xmax < snap.Xmin {
		return FeedSnapshot{}, fmt.Errorf("snapshot %q: xmax below xmin", s)
	}
	if parts[2] == "" {
		return snap, nil
	}
	for _, x := range strings.Split(parts[2], ",") {
		id, err := strconv.ParseUint(x, 10, 64)
		if err != nil {
			return FeedSnapshot{}, fmt.Errorf("snapshot %q: xip: %w", s, err)
		}
		snap.Xip = append(snap.Xip, id)
	}
	return snap, nil
}

// String is the snapshot in Postgres' text form.
func (s FeedSnapshot) String() string {
	xip := make([]string, len(s.Xip))
	for i, x := range s.Xip {
		xip[i] = strconv.FormatUint(x, 10)
	}
	return fmt.Sprintf("%d:%d:%s", s.Xmin, s.Xmax, strings.Join(xip, ","))
}

// FeedWatermark is the leader's last snapshot of the feed, with the time its
// xmin last moved. It is safe for concurrent use.
type FeedWatermark struct {
	mu        sync.Mutex
	snap      FeedSnapshot
	set       bool
	xminSince time.Time
}

// Advance makes next the watermark and reports a failover: the xid counter
// went backwards (next's xmax below the watermark's), which promoting an
// asynchronous replica that lost the last commits does (ADR 0115 section 2).
// The caller then loads its full view again.
func (w *FeedWatermark) Advance(next FeedSnapshot, now time.Time) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	failover := w.set && next.Xmax < w.snap.Xmax
	if !w.set || failover || next.Xmin != w.snap.Xmin {
		w.xminSince = now
	}
	w.snap, w.set = next, true
	return failover
}

// Snapshot returns the watermark.
func (w *FeedWatermark) Snapshot() FeedSnapshot {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.snap
}

// XminAge is how long the watermark's xmin has not moved: a long or
// forgotten transaction holds it back, and with it the prune. Zero before
// the first snapshot.
func (w *FeedWatermark) XminAge(now time.Time) time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.set {
		return 0
	}
	return now.Sub(w.xminSince)
}

// PlanFeedStore reads, prunes and switches the change feed. Build it on the
// primary, and on the term-fenced scheduler pool when lease fencing is on, so
// its prune and switch writes are fenced.
type PlanFeedStore struct {
	q *queries.Queries
	// controlRefused remembers that the role may not call
	// pg_control_system, so it is not asked on every tick.
	controlRefused atomic.Bool
}

// NewPlanFeedStore builds the feed's store on pg.
func NewPlanFeedStore(pg *Postgres) *PlanFeedStore {
	return &PlanFeedStore{q: pg.Queries}
}

// EnableRecording sets the switch until the given time and reports whether
// recording was on before.
func (s *PlanFeedStore) EnableRecording(ctx context.Context, until time.Time) (wasOn bool, err error) {
	wasOn, err = s.q.EnablePlanChanges(ctx, pgtype.Timestamptz{Time: until, Valid: true})
	if err != nil {
		return false, fmt.Errorf("enabling plan change recording: %w", err)
	}
	return wasOn, nil
}

// HorizonXid assigns a transaction id in a transaction of its own and returns
// it. Called once the switch's transaction has committed, it is above the id
// of every writer whose trigger read the switch as off, so no such writer is
// still running once the horizon has passed it (HorizonPassed). The switch's
// own id is not enough: a READ COMMITTED writer given a later id can run its
// trigger before the switch commits.
func (s *PlanFeedStore) HorizonXid(ctx context.Context) (uint64, error) {
	text, err := s.q.PlanFeedHorizonXid(ctx)
	if err != nil {
		return 0, fmt.Errorf("taking the horizon's transaction id: %w", err)
	}
	xid, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("taking the horizon's transaction id: %q: %w", text, err)
	}
	return xid, nil
}

// DisableRecording clears the switch and reports whether it was set.
func (s *PlanFeedStore) DisableRecording(ctx context.Context) (bool, error) {
	n, err := s.q.DisablePlanChanges(ctx)
	if err != nil {
		return false, fmt.Errorf("disabling plan change recording: %w", err)
	}
	return n > 0, nil
}

// HorizonPassed reports whether every transaction up to xid has ended.
func (s *PlanFeedStore) HorizonPassed(ctx context.Context, xid uint64) (bool, error) {
	passed, err := s.q.PlanFeedHorizonPassed(ctx, strconv.FormatUint(xid, 10))
	if err != nil {
		return false, fmt.Errorf("reading the transaction horizon: %w", err)
	}
	return passed, nil
}

// Prune deletes up to limit feed rows below the watermark's xmin and reports
// how many it deleted. It never deletes up to the watermark's xmax: a
// transaction in flight at the watermark may have committed since, and its
// rows have not been read yet.
func (s *PlanFeedStore) Prune(ctx context.Context, watermark FeedSnapshot, limit int) (int64, error) {
	n, err := s.q.PrunePlanChanges(ctx, queries.PrunePlanChangesParams{Watermark: watermark.String(), RowLimit: int32(min(limit, maxPruneBatch))}) //nolint:gosec // G115: bounded above
	if err != nil {
		return 0, fmt.Errorf("pruning plan changes: %w", err)
	}
	return n, nil
}

// PruneLapsed deletes up to limit feed rows below the current horizon, for a
// leader that does not read the feed (incremental_tick off).
func (s *PlanFeedStore) PruneLapsed(ctx context.Context, limit int) (int64, error) {
	n, err := s.q.PruneLapsedPlanChanges(ctx, int32(min(limit, maxPruneBatch))) //nolint:gosec // G115: bounded above
	if err != nil {
		return 0, fmt.Errorf("pruning lapsed plan changes: %w", err)
	}
	return n, nil
}

// Size counts the feed's rows, up to limit.
func (s *PlanFeedStore) Size(ctx context.Context, limit int) (int64, error) {
	n, err := s.q.PlanChangesSize(ctx, int32(min(limit, maxSizeCount))) //nolint:gosec // G115: bounded above
	if err != nil {
		return 0, fmt.Errorf("counting plan changes: %w", err)
	}
	return n, nil
}

// maxPruneBatch and maxSizeCount bound one prune statement and one count.
const (
	maxPruneBatch = 100_000
	maxSizeCount  = 10_000_000
)

// ServerIdentity is what a failover or a restart a connection pool hides
// changes (ADR 0115 section 2): the current timeline, which a promotion
// moves, the server's start time, which a restart moves, and the system
// identifier, which tells another cluster apart (a promoted replica keeps
// it).
type ServerIdentity struct {
	// SystemIdentifier is empty when the role may not call
	// pg_control_system.
	SystemIdentifier string
	// Timeline is the current timeline, 0 on a server in recovery.
	Timeline  int64
	StartedAt time.Time
}

// Equal reports whether a and b name the same server in the same life.
func (a ServerIdentity) Equal(b ServerIdentity) bool {
	return a.SystemIdentifier == b.SystemIdentifier && a.Timeline == b.Timeline && a.StartedAt.Equal(b.StartedAt)
}

// ErrControlRefused reports that the role may not read the server's
// timeline or start time; the leader then relies on the transaction counter
// alone.
var ErrControlRefused = errors.New("the server identity functions are not granted to this role")

// ServerIdentity reads the server's current timeline, start time and system
// identifier. A role refused the timeline or the start time gets
// ErrControlRefused; a role refused only pg_control_system gets an empty
// system identifier, and the store does not ask for it again.
func (s *PlanFeedStore) ServerIdentity(ctx context.Context) (ServerIdentity, error) {
	row, err := s.q.PlanFeedServerIdentity(ctx)
	if err != nil {
		if pgErr, ok := asPgError(err); ok && pgErr.Code == pgInsufficientPrivilege {
			return ServerIdentity{}, fmt.Errorf("%w: %s", ErrControlRefused, pgErr.Message)
		}
		return ServerIdentity{}, fmt.Errorf("reading the server identity: %w", err)
	}
	id := ServerIdentity{StartedAt: row.StartedAt.Time}
	if row.Timeline != "" {
		if id.Timeline, err = strconv.ParseInt(row.Timeline, 16, 64); err != nil {
			return ServerIdentity{}, fmt.Errorf("reading the server identity: timeline %q: %w", row.Timeline, err)
		}
	}
	if s.controlRefused.Load() {
		return id, nil
	}
	sys, err := s.q.PlanFeedSystemIdentifier(ctx)
	if err != nil {
		if pgErr, ok := asPgError(err); ok && pgErr.Code == pgInsufficientPrivilege {
			s.controlRefused.Store(true)
			return id, nil
		}
		return ServerIdentity{}, fmt.Errorf("reading the system identifier: %w", err)
	}
	id.SystemIdentifier = sys
	return id, nil
}

// pgInsufficientPrivilege is SQLSTATE 42501.
const pgInsufficientPrivilege = "42501"

func asPgError(err error) (*pgconn.PgError, bool) {
	var pgErr *pgconn.PgError
	ok := errors.As(err, &pgErr)
	return pgErr, ok
}
