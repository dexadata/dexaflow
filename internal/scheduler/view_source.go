package scheduler

import (
	"context"
	"time"
)

// IncrementalMode is scheduler.incremental_tick (ADR 0115 section 4).
type IncrementalMode string

// Modes of the incremental tick.
const (
	// IncrementalOff reads every active run each tick, as before.
	IncrementalOff IncrementalMode = "off"
	// IncrementalShadow keeps the view and computes the incremental plan next
	// to the full tick, compares the two and applies the full one.
	IncrementalShadow IncrementalMode = "shadow"
	// IncrementalOn plans from the kept view and the change feed.
	IncrementalOn IncrementalMode = "on"
)

// DefaultResyncInterval is the default of scheduler.resync_interval: how
// often a leader in incremental_tick on compares its kept view with a fresh
// read of every active run (ADR 0115 section 3).
const DefaultResyncInterval = time.Minute

// ViewSource is what the incremental tick reads through (ADR 0115 section 2):
// the full view, loaded once per leadership and after a gap, then the runs
// the change feed names since the previous read. Every read goes to the
// primary; internal/serverapp wires a source over the plan_changes feed.
type ViewSource interface {
	// Load sets the feed's switch, waits until no transaction that read it as
	// off is running, and loads every active run in one REPEATABLE READ
	// transaction, whose snapshot becomes the watermark.
	Load(ctx context.Context) ([]RunState, error)
	// Changes reads the feed rows committed since the watermark and, in the
	// same snapshot, the active runs they name (a run, or every run of a named
	// DAG or tenant) and the runs req asks for. The watermark moves to that
	// snapshot.
	Changes(ctx context.Context, req ChangeRequest) (ChangeSet, error)
	// Prune deletes the feed rows below the watermark's xmin and exports the
	// feed's health.
	Prune(ctx context.Context) error
}

// ChangeRequest is what a tick asks of ViewSource.Changes besides the feed.
type ChangeRequest struct {
	// Reload lists runs to read again whatever the feed says: the runs whose
	// planning reads their previous run (depends_on_past), which the view
	// does not hold.
	Reload []string
	// Full also returns every active run, in the store's order, read in the
	// same snapshot: the full tick of shadow mode.
	Full bool
	// Resync, when set, is called with every active run, a page at a time,
	// read in the same snapshot: the resync of ADR 0115 section 3.
	Resync func(page []RunState) error
}

// ChangeSet is what ViewSource.Changes found.
type ChangeSet struct {
	// Reload reports that the changes cannot be trusted to be complete (the
	// switch had lapsed, or a failover moved the transaction counter back or
	// changed the server): the caller loads its full view again.
	Reload bool
	// Runs are the active runs the feed named or the request asked for, in
	// the store's order.
	Runs []RunState
	// Gone lists the runs the feed named, or the request asked for, that are
	// no longer active (finished, deleted).
	Gone []string
	// PoolsChanged reports that a pool's slots changed.
	PoolsChanged bool
	// Full is every active run, when the request asked for it.
	Full []RunState
}
