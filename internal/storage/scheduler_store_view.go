package storage

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/dexadata/dexaflow/internal/scheduler"
	"github.com/dexadata/dexaflow/internal/storage/queries"
)

// The incremental tick's reads (ADR 0115 sections 2 and 3, #2332). Each runs
// in one REPEATABLE READ, read only transaction, so the feed rows, the runs
// they name, the full read of shadow mode and the resync's pages all see one
// snapshot, which is the next watermark. The store must be on the primary:
// a read replica's snapshot is not the primary's.

// viewTxBeginner opens the snapshot transaction; *pgxpool.Pool implements it.
type viewTxBeginner interface {
	BeginTx(ctx context.Context, opts pgx.TxOptions) (pgx.Tx, error)
}

// resyncPageSize is the runs one page of the resync reads.
const resyncPageSize = 500

// snapshotTx runs fn in a REPEATABLE READ, read only transaction and hands it
// the transaction's snapshot.
func (s *SchedulerStore) snapshotTx(ctx context.Context, fn func(q *queries.Queries, snap FeedSnapshot) error) error {
	if s.txb == nil {
		return errors.New("the scheduler store has no pool to open a snapshot on")
	}
	tx, err := s.txb.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return fmt.Errorf("opening the view's snapshot: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }() //nolint:errcheck // best-effort; the commit path returns the meaningful error
	q := s.q.WithTx(tx)
	text, err := q.TransactionSnapshot(ctx)
	if err != nil {
		return fmt.Errorf("reading the view's snapshot: %w", err)
	}
	snap, err := ParseFeedSnapshot(text)
	if err != nil {
		return err
	}
	if err := fn(q, snap); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// LoadView reads every active run, as ActiveRuns does, in one snapshot and
// returns that snapshot: the watermark the feed is read from next.
func (s *SchedulerStore) LoadView(ctx context.Context) ([]scheduler.RunState, FeedSnapshot, error) {
	var (
		runs []scheduler.RunState
		at   FeedSnapshot
	)
	err := s.snapshotTx(ctx, func(q *queries.Queries, snap FeedSnapshot) error {
		rows, err := q.ListActiveDagRuns(ctx)
		if err != nil {
			return fmt.Errorf("listing active runs: %w", err)
		}
		runs, err = s.projectRuns(ctx, q, rows, true)
		at = snap
		return err
	})
	if err != nil {
		return nil, FeedSnapshot{}, err
	}
	return runs, at, nil
}

// ViewChanges is what ReadViewChanges found: the feed rows, the snapshot they
// were read in, and the scheduler's change set.
type ViewChanges struct {
	Changes  []PlanChange
	Snapshot FeedSnapshot
	Set      scheduler.ChangeSet
}

// ReadViewChanges reads, in one snapshot, the feed rows committed since prev
// was taken, the active runs they name (each named run, every run of a named
// DAG or tenant) with the runs req.Reload asks for, and, as req asks, every
// active run (req.Full) and the resync's pages (req.Resync).
func (s *SchedulerStore) ReadViewChanges(ctx context.Context, prev FeedSnapshot, req scheduler.ChangeRequest) (ViewChanges, error) {
	var out ViewChanges
	err := s.snapshotTx(ctx, func(q *queries.Queries, snap FeedSnapshot) error {
		out.Snapshot = snap
		changes, err := readFeed(ctx, q, prev)
		if err != nil {
			return err
		}
		out.Changes = changes
		if out.Set, err = s.reloadNamed(ctx, q, changes, req.Reload); err != nil {
			return err
		}
		if req.Full {
			rows, err := q.ListActiveDagRuns(ctx)
			if err != nil {
				return fmt.Errorf("listing active runs: %w", err)
			}
			if out.Set.Full, err = s.projectRuns(ctx, q, rows, true); err != nil {
				return err
			}
		}
		if req.Resync != nil {
			return s.resyncPages(ctx, q, req.Resync)
		}
		return nil
	})
	if err != nil {
		return ViewChanges{}, err
	}
	return out, nil
}

// readFeed reads the feed rows committed since prev in the transaction's
// snapshot. The statement's own snapshot is the transaction's.
func readFeed(ctx context.Context, q *queries.Queries, prev FeedSnapshot) ([]PlanChange, error) {
	inFlight := make([]string, len(prev.Xip))
	for i, x := range prev.Xip {
		inFlight[i] = strconv.FormatUint(x, 10)
	}
	rows, err := q.ReadPlanChanges(ctx, queries.ReadPlanChangesParams{
		AfterXmax: strconv.FormatUint(prev.Xmax, 10),
		InFlight:  inFlight,
	})
	if err != nil {
		return nil, fmt.Errorf("reading plan changes: %w", err)
	}
	out := make([]PlanChange, 0, len(rows))
	for _, r := range rows {
		if r.Kind == nil || !r.Key.Valid {
			continue
		}
		out = append(out, PlanChange{Kind: PlanChangeKind(*r.Kind), Key: uuidToString(r.Key)})
	}
	return out, nil
}

// namedKeys sorts the feed rows by kind; extra runs are added to the runs.
type namedKeys struct {
	runs, dags, tenants []pgtype.UUID
	asked               map[string]bool
	pools               bool
}

func collectNamed(changes []PlanChange, extra []string) namedKeys {
	n := namedKeys{asked: map[string]bool{}}
	seen := map[PlanChange]bool{}
	add := func(dst *[]pgtype.UUID, key string) {
		id, err := parseUUID(key)
		if err == nil {
			*dst = append(*dst, id)
		}
	}
	for _, c := range changes {
		if seen[c] {
			continue
		}
		seen[c] = true
		switch c.Kind {
		case PlanChangeRun:
			n.asked[c.Key] = true
			add(&n.runs, c.Key)
		case PlanChangeDag:
			add(&n.dags, c.Key)
		case PlanChangeTenant:
			add(&n.tenants, c.Key)
		case PlanChangePool:
			n.pools = true
		}
	}
	for _, id := range extra {
		if !n.asked[id] {
			n.asked[id] = true
			add(&n.runs, id)
		}
	}
	return n
}

// reloadNamed reads the active runs the feed rows name and the extra runs,
// and lists as gone the named runs that are not active any more.
func (s *SchedulerStore) reloadNamed(ctx context.Context, q *queries.Queries, changes []PlanChange, extra []string) (scheduler.ChangeSet, error) {
	n := collectNamed(changes, extra)
	set := scheduler.ChangeSet{PoolsChanged: n.pools}
	if len(n.runs)+len(n.dags)+len(n.tenants) == 0 {
		return set, nil
	}
	keyed, err := q.ListActiveDagRunsByKeys(ctx, queries.ListActiveDagRunsByKeysParams{
		RunIds: nonNilUUIDs(n.runs), DagIds: nonNilUUIDs(n.dags), TenantIds: nonNilUUIDs(n.tenants),
	})
	if err != nil {
		return set, fmt.Errorf("reloading changed runs: %w", err)
	}
	rows := make([]queries.ListActiveDagRunsRow, len(keyed))
	for i, r := range keyed {
		rows[i] = queries.ListActiveDagRunsRow(r)
	}
	if set.Runs, err = s.projectRuns(ctx, q, rows, false); err != nil {
		return set, err
	}
	for _, r := range set.Runs {
		delete(n.asked, r.RunID)
	}
	for id := range n.asked {
		set.Gone = append(set.Gone, id)
	}
	return set, nil
}

// resyncPages hands every active run to fn, resyncPageSize runs at a time,
// so the resync holds one page beside the kept view, never a second view.
func (s *SchedulerStore) resyncPages(ctx context.Context, q *queries.Queries, fn func([]scheduler.RunState) error) error {
	after := queries.ListActiveDagRunsPageParams{
		AfterQueuedAt: pgtype.Timestamptz{InfinityModifier: pgtype.NegativeInfinity, Valid: true},
		AfterID:       pgtype.UUID{Valid: true},
		PageSize:      resyncPageSize,
	}
	for {
		page, err := q.ListActiveDagRunsPage(ctx, after)
		if err != nil {
			return fmt.Errorf("reading active runs for the resync: %w", err)
		}
		if len(page) == 0 {
			return nil
		}
		rows := make([]queries.ListActiveDagRunsRow, len(page))
		for i, r := range page {
			rows[i] = queries.ListActiveDagRunsRow(r)
		}
		runs, err := s.projectRuns(ctx, q, rows, false)
		if err != nil {
			return err
		}
		if err := fn(runs); err != nil {
			return err
		}
		last := page[len(page)-1].DagRun
		after.AfterQueuedAt, after.AfterID = last.QueuedAt, last.ID
		if len(page) < resyncPageSize {
			return nil
		}
	}
}

// nonNilUUIDs keeps an empty list an empty array, not NULL, in the query.
func nonNilUUIDs(ids []pgtype.UUID) []pgtype.UUID {
	if ids == nil {
		return []pgtype.UUID{}
	}
	return ids
}
