package storage

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/dexadata/dexaflow/internal/domain"
)

// ReadRouted is a Repository whose list and dashboard reads go to a read
// replica (database.read_url, #2331), while every other method, each write and
// each read of one resource a user acts on, stays on the primary. It embeds
// the primary Repository, so every interface the primary satisfies, optional
// ones included, is still satisfied; the methods below take precedence.
//
// A replica lags the primary, so a routed read can miss a change made a moment
// ago (a run just triggered, a DAG just registered) until the replica replays
// it. The UI polls these reads, so the change shows on a later poll.
type ReadRouted struct {
	*Repository
	reads *Repository
}

// NewReadRouted routes primary's list and dashboard reads to replica, which
// must be a connection to a replica of the primary's database.
func NewReadRouted(primary *Repository, replica *Postgres) *ReadRouted {
	reads := *primary
	reads.q = replica.Queries
	reads.pool = replica.Pool
	return &ReadRouted{Repository: primary, reads: &reads}
}

// ListDags reads from the replica.
func (r *ReadRouted) ListDags(ctx context.Context, tenant string, limit, offset int) ([]domain.DAG, int, error) {
	var v0 []domain.DAG
	var v1 int
	err := r.route(func(repo *Repository) (err error) {
		v0, v1, err = repo.ListDags(ctx, tenant, limit, offset)
		return err
	})
	return v0, v1, err
}

// ListDagsFiltered reads from the replica.
func (r *ReadRouted) ListDagsFiltered(ctx context.Context, tenant, runState string, paused *bool, limit, offset int) ([]domain.DAG, int, error) {
	var v0 []domain.DAG
	var v1 int
	err := r.route(func(repo *Repository) (err error) {
		v0, v1, err = repo.ListDagsFiltered(ctx, tenant, runState, paused, limit, offset)
		return err
	})
	return v0, v1, err
}

// ListDagsWithFilter reads from the replica.
func (r *ReadRouted) ListDagsWithFilter(ctx context.Context, tenant string, filter domain.DagFilter) ([]domain.DAG, int, error) {
	var v0 []domain.DAG
	var v1 int
	err := r.route(func(repo *Repository) (err error) {
		v0, v1, err = repo.ListDagsWithFilter(ctx, tenant, filter)
		return err
	})
	return v0, v1, err
}

// ListDagTags reads from the replica.
func (r *ReadRouted) ListDagTags(ctx context.Context, tenant, pattern, prefixPattern string, limit, offset int) (tags []string, total int, err error) {
	var v0 []string
	var v1 int
	err = r.route(func(repo *Repository) (err error) {
		v0, v1, err = repo.ListDagTags(ctx, tenant, pattern, prefixPattern, limit, offset)
		return err
	})
	return v0, v1, err
}

// LatestRunsForDags reads from the replica.
func (r *ReadRouted) LatestRunsForDags(ctx context.Context, tenant string, dagIDs []string, perDag int) (map[string][]domain.DagRun, error) {
	var v0 map[string][]domain.DagRun
	err := r.route(func(repo *Repository) (err error) {
		v0, err = repo.LatestRunsForDags(ctx, tenant, dagIDs, perDag)
		return err
	})
	return v0, err
}

// ListDagRuns reads from the replica.
func (r *ReadRouted) ListDagRuns(ctx context.Context, tenant, dagID string, limit, offset int) ([]domain.DagRun, int, error) {
	var v0 []domain.DagRun
	var v1 int
	err := r.route(func(repo *Repository) (err error) {
		v0, v1, err = repo.ListDagRuns(ctx, tenant, dagID, limit, offset)
		return err
	})
	return v0, v1, err
}

// ListDagRunsWithFilter reads from the replica.
func (r *ReadRouted) ListDagRunsWithFilter(ctx context.Context, tenant, dagID string, filter domain.DagRunFilter) (runs []domain.DagRun, total int, err error) {
	var v0 []domain.DagRun
	var v1 int
	err = r.route(func(repo *Repository) (err error) {
		v0, v1, err = repo.ListDagRunsWithFilter(ctx, tenant, dagID, filter)
		return err
	})
	return v0, v1, err
}

// ListDagRunsPage reads from the replica.
func (r *ReadRouted) ListDagRunsPage(ctx context.Context, tenant, dagID string, limit, offset int) ([]domain.DagRun, error) {
	var v0 []domain.DagRun
	err := r.route(func(repo *Repository) (err error) {
		v0, err = repo.ListDagRunsPage(ctx, tenant, dagID, limit, offset)
		return err
	})
	return v0, err
}

// ListDagRunsAfter reads from the replica.
func (r *ReadRouted) ListDagRunsAfter(ctx context.Context, tenant, dagID string, states []string, after domain.PageCursor, limit int) ([]domain.DagRun, int, error) {
	var v0 []domain.DagRun
	var v1 int
	err := r.route(func(repo *Repository) (err error) {
		v0, v1, err = repo.ListDagRunsAfter(ctx, tenant, dagID, states, after, limit)
		return err
	})
	return v0, v1, err
}

// DagRunVersionLabels reads from the replica.
func (r *ReadRouted) DagRunVersionLabels(ctx context.Context, tenant, dagID string, runIDs []string) (map[string]string, error) {
	var v0 map[string]string
	err := r.route(func(repo *Repository) (err error) {
		v0, err = repo.DagRunVersionLabels(ctx, tenant, dagID, runIDs)
		return err
	})
	return v0, err
}

// ListTaskInstances reads from the replica.
func (r *ReadRouted) ListTaskInstances(ctx context.Context, tenant, dagID, runID string, limit, offset int) ([]domain.TaskInstance, int, error) {
	var v0 []domain.TaskInstance
	var v1 int
	err := r.route(func(repo *Repository) (err error) {
		v0, v1, err = repo.ListTaskInstances(ctx, tenant, dagID, runID, limit, offset)
		return err
	})
	return v0, v1, err
}

// ListTaskInstancesWithFilter reads from the replica.
func (r *ReadRouted) ListTaskInstancesWithFilter(ctx context.Context, tenant, dagID, runID string, filter domain.TaskInstanceFilter) (tis []domain.TaskInstance, total int, err error) {
	var v0 []domain.TaskInstance
	var v1 int
	err = r.route(func(repo *Repository) (err error) {
		v0, v1, err = repo.ListTaskInstancesWithFilter(ctx, tenant, dagID, runID, filter)
		return err
	})
	return v0, v1, err
}

// TaskInstancesForRuns reads from the replica.
func (r *ReadRouted) TaskInstancesForRuns(ctx context.Context, tenant, dagID string, runIDs []string) ([]domain.TaskInstance, error) {
	var v0 []domain.TaskInstance
	err := r.route(func(repo *Repository) (err error) {
		v0, err = repo.TaskInstancesForRuns(ctx, tenant, dagID, runIDs)
		return err
	})
	return v0, err
}

// DagStats reads from the replica.
func (r *ReadRouted) DagStats(ctx context.Context, tenant string) (domain.DagStats, error) {
	var v0 domain.DagStats
	err := r.route(func(repo *Repository) (err error) {
		v0, err = repo.DagStats(ctx, tenant)
		return err
	})
	return v0, err
}

// HistoricalMetrics reads from the replica.
func (r *ReadRouted) HistoricalMetrics(ctx context.Context, tenant string, since, until time.Time) (domain.HistoricalMetrics, error) {
	var v0 domain.HistoricalMetrics
	err := r.route(func(repo *Repository) (err error) {
		v0, err = repo.HistoricalMetrics(ctx, tenant, since, until)
		return err
	})
	return v0, err
}

// ListAuditLogs reads from the replica.
func (r *ReadRouted) ListAuditLogs(ctx context.Context, tenant, dagID string, limit, offset int) ([]domain.AuditLogEntry, int, error) {
	var v0 []domain.AuditLogEntry
	var v1 int
	err := r.route(func(repo *Repository) (err error) {
		v0, v1, err = repo.ListAuditLogs(ctx, tenant, dagID, limit, offset)
		return err
	})
	return v0, v1, err
}

// ListAuditLogsAfter reads from the replica.
func (r *ReadRouted) ListAuditLogsAfter(ctx context.Context, tenant, dagID string, after domain.PageCursor, limit int) ([]domain.AuditLogEntry, int, error) {
	var v0 []domain.AuditLogEntry
	var v1 int
	err := r.route(func(repo *Repository) (err error) {
		v0, v1, err = repo.ListAuditLogsAfter(ctx, tenant, dagID, after, limit)
		return err
	})
	return v0, v1, err
}

// route runs call on the replica, and again on the primary when the replica
// cannot be reached, so a replica outage slows the list pages instead of
// breaking them.
func (r *ReadRouted) route(call func(*Repository) error) error {
	err := call(r.reads)
	if err == nil || !replicaUnreachable(err) {
		return err
	}
	return call(r.Repository)
}

// replicaUnreachable reports an error of the connection, not of the query: no
// connection could be made, or the statement was never sent.
func replicaUnreachable(err error) bool {
	var ce *pgconn.ConnectError
	return errors.As(err, &ce) || pgconn.SafeToRetry(err)
}
