package storage

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/storage/queries"
)

// CrossDagDependencies lists the cross-DAG tasks of the tenant's active DAGs
// at their current versions (ADR 0103, #2344): each external_wait with the DAG
// it waits on, each trigger_dag_run with the DAG it triggers.
func (r *Repository) CrossDagDependencies(ctx context.Context, tenant string) ([]domain.CrossDagDependency, error) {
	tid, err := r.tenantID(ctx, tenant)
	if err != nil {
		return nil, err
	}
	rows, err := r.q.CrossDagDependencies(ctx, tid)
	if err != nil {
		return nil, fmt.Errorf("reading cross-DAG dependencies: %w", err)
	}
	out := make([]domain.CrossDagDependency, 0, len(rows))
	for _, row := range rows {
		out = append(out, crossDagDependency(row))
	}
	return out, nil
}

func crossDagDependency(row queries.CrossDagDependenciesRow) domain.CrossDagDependency {
	return domain.CrossDagDependency{DagID: row.DagID, TaskID: row.TaskID, Type: domain.TaskType(row.TaskType), OtherDagID: row.OtherDagID}
}

// DagRunIDsAtLogicalDate lists the runs of dagID at logicalDate in the
// tenant, oldest first, at most 100: the runs a clear reaches through an
// ExternalTaskMarker (ADR 0103 item 6, #2344). A DAG the tenant does not
// have is domain.ErrNotFound.
func (r *Repository) DagRunIDsAtLogicalDate(ctx context.Context, tenant, dagID string, logicalDate time.Time) ([]string, error) {
	dag, err := r.resolveDag(ctx, tenant, dagID)
	if err != nil {
		return nil, err
	}
	ids, err := r.q.DagRunIDsAtLogicalDate(ctx, queries.DagRunIDsAtLogicalDateParams{
		TenantID: dag.TenantID, DagID: dag.ID, LogicalDate: pgtype.Timestamptz{Time: logicalDate, Valid: true},
	})
	if err != nil {
		return nil, fmt.Errorf("listing the runs of %s at %s: %w", dagID, logicalDate.Format(time.RFC3339), err)
	}
	return ids, nil
}
