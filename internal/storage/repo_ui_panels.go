package storage

import (
	"context"
	"fmt"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/storage/queries"
)

// maxCalendarBuckets bounds one calendar answer: a year of hours with runs in
// one state is about 9,000 buckets, so a wider answer is cut, keeping its
// newest part, which the calendar opens on.
const maxCalendarBuckets = 10000

// DagRunCalendar counts the DAG's runs by state and by "day" or "hour" of
// their logical date in UTC, oldest first, for the calendar tab (#1929).
func (r *Repository) DagRunCalendar(ctx context.Context, tenant, dagID, granularity string, rng domain.CalendarRange) ([]domain.CalendarBucket, error) {
	if granularity != "day" && granularity != "hour" {
		return nil, domain.Safef(domain.ErrValidation, "granularity must be day or hour, not %q", granularity)
	}
	dag, err := r.resolveDag(ctx, tenant, dagID)
	if err != nil {
		return nil, err
	}
	rows, err := r.q.CalendarDagRuns(ctx, queries.CalendarDagRunsParams{
		Granularity:    granularity,
		TenantID:       dag.TenantID,
		DagID:          dag.ID,
		LogicalDateGte: ptrTimestamptz(rng.Gte),
		LogicalDateGt:  ptrTimestamptz(rng.Gt),
		LogicalDateLte: ptrTimestamptz(rng.Lte),
		LogicalDateLt:  ptrTimestamptz(rng.Lt),
		RowLimit:       maxCalendarBuckets,
	})
	if err != nil {
		return nil, fmt.Errorf("counting runs for the calendar: %w", err)
	}
	// The query reads newest first; the answer is oldest first.
	out := make([]domain.CalendarBucket, 0, len(rows))
	for i := len(rows) - 1; i >= 0; i-- {
		row := rows[i]
		out = append(out, domain.CalendarBucket{Date: timeVal(row.Bucket), State: row.State, Count: int(row.Runs)})
	}
	return out, nil
}

// ListTenantDagRuns lists the runs of every active DAG of the tenant, newest
// first, with the total, for GET /api/v2/dags/~/dagRuns (#1929).
func (r *Repository) ListTenantDagRuns(ctx context.Context, tenant string, filter domain.DagRunFilter) ([]domain.DagRun, int, error) {
	tid, err := r.tenantID(ctx, tenant)
	if err != nil {
		return nil, 0, err
	}
	states := filter.States
	if states == nil {
		states = []string{}
	}
	rows, err := r.q.ListTenantDagRunsFiltered(ctx, queries.ListTenantDagRunsFilteredParams{
		TenantID:           tid,
		States:             states,
		DagIDPattern:       strPtr(filter.DagIDPattern),
		RunIDPattern:       strPtr(filter.RunIDPattern),
		RunIDPrefixPattern: strPtr(filter.RunIDPrefixPattern),
		RunType:            strPtr(filter.RunType),
		StartDateGte:       ptrTimestamptz(filter.StartDateGte),
		StartDateLte:       ptrTimestamptz(filter.StartDateLte),
		EndDateGte:         ptrTimestamptz(filter.EndDateGte),
		EndDateLte:         ptrTimestamptz(filter.EndDateLte),
		LogicalDateGte:     ptrTimestamptz(filter.LogicalDateGte),
		LogicalDateLte:     ptrTimestamptz(filter.LogicalDateLte),
		RowLimit:           toInt32(filter.Limit),
		RowOffset:          toInt32(filter.Offset),
	})
	if err != nil {
		return nil, 0, fmt.Errorf("listing the tenant's dag runs: %w", err)
	}
	cnt, err := r.q.CountTenantDagRunsFiltered(ctx, queries.CountTenantDagRunsFilteredParams{
		TenantID:           tid,
		States:             states,
		DagIDPattern:       strPtr(filter.DagIDPattern),
		RunIDPattern:       strPtr(filter.RunIDPattern),
		RunIDPrefixPattern: strPtr(filter.RunIDPrefixPattern),
		RunType:            strPtr(filter.RunType),
		StartDateGte:       ptrTimestamptz(filter.StartDateGte),
		StartDateLte:       ptrTimestamptz(filter.StartDateLte),
		EndDateGte:         ptrTimestamptz(filter.EndDateGte),
		EndDateLte:         ptrTimestamptz(filter.EndDateLte),
		LogicalDateGte:     ptrTimestamptz(filter.LogicalDateGte),
		LogicalDateLte:     ptrTimestamptz(filter.LogicalDateLte),
	})
	if err != nil {
		return nil, 0, fmt.Errorf("counting the tenant's dag runs: %w", err)
	}
	out := make([]domain.DagRun, 0, len(rows))
	for _, row := range rows {
		run := mapDagRun(row.DagRun, row.DagName)
		if row.DagVersionLabel != nil {
			run.Version = *row.DagVersionLabel
		}
		out = append(out, run)
	}
	return out, int(cnt), nil
}

// ListDagTaskInstancesAcrossRuns lists one DAG's task instances over all its
// runs, newest run first, with the total, for GET
// /api/v2/dags/{dag_id}/dagRuns/~/taskInstances (#1929).
func (r *Repository) ListDagTaskInstancesAcrossRuns(ctx context.Context, tenant, dagID string, filter domain.TaskInstanceFilter) ([]domain.RunTaskInstance, int, error) {
	dag, err := r.resolveDag(ctx, tenant, dagID)
	if err != nil {
		return nil, 0, err
	}
	states := filter.States
	if states == nil {
		states = []string{}
	}
	rows, err := r.q.ListDagTaskInstancesAcrossRuns(ctx, queries.ListDagTaskInstancesAcrossRunsParams{
		TenantID:            dag.TenantID,
		DagID:               dag.ID,
		States:              states,
		TaskIDPattern:       strPtr(filter.TaskIDPattern),
		TaskIDPrefixPattern: strPtr(filter.TaskIDPrefixPattern),
		Pool:                strPtr(filter.Pool),
		LogicalDateGte:      ptrTimestamptz(filter.LogicalDateGte),
		LogicalDateLte:      ptrTimestamptz(filter.LogicalDateLte),
		RowLimit:            toInt32(filter.Limit),
		RowOffset:           toInt32(filter.Offset),
	})
	if err != nil {
		return nil, 0, fmt.Errorf("listing task instances across runs: %w", err)
	}
	cnt, err := r.q.CountDagTaskInstancesAcrossRuns(ctx, queries.CountDagTaskInstancesAcrossRunsParams{
		TenantID:            dag.TenantID,
		DagID:               dag.ID,
		States:              states,
		TaskIDPattern:       strPtr(filter.TaskIDPattern),
		TaskIDPrefixPattern: strPtr(filter.TaskIDPrefixPattern),
		Pool:                strPtr(filter.Pool),
		LogicalDateGte:      ptrTimestamptz(filter.LogicalDateGte),
		LogicalDateLte:      ptrTimestamptz(filter.LogicalDateLte),
	})
	if err != nil {
		return nil, 0, fmt.Errorf("counting task instances across runs: %w", err)
	}
	out := make([]domain.RunTaskInstance, 0, len(rows))
	for _, row := range rows {
		ti := domain.RunTaskInstance{
			TaskInstance:   mapTaskInstance(row.TaskInstance, dagID, row.RunName),
			RunLogicalDate: timeVal(row.RunLogicalDate),
		}
		if row.DagVersionLabel != nil {
			ti.RunVersion = *row.DagVersionLabel
		}
		out = append(out, ti)
	}
	return out, int(cnt), nil
}

// ListTenantTaskInstances lists the task instances of every active DAG of the
// tenant over all their runs, newest run first, with the total, for GET
// /api/v2/dags/~/dagRuns/~/taskInstances: the Task Instances page and the
// home dashboard's task counts.
func (r *Repository) ListTenantTaskInstances(ctx context.Context, tenant string, filter domain.TaskInstanceFilter) ([]domain.RunTaskInstance, int, error) {
	tid, err := r.tenantID(ctx, tenant)
	if err != nil {
		return nil, 0, err
	}
	states := filter.States
	if states == nil {
		states = []string{}
	}
	rows, err := r.q.ListTenantTaskInstancesAcrossRuns(ctx, queries.ListTenantTaskInstancesAcrossRunsParams{
		TenantID:            tid,
		States:              states,
		DagIDPattern:        strPtr(filter.DagIDPattern),
		TaskIDPattern:       strPtr(filter.TaskIDPattern),
		TaskIDPrefixPattern: strPtr(filter.TaskIDPrefixPattern),
		Pool:                strPtr(filter.Pool),
		LogicalDateGte:      ptrTimestamptz(filter.LogicalDateGte),
		LogicalDateLte:      ptrTimestamptz(filter.LogicalDateLte),
		RowLimit:            toInt32(filter.Limit),
		RowOffset:           toInt32(filter.Offset),
	})
	if err != nil {
		return nil, 0, fmt.Errorf("listing the tenant's task instances: %w", err)
	}
	cnt, err := r.q.CountTenantTaskInstancesAcrossRuns(ctx, queries.CountTenantTaskInstancesAcrossRunsParams{
		TenantID:            tid,
		States:              states,
		DagIDPattern:        strPtr(filter.DagIDPattern),
		TaskIDPattern:       strPtr(filter.TaskIDPattern),
		TaskIDPrefixPattern: strPtr(filter.TaskIDPrefixPattern),
		Pool:                strPtr(filter.Pool),
		LogicalDateGte:      ptrTimestamptz(filter.LogicalDateGte),
		LogicalDateLte:      ptrTimestamptz(filter.LogicalDateLte),
	})
	if err != nil {
		return nil, 0, fmt.Errorf("counting the tenant's task instances: %w", err)
	}
	out := make([]domain.RunTaskInstance, 0, len(rows))
	for _, row := range rows {
		ti := domain.RunTaskInstance{
			TaskInstance:   mapTaskInstance(row.TaskInstance, row.DagName, row.RunName),
			RunLogicalDate: timeVal(row.RunLogicalDate),
		}
		if row.DagVersionLabel != nil {
			ti.RunVersion = *row.DagVersionLabel
		}
		out = append(out, ti)
	}
	return out, int(cnt), nil
}
