package api

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/domain"
)

// The panels that read across runs or DAGs (#1929): the calendar tab, the
// cross-DAG run list and a DAG's task instances across its runs. Each is
// served when the store implements its reader and stays the empty answer
// otherwise.

// CalendarReader counts a DAG's runs by state and by "day" or "hour" of their
// logical date in UTC, oldest first.
type CalendarReader interface {
	DagRunCalendar(ctx context.Context, tenant, dagID, granularity string, rng domain.CalendarRange) ([]domain.CalendarBucket, error)
}

// TenantDagRunLister lists the runs of every DAG of the tenant, newest first,
// with the total, for GET /api/v2/dags/~/dagRuns.
type TenantDagRunLister interface {
	ListTenantDagRuns(ctx context.Context, tenant string, filter domain.DagRunFilter) ([]domain.DagRun, int, error)
}

// CrossRunTaskInstanceLister lists one DAG's task instances across its runs,
// newest run first, with the total, for GET
// /api/v2/dags/{dag_id}/dagRuns/~/taskInstances.
type CrossRunTaskInstanceLister interface {
	ListDagTaskInstancesAcrossRuns(ctx context.Context, tenant, dagID string, filter domain.TaskInstanceFilter) ([]domain.RunTaskInstance, int, error)
}

// TenantTaskInstanceLister lists the task instances of every DAG of the
// tenant across their runs, newest run first, with the total, for GET
// /api/v2/dags/~/dagRuns/~/taskInstances.
type TenantTaskInstanceLister interface {
	ListTenantTaskInstances(ctx context.Context, tenant string, filter domain.TaskInstanceFilter) ([]domain.RunTaskInstance, int, error)
}

// calendarBucketDTO is Airflow's CalendarTimeRangeResponse.
type calendarBucketDTO struct {
	Date  time.Time `json:"date"`
	State string    `json:"state"`
	Count int       `json:"count"`
}

// calendarHandler serves GET /ui/calendar/{dag_id}: the DAG's runs counted by
// state per day (granularity=daily, the default) or per hour (hourly) of their
// logical date in UTC, within the optional logical_date bounds. Planned
// future runs are not counted: Dexaflow does not expand the schedule here.
func calendarHandler(store CalendarReader) gin.HandlerFunc {
	return func(c *gin.Context) {
		granularity := "day"
		switch g := c.DefaultQuery("granularity", "daily"); g {
		case "daily":
		case "hourly":
			granularity = "hour"
		default:
			AbortProblem(c, http.StatusBadRequest, "bad request", fmt.Sprintf("granularity must be daily or hourly, not %q", g))
			return
		}
		var rng domain.CalendarRange
		if err := parseTimeQueries(c, map[string]**time.Time{
			"logical_date_gte": &rng.Gte, "logical_date_gt": &rng.Gt,
			"logical_date_lte": &rng.Lte, "logical_date_lt": &rng.Lt,
		}); err != nil {
			AbortProblem(c, http.StatusBadRequest, "bad request", err.Error())
			return
		}
		buckets, err := store.DagRunCalendar(c.Request.Context(), tenantOf(c), c.Param("dag_id"), granularity, rng)
		if err != nil {
			handleRepoError(c, err)
			return
		}
		out := make([]calendarBucketDTO, 0, len(buckets))
		for _, b := range buckets {
			out = append(out, calendarBucketDTO{Date: b.Date.UTC(), State: b.State, Count: b.Count})
		}
		c.JSON(http.StatusOK, gin.H{"total_entries": len(out), "dag_runs": out})
	}
}

// parseTimeQueries reads each named RFC 3339 query parameter into its target;
// an absent one stays nil.
func parseTimeQueries(c *gin.Context, dst map[string]**time.Time) error {
	for name, target := range dst {
		raw := c.Query(name)
		if raw == "" {
			continue
		}
		t, err := time.Parse(time.RFC3339, raw)
		if err != nil {
			return fmt.Errorf("%s must be an RFC 3339 timestamp: %q", name, raw)
		}
		*target = &t
	}
	return nil
}

// runAfterBounds reads the logical date range of the cross-run lists: the
// UI sends run_after_gte and run_after_lte, which in Dexaflow is the logical
// date, and logical_date_gte and logical_date_lte name it directly. When both
// spellings of one bound are given, the narrower one applies.
func runAfterBounds(c *gin.Context) (gte, lte *time.Time, err error) {
	var ra, rb, la, lb *time.Time
	if err := parseTimeQueries(c, map[string]**time.Time{
		"run_after_gte": &ra, "run_after_lte": &rb, "logical_date_gte": &la, "logical_date_lte": &lb,
	}); err != nil {
		return nil, nil, err
	}
	return laterOf(ra, la), earlierOf(rb, lb), nil
}

func laterOf(a, b *time.Time) *time.Time {
	if a == nil || (b != nil && b.After(*a)) {
		return b
	}
	return a
}

func earlierOf(a, b *time.Time) *time.Time {
	if a == nil || (b != nil && b.Before(*a)) {
		return b
	}
	return a
}

// listTenantDagRuns answers GET /api/v2/dags/~/dagRuns from store: the runs
// of every DAG of the tenant, with the per-DAG list's filters plus
// dag_id_pattern and the run_after range, paged by offset.
func listTenantDagRuns(c *gin.Context, store TenantDagRunLister) {
	limit, offset := pagination(c)
	if raw := c.Query("cursor"); raw != "" {
		cur, err := decodeListCursor(raw)
		if err != nil || cur.Keyset != nil {
			AbortProblem(c, http.StatusBadRequest, "bad request", errBadCursor.Error())
			return
		}
		offset = cur.Offset
	}
	filter, err := parseDagRunFilter(c, limit, offset)
	if err == nil {
		filter.LogicalDateGte, filter.LogicalDateLte, err = runAfterBounds(c)
	}
	if err != nil {
		AbortProblem(c, http.StatusBadRequest, "bad request", err.Error())
		return
	}
	filter.DagIDPattern = c.Query("dag_id_pattern")
	runs, total, err := store.ListTenantDagRuns(c.Request.Context(), tenantOf(c), filter)
	if err != nil {
		handleRepoError(c, err)
		return
	}
	out := dagRunCollectionDTO{DagRuns: make([]dagRunDTO, 0, len(runs)), TotalEntries: total}
	for _, r := range runs {
		out.DagRuns = append(out.DagRuns, toDagRunDTO(r))
	}
	setPaginationLinks(c, total, limit, offset)
	if cursorMode(c) {
		if len(runs) > 0 && offset+len(runs) < total {
			next := encodeOffsetCursor(offset + len(runs))
			out.NextCursor = &next
		}
		out.PreviousCursor = previousOffsetCursor(offset, limit)
	}
	c.JSON(http.StatusOK, out)
}

// listCrossRunTaskInstances answers GET
// /api/v2/dags/{dag_id}/dagRuns/~/taskInstances from store: the DAG's task
// instances over all its runs with the per-run list's filters plus the
// run_after range, each carrying its own run's logical date and version.
func listCrossRunTaskInstances(c *gin.Context, store CrossRunTaskInstanceLister, versions DagVersionLister, filter domain.TaskInstanceFilter) {
	var err error
	filter.LogicalDateGte, filter.LogicalDateLte, err = runAfterBounds(c)
	if err != nil {
		AbortProblem(c, http.StatusBadRequest, "bad request", err.Error())
		return
	}
	tis, total, err := store.ListDagTaskInstancesAcrossRuns(c.Request.Context(), tenantOf(c), c.Param("dag_id"), filter)
	if err != nil {
		handleRepoError(c, err)
		return
	}
	pinned := pinnedDagVersions(c, versions)
	byLabel := map[string]*dagVersionDTO{}
	writeRunTaskInstances(c, tis, total, filter, func(ti domain.RunTaskInstance) *dagVersionDTO {
		v, ok := byLabel[ti.RunVersion]
		if !ok {
			v = pinned.version(ti.RunVersion)
			byLabel[ti.RunVersion] = v
		}
		return v
	})
}

// listTenantTaskInstances answers GET /api/v2/dags/~/dagRuns/~/taskInstances
// from store: the task instances of every DAG of the tenant with the per-run
// list's filters plus dag_id_pattern and the run_after range, each carrying
// its own DAG, its run's logical date and the version the run is pinned to.
func listTenantTaskInstances(c *gin.Context, store TenantTaskInstanceLister, versions DagVersionLister, filter domain.TaskInstanceFilter) {
	var err error
	filter.LogicalDateGte, filter.LogicalDateLte, err = runAfterBounds(c)
	if err != nil {
		AbortProblem(c, http.StatusBadRequest, "bad request", err.Error())
		return
	}
	filter.DagIDPattern = c.Query("dag_id_pattern")
	tis, total, err := store.ListTenantTaskInstances(c.Request.Context(), tenantOf(c), filter)
	if err != nil {
		handleRepoError(c, err)
		return
	}
	pinnedByDag := map[string]pinnedVersions{}
	byLabel := map[[2]string]*dagVersionDTO{}
	writeRunTaskInstances(c, tis, total, filter, func(ti domain.RunTaskInstance) *dagVersionDTO {
		key := [2]string{ti.DagID, ti.RunVersion}
		if v, ok := byLabel[key]; ok {
			return v
		}
		pinned, ok := pinnedByDag[ti.DagID]
		if !ok {
			pinned = pinnedDagVersionsOf(c.Request.Context(), tenantOf(c), ti.DagID, versions)
			pinnedByDag[ti.DagID] = pinned
		}
		v := pinned.version(ti.RunVersion)
		byLabel[key] = v
		return v
	})
}

// writeRunTaskInstances answers a page of task instances read across runs,
// each with its run's logical date and the version versionOf names.
func writeRunTaskInstances(c *gin.Context, tis []domain.RunTaskInstance, total int, filter domain.TaskInstanceFilter, versionOf func(domain.RunTaskInstance) *dagVersionDTO) {
	out := taskInstanceCollectionDTO{TaskInstances: make([]taskInstanceDTO, 0, len(tis)), TotalEntries: total}
	for _, ti := range tis {
		dto := toTaskInstanceDTO(ti.TaskInstance)
		logical := ti.RunLogicalDate
		dto.LogicalDate, dto.RunAfter = &logical, &logical
		dto.DagVersion = versionOf(ti)
		out.TaskInstances = append(out.TaskInstances, dto)
	}
	setPaginationLinks(c, total, filter.Limit, filter.Offset)
	if cursorMode(c) {
		if len(tis) > 0 && filter.Offset+len(tis) < total {
			next := encodeOffsetCursor(filter.Offset + len(tis))
			out.NextCursor = &next
		}
		out.PreviousCursor = previousOffsetCursor(filter.Offset, filter.Limit)
	}
	c.JSON(http.StatusOK, out)
}
