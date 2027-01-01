package api

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/xcom"
)

// XComReader reads stored XCom values and lists a task instance's XCom keys for
// the read API.
type XComReader interface {
	GetXCom(ctx context.Context, tenant, dagID, runID, taskID, key string) (xcom.Entry, error)
	ListXComEntries(ctx context.Context, tenant, dagID, runID, taskID string) ([]domain.XComEntryMeta, error)
}

// xComEntryDTO is the Airflow-compatible XComEntry response shape.
type xComEntryDTO struct {
	Key       string          `json:"key"`
	Value     json.RawMessage `json:"value"`
	DagID     string          `json:"dag_id"`
	DagRunID  string          `json:"dag_run_id"`
	TaskID    string          `json:"task_id"`
	Timestamp time.Time       `json:"timestamp"`
	MapIndex  int             `json:"map_index"`
}

func xcomHandler(reader XComReader) gin.HandlerFunc {
	return func(c *gin.Context) {
		serveXComValue(c, reader, c.Param("key"))
	}
}

// serveExtraLinks returns the task's operator deep-link buttons as
// {"extra_links": {name: url, ...}} (#375). The agent stores them as the reserved
// "_extra_links" XCom (computed by the runtime from operator_extra_links); an absent
// entry or nil reader yields an empty (but present) object, which the SPA's
// Object.keys(extra_links) needs to avoid crashing the Details view.
func serveExtraLinks(c *gin.Context, reader XComReader) {
	links := map[string]string{}
	if reader != nil {
		entry, err := reader.GetXCom(c.Request.Context(), tenantOf(c),
			c.Param("dag_id"), c.Param("dag_run_id"), c.Param("task_id"), "_extra_links")
		if err == nil {
			_ = json.Unmarshal(entry.Value, &links) //nolint:errcheck // best-effort; malformed -> empty object
		}
	}
	c.JSON(http.StatusOK, gin.H{"extra_links": links, "total_entries": len(links)})
}

// serveXComValue writes a single XCom entry (with its value). Used by the legacy
// /api/v2/xcoms/... route and the taskInstances/.../xcomEntries/{key} path.
func serveXComValue(c *gin.Context, reader XComReader, key string) {
	entry, err := reader.GetXCom(c.Request.Context(), tenantOf(c),
		c.Param("dag_id"), c.Param("dag_run_id"), c.Param("task_id"), key)
	if err != nil {
		handleRepoError(c, err)
		return
	}
	c.JSON(http.StatusOK, xComEntryDTO{
		Key:       key,
		Value:     json.RawMessage(entry.Value),
		DagID:     c.Param("dag_id"),
		DagRunID:  c.Param("dag_run_id"),
		TaskID:    c.Param("task_id"),
		Timestamp: entry.CreatedAt,
		MapIndex:  -1,
	})
}

// xcomEntryMetaDTO is one Airflow 3.2.1 XComResponse in a list (no value).
type xcomEntryMetaDTO struct {
	Key             string     `json:"key"`
	Timestamp       time.Time  `json:"timestamp"`
	LogicalDate     *time.Time `json:"logical_date"`
	MapIndex        int        `json:"map_index"`
	TaskID          string     `json:"task_id"`
	DagID           string     `json:"dag_id"`
	RunID           string     `json:"run_id"`
	DagDisplayName  string     `json:"dag_display_name"`
	TaskDisplayName string     `json:"task_display_name"`
	RunAfter        time.Time  `json:"run_after"`
}

type xcomEntryCollectionDTO struct {
	XComEntries  []xcomEntryMetaDTO `json:"xcom_entries"`
	TotalEntries int                `json:"total_entries"`
}

// serveXComEntries writes the XCom list for a task instance (keys + metadata, no
// values), matching Airflow 3.2.1's XComCollectionResponse.
func serveXComEntries(c *gin.Context, reader XComReader) {
	dagID, runID, taskID := c.Param("dag_id"), c.Param("dag_run_id"), c.Param("task_id")
	entries, err := reader.ListXComEntries(c.Request.Context(), tenantOf(c), dagID, runID, taskID)
	if err != nil {
		handleRepoError(c, err)
		return
	}
	out := xcomEntryCollectionDTO{XComEntries: make([]xcomEntryMetaDTO, 0, len(entries)), TotalEntries: len(entries)}
	for _, e := range entries {
		out.XComEntries = append(out.XComEntries, xcomEntryMetaDTO{
			Key:             e.Key,
			Timestamp:       e.Timestamp,
			MapIndex:        e.MapIndex,
			TaskID:          taskID,
			DagID:           dagID,
			RunID:           runID,
			DagDisplayName:  dagID,
			TaskDisplayName: taskID,
			RunAfter:        e.Timestamp,
		})
	}
	c.JSON(http.StatusOK, out)
}

// TenantXComLister lists the XCom entries of a tenant across DAGs, runs and
// tasks, for the XComs page (#2915). The storage XCom reader implements it.
type TenantXComLister interface {
	ListTenantXComEntries(ctx context.Context, tenant string, filter domain.XComListFilter) ([]domain.XComListEntry, int, error)
}

// anyXComWildcard reports whether the XCom list names "~" (Airflow's "every
// one") for the dag, the run or the task.
func anyXComWildcard(c *gin.Context) bool {
	return c.Param("dag_id") == "~" || c.Param("dag_run_id") == "~" || c.Param("task_id") == "~"
}

// wildcardOrName is "" (every one) for "~", else the name itself.
func wildcardOrName(name string) string {
	if name == "~" {
		return ""
	}
	return name
}

// serveTenantXComEntries answers GET .../xcomEntries with "~" for the dag, the
// run or the task, as Airflow 3.3 does: every live entry those name, with
// Airflow's xcom_key, *_pattern, limit and offset filters, ordered by dag,
// task, run and key. Before, a "~" was read as a literal name and the XComs
// page showed nothing.
func serveTenantXComEntries(c *gin.Context, lister TenantXComLister) {
	limit, offset := pagination(c)
	if mi := c.Query("map_index"); mi != "" {
		n, err := strconv.Atoi(mi)
		if err != nil || n < -1 {
			AbortProblem(c, http.StatusBadRequest, "bad request", "map_index must be an integer of -1 or more")
			return
		}
		if n != -1 {
			// Dexaflow XComs are unmapped: every entry has map_index -1.
			c.JSON(http.StatusOK, xcomEntryCollectionDTO{XComEntries: []xcomEntryMetaDTO{}, TotalEntries: 0})
			return
		}
	}
	entries, total, err := lister.ListTenantXComEntries(c.Request.Context(), tenantOf(c), domain.XComListFilter{
		DagID:         wildcardOrName(c.Param("dag_id")),
		RunID:         wildcardOrName(c.Param("dag_run_id")),
		TaskID:        wildcardOrName(c.Param("task_id")),
		Key:           c.Query("xcom_key"),
		KeyPattern:    c.Query("xcom_key_pattern"),
		DagIDPattern:  c.Query("dag_display_name_pattern"),
		RunIDPattern:  c.Query("run_id_pattern"),
		TaskIDPattern: c.Query("task_id_pattern"),
		Limit:         limit,
		Offset:        offset,
	})
	if err != nil {
		handleRepoError(c, err)
		return
	}
	out := xcomEntryCollectionDTO{XComEntries: make([]xcomEntryMetaDTO, 0, len(entries)), TotalEntries: total}
	for _, e := range entries {
		runAfter := e.Timestamp
		if e.LogicalDate != nil {
			runAfter = *e.LogicalDate
		}
		out.XComEntries = append(out.XComEntries, xcomEntryMetaDTO{
			Key:             e.Key,
			Timestamp:       e.Timestamp,
			LogicalDate:     e.LogicalDate,
			MapIndex:        e.MapIndex,
			TaskID:          e.TaskID,
			DagID:           e.DagID,
			RunID:           e.RunID,
			DagDisplayName:  e.DagID,
			TaskDisplayName: e.TaskID,
			RunAfter:        runAfter,
		})
	}
	setPaginationLinks(c, total, limit, offset)
	c.JSON(http.StatusOK, out)
}
