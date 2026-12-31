package api

import (
	"context"
	"fmt"
	"net/http"
	"sort"
	"strconv"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/domain"
)

// runStateCountCap is how many runs per DAG and state the Dags list counts
// before it shows "N+", as Airflow 3.4's STATE_COUNT_CAP.
const runStateCountCap = 1000

// noStatusKey is the key of task instances that have no state yet in the
// recent task counts, as Airflow 3.4 names it.
const noStatusKey = "no_status"

// dagBundleName is the one DAG bundle every Dexaflow DAG reports.
const dagBundleName = "leoflow"

// DagListCountsReader serves the counters of the Airflow 3.4 Dags list: runs
// per state of each DAG, and the task states of each DAG's recent runs.
type DagListCountsReader interface {
	DagRunStateCounts(ctx context.Context, tenant string, dagIDs []string, limit int) (map[string]map[string]int, error)
	LatestRunPerDag(ctx context.Context, tenant string) (map[string]string, error)
	RecentRunTaskStates(ctx context.Context, tenant string, dagIDs, runKeys []string) ([]domain.RunTaskStateCount, error)
	ListDagTimetableTypes(ctx context.Context, tenant string) ([]string, error)
}

// dagRunStateCountsDTO is Airflow 3.4's DAGRunStateCountsResponse.
type dagRunStateCountsDTO struct {
	DagID       string         `json:"dag_id"`
	StateCounts map[string]int `json:"state_counts"`
}

// dagsRunStateCountsDTO is Airflow 3.4's DAGsRunStateCountsCollectionResponse.
type dagsRunStateCountsDTO struct {
	Dags            []dagRunStateCountsDTO `json:"dags"`
	StateCountLimit int                    `json:"state_count_limit"`
}

// dagRecentTICountsDTO is Airflow 3.4's DAGRecentTaskInstanceStateCountsResponse.
type dagRecentTICountsDTO struct {
	DagID       string         `json:"dag_id"`
	RunIDs      []string       `json:"run_ids"`
	StateCounts map[string]int `json:"state_counts"`
}

// dagsRecentTICountsDTO is Airflow 3.4's
// DAGsRecentTaskInstanceStateCountsCollectionResponse.
type dagsRecentTICountsDTO struct {
	Dags []dagRecentTICountsDTO `json:"dags"`
}

// requireQueryList answers 422 like Airflow's required list parameter when
// the request carries none, and reports whether it did.
func requireQueryList(c *gin.Context, param string, values []string) bool {
	switch {
	case len(values) == 0:
		AbortProblem(c, http.StatusUnprocessableEntity, "unprocessable entity", param+" is required")
		return false
	case len(values) > maxListItems:
		AbortProblem(c, http.StatusUnprocessableEntity, "unprocessable entity", fmt.Sprintf("%s takes at most %d values", param, maxListItems))
		return false
	}
	return true
}

// maxListItems bounds the id lists of the Dags list counters and the
// entities of a bulk request, whatever server.max_page_limit says: each item
// costs a query or a write.
const maxListItems = 1000

// dagRunStateCountsHandler implements GET /ui/dags/run_state_counts: each
// requested DAG's runs per state, zero filled, each count capped at
// runStateCountCap. A DAG the tenant does not have is left out.
func dagRunStateCountsHandler(store DagListCountsReader) gin.HandlerFunc {
	return func(c *gin.Context) {
		dagIDs := parseQueryStrings(c, "dag_ids")
		if !requireQueryList(c, "dag_ids", dagIDs) {
			return
		}
		if n := capPageLimit(c, len(dagIDs)); n < len(dagIDs) {
			dagIDs = dagIDs[:n]
		}
		counts, err := store.DagRunStateCounts(c.Request.Context(), tenantOf(c), dagIDs, runStateCountCap)
		if err != nil {
			handleRepoError(c, err)
			return
		}
		out := dagsRunStateCountsDTO{Dags: make([]dagRunStateCountsDTO, 0, len(counts)), StateCountLimit: runStateCountCap}
		for _, id := range dagIDs {
			if sc, ok := counts[id]; ok {
				out.Dags = append(out.Dags, dagRunStateCountsDTO{DagID: id, StateCounts: sc})
			}
		}
		c.JSON(http.StatusOK, out)
	}
}

// recentTaskInstanceStateCountsHandler implements GET
// /ui/dags/recent_task_instance_state_counts. The SPA passes the id of each
// listed DAG's latest run, as /ui/dags reported it (a hash of the DAG id and
// run_id, see lightRunID). Those ids are matched against each DAG's newest run, and a
// matched DAG's counts cover all of its running runs, or that latest run when
// none is running, as Airflow 3.4 counts them.
func recentTaskInstanceStateCountsHandler(store DagListCountsReader) gin.HandlerFunc {
	return func(c *gin.Context) {
		raw := parseQueryStrings(c, "dag_run_ids")
		if !requireQueryList(c, "dag_run_ids", raw) {
			return
		}
		wanted := make(map[uint32]bool, len(raw))
		for _, v := range raw {
			n, err := strconv.ParseUint(v, 10, 32)
			if err != nil {
				AbortProblem(c, http.StatusUnprocessableEntity, "unprocessable entity", "dag_run_ids must be integers")
				return
			}
			wanted[uint32(n)] = true
		}
		ctx, tenant := c.Request.Context(), tenantOf(c)
		latest, err := store.LatestRunPerDag(ctx, tenant)
		if err != nil {
			handleRepoError(c, err)
			return
		}
		var dagIDs, keys []string
		for dagID, runID := range latest {
			if wanted[lightRunID(dagID, runID)] {
				dagIDs = append(dagIDs, dagID)
				keys = append(keys, dagID+"/"+runID)
			}
		}
		sort.Strings(dagIDs)
		rows, err := store.RecentRunTaskStates(ctx, tenant, dagIDs, keys)
		if err != nil {
			handleRepoError(c, err)
			return
		}
		c.JSON(http.StatusOK, dagsRecentTICountsDTO{Dags: recentTICounts(dagIDs, rows)})
	}
}

// recentTICounts folds the per run rows into one entry per DAG: the running
// runs when the DAG has any, else its latest run (the only other run the
// rows carry).
func recentTICounts(dagIDs []string, rows []domain.RunTaskStateCount) []dagRecentTICountsDTO {
	running := map[string]bool{}
	for _, r := range rows {
		if r.RunState == domain.DagRunStateRunning {
			running[r.DagID] = true
		}
	}
	byDag := map[string]*dagRecentTICountsDTO{}
	seenRun := map[string]bool{}
	for _, r := range rows {
		if running[r.DagID] && r.RunState != domain.DagRunStateRunning {
			continue
		}
		d := byDag[r.DagID]
		if d == nil {
			d = &dagRecentTICountsDTO{DagID: r.DagID, RunIDs: []string{}, StateCounts: map[string]int{}}
			byDag[r.DagID] = d
		}
		if key := r.DagID + "/" + r.RunID; !seenRun[key] {
			seenRun[key] = true
			d.RunIDs = append(d.RunIDs, r.RunID)
		}
		if r.Count == 0 {
			continue
		}
		state := string(r.TaskState)
		if r.TaskState == "" || r.TaskState == domain.TaskStateNone {
			state = noStatusKey
		}
		d.StateCounts[state] += r.Count
	}
	out := make([]dagRecentTICountsDTO, 0, len(byDag))
	for _, id := range dagIDs {
		if d := byDag[id]; d != nil {
			out = append(out, *d)
		}
	}
	return out
}

// dagTimetableTypesDTO is Airflow 3.4's DagTimetableTypeCollectionResponse.
type dagTimetableTypesDTO struct {
	TimetableTypes []string `json:"timetable_types"`
	TotalEntries   int      `json:"total_entries"`
}

// dagTimetableTypesHandler implements GET /ui/dags/timetable_types: the
// timetable classes the tenant's DAGs use, for the Dags list filter, narrowed
// by timetable_type_prefix_pattern and paged by limit and offset.
func dagTimetableTypesHandler(store DagListCountsReader) gin.HandlerFunc {
	return func(c *gin.Context) {
		types, err := store.ListDagTimetableTypes(c.Request.Context(), tenantOf(c))
		if err != nil {
			handleRepoError(c, err)
			return
		}
		if prefix := c.Query("timetable_type_prefix_pattern"); prefix != "" {
			kept := types[:0]
			for _, t := range types {
				if len(t) >= len(prefix) && t[:len(prefix)] == prefix {
					kept = append(kept, t)
				}
			}
			types = kept
		}
		limit, offset := pagination(c)
		total := len(types)
		page := []string{}
		if offset < total {
			end := min(offset+limit, total)
			page = types[offset:end]
		}
		c.JSON(http.StatusOK, dagTimetableTypesDTO{TimetableTypes: page, TotalEntries: total})
	}
}

// dagFolderDTO is Airflow 3.4's DagFolderResponse.
type dagFolderDTO struct {
	BundleName string `json:"bundle_name"`
	Folder     string `json:"folder"`
}

// dagFoldersDTO is Airflow 3.4's DagFolderCollectionResponse.
type dagFoldersDTO struct {
	Folders      []dagFolderDTO `json:"folders"`
	TotalEntries int            `json:"total_entries"`
}

// dagFoldersHandler implements GET /ui/dags/folders. Every Dexaflow DAG is
// its own project directory, reported as <dag_id>/dag.py of one bundle, so a
// folder tree would hold one folder per DAG and add nothing to the list. The
// answer is the bundle root alone, which the UI reads as a flat deployment
// and so keeps the folder panel closed; a tenant without DAGs has no folder.
func dagFoldersHandler(dags DagRepository) gin.HandlerFunc {
	return func(c *gin.Context) {
		_, total, err := dags.ListDags(c.Request.Context(), tenantOf(c), 1, 0)
		if err != nil {
			handleRepoError(c, err)
			return
		}
		out := dagFoldersDTO{Folders: []dagFolderDTO{}}
		if total > 0 {
			out.Folders = append(out.Folders, dagFolderDTO{BundleName: dagBundleName, Folder: ""})
			out.TotalEntries = 1
		}
		c.JSON(http.StatusOK, out)
	}
}
