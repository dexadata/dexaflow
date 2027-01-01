package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/domain"
)

// defaultDagRunsLimit is how many recent runs /ui/dags embeds per DAG when the
// client does not specify dag_runs_limit (Airflow's UI default).
const defaultDagRunsLimit = 14

// DagLatestRunsReader fetches the most-recent runs for a set of DAGs in one
// query, so /ui/dags can embed run history without an N+1.
type DagLatestRunsReader interface {
	LatestRunsForDags(ctx context.Context, tenant string, dagIDs []string, perDag int) (map[string][]domain.DagRun, error)
}

// dagTagDTO is the Airflow 3.3 DagTagResponse.
type dagTagDTO struct {
	Name           string `json:"name"`
	DagID          string `json:"dag_id"`
	DagDisplayName string `json:"dag_display_name"`
}

// dagWithRunsDTO is the Airflow 3.4 DAGWithLatestDagRunsResponse: the shared
// DAGResponse plus the fields only the UI list carries. See
// docs/ui-compatibility.md.
type dagWithRunsDTO struct {
	dagResponseDTO
	AssetExpression *json.RawMessage `json:"asset_expression"`
	LatestDagRuns   []dagRunLightDTO `json:"latest_dag_runs"`
	PendingActions  []any            `json:"pending_actions"`
	IsFavorite      bool             `json:"is_favorite"`
	// HasUnfinishedRuns tells the Airflow 3.4 pause toggle whether to offer
	// the choice between pausing now and draining.
	HasUnfinishedRuns bool `json:"has_unfinished_runs"`
}

type dagWithRunsCollectionDTO struct {
	Dags         []dagWithRunsDTO `json:"dags"`
	TotalEntries int              `json:"total_entries"`
}

// maxActiveTasksOf is the DAG's max_active_tasks for the UI: the cap per DAG
// run it declares, or null when it declares none, which means no cap (#2427).
// Airflow reports its server default there; Dexaflow has none to report.
func maxActiveTasksOf(d domain.DAG) *int {
	if d.MaxActiveTasks <= 0 {
		return nil
	}
	n := d.MaxActiveTasks
	return &n
}

func toDagWithRunsDTO(d domain.DAG, runs []domain.DagRun, now time.Time) dagWithRunsDTO {
	latest := make([]dagRunLightDTO, 0, len(runs))
	for _, r := range runs {
		latest = append(latest, toDagRunLightDTO(r))
	}
	return dagWithRunsDTO{
		dagResponseDTO: toDagResponse(d, now),
		LatestDagRuns:  latest,
		PendingActions: []any{},
	}
}

// pausedFilter reads the optional ?paused= query param. Absent or unparseable
// returns nil (no filter); "true"/"false" returns a pointer to the bool.
func pausedFilter(c *gin.Context) *bool {
	raw, ok := c.GetQuery("paused")
	if !ok {
		return nil
	}
	b, err := strconv.ParseBool(raw)
	if err != nil {
		return nil
	}
	return &b
}

// schedulingStateFilter reads the optional Airflow 3.4 ?scheduling_state=
// list filter onto the paused filter. none reports a filter no DAG matches
// (draining), and ok false a value it does not know, after answering 422.
func schedulingStateFilter(c *gin.Context, paused *bool) (filter *bool, none, ok bool) {
	raw, given := c.GetQuery("scheduling_state")
	if !given || raw == "" {
		return paused, false, true
	}
	switch raw {
	case schedulingActive, schedulingPaused:
		p := raw == schedulingPaused
		return &p, false, true
	case schedulingDraining:
		return paused, true, true
	}
	AbortProblem(c, http.StatusUnprocessableEntity, "unprocessable entity", "scheduling_state must be active, paused or draining")
	return nil, false, false
}

// favoriteFilter reads the optional ?is_favorite= query param. Absent or unparseable
// returns nil (no filter); "true"/"false" returns a pointer to the bool.
func favoriteFilter(c *gin.Context) *bool {
	raw, ok := c.GetQuery("is_favorite")
	if !ok {
		return nil
	}
	b, err := strconv.ParseBool(raw)
	if err != nil {
		return nil
	}
	return &b
}

// parseQueryStrings reads param from repeated query params and/or comma-separated
// values, preserving order and dropping blanks/duplicates.
func parseQueryStrings(c *gin.Context, param string) []string {
	seen := make(map[string]bool)
	var out []string
	for _, raw := range c.QueryArray(param) {
		for _, v := range strings.Split(raw, ",") {
			v = strings.TrimSpace(v)
			if v != "" && !seen[v] {
				seen[v] = true
				out = append(out, v)
			}
		}
	}
	return out
}

// strPtrOrNil returns nil for an empty string so the JSON field renders null.
func strPtrOrNil(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// uiDagsHandler implements GET /ui/dags: the UI DAG list with per-DAG embedded
// latest runs, fetched in two constant queries (page of DAGs + one windowed
// runs query), never per-DAG.
func uiDagsHandler(dags DagRepository, latest DagLatestRunsReader, favorites FavoriteStore, counts DagListCountsReader) gin.HandlerFunc {
	return func(c *gin.Context) {
		// #217 diagnostic: the SPA polls this every 1s on Lite and reportedly
		// freezes when a DAG breaks. If a single slow ListDagsWithFilter or
		// LatestRunsForDags lights up here while the watcher is reloading the
		// workspace, that's the contention point. Two timings: per-query +
		// total. Grep the log for "duration_ms" outliers.
		t0 := time.Now()
		limit, offset := pagination(c)
		tenant := tenantOf(c)
		paused, none, ok := schedulingStateFilter(c, pausedFilter(c))
		if !ok {
			return
		}
		if none {
			c.JSON(http.StatusOK, dagWithRunsCollectionDTO{Dags: []dagWithRunsDTO{}})
			return
		}
		filter := domain.DagFilter{
			DagIDPattern:                c.Query("dag_id_pattern"),
			DagIDPrefixPattern:          c.Query("dag_id_prefix_pattern"),
			DagDisplayNamePattern:       c.Query("dag_display_name_pattern"),
			DagDisplayNamePrefixPattern: c.Query("dag_display_name_prefix_pattern"),
			LastDagRunState:             c.Query("last_dag_run_state"),
			Paused:                      paused,
			Tags:                        parseQueryStrings(c, "tags"),
			TagsMatchMode:               c.Query("tags_match_mode"),
			Owners:                      parseQueryStrings(c, "owners"),
			TimetableTypes:              parseQueryStrings(c, "timetable_type"),
			IsFavorite:                  favoriteFilter(c),
			UserID:                      favoriteUserID(c),
			OrderBy:                     c.Query("order_by"),
			Limit:                       limit,
			Offset:                      offset,
		}
		ds, total, err := dags.ListDagsWithFilter(c.Request.Context(), tenant, filter)
		if err != nil {
			handleRepoError(c, err)
			return
		}
		listMs := time.Since(t0).Milliseconds()
		runsLimit := defaultDagRunsLimit
		if n, perr := strconv.Atoi(c.Query("dag_runs_limit")); perr == nil && n > 0 {
			runsLimit = capPageLimit(c, n)
		}
		ids := make([]string, len(ds))
		for i, d := range ds {
			ids[i] = d.DagID
		}
		t1 := time.Now()
		runsByDag, err := latest.LatestRunsForDags(c.Request.Context(), tenant, ids, runsLimit)
		if err != nil {
			handleRepoError(c, err)
			return
		}
		runsMs := time.Since(t1).Milliseconds()
		slog.Info("/ui/dags",
			"tenant", tenant, "total", total, "list_ms", listMs, "runs_ms", runsMs,
			"total_ms", time.Since(t0).Milliseconds())
		// Resolve the user's favorites once so each DAG can report is_favorite (the
		// star). Best-effort: a lookup failure just leaves every star unset.
		var favs map[string]bool
		if favorites != nil {
			if got, ferr := favorites.FavoriteDagIDs(c.Request.Context(), tenant, favoriteUserID(c)); ferr == nil {
				favs = got
			}
		}
		unfinished := unfinishedRuns(c, counts, ids, runsByDag)
		now := time.Now()
		out := dagWithRunsCollectionDTO{Dags: make([]dagWithRunsDTO, 0, len(ds)), TotalEntries: total}
		for _, d := range ds {
			dto := toDagWithRunsDTO(d, runsByDag[d.DagID], now)
			dto.IsFavorite = favs[d.DagID]
			dto.HasUnfinishedRuns = unfinished[d.DagID]
			out.Dags = append(out.Dags, dto)
		}
		setPaginationLinks(c, total, limit, offset)
		c.JSON(http.StatusOK, out)
	}
}

// unfinishedRuns reports the DAGs of ids with a queued or running run. The
// run state counts answer it for every run; without them, or when they fail,
// the latest runs the page already read answer it, which misses an
// unfinished run older than those.
func unfinishedRuns(c *gin.Context, counts DagListCountsReader, ids []string, latest map[string][]domain.DagRun) map[string]bool {
	out := make(map[string]bool, len(ids))
	if counts != nil && len(ids) > 0 {
		byDag, err := counts.DagRunStateCounts(c.Request.Context(), tenantOf(c), ids, 1)
		if err == nil {
			for id, sc := range byDag {
				out[id] = sc[string(domain.DagRunStateQueued)]+sc[string(domain.DagRunStateRunning)] > 0
			}
			return out
		}
		slog.WarnContext(c.Request.Context(), "/ui/dags unfinished runs", "error", err)
	}
	for id, runs := range latest {
		for _, r := range runs {
			if r.State == domain.DagRunStateQueued || r.State == domain.DagRunStateRunning {
				out[id] = true
			}
		}
	}
	return out
}
