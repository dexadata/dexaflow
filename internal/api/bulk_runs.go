package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strings"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/domain"
)

// The bulk actions of the Dag Runs and Task Instances lists (#2909): "Clear
// Dag Runs", "Mark Dag Runs as...", "Delete Dag Runs" and the same three on
// selected task instances. They take Airflow's request and answer Airflow's
// response, and apply every item through the route that serves it alone
// (itemRequests), so a bulk call behaves as the single actions do, item for
// item. As on Airflow, an item that names its DAG and run in the body may sit
// under the "~" wildcard of the path.

// wildcard is Airflow's "every DAG" or "every run" path segment.
const wildcard = "~"

// bulkRunEntity is Airflow's BulkDAGRunBody.
type bulkRunEntity struct {
	DagRunID string  `json:"dag_run_id"`
	DagID    string  `json:"dag_id"`
	State    *string `json:"state"`
	Note     *string `json:"note"`
}

// runKey names one run of a bulk call.
type runKey struct{ dagID, runID string }

func (k runKey) String() string { return k.dagID + "." + k.runID }

// bulkCreateRefusal is the error Airflow reports for a create action on
// runs and task instances, which are not created this way.
func bulkCreateRefusal(what string) map[string]any {
	return map[string]any{"error": what, "status_code": http.StatusMethodNotAllowed}
}

// readBulkBody reads a bulk body and checks every action's kind, reporting
// false when it already answered with an error.
func readBulkBody(c *gin.Context) (bulkBody, bool) {
	var body bulkBody
	if err := c.ShouldBindJSON(&body); err != nil {
		AbortProblem(c, http.StatusBadRequest, "bad request", err.Error())
		return body, false
	}
	for _, a := range body.Actions {
		if a.Action != "create" && a.Action != "update" && a.Action != "delete" {
			AbortProblem(c, http.StatusBadRequest, "bad request",
				fmt.Sprintf("action must be create, update or delete, not %q", a.Action))
			return body, false
		}
	}
	return body, true
}

// bulkDagRunsHandler implements PATCH /api/v2/dags/{dag_id}/dagRuns, Airflow's
// bulk_dag_runs: update marks runs (state) and sets their notes, delete
// removes them. Each run is applied by PATCH or DELETE of the run itself.
func bulkDagRunsHandler(items itemRequests, runs DagRunRepository) gin.HandlerFunc {
	return func(c *gin.Context) {
		if refuseNestedBulk(c) {
			return
		}
		body, ok := readBulkBody(c)
		if !ok {
			return
		}
		var out bulkResponse
		for _, a := range body.Actions {
			result := out.slot(a.Action)
			if a.Action == "create" {
				result.Errors = append(result.Errors, bulkCreateRefusal("Dag Runs bulk create is not supported. Use the trigger Dag Run endpoint instead."))
				continue
			}
			if err := applyBulkRunAction(c, items, runs, a, result); err != nil {
				handleRepoError(c, err)
				return
			}
		}
		c.JSON(http.StatusOK, out)
	}
}

// applyBulkRunAction applies one update or delete action on runs into result.
// It returns only a store error, which fails the whole request.
func applyBulkRunAction(c *gin.Context, items itemRequests, runs DagRunRepository, a bulkAction, result *bulkActionResult) error {
	keys, entities := bulkRunKeys(c.Param("dag_id"), a, result)
	if len(keys) == 0 {
		return nil
	}
	var missing []string
	found := make(map[runKey]bool, len(keys))
	for _, k := range keys {
		_, err := runs.GetDagRun(c.Request.Context(), tenantOf(c), k.dagID, k.runID)
		switch {
		case errors.Is(err, ErrNotFound):
			missing = append(missing, k.String())
		case err != nil:
			return err
		default:
			found[k] = true
		}
	}
	if a.ActionOnNonExistence != "skip" && len(missing) > 0 {
		sort.Strings(missing)
		result.Errors = append(result.Errors, map[string]any{
			"error":       fmt.Sprintf("The DagRuns with these identifiers: %s were not found", strings.Join(missing, ", ")),
			"status_code": http.StatusNotFound,
		})
		return nil
	}
	for i, k := range keys {
		if !found[k] {
			continue
		}
		path := itemPath("dags", k.dagID, "dagRuns", k.runID)
		var res itemResult
		if a.Action == "delete" {
			res = items.do(c, http.MethodDelete, path, nil, nil)
		} else {
			res = items.do(c, http.MethodPatch, path, nil, runPatchOf(entities[i]))
		}
		if !res.ok() {
			result.Errors = append(result.Errors, res.itemError())
			continue
		}
		result.Success = append(result.Success, k.String())
	}
	return nil
}

// runPatchOf is the run PATCH body of a bulk update: only the fields the
// entity sets, so a missing note leaves the run's note as it is.
func runPatchOf(e bulkRunEntity) map[string]any {
	patch := map[string]any{}
	if e.State != nil {
		patch["state"] = *e.State
	}
	if e.Note != nil {
		patch["note"] = *e.Note
	}
	return patch
}

// bulkRunKeys reads the runs an action names, in order and once each, with
// their entities. An entity it cannot place goes to result's errors, in
// Airflow's words: a bare run id under the "~" wildcard, a bare run id in an
// update (which needs the object), or one that names no run.
func bulkRunKeys(pathDag string, a bulkAction, result *bulkActionResult) ([]runKey, []bulkRunEntity) {
	keys := make([]runKey, 0, len(a.Entities))
	entities := make([]bulkRunEntity, 0, len(a.Entities))
	seen := make(map[runKey]bool, len(a.Entities))
	for _, raw := range a.Entities {
		var e bulkRunEntity
		var bare string
		switch {
		case json.Unmarshal(raw, &bare) == nil:
			if a.Action == "update" {
				result.Errors = append(result.Errors, badEntity("Bulk update requires a BulkDAGRunBody object, not a string for dag_run_id: "+bare))
				continue
			}
			e = bulkRunEntity{DagRunID: bare}
		case json.Unmarshal(raw, &e) != nil:
			result.Errors = append(result.Errors, badEntity("every entity needs a dag_run_id"))
			continue
		}
		k := runKey{dagID: e.DagID, runID: e.DagRunID}
		if k.dagID == "" {
			k.dagID = pathDag
		}
		if k.runID == "" {
			result.Errors = append(result.Errors, badEntity("every entity needs a dag_run_id"))
			continue
		}
		if k.dagID == wildcard || k.runID == wildcard {
			result.Errors = append(result.Errors, badEntity(
				"When using wildcard in path, dag_id must be specified in request body for dag_run_id: "+e.DagRunID))
			continue
		}
		if seen[k] {
			continue
		}
		seen[k] = true
		keys = append(keys, k)
		entities = append(entities, e)
	}
	return keys, entities
}

// badEntity is the 400 error of an entity a bulk action cannot apply.
func badEntity(msg string) map[string]any {
	return map[string]any{"error": msg, "status_code": http.StatusBadRequest}
}

// bulkClearRunsRequest is Airflow's BulkDAGRunClearBody. Dexaflow runs carry
// no partition, so the partition selectors are refused.
type bulkClearRunsRequest struct {
	DagRuns            []bulkRunEntity `json:"dag_runs"`
	DryRun             *bool           `json:"dry_run"`
	OnlyFailed         bool            `json:"only_failed"`
	OnlyNew            bool            `json:"only_new"`
	RunOnLatestVersion *bool           `json:"run_on_latest_version"`
	Note               *string         `json:"note"`
	PartitionKey       *string         `json:"partition_key"`
	PartitionDateStart *string         `json:"partition_date_start"`
	PartitionDateEnd   *string         `json:"partition_date_end"`
}

// clearDagRunsHandler implements POST /api/v2/dags/{dag_id}/clearDagRuns,
// Airflow's clear_dag_runs: the Clear Dag Runs dialog of the runs list. A dry
// run (the default, as on Airflow) answers the task instances every run's
// clear would reset; the clear answers the cleared runs. Every run is cleared
// by its own POST .../dagRuns/{run}/clear with the same options. Every run
// named is looked up first, so a missing one refuses the request before any
// run is cleared.
func clearDagRunsHandler(items itemRequests, runs DagRunRepository) gin.HandlerFunc {
	return func(c *gin.Context) {
		if refuseNestedBulk(c) {
			return
		}
		var body bulkClearRunsRequest
		if err := c.ShouldBindJSON(&body); err != nil {
			AbortProblem(c, http.StatusBadRequest, "bad request", err.Error())
			return
		}
		keys, ok := clearRunKeys(c, body)
		if !ok {
			return
		}
		for _, k := range keys {
			if _, err := runs.GetDagRun(c.Request.Context(), tenantOf(c), k.dagID, k.runID); err != nil {
				if errors.Is(err, ErrNotFound) {
					AbortProblem(c, http.StatusNotFound, "not found",
						fmt.Sprintf("The DagRun with dag_id: %#q and run_id: %#q was not found", k.dagID, k.runID))
					return
				}
				handleRepoError(c, err)
				return
			}
		}
		dryRun := body.DryRun == nil || *body.DryRun
		opts := map[string]any{"dry_run": dryRun, "only_failed": body.OnlyFailed, "only_new": body.OnlyNew}
		if body.RunOnLatestVersion != nil {
			opts["run_on_latest_version"] = *body.RunOnLatestVersion
		}
		if body.Note != nil {
			opts["note"] = *body.Note
		}
		var bulk bulkClearOutcome
		for i, k := range keys {
			res := items.do(c, http.MethodPost, itemPath("dags", k.dagID, "dagRuns", k.runID, "clear"), nil, opts)
			if !res.ok() {
				detail := res.detail()
				if !dryRun && i > 0 {
					detail = fmt.Sprintf("%s (the %d run(s) before it in the request were cleared)", detail, i)
				}
				AbortProblem(c, res.status, http.StatusText(res.status), detail)
				return
			}
			if err := bulk.add(res.body, dryRun); err != nil {
				AbortProblemCause(c, http.StatusInternalServerError, "internal error", "reading a run's clear failed", err)
				return
			}
		}
		c.JSON(http.StatusOK, bulk.response(dryRun))
	}
}

// clearRunKeys reads and checks the runs a bulk clear names, in order and
// once each, reporting false when it already answered with an error.
func clearRunKeys(c *gin.Context, body bulkClearRunsRequest) ([]runKey, bool) {
	if body.PartitionKey != nil || body.PartitionDateStart != nil || body.PartitionDateEnd != nil {
		AbortProblem(c, http.StatusBadRequest, "bad request",
			"Dexaflow runs have no partitions; name the runs to clear in dag_runs")
		return nil, false
	}
	if len(body.DagRuns) == 0 {
		AbortProblem(c, http.StatusBadRequest, "bad request", "dag_runs must name at least one run")
		return nil, false
	}
	pathDag := c.Param("dag_id")
	keys := make([]runKey, 0, len(body.DagRuns))
	seen := map[runKey]bool{}
	for _, e := range body.DagRuns {
		k := runKey{dagID: e.DagID, runID: e.DagRunID}
		switch {
		case e.DagRunID == "":
			AbortProblem(c, http.StatusBadRequest, "bad request", "every entry of dag_runs needs a dag_run_id")
			return nil, false
		case pathDag == wildcard && (k.dagID == "" || k.dagID == wildcard):
			AbortProblem(c, http.StatusBadRequest, "bad request", fmt.Sprintf(
				"When the URL dag_id is '~', every entry must provide a concrete dag_id (missing on dag_run_id: %q).", e.DagRunID))
			return nil, false
		case pathDag != wildcard && k.dagID == "":
			k.dagID = pathDag
		case pathDag != wildcard && k.dagID != pathDag:
			AbortProblem(c, http.StatusBadRequest, "bad request", fmt.Sprintf(
				"Entry dag_id %q does not match the URL dag_id %q.", k.dagID, pathDag))
			return nil, false
		}
		if !seen[k] {
			seen[k] = true
			keys = append(keys, k)
		}
	}
	return keys, true
}

// bulkClearOutcome gathers the answers of every run's clear: the task
// instances of the dry runs, or the cleared runs, and the runs that keep
// their version although the request asked for the current one (ADR 0086).
type bulkClearOutcome struct {
	taskInstances []json.RawMessage
	runs          []json.RawMessage
	kept          []clearVersionKeptDTO
}

// add takes one run's clear answer.
func (o *bulkClearOutcome) add(body []byte, dryRun bool) error {
	var one struct {
		TaskInstances []json.RawMessage     `json:"task_instances"`
		Kept          []clearVersionKeptDTO `json:"run_on_latest_version_not_applied"`
	}
	if err := json.Unmarshal(body, &one); err != nil {
		return fmt.Errorf("decoding a run's clear: %w", err)
	}
	o.kept = append(o.kept, one.Kept...)
	if dryRun {
		o.taskInstances = append(o.taskInstances, one.TaskInstances...)
		return nil
	}
	o.runs = append(o.runs, json.RawMessage(body))
	return nil
}

// response is the ClearTaskInstanceCollectionResponse of a dry run or the
// DAGRunCollectionResponse of a clear, with run_on_latest_version_not_applied
// only when a run keeps its version.
func (o *bulkClearOutcome) response(dryRun bool) gin.H {
	out := gin.H{}
	if dryRun {
		tis := o.taskInstances
		if tis == nil {
			tis = []json.RawMessage{}
		}
		out["task_instances"], out["total_entries"] = tis, len(tis)
	} else {
		out["dag_runs"], out["total_entries"] = o.runs, len(o.runs)
	}
	if len(o.kept) > 0 {
		out["run_on_latest_version_not_applied"] = o.kept
	}
	return out
}

// bulkTIEntity is Airflow's BulkTaskInstanceBody: the task instance (by task,
// and map index when set), and for an update the patch of the single route.
type bulkTIEntity struct {
	TaskID            string  `json:"task_id"`
	MapIndex          *int    `json:"map_index"`
	DagID             string  `json:"dag_id"`
	DagRunID          string  `json:"dag_run_id"`
	NewState          *string `json:"new_state"`
	Note              *string `json:"note"`
	IncludeUpstream   *bool   `json:"include_upstream"`
	IncludeDownstream *bool   `json:"include_downstream"`
	IncludeFuture     *bool   `json:"include_future"`
	IncludePast       *bool   `json:"include_past"`
}

// tiKey names one task instance of a bulk call.
type tiKey struct {
	dagID, runID, taskID string
	mapIndex             int
}

func (k tiKey) String() string {
	return fmt.Sprintf("%s.%s.%s[%d]", k.dagID, k.runID, k.taskID, k.mapIndex)
}

// bulkTaskInstancesHandler implements PATCH
// /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances, Airflow's
// bulk_task_instances: update marks task instances and sets their notes,
// delete removes them. An entity without a map index stands for every map
// index of its task. Each task instance is applied by the PATCH or DELETE of
// the task instance itself.
func bulkTaskInstancesHandler(items itemRequests, tasks TaskInstanceRepository) gin.HandlerFunc {
	return func(c *gin.Context) {
		if refuseNestedBulk(c) {
			return
		}
		body, ok := readBulkBody(c)
		if !ok {
			return
		}
		var out bulkResponse
		for _, a := range body.Actions {
			result := out.slot(a.Action)
			if a.Action == "create" {
				result.Errors = append(result.Errors, bulkCreateRefusal("Task instances bulk create is not supported"))
				continue
			}
			if err := applyBulkTIAction(c, items, tasks, a, result); err != nil {
				handleRepoError(c, err)
				return
			}
		}
		c.JSON(http.StatusOK, out)
	}
}

// applyBulkTIAction applies one update or delete action on task instances
// into result. It returns only a store error, which fails the whole request.
func applyBulkTIAction(c *gin.Context, items itemRequests, tasks TaskInstanceRepository, a bulkAction, result *bulkActionResult) error {
	entities := bulkTIEntities(c.Param("dag_id"), c.Param("dag_run_id"), a, result)
	targets := make([]tiKey, 0, len(entities))
	byTarget := make(map[tiKey]bulkTIEntity, len(entities))
	var missing []string
	for _, e := range entities {
		have, err := mapIndexesOf(c, tasks, e)
		if err != nil {
			return err
		}
		want := have
		if e.MapIndex != nil {
			want = []int{*e.MapIndex}
			if !containsInt(have, *e.MapIndex) {
				missing = append(missing, tiKey{e.DagID, e.DagRunID, e.TaskID, *e.MapIndex}.String())
				continue
			}
		}
		if len(want) == 0 {
			missing = append(missing, fmt.Sprintf("%s.%s.%s", e.DagID, e.DagRunID, e.TaskID))
			continue
		}
		for _, mi := range want {
			k := tiKey{e.DagID, e.DagRunID, e.TaskID, mi}
			if _, dup := byTarget[k]; !dup {
				targets = append(targets, k)
			}
			byTarget[k] = e
		}
	}
	if a.ActionOnNonExistence != "skip" && len(missing) > 0 {
		sort.Strings(missing)
		result.Errors = append(result.Errors, map[string]any{
			"error":       fmt.Sprintf("The task instances with these identifiers: %s were not found", strings.Join(missing, ", ")),
			"status_code": http.StatusNotFound,
		})
		return nil
	}
	for _, k := range targets {
		res := applyBulkTI(c, items, a, k, byTarget[k])
		if !res.ok() {
			result.Errors = append(result.Errors, res.itemError())
			continue
		}
		result.Success = append(result.Success, k.String())
	}
	return nil
}

// applyBulkTI replays one task instance of a bulk action on its own route.
func applyBulkTI(c *gin.Context, items itemRequests, a bulkAction, k tiKey, e bulkTIEntity) itemResult {
	path := itemPath("dags", k.dagID, "dagRuns", k.runID, "taskInstances", k.taskID)
	query := url.Values{"map_index": {fmt.Sprint(k.mapIndex)}}
	if a.Action == "delete" {
		return items.do(c, http.MethodDelete, path, query, nil)
	}
	for _, f := range a.UpdateMask {
		query.Add("update_mask", f)
	}
	return items.do(c, http.MethodPatch, path, query, tiPatchOf(e))
}

// tiPatchOf is the task instance PATCH body of a bulk update: only the
// fields the entity sets.
func tiPatchOf(e bulkTIEntity) map[string]any {
	patch := map[string]any{}
	if e.NewState != nil {
		patch["new_state"] = *e.NewState
	}
	if e.Note != nil {
		patch["note"] = *e.Note
	}
	for name, v := range map[string]*bool{
		"include_upstream": e.IncludeUpstream, "include_downstream": e.IncludeDownstream,
		"include_future": e.IncludeFuture, "include_past": e.IncludePast,
	} {
		if v != nil {
			patch[name] = *v
		}
	}
	return patch
}

// bulkTIEntities reads the task instances an action names, with their DAG
// and run filled in from the path. An entity it cannot place goes to
// result's errors, in Airflow's words.
func bulkTIEntities(pathDag, pathRun string, a bulkAction, result *bulkActionResult) []bulkTIEntity {
	out := make([]bulkTIEntity, 0, len(a.Entities))
	for _, raw := range a.Entities {
		var e bulkTIEntity
		var bare string
		switch {
		case json.Unmarshal(raw, &bare) == nil:
			if a.Action == "update" {
				result.Errors = append(result.Errors, badEntity("Bulk update requires a BulkTaskInstanceBody object, not a string for task_id: "+bare))
				continue
			}
			e = bulkTIEntity{TaskID: bare}
		case json.Unmarshal(raw, &e) != nil || e.TaskID == "":
			result.Errors = append(result.Errors, badEntity("every entity needs a task_id"))
			continue
		}
		if e.DagID == "" {
			e.DagID = pathDag
		}
		if e.DagRunID == "" {
			e.DagRunID = pathRun
		}
		if e.DagID == wildcard || e.DagRunID == wildcard {
			result.Errors = append(result.Errors, badEntity(
				"When using wildcard in path, dag_id and dag_run_id must be specified in request body for task_id: "+e.TaskID))
			continue
		}
		out = append(out, e)
	}
	return out
}

// mapIndexesOf lists the map indexes the entity's task holds in its run: [-1]
// for a task that is not mapped, none for one the run does not hold.
func mapIndexesOf(c *gin.Context, tasks TaskInstanceRepository, e bulkTIEntity) ([]int, error) {
	tis, _, err := tasks.ListTaskInstancesWithFilter(c.Request.Context(), tenantOf(c), e.DagID, e.DagRunID,
		domain.TaskInstanceFilter{TaskIDPattern: e.TaskID, Limit: maxRunScan})
	if errors.Is(err, ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	out := make([]int, 0, 1)
	for _, ti := range tis {
		if ti.TaskID == e.TaskID && !containsInt(out, ti.MapIndex) {
			out = append(out, ti.MapIndex)
		}
	}
	sort.Ints(out)
	return out, nil
}

// containsInt reports whether v is in s.
func containsInt(s []int, v int) bool {
	for _, x := range s {
		if x == v {
			return true
		}
	}
	return false
}
