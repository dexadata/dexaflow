package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"
)

// The bounds and wire version of Airflow 3.4's dagVersions/diff.
const (
	diffSchemaVersion = 1
	diffDefaultMax    = 500
	diffMaxAllowed    = 5000
)

// dagVersionDiffChangeDTO is Airflow 3.4's DagVersionDiffChangeResponse. A
// side the change does not have is left out, so it is told apart from null.
type dagVersionDiffChangeDTO struct {
	Path            string  `json:"path"`
	Operation       string  `json:"operation"`
	Category        string  `json:"category"`
	Impact          string  `json:"impact"`
	OccurrenceCount int     `json:"occurrence_count"`
	BeforeDigest    *string `json:"before_digest"`
	AfterDigest     *string `json:"after_digest"`
	BeforeValue     any     `json:"before_value,omitempty"`
	AfterValue      any     `json:"after_value,omitempty"`
}

// dagVersionDiffDTO is Airflow 3.4's DagVersionDiffResponse.
type dagVersionDiffDTO struct {
	DiffSchemaVersion   int                       `json:"diff_schema_version"`
	BaseVersionNumber   int                       `json:"base_version_number"`
	TargetVersionNumber int                       `json:"target_version_number"`
	SerializerVersions  map[string]*int           `json:"serializer_versions"`
	Mode                string                    `json:"mode"`
	UnavailableReason   *string                   `json:"unavailable_reason"`
	ValuesStatus        string                    `json:"values_status"`
	Truncated           bool                      `json:"truncated"`
	TotalChanges        int                       `json:"total_changes"`
	Changes             []dagVersionDiffChangeDTO `json:"changes"`
}

// diffMissing marks the side of a change that does not exist.
var diffMissing = &struct{}{}

// dagVersionDiffHandler implements GET /api/v2/dags/{dag_id}/dagVersions/diff
// (Airflow 3.4): the differences between the dag.json of two versions of a
// DAG, under /dag/<field>, with tasks keyed by task id. Values are disclosed,
// since the route needs the permission that reads the DAG's code.
func dagVersionDiffHandler(sources DagSourceReader) gin.HandlerFunc {
	return func(c *gin.Context) {
		base, target, maxChanges, err := diffParams(c)
		if err != nil {
			AbortProblem(c, http.StatusUnprocessableEntity, "unprocessable entity", err.Error())
			return
		}
		ctx, tenant, dagID := c.Request.Context(), tenantOf(c), c.Param("dag_id")
		before, err := versionSpecJSON(ctx, sources, tenant, dagID, base)
		if err != nil {
			handleRepoError(c, err)
			return
		}
		after, err := versionSpecJSON(ctx, sources, tenant, dagID, target)
		if err != nil {
			handleRepoError(c, err)
			return
		}
		col := &diffCollector{max: maxChanges, changes: []dagVersionDiffChangeDTO{}}
		col.walk([]string{"dag"}, before, after)
		one := 1
		c.JSON(http.StatusOK, dagVersionDiffDTO{
			DiffSchemaVersion: diffSchemaVersion, BaseVersionNumber: base, TargetVersionNumber: target,
			SerializerVersions: map[string]*int{"base": &one, "target": &one},
			Mode:               "observed_state", ValuesStatus: "available",
			Truncated: col.truncated, TotalChanges: col.total, Changes: col.changes,
		})
	}
}

// diffParams reads the version numbers, both required and positive, and the
// max_changes bound, 1 to diffMaxAllowed.
func diffParams(c *gin.Context) (base, target, maxChanges int, err error) {
	positive := func(name string, def int) (int, error) {
		raw := c.Query(name)
		if raw == "" && def > 0 {
			return def, nil
		}
		n, perr := strconv.Atoi(raw)
		if perr != nil || n < 1 {
			return 0, fmt.Errorf("%s must be a positive integer", name)
		}
		return n, nil
	}
	if base, err = positive("base_version_number", 0); err != nil {
		return
	}
	if target, err = positive("target_version_number", 0); err != nil {
		return
	}
	if maxChanges, err = positive("max_changes", diffDefaultMax); err != nil {
		return
	}
	if maxChanges > diffMaxAllowed {
		err = fmt.Errorf("max_changes must not exceed %d", diffMaxAllowed)
	}
	return
}

// versionSpecJSON is the dag.json of one version as generic JSON.
func versionSpecJSON(ctx context.Context, sources DagSourceReader, tenant, dagID string, number int) (any, error) {
	_, spec, err := sources.GetDagVersionSpec(ctx, tenant, dagID, number)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(spec)
	if err != nil {
		return nil, fmt.Errorf("encoding dag spec: %w", err)
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("decoding dag spec: %w", err)
	}
	// The dag.py text is the Code view's, as Airflow's diff leaves the
	// source file out of the serialized DAG it compares.
	delete(out, "source")
	return out, nil
}

// diffCollector walks two JSON values and records their differences, at most
// max of them; total counts every difference it met.
type diffCollector struct {
	max       int
	total     int
	truncated bool
	changes   []dagVersionDiffChangeDTO
}

// walk records the differences between before and after at path. Objects
// are compared key by key and the DAG's tasks by task id; any other value,
// a list included, is compared whole.
func (col *diffCollector) walk(path []string, before, after any) {
	if before != diffMissing && after != diffMissing {
		if canonicalJSON(before) == canonicalJSON(after) {
			return
		}
		if bm, am, ok := asObjects(path, before, after); ok {
			keys := map[string]bool{}
			for k := range bm {
				keys[k] = true
			}
			for k := range am {
				keys[k] = true
			}
			sorted := make([]string, 0, len(keys))
			for k := range keys {
				sorted = append(sorted, k)
			}
			sort.Strings(sorted)
			for _, k := range sorted {
				b, inB := bm[k]
				a, inA := am[k]
				if !inB {
					b = diffMissing
				}
				if !inA {
					a = diffMissing
				}
				col.walk(append(append([]string(nil), path...), k), b, a)
			}
			return
		}
	}
	col.add(path, before, after)
}

// asObjects returns both sides as objects when they are: JSON objects, or
// the DAG's task lists keyed by task_id.
func asObjects(path []string, before, after any) (bm, am map[string]any, ok bool) {
	var okB, okA bool
	if len(path) == 2 && path[0] == "dag" && path[1] == "tasks" {
		bm, okB = tasksByID(before)
		am, okA = tasksByID(after)
		return bm, am, okB && okA
	}
	bm, okB = before.(map[string]any)
	am, okA = after.(map[string]any)
	return bm, am, okB && okA
}

// tasksByID keys a task list by task_id.
func tasksByID(v any) (map[string]any, bool) {
	list, ok := v.([]any)
	if !ok {
		return nil, v == nil
	}
	out := make(map[string]any, len(list))
	for _, t := range list {
		obj, ok := t.(map[string]any)
		if !ok {
			return nil, false
		}
		id, ok := obj["task_id"].(string)
		if !ok {
			return nil, false
		}
		out[id] = obj
	}
	return out, true
}

// add records one difference.
func (col *diffCollector) add(path []string, before, after any) {
	col.total++
	if len(col.changes) >= col.max {
		col.truncated = true
		return
	}
	op := "changed"
	switch {
	case before == diffMissing:
		op = "added"
	case after == diffMissing:
		op = "removed"
	}
	category := diffCategory(path)
	change := dagVersionDiffChangeDTO{
		Path: formatDiffPath(path), Operation: op, Category: category,
		Impact: diffImpact(category), OccurrenceCount: 1,
	}
	if before != diffMissing {
		change.BeforeDigest, change.BeforeValue = diffDigest(before), jsonValue(before)
	}
	if after != diffMissing {
		change.AfterDigest, change.AfterValue = diffDigest(after), jsonValue(after)
	}
	col.changes = append(col.changes, change)
}

// jsonValue keeps an explicit null a value of the change: before_value and
// after_value are omitted only for a missing side.
func jsonValue(v any) any {
	if v == nil {
		return json.RawMessage("null")
	}
	return v
}

// canonicalJSON encodes v with sorted keys, as Airflow compares values.
func canonicalJSON(v any) string {
	raw, err := json.Marshal(v) // encoding/json sorts map keys
	if err != nil {
		return fmt.Sprintf("%#v", v)
	}
	return string(raw)
}

// diffDigest is "sha256:<hex>" over the canonical JSON of v.
func diffDigest(v any) *string {
	sum := sha256.Sum256([]byte(canonicalJSON(v)))
	s := "sha256:" + hex.EncodeToString(sum[:])
	return &s
}

// formatDiffPath writes path as a JSON pointer.
func formatDiffPath(path []string) string {
	escaped := make([]string, len(path))
	for i, p := range path {
		escaped[i] = strings.ReplaceAll(strings.ReplaceAll(p, "~", "~0"), "/", "~1")
	}
	return "/" + strings.Join(escaped, "/")
}

// diffDagFieldCategories classifies the dag.json fields, by the category
// Airflow gives the matching serialized DAG field.
var diffDagFieldCategories = map[string]string{
	"schema_version": "provenance", "dag_version": "provenance", "image": "provenance",
	"dag_id": "metadata", "description": "metadata", "owner": "metadata", "doc_md": "metadata", "tags": "metadata",
	"schedule": "schedule", "schedule_timezone": "schedule", "start_date": "schedule", "end_date": "schedule",
	"max_active_runs": "schedule", "max_active_tasks": "schedule", "min_idle_workers": "schedule",
	"catchup": "schedule", "is_paused_upon_creation": "schedule",
	"default_args": "task", "staging": "task", "tasks": "task",
	"alerts": "callback", "variables": "authorization", "connections": "authorization",
	"params": "param", "task_groups": "task",
}

// diffTaskFieldCategories classifies the task fields that are not "task".
var diffTaskFieldCategories = map[string]string{
	"depends_on": "dependency", "task_group": "metadata", "owner": "metadata", "doc_md": "metadata",
	"params": "param", "inlets": "asset", "outlets": "asset",
}

// diffCategory classifies a change by its path, as Airflow does: a task
// field, or a default_args key, by the operator field it sets, and a DAG
// field by its own category. An unclassified task field is "task", which
// over-reports impact rather than under-reports it.
func diffCategory(path []string) string {
	var field string
	switch {
	case len(path) >= 4 && path[1] == "tasks":
		field = path[3]
	case len(path) >= 3 && path[1] == "default_args":
		field = path[2]
	case len(path) >= 2:
		if c, ok := diffDagFieldCategories[path[1]]; ok && (path[1] != "tasks" || len(path) < 4) {
			return c
		}
		return "unknown"
	default:
		return "unknown"
	}
	if strings.Contains(field, "callback") {
		return "callback"
	}
	if c, ok := diffTaskFieldCategories[field]; ok {
		return c
	}
	return "task"
}

// diffImpact derives the impact of a category, as Airflow's DiffImpact.
func diffImpact(category string) string {
	switch category {
	case "provenance", "metadata", "authorization":
		return category
	case "unknown":
		return "unknown"
	default:
		return "execution"
	}
}
