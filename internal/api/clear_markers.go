package api

// Clearing through ExternalTaskMarker tasks (ADR 0103 item 6, #2344): a clear
// that resets a marker also resets the task it names, and that task's
// downstream, in the runs of the other DAG at the same logical date.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/domain"
)

// MarkerRunFinder lists the runs of a DAG at one logical date, in the
// tenant only: the runs a clear reaches through an ExternalTaskMarker.
type MarkerRunFinder interface {
	DagRunIDsAtLogicalDate(ctx context.Context, tenant, dagID string, logicalDate time.Time) ([]string, error)
}

// maxMarkerClearRuns bounds the runs one clear may reach through markers,
// so a marker on a DAG with many runs at one date cannot turn one click into
// an unbounded write.
const maxMarkerClearRuns = 500

// markerClear is the part of a clear one marker reaches: tasks of a run of
// another DAG.
type markerClear struct {
	dagID    string
	runID    string
	taskIDs  []string
	affected []taskInstanceDTO
}

// errMarkerDepth is a clear that would follow markers deeper than the first
// marker's recursion_depth, Airflow's guard against cycles.
var errMarkerDepth = errors.New("marker recursion depth reached")

// markerWalk follows the markers among the task instances a clear resets.
type markerWalk struct {
	c          *gin.Context
	repo       TaskInstanceRepository
	runs       DagRunRepository
	versions   DagVersionLister
	specs      DagSpecReader
	finder     MarkerRunFinder
	onlyFailed bool
	maxDepth   int
	seen       map[string]bool
	out        []markerClear
	reached    int
}

// followMarkers returns what the clear of affected in dagID reaches through
// ExternalTaskMarker tasks, recursively. Like Airflow it follows only the
// markers the clear itself resets (so only_failed leaves a succeeded marker
// alone), applies only_failed in the other DAG too, and refuses a chain
// deeper than the first marker's recursion_depth. Nothing is followed
// without a spec reader or a run finder.
func followMarkers(c *gin.Context, repo TaskInstanceRepository, runs DagRunRepository, versions DagVersionLister,
	specs DagSpecReader, dagID string, affected []taskInstanceDTO, onlyFailed bool) ([]markerClear, error) {
	finder, ok := runs.(MarkerRunFinder)
	if specs == nil || !ok {
		return nil, nil
	}
	w := &markerWalk{c: c, repo: repo, runs: runs, versions: versions, specs: specs, finder: finder,
		onlyFailed: onlyFailed, seen: map[string]bool{}}
	if err := w.walk(dagID, affected, 0); err != nil {
		return nil, err
	}
	return w.out, nil
}

func (w *markerWalk) walk(dagID string, affected []taskInstanceDTO, depth int) error {
	markers := w.markersOf(dagID)
	if len(markers) == 0 {
		return nil
	}
	for _, ti := range affected {
		m, ok := markers[ti.TaskID]
		if !ok || ti.LogicalDate == nil {
			continue
		}
		if w.maxDepth == 0 {
			w.maxDepth = m.Depth()
		}
		if depth+1 > w.maxDepth {
			return fmt.Errorf("%w: %d for ExternalTaskMarker %s.%s; the clear would reach too many tasks, "+
				"or the markers form a cycle", errMarkerDepth, w.maxDepth, dagID, ti.TaskID)
		}
		if err := w.follow(m, *ti.LogicalDate, depth); err != nil {
			return err
		}
	}
	return nil
}

// markersOf maps the marker tasks of dagID's current version by task id.
func (w *markerWalk) markersOf(dagID string) map[string]domain.ExternalTaskMarkerSpec {
	spec, err := w.specs.GetCurrentSpec(w.c.Request.Context(), tenantOf(w.c), dagID)
	if err != nil {
		return nil
	}
	out := map[string]domain.ExternalTaskMarkerSpec{}
	for _, t := range spec.Tasks {
		if t.ExternalTaskMarker != nil {
			out[t.TaskID] = *t.ExternalTaskMarker
		}
	}
	return out
}

// follow clears the marker's task and its downstream in every run of the
// other DAG at logical, then follows that DAG's own markers. A DAG, run or
// task the tenant does not have is passed over, as Airflow does.
func (w *markerWalk) follow(m domain.ExternalTaskMarkerSpec, logical time.Time, depth int) error {
	ctx, tenant := w.c.Request.Context(), tenantOf(w.c)
	spec, err := w.specs.GetCurrentSpec(ctx, tenant, m.ExternalDagID)
	if errors.Is(err, domain.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if !declaresTask(spec, m.ExternalTaskID) {
		return nil
	}
	runIDs, err := w.finder.DagRunIDsAtLogicalDate(ctx, tenant, m.ExternalDagID, logical)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return nil
		}
		return err
	}
	taskIDs := expandTaskIDs(spec.Tasks, []string{m.ExternalTaskID}, false, true)
	sort.Strings(taskIDs)
	for _, runID := range runIDs {
		key := m.ExternalDagID + "\x00" + runID + "\x00" + m.ExternalTaskID
		if w.seen[key] {
			continue
		}
		w.seen[key] = true
		w.reached++
		if w.reached > maxMarkerClearRuns {
			return fmt.Errorf("%w: the clear would reach more than %d runs through ExternalTaskMarker tasks",
				errMarkerDepth, maxMarkerClearRuns)
		}
		affected := affectedTaskInstancesOf(w.c, w.repo, w.runs, w.versions, m.ExternalDagID, runID, taskIDs, w.onlyFailed, nil)
		w.out = append(w.out, markerClear{dagID: m.ExternalDagID, runID: runID, taskIDs: taskIDs, affected: affected})
		if err := w.walk(m.ExternalDagID, affected, depth+1); err != nil {
			return err
		}
	}
	return nil
}

func declaresTask(spec domain.DAGSpec, taskID string) bool {
	for _, t := range spec.Tasks {
		if t.TaskID == taskID {
			return true
		}
	}
	return false
}

// followMarkersOrAbort is followMarkers for a handler: it writes the error
// response and returns false when the clear cannot go ahead.
func followMarkersOrAbort(c *gin.Context, repo TaskInstanceRepository, runs DagRunRepository, versions DagVersionLister,
	specs DagSpecReader, affected []taskInstanceDTO, onlyFailed bool) ([]markerClear, bool) {
	reached, err := followMarkers(c, repo, runs, versions, specs, c.Param("dag_id"), affected, onlyFailed)
	if errors.Is(err, errMarkerDepth) {
		AbortProblem(c, http.StatusBadRequest, "bad request", err.Error())
		return nil, false
	}
	if err != nil {
		handleRepoError(c, err)
		return nil, false
	}
	return reached, true
}

// withMarkerClears is affected plus the task instances the markers reach.
func withMarkerClears(affected []taskInstanceDTO, reached []markerClear) []taskInstanceDTO {
	for _, r := range reached {
		affected = append(affected, r.affected...)
	}
	return affected
}

// clearMarkerReached clears what the markers reach. The runs of the other
// DAGs keep their own version: the request's run_on_latest_version names the
// DAG it was sent for. Each reset task instance is audited on its own DAG.
func clearMarkerReached(c *gin.Context, repo TaskInstanceRepository, audit AuditWriter, reached []markerClear,
	onlyFailed bool, resetDagRun bool) bool {
	opts := domain.ClearOptions{ResetDagRun: resetDagRun}
	for _, r := range reached {
		if len(r.affected) == 0 {
			continue
		}
		if _, err := repo.ClearTaskInstances(c.Request.Context(), tenantOf(c), r.dagID, r.runID, r.taskIDs, onlyFailed, opts); err != nil {
			handleRepoError(c, err)
			return false
		}
		for _, ti := range r.affected {
			recordTaskAuditOf(c, audit, "taskinstance.clear", r.dagID, ti.DagRunID, ti.TaskID, ti.TryNumber)
		}
		slog.Info("clear reached another DAG through an ExternalTaskMarker",
			"dag_id", logSafe(c.Param("dag_id")), "external_dag_id", logSafe(r.dagID), "run_id", logSafe(r.runID),
			"task_instances", len(r.affected))
	}
	return true
}
