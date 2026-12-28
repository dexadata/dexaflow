package api

import (
	"context"
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"
)

// TaskInstanceDeleter deletes one task instance of a finished run (#2909).
// The storage repository implements it; a store without it leaves the route
// answering 501.
type TaskInstanceDeleter interface {
	DeleteTaskInstance(ctx context.Context, tenant, dagID, runID, taskID string, mapIndex int) error
}

// deleteTaskInstanceHandler implements DELETE
// /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}, the
// Delete Task Instance action of the task page and of the task instances
// list. map_index defaults to -1, as on Airflow. It answers 204, 404 when the
// task instance does not exist, and 409 while the run is not finished or the
// task instance is still queued or running: Airflow deletes the row whatever
// the run is doing, but a run that lost a task instance could not schedule it
// again here (see the storage DeleteTaskInstance). A clear of the run brings
// the task back.
func deleteTaskInstanceHandler(store TaskInstanceDeleter, audit AuditWriter) gin.HandlerFunc {
	return func(c *gin.Context) {
		dagID, runID, taskID := c.Param("dag_id"), c.Param("dag_run_id"), c.Param("task_id")
		if refuseDagCallbackTaskID(c, taskID) {
			return
		}
		mapIndex := -1
		if raw, ok := c.GetQuery("map_index"); ok {
			n, err := strconv.Atoi(raw)
			if err != nil || n < -1 {
				AbortProblem(c, http.StatusBadRequest, "bad request", "map_index must be -1 or a map index")
				return
			}
			mapIndex = n
		}
		if err := store.DeleteTaskInstance(c.Request.Context(), tenantOf(c), dagID, runID, taskID, mapIndex); err != nil {
			handleRepoError(c, err)
			return
		}
		recordTaskAuditOf(c, audit, "taskinstance.delete", dagID, runID, taskID, 0)
		c.Status(http.StatusNoContent)
	}
}
