package api

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
)

// The task state store routes of Airflow 3.3 (ADR 0123, #2854): a task
// instance's keys are listed, read and deleted. Writes are the task's own.

const taskStateStorePath = "/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id/state-store"

// TaskStateStore reads and deletes a task instance's state by the names the
// API carries. storage.TaskStateRepo implements it.
type TaskStateStore interface {
	ListTaskState(ctx context.Context, tenant, dagID, runID, taskID string) ([]domain.TaskStateEntry, error)
	DeleteTaskState(ctx context.Context, tenant, dagID, runID, taskID string, key *string) (int64, error)
}

// taskStateDTO is Airflow's TaskStateStoreResponse.
type taskStateDTO struct {
	Key       string          `json:"key"`
	Value     json.RawMessage `json:"value"`
	UpdatedAt time.Time       `json:"updated_at"`
	ExpiresAt *time.Time      `json:"expires_at"`
}

func toTaskStateDTO(e domain.TaskStateEntry) taskStateDTO {
	return taskStateDTO{Key: e.Key, Value: json.RawMessage(e.Value), UpdatedAt: e.UpdatedAt.UTC(), ExpiresAt: utcPtr(e.ExpiresAt)}
}

// serveTaskStateStore answers a state store read from the task instance
// catch-all: the list (state-store) or one key (state-store/{key}).
func serveTaskStateStore(c *gin.Context, store TaskStateStore, action string) {
	key, one := strings.CutPrefix(action, "state-store/")
	if store == nil {
		if !one {
			apiEmptyCollection("task_state_store")(c)
			return
		}
		abortNotAvailable(c, featureStateStore)
		return
	}
	entries, err := store.ListTaskState(c.Request.Context(), tenantOf(c), c.Param("dag_id"), c.Param("dag_run_id"), c.Param("task_id"))
	if err != nil {
		handleRepoError(c, err)
		return
	}
	if !one {
		out := make([]taskStateDTO, 0, len(entries))
		for _, e := range entries {
			out = append(out, toTaskStateDTO(e))
		}
		c.JSON(http.StatusOK, gin.H{"task_state_store": out, "total_entries": len(out)})
		return
	}
	for _, e := range entries {
		if e.Key == key {
			c.JSON(http.StatusOK, toTaskStateDTO(e))
			return
		}
	}
	AbortProblem(c, http.StatusNotFound, "not found", "task state store key not found")
}

// registerTaskStateStore mounts the deletes: one key, or every key of the
// task instance. Without a store they are not available.
func registerTaskStateStore(r gin.IRouter, store TaskStateStore) {
	perm := RequireScopedPermission("write", "task_instance", auth.ScopeRun)
	if store == nil {
		r.DELETE(taskStateStorePath, perm, notAvailable(featureStateStore))
		r.DELETE(taskStateStorePath+"/*key", perm, notAvailable(featureStateStore))
		return
	}
	del := func(one bool) gin.HandlerFunc {
		return func(c *gin.Context) {
			if refuseDagCallbackTaskID(c, c.Param("task_id")) {
				return
			}
			var key *string
			if one {
				// A catch-all, as Airflow's {key:path}: a key may hold a slash.
				k := strings.TrimPrefix(c.Param("key"), "/")
				if k == "" {
					AbortProblem(c, http.StatusNotFound, "not found", "task state store key not found")
					return
				}
				key = &k
			}
			n, err := store.DeleteTaskState(c.Request.Context(), tenantOf(c), c.Param("dag_id"), c.Param("dag_run_id"), c.Param("task_id"), key)
			if err != nil {
				handleRepoError(c, err)
				return
			}
			if one && n == 0 {
				AbortProblem(c, http.StatusNotFound, "not found", "task state store key not found")
				return
			}
			c.Status(http.StatusNoContent)
		}
	}
	r.DELETE(taskStateStorePath, perm, del(false))
	r.DELETE(taskStateStorePath+"/*key", perm, del(true))
}
