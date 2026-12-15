package api

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/domain"
)

// DagCallbackReader reads the tries of a run's callback attempt (ADR 0113,
// section 3).
type DagCallbackReader interface {
	// ListDagCallbackTries lists every try of the run's callback attempt,
	// oldest first, inside tenant; domain.ErrNotFound for a run the tenant
	// does not have.
	ListDagCallbackTries(ctx context.Context, tenant, dagID, runID string) ([]domain.DagCallbackTry, error)
}

// dagCallbackDTO is one try of a run's callback attempt, as the run's
// callbacks endpoint returns it. The field names follow Airflow's task
// instance where one exists.
type dagCallbackDTO struct {
	TaskID        string     `json:"task_id"`
	Kind          *string    `json:"kind"`
	State         string     `json:"state"`
	TryNumber     int        `json:"try_number"`
	MaxTries      int        `json:"max_tries"`
	ScheduledWhen *time.Time `json:"scheduled_when"`
	QueuedWhen    *time.Time `json:"queued_when"`
	StartDate     *time.Time `json:"start_date"`
	EndDate       *time.Time `json:"end_date"`
	Duration      *float64   `json:"duration"`
	ErrorMessage  *string    `json:"error_message"`
	LogURL        string     `json:"log_url"`
}

// dagCallbackCollectionDTO is the run's callbacks endpoint's answer.
type dagCallbackCollectionDTO struct {
	Callbacks    []dagCallbackDTO `json:"callbacks"`
	TotalEntries int              `json:"total_entries"`
}

// registerDagCallbacks mounts GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}
// /callbacks (ADR 0113, section 3). Nil leaves it unregistered.
func registerDagCallbacks(r gin.IRouter, deps Dependencies) {
	if deps.Stores.DagCallbacks == nil {
		return
	}
	r.GET("/api/v2/dags/:dag_id/dagRuns/:dag_run_id/callbacks",
		RequirePermission("read", "task_instance"), listDagCallbacksHandler(deps.Stores.DagCallbacks))
}

// listDagCallbacksHandler lists each try of the run's callback attempt with
// its state, timestamps and the link to its log, in the caller's tenant.
func listDagCallbacksHandler(store DagCallbackReader) gin.HandlerFunc {
	return func(c *gin.Context) {
		dagID, runID := c.Param("dag_id"), c.Param("dag_run_id")
		tries, err := store.ListDagCallbackTries(c.Request.Context(), tenantOf(c), dagID, runID)
		if err != nil {
			handleRepoError(c, err)
			return
		}
		out := dagCallbackCollectionDTO{Callbacks: make([]dagCallbackDTO, 0, len(tries)), TotalEntries: len(tries)}
		for _, try := range tries {
			out.Callbacks = append(out.Callbacks, toDagCallbackDTO(dagID, runID, try))
		}
		c.JSON(http.StatusOK, out)
	}
}

// toDagCallbackDTO is try as the endpoint returns it.
func toDagCallbackDTO(dagID, runID string, try domain.DagCallbackTry) dagCallbackDTO {
	dto := dagCallbackDTO{
		TaskID: domain.DagCallbackTaskID, State: string(try.State),
		TryNumber: try.TryNumber, MaxTries: try.MaxTries,
		ScheduledWhen: try.ScheduledAt, QueuedWhen: try.QueuedAt,
		StartDate: try.StartedAt, EndDate: try.EndedAt, Duration: try.DurationSeconds,
		LogURL: fmt.Sprintf("/api/v2/dags/%s/dagRuns/%s/taskInstances/%s/logs/%d",
			url.PathEscape(dagID), url.PathEscape(runID), domain.DagCallbackTaskID, try.TryNumber),
	}
	if try.Kind != "" {
		kind := try.Kind
		dto.Kind = &kind
	}
	if try.ErrorMessage != "" {
		msg := try.ErrorMessage
		dto.ErrorMessage = &msg
	}
	return dto
}
