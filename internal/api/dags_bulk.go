package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/gin-gonic/gin"
)

// dagPauseBody is what a DAG pause request may carry: Airflow 3.2's
// is_paused, or the scheduling_state the Airflow 3.4 UI sends instead.
type dagPauseBody struct {
	IsPaused        *bool   `json:"is_paused"`
	SchedulingState *string `json:"scheduling_state"`
}

// paused resolves the body to the pause to set. is_paused or a
// scheduling_state is required. draining, the Airflow 3.4 state that stops
// new runs and lets the running ones finish, is a pause: a paused Dexaflow
// DAG lets its running runs finish (concepts/core-concepts.md). A body
// without either must not read as false (which would unpause the DAG), and
// the two must agree when both are sent.
func (b dagPauseBody) paused() (bool, error) {
	if b.SchedulingState == nil {
		if b.IsPaused == nil {
			return false, errors.New("is_paused (true or false) or scheduling_state is required")
		}
		return *b.IsPaused, nil
	}
	var paused bool
	switch *b.SchedulingState {
	case schedulingPaused, schedulingDraining:
		paused = true
	case schedulingActive:
		paused = false
	default:
		return false, fmt.Errorf("scheduling_state must be active, paused or draining, not %q", *b.SchedulingState)
	}
	if b.IsPaused != nil && *b.IsPaused != paused {
		return false, errors.New("is_paused and scheduling_state disagree")
	}
	return paused, nil
}

// bulkDagsHandler implements PATCH /api/v2/dags/bulk, the Airflow 3.4 bulk
// pause and resume of the Dags list. An update entity is applied as the
// single DAG PATCH applies its body; DAGs are created by a deploy and
// removed by DELETE /api/v2/dags/{dag_id}, so create and delete actions
// report an error for each entity.
func bulkDagsHandler(repo DagRepository) gin.HandlerFunc {
	refuse := func(what string) func(*gin.Context, json.RawMessage) error {
		return func(*gin.Context, json.RawMessage) error {
			return bulkEntityError(what)
		}
	}
	create := refuse("dags are created by deploying them, not by a bulk request")
	return bulkHandler(bulkResource{
		noun:     "dags",
		keyField: "dag_id",
		idName:   "dag_ids",
		exists: func(c *gin.Context, key string) (bool, error) {
			_, err := repo.GetDag(c.Request.Context(), tenantOf(c), key)
			if errors.Is(err, ErrNotFound) {
				return false, nil
			}
			return err == nil, err
		},
		create: create,
		update: func(c *gin.Context, entity json.RawMessage, mask fieldMask) error {
			var body struct {
				DagID string `json:"dag_id"`
				dagPauseBody
			}
			if err := json.Unmarshal(entity, &body); err != nil {
				return bulkEntityError(err.Error())
			}
			// The route has no :dag_id, so the permission gate cannot apply
			// a credential's DAG limit: each entity is checked here, as the
			// single PATCH is checked by the gate.
			if user, ok := UserFromContext(c); ok && !user.MayDeployDAG(body.DagID) {
				return bulkEntityForbidden(fmt.Sprintf("this credential changes only the DAGs matching %s, not %q", strings.Join(user.DagIDs, ", "), body.DagID))
			}
			if !mask.allows("is_paused") {
				body.IsPaused = nil
			}
			if !mask.allows("scheduling_state") {
				body.SchedulingState = nil
			}
			paused, err := body.paused()
			if err != nil {
				return bulkEntityError(err.Error())
			}
			_, err = repo.SetPausedBy(c.Request.Context(), tenantOf(c), actorOf(c), body.DagID, paused)
			return err
		},
		delete: func(c *gin.Context, _ string) error {
			return bulkEntityError("dags are removed with DELETE /api/v2/dags/{dag_id}, not by a bulk request")
		},
	})
}
