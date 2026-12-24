package api

import (
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"
)

// dagDeleteHeader names, on a 204 from DELETE /api/v2/dags/{dag_id}, which of
// the two operations ran: "history-cleared" or "deregistered". The Airflow UI
// cannot tell them apart from the status, and a client can.
const dagDeleteHeader = "Dexaflow-Dag-Delete"

// dagScheduleHeader names, on a 204 of a history clear, whether the
// schedule kept its place ("kept") or starts over ("reset", #2872). A client
// that asked for one can tell an older server, which sends none and always
// starts over.
const dagScheduleHeader = "Dexaflow-Schedule"

// deleteDagHandler implements DELETE /api/v2/dags/{dag_id}. By default (the UI
// trash) it CLEARS the DAG's run history (deletes its runs, task instances, and
// XCom while keeping the DAG registered), because a GitOps DAG does not reload on
// its own, so destroying it would be surprising and lossy (ADR 0020). With
// ?deregister=true it removes the DAG artifact entirely (cascade). The flag is
// read as a boolean (true, 1, True, false, ...); any other value is a 400
// rather than a silent clear. Both modes answer 409 while a task instance of
// the DAG is running, as Airflow does. reset_schedule (a boolean, #2872) says
// whether a clear starts the schedule over (true) or keeps its place after
// the newest cleared run (false); absent, dag_clear_keeps_schedule decides.
// A deregister always starts over. Returns 204 with dagDeleteHeader.
func deleteDagHandler(repo DagRepository, audit AuditWriter) gin.HandlerFunc {
	return func(c *gin.Context) {
		dagID := c.Param("dag_id")
		deregister := false
		if raw, ok := c.GetQuery("deregister"); ok {
			v, perr := strconv.ParseBool(raw)
			if perr != nil {
				AbortProblem(c, http.StatusBadRequest, "bad request",
					"deregister must be true or false")
				return
			}
			deregister = v
		}
		var resetSchedule *bool
		if raw, ok := c.GetQuery("reset_schedule"); ok {
			v, perr := strconv.ParseBool(raw)
			if perr != nil {
				AbortProblem(c, http.StatusBadRequest, "bad request",
					"reset_schedule must be true or false")
				return
			}
			resetSchedule = &v
		}
		if deregister && resetSchedule != nil {
			AbortProblem(c, http.StatusBadRequest, "bad request",
				"reset_schedule applies to a history clear; a deregister always starts the schedule over")
			return
		}
		if deregister {
			if err := repo.DeleteDag(c.Request.Context(), tenantOf(c), dagID); err != nil {
				handleRepoError(c, err)
				return
			}
			recordDagAudit(c, audit, "dag.delete", "")
			c.Header(dagDeleteHeader, "deregistered")
			c.Status(http.StatusNoContent)
			return
		}
		kept, err := repo.ClearDagHistory(c.Request.Context(), tenantOf(c), dagID, resetSchedule)
		if err != nil {
			handleRepoError(c, err)
			return
		}
		schedule := "reset"
		if kept {
			schedule = "kept"
		}
		recordDagAuditWith(c, audit, "dag.history.clear", map[string]string{"schedule": schedule})
		c.Header(dagDeleteHeader, "history-cleared")
		c.Header(dagScheduleHeader, schedule)
		c.Status(http.StatusNoContent)
	}
}

// deleteDagRunHandler implements DELETE /api/v2/dags/{dag_id}/dagRuns/{run_id},
// mirroring Airflow: it removes a single run (task instances and XCom cascade)
// and returns 204, 404 when the run does not exist, or 409 while one of its
// task instances is running. The UI's "delete run"
// action calls this; without the route it 404'd as "API route not found".
func deleteDagRunHandler(repo DagRunRepository, audit AuditWriter) gin.HandlerFunc {
	return func(c *gin.Context) {
		if err := repo.DeleteDagRun(c.Request.Context(), tenantOf(c), c.Param("dag_id"), c.Param("dag_run_id")); err != nil {
			handleRepoError(c, err)
			return
		}
		recordDagAudit(c, audit, "dagrun.delete", c.Param("dag_run_id"))
		c.Status(http.StatusNoContent)
	}
}
