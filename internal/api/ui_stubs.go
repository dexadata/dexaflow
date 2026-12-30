package api

import (
	"net/http"

	"github.com/gin-gonic/gin"
)

// The /ui endpoints below back screens Dexaflow does not implement yet (dashboards,
// calendar, backfills, asset/team management). They are hidden from the curated
// menu, but the SPA may still probe them, so each returns a schema-valid *empty*
// response (the right shape, zeroed) rather than the catch-all "{}": an array
// endpoint handed an object, or a stats object missing its counts, would crash
// the React view. Writes fall through to the NoRoute 501. See ADR 0018 and
// docs/ui-compatibility.md.

// emptyCollection renders a {total_entries:0, <field>:[]} collection envelope.
func emptyCollection(field string) gin.HandlerFunc {
	return func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"total_entries": 0, field: []any{}})
	}
}

// zeroTaskInstanceStateCount is the Airflow TaskInstanceStateCount with
// every required state counter at zero.
func zeroTaskInstanceStateCount() gin.H {
	return tiStatesObject(nil)
}

// registerUIStubs mounts graceful empty responses for unimplemented /ui screens.
func registerUIStubs(r gin.IRouter, specs DagSpecReader, runs DagRunRepository) {
	// The DAG dependencies view, from the cross-DAG tasks when the store can
	// list them (ADR 0103, #2344), empty otherwise.
	if reader, ok := specs.(CrossDagDependencyReader); ok && reader != nil {
		r.GET("/ui/dependencies", dependenciesHandler(reader))
	} else {
		r.GET("/ui/dependencies", func(c *gin.Context) {
			c.JSON(http.StatusOK, gin.H{"edges": []any{}, "nodes": []any{}})
		})
	}
	// The calendar is served from runs when the run store counts them (#1929).
	if cal, ok := runs.(CalendarReader); ok {
		r.GET("/ui/calendar/:dag_id", RequirePermission("read", "dag_run"), calendarHandler(cal))
	} else {
		r.GET("/ui/calendar/:dag_id", emptyCollection("dag_runs"))
	}
	r.GET("/ui/backfills", emptyCollection("backfills"))
	r.GET("/ui/teams", emptyCollection("teams"))
	r.GET("/ui/connections/hook_meta", connectionHookMetaHandler())
	// No DAG is scheduled on assets, so no event is awaited.
	r.GET("/ui/next_run_assets/:dag_id", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"asset_expression": nil, "events": []any{}})
	})
	// Read by the Airflow 3.3 DAG and run pages. Dexaflow has no deadline
	// alerts (#3137), and the run duration stats panel is optional: duration null
	// hides it.
	r.GET("/ui/dags/:dag_id/deadlineAlerts", emptyCollection("deadline_alerts"))
	r.GET("/ui/dags/:dag_id/dagRuns/:dag_run_id/deadlines", emptyCollection("deadlines"))
	r.GET("/ui/dags/:dag_id/dagRuns/:dag_run_id/stats", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"duration": nil})
	})
	registerAirflow34UIStubs(r)
}

// registerAirflow34UIStubs answers the /ui reads the Airflow 3.4 UI added
// for features Dexaflow does not have (assets, deadlines, task loops and
// regions, bundles), with the empty value of each response schema instead of
// the catch-all "{}".
func registerAirflow34UIStubs(r gin.IRouter) {
	r.GET("/ui/assets", emptyCollection("assets"))
	r.GET("/ui/assets/:asset_id/partitions", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{
			"partitions": []any{}, "total_entries": 0,
			"status_counts": gin.H{"materialized": 0, "in_progress": 0, "failed": 0},
		})
	})
	r.GET("/ui/calendar/:dag_id/deadlines", emptyCollection("deadlines"))
	// The same zero GET /api/v2/dagBundles lists. The UI labels DAGs by
	// bundle only above one bundle, so 0 and Airflow's single bundle read
	// the same.
	r.GET("/ui/dagBundles/count", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"total_entries": 0})
	})
	r.GET("/ui/dags/:dag_id/dagRuns/:dag_run_id/execution", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"task_instances": []any{}, "regions": []any{}, "total_entries": 0})
	})
	r.GET("/ui/dags/:dag_id/dagRuns/:dag_run_id/callbacks/:callback_id/logs", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"content": []any{}, "continuation_token": nil})
	})
	// Task loops are refused when a DAG is compiled, so no group is a loop.
	r.GET("/ui/grid/loop/:dag_id/:run_id/:group_id", func(c *gin.Context) {
		AbortProblem(c, http.StatusNotFound, "not found", "task group is not a loop")
	})
	r.GET("/ui/grid/loop-history/:dag_id/:group_id", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"dag_id": c.Param("dag_id"), "group_id": c.Param("group_id"), "runs": []any{}})
	})
}
