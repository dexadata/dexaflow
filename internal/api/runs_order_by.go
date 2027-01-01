package api

import "strings"

// dagRunSortColumns maps the order_by names of Airflow's run list to the
// ones the storage query sorts on: run_after is the logical date in Dexaflow
// and dag_run_id is the run id.
var dagRunSortColumns = map[string]string{
	"id": "id", "state": "state", "run_id": "run_id", "dag_run_id": "run_id",
	"logical_date": "logical_date", "run_after": "logical_date",
	"start_date": "start_date", "end_date": "end_date",
}

// dagRunOrderBy reads GET dagRuns' order_by. The newest first (empty, or
// "-logical_date" and its run_after twin) is the list's default and comes
// back empty, so it keeps the keyset cursor. This differs from Airflow in two
// ways: a name the list cannot sort on (dag_id, updated_at, conf, duration,
// partition_date, or one Airflow refuses with 400) keeps the default, as it
// did before order_by was read, and the default is the newest first where
// Airflow's is the id ascending (the oldest first).
func dagRunOrderBy(raw string) string {
	name, desc := strings.CutPrefix(raw, "-")
	col, ok := dagRunSortColumns[name]
	if !ok || (desc && col == "logical_date") {
		return ""
	}
	if desc {
		return "-" + col
	}
	return col
}
