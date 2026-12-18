package api

import (
	"net/http"
	"testing"
)

// The run's callback attempt is not a task of the DAG (ADR 0113): a clear or
// a mark that names it is refused, and nothing is cleared or marked.
func TestClearAndMarkRefuseTheDagCallbackTaskID(t *testing.T) {
	srv, tasks := clearDefaultsServer(t)
	rec := authGet(srv, http.MethodPost, "/api/v2/dags/etl/clearTaskInstances",
		`{"dag_run_id":"r1","dry_run":false,"task_ids":["extract","__dag_callback__"]}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("clear naming the callback = %d (%s), want 400", rec.Code, rec.Body.String())
	}
	if tasks.clearCalled {
		t.Error("a clear naming the callback cleared")
	}
	rec = authGet(srv, http.MethodPatch, "/api/v2/dags/etl/dagRuns/r1/taskInstances/__dag_callback__",
		`{"new_state":"success"}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("mark of the callback = %d (%s), want 400", rec.Code, rec.Body.String())
	}
}
