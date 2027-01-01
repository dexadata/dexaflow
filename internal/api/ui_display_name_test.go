package api

import (
	"net/http"
	"strings"
	"testing"

	"github.com/dexadata/dexaflow/internal/domain"
)

// A task's display name (a stream's commit task names its load mode) is
// what the grid, the graph and the task detail show; a task without one,
// and every view built from task instance rows, shows its task id.
func TestTaskDisplayNameWithTaskIDFallback(t *testing.T) {
	spec := domain.DAGSpec{DagID: "etl", Tasks: []domain.TaskSpec{
		{TaskID: "orders.plan", Type: domain.TaskTypeStream, TaskGroup: "orders"},
		{TaskID: "orders.commit", Type: domain.TaskTypeStream, TaskGroup: "orders", DependsOn: []string{"orders.plan"}, DisplayName: "commit · merge"},
	}, TaskGroups: []domain.TaskGroupSpec{{GroupID: "orders"}}}
	srv := structureServer(&fakeSpecReader{spec: spec})
	for _, tc := range []struct {
		path string
		want []string
		not  []string
	}{
		{"/ui/grid/structure/etl", []string{`"label":"commit · merge"`, `"label":"plan"`}, []string{`"label":"commit"`}},
		{"/ui/structure/structure_data?dag_id=etl", []string{`"label":"commit · merge"`, `"label":"plan"`}, []string{`"label":"commit"`}},
		{"/api/v2/dags/etl/tasks/orders.commit", []string{`"task_display_name":"commit · merge"`, `"task_id":"orders.commit"`}, nil},
		{"/api/v2/dags/etl/tasks/orders.plan", []string{`"task_display_name":"orders.plan"`}, nil},
		{"/api/v2/dags/etl/tasks", []string{`"task_display_name":"commit · merge"`, `"task_display_name":"orders.plan"`}, nil},
	} {
		rec := authGet(srv, http.MethodGet, tc.path, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: %d %s", tc.path, rec.Code, rec.Body)
		}
		body := rec.Body.String()
		for _, w := range tc.want {
			if !strings.Contains(body, w) {
				t.Errorf("%s: missing %s in %s", tc.path, w, body)
			}
		}
		for _, n := range tc.not {
			if strings.Contains(body, n) {
				t.Errorf("%s: unexpected %s in %s", tc.path, n, body)
			}
		}
	}
	// A task instance row carries no spec: its views keep the task id.
	ti := toTaskInstanceDTO(domain.TaskInstance{DagID: "etl", RunID: "r", TaskID: "orders.commit"})
	if ti.TaskDisplayName != "orders.commit" {
		t.Errorf("task instance display name = %q", ti.TaskDisplayName)
	}
}
