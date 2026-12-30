package api

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/dexadata/dexaflow/internal/domain"
)

// TestAirflow34RequiredFieldsAreSent pins the fields Airflow 3.4 made
// required in responses Dexaflow already served.
func TestAirflow34RequiredFieldsAreSent(t *testing.T) {
	for name, v := range map[string]struct {
		value any
		field string
	}{
		"task instance in_loop":        {toTaskInstanceDTO(domain.TaskInstance{TaskID: "t"}), `"in_loop":false`},
		"event log owner_display_name": {toEventLogDTO(domain.AuditLogEntry{Owner: "ana@example.com"}), `"owner_display_name":"ana@example.com"`},
		"gantt id":                     {ganttTaskInstanceDTO{ID: "x"}, `"id":"x"`},
		"gantt map_index":              {ganttTaskInstanceDTO{MapIndex: -1}, `"map_index":-1`},
		"dag list has_unfinished_runs": {dagWithRunsDTO{}, `"has_unfinished_runs":false`},
	} {
		raw, err := json.Marshal(v.value)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(raw), v.field) {
			t.Errorf("%s: %s lacks %s", name, raw, v.field)
		}
	}
}

func TestDetailedHealthFollowsTheStatus(t *testing.T) {
	for status, want := range map[string]any{healthStatusHealthy: "healthy", healthStatusUnhealthy: "down", "": nil} {
		if got := detailedHealth(status); got != want {
			t.Errorf("%q: %v, want %v", status, got, want)
		}
	}
}

func TestUIDagsReportUnfinishedRuns(t *testing.T) {
	dags := []domain.DAG{{DagID: "busy"}, {DagID: "idle"}}
	counts := &fakeDagListCounts{counts: map[string]map[string]int{
		"busy": {"queued": 0, "running": 1, "success": 0, "failed": 0},
		"idle": {"queued": 0, "running": 0, "success": 3, "failed": 0},
	}}
	rec := authGet(dagListCountsServer(dags, counts), http.MethodGet, "/ui/dags", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
	}
	var col dagWithRunsCollectionDTO
	if err := json.Unmarshal(rec.Body.Bytes(), &col); err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, d := range col.Dags {
		got[d.DagID] = d.HasUnfinishedRuns
	}
	if !got["busy"] || got["idle"] {
		t.Errorf("has_unfinished_runs = %v, want busy only", got)
	}

	// Without the counts, the latest runs the page read answer it.
	latest := map[string][]domain.DagRun{"idle": {{State: domain.DagRunStateQueued}}}
	if out := unfinishedRuns(nil, nil, []string{"busy", "idle"}, latest); out["busy"] || !out["idle"] {
		t.Errorf("fallback = %v, want idle only", out)
	}
}
