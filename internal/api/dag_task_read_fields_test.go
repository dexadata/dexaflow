package api

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
)

// detailsServer serves a DAG whose current spec is spec and whose runs are runs.
func detailsServer(spec domain.DAGSpec, runs []domain.DagRun) *gin.Engine {
	return newTestServer(Dependencies{
		Observability: ObservabilityDeps{Logger: discardLogger()},
		Server:        ServerDeps{CORSOrigins: []string{"*"}},
		Auth: AuthDeps{
			Authenticator: &fakeAuthn{user: &auth.User{ID: "u1", TenantID: "default", Roles: []string{"admin"}}},
			RateLimiter:   auth.NewRateLimiter(100, time.Minute),
		},
		Stores: StoreDeps{
			Dags:    &fakeDagRepo{dags: []domain.DAG{{DagID: spec.DagID}}},
			DagRuns: &fakeRunRepo{runs: runs},
			Specs:   &fakeSpecReader{spec: spec},
		},
	})
}

// TestDagDetailsReadFieldsAsAirflow pins the details fields Airflow 3.3 fills
// (#3112): active_runs_count counts the running runs only, allowed_run_types
// and rerun_with_latest_version are null when the DAG sets neither, and each
// param carries its source, null on the DAG's own params.
func TestDagDetailsReadFieldsAsAirflow(t *testing.T) {
	spec := specWithParams(map[string]domain.ParamSpec{
		"size": {Default: json.RawMessage(`3`)},
	})
	srv := detailsServer(spec, []domain.DagRun{
		{RunID: "a", State: "running"},
		{RunID: "b", State: "running"},
		{RunID: "c", State: "queued"},
		{RunID: "d", State: "success"},
	})
	rec := authGet(srv, http.MethodGet, "/api/v2/dags/etl/details", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("/details = %d (%s)", rec.Code, rec.Body.String())
	}
	var got map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got["active_runs_count"] != float64(2) {
		t.Errorf("active_runs_count = %v, want 2 (the running runs only)", got["active_runs_count"])
	}
	for _, key := range []string{"allowed_run_types", "rerun_with_latest_version"} {
		v, ok := got[key]
		if !ok || v != nil {
			t.Errorf("%s = %v (present %v), want null", key, v, ok)
		}
	}
	size, _ := got["params"].(map[string]any)["size"].(map[string]any)
	if src, ok := size["source"]; !ok || src != nil {
		t.Errorf("params.size = %v, want a null source", size)
	}
}

// TestTaskReadFieldsAsAirflow pins the task fields Airflow 3.3 fills (#3112):
// params are the DAG's params with source "dag" and the task's own with source
// "task", queue is the default queue, and ui_color is the operator class's.
func TestTaskReadFieldsAsAirflow(t *testing.T) {
	spec := specWithParams(map[string]domain.ParamSpec{
		"size":  {Default: json.RawMessage(`3`)},
		"label": {Default: json.RawMessage(`"default"`)},
	})
	spec.ParamOrder = []string{"size", "label"}
	task := domain.TaskSpec{TaskID: "a", Type: domain.TaskTypePython, OperatorDisplayName: "@task",
		Params: map[string]any{"label": "mine", "extra": true}}
	body, err := json.Marshal(toTaskResponse(spec, task))
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		Queue   *string         `json:"queue"`
		UIColor string          `json:"ui_color"`
		Params  json.RawMessage `json:"params"`
	}
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	if got.Queue == nil || *got.Queue != "default" {
		t.Errorf("queue = %v, want default", got.Queue)
	}
	if got.UIColor != "#ffefeb" {
		t.Errorf("ui_color = %q, want PythonOperator's #ffefeb", got.UIColor)
	}
	want := `{"size":{"value":3,"schema":{},"description":null,"source":"dag"},` +
		`"label":{"value":"mine","schema":{},"description":null,"source":"task"},` +
		`"extra":{"value":true,"schema":{},"description":null,"source":"task"}}`
	if string(got.Params) != want {
		t.Errorf("params = %s\nwant     %s", got.Params, want)
	}
}

// TestTaskUIColorOfEachOperator pins ui_color to the class Airflow serves each
// task as: the operator's own color, else BaseOperator's #fff.
func TestTaskUIColorOfEachOperator(t *testing.T) {
	cases := []struct {
		name string
		task domain.TaskSpec
		want string
	}{
		{"python", domain.TaskSpec{Type: domain.TaskTypePython}, "#ffefeb"},
		{"branch", domain.TaskSpec{Type: domain.TaskTypePython, OperatorDisplayName: "@task.branch"}, "#ffefeb"},
		{"bash", domain.TaskSpec{Type: domain.TaskTypeBash}, "#f0ede4"},
		{"bash decorator", domain.TaskSpec{Type: domain.TaskTypeBash, OperatorDisplayName: "@task.bash"}, "#f0ede4"},
		{"empty", domain.TaskSpec{Type: domain.TaskTypeBash, OperatorDisplayName: "EmptyOperator"}, "#e8f7e4"},
		{"sensor decorator", domain.TaskSpec{Type: domain.TaskTypePython, OperatorDisplayName: "@task.sensor"}, "#e6f1f2"},
		{"external sensor", domain.TaskSpec{Type: domain.TaskTypeExternalWait}, "#4db7db"},
		{"external marker", domain.TaskSpec{Type: domain.TaskTypeBash, ExternalTaskMarker: &domain.ExternalTaskMarkerSpec{}}, "#4db7db"},
		{"trigger", domain.TaskSpec{Type: domain.TaskTypeTriggerDagRun}, "#ffefeb"},
		{"latest only", domain.TaskSpec{Type: domain.TaskTypeLatestOnly}, "#e9ffdb"},
		{"provider operator", domain.TaskSpec{Type: domain.TaskTypeAirflowOperator,
			OperatorClass: "airflow.providers.google.cloud.operators.bigquery.BigQueryInsertJobOperator"}, "#fff"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			c.task.TaskID = "t"
			if got := toTaskResponse(domain.DAGSpec{Tasks: []domain.TaskSpec{c.task}}, c.task).UIColor; got != c.want {
				t.Errorf("ui_color = %q, want %q", got, c.want)
			}
		})
	}
}
