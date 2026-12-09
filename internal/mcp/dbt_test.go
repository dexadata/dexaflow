package mcp

import (
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
)

// shopManifest: raw (seed) -> stg -> {mart, mart_b}; mart -> report; a test
// on stg.
const shopManifest = `{
 "nodes": {
  "seed.shop.raw": {"name": "raw", "resource_type": "seed", "original_file_path": "seeds/raw.csv"},
  "model.shop.stg": {"name": "stg", "resource_type": "model", "original_file_path": "models/stg.sql"},
  "model.shop.mart": {"name": "mart", "resource_type": "model", "original_file_path": "models/mart.sql"},
  "model.shop.mart_b": {"name": "mart_b", "resource_type": "model", "original_file_path": "models/mart_b.sql"},
  "model.shop.report": {"name": "report", "resource_type": "model", "original_file_path": "models/report.sql"},
  "test.shop.unique_stg_id.1a": {"name": "unique_stg_id", "resource_type": "test", "original_file_path": "models/schema.yml"}
 },
 "parent_map": {
  "model.shop.stg": ["seed.shop.raw", "source.shop.app.orders"],
  "model.shop.mart": ["model.shop.stg"],
  "model.shop.mart_b": ["model.shop.stg"],
  "model.shop.report": ["model.shop.mart"],
  "test.shop.unique_stg_id.1a": ["model.shop.stg"]
 },
 "child_map": {
  "seed.shop.raw": ["model.shop.stg"],
  "model.shop.stg": ["model.shop.mart", "model.shop.mart_b", "test.shop.unique_stg_id.1a"],
  "model.shop.mart": ["model.shop.report"],
  "model.shop.mart_b": [],
  "model.shop.report": [],
  "test.shop.unique_stg_id.1a": []
 }
}`

func gzipped(t *testing.T, s string) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write([]byte(s)); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestDbtFailuresInLog(t *testing.T) {
	log := "12:00:01  1 of 4 ERROR creating sql view model main.mart\n" +
		"12:00:02  Runtime Error in model mart (models/mart.sql)\n" +
		"12:00:02  Failure in test unique_stg_id (models/schema.yml)\n" +
		"12:00:03  Runtime Error in model mart (models/mart.sql)\n" +
		"12:00:03  Compilation Error in model broken\n"
	got := dbtFailuresInLog(log)
	want := []dbtFailure{
		{ResourceType: "model", Name: "mart", Path: "models/mart.sql"},
		{ResourceType: "test", Name: "unique_stg_id", Path: "models/schema.yml"},
		{ResourceType: "model", Name: "broken"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("failures = %+v\nwant %+v", got, want)
	}
	if dbtFailuresInLog("Traceback\nValueError: boom\n") != nil {
		t.Error("a log without dbt's summary named a dbt failure")
	}
}

// A failed model holds back what is built from it; a failed test holds back
// what is built from the node it tests, but not that node.
func TestDbtImpacted(t *testing.T) {
	m, err := decodeDbtManifest(gzipped(t, shopManifest))
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := m.impacted([]string{"model.shop.mart"}); !reflect.DeepEqual(got, []string{"report"}) {
		t.Errorf("below mart = %v", got)
	}
	if got, _ := m.impacted([]string{"test.shop.unique_stg_id.1a"}); !reflect.DeepEqual(got, []string{"mart", "mart_b", "report"}) {
		t.Errorf("below the test of stg = %v", got)
	}
}

// diagnose_run reads the spec and the dbt manifest of the version the run
// executes, not the current one, and resolves the failures its log names
// (#576).
func TestDiagnoseRunResolvesDbtFailures(t *testing.T) {
	manifest := gzipped(t, shopManifest)
	h := testHandlers(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path + "?" + r.URL.RawQuery {
		case "/api/v2/dags/shop/dagRuns/r1?":
			_, _ = io.WriteString(w, `{"dag_id":"shop","dag_run_id":"r1","state":"failed","dag_versions":[{"version_number":3}]}`)
		case "/api/v2/dags/shop/dagRuns/r1/taskInstances?":
			_, _ = io.WriteString(w, `{"task_instances":[{"task_id":"transform__level_1","state":"failed","try_number":1}],"total_entries":1}`)
		case "/api/v2/dags/shop/dagRuns/r1/taskInstances/transform__level_1/logs/1?":
			_, _ = io.WriteString(w, "\x1b[0m12:00:02  Runtime Error in model mart (models/mart.sql)\n")
		case "/api/v2/dags/shop/dagVersions/3/spec?":
			_, _ = io.WriteString(w, `{"dag_version":"v3","tasks":[{"task_id":"transform__level_1","entrypoint":"dbt build --select mart mart_b"}]}`)
		case "/api/v2/dags/shop/dbtManifests?version=v3":
			_, _ = io.WriteString(w, `{"dbt_manifests":[{"version":"v3","group":"transform","sha256":"x","size_bytes":1}],"total_entries":1}`)
		case "/api/v2/dags/shop/dbtManifest?group=transform&version=v3":
			w.Header().Set("Content-Type", "application/gzip")
			_, _ = w.Write(manifest)
		default:
			t.Errorf("unexpected request %s?%s", r.URL.Path, r.URL.RawQuery)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	_, out, err := h.diagnoseRun(context.Background(), nil, diagnoseRunInput{DagID: "shop", RunID: "r1"})
	if err != nil {
		t.Fatal(err)
	}
	ft := out.FailedTasks[0]
	want := []dbtFailure{{ResourceType: "model", Name: "mart", Path: "models/mart.sql", UniqueID: "model.shop.mart"}}
	if !reflect.DeepEqual(ft.DbtFailures, want) {
		t.Errorf("dbt_failures = %+v", ft.DbtFailures)
	}
	if !reflect.DeepEqual(ft.DbtImpactedModels, []string{"report"}) {
		t.Errorf("dbt_impacted_models = %v", ft.DbtImpactedModels)
	}
	if !reflect.DeepEqual(ft.Models, []string{"mart", "mart_b"}) {
		t.Errorf("models = %v, want the run version's", ft.Models)
	}
}

// Without a stored manifest the failures the log names still stand.
func TestDiagnoseRunDbtFailuresWithoutAManifest(t *testing.T) {
	h := testHandlers(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v2/dags/shop/dagRuns/r1":
			_, _ = io.WriteString(w, `{"state":"failed","dag_versions":[{"version_number":2}]}`)
		case "/api/v2/dags/shop/dagRuns/r1/taskInstances":
			_, _ = io.WriteString(w, `{"task_instances":[{"task_id":"stg","state":"failed","try_number":1}]}`)
		case "/api/v2/dags/shop/dagRuns/r1/taskInstances/stg/logs/1":
			_, _ = io.WriteString(w, "Failure in test unique_stg_id (models/schema.yml)\n")
		case "/api/v2/dags/shop/dagVersions/2/spec":
			_, _ = io.WriteString(w, `{"dag_version":"v2","tasks":[{"task_id":"stg"}]}`)
		case "/api/v2/dags/shop/dbtManifests":
			_, _ = io.WriteString(w, `{"dbt_manifests":[],"total_entries":0}`)
		default:
			t.Errorf("unexpected path %q", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	_, out, err := h.diagnoseRun(context.Background(), nil, diagnoseRunInput{DagID: "shop", RunID: "r1"})
	if err != nil {
		t.Fatal(err)
	}
	ft := out.FailedTasks[0]
	if len(ft.DbtFailures) != 1 || ft.DbtFailures[0].Name != "unique_stg_id" || ft.DbtFailures[0].UniqueID != "" || ft.DbtImpactedModels != nil {
		t.Errorf("failed task = %+v", ft)
	}
}

func TestDbtLineage(t *testing.T) {
	manifest := gzipped(t, shopManifest)
	h := testHandlers(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path + "?" + r.URL.RawQuery {
		case "/api/v2/dags/shop/spec?":
			_, _ = io.WriteString(w, `{"dag_version":"v4","tasks":[{"task_id":"stg","entrypoint":"python -m leoflow_runtime --dbt-profile wh shop && dbt run --select stg"}]}`)
		case "/api/v2/dags/shop/dbtManifest?version=v4":
			_, _ = w.Write(manifest)
		default:
			t.Errorf("unexpected request %s?%s", r.URL.Path, r.URL.RawQuery)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	_, out, err := h.dbtLineage(context.Background(), nil, dbtLineageInput{DagID: "shop", Model: "stg"})
	if err != nil {
		t.Fatal(err)
	}
	if out.TaskID != "stg" || out.Version != "v4" || out.Path != "models/stg.sql" ||
		!reflect.DeepEqual(out.Upstream, []string{"raw", "shop.app.orders"}) ||
		!reflect.DeepEqual(out.Downstream, []string{"mart", "mart_b", "report"}) {
		t.Errorf("lineage = %+v", out)
	}
	if _, _, err := h.dbtLineage(context.Background(), nil, dbtLineageInput{DagID: "shop", Model: "nope"}); err == nil || !strings.Contains(err.Error(), "no model") {
		t.Errorf("an unknown model: %v", err)
	}
}
