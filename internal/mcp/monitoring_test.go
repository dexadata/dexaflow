package mcp

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
)

// TestListRunsShapesNewestFirst: list_runs returns a DAG's runs in the order
// the control plane serves them (newest logical date first), each with its
// state, type, timing, duration and the version it ran, and forwards the
// state filter and the limit.
func TestListRunsShapesNewestFirst(t *testing.T) {
	var gotQuery string
	h := testHandlers(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v2/dags/etl/dagRuns" {
			t.Errorf("unexpected path %q", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		gotQuery = r.URL.RawQuery
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"dag_runs":[`+
			`{"dag_id":"etl","dag_run_id":"r2","state":"failed","run_type":"scheduled",`+
			`"logical_date":"2026-12-21T10:00:00Z","start_date":"2026-12-21T10:00:05Z","end_date":"2026-12-21T10:01:05Z",`+
			`"note":"retry \u001b[31mme","dag_versions":[{"version_number":3}]},`+
			`{"dag_id":"etl","dag_run_id":"r1","state":"success","run_type":"manual",`+
			`"logical_date":"2026-12-20T10:00:00Z","start_date":"2026-12-20T10:00:00Z"}],"total_entries":7}`)
	})
	h.links = uiLinks{base: "https://ui.example"}

	_, out, err := h.listRuns(context.Background(), nil, listRunsInput{DagID: "etl", State: "failed", Limit: 5})
	if err != nil {
		t.Fatalf("listRuns: %v", err)
	}
	if !strings.Contains(gotQuery, "state=failed") || !strings.Contains(gotQuery, "limit=5") {
		t.Errorf("query = %q, want state=failed and limit=5 forwarded", gotQuery)
	}
	if out.TotalEntries != 7 || len(out.Runs) != 2 {
		t.Fatalf("got %d runs of %d, want 2 of 7: %+v", len(out.Runs), out.TotalEntries, out.Runs)
	}
	r := out.Runs[0]
	if r.RunID != "r2" || r.State != "failed" || r.RunType != "scheduled" {
		t.Errorf("first run = %+v, want r2 failed scheduled", r)
	}
	if r.DurationSeconds != 60 {
		t.Errorf("duration_seconds = %v, want 60", r.DurationSeconds)
	}
	if r.VersionNumber != 3 {
		t.Errorf("version_number = %d, want 3", r.VersionNumber)
	}
	if strings.Contains(r.Note, "\x1b") || !strings.Contains(r.Note, "retry") {
		t.Errorf("note must keep its text and lose control bytes: %q", r.Note)
	}
	if r.WebURL != "https://ui.example/dags/etl/runs/r2" {
		t.Errorf("web_url = %q", r.WebURL)
	}
	if out.Runs[1].DurationSeconds != 0 {
		t.Errorf("a run without end_date has no duration, got %v", out.Runs[1].DurationSeconds)
	}
}

// TestListRunsCapsLimitAndRejectsBadState: the limit is capped, a missing
// dag_id is refused, and an unknown state is refused before any call, so the
// agent learns its mistake instead of reading "no runs".
func TestListRunsCapsLimitAndRejectsBadState(t *testing.T) {
	var gotQuery string
	calls := 0
	h := testHandlers(t, func(w http.ResponseWriter, r *http.Request) {
		calls++
		gotQuery = r.URL.RawQuery
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"dag_runs":[],"total_entries":0}`)
	})
	if _, _, err := h.listRuns(context.Background(), nil, listRunsInput{DagID: "etl", Limit: 5000}); err != nil {
		t.Fatalf("listRuns: %v", err)
	}
	if !strings.Contains(gotQuery, "limit=100") {
		t.Errorf("query = %q, want the limit capped at 100", gotQuery)
	}
	if _, _, err := h.listRuns(context.Background(), nil, listRunsInput{}); err == nil {
		t.Error("listRuns without dag_id: want an error")
	}
	before := calls
	if _, _, err := h.listRuns(context.Background(), nil, listRunsInput{DagID: "etl", State: "exploded"}); err == nil {
		t.Error("listRuns with an unknown state: want an error")
	}
	if calls != before {
		t.Error("an unknown state must be refused before calling the control plane")
	}
}

// TestListRunsSurfacesUpstreamError: a non-200 is an error, never "no runs".
func TestListRunsSurfacesUpstreamError(t *testing.T) {
	h := testHandlers(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	})
	if _, _, err := h.listRuns(context.Background(), nil, listRunsInput{DagID: "nope"}); err == nil {
		t.Fatal("want an error for a 404")
	}
}

// getDagServer serves one DAG, its runs and its versions.
func getDagServer(t *testing.T, runs, versions string) func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v2/dags/etl":
			_, _ = io.WriteString(w, `{"dag_id":"etl","dag_display_name":"ETL","description":"Daily \u001b[1mload",`+
				`"is_paused":false,"is_active":true,"has_import_errors":true,"owners":["data"],`+
				`"tags":[{"name":"finance"}],"timetable_summary":"0 3 * * *","timetable_description":"At 03:00",`+
				`"next_dagrun_run_after":"2026-12-22T03:00:00Z","max_active_runs":1,"max_active_tasks":8,`+
				`"last_parsed_time":"2026-12-21T09:00:00Z"}`)
		case "/api/v2/dags/etl/dagRuns":
			if !strings.Contains(r.URL.RawQuery, "limit=1") {
				t.Errorf("latest run read with query %q, want limit=1", r.URL.RawQuery)
			}
			_, _ = io.WriteString(w, runs)
		case "/api/v2/dags/etl/dagVersions":
			_, _ = io.WriteString(w, versions)
		default:
			t.Errorf("unexpected path %q", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}
}

// TestGetDagComposesStatus: get_dag answers "how is this DAG doing" in one
// call: its schedule and next run, its paused and import-error flags, its
// latest run and its current version. Author text is sanitized.
func TestGetDagComposesStatus(t *testing.T) {
	h := testHandlers(t, getDagServer(t,
		`{"dag_runs":[{"dag_id":"etl","dag_run_id":"r9","state":"failed","run_type":"scheduled","logical_date":"2026-12-21T03:00:00Z"}],"total_entries":9}`,
		`{"dag_versions":[{"version_number":1,"is_current":false},{"version_number":2,"is_current":true,"created_at":"2026-12-20T12:00:00Z","created_by":"ci@example.com","image":"ghcr.io/x/etl@sha256:abc"}],"total_entries":2}`))

	_, out, err := h.getDag(context.Background(), nil, getDagInput{DagID: "etl"})
	if err != nil {
		t.Fatalf("getDag: %v", err)
	}
	if out.Schedule != "0 3 * * *" || out.ScheduleDescription != "At 03:00" {
		t.Errorf("schedule = %q / %q", out.Schedule, out.ScheduleDescription)
	}
	if out.NextRunAfter == nil || out.NextRunAfter.UTC().Format("15:04") != "03:00" {
		t.Errorf("next_run_after = %v", out.NextRunAfter)
	}
	if !out.HasImportErrors || out.IsPaused || !out.IsActive {
		t.Errorf("flags = import_errors %v paused %v active %v", out.HasImportErrors, out.IsPaused, out.IsActive)
	}
	if !slices.Equal(out.Tags, []string{"finance"}) || !slices.Equal(out.Owners, []string{"data"}) {
		t.Errorf("tags %v owners %v", out.Tags, out.Owners)
	}
	if strings.Contains(out.Description, "\x1b") || !strings.Contains(out.Description, "Daily") {
		t.Errorf("description = %q, want sanitized text", out.Description)
	}
	if out.LatestRun == nil || out.LatestRun.RunID != "r9" || out.LatestRun.State != "failed" {
		t.Errorf("latest_run = %+v, want r9 failed", out.LatestRun)
	}
	if out.TotalRuns != 9 {
		t.Errorf("total_runs = %d, want 9", out.TotalRuns)
	}
	if out.CurrentVersion == nil || out.CurrentVersion.VersionNumber != 2 || out.CurrentVersion.CreatedBy != "ci@example.com" {
		t.Errorf("current_version = %+v, want version 2", out.CurrentVersion)
	}
}

// TestGetDagWithoutRunsOrVersions: a DAG that never ran and has no version
// marked current leaves those fields out instead of failing; a missing DAG is
// an error.
func TestGetDagWithoutRunsOrVersions(t *testing.T) {
	h := testHandlers(t, getDagServer(t, `{"dag_runs":[],"total_entries":0}`, `{"dag_versions":[],"total_entries":0}`))
	_, out, err := h.getDag(context.Background(), nil, getDagInput{DagID: "etl"})
	if err != nil {
		t.Fatalf("getDag: %v", err)
	}
	if out.LatestRun != nil || out.CurrentVersion != nil {
		t.Errorf("want no latest_run and no current_version, got %+v / %+v", out.LatestRun, out.CurrentVersion)
	}
	b, _ := json.Marshal(out)
	if strings.Contains(string(b), "latest_run") || strings.Contains(string(b), "current_version") {
		t.Errorf("empty sections must be omitted: %s", b)
	}

	missing := testHandlers(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNotFound) })
	if _, _, err := missing.getDag(context.Background(), nil, getDagInput{DagID: "nope"}); err == nil {
		t.Error("getDag of a missing DAG: want an error")
	}
	if _, _, err := missing.getDag(context.Background(), nil, getDagInput{}); err == nil {
		t.Error("getDag without dag_id: want an error")
	}
}

// TestListDagVersionsNewestFirst: list_dag_versions returns every registered
// version newest first, marks the current one and caps the list.
func TestListDagVersionsNewestFirst(t *testing.T) {
	h := testHandlers(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v2/dags/etl/dagVersions" {
			t.Errorf("unexpected path %q", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"dag_versions":[`+
			`{"version_number":1,"is_current":false,"bundle_version":"v1"},`+
			`{"version_number":3,"is_current":false,"bundle_version":"v3"},`+
			`{"version_number":2,"is_current":true,"bundle_version":"v2","image":"img@sha256:1","spec_hash":"h2"}],"total_entries":3}`)
	})
	_, out, err := h.listDagVersions(context.Background(), nil, listDagVersionsInput{DagID: "etl", Limit: 2})
	if err != nil {
		t.Fatalf("listDagVersions: %v", err)
	}
	if out.TotalEntries != 3 || len(out.Versions) != 2 {
		t.Fatalf("got %d of %d versions, want 2 of 3", len(out.Versions), out.TotalEntries)
	}
	if out.Versions[0].VersionNumber != 3 || out.Versions[1].VersionNumber != 2 {
		t.Errorf("order = %d, %d, want 3, 2", out.Versions[0].VersionNumber, out.Versions[1].VersionNumber)
	}
	if !out.Versions[1].IsCurrent || out.Versions[1].Image != "img@sha256:1" || out.Versions[1].Label != "v2" {
		t.Errorf("version 2 = %+v", out.Versions[1])
	}
	if out.CurrentVersionNumber != 2 {
		t.Errorf("current_version_number = %d, want 2", out.CurrentVersionNumber)
	}
}

// TestListDagsCarriesStatus: list_dags now carries what a status overview
// needs (schedule, next run, import errors, tags) and forwards the paused
// filter.
func TestListDagsCarriesStatus(t *testing.T) {
	var gotQuery string
	h := testHandlers(t, func(w http.ResponseWriter, r *http.Request) {
		gotQuery = r.URL.RawQuery
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"dags":[{"dag_id":"etl","is_paused":true,"has_import_errors":true,`+
			`"timetable_summary":"@daily","next_dagrun_run_after":"2026-12-22T00:00:00Z","tags":[{"name":"t1"}]}],"total_entries":1}`)
	})
	paused := true
	_, out, err := h.listDags(context.Background(), nil, listDagsInput{Paused: &paused})
	if err != nil {
		t.Fatalf("listDags: %v", err)
	}
	if !strings.Contains(gotQuery, "paused=true") {
		t.Errorf("query = %q, want paused=true forwarded", gotQuery)
	}
	d := out.Dags[0]
	if d.Schedule != "@daily" || !d.HasImportErrors || d.NextRunAfter == nil || !slices.Equal(d.Tags, []string{"t1"}) {
		t.Errorf("dag = %+v, want schedule, import errors, next run and tags", d)
	}
}
