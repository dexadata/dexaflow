package api

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// airflowDAGResponseRequired is the required list of Airflow 3.3's
// DAGResponse (v2-rest-api-generated.yaml). The public DAG routes, the UI
// list and the details route all carry it (#2756).
var airflowDAGResponseRequired = []string{
	"dag_id", "dag_display_name", "is_paused", "is_stale", "last_parsed_time",
	"last_parse_duration", "last_expired", "bundle_name", "bundle_version",
	"relative_fileloc", "fileloc", "description", "timetable_summary",
	"timetable_description", "timetable_partitioned", "timetable_periodic", "tags",
	"max_active_tasks", "max_active_runs", "max_consecutive_failed_dag_runs",
	"has_task_concurrency_limits", "has_import_errors", "next_dagrun_logical_date",
	"next_dagrun_data_interval_start", "next_dagrun_data_interval_end",
	"next_dagrun_run_after", "allowed_run_types", "owners", "is_backfillable", "file_token",
}

func asJSONMap(t *testing.T, v any) map[string]any {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	return m
}

func scheduledDAG() domain.DAG {
	sched := "0 3 * * *"
	start := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	return domain.DAG{DagID: "nightly", Schedule: &sched, StartDate: &start, MaxActiveRuns: 16, IsActive: true, Tags: []string{"etl"}}
}

func TestEveryDAGRouteCarriesTheAirflowDAGResponseFields(t *testing.T) {
	now := time.Date(2026, 12, 15, 2, 0, 0, 0, time.UTC)
	d := scheduledDAG()
	shapes := map[string]map[string]any{
		"/api/v2/dags": asJSONMap(t, toDagDTO(d, now)),
		"/ui/dags":     asJSONMap(t, toDagWithRunsDTO(d, nil, now)),
		"details":      asJSONMap(t, toDagDetailsDTO(d, now)),
	}
	for route, m := range shapes {
		for _, k := range airflowDAGResponseRequired {
			if _, ok := m[k]; !ok {
				t.Errorf("%s lacks %q", route, k)
			}
		}
	}
	// The public route keeps the fields older clients read.
	pub := shapes["/api/v2/dags"]
	for _, k := range []string{"is_active", "schedule_interval", "catchup"} {
		if _, ok := pub[k]; !ok {
			t.Errorf("/api/v2/dags dropped legacy field %q", k)
		}
	}
	// The three agree on what they share.
	for _, k := range []string{"timetable_summary", "timetable_description", "owners", "file_token", "next_dagrun_run_after", "is_backfillable", "timetable_periodic", "bundle_name"} {
		a, _ := json.Marshal(shapes["/api/v2/dags"][k])
		for _, other := range []string{"/ui/dags", "details"} {
			b, _ := json.Marshal(shapes[other][k])
			if !bytes.Equal(a, b) {
				t.Errorf("%s: /api/v2/dags=%s but %s=%s", k, a, other, b)
			}
		}
	}
}

func TestUnscheduledDAGHasNoTimetableSummary(t *testing.T) {
	now := time.Date(2026, 12, 15, 2, 0, 0, 0, time.UTC)
	for name, m := range map[string]map[string]any{
		"public":  asJSONMap(t, toDagDTO(domain.DAG{DagID: "manual"}, now)),
		"ui":      asJSONMap(t, toDagWithRunsDTO(domain.DAG{DagID: "manual"}, nil, now)),
		"details": asJSONMap(t, toDagDetailsDTO(domain.DAG{DagID: "manual"}, now)),
	} {
		if m["timetable_summary"] != nil {
			t.Errorf("%s: timetable_summary = %v, want null (#2757)", name, m["timetable_summary"])
		}
		if m["timetable_description"] != "Never, external triggers only" {
			t.Errorf("%s: timetable_description = %v", name, m["timetable_description"])
		}
		if m["timetable_periodic"] != false || m["next_dagrun_run_after"] != nil {
			t.Errorf("%s: periodic %v next %v, want false and null", name, m["timetable_periodic"], m["next_dagrun_run_after"])
		}
	}
}

func TestScheduledDAGReportsItsNextRun(t *testing.T) {
	now := time.Date(2026, 12, 15, 2, 0, 0, 0, time.UTC)
	m := asJSONMap(t, toDagDTO(scheduledDAG(), now))
	want := "2026-12-15T03:00:00Z"
	for _, k := range []string{"next_dagrun_logical_date", "next_dagrun_run_after", "next_dagrun_data_interval_start", "next_dagrun_data_interval_end"} {
		if m[k] != want {
			t.Errorf("%s = %v, want %s (#2758)", k, m[k], want)
		}
	}
	if m["timetable_summary"] != "0 3 * * *" || m["timetable_periodic"] != true {
		t.Errorf("summary %v periodic %v", m["timetable_summary"], m["timetable_periodic"])
	}
	// A start_date in the future moves the next run to its first slot.
	d := scheduledDAG()
	later := time.Date(2027, 1, 10, 12, 0, 0, 0, time.UTC)
	d.StartDate = &later
	if got := asJSONMap(t, toDagDTO(d, now))["next_dagrun_run_after"]; got != "2027-01-11T03:00:00Z" {
		t.Errorf("next run with a future start_date = %v, want 2027-01-11T03:00:00Z", got)
	}
	// A slot exactly at now is still the next one: it is due, not past.
	atSlot := time.Date(2026, 12, 15, 3, 0, 0, 0, time.UTC)
	if got := asJSONMap(t, toDagDTO(scheduledDAG(), atSlot))["next_dagrun_run_after"]; got != want {
		t.Errorf("next run at a slot = %v, want %s", got, want)
	}
	// The schedule's zone is honored.
	d = scheduledDAG()
	d.ScheduleTZ = "America/Sao_Paulo"
	if got := asJSONMap(t, toDagDTO(d, now))["next_dagrun_run_after"]; got != "2026-12-15T06:00:00Z" {
		t.Errorf("next run in America/Sao_Paulo = %v, want 2026-12-15T06:00:00Z", got)
	}
	// @once, @continuous and a schedule that cannot parse have none.
	for _, s := range []string{"@once", "@continuous", "not a cron"} {
		d = scheduledDAG()
		d.Schedule = &s
		m := asJSONMap(t, toDagDTO(d, now))
		if m["next_dagrun_run_after"] != nil || (s != "not a cron" && m["timetable_periodic"] != false) {
			t.Errorf("schedule %q: next run %v periodic %v, want null and false", s, m["next_dagrun_run_after"], m["timetable_periodic"])
		}
	}
}

func TestDAGOwnerDefaultsToAirflowEverywhere(t *testing.T) {
	now := time.Now()
	for name, m := range map[string]map[string]any{
		"public":  asJSONMap(t, toDagDTO(domain.DAG{DagID: "x"}, now)),
		"ui":      asJSONMap(t, toDagWithRunsDTO(domain.DAG{DagID: "x"}, nil, now)),
		"details": asJSONMap(t, toDagDetailsDTO(domain.DAG{DagID: "x"}, now)),
	} {
		o, _ := m["owners"].([]any)
		if len(o) != 1 || o[0] != "airflow" {
			t.Errorf("%s owners = %v, want [airflow]", name, m["owners"])
		}
	}
}
