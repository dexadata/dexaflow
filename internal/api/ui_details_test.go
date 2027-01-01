package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/dexadata/dexaflow/internal/domain"
)

func TestTimetableDescription(t *testing.T) {
	cases := map[string]string{
		"@daily":      "Daily",
		"@hourly":     "Hourly",
		"@weekly":     "Weekly",
		"*/5 * * * *": "Every 5 minutes",
		"0 */2 * * *": "Every 2 hours",
		"30 6 * * *":  "At 06:30, every day",
		"0 0 1 * *":   "0 0 1 * *", // unrecognized -> raw fallback
		"weird-cron":  "weird-cron",
	}
	for in, want := range cases {
		got := timetableDescription(&in)
		if got == nil || *got != want {
			t.Errorf("timetableDescription(%q) = %v, want %q", in, deref(got), want)
		}
	}
	if timetableDescription(nil) != nil {
		t.Errorf("nil schedule should yield null description")
	}
	empty := ""
	if timetableDescription(&empty) != nil {
		t.Errorf("empty schedule should yield null description")
	}
}

func deref(s *string) string {
	if s == nil {
		return "<nil>"
	}
	return *s
}

func TestDagDetailsFullShape(t *testing.T) {
	sched := "0 5 * * *"
	srv := uiDagsServer([]domain.DAG{{
		DagID: "etl", Owner: "data", Tags: []string{"x"}, Schedule: &sched,
		IsActive: true, Catchup: true, MaxActiveRuns: 8, Description: "the etl",
	}}, &fakeLatestRuns{})
	rec := authGet(srv, http.MethodGet, "/api/v2/dags/etl/details", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("details = %d (%s)", rec.Code, rec.Body.String())
	}
	var d map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &d); err != nil {
		t.Fatal(err)
	}
	required := []string{
		"dag_id", "dag_display_name", "is_paused", "is_stale", "last_parsed_time",
		"last_parse_duration", "last_expired", "bundle_name", "bundle_version",
		"relative_fileloc", "fileloc", "description", "timetable_summary",
		"timetable_description", "timetable_partitioned", "tags", "max_active_tasks",
		"max_active_runs", "max_consecutive_failed_dag_runs", "has_task_concurrency_limits",
		"has_import_errors", "next_dagrun_logical_date", "next_dagrun_data_interval_start",
		"next_dagrun_data_interval_end", "next_dagrun_run_after", "allowed_run_types",
		"owners", "catchup", "dag_run_timeout", "asset_expression", "doc_md", "start_date",
		"end_date", "is_paused_upon_creation", "params", "render_template_as_native_obj",
		"template_search_path", "timezone", "last_parsed", "default_args", "file_token",
		"concurrency", "latest_dag_version",
	}
	for _, f := range required {
		if _, ok := d[f]; !ok {
			t.Errorf("details missing required field %q", f)
		}
	}
	var desc string
	_ = json.Unmarshal(d["timetable_description"], &desc)
	if desc != "At 05:00, every day" {
		t.Errorf("timetable_description = %q", desc)
	}
	// A DAG with no declared params (and no Specs reader) must emit params: {}
	// exactly as before: back-compatible with the pre-params wiring.
	if got := string(d["params"]); got != "{}" {
		t.Errorf("param-free DAG params = %s, want {}", got)
	}
}

// airflowParam mirrors the Airflow 3.2.1 serialized param entry the trigger
// dialog's flexible form consumes, used to assert the mapper's exact output.
type airflowParam struct {
	Value       json.RawMessage `json:"value"`
	Schema      json.RawMessage `json:"schema"`
	Description *string         `json:"description"`
}

// paramsFixtureSpec is a DAGSpec declaring one bare-default, one typed-enum
// (with default), and one required (no-default) param: the three shapes the
// mapper must reshape into Airflow's {value, schema, description} form.
func paramsFixtureSpec() domain.DAGSpec {
	return domain.DAGSpec{
		DagID: "etl",
		Params: map[string]domain.ParamSpec{
			"limit":  {Default: json.RawMessage("5")},
			"region": {Default: json.RawMessage(`"us"`), Schema: json.RawMessage(`{"type":"string","enum":["us","eu"]}`)},
			"token":  {Schema: json.RawMessage(`{"type":"string"}`)},
		},
	}
}

func TestParamsToAirflowDict(t *testing.T) {
	spec := paramsFixtureSpec()
	raw := paramsToAirflowDict(&spec)
	var got map[string]airflowParam
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("mapper output is not valid JSON: %v (%s)", err, raw)
	}
	if len(got) != 3 {
		t.Fatalf("want 3 params, got %d (%s)", len(got), raw)
	}

	// bare default -> value carried, schema defaults to {}, description null.
	if v := string(got["limit"].Value); v != "5" {
		t.Errorf("limit.value = %s, want 5", v)
	}
	if s := string(got["limit"].Schema); s != "{}" {
		t.Errorf("limit.schema = %s, want {}", s)
	}
	if got["limit"].Description != nil {
		t.Errorf("limit.description = %v, want null", *got["limit"].Description)
	}

	// typed enum -> default renamed to value, schema carried verbatim.
	if v := string(got["region"].Value); v != `"us"` {
		t.Errorf("region.value = %s, want \"us\"", v)
	}
	if s := string(got["region"].Schema); s != `{"type":"string","enum":["us","eu"]}` {
		t.Errorf("region.schema = %s", s)
	}

	// required (no default) -> value:null so the field still renders and the
	// form's required-detector flags it; schema carried verbatim.
	if v := string(got["token"].Value); v != "null" {
		t.Errorf("token.value = %s, want null", v)
	}
	if s := string(got["token"].Schema); s != `{"type":"string"}` {
		t.Errorf("token.schema = %s", s)
	}
}

// The trigger form lists params in the order of the object it reads, and
// Airflow keeps the order the DAG declares them in (#2915).
func TestParamsToAirflowDictKeepsTheDeclaredOrder(t *testing.T) {
	spec := paramsFixtureSpec()
	spec.ParamOrder = []string{"token", "limit", "region"}
	raw := string(paramsToAirflowDict(&spec))
	iToken, iLimit, iRegion := strings.Index(raw, `"token"`), strings.Index(raw, `"limit"`), strings.Index(raw, `"region"`)
	if iToken < 0 || iToken >= iLimit || iLimit >= iRegion {
		t.Errorf("params not in declared order token, limit, region: %s", raw)
	}
}

func TestParamsToAirflowDictEmpty(t *testing.T) {
	if got := string(paramsToAirflowDict(&domain.DAGSpec{})); got != "{}" {
		t.Errorf("nil params -> %s, want {}", got)
	}
	if got := string(paramsToAirflowDict(&domain.DAGSpec{Params: map[string]domain.ParamSpec{}})); got != "{}" {
		t.Errorf("empty params -> %s, want {}", got)
	}
}

// TestDagDetailsParamsShape is the durable contract guard: it drives the real
// details handler with a DagSpecReader and asserts the exact params JSON the
// endpoint emits for a bare-default + typed-enum + required param.
func TestDagDetailsParamsShape(t *testing.T) {
	srv := uiDagsServerWithSpecs(
		[]domain.DAG{{DagID: "etl"}},
		&fakeLatestRuns{},
		&fakeSpecReader{spec: paramsFixtureSpec()},
	)
	rec := authGet(srv, http.MethodGet, "/api/v2/dags/etl/details", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("details = %d (%s)", rec.Code, rec.Body.String())
	}
	var d map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &d); err != nil {
		t.Fatal(err)
	}
	var params map[string]airflowParam
	if err := json.Unmarshal(d["params"], &params); err != nil {
		t.Fatalf("params is not the Airflow param-dict shape: %v (%s)", err, d["params"])
	}
	if string(params["limit"].Value) != "5" || string(params["limit"].Schema) != "{}" {
		t.Errorf("limit = %+v", params["limit"])
	}
	if string(params["region"].Value) != `"us"` || string(params["region"].Schema) != `{"type":"string","enum":["us","eu"]}` {
		t.Errorf("region = %+v", params["region"])
	}
	if string(params["token"].Value) != "null" || string(params["token"].Schema) != `{"type":"string"}` {
		t.Errorf("token = %+v", params["token"])
	}
}

// TestDagDetailsParamsReadErrorFallsBack proves the details endpoint never
// breaks on a spec-read error: it degrades to params: {} (JSON-only dialog).
func TestDagDetailsParamsReadErrorFallsBack(t *testing.T) {
	srv := uiDagsServerWithSpecs(
		[]domain.DAG{{DagID: "etl"}},
		&fakeLatestRuns{},
		&fakeSpecReader{err: errors.New("boom")},
	)
	rec := authGet(srv, http.MethodGet, "/api/v2/dags/etl/details", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("details = %d (%s)", rec.Code, rec.Body.String())
	}
	var d map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &d); err != nil {
		t.Fatal(err)
	}
	if got := string(d["params"]); got != "{}" {
		t.Errorf("spec-read error should fall back to {}, got %s", got)
	}
}

// TestDagDetailsIsPausedUponCreation: details reports the DAG's own
// is_paused_upon_creation from its current spec, and null when the DAG does
// not set it (or the spec cannot be read), as Airflow does (#1705).
func TestDagDetailsIsPausedUponCreation(t *testing.T) {
	yes, no := true, false
	for _, tc := range []struct {
		name   string
		reader *fakeSpecReader
		want   string
	}{
		{"set true", &fakeSpecReader{spec: domain.DAGSpec{DagID: "etl", IsPausedUponCreation: &yes}}, "true"},
		{"set false", &fakeSpecReader{spec: domain.DAGSpec{DagID: "etl", IsPausedUponCreation: &no}}, "false"},
		{"unset", &fakeSpecReader{spec: domain.DAGSpec{DagID: "etl"}}, "null"},
		{"read error", &fakeSpecReader{err: errors.New("boom")}, "null"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := uiDagsServerWithSpecs([]domain.DAG{{DagID: "etl"}}, &fakeLatestRuns{}, tc.reader)
			rec := authGet(srv, http.MethodGet, "/api/v2/dags/etl/details", "")
			if rec.Code != http.StatusOK {
				t.Fatalf("details = %d (%s)", rec.Code, rec.Body.String())
			}
			var d map[string]json.RawMessage
			if err := json.Unmarshal(rec.Body.Bytes(), &d); err != nil {
				t.Fatal(err)
			}
			if got := string(d["is_paused_upon_creation"]); got != tc.want {
				t.Errorf("is_paused_upon_creation = %s, want %s", got, tc.want)
			}
		})
	}
}

// TestDagDetailsDocMd: details serves the DAG's doc_md from its current spec,
// which is what makes the SPA show its "Dag Docs" button, and null when the
// DAG sets none or the spec cannot be read, as Airflow does (#2910).
func TestDagDetailsDocMd(t *testing.T) {
	for _, tc := range []struct {
		name   string
		reader *fakeSpecReader
		want   string
	}{
		{"set", &fakeSpecReader{spec: domain.DAGSpec{DagID: "etl", DocMd: "# ETL\nLoads sales."}}, `"# ETL\nLoads sales."`},
		{"unset", &fakeSpecReader{spec: domain.DAGSpec{DagID: "etl"}}, "null"},
		{"read error", &fakeSpecReader{err: errors.New("boom")}, "null"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := uiDagsServerWithSpecs([]domain.DAG{{DagID: "etl"}}, &fakeLatestRuns{}, tc.reader)
			rec := authGet(srv, http.MethodGet, "/api/v2/dags/etl/details", "")
			if rec.Code != http.StatusOK {
				t.Fatalf("details = %d (%s)", rec.Code, rec.Body.String())
			}
			var d map[string]json.RawMessage
			if err := json.Unmarshal(rec.Body.Bytes(), &d); err != nil {
				t.Fatal(err)
			}
			if got := string(d["doc_md"]); got != tc.want {
				t.Errorf("doc_md = %s, want %s", got, tc.want)
			}
		})
	}
}

// TestDagDetailsDefaultArgs: details serves the DAG's default_args as the
// compiler kept them from the DAG (#3112), and {} when the spec has none (a
// DAG compiled before) or cannot be read.
func TestDagDetailsDefaultArgs(t *testing.T) {
	for _, tc := range []struct {
		name   string
		reader *fakeSpecReader
		want   string
	}{
		{"set", &fakeSpecReader{spec: domain.DAGSpec{DagID: "etl", AirflowDefaultArgs: json.RawMessage(`{"owner":"data","retry_delay":"PT5M"}`)}}, `{"owner":"data","retry_delay":"PT5M"}`},
		{"unset", &fakeSpecReader{spec: domain.DAGSpec{DagID: "etl"}}, "{}"},
		{"read error", &fakeSpecReader{err: errors.New("boom")}, "{}"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := uiDagsServerWithSpecs([]domain.DAG{{DagID: "etl"}}, &fakeLatestRuns{}, tc.reader)
			rec := authGet(srv, http.MethodGet, "/api/v2/dags/etl/details", "")
			if rec.Code != http.StatusOK {
				t.Fatalf("details = %d (%s)", rec.Code, rec.Body.String())
			}
			var d map[string]json.RawMessage
			if err := json.Unmarshal(rec.Body.Bytes(), &d); err != nil {
				t.Fatal(err)
			}
			if got := string(d["default_args"]); got != tc.want {
				t.Errorf("default_args = %s, want %s", got, tc.want)
			}
		})
	}
}

// TestDagDetailsDefaultArgsMaskSecrets: a value under a sensitive key in
// default_args, at any depth, reads as the mask, as a connection's extra does,
// so a token left in default_args is not echoed by the API (#3112 review).
func TestDagDetailsDefaultArgsMaskSecrets(t *testing.T) {
	spec := domain.DAGSpec{DagID: "etl", AirflowDefaultArgs: json.RawMessage(
		`{"owner":"data","api_token":"t0k","env":{"DB_PASSWORD":"pw","REGION":"eu"},"retries":1}`)}
	srv := uiDagsServerWithSpecs([]domain.DAG{{DagID: "etl"}}, &fakeLatestRuns{}, &fakeSpecReader{spec: spec})
	rec := authGet(srv, http.MethodGet, "/api/v2/dags/etl/details", "")
	var d struct {
		DefaultArgs map[string]any `json:"default_args"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &d); err != nil {
		t.Fatalf("decode %s: %v", rec.Body.String(), err)
	}
	env, _ := d.DefaultArgs["env"].(map[string]any)
	if d.DefaultArgs["api_token"] != secretMask || env["DB_PASSWORD"] != secretMask {
		t.Errorf("default_args = %v, want the token and the password masked", d.DefaultArgs)
	}
	if d.DefaultArgs["owner"] != "data" || env["REGION"] != "eu" || d.DefaultArgs["retries"] != float64(1) {
		t.Errorf("default_args = %v, want the other values as declared", d.DefaultArgs)
	}
	if strings.Contains(rec.Body.String(), "t0k") || strings.Contains(rec.Body.String(), `"pw"`) {
		t.Errorf("body echoes a secret: %s", rec.Body.String())
	}
}
