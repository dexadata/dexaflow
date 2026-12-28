package agent

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/lineage/dataset"
	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// dbtTarget copies the artifacts of a real dbt 1.10 build against Postgres
// (a source, a seed, a table, an ephemeral model and a view; captured from
// dbt itself) into a target directory written at the given time.
func dbtTarget(t *testing.T, at time.Time, edit func(results *dbtRunResults)) string {
	t.Helper()
	dir := t.TempDir()
	for _, name := range []string{"manifest.json", "run_results.json"} {
		b, err := os.ReadFile(filepath.Join("testdata", "dbt_postgres", name))
		if err != nil {
			t.Fatal(err)
		}
		if name == "run_results.json" && edit != nil {
			var r dbtRunResults
			if uerr := json.Unmarshal(b, &r); uerr != nil {
				t.Fatal(uerr)
			}
			edit(&r)
			if b, err = json.Marshal(r); err != nil {
				t.Fatal(err)
			}
		}
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, b, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, at, at); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

const dbtArgv = "python -m leoflow_runtime --dbt-profile wh shop && dbt build --select stg_orders countries orders_by_country"

func TestDbtLineageReadsTheRealRun(t *testing.T) {
	start := time.Now()
	dir := dbtTarget(t, start.Add(time.Second), nil)
	env := []string{
		"DBT_TARGET_PATH=" + dir,
		"AIRFLOW_CONN_WH=postgres://loader:s3cret@warehouse.internal:6432/leoflow_dbt",
	}
	got, ok, err := dbtLineage([]string{"bash", "-c", dbtArgv}, env, start)
	if err != nil || !ok {
		t.Fatalf("dbtLineage = ok %v, err %v", ok, err)
	}
	want := dataset.Report{
		Version:  dataset.ReportVersion,
		Location: dataset.Location{Adapter: "postgres", Host: "warehouse.internal", Port: 6432},
		// The ephemeral paid_orders is inlined: the view reads stg_orders,
		// which the same build wrote, so it is an output only.
		Inputs: []dataset.Relation{{Database: "leoflow_dbt", Schema: "raw", Name: "orders"}},
		Outputs: []dataset.Relation{
			{Database: "leoflow_dbt", Schema: "analytics", Name: "countries"},
			{Database: "leoflow_dbt", Schema: "analytics", Name: "orders_by_country"},
			{Database: "leoflow_dbt", Schema: "analytics", Name: "stg_orders"},
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("report =\n%+v\nwant\n%+v", got, want)
	}
	b, _ := json.Marshal(got) //nolint:errcheck // a plain struct
	if len(b) == 0 || containsAny(string(b), "loader", "s3cret") {
		t.Fatalf("the report carries a credential: %s", b)
	}
}

func TestDbtLineageCountsOnlyNodesThatSucceeded(t *testing.T) {
	start := time.Now()
	dir := dbtTarget(t, start.Add(time.Second), func(r *dbtRunResults) {
		for i := range r.Results {
			if r.Results[i].UniqueID == "model.shop.orders_by_country" {
				r.Results[i].Status = "error"
			}
		}
	})
	got, ok, err := dbtLineage([]string{dbtArgv}, []string{"DBT_TARGET_PATH=" + dir}, start)
	if err != nil || !ok {
		t.Fatalf("dbtLineage = ok %v, err %v", ok, err)
	}
	for _, rel := range got.Outputs {
		if rel.Name == "orders_by_country" {
			t.Fatalf("a node that failed is an output: %+v", got.Outputs)
		}
	}
	if len(got.Outputs) != 2 {
		t.Fatalf("outputs = %+v", got.Outputs)
	}
}

func TestDbtLineageIgnoresResultsOfAnotherAttempt(t *testing.T) {
	start := time.Now()
	dir := dbtTarget(t, start.Add(-time.Minute), nil)
	if _, ok, err := dbtLineage([]string{dbtArgv}, []string{"DBT_TARGET_PATH=" + dir}, start); ok || err != nil {
		t.Fatalf("results older than the attempt were read: ok %v, err %v", ok, err)
	}
	if _, ok, err := dbtLineage([]string{dbtArgv}, nil, start); ok || err != nil {
		t.Fatalf("no target path: ok %v, err %v", ok, err)
	}
	if _, ok, err := dbtLineage([]string{dbtArgv}, []string{"DBT_TARGET_PATH=" + t.TempDir()}, start); ok || err != nil {
		t.Fatalf("no results: ok %v, err %v", ok, err)
	}
}

// A file system that keeps whole seconds writes results made a moment after
// the attempt started with a time before it: they are still this attempt's.
func TestDbtLineageReadsResultsOfTheSameSecond(t *testing.T) {
	start := time.Date(2026, 12, 21, 12, 0, 0, 900_000_000, time.UTC)
	dir := dbtTarget(t, start.Truncate(time.Second), nil)
	if _, ok, err := dbtLineage([]string{dbtArgv}, []string{"DBT_TARGET_PATH=" + dir}, start); !ok || err != nil {
		t.Fatalf("results of the attempt's own second were skipped: ok %v, err %v", ok, err)
	}
}

func TestDbtLocationReadsTheManagedConnection(t *testing.T) {
	cases := []struct {
		name    string
		adapter string
		uri     string
		want    dataset.Location
	}{
		{"snowflake account in extra", "snowflake", `snowflake://u:p@/PUBLIC?__extra__=%7B%22account%22%3A%22myorg-acct%22%7D`, dataset.Location{Adapter: "snowflake", Account: "myorg-acct"}},
		{"snowflake airflow extra name", "snowflake", `snowflake://u:p@/PUBLIC?extra__snowflake__account=acct2`, dataset.Location{Adapter: "snowflake", Account: "acct2"}},
		{"databricks host", "databricks", `databricks://token:x@dbc-1.cloud.databricks.com/default?http_path=/sql/1`, dataset.Location{Adapter: "databricks", Host: "dbc-1.cloud.databricks.com"}},
		{"adapter from the scheme", "", `postgresql://u:p@db:5433/x`, dataset.Location{Adapter: "postgresql", Host: "db", Port: 5433}},
		// A host with its own protocol, as Airflow's get_uri and the server
		// write it, and an absolute schema in each form it arrives in: as the
		// server delivers it (its slash doubled), as Airflow writes it (its
		// slash encoded), and as servers before 0.6.5 delivered it.
		{"databricks https host", "databricks", `databricks://https://adb-1.2.azuredatabricks.net/?__extra__=%7B%22http_path%22%3A+%22%2Fsql%22%7D`, dataset.Location{Adapter: "databricks", Host: "adb-1.2.azuredatabricks.net"}},
		{"duckdb absolute path", "duckdb", `duckdb:////tmp/wh.duckdb`, dataset.Location{Adapter: "duckdb", Path: "/tmp/wh.duckdb"}},
		{"duckdb airflow path form", "duckdb", `duckdb:///%2Ftmp%2Fwh.duckdb`, dataset.Location{Adapter: "duckdb", Path: "/tmp/wh.duckdb"}},
		{"duckdb older path form", "duckdb", `duckdb:///tmp/wh.duckdb`, dataset.Location{Adapter: "duckdb", Path: "/tmp/wh.duckdb"}},
		{"postgres flat extra", "", `postgres://db.internal:5432/?sslmode=require`, dataset.Location{Adapter: "postgres", Host: "db.internal", Port: 5432}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := dbtLocation(tc.adapter, []string{dbtArgv}, []string{"AIRFLOW_CONN_WH=" + tc.uri})
			if got != tc.want {
				t.Fatalf("location = %+v, want %+v", got, tc.want)
			}
		})
	}
	if got := dbtLocation("postgres", []string{"dbt build"}, []string{"AIRFLOW_CONN_WH=postgres://db/x"}); got != (dataset.Location{Adapter: "postgres"}) {
		t.Fatalf("a command without the profile step named a host: %+v", got)
	}
}

func TestRunnerPushesTheDbtRunsDatasets(t *testing.T) {
	dir := dbtTarget(t, time.Now().Add(time.Hour), nil)
	client := &fakeClient{spec: &agentv1.TaskSpec{Operator: "bash", Entrypoint: dbtArgv}}
	r := newRunner(client, &fakeCmd{}, &recordingSink{})
	r.Env = append(r.Env, "DBT_TARGET_PATH="+dir, "AIRFLOW_CONN_WH=postgres://u:p@warehouse:5432/leoflow_dbt")

	if err := r.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	var found *agentv1.PushXComRequest
	for _, p := range client.pushed {
		if p.GetKey() == dataset.XComKey {
			found = p
		}
	}
	if found == nil {
		t.Fatalf("no %q XCom pushed; pushed %v", dataset.XComKey, client.pushed)
	}
	var rep dataset.Report
	if err := json.Unmarshal(found.GetValue(), &rep); err != nil {
		t.Fatal(err)
	}
	if rep.Location.Host != "warehouse" || len(rep.Outputs) != 3 || len(rep.Inputs) != 1 {
		t.Fatalf("pushed report = %+v", rep)
	}
}

func TestRunnerPushesNoDatasetsForAFailedTask(t *testing.T) {
	dir := dbtTarget(t, time.Now().Add(time.Hour), nil)
	client := &fakeClient{spec: &agentv1.TaskSpec{Operator: "bash", Entrypoint: dbtArgv}}
	r := newRunner(client, &fakeCmd{exitCode: 1}, &recordingSink{})
	r.Env = append(r.Env, "DBT_TARGET_PATH="+dir)

	_ = r.Run(context.Background()) //nolint:errcheck // the task fails on purpose
	for _, p := range client.pushed {
		if p.GetKey() == dataset.XComKey {
			t.Fatal("a failed task pushed datasets")
		}
	}
}
