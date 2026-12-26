package cli

import (
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/dexadata/dexaflow/internal/domain"
)

const streamsYAML = `dag_id: lake_load
dag:
  schedule: "@hourly"
  start_date: 2026-01-01
  catchup: false
streams:
  orders:
    source:
      connection: pg
      table: public.orders
    sink:
      connection: lake
      path: orders/
  customers:
    source:
      connection: pg
      query: select id, name from customers
    transform:
      sql_file: sql/customers.sql
    sink:
      connection: lake
      path: customers/
    mode: append
    cursor_column: updated_at
tasks:
  orders.data:
    retries: 4
`

// noPython is a parser that leaves a marker when anything runs it, and a
// PATH with no interpreter: a test that sets it proves no Python ran.
func noPython(t *testing.T) (marker string) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("shell stubs are POSIX-only")
	}
	bin := t.TempDir()
	marker = filepath.Join(bin, "parser-ran")
	parser := filepath.Join(bin, "parser.sh")
	writeExecutable(t, parser, "#!/bin/sh\ntouch "+marker+"\nexit 3\n")
	t.Setenv("LEOFLOW_PARSER_CMD", parser)
	t.Setenv("DEXAFLOW_PARSER_CMD", parser)
	t.Setenv("PATH", filepath.Join(bin, "empty"))
	return marker
}

func streamsProject(t *testing.T, name, yaml string) string {
	t.Helper()
	dir := t.TempDir()
	writeProjectFile(t, dir, name, yaml)
	writeProjectFile(t, dir, "sql/customers.sql", "select id, name from input\n")
	writeProjectFile(t, dir, "streams/orders.sql", "select * from input where id > 0\n")
	return dir
}

func readStreamSpec(t *testing.T, path string) domain.DAGSpec {
	t.Helper()
	data, err := os.ReadFile(path) //nolint:gosec // a test file
	if err != nil {
		t.Fatal(err)
	}
	var spec domain.DAGSpec
	if err := json.Unmarshal(data, &spec); err != nil {
		t.Fatal(err)
	}
	return spec
}

// The acceptance of #2948: a streams-only project compiles with no Python
// on the machine, through the documented command.
func TestCompileStreamsOnlyWithNoPython(t *testing.T) {
	for _, name := range []string{"dexaflow.yaml", "leoflow.yaml"} {
		t.Run(name, func(t *testing.T) {
			isolateCLIEnv(t)
			marker := noPython(t)
			t.Setenv("DEXAFLOW_EXPERIMENTAL_ENGINE", "1")
			dir := streamsProject(t, name, streamsYAML)
			out := filepath.Join(dir, "dag.json")

			stdout, stderr, err := run(t, "compile", dir, "--image", "reg/lake:v1", "--dag-version", "v1")
			if err != nil {
				t.Fatalf("compile: %v\n%s\n%s", err, stdout, stderr)
			}
			if _, serr := os.Stat(marker); serr == nil {
				t.Fatal("a streams-only compile ran the Python parser")
			}
			spec := readStreamSpec(t, out)
			if err := spec.Validate(); err != nil {
				t.Fatalf("dag.json does not validate: %v", err)
			}
			var ids []string
			for _, task := range spec.Tasks {
				ids = append(ids, task.TaskID)
			}
			want := []string{"customers.plan", "customers.data", "customers.commit", "orders.plan", "orders.data", "orders.commit"}
			if !slices.Equal(ids, want) {
				t.Fatalf("tasks %v, want %v", ids, want)
			}
			if spec.Schedule == nil || *spec.Schedule != "@hourly" || spec.StartDate != "2026-01-01T00:00:00Z" || spec.MaxActiveRuns != 1 {
				t.Errorf("DAG fields: %v %q %d", spec.Schedule, spec.StartDate, spec.MaxActiveRuns)
			}
			if got := spec.Streams["customers"].Transform.SQL; got != "select id, name from input\n" {
				t.Errorf("sql_file not carried: %q", got)
			}
			if got := spec.Streams["orders"].Transform.SQL; got != "select * from input where id > 0\n" {
				t.Errorf("convention SQL not carried: %q", got)
			}
			if r := spec.Tasks[4].Retries; r == nil || *r != 4 {
				t.Errorf("tasks: override of orders.data not applied: %v", r)
			}
			src, _ := os.ReadFile(filepath.Join(dir, name)) //nolint:gosec // a test file
			if spec.Source != string(src) {
				t.Errorf("source = %q, want the project file", spec.Source)
			}
			if spec.Image != "reg/lake:v1" || spec.DagVersion != "v1" {
				t.Errorf("image %q version %q", spec.Image, spec.DagVersion)
			}
		})
	}
}

func TestCompileStreamsRefusals(t *testing.T) {
	cases := []struct {
		name   string
		engine string
		yaml   string
		dagPy  bool
		files  map[string]string
		want   string
	}{
		{name: "switch off", yaml: streamsYAML, want: "set DEXAFLOW_EXPERIMENTAL_ENGINE=1"},
		{name: "switch false", engine: "false", yaml: streamsYAML, want: "set DEXAFLOW_EXPERIMENTAL_ENGINE=1"},
		{name: "invalid stream names the field", engine: "1",
			yaml: "dag_id: d\nstreams:\n  orders:\n    source: {connection: pg}\n    sink: {connection: lake, path: o/}\n",
			want: "/streams/orders/source"},
		{name: "two SQL forms", engine: "1",
			yaml:  "dag_id: d\nstreams:\n  orders:\n    source: {connection: pg, table: t}\n    transform: {sql: select 1}\n    sink: {connection: lake, path: o/}\n",
			files: map[string]string{"streams/orders.sql": "select 2"},
			want:  "streams.orders.transform.sql and streams/orders.sql"},
		{name: "unknown key", engine: "1",
			yaml: "dag_id: d\nstreams:\n  orders:\n    source: {connection: pg, table: t}\n    sink: {connection: lake, path: o/}\n    parallel: 4\n",
			want: "parallel"},
		{name: "dag block next to a dbt block", engine: "1",
			yaml: "dag_id: d\ndag:\n  schedule: '@daily'\ndbt:\n  project: .\n",
			want: "declares them in dbt.schedule"},
		{name: "dag block next to a dag.py", engine: "1", dagPy: true,
			yaml: "dag_id: d\ndag:\n  schedule: '@daily'\n",
			want: "declares them in dag.py (DAG(schedule=...)), so remove the dag: block"},
		{name: "top level schedule stays refused", engine: "1",
			yaml: "dag_id: d\nschedule: '@daily'\nstreams:\n  orders:\n    source: {connection: pg, table: t}\n    sink: {connection: lake, path: o/}\n",
			want: "unknown key \"schedule\""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isolateCLIEnv(t)
			noPython(t)
			t.Setenv("DEXAFLOW_EXPERIMENTAL_ENGINE", tc.engine)
			t.Setenv("LEOFLOW_EXPERIMENTAL_ENGINE", "")
			dir := t.TempDir()
			writeProjectFile(t, dir, "dexaflow.yaml", tc.yaml)
			for rel, body := range tc.files {
				writeProjectFile(t, dir, rel, body)
			}
			if tc.dagPy {
				writeProjectFile(t, dir, "dag.py", "# a DAG\n")
			}
			_, stderr, err := run(t, "compile", dir, "--image", "reg/d:v1")
			if err == nil {
				t.Fatalf("compile accepted it\n%s", stderr)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not contain %q", err, tc.want)
			}
		})
	}
}

func TestExperimentalEngineOn(t *testing.T) {
	for _, tc := range []struct {
		dexa, leo string
		want      bool
	}{
		{"", "", false},
		{"1", "", true},
		{"true", "", true},
		{"0", "", false},
		{"yes", "", false},
		{"", "1", true},
		{"0", "1", false},
		{"1", "0", true},
	} {
		t.Setenv("DEXAFLOW_EXPERIMENTAL_ENGINE", tc.dexa)
		t.Setenv("LEOFLOW_EXPERIMENTAL_ENGINE", tc.leo)
		if got := experimentalEngineOn(); got != tc.want {
			t.Errorf("DEXAFLOW=%q LEOFLOW=%q: %v, want %v", tc.dexa, tc.leo, got, tc.want)
		}
	}
}

// A dag.py that places a stream gets the stream's tasks in the
// placeholder's place, wired to its neighbors.
func TestCompileMixedProjectExpandsStreams(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell stubs are POSIX-only")
	}
	isolateCLIEnv(t)
	t.Setenv("DEXAFLOW_EXPERIMENTAL_ENGINE", "1")
	dir := t.TempDir()
	writeProjectFile(t, dir, "dexaflow.yaml", "dag_id: mixed\nconnections: [pg]\nstreams:\n  orders:\n"+
		"    source: {connection: pg, table: t}\n    sink: {connection: lake, path: o/}\n")
	writeProjectFile(t, dir, "dag.py", "# places stream(\"orders\")\n")
	parser := filepath.Join(t.TempDir(), "parser.sh")
	writeExecutable(t, parser, "#!/usr/bin/env bash\n"+
		"out=\"\"; while [ $# -gt 0 ]; do case \"$1\" in --output) out=\"$2\"; shift 2;; *) shift;; esac; done\n"+
		"cat > \"$out\" <<'JSON'\n"+
		`{"schema_version":"1.0","dag_id":"mixed","dag_version":"v","image":"reg/m:v","connections":["pg"],"tasks":[`+
		`{"task_id":"extract","type":"bash","entrypoint":"true"},`+
		`{"task_id":"orders","type":"stream_group","depends_on":["extract"],"stream":{"name":"orders"},"on_failure_callback":true},`+
		`{"task_id":"notify","type":"bash","entrypoint":"true","depends_on":["orders"]}]}`+"\n"+
		"JSON\n")
	t.Setenv("LEOFLOW_PARSER_CMD", parser)
	t.Setenv("DEXAFLOW_PARSER_CMD", parser)

	stdout, stderr, err := run(t, "compile", dir, "--image", "reg/m:v", "--dag-version", "v")
	if err != nil {
		t.Fatalf("compile: %v\n%s\n%s", err, stdout, stderr)
	}
	spec := readStreamSpec(t, filepath.Join(dir, "dag.json"))
	ids := make([]string, 0, len(spec.Tasks))
	for _, task := range spec.Tasks {
		ids = append(ids, task.TaskID)
	}
	if strings.Join(ids, " ") != "extract orders.plan orders.data orders.commit notify" {
		t.Fatalf("tasks %v", ids)
	}
	if !slices.Equal(spec.Tasks[4].DependsOn, []string{"orders.commit"}) || !slices.Equal(spec.Tasks[1].DependsOn, []string{"extract"}) {
		t.Errorf("wiring: plan %v notify %v", spec.Tasks[1].DependsOn, spec.Tasks[4].DependsOn)
	}
	if !slices.Equal(spec.Connections, []string{"pg", "lake"}) {
		t.Errorf("connections %v", spec.Connections)
	}
	if spec.MaxActiveRuns != 1 {
		t.Errorf("max_active_runs %d: a DAG file that sets none and places a stream gets 1", spec.MaxActiveRuns)
	}
	if !strings.Contains(stderr, `warning: stream("orders") has a task on_failure_callback`) {
		t.Errorf("stderr does not warn about the callback a stream task cannot run:\n%s", stderr)
	}
}

func TestValidateStreamsOnlyWithNoPython(t *testing.T) {
	isolateCLIEnv(t)
	marker := noPython(t)
	t.Setenv("DEXAFLOW_EXPERIMENTAL_ENGINE", "1")
	dir := streamsProject(t, "dexaflow.yaml", streamsYAML)
	stdout, stderr, err := run(t, "validate", dir, "--parse")
	if err != nil {
		t.Fatalf("validate: %v\n%s\n%s", err, stdout, stderr)
	}
	if !strings.Contains(stdout, "is valid") {
		t.Errorf("stdout %q", stdout)
	}
	if _, serr := os.Stat(marker); serr == nil {
		t.Fatal("validate ran the parser")
	}
	writeProjectFile(t, dir, "sql/customers.sql", "  \n")
	if _, _, err := run(t, "validate", dir); err == nil || !strings.Contains(err.Error(), "sql/customers.sql is empty") {
		t.Fatalf("validate accepted an empty SQL file: %v", err)
	}
}

// A mixed project's stream SQL is checked by validate too, with no parser.
func TestValidateMixedProjectChecksStreamSQL(t *testing.T) {
	isolateCLIEnv(t)
	noPython(t)
	t.Setenv("DEXAFLOW_EXPERIMENTAL_ENGINE", "1")
	dir := t.TempDir()
	writeProjectFile(t, dir, "dexaflow.yaml", "dag_id: m\nstreams:\n  orders:\n"+
		"    source: {connection: pg, table: t}\n    transform: {sql_file: missing.sql}\n    sink: {connection: lake, path: o/}\n")
	writeProjectFile(t, dir, "dag.py", "x = 1\n")
	_, _, err := run(t, "validate", dir)
	if err == nil || !strings.Contains(err.Error(), "missing.sql") {
		t.Fatalf("want the missing sql_file named, got %v", err)
	}
}

// The deploy half of #2948: a streams-only project deploys with no Python
// on the machine. In source mode nothing is built, so nothing but the CLI
// runs; the registered version carries the streams' tasks.
func TestDeployStreamsOnlyWithNoPython(t *testing.T) {
	fake := newRecordingServer("")
	srv := httptest.NewServer(fake)
	defer srv.Close()
	isolateCLIEnv(t)
	t.Setenv("DEXAFLOW_EXPERIMENTAL_ENGINE", "1")
	root := t.TempDir()
	writeTree(t, filepath.Join(root, workspaceFileName),
		"targets:\n  dev:\n    server: "+srv.URL+"\n    source_mode_image: "+runtimeRef+"\ndefault_target: dev\n")
	project := filepath.Join(root, "dags", "lake_load")
	writeProjectFile(t, project, "dexaflow.yaml", streamsYAML)
	writeProjectFile(t, project, "sql/customers.sql", "select id, name from input\n")
	t.Chdir(root)
	marker := noPython(t)

	out, stderr, err := run(t, "deploy", "lake_load", "--token", "tok", "--yes", "--config", emptyConfig(t))
	if err != nil {
		t.Fatalf("deploy: %v\n%s\n%s", err, out, stderr)
	}
	if _, serr := os.Stat(marker); serr == nil {
		t.Fatal("the deploy ran the Python parser")
	}
	if len(fake.registered) != 1 {
		t.Fatalf("registered %d versions\n%s", len(fake.registered), out)
	}
	spec := fake.registered[0]
	if spec.Image != runtimeRef || len(spec.Tasks) != 6 || spec.Tasks[0].Type != domain.TaskTypeStream {
		t.Fatalf("registered image %q, %d tasks", spec.Image, len(spec.Tasks))
	}
}

// A stream with data_tasks compiles to that many data tasks through the
// documented command (the static fan out of ADR 0126 item 11). An override
// of <stream>.data reaches every one of them, so raising data_tasks never
// breaks a project that tuned its data task, and an override of one data
// task by its own id wins over it.
func TestCompileStreamFanOut(t *testing.T) {
	isolateCLIEnv(t)
	noPython(t)
	t.Setenv("DEXAFLOW_EXPERIMENTAL_ENGINE", "1")
	yaml := strings.Replace(streamsYAML, "      path: orders/\n", "      path: orders/\n    data_tasks: 3\n", 1)
	yaml += "  orders.data_1:\n    retries: 7\n"
	dir := streamsProject(t, "dexaflow.yaml", yaml)

	stdout, stderr, err := run(t, "compile", dir, "--image", "reg/lake:v1", "--dag-version", "v1")
	if err != nil {
		t.Fatalf("compile: %v\n%s\n%s", err, stdout, stderr)
	}
	spec := readStreamSpec(t, filepath.Join(dir, "dag.json"))
	if err := spec.Validate(); err != nil {
		t.Fatalf("dag.json does not validate: %v", err)
	}
	byID := map[string]domain.TaskSpec{}
	ids := make([]string, 0, len(spec.Tasks))
	for _, task := range spec.Tasks {
		byID[task.TaskID] = task
		ids = append(ids, task.TaskID)
	}
	want := []string{
		"customers.plan", "customers.data", "customers.commit",
		"orders.plan", "orders.data_0", "orders.data_1", "orders.data_2", "orders.commit",
	}
	if !slices.Equal(ids, want) {
		t.Fatalf("tasks %v, want %v", ids, want)
	}
	for id, retries := range map[string]int{"orders.data_0": 4, "orders.data_1": 7, "orders.data_2": 4} {
		if r := byID[id].Retries; r == nil || *r != retries {
			t.Errorf("%s retries %v, want %d", id, r, retries)
		}
	}
	if r := byID["orders.plan"].Retries; r != nil {
		t.Errorf("the data override reached the plan: %v", *r)
	}
	if byID["orders.commit"].TriggerRule != domain.TriggerRuleNoneFailedMinOneSuccess {
		t.Errorf("commit trigger rule %q", byID["orders.commit"].TriggerRule)
	}
	if spec.Streams["orders"].DataTasks != 3 || spec.Streams["customers"].DataTasks != 0 {
		t.Errorf("data_tasks %d %d", spec.Streams["orders"].DataTasks, spec.Streams["customers"].DataTasks)
	}

	// The shared key exists only for a stream with several data tasks: a
	// typo or a stream of one data task still fails the compile.
	bad := streamsProject(t, "dexaflow.yaml", streamsYAML+"  customers.data_0:\n    retries: 1\n")
	if _, _, err := run(t, "compile", bad, "--image", "reg/lake:v1", "--dag-version", "v1"); err == nil ||
		!strings.Contains(err.Error(), `unknown task_id "customers.data_0"`) {
		t.Errorf("override of a data task id the stream does not have: %v", err)
	}
}
