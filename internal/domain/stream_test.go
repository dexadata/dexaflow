package domain

import (
	"encoding/json"
	"strings"
	"testing"
)

// streamTask is a valid data task of the stream "orders" (ADR 0126 item 2,
// ADR 0127 item 1) that declares both of its connections.
func streamTask() TaskSpec {
	return TaskSpec{
		TaskID:      "orders.data",
		TaskGroup:   "orders",
		Type:        TaskTypeStream,
		Connections: []string{"pg_main", "lake"},
		Stream: &StreamSpec{
			Name:   "orders",
			Role:   StreamRoleData,
			Source: StreamSource{ConnID: "pg_main", Table: "public.orders"},
			Sink:   StreamSink{ConnID: "lake", Path: "raw/orders", Format: StreamFormatParquet},
		},
	}
}

func streamDAG(tasks ...TaskSpec) *DAGSpec {
	return &DAGSpec{
		SchemaVersion: "1.0", DagID: "etl", DagVersion: "v1", Image: "img:v1",
		TaskGroups: []TaskGroupSpec{{GroupID: "orders"}},
		Tasks:      tasks,
	}
}

// A stream task with its spec passes the full validation, schema included,
// in each role and each load mode.
func TestStreamTaskIsAccepted(t *testing.T) {
	lag := 300
	cases := map[string]func(*StreamSpec){
		"data role":          func(*StreamSpec) {},
		"plan role":          func(s *StreamSpec) { s.Role = StreamRolePlan },
		"commit role":        func(s *StreamSpec) { s.Role = StreamRoleCommit },
		"query source":       func(s *StreamSpec) { s.Source = StreamSource{ConnID: "pg_main", Query: "select * from orders"} },
		"transform":          func(s *StreamSpec) { s.Transform = &StreamTransform{SQL: "select id from input"} },
		"explicit replace":   func(s *StreamSpec) { s.Mode = StreamModeReplace },
		"append with cursor": func(s *StreamSpec) { s.Mode, s.CursorColumn, s.SafetyLagSeconds = StreamModeAppend, "updated_at", &lag },
		"merge with key":     func(s *StreamSpec) { s.Mode, s.Key, s.CursorColumn = StreamModeMerge, []string{"id"}, "updated_at" },
		"empty format":       func(s *StreamSpec) { s.Sink.Format = "" },
		"add columns":        func(s *StreamSpec) { s.OnSchemaChange = StreamSchemaAddColumns },
		"ignore new":         func(s *StreamSpec) { s.OnSchemaChange = StreamSchemaIgnoreNew },
		"fail on change":     func(s *StreamSpec) { s.OnSchemaChange = StreamSchemaFail },
		"zero safety lag": func(s *StreamSpec) {
			zero := 0
			s.Mode, s.CursorColumn, s.SafetyLagSeconds = StreamModeAppend, "id", &zero
		},
		"same connection":   func(s *StreamSpec) { s.Sink.ConnID = "pg_main" },
		"unqualified table": func(s *StreamSpec) { s.Source.Table = "orders" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			task := streamTask()
			mutate(task.Stream)
			if err := streamDAG(task).Validate(); err != nil {
				t.Fatalf("Validate() = %v, want nil", err)
			}
		})
	}
}

// A stream task inherits the DAG's declared connections when it declares
// none of its own (ADR 0045, ADR 0055).
func TestStreamTaskInheritsDAGConnections(t *testing.T) {
	task := streamTask()
	task.Connections = nil
	spec := streamDAG(task)
	spec.Connections = []string{"pg_main", "lake"}
	if err := spec.Validate(); err != nil {
		t.Fatalf("Validate() = %v, want nil", err)
	}
}

// Every shape the ADRs refuse is refused with an error that names the task
// and the field.
func TestStreamTaskRefusals(t *testing.T) {
	neg, tooLong := -1, MaxStreamSafetyLagSeconds+1
	cases := map[string]struct {
		mutate func(*TaskSpec)
		want   string
	}{
		"no stream spec":          {func(t *TaskSpec) { t.Stream = nil }, "has no stream"},
		"stream on another type":  {func(t *TaskSpec) { t.Type = TaskTypeBash; t.Entrypoint = "echo" }, "only a stream task"},
		"no name":                 {func(t *TaskSpec) { t.Stream.Name = "" }, "name"},
		"unknown role":            {func(t *TaskSpec) { t.Stream.Role = "load" }, "role"},
		"no role":                 {func(t *TaskSpec) { t.Stream.Role = "" }, "role"},
		"no source connection":    {func(t *TaskSpec) { t.Stream.Source.ConnID = "" }, "source.conn_id"},
		"neither table nor query": {func(t *TaskSpec) { t.Stream.Source.Table = "" }, "exactly one of table or query"},
		"both table and query":    {func(t *TaskSpec) { t.Stream.Source.Query = "select 1" }, "exactly one of table or query"},
		"no sink connection":      {func(t *TaskSpec) { t.Stream.Sink.ConnID = "" }, "sink.conn_id"},
		"no sink path":            {func(t *TaskSpec) { t.Stream.Sink.Path = "" }, "sink.path"},
		"unknown format":          {func(t *TaskSpec) { t.Stream.Sink.Format = "csv" }, "sink.format"},
		"unknown mode":            {func(t *TaskSpec) { t.Stream.Mode = "upsert" }, "mode"},
		"merge without key":       {func(t *TaskSpec) { t.Stream.Mode = StreamModeMerge }, "key"},
		"key without merge":       {func(t *TaskSpec) { t.Stream.Key = []string{"id"} }, "key"},
		"empty key column":        {func(t *TaskSpec) { t.Stream.Mode, t.Stream.Key = StreamModeMerge, []string{""} }, "key"},
		"cursor on a replace":     {func(t *TaskSpec) { t.Stream.CursorColumn = "updated_at" }, "cursor_column"},
		"lag without cursor":      {func(t *TaskSpec) { t.Stream.Mode, t.Stream.SafetyLagSeconds = StreamModeAppend, &neg }, "safety_lag_seconds"},
		"negative lag": {func(t *TaskSpec) {
			t.Stream.Mode, t.Stream.CursorColumn, t.Stream.SafetyLagSeconds = StreamModeAppend, "id", &neg
		}, "safety_lag_seconds"},
		"lag over ten years": {func(t *TaskSpec) {
			t.Stream.Mode, t.Stream.CursorColumn, t.Stream.SafetyLagSeconds = StreamModeAppend, "id", &tooLong
		}, "safety_lag_seconds"},
		"unknown schema change":      {func(t *TaskSpec) { t.Stream.OnSchemaChange = "drop_columns" }, "on_schema_change"},
		"empty transform":            {func(t *TaskSpec) { t.Stream.Transform = &StreamTransform{} }, "transform.sql"},
		"undeclared source":          {func(t *TaskSpec) { t.Connections = []string{"lake"} }, `"pg_main"`},
		"undeclared sink":            {func(t *TaskSpec) { t.Connections = []string{"pg_main"} }, `"lake"`},
		"no declared connections":    {func(t *TaskSpec) { t.Connections = nil }, "declare"},
		"source declared, sink typo": {func(t *TaskSpec) { t.Stream.Sink.ConnID = "Lake" }, `"Lake"`},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			task := streamTask()
			tc.mutate(&task)
			err := streamDAG(task).Validate()
			if err == nil {
				t.Fatalf("Validate() = nil, want a refusal naming %q", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("Validate() = %v, want it to name %q", err, tc.want)
			}
			if !strings.Contains(err.Error(), "orders.data") {
				t.Errorf("Validate() = %v, want it to name the task", err)
			}
		})
	}
}

// The schema refuses a stream property it does not know, as dag.json is
// closed (additionalProperties: false), and a stream task without its spec.
func TestStreamSchemaIsClosed(t *testing.T) {
	s, err := schemas()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(streamDAG(streamTask()))
	if err != nil {
		t.Fatal(err)
	}
	if err := validateAgainst(s.dag, json.RawMessage(raw)); err != nil {
		t.Fatalf("schema refused a valid stream task: %v", err)
	}
	for name, edit := range map[string]func(map[string]any){
		"unknown stream property": func(task map[string]any) { task["stream"].(map[string]any)["threads"] = 4 },
		"unknown source property": func(task map[string]any) {
			task["stream"].(map[string]any)["source"].(map[string]any)["password"] = "x"
		},
		"no stream spec": func(task map[string]any) { delete(task, "stream") },
	} {
		var doc map[string]any
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatal(err)
		}
		edit(doc["tasks"].([]any)[0].(map[string]any))
		if err := validateAgainst(s.dag, doc); err == nil {
			t.Errorf("%s: schema accepted it", name)
		}
	}
}

// HasEngineTasks reports whether any task runs on the engine runtime (ADR
// 0126 item 10), which the experimental switch gates.
func TestHasEngineTasks(t *testing.T) {
	if streamDAG(TaskSpec{TaskID: "a", Type: TaskTypeBash, Entrypoint: "echo"}).HasEngineTasks() {
		t.Error("a bash only DAG reported engine tasks")
	}
	if !streamDAG(TaskSpec{TaskID: "a", Type: TaskTypeBash, Entrypoint: "echo"}, streamTask()).HasEngineTasks() {
		t.Error("a DAG with a stream task reported none")
	}
}

// CheckEngineTasks refuses a DAG with engine tasks while the operator has
// not enabled them, and names the setting that does.
func TestCheckEngineTasks(t *testing.T) {
	spec := streamDAG(streamTask())
	err := CheckEngineTasks(false, spec)
	if err == nil || !strings.Contains(err.Error(), "experimental.engine") || !strings.Contains(err.Error(), "orders.data") {
		t.Fatalf("CheckEngineTasks(off) = %v, want a refusal naming the task and experimental.engine", err)
	}
	if err := CheckEngineTasks(true, spec); err != nil {
		t.Errorf("CheckEngineTasks(on) = %v, want nil", err)
	}
	if err := CheckEngineTasks(false, streamDAG(TaskSpec{TaskID: "a", Type: TaskTypeBash, Entrypoint: "echo"})); err != nil {
		t.Errorf("CheckEngineTasks(off) on a DAG without engine tasks = %v, want nil", err)
	}
}

// The UI shows a stream task's operator as the task kind, with no Airflow
// module behind it.
func TestStreamTaskOperatorName(t *testing.T) {
	module, class := streamTask().AirflowClass()
	if module != "" || class != "stream" {
		t.Errorf("AirflowClass() = %q, %q, want \"\", \"stream\"", module, class)
	}
}
