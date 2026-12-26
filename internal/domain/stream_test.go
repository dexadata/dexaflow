package domain

import (
	"encoding/json"
	"strings"
	"testing"
)

// ordersStream is a valid stream definition (ADR 0126 item 2).
func ordersStream() StreamSpec {
	return StreamSpec{
		Source: StreamSource{ConnID: "pg_main", Table: "public.orders"},
		Sink:   StreamSink{ConnID: "lake", Path: "raw/orders", Format: StreamFormatParquet},
	}
}

// streamTasks are the plan, data and commit tasks of the stream "orders"
// (ADR 0127 item 1), each declaring both connections.
func streamTasks() []TaskSpec {
	task := func(role StreamRole, deps ...string) TaskSpec {
		return TaskSpec{
			TaskID: "orders." + string(role), TaskGroup: "orders", Type: TaskTypeStream,
			DependsOn: deps, Connections: []string{"pg_main", "lake"},
			Stream: &TaskStream{Name: "orders", Role: role},
		}
	}
	return []TaskSpec{task(StreamRolePlan), task(StreamRoleData, "orders.plan"), task(StreamRoleCommit, "orders.data")}
}

func streamDAG(tasks ...TaskSpec) *DAGSpec {
	return &DAGSpec{
		SchemaVersion: "1.0", DagID: "etl", DagVersion: "v1", Image: "img:v1",
		TaskGroups: []TaskGroupSpec{{GroupID: "orders"}},
		Streams:    map[string]StreamSpec{"orders": ordersStream()},
		Tasks:      tasks,
	}
}

// A stream with its tasks passes the full validation, schema included, in
// each load mode and setting.
func TestStreamIsAccepted(t *testing.T) {
	lag := 300
	cases := map[string]func(*StreamSpec){
		"plain":              func(*StreamSpec) {},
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
			spec := streamDAG(streamTasks()...)
			stream := spec.Streams["orders"]
			mutate(&stream)
			spec.Streams["orders"] = stream
			if err := spec.Validate(); err != nil {
				t.Fatalf("Validate() = %v, want nil", err)
			}
		})
	}
}

// Several data tasks of one stream are allowed (ADR 0127 item 1, the static
// fan out of ADR 0126 item 11).
func TestStreamWithSeveralDataTasks(t *testing.T) {
	tasks := streamTasks()
	second := tasks[1]
	second.TaskID = "orders.data_2"
	tasks[2].DependsOn = []string{"orders.data", "orders.data_2"}
	if err := streamDAG(append(tasks, second)...).Validate(); err != nil {
		t.Fatalf("Validate() = %v, want nil", err)
	}
}

// A stream task inherits the DAG's declared connections when it declares
// none of its own (ADR 0045, ADR 0055).
func TestStreamTaskInheritsDAGConnections(t *testing.T) {
	tasks := streamTasks()
	for i := range tasks {
		tasks[i].Connections = nil
	}
	spec := streamDAG(tasks...)
	spec.Connections = []string{"pg_main", "lake"}
	if err := spec.Validate(); err != nil {
		t.Fatalf("Validate() = %v, want nil", err)
	}
}

// Every stream definition the ADRs refuse is refused with an error that
// names the stream and the field.
func TestStreamRefusals(t *testing.T) {
	neg, tooLong := -1, MaxStreamSafetyLagSeconds+1
	cases := map[string]struct {
		mutate func(*StreamSpec)
		want   string
	}{
		"no source connection":    {func(s *StreamSpec) { s.Source.ConnID = "" }, "source.conn_id"},
		"neither table nor query": {func(s *StreamSpec) { s.Source.Table = "" }, "exactly one of table or query"},
		"both table and query":    {func(s *StreamSpec) { s.Source.Query = "select 1" }, "exactly one of table or query"},
		"no sink connection":      {func(s *StreamSpec) { s.Sink.ConnID = "" }, "sink.conn_id"},
		"no sink path":            {func(s *StreamSpec) { s.Sink.Path = "" }, "sink.path"},
		"unknown format":          {func(s *StreamSpec) { s.Sink.Format = "csv" }, "sink.format"},
		"unknown mode":            {func(s *StreamSpec) { s.Mode = "upsert" }, "mode"},
		"merge without key":       {func(s *StreamSpec) { s.Mode = StreamModeMerge }, "key"},
		"key without merge":       {func(s *StreamSpec) { s.Key = []string{"id"} }, "key"},
		"empty key column":        {func(s *StreamSpec) { s.Mode, s.Key = StreamModeMerge, []string{""} }, "key"},
		"cursor on a replace":     {func(s *StreamSpec) { s.CursorColumn = "updated_at" }, "cursor_column"},
		"lag without cursor":      {func(s *StreamSpec) { s.Mode, s.SafetyLagSeconds = StreamModeAppend, &neg }, "safety_lag_seconds"},
		"negative lag": {func(s *StreamSpec) {
			s.Mode, s.CursorColumn, s.SafetyLagSeconds = StreamModeAppend, "id", &neg
		}, "safety_lag_seconds"},
		"lag over ten years": {func(s *StreamSpec) {
			s.Mode, s.CursorColumn, s.SafetyLagSeconds = StreamModeAppend, "id", &tooLong
		}, "safety_lag_seconds"},
		"unknown schema change": {func(s *StreamSpec) { s.OnSchemaChange = "drop_columns" }, "on_schema_change"},
		"empty transform":       {func(s *StreamSpec) { s.Transform = &StreamTransform{} }, "transform.sql"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			spec := streamDAG(streamTasks()...)
			stream := spec.Streams["orders"]
			tc.mutate(&stream)
			spec.Streams["orders"] = stream
			err := spec.Validate()
			if err == nil {
				t.Fatalf("Validate() = nil, want a refusal naming %q", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), `stream "orders"`) {
				t.Errorf("Validate() = %v, want it to name the stream and %q", err, tc.want)
			}
		})
	}
}

// The tasks of a stream must match its definition and its roles: one plan,
// one or more data, one commit (ADR 0127 item 1), and connections the task
// declares (ADR 0129 item 5).
func TestStreamTaskRefusals(t *testing.T) {
	cases := map[string]struct {
		mutate func(*DAGSpec)
		want   string
	}{
		"no task stream":          {func(d *DAGSpec) { d.Tasks[1].Stream = nil }, "has no stream"},
		"stream on another type":  {func(d *DAGSpec) { d.Tasks[1].Type, d.Tasks[1].Entrypoint = TaskTypeBash, "echo" }, "only a stream task"},
		"unknown stream":          {func(d *DAGSpec) { d.Tasks[1].Stream.Name = "invoices" }, `"invoices"`},
		"unknown role":            {func(d *DAGSpec) { d.Tasks[1].Stream.Role = "load" }, "role"},
		"no role":                 {func(d *DAGSpec) { d.Tasks[1].Stream.Role = "" }, "role"},
		"two plans":               {func(d *DAGSpec) { d.Tasks[1].Stream.Role = StreamRolePlan }, "plan"},
		"no commit":               {func(d *DAGSpec) { d.Tasks = d.Tasks[:2] }, "commit"},
		"no data":                 {func(d *DAGSpec) { d.Tasks = []TaskSpec{d.Tasks[0], d.Tasks[2]} }, "it has 1, 0 and 1"},
		"stream without tasks":    {func(d *DAGSpec) { d.Streams["invoices"] = ordersStream() }, `"invoices"`},
		"undeclared source":       {func(d *DAGSpec) { d.Tasks[1].Connections = []string{"lake"} }, `"pg_main"`},
		"undeclared sink":         {func(d *DAGSpec) { d.Tasks[1].Connections = []string{"pg_main"} }, `"lake"`},
		"no declared connections": {func(d *DAGSpec) { d.Tasks[1].Connections = nil }, "declare"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			spec := streamDAG(streamTasks()...)
			tc.mutate(spec)
			err := spec.Validate()
			if err == nil {
				t.Fatalf("Validate() = nil, want a refusal naming %q", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("Validate() = %v, want it to name %q", err, tc.want)
			}
		})
	}
}

// TaskStreamJSON is what the agent hands the engine: the stream's
// definition with the task's name and role, one object (ADR 0126 item 3).
func TestTaskStreamJSON(t *testing.T) {
	spec := streamDAG(streamTasks()...)
	raw, err := spec.TaskStreamJSON(spec.Tasks[1])
	if err != nil {
		t.Fatal(err)
	}
	const want = `{"name":"orders","role":"data","source":{"conn_id":"pg_main","table":"public.orders"},` +
		`"sink":{"conn_id":"lake","path":"raw/orders","format":"parquet"}}`
	if string(raw) != want {
		t.Errorf("TaskStreamJSON = %s, want %s", raw, want)
	}
	if raw, err := spec.TaskStreamJSON(TaskSpec{TaskID: "a", Type: TaskTypeBash}); err != nil || raw != nil {
		t.Errorf("TaskStreamJSON of a bash task = %s, %v; want nil, nil", raw, err)
	}
	task := spec.Tasks[1]
	task.Stream = &TaskStream{Name: "invoices", Role: StreamRoleData}
	if _, err := spec.TaskStreamJSON(task); err == nil || !strings.Contains(err.Error(), `"invoices"`) {
		t.Errorf("TaskStreamJSON of an unknown stream = %v, want an error naming it", err)
	}
}

// The schema refuses a stream property it does not know, as dag.json is
// closed (additionalProperties: false), and a stream task without its spec.
func TestStreamSchemaIsClosed(t *testing.T) {
	s, err := schemas()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(streamDAG(streamTasks()...))
	if err != nil {
		t.Fatal(err)
	}
	if err := validateAgainst(s.dag, json.RawMessage(raw)); err != nil {
		t.Fatalf("schema refused a valid stream task: %v", err)
	}
	for name, edit := range map[string]func(map[string]any){
		"unknown task stream property": func(doc map[string]any) {
			doc["tasks"].([]any)[0].(map[string]any)["stream"].(map[string]any)["threads"] = 4
		},
		"no task stream": func(doc map[string]any) { delete(doc["tasks"].([]any)[0].(map[string]any), "stream") },
		"unknown stream property": func(doc map[string]any) {
			doc["streams"].(map[string]any)["orders"].(map[string]any)["threads"] = 4
		},
		"unknown source property": func(doc map[string]any) {
			doc["streams"].(map[string]any)["orders"].(map[string]any)["source"].(map[string]any)["password"] = "x"
		},
		"bad stream name": func(doc map[string]any) {
			doc["streams"].(map[string]any)["no spaces"] = doc["streams"].(map[string]any)["orders"]
		},
	} {
		var doc map[string]any
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatal(err)
		}
		edit(doc)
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
	if !streamDAG(append(streamTasks(), TaskSpec{TaskID: "a", Type: TaskTypeBash, Entrypoint: "echo"})...).HasEngineTasks() {
		t.Error("a DAG with a stream task reported none")
	}
}

// CheckEngineTasks refuses a DAG with engine tasks while the operator has
// not enabled them, and names the setting that does.
func TestCheckEngineTasks(t *testing.T) {
	spec := streamDAG(streamTasks()...)
	err := CheckEngineTasks(false, spec)
	if err == nil || !strings.Contains(err.Error(), "experimental.engine") || !strings.Contains(err.Error(), "orders.plan") {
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
	module, class := streamTasks()[1].AirflowClass()
	if module != "" || class != "stream" {
		t.Errorf("AirflowClass() = %q, %q, want \"\", \"stream\"", module, class)
	}
}
