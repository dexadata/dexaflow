package domain

import (
	"encoding/json"
	"fmt"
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
		"unknown as text":    func(s *StreamSpec) { s.UnknownTypes = StreamUnknownTypesText },
		"unknown fails":      func(s *StreamSpec) { s.UnknownTypes = StreamUnknownTypesFail },
		"rescue bad values":  func(s *StreamSpec) { s.OnBadValue = StreamOnBadValueRescue },
		"fail on bad values": func(s *StreamSpec) { s.OnBadValue = StreamOnBadValueFail },
		"zero safety lag": func(s *StreamSpec) {
			zero := 0
			s.Mode, s.CursorColumn, s.SafetyLagSeconds = StreamModeAppend, "id", &zero
		},
		"same connection": func(s *StreamSpec) { s.Sink.ConnID = "pg_main" },
		"catalog": func(s *StreamSpec) {
			s.Sink.Catalog = &StreamCatalog{ConnID: "lake", Namespace: []string{"sales", "raw"}, Table: "orders"}
		},
		"unqualified table": func(s *StreamSpec) { s.Source.Table = "orders" },
		"bigquery table":    func(s *StreamSpec) { s.Sink.Format, s.Sink.Table = StreamFormatBigQuery, "lake.orders" },
		"bigquery with project": func(s *StreamSpec) {
			s.Sink.Format, s.Sink.Table = StreamFormatBigQuery, "acme-data.lake.orders"
		},
		"bigquery layout": func(s *StreamSpec) {
			s.Sink.Format, s.Sink.Table = StreamFormatBigQuery, "lake.orders"
			s.Sink.PartitionBy = &StreamPartitionBy{Field: "at", Granularity: "month"}
			s.Sink.ClusterBy = []string{"a", "b", "c", "d"}
		},
		"bigquery partition by day": func(s *StreamSpec) {
			s.Sink.Format, s.Sink.Table = StreamFormatBigQuery, "lake.orders"
			s.Sink.PartitionBy = &StreamPartitionBy{Field: "at"}
		},
		"postgres table": func(s *StreamSpec) {
			s.Sink.Format, s.Sink.Path, s.Sink.Table = StreamFormatPostgres, "", "analytics.orders"
		},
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

// fanOut is the stream "orders" with n data tasks, the static fan out of
// ADR 0126 item 11: data task i is orders.data_<i> with index i, and the
// commit waits for every one of them.
func fanOut(n int) *DAGSpec {
	base := streamTasks()
	tasks := make([]TaskSpec, 0, n+2)
	tasks = append(tasks, base[0])
	commit := base[2]
	commit.DependsOn = nil
	for i := range n {
		data := base[1]
		data.TaskID = fmt.Sprintf("orders.data_%d", i)
		data.Stream = &TaskStream{Name: "orders", Role: StreamRoleData, Index: i}
		tasks = append(tasks, data)
		commit.DependsOn = append(commit.DependsOn, data.TaskID)
	}
	commit.TriggerRule = TriggerRuleNoneFailedMinOneSuccess
	spec := streamDAG(append(tasks, commit)...)
	stream := spec.Streams["orders"]
	stream.DataTasks = n
	spec.Streams["orders"] = stream
	return spec
}

// A stream may declare several data tasks, each with its own index (ADR
// 0127 item 1, the static fan out of ADR 0126 item 11), up to
// MaxStreamDataTasks.
func TestStreamWithSeveralDataTasks(t *testing.T) {
	for _, n := range []int{2, 3, MaxStreamDataTasks} {
		if err := fanOut(n).Validate(); err != nil {
			t.Fatalf("%d data tasks: Validate() = %v, want nil", n, err)
		}
	}
	one := streamDAG(streamTasks()...)
	stream := one.Streams["orders"]
	stream.DataTasks = 1
	one.Streams["orders"] = stream
	if err := one.Validate(); err != nil {
		t.Fatalf("data_tasks 1 with one data task: Validate() = %v, want nil", err)
	}
}

// The data tasks of a stream are exactly the indexes 0 to data_tasks - 1,
// each once, since the plan assigns splits by index and the commit expects a
// marker from every index that got work (ADR 0127 item 4).
func TestStreamFanOutRefusals(t *testing.T) {
	cases := map[string]struct {
		mutate func(*DAGSpec)
		want   string
	}{
		"fewer data tasks than declared": {func(d *DAGSpec) {
			d.Tasks = append(d.Tasks[:2], d.Tasks[3:]...)
		}, "declares 3 data tasks and has 2"},
		"more data tasks than declared": {func(d *DAGSpec) {
			s := d.Streams["orders"]
			s.DataTasks = 2
			d.Streams["orders"] = s
		}, "declares 2 data tasks and has 3"},
		"two data tasks with no data_tasks": {func(d *DAGSpec) {
			s := d.Streams["orders"]
			s.DataTasks = 0
			d.Streams["orders"] = s
		}, "declares 1 data tasks and has 3"},
		"index repeated": {func(d *DAGSpec) { d.Tasks[2].Stream.Index = 0 }, "index 0 twice"},
		"index out of range": {func(d *DAGSpec) {
			d.Tasks[3].Stream.Index = 3
		}, "index 3, outside 0 to 2"},
		"negative index": {func(d *DAGSpec) { d.Tasks[1].Stream.Index = -1 }, "index -1"},
		"index on the plan": {func(d *DAGSpec) {
			d.Tasks[0].Stream.Index = 1
		}, "only a data task has an index"},
		"index on the commit": {func(d *DAGSpec) {
			d.Tasks[len(d.Tasks)-1].Stream.Index = 2
		}, "only a data task has an index"},
		"commit skipped with a data task": {func(d *DAGSpec) {
			d.Tasks[len(d.Tasks)-1].TriggerRule = TriggerRuleAllSuccess
		}, "none_failed_min_one_success"},
		"commit after a failure": {func(d *DAGSpec) {
			d.Tasks[len(d.Tasks)-1].TriggerRule = TriggerRuleAllDone
		}, "none_failed_min_one_success"},
		"commit not waiting for a data task": {func(d *DAGSpec) {
			c := &d.Tasks[len(d.Tasks)-1]
			c.DependsOn = c.DependsOn[:2]
		}, `waits for every data task; it does not wait for "orders.data_2"`},
		"commit with another upstream": {func(d *DAGSpec) {
			c := &d.Tasks[len(d.Tasks)-1]
			c.DependsOn = append(c.DependsOn, "audit")
			d.Tasks = append(d.Tasks, TaskSpec{TaskID: "audit", Type: TaskTypeBash, Entrypoint: "true"})
		}, `commit "orders.commit" must wait for its data tasks only; it also waits for "audit"`},
		"data task with another upstream": {func(d *DAGSpec) {
			d.Tasks[1].DependsOn = append(d.Tasks[1].DependsOn, "audit")
			d.Tasks = append(d.Tasks, TaskSpec{TaskID: "audit", Type: TaskTypeBash, Entrypoint: "true"})
		}, `data task "orders.data_0" must wait for the plan "orders.plan" only`},
		"data task with its own trigger rule": {func(d *DAGSpec) {
			d.Tasks[2].TriggerRule = TriggerRuleAllDone
		}, `data task "orders.data_1" has trigger rule "all_done"`},
		"data task not after the plan": {func(d *DAGSpec) {
			d.Tasks[2].DependsOn = nil
		}, `data task "orders.data_1" must wait for the plan "orders.plan"`},
		"negative data_tasks": {func(d *DAGSpec) {
			s := d.Streams["orders"]
			s.DataTasks = -1
			d.Streams["orders"] = s
		}, "data_tasks"},
		"data_tasks over the bound": {func(d *DAGSpec) {
			s := d.Streams["orders"]
			s.DataTasks = MaxStreamDataTasks + 1
			d.Streams["orders"] = s
		}, "data_tasks"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			spec := fanOut(3)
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

// The engine gets the data task's index and the stream's data task count
// in the same object, so a data task knows its share of the plan.
func TestTaskStreamJSONCarriesTheFanOut(t *testing.T) {
	spec := fanOut(3)
	raw, err := spec.TaskStreamJSON(spec.Tasks[3])
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]any
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	if got["index"] != 2.0 || got["data_tasks"] != 3.0 || got["role"] != "data" {
		t.Errorf("TaskStreamJSON = %s, want index 2 and data_tasks 3", raw)
	}
	raw, _ = spec.TaskStreamJSON(spec.Tasks[0])
	if strings.Contains(string(raw), `"index"`) || !strings.Contains(string(raw), `"data_tasks":3`) {
		t.Errorf("plan TaskStreamJSON = %s, want data_tasks and no index", raw)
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
		"bigquery without table":  {func(s *StreamSpec) { s.Sink.Format = StreamFormatBigQuery }, "sink.table"},
		"table on parquet":        {func(s *StreamSpec) { s.Sink.Table = "lake.orders" }, "sink.table"},
		"cluster on parquet":      {func(s *StreamSpec) { s.Sink.ClusterBy = []string{"id"} }, "only for format bigquery"},
		"partition on parquet": {func(s *StreamSpec) {
			s.Sink.PartitionBy = &StreamPartitionBy{Field: "at"}
		}, "only for format bigquery"},
		"partition without field": {func(s *StreamSpec) {
			s.Sink.Format, s.Sink.Table = StreamFormatBigQuery, "lake.orders"
			s.Sink.PartitionBy = &StreamPartitionBy{}
		}, "partition_by.field is empty"},
		"partition by week": {func(s *StreamSpec) {
			s.Sink.Format, s.Sink.Table = StreamFormatBigQuery, "lake.orders"
			s.Sink.PartitionBy = &StreamPartitionBy{Field: "at", Granularity: "week"}
		}, "not hour, day, month or year"},
		"five cluster columns": {func(s *StreamSpec) {
			s.Sink.Format, s.Sink.Table = StreamFormatBigQuery, "lake.orders"
			s.Sink.ClusterBy = []string{"a", "b", "c", "d", "e"}
		}, "at most 4"},
		"empty cluster column": {func(s *StreamSpec) {
			s.Sink.Format, s.Sink.Table = StreamFormatBigQuery, "lake.orders"
			s.Sink.ClusterBy = []string{""}
		}, "empty column"},
		"cluster column twice": {func(s *StreamSpec) {
			s.Sink.Format, s.Sink.Table = StreamFormatBigQuery, "lake.orders"
			s.Sink.ClusterBy = []string{"a", "a"}
		}, "twice"},
		"table without dataset": {func(s *StreamSpec) {
			s.Sink.Format, s.Sink.Table = StreamFormatBigQuery, "orders"
		}, "sink.table"},
		"table with four parts": {func(s *StreamSpec) {
			s.Sink.Format, s.Sink.Table = StreamFormatBigQuery, "a.b.c.d"
		}, "sink.table"},
		"table with an empty part": {func(s *StreamSpec) {
			s.Sink.Format, s.Sink.Table = StreamFormatBigQuery, "lake..orders"
		}, "sink.table"},
		"postgres without table": {func(s *StreamSpec) {
			s.Sink.Format, s.Sink.Path = StreamFormatPostgres, ""
		}, "sink.table"},
		"postgres table without schema": {func(s *StreamSpec) {
			s.Sink.Format, s.Sink.Path, s.Sink.Table = StreamFormatPostgres, "", "orders"
		}, "schema.table"},
		"postgres table with three parts": {func(s *StreamSpec) {
			s.Sink.Format, s.Sink.Path, s.Sink.Table = StreamFormatPostgres, "", "db.public.orders"
		}, "schema.table"},
		"postgres with a path": {func(s *StreamSpec) {
			s.Sink.Format, s.Sink.Table = StreamFormatPostgres, "public.orders"
		}, "sink.path"},
		"partition on postgres": {func(s *StreamSpec) {
			s.Sink.Format, s.Sink.Path, s.Sink.Table = StreamFormatPostgres, "", "public.orders"
			s.Sink.PartitionBy = &StreamPartitionBy{Field: "at"}
		}, "only for format bigquery"},
		"unknown mode":        {func(s *StreamSpec) { s.Mode = "upsert" }, "mode"},
		"merge without key":   {func(s *StreamSpec) { s.Mode = StreamModeMerge }, "key"},
		"key without merge":   {func(s *StreamSpec) { s.Key = []string{"id"} }, "key"},
		"empty key column":    {func(s *StreamSpec) { s.Mode, s.Key = StreamModeMerge, []string{""} }, "key"},
		"cursor on a replace": {func(s *StreamSpec) { s.CursorColumn = "updated_at" }, "cursor_column"},
		"lag without cursor":  {func(s *StreamSpec) { s.Mode, s.SafetyLagSeconds = StreamModeAppend, &neg }, "safety_lag_seconds"},
		"negative lag": {func(s *StreamSpec) {
			s.Mode, s.CursorColumn, s.SafetyLagSeconds = StreamModeAppend, "id", &neg
		}, "safety_lag_seconds"},
		"lag over ten years": {func(s *StreamSpec) {
			s.Mode, s.CursorColumn, s.SafetyLagSeconds = StreamModeAppend, "id", &tooLong
		}, "safety_lag_seconds"},
		"unknown schema change": {func(s *StreamSpec) { s.OnSchemaChange = "drop_columns" }, "on_schema_change"},
		"unknown type policy":   {func(s *StreamSpec) { s.UnknownTypes = "skip" }, "unknown_types"},
		"bad value policy":      {func(s *StreamSpec) { s.OnBadValue = "drop" }, "on_bad_value"},
		"empty transform":       {func(s *StreamSpec) { s.Transform = &StreamTransform{} }, "transform.sql"},
		"catalog without connection": {func(s *StreamSpec) {
			s.Sink.Catalog = &StreamCatalog{Namespace: []string{"sales"}, Table: "orders"}
		}, "conn_id"},
		"catalog without namespace": {func(s *StreamSpec) {
			s.Sink.Catalog = &StreamCatalog{ConnID: "lake", Table: "orders"}
		}, "namespace"},
		"catalog with an empty level": {func(s *StreamSpec) {
			s.Sink.Catalog = &StreamCatalog{ConnID: "lake", Namespace: []string{"sales", ""}, Table: "orders"}
		}, "namespace"},
		"catalog without table": {func(s *StreamSpec) {
			s.Sink.Catalog = &StreamCatalog{ConnID: "lake", Namespace: []string{"sales"}}
		}, "table"},
		"catalog on a postgres sink": {func(s *StreamSpec) {
			s.Sink.Format, s.Sink.Path, s.Sink.Table = StreamFormatPostgres, "", "public.orders"
			s.Sink.Catalog = &StreamCatalog{ConnID: "lake", Namespace: []string{"sales"}, Table: "orders"}
		}, "only for format parquet"},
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
		"no task stream":         {func(d *DAGSpec) { d.Tasks[1].Stream = nil }, "has no stream"},
		"stream on another type": {func(d *DAGSpec) { d.Tasks[1].Type, d.Tasks[1].Entrypoint = TaskTypeBash, "echo" }, "only a stream task"},
		"unknown stream":         {func(d *DAGSpec) { d.Tasks[1].Stream.Name = "invoices" }, `"invoices"`},
		"unknown role":           {func(d *DAGSpec) { d.Tasks[1].Stream.Role = "load" }, "role"},
		"no role":                {func(d *DAGSpec) { d.Tasks[1].Stream.Role = "" }, "role"},
		"two plans":              {func(d *DAGSpec) { d.Tasks[1].Stream.Role = StreamRolePlan }, "plan"},
		"no commit":              {func(d *DAGSpec) { d.Tasks = d.Tasks[:2] }, "commit"},
		"no data":                {func(d *DAGSpec) { d.Tasks = []TaskSpec{d.Tasks[0], d.Tasks[2]} }, "it has 1, 0 and 1"},
		"stream without tasks":   {func(d *DAGSpec) { d.Streams["invoices"] = ordersStream() }, `"invoices"`},
		"undeclared source":      {func(d *DAGSpec) { d.Tasks[1].Connections = []string{"lake"} }, `"pg_main"`},
		"undeclared sink":        {func(d *DAGSpec) { d.Tasks[1].Connections = []string{"pg_main"} }, `"lake"`},
		"undeclared catalog": {func(d *DAGSpec) {
			s := d.Streams["orders"]
			s.Sink.Catalog = &StreamCatalog{ConnID: "lake_catalog", Namespace: []string{"sales"}, Table: "orders"}
			d.Streams["orders"] = s
		}, `"lake_catalog"`},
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

// The schema holds the same fan out bounds as the Go validation, so a
// dag.json the server stores and one it validates agree: data_tasks 1 to
// MaxStreamDataTasks, a data task index 0 to MaxStreamDataTasks - 1.
func TestStreamSchemaFanOutBounds(t *testing.T) {
	s, err := schemas()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(fanOut(2))
	if err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		edit func(map[string]any)
		ok   bool
	}{
		"max data tasks": {func(d map[string]any) {
			d["streams"].(map[string]any)["orders"].(map[string]any)["data_tasks"] = MaxStreamDataTasks
		}, true},
		"over max data tasks": {func(d map[string]any) {
			d["streams"].(map[string]any)["orders"].(map[string]any)["data_tasks"] = MaxStreamDataTasks + 1
		}, false},
		"zero data tasks": {func(d map[string]any) {
			d["streams"].(map[string]any)["orders"].(map[string]any)["data_tasks"] = 0
		}, false},
		"last index": {func(d map[string]any) {
			d["tasks"].([]any)[1].(map[string]any)["stream"].(map[string]any)["index"] = MaxStreamDataTasks - 1
		}, true},
		"index past the last": {func(d map[string]any) {
			d["tasks"].([]any)[1].(map[string]any)["stream"].(map[string]any)["index"] = MaxStreamDataTasks
		}, false},
	} {
		var doc map[string]any
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatal(err)
		}
		tc.edit(doc)
		edited, err := json.Marshal(doc)
		if err != nil {
			t.Fatal(err)
		}
		if err := validateAgainst(s.dag, json.RawMessage(edited)); (err == nil) != tc.ok {
			t.Errorf("%s: schema validation = %v, want ok %v", name, err, tc.ok)
		}
	}
}
