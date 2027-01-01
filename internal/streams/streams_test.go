package streams

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/dexadata/dexaflow/internal/domain"
)

func stream() *domain.StreamConfig {
	return &domain.StreamConfig{
		Source: domain.StreamSourceConfig{Connection: "pg", Table: "public.orders"},
		Sink:   domain.StreamSinkConfig{Connection: "lake", Path: "orders/"},
	}
}

func writeFile(t *testing.T, path, body string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestResolveSQLForms(t *testing.T) {
	t.Run("none", func(t *testing.T) {
		sql, err := ResolveSQL(t.TempDir(), "orders", stream())
		if err != nil || sql != "" {
			t.Fatalf("got %q, %v; want no SQL", sql, err)
		}
	})
	t.Run("inline", func(t *testing.T) {
		s := stream()
		s.Transform = &domain.StreamTransformConfig{SQL: "select id from input"}
		sql, err := ResolveSQL(t.TempDir(), "orders", s)
		if err != nil || sql != "select id from input" {
			t.Fatalf("got %q, %v", sql, err)
		}
	})
	t.Run("sql_file", func(t *testing.T) {
		dir := t.TempDir()
		writeFile(t, filepath.Join(dir, "sql", "o.sql"), "select 2\n")
		s := stream()
		s.Transform = &domain.StreamTransformConfig{SQLFile: "sql/o.sql"}
		sql, err := ResolveSQL(dir, "orders", s)
		if err != nil || sql != "select 2\n" {
			t.Fatalf("got %q, %v", sql, err)
		}
	})
	t.Run("convention", func(t *testing.T) {
		dir := t.TempDir()
		writeFile(t, filepath.Join(dir, "streams", "orders.sql"), "select 3")
		sql, err := ResolveSQL(dir, "orders", stream())
		if err != nil || sql != "select 3" {
			t.Fatalf("got %q, %v", sql, err)
		}
	})
	t.Run("convention of another stream is ignored", func(t *testing.T) {
		dir := t.TempDir()
		writeFile(t, filepath.Join(dir, "streams", "other.sql"), "select 3")
		sql, err := ResolveSQL(dir, "orders", stream())
		if err != nil || sql != "" {
			t.Fatalf("got %q, %v", sql, err)
		}
	})
}

func TestResolveSQLRefusals(t *testing.T) {
	cases := []struct {
		name  string
		setup func(t *testing.T, dir string) *domain.StreamConfig
		want  string
	}{
		{"inline and convention", func(t *testing.T, dir string) *domain.StreamConfig {
			writeFile(t, filepath.Join(dir, "streams", "orders.sql"), "select 1")
			s := stream()
			s.Transform = &domain.StreamTransformConfig{SQL: "select 2"}
			return s
		}, "streams.orders.transform.sql and streams/orders.sql"},
		{"sql_file and convention", func(t *testing.T, dir string) *domain.StreamConfig {
			writeFile(t, filepath.Join(dir, "streams", "orders.sql"), "select 1")
			writeFile(t, filepath.Join(dir, "o.sql"), "select 2")
			s := stream()
			s.Transform = &domain.StreamTransformConfig{SQLFile: "o.sql"}
			return s
		}, "streams.orders.transform.sql_file and streams/orders.sql"},
		{"sql_file is the convention file", func(t *testing.T, dir string) *domain.StreamConfig {
			writeFile(t, filepath.Join(dir, "streams", "orders.sql"), "select 1")
			s := stream()
			s.Transform = &domain.StreamTransformConfig{SQLFile: "streams/orders.sql"}
			return s
		}, ""},
		{"sql_file missing", func(_ *testing.T, _ string) *domain.StreamConfig {
			s := stream()
			s.Transform = &domain.StreamTransformConfig{SQLFile: "missing.sql"}
			return s
		}, "streams.orders.transform.sql_file"},
		{"sql_file is a directory", func(t *testing.T, dir string) *domain.StreamConfig {
			if err := os.Mkdir(filepath.Join(dir, "d.sql"), 0o750); err != nil {
				t.Fatal(err)
			}
			s := stream()
			s.Transform = &domain.StreamTransformConfig{SQLFile: "d.sql"}
			return s
		}, "is not a regular file"},
		{"convention is a directory", func(t *testing.T, dir string) *domain.StreamConfig {
			if err := os.MkdirAll(filepath.Join(dir, "streams", "orders.sql"), 0o750); err != nil {
				t.Fatal(err)
			}
			return stream()
		}, "streams/orders.sql is not a regular file"},
		{"empty file", func(t *testing.T, dir string) *domain.StreamConfig {
			writeFile(t, filepath.Join(dir, "streams", "orders.sql"), " \n\t")
			return stream()
		}, "streams/orders.sql is empty"},
		{"symlink out of the project", func(t *testing.T, dir string) *domain.StreamConfig {
			outside := filepath.Join(t.TempDir(), "x.sql")
			writeFile(t, outside, "select 1")
			if err := os.MkdirAll(filepath.Join(dir, "streams"), 0o750); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(outside, filepath.Join(dir, "streams", "orders.sql")); err != nil {
				t.Fatal(err)
			}
			return stream()
		}, "leads outside the project"},
		{"too large", func(t *testing.T, dir string) *domain.StreamConfig {
			writeFile(t, filepath.Join(dir, "streams", "orders.sql"), strings.Repeat("x", MaxSQLBytes+1))
			return stream()
		}, "larger than"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			s := tc.setup(t, dir)
			sql, err := ResolveSQL(dir, "orders", s)
			if tc.want == "" {
				if err != nil || sql != "select 1" {
					t.Fatalf("got %q, %v; want the file's SQL", sql, err)
				}
				return
			}
			if err == nil {
				t.Fatalf("want a refusal, got SQL %q", sql)
			}
			if !errors.Is(err, domain.ErrInvalidStream) {
				t.Errorf("error %v is not ErrInvalidStream", err)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not contain %q", err, tc.want)
			}
		})
	}
}

// A file of exactly the limit is accepted: the bound is inclusive.
func TestResolveSQLAtLimit(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "streams", "orders.sql"), strings.Repeat("x", MaxSQLBytes))
	sql, err := ResolveSQL(dir, "orders", stream())
	if err != nil || len(sql) != MaxSQLBytes {
		t.Fatalf("len %d, %v", len(sql), err)
	}
}

func TestRenderTasks(t *testing.T) {
	lag := 60
	s := stream()
	s.Mode = domain.StreamModeMerge
	s.Key = []string{"id"}
	s.CursorColumn = "updated_at"
	s.SafetyLagSeconds = &lag
	s.OnSchemaChange = "add_columns"
	s.UnknownTypes = "fail"
	s.OnBadValue = "rescue"
	s.Sink.Format = ""
	tasks, group, def := Render(Input{Name: "orders", Config: s, SQL: "select 1", Upstream: []string{"extract"}})

	// Only the commit task names the load mode; plan and data keep their id.
	for i, want := range []string{"", "", "commit · merge"} {
		if tasks[i].DisplayName != want {
			t.Errorf("%s display name = %q, want %q", tasks[i].TaskID, tasks[i].DisplayName, want)
		}
	}
	if !reflect.DeepEqual(group, domain.TaskGroupSpec{GroupID: "orders"}) {
		t.Fatalf("group = %+v", group)
	}
	wantIDs := []string{"orders.plan", "orders.data", "orders.commit"}
	wantRoles := []domain.StreamRole{domain.StreamRolePlan, domain.StreamRoleData, domain.StreamRoleCommit}
	wantDeps := [][]string{{"extract"}, {"orders.plan"}, {"orders.data"}}
	if len(tasks) != 3 {
		t.Fatalf("%d tasks", len(tasks))
	}
	for i, task := range tasks {
		if task.TaskID != wantIDs[i] || task.Type != domain.TaskTypeStream || task.TaskGroup != "orders" {
			t.Errorf("task %d = %s %s %s", i, task.TaskID, task.Type, task.TaskGroup)
		}
		if !reflect.DeepEqual(task.DependsOn, wantDeps[i]) {
			t.Errorf("%s depends on %v, want %v", task.TaskID, task.DependsOn, wantDeps[i])
		}
		if !reflect.DeepEqual(task.Connections, []string{"lake", "pg"}) {
			t.Errorf("%s connections %v", task.TaskID, task.Connections)
		}
		if want := (&domain.TaskStream{Name: "orders", Role: wantRoles[i]}); !reflect.DeepEqual(task.Stream, want) {
			t.Errorf("%s stream = %+v, want %+v", task.TaskID, task.Stream, want)
		}
	}
	want := domain.StreamSpec{
		Source:       domain.StreamSource{ConnID: "pg", Table: "public.orders"},
		Transform:    &domain.StreamTransform{SQL: "select 1"},
		Sink:         domain.StreamSink{ConnID: "lake", Path: "orders/", Format: "parquet"},
		Mode:         domain.StreamModeMerge,
		Key:          []string{"id"},
		CursorColumn: "updated_at", SafetyLagSeconds: &lag, OnSchemaChange: "add_columns",
		UnknownTypes: "fail", OnBadValue: "rescue",
	}
	if !reflect.DeepEqual(def, want) {
		t.Errorf("definition = %+v\nwant %+v", def, want)
	}
	// The definition owns its slices and pointers: changing it never
	// changes the config.
	def.Key[0] = "changed"
	*def.SafetyLagSeconds = 1
	if s.Key[0] != "id" || *s.SafetyLagSeconds != 60 {
		t.Fatal("the definition shares memory with the config")
	}
}

func TestRenderDefaults(t *testing.T) {
	s := stream()
	s.Sink.Connection = "pg"
	tasks, _, def := Render(Input{Name: "o", Config: s, Parent: "outer"})
	plan := tasks[0]
	if plan.DependsOn != nil {
		t.Errorf("plan with no upstream depends on %v", plan.DependsOn)
	}
	if def.Transform != nil {
		t.Error("no SQL must render no transform")
	}
	if got := tasks[len(tasks)-1].DisplayName; got != "commit · replace" {
		t.Errorf("commit display name = %q", got)
	}
	if def.Mode != domain.StreamModeReplace || def.OnSchemaChange != "fail" || def.Sink.Format != "parquet" {
		t.Errorf("defaults not applied: %+v", def)
	}
	if !reflect.DeepEqual(plan.Connections, []string{"pg"}) {
		t.Errorf("one connection used twice must be declared once: %v", plan.Connections)
	}
	_, group, _ := Render(Input{Name: "o", ID: "outer.o", Config: s, Parent: "outer"})
	if group.GroupID != "outer.o" || group.Parent != "outer" {
		t.Errorf("group = %+v", group)
	}
	nested, _, _ := Render(Input{Name: "o", ID: "outer.o", Config: s, Parent: "outer"})
	if nested[2].TaskID != "outer.o.commit" || nested[2].Stream.Name != "o" || nested[1].DependsOn[0] != "outer.o.plan" {
		t.Errorf("nested ids: %s %s %v", nested[2].TaskID, nested[2].Stream.Name, nested[1].DependsOn)
	}
}

// A sink catalog renders as the catalog's connection, namespace levels and
// table, and its connection is declared on every task of the stream.
func TestRenderSinkCatalog(t *testing.T) {
	s := stream()
	s.Sink.Catalog = &domain.StreamCatalogConfig{Connection: "lake_catalog", Namespace: "sales.raw", Table: "orders"}
	tasks, _, def := Render(Input{Name: "orders", Config: s})
	want := &domain.StreamCatalog{ConnID: "lake_catalog", Namespace: []string{"sales", "raw"}, Table: "orders"}
	if !reflect.DeepEqual(def.Sink.Catalog, want) {
		t.Errorf("catalog = %+v, want %+v", def.Sink.Catalog, want)
	}
	for _, task := range tasks {
		if !reflect.DeepEqual(task.Connections, []string{"lake", "lake_catalog", "pg"}) {
			t.Errorf("%s connections %v", task.TaskID, task.Connections)
		}
	}
	_, _, plain := Render(Input{Name: "orders", Config: stream()})
	if plain.Sink.Catalog != nil {
		t.Errorf("a sink without a catalog renders one: %+v", plain.Sink.Catalog)
	}
}

// Inline SQL and a source query are bounded like a file: each lives in
// dag.json for every version.
func TestInlineSQLAndQueryBound(t *testing.T) {
	at := strings.Repeat("x", MaxSQLBytes)
	inline := stream()
	inline.Transform = &domain.StreamTransformConfig{SQL: at}
	if _, err := ResolveSQL(t.TempDir(), "orders", inline); err != nil {
		t.Fatalf("inline SQL at the limit: %v", err)
	}
	inline.Transform.SQL = at + "x"
	if _, err := ResolveSQL(t.TempDir(), "orders", inline); err == nil ||
		!errors.Is(err, domain.ErrInvalidStream) || !strings.Contains(err.Error(), "streams.orders.transform.sql is larger than") {
		t.Fatalf("inline SQL past the limit: %v", err)
	}
	query := stream()
	query.Source.Table, query.Source.Query = "", at
	if err := CheckSize("orders", query); err != nil {
		t.Fatalf("query at the limit: %v", err)
	}
	query.Source.Query = at + "x"
	if err := CheckSize("orders", query); err == nil ||
		!errors.Is(err, domain.ErrInvalidStream) || !strings.Contains(err.Error(), "streams.orders.source.query is larger than") {
		t.Fatalf("query past the limit: %v", err)
	}
}

// A stream with data_tasks N renders N data tasks (the static fan out of
// ADR 0126 item 11): <id>.data_<i> with index i, each after the plan, and
// a commit after all of them that a data task with no split, which skips
// itself, does not skip. The definition carries the count so the plan knows
// how many shares to cut.
func TestRenderFanOut(t *testing.T) {
	s := stream()
	s.DataTasks = 3
	tasks, _, def := Render(Input{Name: "orders", ID: "load.orders", Config: s})
	wantIDs := []string{"load.orders.plan", "load.orders.data_0", "load.orders.data_1", "load.orders.data_2", "load.orders.commit"}
	if len(tasks) != len(wantIDs) {
		t.Fatalf("%d tasks, want %d", len(tasks), len(wantIDs))
	}
	for i, task := range tasks {
		if task.TaskID != wantIDs[i] || task.TaskGroup != "load.orders" || task.Type != domain.TaskTypeStream {
			t.Errorf("task %d = %s in %s", i, task.TaskID, task.TaskGroup)
		}
	}
	for i, data := range tasks[1:4] {
		want := &domain.TaskStream{Name: "orders", Role: domain.StreamRoleData, Index: i}
		if !reflect.DeepEqual(data.Stream, want) {
			t.Errorf("%s stream %+v, want %+v", data.TaskID, data.Stream, want)
		}
		if !reflect.DeepEqual(data.DependsOn, []string{"load.orders.plan"}) {
			t.Errorf("%s depends on %v, want the plan", data.TaskID, data.DependsOn)
		}
		if data.TriggerRule != "" {
			t.Errorf("%s trigger rule %q, want the default", data.TaskID, data.TriggerRule)
		}
	}
	commit := tasks[4]
	if !reflect.DeepEqual(commit.DependsOn, wantIDs[1:4]) {
		t.Errorf("commit depends on %v, want every data task", commit.DependsOn)
	}
	if commit.TriggerRule != domain.TriggerRuleNoneFailedMinOneSuccess {
		t.Errorf("commit trigger rule %q, want none_failed_min_one_success", commit.TriggerRule)
	}
	if def.DataTasks != 3 {
		t.Errorf("definition data_tasks %d, want 3", def.DataTasks)
	}
	spec := domain.DAGSpec{
		SchemaVersion: "1.0", DagID: "d", DagVersion: "v", Image: "i:v",
		TaskGroups:  []domain.TaskGroupSpec{{GroupID: "load"}, {GroupID: "load.orders", Parent: "load"}},
		Streams:     map[string]domain.StreamSpec{"orders": def},
		Tasks:       tasks,
		Connections: []string{"lake", "pg"},
	}
	if err := spec.Validate(); err != nil {
		t.Fatalf("a rendered fan out does not validate: %v", err)
	}
}

// One data task keeps the ids, the default trigger rule and the definition
// every stream had before the fan out, so an existing DAG compiles to the
// same dag.json.
func TestRenderOneDataTaskIsUnchanged(t *testing.T) {
	for _, n := range []int{0, 1} {
		s := stream()
		s.DataTasks = n
		tasks, _, def := Render(Input{Name: "orders", Config: s})
		if len(tasks) != 3 || tasks[1].TaskID != "orders.data" || tasks[1].Stream.Index != 0 {
			t.Fatalf("data_tasks %d: tasks %+v", n, tasks)
		}
		if tasks[2].TriggerRule != "" || !reflect.DeepEqual(tasks[2].DependsOn, []string{"orders.data"}) {
			t.Errorf("data_tasks %d: commit %q after %v", n, tasks[2].TriggerRule, tasks[2].DependsOn)
		}
		if def.DataTasks != 0 {
			t.Errorf("data_tasks %d: definition carries data_tasks %d, want it left out", n, def.DataTasks)
		}
	}
}
