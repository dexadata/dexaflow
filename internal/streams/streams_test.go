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
	s.Sink.Format = ""
	tasks, group, def := Render(Input{Name: "orders", Config: s, SQL: "select 1", Upstream: []string{"extract"}})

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
