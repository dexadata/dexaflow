package streams

import (
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/dexadata/dexaflow/internal/domain"
)

func streamsOnly() *domain.LeoflowConfig {
	return &domain.LeoflowConfig{
		DagID:       "lake_load",
		Owner:       "data",
		Description: "loads",
		Tags:        []string{"engine"},
		Connections: []string{"other"},
		Variables:   []string{"v"},
		Streams: map[string]*domain.StreamConfig{
			"orders":    stream(),
			"customers": {Source: domain.StreamSourceConfig{Connection: "crm", Query: "select * from c"}, Sink: domain.StreamSinkConfig{Connection: "lake", Path: "c/"}},
		},
	}
}

func TestCompileStreamsOnly(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "streams", "orders.sql"), "select id from input")
	cfg := streamsOnly()
	sched, start, catchup := "@daily", "2026-02-01", true
	cfg.DAG = &domain.DAGConfig{Schedule: &sched, StartDate: start, Catchup: &catchup, MaxActiveRuns: 3}

	spec, err := Compile(dir, cfg, Meta{DagVersion: "c-1", Image: "img@sha256:" + strings.Repeat("a", 64)})
	if err != nil {
		t.Fatal(err)
	}
	if err := spec.Validate(); err != nil {
		t.Fatalf("compiled spec does not validate: %v", err)
	}
	if spec.DagID != "lake_load" || spec.DagVersion != "c-1" || spec.Owner != "data" || spec.Description != "loads" ||
		!reflect.DeepEqual(spec.Tags, []string{"engine"}) || spec.SchemaVersion != "1.0" {
		t.Fatalf("DAG metadata not carried: %+v", spec)
	}
	if spec.Schedule == nil || *spec.Schedule != "@daily" || spec.StartDate != "2026-02-01T00:00:00Z" || !spec.Catchup || spec.MaxActiveRuns != 3 {
		t.Fatalf("DAG fields: schedule %v start %q catchup %v runs %d", spec.Schedule, spec.StartDate, spec.Catchup, spec.MaxActiveRuns)
	}
	ids := make([]string, 0, len(spec.Tasks))
	for _, task := range spec.Tasks {
		ids = append(ids, task.TaskID)
	}
	want := "customers.plan customers.data customers.commit orders.plan orders.data orders.commit"
	if strings.Join(ids, " ") != want {
		t.Fatalf("tasks %v, want %s (streams in name order, each chained)", ids, want)
	}
	if spec.Tasks[3].DependsOn != nil {
		t.Errorf("streams are independent; orders.plan depends on %v", spec.Tasks[3].DependsOn)
	}
	if got := spec.Tasks[3].Stream.Transform; got == nil || got.SQL != "select id from input" {
		t.Errorf("convention SQL not carried: %+v", got)
	}
	if spec.Tasks[0].Stream.Transform != nil {
		t.Error("a stream with no SQL must carry no transform")
	}
	if !reflect.DeepEqual(spec.TaskGroups, []domain.TaskGroupSpec{{GroupID: "customers"}, {GroupID: "orders"}}) {
		t.Errorf("groups %+v", spec.TaskGroups)
	}
	if !reflect.DeepEqual(spec.Connections, []string{"other", "crm", "lake", "pg"}) {
		t.Errorf("connections %v: the declared ones first, then each stream's once", spec.Connections)
	}
	if !reflect.DeepEqual(spec.Variables, []string{"v"}) {
		t.Errorf("variables %v", spec.Variables)
	}
	// The spec owns its slices.
	spec.Tags[0], spec.Connections[0], spec.Variables[0], *spec.Schedule = "x", "x", "x", "x"
	if cfg.Tags[0] != "engine" || cfg.Connections[0] != "other" || cfg.Variables[0] != "v" || *cfg.DAG.Schedule != "@daily" {
		t.Fatal("the spec aliases the config")
	}
}

func TestCompileDefaults(t *testing.T) {
	spec, err := Compile(t.TempDir(), streamsOnly(), Meta{})
	if err != nil {
		t.Fatal(err)
	}
	if spec.Schedule != nil || spec.StartDate != "" || spec.Catchup || spec.MaxActiveRuns != DefaultMaxActiveRuns {
		t.Fatalf("defaults: schedule %v start %q catchup %v runs %d", spec.Schedule, spec.StartDate, spec.Catchup, spec.MaxActiveRuns)
	}
	off := false
	cfg := streamsOnly()
	cfg.DAG = &domain.DAGConfig{Catchup: &off}
	spec, err = Compile(t.TempDir(), cfg, Meta{})
	if err != nil || spec.Catchup {
		t.Fatalf("catchup false: %v %v", spec.Catchup, err)
	}
}

func TestCompileRefusals(t *testing.T) {
	if _, err := Compile(t.TempDir(), &domain.LeoflowConfig{DagID: "d"}, Meta{}); err == nil {
		t.Error("a project with no streams compiled")
	}
	cfg := streamsOnly()
	cfg.DAG = &domain.DAGConfig{StartDate: "soon"}
	if _, err := Compile(t.TempDir(), cfg, Meta{}); err == nil || !strings.Contains(err.Error(), "dag.start_date") {
		t.Errorf("bad start_date: %v", err)
	}
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "streams", "orders.sql"), "")
	if _, err := Compile(dir, streamsOnly(), Meta{}); err == nil || !strings.Contains(err.Error(), "streams/orders.sql is empty") {
		t.Errorf("bad SQL file: %v", err)
	}
}

func placeholder(id, group string, deps ...string) domain.TaskSpec {
	return domain.TaskSpec{TaskID: id, Type: PlaceholderType, DependsOn: deps, TaskGroup: group}
}

func TestExpandMixedProject(t *testing.T) {
	cfg := &domain.LeoflowConfig{DagID: "m", Streams: map[string]*domain.StreamConfig{"orders": stream()}}
	spec := &domain.DAGSpec{
		SchemaVersion: "1.0",
		DagID:         "m",
		Connections:   []string{"pg"},
		Tasks: []domain.TaskSpec{
			{TaskID: "extract", Type: domain.TaskTypeBash, Entrypoint: "true"},
			placeholder("orders", "", "extract"),
			{TaskID: "notify", Type: domain.TaskTypeBash, Entrypoint: "true", DependsOn: []string{"orders", "extract"}},
		},
		TaskGroups: []domain.TaskGroupSpec{{GroupID: "g", UpstreamTaskIDs: []string{"orders"}, DownstreamTaskIDs: []string{"orders"}}},
	}
	if err := Expand(t.TempDir(), cfg, spec); err != nil {
		t.Fatal(err)
	}
	ids := make([]string, 0, len(spec.Tasks))
	for _, task := range spec.Tasks {
		ids = append(ids, task.TaskID)
	}
	if strings.Join(ids, " ") != "extract orders.plan orders.data orders.commit notify" {
		t.Fatalf("tasks %v", ids)
	}
	if !reflect.DeepEqual(spec.Tasks[1].DependsOn, []string{"extract"}) {
		t.Errorf("plan depends on %v", spec.Tasks[1].DependsOn)
	}
	if !reflect.DeepEqual(spec.Tasks[4].DependsOn, []string{"orders.commit", "extract"}) {
		t.Errorf("notify depends on %v, want the commit in the placeholder's place", spec.Tasks[4].DependsOn)
	}
	g := spec.TaskGroups[0]
	if !reflect.DeepEqual(g.UpstreamTaskIDs, []string{"orders.commit"}) || !reflect.DeepEqual(g.DownstreamTaskIDs, []string{"orders.plan"}) {
		t.Errorf("group wiring %+v", g)
	}
	if !reflect.DeepEqual(spec.TaskGroups[1], domain.TaskGroupSpec{GroupID: "orders"}) {
		t.Errorf("stream group %+v", spec.TaskGroups[1])
	}
	if !reflect.DeepEqual(spec.Connections, []string{"pg", "lake"}) {
		t.Errorf("connections %v", spec.Connections)
	}
	if HasPlaceholders(spec) {
		t.Error("a placeholder survived")
	}
	if err := spec.Validate(); err != nil {
		t.Fatalf("expanded spec does not validate: %v", err)
	}
}

// A stream placed inside a dag.py task group keeps the group's prefix and
// nests its own group under it; the parser records the stream's name.
func TestExpandInsideTaskGroup(t *testing.T) {
	cfg := &domain.LeoflowConfig{DagID: "m", Streams: map[string]*domain.StreamConfig{"orders": stream()}}
	p := placeholder("load.orders", "load")
	p.Stream = &domain.StreamSpec{Name: "orders"}
	spec := &domain.DAGSpec{SchemaVersion: "1.0", DagID: "m", Tasks: []domain.TaskSpec{p}, TaskGroups: []domain.TaskGroupSpec{{GroupID: "load"}}}
	if err := Expand(t.TempDir(), cfg, spec); err != nil {
		t.Fatal(err)
	}
	if spec.Tasks[0].TaskID != "load.orders.plan" || spec.Tasks[0].TaskGroup != "load.orders" || spec.Tasks[0].Stream.Name != "orders" {
		t.Fatalf("task %+v", spec.Tasks[0])
	}
	if !reflect.DeepEqual(spec.TaskGroups[1], domain.TaskGroupSpec{GroupID: "load.orders", Parent: "load"}) {
		t.Fatalf("group %+v", spec.TaskGroups[1])
	}
	if err := spec.Validate(); err != nil {
		t.Fatalf("expanded spec does not validate: %v", err)
	}
}

func TestExpandRefusals(t *testing.T) {
	two := map[string]*domain.StreamConfig{"orders": stream(), "users": stream()}
	cases := map[string]struct {
		streams map[string]*domain.StreamConfig
		tasks   []domain.TaskSpec
		want    string
	}{
		"undeclared": {map[string]*domain.StreamConfig{}, []domain.TaskSpec{placeholder("orders", "")}, "has no streams.orders"},
		"nil entry":  {map[string]*domain.StreamConfig{"orders": nil}, []domain.TaskSpec{placeholder("orders", "")}, "has no streams.orders"},
		"unplaced":   {two, []domain.TaskSpec{placeholder("orders", "")}, "never places: users"},
		"twice": {map[string]*domain.StreamConfig{"orders": stream()}, []domain.TaskSpec{
			placeholder("orders", ""), func() domain.TaskSpec {
				p := placeholder("g.orders", "g")
				p.Stream = &domain.StreamSpec{Name: "orders"}
				return p
			}(),
		}, "placed twice"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			cfg := &domain.LeoflowConfig{DagID: "m", Streams: tc.streams}
			err := Expand(t.TempDir(), cfg, &domain.DAGSpec{Tasks: tc.tasks})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("want %q, got %v", tc.want, err)
			}
		})
	}
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "streams", "orders.sql"), " ")
	cfg := &domain.LeoflowConfig{DagID: "m", Streams: map[string]*domain.StreamConfig{"orders": stream()}}
	if err := Expand(dir, cfg, &domain.DAGSpec{Tasks: []domain.TaskSpec{placeholder("orders", "")}}); err == nil {
		t.Fatal("an empty SQL file expanded")
	}
}

func TestReplaceIDs(t *testing.T) {
	repl := map[string]string{"a": "x", "b": "x"}
	if got := replaceIDs([]string{"a", "c", "b"}, repl); !reflect.DeepEqual(got, []string{"x", "c"}) {
		t.Errorf("got %v", got)
	}
	if got := replaceIDs(nil, repl); got != nil {
		t.Errorf("nil in, %v out", got)
	}
	in := []string{"c"}
	if got := replaceIDs(in, nil); &got[0] != &in[0] {
		t.Error("no mapping must return the slice unchanged")
	}
}

// What dag.py set on stream(name) reaches the stream's tasks: the trigger
// rule on the plan, which is where the placeholder's upstream lands, and the
// retry and timeout settings on all three.
func TestExpandCarriesThePlaceholdersSchedulingAttributes(t *testing.T) {
	retries, delay, maxDelay, timeout := 3, 30, 600, 3600
	p := placeholder("orders", "", "extract")
	p.TriggerRule = domain.TriggerRule("all_done")
	p.Retries, p.RetryDelaySeconds, p.MaxRetryDelaySeconds, p.ExecutionTimeoutSeconds = &retries, &delay, &maxDelay, &timeout
	p.RetryExponentialBackoff = 2
	cfg := &domain.LeoflowConfig{DagID: "m", Streams: map[string]*domain.StreamConfig{"orders": stream()}}
	spec := &domain.DAGSpec{Tasks: []domain.TaskSpec{{TaskID: "extract", Type: domain.TaskTypeBash, Entrypoint: "true"}, p}}
	if err := Expand(t.TempDir(), cfg, spec); err != nil {
		t.Fatal(err)
	}
	for i, task := range spec.Tasks[1:] {
		wantRule := domain.TriggerRule("")
		if i == 0 {
			wantRule = "all_done"
		}
		if task.TriggerRule != wantRule {
			t.Errorf("%s trigger rule %q, want %q", task.TaskID, task.TriggerRule, wantRule)
		}
		if task.Retries == nil || *task.Retries != 3 || task.RetryDelaySeconds == nil || *task.RetryDelaySeconds != 30 ||
			task.MaxRetryDelaySeconds == nil || *task.MaxRetryDelaySeconds != 600 ||
			task.ExecutionTimeoutSeconds == nil || *task.ExecutionTimeoutSeconds != 3600 || task.RetryExponentialBackoff != 2 {
			t.Errorf("%s did not inherit retries and timeout: %+v", task.TaskID, task)
		}
	}
	*spec.Tasks[1].Retries = 9
	if *spec.Tasks[2].Retries != 3 {
		t.Fatal("the stream's tasks share one retries value")
	}
}
