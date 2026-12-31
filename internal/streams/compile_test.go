package streams

import (
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/dexadata/dexaflow/internal/domain"
)

func streamsOnly() *domain.DexaflowConfig {
	return &domain.DexaflowConfig{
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
	if got := spec.Streams["orders"].Transform; got == nil || got.SQL != "select id from input" {
		t.Errorf("convention SQL not stored with the stream: %+v", got)
	}
	if spec.Streams["customers"].Transform != nil {
		t.Error("a stream with no SQL must carry no transform")
	}
	if len(spec.Streams) != 2 {
		t.Errorf("streams %v, want each stream defined once", spec.Streams)
	}
	for _, task := range spec.Tasks {
		if task.Stream == nil || spec.Streams[task.Stream.Name].Sink.ConnID == "" {
			t.Errorf("%s names no defined stream: %+v", task.TaskID, task.Stream)
		}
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
	empty := streamsOnly()
	empty.DAG = &domain.DAGConfig{}
	if spec, err = Compile(t.TempDir(), empty, Meta{}); err != nil || spec.MaxActiveRuns != DefaultMaxActiveRuns {
		t.Fatalf("an empty dag block keeps the default runs: %d %v", spec.MaxActiveRuns, err)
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
	if _, err := Compile(t.TempDir(), &domain.DexaflowConfig{DagID: "d"}, Meta{}); err == nil {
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
	cfg := &domain.DexaflowConfig{DagID: "m", Streams: map[string]*domain.StreamConfig{"orders": stream()}}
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
	if def, ok := spec.Streams["orders"]; !ok || def.Sink.ConnID != "lake" || len(spec.Streams) != 1 {
		t.Errorf("streams %+v, want orders defined once", spec.Streams)
	}
	if err := spec.Validate(); err != nil {
		t.Errorf("the expanded DAG must validate: %v", err)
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
	cfg := &domain.DexaflowConfig{DagID: "m", Streams: map[string]*domain.StreamConfig{"orders": stream()}}
	p := placeholder("load.orders", "load")
	p.Stream = &domain.TaskStream{Name: "orders"}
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
				p.Stream = &domain.TaskStream{Name: "orders"}
				return p
			}(),
		}, "placed twice"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			cfg := &domain.DexaflowConfig{DagID: "m", Streams: tc.streams}
			err := Expand(t.TempDir(), cfg, &domain.DAGSpec{Tasks: tc.tasks})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("want %q, got %v", tc.want, err)
			}
		})
	}
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "streams", "orders.sql"), " ")
	cfg := &domain.DexaflowConfig{DagID: "m", Streams: map[string]*domain.StreamConfig{"orders": stream()}}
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
	retries, delay, maxDelay, timeout, slots := 3, 30, 600, 3600, 2
	p := placeholder("orders", "", "extract")
	p.Pool, p.PoolSlots = "pg_pool", slots
	p.TriggerRule = domain.TriggerRule("all_done")
	p.Retries, p.RetryDelaySeconds, p.MaxRetryDelaySeconds, p.ExecutionTimeoutSeconds = &retries, &delay, &maxDelay, &timeout
	p.RetryExponentialBackoff = 2
	cfg := &domain.DexaflowConfig{DagID: "m", Streams: map[string]*domain.StreamConfig{"orders": stream()}}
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
	for i, task := range spec.Tasks[1:] {
		wantPool, wantSlots := "", 0
		if i == 1 {
			wantPool, wantSlots = "pg_pool", 2
		}
		if task.Pool != wantPool || task.PoolSlots != wantSlots {
			t.Errorf("%s pool %q slots %d, want %q %d (the data task holds the connections)", task.TaskID, task.Pool, task.PoolSlots, wantPool, wantSlots)
		}
	}
	*spec.Tasks[1].Retries = 9
	if *spec.Tasks[2].Retries != 3 {
		t.Fatal("the stream's tasks share one retries value")
	}
}

func incremental() *domain.StreamConfig {
	s := stream()
	s.Mode = domain.StreamModeAppend
	s.CursorColumn = "updated_at"
	return s
}

// Two active runs of one stream cannot both commit (ADR 0127), so a DAG
// file that leaves the limit unset gets 1, and one that sets more than 1
// with an incremental stream is refused, naming the stream.
func TestExpandActiveRuns(t *testing.T) {
	cases := []struct {
		name   string
		s      *domain.StreamConfig
		runs   int
		want   int
		refuse string
	}{
		{"unset gets one", stream(), 0, 1, ""},
		{"unset incremental gets one", incremental(), 0, 1, ""},
		{"explicit one", incremental(), 1, 1, ""},
		{"explicit more with replace", stream(), 4, 4, ""},
		{"explicit more with incremental", incremental(), 2, 0, "orders"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &domain.DexaflowConfig{DagID: "m", Streams: map[string]*domain.StreamConfig{"orders": tc.s}}
			spec := &domain.DAGSpec{MaxActiveRuns: tc.runs, Tasks: []domain.TaskSpec{placeholder("orders", "")}}
			err := Expand(t.TempDir(), cfg, spec)
			if tc.refuse != "" {
				if err == nil || !strings.Contains(err.Error(), tc.refuse) || !strings.Contains(err.Error(), "max_active_runs") {
					t.Fatalf("want a refusal naming %q and max_active_runs, got %v", tc.refuse, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if spec.MaxActiveRuns != tc.want {
				t.Fatalf("max_active_runs %d, want %d", spec.MaxActiveRuns, tc.want)
			}
		})
	}
	// A DAG with no stream keeps the limit it had.
	spec := &domain.DAGSpec{Tasks: []domain.TaskSpec{{TaskID: "a", Type: domain.TaskTypeBash}}}
	if err := Expand(t.TempDir(), &domain.DexaflowConfig{DagID: "m"}, spec); err != nil || spec.MaxActiveRuns != 0 {
		t.Fatalf("a DAG with no stream changed: %d %v", spec.MaxActiveRuns, err)
	}
}

// A streams-only DAG with an incremental stream and more than one active
// run is refused the same way.
func TestCompileRefusesConcurrentIncrementalRuns(t *testing.T) {
	cfg := &domain.DexaflowConfig{DagID: "d", DAG: &domain.DAGConfig{MaxActiveRuns: 2},
		Streams: map[string]*domain.StreamConfig{"orders": incremental()}}
	if _, err := Compile(t.TempDir(), cfg, Meta{}); err == nil || !strings.Contains(err.Error(), "orders") {
		t.Fatalf("want a refusal naming the stream, got %v", err)
	}
	cfg.Streams["orders"] = stream()
	if spec, err := Compile(t.TempDir(), cfg, Meta{}); err != nil || spec.MaxActiveRuns != 2 {
		t.Fatalf("replace with 2 runs: %d %v", spec.MaxActiveRuns, err)
	}
}

// ADR 0127 item 7: merge and incremental modes are refused on an at least
// once sink, from the table of sink classes, so a new sink cannot skip it.
func TestSinkClassRefusals(t *testing.T) {
	saved := sinkClasses
	t.Cleanup(func() { sinkClasses = saved })
	sinkClasses = map[domain.StreamFormat]map[domain.StreamMode]sinkClass{
		"weak":   {domain.StreamModeReplace: atLeastOnce, domain.StreamModeAppend: atLeastOnce, domain.StreamModeMerge: atLeastOnce},
		"strong": {domain.StreamModeMerge: transactional},
	}
	weak := func(mutate func(*domain.StreamConfig)) *domain.StreamConfig {
		s := stream()
		s.Sink.Format = "weak"
		mutate(s)
		return s
	}
	cases := map[string]struct {
		s    *domain.StreamConfig
		want string
	}{
		"replace allowed":     {weak(func(*domain.StreamConfig) {}), ""},
		"append allowed":      {weak(func(s *domain.StreamConfig) { s.Mode = domain.StreamModeAppend }), ""},
		"merge refused":       {weak(func(s *domain.StreamConfig) { s.Mode = domain.StreamModeMerge; s.Key = []string{"id"} }), "at least once"},
		"incremental refused": {weak(func(s *domain.StreamConfig) { s.Mode = domain.StreamModeAppend; s.CursorColumn = "u" }), "at least once"},
		"unknown format":      {func() *domain.StreamConfig { s := stream(); s.Sink.Format = "csv"; return s }(), "no sink"},
		"unknown mode":        {func() *domain.StreamConfig { s := stream(); s.Sink.Format = "strong"; return s }(), "no sink"},
		"transactional merge": {func() *domain.StreamConfig {
			s := stream()
			s.Sink.Format, s.Mode, s.Key, s.CursorColumn = "strong", domain.StreamModeMerge, []string{"id"}, "u"
			return s
		}(), ""},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			err := CheckSink("orders", tc.s)
			if tc.want == "" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "streams.orders") {
				t.Fatalf("want %q naming streams.orders, got %v", tc.want, err)
			}
		})
	}
}

func TestParquetSinkClassTable(t *testing.T) {
	for _, m := range []domain.StreamMode{domain.StreamModeReplace, domain.StreamModeAppend} {
		if got := sinkClasses[domain.StreamFormatParquet][m]; got != idempotent {
			t.Errorf("parquet %s: class %v, want idempotent (ADR 0127 consequences)", m, got)
		}
	}
	merge := stream()
	merge.Mode, merge.Key = domain.StreamModeMerge, []string{"id"}
	err := CheckSink("orders", merge)
	if err == nil || !strings.Contains(err.Error(), `there is no sink for format "parquet" in mode "merge"`) {
		t.Fatalf("parquet merge must be refused until a sink implements it: %v", err)
	}
	s := incremental()
	if err := CheckSink("orders", s); err != nil {
		t.Fatalf("default format must be parquet: %v", err)
	}
}

// The BigQuery sink publishes data, commit id and cursor in one
// transaction (ADR 0127 item 7), in replace and append; it has no merge yet.
func TestBigQuerySinkClassTable(t *testing.T) {
	for _, m := range []domain.StreamMode{domain.StreamModeReplace, domain.StreamModeAppend} {
		if got := sinkClasses[domain.StreamFormatBigQuery][m]; got != transactional {
			t.Errorf("bigquery %s: class %v, want transactional", m, got)
		}
	}
	merge := stream()
	merge.Sink.Format, merge.Sink.Table = domain.StreamFormatBigQuery, "lake.orders"
	merge.Mode, merge.Key = domain.StreamModeMerge, []string{"id"}
	if err := CheckSink("orders", merge); err == nil || !strings.Contains(err.Error(), `format "bigquery" in mode "merge"`) {
		t.Fatalf("bigquery merge must be refused until the sink implements it: %v", err)
	}
	s := incremental()
	s.Sink.Format, s.Sink.Table = domain.StreamFormatBigQuery, "lake.orders"
	if err := CheckSink("orders", s); err != nil {
		t.Fatal(err)
	}
}

// The layout reaches the engine spec, with a day as the default unit, and
// the spec does not share the config's slice.
func TestSpecCarriesTheBigQueryLayout(t *testing.T) {
	s := stream()
	s.Sink.Format, s.Sink.Table = domain.StreamFormatBigQuery, "lake.orders"
	s.Sink.PartitionBy = &domain.StreamPartitionBy{Field: "at"}
	s.Sink.ClusterBy = []string{"id"}
	got := spec(s, "")
	if got.Sink.PartitionBy == nil || *got.Sink.PartitionBy != (domain.StreamPartitionBy{Field: "at", Granularity: "day"}) {
		t.Fatalf("partition_by = %+v", got.Sink.PartitionBy)
	}
	if !slices.Equal(got.Sink.ClusterBy, []string{"id"}) {
		t.Fatalf("cluster_by = %v", got.Sink.ClusterBy)
	}
	got.Sink.ClusterBy[0] = "x"
	if s.Sink.ClusterBy[0] != "id" {
		t.Fatal("the spec shares the config's cluster_by")
	}
	s.Sink.PartitionBy.Granularity = "hour"
	if got := spec(s, ""); got.Sink.PartitionBy.Granularity != "hour" {
		t.Fatalf("granularity = %q", got.Sink.PartitionBy.Granularity)
	}
	if plain := spec(stream(), ""); plain.Sink.PartitionBy != nil || plain.Sink.ClusterBy != nil {
		t.Fatalf("a sink with no layout got one: %+v", plain.Sink)
	}
}

// depends_on_past and its companions, which default_args often set, reach
// every task of the stream, the way default_args reach every operator.
func TestExpandCarriesDependsOnPast(t *testing.T) {
	p := placeholder("orders", "")
	p.DependsOnPast, p.WaitForDownstream, p.IgnoreFirstDependsOnPast = true, true, true
	cfg := &domain.DexaflowConfig{DagID: "m", Streams: map[string]*domain.StreamConfig{"orders": stream()}}
	spec := &domain.DAGSpec{Tasks: []domain.TaskSpec{p}}
	if err := Expand(t.TempDir(), cfg, spec); err != nil {
		t.Fatal(err)
	}
	for _, task := range spec.Tasks {
		if !task.DependsOnPast || !task.WaitForDownstream || !task.IgnoreFirstDependsOnPast {
			t.Errorf("%s did not inherit depends_on_past: %+v", task.TaskID, task)
		}
	}
}

// A task failure callback cannot run on a stream task, which runs no
// Python: compile says so instead of dropping it unseen.
func TestWarningsNameAnInheritedTaskCallback(t *testing.T) {
	p := placeholder("load.orders", "load")
	p.Stream = &domain.TaskStream{Name: "orders"}
	p.OnFailureCallback = true
	spec := &domain.DAGSpec{Tasks: []domain.TaskSpec{
		{TaskID: "extract", Type: domain.TaskTypeBash, OnFailureCallback: true},
		p,
		placeholder("customers", ""),
	}}
	got := Warnings(spec)
	if len(got) != 1 || !strings.Contains(got[0], `stream("orders")`) || !strings.Contains(got[0], "on_failure_callback") {
		t.Fatalf("warnings %q, want one naming stream(\"orders\") and on_failure_callback", got)
	}
}

// A placed stream with several data tasks gives every one of them the
// placeholder's pool, since each holds its own source connections (ADR 0128
// item 4); the trigger rule still goes to the plan only, and the tasks
// that depended on the placeholder depend on the commit.
func TestExpandFanOutCarriesThePoolToEveryDataTask(t *testing.T) {
	s := stream()
	s.DataTasks = 2
	p := placeholder("orders", "", "extract")
	p.Pool, p.PoolSlots, p.TriggerRule = "pg_pool", 3, "all_done"
	after := domain.TaskSpec{TaskID: "report", Type: domain.TaskTypeBash, Entrypoint: "true", DependsOn: []string{"orders"}}
	cfg := &domain.DexaflowConfig{DagID: "m", Streams: map[string]*domain.StreamConfig{"orders": s}}
	spec := &domain.DAGSpec{Tasks: []domain.TaskSpec{{TaskID: "extract", Type: domain.TaskTypeBash, Entrypoint: "true"}, p, after}}
	if err := Expand(t.TempDir(), cfg, spec); err != nil {
		t.Fatal(err)
	}
	byID := map[string]domain.TaskSpec{}
	for _, task := range spec.Tasks {
		byID[task.TaskID] = task
	}
	for _, id := range []string{"orders.data_0", "orders.data_1"} {
		if got := byID[id]; got.Pool != "pg_pool" || got.PoolSlots != 3 {
			t.Errorf("%s pool %q slots %d, want pg_pool 3", id, got.Pool, got.PoolSlots)
		}
	}
	if plan := byID["orders.plan"]; plan.TriggerRule != "all_done" || plan.Pool != "" {
		t.Errorf("plan rule %q pool %q", plan.TriggerRule, plan.Pool)
	}
	commit := byID["orders.commit"]
	if commit.TriggerRule != domain.TriggerRuleNoneFailedMinOneSuccess || commit.Pool != "" {
		t.Errorf("commit rule %q pool %q, want its own rule and no pool", commit.TriggerRule, commit.Pool)
	}
	if !reflect.DeepEqual(byID["report"].DependsOn, []string{"orders.commit"}) {
		t.Errorf("report depends on %v", byID["report"].DependsOn)
	}
}

// The Postgres sink publishes data, commit id and cursor in one
// transaction (ADR 0127 item 7), in every mode, merge by key included.
func TestPostgresSinkClassTable(t *testing.T) {
	for _, m := range []domain.StreamMode{domain.StreamModeReplace, domain.StreamModeAppend, domain.StreamModeMerge} {
		if got := sinkClasses[domain.StreamFormatPostgres][m]; got != transactional {
			t.Errorf("postgres %s: class %v, want transactional", m, got)
		}
	}
	merge := stream()
	merge.Sink.Format, merge.Sink.Path, merge.Sink.Table = domain.StreamFormatPostgres, "", "public.orders"
	merge.Mode, merge.Key = domain.StreamModeMerge, []string{"id"}
	if err := CheckSink("orders", merge); err != nil {
		t.Fatalf("postgres merges by key in one transaction: %v", err)
	}
}

// The engine gets dbt's names (ADR 0134): ignore for ignore_new, and the
// merge key from unique_key or key.
func TestSpecWritesDbtNames(t *testing.T) {
	s := stream()
	s.OnSchemaChange = domain.StreamSchemaIgnoreNew
	s.Mode, s.UniqueKey = domain.StreamModeMerge, []string{"id"}
	got := spec(s, "")
	if got.OnSchemaChange != domain.StreamSchemaIgnore {
		t.Fatalf("on_schema_change = %q", got.OnSchemaChange)
	}
	if !slices.Equal(got.Key, []string{"id"}) {
		t.Fatalf("key = %v", got.Key)
	}
	for in, want := range map[domain.StreamSchemaChange]domain.StreamSchemaChange{
		"":                            domain.StreamSchemaFail,
		domain.StreamSchemaIgnore:     domain.StreamSchemaIgnore,
		domain.StreamSchemaAddColumns: domain.StreamSchemaAddColumns,
	} {
		if got := schemaChange(in); got != want {
			t.Errorf("schemaChange(%q) = %q, want %q", in, got, want)
		}
	}
}
