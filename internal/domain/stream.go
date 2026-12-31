package domain

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
)

// TaskTypeStream is a task the engine runtime runs (ADR 0126 item 2): it
// extracts from a source connection, applies an optional SQL transform and
// loads a sink connection. A stream compiles to a plan task, one or more data
// tasks and one commit task (ADR 0127 item 1); each carries the same
// StreamSpec with its own role. Experimental: refused at register unless the
// operator enables experimental.engine (CheckEngineTasks).
const TaskTypeStream TaskType = "stream"

// StreamRole is which part of a stream's commit protocol a task performs
// (ADR 0127 item 1).
type StreamRole string

// The roles of a stream's tasks.
const (
	// StreamRolePlan fixes the view, the schema and the splits, and returns
	// the generation.
	StreamRolePlan StreamRole = "plan"
	// StreamRoleData reads its splits into attempt scoped staging and returns
	// the path of its done marker.
	StreamRoleData StreamRole = "data"
	// StreamRoleCommit publishes the staged files in the sink's one atomic
	// step.
	StreamRoleCommit StreamRole = "commit"
)

// StreamMode is how a stream's rows land in the sink (ADR 0127 item 11).
type StreamMode string

// The load modes. Empty means StreamModeReplace.
const (
	// StreamModeReplace swaps the previous generation's data for the new one.
	StreamModeReplace StreamMode = "replace"
	// StreamModeAppend adds the rows of each window.
	StreamModeAppend StreamMode = "append"
	// StreamModeMerge upserts the rows by Key.
	StreamModeMerge StreamMode = "merge"
)

// StreamSchemaChange is what a new plan does when the source schema changed
// (ADR 0128 item 7).
type StreamSchemaChange string

// The schema change settings. Empty means StreamSchemaFail.
const (
	// StreamSchemaFail fails the plan.
	StreamSchemaFail StreamSchemaChange = "fail"
	// StreamSchemaAddColumns adds the new columns to the sink.
	StreamSchemaAddColumns StreamSchemaChange = "add_columns"
	// StreamSchemaIgnore reads the planned columns and leaves new ones out,
	// dbt's ignore (ADR 0134).
	StreamSchemaIgnore StreamSchemaChange = "ignore"
	// StreamSchemaIgnoreNew is the earlier name of StreamSchemaIgnore, still
	// accepted; the compiler writes StreamSchemaIgnore.
	StreamSchemaIgnoreNew StreamSchemaChange = "ignore_new"
)

// StreamUnknownTypes is what a plan does with a column type that has no
// mapping in the source's or the sink's type table (ADR 0128 item 6,
// amendment of 2026-12-30).
type StreamUnknownTypes string

// The unknown type settings. Empty means StreamUnknownTypesText.
const (
	// StreamUnknownTypesText reads the column as the source's own text.
	StreamUnknownTypesText StreamUnknownTypes = "text"
	// StreamUnknownTypesFail fails the plan, naming the column and a cast.
	StreamUnknownTypesFail StreamUnknownTypes = "fail"
)

// StreamOnBadValue is what a read does with a value its column cannot hold
// (ADR 0128 item 6, amendment of 2026-12-30).
type StreamOnBadValue string

// The bad value settings. Empty means the source's own default: fail for
// Postgres.
const (
	// StreamOnBadValueRescue keeps the row: the column is null and the
	// value's text goes to the _rescued_data column.
	StreamOnBadValueRescue StreamOnBadValue = "rescue"
	// StreamOnBadValueFail fails the read, naming the column and the row.
	StreamOnBadValueFail StreamOnBadValue = "fail"
)

// StreamFormat is what a sink writes: files of a format, or a warehouse
// table loaded from them. Empty means StreamFormatParquet.
type StreamFormat string

const (
	// StreamFormatParquet is Apache Parquet, the first sink format (ADR 0129
	// item 8).
	StreamFormatParquet StreamFormat = "parquet"
	// StreamFormatBigQuery is a BigQuery table (StreamSink.Table), loaded
	// from Parquet files staged under StreamSink.Path in the connection's
	// Cloud Storage bucket and published in one transaction (ADR 0127 item
	// 7, transactional).
	StreamFormatBigQuery StreamFormat = "bigquery"
	// StreamFormatPostgres is a Postgres table (StreamSink.Table, as
	// schema.table) on the sink connection's database, copied into stage
	// tables beside it and published in one transaction (ADR 0127 item 7,
	// transactional). It has no StreamSink.Path.
	StreamFormatPostgres StreamFormat = "postgres"
)

// ValidPostgresTable reports whether t names a Postgres table as
// schema.table, each part non-empty.
func ValidPostgresTable(t string) bool {
	schema, table, ok := strings.Cut(t, ".")
	return ok && schema != "" && table != "" && !strings.Contains(table, ".")
}

// ValidStreamTable reports whether t names a warehouse table as
// dataset.table or project.dataset.table, each part non-empty.
func ValidStreamTable(t string) bool {
	parts := strings.Split(t, ".")
	if len(parts) < 2 || len(parts) > 3 {
		return false
	}
	return !slices.Contains(parts, "")
}

// MaxStreamDataTasks bounds StreamSpec.DataTasks. Each data task is a pod
// per run that reads at the same time as the others, from a source the
// operator usually does not own (ADR 0128 item 4), so the bound is about the
// source, not about Dexaflow.
const MaxStreamDataTasks = 64

// MaxStreamSafetyLagSeconds bounds SafetyLagSeconds (ten years), the same
// bound the time sensors use.
const MaxStreamSafetyLagSeconds = MaxTimeWaitSeconds

// StreamSpec is one stream of a DAG, an entry of dag.json's `streams` keyed
// by the stream's name: what it reads, how it transforms and where it loads.
// The compiler writes it from the `streams` section of dexaflow.yaml. Each of
// the stream's tasks names it (TaskStream); the agent hands the engine the
// definition with the task's role (DAGSpec.TaskStreamJSON). It carries
// connection ids, never credentials.
type StreamSpec struct {
	// Source is what the stream reads.
	Source StreamSource `json:"source"`
	// Transform is the optional SQL applied between source and sink. The
	// compiler resolves an inline, file or conventional SQL to its text.
	Transform *StreamTransform `json:"transform,omitempty"`
	// Sink is where the stream writes.
	Sink StreamSink `json:"sink"`
	// Mode is the load mode; empty is replace.
	Mode StreamMode `json:"mode,omitempty"`
	// Key is the merge key, set exactly when Mode is merge.
	Key []string `json:"key,omitempty"`
	// CursorColumn makes the stream incremental (ADR 0128 item 3). A replace
	// has no cursor.
	CursorColumn string `json:"cursor_column,omitempty"`
	// SafetyLagSeconds is the longest time a source transaction may stay
	// open (ADR 0128 item 3); only with CursorColumn. Nil leaves the engine's
	// default.
	SafetyLagSeconds *int `json:"safety_lag_seconds,omitempty"`
	// OnSchemaChange is what a new plan does with a changed source schema;
	// empty is fail.
	OnSchemaChange StreamSchemaChange `json:"on_schema_change,omitempty"`
	// UnknownTypes is what a plan does with a column type that has no
	// mapping; empty is text.
	UnknownTypes StreamUnknownTypes `json:"unknown_types,omitempty"`
	// OnBadValue is what a read does with a value its column cannot hold;
	// empty is the source's default.
	OnBadValue StreamOnBadValue `json:"on_bad_value,omitempty"`
	// DataTasks is how many data tasks the stream has, fixed at compile
	// time (the static fan out of ADR 0126 item 11); zero means one. The
	// plan spreads its splits over them and a data task left with no split
	// skips itself; under a view that cannot cross pods (a session snapshot,
	// ADR 0128 item 1) every split goes to the first one.
	DataTasks int `json:"data_tasks,omitempty"`
}

// DataTaskCount is the number of data tasks of s: DataTasks, or one when it
// is unset.
func (s *StreamSpec) DataTaskCount() int {
	return max(s.DataTasks, 1)
}

// TaskStream is a stream task's dag.json `stream` property: which stream of
// the DAG the task belongs to and its part of the commit protocol.
type TaskStream struct {
	// Name is the stream, a key of DAGSpec.Streams. It is not always the id
	// of the stream's task group: inside a dag.py TaskGroup the group id is
	// prefixed ("load.orders") while Name stays "orders".
	Name string `json:"name"`
	// Role is the part of the commit protocol this task performs.
	Role StreamRole `json:"role"`
	// Index is which data task of the stream this is, from 0 to
	// StreamSpec.DataTaskCount() - 1; only a data task has one. The plan
	// assigns splits by index.
	Index int `json:"index,omitempty"`
}

// StreamSource is what a stream reads: a table or a query over a managed
// connection, exactly one of the two.
type StreamSource struct {
	ConnID string `json:"conn_id"`
	Table  string `json:"table,omitempty"`
	Query  string `json:"query,omitempty"`
}

// StreamTransform is the SQL a stream applies to the rows it read.
type StreamTransform struct {
	SQL string `json:"sql"`
}

// StreamSink is where a stream writes: a path under a managed connection, in
// Format. A warehouse format also names its Table; Path is then where the
// files stage.
type StreamSink struct {
	ConnID      string             `json:"conn_id"`
	Path        string             `json:"path,omitempty"`
	Format      StreamFormat       `json:"format,omitempty"`
	Table       string             `json:"table,omitempty"`
	PartitionBy *StreamPartitionBy `json:"partition_by,omitempty"`
	ClusterBy   []string           `json:"cluster_by,omitempty"`
	// Catalog is the Iceberg REST catalog that publishes the table; nil
	// publishes through the table's own metadata file.
	Catalog *StreamCatalog `json:"catalog,omitempty"`
}

// StreamPartitionBy partitions a warehouse table by a date or timestamp
// column, named as dbt names it; the column's type comes from the rows.
type StreamPartitionBy struct {
	Field       string `json:"field" yaml:"field"`
	Granularity string `json:"granularity,omitempty" yaml:"granularity,omitempty"`
}

// MaxStreamClusterColumns is how many columns BigQuery clusters a table by.
const MaxStreamClusterColumns = 4

// validateLayout checks a warehouse sink's partition_by and cluster_by.
func validateLayout(format StreamFormat, p *StreamPartitionBy, cluster []string) error {
	if p == nil && len(cluster) == 0 {
		return nil
	}
	if format != StreamFormatBigQuery {
		return fmt.Errorf("sink.partition_by and sink.cluster_by are only for format bigquery")
	}
	if p != nil {
		if p.Field == "" {
			return fmt.Errorf("sink.partition_by.field is empty")
		}
		switch p.Granularity {
		case "", "hour", "day", "month", "year":
		default:
			return fmt.Errorf("sink.partition_by.granularity %q is not hour, day, month or year", p.Granularity)
		}
	}
	if len(cluster) > MaxStreamClusterColumns {
		return fmt.Errorf("sink.cluster_by names %d columns; BigQuery clusters by at most %d", len(cluster), MaxStreamClusterColumns)
	}
	for i, c := range cluster {
		if c == "" {
			return fmt.Errorf("sink.cluster_by has an empty column")
		}
		if slices.Contains(cluster[:i], c) {
			return fmt.Errorf("sink.cluster_by names %q twice", c)
		}
	}
	return nil
}

// StreamCatalog is the catalog table a sink publishes through: the
// catalog's managed connection, the namespace levels and the table name.
type StreamCatalog struct {
	ConnID    string   `json:"conn_id"`
	Namespace []string `json:"namespace"`
	Table     string   `json:"table"`
}

// ConnIDs returns the managed connections the stream names: source, sink
// and, when the sink has one, its catalog.
func (s *StreamSpec) ConnIDs() []string {
	ids := []string{s.Source.ConnID, s.Sink.ConnID}
	if s.Sink.Catalog != nil {
		ids = append(ids, s.Sink.Catalog.ConnID)
	}
	return ids
}

// IsEngineTask reports whether the engine runtime runs t (ADR 0126 item 1).
func (t TaskSpec) IsEngineTask() bool { return t.Type == TaskTypeStream }

// HasEngineTasks reports whether any task of d runs on the engine runtime.
func (d *DAGSpec) HasEngineTasks() bool {
	return slices.ContainsFunc(d.Tasks, TaskSpec.IsEngineTask)
}

// CheckEngineTasks refuses a DAG with engine tasks while the operator has
// not enabled them (ADR 0126 item 10). enabled is experimental.engine.
func CheckEngineTasks(enabled bool, d *DAGSpec) error {
	if enabled {
		return nil
	}
	for _, t := range d.Tasks {
		if t.IsEngineTask() {
			return fmt.Errorf("task %q is a %s task, which runs on the experimental engine runtime; "+
				"the server refuses it until the operator sets experimental.engine (DEXAFLOW_EXPERIMENTAL_ENGINE=true)", t.TaskID, t.Type)
		}
	}
	return nil
}

// TaskStreamJSON is the stream spec the agent hands the engine for task t
// (ADR 0126 item 3): its stream's definition with the stream's name and the
// task's role, one JSON object. It is nil for a task that is not a stream
// task.
func (d *DAGSpec) TaskStreamJSON(t TaskSpec) ([]byte, error) {
	if t.Stream == nil {
		return nil, nil
	}
	stream, ok := d.Streams[t.Stream.Name]
	if !ok {
		return nil, fmt.Errorf("task %q names stream %q, which the DAG does not define", t.TaskID, t.Stream.Name)
	}
	b, err := json.Marshal(struct {
		TaskStream
		StreamSpec
	}{*t.Stream, stream})
	if err != nil {
		return nil, fmt.Errorf("encoding the stream of task %q: %w", t.TaskID, err)
	}
	return b, nil
}

// validateStreams checks what the schema cannot: each stream's definition,
// its tasks (one plan, its data tasks, one commit, ADR 0127 item 1), a
// stream property only on a stream task, and connections each task declares
// (ADR 0129 item 5: the engine receives exactly the connections the stream
// names, so both must be declared). It runs in O(streams + tasks x
// (declared connections + dependencies)).
func (d *DAGSpec) validateStreams() error {
	for _, name := range slices.Sorted(maps.Keys(d.Streams)) {
		stream := d.Streams[name]
		if err := stream.validate(); err != nil {
			return fmt.Errorf("stream %q: %w", name, err)
		}
	}
	parts := make(map[string]*streamParts, len(d.Streams))
	for i := range d.Tasks {
		t := &d.Tasks[i]
		if err := d.validateStreamTask(*t); err != nil {
			return err
		}
		if t.Stream == nil {
			continue
		}
		p := parts[t.Stream.Name]
		if p == nil {
			p = &streamParts{}
			parts[t.Stream.Name] = p
		}
		p.add(t)
	}
	for _, name := range slices.Sorted(maps.Keys(d.Streams)) {
		p := parts[name]
		if p == nil {
			p = &streamParts{}
		}
		stream := d.Streams[name]
		if err := p.check(stream.DataTaskCount()); err != nil {
			return fmt.Errorf("stream %q %w", name, err)
		}
	}
	return nil
}

// streamParts are the tasks of one stream, by role.
type streamParts struct {
	plans, commits []*TaskSpec
	data           []*TaskSpec
}

func (p *streamParts) add(t *TaskSpec) {
	switch t.Stream.Role {
	case StreamRolePlan:
		p.plans = append(p.plans, t)
	case StreamRoleData:
		p.data = append(p.data, t)
	case StreamRoleCommit:
		p.commits = append(p.commits, t)
	}
}

// check refuses a stream whose tasks do not form its protocol: one plan,
// exactly n data tasks with the indexes 0 to n - 1 once each, each after the
// plan only and under the default trigger rule, and one commit after its data
// tasks only. Exact upstreams matter: a commit that also waited for a task
// outside the stream could run under none_failed_min_one_success after a
// branch skipped the plan. With more than one data task the commit's trigger
// rule is none_failed_min_one_success, so a data task that skipped itself (no
// split) does not skip the commit, and a failed one still stops it.
func (p *streamParts) check(n int) error {
	if len(p.plans) != 1 || len(p.commits) != 1 || len(p.data) < 1 {
		return fmt.Errorf("needs one plan task, one or more data tasks and one commit task; it has %d, %d and %d",
			len(p.plans), len(p.data), len(p.commits))
	}
	if len(p.data) != n {
		return fmt.Errorf("declares %d data tasks and has %d; set data_tasks to the number of data tasks", n, len(p.data))
	}
	plan, commit := p.plans[0], p.commits[0]
	if plan.Stream.Index != 0 || commit.Stream.Index != 0 {
		return errors.New("has an index on its plan or commit task; only a data task has an index")
	}
	seen := make([]bool, n)
	dataIDs := make(map[string]bool, n)
	for _, t := range p.data {
		i := t.Stream.Index
		if i < 0 || i >= n {
			return fmt.Errorf("data task %q has index %d, outside 0 to %d", t.TaskID, i, n-1)
		}
		if seen[i] {
			return fmt.Errorf("has index %d twice among its data tasks", i)
		}
		seen[i] = true
		dataIDs[t.TaskID] = true
		if err := checkDataTask(t, plan.TaskID); err != nil {
			return err
		}
		if !slices.Contains(commit.DependsOn, t.TaskID) {
			return fmt.Errorf("commit %q waits for every data task; it does not wait for %q", commit.TaskID, t.TaskID)
		}
	}
	for _, dep := range commit.DependsOn {
		if !dataIDs[dep] {
			return fmt.Errorf("commit %q must wait for its data tasks only; it also waits for %q", commit.TaskID, dep)
		}
	}
	return checkCommitRule(commit, n)
}

// checkDataTask refuses a data task that waits for anything but its plan or
// runs under a trigger rule of its own: it must run exactly when the plan
// succeeded, since it reads the plan's return value.
func checkDataTask(t *TaskSpec, plan string) error {
	if !slices.Equal(t.DependsOn, []string{plan}) {
		if !slices.Contains(t.DependsOn, plan) {
			return fmt.Errorf("data task %q must wait for the plan %q", t.TaskID, plan)
		}
		return fmt.Errorf("data task %q must wait for the plan %q only; it waits for %v", t.TaskID, plan, t.DependsOn)
	}
	if t.TriggerRule != "" && t.TriggerRule != TriggerRuleAllSuccess {
		return fmt.Errorf("data task %q has trigger rule %q; a data task runs only when its plan succeeded (all_success)", t.TaskID, t.TriggerRule)
	}
	return nil
}

// checkCommitRule refuses a commit trigger rule that could publish after a
// failed data task, or skip the commit when the plan left a data task
// without work.
func checkCommitRule(commit *TaskSpec, n int) error {
	rule := commit.TriggerRule
	if n == 1 && (rule == "" || rule == TriggerRuleAllSuccess) {
		return nil
	}
	if n > 1 && rule == TriggerRuleNoneFailedMinOneSuccess {
		return nil
	}
	want := TriggerRuleAllSuccess
	if n > 1 {
		want = TriggerRuleNoneFailedMinOneSuccess
	}
	return fmt.Errorf("commit %q has trigger rule %q; with %d data tasks it must be %s", commit.TaskID, rule, n, want)
}

// validateStreamTask checks one task's stream property against the DAG's
// streams.
func (d *DAGSpec) validateStreamTask(t TaskSpec) error {
	if !t.IsEngineTask() {
		if t.Stream != nil {
			return fmt.Errorf("task %q has stream but type %q; only a stream task carries a stream", t.TaskID, t.Type)
		}
		return nil
	}
	if t.Stream == nil {
		return fmt.Errorf("stream task %q has no stream", t.TaskID)
	}
	switch t.Stream.Role {
	case StreamRolePlan, StreamRoleData, StreamRoleCommit:
	default:
		return fmt.Errorf("stream task %q: role %q is not plan, data or commit", t.TaskID, t.Stream.Role)
	}
	stream, ok := d.Streams[t.Stream.Name]
	if !ok {
		return fmt.Errorf("stream task %q names stream %q, which the DAG does not define under streams", t.TaskID, t.Stream.Name)
	}
	declared := t.Connections
	if len(declared) == 0 {
		declared = d.Connections
	}
	for _, id := range stream.ConnIDs() {
		if !slices.Contains(declared, id) {
			return fmt.Errorf("stream task %q uses connection %q, which neither the task nor the DAG declare under connections", t.TaskID, id)
		}
	}
	return nil
}

func (s *StreamSpec) validate() error {
	if err := s.validateEnds(); err != nil {
		return err
	}
	if err := s.validateMode(); err != nil {
		return err
	}
	switch s.OnSchemaChange {
	case "", StreamSchemaFail, StreamSchemaAddColumns, StreamSchemaIgnore, StreamSchemaIgnoreNew:
	default:
		return fmt.Errorf("on_schema_change %q is not fail, add_columns or ignore", s.OnSchemaChange)
	}
	switch s.UnknownTypes {
	case "", StreamUnknownTypesText, StreamUnknownTypesFail:
	default:
		return fmt.Errorf("unknown_types %q is not text or fail", s.UnknownTypes)
	}
	switch s.OnBadValue {
	case "", StreamOnBadValueRescue, StreamOnBadValueFail:
	default:
		return fmt.Errorf("on_bad_value %q is not rescue or fail", s.OnBadValue)
	}
	if s.Transform != nil && s.Transform.SQL == "" {
		return fmt.Errorf("transform.sql is empty")
	}
	if s.DataTasks < 0 || s.DataTasks > MaxStreamDataTasks {
		return fmt.Errorf("data_tasks %d is not between 1 and %d", s.DataTasks, MaxStreamDataTasks)
	}
	return nil
}

func (s *StreamSpec) validateEnds() error {
	if s.Source.ConnID == "" {
		return fmt.Errorf("source.conn_id is empty")
	}
	if (s.Source.Table == "") == (s.Source.Query == "") {
		return fmt.Errorf("source needs exactly one of table or query")
	}
	if s.Sink.ConnID == "" {
		return fmt.Errorf("sink.conn_id is empty")
	}
	if err := s.Sink.validateTarget(); err != nil {
		return err
	}
	if err := s.Sink.validateCatalog(); err != nil {
		return err
	}
	return validateLayout(s.Sink.Format, s.Sink.PartitionBy, s.Sink.ClusterBy)
}

// validateTarget checks the path or table each format writes to.
func (k *StreamSink) validateTarget() error {
	if k.Format == StreamFormatPostgres {
		if k.Path != "" {
			return fmt.Errorf("sink.path is not for format postgres; a postgres sink is its table")
		}
	} else if k.Path == "" {
		return fmt.Errorf("sink.path is empty")
	}
	switch k.Format {
	case "", StreamFormatParquet:
		if k.Table != "" {
			return fmt.Errorf("sink.table is only for format bigquery or postgres; a parquet sink is its path")
		}
	case StreamFormatBigQuery:
		if !ValidStreamTable(k.Table) {
			return fmt.Errorf("sink.table %q is not dataset.table or project.dataset.table", k.Table)
		}
	case StreamFormatPostgres:
		if !ValidPostgresTable(k.Table) {
			return fmt.Errorf("sink.table %q is not schema.table", k.Table)
		}
	default:
		return fmt.Errorf("sink.format %q is not parquet, bigquery or postgres", k.Format)
	}
	return nil
}

// validateCatalog checks the Iceberg REST catalog a Parquet sink
// publishes through, when it names one.
func (k *StreamSink) validateCatalog() error {
	c := k.Catalog
	if c == nil {
		return nil
	}
	if k.Format != "" && k.Format != StreamFormatParquet {
		return fmt.Errorf("sink.catalog is only for format parquet")
	}
	if c.ConnID == "" {
		return fmt.Errorf("sink.catalog.conn_id is empty")
	}
	if len(c.Namespace) == 0 || slices.Contains(c.Namespace, "") {
		return fmt.Errorf("sink.catalog.namespace needs one or more non empty levels")
	}
	if c.Table == "" {
		return fmt.Errorf("sink.catalog.table is empty")
	}
	return nil
}

func (s *StreamSpec) validateMode() error {
	switch s.Mode {
	case "", StreamModeReplace, StreamModeAppend, StreamModeMerge:
	default:
		return fmt.Errorf("mode %q is not replace, append or merge", s.Mode)
	}
	merge := s.Mode == StreamModeMerge
	if merge != (len(s.Key) > 0) {
		return fmt.Errorf("key is required with mode merge and only with it")
	}
	if slices.Contains(s.Key, "") {
		return fmt.Errorf("key has an empty column")
	}
	if s.CursorColumn != "" && (s.Mode == "" || s.Mode == StreamModeReplace) {
		return fmt.Errorf("cursor_column needs mode append or merge: a replace reads everything")
	}
	if lag := s.SafetyLagSeconds; lag != nil {
		if s.CursorColumn == "" {
			return fmt.Errorf("safety_lag_seconds needs cursor_column")
		}
		if *lag < 0 || *lag > MaxStreamSafetyLagSeconds {
			return fmt.Errorf("safety_lag_seconds must be between 0 and ten years (%d)", MaxStreamSafetyLagSeconds)
		}
	}
	return nil
}
