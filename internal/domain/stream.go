package domain

import (
	"fmt"
	"slices"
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
	// StreamSchemaIgnoreNew reads the planned columns and leaves new ones out.
	StreamSchemaIgnoreNew StreamSchemaChange = "ignore_new"
)

// StreamFormat is the file format of a file sink. Empty means
// StreamFormatParquet.
type StreamFormat string

// StreamFormatParquet is Apache Parquet, the first sink format (ADR 0129
// item 8).
const StreamFormatParquet StreamFormat = "parquet"

// MaxStreamSafetyLagSeconds bounds SafetyLagSeconds (ten years), the same
// bound the time sensors use.
const MaxStreamSafetyLagSeconds = MaxTimeWaitSeconds

// StreamSpec is a stream task's dag.json `stream` property. The compiler
// writes it from the `streams` section of dexaflow.yaml; the agent hands it
// to the engine unchanged. It carries connection ids, never credentials.
type StreamSpec struct {
	// Name is the stream's name, also the id of its task group.
	Name string `json:"name"`
	// Role is the part of the commit protocol this task performs.
	Role StreamRole `json:"role"`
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
// Format.
type StreamSink struct {
	ConnID string       `json:"conn_id"`
	Path   string       `json:"path"`
	Format StreamFormat `json:"format,omitempty"`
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

// validateStreams checks what the schema cannot: a stream spec only on a
// stream task, one source shape, the mode's companions, and connections the
// task declares (ADR 0129 item 5: the engine receives exactly the
// connections the stream names, so both must be declared).
func (d *DAGSpec) validateStreams() error {
	for _, t := range d.Tasks {
		if !t.IsEngineTask() {
			if t.Stream != nil {
				return fmt.Errorf("task %q has stream but type %q; only a stream task carries a stream", t.TaskID, t.Type)
			}
			continue
		}
		if t.Stream == nil {
			return fmt.Errorf("stream task %q has no stream", t.TaskID)
		}
		if err := t.Stream.validate(); err != nil {
			return fmt.Errorf("stream task %q: %w", t.TaskID, err)
		}
		declared := t.Connections
		if len(declared) == 0 {
			declared = d.Connections
		}
		for _, id := range []string{t.Stream.Source.ConnID, t.Stream.Sink.ConnID} {
			if !slices.Contains(declared, id) {
				return fmt.Errorf("stream task %q uses connection %q, which neither the task nor the DAG declare under connections", t.TaskID, id)
			}
		}
	}
	return nil
}

func (s *StreamSpec) validate() error {
	if s.Name == "" {
		return fmt.Errorf("stream name is empty")
	}
	switch s.Role {
	case StreamRolePlan, StreamRoleData, StreamRoleCommit:
	default:
		return fmt.Errorf("role %q is not plan, data or commit", s.Role)
	}
	if err := s.validateEnds(); err != nil {
		return err
	}
	if err := s.validateMode(); err != nil {
		return err
	}
	switch s.OnSchemaChange {
	case "", StreamSchemaFail, StreamSchemaAddColumns, StreamSchemaIgnoreNew:
	default:
		return fmt.Errorf("on_schema_change %q is not fail, add_columns or ignore_new", s.OnSchemaChange)
	}
	if s.Transform != nil && s.Transform.SQL == "" {
		return fmt.Errorf("transform.sql is empty")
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
	if s.Sink.Path == "" {
		return fmt.Errorf("sink.path is empty")
	}
	if s.Sink.Format != "" && s.Sink.Format != StreamFormatParquet {
		return fmt.Errorf("sink.format %q is not parquet", s.Sink.Format)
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
