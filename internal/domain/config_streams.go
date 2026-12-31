package domain

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"
)

// ErrInvalidStream marks a streams: entry of dexaflow.yaml that the schema
// accepts but that cannot compile (ADR 0126): two transform forms at once, a
// path outside the project, a merge without a key.
var ErrInvalidStream = errors.New("invalid stream")

// StreamConfig is one entry of the streams: section of dexaflow.yaml (ADR
// 0126, Dexa Engine): extract from a source, apply an optional SQL transform,
// load into a sink. The map key is the stream's name, which names its task
// group and prefixes its plan, data and commit task ids. Experimental: the
// compiler refuses a stream unless DEXAFLOW_EXPERIMENTAL_ENGINE is set.
type StreamConfig struct {
	// Source is where the stream reads.
	Source StreamSourceConfig `json:"source" yaml:"source"`
	// Transform is the optional SQL applied to the rows read. A stream may
	// also take its SQL from the file streams/<name>.sql next to
	// dexaflow.yaml; declaring both is an error.
	Transform *StreamTransformConfig `json:"transform,omitempty" yaml:"transform,omitempty"`
	// Sink is where the stream loads.
	Sink StreamSinkConfig `json:"sink" yaml:"sink"`
	// Mode is the load mode (ADR 0127 item 11): replace (the default),
	// append or merge.
	Mode StreamMode `json:"mode,omitempty" yaml:"mode,omitempty"`
	// UniqueKey lists the columns a merge matches rows on, as dbt names it
	// (ADR 0134). Required by merge and refused by the other modes.
	UniqueKey []string `json:"unique_key,omitempty" yaml:"unique_key,omitempty"`
	// Key is the earlier name of UniqueKey, still accepted; a stream sets
	// one of the two.
	Key []string `json:"key,omitempty" yaml:"key,omitempty"`
	// CursorColumn makes the stream incremental (ADR 0128 item 3): each run
	// reads the rows past the cursor the previous run committed.
	CursorColumn string `json:"cursor_column,omitempty" yaml:"cursor_column,omitempty"`
	// SafetyLagSeconds is the longest time a source transaction may stay
	// open (ADR 0128 item 3). Only with CursorColumn.
	SafetyLagSeconds *int `json:"safety_lag_seconds,omitempty" yaml:"safety_lag_seconds,omitempty"`
	// OnSchemaChange is what a new plan does with a changed source schema
	// (ADR 0128 item 7): fail (the default), add_columns or ignore (dbt's
	// name, ADR 0134; ignore_new is still accepted).
	OnSchemaChange StreamSchemaChange `json:"on_schema_change,omitempty" yaml:"on_schema_change,omitempty"`
	// UnknownTypes is what a plan does with a column type that has no
	// mapping in the source's or the sink's type table (ADR 0128 item 6):
	// text (the default) reads it as the source's own text, fail refuses it.
	UnknownTypes StreamUnknownTypes `json:"unknown_types,omitempty" yaml:"unknown_types,omitempty"`
	// OnBadValue is what a read does with a value its column cannot hold
	// (ADR 0128 item 6): rescue keeps the row and puts the value's text in
	// the _rescued_data column, fail stops the read. Absent is the source's
	// default, fail for Postgres.
	OnBadValue StreamOnBadValue `json:"on_bad_value,omitempty" yaml:"on_bad_value,omitempty"`
	// DataTasks is how many data tasks read the stream in parallel, fixed at
	// compile time (ADR 0126 item 11): 1 (the default) to MaxStreamDataTasks.
	// The plan spreads its splits over them, a data task with no split skips
	// itself, and a source view that cannot cross pods reads on the first
	// one only (ADR 0128 item 1).
	DataTasks int `json:"data_tasks,omitempty" yaml:"data_tasks,omitempty"`
}

// StreamSourceConfig names the managed connection a stream reads and what it
// reads there: a table or a query, exactly one.
type StreamSourceConfig struct {
	Connection string `json:"connection" yaml:"connection"`
	Table      string `json:"table,omitempty" yaml:"table,omitempty"`
	Query      string `json:"query,omitempty" yaml:"query,omitempty"`
}

// StreamTransformConfig is a stream's SQL, written inline (SQL) or in a file
// relative to dexaflow.yaml (SQLFile), never both.
type StreamTransformConfig struct {
	SQL     string `json:"sql,omitempty" yaml:"sql,omitempty"`
	SQLFile string `json:"sql_file,omitempty" yaml:"sql_file,omitempty"`
}

// StreamSinkConfig names the managed connection a stream loads into, the
// location inside it and the format; a warehouse format also names the
// table, and the location is then where the files stage.
type StreamSinkConfig struct {
	Connection string       `json:"connection" yaml:"connection"`
	Path       string       `json:"path,omitempty" yaml:"path,omitempty"`
	Format     StreamFormat `json:"format,omitempty" yaml:"format,omitempty"`
	Table      string       `json:"table,omitempty" yaml:"table,omitempty"`
	// PartitionBy and ClusterBy lay out a warehouse table when the first
	// load creates it, with dbt's names for the same settings.
	PartitionBy *StreamPartitionBy `json:"partition_by,omitempty" yaml:"partition_by,omitempty"`
	ClusterBy   []string           `json:"cluster_by,omitempty" yaml:"cluster_by,omitempty"`
	// Catalog publishes the table through an Iceberg REST catalog instead
	// of its own metadata file (ADR 0127, amendment of 2026-12-30).
	Catalog *StreamCatalogConfig `json:"catalog,omitempty" yaml:"catalog,omitempty"`
}

// StreamCatalogConfig names the Iceberg REST catalog a sink publishes
// through and the table in it. Namespace levels are separated by dots.
type StreamCatalogConfig struct {
	Connection string `json:"connection" yaml:"connection"`
	Namespace  string `json:"namespace" yaml:"namespace"`
	Table      string `json:"table" yaml:"table"`
}

// MergeKey is the stream's merge key, from unique_key or its earlier name
// key.
func (s *StreamConfig) MergeKey() []string {
	if len(s.UniqueKey) > 0 {
		return s.UniqueKey
	}
	return s.Key
}

// StreamNames returns the names of the declared streams in sorted order, so
// every walk over the map, and every error it reports, is the same from one
// compile to the next.
func (c *DexaflowConfig) StreamNames() []string {
	return slices.Sorted(maps.Keys(c.Streams))
}

// validateStreams checks what the schema cannot say about a stream: one
// transform form, a sql_file inside the project, a key for merge only, a
// safety lag only with a cursor. Each error names the field as
// streams.<name>.<field>.
func (c *DexaflowConfig) validateStreams() error {
	for _, name := range c.StreamNames() {
		s := c.Streams[name]
		if s == nil {
			return fmt.Errorf("%w: streams.%s is empty; it needs a source and a sink", ErrInvalidStream, name)
		}
		if err := s.validate("streams." + name); err != nil {
			return err
		}
	}
	return nil
}

// validate checks the fields each format needs: a path for a format that
// stages files, a table for a warehouse or database table.
func (k *StreamSinkConfig) validate(field string) error {
	switch k.Format {
	case StreamFormatBigQuery:
		if k.Table == "" {
			return fmt.Errorf("%w: %s.sink.table is required with format bigquery (dataset.table or project.dataset.table)", ErrInvalidStream, field)
		}
	case StreamFormatPostgres:
		if k.Table == "" {
			return fmt.Errorf("%w: %s.sink.table is required with format postgres (schema.table)", ErrInvalidStream, field)
		}
		if k.Path != "" {
			return fmt.Errorf("%w: %s.sink.path applies only to formats parquet and bigquery; a postgres sink is its table", ErrInvalidStream, field)
		}
		return nil
	default:
		if k.Table != "" {
			return fmt.Errorf("%w: %s.sink.table applies only to formats bigquery and postgres", ErrInvalidStream, field)
		}
	}
	if k.Path == "" {
		return fmt.Errorf("%w: %s.sink.path is required with format %s", ErrInvalidStream, field, orParquet(k.Format))
	}
	return nil
}

func orParquet(f StreamFormat) StreamFormat {
	if f == "" {
		return StreamFormatParquet
	}
	return f
}

func (s *StreamConfig) validate(field string) error {
	if err := s.validateTransform(field); err != nil {
		return err
	}
	if err := s.validateSink(field); err != nil {
		return err
	}
	return s.validateMode(field)
}

// validateTransform refuses a transform with both forms of SQL, or a SQL
// file outside the project.
func (s *StreamConfig) validateTransform(field string) error {
	if s.Transform == nil {
		return nil
	}
	if s.Transform.SQL != "" && s.Transform.SQLFile != "" {
		return fmt.Errorf("%w: %s.transform sets both sql and sql_file; keep one", ErrInvalidStream, field)
	}
	if s.Transform.SQLFile != "" {
		if _, problem := pathOutsideProject(s.Transform.SQLFile); problem != pathContained {
			return fmt.Errorf("%w: %s.transform.sql_file %q must be a path inside the directory holding dexaflow.yaml",
				ErrInvalidStream, field, s.Transform.SQLFile)
		}
	}
	return nil
}

// validateSink refuses a sink without the fields its format needs, and a
// layout the format cannot take.
func (s *StreamConfig) validateSink(field string) error {
	if err := s.Sink.validate(field); err != nil {
		return err
	}
	if err := validateLayout(s.Sink.Format, s.Sink.PartitionBy, s.Sink.ClusterBy); err != nil {
		return fmt.Errorf("%w: %s.%w", ErrInvalidStream, field, err)
	}
	return nil
}

// validateMode refuses a key, cursor column or safety lag the stream's mode
// does not use.
func (s *StreamConfig) validateMode(field string) error {
	if len(s.Key) > 0 && len(s.UniqueKey) > 0 {
		return fmt.Errorf("%w: %s sets both key and unique_key; keep unique_key", ErrInvalidStream, field)
	}
	keyName := "unique_key"
	if len(s.Key) > 0 {
		keyName = "key"
	}
	merge := s.Mode == StreamModeMerge
	if merge && len(s.MergeKey()) == 0 {
		return fmt.Errorf("%w: %s.unique_key is required when mode is merge", ErrInvalidStream, field)
	}
	if !merge && len(s.MergeKey()) > 0 {
		return fmt.Errorf("%w: %s.%s applies only to mode merge", ErrInvalidStream, field, keyName)
	}
	if s.CursorColumn != "" && (s.Mode == "" || s.Mode == StreamModeReplace) {
		return fmt.Errorf("%w: %s.cursor_column needs mode append or merge; a replace reads the whole source each run", ErrInvalidStream, field)
	}
	if s.SafetyLagSeconds != nil && s.CursorColumn == "" {
		return fmt.Errorf("%w: %s.safety_lag_seconds needs cursor_column", ErrInvalidStream, field)
	}
	return nil
}

// DAGConfig is the dag: block of dexaflow.yaml: the DAG fields of a project
// whose DAG is its streams (#2948), which has no DAG file to declare them.
type DAGConfig struct {
	// Schedule is a cron expression or a preset such as @daily; nil runs on
	// demand.
	Schedule *string `json:"schedule,omitempty" yaml:"schedule,omitempty"`
	// StartDate is YYYY-MM-DD (midnight UTC) or an RFC 3339 timestamp.
	StartDate string `json:"start_date,omitempty" yaml:"start_date,omitempty"`
	// Catchup runs the missed schedule slots; nil is false.
	Catchup *bool `json:"catchup,omitempty" yaml:"catchup,omitempty"`
	// MaxActiveRuns is the active run limit; zero takes the streams default.
	MaxActiveRuns int `json:"max_active_runs,omitempty" yaml:"max_active_runs,omitempty"`
}

// validateDAGFields refuses a dag.start_date that is not a date or a
// timestamp, so the error names the dexaflow.yaml field instead of the
// compiled dag.json.
func (c *DexaflowConfig) validateDAGFields() error {
	if c.DAG == nil || c.DAG.StartDate == "" {
		return nil
	}
	if _, err := NormalizeStartDate(c.DAG.StartDate); err != nil {
		return fmt.Errorf("dag.start_date %q: %w", c.DAG.StartDate, err)
	}
	return nil
}

// NormalizeStartDate turns a dexaflow.yaml start_date, a date (2026-01-31)
// or an RFC 3339 timestamp, into the RFC 3339 UTC timestamp dag.json
// carries. A bare date is midnight UTC, as Airflow reads a naive date.
func NormalizeStartDate(v string) (string, error) {
	if t, err := time.Parse(time.DateOnly, v); err == nil {
		return t.UTC().Format(time.RFC3339), nil
	}
	t, err := time.Parse(time.RFC3339, v)
	if err != nil {
		return "", errors.New("is neither a date (YYYY-MM-DD) nor an RFC 3339 timestamp")
	}
	return t.UTC().Format(time.RFC3339), nil
}
