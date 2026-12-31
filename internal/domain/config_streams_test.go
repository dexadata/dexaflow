package domain

import (
	"errors"
	"slices"
	"strings"
	"testing"
)

func validStream() *StreamConfig {
	return &StreamConfig{
		Source: StreamSourceConfig{Connection: "pg", Table: "public.orders"},
		Sink:   StreamSinkConfig{Connection: "lake", Path: "orders/", Format: "parquet"},
	}
}

func streamsConfig(s *StreamConfig) *DexaflowConfig {
	return &DexaflowConfig{DagID: "orders", Streams: map[string]*StreamConfig{"orders": s}}
}

func TestStreamConfigValidates(t *testing.T) {
	if err := streamsConfig(validStream()).Validate(); err != nil {
		t.Fatalf("valid stream rejected: %v", err)
	}
}

func TestStreamConfigAcceptsABigQuerySink(t *testing.T) {
	for _, table := range []string{"lake.orders", "acme-data.lake.orders"} {
		s := validStream()
		s.Sink.Format, s.Sink.Table = StreamFormatBigQuery, table
		if err := streamsConfig(s).Validate(); err != nil {
			t.Fatalf("%s: %v", table, err)
		}
	}
}

// dbt's names are accepted beside ours (ADR 0134): unique_key for key, and
// on_schema_change ignore for ignore_new.
func TestStreamConfigAcceptsDbtNames(t *testing.T) {
	s := validStream()
	s.Mode = StreamModeMerge
	s.UniqueKey = []string{"id"}
	s.OnSchemaChange = StreamSchemaIgnore
	if err := streamsConfig(s).Validate(); err != nil {
		t.Fatal(err)
	}
	if got := s.MergeKey(); !slices.Equal(got, []string{"id"}) {
		t.Fatalf("MergeKey() = %v", got)
	}
	s.UniqueKey, s.Key = nil, []string{"k"}
	if got := s.MergeKey(); !slices.Equal(got, []string{"k"}) {
		t.Fatalf("MergeKey() = %v", got)
	}
}

func TestStreamConfigAcceptsABigQueryLayout(t *testing.T) {
	s := validStream()
	s.Sink.Format, s.Sink.Table = StreamFormatBigQuery, "lake.orders"
	s.Sink.PartitionBy = &StreamPartitionBy{Field: "created_at", Granularity: "hour"}
	s.Sink.ClusterBy = []string{"customer_id", "status", "region", "id"}
	if err := streamsConfig(s).Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestStreamConfigAcceptsAPostgresTable(t *testing.T) {
	s := validStream()
	s.Sink.Format, s.Sink.Path, s.Sink.Table = StreamFormatPostgres, "", "analytics.orders"
	s.Mode, s.Key = StreamModeMerge, []string{"id"}
	if err := streamsConfig(s).Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestStreamConfigAcceptsAppendWithCursor(t *testing.T) {
	lag := MaxStreamSafetyLagSeconds
	s := validStream()
	s.Mode = StreamModeAppend
	s.CursorColumn = "updated_at"
	s.SafetyLagSeconds = &lag
	if err := streamsConfig(s).Validate(); err != nil {
		t.Fatalf("valid stream rejected: %v", err)
	}
}

func TestStreamConfigAcceptsEveryOptionalField(t *testing.T) {
	lag := 300
	s := validStream()
	s.Source = StreamSourceConfig{Connection: "pg", Query: "select * from orders"}
	s.Transform = &StreamTransformConfig{SQL: "select id from input"}
	s.Mode = StreamModeMerge
	s.Key = []string{"id"}
	s.CursorColumn = "updated_at"
	s.SafetyLagSeconds = &lag
	s.OnSchemaChange = "add_columns"
	s.UnknownTypes = StreamUnknownTypesFail
	s.OnBadValue = StreamOnBadValueRescue
	s.DataTasks = MaxStreamDataTasks
	s.Sink.Catalog = &StreamCatalogConfig{Connection: "lake_catalog", Namespace: "sales.raw", Table: "orders"}
	if err := streamsConfig(s).Validate(); err != nil {
		t.Fatalf("valid stream rejected: %v", err)
	}
}

// Each refusal names the field, as streams.<name>.<field> or the schema's
// instance location, so the author knows what to change.
func TestStreamConfigRefusalsNameTheField(t *testing.T) {
	lag := 10
	cases := []struct {
		name   string
		mutate func(*StreamConfig)
		want   string
	}{
		{"no source connection", func(s *StreamConfig) { s.Source.Connection = "" }, "/streams/orders/source"},
		{"no table nor query", func(s *StreamConfig) { s.Source.Table = "" }, "/streams/orders/source"},
		{"table and query", func(s *StreamConfig) { s.Source.Query = "select 1" }, "/streams/orders/source"},
		{"no sink connection", func(s *StreamConfig) { s.Sink.Connection = "" }, "/streams/orders/sink"},
		{"unknown format", func(s *StreamConfig) { s.Sink.Format = "csv" }, "/streams/orders/sink/format"},
		{"unknown mode", func(s *StreamConfig) { s.Mode = "upsert" }, "/streams/orders/mode"},
		{"unknown schema policy", func(s *StreamConfig) { s.OnSchemaChange = "drop" }, "/streams/orders/on_schema_change"},
		{"unknown type policy", func(s *StreamConfig) { s.UnknownTypes = "skip" }, "/streams/orders/unknown_types"},
		{"unknown bad value policy", func(s *StreamConfig) { s.OnBadValue = "drop" }, "/streams/orders/on_bad_value"},
		{"negative lag", func(s *StreamConfig) {
			s.Mode = StreamModeAppend
			s.CursorColumn = "u"
			n := -1
			s.SafetyLagSeconds = &n
		}, "/streams/orders/safety_lag_seconds"},
		{"empty transform", func(s *StreamConfig) { s.Transform = &StreamTransformConfig{} }, "/streams/orders/transform"},
		{"sql and sql_file", func(s *StreamConfig) {
			s.Transform = &StreamTransformConfig{SQL: "select 1", SQLFile: "t.sql"}
		}, "streams.orders.transform sets both sql and sql_file"},
		{"sql_file outside", func(s *StreamConfig) {
			s.Transform = &StreamTransformConfig{SQLFile: "../t.sql"}
		}, "streams.orders.transform.sql_file"},
		{"sql_file absolute", func(s *StreamConfig) {
			s.Transform = &StreamTransformConfig{SQLFile: "/etc/t.sql"}
		}, "streams.orders.transform.sql_file"},
		{"merge without key", func(s *StreamConfig) { s.Mode = StreamModeMerge }, "streams.orders.unique_key is required"},
		{"key without merge", func(s *StreamConfig) { s.Mode = StreamModeAppend; s.Key = []string{"id"} }, "streams.orders.key applies only"},
		{"key with default mode", func(s *StreamConfig) { s.Key = []string{"id"} }, "streams.orders.key applies only"},
		{"no sink path", func(s *StreamConfig) { s.Sink.Path = "" }, "streams.orders.sink.path is required"},
		{"catalog without table", func(s *StreamConfig) {
			s.Sink.Catalog = &StreamCatalogConfig{Connection: "c", Namespace: "sales"}
		}, "/streams/orders/sink/catalog"},
		{"catalog with an empty namespace level", func(s *StreamConfig) {
			s.Sink.Catalog = &StreamCatalogConfig{Connection: "c", Namespace: "sales..raw", Table: "t"}
		}, "/streams/orders/sink/catalog/namespace"},
		{"catalog without connection", func(s *StreamConfig) {
			s.Sink.Catalog = &StreamCatalogConfig{Namespace: "sales", Table: "t"}
		}, "/streams/orders/sink/catalog"},
		{"postgres without table", func(s *StreamConfig) {
			s.Sink.Format, s.Sink.Path = StreamFormatPostgres, ""
		}, "streams.orders.sink.table is required"},
		{"postgres with a path", func(s *StreamConfig) {
			s.Sink.Format, s.Sink.Table = StreamFormatPostgres, "public.orders"
		}, "streams.orders.sink.path applies only"},
		{"postgres table without schema", func(s *StreamConfig) {
			s.Sink.Format, s.Sink.Path, s.Sink.Table = StreamFormatPostgres, "", "orders"
		}, "/streams/orders/sink/table"},
		{"lag too large", func(s *StreamConfig) {
			s.Mode = StreamModeAppend
			s.CursorColumn = "u"
			n := MaxStreamSafetyLagSeconds + 1
			s.SafetyLagSeconds = &n
		}, "/streams/orders/safety_lag_seconds"},
		{"cursor with default mode", func(s *StreamConfig) { s.CursorColumn = "u" }, "streams.orders.cursor_column needs mode append or merge"},
		{"cursor with replace", func(s *StreamConfig) { s.Mode = StreamModeReplace; s.CursorColumn = "u" }, "streams.orders.cursor_column needs mode append or merge"},
		{"lag without cursor", func(s *StreamConfig) { s.SafetyLagSeconds = &lag }, "streams.orders.safety_lag_seconds needs cursor_column"},
		{"bigquery without table", func(s *StreamConfig) { s.Sink.Format = StreamFormatBigQuery }, "streams.orders.sink.table is required"},
		{"table on parquet", func(s *StreamConfig) { s.Sink.Table = "lake.orders" }, "streams.orders.sink.table applies only"},
		{"bad bigquery table", func(s *StreamConfig) {
			s.Sink.Format, s.Sink.Table = StreamFormatBigQuery, "lake.orders;drop"
		}, "/streams/orders/sink/table"},
		{"cluster on parquet", func(s *StreamConfig) { s.Sink.ClusterBy = []string{"id"} }, "streams.orders.sink.partition_by and sink.cluster_by are only for format bigquery"},
		{"partition on parquet", func(s *StreamConfig) {
			s.Sink.PartitionBy = &StreamPartitionBy{Field: "at"}
		}, "streams.orders.sink.partition_by and sink.cluster_by are only for format bigquery"},
		{"unknown granularity", func(s *StreamConfig) {
			s.Sink.Format, s.Sink.Table = StreamFormatBigQuery, "lake.orders"
			s.Sink.PartitionBy = &StreamPartitionBy{Field: "at", Granularity: "week"}
		}, "/streams/orders/sink/partition_by/granularity"},
		{"five cluster columns", func(s *StreamConfig) {
			s.Sink.Format, s.Sink.Table = StreamFormatBigQuery, "lake.orders"
			s.Sink.ClusterBy = []string{"a", "b", "c", "d", "e"}
		}, "/streams/orders/sink/cluster_by"},
		{"key and unique_key", func(s *StreamConfig) {
			s.Mode, s.Key, s.UniqueKey = StreamModeMerge, []string{"id"}, []string{"id"}
		}, "streams.orders sets both key and unique_key"},
		{"unique_key without merge", func(s *StreamConfig) { s.UniqueKey = []string{"id"} }, "streams.orders.unique_key applies only to mode merge"},
		{"negative data tasks", func(s *StreamConfig) { s.DataTasks = -1 }, "/streams/orders/data_tasks"},
		{"too many data tasks", func(s *StreamConfig) { s.DataTasks = MaxStreamDataTasks + 1 }, "/streams/orders/data_tasks"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := validStream()
			tc.mutate(s)
			err := streamsConfig(s).Validate()
			if err == nil {
				t.Fatal("expected a refusal")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not name %q", err, tc.want)
			}
		})
	}
}

func TestStreamConfigRefusesBadName(t *testing.T) {
	c := &DexaflowConfig{DagID: "d", Streams: map[string]*StreamConfig{"a.b": validStream()}}
	if err := c.Validate(); err == nil {
		t.Fatal("a stream name with a dot must be refused: it is a task group id")
	}
}

func TestStreamConfigRefusesNilEntry(t *testing.T) {
	c := &DexaflowConfig{DagID: "d", Streams: map[string]*StreamConfig{"orders": nil}}
	err := c.validateStreams()
	if !errors.Is(err, ErrInvalidStream) || !strings.Contains(err.Error(), "streams.orders") {
		t.Fatalf("want ErrInvalidStream naming streams.orders, got %v", err)
	}
}

// Several bad streams always report the same one, the first by name.
func TestStreamConfigReportsFirstBadStreamByName(t *testing.T) {
	bad := func() *StreamConfig { s := validStream(); s.Mode = StreamModeMerge; return s }
	c := &DexaflowConfig{DagID: "d", Streams: map[string]*StreamConfig{"zeta": bad(), "alpha": bad(), "mid": validStream()}}
	for range 20 {
		if err := c.validateStreams(); err == nil || !strings.Contains(err.Error(), "streams.alpha.") {
			t.Fatalf("want streams.alpha first, got %v", err)
		}
	}
}

func TestDAGBlockValidates(t *testing.T) {
	sched := "@daily"
	off := false
	c := &DexaflowConfig{DagID: "d", DAG: &DAGConfig{Schedule: &sched, StartDate: "2026-01-31", Catchup: &off, MaxActiveRuns: 2}}
	if err := c.Validate(); err != nil {
		t.Fatalf("valid dag: block rejected: %v", err)
	}
}

func TestDAGBlockRefusals(t *testing.T) {
	cases := map[string]struct {
		c    *DexaflowConfig
		want string
	}{
		"bad start_date": {&DexaflowConfig{DagID: "d", DAG: &DAGConfig{StartDate: "yesterday"}}, "dag.start_date"},
		"zero runs":      {&DexaflowConfig{DagID: "d", DAG: &DAGConfig{MaxActiveRuns: -1}}, "/dag/max_active_runs"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			err := tc.c.Validate()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("want an error naming %q, got %v", tc.want, err)
			}
		})
	}
}

func TestNormalizeStartDate(t *testing.T) {
	cases := map[string]string{
		"2026-01-31":                "2026-01-31T00:00:00Z",
		"2026-01-31T06:30:00Z":      "2026-01-31T06:30:00Z",
		"2026-01-31T06:30:00-03:00": "2026-01-31T09:30:00Z",
	}
	for in, want := range cases {
		got, err := NormalizeStartDate(in)
		if err != nil || got != want {
			t.Errorf("NormalizeStartDate(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	for _, bad := range []string{"", "2026-13-01", "31/01/2026", "2026-01-31 06:30"} {
		if _, err := NormalizeStartDate(bad); err == nil {
			t.Errorf("NormalizeStartDate(%q) accepted", bad)
		}
	}
}

func TestStreamNamesSorted(t *testing.T) {
	c := &DexaflowConfig{Streams: map[string]*StreamConfig{"b": nil, "a": nil, "c": nil}}
	if got := strings.Join(c.StreamNames(), ","); got != "a,b,c" {
		t.Fatalf("StreamNames = %s", got)
	}
}
