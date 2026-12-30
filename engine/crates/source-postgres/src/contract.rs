//! The types of the connector contract (ADR 0129 item 1) as this source
//! fills them: the request, the plan and its splits. The traits, the view
//! kinds, the estimate and the cost are the engine core's
//! ([`dexaflow_engine_core::Source`]). Everything a plan fixes is
//! serializable, because the plan task writes it to the stream's manifest
//! and the data task reads it back.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use arrow_schema::{Field, Schema, SchemaRef};
use dexaflow_engine_core::{Cursor, SOURCE_TYPE_KEY, SourcePlan};
pub use dexaflow_engine_core::{Estimate, SourceCost, ViewKind};
use serde::{Deserialize, Serialize};

use crate::sql::TableRef;
use crate::types::Decoder;

/// A relation the source can read, with its columns.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Relation {
    /// The relation.
    pub table: TableRef,
    /// `table`, `partitioned_table`, `view`, `materialized_view` or
    /// `foreign_table`.
    pub kind: String,
    /// Columns in order.
    pub columns: Vec<DiscoveredColumn>,
}

/// A column as discovery sees it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiscoveredColumn {
    /// Name.
    pub name: String,
    /// Type as Postgres prints it, modifiers included.
    pub source_type: String,
    /// The decoder of the type table, or why there is none and which cast
    /// would work.
    pub mapping: std::result::Result<Decoder, String>,
}

/// One column of a plan: what the source has and what the read produces.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlannedColumn {
    /// Name.
    pub name: String,
    /// Type of the source column as Postgres prints it, before any cast.
    pub source_type: String,
    /// Type OID of the source column.
    pub source_oid: u32,
    /// Type modifier of the source column.
    pub source_typmod: i32,
    /// Type OID of the value the read receives, after the cast if any.
    pub type_oid: u32,
    /// Type modifier of the value the read receives.
    pub typmod: i32,
    /// The cast the stream named, as written, or `text` for a column read
    /// as text.
    pub cast: Option<String>,
    /// How the values are decoded.
    pub decoder: Decoder,
    /// The type table has no mapping for the source type, so the read casts
    /// the column to text and the field names the source type.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub as_text: bool,
}

/// The schema a plan fixed (ADR 0128 item 7).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlannedSchema {
    /// Columns in read order.
    pub columns: Vec<PlannedColumn>,
    /// Every read ends with the `_rescued_data` column, so a row with a
    /// value its column cannot hold is kept.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub rescue: bool,
}

impl PlannedSchema {
    /// The Arrow schema of every batch a read of this plan produces, known
    /// before any split is read: a data task opens its sink writer with it,
    /// also when its plan has no split.
    #[must_use]
    pub fn arrow_schema(&self) -> SchemaRef {
        Arc::new(Schema::new(
            self.columns
                .iter()
                .map(|c| {
                    let field = c.decoder.field(&c.name);
                    if c.as_text {
                        field.with_metadata(HashMap::from([(
                            SOURCE_TYPE_KEY.to_owned(),
                            c.source_type.clone(),
                        )]))
                    } else {
                        field
                    }
                })
                .chain(self.rescue.then(|| {
                    Field::new(
                        crate::decode::RESCUED_DATA,
                        arrow_schema::DataType::Utf8,
                        true,
                    )
                }))
                .collect::<Vec<_>>(),
        ))
    }
}

/// What a new plan does when the source schema differs from the previous
/// plan's (ADR 0128 item 7).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnSchemaChange {
    /// Any difference fails the plan.
    #[default]
    Fail,
    /// New columns are read too; any other difference fails.
    AddColumns,
    /// New columns are left out; any other difference fails.
    IgnoreNew,
}

/// A cursor value, in the unit of its column.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "type", content = "value")]
pub enum CursorValue {
    /// An integer column.
    Integer(i64),
    /// A `timestamp` column, in microseconds since 1970-01-01 as written.
    Timestamp(i64),
    /// A `timestamptz` column, in microseconds since 1970-01-01 UTC.
    TimestampTz(i64),
}

impl CursorValue {
    /// The value as the sink stores it: a small JSON object naming the kind,
    /// so a value read back is never compared with one of another column
    /// type.
    #[must_use]
    pub fn to_cursor(self) -> Cursor {
        // Serializing a tagged enum of integers cannot fail.
        Cursor(serde_json::to_string(&self).unwrap_or_default())
    }

    /// The value a sink stored with [`CursorValue::to_cursor`].
    ///
    /// # Errors
    ///
    /// [`crate::Error::InvalidRequest`] when the stored text is not a cursor
    /// of this source, as when a stream's source changed under its sink.
    pub fn from_cursor(cursor: &Cursor) -> crate::Result<Self> {
        serde_json::from_str(&cursor.0).map_err(|e| {
            crate::Error::InvalidRequest(format!(
                "the sink's cursor {:?} is not a Postgres cursor: {e}",
                cursor.0
            ))
        })
    }
}

/// How a stream reads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "mode")]
pub enum Mode {
    /// Every row, every run.
    FullRefresh,
    /// Rows past the previous bound (ADR 0128 item 3).
    Incremental {
        /// Cursor column.
        cursor: String,
        /// The longest a source transaction may stay open.
        safety_lag: Duration,
        /// The bound the previous run committed, if any.
        previous_bound: Option<CursorValue>,
    },
}

/// What a plan does with a column whose type has no mapping in the type
/// table (ADR 0128 item 6, amendment of 2026-12-30).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UnknownTypes {
    /// The read casts the column to `text`, the server's own rendering.
    #[default]
    Text,
    /// The plan fails, naming the column and a cast that works.
    Fail,
}

/// What a read does with a value its column cannot hold (ADR 0128 item 6,
/// amendment of 2026-12-30).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnBadValue {
    /// The row is kept, the column is null and the value's text goes to
    /// the `_rescued_data` column.
    #[default]
    Rescue,
    /// The read fails, naming the column and the row.
    Fail,
}

/// A stream's request to plan a read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanRequest {
    /// The relation.
    pub table: TableRef,
    /// Columns to read, in order; all columns when `None`.
    pub columns: Option<Vec<String>>,
    /// Casts by column name.
    pub casts: BTreeMap<String, String>,
    /// Full refresh or incremental.
    pub mode: Mode,
    /// Schema policy against `previous_schema`.
    pub on_schema_change: OnSchemaChange,
    /// The schema the previous plan of this stream recorded.
    pub previous_schema: Option<PlannedSchema>,
    /// The column names of the table the sink has published, when the
    /// stream's columns are the source's (no transform). Without a
    /// `previous_schema`, the schema policy is applied to them by name: a
    /// column they hold and the source lost fails the plan, and one the
    /// source gained follows `on_schema_change`. A type change is for the
    /// sink to refuse, as it knows what its table holds.
    #[serde(default)]
    pub previous_columns: Option<Vec<String>>,
    /// An integer column with a btree index to cut key ranges on, for
    /// relations without block ranges and for bounded windows. Its value must
    /// not change under update, as a primary key's does not. Unset, an
    /// incremental stream's integer cursor is the split key.
    pub split_key: Option<String>,
    /// A query to read instead of `table` (`source.query` of a stream).
    /// Not supported yet: a plan with one is refused, and the error says to
    /// read a view that holds the query instead, which keeps the schema
    /// checks, the lock and the splits of a relation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub query: Option<String>,
    /// The read is spread over separate data tasks (ADR 0126 item 11): an
    /// incremental read plans a bounded window even when one snapshot would
    /// fit, since a snapshot cannot cross pods.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub spread: bool,
    /// What the plan does with a column the type table has no mapping for.
    #[serde(default)]
    pub unknown_types: UnknownTypes,
    /// Columns read as text whatever their type, as a column the type
    /// table has no mapping for is: for a type the sink cannot hold.
    #[serde(default, skip_serializing_if = "std::collections::BTreeSet::is_empty")]
    pub text_columns: std::collections::BTreeSet<String>,
    /// What a read does with a value its column cannot hold.
    #[serde(default)]
    pub on_bad_value: OnBadValue,
}

/// Limits of one connection (ADR 0128 items 2 and 4).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConnectionLimits {
    /// Most connections a data task opens: the slots of the connection's
    /// pool it takes.
    pub max_connections: usize,
    /// Longest a snapshot may pin the source.
    pub max_snapshot_age: Duration,
    /// Bytes per second one connection is assumed to read, for estimates.
    pub read_bytes_per_second: u64,
    /// Size of one split a plan aims at.
    pub target_split_bytes: u64,
}

impl Default for ConnectionLimits {
    fn default() -> Self {
        Self {
            max_connections: 4,
            max_snapshot_age: Duration::from_mins(30),
            read_bytes_per_second: 32 << 20,
            target_split_bytes: 1 << 30,
        }
    }
}

/// A cursor window: exclusive at the bottom, inclusive at the top.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Window {
    /// Cursor column.
    pub column: String,
    /// Rows strictly above this value, or every row when `None`.
    pub lower_exclusive: Option<CursorValue>,
    /// Rows at or below this value. This is the bound the stream commits.
    pub upper_inclusive: CursorValue,
}

/// One unit of reading.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "split")]
pub enum Split {
    /// The whole relation.
    Whole,
    /// A range of heap blocks, read by TID range scan: `start` inclusive,
    /// `end` exclusive, `None` to the end of the relation.
    Blocks {
        /// First block.
        start: u32,
        /// Block after the last, or open.
        end: Option<u32>,
    },
    /// A range of an indexed integer key: `low` inclusive, `high`
    /// exclusive, `None` open.
    KeyRange {
        /// Key column.
        column: String,
        /// Lowest key, or open.
        low: Option<i64>,
        /// Key after the highest, or open.
        high: Option<i64>,
    },
}

/// What a plan fixed for every read of the stream.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Plan {
    /// The relation.
    pub table: TableRef,
    /// The schema every read must find.
    pub schema: PlannedSchema,
    /// The view kind.
    pub view: ViewKind,
    /// The cursor window of an incremental stream. `None` for a full refresh,
    /// or when the source has no row yet.
    pub window: Option<Window>,
    /// The splits. Empty when there is nothing to read.
    pub splits: Vec<Split>,
    /// Data tasks the view allows: 1 for a session snapshot.
    pub max_data_tasks: usize,
    /// Most connections one data task opens: the slots it takes in the
    /// connection's pool (ADR 0128 item 4).
    pub connections: usize,
    /// The size estimate the choices came from.
    pub estimate: Estimate,
    /// Why the splits are what they are, for the task log.
    pub split_reason: String,
    /// CPU the source spent on planning.
    pub planning_cost: SourceCost,
}

impl SourcePlan for Plan {
    type Split = Split;

    fn view(&self) -> ViewKind {
        self.view
    }

    fn splits(&self) -> &[Split] {
        &self.splits
    }

    fn max_data_tasks(&self) -> usize {
        self.max_data_tasks
    }

    fn connections(&self) -> usize {
        self.connections
    }

    fn estimate(&self) -> Estimate {
        self.estimate
    }

    fn planning_cost(&self) -> SourceCost {
        self.planning_cost
    }

    fn bound(&self) -> Option<Cursor> {
        self.window.as_ref().map(|w| w.upper_inclusive.to_cursor())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plans_round_trip_through_json() {
        let plan = Plan {
            table: TableRef::new("public", "t"),
            schema: PlannedSchema {
                columns: vec![PlannedColumn {
                    name: "id".into(),
                    source_type: "bigint".into(),
                    source_oid: 20,
                    source_typmod: -1,
                    type_oid: 20,
                    typmod: -1,
                    cast: None,
                    decoder: Decoder::Int64,
                    as_text: false,
                }],
                rescue: true,
            },
            view: ViewKind::BoundedWindow,
            window: Some(Window {
                column: "updated_at".into(),
                lower_exclusive: None,
                upper_inclusive: CursorValue::TimestampTz(5),
            }),
            splits: vec![
                Split::Whole,
                Split::Blocks {
                    start: 0,
                    end: Some(10),
                },
                Split::KeyRange {
                    column: "id".into(),
                    low: None,
                    high: Some(3),
                },
            ],
            max_data_tasks: 4,
            connections: 4,
            estimate: Estimate {
                bytes: 1,
                rows: 2,
                seconds: 3,
            },
            split_reason: "r".into(),
            planning_cost: SourceCost {
                statements: 3,
                ..SourceCost::default()
            },
        };
        let json = serde_json::to_string(&plan).unwrap();
        assert!(json.contains(r#""split":"blocks""#), "{json}");
        assert!(
            json.contains(r#""type":"timestamp_tz","value":5"#),
            "{json}"
        );
        let back: Plan = serde_json::from_str(&json).unwrap();
        assert_eq!(back, plan);
        // What the drivers read through the core contract.
        assert_eq!(SourcePlan::view(&plan), ViewKind::BoundedWindow);
        assert_eq!(SourcePlan::splits(&plan), plan.splits.as_slice());
        assert_eq!(SourcePlan::max_data_tasks(&plan), plan.max_data_tasks);
        assert_eq!(SourcePlan::connections(&plan), plan.connections);
        assert_eq!(SourcePlan::estimate(&plan), plan.estimate);
        assert_eq!(SourcePlan::planning_cost(&plan), plan.planning_cost);
    }

    #[test]
    fn defaults_are_conservative() {
        let l = ConnectionLimits::default();
        assert_eq!(l.max_connections, 4);
        assert_eq!(l.max_snapshot_age, Duration::from_mins(30));
        assert_eq!(OnSchemaChange::default(), OnSchemaChange::Fail);
    }

    #[test]
    fn cursor_values_round_trip_through_the_sink_text() {
        for v in [
            CursorValue::Integer(-3),
            CursorValue::Timestamp(i64::MAX),
            CursorValue::TimestampTz(i64::MIN),
        ] {
            assert_eq!(CursorValue::from_cursor(&v.to_cursor()).unwrap(), v);
        }
        assert_eq!(
            CursorValue::Integer(7).to_cursor(),
            Cursor(r#"{"type":"integer","value":7}"#.into())
        );
        assert!(CursorValue::from_cursor(&Cursor("7".into())).is_err());
    }

    #[test]
    fn the_bound_is_the_window_top() {
        let mut plan: Plan = serde_json::from_str(
            r#"{"table":{"schema":"s","name":"t"},"schema":{"columns":[]},"view":"bounded_window",
                "window":null,"splits":[],"max_data_tasks":1,"connections":0,
                "estimate":{"bytes":0,"rows":0,"seconds":0},"split_reason":"",
                "planning_cost":{"user_seconds":0.0,"system_seconds":0.0,"statements":0,"unmeasured_connections":0}}"#,
        )
        .unwrap();
        assert_eq!(SourcePlan::bound(&plan), None);
        plan.window = Some(Window {
            column: "c".into(),
            lower_exclusive: None,
            upper_inclusive: CursorValue::Integer(9),
        });
        assert_eq!(
            SourcePlan::bound(&plan),
            Some(CursorValue::Integer(9).to_cursor())
        );
    }

    #[test]
    fn cursor_values_order_within_a_kind() {
        assert!(CursorValue::Integer(1) < CursorValue::Integer(2));
        assert!(CursorValue::TimestampTz(-1) < CursorValue::TimestampTz(0));
    }

    #[test]
    fn a_plans_arrow_schema_is_the_schema_its_reads_produce() {
        let columns = vec![
            PlannedColumn {
                name: "id".into(),
                source_type: "bigint".into(),
                source_oid: 20,
                source_typmod: -1,
                type_oid: 20,
                typmod: -1,
                cast: None,
                decoder: Decoder::Int64,
                as_text: false,
            },
            PlannedColumn {
                name: "note".into(),
                source_type: "text".into(),
                source_oid: 25,
                source_typmod: -1,
                type_oid: 25,
                typmod: -1,
                cast: None,
                decoder: Decoder::Text,
                as_text: false,
            },
        ];
        let schema = PlannedSchema {
            columns,
            rescue: false,
        };
        let decoded = crate::decode::CopyDecoder::new(
            &schema
                .columns
                .iter()
                .map(|c| crate::decode::DecodeColumn {
                    name: c.name.clone(),
                    decoder: c.decoder.clone(),
                })
                .collect::<Vec<_>>(),
            crate::decode::BatchLimits::default(),
        )
        .unwrap()
        .schema();
        assert_eq!(schema.arrow_schema(), decoded);
        assert_eq!(schema.arrow_schema().fields().len(), 2);
    }
}
