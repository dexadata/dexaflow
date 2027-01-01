//! The return values of the three stream tasks (ADR 0127 items 2 and 4).
//!
//! A stream's tasks talk to each other only through the values the control
//! plane records for them: the plan task returns its generation and the
//! connector's plan, each data task returns the location of its done marker,
//! and the commit task reads both. The agent hands a task the recorded
//! values of the tasks it depends on in the task file's `upstream` map, so a
//! retried or superseded attempt is never read: the control plane records
//! only the live attempt's push.

use std::collections::BTreeMap;

use dexaflow_engine_core::{Cursor, Expected, Generation, LoadMode};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// The shape of the values below. A change an older engine would misread
/// raises it.
pub const VALUE_VERSION: u32 = 1;

/// What a stream task returns, tagged by its role.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "dexaflow_stream", rename_all = "snake_case")]
pub enum Output {
    /// The plan task's value.
    Plan(PlanOutput),
    /// A data task's value.
    Data(DataOutput),
    /// The commit task's value.
    Commit(CommitOutput),
}

/// A plan value of an older engine, without `publish`, published.
const fn publishes() -> bool {
    true
}

/// The plan task's value: everything the data and commit tasks of its
/// generation need, and nothing that could change between their attempts.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PlanOutput {
    /// Always [`VALUE_VERSION`].
    pub version: u32,
    /// The stream.
    pub stream: String,
    /// The generation this plan starts.
    pub generation: Generation,
    /// How the commit publishes.
    pub mode: LoadMode,
    /// The publish's precondition, read from the sink by this plan.
    pub expected: Expected,
    /// The cursor the commit stores, for an incremental stream.
    pub cursor_to: Option<Cursor>,
    /// The cursor column, which the commit records with the sink's head.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor_column: Option<String>,
    /// The key a merge matches rows on, which the commit records in the
    /// stream identity. Empty for every other mode.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unique_key: Vec<String>,
    /// Whether the generation publishes. An incremental run with nothing
    /// past the stored cursor publishes nothing, so its data and commit
    /// tasks skip. Absent in a value of an older engine: it published.
    #[serde(default = "publishes")]
    pub publish: bool,
    /// The connector's plan: view, schema and splits.
    pub source: Value,
    /// Splits in the plan.
    pub splits: usize,
    /// The splits of each data task, by data task index: fixed by the plan
    /// so every data task and retry of the generation reads the same share
    /// (the static fan out of ADR 0126 item 11).
    pub assignment: Vec<Vec<usize>>,
    /// Rows the source estimated.
    pub rows_estimate: u64,
    /// Bytes the source estimated.
    pub bytes_estimate: u64,
    /// Columns read as the source's text because the source or the sink
    /// has no type for them (ADR 0128 item 6), as `name (source type)`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub text_columns: Vec<String>,
    /// The Iceberg table schema every data task of the generation writes
    /// under (field ids by name, the next ids for new columns), fixed here
    /// so no data task reads the table head. Absent in a value of an older
    /// engine: the files take ids by position.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub table_schema: Option<String>,
}

/// A data task's value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DataOutput {
    /// Always [`VALUE_VERSION`].
    pub version: u32,
    /// The stream.
    pub stream: String,
    /// Which data task of the stream wrote it.
    pub index: u32,
    /// The done marker's location, which the commit task reads.
    pub marker: String,
    /// Rows written.
    pub rows: u64,
    /// Files written.
    pub files: u64,
    /// Bytes written.
    pub bytes: u64,
    /// Values its column could not hold that the read kept in
    /// `_rescued_data`, by column (ADR 0128 item 6). Absent when none.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub rescued: std::collections::BTreeMap<String, u64>,
}

/// The commit task's value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitOutput {
    /// Always [`VALUE_VERSION`].
    pub version: u32,
    /// The stream.
    pub stream: String,
    /// The commit id of the generation.
    pub commit_id: String,
    /// `applied`, or `already_applied` when an earlier attempt published.
    pub outcome: String,
    /// Rows of the generation.
    pub rows: u64,
    /// Staged objects deleted after the publish.
    pub cleaned: u64,
}

/// Why the upstream values of a task cannot be used.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpstreamError(pub String);

impl std::fmt::Display for UpstreamError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// The values of one stream among a task's upstream values: its plan, and
/// the data outputs in task id order. Values of other tasks (a task before
/// the stream in a `dag.py`, another stream) are skipped.
#[derive(Debug, Clone, PartialEq)]
pub struct Upstream {
    /// The stream's plan.
    pub plan: PlanOutput,
    /// The stream's data outputs, by task id.
    pub data: Vec<(String, DataOutput)>,
}

impl Upstream {
    /// Reads the values of `stream` from `values`, the task file's
    /// `upstream` map.
    ///
    /// # Errors
    ///
    /// When there is no plan value of the stream, or more than one, or a
    /// value of the stream has another version.
    pub fn of(stream: &str, values: &BTreeMap<String, Value>) -> Result<Self, UpstreamError> {
        let mut plan = None;
        let mut data = Vec::new();
        for (task, value) in values {
            // A value of another task is skipped; one tagged as a stream
            // value that does not decode is an error, so a newer or broken
            // shape never reads as a missing value.
            let out = match serde_json::from_value::<Output>(value.clone()) {
                Ok(out) => out,
                Err(_) if value.get("dexaflow_stream").is_none() => continue,
                Err(e) => {
                    return Err(UpstreamError(format!(
                        "the value of {task} is a stream value this engine cannot read: {e}"
                    )));
                }
            };
            match out {
                Output::Plan(p) if p.stream == stream => {
                    check_version(task, p.version)?;
                    if plan.replace(p).is_some() {
                        return Err(UpstreamError(format!(
                            "stream {stream} has two plan values upstream"
                        )));
                    }
                }
                Output::Data(d) if d.stream == stream => {
                    check_version(task, d.version)?;
                    data.push((task.clone(), d));
                }
                _ => {}
            }
        }
        let plan = plan.ok_or_else(|| {
            UpstreamError(format!(
                "no plan value of stream {stream} upstream: the plan task did not \
                 return one, or the agent did not hand it over"
            ))
        })?;
        Ok(Self { plan, data })
    }
}

fn check_version(task: &str, version: u32) -> Result<(), UpstreamError> {
    if version == VALUE_VERSION {
        Ok(())
    } else {
        Err(UpstreamError(format!(
            "the value of {task} has version {version}; this engine reads version {VALUE_VERSION}"
        )))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, reason = "test fixtures")]
mod tests {
    use super::*;

    fn plan(stream: &str) -> PlanOutput {
        PlanOutput {
            version: VALUE_VERSION,
            stream: stream.into(),
            generation: Generation {
                run_id: "r".into(),
                plan_try: 1,
                plan_epoch: 2,
            },
            mode: LoadMode::Replace,
            cursor_column: None,
            unique_key: Vec::new(),
            expected: Expected::Replaces(None),
            cursor_to: None,
            publish: true,
            source: serde_json::json!({"splits": []}),
            splits: 0,
            assignment: vec![vec![]],
            rows_estimate: 0,
            bytes_estimate: 0,
            text_columns: Vec::new(),
            table_schema: None,
        }
    }

    fn data(stream: &str, marker: &str) -> DataOutput {
        DataOutput {
            version: VALUE_VERSION,
            stream: stream.into(),
            index: 0,
            marker: marker.into(),
            rows: 3,
            files: 1,
            bytes: 10,
            rescued: std::collections::BTreeMap::new(),
        }
    }

    fn map(entries: &[(&str, Output)]) -> BTreeMap<String, Value> {
        entries
            .iter()
            .map(|(k, v)| ((*k).to_owned(), serde_json::to_value(v).unwrap()))
            .collect()
    }

    #[test]
    fn values_round_trip_with_their_role_tag() {
        let v = serde_json::to_value(Output::Data(data("orders", "m"))).unwrap();
        assert_eq!(v["dexaflow_stream"], "data");
        assert_eq!(
            serde_json::from_value::<Output>(v).unwrap(),
            Output::Data(data("orders", "m"))
        );
    }

    #[test]
    fn reads_the_plan_and_the_data_of_its_stream_only() {
        let values = map(&[
            ("orders.plan", Output::Plan(plan("orders"))),
            ("orders.data", Output::Data(data("orders", "m1"))),
            ("users.plan", Output::Plan(plan("users"))),
            ("users.data", Output::Data(data("users", "m2"))),
        ]);
        let mut values = values;
        values.insert("prepare".into(), serde_json::json!("ready"));
        values.insert("other".into(), serde_json::json!({"rows": 1}));
        let up = Upstream::of("orders", &values).unwrap();
        assert_eq!(up.plan, plan("orders"));
        assert_eq!(
            up.data,
            vec![("orders.data".to_owned(), data("orders", "m1"))]
        );
    }

    #[test]
    fn a_tagged_value_that_does_not_decode_is_an_error_not_a_gap() {
        let mut values = map(&[("orders.plan", Output::Plan(plan("orders")))]);
        values.insert(
            "orders.data".into(),
            serde_json::json!({"dexaflow_stream": "data", "stream": "orders"}),
        );
        values.insert("other".into(), serde_json::json!({"x": 1}));
        let e = Upstream::of("orders", &values).unwrap_err();
        assert!(
            e.0.starts_with("the value of orders.data is a stream value this engine cannot read"),
            "{e}"
        );
    }

    #[test]
    fn refuses_no_plan_two_plans_and_another_version() {
        let none = map(&[("orders.data", Output::Data(data("orders", "m")))]);
        assert!(
            Upstream::of("orders", &none)
                .unwrap_err()
                .0
                .contains("no plan value")
        );
        let two = map(&[
            ("a", Output::Plan(plan("orders"))),
            ("b", Output::Plan(plan("orders"))),
        ]);
        assert!(
            Upstream::of("orders", &two)
                .unwrap_err()
                .0
                .contains("two plan values")
        );
        let mut old = plan("orders");
        old.version = 9;
        let old = map(&[("orders.plan", Output::Plan(old))]);
        assert!(
            Upstream::of("orders", &old)
                .unwrap_err()
                .0
                .contains("version 9")
        );
    }

    #[test]
    fn a_plan_value_without_publish_is_one_that_publishes() {
        let mut v = serde_json::to_value(plan("orders")).unwrap();
        v.as_object_mut().unwrap().remove("publish");
        assert!(serde_json::from_value::<PlanOutput>(v).unwrap().publish);
    }
}
