//! A captured table that changes its columns: what the sink's table
//! keeps, what it is asked to take, and when the table is held.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unused_async_trait_impl,
    clippy::similar_names,
    clippy::type_complexity,
    reason = "a test fails on the first unexpected result"
)]

mod support;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use arrow_array::{ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use dexaflow_engine_commit::{LoadRequest, LoadRequests, OnSchemaChange, OnTableError};
use dexaflow_engine_core::{Error, LogEvent, LogTable, OP, StreamHeadStore, UNCHANGED};
use support::{Script, lake, rows, run, script, source_schema, task};

fn begin(position: u64) -> LogEvent {
    LogEvent::Begin {
        position: position.to_string(),
        commit_micros: None,
        xid: None,
    }
}

fn commit(position: u64) -> LogEvent {
    LogEvent::Commit {
        position: position.to_string(),
    }
}

fn change(table: &str, ids: &[i64]) -> LogEvent {
    LogEvent::Rows {
        table: table.to_owned(),
        batch: rows(ids),
    }
}

/// A shape of `table` with the given source columns, keyed by `id`.
fn shape(table: &str, columns: &[(&str, DataType)]) -> LogEvent {
    let fields: Vec<Field> = columns
        .iter()
        .map(|(name, kind)| Field::new(*name, kind.clone(), *name != "id"))
        .collect();
    LogEvent::Table(LogTable {
        table: table.to_owned(),
        schema: Arc::new(Schema::new(fields)),
        key: vec!["id".to_owned()],
    })
}

fn first(table: &str) -> LogEvent {
    LogEvent::Table(LogTable {
        table: table.to_owned(),
        schema: source_schema(),
        key: vec!["id".to_owned()],
    })
}

/// Insert rows of `table` with the given source columns.
fn with(table: &str, columns: Vec<(&str, ArrayRef)>) -> LogEvent {
    let len = columns[0].1.len();
    let mut fields = Vec::new();
    let mut arrays = Vec::new();
    for (name, array) in columns {
        fields.push(Field::new(name, array.data_type().clone(), name != "id"));
        arrays.push(array);
    }
    fields.push(Field::new(OP, DataType::Utf8, false));
    fields.push(Field::new(UNCHANGED, DataType::Utf8, true));
    arrays.push(Arc::new(StringArray::from(vec!["insert"; len])));
    arrays.push(Arc::new(StringArray::from(vec![None::<&str>; len])));
    LogEvent::Rows {
        table: table.to_owned(),
        batch: RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap(),
    }
}

fn longs(values: &[i64]) -> ArrayRef {
    Arc::new(Int64Array::from(values.to_vec()))
}

fn raw(events: Vec<LogEvent>) -> Script {
    let mut s = script(Vec::new());
    s.raw = Some(events);
    s
}

fn ids(changes: &[(i64, i64, String, String, Option<String>)]) -> Vec<i64> {
    changes.iter().map(|c| c.1).collect()
}

#[tokio::test]
async fn a_dropped_column_stays_in_the_sink_and_takes_nulls() {
    let mut s = raw(vec![
        first("a"),
        first("b"),
        begin(10),
        change("a", &[1]),
        commit(10),
        shape("a", &[("id", DataType::Int64)]),
        begin(20),
        with("a", vec![("id", longs(&[2]))]),
        change("b", &[1]),
        commit(20),
    ]);
    let lake = lake();
    run(&s, &lake, &lake.head(), &task(1, 1000)).await.unwrap();
    assert_eq!(ids(&lake.changes("a").await), [1, 2]);
    assert_eq!(lake.texts("a", "v").await, [Some("x".to_owned()), None]);
    let head = lake.table_head("a").await;
    // The sink's table did not change: same version, both columns.
    assert_eq!(head.schema_version, 1);
    let names: Vec<&str> = head.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["id", "v"]);
    assert!(lake.head().read().await.unwrap().unwrap().0.held.is_empty());

    // An attempt that only ever sees the table without the column fits it
    // to what the head records.
    s.raw = Some(vec![
        shape("a", &[("id", DataType::Int64)]),
        begin(30),
        with("a", vec![("id", longs(&[3]))]),
        commit(30),
    ]);
    run(&s, &lake, &lake.head(), &task(2, 1000)).await.unwrap();
    assert_eq!(ids(&lake.changes("a").await), [1, 2, 3]);
    assert_eq!(
        lake.texts("a", "v").await,
        [Some("x".to_owned()), None, None]
    );
    assert_eq!(lake.table_head("a").await.columns, head.columns);
}

#[tokio::test]
async fn a_narrower_type_is_cast_to_the_one_the_sink_has() {
    let narrow: ArrayRef = Arc::new(Int32Array::from(vec![2]));
    let s = raw(vec![
        first("a"),
        begin(10),
        change("a", &[1]),
        commit(10),
        shape("a", &[("id", DataType::Int32), ("v", DataType::Utf8)]),
        begin(20),
        with(
            "a",
            vec![
                ("id", narrow),
                ("v", Arc::new(StringArray::from(vec![Some("y")]))),
            ],
        ),
        commit(20),
    ]);
    let lake = lake();
    run(&s, &lake, &lake.head(), &task(1, 1000)).await.unwrap();
    assert_eq!(ids(&lake.changes("a").await), [1, 2]);
    assert_eq!(
        lake.texts("a", "v").await,
        [Some("x".to_owned()), Some("y".to_owned())]
    );
    assert_eq!(lake.table_head("a").await.columns[0].kind, "Int64");
}

fn wider(table: &str) -> LogEvent {
    shape(
        table,
        &[
            ("id", DataType::Int64),
            ("v", DataType::Utf8),
            ("w", DataType::Int64),
        ],
    )
}

fn wide_rows(table: &str, id: i64) -> LogEvent {
    with(
        table,
        vec![
            ("id", longs(&[id])),
            ("v", Arc::new(StringArray::from(vec![Some("x")]))),
            ("w", longs(&[7])),
        ],
    )
}

#[tokio::test]
async fn a_table_nothing_was_published_of_takes_the_shape_it_has_now() {
    let s = raw(vec![
        first("a"),
        wider("a"),
        begin(10),
        wide_rows("a", 1),
        commit(10),
    ]);
    let lake = lake();
    run(&s, &lake, &lake.head(), &task(1, 1000)).await.unwrap();
    assert_eq!(ids(&lake.changes("a").await), [1]);
    let head = lake.table_head("a").await;
    assert_eq!(head.columns.len(), 3);
    assert_eq!(head.schema_version, 1);
}

/// A table that gets a new column after its first rows were published.
fn new_column_after_ten(wider: LogEvent) -> Script {
    raw(vec![
        first("a"),
        first("b"),
        begin(10),
        change("a", &[1]),
        change("b", &[1]),
        commit(10),
        begin(20),
        change("b", &[2]),
        wider,
        wide_rows("a", 2),
        commit(20),
        begin(30),
        wide_rows("a", 3),
        change("b", &[3]),
        commit(30),
    ])
}

/// The shape of a table with a number column `n` of the given type.
fn numbered(table: &str, n: DataType) -> LogEvent {
    shape(
        table,
        &[("id", DataType::Int64), ("v", DataType::Utf8), ("n", n)],
    )
}

fn numbered_rows(table: &str, id: i64, n: ArrayRef) -> LogEvent {
    with(
        table,
        vec![
            ("id", longs(&[id])),
            ("v", Arc::new(StringArray::from(vec![Some("x")]))),
            ("n", n),
        ],
    )
}

fn long_rows(table: &str, id: i64) -> LogEvent {
    numbered_rows(table, id, longs(&[7]))
}

/// A table whose column gets a wider type after its first rows were
/// published. The sink of these tests adds columns to a table it
/// published and changes no type.
fn wider_type_after_ten() -> Script {
    raw(vec![
        numbered("a", DataType::Int32),
        first("b"),
        begin(10),
        numbered_rows("a", 1, Arc::new(Int32Array::from(vec![7]))),
        change("b", &[1]),
        commit(10),
        begin(20),
        change("b", &[2]),
        numbered("a", DataType::Int64),
        long_rows("a", 2),
        commit(20),
        begin(30),
        long_rows("a", 3),
        change("b", &[3]),
        commit(30),
    ])
}

#[tokio::test]
async fn a_change_the_sink_cannot_make_holds_the_table_with_the_sinks_reason() {
    let s = wider_type_after_ten();
    let lake = lake();
    run(&s, &lake, &lake.head(), &task(1, 1000)).await.unwrap();
    // The rows of the shape before are published, and the other table
    // goes on.
    assert_eq!(ids(&lake.changes("a").await), [1]);
    assert_eq!(ids(&lake.changes("b").await), [1, 2, 3]);
    let head = lake.head().read().await.unwrap().unwrap().0;
    assert_eq!(head.position, "30");
    // The reason names the column and says it is the sink that cannot
    // take it, not a fault at the source.
    let hold = &head.held["a"];
    assert!(
        hold.reason.contains("of another type: n") && hold.reason.contains("the sink only adds"),
        "{}",
        hold.reason
    );
    assert_eq!(hold.at, "10");
    assert_eq!(lake.table_head("a").await.schema_version, 1);
}

#[tokio::test]
async fn a_new_column_the_sink_can_add_is_added_to_its_table() {
    let s = new_column_after_ten(wider("a"));
    let lake = lake();
    run(&s, &lake, &lake.head(), &task(1, 1000)).await.unwrap();
    assert_eq!(ids(&lake.changes("a").await), [1, 2, 3]);
    assert_eq!(ids(&lake.changes("b").await), [1, 2, 3]);
    let head = lake.head().read().await.unwrap().unwrap().0;
    assert_eq!(head.position, "30");
    assert!(head.held.is_empty(), "{:?}", head.held);
    let table = lake.table_head("a").await;
    assert_eq!(table.schema_version, 2);
    let names: Vec<&str> = table.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["id", "v", "w"]);

    // A later attempt knows the table only as it is now, and writes
    // into the table the sink changed.
    let s = raw(vec![wider("a"), begin(40), wide_rows("a", 4), commit(40)]);
    run(&s, &lake, &lake.head(), &task(2, 1000)).await.unwrap();
    assert_eq!(ids(&lake.changes("a").await), [1, 2, 3, 4]);
    assert_eq!(lake.table_head("a").await.schema_version, 2);
}

#[tokio::test]
async fn a_strict_stream_fails_on_a_change_the_sink_cannot_make() {
    let s = wider_type_after_ten();
    let lake = lake();
    let mut strict = task(1, 1000);
    strict.on_table_error = OnTableError::FailStream;
    let got = run(&s, &lake, &lake.head(), &strict).await;
    assert!(
        matches!(&got, Err(Error::Invalid(m)) if m.contains("table a cannot go on")),
        "{got:?}"
    );
}

#[derive(Debug, Default)]
struct Asked(Mutex<BTreeMap<String, LoadRequest>>);

impl LoadRequests for Asked {
    fn request(&self, table: &str) -> Option<LoadRequest> {
        self.0.lock().unwrap().get(table).copied()
    }
}

#[tokio::test]
async fn a_table_held_for_its_shape_is_held_again_while_the_sink_cannot_take_it() {
    let s = wider_type_after_ten();
    let lake = lake();
    run(&s, &lake, &lake.head(), &task(1, 1000)).await.unwrap();
    let asked = Arc::new(Asked::default());
    asked.0.lock().unwrap().insert(
        "a".to_owned(),
        LoadRequest {
            number: 4,
            stop: false,
        },
    );
    let mut again = task(2, 1000);
    again.loads = Some(asked);
    let mut events = s.raw.clone().unwrap();
    events.extend([begin(40), long_rows("a", 4), commit(40)]);
    let s = raw(events);
    run(&s, &lake, &lake.head(), &again).await.unwrap();
    assert_eq!(ids(&lake.changes("a").await), [1]);
    let head = lake.head().read().await.unwrap().unwrap().0;
    assert_eq!(head.position, "40");
    let hold = &head.held["a"];
    assert!(
        hold.reason.contains("the sink only adds"),
        "{}",
        hold.reason
    );
    // The request was taken: only a later one asks again.
    assert_eq!(hold.request, 4);
}

#[tokio::test]
async fn another_type_holds_the_table_and_names_the_column() {
    let s = raw(vec![
        first("a"),
        begin(10),
        change("a", &[1]),
        commit(10),
        shape("a", &[("id", DataType::Int64), ("v", DataType::Int64)]),
        begin(20),
        with("a", vec![("id", longs(&[2])), ("v", longs(&[5]))]),
        commit(20),
    ]);
    let lake = lake();
    run(&s, &lake, &lake.head(), &task(1, 1000)).await.unwrap();
    assert_eq!(ids(&lake.changes("a").await), [1]);
    let head = lake.head().read().await.unwrap().unwrap().0;
    assert_eq!(
        head.held["a"].reason,
        "column v changed type from Utf8 to Int64"
    );
}

#[tokio::test]
async fn a_stream_that_takes_no_change_holds_the_table_on_a_dropped_column() {
    let s = raw(vec![
        first("a"),
        begin(10),
        change("a", &[1]),
        commit(10),
        shape("a", &[("id", DataType::Int64)]),
        begin(20),
        with("a", vec![("id", longs(&[2]))]),
        commit(20),
    ]);
    let lake = lake();
    let mut strict = task(1, 1000);
    strict.on_schema_change = OnSchemaChange::Fail;
    run(&s, &lake, &lake.head(), &strict).await.unwrap();
    assert_eq!(ids(&lake.changes("a").await), [1]);
    let head = lake.head().read().await.unwrap().unwrap().0;
    assert_eq!(head.held["a"].reason, "column v is no longer in the source");
}

#[tokio::test]
async fn a_change_after_rows_in_one_transaction_follows_when_the_sink_table_stays() {
    // A dropped column: the sink's table is the same, so the rows of both
    // shapes are one transaction of one publish.
    let s = raw(vec![
        first("a"),
        begin(10),
        change("a", &[1]),
        shape("a", &[("id", DataType::Int64)]),
        with("a", vec![("id", longs(&[2]))]),
        commit(10),
    ]);
    let lake = lake();
    run(&s, &lake, &lake.head(), &task(1, 1000)).await.unwrap();
    assert_eq!(ids(&lake.changes("a").await), [1, 2]);
    assert_eq!(lake.texts("a", "v").await, [Some("x".to_owned()), None]);

    // A new column changes the sink's table: the rows the transaction
    // staged cannot be published alone, so the table is held.
    let s = raw(vec![
        first("a"),
        first("b"),
        begin(10),
        change("a", &[1]),
        change("b", &[1]),
        wider("a"),
        wide_rows("a", 2),
        commit(10),
    ]);
    let lake = support::lake();
    run(&s, &lake, &lake.head(), &task(1, 1000)).await.unwrap();
    assert_eq!(lake.rows("a").await, 0);
    assert_eq!(ids(&lake.changes("b").await), [1]);
    let head = lake.head().read().await.unwrap().unwrap().0;
    assert_eq!(
        head.held["a"].reason,
        "its shape changed inside a transaction that already changed its rows"
    );
}

#[tokio::test]
async fn a_table_that_comes_back_in_a_shape_the_sink_cannot_take_is_held_again() {
    let s = wider_type_after_ten();
    let lake = lake();
    run(&s, &lake, &lake.head(), &task(1, 1000)).await.unwrap();
    let asked = Arc::new(Asked::default());
    asked.0.lock().unwrap().insert(
        "a".to_owned(),
        LoadRequest {
            number: 4,
            stop: false,
        },
    );
    let mut again = task(2, 1000);
    again.loads = Some(asked);
    // The reader of this attempt knows the table only as it is now: no
    // later shape comes to fit it again.
    let s = raw(vec![
        numbered("a", DataType::Int64),
        first("b"),
        begin(40),
        long_rows("a", 4),
        commit(40),
    ]);
    run(&s, &lake, &lake.head(), &again).await.unwrap();
    assert_eq!(ids(&lake.changes("a").await), [1]);
    let head = lake.head().read().await.unwrap().unwrap().0;
    let hold = &head.held["a"];
    assert!(
        hold.reason.contains("the sink only adds"),
        "{}",
        hold.reason
    );
    assert_eq!(hold.request, 4);
}

#[tokio::test]
async fn a_table_that_changed_between_attempts_is_fitted_to_what_the_sink_holds() {
    let lake = lake();
    let before = raw(vec![
        first("a"),
        first("b"),
        begin(10),
        change("a", &[1]),
        commit(10),
    ]);
    run(&before, &lake, &lake.head(), &task(1, 1000))
        .await
        .unwrap();
    // The next attempt sees only the shape the table has now.
    let now = raw(vec![
        shape("a", &[("id", DataType::Int64), ("v", DataType::Int64)]),
        first("b"),
        begin(20),
        with("a", vec![("id", longs(&[2])), ("v", longs(&[5]))]),
        commit(20),
    ]);
    run(&now, &lake, &lake.head(), &task(2, 1000))
        .await
        .unwrap();
    assert_eq!(ids(&lake.changes("a").await), [1]);
    let head = lake.head().read().await.unwrap().unwrap().0;
    assert_eq!(
        head.held["a"].reason,
        "column v changed type from Utf8 to Int64"
    );
}
