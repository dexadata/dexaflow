//! The conformance kit of the MongoDB source (ADR 0129 item 7), against a
//! real replica set.
//!
//! `DEXAFLOW_ENGINE_TEST_MONGODB` holds the connection's host, a URL such as
//! `mongodb://127.0.0.1:27017/?directConnection=true` of a throwaway replica
//! set (a single member one is enough) without TLS. Each test works in a
//! database of its own and drops it. Without the variable the tests skip,
//! except under CI, where a missing server fails them instead. CI sets it to
//! `skip` when neither the MongoDB source nor the source contract changed,
//! so the server is not started for unrelated changes.

#![allow(
    clippy::panic,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::print_stderr,
    clippy::too_many_lines
)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type, TimestampMicrosecondType};
use arrow_array::{Array, RecordBatch};
use bson::{Bson, Document, doc, oid::ObjectId};
use dexaflow_source_mongodb::{
    BatchLimits, CollectionRef, Config, ConnectionLimits, CursorValue, DeclaredField, Error, Kind,
    Mode, MongoSource, OnBadValue, OnSchemaChange, Plan, PlanRequest, PlannedColumn, ReadAt,
    Source, SourcePlan, Split, UnknownTypes, ViewKind,
};
use futures_util::TryStreamExt;
use futures_util::future::try_join_all;

const ENV: &str = "DEXAFLOW_ENGINE_TEST_MONGODB";

static NEXT: AtomicU32 = AtomicU32::new(0);

/// The history window test changes a server parameter every snapshot read
/// depends on: it holds this lock alone, every other test shares it.
static SERVER: tokio::sync::RwLock<()> = tokio::sync::RwLock::const_new(());

enum Hold {
    Shared(
        #[allow(dead_code, reason = "held for its drop")] tokio::sync::RwLockReadGuard<'static, ()>,
    ),
    Alone(
        #[allow(dead_code, reason = "held for its drop")]
        tokio::sync::RwLockWriteGuard<'static, ()>,
    ),
}

struct Db {
    client: mongodb::Client,
    url: String,
    name: String,
    _hold: Hold,
}

impl Db {
    async fn new() -> Option<Self> {
        let hold = Hold::Shared(SERVER.read().await);
        Self::with(hold).await
    }

    /// A database while no other test runs.
    async fn alone() -> Option<Self> {
        let hold = Hold::Alone(SERVER.write().await);
        Self::with(hold).await
    }

    async fn with(hold: Hold) -> Option<Self> {
        let url = std::env::var(ENV).ok().filter(|u| !u.is_empty());
        if url.as_deref() == Some("skip") {
            eprintln!("{ENV} is skip: nothing the kit covers changed");
            return None;
        }
        let Some(url) = url else {
            assert!(
                std::env::var_os("CI").is_none(),
                "{ENV} is not set: the conformance kit needs a MongoDB replica set in CI"
            );
            eprintln!("{ENV} is not set: skipping");
            return None;
        };
        let client = mongodb::Client::with_uri_str(&url).await.unwrap();
        let name = format!(
            "conf_{}_{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        client.database(&name).drop().await.unwrap();
        Some(Self {
            client,
            url,
            name,
            _hold: hold,
        })
    }

    fn coll(&self, name: &str) -> mongodb::Collection<Document> {
        self.client.database(&self.name).collection(name)
    }

    fn source(&self, limits: ConnectionLimits) -> MongoSource {
        let extras = serde_json::json!({ "ssl": false });
        let config = Config::from_connection(
            Some(&self.url),
            None,
            Some(&self.name),
            None,
            None,
            extras.as_object().unwrap(),
        )
        .unwrap();
        MongoSource::new(config, limits)
    }

    fn request(&self, coll: &str) -> PlanRequest {
        PlanRequest::full(CollectionRef::new(&self.name, coll))
    }

    async fn insert(&self, coll: &str, docs: Vec<Document>) {
        self.coll(coll).insert_many(docs).await.unwrap();
    }

    async fn drop(self) {
        self.client.database(&self.name).drop().await.unwrap();
    }
}

fn limits() -> ConnectionLimits {
    ConnectionLimits::default()
}

/// Every batch of every split of a plan, all splits read at once.
async fn read_all(source: &MongoSource, plan: &Plan) -> Vec<RecordBatch> {
    let json = serde_json::to_string(plan).unwrap();
    let plan: Plan = serde_json::from_str(&json).unwrap();
    let session = source.open(&plan).await.unwrap();
    let reads = plan.splits().iter().map(|s| {
        let session = &session;
        async move {
            let reader = session.read(s).await?;
            reader.try_collect::<Vec<_>>().await
        }
    });
    let batches = try_join_all(reads).await.unwrap().concat();
    let cost = session.close().await.unwrap();
    assert!(cost.statements >= u64::try_from(plan.splits().len()).unwrap());
    assert!(cost.unmeasured_connections >= 1, "MongoDB reports no CPU");
    batches
}

fn int_ids(batches: &[RecordBatch]) -> Vec<i64> {
    let mut ids: Vec<i64> = batches
        .iter()
        .flat_map(|b| {
            let c = b.column(0);
            match c.data_type() {
                arrow_schema::DataType::Int32 => c
                    .as_primitive::<Int32Type>()
                    .values()
                    .iter()
                    .map(|v| i64::from(*v))
                    .collect::<Vec<_>>(),
                _ => c.as_primitive::<Int64Type>().values().to_vec(),
            }
        })
        .collect();
    ids.sort_unstable();
    ids
}

fn text_ids(batches: &[RecordBatch]) -> Vec<String> {
    let mut ids: Vec<String> = batches
        .iter()
        .flat_map(|b| {
            let c = b.column(0).as_string::<i32>();
            (0..c.len())
                .map(|i| c.value(i).to_owned())
                .collect::<Vec<_>>()
        })
        .collect();
    ids.sort();
    ids
}

fn column<'a>(b: &'a RecordBatch, name: &str) -> &'a dyn Array {
    b.column(b.schema().index_of(name).unwrap()).as_ref()
}

#[tokio::test]
async fn every_kind_reads_with_its_type_and_shapes_that_do_not_fit_become_json() {
    let Some(db) = Db::new().await else { return };
    let oid = ObjectId::parse_str("65a1b2c3d4e5f60718293a4b").unwrap();
    db.insert(
        "kinds",
        vec![
            doc! {
                "_id": oid,
                "name": "a",
                "qty": 1,
                "big": 1_i64,
                "price": 1.5,
                "ok": true,
                "at": bson::DateTime::from_millis(1_700_000_000_000),
                "amount": "1.10".parse::<bson::Decimal128>().unwrap(),
                "nested": { "k": [1, 2] },
                "mixed": "x",
                "maybe": Bson::Null,
            },
            doc! {
                "_id": ObjectId::new(),
                "name": "b",
                "qty": 2,
                "big": 2,
                "price": 2,
                "mixed": 3,
                "only_here": "y",
            },
        ],
    )
    .await;
    let source = db.source(limits());
    let mut req = db.request("kinds");
    req.on_schema_change = OnSchemaChange::Fail;
    let plan = source.plan(&req).await.unwrap();
    let kinds: BTreeMap<&str, Kind> = plan
        .columns
        .iter()
        .map(|c| (c.name.as_str(), c.kind))
        .collect();
    assert_eq!(plan.columns[0].name, "_id");
    assert_eq!(
        kinds,
        BTreeMap::from([
            ("_id", Kind::ObjectId),
            ("name", Kind::String),
            ("qty", Kind::Int32),
            ("big", Kind::Int64),
            ("price", Kind::Double),
            ("ok", Kind::Boolean),
            ("at", Kind::Date),
            ("amount", Kind::Decimal),
            ("nested", Kind::Json),
            ("mixed", Kind::Json),
            ("maybe", Kind::Json),
            ("only_here", Kind::String),
        ])
    );
    assert_eq!(plan.read_at, ReadAt::ClusterTime);
    assert!(plan.cluster_time.is_some());
    assert_eq!(plan.view, ViewKind::BoundedWindow);
    let batches = read_all(&source, &plan).await;
    let b = arrow_select::concat::concat_batches(&batches[0].schema(), &batches).unwrap();
    assert_eq!(b.num_rows(), 2);
    let row = (0..2)
        .find(|&i| column(&b, "_id").as_string::<i32>().value(i) == oid.to_hex())
        .unwrap();
    let text = |name: &str| column(&b, name).as_string::<i32>().value(row).to_owned();
    assert_eq!(text("nested"), r#"{"k":[1,2]}"#);
    assert_eq!(text("mixed"), r#""x""#);
    assert_eq!(text("amount"), "1.10");
    assert!(column(&b, "maybe").is_null(row));
    assert_eq!(
        column(&b, "at")
            .as_primitive::<TimestampMicrosecondType>()
            .value(row),
        1_700_000_000_000_000
    );
    assert!(
        column(&b, "_rescued_data").null_count() == 2,
        "nothing to rescue"
    );
    let other = 1 - row;
    assert_eq!(
        column(&b, "big").as_primitive::<Int64Type>().value(other),
        2
    );
    assert_eq!(column(&b, "mixed").as_string::<i32>().value(other), "3");
    let source_type =
        b.schema().field_with_name("amount").unwrap().metadata()["dexaflow.source_type"].clone();
    assert_eq!(source_type, "mongodb decimal");

    // Strict mode names each field no type holds.
    req.unknown_types = UnknownTypes::Fail;
    let e = source.plan(&req).await.unwrap_err();
    let msg = e.to_string();
    assert!(
        msg.contains(r#""mixed" (string, int)"#) && msg.contains(r#""nested" (object or array)"#),
        "{msg}"
    );
    db.drop().await;
}

#[tokio::test]
async fn documents_outside_the_schema_are_rescued_or_refuse_the_read() {
    let Some(db) = Db::new().await else { return };
    db.insert(
        "bad",
        vec![
            doc! { "_id": 1, "n": 1 },
            doc! { "_id": 2, "n": "two", "extra": { "x": 1 } },
        ],
    )
    .await;
    let source = db.source(limits());
    let mut req = db.request("bad");
    req.declared = Some(vec![DeclaredField {
        name: "n".into(),
        kind: "int".into(),
    }]);
    let plan = source.plan(&req).await.unwrap();
    assert_eq!(
        plan.columns,
        vec![
            PlannedColumn::new("_id", Kind::Int32, "sampled"),
            PlannedColumn::new("n", Kind::Int32, "declared"),
        ]
    );
    let batches = read_all(&source, &plan).await;
    let b = arrow_select::concat::concat_batches(&batches[0].schema(), &batches).unwrap();
    let ids = b.column(0).as_primitive::<Int32Type>();
    let row = (0..2).find(|&i| ids.value(i) == 2).unwrap();
    assert!(b.column(1).is_null(row));
    assert_eq!(
        column(&b, "_rescued_data").as_string::<i32>().value(row),
        r#"{"extra":{"x":1},"n":"two"}"#
    );
    // The reader counts what it handed out and what it rescued.
    let session = source.open(&plan).await.unwrap();
    let mut reader = session.read(&plan.splits()[0]).await.unwrap();
    let debug = format!("{reader:?}");
    assert!(debug.starts_with("SplitReader {"), "{debug}");
    while reader.try_next().await.unwrap().is_some() {}
    assert_eq!((reader.rows(), reader.rescued_values()), (2, 2));
    drop(reader);
    session.close().await.unwrap();

    req.on_bad_value = OnBadValue::Fail;
    let plan = source.plan(&req).await.unwrap();
    assert_eq!(plan.arrow_schema().fields().len(), 2, "no rescue column");
    let session = source.open(&plan).await.unwrap();
    let err = session
        .read(&plan.splits()[0])
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap_err();
    assert!(matches!(err, Error::BadValue { .. }), "{err}");
    assert!(err.to_string().contains("_id 2"), "{err}");
    assert!(err.is_deterministic());

    // A field named like the rescue column is refused under rescue.
    db.insert("clash", vec![doc! { "_id": 1, "_rescued_data": 1 }])
        .await;
    let e = source.plan(&db.request("clash")).await.unwrap_err();
    assert!(e.to_string().contains("rescue column"), "{e}");
    db.drop().await;
}

#[tokio::test]
async fn every_split_reads_the_plans_cluster_time_under_concurrent_writes() {
    let Some(db) = Db::new().await else { return };
    let n = 20_000;
    let docs: Vec<Document> = (0..n)
        .map(|i| doc! { "_id": ObjectId::new(), "i": i, "pad": "x".repeat(200) })
        .collect();
    db.insert("big", docs).await;
    let mut l = limits();
    l.target_split_bytes = 1 << 20;
    let source = db.source(l).with_batch_limits(BatchLimits {
        rows: 1000,
        bytes: 1 << 20,
        ..BatchLimits::default()
    });
    let plan = source.plan(&db.request("big")).await.unwrap();
    assert_eq!(plan.splits().len(), 4, "{}", plan.split_reason);
    assert!(
        plan.split_reason.contains("ranges of _id"),
        "{}",
        plan.split_reason
    );
    assert_eq!(
        plan.max_data_tasks(),
        4,
        "a cluster time crosses data tasks"
    );
    assert_eq!(plan.connections(), 4);
    assert_eq!(plan.estimate().rows, u64::try_from(n).unwrap());

    // Writes after the plan: none of them is read.
    db.coll("big")
        .insert_many((0..500).map(|i| doc! { "_id": ObjectId::new(), "i": n + i }))
        .await
        .unwrap();
    db.coll("big")
        .delete_many(doc! { "i": { "$lt": 100 } })
        .await
        .unwrap();
    db.coll("big")
        .update_many(doc! {}, doc! { "$set": { "pad": "changed" } })
        .await
        .unwrap();

    // Each split in a data task of its own: a session per split, all at
    // the same cluster time.
    let mut all = Vec::new();
    for split in plan.splits() {
        let session = source.open(&plan).await.unwrap();
        let batches: Vec<RecordBatch> = session
            .read(split)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert!(!batches.is_empty(), "{split:?} reads something");
        session.close().await.unwrap();
        all.extend(batches);
    }
    let rows: usize = all.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(rows, 20_000);
    let ids = text_ids(&all);
    assert_eq!(
        ids.iter().collect::<BTreeSet<_>>().len(),
        20_000,
        "no document twice"
    );
    for b in &all {
        let pad = column(b, "pad").as_string::<i32>();
        assert!((0..pad.len()).all(|i| pad.value(i) != "changed"));
        assert!(b.num_rows() <= 1000);
    }
    db.drop().await;
}

#[tokio::test]
async fn ids_of_mixed_types_are_one_read_and_integer_ids_are_cut() {
    let Some(db) = Db::new().await else { return };
    db.insert(
        "mixed",
        (0..1000)
            .map(|i| doc! { "_id": i })
            .chain([doc! { "_id": "z" }])
            .collect(),
    )
    .await;
    let mut l = limits();
    l.target_split_bytes = 1 << 10;
    let source = db.source(l);
    let plan = source.plan(&db.request("mixed")).await.unwrap();
    assert_eq!(plan.splits(), [Split::Whole]);
    assert!(
        plan.split_reason.contains("more than one type"),
        "{}",
        plan.split_reason
    );
    assert_eq!(
        read_all(&source, &plan)
            .await
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>(),
        1001
    );

    db.insert("ints", (0..5000).map(|i| doc! { "_id": i * 3 }).collect())
        .await;
    let plan = source.plan(&db.request("ints")).await.unwrap();
    assert_eq!(plan.splits().len(), 4);
    let ids = int_ids(&read_all(&source, &plan).await);
    assert_eq!(ids, (0..5000).map(|i| i * 3).collect::<Vec<i64>>());
    db.drop().await;
}

#[tokio::test]
async fn incremental_streams_read_past_the_stored_bound() {
    let Some(db) = Db::new().await else { return };
    let t0 = 1_700_000_000_000_i64;
    db.insert(
        "events",
        (0..100)
            .map(|i| doc! { "_id": i, "seq": i64::from(i), "at": bson::DateTime::from_millis(t0 + i64::from(i)) })
            .collect(),
    )
    .await;
    let source = db.source(limits());
    for (cursor, first_bound, second_bound) in [
        ("seq", CursorValue::Integer(99), CursorValue::Integer(149)),
        (
            "at",
            CursorValue::TimestampTz((t0 + 99) * 1000),
            CursorValue::TimestampTz((t0 + 149) * 1000),
        ),
    ] {
        let mut req = db.request("events");
        req.mode = Mode::Incremental {
            cursor: cursor.into(),
            safety_lag: Duration::ZERO,
            previous_bound: None,
        };
        let plan = source.plan(&req).await.unwrap();
        assert_eq!(plan.bound(), Some(first_bound.to_cursor()), "{cursor}");
        assert_eq!(int_ids(&read_all(&source, &plan).await).len(), 100);

        // Nothing new: nothing to read, and the bound does not move.
        req.mode = Mode::Incremental {
            cursor: cursor.into(),
            safety_lag: Duration::ZERO,
            previous_bound: Some(first_bound),
        };
        let plan = source.plan(&req).await.unwrap();
        assert_eq!(
            plan.splits(),
            &[] as &[Split],
            "{cursor}: {}",
            plan.split_reason
        );
        assert_eq!(plan.bound(), None);

        let base = if cursor == "seq" { 100 } else { 10_000 };
        db.insert(
            "events",
            (base..base + 50)
                .map(|i| {
                    let k = i - base + 100;
                    doc! { "_id": i, "seq": i64::from(k), "at": bson::DateTime::from_millis(t0 + i64::from(k)) }
                })
                .collect(),
        )
        .await;
        let plan = source.plan(&req).await.unwrap();
        assert_eq!(plan.bound(), Some(second_bound.to_cursor()), "{cursor}");
        let ids = int_ids(&read_all(&source, &plan).await);
        assert_eq!(ids.len(), 50, "{cursor}: only the new documents");
        assert!(ids.iter().all(|&i| i >= 100), "{cursor}");
        // Make the second loop's documents the only new ones for "at".
        db.coll("events")
            .delete_many(doc! { "_id": { "$gte": 100 } })
            .await
            .unwrap();
    }

    // A date cursor's bound stays a lag behind the server clock.
    let now = bson::DateTime::now().timestamp_millis();
    db.insert(
        "recent",
        vec![
            doc! { "_id": 1, "at": bson::DateTime::from_millis(now - 3_600_000) },
            doc! { "_id": 2, "at": bson::DateTime::from_millis(now) },
        ],
    )
    .await;
    let mut req = db.request("recent");
    req.mode = Mode::Incremental {
        cursor: "at".into(),
        safety_lag: Duration::from_mins(10),
        previous_bound: None,
    };
    let plan = source.plan(&req).await.unwrap();
    let Some(CursorValue::TimestampTz(bound)) =
        CursorValue::from_cursor(&plan.bound().unwrap()).ok()
    else {
        panic!("a date bound")
    };
    assert!(bound < (now - 9 * 60_000) * 1000 && bound > (now - 11 * 60_000) * 1000);
    assert_eq!(int_ids(&read_all(&source, &plan).await), vec![1]);

    // A cursor that is not a date or an integer is refused.
    let mut req = db.request("events");
    req.declared = Some(vec![DeclaredField {
        name: "seq".into(),
        kind: "string".into(),
    }]);
    req.mode = Mode::Incremental {
        cursor: "seq".into(),
        safety_lag: Duration::ZERO,
        previous_bound: None,
    };
    let e = source.plan(&req).await.unwrap_err();
    assert!(e.to_string().contains("a cursor is a date"), "{e}");
    req.mode = Mode::Incremental {
        cursor: "nope".into(),
        safety_lag: Duration::ZERO,
        previous_bound: None,
    };
    let e = source.plan(&req).await.unwrap_err();
    assert!(e.to_string().contains("not in the schema"), "{e}");
    db.drop().await;
}

#[tokio::test]
async fn a_new_field_follows_the_schema_policy_and_a_sample_never_drops_a_column() {
    let Some(db) = Db::new().await else { return };
    db.insert("s", vec![doc! { "_id": 1, "a": 1 }]).await;
    let source = db.source(limits());
    let first = source.plan(&db.request("s")).await.unwrap();
    db.coll("s")
        .replace_one(
            doc! { "_id": 1 },
            doc! { "_id": 1, "a": "now text", "b": 2 },
        )
        .await
        .unwrap();
    let mut req = db.request("s");
    req.previous_schema = Some(first.columns.clone());
    let e = source.plan(&req).await.unwrap_err();
    assert!(e.to_string().contains(r#"column "b" was added"#), "{e}");
    req.on_schema_change = OnSchemaChange::IgnoreNew;
    let plan = source.plan(&req).await.unwrap();
    assert_eq!(plan.columns, first.columns, "a keeps int, b is left out");
    let b = read_all(&source, &plan).await.remove(0);
    assert_eq!(
        column(&b, "_rescued_data").as_string::<i32>().value(0),
        r#"{"a":"now text","b":2}"#
    );
    req.on_schema_change = OnSchemaChange::AddColumns;
    let plan = source.plan(&req).await.unwrap();
    assert_eq!(plan.columns.len(), 3);
    assert_eq!(plan.columns[1].kind, Kind::Int32);
    db.drop().await;
}

#[tokio::test]
async fn after_the_first_publish_kinds_come_from_the_table_not_the_sample() {
    let Some(db) = Db::new().await else { return };
    db.insert(
        "p",
        vec![doc! { "_id": 1, "a": 1, "at": bson::DateTime::from_millis(5) }],
    )
    .await;
    let source = db.source(limits());
    let first = source.plan(&db.request("p")).await.unwrap();
    assert_eq!(first.columns[1].kind, Kind::Int32);
    let table = first.arrow_schema();
    // A later sample sees other types for every field.
    db.coll("p")
        .replace_one(doc! { "_id": 1 }, doc! { "_id": 1, "a": "x", "at": 7_i64 })
        .await
        .unwrap();
    db.insert("p", vec![doc! { "_id": 2, "a": 2.5, "at": "later" }])
        .await;
    let mut req = db.request("p");
    let guessed = source.plan(&req).await.unwrap();
    assert_ne!(guessed.columns, first.columns, "the two samples disagree");
    req.published = Some(table.clone());
    req.unknown_types = UnknownTypes::Fail;
    let plan = source.plan(&req).await.unwrap();
    let kinds = |p: &Plan| p.columns.iter().map(|c| c.kind).collect::<Vec<_>>();
    assert_eq!(kinds(&plan), kinds(&first), "the table's kinds win");
    assert_eq!(plan.arrow_schema().fields(), table.fields());
    let b = read_all(&source, &plan).await;
    let rescued: BTreeSet<String> = b
        .iter()
        .flat_map(|b| {
            let c = column(b, "_rescued_data").as_string::<i32>();
            (0..c.len())
                .map(|i| c.value(i).to_owned())
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(
        rescued,
        BTreeSet::from([
            r#"{"a":"x","at":7}"#.to_owned(),
            r#"{"a":2.5,"at":"later"}"#.to_owned()
        ])
    );
    // A sink that keeps only the Arrow types gives the same kinds back.
    let bare = arrow_schema::Schema::new(
        table
            .fields()
            .iter()
            .map(|f| {
                f.as_ref()
                    .clone()
                    .with_metadata(std::collections::HashMap::new())
            })
            .collect::<Vec<_>>(),
    );
    req.published = Some(std::sync::Arc::new(bare));
    let plan = source.plan(&req).await.unwrap();
    assert_eq!(kinds(&plan), kinds(&first));
    // A new field the table lacks still follows the policy, and strict
    // mode judges it.
    db.insert("p", vec![doc! { "_id": 3, "c": 1 }]).await;
    req.published = Some(table.clone());
    req.unknown_types = UnknownTypes::Text;
    let e = source.plan(&req).await.unwrap_err();
    assert!(e.to_string().contains(r#"column "c" was added"#), "{e}");
    db.insert(
        "p",
        vec![doc! { "_id": 4, "d": 1 }, doc! { "_id": 5, "d": "y" }],
    )
    .await;
    req.on_schema_change = OnSchemaChange::AddColumns;
    req.unknown_types = UnknownTypes::Fail;
    let e = source.plan(&req).await.unwrap_err();
    assert!(e.to_string().contains(r#""d" (string, int)"#), "{e}");
    // Under text the same new field is added as json.
    req.unknown_types = UnknownTypes::Text;
    let plan = source.plan(&req).await.unwrap();
    let d = plan.columns.iter().find(|c| c.name == "d").unwrap();
    assert_eq!(d.kind, Kind::Json);
    // A declared kind is not a guess: one the table does not hold fails,
    // the table's own kind and a field the sample did not see are fine.
    let declare = |kind: &str| {
        Some(vec![
            DeclaredField {
                name: "a".into(),
                kind: kind.into(),
            },
            DeclaredField {
                name: "at".into(),
                kind: "date".into(),
            },
        ])
    };
    req.declared = declare("long");
    let e = source.plan(&req).await.unwrap_err();
    assert!(
        e.to_string()
            .contains(r#"field "a" is declared long but the table holds int"#),
        "{e}"
    );
    req.declared = declare("int");
    let plan = source.plan(&req).await.unwrap();
    assert_eq!(kinds(&plan)[..3], kinds(&first)[..]);
    db.drop().await;
}

#[tokio::test]
async fn a_read_after_the_history_window_fails_and_says_why() {
    let Some(db) = Db::alone().await else { return };
    let admin = db.client.database("admin");
    let set = |v: i32| {
        admin.run_command(doc! { "setParameter": 1, "minSnapshotHistoryWindowInSeconds": v })
    };
    db.insert("old", (0..10).map(|i| doc! { "_id": i }).collect())
        .await;
    // The plan reads the server's window: eight seconds keep six.
    set(8).await.unwrap();
    let slow = db.source(ConnectionLimits {
        read_bytes_per_second: 1,
        ..limits()
    });
    let early = slow.plan(&db.request("old")).await;
    // Four seconds keep three for the reads, more than the estimate.
    set(4).await.unwrap();
    let source = db.source(limits());
    let plan = source.plan(&db.request("old")).await;
    // Writes move the oldest kept timestamp forward.
    for i in 10..60 {
        db.coll("old").insert_one(doc! { "_id": i }).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    tokio::time::sleep(Duration::from_secs(3)).await;
    let result = async {
        let plan = plan?;
        let session = source.open(&plan).await?;
        let r = session.read(&plan.splits()[0]).await?;
        r.try_collect::<Vec<_>>().await
    }
    .await;
    set(300).await.unwrap();
    let e = early.unwrap_err();
    assert!(
        matches!(e, Error::SnapshotBudget { limit, .. } if limit == Duration::from_secs(6)),
        "{e}"
    );
    let err = result.unwrap_err();
    assert!(matches!(err, Error::SnapshotTooOld(_)), "{err}");
    assert!(
        err.to_string().contains("plans a new cluster time"),
        "{err}"
    );
    db.drop().await;
}

#[tokio::test]
async fn a_read_too_long_for_the_history_fails_at_plan_or_reads_majority_once() {
    let Some(db) = Db::new().await else { return };
    db.insert(
        "slow",
        (0..3000)
            .map(|i| doc! { "_id": i, "seq": i64::from(i), "pad": "x".repeat(200) })
            .collect(),
    )
    .await;
    // A rate this low makes the estimate hours, far past the window.
    let slow = ConnectionLimits {
        read_bytes_per_second: 1,
        target_split_bytes: 100_000,
        ..limits()
    };
    let source = db.source(slow);
    let e = source.plan(&db.request("slow")).await.unwrap_err();
    assert!(matches!(e, Error::SnapshotBudget { .. }), "{e}");
    let text = e.to_string();
    for part in [
        "raise minSnapshotHistoryWindowInSeconds",
        "make the stream incremental",
    ] {
        assert!(text.contains(part), "{text}");
    }

    let mut req = db.request("slow");
    req.mode = Mode::Incremental {
        cursor: "seq".into(),
        safety_lag: Duration::ZERO,
        previous_bound: None,
    };
    let plan = source.plan(&req).await.unwrap();
    assert_eq!(plan.read_at, ReadAt::Majority);
    assert_eq!(plan.cluster_time, None);
    assert!(plan.splits().len() >= 3, "{}", plan.split_reason);
    assert_eq!(plan.bound(), Some(CursorValue::Integer(2999).to_cursor()));

    // Read the splits one after the other; between the first and the
    // others, writes land in every split.
    let session = source.open(&plan).await.unwrap();
    let mut batches = Vec::new();
    for (n, split) in plan.splits().iter().enumerate() {
        let r = session.read(split).await.unwrap();
        batches.extend(r.try_collect::<Vec<_>>().await.unwrap());
        if n == 0 {
            let read: BTreeSet<i64> = int_ids(&batches).into_iter().collect();
            let (lo, hi) = (*read.first().unwrap(), *read.last().unwrap());
            let c = db.coll("slow");
            // Moves inside the window, in a split read and in one not yet.
            c.update_one(doc! { "_id": lo }, doc! { "$set": { "seq": 1_i64 } })
                .await
                .unwrap();
            c.update_one(doc! { "_id": 2990 }, doc! { "$set": { "seq": 5_i64 } })
                .await
                .unwrap();
            // Past the bound: left to the next run, in both kinds of split.
            for id in [hi, 2991] {
                c.update_one(doc! { "_id": id }, doc! { "$set": { "seq": 5000_i64 } })
                    .await
                    .unwrap();
            }
            // New documents: one past the bound, one inside the window.
            c.insert_many(vec![
                doc! { "_id": 5000, "seq": 5001_i64 },
                doc! { "_id": 5001, "seq": 7_i64 },
            ])
            .await
            .unwrap();
        }
    }
    session.close().await.unwrap();
    let ids = int_ids(&batches);
    let unique: BTreeSet<i64> = ids.iter().copied().collect();
    assert_eq!(unique.len(), ids.len(), "no document read twice");
    assert!(
        !unique.contains(&2991) && !unique.contains(&5000),
        "past the bound"
    );
    assert!(unique.contains(&2990), "moved inside the window, read once");
    assert!(unique.contains(&5001), "new inside the window, read once");

    // The next run starts at this plan's bound and reads what moved past.
    req.mode = Mode::Incremental {
        cursor: "seq".into(),
        safety_lag: Duration::ZERO,
        previous_bound: Some(CursorValue::Integer(2999)),
    };
    let next = source.plan(&req).await.unwrap();
    let ids: BTreeSet<i64> = int_ids(&read_all(&source, &next).await)
        .into_iter()
        .collect();
    assert!(ids.contains(&2991) && ids.contains(&5000), "{ids:?}");
    assert!(!ids.contains(&2990) && !ids.contains(&5001));
    db.drop().await;
}

#[tokio::test]
async fn a_plan_counts_its_statements_declares_its_memory_and_respects_collations() {
    let Some(db) = Db::new().await else { return };
    let pad = "x".repeat(500);
    let docs = |prefix: &str| -> Vec<Document> {
        (0..2000)
            .map(|i| doc! { "_id": format!("{prefix}{i:05}"), "seq": i64::from(i), "pad": &pad })
            .collect()
    };
    db.insert("plain", docs("k")).await;
    db.client
        .database(&db.name)
        .create_collection("french")
        .collation(mongodb::options::Collation::builder().locale("fr").build())
        .await
        .unwrap();
    db.insert("french", docs("k")).await;
    let small = ConnectionLimits {
        target_split_bytes: 100_000,
        ..limits()
    };
    let source = db.source(small).with_batch_limits(BatchLimits {
        rows: 1000,
        bytes: 1 << 20,
        ..BatchLimits::default()
    });

    // hello, collation, sample, first and last _id, collStats, the history
    // window.
    let plan = source.plan(&db.request("plain")).await.unwrap();
    assert!(plan.splits().len() > 1, "{}", plan.split_reason);
    let cost = plan.planning_cost();
    assert_eq!((cost.statements, cost.unmeasured_connections), (7, 1));
    let readers = u64::try_from(plan.connections).unwrap();
    assert!(readers >= 1);
    assert_eq!(
        source.declared_memory_bytes(&plan),
        readers * (4 * (1 << 20) + (32 << 20))
    );
    // An incremental plan also reads the top of its cursor.
    let mut req = db.request("plain");
    req.mode = Mode::Incremental {
        cursor: "seq".into(),
        safety_lag: Duration::ZERO,
        previous_bound: None,
    };
    let plan = source.plan(&req).await.unwrap();
    assert_eq!(plan.planning_cost().statements, 8);

    // String _id under a collation: the plan does not compute its order.
    let plan = source.plan(&db.request("french")).await.unwrap();
    assert_eq!(plan.splits(), &[Split::Whole]);
    assert!(
        plan.split_reason.contains(r#"the collation "fr""#),
        "{}",
        plan.split_reason
    );
    assert_eq!(int_ids_or_len(&read_all(&source, &plan).await), 2000);
    let session = source.open(&plan).await.unwrap();
    let debug = format!("{session:?}");
    assert!(
        debug.starts_with("MongoSession {") && debug.contains("french"),
        "{debug}"
    );
    session.close().await.unwrap();
    db.drop().await;
}

fn int_ids_or_len(batches: &[RecordBatch]) -> usize {
    batches.iter().map(RecordBatch::num_rows).sum()
}

#[tokio::test]
async fn discovery_lists_collections_and_a_missing_one_is_named() {
    let Some(db) = Db::new().await else { return };
    db.insert("b", vec![doc! { "_id": 1, "x": "y" }]).await;
    db.insert("a", vec![doc! { "_id": 1 }]).await;
    let source = db.source(limits());
    let found = source.discover().await.unwrap();
    let names: Vec<&str> = found.iter().map(|r| r.collection.name.as_str()).collect();
    assert_eq!(names, ["a", "b"]);
    assert_eq!(found[1].columns.len(), 2);
    assert_eq!(found[1].kind, "collection");
    let e = source.plan(&db.request("missing")).await.unwrap_err();
    assert!(matches!(e, Error::NoCollection(_)), "{e}");

    // An empty collection plans nothing to read.
    db.client
        .database(&db.name)
        .create_collection("empty")
        .await
        .unwrap();
    let plan = source.plan(&db.request("empty")).await.unwrap();
    assert_eq!(plan.splits(), &[] as &[Split]);

    // A split of another plan is refused.
    let plan = source.plan(&db.request("a")).await.unwrap();
    let session = source.open(&plan).await.unwrap();
    let foreign = Split::IdRange {
        low: None,
        high: Some(dexaflow_source_mongodb::IdBound::Integer(1)),
    };
    let e = session.read(&foreign).await.unwrap_err();
    assert!(e.to_string().contains("not one of the plan's"), "{e}");
    db.drop().await;
}
