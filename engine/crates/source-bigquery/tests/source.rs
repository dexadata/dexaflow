//! The source driven through its contract against a recorded Storage Read
//! API: sessions and streams built here from Arrow batches, encoded as the
//! service encodes them (IPC messages, ZSTD buffers), with the requests the
//! source sent kept for the assertions. No call leaves the process.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

use std::collections::{BTreeSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::{
    Array, ArrayRef, Decimal256Array, Int64Array, RecordBatch, StringArray, StructArray,
    TimestampMicrosecondArray,
};
use arrow_buffer::i256;
use arrow_ipc::writer::{IpcWriteOptions, StreamWriter};
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef};
use dexaflow_source_bigquery::messages::read_rows_response::Rows;
use dexaflow_source_bigquery::messages::read_session::Schema as SessionSchema;
use dexaflow_source_bigquery::messages::{
    ArrowRecordBatch, ArrowSchema, CreateReadSessionRequest, ReadRowsResponse, ReadSession,
    ReadStream,
};
use dexaflow_source_bigquery::{
    ApiFuture, BigQuerySource, CursorValue, Error, Limits, Mode, NameFold, OnSchemaChange,
    PlanRequest, ReadApi, ReadMemory, RowsStream, Session, Source, SourcePlan, Split, TableRef,
    UnknownTypes,
};
use futures::StreamExt;

const NOW: i64 = 1_798_684_200_000_000; // 2026-12-31 02:30:00 UTC
const HOUR: i64 = 3_600_000_000;

/// One scripted answer of a `ReadRows` call.
enum Answer {
    /// Responses, then a clean end.
    Rows(Vec<RecordBatch>),
    /// Responses, then a failure in the stream.
    RowsThen(Vec<RecordBatch>, tonic::Status),
    /// The call itself fails.
    Fail(tonic::Status),
}

#[derive(Default)]
struct Recorded {
    sessions: Mutex<VecDeque<(SchemaRef, usize)>>,
    created: Mutex<Vec<CreateReadSessionRequest>>,
    reads: Mutex<Vec<(String, i64)>>,
    answers: Mutex<VecDeque<Answer>>,
    declared_rows_bias: Mutex<i64>,
    estimated_bytes: Mutex<Option<i64>>,
}

fn schema_bytes(schema: &Schema) -> Vec<u8> {
    // Without the end of stream marker, as the service sends it.
    let mut w = StreamWriter::try_new(Vec::new(), schema).unwrap();
    w.flush().unwrap();
    w.get_ref().clone()
}

/// The batch alone, as one IPC message, with ZSTD buffers like the
/// service's.
fn batch_bytes(batch: &RecordBatch) -> Vec<u8> {
    let opts = IpcWriteOptions::default()
        .try_with_compression(Some(arrow_ipc::CompressionType::ZSTD))
        .unwrap();
    let head = {
        let mut w =
            StreamWriter::try_new_with_options(Vec::new(), &batch.schema(), opts.clone()).unwrap();
        w.flush().unwrap();
        w.get_ref().len()
    };
    let mut w = StreamWriter::try_new_with_options(Vec::new(), &batch.schema(), opts).unwrap();
    w.write(batch).unwrap();
    w.flush().unwrap();
    w.get_ref()[head..].to_vec()
}

impl Recorded {
    fn next_session(&self, schema: SchemaRef, streams: usize) {
        self.sessions.lock().unwrap().push_back((schema, streams));
    }
    fn answer(&self, a: Answer) {
        self.answers.lock().unwrap().push_back(a);
    }
}

struct Api(Arc<Recorded>);

impl ReadApi for Api {
    fn create_read_session(&self, request: CreateReadSessionRequest) -> ApiFuture<'_, ReadSession> {
        let rec = Arc::clone(&self.0);
        Box::pin(async move {
            rec.created.lock().unwrap().push(request.clone());
            let (schema, n) = rec
                .sessions
                .lock()
                .unwrap()
                .pop_front()
                .expect("an unexpected CreateReadSession");
            // The service answers with only the selected fields.
            let selected = &request
                .read_session
                .as_ref()
                .unwrap()
                .read_options
                .as_ref()
                .unwrap()
                .selected_fields;
            let schema = if selected.is_empty() {
                schema.as_ref().clone()
            } else {
                schema
                    .project(
                        &selected
                            .iter()
                            .map(|f| schema.index_of(f).unwrap())
                            .collect::<Vec<_>>(),
                    )
                    .unwrap()
            };
            Ok(ReadSession {
                name: "projects/bill/locations/us/sessions/s1".into(),
                expire_time: Some(prost_types::Timestamp {
                    seconds: (NOW + 6 * HOUR) / 1_000_000,
                    nanos: 500_000_000,
                }),
                streams: (0..n)
                    .map(|i| ReadStream {
                        name: format!("projects/bill/locations/us/sessions/s1/streams/{i}"),
                    })
                    .collect(),
                estimated_total_bytes_scanned: rec
                    .estimated_bytes
                    .lock()
                    .unwrap()
                    .unwrap_or(5 * 1024 * 1024),
                estimated_row_count: 42,
                schema: Some(SessionSchema::ArrowSchema(ArrowSchema {
                    serialized_schema: schema_bytes(&schema),
                })),
                ..ReadSession::default()
            })
        })
    }

    fn read_rows(&self, stream: &str, offset: i64) -> ApiFuture<'_, RowsStream> {
        let rec = Arc::clone(&self.0);
        let stream = stream.to_owned();
        Box::pin(async move {
            rec.reads.lock().unwrap().push((stream, offset));
            let bias = *rec.declared_rows_bias.lock().unwrap();
            let answer = rec
                .answers
                .lock()
                .unwrap()
                .pop_front()
                .expect("an unexpected ReadRows");
            let resp = move |b: RecordBatch| {
                Ok(ReadRowsResponse {
                    row_count: i64::try_from(b.num_rows()).unwrap() + bias,
                    uncompressed_byte_size: Some(1000),
                    rows: Some(Rows::ArrowRecordBatch(ArrowRecordBatch {
                        serialized_record_batch: batch_bytes(&b),
                        ..ArrowRecordBatch::default()
                    })),
                    ..ReadRowsResponse::default()
                })
            };
            let items: Vec<dexaflow_source_bigquery::Result<ReadRowsResponse>> = match answer {
                Answer::Rows(bs) => bs.into_iter().map(resp).collect(),
                Answer::RowsThen(bs, e) => bs
                    .into_iter()
                    .map(resp)
                    .chain([Err(Error::from(e))])
                    .collect(),
                Answer::Fail(e) => return Err(Error::from(e)),
            };
            Ok(futures::stream::iter(items).boxed())
        })
    }
}

fn events_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "ts",
            DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
        Field::new("name", DataType::Utf8, true),
    ]))
}

fn events(ids: &[i64]) -> RecordBatch {
    let ts: Vec<i64> = ids.iter().map(|i| NOW - HOUR + i).collect();
    let names: Vec<String> = ids.iter().map(|i| format!("e{i}")).collect();
    RecordBatch::try_new(
        events_schema(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(TimestampMicrosecondArray::from(ts).with_timezone("UTC")),
            Arc::new(StringArray::from(names)),
        ],
    )
    .unwrap()
}

fn source(rec: &Arc<Recorded>) -> BigQuerySource {
    BigQuerySource::new(Arc::new(Api(Arc::clone(rec))), "bill").with_clock(Arc::new(|| NOW))
}

fn request(mode: Mode) -> PlanRequest {
    PlanRequest {
        table: TableRef::parse("data.shop.events", None).unwrap(),
        columns: None,
        mode,
        on_schema_change: OnSchemaChange::Fail,
        previous_columns: None,
        name_fold: NameFold::Exact,
        unknown_types: UnknownTypes::Text,
        text_columns: BTreeSet::new(),
    }
}

fn incremental(previous: Option<CursorValue>) -> Mode {
    Mode::Incremental {
        cursor: "ts".into(),
        safety_lag: Duration::from_mins(5),
        previous_bound: previous,
    }
}

async fn read_all(
    session: &dexaflow_source_bigquery::BigQuerySession,
    splits: &[Split],
) -> Vec<i64> {
    let mut ids = Vec::new();
    for s in splits {
        let mut r = session.read(s).await.unwrap();
        while let Some(b) = r.next().await {
            let b = b.unwrap();
            let col = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            ids.extend(col.values().iter());
        }
    }
    ids
}

#[tokio::test]
async fn a_full_refresh_reads_every_stream_of_one_snapshot() {
    let rec = Arc::new(Recorded::default());
    rec.next_session(events_schema(), 2);
    rec.answer(Answer::Rows(vec![events(&[1, 2]), events(&[3])]));
    rec.answer(Answer::Rows(vec![events(&[4])]));
    let src = source(&rec);

    let plan = src.plan(&request(Mode::FullRefresh)).await.unwrap();
    assert_eq!(plan.splits().len(), 2);
    assert_eq!(plan.max_data_tasks(), 2);
    assert_eq!(plan.connections(), 2);
    assert_eq!(plan.estimate().bytes, 5 * 1024 * 1024);
    assert_eq!(plan.bound(), None);
    assert_eq!(plan.expires_micros, NOW + 6 * HOUR + 500_000);

    let created = rec.created.lock().unwrap()[0].clone();
    assert_eq!(created.parent, "projects/bill");
    assert_eq!(created.max_stream_count, 16);
    let rs = created.read_session.unwrap();
    assert_eq!(rs.table, "projects/data/datasets/shop/tables/events");
    let snap = rs.table_modifiers.unwrap().snapshot_time.unwrap();
    assert_eq!(
        snap.seconds,
        (NOW - 2_000_000) / 1_000_000,
        "the snapshot is fixed, slightly in the past"
    );
    assert_eq!(rs.read_options.unwrap().row_restriction, "");

    // The plan travels to the data tasks as JSON.
    let plan: dexaflow_source_bigquery::Plan =
        serde_json::from_str(&serde_json::to_string(&plan).unwrap()).unwrap();
    let session = src.open(&plan).await.unwrap();
    assert_eq!(read_all(&session, plan.splits()).await, vec![1, 2, 3, 4]);
    let schema = session.schema();
    assert_eq!(
        schema.field(1).metadata()["dexaflow.source_type"],
        "TIMESTAMP"
    );
    let stats = session.stats();
    assert_eq!(stats.rows.load(std::sync::atomic::Ordering::Relaxed), 4);
    assert!(stats.wire_bytes.load(std::sync::atomic::Ordering::Relaxed) > 0);
    assert_eq!(
        *rec.reads.lock().unwrap(),
        vec![
            (
                "projects/bill/locations/us/sessions/s1/streams/0".to_owned(),
                0
            ),
            (
                "projects/bill/locations/us/sessions/s1/streams/1".to_owned(),
                0
            ),
        ]
    );
    session.close().await.unwrap();
}

#[tokio::test]
async fn a_first_incremental_run_learns_the_cursor_kind_then_reads_up_to_the_lag() {
    let rec = Arc::new(Recorded::default());
    rec.next_session(events_schema(), 0); // the probe
    rec.next_session(events_schema(), 1);
    let plan = source(&rec)
        .plan(&request(incremental(None)))
        .await
        .unwrap();

    let created = rec.created.lock().unwrap().clone();
    let probe = created[0]
        .read_session
        .as_ref()
        .unwrap()
        .read_options
        .as_ref()
        .unwrap();
    assert_eq!(probe.selected_fields, vec!["ts"]);
    assert_eq!(probe.row_restriction, "FALSE");
    assert_eq!(created[0].max_stream_count, 1);
    let real = created[1]
        .read_session
        .as_ref()
        .unwrap()
        .read_options
        .as_ref()
        .unwrap();
    // 02:30:00 minus 2 s of clock margin minus 5 min of lag.
    assert_eq!(
        real.row_restriction,
        "`ts` <= TIMESTAMP '2026-12-31 02:24:58.000000+00'"
    );
    let upper = NOW - 2_000_000 - 300_000_000;
    assert_eq!(
        plan.bound(),
        Some(CursorValue::Timestamp(upper).to_cursor())
    );
}

#[tokio::test]
async fn a_later_run_reads_above_the_stored_bound_without_a_probe() {
    let rec = Arc::new(Recorded::default());
    rec.next_session(events_schema(), 1);
    let prev = CursorValue::Timestamp(NOW - HOUR);
    source(&rec)
        .plan(&request(incremental(Some(prev))))
        .await
        .unwrap();
    let created = rec.created.lock().unwrap().clone();
    assert_eq!(created.len(), 1);
    assert_eq!(
        created[0]
            .read_session
            .as_ref()
            .unwrap()
            .read_options
            .as_ref()
            .unwrap()
            .row_restriction,
        "`ts` > TIMESTAMP '2026-12-31 01:30:00.000000+00' AND `ts` <= TIMESTAMP '2026-12-31 02:24:58.000000+00'"
    );
}

#[tokio::test]
async fn nothing_past_the_bound_plans_no_split_and_still_has_the_schema() {
    let rec = Arc::new(Recorded::default());
    rec.next_session(events_schema(), 0);
    let prev = CursorValue::Timestamp(NOW);
    let src = source(&rec);
    let plan = src.plan(&request(incremental(Some(prev)))).await.unwrap();
    assert_eq!(plan.splits(), &[] as &[Split]);
    assert_eq!(plan.bound(), None);
    // The sink is checked against the schema even when nothing is read.
    assert_eq!(
        plan.columns
            .iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>(),
        ["id", "ts", "name"]
    );
    let created = rec.created.lock().unwrap().clone();
    assert_eq!(created.len(), 1);
    let options = created[0]
        .read_session
        .clone()
        .unwrap()
        .read_options
        .unwrap();
    assert_eq!(options.row_restriction, "FALSE");
    let session = src.open(&plan).await.unwrap();
    assert_eq!(session.schema().fields().len(), 3);
    session.close().await.unwrap();
}

#[tokio::test]
async fn a_session_with_no_stream_moves_no_bound() {
    let rec = Arc::new(Recorded::default());
    rec.next_session(events_schema(), 0);
    let plan = source(&rec)
        .plan(&request(incremental(Some(CursorValue::Timestamp(
            NOW - HOUR,
        )))))
        .await
        .unwrap();
    assert_eq!(plan.splits(), &[] as &[Split]);
    assert_eq!(
        plan.bound(),
        None,
        "the next run reads the same window again, wider"
    );
}

#[tokio::test]
async fn a_cursor_that_is_not_a_timestamp_or_date_is_refused() {
    let rec = Arc::new(Recorded::default());
    rec.next_session(events_schema(), 0);
    let mut req = request(incremental(None));
    req.mode = Mode::Incremental {
        cursor: "id".into(),
        safety_lag: Duration::ZERO,
        previous_bound: None,
    };
    let err = source(&rec).plan(&req).await.unwrap_err();
    assert!(
        matches!(&err, Error::InvalidRequest(m) if m.contains("INT64")),
        "{err}"
    );
    assert!(!err.is_transient());
}

#[tokio::test]
async fn a_stored_cursor_from_another_source_is_refused() {
    let pg = dexaflow_engine_core::Cursor(r#"{"type":"integer","value":7}"#.into());
    assert!(matches!(
        CursorValue::from_cursor(&pg),
        Err(Error::InvalidRequest(_))
    ));
}

fn wide_schema() -> SchemaRef {
    let point = Fields::from(vec![Field::new("x", DataType::Int64, true)]);
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("big", DataType::Decimal256(76, 38), true),
        Field::new(
            "tags",
            DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
            true,
        ),
        Field::new("p", DataType::Struct(point), true),
        Field::new("doc", DataType::Utf8, true).with_metadata(std::collections::HashMap::from([(
            "ARROW:extension:name".to_owned(),
            "google:sqlType:json".to_owned(),
        )])),
    ]))
}

fn wide() -> RecordBatch {
    let schema = wide_schema();
    let tags: ArrayRef = {
        let mut b =
            arrow_array::builder::ListBuilder::new(arrow_array::builder::StringBuilder::new());
        b.values().append_value("a");
        b.values().append_value("b");
        b.append(true);
        b.append(false);
        Arc::new(b.finish())
    };
    let p: ArrayRef = Arc::new(StructArray::from(vec![(
        Arc::new(Field::new("x", DataType::Int64, true)),
        Arc::new(Int64Array::from(vec![Some(1), None])) as ArrayRef,
    )]));
    let big = Decimal256Array::from(vec![Some(i256::from_i128(12_345)), None])
        .with_precision_and_scale(76, 38)
        .unwrap();
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(big),
            tags,
            p,
            Arc::new(StringArray::from(vec![Some(r#"{"k":1}"#), None])),
        ],
    )
    .unwrap()
}

#[tokio::test]
async fn types_no_sink_writes_arrive_as_text_with_their_bigquery_type() {
    let rec = Arc::new(Recorded::default());
    rec.next_session(wide_schema(), 1);
    rec.answer(Answer::Rows(vec![wide()]));
    let src = source(&rec);
    let plan = src.plan(&request(Mode::FullRefresh)).await.unwrap();
    let text: Vec<(&str, &str, bool)> = plan
        .columns
        .iter()
        .map(|c| (c.name.as_str(), c.source_type.as_str(), c.as_text))
        .collect();
    assert_eq!(
        text,
        vec![
            ("id", "INT64", false),
            ("big", "BIGNUMERIC", true),
            ("tags", "ARRAY", true),
            ("p", "STRUCT", true),
            ("doc", "JSON", false),
        ]
    );
    let session = src.open(&plan).await.unwrap();
    let mut r = session.read(&plan.splits()[0]).await.unwrap();
    let b = r.next().await.unwrap().unwrap();
    let s = |i: usize| {
        b.column(i)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .clone()
    };
    assert_eq!(s(1).value(0), "0.00000000000000000000000000000000012345");
    assert!(s(1).is_null(1));
    assert_eq!(s(2).value(0), r#"["a","b"]"#);
    assert!(s(2).is_null(1));
    assert_eq!(s(3).value(0), r#"{"x":1}"#);
    assert_eq!(s(4).value(0), r#"{"k":1}"#);
    let schema = b.schema();
    assert_eq!(schema.field(2).metadata()["dexaflow.source_type"], "ARRAY");
    assert_eq!(schema.field(4).metadata()["dexaflow.source_type"], "JSON");
    assert!(
        !schema
            .field(4)
            .metadata()
            .contains_key("ARROW:extension:name")
    );
}

#[tokio::test]
async fn unknown_types_fail_refuses_them_at_plan_time() {
    let rec = Arc::new(Recorded::default());
    rec.next_session(wide_schema(), 1);
    let mut req = request(Mode::FullRefresh);
    req.unknown_types = UnknownTypes::Fail;
    let err = source(&rec).plan(&req).await.unwrap_err();
    assert!(
        matches!(&err, Error::UnsupportedType(m) if m.contains("big") && m.contains("BIGNUMERIC")),
        "{err}"
    );
}

fn names(fold: NameFold, names: &[&str]) -> Vec<String> {
    names.iter().map(|n| fold.apply(n).into_owned()).collect()
}

fn changed(got: &dexaflow_source_bigquery::Result<dexaflow_source_bigquery::Plan>) -> String {
    match got {
        Err(Error::SchemaChanged { table, change }) => {
            assert_eq!(table, "data.shop.events");
            change.to_string()
        }
        other => panic!("not a schema change: {other:?}"),
    }
}

#[tokio::test]
async fn schema_changes_follow_on_schema_change() {
    let before = names(NameFold::Exact, &["id", "ts", "name"]);
    let mut wider = events_schema().fields().to_vec();
    wider.push(Arc::new(Field::new("extra", DataType::Utf8, true)));
    let wider = Arc::new(Schema::new(wider));

    let rec = Arc::new(Recorded::default());
    rec.next_session(Arc::clone(&wider), 1);
    let mut req = request(Mode::FullRefresh);
    req.previous_columns = Some(before.clone());
    let got = source(&rec).plan(&req).await;
    assert!(changed(&got).contains("\"extra\" was added"), "{got:?}");

    let rec = Arc::new(Recorded::default());
    rec.next_session(Arc::clone(&wider), 1);
    req.on_schema_change = OnSchemaChange::AddColumns;
    let plan = source(&rec).plan(&req).await.unwrap();
    assert_eq!(plan.columns.len(), 4);
    assert_eq!(rec.created.lock().unwrap().len(), 1);

    // ignore: a second session selects the published columns only, so the
    // new one is neither read nor billed.
    let rec = Arc::new(Recorded::default());
    rec.next_session(Arc::clone(&wider), 1);
    rec.next_session(Arc::clone(&wider), 1);
    req.on_schema_change = OnSchemaChange::IgnoreNew;
    let plan = source(&rec).plan(&req).await.unwrap();
    assert_eq!(
        plan.columns
            .iter()
            .map(|c| c.name.clone())
            .collect::<Vec<_>>(),
        before
    );
    let created = rec.created.lock().unwrap().clone();
    assert_eq!(created.len(), 2);
    let selected = |i: usize| {
        created[i]
            .read_session
            .clone()
            .unwrap()
            .read_options
            .unwrap()
            .selected_fields
    };
    assert_eq!(selected(0), Vec::<String>::new());
    assert_eq!(selected(1), ["id", "ts", "name"]);
    let session = source(&rec).open(&plan).await.unwrap();
    assert_eq!(session.schema().fields().len(), 3);

    // A column that is gone fails under every policy.
    let narrower = Arc::new(events_schema().project(&[0, 1]).unwrap());
    for policy in [
        OnSchemaChange::Fail,
        OnSchemaChange::AddColumns,
        OnSchemaChange::IgnoreNew,
    ] {
        let rec = Arc::new(Recorded::default());
        rec.next_session(Arc::clone(&narrower), 1);
        let mut req = request(Mode::FullRefresh);
        req.on_schema_change = policy;
        req.previous_columns = Some(before.clone());
        let got = source(&rec).plan(&req).await;
        assert!(changed(&got).contains("\"name\" was dropped"), "{got:?}");
    }
}

#[tokio::test]
async fn published_names_compare_in_the_spelling_of_the_sink() {
    for fold in [NameFold::Upper, NameFold::Lower] {
        let rec = Arc::new(Recorded::default());
        rec.next_session(events_schema(), 1);
        let mut req = request(Mode::FullRefresh);
        req.name_fold = fold;
        req.previous_columns = Some(names(fold, &["id", "ts", "name"]));
        source(&rec).plan(&req).await.unwrap();
    }
    // Two columns one name in the sink fail on the first load too.
    let twins = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("ID", DataType::Int64, false),
    ]));
    let rec = Arc::new(Recorded::default());
    rec.next_session(Arc::clone(&twins), 1);
    let mut req = request(Mode::FullRefresh);
    req.name_fold = NameFold::Upper;
    let got = source(&rec).plan(&req).await;
    assert!(changed(&got).contains("both stored as \"ID\""), "{got:?}");
    let rec = Arc::new(Recorded::default());
    rec.next_session(twins, 1);
    req.name_fold = NameFold::Exact;
    source(&rec).plan(&req).await.unwrap();
}

#[tokio::test]
async fn columns_the_sink_cannot_hold_are_read_as_text_on_request() {
    let rec = Arc::new(Recorded::default());
    rec.next_session(events_schema(), 1);
    rec.answer(Answer::Rows(vec![events(&[7])]));
    let mut req = request(Mode::FullRefresh);
    req.text_columns = BTreeSet::from(["ts".to_owned()]);
    let src = source(&rec);
    let plan = src.plan(&req).await.unwrap();
    assert!(plan.columns[1].as_text);
    assert!(!plan.columns[0].as_text);
    let session = src.open(&plan).await.unwrap();
    let mut r = session.read(&plan.splits[0]).await.unwrap();
    let b = r.next().await.unwrap().unwrap();
    assert_eq!(b.schema().field(1).data_type(), &DataType::Utf8);
    let ts = b.column(1).as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(ts.value(0), "2026-12-31T01:30:00.000007Z");
}

#[tokio::test]
async fn a_session_about_to_expire_is_not_opened() {
    let rec = Arc::new(Recorded::default());
    rec.next_session(events_schema(), 1);
    let plan = source(&rec)
        .plan(&request(Mode::FullRefresh))
        .await
        .unwrap();
    let later = BigQuerySource::new(Arc::new(Api(Arc::clone(&rec))), "bill")
        .with_clock(Arc::new(|| NOW + 6 * HOUR - 5 * 60_000_000));
    let err = later.open(&plan).await.unwrap_err();
    assert!(matches!(err, Error::SessionExpired { .. }), "{err}");
    assert!(
        !err.is_transient(),
        "the generation is planned again, not retried"
    );
    // Eleven minutes left is enough.
    let ok = BigQuerySource::new(Arc::new(Api(Arc::clone(&rec))), "bill")
        .with_clock(Arc::new(|| NOW + 6 * HOUR - 11 * 60_000_000));
    ok.open(&plan).await.unwrap();
}

#[tokio::test]
async fn a_split_of_another_plan_is_refused() {
    let rec = Arc::new(Recorded::default());
    rec.next_session(events_schema(), 1);
    let src = source(&rec);
    let plan = src.plan(&request(Mode::FullRefresh)).await.unwrap();
    let session = src.open(&plan).await.unwrap();
    let err = session
        .read(&Split {
            stream: "other".into(),
        })
        .await
        .err()
        .unwrap();
    assert!(matches!(err, Error::NotInPlan(_)));
}

#[tokio::test(start_paused = true)]
async fn a_transient_failure_reopens_the_stream_at_its_offset() {
    let rec = Arc::new(Recorded::default());
    rec.next_session(events_schema(), 1);
    rec.answer(Answer::RowsThen(
        vec![events(&[1, 2])],
        tonic::Status::unavailable("reset"),
    ));
    rec.answer(Answer::Fail(tonic::Status::unavailable("still down")));
    rec.answer(Answer::Rows(vec![events(&[3])]));
    let src = source(&rec);
    let plan = src.plan(&request(Mode::FullRefresh)).await.unwrap();
    let session = src.open(&plan).await.unwrap();
    assert_eq!(read_all(&session, plan.splits()).await, vec![1, 2, 3]);
    let offsets: Vec<i64> = rec.reads.lock().unwrap().iter().map(|r| r.1).collect();
    assert_eq!(offsets, vec![0, 2, 2]);
    assert_eq!(
        session
            .stats()
            .reconnects
            .load(std::sync::atomic::Ordering::Relaxed),
        2
    );
}

#[tokio::test(start_paused = true)]
async fn a_lasting_or_deterministic_failure_fails_the_split() {
    // Deterministic: the session is gone.
    let rec = Arc::new(Recorded::default());
    rec.next_session(events_schema(), 1);
    rec.answer(Answer::RowsThen(
        vec![events(&[1])],
        tonic::Status::failed_precondition("session expired"),
    ));
    let src = source(&rec);
    let plan = src.plan(&request(Mode::FullRefresh)).await.unwrap();
    let session = src.open(&plan).await.unwrap();
    let mut r = session.read(&plan.splits()[0]).await.unwrap();
    assert!(r.next().await.unwrap().is_ok());
    let err = r.next().await.unwrap().unwrap_err();
    assert!(!err.is_transient(), "{err}");
    assert!(
        r.next().await.is_none(),
        "a failed split never looks complete afterwards"
    );
    assert_eq!(rec.reads.lock().unwrap().len(), 1);

    // Transient, but past the retry budget.
    let rec = Arc::new(Recorded::default());
    rec.next_session(events_schema(), 1);
    for _ in 0..=dexaflow_source_bigquery::MAX_STREAM_RETRIES {
        rec.answer(Answer::Fail(tonic::Status::unavailable("down")));
    }
    let src = source(&rec);
    let plan = src.plan(&request(Mode::FullRefresh)).await.unwrap();
    let session = src.open(&plan).await.unwrap();
    let mut r = session.read(&plan.splits()[0]).await.unwrap();
    let err = r.next().await.unwrap().unwrap_err();
    assert!(err.is_transient());
    assert_eq!(
        rec.reads.lock().unwrap().len(),
        usize::try_from(dexaflow_source_bigquery::MAX_STREAM_RETRIES).unwrap() + 1
    );
}

#[tokio::test]
async fn a_response_whose_rows_do_not_match_its_count_fails() {
    let rec = Arc::new(Recorded::default());
    rec.next_session(events_schema(), 1);
    rec.answer(Answer::Rows(vec![events(&[1, 2])]));
    *rec.declared_rows_bias.lock().unwrap() = 1;
    let src = source(&rec);
    let plan = src.plan(&request(Mode::FullRefresh)).await.unwrap();
    let session = src.open(&plan).await.unwrap();
    let mut r = session.read(&plan.splits()[0]).await.unwrap();
    assert!(matches!(r.next().await.unwrap(), Err(Error::Decode(_))));
}

#[tokio::test]
async fn streams_of_one_data_task_share_its_connection_count() {
    let rec = Arc::new(Recorded::default());
    rec.next_session(events_schema(), 9);
    let src = source(&rec).with_limits(Limits {
        max_connections: 3,
        ..Limits::default()
    });
    let plan = src.plan(&request(Mode::FullRefresh)).await.unwrap();
    assert_eq!(plan.connections(), 3);
    for _ in 0..4 {
        rec.answer(Answer::Rows(vec![events(&[1])]));
    }
    let session = src.open(&plan).await.unwrap();
    let mut open = Vec::new();
    for s in &plan.splits()[..3] {
        open.push(session.read(s).await.unwrap());
    }
    // A fourth read waits for a free connection.
    let fourth =
        tokio::time::timeout(Duration::from_millis(50), session.read(&plan.splits()[3])).await;
    assert!(fourth.is_err(), "the fourth read must wait");
    drop(open.pop());
    let _fourth = tokio::time::timeout(Duration::from_secs(1), session.read(&plan.splits()[3]))
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn the_session_asks_for_arrow_with_zstd_buffers_at_the_exact_snapshot() {
    let rec = Arc::new(Recorded::default());
    rec.next_session(events_schema(), 1);
    let src = BigQuerySource::new(Arc::new(Api(Arc::clone(&rec))), "bill")
        .with_clock(Arc::new(|| NOW + 2_123_456));
    src.plan(&request(Mode::FullRefresh)).await.unwrap();
    let rs = rec.created.lock().unwrap()[0].read_session.clone().unwrap();
    assert_eq!(
        rs.data_format,
        i32::from(dexaflow_source_bigquery::messages::DataFormat::Arrow)
    );
    let snap = rs.table_modifiers.unwrap().snapshot_time.unwrap();
    assert_eq!((snap.seconds, snap.nanos), (NOW / 1_000_000, 123_456_000));
    let opts = rs.read_options.unwrap().output_format_serialization_options;
    assert_eq!(
        opts,
        Some(
            dexaflow_source_bigquery::messages::read_session::table_read_options::OutputFormatSerializationOptions::ArrowSerializationOptions(
                dexaflow_source_bigquery::messages::ArrowSerializationOptions {
                    buffer_compression: 2,
                    picos_timestamp_precision: 0,
                }
            )
        )
    );
}

#[tokio::test]
async fn an_unchanged_schema_plans_under_every_policy() {
    let before = names(NameFold::Exact, &["id", "ts", "name"]);
    for policy in [
        OnSchemaChange::Fail,
        OnSchemaChange::AddColumns,
        OnSchemaChange::IgnoreNew,
    ] {
        let rec = Arc::new(Recorded::default());
        rec.next_session(events_schema(), 1);
        let mut req = request(Mode::FullRefresh);
        req.on_schema_change = policy;
        req.previous_columns = Some(before.clone());
        let plan = source(&rec).plan(&req).await.unwrap();
        assert_eq!(plan.columns.len(), 3);
        assert_eq!(rec.created.lock().unwrap().len(), 1, "{policy:?}");
    }
}

#[tokio::test]
async fn listing_tables_is_not_offered_yet() {
    let rec = Arc::new(Recorded::default());
    assert!(matches!(
        source(&rec).discover().await,
        Err(Error::InvalidRequest(_))
    ));
}

#[tokio::test]
async fn the_source_and_session_show_their_project_and_session() {
    let rec = Arc::new(Recorded::default());
    rec.next_session(events_schema(), 3);
    let src = source(&rec);
    assert!(format!("{src:?}").contains("bill"));
    let plan = src.plan(&request(Mode::FullRefresh)).await.unwrap();
    let session = src.open(&plan).await.unwrap();
    assert!(format!("{session:?}").contains("sessions/s1"));
    let cost = session.close().await.unwrap();
    assert_eq!((cost.statements, cost.unmeasured_connections), (3, 1));
}

#[tokio::test]
async fn a_read_that_cannot_end_before_its_session_expires_is_refused() {
    // The session lives 21,602.5 s from its snapshot; with ten minutes
    // kept to open it, a read may take 21,002 s.
    for (bytes, rate, fits) in [
        (5 * 1024 * 1024, 250, true),
        (5 * 1024 * 1024, 249, false),
        (21_002, 1, true),
        (21_003, 1, false),
    ] {
        let rec = Arc::new(Recorded::default());
        *rec.estimated_bytes.lock().unwrap() = Some(bytes);
        rec.next_session(events_schema(), 1);
        let src = source(&rec).with_limits(Limits {
            read_bytes_per_second: rate,
            max_connections: 1,
            ..Limits::default()
        });
        let got = src.plan(&request(Mode::FullRefresh)).await;
        assert_eq!(got.is_ok(), fits, "{bytes} at {rate}: {got:?}");
        if let Err(e) = got {
            assert!(
                matches!(
                    e,
                    Error::SessionTooShort {
                        life_seconds: 21_602,
                        ..
                    }
                ),
                "{e}"
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn reopening_backs_off_more_each_time() {
    let rec = Arc::new(Recorded::default());
    rec.next_session(events_schema(), 1);
    rec.answer(Answer::Fail(tonic::Status::unavailable("a")));
    rec.answer(Answer::Fail(tonic::Status::unavailable("b")));
    rec.answer(Answer::Rows(vec![events(&[1])]));
    let src = source(&rec);
    let plan = src.plan(&request(Mode::FullRefresh)).await.unwrap();
    let session = src.open(&plan).await.unwrap();
    let start = tokio::time::Instant::now();
    assert_eq!(read_all(&session, plan.splits()).await, vec![1]);
    assert_eq!(start.elapsed(), Duration::from_millis(400 + 800));
}

#[tokio::test]
async fn a_response_as_large_as_a_read_holds_is_read_and_a_larger_one_fails() {
    // One row of events decodes to 26 bytes: two values of 8, the name's
    // two offsets of 4 and its 2 bytes.
    for (limit, ok) in [(26, true), (25, false)] {
        let rec = Arc::new(Recorded::default());
        rec.next_session(events_schema(), 1);
        rec.answer(Answer::Rows(vec![events(&[7])]));
        let src = source(&rec).with_read_memory(ReadMemory {
            reads: 1,
            max_message_bytes: 1 << 20,
            max_decoded_bytes: limit,
        });
        let plan = src.plan(&request(Mode::FullRefresh)).await.unwrap();
        let session = src.open(&plan).await.unwrap();
        let mut r = session.read(&plan.splits[0]).await.unwrap();
        let got = r.next().await.unwrap();
        assert_eq!(got.is_ok(), ok, "{limit}: {got:?}");
        if let Err(e) = got {
            assert!(
                matches!(
                    e,
                    Error::TooLarge {
                        bytes: 26,
                        limit: 25,
                        ..
                    }
                ),
                "{e}"
            );
        }
    }
}
