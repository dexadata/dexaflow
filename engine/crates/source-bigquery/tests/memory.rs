//! The bound of a read's memory (ADR 0126, ADR 0129 item 7): with the
//! service sending responses of the full size a read accepts, the peak of
//! a data task's reads stays under what the source declares for it. This
//! test binary counts every allocation of the process and compares its
//! highest point with the declared bytes, so it holds one test only.

#![allow(
    clippy::panic,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::print_stderr,
    missing_docs
)]

use std::alloc::System;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use arrow_array::{Int64Array, RecordBatch};
use arrow_ipc::writer::{IpcWriteOptions, StreamWriter};
use arrow_schema::{DataType, Field, Schema};
use cap::Cap;
use dexaflow_source_bigquery::messages::read_rows_response::Rows;
use dexaflow_source_bigquery::messages::read_session::Schema as SessionSchema;
use dexaflow_source_bigquery::messages::{
    ArrowRecordBatch, ArrowSchema, CreateReadSessionRequest, ReadRowsResponse, ReadSession,
    ReadStream,
};
use dexaflow_source_bigquery::{
    ApiFuture, BigQuerySource, Error, Mode, NameFold, OnSchemaChange, PlanRequest, ReadApi,
    ReadMemory, RowsStream, Session, Source, TableRef, UnknownTypes,
};
use futures::StreamExt;

/// Counts the process's heap and records its highest point.
#[global_allocator]
static ALLOC: Cap<System> = Cap::new(System, usize::MAX);

/// What the runtime and the harness may allocate beside the reads.
const SLACK: usize = 4 << 20;

const NOW: i64 = 1_798_684_200_000_000;
const STREAMS: usize = 4;
const RESPONSES: usize = 6;
const MIB: u64 = 1 << 20;

/// A service whose every stream sends `RESPONSES` copies of one message,
/// made only when the reader asks for it, as the network would.
struct Api {
    schema: Vec<u8>,
    message: Arc<Vec<u8>>,
    rows: i64,
    open: Arc<AtomicUsize>,
    most_open: Arc<AtomicUsize>,
}

impl ReadApi for Api {
    fn create_read_session(&self, _: CreateReadSessionRequest) -> ApiFuture<'_, ReadSession> {
        let schema = self.schema.clone();
        Box::pin(async move {
            Ok(ReadSession {
                name: "s".into(),
                expire_time: Some(prost_types::Timestamp {
                    seconds: NOW / 1_000_000 + 6 * 3600,
                    nanos: 0,
                }),
                streams: (0..STREAMS)
                    .map(|i| ReadStream {
                        name: format!("s/streams/{i}"),
                    })
                    .collect(),
                estimated_total_bytes_scanned: 1 << 30,
                schema: Some(SessionSchema::ArrowSchema(ArrowSchema {
                    serialized_schema: schema,
                })),
                ..ReadSession::default()
            })
        })
    }

    fn read_rows(&self, _: &str, _: i64) -> ApiFuture<'_, RowsStream> {
        let (message, rows) = (Arc::clone(&self.message), self.rows);
        let open = Arc::clone(&self.open);
        let now = open.fetch_add(1, Ordering::SeqCst) + 1;
        self.most_open.fetch_max(now, Ordering::SeqCst);
        Box::pin(async move {
            let s = futures::stream::unfold(0, move |n| {
                let message = Arc::clone(&message);
                let open = Arc::clone(&open);
                async move {
                    if n == RESPONSES {
                        open.fetch_sub(1, Ordering::SeqCst);
                        return None;
                    }
                    // The copy a client holds as it receives the response.
                    let resp = ReadRowsResponse {
                        row_count: rows,
                        rows: Some(Rows::ArrowRecordBatch(ArrowRecordBatch {
                            serialized_record_batch: message.as_ref().clone(),
                            ..ArrowRecordBatch::default()
                        })),
                        ..ReadRowsResponse::default()
                    };
                    Some((Ok(resp), n + 1))
                }
            });
            Ok(s.boxed())
        })
    }
}

/// The schema bytes and one message whose decoded size is `decoded`
/// bytes, of values ZSTD cannot shrink, so the message is as large as it
/// decodes.
fn encoded(decoded: u64) -> (Vec<u8>, Vec<u8>, i64) {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    let rows = usize::try_from(decoded / 8).unwrap();
    let mut x = 0x9E37_79B9_7F4A_7C15_u64;
    let values = Int64Array::from_iter_values((0..rows).map(|_| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x.cast_signed()
    }));
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(values)]).unwrap();
    let opts = IpcWriteOptions::default()
        .try_with_compression(Some(arrow_ipc::CompressionType::ZSTD))
        .unwrap();
    let mut w = StreamWriter::try_new_with_options(Vec::new(), &schema, opts).unwrap();
    w.flush().unwrap();
    let head = w.get_ref().len();
    w.write(&batch).unwrap();
    w.flush().unwrap();
    let all = w.get_ref().clone();
    (
        all[..head].to_vec(),
        all[head..].to_vec(),
        i64::try_from(rows).unwrap(),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reads_of_full_size_responses_stay_under_the_declared_memory() {
    // The read memory of a 512 MiB pod (ADR 0126): one stream at a time,
    // with responses of a quarter of it.
    let memory = ReadMemory::fit(Some(217 * MIB), 4);
    assert_eq!(memory.reads, 1);
    // A response as large as the read accepts, on the wire and decoded.
    let full = memory
        .max_decoded_bytes
        .min(memory.max_message_bytes as u64)
        - MIB;
    let (schema, message, rows) = encoded(full);
    assert!(
        message.len() as u64 > full - MIB,
        "{} {full}",
        message.len()
    );
    let open = Arc::new(AtomicUsize::new(0));
    let most_open = Arc::new(AtomicUsize::new(0));
    let api = Api {
        schema,
        message: Arc::new(message),
        rows,
        open: Arc::clone(&open),
        most_open: Arc::clone(&most_open),
    };
    let source = BigQuerySource::new(Arc::new(api), "bill")
        .with_clock(Arc::new(|| NOW))
        .with_read_memory(memory);
    let request = PlanRequest {
        table: TableRef::new("p", "d", "t").unwrap(),
        columns: None,
        mode: Mode::FullRefresh,
        on_schema_change: OnSchemaChange::Fail,
        previous_columns: None,
        name_fold: NameFold::Exact,
        unknown_types: UnknownTypes::Text,
        text_columns: BTreeSet::new(),
    };
    let plan = source.plan(&request).await.unwrap();
    assert_eq!(plan.splits.len(), STREAMS);
    assert_eq!(plan.connections, 4);
    let declared = usize::try_from(source.declared_memory_bytes(&plan)).unwrap();
    assert!(
        declared <= usize::try_from(217 * MIB).unwrap(),
        "{declared}"
    );

    let session = Arc::new(source.open(&plan).await.unwrap());
    let base = ALLOC.allocated();
    let peak_before = ALLOC.max_allocated();
    let mut handles = Vec::new();
    for split in plan.splits.clone() {
        let s = Arc::clone(&session);
        handles.push(tokio::spawn(async move {
            let mut r = s.read(&split).await.unwrap();
            let mut n = 0usize;
            // The writer holds the batch it writes and the one waiting.
            let mut held = std::collections::VecDeque::new();
            while let Some(b) = r.next().await {
                let b = b.unwrap();
                n += b.num_rows();
                held.push_back(b);
                if held.len() > 2 {
                    held.pop_front();
                }
                // A slow writer: the read must not run ahead of it.
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            n
        }));
    }
    let mut read = 0;
    for h in handles {
        read += h.await.unwrap();
    }
    assert!(
        peak_before < base + declared,
        "the setup alone used {peak_before}"
    );
    let peak = ALLOC.max_allocated().saturating_sub(base);
    eprintln!(
        "read {read} rows in responses of {} KiB: peak {} KiB, declared {} KiB plus {} KiB slack",
        full >> 10,
        peak >> 10,
        declared >> 10,
        SLACK >> 10
    );
    assert_eq!(read, STREAMS * RESPONSES * usize::try_from(rows).unwrap());
    assert_eq!(most_open.load(Ordering::SeqCst), 1, "one stream at a time");
    assert!(
        peak <= declared + SLACK,
        "peak {peak} over {declared} + {SLACK}"
    );

    a_larger_response_fails_with_its_size(memory, &request).await;
}

/// A response larger than the read accepts fails with its size, before it
/// is decompressed, and no retry repeats it.
async fn a_larger_response_fails_with_its_size(memory: ReadMemory, request: &PlanRequest) {
    let (schema, message, rows) = encoded(memory.max_decoded_bytes + MIB);
    let api = Api {
        schema,
        message: Arc::new(message),
        rows,
        open: Arc::new(AtomicUsize::new(0)),
        most_open: Arc::new(AtomicUsize::new(0)),
    };
    let source = BigQuerySource::new(Arc::new(api), "bill")
        .with_clock(Arc::new(|| NOW))
        .with_read_memory(memory);
    let plan = source.plan(request).await.unwrap();
    let session = source.open(&plan).await.unwrap();
    let mut r = session.read(&plan.splits[0]).await.unwrap();
    let err = r.next().await.unwrap().unwrap_err();
    assert!(
        matches!(&err, Error::TooLarge { bytes, limit, .. }
            if *bytes > memory.max_decoded_bytes && *limit == memory.max_decoded_bytes),
        "{err}"
    );
    assert!(!err.is_transient());
    assert!(err.to_string().contains("raise the task's memory"), "{err}");
}
