//! The Parquet sink publishing through a live Iceberg REST catalog
//! (ADR 0127, amendment of 2026-12-30), with an S3 compatible store for
//! the files.
//!
//! The tests run when `DEXAFLOW_ICEBERG_REST_URI` names a catalog (for
//! example Lakekeeper at `http://localhost:8181/catalog`, as
//! `scripts/ci-lakekeeper.sh` starts it in CI) and skip with a note
//! otherwise, except under CI, where they fail. The other variables:
//!
//! - `DEXAFLOW_ICEBERG_REST_WAREHOUSE`: the warehouse asked for in the
//!   configuration call.
//! - `DEXAFLOW_ICEBERG_REST_S3_ENDPOINT`, `DEXAFLOW_ICEBERG_REST_S3_BUCKET`,
//!   `DEXAFLOW_ICEBERG_REST_S3_PREFIX`, `DEXAFLOW_ICEBERG_REST_S3_KEY` and
//!   `DEXAFLOW_ICEBERG_REST_S3_SECRET`: the store the catalog's warehouse
//!   points at, so the files the sink writes are under the location the
//!   catalog accepts.
//! - `DEXAFLOW_ICEBERG_REST_CLIENT_ID` and `..._CLIENT_SECRET` (optional):
//!   an `OAuth2` client of the catalog, `..._SCOPE` its scope.
//!
//! A small fault proxy between the sink and the catalog makes the races
//! and the unknown commit states the amendment names happen on demand.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::too_many_lines,
    clippy::print_stderr,
    reason = "tests"
)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime};

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use dexaflow_engine_core::{
    Attempt, CommitId, CommitOutcome, CommitPlan, CommitStatus, Error, Expected, Generation,
    LoadMode, Manifest, Sink, StagedWriter, StreamRef,
};
use dexaflow_sink_parquet::{
    CatalogAuth, CatalogConfig, Maintenance, ParquetSink, TableLocation, WriterOptions,
};
use futures::StreamExt;
use object_store::aws::AmazonS3Builder;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;

fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

struct Live {
    uri: String,
    warehouse: Option<String>,
    endpoint: String,
    key: String,
    secret: String,
    store: Arc<dyn ObjectStore>,
    bucket: String,
    prefix: String,
    auth: CatalogAuth,
}

fn live() -> Option<Live> {
    let Some(uri) = env("DEXAFLOW_ICEBERG_REST_URI") else {
        assert!(
            std::env::var_os("CI").is_none()
                || std::env::var_os("DEXAFLOW_ENGINE_TEST_ICEBERG_REST_OFF").is_some(),
            "DEXAFLOW_ICEBERG_REST_URI is required under CI"
        );
        eprintln!("DEXAFLOW_ICEBERG_REST_URI is unset: the REST catalog tests are skipped");
        return None;
    };
    let bucket = env("DEXAFLOW_ICEBERG_REST_S3_BUCKET").unwrap_or_else(|| "lake".into());
    let endpoint =
        env("DEXAFLOW_ICEBERG_REST_S3_ENDPOINT").unwrap_or_else(|| "http://localhost:9000".into());
    let key = env("DEXAFLOW_ICEBERG_REST_S3_KEY").unwrap_or_else(|| "minioadmin".into());
    let secret = env("DEXAFLOW_ICEBERG_REST_S3_SECRET").unwrap_or_else(|| "minioadmin".into());
    let store = AmazonS3Builder::new()
        .with_bucket_name(&bucket)
        .with_endpoint(&endpoint)
        .with_allow_http(true)
        .with_region("us-east-1")
        .with_access_key_id(&key)
        .with_secret_access_key(&secret)
        .build()
        .unwrap();
    let auth = match (
        env("DEXAFLOW_ICEBERG_REST_CLIENT_ID"),
        env("DEXAFLOW_ICEBERG_REST_CLIENT_SECRET"),
    ) {
        (Some(client_id), Some(client_secret)) => CatalogAuth::ClientCredentials {
            client_id,
            client_secret,
            scope: env("DEXAFLOW_ICEBERG_REST_SCOPE"),
            server_uri: None,
        },
        _ => CatalogAuth::None,
    };
    Some(Live {
        uri,
        warehouse: env("DEXAFLOW_ICEBERG_REST_WAREHOUSE"),
        endpoint,
        key,
        secret,
        store: Arc::new(store),
        bucket,
        prefix: env("DEXAFLOW_ICEBERG_REST_S3_PREFIX").unwrap_or_else(|| "wh".into()),
        auth,
    })
}

/// A name no earlier run used.
fn unique(what: &str) -> String {
    let n = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{what}_{n}")
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
    ]))
}

fn batch(ids: std::ops::Range<i64>) -> RecordBatch {
    let names: Vec<String> = ids.clone().map(|i| format!("row {i}")).collect();
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(ids)),
            Arc::new(StringArray::from(names)),
        ],
    )
    .unwrap()
}

fn stream() -> StreamRef {
    StreamRef::new("tenant", "sales", "orders").unwrap()
}

fn generation(run: &str) -> Generation {
    Generation {
        run_id: run.into(),
        plan_try: 1,
        plan_epoch: 1,
    }
}

struct Table {
    namespace: String,
    name: String,
    root: String,
    location: String,
}

fn table(l: &Live) -> Table {
    let namespace = unique("ns");
    let name = unique("orders");
    let root = format!("{}/{namespace}/{name}", l.prefix);
    let location = format!("s3://{}/{root}", l.bucket);
    Table {
        namespace,
        name,
        root,
        location,
    }
}

/// A sink of `t` through the catalog at `uri`, with the table created the
/// way the plan creates it.
async fn sink(l: &Live, t: &Table, uri: &str, maintenance: Maintenance) -> ParquetSink {
    sink_removing(l, t, uri, maintenance, None).await
}

/// [`sink`], for a catalog that removes a file no snapshot names once it
/// is `unreferenced_after` old.
async fn sink_removing(
    l: &Live,
    t: &Table,
    uri: &str,
    maintenance: Maintenance,
    unreferenced_after: Option<Duration>,
) -> ParquetSink {
    let s = catalog_sink_removing(l, t, uri, maintenance, unreferenced_after);
    s.ensure_table(&schema()).await.unwrap();
    s
}

/// The same sink without the plan's create, the way a data task opens it.
fn catalog_sink(l: &Live, t: &Table, uri: &str, maintenance: Maintenance) -> ParquetSink {
    catalog_sink_removing(l, t, uri, maintenance, None)
}

fn catalog_sink_removing(
    l: &Live,
    t: &Table,
    uri: &str,
    maintenance: Maintenance,
    unreferenced_after: Option<Duration>,
) -> ParquetSink {
    let mut c = CatalogConfig::new(uri, vec![t.namespace.clone()], &t.name);
    c.warehouse.clone_from(&l.warehouse);
    c.auth = l.auth.clone();
    c.maintenance = maintenance;
    c.unreferenced_after = unreferenced_after;
    c.timeout = Duration::from_secs(5);
    ParquetSink::new(
        Arc::clone(&l.store),
        Path::from(t.root.as_str()),
        &t.location,
        WriterOptions::default(),
    )
    .with_catalog(c)
    .unwrap()
}

async fn staged(s: &ParquetSink, run: &str, rows: std::ops::Range<i64>) -> String {
    let g = generation(run);
    let mut w = s
        .open(&stream(), &g, &Attempt::new("a", 1, 1).unwrap(), schema())
        .await
        .unwrap();
    w.write(&batch(rows)).await.unwrap();
    w.prepare().await.unwrap()
}

async fn manifest(
    s: &ParquetSink,
    run: &str,
    mode: LoadMode,
    expected: Expected,
    rows: std::ops::Range<i64>,
) -> Manifest {
    let marker = staged(s, run, rows).await;
    let m = s.read_marker(&marker).await.unwrap();
    Manifest::build(
        CommitPlan {
            stream: stream(),
            generation: generation(run),
            mode,
            expected,
            cursor_to: None,
            cursor_column: None,
            capture: dexaflow_engine_core::Capture::Cursor,
            unique_key: Vec::new(),
        },
        vec![m],
    )
    .unwrap()
}

async fn visible_ids(l: &Live, s: &ParquetSink) -> Vec<i64> {
    let mut ids = Vec::new();
    for file in s.visible_files().await.unwrap() {
        let bytes = l
            .store
            .get(&s.location(&file.path).unwrap())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        for b in ParquetRecordBatchReaderBuilder::try_new(bytes)
            .unwrap()
            .build()
            .unwrap()
        {
            let b = b.unwrap();
            let col = b
                .column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            ids.extend(col.values().iter().copied());
        }
    }
    ids.sort_unstable();
    ids
}

/// Checks that two independent readers (`DuckDB` and `PyIceberg`), opening
/// the table through the catalog, see exactly `expected`. Runs when
/// `DEXAFLOW_ICEBERG_READERS` names a Python interpreter with both.
fn assert_readers_agree(l: &Live, t: &Table, expected: &[i64]) {
    let expected: Vec<Value> = expected.iter().map(|i| Value::from(*i)).collect();
    assert_readers_see(l, t, "id", &expected);
}

/// The same for the values of `column`, sorted with nulls last.
fn assert_readers_see(l: &Live, t: &Table, column: &str, expected: &[Value]) {
    let Some(python) = env("DEXAFLOW_ICEBERG_READERS") else {
        eprintln!("DEXAFLOW_ICEBERG_READERS is not set: the catalog reader check is skipped");
        return;
    };
    let script = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../scripts/iceberg_rest_readers.py");
    let out = std::process::Command::new(python)
        .arg("-I")
        .arg(script)
        .arg(&l.uri)
        .arg(l.warehouse.as_deref().unwrap_or(""))
        .arg(&t.namespace)
        .arg(&t.name)
        .arg(&l.endpoint)
        .arg(column)
        .env("AWS_ACCESS_KEY_ID", &l.key)
        .env("AWS_SECRET_ACCESS_KEY", &l.secret)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "readers failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let v: Value = serde_json::from_slice(&out.stdout).unwrap();
    for reader in ["pyiceberg", "duckdb"] {
        assert_eq!(v[reader].as_array().unwrap(), expected, "{reader}");
    }
}

/// The table as the catalog serves it.
async fn load(l: &Live, t: &Table) -> Value {
    let client = reqwest::Client::new();
    let url = table_url(l, t).await;
    serde_json::from_slice(&client.get(url).send().await.unwrap().bytes().await.unwrap()).unwrap()
}

/// The catalog address of the table.
async fn table_url(l: &Live, t: &Table) -> String {
    let client = reqwest::Client::new();
    let mut url = format!("{}/v1/config", l.uri);
    if let Some(w) = &l.warehouse {
        url = format!("{url}?warehouse={w}");
    }
    let config: Value =
        serde_json::from_slice(&client.get(url).send().await.unwrap().bytes().await.unwrap())
            .unwrap();
    let prefix = config["overrides"]["prefix"]
        .as_str()
        .or_else(|| config["defaults"]["prefix"].as_str())
        .map_or_else(String::new, |p| format!("/{p}"));
    format!(
        "{}/v1{prefix}/namespaces/{}/tables/{}",
        l.uri, t.namespace, t.name
    )
}

/// The test schema with a new `note` column first.
fn noted_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("note", DataType::Utf8, false),
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
    ]))
}

fn noted(ids: std::ops::Range<i64>) -> RecordBatch {
    let notes: Vec<String> = ids.clone().map(|i| format!("note {i}")).collect();
    let names: Vec<String> = ids.clone().map(|i| format!("row {i}")).collect();
    RecordBatch::try_new(
        noted_schema(),
        vec![
            Arc::new(StringArray::from(notes)),
            Arc::new(Int64Array::from_iter_values(ids)),
            Arc::new(StringArray::from(names)),
        ],
    )
    .unwrap()
}

/// An append of `ids` with the `note` column, planned the way the engine
/// plans it: the table check first, then the data task.
async fn noted_manifest(
    at: (&Live, &Table, &str),
    s: &ParquetSink,
    run: &str,
    ids: std::ops::Range<i64>,
) -> Manifest {
    planned_manifest(at, s, run, &noted(ids)).await
}

/// An append of `batch`, planned the way the engine plans it.
async fn planned_manifest(
    (l, t, uri): (&Live, &Table, &str),
    s: &ParquetSink,
    run: &str,
    batch: &RecordBatch,
) -> Manifest {
    let schema = batch.schema();
    s.accepts(&schema).await.unwrap();
    s.ensure_table(&schema).await.unwrap();
    let planned = s.table_schema(&schema).await.unwrap();
    let data = catalog_sink(l, t, uri, Maintenance::Engine)
        .with_table_schema(Some(&planned))
        .unwrap();
    let mut writer = data
        .open(
            &stream(),
            &generation(run),
            &Attempt::new("a", 1, 1).unwrap(),
            Arc::clone(&schema),
        )
        .await
        .unwrap();
    writer.write(batch).await.unwrap();
    let marker = writer.prepare().await.unwrap();
    let done = data.read_marker(&marker).await.unwrap();
    let head = s.read_cursor().await.unwrap();
    Manifest::build(
        CommitPlan {
            stream: stream(),
            generation: generation(run),
            mode: LoadMode::Append,
            expected: Expected::Cursor(head.and_then(|h| h.cursor)),
            cursor_to: None,
            cursor_column: None,
            capture: dexaflow_engine_core::Capture::Cursor,
            unique_key: Vec::new(),
        },
        vec![done],
    )
    .unwrap()
}

/// What the fault proxy does to the next table commit it sees.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    /// Forward every request untouched.
    None,
    /// Forward the commit, then answer 502: applied, state unknown.
    AppliedThen502,
    /// Answer 500 without forwarding: not applied, state unknown.
    Drop500,
    /// Answer 503 without forwarding: the catalog did nothing.
    Unavailable503,
    /// Hold the commit past the client timeout, forward it after the
    /// client has given up and read the table back.
    LateApply,
    /// Hold the commit until the test releases it.
    Hold,
}

#[derive(Default)]
struct Counters {
    commits: AtomicUsize,
    conflicts: AtomicUsize,
    arrived: tokio::sync::Notify,
    release: tokio::sync::Notify,
    /// Set while a late commit is held: the next commit waits for it.
    late: std::sync::atomic::AtomicBool,
    landed: tokio::sync::Notify,
    /// Storage credential answers that went through.
    vends: AtomicUsize,
    /// Rewrite every vended expiry to one second from now.
    short_credentials: std::sync::atomic::AtomicBool,
}

struct Proxy {
    uri: String,
    fault: Arc<Mutex<Fault>>,
    n: Arc<Counters>,
}

/// Waits for the held commit to reach the proxy, failing the test rather
/// than hanging when it never comes.
async fn arrived(p: &Proxy) {
    tokio::time::timeout(Duration::from_secs(30), p.n.arrived.notified())
        .await
        .expect("the commit never reached the proxy");
}

/// A proxy in front of `upstream` that applies one fault to the next
/// table commit and counts the commits that reached the catalog.
async fn proxy(upstream: &str) -> Proxy {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let fault = Arc::new(Mutex::new(Fault::None));
    let n = Arc::new(Counters::default());
    let upstream = upstream.trim_end_matches('/').to_owned();
    let base_path = upstream
        .splitn(4, '/')
        .nth(3)
        .map_or_else(String::new, |p| format!("/{p}"));
    let (f, c) = (Arc::clone(&fault), Arc::clone(&n));
    let uri = format!("http://{addr}{base_path}");
    tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = listener.accept().await else {
                return;
            };
            let (f, c, up, bp) = (
                Arc::clone(&f),
                Arc::clone(&c),
                upstream.clone(),
                base_path.clone(),
            );
            tokio::spawn(async move {
                let _ = serve(sock, &up, &bp, f, c).await;
            });
        }
    });
    Proxy { uri, fault, n }
}

async fn read_request(
    sock: &mut TcpStream,
) -> Option<(String, String, Vec<(String, String)>, Vec<u8>)> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 8192];
    let head_end = loop {
        let n = sock.read(&mut chunk).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
        if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break i + 4;
        }
    };
    let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
    let mut lines = head.split("\r\n");
    let mut first = lines.next()?.split(' ');
    let method = first.next()?.to_owned();
    let path = first.next()?.to_owned();
    let mut headers = Vec::new();
    let mut len = 0usize;
    for l in lines.filter(|l| !l.is_empty()) {
        if let Some((k, v)) = l.split_once(':') {
            let (k, v) = (k.trim().to_owned(), v.trim().to_owned());
            if k.eq_ignore_ascii_case("content-length") {
                len = v.parse().ok()?;
            }
            headers.push((k, v));
        }
    }
    let mut body = buf[head_end..].to_vec();
    while body.len() < len {
        let n = sock.read(&mut chunk).await.ok()?;
        if n == 0 {
            return None;
        }
        body.extend_from_slice(&chunk[..n]);
    }
    Some((method, path, headers, body))
}

async fn respond(sock: &mut TcpStream, status: u16, body: &[u8]) {
    let head = format!(
        "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
        body.len()
    );
    let _ = sock.write_all(head.as_bytes()).await;
    let _ = sock.write_all(body).await;
    let _ = sock.shutdown().await;
}

/// `body` with every vended expiry one second from now.
fn shorten_expiry(body: &[u8]) -> Vec<u8> {
    let Ok(mut v) = serde_json::from_slice::<Value>(body) else {
        return body.to_vec();
    };
    let soon = (SystemTime::now() + Duration::from_secs(1))
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
        .as_millis()
        .to_string();
    if let Some(creds) = v
        .get_mut("storage-credentials")
        .and_then(Value::as_array_mut)
    {
        for c in creds {
            if let Some(config) = c.get_mut("config").and_then(Value::as_object_mut) {
                for k in ["expiration-time", "s3.session-token-expires-at-ms"] {
                    if config.contains_key(k) {
                        config.insert(k.into(), Value::String(soon.clone()));
                    }
                }
            }
        }
    }
    serde_json::to_vec(&v).unwrap()
}

async fn serve(
    mut sock: TcpStream,
    upstream: &str,
    base_path: &str,
    fault: Arc<Mutex<Fault>>,
    n: Arc<Counters>,
) -> Option<()> {
    let (method, path, headers, body) = read_request(&mut sock).await?;
    let rest = path.strip_prefix(base_path).unwrap_or(&path);
    let host = upstream
        .splitn(4, '/')
        .take(3)
        .collect::<Vec<_>>()
        .join("/");
    let url = format!("{host}{base_path}{rest}");
    let is_commit = method == "POST" && rest.contains("/tables/") && !rest.ends_with("/metrics");
    let this = if is_commit {
        let mut f = fault.lock().await;
        std::mem::replace(&mut *f, Fault::None)
    } else {
        Fault::None
    };
    if is_commit && this == Fault::None && n.late.swap(false, Ordering::SeqCst) {
        // The retry of a held commit is let through only after that one
        // landed, so it meets the requirement the late commit broke.
        n.landed.notified().await;
    }
    let forward = || async {
        let client = reqwest::Client::new();
        let mut req = client.request(method.parse().unwrap(), &url);
        for (k, v) in &headers {
            if !k.eq_ignore_ascii_case("host") && !k.eq_ignore_ascii_case("content-length") {
                req = req.header(k, v);
            }
        }
        let answer = req.body(body.clone()).send().await.unwrap();
        let status = answer.status().as_u16();
        (status, answer.bytes().await.unwrap().to_vec())
    };
    let err = |code: u16, kind: &str| {
        format!(r#"{{"error":{{"message":"injected","type":"{kind}","code":{code}}}}}"#)
            .into_bytes()
    };
    let count = |s: u16| {
        if s == 200 {
            n.commits.fetch_add(1, Ordering::SeqCst);
        } else if s == 409 {
            n.conflicts.fetch_add(1, Ordering::SeqCst);
        }
    };
    match this {
        Fault::None => {
            let (s, mut b) = forward().await;
            if is_commit {
                count(s);
            }
            if method == "GET"
                && rest
                    .split('?')
                    .next()
                    .is_some_and(|r| r.ends_with("/credentials"))
            {
                n.vends.fetch_add(1, Ordering::SeqCst);
                if n.short_credentials.load(Ordering::SeqCst) {
                    b = shorten_expiry(&b);
                }
            }
            respond(&mut sock, s, &b).await;
        }
        Fault::Hold => {
            n.arrived.notify_one();
            n.release.notified().await;
            let (s, b) = forward().await;
            count(s);
            respond(&mut sock, s, &b).await;
        }
        Fault::AppliedThen502 => {
            let (s, _) = forward().await;
            count(s);
            respond(&mut sock, 502, &err(502, "CommitStateUnknownException")).await;
        }
        Fault::Drop500 => respond(&mut sock, 500, &err(500, "CommitStateUnknownException")).await,
        Fault::Unavailable503 => {
            respond(&mut sock, 503, &err(503, "ServiceUnavailableException")).await;
        }
        Fault::LateApply => {
            // Past the sink's 5 s timeout, so it gives up, reads the table
            // back, finds nothing and retries on the same head; the retry
            // is answered only after this one landed.
            n.late.store(true, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_secs(6)).await;
            let (s, _) = forward().await;
            count(s);
            n.landed.notify_one();
            drop(sock);
        }
    }
    Some(())
}

#[tokio::test]
async fn a_table_published_through_the_catalog_is_listed_and_readable() {
    let Some(l) = live() else { return };
    let t = table(&l);
    let s = sink(&l, &t, &l.uri, Maintenance::Engine).await;
    s.check_catalog().await.unwrap();
    let m1 = manifest(&s, "r1", LoadMode::Append, Expected::Cursor(None), 0..100).await;
    assert_eq!(s.commit(&m1).await.unwrap(), CommitOutcome::Applied);
    let m2 = manifest(&s, "r2", LoadMode::Append, Expected::Cursor(None), 100..150).await;
    assert_eq!(s.commit(&m2).await.unwrap(), CommitOutcome::Applied);
    assert_eq!(visible_ids(&l, &s).await, (0..150).collect::<Vec<_>>());
    // A replay finds its commit through the catalog.
    assert_eq!(s.commit(&m1).await.unwrap(), CommitOutcome::AlreadyApplied);
    assert_eq!(
        s.status(&CommitId::of(&stream(), &generation("r2")))
            .await
            .unwrap(),
        CommitStatus::Applied
    );
    // The catalog serves the table: two snapshots, the sink head in the
    // properties, and no metadata file written by the sink itself.
    let loaded = load(&l, &t).await;
    let md = &loaded["metadata"];
    assert_eq!(md["snapshots"].as_array().unwrap().len(), 2, "{loaded}");
    assert_eq!(
        md["properties"]["dexaflow.commit-id"].as_str(),
        Some(CommitId::of(&stream(), &generation("r2")).as_str())
    );
    assert!(
        !loaded["metadata-location"]
            .as_str()
            .unwrap()
            .ends_with("/metadata/v2.metadata.json")
    );
    let hint = l
        .store
        .head(&Path::from(format!(
            "{}/metadata/version-hint.text",
            t.root
        )))
        .await;
    assert!(matches!(hint, Err(object_store::Error::NotFound { .. })));
    // A replace drops the appended rows for readers of the catalog.
    let m3 = manifest(
        &s,
        "r3",
        LoadMode::Replace,
        Expected::Replaces(Some(CommitId::of(&stream(), &generation("r2")))),
        500..510,
    )
    .await;
    assert_eq!(s.commit(&m3).await.unwrap(), CommitOutcome::Applied);
    assert_eq!(visible_ids(&l, &s).await, (500..510).collect::<Vec<_>>());
    assert_readers_agree(&l, &t, &(500..510).collect::<Vec<_>>());
    // The commit check succeeds on an existing table and changes nothing.
    s.check_catalog().await.unwrap();
    let after = load(&l, &t).await;
    assert_eq!(
        after["metadata"]["current-snapshot-id"],
        load(&l, &t).await["metadata"]["current-snapshot-id"]
    );
    assert_eq!(after["metadata"]["snapshots"].as_array().unwrap().len(), 3);
}

#[tokio::test]
async fn a_new_column_is_added_through_the_catalog_with_the_next_field_id() {
    let Some(l) = live() else { return };
    let t = table(&l);
    let s = sink(&l, &t, &l.uri, Maintenance::Engine).await;
    let m1 = manifest(&s, "r1", LoadMode::Append, Expected::Cursor(None), 0..3).await;
    assert_eq!(s.commit(&m1).await.unwrap(), CommitOutcome::Applied);
    let m2 = noted_manifest((&l, &t, &l.uri), &s, "r2", 10..12).await;
    assert_eq!(s.commit(&m2).await.unwrap(), CommitOutcome::Applied);
    let md = &load(&l, &t).await["metadata"];
    assert_eq!(md["current-schema-id"], 1, "{md}");
    assert_eq!(md["last-column-id"], 3, "{md}");
    let schemas = md["schemas"].as_array().unwrap();
    assert_eq!(schemas.len(), 2, "{md}");
    let current = schemas.iter().find(|s| s["schema-id"] == 1).unwrap();
    let note = &current["fields"][2];
    assert_eq!(
        (&note["name"], &note["id"], &note["required"]),
        (&Value::from("note"), &Value::from(3), &Value::from(false)),
        "{md}"
    );
    // The catalog does not keep the snapshot list in time order.
    let current = md["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["snapshot-id"] == md["current-snapshot-id"])
        .unwrap();
    assert_eq!(current["schema-id"], 1, "{md}");
    // A replay of the evolving commit changes nothing.
    assert_eq!(s.commit(&m2).await.unwrap(), CommitOutcome::AlreadyApplied);
    assert_eq!(
        load(&l, &t).await["metadata"]["schemas"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    // A later generation with the same columns adds no schema.
    let m3 = noted_manifest((&l, &t, &l.uri), &s, "r3", 20..21).await;
    assert_eq!(s.commit(&m3).await.unwrap(), CommitOutcome::Applied);
    assert_eq!(
        load(&l, &t).await["metadata"]["schemas"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    // A second new column becomes schema 2, the current one.
    let mut fields = noted_schema().fields().to_vec();
    fields.push(Arc::new(Field::new("tag", DataType::Int64, true)));
    let tagged = noted(30..31);
    let mut columns = tagged.columns().to_vec();
    columns.push(Arc::new(Int64Array::from(vec![Some(9)])));
    let tagged = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
    let m4 = planned_manifest((&l, &t, &l.uri), &s, "r4", &tagged).await;
    assert_eq!(s.commit(&m4).await.unwrap(), CommitOutcome::Applied);
    let md = &load(&l, &t).await["metadata"];
    assert_eq!(md["current-schema-id"], 2, "{md}");
    assert_eq!(md["last-column-id"], 4, "{md}");
    assert_eq!(md["schemas"].as_array().unwrap().len(), 3, "{md}");
    assert_eq!(visible_ids(&l, &s).await, [0, 1, 2, 10, 11, 20, 30]);
    assert_readers_agree(&l, &t, &[0, 1, 2, 10, 11, 20, 30]);
    // Rows written before the column was added read it as null.
    let notes: Vec<Value> = ["note 10", "note 11", "note 20", "note 30"]
        .into_iter()
        .map(Value::from)
        .chain(std::iter::repeat_n(Value::Null, 3))
        .collect();
    assert_readers_see(&l, &t, "note", &notes);
    // Dropping the column is refused at plan.
    assert!(matches!(
        s.ensure_table(&schema()).await,
        Err(Error::SchemaMismatch(_))
    ));
}

#[tokio::test]
async fn a_schema_another_writer_set_after_the_plan_refuses_the_commit() {
    let Some(l) = live() else { return };
    let t = table(&l);
    let p = proxy(&l.uri).await;
    let s = sink(&l, &t, &p.uri, Maintenance::Engine).await;
    let m1 = manifest(&s, "r1", LoadMode::Append, Expected::Cursor(None), 0..3).await;
    assert_eq!(s.commit(&m1).await.unwrap(), CommitOutcome::Applied);
    let m2 = noted_manifest((&l, &t, &p.uri), &s, "r2", 10..12).await;
    // The sink reads the head and sends its commit; another writer adds
    // its own column under the same ids before the commit arrives.
    *p.fault.lock().await = Fault::Hold;
    let held = tokio::spawn(async move { s.commit(&m2).await });
    arrived(&p).await;
    let other = serde_json::json!({
        "requirements": [],
        "updates": [
            { "action": "add-schema", "last-column-id": 3, "schema": {
                "type": "struct", "schema-id": 1, "fields": [
                    { "id": 1, "name": "id", "required": true, "type": "long" },
                    { "id": 2, "name": "name", "required": false, "type": "string" },
                    { "id": 3, "name": "other", "required": false, "type": "int" },
                ]}},
            { "action": "set-current-schema", "schema-id": -1 },
        ],
    });
    let answer = reqwest::Client::new()
        .post(table_url(&l, &t).await)
        .header("content-type", "application/json")
        .body(other.to_string())
        .send()
        .await
        .unwrap();
    assert!(
        answer.status().is_success(),
        "{}",
        answer.text().await.unwrap()
    );
    p.n.release.notify_one();
    // The requirement refuses the commit, and the reloaded head no longer
    // takes the files: their ids name another column now.
    let refused = tokio::time::timeout(Duration::from_secs(60), held)
        .await
        .expect("the held commit never ended")
        .unwrap();
    assert!(
        matches!(&refused, Err(Error::SchemaMismatch(_))),
        "{refused:?}"
    );
    assert_eq!(p.n.conflicts.load(Ordering::SeqCst), 1);
    let md = &load(&l, &t).await["metadata"];
    assert_eq!(md["snapshots"].as_array().unwrap().len(), 1, "{md}");
}

#[tokio::test]
async fn a_concurrent_commit_is_refused_by_the_requirement_and_retried() {
    let Some(l) = live() else { return };
    let t = table(&l);
    let direct = sink(&l, &t, &l.uri, Maintenance::Engine).await;
    let first = manifest(
        &direct,
        "r1",
        LoadMode::Append,
        Expected::Cursor(None),
        0..10,
    )
    .await;
    assert_eq!(direct.commit(&first).await.unwrap(), CommitOutcome::Applied);

    // The proxied sink reads the head, then another writer commits before
    // its own commit arrives: the catalog refuses it with a 409, and the
    // sink retries on the new head because its precondition still holds.
    let p = proxy(&l.uri).await;
    let raced = sink(&l, &t, &p.uri, Maintenance::Engine).await;
    let theirs = manifest(
        &direct,
        "r2",
        LoadMode::Append,
        Expected::Cursor(None),
        10..20,
    )
    .await;
    let ours = manifest(
        &raced,
        "r3",
        LoadMode::Append,
        Expected::Cursor(None),
        20..30,
    )
    .await;
    *p.fault.lock().await = Fault::Hold;
    let held = tokio::spawn(async move {
        let out = raced.commit(&ours).await;
        (raced, out)
    });
    arrived(&p).await;
    assert_eq!(
        direct.commit(&theirs).await.unwrap(),
        CommitOutcome::Applied
    );
    p.n.release.notify_one();
    let (raced, out) = tokio::time::timeout(Duration::from_secs(60), held)
        .await
        .expect("the held commit never ended")
        .unwrap();
    assert_eq!(out.unwrap(), CommitOutcome::Applied);
    assert_eq!(
        p.n.conflicts.load(Ordering::SeqCst),
        1,
        "the held commit met a 409"
    );
    assert_eq!(
        p.n.commits.load(Ordering::SeqCst),
        1,
        "and its retry applied"
    );
    assert_eq!(visible_ids(&l, &raced).await, (0..30).collect::<Vec<_>>());
    assert_readers_agree(&l, &t, &(0..30).collect::<Vec<_>>());

    // A replace planned against r1 loses to the appends: a conflict, never
    // a publish on a table it did not plan from.
    let stale = manifest(
        &raced,
        "r4",
        LoadMode::Replace,
        Expected::Replaces(Some(CommitId::of(&stream(), &generation("r1")))),
        0..1,
    )
    .await;
    assert!(matches!(raced.commit(&stale).await, Err(Error::Conflict)));
}

#[tokio::test]
async fn an_unknown_commit_state_is_read_back_before_any_retry() {
    let Some(l) = live() else { return };
    let t = table(&l);
    let p = proxy(&l.uri).await;
    let s = sink(&l, &t, &p.uri, Maintenance::Engine).await;
    let m1 = manifest(&s, "r1", LoadMode::Append, Expected::Cursor(None), 0..10).await;
    assert_eq!(s.commit(&m1).await.unwrap(), CommitOutcome::Applied);

    // Applied, then 502: the read back finds the commit id.
    *p.fault.lock().await = Fault::AppliedThen502;
    let m2 = manifest(&s, "r2", LoadMode::Append, Expected::Cursor(None), 10..20).await;
    assert_eq!(s.commit(&m2).await.unwrap(), CommitOutcome::AlreadyApplied);

    // Not applied, 500: the read back finds nothing and the retry applies.
    *p.fault.lock().await = Fault::Drop500;
    let m3 = manifest(&s, "r3", LoadMode::Append, Expected::Cursor(None), 20..30).await;
    assert_eq!(s.commit(&m3).await.unwrap(), CommitOutcome::Applied);

    // Unavailable, 503: a pause, then the retry applies.
    *p.fault.lock().await = Fault::Unavailable503;
    let m4 = manifest(&s, "r4", LoadMode::Append, Expected::Cursor(None), 30..40).await;
    assert_eq!(s.commit(&m4).await.unwrap(), CommitOutcome::Applied);

    // The first request lands after the client gave up and read back: the
    // retry meets a 409 and the commit ends already applied, once.
    *p.fault.lock().await = Fault::LateApply;
    let m5 = manifest(&s, "r5", LoadMode::Append, Expected::Cursor(None), 40..50).await;
    let conflicts = p.n.conflicts.load(Ordering::SeqCst);
    assert_eq!(s.commit(&m5).await.unwrap(), CommitOutcome::AlreadyApplied);
    assert_eq!(p.n.conflicts.load(Ordering::SeqCst), conflicts + 1);

    assert_eq!(visible_ids(&l, &s).await, (0..50).collect::<Vec<_>>());
    assert_readers_agree(&l, &t, &(0..50).collect::<Vec<_>>());
    let loaded = load(&l, &t).await;
    let snaps = loaded["metadata"]["snapshots"].as_array().unwrap();
    assert_eq!(snaps.len(), 5, "one snapshot per commit, never two");
}

#[tokio::test]
async fn only_the_maintenance_owner_deletes_replaced_files() {
    let Some(l) = live() else { return };
    // A clock past the retention, so every replaced file is old enough to
    // go for an engine that owns maintenance.
    let later: dexaflow_sink_parquet::Clock =
        Arc::new(|| SystemTime::now() + Duration::from_hours(30 * 24));
    for owner in [Maintenance::Catalog, Maintenance::Engine] {
        let t = table(&l);
        let s = sink(&l, &t, &l.uri, owner).await;
        let m1 = manifest(&s, "r1", LoadMode::Replace, Expected::Replaces(None), 0..10).await;
        assert_eq!(s.commit(&m1).await.unwrap(), CommitOutcome::Applied);
        let m2 = manifest(
            &s,
            "r2",
            LoadMode::Replace,
            Expected::Replaces(Some(CommitId::of(&stream(), &generation("r1")))),
            10..20,
        )
        .await;
        assert_eq!(s.commit(&m2).await.unwrap(), CommitOutcome::Applied);
        let s = s.with_clock(Arc::clone(&later));
        let deleted = s.sweep().await.unwrap();
        match owner {
            Maintenance::Catalog => assert_eq!(deleted, 0, "the engine deleted nothing"),
            Maintenance::Engine => assert!(deleted > 0, "the sweep removed the replaced files"),
        }
        assert_eq!(
            load(&l, &t).await["metadata"]["snapshots"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        assert_eq!(visible_ids(&l, &s).await, (10..20).collect::<Vec<_>>());
    }
}

#[tokio::test]
async fn a_catalog_that_removes_unnamed_files_gets_no_file_older_than_half_its_age() {
    let Some(l) = live() else { return };
    // Past half of a two day removal age, well within half the retention.
    let later: dexaflow_sink_parquet::Clock =
        Arc::new(|| SystemTime::now() + Duration::from_hours(30));
    let t = table(&l);
    let removing = sink_removing(
        &l,
        &t,
        &l.uri,
        Maintenance::Catalog,
        Some(Duration::from_hours(48)),
    )
    .await;
    let staged_m = manifest(
        &removing,
        "r1",
        LoadMode::Append,
        Expected::Cursor(None),
        0..10,
    )
    .await;
    let removing = removing.with_clock(Arc::clone(&later));
    let result = removing.commit(&staged_m).await;
    assert!(
        matches!(&result, Err(Error::Stale(e)) if e.contains("publish window")),
        "{result:?}"
    );
    assert_eq!(visible_ids(&l, &removing).await, Vec::<i64>::new());
    // The same files are young enough for a catalog that keeps them.
    let keeping = sink(&l, &t, &l.uri, Maintenance::Catalog).await;
    let staged_m = manifest(
        &keeping,
        "r2",
        LoadMode::Append,
        Expected::Cursor(None),
        10..20,
    )
    .await;
    assert_eq!(
        keeping.with_clock(later).commit(&staged_m).await.unwrap(),
        CommitOutcome::Applied
    );
}

#[tokio::test]
async fn a_long_cursor_is_refused_where_the_catalog_removes_its_record() {
    let Some(l) = live() else { return };
    let t = table(&l);
    let long = dexaflow_engine_core::Cursor("x".repeat(4097));
    let plan = |run: &str| CommitPlan {
        stream: stream(),
        generation: generation(run),
        mode: LoadMode::Append,
        expected: Expected::Cursor(None),
        cursor_to: Some(long.clone()),
        cursor_column: Some("id".into()),
        capture: dexaflow_engine_core::Capture::Cursor,
        unique_key: Vec::new(),
    };
    let removing = sink_removing(
        &l,
        &t,
        &l.uri,
        Maintenance::Catalog,
        Some(Duration::from_hours(72)),
    )
    .await;
    let marker = staged(&removing, "r1", 0..10).await;
    let staged_m = Manifest::build(
        plan("r1"),
        vec![removing.read_marker(&marker).await.unwrap()],
    )
    .unwrap();
    let result = removing.commit(&staged_m).await;
    assert!(
        matches!(&result, Err(Error::Invalid(e)) if e.contains("longer than 4096 bytes")),
        "{result:?}"
    );
    assert_eq!(visible_ids(&l, &removing).await, Vec::<i64>::new());
    // A catalog that keeps every file takes it, in the engine manifest.
    let keeping = sink(&l, &t, &l.uri, Maintenance::Catalog).await;
    let marker = staged(&keeping, "r2", 0..10).await;
    let staged_m = Manifest::build(
        plan("r2"),
        vec![keeping.read_marker(&marker).await.unwrap()],
    )
    .unwrap();
    assert_eq!(
        keeping.commit(&staged_m).await.unwrap(),
        CommitOutcome::Applied
    );
}

// ------------------------------------------------------ killed commits

/// A warehouse of the same catalog that places tables itself and vends
/// short lived keys for them, and admin keys to its store for the checks.
struct Vending {
    warehouse: String,
    bucket: String,
    store: Arc<dyn ObjectStore>,
}

fn vending() -> Option<Vending> {
    let Some(warehouse) = env("DEXAFLOW_ICEBERG_REST_VENDED_WAREHOUSE") else {
        assert!(
            std::env::var_os("CI").is_none()
                || std::env::var_os("DEXAFLOW_ENGINE_TEST_ICEBERG_REST_OFF").is_some(),
            "DEXAFLOW_ICEBERG_REST_VENDED_WAREHOUSE is required under CI"
        );
        eprintln!(
            "DEXAFLOW_ICEBERG_REST_VENDED_WAREHOUSE is unset: the vended credentials test is skipped"
        );
        return None;
    };
    let bucket =
        env("DEXAFLOW_ICEBERG_REST_VENDED_S3_BUCKET").unwrap_or_else(|| "vend-lake".into());
    let store = AmazonS3Builder::new()
        .with_bucket_name(&bucket)
        .with_endpoint(
            env("DEXAFLOW_ICEBERG_REST_VENDED_S3_ENDPOINT")
                .unwrap_or_else(|| "http://127.0.0.1:9010".into()),
        )
        .with_allow_http(true)
        .with_region("us-east-1")
        .with_access_key_id(
            env("DEXAFLOW_ICEBERG_REST_VENDED_S3_KEY").unwrap_or_else(|| "minioadmin".into()),
        )
        .with_secret_access_key(
            env("DEXAFLOW_ICEBERG_REST_VENDED_S3_SECRET").unwrap_or_else(|| "minioadmin".into()),
        )
        .build()
        .unwrap();
    Some(Vending {
        warehouse,
        bucket,
        store: Arc::new(store),
    })
}

#[tokio::test]
#[allow(
    clippy::many_single_char_names,
    reason = "the helpers of this file use the same names"
)]
async fn a_table_the_catalog_places_is_written_with_the_keys_it_vends_and_renews() {
    let Some(l) = live() else { return };
    let Some(v) = vending() else { return };
    let p = proxy(&l.uri).await;
    p.n.short_credentials.store(true, Ordering::SeqCst);
    let t = table(&l);
    let mut c = CatalogConfig::new(&p.uri, vec![t.namespace.clone()], &t.name);
    c.warehouse = Some(v.warehouse.clone());
    c.auth = l.auth.clone();
    c.location = TableLocation::Catalog;
    c.vended_credentials = true;
    c.timeout = Duration::from_secs(5);
    let sink = || {
        // The sink connection's store, which holds no key to the catalog's.
        ParquetSink::new(
            Arc::clone(&l.store),
            Path::from(t.root.as_str()),
            &t.location,
            WriterOptions::default(),
        )
        .with_catalog(c.clone())
        .unwrap()
    };
    // The plan creates the table where the catalog chooses.
    let plan = sink();
    plan.ensure_table(&schema()).await.unwrap();
    plan.check_catalog().await.unwrap();
    let placed = Live {
        warehouse: Some(v.warehouse.clone()),
        ..live().unwrap()
    };
    let location = load(&placed, &t).await["metadata"]["location"]
        .as_str()
        .unwrap()
        .trim_end_matches('/')
        .to_owned();
    assert!(
        location.starts_with(&format!("s3://{}/", v.bucket)),
        "{location}"
    );
    assert_ne!(location, t.location);
    // The tasks after the plan write there with the vended keys, and fetch
    // them again once the first set is about to expire.
    let s = sink().at_catalog_table().await.unwrap();
    let m1 = manifest(&s, "r1", LoadMode::Append, Expected::Cursor(None), 0..100).await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let m2 = manifest(&s, "r2", LoadMode::Append, Expected::Cursor(None), 100..150).await;
    assert_eq!(s.commit(&m1).await.unwrap(), CommitOutcome::Applied);
    assert_eq!(s.commit(&m2).await.unwrap(), CommitOutcome::Applied);
    assert!(
        p.n.vends.load(Ordering::SeqCst) >= 2,
        "the keys were never renewed ({} fetches)",
        p.n.vends.load(Ordering::SeqCst)
    );
    // Keys that live long are fetched once and reused by every request.
    p.n.short_credentials.store(false, Ordering::SeqCst);
    let reused = sink().at_catalog_table().await.unwrap();
    p.n.vends.store(0, Ordering::SeqCst);
    let m3 = manifest(
        &reused,
        "r3",
        LoadMode::Append,
        Expected::Cursor(None),
        150..160,
    )
    .await;
    assert_eq!(reused.commit(&m3).await.unwrap(), CommitOutcome::Applied);
    assert_eq!(
        p.n.vends.load(Ordering::SeqCst),
        0,
        "the cached keys were fetched again"
    );
    // The files are in the catalog's store under its location, and nothing
    // went to the sink connection's.
    let prefix = location
        .strip_prefix(&format!("s3://{}/", v.bucket))
        .unwrap()
        .to_owned();
    let mut ids = Vec::new();
    for file in s.visible_files().await.unwrap() {
        let path = Path::from(format!("{prefix}/{}", file.path));
        let bytes = v.store.get(&path).await.unwrap().bytes().await.unwrap();
        for b in ParquetRecordBatchReaderBuilder::try_new(bytes)
            .unwrap()
            .build()
            .unwrap()
        {
            let b = b.unwrap();
            let col = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            ids.extend(col.values().iter().copied());
        }
    }
    ids.sort_unstable();
    assert_eq!(ids, (0..160).collect::<Vec<_>>());
    let stray: Vec<_> = l
        .store
        .list(Some(&Path::from(t.root.as_str())))
        .collect::<Vec<_>>()
        .await;
    assert!(
        stray.is_empty(),
        "files under the sink connection's root: {stray:?}"
    );
}

const KILL_ENV: &str = "DEXAFLOW_REST_KILL_SPEC";
const KILL_TAG: &str = "RESTKILL";

/// What a killed commit process runs: the table, the manifest to commit
/// and the step to halt at.
#[derive(serde::Serialize, serde::Deserialize)]
struct KillSpec {
    namespace: String,
    name: String,
    root: String,
    location: String,
    manifest: Manifest,
    kill_at: String,
    /// The file the child creates when it halts.
    halted: String,
}

/// Creates the halt file at its step and parks until the parent kills the
/// process, so nothing after that step runs and nothing cleans up.
struct Halt {
    at: String,
    file: String,
}

impl dexaflow_engine_core::StepObserver for Halt {
    fn reached(&self, step: dexaflow_engine_core::Step) {
        if step.to_string() == self.at {
            std::fs::write(&self.file, KILL_TAG).unwrap();
            loop {
                std::thread::park();
            }
        }
    }
}

/// The child half of the killed commit test: runs only when the parent
/// starts this binary again with the spec.
#[tokio::test]
async fn child_commit_process() {
    let Ok(raw) = std::env::var(KILL_ENV) else {
        return;
    };
    let Some(l) = live() else { return };
    let spec: KillSpec = serde_json::from_str(&raw).unwrap();
    let t = Table {
        namespace: spec.namespace,
        name: spec.name,
        root: spec.root,
        location: spec.location,
    };
    let s = sink(&l, &t, &l.uri, Maintenance::Engine)
        .await
        .with_observer(Arc::new(Halt {
            at: spec.kill_at,
            file: spec.halted,
        }));
    let _ = s.commit(&spec.manifest).await;
    panic!("the commit passed the step it was to halt at");
}

#[test]
fn a_commit_killed_at_any_step_then_retried_publishes_once() {
    let Some(l) = live() else { return };
    if std::env::var(KILL_ENV).is_ok() {
        return;
    }
    let rt = tokio::runtime::Runtime::new().unwrap();
    for (step, after) in [
        ("manifest_written", false),
        ("snapshot_written", false),
        ("published", true),
    ] {
        let t = table(&l);
        let s = rt.block_on(sink(&l, &t, &l.uri, Maintenance::Engine));
        let m = rt.block_on(manifest(
            &s,
            "r1",
            LoadMode::Append,
            Expected::Cursor(None),
            0..40,
        ));
        let dir = tempfile::tempdir().unwrap();
        let halted = dir.path().join("halted");
        let spec = KillSpec {
            namespace: t.namespace.clone(),
            name: t.name.clone(),
            root: t.root.clone(),
            location: t.location.clone(),
            manifest: m.clone(),
            kill_at: step.to_owned(),
            halted: halted.to_string_lossy().into_owned(),
        };
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "child_commit_process",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(KILL_ENV, serde_json::to_string(&spec).unwrap())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::inherit())
            .spawn()
            .unwrap();
        let mut reached = false;
        for _ in 0..600 {
            if halted.exists() {
                reached = true;
                break;
            }
            if child.try_wait().unwrap().is_some() {
                break;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        child.kill().unwrap();
        let _ = child.wait();
        assert!(reached, "the child never reached {step}");
        // The retry, a new process for the control plane, publishes once:
        // applied when the kill came before the catalog commit, already
        // applied when it came after.
        let want = if after {
            CommitOutcome::AlreadyApplied
        } else {
            CommitOutcome::Applied
        };
        assert_eq!(rt.block_on(s.commit(&m)).unwrap(), want, "killed at {step}");
        assert_eq!(
            rt.block_on(s.commit(&m)).unwrap(),
            CommitOutcome::AlreadyApplied
        );
        assert_eq!(
            rt.block_on(visible_ids(&l, &s)),
            (0..40).collect::<Vec<_>>(),
            "{step}"
        );
        let loaded = rt.block_on(load(&l, &t));
        assert_eq!(
            loaded["metadata"]["snapshots"].as_array().unwrap().len(),
            1,
            "killed at {step}: one snapshot"
        );
        assert_readers_agree(&l, &t, &(0..40).collect::<Vec<_>>());
    }
}
