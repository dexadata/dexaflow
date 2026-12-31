//! `RestWarehouse` against a small fake of the BigQuery jobs API on a local
//! socket: job ids, polling, a repeated insert, paging and the mapping of
//! every failure the protocol tells apart.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dexaflow_engine_core::{
    CommitId, Cursor, Error, Expected, LoadMode, SinkHead, StreamIdentity, StreamRef,
};
use dexaflow_sink_bigquery::{
    Granularity, HeadWrite, JobCost, Layout, Partition, Publish, PublishOutcome, RestWarehouse,
    StoredHead, TableId, Tables, TimeType, TokenSource, Warehouse,
};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

/// What the fake does with one job insert.
#[derive(Clone, Default)]
struct Reply {
    /// Status of the insert itself; 0 means 200 and a job is made.
    insert_status: u16,
    /// Reads of the job that still see it running.
    polls: u32,
    /// `errorResult` of the finished job.
    error: Option<(&'static str, &'static str)>,
    /// `statistics` of the finished job.
    stats: Value,
    /// Result rows, one inner list per page.
    pages: Vec<Vec<Vec<Option<&'static str>>>>,
}

impl Reply {
    fn rows(rows: Vec<Vec<Option<&'static str>>>) -> Self {
        Self {
            pages: vec![rows],
            ..Self::default()
        }
    }
}

struct Job {
    polls_left: u32,
    reply: Reply,
}

type Script = dyn Fn(&str, &Value) -> Reply + Send + Sync;

#[derive(Default)]
struct State {
    jobs: HashMap<String, Job>,
    /// Every request as "METHOD target", in order.
    log: Vec<String>,
    /// Authorization headers seen.
    auth: Vec<String>,
    /// Table resources by `dataset/tables/table`.
    tables: HashMap<String, Value>,
}

struct Fake {
    endpoint: String,
    state: Arc<Mutex<State>>,
}

impl Fake {
    async fn start(script: impl Fn(&str, &Value) -> Reply + Send + Sync + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(Mutex::new(State::default()));
        let script: Arc<Script> = Arc::new(script);
        let shared = state.clone();
        tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let (state, script) = (shared.clone(), script.clone());
                tokio::spawn(async move { serve(socket, &state, &*script).await });
            }
        });
        Self {
            endpoint: format!("http://{addr}/bigquery/v2"),
            state,
        }
    }

    fn warehouse(&self, location: Option<&str>) -> RestWarehouse {
        RestWarehouse::new("proj", location, Arc::new(Token(Ok("tok".into()))))
            .with_endpoint(&format!("{}/", self.endpoint))
            .with_poll_interval(Duration::from_millis(1))
            .with_job_timeout(Duration::from_secs(2))
    }

    fn log(&self) -> Vec<String> {
        self.state.lock().unwrap().log.clone()
    }

    fn inserts(&self) -> usize {
        self.log().iter().filter(|l| l.starts_with("POST ")).count()
    }
}

async fn serve(socket: tokio::net::TcpStream, state: &Mutex<State>, script: &Script) {
    let mut reader = BufReader::new(socket);
    let mut line = String::new();
    reader.read_line(&mut line).await.unwrap();
    let mut parts = line.split_whitespace();
    let method = parts.next().unwrap_or_default().to_owned();
    let target = parts.next().unwrap_or_default().to_owned();
    let mut length = 0;
    let mut auth = String::new();
    loop {
        let mut header = String::new();
        reader.read_line(&mut header).await.unwrap();
        let header = header.trim_end();
        if header.is_empty() {
            break;
        }
        let (name, value) = header.split_once(':').unwrap();
        match name.to_ascii_lowercase().as_str() {
            "content-length" => length = value.trim().parse().unwrap(),
            "authorization" => value.trim().clone_into(&mut auth),
            _ => {}
        }
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body).await.unwrap();
    let (status, reply) = answer(state, script, &method, &target, &auth, &body);
    let text = reply.to_string();
    let response = format!(
        "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{text}",
        text.len()
    );
    reader
        .into_inner()
        .write_all(response.as_bytes())
        .await
        .unwrap();
}

fn job_json(id: &str, job: &Job) -> Value {
    let mut status = json!({"state": if job.polls_left == 0 { "DONE" } else { "RUNNING" }});
    if job.polls_left == 0
        && let Some((reason, message)) = job.reply.error
    {
        status["errorResult"] = json!({"reason": reason, "message": message});
    }
    json!({
        "jobReference": {"projectId": "proj", "jobId": id},
        "status": status,
        "statistics": job.reply.stats,
    })
}

fn answer(
    state: &Mutex<State>,
    script: &Script,
    method: &str,
    target: &str,
    auth: &str,
    body: &[u8],
) -> (u16, Value) {
    let mut st = state.lock().unwrap();
    st.log.push(format!("{method} {target}"));
    st.auth.push(auth.to_owned());
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let params: HashMap<&str, &str> = query.split('&').filter_map(|p| p.split_once('=')).collect();
    let path = path.strip_prefix("/bigquery/v2/projects/proj/").unwrap();
    match (method, path.split_once('/')) {
        ("POST", None) if path == "jobs" => {
            let req: Value = serde_json::from_slice(body).unwrap();
            let id = req["jobReference"]["jobId"].as_str().unwrap().to_owned();
            if st.jobs.contains_key(&id) {
                return (409, json!({"error": {"message": "Already Exists: Job"}}));
            }
            let reply = script(&id, &req["configuration"]);
            if reply.insert_status != 0 {
                return (
                    reply.insert_status,
                    json!({"error": {"message": format!("status {}", reply.insert_status)}}),
                );
            }
            let job = Job {
                polls_left: reply.polls,
                reply,
            };
            let out = job_json(&id, &job);
            st.jobs.insert(id, job);
            (200, out)
        }
        ("GET", Some(("jobs", id))) => match st.jobs.get_mut(id) {
            Some(job) => {
                job.polls_left = job.polls_left.saturating_sub(1);
                (200, job_json(id, job))
            }
            None => (404, json!({"error": {"message": "Not found: Job"}})),
        },
        ("GET", Some(("queries", id))) => {
            let job = &st.jobs[id];
            let page: usize = params.get("pageToken").map_or(0, |p| p.parse().unwrap());
            let rows: Vec<Value> = job.reply.pages.get(page).map_or_else(Vec::new, |rows| {
                rows.iter()
                    .map(|r| json!({"f": r.iter().map(|v| json!({"v": v})).collect::<Vec<_>>()}))
                    .collect()
            });
            let mut out = json!({"jobComplete": true, "rows": rows});
            // The last page carries an empty token, which ends the read
            // as a missing one does.
            out["pageToken"] = if page + 1 < job.reply.pages.len() {
                json!((page + 1).to_string())
            } else {
                json!("")
            };
            (200, out)
        }
        ("GET", Some(("datasets", table))) => match st.tables.get(table) {
            Some(meta) => (200, meta.clone()),
            None => (404, json!({"error": {"message": "Not found: Table"}})),
        },
        other => panic!("unexpected request {other:?}"),
    }
}

struct Token(Result<String, String>);

impl TokenSource for Token {
    fn token(&self) -> Pin<Box<dyn Future<Output = Result<String, Error>> + Send + '_>> {
        let t = self.0.clone().map_err(Error::store);
        Box::pin(async move { t })
    }
}

fn tables() -> Tables {
    Tables::of(TableId::new("proj", "ds", "orders").unwrap()).unwrap()
}

fn commit_id(c: char) -> CommitId {
    CommitId::parse(&c.to_string().repeat(64)).unwrap()
}

fn identity() -> StreamIdentity {
    StreamIdentity {
        stream: StreamRef::new("t", "d", "orders").unwrap(),
        mode: LoadMode::Append,
        cursor_column: Some("id".into()),
        capture: dexaflow_engine_core::Capture::Cursor,
        unique_key: Vec::new(),
    }
}

const IDENTITY: &str =
    r#"{"stream":{"tenant":"t","dag":"d","stream":"orders"},"mode":"append","cursor_column":"id"}"#;

fn publish() -> Publish {
    let tables = tables();
    Publish {
        stage: Some(tables.stage(&commit_id('b')).unwrap()),
        tables,
        columns: vec!["id".into()],
        mode: LoadMode::Append,
        expected: Expected::Cursor(None),
        commit_id: commit_id('b'),
        cursor_to: Some(Cursor("7".into())),
        identity: identity(),
        stream: "t/d/orders".into(),
        generation: "run.1.1".into(),
        rows: 3,
        merge: None,
    }
}

#[tokio::test]
async fn a_publish_waits_for_its_job_and_reads_the_script_answer() {
    let fake = Fake::start(|_, config| {
        assert!(
            config["query"]["query"]
                .as_str()
                .unwrap()
                .contains("BEGIN TRANSACTION")
        );
        // The head row records who publishes.
        let identity = config["query"]["queryParameters"]
            .as_array()
            .unwrap()
            .iter()
            .find(|p| p["name"] == "identity")
            .map(|p| p["parameterValue"]["value"].clone());
        assert_eq!(identity, Some(json!(IDENTITY)));
        Reply {
            polls: 3,
            ..Reply::rows(vec![vec![Some("applied")]])
        }
    })
    .await;
    let w = fake.warehouse(Some("EU"));
    assert_eq!(
        w.publish("dexaflow_publish_x", &publish()).await.unwrap(),
        PublishOutcome::Applied
    );
    let log = fake.log();
    assert_eq!(log[0], "POST /bigquery/v2/projects/proj/jobs");
    // Polled until done, at the job's location.
    let polls = log
        .iter()
        .filter(|l| {
            l.starts_with("GET /bigquery/v2/projects/proj/jobs/dexaflow_publish_x?location=EU")
        })
        .count();
    assert_eq!(polls, 3);
    assert!(log.last().unwrap().contains("/queries/dexaflow_publish_x?"));
    assert!(log.last().unwrap().contains("location=EU"));
    let auth = fake.state.lock().unwrap().auth.clone();
    assert!(auth.iter().all(|a| a == "Bearer tok"), "{auth:?}");
}

#[tokio::test]
async fn a_repeated_job_id_returns_the_first_job_and_runs_nothing_new() {
    let fake = Fake::start(|_, _| Reply::rows(vec![vec![Some("already_applied")]])).await;
    let w = fake.warehouse(None);
    let first = w
        .publish("dexaflow_publish_same", &publish())
        .await
        .unwrap();
    let again = w
        .publish("dexaflow_publish_same", &publish())
        .await
        .unwrap();
    assert_eq!(first, PublishOutcome::AlreadyApplied);
    assert_eq!(again, PublishOutcome::AlreadyApplied);
    let log = fake.log();
    assert_eq!(fake.inserts(), 2);
    assert_eq!(fake.state.lock().unwrap().jobs.len(), 1);
    // The second insert got 409 and read the job instead.
    assert!(
        log.iter()
            .any(|l| l == "GET /bigquery/v2/projects/proj/jobs/dexaflow_publish_same")
    );
}

#[tokio::test]
async fn publish_failures_map_to_the_protocol() {
    let fake = Fake::start(|id, _| match id {
        "dexaflow_conflict" => Reply {
            error: Some(("invalidQuery", "dexaflow-conflict at [9:5]")),
            ..Reply::default()
        },
        "dexaflow_bad_head" => Reply {
            error: Some(("invalidQuery", "dexaflow-head-is-not-one-row")),
            ..Reply::default()
        },
        "dexaflow_busy" => Reply {
            error: Some((
                "invalidQuery",
                "Transaction is aborted due to concurrent update against table",
            )),
            ..Reply::default()
        },
        "dexaflow_gone" => Reply {
            error: Some(("notFound", "Not found: Dataset proj:ds")),
            ..Reply::default()
        },
        "dexaflow_odd" => Reply::rows(vec![vec![Some("something")]]),
        "dexaflow_bad_request" => Reply {
            insert_status: 400,
            ..Reply::default()
        },
        "dexaflow_unavailable" => Reply {
            insert_status: 503,
            ..Reply::default()
        },
        "dexaflow_missing" => Reply {
            insert_status: 404,
            ..Reply::default()
        },
        other => panic!("{other}"),
    })
    .await;
    let w = fake.warehouse(None);
    let p = publish();
    let run = |id: &'static str| {
        let (w, p) = (&w, &p);
        async move { w.publish(id, p).await }
    };
    assert!(matches!(
        run("dexaflow_conflict").await,
        Err(Error::Conflict)
    ));
    assert!(
        matches!(run("dexaflow_bad_head").await, Err(Error::Invalid(m)) if m.contains("head table is damaged"))
    );
    assert!(matches!(run("dexaflow_busy").await, Err(Error::Store(_))));
    assert!(
        matches!(run("dexaflow_gone").await, Err(Error::Invalid(m)) if m.starts_with("publish: "))
    );
    assert!(
        matches!(run("dexaflow_odd").await, Err(Error::Store(m)) if m.to_string().contains("something"))
    );
    assert!(
        matches!(run("dexaflow_bad_request").await, Err(Error::Invalid(m)) if m.contains("HTTP 400"))
    );
    assert!(
        matches!(run("dexaflow_unavailable").await, Err(Error::Store(m)) if m.to_string().contains("HTTP 503"))
    );
    assert!(
        matches!(run("dexaflow_missing").await, Err(Error::Invalid(m)) if m.starts_with("publish: "))
    );
    // A job id the service would refuse never leaves the process.
    let before = fake.inserts();
    assert!(matches!(
        w.publish("bad id!", &p).await,
        Err(Error::Invalid(_))
    ));
    assert_eq!(fake.inserts(), before);
}

#[tokio::test]
async fn a_load_reports_the_rows_it_loaded() {
    let fake = Fake::start(|id, config| {
        let load = &config["load"];
        assert_eq!(load["sourceFormat"], "PARQUET");
        assert_eq!(
            load["destinationTable"]["tableId"],
            "_dexaflow_orders_stage_x"
        );
        match id {
            "dexaflow_load_ok" => Reply {
                stats: json!({"load": {"outputRows": "42"}}),
                ..Reply::default()
            },
            "dexaflow_load_silent" => Reply::default(),
            "dexaflow_load_failed" => Reply {
                error: Some(("invalid", "Error while reading data")),
                ..Reply::default()
            },
            _ => Reply {
                error: Some(("notFound", "Not found: URI gs://b/x")),
                ..Reply::default()
            },
        }
    })
    .await;
    let w = fake.warehouse(None);
    let stage = TableId::new("proj", "ds", "_dexaflow_orders_stage_x").unwrap();
    let uris = vec!["gs://b/x/part-0.parquet".to_owned()];
    assert_eq!(w.load("dexaflow_load_ok", &uris, &stage).await.unwrap(), 42);
    assert!(
        matches!(w.load("dexaflow_load_silent", &uris, &stage).await, Err(Error::Store(m)) if m.to_string().contains("row count"))
    );
    assert!(matches!(
        w.load("dexaflow_load_failed", &uris, &stage).await,
        Err(Error::Invalid(_))
    ));
    assert!(
        matches!(w.load("dexaflow_load_gone", &uris, &stage).await, Err(Error::Invalid(m)) if m.starts_with("load: "))
    );
}

#[tokio::test]
async fn the_head_is_one_row_or_nothing() {
    let id = "c".repeat(64);
    let rows: Arc<Mutex<Vec<Reply>>> = Arc::new(Mutex::new(vec![
        Reply {
            insert_status: 404,
            ..Reply::default()
        },
        Reply::rows(vec![]),
        Reply::rows(vec![vec![None, None]]),
        Reply::rows(vec![vec![
            Some(Box::leak(id.clone().into_boxed_str())),
            Some("9"),
            Some(IDENTITY),
        ]]),
        Reply::rows(vec![vec![
            Some(Box::leak(id.clone().into_boxed_str())),
            None,
            None,
        ]]),
        Reply::rows(vec![vec![
            Some(Box::leak(id.into_boxed_str())),
            None,
            Some("nope"),
        ]]),
        Reply::rows(vec![vec![Some("x")], vec![Some("y")]]),
        Reply::rows(vec![vec![Some("not-an-id"), None]]),
    ]));
    let queue = rows.clone();
    let fake = Fake::start(move |_, _| queue.lock().unwrap().remove(0)).await;
    let w = fake.warehouse(None);
    let t = tables();
    // No dataset or no head table yet.
    assert_eq!(w.head(&t).await.unwrap(), None);
    assert_eq!(w.head(&t).await.unwrap(), None);
    // A head row that never published.
    assert_eq!(w.head(&t).await.unwrap(), None);
    assert_eq!(
        w.head(&t).await.unwrap(),
        Some(SinkHead {
            commit_id: commit_id('c'),
            cursor: Some(Cursor("9".into())),
            identity: Some(identity()),
        })
    );
    // A head row written before identities were recorded.
    assert_eq!(
        w.head(&t).await.unwrap(),
        Some(SinkHead {
            commit_id: commit_id('c'),
            cursor: None,
            identity: None,
        })
    );
    assert!(
        matches!(w.head(&t).await, Err(Error::Invalid(m)) if m.contains("identity does not decode"))
    );
    assert!(matches!(w.head(&t).await, Err(Error::Invalid(m)) if m.contains("holds 2 rows")));
    assert!(matches!(w.head(&t).await, Err(Error::Invalid(_))));
    assert!(rows.lock().unwrap().is_empty());
}

#[tokio::test]
async fn committed_reads_the_log_count() {
    let fake = Fake::start(|_, config| {
        let params = &config["query"]["queryParameters"];
        let value = params[0]["parameterValue"]["value"].as_str().unwrap();
        match value.chars().next() {
            Some('a') => Reply::rows(vec![vec![Some("1")]]),
            Some('b') => Reply::rows(vec![vec![Some("0")]]),
            _ => Reply {
                insert_status: 404,
                ..Reply::default()
            },
        }
    })
    .await;
    let w = fake.warehouse(None);
    let t = tables();
    assert!(w.committed(&t, &commit_id('a')).await.unwrap());
    assert!(!w.committed(&t, &commit_id('b')).await.unwrap());
    assert!(!w.committed(&t, &commit_id('c')).await.unwrap());
}

#[tokio::test]
async fn prepare_and_drop_report_a_missing_dataset() {
    let fake = Fake::start(|_, config| {
        let sql = config["query"]["query"].as_str().unwrap();
        let status = match (sql.contains("DROP TABLE"), sql.contains("_stage_e")) {
            (true, true) => 503,
            (true, false) => 0,
            (false, _) => 404,
        };
        Reply {
            insert_status: status,
            ..Reply::default()
        }
    })
    .await;
    let w = fake.warehouse(None);
    let t = tables();
    let err = w.prepare(&t, None, &Layout::default()).await;
    assert!(
        matches!(&err, Err(Error::Invalid(m)) if m.contains("dataset proj.ds does not exist")),
        "{err:?}"
    );
    let inserts = fake.inserts();
    w.drop_table(&t.stage(&commit_id('d')).unwrap())
        .await
        .unwrap();
    assert_eq!(fake.inserts(), inserts + 1);
    let err = w.drop_table(&t.stage(&commit_id('e')).unwrap()).await;
    assert!(matches!(err, Err(Error::Store(_))), "{err:?}");
}

#[tokio::test]
async fn a_job_that_never_finishes_is_given_up_on() {
    let fake = Fake::start(|_, _| Reply {
        polls: u32::MAX,
        ..Reply::default()
    })
    .await;
    let w = fake
        .warehouse(None)
        .with_job_timeout(Duration::from_millis(50));
    let err = w.publish("dexaflow_slow", &publish()).await.unwrap_err();
    assert!(err.to_string().contains("still running"), "{err:?}");
}

#[tokio::test]
async fn query_results_are_read_page_by_page() {
    let fake = Fake::start(|_, _| Reply {
        pages: vec![
            vec![
                vec![Some("a"), Some("INT64")],
                vec![Some("b"), Some("STRING")],
            ],
            vec![],
            vec![vec![Some("c"), None]],
        ],
        ..Reply::default()
    })
    .await;
    let w = fake.warehouse(Some("US"));
    let target = TableId::new("proj", "ds", "orders").unwrap();
    assert_eq!(
        w.column_types(&target).await.unwrap(),
        vec![
            ("a".into(), "INT64".into()),
            ("b".into(), "STRING".into()),
            ("c".into(), String::new()),
        ]
    );
    let pages = fake
        .log()
        .into_iter()
        .filter(|l| l.contains("/queries/"))
        .collect::<Vec<_>>();
    assert_eq!(pages.len(), 3, "{pages:?}");
    assert!(pages[1].contains("pageToken=1") && pages[2].contains("pageToken=2"));
    assert!(pages.iter().all(|p| p.contains("location=US")));
    let options = w.table_options(&target).await.unwrap();
    assert_eq!(options.len(), 3);
}

#[tokio::test]
async fn a_missing_token_stops_before_any_request() {
    let fake = Fake::start(|_, _| panic!("no request expected")).await;
    let w = RestWarehouse::new("proj", None, Arc::new(Token(Err("no credentials".into()))))
        .with_endpoint(&fake.endpoint);
    assert!(
        matches!(w.head(&tables()).await, Err(Error::Store(m)) if m.to_string().contains("no credentials"))
    );
    assert_eq!(fake.log(), Vec::<String>::new());
    assert!(format!("{w:?}").contains("proj"));
}

#[tokio::test]
async fn an_unreachable_service_is_a_store_error() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let w = RestWarehouse::new("proj", None, Arc::new(Token(Ok("tok".into()))))
        .with_endpoint(&format!("http://{addr}"));
    assert!(matches!(w.head(&tables()).await, Err(Error::Store(_))));
}

fn hourly(cluster: &[&str]) -> Layout {
    Layout {
        partition: Some(Partition {
            field: "at".into(),
            kind: TimeType::Timestamp,
            granularity: Granularity::Hour,
        }),
        cluster: cluster.iter().map(|c| (*c).to_owned()).collect(),
        omit: Vec::new(),
    }
}

#[tokio::test]
async fn prepare_checks_the_layout_of_the_target_it_finds() {
    let fake = Fake::start(|_, config| {
        let sql = config["query"]["query"].as_str().unwrap();
        assert!(!sql.contains("LIKE"), "a layout creates by select: {sql}");
        Reply::default()
    })
    .await;
    let t = tables();
    let stage = t.stage(&commit_id('a')).unwrap();
    let w = fake.warehouse(None);
    fake.state.lock().unwrap().tables.insert(
        "ds/tables/orders".into(),
        json!({"timePartitioning": {"type": "HOUR", "field": "at"}, "clustering": {"fields": ["id"]}}),
    );
    w.prepare(&t, Some(&stage), &hourly(&["id"])).await.unwrap();
    assert!(
        fake.log()
            .iter()
            .any(|l| l == "GET /bigquery/v2/projects/proj/datasets/ds/tables/orders"),
        "{:?}",
        fake.log()
    );
    for (want, found) in [
        (hourly(&["id", "day"]), "clustered by id"),
        (hourly(&[]), "clustered by id"),
        (
            Layout {
                partition: None,
                cluster: vec!["id".into()],
                omit: Vec::new(),
            },
            "partitioned by at (HOUR)",
        ),
    ] {
        let err = w.prepare(&t, Some(&stage), &want).await;
        assert!(
            matches!(&err, Err(Error::Invalid(m)) if m.contains(found) && m.contains("proj.ds.orders")),
            "{err:?}"
        );
    }
    fake.state
        .lock()
        .unwrap()
        .tables
        .insert("ds/tables/orders".into(), json!({}));
    let err = w.prepare(&t, Some(&stage), &hourly(&[])).await;
    assert!(
        matches!(&err, Err(Error::Invalid(m)) if m.contains("not partitioned, not clustered")),
        "{err:?}"
    );
    // A table the service cannot find is a service answer, not a pass.
    fake.state.lock().unwrap().tables.clear();
    assert!(w.prepare(&t, Some(&stage), &hourly(&[])).await.is_err());
}

#[tokio::test]
async fn prepare_without_a_layout_reads_no_table_resource() {
    let fake = Fake::start(|_, _| Reply::default()).await;
    let t = tables();
    fake.warehouse(None)
        .prepare(
            &t,
            Some(&t.stage(&commit_id('a')).unwrap()),
            &Layout::default(),
        )
        .await
        .unwrap();
    assert!(
        !fake.log().iter().any(|l| l.contains("/datasets/")),
        "{:?}",
        fake.log()
    );
}

#[tokio::test]
async fn the_columns_of_a_table_are_its_fields_or_nothing() {
    let fake = Fake::start(|_, _| Reply::default()).await;
    let w = fake.warehouse(None);
    let t = tables();
    assert_eq!(w.columns(&t.target).await.unwrap(), None);
    fake.state.lock().unwrap().tables.insert(
        "ds/tables/orders".into(),
        json!({"schema": {"fields": [{"name": "id", "type": "INT64"}, {"name": "at", "type": "TIMESTAMP"}]}}),
    );
    assert_eq!(
        w.columns(&t.target).await.unwrap(),
        Some(vec!["id".to_owned(), "at".to_owned()])
    );
    // A table resource without a schema is not an empty table.
    fake.state
        .lock()
        .unwrap()
        .tables
        .insert("ds/tables/orders".into(), json!({}));
    assert!(w.columns(&t.target).await.is_err());
}

#[tokio::test]
async fn a_publish_reports_the_bytes_and_slot_time_its_job_used() {
    let fake = Fake::start(|_, _| Reply {
        stats: json!({"totalSlotMs": "1200", "query": {"totalBytesBilled": "10485760"}}),
        ..Reply::rows(vec![vec![Some("applied")]])
    })
    .await;
    let w = fake.warehouse(None);
    assert_eq!(w.job_cost("dexaflow_publish_x"), None);
    w.publish("dexaflow_publish_x", &publish()).await.unwrap();
    assert_eq!(
        w.job_cost("dexaflow_publish_x"),
        Some(JobCost {
            bytes_billed: 10_485_760,
            slot_ms: 1200,
            merged_unpruned: false,
        })
    );
    // A pruning merge that had to read the whole target says so.
    let fake = Fake::start(|_, _| Reply::rows(vec![vec![Some("applied"), Some("true")]])).await;
    let w = fake.warehouse(None);
    w.publish("dexaflow_publish_z", &publish()).await.unwrap();
    assert!(w.job_cost("dexaflow_publish_z").unwrap().merged_unpruned);
    let fake = Fake::start(|_, _| Reply::rows(vec![vec![Some("applied"), Some("false")]])).await;
    let w = fake.warehouse(None);
    w.publish("dexaflow_publish_w", &publish()).await.unwrap();
    assert!(!w.job_cost("dexaflow_publish_w").unwrap().merged_unpruned);
    // A job that reports no statistics (a dry run, a cached result) costs
    // nothing.
    let fake = Fake::start(|_, _| Reply::rows(vec![vec![Some("applied")]])).await;
    let w = fake.warehouse(None);
    w.publish("dexaflow_publish_y", &publish()).await.unwrap();
    assert_eq!(w.job_cost("dexaflow_publish_y"), Some(JobCost::default()));
}

fn head_table() -> TableId {
    TableId::new("proj", "lake", "_dexaflow_stream_s_0011223344556677_head").unwrap()
}

#[tokio::test]
async fn the_stream_head_is_one_row_or_nothing() {
    let rows: Arc<Mutex<Vec<Reply>>> = Arc::new(Mutex::new(vec![
        Reply {
            insert_status: 404,
            ..Reply::default()
        },
        Reply::rows(vec![]),
        Reply::rows(vec![vec![
            Some(r#"{"stream_head":1}"#),
            Some("4"),
            Some("2"),
        ]]),
        Reply::rows(vec![vec![Some("h"), Some("x"), Some("2")]]),
        Reply::rows(vec![vec![Some("h"), Some("1"), None]]),
        Reply::rows(vec![vec![None, Some("1"), Some("1")]]),
        Reply::rows(vec![vec![Some("a")], vec![Some("b")]]),
    ]));
    let queue = rows.clone();
    let fake = Fake::start(move |_, config| {
        assert_eq!(
            config["query"]["query"],
            "SELECT head, version, epoch FROM `proj.lake._dexaflow_stream_s_0011223344556677_head`"
        );
        queue.lock().unwrap().remove(0)
    })
    .await;
    let w = fake.warehouse(None);
    let t = head_table();
    // No dataset or no table yet, then an empty table.
    assert_eq!(w.stream_head(&t).await.unwrap(), None);
    assert_eq!(w.stream_head(&t).await.unwrap(), None);
    assert_eq!(
        w.stream_head(&t).await.unwrap(),
        Some(StoredHead {
            head: r#"{"stream_head":1}"#.into(),
            version: 4,
            epoch: 2,
        })
    );
    assert!(matches!(w.stream_head(&t).await, Err(Error::Invalid(m)) if m.contains("version")));
    assert!(matches!(w.stream_head(&t).await, Err(Error::Invalid(m)) if m.contains("epoch")));
    assert!(matches!(w.stream_head(&t).await, Err(Error::Invalid(m)) if m.contains("no head")));
    assert!(
        matches!(w.stream_head(&t).await, Err(Error::Invalid(m)) if m.contains("holds 2 rows"))
    );
    assert!(rows.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_stream_head_write_maps_its_answers_to_the_protocol() {
    let fake = Fake::start(|id, config| {
        let q = config["query"]["query"].as_str().unwrap();
        assert!(q.contains("BEGIN TRANSACTION"), "{q}");
        let params: Vec<String> = config["query"]["queryParameters"]
            .as_array()
            .unwrap()
            .iter()
            .map(|p| {
                format!(
                    "{}={}",
                    p["name"].as_str().unwrap(),
                    p["parameterValue"]["value"].as_str().unwrap()
                )
            })
            .collect();
        assert_eq!(params, ["head=h", "version=5", "epoch=3", "found=4"]);
        match id {
            "dexaflow_h_applied" => Reply::rows(vec![vec![Some("applied")]]),
            "dexaflow_h_again" => Reply::rows(vec![vec![Some("already_applied")]]),
            "dexaflow_h_conflict" => Reply {
                error: Some(("invalidQuery", "dexaflow-stream-head-conflict at [9:3]")),
                ..Reply::default()
            },
            "dexaflow_h_raced" => Reply {
                error: Some((
                    "invalidQuery",
                    "Transaction is aborted due to concurrent update against table x",
                )),
                ..Reply::default()
            },
            _ => Reply::rows(vec![vec![Some("??")]]),
        }
    })
    .await;
    let w = fake.warehouse(None);
    let write = HeadWrite {
        table: head_table(),
        found: Some(4),
        version: 5,
        epoch: 3,
        head: "h".into(),
    };
    assert_eq!(
        w.replace_stream_head("dexaflow_h_applied", &write)
            .await
            .unwrap(),
        PublishOutcome::Applied
    );
    assert_eq!(
        w.replace_stream_head("dexaflow_h_again", &write)
            .await
            .unwrap(),
        PublishOutcome::AlreadyApplied
    );
    assert!(matches!(
        w.replace_stream_head("dexaflow_h_conflict", &write).await,
        Err(Error::Conflict)
    ));
    // Only another write of the same head touches its table, so losing a
    // race is a conflict: the attempt replans and never loops on retries.
    assert!(matches!(
        w.replace_stream_head("dexaflow_h_raced", &write).await,
        Err(Error::Conflict)
    ));
    assert!(matches!(
        w.replace_stream_head("dexaflow_h_odd", &write).await,
        Err(e) if e.is_retryable()
    ));
}
