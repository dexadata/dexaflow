//! A hand-written Redshift Data API on a local port (not a recorded session, ADR 0135
//! item 3): answers each request with the next
//! canned response and keeps what it was sent.
#![allow(
    dead_code,
    unreachable_pub,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic
)]

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// One request as the server read it.
#[derive(Debug, Clone)]
pub struct Seen {
    pub method: String,
    pub path: String,
    pub headers: Vec<(String, String)>,
    pub body: String,
}

impl Seen {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    pub fn form(&self, key: &str) -> Option<String> {
        form_urlencoded::parse(self.body.as_bytes())
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.into_owned())
    }
}

/// The server.
pub struct Server {
    pub url: String,
    pub seen: Arc<Mutex<Vec<Seen>>>,
    replies: Arc<Mutex<VecDeque<(u16, String)>>>,
}

impl Server {
    /// Queues an answer.
    pub fn reply(&self, status: u16, body: &str) {
        self.replies
            .lock()
            .unwrap()
            .push_back((status, body.to_owned()));
    }

    pub fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }
}

/// Starts a server; `url` is its base.
pub async fn start() -> Server {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let replies: Arc<Mutex<VecDeque<(u16, String)>>> = Arc::new(Mutex::new(VecDeque::new()));
    let (kept, queue) = (seen.clone(), replies.clone());
    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            let (kept, queue) = (kept.clone(), queue.clone());
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                let (head_end, len) = loop {
                    let n = sock.read(&mut chunk).await.unwrap();
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        let head = String::from_utf8_lossy(&buf[..pos]).to_string();
                        let len = head
                            .lines()
                            .find_map(|l| {
                                let (k, v) = l.split_once(':')?;
                                k.eq_ignore_ascii_case("content-length")
                                    .then(|| v.trim().parse::<usize>().unwrap())
                            })
                            .unwrap_or(0);
                        break (pos + 4, len);
                    }
                };
                while buf.len() < head_end + len {
                    let n = sock.read(&mut chunk).await.unwrap();
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                }
                let head = String::from_utf8_lossy(&buf[..head_end - 4]).to_string();
                let mut lines = head.lines();
                let first = lines.next().unwrap_or_default().to_owned();
                let mut parts = first.split(' ');
                let method = parts.next().unwrap_or_default().to_owned();
                let path = parts.next().unwrap_or_default().to_owned();
                let headers = lines
                    .filter_map(|l| l.split_once(':'))
                    .map(|(k, v)| (k.trim().to_owned(), v.trim().to_owned()))
                    .collect();
                let body = String::from_utf8_lossy(&buf[head_end..]).to_string();
                kept.lock().unwrap().push(Seen {
                    method,
                    path,
                    headers,
                    body,
                });
                let (status, body) = queue
                    .lock()
                    .unwrap()
                    .pop_front()
                    .unwrap_or((500, "{}".to_owned()));
                let resp = format!(
                    "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
                let _ = sock.shutdown().await;
            });
        }
    });
    Server {
        url: format!("http://{addr}"),
        seen,
        replies,
    }
}

impl Seen {
    /// The JSON body.
    pub fn json(&self) -> serde_json::Value {
        serde_json::from_str(&self.body).unwrap()
    }

    /// A query parameter.
    pub fn query(&self, key: &str) -> Option<String> {
        let (_, q) = self.path.split_once('?')?;
        form_urlencoded::parse(q.as_bytes())
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.into_owned())
    }
}

impl Seen {
    /// The Data API action (`BatchExecuteStatement`, ...).
    pub fn action(&self) -> String {
        self.header("x-amz-target")
            .unwrap_or_default()
            .trim_start_matches("RedshiftData.")
            .to_owned()
    }
}

/// `BatchExecuteStatement`'s answer.
pub fn started(id: &str) -> String {
    serde_json::json!({"Id": id, "Status": "SUBMITTED"}).to_string()
}

/// `DescribeStatement`'s answer for a batch of `subs` statements that ended
/// `status`, the last one with a result set.
pub fn described(id: &str, status: &str, subs: usize, error: Option<&str>) -> String {
    let sub: Vec<serde_json::Value> = (1..=subs)
        .map(|n| {
            serde_json::json!({
                "Id": format!("{id}:{n}"),
                "Status": status,
                "HasResultSet": n == subs,
                "Error": if n == subs { error } else { None },
            })
        })
        .collect();
    serde_json::json!({"Id": id, "Status": status, "SubStatements": sub}).to_string()
}

/// `GetStatementResult`'s answer with `rows` of text (None for NULL).
pub fn records(rows: &[&[Option<&str>]], next: Option<&str>) -> String {
    let records: Vec<Vec<serde_json::Value>> = rows
        .iter()
        .map(|r| {
            r.iter()
                .map(|v| match v {
                    Some(s) => serde_json::json!({"stringValue": s}),
                    None => serde_json::json!({"isNull": true}),
                })
                .collect()
        })
        .collect();
    let mut v = serde_json::json!({"Records": records, "TotalNumRows": rows.len()});
    if let Some(t) = next {
        v["NextToken"] = serde_json::json!(t);
    }
    v.to_string()
}

/// Queues a batch that finishes with `rows` from its last statement.
pub fn finishes(s: &Server, id: &str, subs: usize, rows: &[&[Option<&str>]]) {
    s.reply(200, &started(id));
    s.reply(200, &described(id, "FINISHED", subs, None));
    s.reply(200, &records(rows, None));
}

use dexaflow_engine_credentials::AwsSigner;
use dexaflow_sink_redshift::{DataApi, Target};
use object_store::StaticCredentialProvider;
use object_store::aws::AwsCredential;

/// A client of `server` on a workgroup, with fixed keys.
pub fn api(server: &Server) -> DataApi {
    let cred = AwsCredential {
        key_id: "AKIDEXAMPLE".to_owned(),
        secret_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".to_owned(),
        token: None,
    };
    let signer = AwsSigner::new(
        Arc::new(StaticCredentialProvider::new(cred)),
        "us-east-1",
        "redshift-data",
    )
    .unwrap();
    DataApi::new(
        &server.url,
        signer,
        Target::Workgroup("lake-wg".into()),
        "dev",
        None,
    )
    .unwrap()
    .with_waits(
        std::time::Duration::from_millis(1),
        std::time::Duration::from_secs(5),
    )
}
