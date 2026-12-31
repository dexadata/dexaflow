//! A small client of the Redshift Data API: batches of statements run as
//! one transaction, named by a client token so a batch whose answer was
//! lost is asked about again instead of run twice.
//!
//! Every request is signed with `SigV4` ([`AwsSigner`], over
//! `object_store`'s AWS credential chain). Throttling, `5xx` and lost
//! connections are retried here under the same token; a batch still
//! running is polled with `DescribeStatement`; the rows come from
//! `GetStatementResult`, page by page.

use std::time::Duration;

use dexaflow_engine_core::Error;
use dexaflow_engine_credentials::AwsSigner;
use http::{HeaderMap, HeaderValue, Method};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::sql::{ALREADY_APPLIED, BAD_HEAD, Batch, CONFLICT};

/// Requests sent for one call before throttling, a `5xx` or a lost
/// connection becomes [`Error::Store`].
pub const MAX_REQUESTS: u32 = 5;

/// How long the sink polls a batch before it gives up on it.
pub const MAX_STATEMENT_WAIT: Duration = Duration::from_secs(3600);

const FIRST_WAIT: Duration = Duration::from_millis(500);
const MAX_WAIT: Duration = Duration::from_secs(8);

/// Where the Data API runs statements.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Target {
    /// A Redshift Serverless workgroup; the database user comes from the
    /// IAM identity.
    Workgroup(String),
    /// A provisioned cluster, as the IAM identity or, with `db_user`, as
    /// that database user.
    Cluster {
        /// The cluster identifier.
        id: String,
        /// The database user, when not the IAM identity.
        db_user: Option<String>,
    },
}

/// Rows of a result, each value as text, or `None` for SQL `NULL`.
pub type Rows = Vec<Vec<Option<String>>>;

/// What a batch came to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Outcome {
    /// It finished; the rows of its last statement with a result.
    Rows(Rows),
    /// The log already had the commit (the publish raised so).
    AlreadyApplied,
}

/// A client of one database of a workgroup or cluster.
pub struct DataApi {
    http: reqwest::Client,
    endpoint: String,
    signer: AwsSigner,
    target: Target,
    database: String,
    secret_arn: Option<String>,
    first_wait: Duration,
    max_wait: Duration,
}

impl std::fmt::Debug for DataApi {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DataApi")
            .field("endpoint", &self.endpoint)
            .field("target", &self.target)
            .field("database", &self.database)
            .finish_non_exhaustive()
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Described {
    #[serde(default)]
    status: String,
    #[serde(default)]
    error: Option<String>,
    #[serde(default)]
    sub_statements: Vec<Sub>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Sub {
    id: String,
    #[serde(default)]
    has_result_set: bool,
    #[serde(default)]
    error: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Page {
    #[serde(default)]
    records: Vec<Vec<Value>>,
    #[serde(default)]
    next_token: Option<String>,
}

enum Reply {
    Ok(Value),
    Retry(String),
}

/// A field of `GetStatementResult` as text.
fn field(v: &Value) -> Option<String> {
    let o = v.as_object()?;
    if o.get("isNull").and_then(Value::as_bool) == Some(true) {
        return None;
    }
    o.get("stringValue")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .or_else(|| o.get("longValue").map(Value::to_string))
        .or_else(|| o.get("doubleValue").map(Value::to_string))
        .or_else(|| o.get("booleanValue").map(Value::to_string))
}

fn check_plain(what: &str, v: &str) -> Result<(), Error> {
    if v.is_empty()
        || !v
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | ':' | '/' | '.'))
    {
        return Err(Error::Invalid(format!(
            "Redshift {what} {v:?} is not valid"
        )));
    }
    Ok(())
}

impl DataApi {
    /// A client of `database` on `target`, at `endpoint`
    /// (`https://redshift-data.<region>.amazonaws.com`, or a test server),
    /// signing with `signer` (service `redshift-data`). With `secret_arn`
    /// the database credentials come from that Secrets Manager secret.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] for a name that is not plain or when the HTTP
    /// client cannot be built.
    pub fn new(
        endpoint: &str,
        signer: AwsSigner,
        target: Target,
        database: &str,
        secret_arn: Option<&str>,
    ) -> Result<Self, Error> {
        match &target {
            Target::Workgroup(w) => check_plain("workgroup", w)?,
            Target::Cluster { id, db_user } => {
                check_plain("cluster", id)?;
                if let Some(u) = db_user {
                    check_plain("database user", u)?;
                }
            }
        }
        check_plain("database", database)?;
        if let Some(s) = secret_arn {
            check_plain("secret", s)?;
        }
        let http = reqwest::Client::builder()
            .user_agent(concat!("dexaflow-engine/", env!("CARGO_PKG_VERSION")))
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(60))
            .build()
            .map_err(|_| Error::Invalid("the Redshift HTTP client cannot be built".into()))?;
        Ok(Self {
            http,
            endpoint: format!("{}/", endpoint.trim_end_matches('/')),
            signer,
            target,
            database: database.to_owned(),
            secret_arn: secret_arn.map(str::to_owned),
            first_wait: FIRST_WAIT,
            max_wait: MAX_STATEMENT_WAIT,
        })
    }

    /// Waits `wait` before the first retry and the first poll, and polls a
    /// batch at most `max` (tests use short ones).
    #[must_use]
    pub fn with_waits(mut self, wait: Duration, max: Duration) -> Self {
        self.first_wait = wait;
        self.max_wait = max;
        self
    }

    /// Runs `batch` under `token` (none for a batch that is safe to run
    /// twice) and returns the rows of its last statement with a result.
    pub(crate) async fn run(&self, token: Option<&str>, batch: &Batch) -> Result<Rows, Error> {
        match self.outcome(token, batch).await? {
            Outcome::Rows(r) => Ok(r),
            Outcome::AlreadyApplied => Err(Error::store(
                "a statement other than a publish raised already applied",
            )),
        }
    }

    pub(crate) async fn outcome(
        &self,
        token: Option<&str>,
        batch: &Batch,
    ) -> Result<Outcome, Error> {
        let mut body = json!({
            "Database": self.database,
            "Sqls": batch.sqls,
        });
        if let Some(t) = token {
            body["ClientToken"] = json!(t);
            body["StatementName"] = json!(format!("dexaflow_{t}"));
        }
        match &self.target {
            Target::Workgroup(w) => body["WorkgroupName"] = json!(w),
            Target::Cluster { id, db_user } => {
                body["ClusterIdentifier"] = json!(id);
                if let Some(u) = db_user {
                    body["DbUser"] = json!(u);
                }
            }
        }
        if let Some(s) = &self.secret_arn {
            body["SecretArn"] = json!(s);
        }
        if !batch.params.is_empty() {
            body["Parameters"] = Value::Array(
                batch
                    .params
                    .iter()
                    .map(|(n, v)| json!({"name": n, "value": v}))
                    .collect(),
            );
        }
        let started = self.call("BatchExecuteStatement", &body).await?;
        let id = started
            .get("Id")
            .and_then(Value::as_str)
            .ok_or_else(|| Error::store("the Data API started a batch without an id"))?
            .to_owned();
        check_plain("statement id", &id)?;
        let described = self.wait(&id).await?;
        match described.status.as_str() {
            "FINISHED" => {}
            "FAILED" => {
                let error = described
                    .sub_statements
                    .iter()
                    .find_map(|s| s.error.clone())
                    .or(described.error)
                    .unwrap_or_default();
                return failure(&error);
            }
            other => {
                return Err(Error::store(format!(
                    "the Redshift batch {id} ended {other}"
                )));
            }
        }
        let Some(last) = described
            .sub_statements
            .iter()
            .rev()
            .find(|s| s.has_result_set)
        else {
            return Ok(Outcome::Rows(Vec::new()));
        };
        check_plain("statement id", &last.id)?;
        self.rows(&last.id).await.map(Outcome::Rows)
    }

    async fn wait(&self, id: &str) -> Result<Described, Error> {
        let begun = tokio::time::Instant::now();
        let mut wait = self.first_wait;
        loop {
            let v = self.call("DescribeStatement", &json!({"Id": id})).await?;
            let d: Described = serde_json::from_value(v).map_err(|_| {
                Error::store("DescribeStatement answered a body that does not decode")
            })?;
            if matches!(d.status.as_str(), "FINISHED" | "FAILED" | "ABORTED") {
                return Ok(d);
            }
            if begun.elapsed() >= self.max_wait {
                return Err(Error::store(format!(
                    "the Redshift batch {id} ran past {:?}",
                    self.max_wait
                )));
            }
            tokio::time::sleep(wait).await;
            wait = (wait * 2).min(MAX_WAIT);
        }
    }

    async fn rows(&self, id: &str) -> Result<Rows, Error> {
        let mut rows = Vec::new();
        let mut next: Option<String> = None;
        loop {
            let mut body = json!({"Id": id});
            if let Some(t) = &next {
                body["NextToken"] = json!(t);
            }
            let v = self.call("GetStatementResult", &body).await?;
            let page: Page = serde_json::from_value(v).map_err(|_| {
                Error::store("GetStatementResult answered a body that does not decode")
            })?;
            rows.extend(
                page.records
                    .iter()
                    .map(|r| r.iter().map(field).collect::<Vec<_>>()),
            );
            match page.next_token {
                Some(t) if !t.is_empty() => next = Some(t),
                _ => return Ok(rows),
            }
        }
    }

    /// One Data API action, signed, retried when the service is busy or
    /// the connection drops.
    async fn call(&self, action: &str, body: &Value) -> Result<Value, Error> {
        let bytes = serde_json::to_vec(body)
            .map_err(|e| Error::Invalid(format!("a Data API request does not encode: {e}")))?;
        let mut wait = self.first_wait;
        let mut last = String::new();
        for _ in 0..MAX_REQUESTS {
            match self.send(action, &bytes).await? {
                Reply::Ok(v) => return Ok(v),
                Reply::Retry(why) => last = why,
            }
            tokio::time::sleep(wait).await;
            wait = (wait * 2).min(MAX_WAIT);
        }
        Err(Error::store(format!(
            "the Redshift Data API did not take {action} after {MAX_REQUESTS} requests ({last})"
        )))
    }

    async fn send(&self, action: &str, body: &[u8]) -> Result<Reply, Error> {
        let mut headers = HeaderMap::new();
        headers.insert(
            "content-type",
            HeaderValue::from_static("application/x-amz-json-1.1"),
        );
        let target = HeaderValue::from_str(&format!("RedshiftData.{action}"))
            .map_err(|_| Error::Invalid(format!("Data API action {action:?} is not valid")))?;
        headers.insert("x-amz-target", target);
        let signed = self
            .signer
            .sign(Method::POST, &self.endpoint, &headers, body)
            .await?;
        let resp = self
            .http
            .post(&self.endpoint)
            .headers(headers)
            .headers(signed)
            .body(body.to_vec())
            .send()
            .await;
        let resp = match resp {
            Ok(r) => r,
            Err(e) => {
                let why = if e.is_timeout() {
                    "no answer in time"
                } else if e.is_connect() {
                    "connection failed"
                } else {
                    "request failed"
                };
                return Ok(Reply::Retry(why.into()));
            }
        };
        let status = resp.status().as_u16();
        let Ok(text) = resp.bytes().await else {
            return Ok(Reply::Retry("the answer was cut off".into()));
        };
        if status >= 500 {
            return Ok(Reply::Retry(format!("HTTP {status}")));
        }
        let v: Value = serde_json::from_slice(&text).map_err(|_| {
            Error::store(format!(
                "the Data API answered HTTP {status} with a body that does not decode"
            ))
        })?;
        if status == 200 {
            return Ok(Reply::Ok(v));
        }
        // `__type` may carry a namespace: `com.amazonaws...#ValidationException`.
        let kind = v
            .get("__type")
            .and_then(Value::as_str)
            .map_or("", |t| t.rsplit('#').next().unwrap_or(t))
            .to_owned();
        if status == 429
            || matches!(
                kind.as_str(),
                "ThrottlingException"
                    | "ActiveStatementsExceededException"
                    | "ActiveSessionsExceededException"
                    | "ExpiredTokenException"
            )
        {
            return Ok(Reply::Retry(format!("HTTP {status} {kind}")));
        }
        let message = v
            .get("message")
            .or_else(|| v.get("Message"))
            .and_then(Value::as_str)
            .unwrap_or("");
        Err(Error::Invalid(format!(
            "the Redshift Data API refused {action} (HTTP {status} {kind}): {message}"
        )))
    }
}

/// The outcome of a failed batch.
fn failure(error: &str) -> Result<Outcome, Error> {
    if error.contains(ALREADY_APPLIED) {
        return Ok(Outcome::AlreadyApplied);
    }
    if error.contains(CONFLICT) {
        return Err(Error::Conflict);
    }
    if error.contains(BAD_HEAD) {
        return Err(Error::Invalid(
            "the head table does not hold exactly one row".into(),
        ));
    }
    let lower = error.to_ascii_lowercase();
    // A transaction that lost to another (Redshift's error 1023), a
    // deadlock or a cancelled query: another try may succeed.
    let transient = lower.contains("serializable isolation violation")
        || lower.contains("deadlock")
        || lower.contains("query cancelled");
    let text = format!("Redshift batch failed: {error}");
    if transient {
        Err(Error::store(text))
    } else {
        Err(Error::Invalid(text))
    }
}
