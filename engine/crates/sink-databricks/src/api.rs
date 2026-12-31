//! A small client of the Databricks SQL Statement Execution API 2.0: one
//! statement per request on one SQL warehouse.
//!
//! The API takes no id of the client's, so a request that got no answer
//! cannot be asked about again: it is sent again, and that is safe only
//! because every statement the sink sends is idempotent by itself (see
//! [`crate::sql`]). `429`, `5xx` and lost connections are retried here;
//! a statement still running is polled on its statement id; `401` drops
//! the credential and fetches a fresh one once ([`Refreshing::call`]).

use std::sync::Arc;
use std::time::Duration;

use dexaflow_engine_core::Error;
use dexaflow_engine_credentials::{Attempt, Bearer, Fetch, Refreshing};
use serde::Deserialize;
use serde_json::json;

use crate::sql::{ALREADY_APPLIED, BAD_HEAD, CONFLICT};

/// How long one request waits for its statement before the statement is
/// polled instead (the API takes 5 to 50 seconds).
pub const WAIT_TIMEOUT: &str = "30s";

/// Requests sent for one statement before a `429`, `5xx` or lost
/// connection becomes [`Error::Store`].
pub const MAX_REQUESTS: u32 = 5;

/// How long the sink polls a statement before it gives up on it.
pub const MAX_STATEMENT_WAIT: Duration = Duration::from_secs(3600);

const FIRST_WAIT: Duration = Duration::from_millis(500);
const MAX_WAIT: Duration = Duration::from_secs(8);

/// A result: the column names and the rows, each value as the API returns
/// it in `JSON_ARRAY` format, text or `None` for SQL `NULL`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Rows {
    /// The column names, in order.
    pub columns: Vec<String>,
    /// The rows.
    pub rows: Vec<Vec<Option<String>>>,
}

impl Rows {
    /// The value of column `name` in the first row.
    #[must_use]
    pub fn first(&self, name: &str) -> Option<&str> {
        let i = self.columns.iter().position(|c| c == name)?;
        self.rows.first()?.get(i)?.as_deref()
    }
}

/// A client of one SQL warehouse of a workspace.
pub struct StatementApi<F: Fetch<Output = Bearer>> {
    http: reqwest::Client,
    base: String,
    warehouse_id: String,
    credentials: Arc<Refreshing<F>>,
    first_wait: Duration,
    max_wait: Duration,
}

impl<F: Fetch<Output = Bearer>> std::fmt::Debug for StatementApi<F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StatementApi")
            .field("base", &self.base)
            .field("warehouse_id", &self.warehouse_id)
            .field("credentials", &self.credentials)
            .finish_non_exhaustive()
    }
}

#[derive(Deserialize, Default)]
struct Status {
    #[serde(default)]
    state: String,
    #[serde(default)]
    error: Option<ApiError>,
}

#[derive(Deserialize, Default)]
struct ApiError {
    #[serde(default)]
    error_code: Option<String>,
    #[serde(default)]
    message: Option<String>,
}

#[derive(Deserialize)]
struct Answer {
    #[serde(default)]
    statement_id: Option<String>,
    #[serde(default)]
    status: Status,
    #[serde(default)]
    manifest: Option<Manifest>,
    #[serde(default)]
    result: Option<Chunk>,
    #[serde(default)]
    error_code: Option<String>,
}

#[derive(Deserialize)]
struct Manifest {
    #[serde(default)]
    total_chunk_count: usize,
    #[serde(default)]
    schema: Option<Schema>,
}

#[derive(Deserialize)]
struct Schema {
    #[serde(default)]
    columns: Vec<ColumnInfo>,
}

#[derive(Deserialize)]
struct ColumnInfo {
    name: String,
}

#[derive(Deserialize, Default)]
struct Chunk {
    #[serde(default)]
    data_array: Vec<Vec<Option<String>>>,
}

/// What a statement came to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Outcome {
    /// It succeeded.
    Rows(Rows),
    /// The log already had the commit (the publish raised so).
    AlreadyApplied,
}

enum Step {
    Done(Answer),
    Retry(String),
}

impl<F: Fetch<Output = Bearer>> StatementApi<F> {
    /// A client of `warehouse_id` in the workspace at `base`
    /// (`https://<workspace host>`, or a test server).
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the warehouse id is not plain or the HTTP
    /// client cannot be built.
    pub fn new(
        base: &str,
        warehouse_id: &str,
        credentials: Arc<Refreshing<F>>,
    ) -> Result<Self, Error> {
        if warehouse_id.is_empty() || !warehouse_id.chars().all(|c| c.is_ascii_alphanumeric()) {
            return Err(Error::Invalid(format!(
                "Databricks warehouse id {warehouse_id:?} is not valid"
            )));
        }
        let http = reqwest::Client::builder()
            .user_agent(concat!("dexaflow-engine/", env!("CARGO_PKG_VERSION")))
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(120))
            .build()
            .map_err(|_| Error::Invalid("the Databricks HTTP client cannot be built".into()))?;
        Ok(Self {
            http,
            base: base.trim_end_matches('/').to_owned(),
            warehouse_id: warehouse_id.to_owned(),
            credentials,
            first_wait: FIRST_WAIT,
            max_wait: MAX_STATEMENT_WAIT,
        })
    }

    /// Waits `wait` before the first retry and the first poll, and polls a
    /// statement at most `max` (tests use short ones).
    #[must_use]
    pub fn with_waits(mut self, wait: Duration, max: Duration) -> Self {
        self.first_wait = wait;
        self.max_wait = max;
        self
    }

    /// Runs `statement` and returns its rows.
    ///
    /// # Errors
    ///
    /// [`Error::Conflict`] when a publish found its precondition gone;
    /// [`Error::Store`] when the service fails, is busy past
    /// [`MAX_REQUESTS`], or a transaction lost to another;
    /// [`Error::Invalid`] when the statement fails as written.
    pub async fn run(&self, statement: &str) -> Result<Rows, Error> {
        match self.outcome(statement).await? {
            Outcome::Rows(r) => Ok(r),
            Outcome::AlreadyApplied => Err(Error::store(
                "a statement other than a publish raised already applied",
            )),
        }
    }

    pub(crate) async fn outcome(&self, statement: &str) -> Result<Outcome, Error> {
        let body = json!({
            "statement": statement,
            "warehouse_id": self.warehouse_id,
            "wait_timeout": WAIT_TIMEOUT,
            "on_wait_timeout": "CONTINUE",
            "format": "JSON_ARRAY",
            "disposition": "INLINE",
        });
        let url = format!("{}/api/2.0/sql/statements/", self.base);
        let mut wait = self.first_wait;
        let mut last = String::new();
        for _ in 0..MAX_REQUESTS {
            let step = self
                .credentials
                .call(|bearer: Bearer| {
                    let req = self.http.post(&url).json(&body);
                    async move { send(bearer.apply(req)).await }
                })
                .await?;
            match step {
                Step::Done(a) => return self.settle(a).await,
                Step::Retry(why) => last = why,
            }
            tokio::time::sleep(wait).await;
            wait = (wait * 2).min(MAX_WAIT);
        }
        Err(Error::store(format!(
            "Databricks did not take the statement after {MAX_REQUESTS} requests ({last})"
        )))
    }

    /// Follows a statement to its end.
    async fn settle(&self, mut answer: Answer) -> Result<Outcome, Error> {
        let started = tokio::time::Instant::now();
        let mut wait = self.first_wait;
        let mut retries = 0;
        loop {
            match answer.status.state.as_str() {
                "SUCCEEDED" => return self.rows(answer).await.map(Outcome::Rows),
                "FAILED" => return failure(&answer.status.error.unwrap_or_default()),
                "CANCELED" | "CLOSED" => {
                    return Err(Error::store(format!(
                        "the Databricks statement ended {}",
                        answer.status.state
                    )));
                }
                "PENDING" | "RUNNING" => {}
                other => {
                    return Err(Error::store(format!("Databricks answered state {other:?}")));
                }
            }
            let id = statement_id(&answer)?;
            if started.elapsed() >= self.max_wait {
                return Err(Error::store(format!(
                    "the Databricks statement {id} ran past {:?}",
                    self.max_wait
                )));
            }
            tokio::time::sleep(wait).await;
            wait = (wait * 2).min(MAX_WAIT);
            let url = format!("{}/api/2.0/sql/statements/{id}", self.base);
            let step = self
                .credentials
                .call(|bearer: Bearer| {
                    let req = self.http.get(&url);
                    async move { send(bearer.apply(req)).await }
                })
                .await?;
            match step {
                Step::Done(a) => {
                    answer = a;
                    retries = 0;
                    if answer.statement_id.is_none() {
                        answer.statement_id = Some(id);
                    }
                }
                Step::Retry(why) => {
                    retries += 1;
                    if retries >= MAX_REQUESTS {
                        return Err(Error::store(format!(
                            "Databricks did not answer about statement {id} ({why})"
                        )));
                    }
                }
            }
        }
    }

    /// The rows of a result, fetching the chunks after the first.
    async fn rows(&self, answer: Answer) -> Result<Rows, Error> {
        let manifest = answer.manifest;
        let chunks = manifest.as_ref().map_or(0, |m| m.total_chunk_count);
        let columns = manifest.and_then(|m| m.schema).map_or_else(Vec::new, |s| {
            s.columns.into_iter().map(|c| c.name).collect()
        });
        let mut rows = answer.result.unwrap_or_default().data_array;
        for n in 1..chunks {
            let Some(id) = answer.statement_id.as_deref() else {
                return Err(Error::store(
                    "a chunked Databricks result came without an id",
                ));
            };
            check_id(id)?;
            let url = format!(
                "{}/api/2.0/sql/statements/{id}/result/chunks/{n}",
                self.base
            );
            let more = self
                .credentials
                .call(|bearer: Bearer| {
                    let req = self.http.get(&url);
                    async move {
                        let resp = bearer.apply(req).send().await.map_err(|_| {
                            Error::store("a Databricks result chunk did not arrive")
                        })?;
                        if resp.status().as_u16() == 401 {
                            return Ok(Attempt::Unauthorized);
                        }
                        if !resp.status().is_success() {
                            return Err(Error::store(format!(
                                "a Databricks result chunk answered HTTP {}",
                                resp.status().as_u16()
                            )));
                        }
                        let c: Chunk = resp.json().await.map_err(|_| {
                            Error::store("a Databricks result chunk does not decode")
                        })?;
                        Ok(Attempt::Done(c.data_array))
                    }
                })
                .await?;
            rows.extend(more);
        }
        Ok(Rows { columns, rows })
    }
}

fn check_id(id: &str) -> Result<(), Error> {
    if id.is_empty()
        || !id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        return Err(Error::Invalid(format!(
            "Databricks returned a statement id {id:?} that cannot be asked about"
        )));
    }
    Ok(())
}

fn statement_id(a: &Answer) -> Result<String, Error> {
    let id = a
        .statement_id
        .clone()
        .ok_or_else(|| Error::store("a running Databricks statement came without an id"))?;
    check_id(&id)?;
    Ok(id)
}

async fn send(req: reqwest::RequestBuilder) -> Result<Attempt<Step>, Error> {
    let resp = match req.send().await {
        Ok(r) => r,
        Err(e) => {
            let why = if e.is_timeout() {
                "no answer in time"
            } else if e.is_connect() {
                "connection failed"
            } else {
                "request failed"
            };
            return Ok(Attempt::Done(Step::Retry(why.into())));
        }
    };
    let status = resp.status().as_u16();
    if status == 401 {
        return Ok(Attempt::Unauthorized);
    }
    if status == 429 || status >= 500 {
        return Ok(Attempt::Done(Step::Retry(format!("HTTP {status}"))));
    }
    let Ok(bytes) = resp.bytes().await else {
        return Ok(Attempt::Done(Step::Retry("the answer was cut off".into())));
    };
    let answer: Answer = serde_json::from_slice(&bytes).map_err(|_| {
        Error::store(format!(
            "Databricks answered HTTP {status} with a body that does not decode"
        ))
    })?;
    if status == 200 {
        return Ok(Attempt::Done(Step::Done(answer)));
    }
    Err(Error::Invalid(format!(
        "Databricks refused the request (HTTP {status}{})",
        answer
            .error_code
            .as_deref()
            .map_or_else(String::new, |c| format!(", {c}"))
    )))
}

/// The outcome of a failed statement.
fn failure(e: &ApiError) -> Result<Outcome, Error> {
    let message = e.message.as_deref().unwrap_or("");
    let code = e.error_code.as_deref().unwrap_or("?");
    if message.contains(ALREADY_APPLIED) {
        return Ok(Outcome::AlreadyApplied);
    }
    if message.contains(CONFLICT) {
        return Err(Error::Conflict);
    }
    if message.contains(BAD_HEAD) {
        return Err(Error::Invalid(
            "the head table does not hold exactly one row".into(),
        ));
    }
    let upper = message.to_ascii_uppercase();
    // Another transaction committed first (optimistic concurrency), or the
    // service is busy: another try may succeed.
    let transient = upper.contains("CONCURRENT")
        || upper.contains("TRANSACTION_CONFLICT")
        || matches!(
            code,
            "TEMPORARILY_UNAVAILABLE" | "RESOURCE_EXHAUSTED" | "DEADLINE_EXCEEDED" | "ABORTED"
        );
    let text = format!("Databricks statement failed ({code}): {message}");
    if transient {
        Err(Error::store(text))
    } else {
        Err(Error::Invalid(text))
    }
}
