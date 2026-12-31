//! A small client of the Snowflake SQL API v2: one statement per request,
//! named by its `requestId` so a statement whose answer was lost is asked
//! about again instead of run twice.
//!
//! A request goes out with `retry=true`, so Snowflake answers a request id
//! it already ran with that statement's result and never runs it again.
//! `429`, `5xx` and lost connections are retried here under the same id;
//! `202` (still running) is polled on the statement handle; `401` drops
//! the credential and fetches a fresh one once ([`Refreshing::call`]).

use std::sync::Arc;
use std::time::Duration;

use dexaflow_engine_core::Error;
use dexaflow_engine_credentials::{Attempt, Bearer, Fetch, Refreshing};
use serde::Deserialize;
use serde_json::json;

use crate::sql::{BAD_HEAD, CONFLICT};

/// How long a statement may run on the warehouse, in seconds, before
/// Snowflake cancels it.
pub const STATEMENT_TIMEOUT_SECS: u64 = 3600;

/// Requests sent for one statement before a `429`, `5xx` or lost
/// connection becomes [`Error::Store`].
pub const MAX_REQUESTS: u32 = 5;

const FIRST_WAIT: Duration = Duration::from_millis(500);
const MAX_WAIT: Duration = Duration::from_secs(8);

/// Where statements run: the warehouse that computes and, when set, the
/// role they run as.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Context {
    /// The virtual warehouse.
    pub warehouse: String,
    /// The role; the user's default when `None`.
    pub role: Option<String>,
    /// The query tag every statement carries.
    pub query_tag: String,
}

/// Rows of a result, each value as Snowflake returns it: text, or `None`
/// for SQL `NULL`.
pub type Rows = Vec<Vec<Option<String>>>;

/// A client of one Snowflake account.
pub struct SqlApi<F: Fetch<Output = Bearer>> {
    http: reqwest::Client,
    base: String,
    credentials: Arc<Refreshing<F>>,
    context: Context,
    first_wait: Duration,
}

impl<F: Fetch<Output = Bearer>> std::fmt::Debug for SqlApi<F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqlApi")
            .field("base", &self.base)
            .field("credentials", &self.credentials)
            .field("context", &self.context)
            .finish_non_exhaustive()
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Answer {
    #[serde(default)]
    code: Option<String>,
    #[serde(default)]
    sql_state: Option<String>,
    #[serde(default)]
    message: Option<String>,
    #[serde(default)]
    statement_handle: Option<String>,
    #[serde(default)]
    result_set_meta_data: Option<Meta>,
    #[serde(default)]
    data: Option<Rows>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Meta {
    #[serde(default)]
    partition_info: Vec<serde_json::Value>,
}

enum Step {
    Rows(Rows),
    Running(String),
    Retry(String),
}

fn store(reason: String) -> Error {
    Error::store(reason)
}

impl<F: Fetch<Output = Bearer>> SqlApi<F> {
    /// A client of the account at `base` (`https://<account>.snowflakecomputing.com`,
    /// or a test server).
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the HTTP client cannot be built.
    pub fn new(
        base: &str,
        credentials: Arc<Refreshing<F>>,
        context: Context,
    ) -> Result<Self, Error> {
        let http = reqwest::Client::builder()
            .user_agent(concat!("dexaflow-engine/", env!("CARGO_PKG_VERSION")))
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(120))
            .build()
            .map_err(|_| Error::Invalid("the Snowflake HTTP client cannot be built".into()))?;
        Ok(Self {
            http,
            base: base.trim_end_matches('/').to_owned(),
            credentials,
            context,
            first_wait: FIRST_WAIT,
        })
    }

    /// Waits `wait` before the first retry and the first poll (tests use a
    /// short one).
    #[must_use]
    pub fn with_first_wait(mut self, wait: Duration) -> Self {
        self.first_wait = wait;
        self
    }

    /// Runs `statement` under `request_id` (a UUID) and returns its rows.
    ///
    /// # Errors
    ///
    /// [`Error::Conflict`] when a publish found its precondition gone;
    /// [`Error::Store`] when the service fails, is busy past
    /// [`MAX_REQUESTS`], or a transaction lost to another;
    /// [`Error::Invalid`] when the statement fails as written.
    pub async fn run(&self, request_id: &str, statement: &str) -> Result<Rows, Error> {
        let body = json!({
            "statement": statement,
            "timeout": STATEMENT_TIMEOUT_SECS,
            "warehouse": self.context.warehouse,
            "role": self.context.role,
            "parameters": { "query_tag": self.context.query_tag },
        });
        let url = format!("{}/api/v2/statements", self.base);
        let mut wait = self.first_wait;
        let mut last = String::new();
        for _ in 0..MAX_REQUESTS {
            let step = self
                .credentials
                .call(|bearer: Bearer| {
                    let req = self
                        .http
                        .post(&url)
                        .query(&[("requestId", request_id), ("retry", "true")])
                        .header("Accept", "application/json")
                        .json(&body);
                    async move { self.send(bearer.apply(req)).await }
                })
                .await?;
            match step {
                Step::Rows(rows) => return Ok(rows),
                Step::Running(handle) => return self.poll(&handle).await,
                Step::Retry(why) => last = why,
            }
            tokio::time::sleep(wait).await;
            wait = (wait * 2).min(MAX_WAIT);
        }
        Err(store(format!(
            "Snowflake did not take statement {request_id} after {MAX_REQUESTS} requests ({last})"
        )))
    }

    async fn poll(&self, handle: &str) -> Result<Rows, Error> {
        if !handle
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
        {
            return Err(Error::Invalid(format!(
                "Snowflake returned a statement handle {handle:?} that cannot be asked about"
            )));
        }
        let url = format!("{}/api/v2/statements/{handle}", self.base);
        let mut wait = self.first_wait;
        let mut retries = 0;
        // A statement runs at most STATEMENT_TIMEOUT_SECS, after which
        // Snowflake answers 422; the loop ends there.
        loop {
            tokio::time::sleep(wait).await;
            wait = (wait * 2).min(MAX_WAIT);
            let step = self
                .credentials
                .call(|bearer: Bearer| {
                    let req = self.http.get(&url).header("Accept", "application/json");
                    async move { self.send(bearer.apply(req)).await }
                })
                .await?;
            match step {
                Step::Rows(rows) => return Ok(rows),
                Step::Running(_) => retries = 0,
                Step::Retry(why) => {
                    retries += 1;
                    if retries >= MAX_REQUESTS {
                        return Err(store(format!(
                            "Snowflake did not answer about statement {handle} ({why})"
                        )));
                    }
                }
            }
        }
    }

    async fn send(&self, req: reqwest::RequestBuilder) -> Result<Attempt<Step>, Error> {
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
            store(format!(
                "Snowflake answered HTTP {status} with a body that does not decode"
            ))
        })?;
        match status {
            200 => self
                .rows(answer)
                .await
                .map(|r| Attempt::Done(Step::Rows(r))),
            202 => match answer.statement_handle {
                Some(h) => Ok(Attempt::Done(Step::Running(h))),
                None => Err(store(
                    "Snowflake answered 202 without a statement handle".into(),
                )),
            },
            408 => Err(store(format!(
                "the statement ran past {STATEMENT_TIMEOUT_SECS} s and was cancelled"
            ))),
            422 => Err(failure(&answer)),
            _ => Err(Error::Invalid(format!(
                "Snowflake refused the request (HTTP {status}{})",
                answer
                    .code
                    .as_deref()
                    .map_or_else(String::new, |c| format!(", code {c}"))
            ))),
        }
    }

    /// The rows of a result, fetching the partitions after the first.
    async fn rows(&self, answer: Answer) -> Result<Rows, Error> {
        let mut rows = answer.data.unwrap_or_default();
        let parts = answer
            .result_set_meta_data
            .map_or(0, |m| m.partition_info.len());
        // The first partition came with the answer; the rest are asked for
        // on the statement handle.
        for p in 1..parts {
            let Some(handle) = answer.statement_handle.as_deref() else {
                return Err(store(
                    "a partitioned Snowflake result came without a handle".into(),
                ));
            };
            let url = format!("{}/api/v2/statements/{handle}", self.base);
            let part = p.to_string();
            let more = self
                .credentials
                .call(|bearer: Bearer| {
                    let req = self
                        .http
                        .get(&url)
                        .query(&[("partition", part.as_str())])
                        .header("Accept", "application/json");
                    async move {
                        let resp = bearer.apply(req).send().await.map_err(|_| {
                            store("a Snowflake result partition did not arrive".into())
                        })?;
                        if resp.status().as_u16() == 401 {
                            return Ok(Attempt::Unauthorized);
                        }
                        if !resp.status().is_success() {
                            return Err(store(format!(
                                "a Snowflake result partition answered HTTP {}",
                                resp.status().as_u16()
                            )));
                        }
                        let a: Answer = resp.json().await.map_err(|_| {
                            store("a Snowflake result partition does not decode".into())
                        })?;
                        Ok(Attempt::Done(a.data.unwrap_or_default()))
                    }
                })
                .await?;
            rows.extend(more);
        }
        Ok(rows)
    }
}

/// The error of a failed statement (HTTP 422).
fn failure(a: &Answer) -> Error {
    let message = a.message.as_deref().unwrap_or("");
    let code = a.code.as_deref().unwrap_or("?");
    let state = a.sql_state.as_deref().unwrap_or("");
    if message.contains(CONFLICT) {
        return Error::Conflict;
    }
    if message.contains(BAD_HEAD) {
        return Error::Invalid("the head table does not hold exactly one row".into());
    }
    let lower = message.to_ascii_lowercase();
    // Transaction rollback (40), operator intervention (57), connection
    // (08), or a lock the statement waited on: another try may succeed.
    let transient = state.starts_with("40")
        || state.starts_with("57")
        || state.starts_with("08")
        || lower.contains("deadlock")
        || lower.contains("lock wait")
        || lower.contains("was aborted");
    let text = format!("Snowflake statement failed (code {code}, SQL state {state}): {message}");
    if transient {
        store(text)
    } else {
        Error::Invalid(text)
    }
}
