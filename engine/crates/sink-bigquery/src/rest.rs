//! [`Warehouse`] over the BigQuery REST API (jobs.insert, jobs.get,
//! jobs.getQueryResults), with a bearer token from a [`TokenSource`].

use std::fmt::Write as _;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use dexaflow_engine_core::{CommitId, Cursor, Error, SinkHead};
use object_store::gcp::GcpCredentialProvider;
use serde_json::{Value, json};

use crate::sql;
use crate::warehouse::{
    HeadWrite, JobCost, Layout, Publish, PublishOutcome, StoredHead, Tables, Warehouse,
};
use crate::{TableId, check_job_id};

/// The API root of the public service.
pub const DEFAULT_ENDPOINT: &str = "https://bigquery.googleapis.com/bigquery/v2";

/// How long a job may run before the client stops waiting for it.
pub const DEFAULT_JOB_TIMEOUT: Duration = Duration::from_hours(6);

/// A source of OAuth bearer tokens with a scope that covers BigQuery.
pub trait TokenSource: Send + Sync {
    /// A current token.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when no token can be had.
    fn token(&self) -> Pin<Box<dyn Future<Output = Result<String, Error>> + Send + '_>>;
}

/// The credentials of a Cloud Storage client (workload identity, a service
/// account key, or application default credentials), whose
/// `cloud-platform` scope covers BigQuery too: the staging bucket and the
/// warehouse share one identity.
impl TokenSource for GcpCredentialProvider {
    fn token(&self) -> Pin<Box<dyn Future<Output = Result<String, Error>> + Send + '_>> {
        Box::pin(async move {
            self.get_credential()
                .await
                .map(|c| c.bearer.clone())
                .map_err(Error::store)
        })
    }
}

/// A job's failure, as the service reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct JobError {
    pub(crate) reason: String,
    pub(crate) message: String,
}

impl JobError {
    /// How the protocol treats this failure.
    pub(crate) fn classify(&self) -> Error {
        let msg = format!("{}: {}", self.reason, self.message);
        if self.message.contains(sql::CONFLICT) || self.message.contains(sql::HEAD_CONFLICT) {
            return Error::Conflict;
        }
        if self.message.contains(sql::BAD_HEAD) {
            return Error::Invalid(format!("the head table is damaged ({msg})"));
        }
        // A transaction that lost to a concurrent one on the same tables,
        // and the service's own transient failures, can be retried.
        let transient = lost_race(&self.message)
            || matches!(
                self.reason.as_str(),
                "backendError"
                    | "internalError"
                    | "rateLimitExceeded"
                    | "jobRateLimitExceeded"
                    | "jobBackendError"
                    | "jobInternalError"
                    | "tableUnavailable"
                    | "duplicate"
            );
        if transient {
            Error::store(msg)
        } else {
            Error::Invalid(msg)
        }
    }
}

/// Whether a job failed because a concurrent transaction on the same
/// table committed first.
fn lost_race(message: &str) -> bool {
    message.contains("concurrent update") || message.contains("Could not serialize access")
}

/// The outcome of a job.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Done {
    Ok(Value),
    Failed(JobError),
    NotFound(String),
}

/// What a finished job resource reports it used; a statistic it leaves
/// out counts as zero.
pub(crate) fn job_cost(job: &Value) -> JobCost {
    let stat = |pointer: &str| {
        job.pointer(pointer)
            .and_then(Value::as_str)
            .and_then(|n| n.parse().ok())
            .unwrap_or(0)
    };
    JobCost {
        bytes_billed: stat("/statistics/query/totalBytesBilled"),
        slot_ms: stat("/statistics/totalSlotMs"),
        merged_unpruned: false,
    }
}

/// The error of a finished job resource, if any.
pub(crate) fn job_error(job: &Value) -> Option<JobError> {
    let e = job.pointer("/status/errorResult")?;
    Some(JobError {
        reason: e["reason"].as_str().unwrap_or_default().to_owned(),
        message: e["message"].as_str().unwrap_or_default().to_owned(),
    })
}

/// The rows of a query result, each a list of nullable strings.
pub(crate) fn rows(result: &Value) -> Vec<Vec<Option<String>>> {
    result["rows"].as_array().map_or_else(Vec::new, |rows| {
        rows.iter()
            .map(|r| {
                r["f"].as_array().map_or_else(Vec::new, |cells| {
                    cells
                        .iter()
                        .map(|c| c["v"].as_str().map(str::to_owned))
                        .collect()
                })
            })
            .collect()
    })
}

/// The configuration of a query job.
pub(crate) fn query_config(sql: &str, params: &[(&str, &str, String)]) -> Value {
    let params: Vec<Value> = params
        .iter()
        .map(|(name, ty, value)| {
            json!({
                "name": name,
                "parameterType": {"type": ty},
                "parameterValue": {"value": value},
            })
        })
        .collect();
    json!({"query": {
        "query": sql,
        "useLegacySql": false,
        "parameterMode": "NAMED",
        "queryParameters": params,
    }})
}

/// The configuration of a Parquet load that replaces `stage`.
pub(crate) fn load_config(uris: &[String], stage: &TableId) -> Value {
    json!({"load": {
        "sourceUris": uris,
        "sourceFormat": "PARQUET",
        "destinationTable": {
            "projectId": stage.project(),
            "datasetId": stage.dataset(),
            "tableId": stage.table(),
        },
        "writeDisposition": "WRITE_TRUNCATE",
        "createDisposition": "CREATE_IF_NEEDED",
        "parquetOptions": {"enableListInference": true},
        // Every decimal the staging writes (precision up to 38) loads:
        // NUMERIC when it fits (38, 9), BIGNUMERIC otherwise. The default
        // is NUMERIC alone, which refuses (38, 0).
        "decimalTargetTypes": ["NUMERIC", "BIGNUMERIC"],
    }})
}

/// The BigQuery REST API as a [`Warehouse`].
pub struct RestWarehouse {
    http: reqwest::Client,
    endpoint: String,
    project: String,
    location: Option<String>,
    tokens: Arc<dyn TokenSource>,
    poll: Duration,
    job_timeout: Duration,
    /// What each publish job this warehouse ran used.
    costs: std::sync::Mutex<std::collections::HashMap<String, JobCost>>,
}

impl std::fmt::Debug for RestWarehouse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RestWarehouse")
            .field("endpoint", &self.endpoint)
            .field("project", &self.project)
            .field("location", &self.location)
            .finish_non_exhaustive()
    }
}

impl RestWarehouse {
    /// Runs jobs in `project` (the one billed), at `location` (the
    /// datasets' location; `None` lets the service infer it).
    #[must_use]
    pub fn new(project: &str, location: Option<&str>, tokens: Arc<dyn TokenSource>) -> Self {
        Self {
            http: reqwest::Client::new(),
            endpoint: DEFAULT_ENDPOINT.to_owned(),
            project: project.to_owned(),
            location: location.map(str::to_owned),
            tokens,
            poll: Duration::from_millis(500),
            job_timeout: DEFAULT_JOB_TIMEOUT,
            costs: std::sync::Mutex::default(),
        }
    }

    /// Talks to another API root, such as an emulator.
    #[must_use]
    pub fn with_endpoint(mut self, endpoint: &str) -> Self {
        endpoint
            .trim_end_matches('/')
            .clone_into(&mut self.endpoint);
        self
    }

    /// Waits `interval` between two reads of a running job (default
    /// 500 ms).
    #[must_use]
    pub fn with_poll_interval(mut self, interval: Duration) -> Self {
        self.poll = interval;
        self
    }

    /// Gives up on a job still running after `timeout` (default six
    /// hours) with [`Error::Store`]; the job id stays taken, so a retry of
    /// the same attempt asks the same job again.
    #[must_use]
    pub fn with_job_timeout(mut self, timeout: Duration) -> Self {
        self.job_timeout = timeout;
        self
    }

    async fn send(&self, req: reqwest::RequestBuilder) -> Result<(u16, Value), Error> {
        let token = self.tokens.token().await?;
        let resp = req.bearer_auth(token).send().await.map_err(Error::store)?;
        let status = resp.status().as_u16();
        let body = resp.bytes().await.map_err(Error::store)?;
        let value = if body.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&body)
                .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&body).into_owned()))
        };
        Ok((status, value))
    }

    fn job_url(&self, job_id: &str) -> String {
        let mut url = format!("{}/projects/{}/jobs/{job_id}", self.endpoint, self.project);
        if let Some(l) = &self.location {
            url.push_str("?location=");
            url.push_str(l);
        }
        url
    }

    /// Starts the job unless its id exists, then waits until it is done.
    async fn run(&self, job_id: &str, configuration: Value) -> Result<Done, Error> {
        check_job_id(job_id)?;
        let mut reference = json!({"projectId": self.project, "jobId": job_id});
        if let Some(l) = &self.location {
            reference["location"] = json!(l);
        }
        let body = json!({"jobReference": reference, "configuration": configuration});
        let url = format!("{}/projects/{}/jobs", self.endpoint, self.project);
        let req = self
            .http
            .post(&url)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body.to_string());
        let (status, mut job) = self.send(req).await?;
        match status {
            200..=299 => {}
            // The id exists: this is a call repeated inside the same
            // attempt. Its job is the answer, whatever it did.
            409 => job = self.get_job(job_id).await?,
            404 => return Ok(Done::NotFound(error_text(&job))),
            _ => return Err(http_error(status, &job)),
        }
        let started = tokio::time::Instant::now();
        while job.pointer("/status/state").and_then(Value::as_str) != Some("DONE") {
            if started.elapsed() >= self.job_timeout {
                return Err(Error::store(format!(
                    "job {job_id} is still running after {:?}",
                    self.job_timeout
                )));
            }
            tokio::time::sleep(self.poll).await;
            job = self.get_job(job_id).await?;
        }
        Ok(match job_error(&job) {
            Some(e) if e.reason == "notFound" => Done::NotFound(e.message),
            Some(e) => Done::Failed(e),
            None => Done::Ok(job),
        })
    }

    async fn get_job(&self, job_id: &str) -> Result<Value, Error> {
        let (status, job) = self.send(self.http.get(self.job_url(job_id))).await?;
        if (200..300).contains(&status) {
            Ok(job)
        } else {
            Err(http_error(status, &job))
        }
    }

    /// Every row of a finished query, page by page.
    async fn results(&self, job_id: &str) -> Result<Vec<Vec<Option<String>>>, Error> {
        let mut all = Vec::new();
        let mut page: Option<String> = None;
        loop {
            let mut req = self
                .http
                .get(format!(
                    "{}/projects/{}/queries/{job_id}",
                    self.endpoint, self.project
                ))
                .query(&[("maxResults", "1000")]);
            if let Some(l) = &self.location {
                req = req.query(&[("location", l)]);
            }
            if let Some(token) = &page {
                req = req.query(&[("pageToken", token)]);
            }
            let (status, value) = self.send(req).await?;
            if !(200..300).contains(&status) {
                return Err(http_error(status, &value));
            }
            all.extend(rows(&value));
            match value["pageToken"].as_str() {
                Some(next) if !next.is_empty() => page = Some(next.to_owned()),
                _ => return Ok(all),
            }
        }
    }

    /// Runs a script that ends with `SELECT 'applied'` or
    /// `SELECT 'already_applied'` under `job_id`, and keeps what its job
    /// cost.
    async fn script(
        &self,
        job_id: &str,
        config: Value,
        what: &str,
    ) -> Result<PublishOutcome, Error> {
        match self.run(job_id, config).await? {
            Done::Ok(job) => {
                self.costs
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .insert(job_id.to_owned(), job_cost(&job));
            }
            Done::NotFound(m) => return Err(Error::Invalid(format!("{what}: {m}"))),
            Done::Failed(e) => return Err(e.classify()),
        }
        let rows = self.results(job_id).await?;
        if rows
            .first()
            .and_then(|r| r.get(1))
            .is_some_and(|v| v.as_deref() == Some("true"))
            && let Some(c) = self
                .costs
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .get_mut(job_id)
        {
            c.merged_unpruned = true;
        }
        match rows
            .first()
            .and_then(|r| r.first())
            .cloned()
            .flatten()
            .as_deref()
        {
            Some("applied") => Ok(PublishOutcome::Applied),
            Some("already_applied") => Ok(PublishOutcome::AlreadyApplied),
            other => Err(Error::store(format!(
                "the {what} script ended with {other:?}"
            ))),
        }
    }

    /// A read only or idempotent statement under a fresh job id.
    async fn query(
        &self,
        sql: &str,
        params: &[(&str, &str, String)],
    ) -> Result<Option<Vec<Vec<Option<String>>>>, Error> {
        let id = format!("dexaflow_q_{}", uuid::Uuid::new_v4().simple());
        match self.run(&id, query_config(sql, params)).await? {
            Done::Ok(_) => Ok(Some(self.results(&id).await?)),
            Done::NotFound(_) => Ok(None),
            Done::Failed(e) => Err(e.classify()),
        }
    }
}

/// `Ok` when the table resource `meta` has `layout`, else how it is laid
/// out.
pub(crate) fn check_layout(meta: &Value, layout: &Layout) -> Result<(), String> {
    let partition = meta.get("timePartitioning").map(|p| {
        (
            p["field"].as_str().unwrap_or_default().to_owned(),
            p["type"].as_str().unwrap_or_default().to_owned(),
        )
    });
    let cluster: Vec<String> = meta
        .pointer("/clustering/fields")
        .and_then(Value::as_array)
        .map_or_else(Vec::new, |f| {
            f.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        });
    let want = layout
        .partition
        .as_ref()
        .map(|p| (p.field.clone(), p.granularity.name().to_owned()));
    if partition == want && cluster == layout.cluster {
        return Ok(());
    }
    Err(layout_text(partition.as_ref(), &cluster))
}

fn describe(layout: &Layout) -> String {
    let partition = layout
        .partition
        .as_ref()
        .map(|p| (p.field.clone(), p.granularity.name().to_owned()));
    layout_text(partition.as_ref(), &layout.cluster)
}

fn layout_text(partition: Option<&(String, String)>, cluster: &[String]) -> String {
    let mut s = match partition {
        Some((field, unit)) => format!("partitioned by {field} ({unit})"),
        None => "not partitioned".to_owned(),
    };
    if cluster.is_empty() {
        s.push_str(", not clustered");
    } else {
        let _ = write!(s, ", clustered by {}", cluster.join(", "));
    }
    s
}

fn error_text(v: &Value) -> String {
    v.pointer("/error/message")
        .and_then(Value::as_str)
        .map_or_else(|| v.to_string(), str::to_owned)
}

fn http_error(status: u16, body: &Value) -> Error {
    let text = format!("HTTP {status}: {}", error_text(body));
    match status {
        400 => Error::Invalid(text),
        _ => Error::store(text),
    }
}

impl RestWarehouse {
    /// The rows of the query `sql`, each value as BigQuery's text, for
    /// checks of what a publish left: the live suite reads a merged target
    /// with it.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the dataset or a table is missing or the
    /// query is refused; [`Error::Store`] when the service fails.
    pub async fn rows(&self, sql: &str) -> Result<Vec<Vec<Option<String>>>, Error> {
        self.query(sql, &[])
            .await?
            .ok_or_else(|| Error::Invalid(format!("the query found no table: {sql}")))
    }

    /// The columns of `table` and their types, as `INFORMATION_SCHEMA`
    /// reports them, in order: what a stream's first load made of its
    /// staged types.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the service fails.
    pub async fn column_types(&self, table: &TableId) -> Result<Vec<(String, String)>, Error> {
        let sql = format!(
            "SELECT column_name, data_type FROM `{}.{}.INFORMATION_SCHEMA.COLUMNS` \
             WHERE table_name = @table ORDER BY ordinal_position",
            table.project(),
            table.dataset()
        );
        let rows = self
            .query(&sql, &[("table", "STRING", table.table().to_owned())])
            .await?
            .unwrap_or_default();
        Ok(rows
            .into_iter()
            .map(|r| {
                let mut it = r.into_iter().map(Option::unwrap_or_default);
                (it.next().unwrap_or_default(), it.next().unwrap_or_default())
            })
            .collect())
    }
}

impl RestWarehouse {
    /// The options set on `table` (`expiration_timestamp` and the like), as
    /// `INFORMATION_SCHEMA.TABLE_OPTIONS` reports them.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the service fails.
    pub async fn table_options(&self, table: &TableId) -> Result<Vec<(String, String)>, Error> {
        let sql = format!(
            "SELECT option_name, option_value FROM `{}.{}.INFORMATION_SCHEMA.TABLE_OPTIONS` \
             WHERE table_name = @table ORDER BY option_name",
            table.project(),
            table.dataset()
        );
        let rows = self
            .query(&sql, &[("table", "STRING", table.table().to_owned())])
            .await?
            .unwrap_or_default();
        Ok(rows
            .into_iter()
            .map(|r| {
                let mut it = r.into_iter().map(Option::unwrap_or_default);
                (it.next().unwrap_or_default(), it.next().unwrap_or_default())
            })
            .collect())
    }
}

impl Warehouse for RestWarehouse {
    async fn head(&self, tables: &Tables) -> Result<Option<SinkHead>, Error> {
        let Some(rows) = self.query(&sql::head(tables), &[]).await? else {
            return Ok(None);
        };
        match rows.as_slice() {
            [] => Ok(None),
            [row] => {
                let Some(Some(id)) = row.first() else {
                    return Ok(None);
                };
                Ok(Some(SinkHead {
                    commit_id: CommitId::parse(id)?,
                    cursor: row.get(1).cloned().flatten().map(Cursor),
                    identity: row
                        .get(2)
                        .cloned()
                        .flatten()
                        .map(|j| {
                            serde_json::from_str(&j).map_err(|e| {
                                Error::Invalid(format!(
                                    "{} identity does not decode: {e}",
                                    tables.head.key()
                                ))
                            })
                        })
                        .transpose()?,
                }))
            }
            _ => Err(Error::Invalid(format!(
                "{} holds {} rows; it must hold one",
                tables.head.key(),
                rows.len()
            ))),
        }
    }

    async fn committed(&self, tables: &Tables, commit_id: &CommitId) -> Result<bool, Error> {
        let rows = self
            .query(
                &sql::committed(tables),
                &[("commit_id", "STRING", commit_id.to_string())],
            )
            .await?;
        Ok(rows
            .and_then(|r| r.first().and_then(|c| c.first().cloned().flatten()))
            .is_some_and(|n| n != "0"))
    }

    async fn load(&self, job_id: &str, uris: &[String], stage: &TableId) -> Result<u64, Error> {
        let job = match self.run(job_id, load_config(uris, stage)).await? {
            Done::Ok(job) => job,
            Done::NotFound(m) => return Err(Error::Invalid(format!("load: {m}"))),
            Done::Failed(e) => return Err(e.classify()),
        };
        let loaded = job
            .pointer("/statistics/load/outputRows")
            .and_then(Value::as_str)
            .and_then(|n| n.parse().ok())
            .ok_or_else(|| Error::store("the load job reports no row count"))?;
        Ok(loaded)
    }

    async fn prepare(
        &self,
        tables: &Tables,
        stage: Option<&TableId>,
        layout: &Layout,
    ) -> Result<(), Error> {
        if self
            .query(&sql::prepare(tables, stage, layout)?, &[])
            .await?
            .is_none()
        {
            return Err(Error::Invalid(format!(
                "dataset {}.{} does not exist",
                tables.target.project(),
                tables.target.dataset()
            )));
        }
        if layout.is_empty() {
            return Ok(());
        }
        // A target made before, by this sink or by hand, must have the
        // layout the stream asks for: loading on silently would leave
        // readers scanning a table laid out otherwise.
        let t = &tables.target;
        let url = format!(
            "{}/projects/{}/datasets/{}/tables/{}",
            self.endpoint,
            t.project(),
            t.dataset(),
            t.table()
        );
        let (status, meta) = self.send(self.http.get(url)).await?;
        if !(200..300).contains(&status) {
            return Err(http_error(status, &meta));
        }
        check_layout(&meta, layout).map_err(|found| {
            Error::Invalid(format!(
                "{} is laid out as {found}; the stream asks for {}; change the stream or recreate the table",
                t.key(),
                describe(layout)
            ))
        })
    }

    async fn publish(&self, job_id: &str, publish: &Publish) -> Result<PublishOutcome, Error> {
        let config = query_config(&sql::publish(publish)?, &sql::publish_params(publish));
        self.script(job_id, config, "publish").await
    }

    async fn stream_head(&self, table: &TableId) -> Result<Option<StoredHead>, Error> {
        let Some(rows) = self.query(&sql::stream_head(table), &[]).await? else {
            return Ok(None);
        };
        let number = |row: &[Option<String>], i: usize, what: &str| {
            row.get(i)
                .cloned()
                .flatten()
                .and_then(|n| n.parse::<u64>().ok())
                .ok_or_else(|| Error::Invalid(format!("{} has no readable {what}", table.key())))
        };
        match rows.as_slice() {
            [] => Ok(None),
            [row] => Ok(Some(StoredHead {
                head: row
                    .first()
                    .cloned()
                    .flatten()
                    .ok_or_else(|| Error::Invalid(format!("{} has no head", table.key())))?,
                version: number(row, 1, "version")?,
                epoch: number(row, 2, "epoch")?,
            })),
            _ => Err(Error::Invalid(format!(
                "{} holds {} rows; it must hold one",
                table.key(),
                rows.len()
            ))),
        }
    }

    fn job_cost(&self, job_id: &str) -> Option<JobCost> {
        self.costs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(job_id)
            .copied()
    }

    async fn columns(&self, table: &TableId) -> Result<Option<Vec<String>>, Error> {
        let url = format!(
            "{}/projects/{}/datasets/{}/tables/{}",
            self.endpoint,
            table.project(),
            table.dataset(),
            table.table()
        );
        let (status, meta) = self.send(self.http.get(url)).await?;
        if status == 404 {
            return Ok(None);
        }
        if !(200..300).contains(&status) {
            return Err(http_error(status, &meta));
        }
        let fields = meta
            .pointer("/schema/fields")
            .and_then(Value::as_array)
            .ok_or_else(|| Error::store(format!("{} reports no schema", table.key())))?;
        fields
            .iter()
            .map(|f| {
                f.get("name")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                    .ok_or_else(|| {
                        Error::store(format!("{} has a field without a name", table.key()))
                    })
            })
            .collect::<Result<_, _>>()
            .map(Some)
    }

    async fn replace_stream_head(
        &self,
        job_id: &str,
        write: &HeadWrite,
    ) -> Result<PublishOutcome, Error> {
        let config = query_config(
            &sql::replace_stream_head(write),
            &sql::replace_stream_head_params(write),
        );
        match self.script(job_id, config, "stream head write").await {
            // Only another write of this stream's head touches the table, so
            // a transaction that lost to a concurrent one lost the race.
            Err(Error::Store(e)) if lost_race(&e.to_string()) => Err(Error::Conflict),
            other => other,
        }
    }

    async fn drop_table(&self, table: &TableId) -> Result<(), Error> {
        self.query(&sql::drop_table(table), &[]).await.map(|_| ())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn err(reason: &str, message: &str) -> Error {
        JobError {
            reason: reason.into(),
            message: message.into(),
        }
        .classify()
    }

    #[test]
    fn job_errors_map_to_the_protocol() {
        assert!(matches!(
            err("invalidQuery", "dexaflow-conflict at [12:3]"),
            Error::Conflict
        ));
        assert!(matches!(
            err("invalidQuery", "dexaflow-stream-head-conflict at [9:3]"),
            Error::Conflict
        ));
        assert!(matches!(
            err("invalidQuery", "dexaflow-head-is-not-one-row"),
            Error::Invalid(_)
        ));
        assert!(
            err(
                "invalidQuery",
                "Transaction is aborted due to concurrent update against table p.d.h"
            )
            .is_retryable()
        );
        for r in [
            "backendError",
            "rateLimitExceeded",
            "internalError",
            "duplicate",
        ] {
            assert!(err(r, "x").is_retryable(), "{r}");
        }
        assert!(matches!(
            err("invalid", "Provided Schema does not match Table"),
            Error::Invalid(_)
        ));
    }

    #[test]
    fn job_and_result_shapes_are_read() {
        let job = json!({"status": {"state": "DONE", "errorResult": {"reason": "invalid", "message": "m"}}});
        assert_eq!(
            job_error(&job),
            Some(JobError {
                reason: "invalid".into(),
                message: "m".into()
            })
        );
        assert_eq!(job_error(&json!({"status": {"state": "DONE"}})), None);
        let result =
            json!({"rows": [{"f": [{"v": "a"}, {"v": null}]}, {"f": [{"v": "b"}, {"v": "c"}]}]});
        assert_eq!(
            rows(&result),
            vec![
                vec![Some("a".into()), None],
                vec![Some("b".into()), Some("c".into())]
            ]
        );
        assert_eq!(
            rows(&json!({"totalRows": "0"})),
            Vec::<Vec<Option<String>>>::new()
        );
    }

    #[test]
    fn configurations_name_the_stage_and_the_parameters() {
        let stage = TableId::new("p", "d", "s").unwrap();
        let c = load_config(&["gs://b/x.parquet".into()], &stage);
        assert_eq!(c["load"]["writeDisposition"], "WRITE_TRUNCATE");
        assert_eq!(c["load"]["sourceFormat"], "PARQUET");
        // Every Iceberg decimal loads: NUMERIC when it fits, else BIGNUMERIC.
        assert_eq!(
            c["load"]["decimalTargetTypes"],
            json!(["NUMERIC", "BIGNUMERIC"])
        );
        assert_eq!(c["load"]["destinationTable"]["tableId"], "s");
        assert_eq!(c["load"]["sourceUris"][0], "gs://b/x.parquet");
        let q = query_config("SELECT 1", &[("rows", "INT64", "3".into())]);
        assert_eq!(q["query"]["useLegacySql"], false);
        assert_eq!(q["query"]["queryParameters"][0]["name"], "rows");
        assert_eq!(
            q["query"]["queryParameters"][0]["parameterType"]["type"],
            "INT64"
        );
        assert_eq!(
            q["query"]["queryParameters"][0]["parameterValue"]["value"],
            "3"
        );
    }

    #[test]
    fn http_errors_split_requests_from_the_service() {
        assert!(matches!(
            http_error(400, &json!({"error": {"message": "bad"}})),
            Error::Invalid(m) if m == "HTTP 400: bad"
        ));
        assert!(http_error(503, &Value::Null).is_retryable());
        assert!(http_error(403, &json!("denied")).is_retryable());
    }
}
