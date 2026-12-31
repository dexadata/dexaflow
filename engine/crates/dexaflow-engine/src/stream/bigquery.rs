//! The BigQuery sink a stream with `sink.format: bigquery` names (ADR 0127,
//! class *transactional*): the data tasks stage Parquet files under
//! `sink.path` in the connection's Cloud Storage bucket, exactly as a
//! Parquet sink on that connection would, and the commit task loads them
//! into `sink.table` and publishes in one BigQuery transaction.
//!
//! The connection is a Google Cloud one (`google_cloud_platform`, `gcp`,
//! `gcs`), with Airflow's extras:
//!
//! - `path` or `bucket`: the staging bucket and prefix, as for a GCS sink;
//! - `project` (or `extra__google_cloud_platform__project`): the project
//!   jobs run and bill in, and the table's project when `sink.table` names
//!   none;
//! - `location` (optional): the datasets' location, such as `EU`;
//! - `keyfile_dict` or `key_path`, else the pod's workload identity: one
//!   identity writes the bucket and runs the jobs;
//! - `bigquery_endpoint` (optional): another API root, for an emulator on a
//!   loopback address ([`super::endpoint`]).
//!
//! `sink.partition_by` (`field`, `granularity`) and `sink.cluster_by` lay
//! the table out when the first publish creates it, as dbt's BigQuery
//! configs of the same names do; a table found laid out otherwise fails
//! the commit.

use std::sync::Arc;

use dexaflow_sink_bigquery::{
    BigQuerySink, Granularity as Unit, PartitionBy, RestWarehouse, TableId, TokenSource,
};
use dexaflow_sink_parquet::{ParquetStaging, WriterOptions};

use super::endpoint::{self, Credentials};
use super::etl::RunError;
use super::store::{self, GCS_TYPES};
use super::{Connection, Granularity, StreamSpec};

const P: &str = "google_cloud_platform";

/// Where a BigQuery stream loads, resolved from its spec and connection.
#[derive(Debug, PartialEq, Eq)]
pub struct Target {
    /// The table the stream publishes into.
    pub table: TableId,
    /// The project jobs run in.
    pub job_project: String,
    /// The datasets' location, when the connection names one.
    pub location: Option<String>,
    /// Another API root, when the connection names one.
    pub endpoint: Option<String>,
}

/// Resolves the target of `spec` on `conn`.
///
/// # Errors
///
/// [`RunError::Unsupported`] for a connection that is not a Google Cloud
/// one, [`RunError::Contract`] for a table name BigQuery would refuse or a
/// table with no project.
pub fn target(spec: &StreamSpec, conn: &Connection) -> Result<Target, RunError> {
    if !GCS_TYPES.contains(&conn.conn_type.as_str()) {
        return Err(RunError::Unsupported(format!(
            "a bigquery sink needs a Google Cloud connection (conn_type {}), not {}",
            GCS_TYPES.join(", "),
            conn.conn_type
        )));
    }
    let name = spec.sink.table.as_deref().unwrap_or_default();
    let conn_project = store::extra(conn, P, "project");
    let parts: Vec<&str> = name.split('.').collect();
    let (project, dataset, table) = match parts.as_slice() {
        [p, d, t] => (*p, *d, *t),
        [d, t] => (
            conn_project.ok_or_else(|| {
                RunError::Contract(format!(
                    "sink.table {name:?} names no project and connection {} has no project extra",
                    spec.sink.conn_id
                ))
            })?,
            *d,
            *t,
        ),
        _ => {
            return Err(RunError::Contract(format!(
                "sink.table {name:?} is not dataset.table or project.dataset.table"
            )));
        }
    };
    let table = TableId::new(project, dataset, table)
        .map_err(|e| RunError::Contract(format!("sink.table {name:?}: {e}")))?;
    Ok(Target {
        job_project: conn_project.unwrap_or(project).to_owned(),
        table,
        location: store::extra(conn, P, "location").map(str::to_owned),
        endpoint: match store::extra(conn, P, "bigquery_endpoint") {
            // The client sends the account's token on every call,
            // `anonymous` or not.
            Some(url) => {
                endpoint::check(
                    &spec.sink.conn_id,
                    "bigquery_endpoint",
                    url,
                    Credentials::Bearer,
                )?;
                Some(url.to_owned())
            }
            None => None,
        },
    })
}

/// The sink of `spec` on `conn`, for a commit task of try `try_number` and
/// attempt epoch `epoch` (the job ids derive from them), staging Parquet
/// with `options`.
///
/// # Errors
///
/// As [`target`], and [`RunError::Contract`] when the staging bucket
/// cannot be opened.
pub fn sink(
    spec: &StreamSpec,
    conn: &Connection,
    (try_number, epoch): (u32, u64),
    options: WriterOptions,
) -> Result<BigQuerySink<RestWarehouse>, RunError> {
    let target = target(spec, conn)?;
    let (gcs, root, location) = store::gcs_store(&store::Place::sink(spec), conn)?;
    let tokens: Arc<dyn TokenSource> = Arc::new(Arc::clone(gcs.credentials()));
    let mut warehouse = RestWarehouse::new(&target.job_project, target.location.as_deref(), tokens);
    if let Some(endpoint) = &target.endpoint {
        warehouse = warehouse.with_endpoint(endpoint);
    }
    let staging = ParquetStaging::new(Arc::new(gcs), root, &location, options);
    let partition = spec.sink.partition_by.as_ref().map(|p| PartitionBy {
        field: p.field.clone(),
        granularity: match p.granularity.unwrap_or(Granularity::Day) {
            Granularity::Hour => Unit::Hour,
            Granularity::Day => Unit::Day,
            Granularity::Month => Unit::Month,
            Granularity::Year => Unit::Year,
        },
    });
    BigQuerySink::new(warehouse, staging, target.table)
        .and_then(|s| s.with_layout(partition, spec.sink.cluster_by.clone()))
        .map(|s| s.with_commit_attempt(try_number, epoch))
        .map_err(|e| RunError::Contract(format!("sink: {e}")))
}

#[cfg(test)]
mod tests;
