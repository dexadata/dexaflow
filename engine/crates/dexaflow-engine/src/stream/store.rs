//! The object store a sink connection names: a local directory, a Google
//! Cloud Storage bucket or an S3 bucket, with the table's root inside it.
//!
//! Credentials come from the connection's typed fields first, then from the
//! pod's workload identity, never from a key file the agent did not hand
//! over:
//!
//! - **GCS** (`google_cloud_platform`, `gcp`, `gcs`): the `keyfile_dict` or
//!   `key_path` extra (Airflow's names, with or without the
//!   `extra__google_cloud_platform__` prefix); without one, the metadata
//!   server, which is how GKE Workload Identity serves the pod's account.
//! - **S3** (`aws`, `s3`): the login and password as the access key pair
//!   (with `aws_session_token`), else what the agent's allow list passes:
//!   the web identity token file and role of EKS (IRSA), the container
//!   credentials endpoint, or the instance metadata. `region_name` and
//!   `endpoint_url` are Airflow's extras; an `http://` endpoint (an S3
//!   compatible store on the same network) is allowed. `anonymous` sends
//!   unsigned requests.
//!
//! An `endpoint_url` follows the rule of [`super::endpoint`]: with an
//! access key pair, or `anonymous`, it may name any host. A Google account,
//! which every request carries as a token, needs a loopback address (an
//! emulator). The pod's AWS session credentials take no custom endpoint.
//!
//! The bucket and prefix are the `path` extra, `gs://bucket/prefix` or
//! `s3://bucket/prefix` (a bare bucket name too), or the `bucket` extra;
//! the stream's `sink.path` goes under it and may not leave it. The sink's
//! atomic step is a create only write (`PutMode::Create`), which GCS and S3
//! both provide; S3 uses `If-None-Match`, so an S3 compatible store must
//! support it.

use std::sync::Arc;

use object_store::ObjectStore;
use object_store::aws::AmazonS3Builder;
use object_store::gcp::{GoogleCloudStorage, GoogleCloudStorageBuilder};
use object_store::path::Path as StorePath;
use serde_json::Value;

use super::endpoint::{self, Credentials};
use super::etl::RunError;
use super::{Connection, StreamSpec};

/// The connection types of a sink on a local file system.
pub const FILE_TYPES: &[&str] = &["fs", "file"];
/// The connection types of a sink on Google Cloud Storage.
pub const GCS_TYPES: &[&str] = &["google_cloud_platform", "gcp", "gcs"];
/// The connection types of a sink on S3.
pub const S3_TYPES: &[&str] = &["aws", "s3"];

/// Where a table lives: the store, the table's root in it, and the location
/// the table's metadata records.
pub struct Opened {
    /// The store, rooted at the bucket (or `/` for a directory).
    pub store: Arc<dyn ObjectStore>,
    /// The table's root inside the store.
    pub root: StorePath,
    /// The table's URL or absolute directory.
    pub location: String,
}

/// Opens the store of `conn` for the table at `spec.sink.path`.
///
/// # Errors
///
/// [`RunError::Unsupported`] for a connection type with no store here,
/// [`RunError::Contract`] for a connection or path that names no usable
/// place.
pub fn open(spec: &StreamSpec, conn: &Connection) -> Result<Opened, RunError> {
    let t = conn.conn_type.as_str();
    if FILE_TYPES.contains(&t) {
        local(spec, conn)
    } else if GCS_TYPES.contains(&t) {
        gcs(spec, conn)
    } else if S3_TYPES.contains(&t) {
        s3(spec, conn)
    } else {
        Err(RunError::Unsupported(format!(
            "no sink connector for conn_type {t} in this build (supported: {}, {}, {})",
            FILE_TYPES.join(", "),
            GCS_TYPES.join(", "),
            S3_TYPES.join(", ")
        )))
    }
}

/// A string extra, under its name or Airflow's prefixed form.
pub(super) fn extra<'a>(conn: &'a Connection, prefix: &str, name: &str) -> Option<&'a str> {
    conn.extras
        .get(name)
        .or_else(|| conn.extras.get(&format!("extra__{prefix}__{name}")))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|v| !v.is_empty())
}

/// A boolean extra, `true` or `"true"`.
fn flag(conn: &Connection, name: &str) -> bool {
    match conn.extras.get(name) {
        Some(Value::Bool(b)) => *b,
        Some(Value::String(s)) => s.trim().eq_ignore_ascii_case("true"),
        _ => false,
    }
}

/// The relative path of the table under the connection's prefix: the
/// stream's `sink.path`, refused when a component leaves it.
fn table_path(spec: &StreamSpec) -> Result<String, RunError> {
    let rel = spec.sink.path.trim_matches('/');
    if rel.split('/').any(|c| c == "..") {
        return Err(RunError::Contract(format!(
            "sink.path {:?} leaves the connection's directory",
            spec.sink.path
        )));
    }
    Ok(rel.to_owned())
}

fn join(prefix: &str, rel: &str) -> String {
    match (prefix.trim_matches('/'), rel) {
        ("", r) => r.to_owned(),
        (p, "") => p.to_owned(),
        (p, r) => format!("{p}/{r}"),
    }
}

fn root(path: &str, spec: &StreamSpec) -> Result<StorePath, RunError> {
    StorePath::parse(path)
        .map_err(|e| RunError::Contract(format!("sink.path {:?}: {e}", spec.sink.path)))
}

fn local(spec: &StreamSpec, conn: &Connection) -> Result<Opened, RunError> {
    let base = extra(conn, "fs", "path")
        .map(str::to_owned)
        .or_else(|| conn.host.clone())
        .filter(|p| p.starts_with('/'))
        .ok_or_else(|| {
            RunError::Contract(format!(
                "connection {}: a file sink needs an absolute directory in its path extra",
                spec.sink.conn_id
            ))
        })?;
    let location = join(&base, &table_path(spec)?);
    let location = format!("/{}", location.trim_start_matches('/'));
    // The store is rooted at `/`, so the sink's root is the directory
    // without its leading slash. No canonicalization: the directory need not
    // exist before the first write creates it.
    let root = root(location.trim_start_matches('/'), spec)?;
    Ok(Opened {
        store: Arc::new(object_store::local::LocalFileSystem::new()),
        root,
        location,
    })
}

/// The bucket and prefix of a bucket connection: the `path` extra as
/// `<scheme>://bucket/prefix` or `bucket/prefix`, else the `bucket` extra.
fn bucket_of(
    spec: &StreamSpec,
    conn: &Connection,
    scheme: &str,
    prefix_key: &str,
) -> Result<(String, String), RunError> {
    let raw = extra(conn, prefix_key, "path")
        .or_else(|| extra(conn, prefix_key, "bucket"))
        .ok_or_else(|| {
            RunError::Contract(format!(
                "connection {}: a bucket sink needs the bucket in its path extra ({scheme}://bucket/prefix)",
                spec.sink.conn_id
            ))
        })?;
    let rest = match raw.split_once("://") {
        Some((s, rest)) if s.eq_ignore_ascii_case(scheme) => rest,
        Some((s, _)) => {
            return Err(RunError::Contract(format!(
                "connection {}: path {raw:?} is a {s}:// URL, the connection is for {scheme}://",
                spec.sink.conn_id
            )));
        }
        None => raw,
    };
    let (bucket, prefix) = rest.split_once('/').unwrap_or((rest, ""));
    if bucket.is_empty() {
        return Err(RunError::Contract(format!(
            "connection {}: path {raw:?} names no bucket",
            spec.sink.conn_id
        )));
    }
    if prefix.split('/').any(|c| c == "..") {
        return Err(RunError::Contract(format!(
            "connection {}: path {raw:?} has a .. component",
            spec.sink.conn_id
        )));
    }
    Ok((bucket.to_owned(), join(prefix, &table_path(spec)?)))
}

fn gcs(spec: &StreamSpec, conn: &Connection) -> Result<Opened, RunError> {
    let (store, root, location) = gcs_store(spec, conn)?;
    Ok(Opened {
        store: Arc::new(store),
        root,
        location,
    })
}

/// The Google identity of a Cloud Storage client: the connection's
/// `keyfile_dict` or `key_path`, else the pod's workload identity.
fn gcp_keys(mut b: GoogleCloudStorageBuilder, conn: &Connection) -> GoogleCloudStorageBuilder {
    const P: &str = "google_cloud_platform";
    if let Some(key) = conn
        .extras
        .get("keyfile_dict")
        .or_else(|| conn.extras.get(&format!("extra__{P}__keyfile_dict")))
    {
        // Airflow keeps it as a JSON string; a JSON object works too.
        let key = match key {
            Value::String(s) => s.clone(),
            other => other.to_string(),
        };
        b = b.with_service_account_key(key);
    } else if let Some(file) = extra(conn, P, "key_path") {
        b = b.with_service_account_path(file);
    }
    b
}

/// The token provider of a Google Cloud connection with no bucket, as the
/// BigQuery source needs: the one a Cloud Storage client of the same
/// connection would use, so one identity reads, writes and bills.
///
/// # Errors
///
/// [`RunError::Contract`] when the key cannot be read.
pub fn gcp_credentials(
    conn_id: &str,
    conn: &Connection,
) -> Result<object_store::gcp::GcpCredentialProvider, RunError> {
    // The bucket is never called: the client is built for its credentials.
    let store = gcp_keys(
        GoogleCloudStorageBuilder::new().with_bucket_name("unused"),
        conn,
    )
    .build()
    .map_err(|e| RunError::Contract(format!("connection {conn_id}: {e}")))?;
    Ok(Arc::clone(store.credentials()))
}

/// The Cloud Storage client of a Google Cloud connection, with the
/// table's root in its bucket and that root's `gs://` URL. Its credentials
/// carry the `cloud-platform` scope, so BigQuery takes them too.
///
/// # Errors
///
/// As [`open`].
pub fn gcs_store(
    spec: &StreamSpec,
    conn: &Connection,
) -> Result<(GoogleCloudStorage, StorePath, String), RunError> {
    const P: &str = "google_cloud_platform";
    let (bucket, path) = bucket_of(spec, conn, "gs", P)?;
    let mut b = gcp_keys(
        GoogleCloudStorageBuilder::new().with_bucket_name(&bucket),
        conn,
    );
    let anonymous = flag(conn, "anonymous");
    if let Some(url) = extra(conn, P, "endpoint_url") {
        // Without `anonymous`, every request carries the account's token.
        let sends = if anonymous {
            Credentials::None
        } else {
            Credentials::Bearer
        };
        endpoint::check(&spec.sink.conn_id, "endpoint_url", url, sends)?;
        b = b.with_base_url(url);
    }
    if anonymous {
        b = b.with_skip_signature(true);
    }
    let store = b
        .build()
        .map_err(|e| RunError::Contract(format!("connection {}: {e}", spec.sink.conn_id)))?;
    Ok((store, root(&path, spec)?, format!("gs://{bucket}/{path}")))
}

fn s3(spec: &StreamSpec, conn: &Connection) -> Result<Opened, RunError> {
    const P: &str = "aws";
    let (bucket, path) = bucket_of(spec, conn, "s3", P)?;
    if extra(conn, P, "role_arn").is_some() {
        return Err(RunError::Unsupported(format!(
            "connection {}: role_arn (assume role) is not supported yet; use the pod's web identity (AWS_ROLE_ARN with AWS_WEB_IDENTITY_TOKEN_FILE) or an access key",
            spec.sink.conn_id
        )));
    }
    // from_env reads only what the agent's allow list passed: the region,
    // the web identity and container credential pointers. The connection's
    // own fields win over them.
    let mut b = AmazonS3Builder::from_env().with_bucket_name(&bucket);
    // An empty login is no access key: the pod's credentials apply.
    let key_id = conn.user.as_deref().filter(|id| !id.is_empty());
    let anonymous = flag(conn, "anonymous");
    // An access key pair is the connection's own and travels only as a
    // signature; the pod's session credentials travel in every request.
    let sends = match (key_id, anonymous) {
        (_, true) => Credentials::None,
        (Some(_), false) => Credentials::Static,
        (None, false) => Credentials::Session,
    };
    match (key_id, conn.secret.as_ref()) {
        (Some(id), Some(secret)) => {
            b = b
                .with_access_key_id(id)
                .with_secret_access_key(secret.expose());
            if let Some(token) = extra(conn, P, "aws_session_token") {
                b = b.with_token(token);
            }
        }
        (Some(_), None) => {
            return Err(RunError::Contract(format!(
                "connection {}: an access key id without its secret",
                spec.sink.conn_id
            )));
        }
        _ => {}
    }
    if let Some(region) = extra(conn, P, "region_name").or_else(|| extra(conn, P, "region")) {
        b = b.with_region(region);
    }
    if anonymous {
        b = b.with_skip_signature(true);
    }
    if let Some(url) = extra(conn, P, "endpoint_url") {
        endpoint::check(&spec.sink.conn_id, "endpoint_url", url, sends)?;
        b = b
            .with_endpoint(url)
            .with_allow_http(url.starts_with("http://"));
    }
    let store = b
        .build()
        .map_err(|e| RunError::Contract(format!("connection {}: {e}", spec.sink.conn_id)))?;
    Ok(Opened {
        store: Arc::new(store),
        root: root(&path, spec)?,
        location: format!("s3://{bucket}/{path}"),
    })
}

#[cfg(test)]
mod tests;
