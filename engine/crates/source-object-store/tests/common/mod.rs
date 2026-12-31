//! Stores for the conformance kit (ADR 0129 item 7): a local folder always,
//! and an S3 compatible server when `DEXAFLOW_ENGINE_TEST_S3` holds
//! `http://key:secret@host:port/bucket`. Each fixture works under a prefix
//! of its own. Without the variable the S3 runs skip, except under CI,
//! where a missing server fails them instead of hiding them.

#![allow(
    dead_code,
    unreachable_pub,
    clippy::panic,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::print_stderr
)]

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use arrow_array::RecordBatch;
use dexaflow_source_object_store::object_store::aws::AmazonS3Builder;
use dexaflow_source_object_store::object_store::local::LocalFileSystem;
use dexaflow_source_object_store::object_store::path::Path;
use dexaflow_source_object_store::object_store::prefix::PrefixStore;
use dexaflow_source_object_store::object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use dexaflow_source_object_store::{
    ConnectionLimits, ObjectStoreSource, Plan, PlanRequest, Source,
};
use futures_util::TryStreamExt;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;

/// Environment variable with the S3 test server.
pub const ENV: &str = "DEXAFLOW_ENGINE_TEST_S3";

static NEXT: AtomicU32 = AtomicU32::new(0);

/// Which store a fixture uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Backend {
    Local,
    S3,
}

/// A store under a prefix of its own.
pub struct Fixture {
    pub backend: Backend,
    pub store: Arc<dyn ObjectStore>,
    pub dir: Option<std::path::PathBuf>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        if let Some(d) = &self.dir {
            let _ = std::fs::remove_dir_all(d);
        }
    }
}

fn unique() -> String {
    format!(
        "conf-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

impl Fixture {
    /// The fixtures to run a test on.
    pub fn all() -> Vec<Self> {
        let mut out = vec![Self::local()];
        if let Some(s3) = Self::s3() {
            out.push(s3);
        }
        out
    }

    pub fn local() -> Self {
        let dir = std::env::temp_dir().join(unique());
        std::fs::create_dir_all(&dir).unwrap();
        let fs = LocalFileSystem::new_with_prefix(&dir).unwrap();
        Self {
            backend: Backend::Local,
            store: Arc::new(fs),
            dir: Some(dir),
        }
    }

    pub fn s3() -> Option<Self> {
        let Ok(url) = std::env::var(ENV) else {
            assert!(
                std::env::var_os("CI").is_none(),
                "{ENV} is not set: the conformance kit needs an S3 compatible server in CI"
            );
            eprintln!("{ENV} is not set: skipping the S3 runs");
            return None;
        };
        let rest = url.strip_prefix("http://").expect("http:// URL");
        let (cred, rest) = rest.split_once('@').expect("key:secret@");
        let (key, secret) = cred.split_once(':').expect("key:secret");
        let (host, bucket) = rest.split_once('/').expect("host/bucket");
        let s3 = AmazonS3Builder::new()
            .with_endpoint(format!("http://{host}"))
            .with_allow_http(true)
            .with_bucket_name(bucket)
            .with_access_key_id(key)
            .with_secret_access_key(secret)
            .with_region("us-east-1")
            .with_virtual_hosted_style_request(false)
            .build()
            .unwrap();
        Some(Self {
            backend: Backend::S3,
            store: Arc::new(PrefixStore::new(s3, unique())),
            dir: None,
        })
    }

    pub fn source(&self) -> ObjectStoreSource {
        ObjectStoreSource::new(Arc::clone(&self.store), ConnectionLimits::default())
    }

    pub async fn put(&self, path: &str, bytes: Vec<u8>) {
        self.store
            .put(&Path::from(path), PutPayload::from(bytes))
            .await
            .unwrap();
    }

    pub async fn delete(&self, path: &str) {
        self.store.delete(&Path::from(path)).await.unwrap();
    }

    pub async fn put_parquet(&self, path: &str, batches: &[RecordBatch], rows_per_group: usize) {
        self.put(path, parquet_bytes(batches, rows_per_group)).await;
    }
}

/// A Parquet file of `batches`.
pub fn parquet_bytes(batches: &[RecordBatch], rows_per_group: usize) -> Vec<u8> {
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(rows_per_group))
        .build();
    let mut out = Vec::new();
    let mut w = ArrowWriter::try_new(&mut out, batches[0].schema(), Some(props)).unwrap();
    for b in batches {
        w.write(b).unwrap();
    }
    w.close().unwrap();
    out
}

/// Every batch of every split, in split order.
pub async fn read_all(
    source: &ObjectStoreSource,
    plan: &Plan,
) -> dexaflow_source_object_store::Result<Vec<RecordBatch>> {
    let session = source.open(plan).await?;
    let mut out = Vec::new();
    for split in &plan.splits {
        let mut r = session.read(split).await?;
        while let Some(b) = r.try_next().await? {
            assert_eq!(b.schema(), plan.arrow_schema());
            out.push(b);
        }
    }
    session.close().await?;
    Ok(out)
}

/// The batches concatenated.
pub fn concat(plan: &Plan, batches: &[RecordBatch]) -> RecordBatch {
    arrow_select::concat::concat_batches(&plan.arrow_schema(), batches).unwrap()
}

pub async fn plan_and_read(
    source: &ObjectStoreSource,
    request: &PlanRequest,
) -> (Plan, RecordBatch) {
    let plan = source.plan(request).await.unwrap();
    let batches = read_all(source, &plan).await.unwrap();
    let all = concat(&plan, &batches);
    (plan, all)
}
