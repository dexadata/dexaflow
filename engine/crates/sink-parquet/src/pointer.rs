//! The pointer to the current table metadata: the compare and set of
//! ADR 0127 item 6, behind a seam so a catalog can hold it later.
//!
//! The first pointer is the metadata file itself: version N + 1 is created
//! only if it does not exist, which needs no catalog and is read directly
//! by engines that accept a table location or a metadata file. A catalog
//! commit with a requirement on the current snapshot is the same compare
//! and set, done by the catalog.

use std::sync::Arc;
use std::time::SystemTime;

use dexaflow_engine_core::Error;
use futures::TryStreamExt;
use futures::future::BoxFuture;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions};

use crate::iceberg::metadata::TableMetadata;
use crate::layout::Layout;

/// The current metadata and where it is.
#[derive(Debug, Clone)]
pub(crate) struct Head {
    pub(crate) version: u64,
    pub(crate) uri: String,
    pub(crate) metadata: TableMetadata,
}

/// Where the current table metadata is, and the only way to move it.
pub(crate) trait TablePointer: Send + Sync {
    /// The current metadata, `None` before the first publish.
    fn current(&self) -> BoxFuture<'_, Result<Option<Head>, Error>>;

    /// Makes `next` current if `expected` still is. `Ok(false)` when
    /// another writer moved the pointer first.
    fn swap<'a>(
        &'a self,
        expected: Option<&'a Head>,
        next: &'a TableMetadata,
    ) -> BoxFuture<'a, Result<bool, Error>>;
}

/// The pointer kept as create only metadata files under `metadata/`.
pub(crate) struct MetadataFiles {
    pub(crate) store: Arc<dyn ObjectStore>,
    pub(crate) layout: Layout,
}

impl MetadataFiles {
    /// The versions present, with when the store wrote each.
    pub(crate) async fn versions(&self) -> Result<Vec<(u64, SystemTime)>, Error> {
        let dir = self.layout.abs(crate::layout::METADATA)?;
        self.store
            .list(Some(&dir))
            .map_err(Error::store)
            .try_filter_map(|meta| {
                let v = self
                    .layout
                    .rel(&meta.location)
                    .and_then(|r| Layout::metadata_version(&r))
                    .map(|v| (v, SystemTime::from(meta.last_modified)));
                async move { Ok(v) }
            })
            .try_collect()
            .await
    }
}

impl TablePointer for MetadataFiles {
    fn current(&self) -> BoxFuture<'_, Result<Option<Head>, Error>> {
        Box::pin(async move {
            // The version hint is only a hint: the listing is the truth.
            let Some(version) = self.versions().await?.into_iter().map(|(v, _)| v).max() else {
                return Ok(None);
            };
            let rel = Layout::metadata_file(version);
            let bytes = self
                .store
                .get(&self.layout.abs(&rel)?)
                .await
                .map_err(Error::store)?
                .bytes()
                .await
                .map_err(Error::store)?;
            Ok(Some(Head {
                version,
                uri: self.layout.uri(&rel),
                metadata: TableMetadata::parse(&bytes)?,
            }))
        })
    }

    fn swap<'a>(
        &'a self,
        expected: Option<&'a Head>,
        next: &'a TableMetadata,
    ) -> BoxFuture<'a, Result<bool, Error>> {
        Box::pin(async move {
            let version = expected.map_or(1, |h| h.version + 1);
            let body = next.to_bytes()?;
            let created = self
                .store
                .put_opts(
                    &self.layout.abs(&Layout::metadata_file(version))?,
                    body.into(),
                    PutOptions::from(PutMode::Create),
                )
                .await;
            match created {
                Ok(_) => {}
                Err(object_store::Error::AlreadyExists { .. }) => return Ok(false),
                Err(e) => return Err(Error::store(e)),
            }
            // For readers that open the table by its location; a stale
            // hint only costs them a listing, so a failure here is ignored.
            if let Ok(hint) = self.layout.abs(&Layout::version_hint()) {
                let _ = self.store.put(&hint, version.to_string().into()).await;
            }
            Ok(true)
        })
    }
}
