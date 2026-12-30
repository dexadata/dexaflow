//! The pointer to the current table metadata: the compare and set of
//! ADR 0127 item 6, behind a seam so a catalog can hold it later.
//!
//! The first pointer is the metadata file itself: version N + 1 is created
//! only if it does not exist, which needs no catalog and is read directly
//! by engines that accept a table location or a metadata file. The version
//! hint is a lower bound for finding the head: from the hinted version, a
//! HEAD per newer version finds the last one, so a current hint costs one
//! GET and two HEADs instead of a listing of `metadata/`, which holds every
//! Avro file younger than the retention. A catalog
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

    /// Makes `next` current if `expected` still is, and returns the new
    /// head. `Ok(None)` when another writer moved the pointer first.
    fn swap<'a>(
        &'a self,
        expected: Option<&'a Head>,
        next: &'a TableMetadata,
    ) -> BoxFuture<'a, Result<Option<Head>, Error>>;

    /// Tells readers that open the table by its location that `head` is
    /// current, when what they would find is older. Best effort: a reader
    /// that misses it sees an older snapshot until the next call.
    fn announce<'a>(&'a self, head: &'a Head) -> BoxFuture<'a, ()>;
}

/// Most versions the head is looked for past the hint before the listing
/// is cheaper: a hint is repaired at the next run, so it is rarely more
/// than one behind.
const PROBE_MAX: u32 = 16;

/// The pointer kept as create only metadata files under `metadata/`.
pub(crate) struct MetadataFiles {
    pub(crate) store: Arc<dyn ObjectStore>,
    pub(crate) layout: Layout,
}

impl MetadataFiles {
    /// The version the hint names, if it names one.
    async fn hint(&self) -> Option<u64> {
        let rel = self.layout.abs(&Layout::version_hint()).ok()?;
        let bytes = self.store.get(&rel).await.ok()?.bytes().await.ok()?;
        let text = std::str::from_utf8(&bytes).ok()?.trim();
        // The same spelling as the metadata file names: no sign, no
        // leading zero.
        Layout::metadata_version(&format!(
            "{}/v{text}.metadata.json",
            crate::layout::METADATA
        ))
    }

    async fn exists(&self, version: u64) -> Result<bool, Error> {
        match self
            .store
            .head(&self.layout.abs(&Layout::metadata_file(version))?)
            .await
        {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(Error::store(e)),
        }
    }

    /// The newest version. The hint is a lower bound when the version it
    /// names still exists: versions are created one after another, so the
    /// head is the last of the run that follows it. Otherwise, or when
    /// [`PROBE_MAX`] or more newer versions follow it, the listing of
    /// `metadata/` decides.
    async fn head_version(&self) -> Result<Option<u64>, Error> {
        if let Some(mut v) = self.hint().await
            && self.exists(v).await?
        {
            for _ in 0..PROBE_MAX {
                let Some(next) = v.checked_add(1) else {
                    return Ok(Some(v));
                };
                if !self.exists(next).await? {
                    return Ok(Some(v));
                }
                v = next;
            }
        }
        Ok(self.versions().await?.into_iter().map(|(v, _)| v).max())
    }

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
            let Some(version) = self.head_version().await? else {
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
    ) -> BoxFuture<'a, Result<Option<Head>, Error>> {
        Box::pin(async move {
            let version = expected.map_or(1, |h| h.version + 1);
            let rel = Layout::metadata_file(version);
            let body = next.to_bytes()?;
            let created = self
                .store
                .put_opts(
                    &self.layout.abs(&rel)?,
                    body.into(),
                    PutOptions::from(PutMode::Create),
                )
                .await;
            match created {
                Ok(_) => Ok(Some(Head {
                    version,
                    uri: self.layout.uri(&rel),
                    metadata: next.clone(),
                })),
                Err(object_store::Error::AlreadyExists { .. }) => Ok(None),
                Err(e) => Err(Error::store(e)),
            }
        })
    }

    fn announce<'a>(&'a self, head: &'a Head) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            // Never move the hint back (two publishes may announce in
            // either order), but replace one that names no version.
            if let Some(h) = self.hint().await {
                match h.cmp(&head.version) {
                    std::cmp::Ordering::Equal => return,
                    std::cmp::Ordering::Greater if self.exists(h).await.unwrap_or(true) => return,
                    _ => {}
                }
            }
            if let Ok(hint) = self.layout.abs(&Layout::version_hint()) {
                let _ = self.store.put(&hint, head.version.to_string().into()).await;
            }
        })
    }
}
