//! Reads of the objects a plan listed, pinned to the version the plan saw
//! (ADR 0128 item 1, immutable input).
//!
//! Every request names the object's version when the store keeps versions,
//! so an overwrite after the plan does not change what a read returns;
//! otherwise it carries `If-Match` with the entity tag the plan listed, so
//! the store refuses it once the object was rewritten. A store that gives
//! neither cannot prove the input is unchanged, and the plan refuses it.

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use bytes::Bytes;
use futures_util::future::{BoxFuture, FutureExt};
use futures_util::stream::{BoxStream, StreamExt};
use object_store::path::Path;
use object_store::{GetOptions, GetRange, ObjectMeta, ObjectStore};
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::errors::ParquetError;
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};

/// Bytes of a Parquet footer fetched in the first request: most footers fit,
/// so the metadata costs one request.
const FOOTER_HINT: usize = 512 << 10;

/// An object as the plan listed it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlannedObject {
    /// Path in the store.
    pub path: String,
    /// Size in bytes.
    pub size: u64,
    /// Entity tag at plan time.
    pub e_tag: Option<String>,
    /// Version id, on a store that keeps versions.
    pub version: Option<String>,
    /// Last modified time, microseconds since 1970-01-01 UTC.
    pub last_modified: i64,
}

/// An object an earlier plan read, named by the version it read: its
/// version id, or its entity tag on a store without versions.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ReadObject {
    /// Path in the store.
    pub path: String,
    /// The version id, else the entity tag.
    pub version: String,
}

impl ReadObject {
    /// The object a listing gives, if the store names its version.
    #[must_use]
    pub fn of_meta(meta: &ObjectMeta) -> Option<Self> {
        let version = meta.version.as_ref().or(meta.e_tag.as_ref())?;
        Some(Self {
            path: meta.location.to_string(),
            version: version.clone(),
        })
    }
}

impl PlannedObject {
    /// The planned form of a listed object.
    ///
    /// # Errors
    ///
    /// `Refused` when the store gives neither a version nor an entity tag.
    pub fn from_meta(meta: &ObjectMeta) -> Result<Self> {
        if meta.e_tag.is_none() && meta.version.is_none() {
            return Err(Error::Format {
                path: meta.location.to_string(),
                reason: "the store gives neither a version nor an ETag, so a read cannot \
                         prove the object is the one the plan listed"
                    .into(),
            });
        }
        Ok(Self {
            path: meta.location.to_string(),
            size: meta.size,
            e_tag: meta.e_tag.clone(),
            version: meta.version.clone(),
            last_modified: meta.last_modified.timestamp_micros(),
        })
    }

    /// Options of a read of `range` pinned to this version.
    #[must_use]
    pub fn options(&self, range: Option<GetRange>) -> GetOptions {
        let pinned = self.version.is_some();
        GetOptions {
            range,
            version: self.version.clone(),
            if_match: if pinned { None } else { self.e_tag.clone() },
            ..GetOptions::default()
        }
    }
}

/// An object store with a count of the requests made through it.
#[derive(Debug, Clone)]
pub struct Store {
    inner: Arc<dyn ObjectStore>,
    requests: Arc<AtomicU64>,
}

impl Store {
    /// Wraps a store.
    #[must_use]
    pub fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            requests: Arc::new(AtomicU64::new(0)),
        }
    }

    /// The store itself, for listings.
    #[must_use]
    pub fn inner(&self) -> &Arc<dyn ObjectStore> {
        &self.inner
    }

    /// Requests made so far, listings counted per call.
    #[must_use]
    pub fn requests(&self) -> u64 {
        self.requests.load(Ordering::Relaxed)
    }

    pub(crate) fn count(&self) {
        self.requests.fetch_add(1, Ordering::Relaxed);
    }

    /// Bytes of `range` of the planned version.
    ///
    /// # Errors
    ///
    /// `ObjectChanged` when the object is gone or was rewritten.
    pub async fn get_range(&self, object: &PlannedObject, range: Range<u64>) -> Result<Bytes> {
        let r = self.get(object, Some(GetRange::Bounded(range))).await?;
        r.bytes().await.map_err(|e| changed(object, e))
    }

    /// The planned version as a stream of chunks.
    ///
    /// # Errors
    ///
    /// `ObjectChanged` when the object is gone or was rewritten.
    pub async fn stream(
        &self,
        object: &PlannedObject,
    ) -> Result<BoxStream<'static, Result<Bytes>>> {
        let r = self.get(object, None).await?;
        let o = object.clone();
        Ok(r.into_stream()
            .map(move |c| c.map_err(|e| changed(&o, e)))
            .boxed())
    }

    /// The planned version as consecutive ranges of `chunk` bytes, with
    /// `ahead` requests in flight: large reads, so a local file is not read
    /// 8 KiB at a time, and a bound on what the stream holds
    /// (`ahead x chunk`).
    pub fn chunks(
        &self,
        object: &PlannedObject,
        chunk: u64,
        ahead: usize,
    ) -> BoxStream<'static, Result<Bytes>> {
        let chunk = chunk.max(1);
        let ranges: Vec<Range<u64>> = (0..object.size.div_ceil(chunk))
            .map(|i| i * chunk..((i + 1) * chunk).min(object.size))
            .collect();
        let (store, object) = (self.clone(), object.clone());
        futures_util::stream::iter(ranges)
            .map(move |r| {
                let (store, object) = (store.clone(), object.clone());
                async move { store.get_range(&object, r).await }
            })
            .buffered(ahead.max(1))
            .boxed()
    }

    async fn get(
        &self,
        object: &PlannedObject,
        range: Option<GetRange>,
    ) -> Result<object_store::GetResult> {
        self.count();
        let r = self
            .inner
            .get_opts(&Path::from(object.path.as_str()), object.options(range))
            .await
            .map_err(|e| changed(object, e))?;
        // A store that ignores If-Match still cannot hide a rewrite that
        // changed the size or the tag.
        let same_tag = object.version.is_some() || r.meta.e_tag == object.e_tag;
        if r.meta.size != object.size || !same_tag {
            return Err(Error::ObjectChanged {
                path: object.path.clone(),
            });
        }
        Ok(r)
    }

    /// A Parquet reader of the planned version.
    #[must_use]
    pub fn parquet(&self, object: &PlannedObject) -> VersionedReader {
        VersionedReader {
            store: self.clone(),
            object: object.clone(),
            changed: Arc::new(AtomicBool::new(false)),
        }
    }
}

/// The error of a read: a missing object or a failed precondition means the
/// input changed.
fn changed(object: &PlannedObject, e: object_store::Error) -> Error {
    match e {
        object_store::Error::NotFound { .. }
        | object_store::Error::Precondition { .. }
        | object_store::Error::NotModified { .. } => Error::ObjectChanged {
            path: object.path.clone(),
        },
        e => Error::Store(e),
    }
}

/// A Parquet [`AsyncFileReader`] that reads one planned version.
#[derive(Debug, Clone)]
pub struct VersionedReader {
    store: Store,
    object: PlannedObject,
    changed: Arc<AtomicBool>,
}

impl VersionedReader {
    /// Turns a Parquet error into this crate's, naming the object, and into
    /// `ObjectChanged` when a request found the object rewritten.
    #[must_use]
    pub fn error(&self, e: ParquetError) -> Error {
        if self.changed.load(Ordering::Relaxed) {
            return Error::ObjectChanged {
                path: self.object.path.clone(),
            };
        }
        match e {
            ParquetError::External(inner) => match inner.downcast::<Error>() {
                Ok(e) => *e,
                Err(other) => Error::Format {
                    path: self.object.path.clone(),
                    reason: other.to_string(),
                },
            },
            e => Error::Format {
                path: self.object.path.clone(),
                reason: e.to_string(),
            },
        }
    }

    fn wrap(&self, e: Error) -> ParquetError {
        if matches!(e, Error::ObjectChanged { .. }) {
            self.changed.store(true, Ordering::Relaxed);
        }
        ParquetError::External(Box::new(e))
    }
}

impl AsyncFileReader for VersionedReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        async move {
            self.store
                .get_range(&self.object, range)
                .await
                .map_err(|e| self.wrap(e))
        }
        .boxed()
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, parquet::errors::Result<Vec<Bytes>>> {
        async move {
            // The column chunks of one row group, fetched together.
            let fetches = ranges
                .into_iter()
                .map(|r| self.store.get_range(&self.object, r));
            futures_util::future::try_join_all(fetches)
                .await
                .map_err(|e| self.wrap(e))
        }
        .boxed()
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>> {
        async move {
            let size = self.object.size;
            let reader = ParquetMetaDataReader::new()
                .with_metadata_options(options.map(|o| o.metadata_options().clone()))
                .with_prefetch_hint(Some(FOOTER_HINT));
            Ok(Arc::new(reader.load_and_finish(self, size).await?))
        }
        .boxed()
    }
}

#[cfg(test)]
mod tests {
    use futures_util::TryStreamExt;
    use object_store::local::LocalFileSystem;
    use object_store::{ObjectStoreExt, PutPayload};

    use super::*;

    fn temp() -> (std::path::PathBuf, Store) {
        let dir = std::env::temp_dir().join(format!(
            "dexaflow-os-store-{}-{}",
            std::process::id(),
            rand_suffix()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let fs = LocalFileSystem::new_with_prefix(&dir).unwrap();
        (dir, Store::new(Arc::new(fs)))
    }

    fn rand_suffix() -> u64 {
        use std::sync::atomic::AtomicU64;
        static N: AtomicU64 = AtomicU64::new(0);
        N.fetch_add(1, Ordering::Relaxed)
    }

    #[tokio::test]
    async fn reads_fail_once_the_object_is_rewritten() {
        let (dir, store) = temp();
        let path = Path::from("a/x.csv");
        store
            .inner()
            .put(&path, PutPayload::from_static(b"abcdef"))
            .await
            .unwrap();
        let meta = store.inner().head(&path).await.unwrap();
        let planned = PlannedObject::from_meta(&meta).unwrap();
        assert_eq!(planned.path, "a/x.csv");
        assert_eq!(planned.size, 6);
        assert_eq!(store.get_range(&planned, 1..3).await.unwrap(), "bc");
        let chunks: Vec<_> = store.stream(&planned).await.unwrap().collect().await;
        assert_eq!(chunks.len(), 1);
        assert_eq!(store.requests(), 2);
        let parts: Vec<Bytes> = store.chunks(&planned, 4, 2).try_collect().await.unwrap();
        assert_eq!(
            parts,
            vec![Bytes::from_static(b"abcd"), Bytes::from_static(b"ef")]
        );
        assert_eq!(store.requests(), 4);
        let one: Vec<Bytes> = store.chunks(&planned, 0, 0).try_collect().await.unwrap();
        assert_eq!(one.len(), 6);

        // Same size, new content: the tag changes.
        std::thread::sleep(std::time::Duration::from_millis(20));
        store
            .inner()
            .put(&path, PutPayload::from_static(b"ABCDEF"))
            .await
            .unwrap();
        let e = store.get_range(&planned, 0..1).await.unwrap_err();
        assert!(
            matches!(e, Error::ObjectChanged { ref path } if path == "a/x.csv"),
            "{e}"
        );
        store.inner().delete(&path).await.unwrap();
        let Err(e) = store.stream(&planned).await else {
            panic!("a deleted object streamed")
        };
        assert!(matches!(e, Error::ObjectChanged { .. }), "{e}");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn a_store_that_ignores_preconditions_cannot_hide_a_rewrite() {
        let (dir, store) = temp();
        let path = Path::from("x.csv");
        store
            .inner()
            .put(&path, PutPayload::from_static(b"abc"))
            .await
            .unwrap();
        let meta = store.inner().head(&path).await.unwrap();
        let planned = PlannedObject::from_meta(&meta).unwrap();
        // No If-Match sent, as a store that ignores it: the tag differs.
        let untagged = PlannedObject {
            e_tag: None,
            ..planned.clone()
        };
        let e = store.get_range(&untagged, 0..1).await.unwrap_err();
        assert!(matches!(e, Error::ObjectChanged { .. }), "{e}");
        // The tag matches and the size does not.
        let resized = PlannedObject {
            size: 4,
            ..planned.clone()
        };
        let e = store.get_range(&resized, 0..1).await.unwrap_err();
        assert!(matches!(e, Error::ObjectChanged { .. }), "{e}");
        assert_eq!(store.get_range(&planned, 0..3).await.unwrap(), "abc");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_version_pins_the_read_and_a_tag_guards_it() {
        let mut o = PlannedObject {
            path: "p".into(),
            size: 1,
            e_tag: Some("t".into()),
            version: None,
            last_modified: 0,
        };
        let g = o.options(None);
        assert_eq!((g.if_match.as_deref(), g.version), (Some("t"), None));
        o.version = Some("v1".into());
        let g = o.options(Some(GetRange::Bounded(0..1)));
        assert_eq!((g.if_match, g.version.as_deref()), (None, Some("v1")));
        assert!(g.range.is_some());
        let meta = ObjectMeta {
            location: Path::from("x"),
            last_modified: chrono::DateTime::from_timestamp_micros(7).unwrap(),
            size: 3,
            e_tag: None,
            version: None,
        };
        assert!(PlannedObject::from_meta(&meta).is_err());
        let meta = ObjectMeta {
            version: Some("v".into()),
            ..meta
        };
        assert_eq!(PlannedObject::from_meta(&meta).unwrap().last_modified, 7);
    }

    #[test]
    fn parquet_errors_name_the_object() {
        let (dir, store) = temp();
        let r = store.parquet(&PlannedObject {
            path: "f.parquet".into(),
            size: 1,
            e_tag: Some("t".into()),
            version: None,
            last_modified: 0,
        });
        let e = r.error(ParquetError::General("bad footer".into()));
        assert!(
            matches!(e, Error::Format { ref path, ref reason } if path == "f.parquet" && reason.contains("bad footer"))
        );
        let e = r.error(ParquetError::External(Box::new(Error::InvalidRequest(
            "x".into(),
        ))));
        assert!(matches!(e, Error::InvalidRequest(_)));
        let e = r.error(ParquetError::External("plain".into()));
        assert!(matches!(e, Error::Format { .. }));
        let _ = r.wrap(Error::ObjectChanged {
            path: "f.parquet".into(),
        });
        let e = r.error(ParquetError::General("any".into()));
        assert!(matches!(e, Error::ObjectChanged { .. }));
        std::fs::remove_dir_all(dir).unwrap();
    }
}
