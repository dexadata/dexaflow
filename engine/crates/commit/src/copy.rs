//! Dexaflow's copy of a stream's cursor (ADR 0127 item 8).
//!
//! The sink's stored cursor is the truth. The copy is what Dexaflow shows
//! and what a cursor reset edits; it is written by the commit task after
//! the publish, and every plan task compares it with the sink and repairs
//! it. A copy that is behind, ahead or missing never changes a window.

use std::future::Future;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use dexaflow_engine_core::{Error, SinkHead, StreamRef};

/// Where Dexaflow keeps its copy of a stream's head.
pub trait CursorCopy: Send + Sync {
    /// The copy, or `None` when nothing was copied.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the copy cannot be read.
    fn read(
        &self,
        stream: &StreamRef,
    ) -> impl Future<Output = Result<Option<SinkHead>, Error>> + Send;

    /// Replaces the copy with `head` (`None`: nothing published).
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the copy cannot be written.
    fn write(
        &self,
        stream: &StreamRef,
        head: Option<&SinkHead>,
    ) -> impl Future<Output = Result<(), Error>> + Send;
}

/// A [`CursorCopy`] that keeps nothing, for a stream run outside Dexaflow.
/// Every plan finds it differs from a sink that has published.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoCopy;

impl CursorCopy for NoCopy {
    fn read(
        &self,
        _stream: &StreamRef,
    ) -> impl Future<Output = Result<Option<SinkHead>, Error>> + Send {
        std::future::ready(Ok(None))
    }

    fn write(
        &self,
        _stream: &StreamRef,
        _head: Option<&SinkHead>,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        std::future::ready(Ok(()))
    }
}

/// A [`CursorCopy`] in local files, one per stream under a directory, for
/// the standalone mode and the Local edition. A write replaces the file in
/// one rename, so a reader sees the old copy or the new one.
#[derive(Debug, Clone)]
pub struct FileCursorCopy {
    dir: PathBuf,
}

impl FileCursorCopy {
    /// A copy kept under `dir`, created on the first write.
    #[must_use]
    pub fn new(dir: &Path) -> Self {
        Self {
            dir: dir.to_path_buf(),
        }
    }

    fn path(&self, stream: &StreamRef) -> PathBuf {
        // Names are checked by StreamRef: no separator, no dot segment.
        self.dir
            .join(stream.tenant())
            .join(stream.dag())
            .join(format!("{}.json", stream.stream()))
    }
}

impl CursorCopy for FileCursorCopy {
    fn read(
        &self,
        stream: &StreamRef,
    ) -> impl Future<Output = Result<Option<SinkHead>, Error>> + Send {
        let path = self.path(stream);
        std::future::ready(match std::fs::read(&path) {
            Ok(bytes) => serde_json::from_slice::<Option<SinkHead>>(&bytes)
                .map_err(|e| Error::store(format!("cursor copy {}: {e}", path.display()))),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(Error::store(format!("cursor copy {}: {e}", path.display()))),
        })
    }

    fn write(
        &self,
        stream: &StreamRef,
        head: Option<&SinkHead>,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        let path = self.path(stream);
        std::future::ready(
            write_atomically(&path, head)
                .map_err(|e| Error::store(format!("cursor copy {}: {e}", path.display()))),
        )
    }
}

/// Numbers the temporary files of one process, so two tasks of one process
/// never share one.
static NEXT_TMP: AtomicU64 = AtomicU64::new(0);

fn write_atomically(path: &Path, head: Option<&SinkHead>) -> std::io::Result<()> {
    let dir = path
        .parent()
        .ok_or_else(|| std::io::Error::other("a copy path has a parent"))?;
    std::fs::create_dir_all(dir)?;
    let bytes = serde_json::to_vec(&head).map_err(std::io::Error::other)?;
    let tmp = path.with_extension(format!(
        "json.{}.{}.tmp",
        std::process::id(),
        NEXT_TMP.fetch_add(1, Ordering::Relaxed)
    ));
    {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(&bytes)?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, path)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, reason = "a failed step is the test failing")]
mod tests {
    use super::*;
    use dexaflow_engine_core::CommitId;
    use futures::executor::block_on;

    fn stream() -> StreamRef {
        StreamRef::new("t", "d", "orders").unwrap()
    }

    fn head(cursor: &str) -> SinkHead {
        SinkHead {
            commit_id: CommitId::parse(&"a".repeat(64)).unwrap(),
            cursor: Some(dexaflow_engine_core::Cursor(cursor.into())),
            identity: None,
        }
    }

    #[test]
    fn a_missing_copy_reads_as_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let copy = FileCursorCopy::new(dir.path());
        assert_eq!(block_on(copy.read(&stream())).unwrap(), None);
    }

    #[test]
    fn a_write_is_read_back_and_replaced_whole() {
        let dir = tempfile::tempdir().unwrap();
        let copy = FileCursorCopy::new(dir.path());
        block_on(copy.write(&stream(), Some(&head("7")))).unwrap();
        assert_eq!(block_on(copy.read(&stream())).unwrap(), Some(head("7")));
        block_on(copy.write(&stream(), Some(&head("9")))).unwrap();
        assert_eq!(block_on(copy.read(&stream())).unwrap(), Some(head("9")));
        block_on(copy.write(&stream(), None)).unwrap();
        assert_eq!(block_on(copy.read(&stream())).unwrap(), None);
        // No temporary file is left beside the copy.
        let names: Vec<_> = std::fs::read_dir(dir.path().join("t").join("d"))
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(names, vec![std::ffi::OsString::from("orders.json")]);
    }

    #[test]
    fn a_damaged_copy_is_a_store_error() {
        let dir = tempfile::tempdir().unwrap();
        let copy = FileCursorCopy::new(dir.path());
        let path = copy.path(&stream());
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, b"{not json").unwrap();
        let err = block_on(copy.read(&stream())).unwrap_err();
        assert!(matches!(err, Error::Store(_)), "{err:?}");
    }

    #[test]
    fn a_copy_that_cannot_be_read_or_written_is_a_store_error() {
        let dir = tempfile::tempdir().unwrap();
        // A file where the tenant directory should be.
        std::fs::write(dir.path().join("t"), b"").unwrap();
        let copy = FileCursorCopy::new(dir.path());
        let err = block_on(copy.write(&stream(), Some(&head("1")))).unwrap_err();
        assert!(matches!(err, Error::Store(_)), "{err:?}");
        let err = block_on(copy.read(&stream())).unwrap_err();
        assert!(matches!(err, Error::Store(_)), "{err:?}");
    }

    #[test]
    fn no_copy_keeps_nothing() {
        block_on(NoCopy.write(&stream(), Some(&head("1")))).unwrap();
        assert_eq!(block_on(NoCopy.read(&stream())).unwrap(), None);
    }
}
