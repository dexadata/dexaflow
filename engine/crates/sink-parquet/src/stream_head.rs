//! The stream head of a log capture stream on object storage
//! ([`StreamHeadStore`]): one small object per version, created only if
//! absent, under the stream's `_dexaflow/stream_head/` prefix.
//!
//! Version N + 1 is created only if it does not exist, which is the
//! compare and set. Old versions are deleted once [`KEEP`] newer ones
//! exist, so a writer that held a version long enough to see it deleted
//! could create its successor again. Every write therefore lists the
//! versions after it: a newer version means [`Error::Conflict`], and the
//! writer removes its own object. Readers always take the highest version,
//! so that stale object is never read as the head, not even between its
//! creation and its removal.
//!
//! The check errs on one side only. A second writer that reads version
//! N + 1 and creates N + 2 before the writer of N + 1 has listed makes
//! that first writer answer [`Error::Conflict`] and remove its object,
//! although its head was the one the other built on. A write is never
//! reported stored when it is not, and N + 2 stays the head. The attempt
//! that lost had published its tables already; it does not tell the
//! source, and the attempt that goes on does, from the head it reads.
//!
//! This relies on a listing that shows every object written before it
//! (list after write consistency), which Google Cloud Storage and Amazon
//! S3 give. An S3 compatible store must give it too, as it must honor the
//! create only write.

use std::sync::Arc;

use dexaflow_engine_core::{Error, HeadVersion, StreamHead, StreamHeadStore};
use futures::TryStreamExt;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions};

/// How many versions stay behind the newest.
pub(crate) const KEEP: u64 = 8;

/// A [`StreamHeadStore`] kept as create only objects.
pub struct ObjectStreamHead {
    store: Arc<dyn ObjectStore>,
    dir: Path,
}

impl ObjectStreamHead {
    /// The stream head under `root`, the prefix the stream writes its
    /// tables to.
    #[must_use]
    pub fn new(store: Arc<dyn ObjectStore>, root: &Path) -> Self {
        Self {
            store,
            dir: root.clone().join("_dexaflow").join("stream_head"),
        }
    }

    fn object(&self, version: u64) -> Path {
        self.dir.clone().join(format!("{version:020}.json"))
    }

    /// The versions present, in no order. An object of another name here
    /// is not a version.
    async fn versions(&self) -> Result<Vec<u64>, Error> {
        self.store
            .list(Some(&self.dir))
            .map_err(Error::store)
            .try_filter_map(|meta| {
                let v = meta
                    .location
                    .filename()
                    .and_then(|n| n.strip_suffix(".json"))
                    .filter(|n| n.len() == 20)
                    .and_then(|n| n.parse::<u64>().ok());
                async move { Ok(v) }
            })
            .try_collect()
            .await
    }

    /// Deletes what is more than [`KEEP`] behind `newest`. Best effort: a
    /// version left behind is deleted by a later write.
    async fn prune(&self, newest: u64, present: &[u64]) {
        for v in present {
            if v.saturating_add(KEEP) < newest {
                let _ = self.store.delete(&self.object(*v)).await;
            }
        }
    }
}

fn parse(version: &HeadVersion) -> Result<u64, Error> {
    version
        .0
        .parse()
        .map_err(|_| Error::Invalid(format!("{} is not a stream head version", version.0)))
}

impl StreamHeadStore for ObjectStreamHead {
    async fn read(&self) -> Result<Option<(StreamHead, HeadVersion)>, Error> {
        let Some(newest) = self.versions().await?.into_iter().max() else {
            return Ok(None);
        };
        let bytes = self
            .store
            .get(&self.object(newest))
            .await
            .map_err(Error::store)?
            .bytes()
            .await
            .map_err(Error::store)?;
        let text = std::str::from_utf8(&bytes)
            .map_err(|e| Error::Invalid(format!("stream head {newest}: {e}")))?;
        Ok(Some((
            StreamHead::decode(text)?,
            HeadVersion(newest.to_string()),
        )))
    }

    async fn replace(
        &self,
        found: Option<&HeadVersion>,
        next: &StreamHead,
    ) -> Result<HeadVersion, Error> {
        let version = match found {
            Some(v) => parse(v)?
                .checked_add(1)
                .ok_or_else(|| Error::Invalid("the stream head version overflows".to_owned()))?,
            None => 1,
        };
        let object = self.object(version);
        let created = self
            .store
            .put_opts(
                &object,
                next.encode()?.into(),
                PutOptions::from(PutMode::Create),
            )
            .await;
        match created {
            Ok(_) => {}
            Err(object_store::Error::AlreadyExists { .. }) => return Err(Error::Conflict),
            Err(e) => return Err(Error::store(e)),
        }
        // A newer version means the one this write followed was deleted
        // while its writer slept: the write is taken back.
        let present = self.versions().await?;
        if present.iter().any(|v| *v > version) {
            let _ = self.store.delete(&object).await;
            return Err(Error::Conflict);
        }
        self.prune(version, &present).await;
        Ok(HeadVersion(version.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use dexaflow_engine_core::{Error, HeadVersion, StreamHead, StreamHeadStore};
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{ObjectStore, ObjectStoreExt};

    use super::{KEEP, ObjectStreamHead};

    fn store() -> (Arc<InMemory>, ObjectStreamHead) {
        let mem = Arc::new(InMemory::new());
        let head = ObjectStreamHead::new(
            Arc::clone(&mem) as Arc<dyn ObjectStore>,
            &Path::from("lake/orders_stream"),
        );
        (mem, head)
    }

    fn at(position: &str) -> StreamHead {
        StreamHead::first(1, position)
    }

    #[tokio::test]
    async fn the_first_write_then_a_read_gives_the_head_back() -> Result<(), Error> {
        let (_, s) = store();
        assert_eq!(s.read().await?, None);
        let v1 = s.replace(None, &at("10")).await?;
        assert_eq!(s.read().await?, Some((at("10"), v1.clone())));
        let v2 = s.replace(Some(&v1), &at("20")).await?;
        assert_ne!(v1, v2);
        assert_eq!(s.read().await?, Some((at("20"), v2)));
        Ok(())
    }

    #[tokio::test]
    async fn of_two_attempts_from_one_head_only_one_advances() -> Result<(), Error> {
        let (_, s) = store();
        let v1 = s.replace(None, &at("10")).await?;
        let won = s.replace(Some(&v1), &at("20")).await?;
        let lost = s.replace(Some(&v1), &at("30")).await;
        assert!(matches!(lost, Err(Error::Conflict)), "{lost:?}");
        assert_eq!(s.read().await?, Some((at("20"), won)));
        // A second first write is refused too.
        let again = s.replace(None, &at("5")).await;
        assert!(matches!(again, Err(Error::Conflict)), "{again:?}");
        Ok(())
    }

    /// Writer A holds version 3; newer versions are written until 4 is
    /// deleted. A can create 4 again, must get a conflict, and a reader
    /// sees the newest version before and after.
    #[tokio::test]
    async fn a_version_held_past_its_deletion_does_not_advance() -> Result<(), Error> {
        let (mem, s) = store();
        let mut v = s.replace(None, &at("1")).await?;
        for i in 2..=3 {
            v = s.replace(Some(&v), &at(&i.to_string())).await?;
        }
        let held = v.clone();
        let newest = 4 + KEEP + 1;
        for i in 4..=newest {
            v = s.replace(Some(&v), &at(&i.to_string())).await?;
        }
        let dir = Path::from("lake/orders_stream/_dexaflow/stream_head");
        let four = dir.clone().join(format!("{:020}.json", 4));
        assert!(mem.head(&four).await.is_err(), "version 4 is deleted");

        let late = s.replace(Some(&held), &at("999")).await;
        assert!(matches!(late, Err(Error::Conflict)), "{late:?}");
        assert!(
            mem.head(&four).await.is_err(),
            "the late write is taken back"
        );
        let (stored, version) = s.read().await?.ok_or(Error::Conflict)?;
        assert_eq!(stored.position, newest.to_string());
        assert_eq!(version, v);
        // Exactly the newest and the KEEP before it are left.
        let left = mem.list_with_delimiter(Some(&dir)).await;
        let mut names: Vec<String> = left
            .map_err(Error::store)?
            .objects
            .iter()
            .filter_map(|o| o.location.filename().map(str::to_owned))
            .collect();
        names.sort();
        let want: Vec<String> = (newest - KEEP..=newest)
            .map(|v| format!("{v:020}.json"))
            .collect();
        assert_eq!(names, want);
        Ok(())
    }

    #[tokio::test]
    async fn what_is_not_a_stream_head_is_an_error_not_an_empty_store() -> Result<(), Error> {
        let (mem, s) = store();
        mem.put(
            &Path::from("lake/orders_stream/_dexaflow/stream_head/00000000000000000001.json"),
            "{}".into(),
        )
        .await
        .map_err(Error::store)?;
        let got = s.read().await;
        assert!(matches!(got, Err(Error::Invalid(_))), "{got:?}");
        let got = s
            .replace(Some(&HeadVersion("not a version".into())), &at("1"))
            .await;
        assert!(matches!(got, Err(Error::Invalid(_))), "{got:?}");
        Ok(())
    }
}
