//! The stream head of a log capture stream on object storage
//! ([`StreamHeadStore`]): one small object per version, created only if
//! absent, under the stream's `_dexaflow/stream_head/` prefix.
//!
//! Version N + 1 is created only if it does not exist, which is the
//! compare and set. Old versions are deleted once [`KEEP`] newer ones
//! exist, so a writer that held a version long enough to see it deleted
//! could create its successor again; every write therefore checks, after
//! it, that no newer version exists, and takes itself back if one does.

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

    /// A writer that slept past the deletion of the version it read cannot
    /// create that version's successor again.
    #[tokio::test]
    async fn a_version_held_past_its_deletion_does_not_advance() -> Result<(), Error> {
        let (mem, s) = store();
        let held = s.replace(None, &at("0")).await?;
        let mut v = held.clone();
        for i in 1..=(KEEP + 4) {
            v = s.replace(Some(&v), &at(&i.to_string())).await?;
        }
        let late = s.replace(Some(&held), &at("999")).await;
        assert!(matches!(late, Err(Error::Conflict)), "{late:?}");
        let (head, version) = s.read().await?.ok_or(Error::Conflict)?;
        assert_eq!(head.position, (KEEP + 4).to_string());
        assert_eq!(version, v);
        // Old versions are gone; the newest KEEP stay.
        let left = mem.list_with_delimiter(Some(&Path::from(
            "lake/orders_stream/_dexaflow/stream_head",
        )));
        let count = left.await.map_err(Error::store)?.objects.len();
        assert!(count <= KEEP as usize + 1, "{count} objects left");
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
