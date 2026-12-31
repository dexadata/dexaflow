//! Where everything lives under a sink root.
//!
//! ```text
//! <root>/data/<generation key>/<task id>/<try>.<epoch>/part-00000.parquet
//! <root>/data/<generation key>/<task id>/<try>.<epoch>/_done.json
//! <root>/_dexaflow/manifests/<commit id>.json
//! <root>/_dexaflow/probe/<generation key>.<tag>   gone once a plan checked
//! <root>/metadata/v<N>.metadata.json
//! <root>/metadata/<commit id>-m0.avro           added files of a commit
//! <root>/metadata/<commit id>-v<N>-d0.avro      files a replace removed
//! <root>/metadata/<commit id>-v<N>-merged.avro  carried files, merged
//! <root>/metadata/snap-<commit id>-v<N>.avro    manifest list
//! <root>/metadata/version-hint.text
//! ```
//!
//! Data files never move: the files of a published generation stay where
//! the data task wrote them (ADR 0127, consequences). `metadata/` is an
//! Iceberg table: metadata version N + 1 is created only if it does not
//! exist, which makes it a compare and set on any store with a create only
//! write, and the one write that changes what a reader sees. Every Avro
//! file is named after the commit and the version it was built on, so a
//! retry of the same step finds and reuses it. `_dexaflow/` is the
//! engine's own record, which table readers never open.

use dexaflow_engine_core::{Attempt, CommitId, Error, Generation, check_name};
use object_store::path::Path;

pub(crate) const DATA: &str = "data";
pub(crate) const MARKER: &str = "_done.json";
const META: &str = "_dexaflow";
pub(crate) const METADATA: &str = "metadata";

/// The relative locations of one sink root, and the URI readers know the
/// root by.
#[derive(Debug, Clone)]
pub(crate) struct Layout {
    root: Path,
    location: String,
}

impl Layout {
    pub(crate) fn new(root: Path, location: &str) -> Self {
        Self {
            root,
            location: location.trim_end_matches('/').to_owned(),
        }
    }

    /// The URI of the root, as table readers open it.
    pub(crate) fn location(&self) -> &str {
        &self.location
    }

    /// The URI of the store's own root, which `location` names the table
    /// root under (`s3://bucket/` for a table at `s3://bucket/a/b`), ending
    /// in `/`; `None` when the location does not end with the root.
    pub(crate) fn store_url(&self) -> Option<String> {
        let root = self.root.as_ref();
        if root.is_empty() {
            return Some(format!("{}/", self.location));
        }
        self.location
            .strip_suffix(root)
            .filter(|base| base.ends_with('/'))
            .map(str::to_owned)
    }

    /// The URI of `rel`.
    pub(crate) fn uri(&self, rel: &str) -> String {
        format!("{}/{rel}", self.location)
    }

    /// The location relative to the root of `uri`, a URI under it.
    pub(crate) fn rel_of_uri(&self, uri: &str) -> Result<String, Error> {
        uri.strip_prefix(&self.location)
            .and_then(|r| r.strip_prefix('/'))
            .filter(|r| !r.is_empty())
            .map(str::to_owned)
            .ok_or_else(|| {
                Error::Invalid(format!("{uri} is outside the table at {}", self.location))
            })
    }

    /// The absolute path of `rel`, a location relative to the root.
    pub(crate) fn abs(&self, rel: &str) -> Result<Path, Error> {
        let rel = Path::parse(rel).map_err(|e| Error::Invalid(format!("location {rel:?}: {e}")))?;
        Ok(self.root.parts().chain(rel.parts()).collect())
    }

    /// The location of `abs` relative to the root, or `None` outside it.
    pub(crate) fn rel(&self, abs: &Path) -> Option<String> {
        abs.prefix_match(&self.root).map(|parts| {
            parts
                .map(|p| p.as_ref().to_owned())
                .collect::<Vec<_>>()
                .join("/")
        })
    }

    pub(crate) fn generation_dir(generation: &Generation) -> String {
        format!("{DATA}/{}", generation.key())
    }

    pub(crate) fn attempt_dir(generation: &Generation, attempt: &Attempt) -> String {
        format!(
            "{}/{}/{}",
            Self::generation_dir(generation),
            attempt.task_id(),
            attempt.segment()
        )
    }

    pub(crate) fn part(attempt_dir: &str, index: usize) -> String {
        format!("{attempt_dir}/part-{index:05}.parquet")
    }

    /// Whether `rel` is exactly a part file of `attempt_dir`, as
    /// [`Layout::part`] names them.
    pub(crate) fn is_part_of(attempt_dir: &str, rel: &str) -> bool {
        rel.strip_prefix(attempt_dir)
            .and_then(|r| r.strip_prefix("/part-"))
            .and_then(|r| r.strip_suffix(".parquet"))
            .is_some_and(|n| n.len() >= 5 && n.bytes().all(|b| b.is_ascii_digit()))
    }

    pub(crate) fn marker(attempt_dir: &str) -> String {
        format!("{attempt_dir}/{MARKER}")
    }

    pub(crate) fn manifest(id: &CommitId) -> String {
        format!("{META}/manifests/{id}.json")
    }

    /// The record of the last retention sweep. Only its modification time
    /// is read.
    pub(crate) fn sweep_record() -> String {
        format!("{META}/sweep")
    }

    pub(crate) fn manifest_dir() -> String {
        format!("{META}/manifests")
    }

    /// The object a plan writes twice to check the store refuses the
    /// second create, named after its generation and a tag of its own.
    pub(crate) fn probe(generation: &Generation, tag: u128) -> String {
        format!("{}/{}.{tag:x}", Self::probe_dir(), generation.key())
    }

    /// Where the probes live, swept like staging: a plan that dies between
    /// the two creates and the delete leaves its probe there.
    pub(crate) fn probe_dir() -> String {
        format!("{META}/probe")
    }

    pub(crate) fn metadata_file(version: u64) -> String {
        format!("{METADATA}/v{version}.metadata.json")
    }

    pub(crate) fn version_hint() -> String {
        format!("{METADATA}/version-hint.text")
    }

    /// The version of a metadata file location, or `None` for anything
    /// else under `metadata/`.
    pub(crate) fn metadata_version(rel: &str) -> Option<u64> {
        let digits = rel
            .strip_prefix(&format!("{METADATA}/v"))?
            .strip_suffix(".metadata.json")?;
        if !digits.is_empty()
            && digits.bytes().all(|b| b.is_ascii_digit())
            && !digits.starts_with('0')
        {
            digits.parse().ok()
        } else {
            None
        }
    }

    pub(crate) fn added_manifest(id: &CommitId) -> String {
        format!("{METADATA}/{id}-m0.avro")
    }

    pub(crate) fn deleted_manifest(id: &CommitId, on: u64) -> String {
        format!("{METADATA}/{id}-v{on}-d0.avro")
    }

    pub(crate) fn merged_manifest(id: &CommitId, on: u64) -> String {
        format!("{METADATA}/{id}-v{on}-merged.avro")
    }

    pub(crate) fn manifest_list(id: &CommitId, on: u64) -> String {
        format!("{METADATA}/snap-{id}-v{on}.avro")
    }

    /// Splits a marker location into (generation key, task id, try.epoch).
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] unless `rel` has the exact shape a data task
    /// writes.
    pub(crate) fn parse_marker(rel: &str) -> Result<(&str, &str, &str), Error> {
        let bad = || Error::Invalid(format!("{rel:?} is not a done marker of this sink"));
        let parts: Vec<&str> = rel.split('/').collect();
        let [data, generation, task, segment, marker] = parts[..] else {
            return Err(bad());
        };
        if data != DATA || marker != MARKER {
            return Err(bad());
        }
        if generation.len() != 32
            || !generation
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        {
            return Err(bad());
        }
        check_name("task id", task).map_err(|_| bad())?;
        let Some((t, e)) = segment.split_once('.') else {
            return Err(bad());
        };
        if t.parse::<u32>().is_err() || e.parse::<u64>().is_err() {
            return Err(bad());
        }
        Ok((generation, task, segment))
    }
}

#[cfg(test)]
mod tests {
    use dexaflow_engine_core::{Attempt, Generation};
    use object_store::path::Path;

    use super::Layout;

    fn generation() -> Generation {
        Generation {
            run_id: "manual__2026-12-26T00:00:00+00:00".into(),
            plan_try: 1,
            plan_epoch: 3,
        }
    }

    #[test]
    fn the_store_url_is_the_location_without_the_root() {
        let l = Layout::new(Path::from("wh/sales/orders"), "s3://lake/wh/sales/orders/");
        assert_eq!(l.store_url().as_deref(), Some("s3://lake/"));
        let bare = Layout::new(Path::from(""), "s3://lake");
        assert_eq!(bare.store_url().as_deref(), Some("s3://lake/"));
        // A location that does not end with the root names no store root.
        let odd = Layout::new(Path::from("other"), "s3://lake/wh");
        assert_eq!(odd.store_url(), None);
        let partial = Layout::new(Path::from("orders"), "s3://lake/wh/sales_orders");
        assert_eq!(partial.store_url(), None);
    }

    #[test]
    fn attempt_files_live_under_generation_task_and_try_epoch() {
        let a = Attempt::new("read_orders", 2, 9).unwrap_or_else(|e| unreachable!("{e}"));
        let dir = Layout::attempt_dir(&generation(), &a);
        assert_eq!(dir, format!("data/{}/read_orders/2.9", generation().key()));
        assert_eq!(Layout::part(&dir, 7), format!("{dir}/part-00007.parquet"));
        assert_eq!(Layout::marker(&dir), format!("{dir}/_done.json"));
    }

    #[test]
    fn part_files_are_recognized_exactly() {
        let dir = "data/k/t/1.1";
        assert!(Layout::is_part_of(dir, &Layout::part(dir, 0)));
        assert!(Layout::is_part_of(dir, &Layout::part(dir, 123_456)));
        for bad in [
            "data/k/t/1.1/part-0000.parquet",
            "data/k/t/1.1/part-0000x.parquet",
            "data/k/t/1.1/part-00000.parquet/x",
            "data/k/t/1.1/part-00000/../../../u/1.1/part-00000.parquet",
            "data/k/t/1.1/_done.json",
            "data/k/t/2.1/part-00000.parquet",
            "data/k/t/1.10/part-00000.parquet",
            "data/k/t/1.1part-00000.parquet",
        ] {
            assert!(!Layout::is_part_of(dir, bad), "{bad}");
        }
    }

    #[test]
    fn metadata_files_parse_back_and_nothing_else_does() {
        assert_eq!(Layout::manifest_dir(), "_dexaflow/manifests");
        assert_eq!(Layout::metadata_file(42), "metadata/v42.metadata.json");
        assert_eq!(Layout::version_hint(), "metadata/version-hint.text");
        for v in [1, 9, 10, u64::MAX] {
            assert_eq!(Layout::metadata_version(&Layout::metadata_file(v)), Some(v));
        }
        for junk in [
            "metadata/v.metadata.json",
            "metadata/v01.metadata.json",
            "metadata/v0.metadata.json",
            "metadata/v1x.metadata.json",
            "metadata/v1.metadata.json#1",
            "metadata/version-hint.text",
            "metadata/snap-x-v1.avro",
            "x/metadata/v1.metadata.json",
            "metadata/v99999999999999999999.metadata.json",
        ] {
            assert_eq!(Layout::metadata_version(junk), None, "{junk}");
        }
    }

    #[test]
    fn avro_files_are_named_by_commit_and_base_version() {
        let s = dexaflow_engine_core::StreamRef::new("t", "d", "s")
            .unwrap_or_else(|e| unreachable!("{e}"));
        let id = dexaflow_engine_core::CommitId::of(&s, &generation());
        assert_eq!(
            Layout::added_manifest(&id),
            format!("metadata/{id}-m0.avro")
        );
        assert_eq!(
            Layout::deleted_manifest(&id, 3),
            format!("metadata/{id}-v3-d0.avro")
        );
        assert_eq!(
            Layout::merged_manifest(&id, 3),
            format!("metadata/{id}-v3-merged.avro")
        );
        assert_eq!(
            Layout::manifest_list(&id, 0),
            format!("metadata/snap-{id}-v0.avro")
        );
    }

    #[test]
    fn uris_map_to_relative_locations_under_the_table_only() {
        let l = Layout::new(Path::from("p/orders"), "s3://bucket/p/orders/");
        assert_eq!(l.location(), "s3://bucket/p/orders");
        assert_eq!(
            l.uri("data/x.parquet"),
            "s3://bucket/p/orders/data/x.parquet"
        );
        assert_eq!(
            l.rel_of_uri("s3://bucket/p/orders/data/x.parquet")
                .ok()
                .as_deref(),
            Some("data/x.parquet")
        );
        for bad in [
            "s3://bucket/p/ordersX/data",
            "s3://bucket/p/orders",
            "s3://bucket/p/orders/",
            "gs://bucket/p/orders/a",
        ] {
            assert!(l.rel_of_uri(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn marker_locations_are_parsed_strictly() {
        let a = Attempt::new("t", 1, 2).unwrap_or_else(|e| unreachable!("{e}"));
        let m = Layout::marker(&Layout::attempt_dir(&generation(), &a));
        let key = generation().key();
        assert_eq!(
            Layout::parse_marker(&m).ok(),
            Some((key.as_str(), "t", "1.2"))
        );
        for bad in [
            "data/x/t/1.2/_done.json".to_owned(),
            format!("data/{key}/t/1.2/part-00000.parquet"),
            format!("data/{key}/t/1/_done.json"),
            format!("data/{key}/t/a.2/_done.json"),
            format!("data/{key}/t/1.b/_done.json"),
            format!("data/{key}/../1.2/_done.json"),
            format!("other/{key}/t/1.2/_done.json"),
            format!("data/{key}/t/x/1.2/_done.json"),
            format!("/data/{key}/t/1.2/_done.json"),
            format!("data/{}/t/1.2/_done.json", key.to_uppercase()),
        ] {
            assert!(Layout::parse_marker(&bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn abs_and_rel_round_trip_under_a_root() {
        let l = Layout::new(Path::from("bucket_prefix/orders"), "/x");
        let abs = l
            .abs("data/k/t/1.1/part-00000.parquet")
            .unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(
            abs.as_ref(),
            "bucket_prefix/orders/data/k/t/1.1/part-00000.parquet"
        );
        assert_eq!(
            l.rel(&abs).as_deref(),
            Some("data/k/t/1.1/part-00000.parquet")
        );
        assert_eq!(l.rel(&Path::from("elsewhere/data")), None);
        assert!(l.abs("a//b").is_err());
        let empty = Layout::new(Path::default(), "/x");
        assert_eq!(
            empty.abs("x/y").map(|p| p.to_string()).ok().as_deref(),
            Some("x/y")
        );
    }
}
