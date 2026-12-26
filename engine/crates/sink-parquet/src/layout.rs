//! Where everything lives under a sink root.
//!
//! ```text
//! <root>/data/<generation key>/<task id>/<try>.<epoch>/part-00000.parquet
//! <root>/data/<generation key>/<task id>/<try>.<epoch>/_done.json
//! <root>/_dexaflow/manifests/<commit id>.json
//! <root>/_dexaflow/log/00000000000000000000.json
//! ```
//!
//! Data files never move: the files of a published generation stay where
//! the data task wrote them (ADR 0127, consequences). The log is the
//! pointer to the current state: entry N + 1 is created only if it does not
//! exist, which makes appending to it a compare and set on any store with a
//! create only write.

use dexaflow_engine_core::{Attempt, CommitId, Error, Generation, check_name};
use object_store::path::Path;

pub(crate) const DATA: &str = "data";
pub(crate) const MARKER: &str = "_done.json";
const META: &str = "_dexaflow";

/// The relative locations of one sink root.
#[derive(Debug, Clone)]
pub(crate) struct Layout {
    root: Path,
}

impl Layout {
    pub(crate) fn new(root: Path) -> Self {
        Self { root }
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

    pub(crate) fn manifest_dir() -> String {
        format!("{META}/manifests")
    }

    pub(crate) fn log_dir() -> String {
        format!("{META}/log")
    }

    pub(crate) fn log_entry(seq: u64) -> String {
        format!("{META}/log/{seq:020}.json")
    }

    /// The sequence number of a log entry location, or `None` for anything
    /// else (a store's own temporary file, for one).
    pub(crate) fn log_seq(rel: &str) -> Option<u64> {
        let name = rel.strip_prefix(&format!("{META}/log/"))?;
        let digits = name.strip_suffix(".json")?;
        if digits.len() == 20 && digits.bytes().all(|b| b.is_ascii_digit()) {
            digits.parse().ok()
        } else {
            None
        }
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
    fn log_entries_sort_by_name_and_parse_back() {
        assert_eq!(Layout::log_dir(), "_dexaflow/log");
        assert_eq!(Layout::manifest_dir(), "_dexaflow/manifests");
        assert_eq!(
            Layout::log_entry(42),
            "_dexaflow/log/00000000000000000042.json"
        );
        assert!(Layout::log_entry(9) < Layout::log_entry(10));
        assert_eq!(Layout::log_seq(&Layout::log_entry(42)), Some(42));
        assert_eq!(
            Layout::log_seq(&Layout::log_entry(u64::MAX)),
            Some(u64::MAX)
        );
        for junk in [
            "_dexaflow/log/42.json",
            "_dexaflow/log/00000000000000000042.json#1",
            "_dexaflow/log/0000000000000000004x.json",
            "_dexaflow/manifests/00000000000000000042.json",
            "x/_dexaflow/log/00000000000000000042.json",
        ] {
            assert_eq!(Layout::log_seq(junk), None, "{junk}");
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
        let l = Layout::new(Path::from("bucket_prefix/orders"));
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
        let empty = Layout::new(Path::default());
        assert_eq!(
            empty.abs("x/y").map(|p| p.to_string()).ok().as_deref(),
            Some("x/y")
        );
    }
}
