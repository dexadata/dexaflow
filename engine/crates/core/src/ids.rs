//! The identities the commit protocol is built on (ADR 0127 items 2, 3 and 5).

use std::fmt;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::Error;

/// The stream a task belongs to: one tenant, one DAG, one stream name.
///
/// Every field is a name, never a path. [`StreamRef::new`] refuses anything
/// that could change the meaning of a storage path built from it.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct StreamRef {
    tenant: String,
    dag: String,
    stream: String,
}

impl StreamRef {
    /// Builds a stream reference after checking each part is a plain name.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Invalid`] when a part is empty, longer than 250 bytes,
    /// starts with a dot or holds a character outside `[A-Za-z0-9_.-]`.
    pub fn new(tenant: &str, dag: &str, stream: &str) -> Result<Self, Error> {
        check_name("tenant", tenant)?;
        check_name("dag", dag)?;
        check_name("stream", stream)?;
        Ok(Self {
            tenant: tenant.to_owned(),
            dag: dag.to_owned(),
            stream: stream.to_owned(),
        })
    }

    /// The tenant.
    #[must_use]
    pub fn tenant(&self) -> &str {
        &self.tenant
    }

    /// The DAG id.
    #[must_use]
    pub fn dag(&self) -> &str {
        &self.dag
    }

    /// The stream name inside the DAG.
    #[must_use]
    pub fn stream(&self) -> &str {
        &self.stream
    }
}

/// Checks that `value` is a plain name that is safe as one path segment.
///
/// # Errors
///
/// Returns [`Error::Invalid`] naming `what` when the check fails.
pub fn check_name(what: &str, value: &str) -> Result<(), Error> {
    let valid = !value.is_empty()
        && value.len() <= 250
        && !value.starts_with('.')
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'));
    if valid {
        Ok(())
    } else {
        Err(Error::Invalid(format!(
            "{what} {value:?} is not a plain name ([A-Za-z0-9_.-], not starting with a dot)"
        )))
    }
}

/// One plan of a stream: the DAG run, and the try number and attempt epoch
/// of the plan task attempt that fixed the view (ADR 0127 item 2).
///
/// Clearing the plan task makes a new generation. Clearing only a data task
/// or the commit task keeps it.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Generation {
    /// The DAG run id. Any text; it is hashed, never used as a path.
    pub run_id: String,
    /// The try number of the plan task attempt.
    pub plan_try: u32,
    /// The attempt epoch of the plan task attempt (ADR 0051).
    pub plan_epoch: u64,
}

impl Generation {
    /// A short, path safe key for this generation: 32 hex characters of a
    /// SHA-256 over its fields.
    #[must_use]
    pub fn key(&self) -> String {
        let mut h = Sha256::new();
        put_field(&mut h, self.run_id.as_bytes());
        put_field(&mut h, &self.plan_try.to_be_bytes());
        put_field(&mut h, &self.plan_epoch.to_be_bytes());
        hex(&h.finalize()[..16])
    }
}

/// One attempt of a data task: its task id, try number and attempt epoch.
/// Try and epoch together are unique per pod (ADR 0127 item 3).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Attempt {
    task_id: String,
    try_number: u32,
    epoch: u64,
}

impl Attempt {
    /// Builds an attempt after checking the task id is a plain name.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Invalid`] when the task id fails [`check_name`].
    pub fn new(task_id: &str, try_number: u32, epoch: u64) -> Result<Self, Error> {
        check_name("task id", task_id)?;
        Ok(Self {
            task_id: task_id.to_owned(),
            try_number,
            epoch,
        })
    }

    /// The task id.
    #[must_use]
    pub fn task_id(&self) -> &str {
        &self.task_id
    }

    /// The try number.
    #[must_use]
    pub fn try_number(&self) -> u32 {
        self.try_number
    }

    /// The attempt epoch.
    #[must_use]
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// The path segment of this attempt, `<try>.<epoch>`.
    #[must_use]
    pub fn segment(&self) -> String {
        format!("{}.{}", self.try_number, self.epoch)
    }
}

/// The deterministic id of one commit: a SHA-256 over the tenant, the DAG,
/// the stream and the generation (ADR 0127 item 5).
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct CommitId(String);

impl CommitId {
    /// Computes the commit id of `generation` of `stream`.
    ///
    /// Every field is length prefixed, so no two different inputs hash the
    /// same bytes (`"ab" + "c"` and `"a" + "bc"` differ).
    #[must_use]
    pub fn of(stream: &StreamRef, generation: &Generation) -> Self {
        let mut h = Sha256::new();
        put_field(&mut h, b"dexaflow-commit-v1");
        put_field(&mut h, stream.tenant.as_bytes());
        put_field(&mut h, stream.dag.as_bytes());
        put_field(&mut h, stream.stream.as_bytes());
        put_field(&mut h, generation.run_id.as_bytes());
        put_field(&mut h, &generation.plan_try.to_be_bytes());
        put_field(&mut h, &generation.plan_epoch.to_be_bytes());
        Self(hex(&h.finalize()))
    }

    /// Parses a commit id read back from storage.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Invalid`] unless `s` is 64 lowercase hex characters.
    pub fn parse(s: &str) -> Result<Self, Error> {
        if s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
            Ok(Self(s.to_owned()))
        } else {
            Err(Error::Invalid(format!("{s:?} is not a commit id")))
        }
    }

    /// The id as 64 lowercase hex characters.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for CommitId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

fn put_field(h: &mut Sha256, bytes: &[u8]) {
    h.update((bytes.len() as u64).to_be_bytes());
    h.update(bytes);
}

/// Lowercase hex of `bytes`.
#[must_use]
pub(crate) fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push(char::from(DIGITS[usize::from(b >> 4)]));
        s.push(char::from(DIGITS[usize::from(b & 0x0f)]));
    }
    s
}

#[cfg(test)]
mod tests {
    use super::{Attempt, CommitId, Generation, StreamRef, check_name, hex};

    fn stream() -> StreamRef {
        StreamRef::new("t1", "sales", "orders").unwrap_or_else(|e| unreachable!("{e}"))
    }

    fn generation(run: &str, t: u32, e: u64) -> Generation {
        Generation {
            run_id: run.to_owned(),
            plan_try: t,
            plan_epoch: e,
        }
    }

    #[test]
    fn commit_id_is_deterministic() {
        let g = generation("scheduled__2026-12-26T00:00:00+00:00", 1, 1);
        assert_eq!(CommitId::of(&stream(), &g), CommitId::of(&stream(), &g));
        assert_eq!(CommitId::of(&stream(), &g).as_str().len(), 64);
    }

    #[test]
    fn commit_id_changes_with_every_field() {
        let base = CommitId::of(&stream(), &generation("r", 1, 1));
        let others = [
            CommitId::of(&stream(), &generation("r2", 1, 1)),
            CommitId::of(&stream(), &generation("r", 2, 1)),
            CommitId::of(&stream(), &generation("r", 1, 2)),
            CommitId::of(
                &StreamRef::new("t2", "sales", "orders").unwrap_or_else(|e| unreachable!("{e}")),
                &generation("r", 1, 1),
            ),
            CommitId::of(
                &StreamRef::new("t1", "sales2", "orders").unwrap_or_else(|e| unreachable!("{e}")),
                &generation("r", 1, 1),
            ),
            CommitId::of(
                &StreamRef::new("t1", "sales", "orders2").unwrap_or_else(|e| unreachable!("{e}")),
                &generation("r", 1, 1),
            ),
        ];
        for o in others {
            assert_ne!(base, o);
        }
    }

    #[test]
    fn commit_id_fields_do_not_run_together() {
        let a = StreamRef::new("ab", "c", "s").unwrap_or_else(|e| unreachable!("{e}"));
        let b = StreamRef::new("a", "bc", "s").unwrap_or_else(|e| unreachable!("{e}"));
        let g = generation("r", 1, 1);
        assert_ne!(CommitId::of(&a, &g), CommitId::of(&b, &g));
    }

    #[test]
    fn commit_id_parse_round_trips_and_refuses_junk() {
        let id = CommitId::of(&stream(), &generation("r", 1, 1));
        assert_eq!(CommitId::parse(id.as_str()).ok(), Some(id.clone()));
        assert_eq!(id.to_string(), id.as_str());
        assert!(CommitId::parse("abc").is_err());
        assert!(CommitId::parse(&id.as_str().to_uppercase()).is_err());
        let mut bad = id.as_str().to_owned();
        bad.replace_range(0..1, "g");
        assert!(CommitId::parse(&bad).is_err());
    }

    #[test]
    fn generation_key_is_short_stable_and_distinct() {
        let g = generation("r", 1, 1);
        assert_eq!(g.key().len(), 32);
        assert_eq!(g.key(), generation("r", 1, 1).key());
        assert_ne!(g.key(), generation("r", 1, 2).key());
        assert_ne!(g.key(), generation("r", 2, 1).key());
        assert_ne!(g.key(), generation("s", 1, 1).key());
    }

    #[test]
    fn names_are_plain() {
        for ok in ["a", "orders_v2", "x.y-z", &"a".repeat(250)] {
            assert!(check_name("n", ok).is_ok(), "{ok}");
        }
        for bad in [
            "",
            ".",
            "..",
            ".hidden",
            "a/b",
            "a b",
            "a%2Fb",
            "é",
            &"a".repeat(251),
        ] {
            assert!(check_name("n", bad).is_err(), "{bad}");
        }
        assert!(StreamRef::new("t", "d", "a/b").is_err());
        assert!(StreamRef::new("t/x", "d", "s").is_err());
        assert!(StreamRef::new("t", "../d", "s").is_err());
        assert!(Attempt::new("../x", 1, 1).is_err());
    }

    #[test]
    fn stream_ref_keeps_its_parts() {
        let s = StreamRef::new("acme", "sales", "orders").unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(
            (s.tenant(), s.dag(), s.stream()),
            ("acme", "sales", "orders")
        );
    }

    #[test]
    fn attempt_segment_names_try_and_epoch() {
        let a = Attempt::new("load_orders", 3, 7).unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(a.segment(), "3.7");
        assert_eq!(
            (a.task_id(), a.try_number(), a.epoch()),
            ("load_orders", 3, 7)
        );
    }

    #[test]
    fn hex_encodes_every_nibble() {
        assert_eq!(hex(&[0x00, 0x0f, 0xa5, 0xff]), "000fa5ff");
    }
}
