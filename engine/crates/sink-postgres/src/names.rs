//! The tables the sink writes beside its target. Postgres cuts an
//! identifier at 63 bytes, so every derived name is bounded: it keeps the
//! start of the target's name for people and a hash of the full name for
//! uniqueness.

use std::fmt::Write as _;

use dexaflow_engine_core::{Attempt, Error, Generation};
use dexaflow_source_postgres::TableRef;
use sha2::{Digest, Sha256};

/// The longest identifier Postgres keeps whole.
pub(crate) const MAX_IDENT: usize = 63;

/// How many characters of the target's name the head, log and marker
/// table names keep.
const KEPT: usize = 30;

/// The tables of one target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tables {
    /// The table readers see.
    pub target: TableRef,
    /// The one row head: last commit id, cursor and stream identity.
    pub head: TableRef,
    /// Every published commit.
    pub log: TableRef,
    /// The done marker of every data task attempt, and the stage it wrote.
    pub marker: TableRef,
    /// The schema the stage tables live in: the target's unless set.
    pub stage_schema: String,
    /// The hash of the target's full name every derived name carries.
    hash: String,
}

impl Tables {
    /// The tables of `target`.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] for an empty name, a name longer than Postgres
    /// keeps, or one holding a NUL byte.
    pub fn of(target: TableRef) -> Result<Self, Error> {
        for part in [&target.schema, &target.name] {
            check_ident(part)?;
        }
        let hash = short_hash(&format!("{}\0{}", target.schema, target.name), 8);
        let kept: String = target
            .name
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || *c == '_')
            .take(KEPT)
            .collect::<String>()
            .to_ascii_lowercase();
        let named = |suffix: &str| {
            TableRef::new(
                target.schema.clone(),
                format!("_dexaflow_{kept}_{hash}_{suffix}"),
            )
        };
        Ok(Self {
            head: named("head"),
            log: named("log"),
            marker: named("marker"),
            stage_schema: target.schema.clone(),
            hash,
            target,
        })
    }

    /// The same tables with the stages in `schema`, which must exist.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] for a name Postgres would not keep as written.
    pub fn with_stage_schema(mut self, schema: &str) -> Result<Self, Error> {
        check_ident(schema)?;
        schema.clone_into(&mut self.stage_schema);
        Ok(self)
    }

    /// The stage table a marker names.
    #[must_use]
    pub fn stage_named(&self, name: &str) -> TableRef {
        TableRef::new(self.stage_schema.clone(), name)
    }

    /// Whether `name` is a stage table of this target, as [`Self::stage`]
    /// names them: anything else in the stage schema is never dropped or
    /// published.
    #[must_use]
    pub fn is_stage(&self, name: &str) -> bool {
        name.starts_with(&format!("_dexaflow_{}_s_", self.hash))
    }

    /// The advisory lock key of `generation` of this target: a commit holds
    /// it shared while it runs, and maintenance drops a generation's stages
    /// only when it can take it alone.
    #[must_use]
    pub fn lock_key(&self, generation: &Generation) -> i64 {
        self.lock_key_of(&generation.key())
    }

    /// [`Tables::lock_key`] of a generation key as the marker table keeps it.
    #[must_use]
    pub fn lock_key_of(&self, generation: &str) -> i64 {
        let digest = Sha256::digest(format!("{}\0{generation}", self.hash).as_bytes());
        let mut bytes = [0_u8; 8];
        bytes.copy_from_slice(&digest[..8]);
        i64::from_be_bytes(bytes)
    }

    /// The stage table of one data task attempt.
    #[must_use]
    pub fn stage(&self, generation: &Generation, attempt: &Attempt) -> TableRef {
        let key = short_hash(
            &format!(
                "{}\0{}\0{}\0{}",
                generation.key(),
                attempt.task_id(),
                attempt.try_number(),
                attempt.epoch()
            ),
            16,
        );
        self.stage_named(&format!("_dexaflow_{}_s_{key}", self.hash))
    }

    /// The name of the unique index a merge target gets on its key.
    #[must_use]
    pub fn key_index(&self) -> String {
        format!("_dexaflow_{}_key", self.hash)
    }

    /// A marker location: the sink's prefix, the marker table and the
    /// attempt's stage.
    #[must_use]
    pub fn location(&self, stage: &TableRef) -> String {
        format!(
            "postgres:{}.{}/{}",
            self.marker.schema, self.marker.name, stage.name
        )
    }
}

/// Refuses what Postgres would not keep as written.
///
/// # Errors
///
/// [`Error::Invalid`] for an empty name, one longer than 63 bytes, or one
/// with a NUL byte.
pub(crate) fn check_ident(name: &str) -> Result<(), Error> {
    if name.is_empty() || name.len() > MAX_IDENT || name.contains('\0') {
        return Err(Error::Invalid(format!(
            "{name:?} is not a Postgres identifier the sink can use: 1 to {MAX_IDENT} bytes, no NUL"
        )));
    }
    Ok(())
}

/// The first `n` hex digits of the SHA-256 of `text`.
pub(crate) fn short_hash(text: &str, n: usize) -> String {
    let digest = Sha256::digest(text.as_bytes());
    let mut s = digest.iter().fold(String::with_capacity(64), |mut s, b| {
        let _ = write!(s, "{b:02x}");
        s
    });
    s.truncate(n);
    s
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, reason = "tests")]

    use super::*;

    fn generation(run: &str) -> Generation {
        Generation {
            run_id: run.into(),
            plan_try: 1,
            plan_epoch: 1,
        }
    }

    #[test]
    fn stages_go_to_the_stage_schema_and_locks_are_per_generation() {
        let t = Tables::of(TableRef::new("s", "orders"))
            .unwrap()
            .with_stage_schema("scratch")
            .unwrap();
        let attempt = Attempt::new("orders.data", 1, 1).unwrap();
        assert_eq!(t.stage(&generation("r"), &attempt).schema, "scratch");
        assert_eq!(t.head.schema, "s");
        assert_eq!(t.marker.schema, "s");
        assert_ne!(t.lock_key(&generation("r")), t.lock_key(&generation("q")));
        let other = Tables::of(TableRef::new("s", "items")).unwrap();
        assert_ne!(
            t.lock_key(&generation("r")),
            other.lock_key(&generation("r"))
        );
        assert_eq!(t.lock_key(&generation("r")), t.lock_key(&generation("r")));
        assert!(
            Tables::of(TableRef::new("s", "t"))
                .unwrap()
                .with_stage_schema("")
                .is_err()
        );
    }

    #[test]
    fn a_name_keeps_its_underscores_and_the_key_index_is_the_targets() {
        let t = Tables::of(TableRef::new("s", "Order_Items")).unwrap();
        assert!(
            t.head.name.starts_with("_dexaflow_order_items_"),
            "{}",
            t.head.name
        );
        let other = Tables::of(TableRef::new("s", "orders")).unwrap();
        assert_ne!(t.key_index(), other.key_index());
        assert!(t.key_index().starts_with("_dexaflow_"), "{}", t.key_index());
        assert!(t.key_index().ends_with("_key"), "{}", t.key_index());
        assert_eq!(
            t.key_index(),
            Tables::of(TableRef::new("s", "Order_Items"))
                .unwrap()
                .key_index()
        );
    }

    #[test]
    fn every_derived_name_fits_an_identifier() {
        let long = "x".repeat(MAX_IDENT);
        let t = Tables::of(TableRef::new("s", long.clone())).unwrap();
        let attempt = Attempt::new("orders.data", 3, 9).unwrap();
        for name in [
            &t.head.name,
            &t.log.name,
            &t.marker.name,
            &t.stage(&generation("r"), &attempt).name,
            &t.key_index(),
        ] {
            assert!(name.len() <= MAX_IDENT, "{name}");
        }
        assert!(
            t.head
                .name
                .starts_with("_dexaflow_xxxxxxxxxxxxxxxxxxxxxxxxxxxxxx_")
        );
    }

    #[test]
    fn names_differ_by_target_and_by_attempt() {
        let a = Tables::of(TableRef::new("s", "Orders")).unwrap();
        let b = Tables::of(TableRef::new("s", "orders")).unwrap();
        let c = Tables::of(TableRef::new("t", "Orders")).unwrap();
        assert_ne!(a.head, b.head);
        assert_ne!(a.head.name, c.head.name);
        let one = Attempt::new("orders.data", 1, 1).unwrap();
        let two = Attempt::new("orders.data", 2, 1).unwrap();
        let g = generation("r");
        assert_ne!(a.stage(&g, &one), a.stage(&g, &two));
        assert_ne!(a.stage(&g, &one), a.stage(&generation("q"), &one));
        assert_eq!(a.stage(&g, &one), a.stage(&g, &one));
        assert!(
            a.location(&a.stage(&g, &one))
                .starts_with("postgres:s._dexaflow_orders_")
        );
    }

    #[test]
    fn names_postgres_would_cut_or_refuse_are_refused() {
        assert!(Tables::of(TableRef::new("s", "")).is_err());
        assert!(Tables::of(TableRef::new("s", "x".repeat(64))).is_err());
        assert!(Tables::of(TableRef::new("a\0b", "t")).is_err());
    }
}
