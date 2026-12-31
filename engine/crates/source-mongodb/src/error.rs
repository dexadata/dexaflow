//! Errors of the MongoDB source.

use std::time::Duration;

/// The source's result.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// The server error code of a snapshot read older than the history the
/// server keeps (`SnapshotTooOld`).
pub const SNAPSHOT_TOO_OLD: i32 = 239;

/// What went wrong.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The connection settings are not usable.
    #[error("connection: {0}")]
    Config(String),
    /// The stream asks for something the source cannot read.
    #[error("{0}")]
    Invalid(String),
    /// A standalone server: snapshot reads need a replica set or a sharded
    /// cluster.
    #[error(
        "{0} is a standalone server; the MongoDB source reads at a cluster time, which needs a \
         replica set (a single member one is enough) or a sharded cluster"
    )]
    Standalone(String),
    /// The collection does not exist.
    #[error("collection {0} does not exist")]
    NoCollection(String),
    /// A field the strict mode cannot map.
    #[error(
        "{0}; declare the type of each field (json keeps any value), or leave unknown_types at \
         text"
    )]
    Unmapped(String),
    /// The previous plan's columns and this one's differ in a way the
    /// policy refuses.
    #[error("collection {collection}: {change}")]
    SchemaChanged {
        /// The collection.
        collection: String,
        /// What changed.
        change: String,
    },
    /// A full refresh would outlast the history the server keeps for a
    /// read at one cluster time.
    #[error(
        "a full refresh of {collection} at one cluster time is estimated at {estimate:?}, longer \
         than the {limit:?} the reads may use (the server keeps the history of a cluster time for \
         minSnapshotHistoryWindowInSeconds, less a headroom for data tasks to start, capped by \
         the snapshot budget); raise minSnapshotHistoryWindowInSeconds on the server (or add data \
         tasks), or make the stream incremental, which reads past that window"
    )]
    SnapshotBudget {
        /// The collection.
        collection: String,
        /// Estimated read time.
        estimate: Duration,
        /// The limit.
        limit: Duration,
    },
    /// The read started after the server dropped the history of the plan's
    /// cluster time. A retry of the same plan fails the same way.
    #[error(
        "the server no longer keeps the history of the plan's cluster time {0}: the read started \
         later than minSnapshotHistoryWindowInSeconds after the plan; run the stream again, which \
         plans a new cluster time"
    )]
    SnapshotTooOld(String),
    /// A value the plan's column does not hold, under `on_bad_value: fail`.
    #[error(
        "field {field:?} of the document with _id {id} holds a value of type {found}{}; set \
         on_bad_value: rescue to keep the row, or declare the field's type",
        match expected {
            Some(kind) => format!(" where the plan fixed {kind}"),
            None => " and the plan has no column for it".to_owned(),
        }
    )]
    BadValue {
        /// The field.
        field: String,
        /// The document's `_id`, as relaxed Extended JSON.
        id: String,
        /// The BSON type found.
        found: String,
        /// The kind the plan fixed, `None` for a field it has no column for.
        expected: Option<String>,
    },
    /// A value over the task's `max_value_bytes`: a retry reads it again.
    #[error(
        "field {field:?} of the document with _id {id} holds a value of {bytes} bytes, over the \
         {limit} bytes one value may take of this task's memory"
    )]
    ValueTooLarge {
        /// The field.
        field: String,
        /// The document's `_id`, as relaxed Extended JSON.
        id: String,
        /// The value's input bytes.
        bytes: usize,
        /// The limit.
        limit: usize,
    },
    /// The split is not one of the plan's.
    #[error("split {0} is not one of the plan's")]
    ForeignSplit(String),
    /// A malformed document.
    #[error("malformed BSON from the server: {0}")]
    Bson(String),
    /// Arrow refused the arrays.
    #[error("arrow: {0}")]
    Arrow(String),
    /// The driver or the server failed.
    #[error("mongodb: {0}")]
    Driver(String),
}

impl Error {
    /// Whether a retry of the same task fails the same way: the plan, the
    /// data or the settings are at fault, not the network or the server's
    /// state.
    #[must_use]
    pub fn is_deterministic(&self) -> bool {
        !matches!(self, Self::Driver(_))
    }
}

impl From<mongodb::error::Error> for Error {
    fn from(e: mongodb::error::Error) -> Self {
        if let mongodb::error::ErrorKind::Command(c) = e.kind.as_ref()
            && c.code == SNAPSHOT_TOO_OLD
        {
            return Self::SnapshotTooOld(e.to_string());
        }
        Self::Driver(e.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deterministic_errors_are_the_ones_a_retry_repeats() {
        assert!(Error::Invalid("x".into()).is_deterministic());
        assert!(Error::SnapshotTooOld("t".into()).is_deterministic());
        assert!(!Error::Driver("reset".into()).is_deterministic());
    }

    #[test]
    fn messages_name_the_way_out() {
        let e = Error::SnapshotBudget {
            collection: "db.c".into(),
            estimate: Duration::from_secs(600),
            limit: Duration::from_secs(300),
        };
        assert!(e.to_string().contains("make the stream incremental"), "{e}");
        let e = Error::Standalone("localhost:27017".into());
        assert!(e.to_string().contains("single member"), "{e}");
    }
}
