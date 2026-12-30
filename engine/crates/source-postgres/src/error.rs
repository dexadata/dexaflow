//! Errors of the Postgres source.
//!
//! Every error says which side is at fault, so the task that reports it can
//! tell a user what to change: the stream definition (`Refused`,
//! `InvalidRequest`), the data (`Value`), the source changing under the plan
//! (`SchemaChanged`), the plan not fitting the snapshot budget
//! (`SnapshotTooLong`), or the server and the network (`Postgres`, `Protocol`).

use std::fmt;

/// Result of every fallible call of this crate.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Everything the Postgres source can fail with.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The server or the connection failed. An error the server sent shows
    /// its own message and code, and any other error its causes, which the
    /// driver's display leaves out.
    #[error("postgres: {}", server_message(.0))]
    Postgres(#[from] tokio_postgres::Error),

    /// The bytes of a binary COPY do not follow the format.
    #[error("binary COPY stream: {0}")]
    Protocol(String),

    /// A column has no lossless Arrow type and the stream names no cast for it
    /// (ADR 0128 item 6). Refused at plan time.
    #[error("column {column:?} of type {source_type}: {reason}")]
    Refused {
        /// Column name.
        column: String,
        /// Source type as Postgres names it.
        source_type: String,
        /// Why it is refused and what to do instead.
        reason: String,
    },

    /// A value cannot be represented in the column's Arrow type, such as an
    /// infinite date or a numeric NaN. The read fails, it never guesses.
    #[error("column {column:?}, row {row} of the split: {reason}")]
    Value {
        /// Column name.
        column: String,
        /// Row number inside the split, counted from 0.
        row: u64,
        /// What is wrong with the value.
        reason: String,
    },

    /// The source schema differs from the one the plan recorded (ADR 0128
    /// item 7), or from the previous plan under `on_schema_change: fail`.
    #[error("schema of {table} changed: {change}")]
    SchemaChanged {
        /// The relation, quoted as SQL.
        table: String,
        /// What changed.
        change: SchemaChange,
    },

    /// A full refresh cannot finish inside the snapshot age the connection
    /// allows (ADR 0128 item 2). Raised at plan time with the estimate.
    #[error(
        "the read is estimated at {estimate_seconds} s, above the snapshot age limit of {max_seconds} s; \
         raise the limit for the connection, or make the stream incremental"
    )]
    SnapshotTooLong {
        /// Estimated read time.
        estimate_seconds: u64,
        /// The limit of the connection.
        max_seconds: u64,
    },

    /// The request itself is invalid: unknown column, bad cast, bad setting.
    #[error("invalid stream: {0}")]
    InvalidRequest(String),

    /// Transactions writing to the relation, which may hold integer cursor
    /// values at or below the highest one, stayed open longer than the
    /// safety lag (ADR 0128 item 3). The plan fails rather than skip their
    /// rows; a retry plans again.
    #[error(
        "{count} transaction(s) writing to the relation stayed open for more than the safety lag \
         ({waited_seconds} s) and may still commit cursor values below the bound; \
         retry later, or raise safety_lag_seconds"
    )]
    OpenTransactions {
        /// Transactions still open.
        count: u64,
        /// How long the plan waited.
        waited_seconds: u64,
    },
}

/// A difference between two schemas of the same relation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SchemaChange {
    /// A column is in the old schema and not in the new one.
    Dropped(String),
    /// A column is in the new schema and not in the old one.
    Added(String),
    /// A column kept its name and changed its type.
    Retyped {
        /// Column name.
        column: String,
        /// Old type as Postgres names it.
        from: String,
        /// New type as Postgres names it.
        to: String,
    },
}

impl fmt::Display for SchemaChange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Dropped(c) => write!(f, "column {c:?} was dropped"),
            Self::Added(c) => write!(f, "column {c:?} was added"),
            Self::Retyped { column, from, to } => {
                write!(f, "column {column:?} changed type from {from} to {to}")
            }
        }
    }
}

impl Error {
    /// A fixed, low cardinality name of the failure, for telemetry: never
    /// the message, which can carry row values.
    #[must_use]
    pub const fn kind(&self) -> &'static str {
        match self {
            Self::Postgres(_) => "postgres",
            Self::Protocol(_) => "protocol",
            Self::Refused { .. } => "refused_type",
            Self::Value { .. } => "invalid_value",
            Self::SchemaChanged { .. } => "schema_changed",
            Self::SnapshotTooLong { .. } => "snapshot_too_long",
            Self::InvalidRequest(_) => "invalid_request",
            Self::OpenTransactions { .. } => "open_transactions",
        }
    }

    /// The SQLSTATE the server sent, if it sent one.
    #[must_use]
    pub fn sqlstate(&self) -> Option<&str> {
        match self {
            Self::Postgres(e) => e.as_db_error().map(|db| db.code().code()),
            _ => None,
        }
    }
}

fn server_message(e: &tokio_postgres::Error) -> String {
    if let Some(db) = e.as_db_error() {
        return format!("{db} (SQLSTATE {})", db.code().code());
    }
    // The driver's display stops at its own words ("error performing TLS
    // handshake"); the cause says what to fix.
    let mut text = e.to_string();
    let mut cause = std::error::Error::source(e);
    while let Some(c) = cause {
        text = format!("{text}: {c}");
        cause = c.source();
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schema_changes_name_the_column_and_the_types() {
        assert_eq!(
            SchemaChange::Dropped("a".into()).to_string(),
            "column \"a\" was dropped"
        );
        assert_eq!(
            SchemaChange::Added("b".into()).to_string(),
            "column \"b\" was added"
        );
        assert_eq!(
            SchemaChange::Retyped {
                column: "c".into(),
                from: "integer".into(),
                to: "bigint".into()
            }
            .to_string(),
            "column \"c\" changed type from integer to bigint"
        );
    }

    #[test]
    fn every_error_has_a_fixed_kind_and_no_sqlstate_unless_the_server_sent_one() {
        let value = Error::Value {
            column: "c".into(),
            row: 1,
            reason: "secretvalue".into(),
        };
        let cases = [
            (Error::Protocol("x".into()), "protocol"),
            (
                Error::Refused {
                    column: "c".into(),
                    source_type: "t".into(),
                    reason: "r".into(),
                },
                "refused_type",
            ),
            (value, "invalid_value"),
            (
                Error::SchemaChanged {
                    table: "t".into(),
                    change: SchemaChange::Added("c".into()),
                },
                "schema_changed",
            ),
            (
                Error::SnapshotTooLong {
                    estimate_seconds: 2,
                    max_seconds: 1,
                },
                "snapshot_too_long",
            ),
            (Error::InvalidRequest("x".into()), "invalid_request"),
            (
                Error::OpenTransactions {
                    count: 1,
                    waited_seconds: 1,
                },
                "open_transactions",
            ),
        ];
        for (e, kind) in cases {
            assert_eq!(e.kind(), kind, "{e}");
            assert_eq!(e.sqlstate(), None, "{e}");
        }
    }

    #[test]
    fn snapshot_error_states_both_numbers() {
        let e = Error::SnapshotTooLong {
            estimate_seconds: 7200,
            max_seconds: 1800,
        };
        let s = e.to_string();
        assert!(s.contains("7200 s"), "{s}");
        assert!(s.contains("1800 s"), "{s}");
    }
}
