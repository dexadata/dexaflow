//! Errors of the MySQL source.
//!
//! Every error says which side is at fault, so the task that reports it can
//! tell a user what to change: the stream definition (`Refused`,
//! `InvalidRequest`), the data (`Value`), the source changing under the plan
//! (`SchemaChanged`), the plan not fitting the snapshot budget
//! (`SnapshotTooLong`), or the server and the network (`Server`, `Io`,
//! `Protocol`, `Auth`).

pub use dexaflow_source_contract::SchemaChange;

/// Result of every fallible call of this crate.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// MySQL error 1412: the table definition changed after the snapshot was
/// taken.
pub(crate) const ER_TABLE_DEF_CHANGED: u16 = 1412;
/// MySQL error 1142: a command denied on a table.
pub(crate) const ER_TABLEACCESS_DENIED: u16 = 1142;
/// MySQL error 1044: access denied to a database.
pub(crate) const ER_DBACCESS_DENIED: u16 = 1044;
/// MySQL error 1227: the statement needs a privilege the user lacks.
pub(crate) const ER_SPECIFIC_ACCESS_DENIED: u16 = 1227;
/// MySQL error 1205: a lock wait timed out.
pub(crate) const ER_LOCK_WAIT_TIMEOUT: u16 = 1205;

/// Everything the MySQL source can fail with.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The server refused a statement.
    #[error("mysql: {message} (error {code}, SQLSTATE {state})")]
    Server {
        /// MySQL error number.
        code: u16,
        /// SQLSTATE.
        state: String,
        /// The server's message.
        message: String,
    },

    /// The connection failed.
    #[error("mysql connection: {0}")]
    Io(#[from] std::io::Error),

    /// The server sent bytes that do not follow the protocol.
    #[error("mysql protocol: {0}")]
    Protocol(String),

    /// Authentication failed on the client side (an unsupported plugin, a
    /// bad server key).
    #[error("mysql authentication: {0}")]
    Auth(String),

    /// A column has no lossless Arrow type and the stream names no cast for
    /// it (ADR 0128 item 6). Refused at plan time.
    #[error("column {column:?} of type {source_type}: {reason}")]
    Refused {
        /// Column name.
        column: String,
        /// Source type as MySQL names it.
        source_type: String,
        /// Why it is refused and what to do instead.
        reason: String,
    },

    /// A value cannot be represented in the column's Arrow type, such as a
    /// zero date. The read fails, it never guesses.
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

    /// The table definition changed after the snapshot was taken (MySQL
    /// error 1412): the read cannot see one state of it.
    #[error("the definition of {table} changed during the read; a new plan is needed")]
    DefinitionChanged {
        /// The relation, quoted as SQL.
        table: String,
    },

    /// Transactions writing to the table stayed open past the safety lag
    /// while an integer cursor's window was planned (ADR 0128 item 3): they
    /// may still commit values below the bound. A later plan may pass.
    #[error(
        "{count} transaction(s) writing to the table stayed open for more than the safety lag \
         ({waited_seconds} s) and may still commit cursor values below the bound; \
         retry later, or raise safety_lag_seconds"
    )]
    OpenTransactions {
        /// Transactions still open.
        count: u64,
        /// How long the plan waited.
        waited_seconds: u64,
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

    /// The request itself is invalid: unknown table or column, bad cast,
    /// bad setting.
    #[error("invalid stream: {0}")]
    InvalidRequest(String),
}

impl Error {
    /// The MySQL error number, for a server error.
    #[must_use]
    pub fn server_code(&self) -> Option<u16> {
        match self {
            Self::Server { code, .. } => Some(*code),
            _ => None,
        }
    }

    /// Whether the server refused for lack of a privilege.
    pub(crate) fn is_privilege(&self) -> bool {
        matches!(
            self.server_code(),
            Some(ER_TABLEACCESS_DENIED | ER_DBACCESS_DENIED | ER_SPECIFIC_ACCESS_DENIED)
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn server_errors_show_code_and_state() {
        let e = Error::Server {
            code: 1146,
            state: "42S02".into(),
            message: "Table 'x.y' doesn't exist".into(),
        };
        assert_eq!(
            e.to_string(),
            "mysql: Table 'x.y' doesn't exist (error 1146, SQLSTATE 42S02)"
        );
        assert_eq!(e.server_code(), Some(1146));
        assert!(!e.is_privilege());
        assert_eq!(Error::Protocol("x".into()).server_code(), None);
    }

    #[test]
    fn privilege_errors_are_recognized() {
        for code in [1142, 1044, 1227] {
            let e = Error::Server {
                code,
                state: String::new(),
                message: String::new(),
            };
            assert!(e.is_privilege(), "{code}");
        }
    }

    #[test]
    fn snapshot_error_states_both_numbers() {
        let s = Error::SnapshotTooLong {
            estimate_seconds: 7200,
            max_seconds: 1800,
        }
        .to_string();
        assert!(s.contains("7200 s") && s.contains("1800 s"), "{s}");
    }
}
