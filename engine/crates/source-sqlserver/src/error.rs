//! Errors of the SQL Server source.
//!
//! Every error says which side is at fault, so the task that reports it can
//! tell a user what to change: the stream definition (`Refused`,
//! `InvalidRequest`), the data (`Value`), the source changing under the plan
//! (`SchemaChanged`), the database settings (`SnapshotNotAllowed`), the plan
//! not fitting the snapshot budget (`SnapshotTooLong`), or the server and
//! the network (`Server`, `Io`, `Tls`, `Protocol`).

pub use dexaflow_source_contract::SchemaChange;

/// Result of every fallible call of this crate.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Error 3952: snapshot isolation is not allowed in the database.
pub(crate) const SNAPSHOT_NOT_ALLOWED: u32 = 3952;
/// Error 3961: a snapshot transaction read an object whose definition
/// changed after the transaction started.
pub(crate) const SNAPSHOT_DDL_CHANGED: u32 = 3961;
/// Error 229: permission denied on an object.
pub(crate) const PERMISSION_DENIED: u32 = 229;
/// Error 208: invalid object name.
pub(crate) const INVALID_OBJECT: u32 = 208;

/// Everything the SQL Server source can fail with.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The server refused a statement.
    #[error("sqlserver: {message} (error {code}, state {state})")]
    Server {
        /// SQL Server error number.
        code: u32,
        /// Error state.
        state: u8,
        /// The server's message.
        message: String,
    },

    /// The connection failed.
    #[error("sqlserver connection: {0}")]
    Io(#[from] std::io::Error),

    /// TLS setup or the handshake failed.
    #[error("sqlserver tls: {0}")]
    Tls(String),

    /// The driver failed, or the server sent something the source did not
    /// expect.
    #[error("sqlserver protocol: {0}")]
    Protocol(String),

    /// A column has no Arrow type and the stream asked to refuse such
    /// columns (`unknown_types: fail`), or named a cast that is not
    /// accepted (ADR 0128 item 6). Raised at plan time.
    #[error("column {column:?} of type {source_type}: {reason}")]
    Refused {
        /// Column name.
        column: String,
        /// Source type as SQL Server prints it.
        source_type: String,
        /// Why it is refused and what to do instead.
        reason: String,
    },

    /// A value cannot be represented in the column's Arrow type. The read
    /// fails, it never guesses.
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

    /// The table definition changed after the snapshot transaction started
    /// (error 3961): the read cannot see one state of it.
    #[error("the definition of {table} changed during the read; a new plan is needed")]
    DefinitionChanged {
        /// The relation, quoted as SQL.
        table: String,
    },

    /// A full refresh needs snapshot isolation and the database does not
    /// allow it (error 3952). The source never falls back to a weaker
    /// isolation level.
    #[error(
        "database {database:?} does not allow snapshot isolation, which a full refresh needs \
         to read one state of the table; run ALTER DATABASE [{database}] SET \
         ALLOW_SNAPSHOT_ISOLATION ON, or make the stream incremental"
    )]
    SnapshotNotAllowed {
        /// The database.
        database: String,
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

    /// Transactions writing inside an integer cursor's window were still
    /// open after the safety lag: the plan does not move the bound over a
    /// value it may not see.
    #[error(
        "transactions writing to {table} inside the cursor window stayed open longer than the \
         safety lag of {waited:?}; the next run tries again, or raise the lag, or use a \
         rowversion cursor, which never waits"
    )]
    OpenTransactions {
        /// The relation, quoted as SQL.
        table: String,
        /// How long the plan waited.
        waited: std::time::Duration,
    },

    /// The plan's queries ran past the connection's `plan_timeout`.
    #[error(
        "the plan's queries ran past plan_timeout ({waited:?}) on session {session}: {}",
        blocked_by.as_deref().map_or_else(
            || format!(
                "no session blocking it is visible to this login; a login with VIEW SERVER \
                 STATE sees it with SELECT blocking_session_id FROM sys.dm_exec_requests \
                 WHERE session_id = {session}"
            ),
            |b| format!("{b} blocks it")
        )
    )]
    PlanTimeout {
        /// How long the plan ran.
        waited: std::time::Duration,
        /// The plan's own session id.
        session: i16,
        /// The session that blocks it, as `session N (login, host, program,
        /// wait type)`, when this login can see it.
        blocked_by: Option<String>,
    },

    /// The request itself is invalid: unknown table or column, bad cast,
    /// bad setting.
    #[error("invalid stream: {0}")]
    InvalidRequest(String),
}

impl Error {
    /// The SQL Server error number, for a server error.
    #[must_use]
    pub fn server_code(&self) -> Option<u32> {
        match self {
            Self::Server { code, .. } => Some(*code),
            _ => None,
        }
    }

    /// Whether a retry of the same read fails the same way: the stream,
    /// the data or the database settings must change first (#3144).
    #[must_use]
    pub fn is_deterministic(&self) -> bool {
        match self {
            Self::Refused { .. }
            | Self::Value { .. }
            | Self::SchemaChanged { .. }
            | Self::SnapshotNotAllowed { .. }
            | Self::SnapshotTooLong { .. }
            | Self::InvalidRequest(_) => true,
            Self::Server { code, .. } => {
                matches!(
                    *code,
                    PERMISSION_DENIED | INVALID_OBJECT | SNAPSHOT_NOT_ALLOWED
                )
            }
            Self::Io(_)
            | Self::Tls(_)
            | Self::Protocol(_)
            | Self::DefinitionChanged { .. }
            | Self::OpenTransactions { .. }
            | Self::PlanTimeout { .. } => false,
        }
    }
}

impl From<tiberius::error::Error> for Error {
    fn from(e: tiberius::error::Error) -> Self {
        use tiberius::error::Error as T;
        match e {
            T::Server(t) => Self::Server {
                code: t.code(),
                state: t.state(),
                message: t.message().to_owned(),
            },
            T::Io { kind, message } => Self::Io(std::io::Error::new(kind, message)),
            T::Tls(m) => Self::Tls(m),
            other => Self::Protocol(other.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_plan_timeout_names_the_blocking_session_or_how_to_find_it() {
        let seen = Error::PlanTimeout {
            waited: std::time::Duration::from_secs(2),
            session: 61,
            blocked_by: Some("session 58 (login etl)".into()),
        };
        let s = seen.to_string();
        assert!(
            s.contains("session 61") && s.contains("session 58 (login etl) blocks it"),
            "{s}"
        );
        assert!(
            !seen.is_deterministic(),
            "a retry may pass once the blocker ends"
        );
        let unseen = Error::PlanTimeout {
            waited: std::time::Duration::from_secs(2),
            session: 61,
            blocked_by: None,
        }
        .to_string();
        assert!(unseen.contains("WHERE session_id = 61"), "{unseen}");
    }

    fn server(code: u32) -> Error {
        Error::Server {
            code,
            state: 1,
            message: "m".into(),
        }
    }

    #[test]
    fn server_errors_show_code_and_state() {
        let e = Error::Server {
            code: 208,
            state: 1,
            message: "Invalid object name 'dbo.x'.".into(),
        };
        assert_eq!(
            e.to_string(),
            "sqlserver: Invalid object name 'dbo.x'. (error 208, state 1)"
        );
        assert_eq!(e.server_code(), Some(208));
        assert_eq!(Error::Protocol("x".into()).server_code(), None);
    }

    #[test]
    fn the_snapshot_hint_names_the_statement() {
        let s = Error::SnapshotNotAllowed {
            database: "sales".into(),
        }
        .to_string();
        assert!(
            s.contains("ALTER DATABASE [sales] SET ALLOW_SNAPSHOT_ISOLATION ON"),
            "{s}"
        );
        let s = Error::SnapshotTooLong {
            estimate_seconds: 7200,
            max_seconds: 1800,
        }
        .to_string();
        assert!(s.contains("7200 s") && s.contains("1800 s"), "{s}");
    }

    #[test]
    fn only_errors_a_retry_repeats_are_deterministic() {
        assert!(Error::InvalidRequest("x".into()).is_deterministic());
        assert!(
            Error::SnapshotNotAllowed {
                database: "d".into()
            }
            .is_deterministic()
        );
        assert!(server(229).is_deterministic());
        assert!(server(208).is_deterministic());
        assert!(server(3952).is_deterministic());
        assert!(
            !server(1205).is_deterministic(),
            "a deadlock victim retries"
        );
        assert!(!Error::Io(std::io::Error::other("reset")).is_deterministic());
        assert!(!Error::Tls("handshake".into()).is_deterministic());
        assert!(
            !Error::DefinitionChanged { table: "t".into() }.is_deterministic(),
            "a new plan reads the new definition"
        );
    }
}
