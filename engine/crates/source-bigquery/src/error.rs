//! The source's errors.

/// What can go wrong reading BigQuery.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The stream's request cannot be planned as written, or a stored
    /// cursor is not one of this source's. Retrying does not help.
    #[error("invalid request: {0}")]
    InvalidRequest(String),
    /// The table's schema differs from the published one in a way the
    /// stream's `on_schema_change` refuses, or two of its columns are one
    /// name in the sink.
    #[error("table {table}: {change}")]
    SchemaChanged {
        /// The table.
        table: String,
        /// The first difference.
        change: dexaflow_source_contract::SchemaChange,
    },
    /// A column has a type the stream asked to refuse (`unknown_types:
    /// fail`).
    #[error("unsupported type: {0}")]
    UnsupportedType(String),
    /// The read session of the plan expired (sessions live six hours), so
    /// no split of it can be read any more. The generation must be planned
    /// again; the stored cursor did not move, so nothing is lost.
    #[error(
        "the read session {session} expired at {expired_at_micros} (us since epoch); plan again"
    )]
    SessionExpired {
        /// The session.
        session: String,
        /// When it expired.
        expired_at_micros: i64,
    },
    /// The read would not end before its session expires: the window is
    /// too large for one run at the assumed rate. A narrower window or more
    /// connections fits it.
    #[error(
        "the read needs about {estimate_seconds} s and its session lives {life_seconds} s; \
         narrow the window or read with more connections"
    )]
    SessionTooShort {
        /// The plan's estimate.
        estimate_seconds: u64,
        /// The session's life from its snapshot.
        life_seconds: u64,
    },
    /// A response of a stream is larger than a read of this task may hold
    /// (see [`crate::ReadMemory`]). Every retry gets the same response.
    #[error(
        "a response of stream {stream} decodes to {bytes} bytes and a read of this task holds \
         {limit}; raise the task's memory"
    )]
    TooLarge {
        /// The stream.
        stream: String,
        /// The response's decoded size.
        bytes: u64,
        /// The largest the read accepts.
        limit: u64,
    },
    /// A split that is not one of the plan's.
    #[error("split {0:?} is not one of the plan's streams")]
    NotInPlan(String),
    /// The service refused the call. `transient` says whether the same call
    /// may succeed later.
    #[error("BigQuery Storage API: {code}: {message}")]
    Api {
        /// The gRPC status code name.
        code: String,
        /// The service's message.
        message: String,
        /// Whether a retry may succeed.
        transient: bool,
    },
    /// No credentials could be had.
    #[error("credentials: {0}")]
    Credentials(String),
    /// The Arrow data the service sent could not be decoded.
    #[error("decoding the Arrow stream: {0}")]
    Decode(String),
}

impl Error {
    /// Whether retrying the same step may succeed: transient service
    /// failures and lost credentials. Everything else is deterministic, and
    /// the engine exits with its deterministic code for it (ADR 0135
    /// item 7).
    #[must_use]
    pub fn is_transient(&self) -> bool {
        match self {
            Self::Api { transient, .. } => *transient,
            Self::Credentials(_) => true,
            _ => false,
        }
    }
}

impl From<tonic::Status> for Error {
    fn from(s: tonic::Status) -> Self {
        use tonic::Code;
        let transient = matches!(
            s.code(),
            Code::Unavailable
                | Code::DeadlineExceeded
                | Code::Internal
                | Code::ResourceExhausted
                | Code::Aborted
                | Code::Unknown
        );
        Self::Api {
            code: format!("{:?}", s.code()),
            message: s.message().to_owned(),
            transient,
        }
    }
}

/// The source's result.
pub type Result<T, E = Error> = std::result::Result<T, E>;

#[cfg(test)]
mod tests {
    use super::Error;

    #[test]
    fn lost_credentials_are_transient_and_refusals_are_not() {
        assert!(Error::Credentials("metadata server timed out".into()).is_transient());
        assert!(Error::from(tonic::Status::unavailable("x")).is_transient());
        assert!(!Error::from(tonic::Status::permission_denied("x")).is_transient());
        assert!(!Error::InvalidRequest("x".into()).is_transient());
    }
}
