//! The error every connector and protocol step returns.

/// A boxed error from a storage backend or a client library.
pub type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

/// What went wrong in a connector or a protocol step.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The storage backend or client library failed. A retry of the task
    /// may succeed.
    #[error("storage: {0}")]
    Store(#[source] BoxError),
    /// A record, a name or a request breaks the protocol. A retry gives the
    /// same answer.
    #[error("invalid: {0}")]
    Invalid(String),
    /// A batch does not have the schema the plan fixed (ADR 0128).
    #[error("schema mismatch: {0}")]
    SchemaMismatch(String),
    /// Another generation published first: the stored cursor or the last
    /// commit is not the one this generation planned from. The commit task
    /// fails without retry and the run needs a new plan (ADR 0127 item 6).
    #[error("another generation published first; the run needs a new plan")]
    Conflict,
    /// The generation can never publish: a file or manifest it records is
    /// gone or older than the sink's publish window. A retry gives the same
    /// answer; clearing the plan task starts a new generation that can.
    #[error("this generation can no longer publish ({0}); clear the plan task to start a new one")]
    Stale(String),
    /// The source no longer holds the transaction log a capture stream
    /// needs to continue. Nothing is skipped: the stream stops for good
    /// until an operator starts a new snapshot or accepts the gap.
    #[error(
        "the source no longer holds its log from the stored position ({0}); changes were lost at the source, so take a new snapshot"
    )]
    LogGap(String),
    /// The attempt is no longer the live one (ADR 0127 item 10).
    #[error("this attempt is no longer the live one")]
    NotLive,
    /// The task was asked to stop (ADR 0127 item 12).
    #[error("stopped")]
    Stopped,
}

impl Error {
    /// Whether the scheduler may retry the task that failed with this error.
    #[must_use]
    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::Store(_) | Self::Stopped)
    }

    /// Wraps a backend error.
    pub fn store(e: impl Into<BoxError>) -> Self {
        Self::Store(e.into())
    }
}

#[cfg(test)]
mod tests {
    use super::Error;

    #[test]
    fn only_backend_failures_and_stops_are_retryable() {
        assert!(Error::store("boom").is_retryable());
        assert!(Error::Stopped.is_retryable());
        assert!(!Error::Invalid(String::new()).is_retryable());
        assert!(!Error::SchemaMismatch(String::new()).is_retryable());
        assert!(!Error::Conflict.is_retryable());
        assert!(!Error::Stale(String::new()).is_retryable());
        assert!(!Error::NotLive.is_retryable());
        assert!(!Error::LogGap(String::new()).is_retryable());
    }

    #[test]
    fn messages_name_the_cause() {
        assert_eq!(Error::store("boom").to_string(), "storage: boom");
        assert!(Error::Conflict.to_string().contains("new plan"));
        assert!(
            Error::LogGap("slot lost".into())
                .to_string()
                .contains("new snapshot")
        );
        assert!(
            Error::Stale("x".into())
                .to_string()
                .contains("clear the plan task")
        );
    }
}
