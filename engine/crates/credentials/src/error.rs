//! Why a credential could not be had.

/// Why a credential could not be had. No variant carries a secret, a
/// response body or a header.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    /// The configuration cannot give a credential: a missing field, a key
    /// that does not parse, a file that cannot be read. A retry gives the
    /// same answer.
    #[error("{provider}: {reason}")]
    Invalid {
        /// The fetcher's kind.
        provider: &'static str,
        /// What is wrong, without the secret.
        reason: String,
    },
    /// The identity provider or the service refused the credential: a
    /// revoked or wrong secret, a client without access. A retry gives the
    /// same answer until the secret is fixed.
    #[error("{provider}: the credential was refused (HTTP {status}{}); fix or rotate the secret", code.as_deref().map_or_else(String::new, |c| format!(", {c}")))]
    Refused {
        /// The fetcher's kind.
        provider: &'static str,
        /// The HTTP status of the refusal.
        status: u16,
        /// The OAuth `error` code of the answer, when it had a plain one.
        code: Option<String>,
    },
    /// The identity provider could not be reached or failed: a timeout, a
    /// connection error, HTTP 429 or 5xx. A retry may succeed.
    #[error("{provider}: the identity provider is unavailable ({reason})")]
    Unavailable {
        /// The fetcher's kind.
        provider: &'static str,
        /// What failed, without the secret.
        reason: String,
    },
}

impl Error {
    pub(crate) fn invalid(provider: &'static str, reason: impl Into<String>) -> Self {
        Self::Invalid {
            provider,
            reason: reason.into(),
        }
    }

    pub(crate) fn unavailable(provider: &'static str, reason: impl Into<String>) -> Self {
        Self::Unavailable {
            provider,
            reason: reason.into(),
        }
    }

    /// Whether a retry of the task may succeed.
    #[must_use]
    pub const fn is_retryable(&self) -> bool {
        matches!(self, Self::Unavailable { .. })
    }

    /// The error class for the `error.type` span attribute.
    #[must_use]
    pub const fn class(&self) -> &'static str {
        match self {
            Self::Invalid { .. } => "credentials_invalid",
            Self::Refused { .. } => "credentials_refused",
            Self::Unavailable { .. } => "credentials_unavailable",
        }
    }
}

impl From<Error> for dexaflow_engine_core::Error {
    fn from(e: Error) -> Self {
        if e.is_retryable() {
            Self::store(e)
        } else {
            Self::Invalid(e.to_string())
        }
    }
}
