//! A secret value, and where to read one.

use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;

use serde::Deserialize;

use crate::Error;

/// A secret. It has no `Display`, its `Debug` is redacted, and it is
/// cheap to clone.
#[derive(Clone, PartialEq, Eq, Deserialize)]
#[serde(from = "String")]
pub struct SecretString(Arc<str>);

impl SecretString {
    /// Wraps `value`.
    #[must_use]
    pub fn new(value: impl Into<String>) -> Self {
        Self(Arc::from(value.into()))
    }

    /// The secret, for the request that sends it.
    #[must_use]
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl From<String> for SecretString {
    fn from(value: String) -> Self {
        Self::new(value)
    }
}

impl fmt::Debug for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SecretString(***)")
    }
}

/// Where a secret comes from: a value, or a file read again at every fetch
/// so a rotated secret is picked up without a restart.
#[derive(Clone)]
pub enum SecretSource {
    /// The secret itself, as the connections file gave it.
    Inline(SecretString),
    /// A file that holds the secret; one trailing newline is dropped.
    File(PathBuf),
}

impl SecretSource {
    /// Reads the secret now.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the file cannot be read or is empty; the
    /// message names the path, never the content.
    pub async fn read(&self, provider: &'static str) -> Result<SecretString, Error> {
        match self {
            Self::Inline(s) => Ok(s.clone()),
            Self::File(path) => {
                let raw = tokio::fs::read_to_string(path).await.map_err(|e| {
                    Error::invalid(
                        provider,
                        format!(
                            "cannot read the secret file {}: {}",
                            path.display(),
                            e.kind()
                        ),
                    )
                })?;
                let value = raw
                    .strip_suffix("\r\n")
                    .or_else(|| raw.strip_suffix('\n'))
                    .unwrap_or(&raw);
                if value.is_empty() {
                    return Err(Error::invalid(
                        provider,
                        format!("the secret file {} is empty", path.display()),
                    ));
                }
                Ok(SecretString::new(value))
            }
        }
    }
}

impl fmt::Debug for SecretSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Inline(_) => f.write_str("Inline(***)"),
            Self::File(p) => f.debug_tuple("File").field(p).finish(),
        }
    }
}

impl From<SecretString> for SecretSource {
    fn from(value: SecretString) -> Self {
        Self::Inline(value)
    }
}
