//! How a stream task holds its credentials: wiped from memory when they are
//! dropped, never copied by a `clone`, and out of reach of a core dump or of
//! another process of the same user.
//!
//! What a connector or a library copies out of a [`Secret`] is its own, and
//! is not wiped here. Neither is the JSON parser's own buffer, which a string
//! with escapes passes through: a `keyfile_dict` always does.

use std::collections::BTreeMap;
use std::fmt::{self, Write as _};

use serde::Deserialize;
use serde_json::{Map, Value};
use zeroize::{Zeroize, Zeroizing};

/// A credential. It is read from the connections file and handed to a
/// connector; it is never displayed, its `Debug` is redacted, and its memory
/// is wiped when it is dropped.
#[derive(Deserialize)]
#[serde(from = "String")]
pub struct Secret(Zeroizing<String>);

impl Secret {
    /// The credential, for the connector that authenticates with it.
    #[must_use]
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl From<String> for Secret {
    fn from(s: String) -> Self {
        Self(Zeroizing::new(s))
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(***)")
    }
}

/// The extras the engine reads that are credentials, by their name without
/// Airflow's `extra__<type>__` prefix.
const SECRET_EXTRAS: &[&str] = &["token", "aws_session_token", KEYFILE_EXTRA];

/// A service account key, as a JSON string or a JSON object.
const KEYFILE_EXTRA: &str = "keyfile_dict";

/// More than a service account key takes, which is about 2.5 kB.
const KEYFILE_ROOM: usize = 16 * 1024;

/// Whether the extra `name` is a credential, so that it is a [`Secret`] and
/// null among the plain extras. Every reader of a plain extra asserts it is
/// not: the null would read as an extra nobody set.
pub(super) fn is_secret(name: &str) -> bool {
    SECRET_EXTRAS.contains(&name.rsplit("__").next().unwrap_or(name))
}

/// The extras of a connection that are not credentials. Their text is wiped
/// too, since one the engine does not know may be a credential.
pub struct Extras(pub(super) Map<String, Value>);

impl std::ops::Deref for Extras {
    type Target = Map<String, Value>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Zeroize for Extras {
    fn zeroize(&mut self) {
        self.0.values_mut().for_each(wipe);
    }
}

/// Moves the credentials out of `extras`. Each leaves its name behind with a
/// null, so a connector that refuses an extra it does not read still sees it.
pub(super) fn lift(extras: &mut Map<String, Value>) -> BTreeMap<String, Secret> {
    let mut out = BTreeMap::new();
    for (name, value) in extras.iter_mut() {
        if !is_secret(name) {
            continue;
        }
        let secret = if let Value::String(s) = value {
            std::mem::take(s)
        } else if value.is_object() && name.ends_with(KEYFILE_EXTRA) {
            // Room for the whole key at once: a buffer that grows leaves
            // parts of it behind.
            let mut key = String::with_capacity(KEYFILE_ROOM);
            let _ = write!(key, "{value}");
            key
        } else {
            continue;
        };
        wipe(value);
        *value = Value::Null;
        out.insert(name.clone(), Secret::from(secret));
    }
    out
}

/// Wipes every string in `value`. Names stay: they are not credentials.
pub(super) fn wipe(value: &mut Value) {
    match value {
        Value::String(s) => s.zeroize(),
        Value::Array(items) => items.iter_mut().for_each(wipe),
        Value::Object(fields) => fields.values_mut().for_each(wipe),
        Value::Null | Value::Bool(_) | Value::Number(_) => {}
    }
}

/// Keeps this process's memory out of a core dump and, on Linux, away from
/// other processes of the same user (`/proc/<pid>/mem`, ptrace).
///
/// # Errors
///
/// The error of a system call that was refused. The other one still took
/// effect.
pub(super) fn harden() -> std::io::Result<()> {
    use rustix::process::{Resource, Rlimit, setrlimit};
    let core = setrlimit(
        Resource::Core,
        Rlimit {
            current: Some(0),
            maximum: Some(0),
        },
    );
    #[cfg(target_os = "linux")]
    rustix::process::set_dumpable_behavior(rustix::process::DumpableBehavior::NotDumpable)?;
    core?;
    Ok(())
}

#[cfg(test)]
mod tests;
