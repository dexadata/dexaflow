//! When the credentials an Iceberg REST catalog vends expire.

use std::collections::BTreeMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// The earliest expiry in a catalog's vended storage configuration (the
/// `config` of a `LoadTableResult` or of a `storage-credentials` entry):
/// every key that ends in `expires-at-ms` or `expires-at`
/// (`s3.session-token-expires-at-ms`, `gcs.oauth2.token-expires-at`,
/// `adls.sas-token-expires-at-ms.<account>`), read as milliseconds since
/// the epoch. `None` when the catalog names no expiry, so the credential
/// is fetched again only after a refusal.
///
/// The catalog connector wraps its load table call in a
/// [`crate::Fetch`] that returns this expiry, and the
/// [`crate::Refreshing`] cache loads the table again before it.
#[must_use]
pub fn vended_expiry(config: &BTreeMap<String, String>) -> Option<SystemTime> {
    config
        .iter()
        .filter(|(k, _)| {
            k.ends_with("expires-at-ms")
                || k.ends_with("expires-at")
                || k.contains("-expires-at-ms.")
        })
        .filter_map(|(_, v)| v.trim().parse::<u64>().ok())
        .map(|ms| UNIX_EPOCH + Duration::from_millis(ms))
        .min()
}
