//! Expiry of catalog vended credentials.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeMap;
use std::time::{Duration, UNIX_EPOCH};

use dexaflow_engine_credentials::vended_expiry;

fn cfg(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

#[test]
fn the_earliest_expiry_of_any_store_is_taken() {
    let c = cfg(&[
        ("s3.access-key-id", "AKID"),
        ("s3.session-token-expires-at-ms", "1767225600000"),
        ("gcs.oauth2.token-expires-at", "1767222000000"),
        ("adls.sas-token-expires-at-ms.acct", "1767229200000"),
    ]);
    assert_eq!(
        vended_expiry(&c),
        Some(UNIX_EPOCH + Duration::from_hours(490_895))
    );
    let c = cfg(&[("adls.sas-token-expires-at-ms.acct", "1000")]);
    assert_eq!(vended_expiry(&c), Some(UNIX_EPOCH + Duration::from_secs(1)));
}

#[test]
fn no_expiry_or_a_bad_one_is_none() {
    assert_eq!(vended_expiry(&cfg(&[("s3.session-token", "t")])), None);
    assert_eq!(
        vended_expiry(&cfg(&[("s3.session-token-expires-at-ms", "soon")])),
        None
    );
    assert_eq!(vended_expiry(&cfg(&[("expires-at-ms-note", "5")])), None);
}
