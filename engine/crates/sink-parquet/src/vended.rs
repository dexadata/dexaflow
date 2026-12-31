//! Storage credentials vended by an Iceberg REST catalog (#3194).
//!
//! A catalog that vends credentials answers a load of the table, or its
//! credentials endpoint, with short lived storage keys for the table's
//! location (about an hour on most catalogs). The store asks for them on
//! its first request and again before they expire, so a long stream keeps
//! writing past the lifetime of the first set.
//!
//! Only S3 (and S3 compatible stores) is read here. The keys are secrets:
//! no error, log line or `Debug` output carries them.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use dexaflow_engine_core::Error;
use object_store::aws::{AmazonS3Builder, AwsCredential};
use object_store::path::Path;
use object_store::{CredentialProvider, ObjectStore};

use crate::catalog::RestPointer;

/// How long before their expiry vended keys are fetched again.
const RENEW_BEFORE: Duration = Duration::from_mins(5);

/// How long keys with no stated expiry are used before they are fetched
/// again.
const UNSTATED_LIFE: Duration = Duration::from_mins(15);

/// The keys the store signs with, fetched again before they expire.
pub(crate) struct VendedS3 {
    pointer: Arc<RestPointer>,
    location: String,
    cache: tokio::sync::Mutex<Option<(Arc<AwsCredential>, SystemTime)>>,
}

impl fmt::Debug for VendedS3 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VendedS3")
            .field("location", &self.location)
            .finish_non_exhaustive()
    }
}

/// When keys fetched at `now` with `props` must be fetched again.
fn renew_at(props: &BTreeMap<String, String>, now: SystemTime) -> SystemTime {
    let expires = ["s3.session-token-expires-at-ms", "expiration-time"]
        .iter()
        .filter_map(|k| props.get(*k)?.parse::<u64>().ok())
        .min()
        .map(|ms| SystemTime::UNIX_EPOCH + Duration::from_millis(ms));
    match expires {
        // Halfway to a near expiry, never later than five minutes before.
        Some(at) => {
            let left = at.duration_since(now).unwrap_or_default();
            now + left.saturating_sub(RENEW_BEFORE).max(left / 2)
        }
        None => now + UNSTATED_LIFE,
    }
}

fn credential(props: &BTreeMap<String, String>) -> Result<AwsCredential, Error> {
    let get = |k: &str| props.get(k).filter(|v| !v.is_empty()).cloned();
    match (get("s3.access-key-id"), get("s3.secret-access-key")) {
        (Some(key_id), Some(secret_key)) => Ok(AwsCredential {
            key_id,
            secret_key,
            token: get("s3.session-token"),
        }),
        _ => Err(Error::Invalid(
            "the catalog vended no S3 access key for the table".into(),
        )),
    }
}

impl VendedS3 {
    async fn fetch(&self) -> Result<(Arc<AwsCredential>, SystemTime), Error> {
        let props = self.pointer.vended(&self.location).await?;
        let c = Arc::new(credential(&props)?);
        Ok((c, renew_at(&props, SystemTime::now())))
    }
}

#[async_trait]
impl CredentialProvider for VendedS3 {
    type Credential = AwsCredential;

    async fn get_credential(&self) -> object_store::Result<Arc<AwsCredential>> {
        let mut cache = self.cache.lock().await;
        if let Some((c, renew)) = cache.as_ref()
            && SystemTime::now() < *renew
        {
            return Ok(Arc::clone(c));
        }
        let (c, renew) = self
            .fetch()
            .await
            .map_err(|e| object_store::Error::Generic {
                store: "S3",
                source: Box::new(e),
            })?;
        *cache = Some((Arc::clone(&c), renew));
        Ok(c)
    }
}

/// The bucket and the key prefix of an `s3://` (or `s3a://`) location.
fn bucket_of(location: &str) -> Result<(String, String), Error> {
    let rest = location
        .strip_prefix("s3://")
        .or_else(|| location.strip_prefix("s3a://"))
        .ok_or_else(|| {
            Error::Invalid(format!(
                "the catalog put the table at {location}; vended credentials are read for s3:// only in this build"
            ))
        })?;
    let (bucket, prefix) = rest.split_once('/').unwrap_or((rest, ""));
    if bucket.is_empty() {
        return Err(Error::Invalid(format!("{location} names no bucket")));
    }
    Ok((bucket.to_owned(), prefix.trim_matches('/').to_owned()))
}

/// The store for the table at `location`, signed with the keys the catalog
/// of `pointer` vends, and the table's root in it.
///
/// # Errors
///
/// [`Error::Invalid`] for a location outside S3 or vended properties that
/// name no usable store.
/// The storage endpoint the catalog vended with the keys, if any.
///
/// # Errors
///
/// [`Error::Invalid`] for one that is not an http or https URL.
fn storage_endpoint(props: &BTreeMap<String, String>) -> Result<Option<&str>, Error> {
    match props
        .get("s3.endpoint")
        .map(String::as_str)
        .filter(|e| !e.is_empty())
    {
        Some(e) if e.starts_with("https://") || e.starts_with("http://") => Ok(Some(e)),
        Some(_) => Err(Error::Invalid(
            "the catalog vended a storage endpoint that is not an http or https URL".into(),
        )),
        None => Ok(None),
    }
}

pub(crate) async fn s3_store(
    pointer: Arc<RestPointer>,
    location: &str,
    allowed: &crate::sink::EndpointCheck,
) -> Result<(Arc<dyn ObjectStore>, Path), Error> {
    let (bucket, prefix) = bucket_of(location)?;
    // The first fetch proves the catalog vends keys, and gives the store's
    // endpoint and region.
    let props = pointer.vended(location).await?;
    let first = (
        Arc::new(credential(&props)?),
        renew_at(&props, SystemTime::now()),
    );
    let provider = VendedS3 {
        pointer,
        location: location.to_owned(),
        cache: tokio::sync::Mutex::new(Some(first)),
    };
    let region = ["s3.region", "client.region", "region"]
        .iter()
        .find_map(|k| props.get(*k))
        .map_or("us-east-1", String::as_str);
    let mut b = AmazonS3Builder::new()
        .with_bucket_name(&bucket)
        .with_region(region)
        .with_credentials(Arc::new(provider));
    // Only the vended keys go to the endpoint the catalog names: the
    // builder starts empty, so no key of the connection or the pod reaches
    // a host the catalog chose.
    if let Some(endpoint) = storage_endpoint(&props)? {
        allowed(endpoint)?;
        b = b
            .with_endpoint(endpoint.trim_end_matches('/'))
            .with_allow_http(endpoint.starts_with("http://"))
            .with_virtual_hosted_style_request(
                props.get("s3.path-style-access").map(String::as_str) == Some("false"),
            );
    }
    let store = b
        .build()
        .map_err(|e| Error::Invalid(format!("vended S3 store: {e}")))?;
    let root = Path::parse(&prefix).map_err(|e| Error::Invalid(format!("{location}: {e}")))?;
    Ok((Arc::new(store), root))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::time::{Duration, SystemTime};

    use super::{UNSTATED_LIFE, VendedS3, bucket_of, credential, renew_at, storage_endpoint};

    #[test]
    fn the_debug_form_names_the_location_and_no_key() {
        let pointer = crate::catalog::RestPointer::new(
            crate::CatalogConfig::new("http://catalog", vec!["ns".into()], "t"),
            "s3://b/t",
            None,
        )
        .unwrap_or_else(|e| unreachable!("{e}"));
        let v = VendedS3 {
            pointer: std::sync::Arc::new(pointer),
            location: "s3://b/t".into(),
            cache: tokio::sync::Mutex::new(Some((
                std::sync::Arc::new(object_store::aws::AwsCredential {
                    key_id: "AKID".into(),
                    secret_key: "vended-secret".into(),
                    token: None,
                }),
                SystemTime::now(),
            ))),
        };
        let shown = format!("{v:?}");
        assert!(shown.starts_with("VendedS3 {"), "{shown}");
        assert!(shown.contains("s3://b/t"), "{shown}");
        assert!(!shown.contains("vended-secret"), "{shown}");
    }

    #[test]
    fn a_vended_storage_endpoint_must_be_an_http_url() {
        let at =
            |e: &str| storage_endpoint(&props(&[("s3.endpoint", e)])).map(|o| o.map(str::to_owned));
        assert_eq!(
            at("https://s3.example").ok().flatten().as_deref(),
            Some("https://s3.example")
        );
        assert_eq!(
            at("http://127.0.0.1:9000").ok().flatten().as_deref(),
            Some("http://127.0.0.1:9000")
        );
        assert!(matches!(at(""), Ok(None)));
        assert!(matches!(storage_endpoint(&props(&[])), Ok(None)));
        for bad in ["file:///tmp", "s3.example", "ftp://h"] {
            assert!(at(bad).is_err(), "{bad}");
        }
    }

    fn props(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    #[test]
    fn keys_are_fetched_again_before_they_expire() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);
        let ms = |d: Duration| {
            (now + d)
                .duration_since(SystemTime::UNIX_EPOCH)
                .map_or_else(|_| String::new(), |x| x.as_millis().to_string())
        };
        // An hour left: five minutes before the expiry.
        let p = props(&[("expiration-time", &ms(Duration::from_hours(1)))]);
        assert_eq!(renew_at(&p, now), now + Duration::from_mins(55));
        // Four minutes left: halfway.
        let p = props(&[(
            "s3.session-token-expires-at-ms",
            &ms(Duration::from_secs(240)),
        )]);
        assert_eq!(renew_at(&p, now), now + Duration::from_secs(120));
        // Already expired: now.
        let p = props(&[("expiration-time", "1")]);
        assert_eq!(renew_at(&p, now), now);
        assert_eq!(renew_at(&props(&[]), now), now + UNSTATED_LIFE);
        // Two stated expiries: the earlier one.
        let p = props(&[
            ("expiration-time", &ms(Duration::from_secs(240))),
            (
                "s3.session-token-expires-at-ms",
                &ms(Duration::from_hours(1)),
            ),
        ]);
        assert_eq!(renew_at(&p, now), now + Duration::from_secs(120));
    }

    #[test]
    fn a_credential_needs_both_keys_and_never_prints_them() {
        let c = credential(&props(&[
            ("s3.access-key-id", "AKID"),
            ("s3.secret-access-key", "s3cret"),
            ("s3.session-token", "tok"),
        ]))
        .unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(c.token.as_deref(), Some("tok"));
        assert!(!format!("{c:?}").contains("s3cret"));
        let e = credential(&props(&[("s3.access-key-id", "AKID")]))
            .err()
            .map_or_else(String::new, |e| e.to_string());
        assert!(e.contains("no S3 access key") && !e.contains("AKID"), "{e}");
    }

    #[test]
    fn a_location_names_its_bucket_and_prefix() {
        assert_eq!(
            bucket_of("s3://lake/wh/0193/").ok(),
            Some(("lake".to_owned(), "wh/0193".to_owned()))
        );
        assert_eq!(
            bucket_of("s3a://lake").ok(),
            Some(("lake".to_owned(), String::new()))
        );
        assert!(bucket_of("gs://lake/t").is_err());
        assert!(bucket_of("s3:///t").is_err());
    }
}
