//! AWS Signature Version 4 for the catalog requests of AWS Glue and Amazon
//! S3 Tables (#3194), which take no bearer token.
//!
//! Only the header form is written: the signed headers are `host`,
//! `x-amz-content-sha256`, `x-amz-date` and, with temporary keys,
//! `x-amz-security-token`. Services other than S3 sign each path segment
//! encoded twice, as the specification says: the request path is already
//! encoded once, so its canonical form encodes it again.
//!
//! The keys never reach an error, a log line or `Debug` output.

use std::fmt::Write as _;
use std::time::SystemTime;

use hmac::{Hmac, KeyInit, Mac};
use object_store::aws::AwsCredential;
use sha2::{Digest, Sha256};

type HmacSha256 = Hmac<Sha256>;

fn hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(s, "{b:02x}");
    }
    s
}

fn sha256_hex(data: &[u8]) -> String {
    hex(&Sha256::digest(data))
}

fn hmac(key: &[u8], data: &[u8]) -> Vec<u8> {
    // An HMAC takes a key of any length.
    let mut m = <HmacSha256 as KeyInit>::new_from_slice(key)
        .unwrap_or_else(|_| unreachable!("HMAC accepts keys of any length"));
    m.update(data);
    m.finalize().into_bytes().to_vec()
}

/// RFC 3986 unreserved characters kept, everything else `%XX` (upper case).
fn encode(s: &str, keep_slash: bool) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric()
            || matches!(b, b'-' | b'.' | b'_' | b'~')
            || (keep_slash && b == b'/')
        {
            out.push(char::from(b));
        } else {
            let _ = write!(out, "%{b:02X}");
        }
    }
    out
}

/// The `YYYYMMDD'T'HHMMSS'Z'` form of `t`.
#[allow(
    clippy::many_single_char_names,
    reason = "the names of the published algorithm"
)]
fn amz_date(t: SystemTime) -> String {
    let secs = t
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let days = i64::try_from(secs / 86_400).unwrap_or(0);
    let rem = secs % 86_400;
    // Civil from days (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}{m:02}{d:02}T{:02}{:02}{:02}Z",
        rem / 3600,
        (rem / 60) % 60,
        rem % 60
    )
}

/// One request to sign.
pub(crate) struct Request<'a> {
    pub(crate) method: &'a str,
    /// The URL as sent: scheme, host, encoded path and query.
    pub(crate) url: &'a str,
    pub(crate) body: &'a [u8],
}

/// The headers that sign `req` for `service` in `region` with `key` at
/// `now`, to add to the request as they are.
pub(crate) fn sign(
    req: &Request<'_>,
    key: &AwsCredential,
    service: &str,
    region: &str,
    now: SystemTime,
) -> Vec<(String, String)> {
    let rest = req.url.split_once("://").map_or(req.url, |(_, r)| r);
    let (host, path_query) = rest.split_once('/').map_or((rest, ""), |(h, p)| (h, p));
    let (path, query) = path_query.split_once('?').unwrap_or((path_query, ""));
    let path = format!("/{path}");
    let canonical_path = if service == "s3" {
        path
    } else {
        encode(&path, true)
    };
    let mut pairs: Vec<(String, String)> = query
        .split('&')
        .filter(|p| !p.is_empty())
        .map(|p| {
            let (k, v) = p.split_once('=').unwrap_or((p, ""));
            let decode = |s: &str| percent_decode(s);
            (encode(&decode(k), false), encode(&decode(v), false))
        })
        .collect();
    pairs.sort();
    let canonical_query = pairs
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&");
    let date = amz_date(now);
    let day = &date[..8];
    let payload = sha256_hex(req.body);
    let mut headers: Vec<(String, String)> = vec![
        ("host".into(), host.to_owned()),
        ("x-amz-content-sha256".into(), payload.clone()),
        ("x-amz-date".into(), date.clone()),
    ];
    if let Some(t) = &key.token {
        headers.push(("x-amz-security-token".into(), t.clone()));
    }
    let signed = headers
        .iter()
        .map(|(k, _)| k.as_str())
        .collect::<Vec<_>>()
        .join(";");
    let mut canonical_headers = String::new();
    for (k, v) in &headers {
        let _ = writeln!(canonical_headers, "{k}:{}", v.trim());
    }
    let canonical = format!(
        "{}\n{canonical_path}\n{canonical_query}\n{canonical_headers}\n{signed}\n{payload}",
        req.method
    );
    let scope = format!("{day}/{region}/{service}/aws4_request");
    let to_sign = format!(
        "AWS4-HMAC-SHA256\n{date}\n{scope}\n{}",
        sha256_hex(canonical.as_bytes())
    );
    let k = hmac(format!("AWS4{}", key.secret_key).as_bytes(), day.as_bytes());
    let k = hmac(&k, region.as_bytes());
    let k = hmac(&k, service.as_bytes());
    let k = hmac(&k, b"aws4_request");
    let signature = hex(&hmac(&k, to_sign.as_bytes()));
    headers.retain(|(k, _)| k != "host");
    headers.push((
        "authorization".into(),
        format!(
            "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed}, Signature={signature}",
            key.key_id
        ),
    ));
    headers
}

fn percent_decode(s: &str) -> String {
    let mut out = Vec::with_capacity(s.len());
    let mut rest = s.as_bytes();
    while let Some((&c, tail)) = rest.split_first() {
        let escaped = (c == b'%')
            .then(|| tail.get(..2))
            .flatten()
            .filter(|h| h.iter().all(u8::is_ascii_hexdigit))
            .and_then(|h| std::str::from_utf8(h).ok())
            .and_then(|h| u8::from_str_radix(h, 16).ok());
        if let Some(v) = escaped {
            out.push(v);
            rest = tail.get(2..).unwrap_or_default();
        } else {
            out.push(if c == b'+' { b' ' } else { c });
            rest = tail;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, SystemTime};

    use object_store::aws::AwsCredential;

    use super::{Request, amz_date, encode, percent_decode, sign};

    #[test]
    fn a_short_or_bad_escape_is_kept_as_it_is() {
        assert_eq!(percent_decode("a%20b+c"), "a b c");
        assert_eq!(percent_decode("%41"), "A");
        assert_eq!(percent_decode("%41%42c%2"), "ABc%2");
        // A sign is no hex digit, though the integer parser takes it.
        assert_eq!(percent_decode("%+1"), "% 1");
        for kept in ["a%4", "%", "%zz", "a%"] {
            assert_eq!(percent_decode(kept), kept, "{kept}");
        }
    }

    fn example_key() -> AwsCredential {
        AwsCredential {
            key_id: "AKIDEXAMPLE".into(),
            secret_key: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".into(),
            token: None,
        }
    }

    /// 2015-08-30T12:36:00Z, the date of the AWS test suite.
    fn suite_time() -> SystemTime {
        SystemTime::UNIX_EPOCH + Duration::from_mins(24_015_636)
    }

    #[test]
    fn the_date_is_the_basic_iso_form() {
        assert_eq!(amz_date(suite_time()), "20150830T123600Z");
        assert_eq!(amz_date(SystemTime::UNIX_EPOCH), "19700101T000000Z");
        let leap = SystemTime::UNIX_EPOCH + Duration::from_hours(264_384);
        assert_eq!(amz_date(leap), "20000229T000000Z");
        // Century and era ends, where the leap rules differ.
        for (secs, want) in [
            (4_107_456_000, "21000228T000000Z"),
            (4_107_542_400, "21000301T000000Z"),
            (7_263_216_000, "22000301T000000Z"),
            (13_569_379_200, "23991231T000000Z"),
            (13_574_563_200, "24000229T000000Z"),
            (13_574_649_600, "24000301T000000Z"),
            (1_798_761_599, "20261231T235959Z"),
        ] {
            assert_eq!(
                amz_date(SystemTime::UNIX_EPOCH + Duration::from_secs(secs)),
                want,
                "{secs}"
            );
        }
    }

    #[test]
    fn a_service_path_is_encoded_twice_and_an_s3_path_once() {
        assert_eq!(encode("/v1/ns%1Fa/t", true), "/v1/ns%251Fa/t");
        assert_eq!(encode("a b=c", false), "a%20b%3Dc");
    }

    #[test]
    fn signs_a_get_the_way_the_aws_reference_does() {
        // The reference values come from botocore 1.44.23 (`SigV4Auth`)
        // signing the same request with the same key and time.
        let h = sign(
            &Request {
                method: "GET",
                url: "https://example.amazonaws.com/",
                body: b"",
            },
            &example_key(),
            "service",
            "us-east-1",
            suite_time(),
        );
        let auth = h
            .iter()
            .find(|(k, _)| k == "authorization")
            .map_or_else(String::new, |(_, v)| v.clone());
        assert!(
            auth.starts_with(
                "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, \
                 SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature="
            ),
            "{auth}"
        );
        assert!(!format!("{h:?}").contains("wJalr"), "the secret leaked");
        assert_eq!(
            auth.rsplit('=').next(),
            Some(EXPECTED_GET_SIGNATURE),
            "{auth}"
        );
    }

    /// A store that checks every signature (the `MinIO` server of the
    /// vended credentials tests) accepts ours and refuses a wrong key.
    #[tokio::test]
    async fn a_store_that_verifies_signatures_accepts_them() {
        let Ok(endpoint) = std::env::var("DEXAFLOW_ICEBERG_REST_VENDED_S3_ENDPOINT") else {
            // CI starts the store only when a change reaches the catalog
            // path, and says so, as the REST catalog tests read it.
            assert!(
                std::env::var_os("CI").is_none()
                    || std::env::var_os("DEXAFLOW_ENGINE_TEST_ICEBERG_REST_OFF").is_some(),
                "DEXAFLOW_ICEBERG_REST_VENDED_S3_ENDPOINT is required under CI"
            );
            return;
        };
        let var = |k: &str, d: &str| std::env::var(k).unwrap_or_else(|_| d.to_owned());
        let bucket = var("DEXAFLOW_ICEBERG_REST_VENDED_S3_BUCKET", "vend-lake");
        let key = AwsCredential {
            key_id: var("DEXAFLOW_ICEBERG_REST_VENDED_S3_KEY", "minioadmin"),
            secret_key: var("DEXAFLOW_ICEBERG_REST_VENDED_S3_SECRET", "minioadmin"),
            token: None,
        };
        let url = format!(
            "{}/{bucket}?list-type=2&prefix=a%20b",
            endpoint.trim_end_matches('/')
        );
        let status = |key: AwsCredential| {
            let url = url.clone();
            async move {
                let headers = sign(
                    &Request {
                        method: "GET",
                        url: &url,
                        body: b"",
                    },
                    &key,
                    "s3",
                    "us-east-1",
                    SystemTime::now(),
                );
                let mut req = reqwest::Client::new().get(&url);
                for (k, v) in headers {
                    req = req.header(k, v);
                }
                req.send().await.map_or(0, |r| r.status().as_u16())
            }
        };
        let wrong = AwsCredential {
            key_id: key.key_id.clone(),
            secret_key: "not-the-secret".into(),
            token: None,
        };
        assert_eq!(status(key).await, 200);
        assert_eq!(status(wrong).await, 403);
    }

    const EXPECTED_GET_SIGNATURE: &str =
        "726c5c4879a6b4ccbbd3b24edbd6b8826d34f87450fbbf4e85546fc7ba9c1642";

    #[test]
    fn signs_a_glue_post_with_an_encoded_namespace_a_query_and_a_session_token() {
        let mut key = example_key();
        key.token = Some("tok".into());
        let h = sign(
            &Request {
                method: "POST",
                url: "https://glue.us-east-1.amazonaws.com/iceberg/v1/catalogs/123/namespaces/a%1Fb/tables?purgeRequested=false&a=b%20c",
                body: br#"{"x":1}"#,
            },
            &key,
            "glue",
            "us-east-1",
            suite_time(),
        );
        let get = |name: &str| {
            h.iter()
                .find(|(k, _)| k == name)
                .map_or_else(String::new, |(_, v)| v.clone())
        };
        assert_eq!(get("x-amz-security-token"), "tok");
        assert!(
            get("authorization").ends_with(
                "SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-security-token, \
                 Signature=3c27dcc1ce2226387fcfbe459d796c8087a1cc7d38891d3a681e0d27e4a3f926"
            ),
            "{}",
            get("authorization")
        );
    }
}
