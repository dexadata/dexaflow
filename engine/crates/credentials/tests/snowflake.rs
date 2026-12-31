//! Snowflake key pair JWT: claims, signature, fingerprint, key formats.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::io::Write;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use aws_lc_rs::digest::{SHA256, digest};
use aws_lc_rs::encoding::{AsDer, Pkcs8V1Der, PublicKeyX509Der};
use aws_lc_rs::rsa::KeySize;
use aws_lc_rs::signature::{KeyPair, RSA_PKCS1_2048_8192_SHA256, RsaKeyPair, UnparsedPublicKey};
use base64::Engine;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use dexaflow_engine_credentials::{
    Error, Fetch, MAX_JWT_LIFETIME, Refreshing, SecretSource, SecretString, SnowflakeKeyPair,
    TokenType, normalize_account,
};
use serde_json::Value;

/// A fresh key, made for the test (no key is committed), as PKCS#8 PEM.
fn key() -> (RsaKeyPair, String) {
    let pair = RsaKeyPair::generate(KeySize::Rsa2048).unwrap();
    let der: Pkcs8V1Der<'_> = pair.as_der().unwrap();
    let b64 = STANDARD.encode(der.as_ref());
    let lines: Vec<&str> = b64
        .as_bytes()
        .chunks(64)
        .map(|c| std::str::from_utf8(c).unwrap())
        .collect();
    let pem = format!(
        "-----BEGIN PRIVATE KEY-----\n{}\n-----END PRIVATE KEY-----\n",
        lines.join("\n")
    );
    (pair, pem)
}

fn spki_fingerprint(pair: &RsaKeyPair) -> String {
    let der: PublicKeyX509Der<'_> = pair.public_key().as_der().unwrap();
    format!("SHA256:{}", STANDARD.encode(digest(&SHA256, der.as_ref())))
}

fn decode(part: &str) -> Value {
    serde_json::from_slice(&URL_SAFE_NO_PAD.decode(part).unwrap()).unwrap()
}

#[tokio::test]
async fn the_jwt_carries_the_qualified_user_and_the_key_fingerprint() {
    let (pair, pem) = key();
    let f = SnowflakeKeyPair::new(
        "xy12345.us-east-2.aws",
        "etl_user",
        SecretSource::Inline(SecretString::new(pem)),
    )
    .unwrap();
    let before = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let got = f.fetch().await.unwrap();
    assert_eq!(got.value.token_type, Some(TokenType::KeypairJwt));
    let jwt = got.value.token.expose().to_owned();
    let parts: Vec<&str> = jwt.split('.').collect();
    assert_eq!(parts.len(), 3);
    assert_eq!(
        decode(parts[0]),
        serde_json::json!({"alg": "RS256", "typ": "JWT"})
    );
    let claims = decode(parts[1]);
    let fp = spki_fingerprint(&pair);
    assert_eq!(claims["iss"], format!("XY12345.ETL_USER.{fp}"));
    assert_eq!(claims["sub"], "XY12345.ETL_USER");
    let iat = claims["iat"].as_u64().unwrap();
    let exp = claims["exp"].as_u64().unwrap();
    assert!(iat >= before && iat <= before + 5);
    assert_eq!(exp - iat, 59 * 60);
    assert_eq!(got.expires_at, Some(UNIX_EPOCH + Duration::from_secs(exp)));
    assert_eq!(f.fingerprint().await.unwrap(), fp);
    let public = UnparsedPublicKey::new(&RSA_PKCS1_2048_8192_SHA256, pair.public_key().as_ref());
    public
        .verify(
            format!("{}.{}", parts[0], parts[1]).as_bytes(),
            &URL_SAFE_NO_PAD.decode(parts[2]).unwrap(),
        )
        .expect("the signature verifies with the user's public key");
}

#[test]
fn the_account_is_uppercased_without_region_or_host() {
    assert_eq!(normalize_account("xy12345.us-east-2.aws"), "XY12345");
    assert_eq!(normalize_account("myorg-myaccount"), "MYORG-MYACCOUNT");
    assert_eq!(
        normalize_account("https://myorg-myaccount.snowflakecomputing.com"),
        "MYORG-MYACCOUNT"
    );
    assert_eq!(normalize_account(" ab123 "), "AB123");
}

#[tokio::test]
async fn a_pkcs1_key_is_accepted_too() {
    // PKCS#1 is the RSAPrivateKey inside the PKCS#8 wrapper; openssl's
    // `genrsa -traditional` writes it.
    let out = std::process::Command::new("openssl")
        .args(["genrsa", "-traditional", "2048"])
        .output();
    let Ok(out) = out else { return };
    if !out.status.success() {
        return;
    }
    let pem = String::from_utf8(out.stdout).unwrap();
    assert!(pem.starts_with("-----BEGIN RSA PRIVATE KEY-----"));
    let f = SnowflakeKeyPair::new("a", "u", SecretSource::Inline(SecretString::new(pem))).unwrap();
    f.fetch().await.unwrap();
}

#[tokio::test]
async fn keys_that_cannot_sign_are_refused_without_their_content() {
    let cases = [
        "-----BEGIN ENCRYPTED PRIVATE KEY-----\nMIIB\n-----END ENCRYPTED PRIVATE KEY-----",
        "-----BEGIN PRIVATE KEY-----\n!!!!\n-----END PRIVATE KEY-----",
        "-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----",
        "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----",
        "no pem here",
    ];
    for pem in cases {
        let f =
            SnowflakeKeyPair::new("a", "u", SecretSource::Inline(SecretString::new(pem))).unwrap();
        let err = f.fetch().await.unwrap_err();
        assert!(matches!(err, Error::Invalid { .. }), "{pem}: {err}");
        assert!(
            !err.to_string().contains("AAAA") && !err.to_string().contains("MIIB"),
            "{err}"
        );
    }
    let f =
        SnowflakeKeyPair::new("a", "u", SecretSource::Inline(SecretString::new(cases[0]))).unwrap();
    assert!(
        f.fetch()
            .await
            .unwrap_err()
            .to_string()
            .contains("encrypted private keys are not supported")
    );
}

#[test]
fn the_lifetime_is_one_hour_at_most() {
    let k = || SecretSource::Inline(SecretString::new("x"));
    assert!(
        SnowflakeKeyPair::new("a", "u", k())
            .unwrap()
            .with_lifetime(MAX_JWT_LIFETIME)
            .is_ok()
    );
    assert!(
        SnowflakeKeyPair::new("a", "u", k())
            .unwrap()
            .with_lifetime(MAX_JWT_LIFETIME + Duration::from_secs(1))
            .is_err()
    );
    assert!(
        SnowflakeKeyPair::new("a", "u", k())
            .unwrap()
            .with_lifetime(Duration::ZERO)
            .is_err()
    );
    assert!(SnowflakeKeyPair::new("", "u", k()).is_err());
    assert!(SnowflakeKeyPair::new("a", " ", k()).is_err());
}

#[tokio::test]
async fn a_rotated_key_file_is_used_after_a_401() {
    let (first, pem1) = key();
    let (second, pem2) = key();
    let mut file = tempfile::NamedTempFile::new().unwrap();
    file.write_all(pem1.as_bytes()).unwrap();
    let cache = Refreshing::new(
        SnowflakeKeyPair::new("a", "u", SecretSource::File(file.path().to_owned())).unwrap(),
    );
    let lease = cache.get().await.unwrap();
    let iss = |t: &SecretString| {
        decode(t.expose().split('.').nth(1).unwrap())["iss"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    assert!(iss(&lease.value.token).ends_with(&spki_fingerprint(&first)));
    std::fs::write(file.path(), pem2).unwrap();
    cache.invalidate(lease.generation).await;
    let next = cache.get().await.unwrap();
    assert!(iss(&next.value.token).ends_with(&spki_fingerprint(&second)));
}

#[tokio::test]
async fn the_key_never_shows_in_debug_or_errors() {
    let (_, pem) = key();
    let body: String = pem.lines().nth(1).unwrap().to_owned();
    let f = SnowflakeKeyPair::new("a", "u", SecretSource::Inline(SecretString::new(pem))).unwrap();
    assert!(!format!("{f:?}").contains(&body));
    let lease = f.fetch().await.unwrap();
    assert!(!format!("{:?}", lease.value).contains(lease.value.token.expose()));
}
