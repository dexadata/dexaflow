//! Snowflake: key pair JWT and the OAuth refresh token grant. A
//! programmatic access token is a [`crate::StaticToken`].

use std::fmt;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use aws_lc_rs::digest::{SHA256, digest};
use aws_lc_rs::encoding::{AsDer, PublicKeyX509Der};
use aws_lc_rs::rand::SystemRandom;
use aws_lc_rs::signature::{KeyPair, RSA_PKCS1_SHA256, RsaKeyPair};
use base64::Engine;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use tokio::sync::Mutex;

use crate::cache::{Expiring, Fetch, FetchFuture};
use crate::oauth::{Bearer, https_host, post_token};
use crate::{Error, SecretSource, SecretString};

/// The header that tells the Snowflake SQL API which kind of token the
/// bearer is.
pub const TOKEN_TYPE_HEADER: &str = "X-Snowflake-Authorization-Token-Type";

/// The longest life Snowflake accepts for a key pair JWT.
pub const MAX_JWT_LIFETIME: Duration = Duration::from_hours(1);

/// The kind of a Snowflake bearer token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TokenType {
    /// A JWT signed with the user's key pair.
    KeypairJwt,
    /// An OAuth access token.
    OAuth,
    /// A programmatic access token.
    ProgrammaticAccessToken,
}

impl TokenType {
    /// The value of [`TOKEN_TYPE_HEADER`].
    #[must_use]
    pub const fn header_value(self) -> &'static str {
        match self {
            Self::KeypairJwt => "KEYPAIR_JWT",
            Self::OAuth => "OAUTH",
            Self::ProgrammaticAccessToken => "PROGRAMMATIC_ACCESS_TOKEN",
        }
    }
}

/// The account part of a key pair JWT's claims: the account identifier
/// uppercased, without the region and cloud of a locator URL
/// (`xy12345.us-east-2.aws` becomes `XY12345`) and without the
/// `.snowflakecomputing.com` host. An organization form
/// (`myorg-myaccount`) is kept whole.
#[must_use]
pub fn normalize_account(account: &str) -> String {
    let a = account.trim();
    let a = a.strip_prefix("https://").unwrap_or(a);
    let a = a.split('.').next().unwrap_or(a);
    a.to_ascii_uppercase()
}

/// A key pair JWT for the Snowflake SQL API, signed locally with the user's
/// RSA private key (PKCS#8 or PKCS#1 PEM, unencrypted). The key is read
/// from its source at every fetch, so a rotated key file is used at the
/// next refresh; Snowflake's second public key slot lets both work during
/// the rotation.
pub struct SnowflakeKeyPair {
    account: String,
    user: String,
    key: SecretSource,
    lifetime: Duration,
}

impl fmt::Debug for SnowflakeKeyPair {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SnowflakeKeyPair")
            .field("account", &self.account)
            .field("user", &self.user)
            .field("key", &self.key)
            .field("lifetime", &self.lifetime)
            .finish()
    }
}

const KEY_PAIR: &str = "snowflake_key_pair";

impl SnowflakeKeyPair {
    /// A key pair JWT for `user` of `account`, with the private key from
    /// `key`, living [`MAX_JWT_LIFETIME`] minus one minute.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] for an empty account or user.
    pub fn new(account: &str, user: &str, key: SecretSource) -> Result<Self, Error> {
        let account = normalize_account(account);
        if account.is_empty() {
            return Err(Error::invalid(KEY_PAIR, "the account is empty"));
        }
        if user.trim().is_empty() {
            return Err(Error::invalid(KEY_PAIR, "the user is empty"));
        }
        Ok(Self {
            account,
            user: user.trim().to_ascii_uppercase(),
            key,
            lifetime: Duration::from_mins(59),
        })
    }

    /// JWTs live `lifetime`.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] for zero or more than [`MAX_JWT_LIFETIME`].
    pub fn with_lifetime(mut self, lifetime: Duration) -> Result<Self, Error> {
        if lifetime.is_zero() || lifetime > MAX_JWT_LIFETIME {
            return Err(Error::invalid(
                KEY_PAIR,
                "the JWT lifetime must be more than zero and one hour at most",
            ));
        }
        self.lifetime = lifetime;
        Ok(self)
    }

    /// The public key fingerprint Snowflake shows in
    /// `RSA_PUBLIC_KEY_FP` (`SHA256:` and the base64 of the SHA-256 of the
    /// DER public key), for the key the source holds now.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the key cannot be read or parsed.
    pub async fn fingerprint(&self) -> Result<String, Error> {
        let pair = self.key_pair().await?;
        fingerprint(&pair)
    }

    async fn key_pair(&self) -> Result<RsaKeyPair, Error> {
        let pem = self.key.read(KEY_PAIR).await?;
        parse_private_key(&pem)
    }

    /// The JWT, issued at `now`.
    fn jwt(&self, pair: &RsaKeyPair, now: SystemTime) -> Result<(SecretString, SystemTime), Error> {
        let iat = now
            .duration_since(UNIX_EPOCH)
            .map_err(|_| Error::invalid(KEY_PAIR, "the clock is before 1970"))?
            .as_secs();
        let exp = iat + self.lifetime.as_secs();
        let qualified = format!("{}.{}", self.account, self.user);
        let claims = serde_json::json!({
            "iss": format!("{qualified}.{}", fingerprint(pair)?),
            "sub": qualified,
            "iat": iat,
            "exp": exp,
        });
        let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
        let payload = URL_SAFE_NO_PAD.encode(claims.to_string());
        let signing_input = format!("{header}.{payload}");
        let mut sig = vec![0; pair.public_modulus_len()];
        pair.sign(
            &RSA_PKCS1_SHA256,
            &SystemRandom::new(),
            signing_input.as_bytes(),
            &mut sig,
        )
        .map_err(|_| Error::invalid(KEY_PAIR, "the private key cannot sign"))?;
        let jwt = format!("{signing_input}.{}", URL_SAFE_NO_PAD.encode(sig));
        Ok((
            SecretString::new(jwt),
            UNIX_EPOCH + Duration::from_secs(exp),
        ))
    }
}

impl Fetch for SnowflakeKeyPair {
    type Output = Bearer;

    fn kind(&self) -> &'static str {
        KEY_PAIR
    }

    fn fetch(&self) -> FetchFuture<'_, Bearer> {
        Box::pin(async move {
            let pair = self.key_pair().await?;
            let (token, expires_at) = self.jwt(&pair, SystemTime::now())?;
            Ok(Expiring {
                value: Bearer {
                    token,
                    token_type: Some(TokenType::KeypairJwt),
                },
                expires_at: Some(expires_at),
            })
        })
    }
}

fn fingerprint(pair: &RsaKeyPair) -> Result<String, Error> {
    let der: PublicKeyX509Der<'_> = pair
        .public_key()
        .as_der()
        .map_err(|_| Error::invalid(KEY_PAIR, "the public key cannot be encoded"))?;
    Ok(format!(
        "SHA256:{}",
        STANDARD.encode(digest(&SHA256, der.as_ref()))
    ))
}

/// Parses an unencrypted RSA private key in PEM.
fn parse_private_key(pem: &SecretString) -> Result<RsaKeyPair, Error> {
    let text = pem.expose().trim();
    let (label, body) = pem_body(text)
        .ok_or_else(|| Error::invalid(KEY_PAIR, "the private key is not a PEM block"))?;
    let der = STANDARD
        .decode(body)
        .map_err(|_| Error::invalid(KEY_PAIR, "the private key's PEM body is not base64"))?;
    match label {
        "PRIVATE KEY" => RsaKeyPair::from_pkcs8(&der)
            .map_err(|e| Error::invalid(KEY_PAIR, format!("the PKCS#8 key is refused: {e}"))),
        "RSA PRIVATE KEY" => RsaKeyPair::from_der(&der)
            .map_err(|e| Error::invalid(KEY_PAIR, format!("the PKCS#1 key is refused: {e}"))),
        "ENCRYPTED PRIVATE KEY" => Err(Error::invalid(
            KEY_PAIR,
            "encrypted private keys are not supported; store the key unencrypted in the secret (openssl pkcs8 -topk8 -nocrypt)",
        )),
        _ => Err(Error::invalid(
            KEY_PAIR,
            "the PEM block is not an RSA private key",
        )),
    }
}

/// The label and the base64 body (whitespace removed) of one PEM block.
fn pem_body(text: &str) -> Option<(&str, String)> {
    let rest = text.strip_prefix("-----BEGIN ")?;
    let (label, rest) = rest.split_once("-----")?;
    let end = format!("-----END {label}-----");
    let (body, _) = rest.split_once(end.as_str())?;
    Some((label, body.chars().filter(|c| !c.is_whitespace()).collect()))
}

/// Snowflake OAuth: the refresh token grant at the account's
/// `/oauth/token-request`. A refresh token the answer rotates is kept for
/// the next grant; a client secret in a file is read again at every grant.
pub struct SnowflakeOAuth {
    http: reqwest::Client,
    url: String,
    client_id: String,
    client_secret: SecretSource,
    refresh_token: SecretSource,
    rotated: Mutex<Option<SecretString>>,
}

impl fmt::Debug for SnowflakeOAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SnowflakeOAuth")
            .field("url", &self.url)
            .field("client_id", &self.client_id)
            .field("client_secret", &self.client_secret)
            .field("refresh_token", &self.refresh_token)
            .finish_non_exhaustive()
    }
}

const OAUTH: &str = "snowflake_oauth";

impl SnowflakeOAuth {
    /// The refresh token grant for the account at `account_host`
    /// (`myorg-myaccount.snowflakecomputing.com`, with or without
    /// `https://`).
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] for an empty host or client id.
    pub fn new(
        account_host: &str,
        client_id: &str,
        client_secret: SecretSource,
        refresh_token: SecretSource,
    ) -> Result<Self, Error> {
        let host = https_host(OAUTH, account_host)?;
        if client_id.is_empty() {
            return Err(Error::invalid(OAUTH, "the client id is empty"));
        }
        Ok(Self {
            http: crate::oauth::token_client(
                crate::TOKEN_CONNECT_TIMEOUT,
                crate::TOKEN_REQUEST_TIMEOUT,
            ),
            url: format!("https://{host}/oauth/token-request"),
            client_id: client_id.to_owned(),
            client_secret,
            refresh_token,
            rotated: Mutex::new(None),
        })
    }

    /// Posts to `url` instead (a test server).
    #[must_use]
    pub fn with_token_url(mut self, url: &str) -> Self {
        url.clone_into(&mut self.url);
        self
    }
}

impl Fetch for SnowflakeOAuth {
    type Output = Bearer;

    fn kind(&self) -> &'static str {
        OAUTH
    }

    fn fetch(&self) -> FetchFuture<'_, Bearer> {
        Box::pin(async move {
            let mut rotated = self.rotated.lock().await;
            let refresh = match rotated.as_ref() {
                Some(r) => r.clone(),
                None => self.refresh_token.read(OAUTH).await?,
            };
            let secret = self.client_secret.read(OAUTH).await?;
            let form = [
                ("grant_type", "refresh_token".to_owned()),
                ("refresh_token", refresh.expose().to_owned()),
            ];
            let t = post_token(
                OAUTH,
                &self.http,
                &self.url,
                &form,
                Some((self.client_id.as_str(), &secret)),
            )
            .await?;
            if let Some(next) = t.refresh_token {
                *rotated = Some(next);
            }
            Ok(Expiring {
                value: Bearer {
                    token: t.access_token,
                    token_type: Some(TokenType::OAuth),
                },
                expires_at: t.expires_at,
            })
        })
    }
}
