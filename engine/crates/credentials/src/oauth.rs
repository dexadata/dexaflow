//! Bearer tokens: a static token, and the OAuth client credentials grant
//! (Databricks OAuth M2M, Microsoft Entra service principals).

use std::fmt;
use std::time::{Duration, SystemTime};

use serde::Deserialize;
use serde_json::Value;

use crate::cache::{Expiring, Fetch, FetchFuture};
use crate::snowflake::TokenType;
use crate::{Error, SecretSource, SecretString};

/// How long a token request may take to connect.
pub const TOKEN_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a whole token request may take.
pub const TOKEN_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// A client of the token endpoints that connects within `connect` and
/// finishes within `total` ([`TOKEN_CONNECT_TIMEOUT`] and
/// [`TOKEN_REQUEST_TIMEOUT`] by default). The cache's fetch timeout bounds
/// a fetch above these.
pub(crate) fn token_client(connect: Duration, total: Duration) -> reqwest::Client {
    reqwest::Client::builder()
        .connect_timeout(connect)
        .timeout(total)
        .build()
        .unwrap_or_default()
}

/// A bearer token, with the Snowflake token type when the SQL API needs one.
#[derive(Clone, PartialEq, Eq)]
pub struct Bearer {
    /// The token.
    pub token: SecretString,
    /// The value of the `X-Snowflake-Authorization-Token-Type` header, for
    /// Snowflake; `None` elsewhere.
    pub token_type: Option<TokenType>,
}

impl Bearer {
    /// Adds the `Authorization` header (marked sensitive, so the client
    /// never logs it) and the Snowflake token type header when there is one.
    pub fn apply(&self, req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        let req = req.bearer_auth(self.token.expose());
        match self.token_type {
            Some(t) => req.header(crate::TOKEN_TYPE_HEADER, t.header_value()),
            None => req,
        }
    }
}

impl fmt::Debug for Bearer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Bearer")
            .field("token", &self.token)
            .field("token_type", &self.token_type)
            .finish()
    }
}

/// A token that does not expire on its own: a Snowflake programmatic access
/// token, a Databricks personal access token. Read from its source at every
/// fetch, so a file that holds it can be rotated.
pub struct StaticToken {
    kind: &'static str,
    source: SecretSource,
    token_type: Option<TokenType>,
    reread_every: Option<Duration>,
}

impl StaticToken {
    /// A token of `kind` read from `source`.
    #[must_use]
    pub const fn new(kind: &'static str, source: SecretSource) -> Self {
        Self {
            kind,
            source,
            token_type: None,
            reread_every: None,
        }
    }

    /// A Snowflake programmatic access token.
    #[must_use]
    pub const fn snowflake_pat(source: SecretSource) -> Self {
        Self {
            kind: "snowflake_pat",
            source,
            token_type: Some(TokenType::ProgrammaticAccessToken),
            reread_every: None,
        }
    }

    /// Reads the source again every `every` even without a 401, so a
    /// rotated file is used before the old token is revoked.
    #[must_use]
    pub const fn reread_every(mut self, every: Duration) -> Self {
        self.reread_every = Some(every);
        self
    }
}

impl fmt::Debug for StaticToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StaticToken")
            .field("kind", &self.kind)
            .field("source", &self.source)
            .finish_non_exhaustive()
    }
}

impl Fetch for StaticToken {
    type Output = Bearer;

    fn kind(&self) -> &'static str {
        self.kind
    }

    fn fetch(&self) -> FetchFuture<'_, Bearer> {
        Box::pin(async move {
            let token = self.source.read(self.kind).await?;
            Ok(Expiring {
                value: Bearer {
                    token,
                    token_type: self.token_type,
                },
                expires_at: self.reread_every.map(|d| SystemTime::now() + d),
            })
        })
    }
}

/// How the client authenticates to the token endpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientAuth {
    /// HTTP basic, `client_id:client_secret` (Databricks, Snowflake).
    Basic,
    /// `client_id` and `client_secret` in the form body (Entra).
    Body,
}

/// The OAuth client credentials grant.
pub struct ClientCredentials {
    kind: &'static str,
    http: reqwest::Client,
    url: String,
    client_id: String,
    secret: SecretSource,
    scope: Option<String>,
    auth: ClientAuth,
}

impl fmt::Debug for ClientCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientCredentials")
            .field("kind", &self.kind)
            .field("url", &self.url)
            .field("client_id", &self.client_id)
            .field("secret", &self.secret)
            .field("scope", &self.scope)
            .finish_non_exhaustive()
    }
}

impl ClientCredentials {
    /// Databricks OAuth M2M for a service principal: the workspace's
    /// `/oidc/v1/token` with the `all-apis` scope. `host` is the workspace
    /// host, with or without `https://`.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] for an empty host or client id, or a host with a
    /// path or a scheme other than https.
    pub fn databricks(host: &str, client_id: &str, secret: SecretSource) -> Result<Self, Error> {
        const KIND: &str = "databricks_oauth_m2m";
        let host = https_host(KIND, host)?;
        Self::new(
            KIND,
            format!("https://{host}/oidc/v1/token"),
            client_id,
            secret,
            Some("all-apis".to_owned()),
            ClientAuth::Basic,
        )
    }

    /// A Microsoft Entra service principal: the tenant's v2.0 token
    /// endpoint with `scope` (`https://storage.azure.com/.default` for
    /// `OneLake` and Blob storage).
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] for an empty tenant, client id or scope, or a
    /// tenant that is not a plain name or id.
    pub fn entra(
        tenant: &str,
        client_id: &str,
        secret: SecretSource,
        scope: &str,
    ) -> Result<Self, Error> {
        const KIND: &str = "entra_client_credentials";
        if tenant.is_empty()
            || !tenant
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '.' | '_'))
        {
            return Err(Error::invalid(
                KIND,
                "the tenant must be a tenant id or domain",
            ));
        }
        if scope.is_empty() {
            return Err(Error::invalid(KIND, "the scope is empty"));
        }
        Self::new(
            KIND,
            format!("https://login.microsoftonline.com/{tenant}/oauth2/v2.0/token"),
            client_id,
            secret,
            Some(scope.to_owned()),
            ClientAuth::Body,
        )
    }

    fn new(
        kind: &'static str,
        url: String,
        client_id: &str,
        secret: SecretSource,
        scope: Option<String>,
        auth: ClientAuth,
    ) -> Result<Self, Error> {
        if client_id.is_empty() {
            return Err(Error::invalid(kind, "the client id is empty"));
        }
        Ok(Self {
            kind,
            http: token_client(TOKEN_CONNECT_TIMEOUT, TOKEN_REQUEST_TIMEOUT),
            url,
            client_id: client_id.to_owned(),
            secret,
            scope,
            auth,
        })
    }

    /// Posts to `url` instead of the service's token endpoint (a private
    /// link, a test server).
    #[must_use]
    pub fn with_token_url(mut self, url: &str) -> Self {
        url.clone_into(&mut self.url);
        self
    }

    /// Connects within `connect` and finishes a token request within
    /// `total`, instead of [`TOKEN_CONNECT_TIMEOUT`] and
    /// [`TOKEN_REQUEST_TIMEOUT`].
    #[must_use]
    pub fn with_timeouts(mut self, connect: Duration, total: Duration) -> Self {
        self.http = token_client(connect, total);
        self
    }

    /// Sends with `http` (a timeout, a proxy).
    #[must_use]
    pub fn with_client(mut self, http: reqwest::Client) -> Self {
        self.http = http;
        self
    }
}

impl Fetch for ClientCredentials {
    type Output = Bearer;

    fn kind(&self) -> &'static str {
        self.kind
    }

    fn fetch(&self) -> FetchFuture<'_, Bearer> {
        Box::pin(async move {
            let secret = self.secret.read(self.kind).await?;
            let mut form = vec![("grant_type", "client_credentials".to_owned())];
            if let Some(s) = &self.scope {
                form.push(("scope", s.clone()));
            }
            let basic = match self.auth {
                ClientAuth::Basic => Some((self.client_id.as_str(), &secret)),
                ClientAuth::Body => {
                    form.push(("client_id", self.client_id.clone()));
                    form.push(("client_secret", secret.expose().to_owned()));
                    None
                }
            };
            let t = post_token(self.kind, &self.http, &self.url, &form, basic).await?;
            Ok(Expiring {
                value: Bearer {
                    token: t.access_token,
                    token_type: None,
                },
                expires_at: t.expires_at,
            })
        })
    }
}

/// A token endpoint's answer.
pub(crate) struct Granted {
    pub(crate) access_token: SecretString,
    pub(crate) refresh_token: Option<SecretString>,
    pub(crate) expires_at: Option<SystemTime>,
}

#[derive(Deserialize)]
struct TokenBody {
    access_token: Option<SecretString>,
    #[serde(default)]
    refresh_token: Option<SecretString>,
    #[serde(default)]
    expires_in: Option<Value>,
}

/// Posts a form to a token endpoint and reads the token.
pub(crate) async fn post_token(
    kind: &'static str,
    http: &reqwest::Client,
    url: &str,
    form: &[(&str, String)],
    basic: Option<(&str, &SecretString)>,
) -> Result<Granted, Error> {
    let body = form_urlencoded::Serializer::new(String::new())
        .extend_pairs(form.iter().map(|(k, v)| (*k, v.as_str())))
        .finish();
    let mut req = http
        .post(url)
        .header("content-type", "application/x-www-form-urlencoded")
        .header("accept", "application/json")
        .body(body);
    if let Some((id, secret)) = basic {
        req = req.basic_auth(id, Some(secret.expose()));
    }
    let sent_at = SystemTime::now();
    let resp = req.send().await.map_err(|e| transport(kind, &e))?;
    let status = resp.status().as_u16();
    let bytes = resp.bytes().await.map_err(|e| transport(kind, &e))?;
    if !(200..300).contains(&status) {
        return Err(refusal(kind, status, &bytes));
    }
    let parsed: TokenBody = serde_json::from_slice(&bytes).map_err(|_| {
        Error::invalid(
            kind,
            "the token endpoint answered something that is not a token",
        )
    })?;
    let access_token = parsed
        .access_token
        .filter(|t| !t.expose().is_empty())
        .ok_or_else(|| {
            Error::invalid(kind, "the token endpoint answered without an access_token")
        })?;
    let expires_at = parsed
        .expires_in
        .as_ref()
        .and_then(seconds)
        .map(|s| sent_at + Duration::from_secs(s));
    Ok(Granted {
        access_token,
        refresh_token: parsed.refresh_token,
        expires_at,
    })
}

/// `expires_in` as a number or a numeric string (Entra v1 sends a string).
fn seconds(v: &Value) -> Option<u64> {
    match v {
        Value::Number(n) => n.as_u64(),
        Value::String(s) => s.parse().ok(),
        _ => None,
    }
}

/// A failed send, classified without the error's text (which may hold the
/// URL and, through a proxy, more).
pub(crate) fn transport(kind: &'static str, e: &reqwest::Error) -> Error {
    let reason = if e.is_timeout() {
        "timeout"
    } else if e.is_connect() {
        "connection failed"
    } else {
        "request failed"
    };
    Error::unavailable(kind, reason)
}

/// A non 2xx answer: 429 and 5xx may pass, the rest is a refusal. Only a
/// plain OAuth `error` code is kept from the body.
pub(crate) fn refusal(kind: &'static str, status: u16, body: &[u8]) -> Error {
    if status == 408 || status == 429 || status >= 500 {
        return Error::unavailable(kind, format!("HTTP {status}"));
    }
    let code = serde_json::from_slice::<Value>(body)
        .ok()
        .and_then(|v| v.get("error").and_then(Value::as_str).map(str::to_owned))
        .filter(|c| {
            !c.is_empty()
                && c.len() <= 64
                && c.chars()
                    .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '.'))
        });
    Error::Refused {
        provider: kind,
        status,
        code,
    }
}

/// A bare host from `host`, which may start with `https://` and end with
/// `/`.
pub(crate) fn https_host<'a>(kind: &'static str, host: &'a str) -> Result<&'a str, Error> {
    let bare = host.strip_prefix("https://").unwrap_or(host);
    let bare = bare.strip_suffix('/').unwrap_or(bare);
    if bare.is_empty() {
        return Err(Error::invalid(kind, "the host is empty"));
    }
    if bare.contains("://") || bare.contains('/') || bare.contains('@') {
        return Err(Error::invalid(
            kind,
            "the host must be a host name, with https:// at most",
        ));
    }
    Ok(bare)
}
