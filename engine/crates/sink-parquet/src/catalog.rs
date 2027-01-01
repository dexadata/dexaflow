//! The Iceberg REST catalog as the table pointer (ADR 0127, amendment of
//! 2026-12-30).
//!
//! With a catalog the sink never writes a metadata file itself: the
//! catalog's commit endpoint is the compare and set. Each commit carries
//! `assert-table-uuid` and `assert-ref-snapshot-id` on `main` with the
//! snapshot the precondition was checked against, and the updates that
//! turn the table the plan saw into the one the sink built: the new
//! snapshot, the `main` ref, the sink head in the table properties and,
//! when the engine owns maintenance, the expired snapshots.
//!
//! A 409 is a lost race. A 500, 502 or 504, a timeout or a connection
//! lost after the request was sent leave the commit state unknown, so the
//! pointer reports a lost race too: the sink then reloads the table and
//! looks for its commit id before it tries again, which is the read back
//! the amendment asks for. A 429 or 503 is the catalog saying it did
//! nothing; it is answered the same way, after a pause.
//!
//! Tokens and secrets never leave this module: no error, log line or
//! `Debug` output carries them.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use dexaflow_engine_core::Error;
use futures::future::BoxFuture;
use reqwest::{Method, StatusCode};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::iceberg::metadata::{COMMIT_ID, CURSOR, CURSOR_SHA256, TableMetadata};
use crate::iceberg::schema::TableSchema;
use crate::pointer::{Head, TablePointer};
use crate::profile::{CatalogKind, LocationRule};

/// Who expires snapshots and removes the files they no longer name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Maintenance {
    /// The engine: its commits expire snapshots past the retention and its
    /// sweep deletes what no kept snapshot names. The catalog must not run
    /// its own expiry or orphan removal on the table.
    #[default]
    Engine,
    /// The catalog (or its operator): the engine never expires a snapshot
    /// and never deletes a file under the table that a published snapshot
    /// may name.
    Catalog,
}

/// Where a table the plan creates is put.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TableLocation {
    /// At the location the sink connection and path name, given in the
    /// create.
    #[default]
    Sink,
    /// Where the catalog chooses: the create gives none, and every task
    /// after the plan writes under the location the catalog records.
    Catalog,
}

/// How the sink proves who it is to the catalog.
#[derive(Clone, Default)]
pub enum CatalogAuth {
    /// No credential (a catalog on a private network or in a test).
    #[default]
    None,
    /// A bearer token used as is.
    Token(String),
    /// The `OAuth2` client credentials grant, against `server_uri` or the
    /// catalog's own `v1/oauth/tokens`.
    ClientCredentials {
        /// The client id.
        client_id: String,
        /// The client secret.
        client_secret: String,
        /// The scope asked for, `catalog` when absent.
        scope: Option<String>,
        /// The token endpoint, when it is not the catalog's.
        server_uri: Option<String>,
    },
    /// AWS Signature Version 4 on every request (AWS Glue, Amazon S3
    /// Tables).
    SigV4 {
        /// The signing name: `glue` or `s3tables`.
        service: String,
        /// The region the endpoint is in.
        region: String,
        /// Where the keys come from: the connection's own, or the pod's
        /// (web identity, container or instance credentials).
        credentials: object_store::aws::AwsCredentialProvider,
    },
}

impl fmt::Debug for CatalogAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::None => f.write_str("None"),
            Self::Token(_) => f.write_str("Token(<redacted>)"),
            Self::ClientCredentials {
                client_id,
                scope,
                server_uri,
                ..
            } => f
                .debug_struct("ClientCredentials")
                .field("client_id", client_id)
                .field("client_secret", &"<redacted>")
                .field("scope", scope)
                .field("server_uri", server_uri)
                .finish(),
            Self::SigV4 {
                service, region, ..
            } => f
                .debug_struct("SigV4")
                .field("service", service)
                .field("region", region)
                .finish_non_exhaustive(),
        }
    }
}

/// An Iceberg REST catalog and the table in it that a sink publishes.
#[derive(Debug, Clone)]
pub struct CatalogConfig {
    /// The catalog's base URI, without `/v1`.
    pub uri: String,
    /// The warehouse asked for in `GET /v1/config`.
    pub warehouse: Option<String>,
    /// The credential.
    pub auth: CatalogAuth,
    /// The table's namespace, one level per element.
    pub namespace: Vec<String>,
    /// The table's name in its namespace.
    pub table: String,
    /// Who expires snapshots and removes files.
    pub maintenance: Maintenance,
    /// Roots to trust besides the system ones, as PEM text.
    pub root_pem: Option<String>,
    /// The time one request may take, connection included.
    pub timeout: Duration,
    /// The catalog's profile: what it accepts (#3194).
    pub profile: CatalogKind,
    /// Where a table the plan creates is put.
    pub location: TableLocation,
    /// Whether the data files are written with storage credentials the
    /// catalog vends (`X-Iceberg-Access-Delegation: vended-credentials`),
    /// renewed before they expire, instead of the sink connection's.
    pub vended_credentials: bool,
    /// The age past which the catalog may remove a file under the table
    /// that no snapshot names: the profile's default, or what the
    /// connection sets for a table configured otherwise. The sink then
    /// publishes no file or manifest older than half of it.
    pub unreferenced_after: Option<Duration>,
    /// Headers every request carries besides the credential, such as
    /// `BigLake`'s `x-goog-user-project`. Never a secret: they may appear
    /// in errors.
    pub headers: Vec<(String, String)>,
}

impl CatalogConfig {
    /// A catalog at `uri` and a table `name` in `namespace`, with no
    /// credential and a 30 s request timeout.
    #[must_use]
    pub fn new(uri: &str, namespace: Vec<String>, table: &str) -> Self {
        Self {
            uri: uri.trim_end_matches('/').to_owned(),
            warehouse: None,
            auth: CatalogAuth::None,
            namespace,
            table: table.to_owned(),
            maintenance: Maintenance::Engine,
            root_pem: None,
            timeout: Duration::from_secs(30),
            profile: CatalogKind::detect(uri),
            location: if CatalogKind::detect(uri).profile().location == LocationRule::CatalogChooses
            {
                TableLocation::Catalog
            } else {
                TableLocation::Sink
            },
            vended_credentials: false,
            unreferenced_after: CatalogKind::detect(uri)
                .profile()
                .removes_unreferenced_after,
            headers: Vec::new(),
        }
    }
}

/// Answers in a row that left the commit state unknown or the catalog
/// unavailable before the pointer gives up with a storage error the task
/// may retry.
const UNKNOWN_MAX: u32 = 8;

/// The longest pause between two commits after an unavailable catalog.
const BACKOFF_MAX: Duration = Duration::from_secs(8);

/// Characters a path segment carries unencoded (RFC 3986 unreserved).
fn encode_segment(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(char::from(b));
        } else {
            use std::fmt::Write as _;
            let _ = write!(out, "%{b:02X}");
        }
    }
    out
}

/// `application/x-www-form-urlencoded` of one value.
fn encode_form(s: &str) -> String {
    encode_segment(s)
}

/// The answer of a token endpoint.
#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
    #[serde(default)]
    expires_in: Option<u64>,
}

/// A token and when to fetch the next one.
struct Token {
    value: String,
    renew_at: Instant,
}

/// What the catalog's configuration says about it.
#[derive(Debug, Clone, Default)]
struct Settings {
    prefix: Option<String>,
    endpoints: Option<Vec<String>>,
}

/// The pointer kept by an Iceberg REST catalog.
pub(crate) struct RestPointer {
    client: reqwest::Client,
    config: CatalogConfig,
    location: String,
    /// The URI of the sink store's root, under which a table the catalog
    /// places must lie when the sink connection's credentials write it.
    store_url: Option<String>,
    settings: tokio::sync::OnceCell<Settings>,
    token: Mutex<Option<Token>>,
    unknown: AtomicU32,
}

/// A catalog answer the pointer acts on.
enum Answer {
    Ok(Value),
    NotFound,
    Conflict,
    /// A 500, 502 or 504, a timeout, or a request whose answer was lost.
    Unknown(String),
    /// A 429 or 503: nothing was done.
    Unavailable(String),
    /// Any other answer: the catalog refused the request.
    Refused(String),
}

/// The error body of the REST specification.
#[derive(Deserialize)]
struct ErrorBody {
    error: ErrorModel,
}

#[derive(Deserialize)]
struct ErrorModel {
    #[serde(default)]
    message: String,
    #[serde(default, rename = "type")]
    kind: String,
}

/// The 63 bit number that names a catalog metadata file for the sink's own
/// file names (a manifest list per commit and base).
fn version_of(location: &str) -> u64 {
    use sha2::{Digest, Sha256};
    let d = Sha256::digest(location.as_bytes());
    let mut b = [0u8; 8];
    b.copy_from_slice(&d[..8]);
    u64::from_be_bytes(b) >> 1
}

/// The string properties of one object.
fn strings(v: &Value) -> BTreeMap<String, String> {
    v.as_object().map_or_else(BTreeMap::new, |o| {
        o.iter()
            .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_owned())))
            .collect()
    })
}

/// The vended storage properties of a `LoadTableResult` or a
/// `LoadCredentialsResponse` for files under `location`.
fn storage_properties(v: &Value, location: &str) -> Option<BTreeMap<String, String>> {
    let best = v
        .get("storage-credentials")
        .and_then(Value::as_array)
        .and_then(|creds| {
            creds
                .iter()
                .filter_map(|c| Some((c.get("prefix")?.as_str()?, c.get("config")?)))
                .filter(|(prefix, _)| location.starts_with(prefix.trim_end_matches('/')))
                .max_by_key(|(prefix, _)| prefix.len())
                .map(|(_, config)| strings(config))
        });
    best.or_else(|| v.get("config").map(strings))
        .filter(|m| !m.is_empty())
}

impl RestPointer {
    /// A pointer for the table of `config`, whose data the sink writes
    /// under `location`.
    pub(crate) fn new(
        config: CatalogConfig,
        location: &str,
        store_url: Option<String>,
    ) -> Result<Self, Error> {
        let mut builder = reqwest::Client::builder()
            .timeout(config.timeout)
            .connect_timeout(config.timeout.min(Duration::from_secs(10)));
        if let Some(pem) = &config.root_pem {
            let certs = reqwest::Certificate::from_pem_bundle(pem.as_bytes()).map_err(|_| {
                Error::Invalid("the catalog's root certificates are not PEM".into())
            })?;
            for c in certs {
                builder = builder.add_root_certificate(c);
            }
        }
        let client = builder
            .build()
            .map_err(|e| Error::Invalid(format!("catalog client: {e}")))?;
        if config.namespace.is_empty() || config.table.is_empty() {
            return Err(Error::Invalid(
                "a catalog table needs a namespace and a name".into(),
            ));
        }
        config.profile.profile().check_config(&config)?;
        Ok(Self {
            client,
            config,
            location: location.trim_end_matches('/').to_owned(),
            store_url,
            settings: tokio::sync::OnceCell::new(),
            token: Mutex::new(None),
            unknown: AtomicU32::new(0),
        })
    }

    pub(crate) fn maintenance(&self) -> Maintenance {
        self.config.maintenance
    }

    pub(crate) fn config(&self) -> &CatalogConfig {
        &self.config
    }

    fn token_endpoint(&self) -> String {
        match &self.config.auth {
            CatalogAuth::ClientCredentials {
                server_uri: Some(u),
                ..
            } => u.clone(),
            _ => format!("{}/v1/oauth/tokens", self.config.uri),
        }
    }

    /// The bearer token, fetched again when it is about to expire.
    async fn bearer(&self, renew: bool) -> Result<Option<String>, Error> {
        let (client_id, client_secret, scope) = match &self.config.auth {
            CatalogAuth::None | CatalogAuth::SigV4 { .. } => return Ok(None),
            CatalogAuth::Token(t) => return Ok(Some(t.clone())),
            CatalogAuth::ClientCredentials {
                client_id,
                client_secret,
                scope,
                ..
            } => (client_id, client_secret, scope),
        };
        if !renew
            && let Ok(guard) = self.token.lock()
            && let Some(t) = guard.as_ref()
            && Instant::now() < t.renew_at
        {
            return Ok(Some(t.value.clone()));
        }
        let body = format!(
            "grant_type=client_credentials&client_id={}&client_secret={}&scope={}",
            encode_form(client_id),
            encode_form(client_secret),
            encode_form(scope.as_deref().unwrap_or("catalog")),
        );
        let resp = self
            .client
            .post(self.token_endpoint())
            .header("Content-Type", "application/x-www-form-urlencoded")
            .body(body)
            .send()
            .await
            .map_err(|e| Error::store(format!("catalog token: {}", e.without_url())))?;
        let status = resp.status();
        let bytes = resp
            .bytes()
            .await
            .map_err(|e| Error::store(format!("catalog token: {}", e.without_url())))?;
        if !status.is_success() {
            let msg = format!("catalog token request answered {status}");
            return Err(if status.is_server_error() {
                Error::store(msg)
            } else {
                Error::Invalid(msg)
            });
        }
        let t: TokenResponse = serde_json::from_slice(&bytes)
            .map_err(|_| Error::Invalid("catalog token answer is not a token".into()))?;
        // Renew at four fifths of the lifetime, an hour when none is given.
        let life = Duration::from_secs(t.expires_in.unwrap_or(3600));
        let renew_at = Instant::now() + life.mul_f64(0.8);
        if let Ok(mut guard) = self.token.lock() {
            *guard = Some(Token {
                value: t.access_token.clone(),
                renew_at,
            });
        }
        Ok(Some(t.access_token))
    }

    /// One request, with the token renewed once on a 401 or 419.
    async fn call(&self, method: Method, url: &str, body: Option<&Value>) -> Answer {
        let mut renew = false;
        loop {
            let token = match self.bearer(renew).await {
                Ok(t) => t,
                Err(e) => return Answer::Unavailable(e.to_string()),
            };
            let mut req = self.client.request(method.clone(), url);
            for (k, v) in &self.config.headers {
                req = req.header(k.as_str(), v.as_str());
            }
            if self.config.vended_credentials {
                req = req.header("X-Iceberg-Access-Delegation", "vended-credentials");
            }
            if let Some(t) = token {
                req = req.bearer_auth(t);
            }
            let payload = body.map_or_else(String::new, Value::to_string);
            if let CatalogAuth::SigV4 {
                service,
                region,
                credentials,
            } = &self.config.auth
            {
                let Ok(key) = credentials.get_credential().await else {
                    return Answer::Unavailable("catalog: no AWS keys to sign with".into());
                };
                let signed = crate::sigv4::sign(
                    &crate::sigv4::Request {
                        method: method.as_str(),
                        url,
                        body: payload.as_bytes(),
                    },
                    &key,
                    service,
                    region,
                    std::time::SystemTime::now(),
                );
                for (k, v) in signed {
                    req = req.header(k, v);
                }
            }
            if body.is_some() {
                req = req.header("Content-Type", "application/json").body(payload);
            }
            let resp = match req.send().await {
                Ok(r) => r,
                // A request that may have reached the catalog leaves its
                // effect unknown; one that never connected did nothing.
                Err(e) if e.is_connect() => {
                    return Answer::Unavailable(format!("catalog: {}", e.without_url()));
                }
                Err(e) => return Answer::Unknown(format!("catalog: {}", e.without_url())),
            };
            let status = resp.status();
            let bytes = match resp.bytes().await {
                Ok(b) => b,
                Err(e) => return Answer::Unknown(format!("catalog: {}", e.without_url())),
            };
            if (status == StatusCode::UNAUTHORIZED || status.as_u16() == 419)
                && !renew
                && matches!(self.config.auth, CatalogAuth::ClientCredentials { .. })
            {
                renew = true;
                continue;
            }
            return Self::classify(status, &bytes);
        }
    }

    fn classify(status: StatusCode, bytes: &[u8]) -> Answer {
        let describe = || {
            serde_json::from_slice::<ErrorBody>(bytes).map_or_else(
                |_| format!("catalog answered {status}"),
                |b| {
                    format!(
                        "catalog answered {status}: {} {}",
                        b.error.kind, b.error.message
                    )
                },
            )
        };
        match status.as_u16() {
            200..=299 => {
                if bytes.is_empty() {
                    Answer::Ok(Value::Null)
                } else {
                    serde_json::from_slice(bytes)
                        .map_or_else(|_| Answer::Unknown(describe()), Answer::Ok)
                }
            }
            404 => Answer::NotFound,
            409 => Answer::Conflict,
            429 | 503 => Answer::Unavailable(describe()),
            // 500, 502, 504 and any other server error: the catalog may
            // have applied the request.
            s if s >= 500 => Answer::Unknown(describe()),
            _ => Answer::Refused(describe()),
        }
    }

    /// An answer that is not an outcome the caller handles, as an error.
    fn fail(answer: Answer, what: &str) -> Error {
        match answer {
            Answer::Ok(_) => Error::Invalid(format!("{what}: unexpected answer")),
            Answer::Refused(e) => Error::Invalid(format!("{what}: {e}")),
            Answer::NotFound => Error::Invalid(format!("{what}: not found")),
            Answer::Conflict => Error::Invalid(format!("{what}: conflict")),
            Answer::Unknown(e) | Answer::Unavailable(e) => Error::store(format!("{what}: {e}")),
        }
    }

    async fn settings(&self) -> Result<&Settings, Error> {
        self.settings
            .get_or_try_init(|| async {
                let mut url = format!("{}/v1/config", self.config.uri);
                if let Some(w) = &self.config.warehouse {
                    url.push_str("?warehouse=");
                    url.push_str(&encode_form(w));
                }
                match self.call(Method::GET, &url, None).await {
                    Answer::Ok(v) => {
                        let pick = |k: &str| {
                            v.get("overrides")
                                .and_then(|o| o.get(k))
                                .or_else(|| v.get("defaults").and_then(|o| o.get(k)))
                                .and_then(Value::as_str)
                                .map(str::to_owned)
                        };
                        let endpoints = v.get("endpoints").and_then(Value::as_array).map(|a| {
                            a.iter()
                                .filter_map(Value::as_str)
                                .map(str::to_owned)
                                .collect()
                        });
                        Ok(Settings {
                            prefix: pick("prefix"),
                            endpoints,
                        })
                    }
                    other => Err(Self::fail(other, "catalog configuration")),
                }
            })
            .await
    }

    async fn base(&self) -> Result<String, Error> {
        let s = self.settings().await?;
        Ok(match &s.prefix {
            Some(p) if !p.is_empty() => format!("{}/v1/{}", self.config.uri, encode_segment(p)),
            _ => format!("{}/v1", self.config.uri),
        })
    }

    fn namespace_path(&self) -> String {
        encode_segment(&self.config.namespace.join("\u{1f}"))
    }

    async fn table_url(&self) -> Result<String, Error> {
        Ok(format!(
            "{}/namespaces/{}/tables/{}",
            self.base().await?,
            self.namespace_path(),
            encode_segment(&self.config.table)
        ))
    }

    /// The head in a `LoadTableResult` or a `CommitTableResponse`.
    fn head_of(v: &Value) -> Result<Head, Error> {
        let uri = v
            .get("metadata-location")
            .and_then(Value::as_str)
            .ok_or_else(|| Error::Invalid("catalog table has no metadata location".into()))?
            .to_owned();
        let metadata = v
            .get("metadata")
            .ok_or_else(|| Error::Invalid("catalog table has no metadata".into()))?;
        let metadata = TableMetadata::parse(metadata.to_string().as_bytes())?;
        Ok(Head {
            version: version_of(&uri),
            uri,
            metadata,
        })
    }

    async fn load(&self) -> Result<Option<Head>, Error> {
        let url = self.table_url().await?;
        match self.call(Method::GET, &url, None).await {
            Answer::Ok(v) => Self::head_of(&v).map(Some),
            Answer::NotFound => Ok(None),
            other => Err(Self::fail(other, "load table")),
        }
    }

    /// Creates the namespace, a 409 meaning another writer did.
    async fn create_namespace(&self) -> Result<(), Error> {
        let url = format!("{}/namespaces", self.base().await?);
        let body = json!({ "namespace": self.config.namespace, "properties": {} });
        match self.call(Method::POST, &url, Some(&body)).await {
            Answer::Ok(_) | Answer::Conflict => Ok(()),
            other => Err(Self::fail(other, "create namespace")),
        }
    }

    /// The table, created empty with `schema` when the catalog has none.
    /// Runs at plan time, before any data task writes under the location:
    /// a catalog may refuse to create a table at a location that already
    /// holds files.
    pub(crate) async fn ensure(&self, schema: &TableSchema) -> Result<Head, Error> {
        self.config.profile.profile().check_schema(schema)?;
        for _ in 0..UNKNOWN_MAX {
            if let Some(head) = self.load().await? {
                return self.check_created(head, schema);
            }
            if let Some(head) = self.create(schema).await? {
                return self.check_created(head, schema);
            }
        }
        Err(Error::store(
            "the catalog neither created nor served the table",
        ))
    }

    /// Fails unless `head` can take files of `schema` at the sink's
    /// location: the same columns, or the same with new nullable ones.
    fn check_created(&self, head: Head, schema: &TableSchema) -> Result<Head, Error> {
        let Some(current) = head.metadata.schema() else {
            return Err(Error::SchemaMismatch(
                "the catalog table has no current schema".into(),
            ));
        };
        current
            .extend(schema, head.metadata.next_schema_id())
            .map_err(|e| match e {
                Error::SchemaMismatch(m) => {
                    Error::SchemaMismatch(format!("the catalog table cannot take the stream: {m}"))
                }
                other => other,
            })?;
        let at = head.metadata.location.trim_end_matches('/');
        match (self.config.location, self.config.vended_credentials) {
            (TableLocation::Sink, _) if at != self.location => {
                return Err(Error::Invalid(format!(
                    "the catalog table is at {at}, not at {} where the sink writes",
                    self.location
                )));
            }
            // The sink connection's credentials write the files, so the
            // table must be in its store.
            (TableLocation::Catalog, false)
                if !self
                    .store_url
                    .as_deref()
                    .is_some_and(|base| at.starts_with(base)) =>
            {
                return Err(Error::Invalid(format!(
                    "the catalog put the table at {at}, outside the sink connection's store; \
                     use the catalog's vended credentials or a sink connection for that place"
                )));
            }
            _ => {}
        }
        Ok(head)
    }

    /// Creates the empty table. `Ok(None)` when another writer created it
    /// first or the answer was lost: the caller loads it again.
    async fn create(&self, schema: &TableSchema) -> Result<Option<Head>, Error> {
        let mut body = json!({
            "name": self.config.table,
            "schema": schema,
            "partition-spec": { "spec-id": 0, "fields": [] },
            "write-order": { "order-id": 0, "fields": [] },
            "stage-create": false,
            "properties": { "format-version": "2" },
        });
        if self.config.location == TableLocation::Sink {
            body["location"] = json!(self.location);
        }
        let url = format!(
            "{}/namespaces/{}/tables",
            self.base().await?,
            self.namespace_path()
        );
        let mut answer = self.call(Method::POST, &url, Some(&body)).await;
        if matches!(answer, Answer::NotFound) {
            self.create_namespace().await?;
            answer = self.call(Method::POST, &url, Some(&body)).await;
        }
        match answer {
            Answer::Ok(v) => Self::head_of(&v).map(Some),
            Answer::Conflict => Ok(None),
            Answer::Unknown(why) => self.unsure(why, false).await,
            Answer::Unavailable(why) => self.unsure(why, true).await,
            other => Err(Self::fail(other, "create table")),
        }
    }

    /// The requirements and updates that turn `base` into `next`.
    fn commit_body(&self, base: &TableMetadata, next: &TableMetadata) -> Result<Value, Error> {
        let mut updates: Vec<Value> = Vec::new();
        let mut requirements = vec![
            json!({ "type": "assert-table-uuid", "uuid": base.table_uuid }),
            json!({ "type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": base.current_snapshot_id }),
        ];
        // A new column: the schema goes in before the snapshot that names
        // it, and only over the schema the files were stamped against.
        if next.current_schema_id != base.current_schema_id {
            let schema = next.schema().ok_or_else(|| {
                Error::Invalid("the next table metadata has no current schema".into())
            })?;
            // A catalog assigns the id of an added schema itself; -1 names
            // the one this commit adds. The requirements make it the id
            // the files and the snapshot carry.
            let id = if base.schema_by_id(schema.schema_id).is_none() {
                updates.push(json!({
                    "action": "add-schema",
                    "schema": schema,
                    "last-column-id": next.last_column_id,
                }));
                -1
            } else {
                schema.schema_id
            };
            updates.push(json!({ "action": "set-current-schema", "schema-id": id }));
            requirements.push(json!({ "type": "assert-current-schema-id", "current-schema-id": base.current_schema_id }));
            requirements.push(json!({ "type": "assert-last-assigned-field-id", "last-assigned-field-id": base.last_column_id }));
        }
        let known: std::collections::HashSet<i64> =
            base.snapshots.iter().map(|s| s.snapshot_id).collect();
        for s in next
            .snapshots
            .iter()
            .filter(|s| !known.contains(&s.snapshot_id))
        {
            updates.push(json!({ "action": "add-snapshot", "snapshot": s }));
        }
        if self.config.maintenance == Maintenance::Engine {
            let kept: std::collections::HashSet<i64> =
                next.snapshots.iter().map(|s| s.snapshot_id).collect();
            let gone: Vec<i64> = base
                .snapshots
                .iter()
                .map(|s| s.snapshot_id)
                .filter(|id| !kept.contains(id) && Some(*id) != base.current_snapshot_id)
                .collect();
            if !gone.is_empty() {
                updates.push(json!({ "action": "remove-snapshots", "snapshot-ids": gone }));
            }
        }
        if let Some(id) = next.current_snapshot_id
            && Some(id) != base.current_snapshot_id
        {
            updates.push(json!({
                "action": "set-snapshot-ref",
                "ref-name": "main",
                "type": "branch",
                "snapshot-id": id,
            }));
        }
        // Only the sink head's keys are the engine's: a property the
        // catalog or an operator set is never removed.
        let ours = [COMMIT_ID, CURSOR, CURSOR_SHA256];
        let set: BTreeMap<&String, &String> = next
            .properties
            .iter()
            .filter(|(k, v)| base.properties.get(*k) != Some(*v))
            .collect();
        if !set.is_empty() {
            updates.push(json!({ "action": "set-properties", "updates": set }));
        }
        let removed: Vec<&str> = ours
            .iter()
            .copied()
            .filter(|k| base.properties.contains_key(*k) && !next.properties.contains_key(*k))
            .collect();
        if !removed.is_empty() {
            updates.push(json!({ "action": "remove-properties", "removals": removed }));
        }
        if base.table_uuid.is_empty() {
            return Err(Error::Invalid("the catalog table has no uuid".into()));
        }
        Ok(json!({
            "requirements": requirements,
            "updates": updates,
        }))
    }

    /// Counts one more answer that left the state unknown or the catalog
    /// unavailable, pausing before the caller reloads; fails after
    /// [`UNKNOWN_MAX`] in a row.
    async fn unsure(&self, why: String, pause: bool) -> Result<Option<Head>, Error> {
        let n = self.unknown.fetch_add(1, Ordering::Relaxed) + 1;
        if n >= UNKNOWN_MAX {
            self.unknown.store(0, Ordering::Relaxed);
            return Err(Error::store(format!(
                "{why} ({n} catalog answers in a row left the commit unsure)"
            )));
        }
        if pause {
            let wait = Duration::from_millis(250u64.saturating_mul(1 << n.min(6))).min(BACKOFF_MAX);
            tokio::time::sleep(wait).await;
        }
        Ok(None)
    }

    /// The location the catalog records for the table, which the plan
    /// created.
    pub(crate) async fn table_location(&self) -> Result<String, Error> {
        match self.load().await? {
            Some(h) => Ok(h.metadata.location.trim_end_matches('/').to_owned()),
            None => Err(Error::Invalid(
                "the catalog has no such table; the plan of the stream creates it".into(),
            )),
        }
    }

    /// The storage properties the catalog vends for files under
    /// `location`: the entry of `storage-credentials` with the longest
    /// prefix of it, else the `config` of the table. Read from the
    /// credentials endpoint when the catalog lists it, else from a load of
    /// the table. The values are secrets: they never reach an error.
    pub(crate) async fn vended(&self, location: &str) -> Result<BTreeMap<String, String>, Error> {
        let endpoint = "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials";
        let listed = self
            .settings()
            .await?
            .endpoints
            .as_ref()
            .is_some_and(|e| e.iter().any(|x| x == endpoint));
        let url = self.table_url().await?;
        let (url, what) = if listed {
            (format!("{url}/credentials"), "load credentials")
        } else {
            (url, "load table")
        };
        let v = match self.call(Method::GET, &url, None).await {
            Answer::Ok(v) => v,
            other => return Err(Self::fail(other, what)),
        };
        storage_properties(&v, location).ok_or_else(|| {
            Error::Invalid(format!(
                "the catalog vended no storage credentials for the table ({what})"
            ))
        })
    }

    /// Proves the commit path: the configuration answers, the commit
    /// endpoint is listed when the catalog lists endpoints, and, for a
    /// table that exists, a commit with both requirements and no updates
    /// succeeds.
    pub(crate) async fn check(&self) -> Result<(), Error> {
        let s = self.settings().await?;
        if let Some(endpoints) = &s.endpoints {
            let want = "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}";
            if !endpoints.iter().any(|e| e == want) {
                return Err(Error::Invalid(
                    "the catalog does not list the table commit endpoint".into(),
                ));
            }
        }
        let Some(head) = self.load().await? else {
            return Ok(());
        };
        let body = self.commit_body(&head.metadata, &head.metadata)?;
        let url = self.table_url().await?;
        match self.call(Method::POST, &url, Some(&body)).await {
            // A conflict means another writer moved the table between the
            // two calls: the commit path answered, which is what is proven.
            Answer::Ok(_) | Answer::Conflict => Ok(()),
            other => Err(Self::fail(other, "commit check")),
        }
    }
}

impl TablePointer for RestPointer {
    fn current(&self) -> BoxFuture<'_, Result<Option<Head>, Error>> {
        Box::pin(self.load())
    }

    fn swap<'a>(
        &'a self,
        expected: Option<&'a Head>,
        next: &'a TableMetadata,
    ) -> BoxFuture<'a, Result<Option<Head>, Error>> {
        Box::pin(async move {
            // The plan creates the table (`ensure`); a commit never does,
            // so a table dropped since the plan is never recreated by it.
            let Some(base) = expected.map(|h| &h.metadata) else {
                return Err(Error::Invalid(
                    "the catalog has no such table; the plan of the stream creates it".into(),
                ));
            };
            let body = self.commit_body(base, next)?;
            let url = self.table_url().await?;
            match self.call(Method::POST, &url, Some(&body)).await {
                Answer::Ok(v) => {
                    self.unknown.store(0, Ordering::Relaxed);
                    Self::head_of(&v).map(Some)
                }
                Answer::Conflict => {
                    self.unknown.store(0, Ordering::Relaxed);
                    Ok(None)
                }
                Answer::Unknown(why) => self.unsure(why, false).await,
                Answer::Unavailable(why) => self.unsure(why, true).await,
                other => Err(Self::fail(other, "commit")),
            }
        })
    }

    fn announce<'a>(&'a self, _head: &'a Head) -> BoxFuture<'a, ()> {
        // The catalog is the head readers use; there is nothing to repair.
        Box::pin(async {})
    }
}

#[cfg(test)]
mod tests {
    use arrow_schema::{DataType, Field, Schema};
    use dexaflow_engine_core::{CommitId, Generation, LoadMode, StreamRef};
    use serde_json::Value;

    use super::{
        Answer, CatalogAuth, CatalogConfig, Maintenance, RestPointer, UNKNOWN_MAX, encode_segment,
        version_of,
    };
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// A catalog that answers each request with the first route whose
    /// `METHOD /path` prefix matches, and records every request line.
    struct Fake {
        uri: String,
        seen: Arc<Mutex<Vec<String>>>,
    }

    async fn fake(routes: Vec<(&'static str, u16, &'static str)>) -> Fake {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap_or_else(|e| unreachable!("{e}"));
        let addr = listener
            .local_addr()
            .unwrap_or_else(|e| unreachable!("{e}"));
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&seen);
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                // The head, then as much body as it announces.
                let (head, body_start) = loop {
                    let n = sock.read(&mut chunk).await.unwrap_or(0);
                    if n == 0 {
                        break (String::new(), 0);
                    }
                    buf.extend_from_slice(&chunk[..n]);
                    if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        break (String::from_utf8_lossy(&buf[..i]).into_owned(), i + 4);
                    }
                };
                let length = head
                    .lines()
                    .find_map(|l| {
                        l.to_ascii_lowercase()
                            .strip_prefix("content-length:")
                            .map(|v| v.trim().parse::<usize>().unwrap_or(0))
                    })
                    .unwrap_or(0);
                while buf.len() < body_start + length {
                    let n = sock.read(&mut chunk).await.unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                }
                let line = head.lines().next().unwrap_or("").to_owned();
                let target = line
                    .rsplit_once(' ')
                    .map_or(line.as_str(), |(t, _)| t)
                    .to_owned();
                if let Ok(mut l) = log.lock() {
                    l.push(target.clone());
                }
                let (status, body) = routes
                    .iter()
                    .find(|(p, _, _)| target.starts_with(p))
                    .map_or((404, "{}"), |(_, s, b)| (*s, *b));
                let resp = format!(
                    "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        });
        Fake {
            uri: format!("http://{addr}/catalog"),
            seen,
        }
    }

    fn at(uri: &str, auth: CatalogAuth) -> RestPointer {
        let mut c = CatalogConfig::new(uri, vec!["ns".into()], "t");
        c.auth = auth;
        c.timeout = std::time::Duration::from_secs(5);
        RestPointer::new(c, "s3://b/t", None).unwrap_or_else(|e| unreachable!("{e}"))
    }

    fn seen(f: &Fake) -> Vec<String> {
        f.seen.lock().map_or_else(|_| Vec::new(), |l| l.clone())
    }

    #[test]
    fn each_status_is_classified_by_what_the_catalog_may_have_done() {
        let class = |s: u16, body: &[u8]| match RestPointer::classify(
            reqwest::StatusCode::from_u16(s).unwrap_or_else(|e| unreachable!("{e}")),
            body,
        ) {
            Answer::Ok(v) => format!("ok {v}"),
            Answer::NotFound => "not found".into(),
            Answer::Conflict => "conflict".into(),
            Answer::Unavailable(_) => "unavailable".into(),
            Answer::Unknown(_) => "unknown".into(),
            Answer::Refused(_) => "refused".into(),
        };
        assert_eq!(class(200, b""), "ok null");
        assert_eq!(class(200, br#"{"a":1}"#), r#"ok {"a":1}"#);
        assert_eq!(class(200, b"not json"), "unknown");
        assert_eq!(class(204, b""), "ok null");
        assert_eq!(class(404, b""), "not found");
        assert_eq!(class(409, b""), "conflict");
        for s in [429, 503] {
            assert_eq!(class(s, b""), "unavailable", "{s}");
        }
        for s in [500, 501, 502, 504, 599] {
            assert_eq!(class(s, b""), "unknown", "{s}");
        }
        for s in [400, 401, 403, 422] {
            assert_eq!(class(s, b""), "refused", "{s}");
        }
    }

    #[tokio::test]
    async fn the_prefix_of_the_configuration_goes_in_every_table_path() {
        let f = fake(vec![(
            "GET /catalog/v1/config",
            200,
            r#"{"overrides":{"prefix":"wh 1"}}"#,
        )])
        .await;
        let url = at(&f.uri, CatalogAuth::None)
            .table_url()
            .await
            .unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(url, format!("{}/v1/wh%201/namespaces/ns/tables/t", f.uri));
        // An empty prefix is no prefix.
        let f = fake(vec![(
            "GET /catalog/v1/config",
            200,
            r#"{"defaults":{"prefix":""}}"#,
        )])
        .await;
        let url = at(&f.uri, CatalogAuth::None)
            .table_url()
            .await
            .unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(url, format!("{}/v1/namespaces/ns/tables/t", f.uri));
    }

    #[tokio::test]
    async fn a_client_token_is_fetched_once_and_again_only_after_a_401() {
        // Bounded: a retry that never ends must fail the test, not hang it.
        tokio::time::timeout(
            std::time::Duration::from_secs(20),
            token_cache_and_renewal(),
        )
        .await
        .unwrap_or_else(|_| unreachable!("the token calls never ended"));
    }

    async fn token_cache_and_renewal() {
        let f = fake(vec![
            (
                "POST /catalog/v1/oauth/tokens",
                200,
                r#"{"access_token":"t1","token_type":"bearer","expires_in":3600}"#,
            ),
            ("GET /catalog/v1/config", 200, "{}"),
            ("GET /catalog/v1/namespaces/ns/tables/t", 401, "{}"),
        ])
        .await;
        let p = at(
            &f.uri,
            CatalogAuth::ClientCredentials {
                client_id: "id".into(),
                client_secret: "secret".into(),
                scope: None,
                server_uri: None,
            },
        );
        let config = format!("{}/v1/config", f.uri);
        for _ in 0..3 {
            assert!(matches!(
                p.call(reqwest::Method::GET, &config, None).await,
                Answer::Ok(_)
            ));
        }
        let tokens = |f: &Fake| seen(f).iter().filter(|l| l.contains("oauth")).count();
        assert_eq!(tokens(&f), 1, "{:?}", seen(&f));
        // A 401 renews the token once, then the answer stands.
        let table = format!("{}/v1/namespaces/ns/tables/t", f.uri);
        let answer = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            p.call(reqwest::Method::GET, &table, None),
        )
        .await
        .unwrap_or_else(|e| unreachable!("{e}"));
        assert!(matches!(answer, Answer::Refused(_)));
        assert_eq!(tokens(&f), 2, "{:?}", seen(&f));
        // A token endpoint the connection names takes the client secret
        // instead of the catalog's own.
        let named = at(
            &f.uri,
            CatalogAuth::ClientCredentials {
                client_id: "id".into(),
                client_secret: "secret".into(),
                scope: None,
                server_uri: Some(format!("{}/v1/oauth/tokens?idp=1", f.uri)),
            },
        );
        assert!(matches!(
            named.call(reqwest::Method::GET, &config, None).await,
            Answer::Ok(_)
        ));
        assert!(
            seen(&f)
                .iter()
                .any(|l| l.ends_with("/v1/oauth/tokens?idp=1")),
            "{:?}",
            seen(&f)
        );
        // Without client credentials a 401 is final at once.
        let none = at(&f.uri, CatalogAuth::None);
        let before = seen(&f).len();
        let answer = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            none.call(reqwest::Method::GET, &table, None),
        )
        .await
        .unwrap_or_else(|e| unreachable!("{e}"));
        assert!(matches!(answer, Answer::Refused(_)));
        assert_eq!(seen(&f).len(), before + 1);
    }

    #[tokio::test]
    async fn a_catalog_that_never_answered_did_nothing() {
        let listener =
            std::net::TcpListener::bind("127.0.0.1:0").unwrap_or_else(|e| unreachable!("{e}"));
        let addr = listener
            .local_addr()
            .unwrap_or_else(|e| unreachable!("{e}"));
        drop(listener);
        let p = at(&format!("http://{addr}/catalog"), CatalogAuth::None);
        let answer = p
            .call(
                reqwest::Method::GET,
                &format!("http://{addr}/catalog/v1/config"),
                None,
            )
            .await;
        assert!(matches!(answer, Answer::Unavailable(_)));
    }

    #[tokio::test]
    async fn the_commit_turns_unsure_after_eight_unknown_answers_in_a_row() {
        let p = pointer(Maintenance::Engine);
        for i in 1..UNKNOWN_MAX {
            assert!(
                matches!(p.unsure(format!("try {i}"), false).await, Ok(None)),
                "{i}"
            );
        }
        let e = p.unsure("last".into(), false).await;
        assert!(
            matches!(&e, Err(e) if e.to_string().contains("8 catalog answers in a row")),
            "{e:?}"
        );
        // The count starts again after the failure.
        assert!(matches!(p.unsure("again".into(), false).await, Ok(None)));
    }

    #[tokio::test]
    async fn the_commit_check_needs_the_commit_endpoint_and_a_commit_that_answers() {
        let f = fake(vec![(
            "GET /catalog/v1/config",
            200,
            r#"{"endpoints":["GET /v1/{prefix}/namespaces/{namespace}/tables/{table}"]}"#,
        )])
        .await;
        let e = at(&f.uri, CatalogAuth::None).check().await;
        assert!(
            matches!(&e, Err(e) if e.to_string().contains("commit endpoint")),
            "{e:?}"
        );
        // No table yet: the configuration answering is the proof.
        let f = fake(vec![("GET /catalog/v1/config", 200, "{}")]).await;
        assert!(at(&f.uri, CatalogAuth::None).check().await.is_ok());
    }

    #[tokio::test]
    async fn an_unsure_answer_pauses_before_the_reload() {
        let p = pointer(Maintenance::Engine);
        let start = std::time::Instant::now();
        assert!(matches!(p.unsure("first".into(), true).await, Ok(None)));
        // 250 ms doubled once for the first answer in a row.
        let waited = start.elapsed();
        assert!(
            waited >= std::time::Duration::from_millis(450)
                && waited < std::time::Duration::from_secs(3),
            "{waited:?}"
        );
    }

    /// A load answer for a table at `location`.
    fn loaded(location: &str) -> &'static str {
        let schema = TableSchema::of(&Schema::new(vec![Field::new("a", DataType::Int64, false)]))
            .unwrap_or_else(|e| unreachable!("{e}"))
            .0;
        let mut md = TableMetadata::new(location, schema, 1);
        md.table_uuid = "00000000-0000-4000-8000-000000000001".into();
        let v = serde_json::json!({
            "metadata-location": format!("{location}/metadata/00000-x.metadata.json"),
            "metadata": serde_json::to_value(&md).unwrap_or_else(|e| unreachable!("{e}")),
            "config": {"s3.access-key-id": "from-load", "s3.secret-access-key": "k"},
            "storage-credentials": [],
        });
        Box::leak(v.to_string().into_boxed_str())
    }

    #[tokio::test]
    async fn vended_keys_come_from_the_credentials_endpoint_when_it_is_listed() {
        let f = fake(vec![
            (
                "GET /catalog/v1/config",
                200,
                r#"{"endpoints":["GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials"]}"#,
            ),
            (
                "GET /catalog/v1/namespaces/ns/tables/t/credentials",
                200,
                r#"{"storage-credentials":[{"prefix":"s3://b/t","config":{"s3.access-key-id":"from-credentials","s3.secret-access-key":"k"}}]}"#,
            ),
            ("GET /catalog/v1/namespaces/ns/tables/t", 200, loaded("s3://b/t")),
        ])
        .await;
        let props = at(&f.uri, CatalogAuth::None)
            .vended("s3://b/t")
            .await
            .unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(
            props.get("s3.access-key-id").map(String::as_str),
            Some("from-credentials")
        );
        // Unlisted, the load's own keys are the vended ones.
        let f = fake(vec![
            ("GET /catalog/v1/config", 200, r#"{"endpoints":[]}"#),
            (
                "GET /catalog/v1/namespaces/ns/tables/t",
                200,
                loaded("s3://b/t"),
            ),
        ])
        .await;
        let props = at(&f.uri, CatalogAuth::None)
            .vended("s3://b/t")
            .await
            .unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(
            props.get("s3.access-key-id").map(String::as_str),
            Some("from-load")
        );
    }

    #[tokio::test]
    async fn a_table_the_catalog_places_must_be_in_the_sink_store_without_vended_keys() {
        let schema = TableSchema::of(&Schema::new(vec![Field::new("a", DataType::Int64, false)]))
            .unwrap_or_else(|e| unreachable!("{e}"))
            .0;
        for (location, ok) in [("s3://lake/wh/t-1", true), ("s3://other/wh/t-1", false)] {
            let f = fake(vec![
                ("GET /catalog/v1/config", 200, "{}"),
                (
                    "GET /catalog/v1/namespaces/ns/tables/t",
                    200,
                    loaded(location),
                ),
            ])
            .await;
            let mut c = CatalogConfig::new(&f.uri, vec!["ns".into()], "t");
            c.location = super::TableLocation::Catalog;
            let p = RestPointer::new(c, "s3://lake/wh/t", Some("s3://lake/".into()))
                .unwrap_or_else(|e| unreachable!("{e}"));
            let got = p.ensure(&schema).await;
            assert_eq!(got.is_ok(), ok, "{location}: {:?}", got.err());
        }
    }

    #[tokio::test]
    async fn a_request_that_reached_the_catalog_and_timed_out_is_unknown() {
        // Accepts and never answers.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap_or_else(|e| unreachable!("{e}"));
        let addr = listener
            .local_addr()
            .unwrap_or_else(|e| unreachable!("{e}"));
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((sock, _)) = listener.accept().await {
                held.push(sock);
            }
        });
        let mut c = CatalogConfig::new(&format!("http://{addr}/catalog"), vec!["ns".into()], "t");
        c.timeout = std::time::Duration::from_millis(300);
        let p = RestPointer::new(c, "s3://b/t", None).unwrap_or_else(|e| unreachable!("{e}"));
        let answer = p
            .call(
                reqwest::Method::GET,
                &format!("http://{addr}/catalog/v1/config"),
                None,
            )
            .await;
        assert!(matches!(answer, Answer::Unknown(_)));
    }

    #[tokio::test]
    async fn a_table_at_another_location_than_the_sink_writes_is_refused() {
        let schema = TableSchema::of(&Schema::new(vec![Field::new("a", DataType::Int64, false)]))
            .unwrap_or_else(|e| unreachable!("{e}"))
            .0;
        for (location, ok) in [("s3://b/t", true), ("s3://b/elsewhere", false)] {
            let f = fake(vec![
                ("GET /catalog/v1/config", 200, "{}"),
                (
                    "GET /catalog/v1/namespaces/ns/tables/t",
                    200,
                    loaded(location),
                ),
            ])
            .await;
            let got = at(&f.uri, CatalogAuth::None).ensure(&schema).await;
            assert_eq!(got.is_ok(), ok, "{location}: {:?}", got.err());
        }
    }

    #[tokio::test]
    async fn the_sink_moves_to_the_table_only_where_the_catalog_places_it() {
        let f = fake(vec![
            ("GET /catalog/v1/config", 200, "{}"),
            (
                "GET /catalog/v1/namespaces/ns/tables/t",
                200,
                loaded("s3://lake/wh/t-9"),
            ),
        ])
        .await;
        let store: std::sync::Arc<dyn object_store::ObjectStore> =
            std::sync::Arc::new(object_store::memory::InMemory::new());
        let sink = |location: super::TableLocation| {
            let mut c = CatalogConfig::new(&f.uri, vec!["ns".into()], "t");
            c.location = location;
            crate::ParquetSink::new(
                std::sync::Arc::clone(&store),
                object_store::path::Path::from("wh/t"),
                "s3://lake/wh/t",
                crate::WriterOptions::default(),
            )
            .with_catalog(c)
            .unwrap_or_else(|e| unreachable!("{e}"))
        };
        // At the sink's own location nothing is loaded.
        let before = seen(&f).len();
        let s = sink(super::TableLocation::Sink)
            .at_catalog_table()
            .await
            .unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(seen(&f).len(), before);
        assert_eq!(
            s.location("data/x").ok().map(|p| p.to_string()),
            Some("wh/t/data/x".into())
        );
        // Where the catalog places it, the layout follows the catalog.
        let s = sink(super::TableLocation::Catalog)
            .at_catalog_table()
            .await
            .unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(
            s.location("data/x").ok().map(|p| p.to_string()),
            Some("wh/t-9/data/x".into())
        );
    }

    #[tokio::test]
    async fn the_vended_storage_endpoint_passes_the_endpoint_check_before_any_key_goes_there() {
        let schema = TableSchema::of(&Schema::new(vec![Field::new("a", DataType::Int64, false)]))
            .unwrap_or_else(|e| unreachable!("{e}"))
            .0;
        let mut md = TableMetadata::new("s3://lake/wh/t", schema, 1);
        md.table_uuid = "00000000-0000-4000-8000-000000000001".into();
        let body = serde_json::json!({
            "metadata-location": "s3://lake/wh/t/metadata/00000-x.metadata.json",
            "metadata": serde_json::to_value(&md).unwrap_or_else(|e| unreachable!("{e}")),
            "config": {"s3.access-key-id": "vended-id", "s3.secret-access-key": "vended-key",
                "s3.endpoint": "https://store.example.com"},
        });
        let body: &'static str = Box::leak(body.to_string().into_boxed_str());
        let f = fake(vec![
            ("GET /catalog/v1/config", 200, "{}"),
            ("GET /catalog/v1/namespaces/ns/tables/t", 200, body),
        ])
        .await;
        let sink = |check: std::sync::Arc<crate::EndpointCheck>| {
            let mut c = CatalogConfig::new(&f.uri, vec!["ns".into()], "t");
            c.vended_credentials = true;
            crate::ParquetSink::new(
                std::sync::Arc::new(object_store::memory::InMemory::new()),
                object_store::path::Path::from("wh/t"),
                "s3://lake/wh/t",
                crate::WriterOptions::default(),
            )
            .with_catalog(c)
            .unwrap_or_else(|e| unreachable!("{e}"))
            .with_endpoint_check(check)
        };
        let asked = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let log = std::sync::Arc::clone(&asked);
        let allowed = sink(std::sync::Arc::new(move |u: &str| {
            log.lock()
                .unwrap_or_else(|e| unreachable!("{e}"))
                .push(u.to_owned());
            Ok(())
        }))
        .at_catalog_table()
        .await;
        assert!(allowed.is_ok(), "{:?}", allowed.err());
        assert_eq!(
            *asked.lock().unwrap_or_else(|e| unreachable!("{e}")),
            ["https://store.example.com"]
        );
        let refused = sink(std::sync::Arc::new(|_: &str| {
            Err(dexaflow_engine_core::Error::Invalid("not that host".into()))
        }))
        .at_catalog_table()
        .await;
        assert!(
            matches!(&refused, Err(dexaflow_engine_core::Error::Invalid(m)) if m == "not that host"),
            "{:?}",
            refused.err()
        );
    }

    #[tokio::test]
    async fn the_commit_check_runs_through_the_sink() {
        let f = fake(vec![("GET /catalog/v1/config", 200, r#"{"endpoints":[]}"#)]).await;
        let s = crate::ParquetSink::new(
            std::sync::Arc::new(object_store::memory::InMemory::new()),
            object_store::path::Path::from("t"),
            "s3://b/t",
            crate::WriterOptions::default(),
        )
        .with_catalog(CatalogConfig::new(&f.uri, vec!["ns".into()], "t"))
        .unwrap_or_else(|e| unreachable!("{e}"));
        assert!(s.check_catalog().await.is_err());
    }

    #[test]
    fn a_schema_the_table_holds_already_is_made_current_without_adding_it() {
        let p = pointer(Maintenance::Engine);
        let base = TableMetadata::new(
            "s3://b/t",
            TableSchema::of(&Schema::new(vec![Field::new("a", DataType::Int64, false)]))
                .unwrap_or_else(|e| unreachable!("{e}"))
                .0,
            1,
        );
        let current = base.schema().cloned().unwrap_or_else(|| unreachable!());
        let (file, _) = TableSchema::of(&Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, true),
        ]))
        .unwrap_or_else(|e| unreachable!("{e}"));
        let added = current
            .extend(&file, base.next_schema_id())
            .unwrap_or_else(|e| unreachable!("{e}"));
        let next = base
            .clone()
            .with_schema(&added)
            .unwrap_or_else(|e| unreachable!("{e}"));
        let actions = |body: &Value| -> Vec<String> {
            body["updates"].as_array().map_or_else(Vec::new, |u| {
                u.iter().map(|x| x["action"].to_string()).collect()
            })
        };
        let fresh = p
            .commit_body(&base, &next)
            .unwrap_or_else(|e| unreachable!("{e}"));
        assert!(
            actions(&fresh).contains(&"\"add-schema\"".to_owned()),
            "{fresh}"
        );
        // A table that holds the schema but another current one.
        let mut held = next.clone();
        held.current_schema_id = 0;
        let again = p
            .commit_body(&held, &next)
            .unwrap_or_else(|e| unreachable!("{e}"));
        assert!(
            !actions(&again).contains(&"\"add-schema\"".to_owned()),
            "{again}"
        );
        let set = again["updates"]
            .as_array()
            .and_then(|u| u.iter().find(|x| x["action"] == "set-current-schema"))
            .cloned()
            .unwrap_or_default();
        assert_eq!(set["schema-id"], 1, "{again}");
    }

    #[test]
    fn the_debug_form_names_the_auth_and_hides_its_secrets() {
        let shown = [
            CatalogAuth::None,
            CatalogAuth::Token("tok-secret".into()),
            CatalogAuth::ClientCredentials {
                client_id: "id".into(),
                client_secret: "cc-secret".into(),
                scope: Some("s".into()),
                server_uri: None,
            },
        ]
        .map(|a| format!("{a:?}"));
        assert_eq!(shown[0], "None");
        assert_eq!(shown[1], "Token(<redacted>)");
        assert!(shown[2].starts_with("ClientCredentials {"), "{}", shown[2]);
        assert!(shown[2].contains(r#"client_id: "id""#), "{}", shown[2]);
        for s in &shown {
            assert!(!s.contains("secret\""), "{s}");
            assert!(!s.contains("tok-secret") && !s.contains("cc-secret"), "{s}");
        }
    }
    use crate::iceberg::metadata::{Publish, TableMetadata};
    use crate::iceberg::schema::TableSchema;

    fn pointer(maintenance: Maintenance) -> RestPointer {
        let mut c = CatalogConfig::new("http://catalog", vec!["ns".into()], "t");
        c.maintenance = maintenance;
        RestPointer::new(c, "s3://b/t", None).unwrap_or_else(|e| unreachable!("{e}"))
    }

    fn publish(t: &TableMetadata, run: &str, now: i64, expire: i64) -> TableMetadata {
        let s = StreamRef::new("t", "d", "s").unwrap_or_else(|e| unreachable!("{e}"));
        let g = Generation {
            run_id: run.into(),
            plan_try: 1,
            plan_epoch: 1,
        };
        t.publish(
            None,
            &Publish {
                commit_id: CommitId::of(&s, &g),
                cursor: None,
                identity: dexaflow_engine_core::StreamIdentity {
                    stream: s.clone(),
                    mode: LoadMode::Replace,
                    cursor_column: None,
                    capture: dexaflow_engine_core::Capture::Cursor,
                    unique_key: Vec::new(),
                },
                mode: LoadMode::Replace,
                manifest_list: format!("s3://b/t/metadata/{run}.avro"),
                now_ms: now,
                expire_before_ms: expire,
                added_files: 1,
                added_rows: 1,
                deleted_files: 0,
                deleted_rows: 0,
                total_files: 1,
                total_rows: 1,
            },
        )
    }

    fn table() -> TableMetadata {
        let s = TableSchema::of(&Schema::new(vec![Field::new("a", DataType::Int64, false)]))
            .unwrap_or_else(|e| unreachable!("{e}"))
            .0;
        let mut t = TableMetadata::new("s3://b/t", s, 0);
        t.properties.insert("owner".into(), "someone".into());
        t
    }

    fn actions(body: &Value) -> Vec<String> {
        body["updates"].as_array().map_or_else(Vec::new, |a| {
            a.iter()
                .filter_map(|u| u["action"].as_str().map(str::to_owned))
                .collect()
        })
    }

    #[test]
    fn a_catalog_whose_profile_the_stream_breaks_is_refused_when_the_pointer_is_built() {
        let mut c = CatalogConfig::new(
            "https://dbc-1.cloud.databricks.com/api/2.1/unity-catalog/iceberg-rest",
            vec!["Sales".into()],
            "orders",
        );
        c.auth = super::CatalogAuth::Token("t".into());
        let e = RestPointer::new(c, "s3://b/t", None)
            .err()
            .map_or_else(String::new, |e| e.to_string());
        assert!(
            e.contains("catalog unity") && e.contains("\"Sales\""),
            "{e}"
        );
    }

    #[tokio::test]
    async fn a_glue_catalog_signs_every_request_with_sigv4() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap_or_else(|e| unreachable!("{e}"));
        let addr = listener
            .local_addr()
            .unwrap_or_else(|e| unreachable!("{e}"));
        let seen = tokio::spawn(async move {
            let (mut sock, _) = listener
                .accept()
                .await
                .unwrap_or_else(|e| unreachable!("{e}"));
            let mut buf = vec![0u8; 8192];
            let n = sock.read(&mut buf).await.unwrap_or(0);
            let _ = sock
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}")
                .await;
            String::from_utf8_lossy(&buf[..n]).to_ascii_lowercase()
        });
        let mut c = CatalogConfig::new(&format!("http://{addr}/iceberg"), vec!["s".into()], "t");
        c.profile = crate::profile::CatalogKind::Glue;
        c.auth = super::CatalogAuth::SigV4 {
            service: "glue".into(),
            region: "us-east-1".into(),
            credentials: std::sync::Arc::new(object_store::StaticCredentialProvider::new(
                object_store::aws::AwsCredential {
                    key_id: "AKIDEXAMPLE".into(),
                    secret_key: "s3cret".into(),
                    token: Some("session".into()),
                },
            )),
        };
        assert!(!format!("{c:?}").contains("s3cret"));
        let p = RestPointer::new(c, "s3://b/t", None).unwrap_or_else(|e| unreachable!("{e}"));
        let _ = p.settings().await;
        // Bounded: a request that never left must fail the test, not hang it.
        let request = tokio::time::timeout(std::time::Duration::from_secs(10), seen)
            .await
            .unwrap_or_else(|_| unreachable!("the catalog never got the request"))
            .unwrap_or_default();
        assert!(
            request.contains("authorization: aws4-hmac-sha256 credential=akidexample/")
                && request.contains("/us-east-1/glue/aws4_request"),
            "{request}"
        );
        assert!(
            request.contains("x-amz-security-token: session"),
            "{request}"
        );
        assert!(request.contains("x-amz-date: "), "{request}");
        assert!(!request.contains("bearer"), "{request}");
    }

    #[tokio::test]
    async fn every_request_carries_the_profile_headers() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap_or_else(|e| unreachable!("{e}"));
        let addr = listener
            .local_addr()
            .unwrap_or_else(|e| unreachable!("{e}"));
        let seen = tokio::spawn(async move {
            let (mut sock, _) = listener
                .accept()
                .await
                .unwrap_or_else(|e| unreachable!("{e}"));
            let mut buf = vec![0u8; 8192];
            let n = sock.read(&mut buf).await.unwrap_or(0);
            let body = "{}";
            let _ = sock
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await;
            String::from_utf8_lossy(&buf[..n]).to_ascii_lowercase()
        });
        let mut c = CatalogConfig::new(&format!("http://{addr}"), vec!["s".into()], "t");
        c.headers
            .push(("x-goog-user-project".into(), "bill-1".into()));
        let p = RestPointer::new(c, "s3://b/t", None).unwrap_or_else(|e| unreachable!("{e}"));
        let _ = p.settings().await;
        let request = tokio::time::timeout(std::time::Duration::from_secs(10), seen)
            .await
            .unwrap_or_else(|_| unreachable!("the catalog never got the request"))
            .unwrap_or_default();
        assert!(request.starts_with("get /v1/config"), "{request}");
        assert!(request.contains("x-goog-user-project: bill-1"), "{request}");
    }

    #[test]
    fn a_commit_asserts_the_table_and_the_snapshot_it_was_planned_on() {
        let base = publish(&table(), "r1", 10, 0);
        let next = publish(&base, "r2", 20, 0);
        let body = pointer(Maintenance::Engine)
            .commit_body(&base, &next)
            .unwrap_or_else(|e| unreachable!("{e}"));
        let req = &body["requirements"];
        assert_eq!(req[0]["type"], "assert-table-uuid");
        assert_eq!(req[0]["uuid"], base.table_uuid.as_str());
        assert_eq!(req[1]["type"], "assert-ref-snapshot-id");
        assert_eq!(req[1]["ref"], "main");
        assert_eq!(req[1]["snapshot-id"], base.current_snapshot_id.unwrap_or(0));
        assert_eq!(
            actions(&body),
            ["add-snapshot", "set-snapshot-ref", "set-properties"]
        );
        // The first snapshot asserts that main has none.
        let first = pointer(Maintenance::Engine)
            .commit_body(&table(), &base)
            .unwrap_or_else(|e| unreachable!("{e}"));
        assert!(first["requirements"][1]["snapshot-id"].is_null());
    }

    #[test]
    fn only_an_engine_that_owns_maintenance_expires_snapshots() {
        let base = publish(&publish(&table(), "r1", 10, 0), "r2", 20, 0);
        // r1 is past the expiry of the next publish, r2 is the current one.
        let next = publish(&base, "r3", 30, 15);
        let engine = pointer(Maintenance::Engine)
            .commit_body(&base, &next)
            .unwrap_or_else(|e| unreachable!("{e}"));
        assert!(actions(&engine).contains(&"remove-snapshots".to_owned()));
        let removed = engine["updates"]
            .as_array()
            .and_then(|a| a.iter().find(|u| u["action"] == "remove-snapshots"))
            .map(|u| u["snapshot-ids"].clone());
        assert_eq!(
            removed,
            Some(serde_json::json!([base.snapshots[0].snapshot_id]))
        );
        let catalog = pointer(Maintenance::Catalog)
            .commit_body(&base, &next)
            .unwrap_or_else(|e| unreachable!("{e}"));
        assert!(!actions(&catalog).contains(&"remove-snapshots".to_owned()));
    }

    #[test]
    fn a_property_the_engine_does_not_own_is_never_removed() {
        let base = publish(&table(), "r1", 10, 0);
        let mut next = publish(&base, "r2", 20, 0);
        next.properties.remove("owner");
        let body = pointer(Maintenance::Engine)
            .commit_body(&base, &next)
            .unwrap_or_else(|e| unreachable!("{e}"));
        assert!(!actions(&body).contains(&"remove-properties".to_owned()));
        let set = body["updates"]
            .as_array()
            .and_then(|a| a.iter().find(|u| u["action"] == "set-properties"))
            .map_or(Value::Null, |u| u["updates"].clone());
        assert!(set.get("owner").is_none());
        assert!(set.get("dexaflow.commit-id").is_some());
    }

    #[test]
    fn a_credential_never_shows_in_debug_output() {
        let auth = super::CatalogAuth::ClientCredentials {
            client_id: "id".into(),
            client_secret: "s3cret".into(),
            scope: None,
            server_uri: None,
        };
        assert!(!format!("{auth:?}").contains("s3cret"));
        assert!(!format!("{:?}", super::CatalogAuth::Token("tok3n".into())).contains("tok3n"));
    }

    #[test]
    fn a_namespace_separator_and_reserved_characters_are_encoded() {
        assert_eq!(encode_segment("a\u{1f}b"), "a%1Fb");
        assert_eq!(encode_segment("sales data/2026"), "sales%20data%2F2026");
        assert_eq!(encode_segment("Ok-_.~9"), "Ok-_.~9");
    }

    #[test]
    fn a_metadata_location_names_a_stable_63_bit_version() {
        let a = version_of("s3://b/t/metadata/00001-x.metadata.json");
        assert_eq!(a, version_of("s3://b/t/metadata/00001-x.metadata.json"));
        assert_ne!(a, version_of("s3://b/t/metadata/00002-y.metadata.json"));
        assert!(a < (1 << 63));
    }
}
