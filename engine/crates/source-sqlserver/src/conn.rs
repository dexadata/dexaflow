//! Connections to SQL Server: the settings a connection reads from a
//! Dexaflow connection, TLS, sign in, and the session every connection of
//! the source starts with.
//!
//! # TLS
//!
//! The server's certificate is always verified, and the whole session is
//! encrypted:
//!
//! - `encrypt: mandatory` (the default) asks for TLS in the prelogin and
//!   fails if the server cannot encrypt. It works with every supported
//!   server and with Azure SQL.
//! - `encrypt: strict` uses TDS 8 (SQL Server 2022 and later, Azure SQL):
//!   TLS starts before any TDS byte, with ALPN `tds/8.0`.
//! - `encrypt: disabled` sends the login encrypted and everything after it
//!   in clear, for a server on the same host only. It must be written out.
//!
//! The certificate is checked against the public roots, plus the private
//! CA of `server_ca` (PEM text, or the path of a PEM file), and against the
//! host name, or `host_name_in_certificate` when the server is reached by
//! an address its certificate does not name. There is no way to trust any
//! certificate: `TrustServerCertificate` is refused, with the extras to use
//! instead.
//!
//! # Sign in
//!
//! A SQL login with the connection's user and password, or, with
//! `authentication: entra_token`, a Microsoft Entra access token as the
//! connection's password (the user is ignored).
//!
//! # Session
//!
//! Every connection sets the options that change values or plans to fixed
//! values: no row count messages, `TEXTSIZE` unlimited (a long text value
//! is never cut), `us_english` and `ymd`, `ARITHABORT` and the ANSI options
//! a computed column index needs, and a lock wait of the source's limit.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Map, Value};
use tiberius::{AuthMethod, Client, EncryptionLevel};
use tokio::net::TcpStream;
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};

use crate::error::{Error, Result};

/// The client of one connection.
pub type SqlClient = Client<Compat<TcpStream>>;

/// The extras a connection may carry.
const KNOWN_EXTRAS: [&str; 7] = [
    "encrypt",
    "server_ca",
    "host_name_in_certificate",
    "authentication",
    "application_intent",
    "connect_timeout",
    "plan_timeout",
];

/// The TLS versions of `encrypt: mandatory`. Its handshake travels inside
/// TDS prelogin packets, which SQL Server speaks with TLS 1.2 only; TLS 1.3
/// needs TDS 8 (`encrypt: strict`).
const TLS12_ONLY: &[&rustls::SupportedProtocolVersion] = &[&rustls::version::TLS12];

/// How much of the session is encrypted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Encrypt {
    /// TDS 8: TLS before the prelogin.
    Strict,
    /// TLS asked for in the prelogin; the connection fails without it.
    Mandatory,
    /// The login only.
    Disabled,
}

/// How the source signs in.
#[derive(Clone, PartialEq, Eq)]
pub enum Auth {
    /// A SQL login.
    SqlPassword {
        /// Login name.
        user: String,
        /// Password.
        password: String,
    },
    /// A Microsoft Entra access token.
    EntraToken(String),
}

impl std::fmt::Debug for Auth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SqlPassword { user, .. } => f
                .debug_struct("SqlPassword")
                .field("user", user)
                .finish_non_exhaustive(),
            Self::EntraToken(_) => f.write_str("EntraToken"),
        }
    }
}

/// Everything a connection needs.
#[derive(Debug, Clone)]
pub struct Config {
    /// Host name or address.
    pub host: String,
    /// Port.
    pub port: u16,
    /// Database; the login's default when `None`.
    pub database: Option<String>,
    /// Sign in.
    pub auth: Auth,
    /// Encryption.
    pub encrypt: Encrypt,
    /// PEM text of a private CA the server's certificate may chain to.
    pub server_ca: Option<String>,
    /// The name the certificate must carry, when it is not the host.
    pub host_name_in_certificate: Option<String>,
    /// Read only intent, for a readable secondary of an availability group.
    pub read_only: bool,
    /// Longest the TCP connect and the login may take.
    pub connect_timeout: Duration,
    /// Longest a statement waits for a lock.
    pub lock_timeout: Duration,
    /// Longest the queries of a plan may take together. The plan reads
    /// its highest values without locks, so it waits only on a schema
    /// change or a slow scan; past this it fails, naming the session that
    /// blocks it.
    pub plan_timeout: Duration,
}

impl Config {
    /// A configuration for a SQL login on `host:port`, encrypted and
    /// verified.
    pub fn new(host: impl Into<String>, port: u16, user: &str, password: &str) -> Self {
        Self {
            host: host.into(),
            port,
            database: None,
            auth: Auth::SqlPassword {
                user: user.to_owned(),
                password: password.to_owned(),
            },
            encrypt: Encrypt::Mandatory,
            server_ca: None,
            host_name_in_certificate: None,
            read_only: false,
            connect_timeout: Duration::from_secs(30),
            lock_timeout: Duration::from_secs(30),
            plan_timeout: Duration::from_mins(5),
        }
    }

    /// The configuration of a Dexaflow connection.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidRequest`] for a missing host, an unknown extra or a
    /// value an extra does not take.
    pub fn from_connection(
        host: Option<&str>,
        port: Option<u16>,
        database: Option<&str>,
        user: Option<&str>,
        password: Option<&str>,
        extras: &Map<String, Value>,
    ) -> Result<Self> {
        if let Some(k) = extras.keys().find(|k| !KNOWN_EXTRAS.contains(&k.as_str())) {
            let hint = if k.eq_ignore_ascii_case("trustservercertificate")
                || k.eq_ignore_ascii_case("trust_server_certificate")
            {
                "; the certificate is always verified: give its CA as server_ca, and \
                 host_name_in_certificate when the host is not the name it carries"
            } else {
                ""
            };
            return Err(Error::InvalidRequest(format!(
                "connection extra {k:?} is not supported; supported: {}{hint}",
                KNOWN_EXTRAS.join(", ")
            )));
        }
        let text = |k: &str| {
            extras.get(k).map(|v| match v {
                Value::String(s) => s.clone(),
                other => other.to_string(),
            })
        };
        let host = host
            .filter(|h| !h.is_empty())
            .ok_or_else(|| Error::InvalidRequest("the connection has no host".into()))?;
        let password = password.unwrap_or_default();
        let mut config = Self::new(host, port.unwrap_or(1433), user.unwrap_or("sa"), password);
        config.database = database.filter(|d| !d.is_empty()).map(str::to_owned);
        config.encrypt = match text("encrypt").as_deref().map(str::to_ascii_lowercase) {
            None => Encrypt::Mandatory,
            Some(v) => match v.as_str() {
                "mandatory" | "required" | "yes" | "true" => Encrypt::Mandatory,
                "strict" => Encrypt::Strict,
                "disabled" => Encrypt::Disabled,
                other => {
                    return Err(Error::InvalidRequest(format!(
                        "encrypt {other:?} is not one of mandatory, strict, disabled"
                    )));
                }
            },
        };
        config.server_ca = text("server_ca").map(read_pem).transpose()?;
        config.host_name_in_certificate = text("host_name_in_certificate");
        config.auth = match text("authentication").as_deref() {
            None | Some("sql_password") => config.auth,
            Some("entra_token") => {
                if password.is_empty() {
                    return Err(Error::InvalidRequest(
                        "authentication entra_token takes the access token as the password".into(),
                    ));
                }
                Auth::EntraToken(password.to_owned())
            }
            Some(other) => {
                return Err(Error::InvalidRequest(format!(
                    "authentication {other:?} is not one of sql_password, entra_token"
                )));
            }
        };
        config.read_only = match text("application_intent").as_deref() {
            None | Some("read_write") => false,
            Some("read_only") => true,
            Some(other) => {
                return Err(Error::InvalidRequest(format!(
                    "application_intent {other:?} is not one of read_only, read_write"
                )));
            }
        };
        if let Some(t) = text("connect_timeout") {
            let secs: u64 = t.parse().map_err(|_| {
                Error::InvalidRequest(format!("connect_timeout {t:?} is not a number of seconds"))
            })?;
            config.connect_timeout = Duration::from_secs(secs);
        }
        if let Some(t) = text("plan_timeout") {
            let secs: u64 = t.parse().ok().filter(|s| *s > 0).ok_or_else(|| {
                Error::InvalidRequest(format!(
                    "plan_timeout {t:?} is not a positive number of seconds"
                ))
            })?;
            config.plan_timeout = Duration::from_secs(secs);
        }
        Ok(config)
    }

    fn tiberius(&self) -> Result<tiberius::Config> {
        let mut c = tiberius::Config::new();
        c.host(&self.host);
        c.port(self.port);
        if let Some(db) = &self.database {
            c.database(db);
        }
        c.application_name("dexaflow-engine");
        c.readonly(self.read_only);
        c.handshake_timeout(Some(self.connect_timeout));
        // A split's reader stops reading the socket while the caller has not
        // taken its last batch; the driver's own idle bound would break the
        // connection under that backpressure. Lock waits are bounded by
        // LOCK_TIMEOUT instead.
        c.command_timeout(None);
        c.authentication(match &self.auth {
            Auth::SqlPassword { user, password } => AuthMethod::sql_server(user, password),
            Auth::EntraToken(token) => AuthMethod::aad_token(token),
        });
        match self.encrypt {
            Encrypt::Disabled => c.encryption(EncryptionLevel::Off),
            Encrypt::Mandatory | Encrypt::Strict => {
                c.encryption(if self.encrypt == Encrypt::Strict {
                    EncryptionLevel::Strict
                } else {
                    EncryptionLevel::Required
                });
                c.trust_webpki_roots();
                if let Some(pem) = &self.server_ca {
                    c.trust_cert_ca_bundle(pem.as_bytes().to_vec());
                }
                if let Some(name) = &self.host_name_in_certificate {
                    c.hostname_in_certificate(name);
                }
                c.tls_crypto_provider(
                    Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
                    if self.encrypt == Encrypt::Strict {
                        rustls::DEFAULT_VERSIONS
                    } else {
                        TLS12_ONLY
                    },
                )
                .map_err(Error::from)?;
            }
        }
        Ok(c)
    }
}

/// PEM text as given, or the content of the PEM file it names.
fn read_pem(value: String) -> Result<String> {
    if value.trim_start().starts_with("-----BEGIN") {
        return Ok(value);
    }
    std::fs::read_to_string(Path::new(&value)).map_err(|e| {
        Error::InvalidRequest(format!(
            "server_ca is neither PEM text nor a readable PEM file ({value:?}: {e})"
        ))
    })
}

/// Opens a connection and sets up its session. Follows one redirect, as
/// Azure SQL sends to the node that serves the database.
///
/// # Errors
///
/// The network's, TLS's and the server's errors.
pub async fn connect(config: &Config) -> Result<SqlClient> {
    let mut tc = config.tiberius()?;
    let mut redirected = false;
    let mut client = loop {
        let addr = tc.get_addr();
        let tcp = tokio::time::timeout(config.connect_timeout, TcpStream::connect(&addr))
            .await
            .map_err(|_| {
                Error::Io(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    format!(
                        "connecting to {addr} took longer than {:?}",
                        config.connect_timeout
                    ),
                ))
            })??;
        tcp.set_nodelay(true)?;
        match Box::pin(Client::connect(tc.clone(), tcp.compat_write())).await {
            Ok(c) => break c,
            Err(tiberius::error::Error::Routing { host, port }) if !redirected => {
                redirected = true;
                tc.host(&host);
                tc.port(port);
            }
            Err(e) => return Err(e.into()),
        }
    };
    let lock_ms = config.lock_timeout.as_millis();
    client
        .simple_query(format!(
            "SET NOCOUNT ON; SET TEXTSIZE 2147483647; SET LANGUAGE us_english; \
             SET DATEFORMAT ymd; SET DATEFIRST 7; SET ARITHABORT ON; SET ANSI_NULLS ON; \
             SET ANSI_PADDING ON; SET ANSI_WARNINGS ON; SET CONCAT_NULL_YIELDS_NULL ON; \
             SET QUOTED_IDENTIFIER ON; SET NUMERIC_ROUNDABORT OFF; SET LOCK_TIMEOUT {lock_ms}"
        ))
        .await?
        .into_results()
        .await?;
    Ok(client)
}

/// The rows of a query read under `READ UNCOMMITTED`, for the highest
/// values of a cursor at plan time: a locking read of them would wait
/// behind every writer of the table. Each caller caps the value it reads
/// by a bound that only committed rows pass (the oldest open transaction's
/// row version, the clock minus the lag, or the locking scan of an integer
/// window), so a value of a transaction that rolls back moves no bound
/// over a row that may still commit.
///
/// # Errors
///
/// The server's errors.
pub async fn query_dirty(client: &mut SqlClient, sql: &str) -> Result<Vec<Vec<Option<String>>>> {
    let r = query_text(
        client,
        &format!("SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED; {sql}"),
    )
    .await;
    exec(client, "SET TRANSACTION ISOLATION LEVEL READ COMMITTED").await?;
    r
}

/// Runs statements that return nothing the caller reads.
///
/// # Errors
///
/// The server's errors.
pub async fn exec(client: &mut SqlClient, sql: &str) -> Result<()> {
    client.simple_query(sql).await?.into_results().await?;
    Ok(())
}

/// The rows of a query, every value as text (`NULL` as `None`). For the
/// small catalog and statistics queries of a plan; a split is never read
/// this way.
///
/// # Errors
///
/// The server's errors.
pub async fn query_text(client: &mut SqlClient, sql: &str) -> Result<Vec<Vec<Option<String>>>> {
    let rows = client.simple_query(sql).await?.into_first_result().await?;
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let mut values = Vec::with_capacity(row.len());
        for cell in row {
            values.push(cell_text(&cell)?);
        }
        out.push(values);
    }
    Ok(out)
}

fn cell_text(cell: &tiberius::ColumnData<'_>) -> Result<Option<String>> {
    use tiberius::ColumnData as C;
    Ok(match cell {
        C::U8(v) => v.map(|v| v.to_string()),
        C::I16(v) => v.map(|v| v.to_string()),
        C::I32(v) => v.map(|v| v.to_string()),
        C::I64(v) => v.map(|v| v.to_string()),
        C::F32(v) => v.map(|v| v.to_string()),
        C::F64(v) => v.map(|v| v.to_string()),
        C::Bit(v) => v.map(|v| if v { "1".into() } else { "0".into() }),
        C::String(v) => v.as_ref().map(ToString::to_string),
        C::Guid(v) => v.map(|v| v.to_string()),
        C::Numeric(v) => v.map(|v| v.to_string()),
        other => {
            return Err(Error::Protocol(format!(
                "a catalog query returned a {other:?}; it must convert to text first"
            )));
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn extras(v: &Value) -> Map<String, Value> {
        v.as_object().cloned().unwrap_or_default()
    }

    fn from(v: &Value) -> Result<Config> {
        Config::from_connection(
            Some("db.example"),
            None,
            Some("sales"),
            Some("u"),
            Some("p"),
            &extras(v),
        )
    }

    #[test]
    fn defaults_are_encrypted_and_verified() {
        let c = from(&json!({})).unwrap();
        assert_eq!(c.encrypt, Encrypt::Mandatory);
        assert_eq!(c.port, 1433);
        assert_eq!(c.database.as_deref(), Some("sales"));
        assert!(!c.read_only);
        assert_eq!(
            c.auth,
            Auth::SqlPassword {
                user: "u".into(),
                password: "p".into()
            }
        );
        assert!(c.tiberius().is_ok());
    }

    #[test]
    fn extras_choose_encryption_auth_and_intent() {
        let c = from(
            &json!({"encrypt": "strict", "application_intent": "read_only",
                             "host_name_in_certificate": "sql.internal", "connect_timeout": "5",
                             "plan_timeout": "60"}),
        )
        .unwrap();
        assert_eq!(c.encrypt, Encrypt::Strict);
        assert!(c.read_only);
        assert_eq!(c.host_name_in_certificate.as_deref(), Some("sql.internal"));
        assert_eq!(c.connect_timeout, Duration::from_secs(5));
        assert_eq!(c.plan_timeout, Duration::from_mins(1));
        assert!(from(&json!({"plan_timeout": "0"})).is_err());
        assert!(c.tiberius().is_ok());
        assert_eq!(
            from(&json!({"encrypt": "disabled"})).unwrap().encrypt,
            Encrypt::Disabled
        );
        assert_eq!(
            from(&json!({"encrypt": true})).unwrap().encrypt,
            Encrypt::Mandatory
        );
        let t = from(&json!({"authentication": "entra_token"})).unwrap();
        assert_eq!(t.auth, Auth::EntraToken("p".into()));
        assert_eq!(
            format!("{:?}", t.auth),
            "EntraToken",
            "the token is never printed"
        );
    }

    #[test]
    fn unsafe_or_unknown_settings_are_refused() {
        let e = from(&json!({"TrustServerCertificate": "true"}))
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("always verified") && e.contains("server_ca"),
            "{e}"
        );
        let e = from(&json!({"encrypt": "optional"}))
            .unwrap_err()
            .to_string();
        assert!(e.contains("mandatory, strict, disabled"), "{e}");
        assert!(from(&json!({"authentication": "windows"})).is_err());
        assert!(from(&json!({"application_intent": "x"})).is_err());
        assert!(from(&json!({"connect_timeout": "soon"})).is_err());
        let e = Config::from_connection(
            Some("h"),
            None,
            None,
            None,
            None,
            &extras(&json!({"authentication": "entra_token"})),
        )
        .unwrap_err()
        .to_string();
        assert!(e.contains("access token as the password"), "{e}");
        assert!(Config::from_connection(None, None, None, None, None, &Map::new()).is_err());
    }

    #[test]
    fn a_private_ca_is_pem_text_or_a_file() {
        let pem = "-----BEGIN CERTIFICATE-----\nAA==\n-----END CERTIFICATE-----\n";
        let c = from(&json!({"server_ca": pem})).unwrap();
        assert_eq!(c.server_ca.as_deref(), Some(pem));
        let dir = std::env::temp_dir().join(format!("sqlserver-ca-{}", std::process::id()));
        std::fs::write(&dir, pem).unwrap();
        let c = from(&json!({"server_ca": dir.to_string_lossy()})).unwrap();
        assert_eq!(c.server_ca.as_deref(), Some(pem));
        std::fs::remove_file(&dir).unwrap();
        let e = from(&json!({"server_ca": "/no/such/ca.pem"}))
            .unwrap_err()
            .to_string();
        assert!(e.contains("neither PEM text"), "{e}");
    }
}
