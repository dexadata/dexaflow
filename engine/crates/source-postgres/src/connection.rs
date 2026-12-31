//! Connections to the source: the typed fields of a connection into a
//! driver configuration (ADR 0129 item 5), and a connected session that
//! collects the statistics notices of its statements.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use futures_util::StreamExt;
use futures_util::stream;
use rustls::pki_types::CertificateDer;
use rustls::pki_types::pem::PemObject;
use rustls::{ClientConfig, RootCertStore};
use serde::{Deserialize, Serialize};
use tokio_postgres::config::SslMode;
use tokio_postgres::error::SqlState;
use tokio_postgres::tls::MakeTlsConnect;
use tokio_postgres::{AsyncMessage, Client, Config, NoTls, Socket};
use tokio_postgres_rustls::MakeRustlsConnect;

use crate::contract::SourceCost;
use crate::cost;
use crate::error::{Error, Result};

/// Extras the source understands. Anything else is refused, so a setting a
/// user expects to matter never silently does nothing.
const KNOWN_EXTRAS: &[&str] = &["sslmode", "sslrootcert", "connect_timeout"];

/// The driver configuration of a connection's typed fields, as the agent
/// hands them to the engine (ADR 0129 item 5). The engine owns the
/// connection type; this function only reads its fields.
///
/// `sslmode` is `verify-full` unless the connection says `disable`: TLS is
/// required, and the server's certificate must chain to a trusted root and
/// name the host. The protection itself comes from [`tls`], which reads the
/// same extras; a config without it still gets `verify-full` against the
/// public roots from [`crate::PostgresSource::new`].
///
/// # Errors
///
/// Fails without a host, on an unknown extra, a `sslmode` other than
/// `verify-full` or `disable`, or a malformed timeout.
pub fn config(
    host: Option<&str>,
    port: Option<u16>,
    database: &str,
    user: &str,
    password: Option<&str>,
    extras: &serde_json::Map<String, serde_json::Value>,
) -> Result<Config> {
    if let Some(k) = extras.keys().find(|k| !KNOWN_EXTRAS.contains(&k.as_str())) {
        return Err(Error::InvalidRequest(format!(
            "connection extra {k:?} is not supported; supported: {}",
            KNOWN_EXTRAS.join(", ")
        )));
    }
    let extra = |k: &str| -> Option<String> {
        extras.get(k).map(|v| match v {
            serde_json::Value::String(s) => s.clone(),
            other => other.to_string(),
        })
    };
    let encrypted = encrypted(extra("sslmode").as_deref())?;
    let host = host
        .filter(|h| !h.is_empty())
        .ok_or_else(|| Error::InvalidRequest("the connection has no host".into()))?;
    let mut config = Config::new();
    config
        .host(host)
        .port(port.unwrap_or(5432))
        .dbname(database)
        .user(user)
        .ssl_mode(if encrypted {
            SslMode::Require
        } else {
            SslMode::Disable
        })
        .application_name("dexaflow-engine");
    if let Some(p) = password {
        config.password(p);
    }
    if let Some(t) = extra("connect_timeout") {
        let secs: u64 = t
            .parse()
            .map_err(|_| Error::InvalidRequest(format!("connect_timeout {t:?} is not seconds")))?;
        config.connect_timeout(std::time::Duration::from_secs(secs));
    }
    Ok(config)
}

/// Whether a `sslmode` asks for TLS: `verify-full` (also when unset) or
/// `disable`. The modes that encrypt without checking the server, or fall
/// back to plain text, are refused: they would send the password to whoever
/// answers.
fn encrypted(sslmode: Option<&str>) -> Result<bool> {
    match sslmode {
        None | Some("verify-full") => Ok(true),
        Some("disable") => Ok(false),
        Some(other) => Err(Error::InvalidRequest(format!(
            "sslmode {other:?} is not supported: use verify-full, the default, or disable \
             on a network you trust"
        ))),
    }
}

/// The protection of a connection's extras: `sslmode` as [`config`] reads
/// it, and `sslrootcert`, the path of a PEM file of the roots to trust in
/// place of the public ones.
///
/// # Errors
///
/// Fails on a `sslmode` [`config`] refuses, a `sslrootcert` with
/// `sslmode=disable`, or a root file that cannot be read or holds no
/// certificate.
pub fn tls(extras: &serde_json::Map<String, serde_json::Value>) -> Result<Tls> {
    let text = |k: &str| extras.get(k).and_then(serde_json::Value::as_str);
    let roots = text("sslrootcert");
    if !encrypted(text("sslmode"))? {
        return match roots {
            Some(_) => Err(Error::InvalidRequest(
                "sslrootcert needs sslmode=verify-full".into(),
            )),
            None => Ok(Tls::disabled()),
        };
    }
    match roots {
        None => Ok(Tls::verify_full()),
        Some(path) => {
            let pem = std::fs::read(path).map_err(|e| {
                Error::InvalidRequest(format!("sslrootcert {path:?} cannot be read: {e}"))
            })?;
            Tls::verify_full_with_roots(&pem)
        }
    }
}

/// How the source protects its connections.
#[derive(Clone)]
pub struct Tls {
    /// `None` for a plain connection; the roots to check the server with
    /// otherwise.
    roots: Option<Arc<RootCertStore>>,
}

impl Tls {
    /// Plain text, for a server on a network you trust.
    #[must_use]
    pub fn disabled() -> Self {
        Self { roots: None }
    }

    /// TLS required; the server's certificate must chain to a public root
    /// (the Mozilla set) and name the host.
    #[must_use]
    pub fn verify_full() -> Self {
        let mut roots = RootCertStore::empty();
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        Self {
            roots: Some(Arc::new(roots)),
        }
    }

    /// TLS required; the server's certificate must chain to one of the
    /// certificates of `pem` and name the host.
    ///
    /// # Errors
    ///
    /// Fails when `pem` holds no certificate, or one that is malformed.
    pub fn verify_full_with_roots(pem: &[u8]) -> Result<Self> {
        let certs = CertificateDer::pem_slice_iter(pem)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| Error::InvalidRequest(format!("root certificates: {e}")))?;
        if certs.is_empty() {
            return Err(Error::InvalidRequest(
                "root certificates: no certificate in the file".into(),
            ));
        }
        let mut roots = RootCertStore::empty();
        for cert in certs {
            roots
                .add(cert)
                .map_err(|e| Error::InvalidRequest(format!("root certificates: {e}")))?;
        }
        Ok(Self {
            roots: Some(Arc::new(roots)),
        })
    }

    /// Whether connections use TLS.
    #[must_use]
    pub fn is_enabled(&self) -> bool {
        self.roots.is_some()
    }

    fn connector(&self) -> Result<Option<MakeRustlsConnect>> {
        let Some(roots) = &self.roots else {
            return Ok(None);
        };
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let config = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| Error::InvalidRequest(format!("TLS: {e}")))?
            .with_root_certificates(Arc::clone(roots))
            .with_no_client_auth();
        Ok(Some(MakeRustlsConnect::new(config)))
    }
}

impl std::fmt::Debug for Tls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.roots {
            None => f.write_str("Tls::Disabled"),
            Some(r) => write!(f, "Tls::VerifyFull({} roots)", r.len()),
        }
    }
}

/// Whether to measure the source's CPU (ADR 0128 item 5). Off unless the
/// connection asks for it, because measuring writes to the server's log,
/// which is the database owner's to allow.
///
/// With `Measure`, each connection of the source runs
/// `SET log_statement_stats = on` and `SET client_min_messages = log`. The
/// server then writes one `LOG` entry per statement to its own log, titled
/// `QUERY STATISTICS` for a simple query, and `PARSE MESSAGE STATISTICS`,
/// `BIND MESSAGE STATISTICS` and `EXECUTE MESSAGE STATISTICS` for a prepared
/// one or a `COPY`, each with a `getrusage` detail of about ten lines. A
/// read takes a handful of statements per split, so that is a few dozen
/// lines per split. A role that may not set the parameter (it needs to be a
/// superuser, or granted `SET` on it since Postgres 15) reads unchanged and
/// counts as unmeasured.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CostMode {
    /// Never measure: every connection counts as unmeasured.
    #[default]
    Off,
    /// Measure when the role may; otherwise count the connection unmeasured.
    Measure,
}

/// Settings every session gets, so values cast to text read the same on
/// every server. `TimeZone` is set here and not at connect time so the
/// database's own setting stays readable as the reset value.
const SESSION_SETUP: &str = "SET client_encoding = 'UTF8'; SET DateStyle = 'ISO, YMD'; \
     SET IntervalStyle = 'postgres'; SET extra_float_digits = 3; SET TimeZone = 'UTC'";

/// Most time a connection may sit silent before TCP probes it. The snapshot
/// holder idles for the whole read; a proxy or a NAT that drops silent
/// connections must not end it without the task noticing.
const KEEPALIVE_IDLE: Duration = Duration::from_mins(1);

/// The config with TCP keepalives on, probing after at most
/// [`KEEPALIVE_IDLE`]; a shorter idle the caller chose stays.
fn with_keepalives(config: &Config) -> Config {
    let mut config = config.clone();
    let idle = config.get_keepalives_idle().min(KEEPALIVE_IDLE);
    config.keepalives(true).keepalives_idle(idle);
    config
}

/// A connected client with the settings every session of the engine gets:
/// TLS as `tls` says, TCP keepalives, UTF-8, UTC and the text formats the
/// source reads with. For a sink, which measures no cost; the connection
/// runs on a task of its own until the client is dropped.
///
/// # Errors
///
/// [`Error::Postgres`] when the server refuses or cannot be reached;
/// [`Error::InvalidRequest`] when TLS cannot be set up.
pub async fn connect(config: &Config, tls: &Tls) -> Result<Client> {
    Ok(Session::connect(config, tls, CostMode::Off).await?.client)
}

/// Whether turning the statistics on failed because the role may not set
/// them: the only failure that leaves the connection usable but unmeasured.
fn may_not_measure(code: Option<&SqlState>) -> bool {
    code == Some(&SqlState::INSUFFICIENT_PRIVILEGE)
}

/// A connected session and the cost its statements reported.
pub(crate) struct Session {
    pub(crate) client: Client,
    cost: Arc<Mutex<SourceCost>>,
}

impl Session {
    /// Connects and sets the session up.
    pub(crate) async fn connect(config: &Config, tls: &Tls, mode: CostMode) -> Result<Self> {
        let mut config = with_keepalives(config);
        let (client, cost) = match tls.connector()? {
            // Required, so a server that declines TLS ends the connection
            // instead of carrying on in plain text.
            Some(make) => Self::start(config.ssl_mode(SslMode::Require), make).await?,
            None => Self::start(config.ssl_mode(SslMode::Disable), NoTls).await?,
        };
        client.batch_execute(SESSION_SETUP).await?;
        let session = Self { client, cost };
        if mode == CostMode::Measure {
            session.measure().await?;
        } else {
            session.unmeasured();
        }
        Ok(session)
    }

    /// Connects, and drives the connection in a task of its own that adds
    /// up the statistics notices.
    async fn start<T>(config: &Config, tls: T) -> Result<(Client, Arc<Mutex<SourceCost>>)>
    where
        T: MakeTlsConnect<Socket>,
        T::Stream: Send + 'static,
    {
        let (client, mut connection) = config.connect(tls).await?;
        let cost = Arc::new(Mutex::new(SourceCost::default()));
        let sink = Arc::clone(&cost);
        tokio::spawn(async move {
            let mut messages = stream::poll_fn(move |cx| connection.poll_message(cx));
            // The connection ends with an error or with the client; either
            // way the client's own calls report what went wrong.
            while let Some(Ok(message)) = messages.next().await {
                if let AsyncMessage::Notice(n) = message
                    && let Some(c) = cost::parse_notice(n.message(), n.detail())
                {
                    sink.lock().unwrap_or_else(PoisonError::into_inner).add(&c);
                }
            }
        });
        Ok((client, cost))
    }

    async fn measure(&self) -> Result<()> {
        match self
            .client
            .batch_execute("SET log_statement_stats = on; SET client_min_messages = log")
            .await
        {
            Ok(()) => Ok(()),
            Err(e) if may_not_measure(e.code()) => {
                self.unmeasured();
                Ok(())
            }
            Err(e) => Err(e.into()),
        }
    }

    fn unmeasured(&self) {
        self.cost
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .unmeasured_connections = 1;
    }

    /// The cost reported so far.
    pub(crate) fn cost(&self) -> SourceCost {
        *self.cost.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn extras(pairs: &[(&str, serde_json::Value)]) -> serde_json::Map<String, serde_json::Value> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect()
    }

    fn disabled() -> serde_json::Map<String, serde_json::Value> {
        extras(&[("sslmode", "disable".into())])
    }

    #[test]
    fn connections_probe_a_silent_peer_within_a_minute() {
        let mut c = Config::new();
        c.keepalives(false);
        let tuned = with_keepalives(&c);
        assert!(tuned.get_keepalives());
        assert_eq!(tuned.get_keepalives_idle(), Duration::from_mins(1));
        c.keepalives_idle(Duration::from_secs(20));
        assert_eq!(
            with_keepalives(&c).get_keepalives_idle(),
            Duration::from_secs(20)
        );
    }

    #[test]
    fn only_a_refused_parameter_leaves_a_connection_unmeasured() {
        assert!(may_not_measure(Some(&SqlState::INSUFFICIENT_PRIVILEGE)));
        assert!(!may_not_measure(Some(&SqlState::UNDEFINED_OBJECT)));
        assert!(!may_not_measure(None));
    }

    #[test]
    fn typed_fields_become_a_driver_config() {
        let e = extras(&[("sslmode", "disable".into()), ("connect_timeout", 7.into())]);
        let c = config(
            Some("db.internal"),
            Some(6543),
            "app",
            "reader",
            Some("s3cret"),
            &e,
        )
        .unwrap();
        assert_eq!(c.get_user(), Some("reader"));
        assert_eq!(c.get_dbname(), Some("app"));
        assert_eq!(c.get_ports(), &[6543]);
        assert_eq!(c.get_password(), Some(&b"s3cret"[..]));
        assert_eq!(c.get_application_name(), Some("dexaflow-engine"));
        assert_eq!(c.get_ssl_mode(), SslMode::Disable);
        assert_eq!(
            c.get_connect_timeout(),
            Some(&std::time::Duration::from_secs(7))
        );
        let e = extras(&[
            ("sslmode", "disable".into()),
            ("connect_timeout", "9".into()),
        ]);
        let c = config(Some("h"), None, "app", "u", None, &e).unwrap();
        assert_eq!(c.get_ports(), &[5432]);
        assert_eq!(c.get_password(), None);
        assert_eq!(
            c.get_connect_timeout(),
            Some(&std::time::Duration::from_secs(9))
        );
        let c = config(Some("h"), None, "app", "u", None, &disabled()).unwrap();
        assert_eq!(c.get_connect_timeout(), None);
    }

    #[test]
    fn tls_is_the_default_and_plain_text_must_be_asked_for() {
        let c = config(Some("h"), None, "d", "u", None, &extras(&[])).unwrap();
        assert_eq!(c.get_ssl_mode(), SslMode::Require);
        let e = extras(&[("sslmode", "verify-full".into())]);
        let c = config(Some("h"), None, "d", "u", None, &e).unwrap();
        assert_eq!(c.get_ssl_mode(), SslMode::Require);
        // Modes that skip the server check or fall back to plain text.
        for mode in ["prefer", "require", "verify-ca", "allow"] {
            let e = extras(&[("sslmode", mode.into())]);
            let err = config(Some("h"), None, "d", "u", None, &e)
                .unwrap_err()
                .to_string();
            assert!(err.contains("use verify-full"), "{mode}: {err}");
            assert!(tls(&e).is_err(), "{mode}");
        }
    }

    const ROOT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/testdata/root.pem");

    #[test]
    fn extras_choose_the_protection() {
        let t = tls(&extras(&[])).unwrap();
        assert!(t.is_enabled());
        assert!(format!("{t:?}").starts_with("Tls::VerifyFull("), "{t:?}");
        let t = tls(&disabled()).unwrap();
        assert!(!t.is_enabled());
        assert_eq!(format!("{t:?}"), "Tls::Disabled");
        let t = tls(&extras(&[("sslrootcert", ROOT.into())])).unwrap();
        assert_eq!(format!("{t:?}"), "Tls::VerifyFull(1 roots)");
        assert!(t.connector().unwrap().is_some());
        assert!(Tls::disabled().connector().unwrap().is_none());
        let e = extras(&[("sslmode", "disable".into()), ("sslrootcert", ROOT.into())]);
        let err = tls(&e).unwrap_err().to_string();
        assert!(err.contains("needs sslmode=verify-full"), "{err}");
        let e = extras(&[("sslrootcert", "/nonexistent/root.pem".into())]);
        let err = tls(&e).unwrap_err().to_string();
        assert!(err.contains("cannot be read"), "{err}");
    }

    #[test]
    fn root_files_must_hold_certificates() {
        let err = Tls::verify_full_with_roots(b"").unwrap_err().to_string();
        assert!(err.contains("no certificate"), "{err}");
        let bad = b"-----BEGIN CERTIFICATE-----\nnot base64!\n-----END CERTIFICATE-----\n";
        assert!(Tls::verify_full_with_roots(bad).is_err());
        let der = b"-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n";
        let err = Tls::verify_full_with_roots(der).unwrap_err().to_string();
        assert!(err.contains("root certificates"), "{err}");
        let pem = std::fs::read(ROOT).unwrap();
        assert!(Tls::verify_full_with_roots(&pem).unwrap().is_enabled());
    }

    #[test]
    fn missing_hosts_unknown_extras_and_bad_timeouts_are_refused() {
        for host in [None, Some("")] {
            let err = config(host, None, "d", "u", None, &disabled())
                .unwrap_err()
                .to_string();
            assert!(err.contains("no host"), "{err}");
        }
        let e = extras(&[("sslmode", "disable".into()), ("sslcert", "x".into())]);
        let err = config(Some("h"), None, "d", "u", None, &e)
            .unwrap_err()
            .to_string();
        assert!(err.contains("\"sslcert\""), "{err}");
        let e = extras(&[
            ("sslmode", "disable".into()),
            ("connect_timeout", "soon".into()),
        ]);
        let err = config(Some("h"), None, "d", "u", None, &e)
            .unwrap_err()
            .to_string();
        assert!(err.contains("not seconds"), "{err}");
    }
}
