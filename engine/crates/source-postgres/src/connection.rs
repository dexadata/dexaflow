//! Connections to the source: the typed fields of a connection into a
//! driver configuration (ADR 0129 item 5), and a connected session that
//! collects the statistics notices of its statements.

use std::sync::{Arc, Mutex, PoisonError};

use futures_util::StreamExt;
use futures_util::stream;
use serde::{Deserialize, Serialize};
use tokio_postgres::config::SslMode;
use tokio_postgres::error::SqlState;
use tokio_postgres::{AsyncMessage, Client, Config, NoTls};

use crate::contract::SourceCost;
use crate::cost;
use crate::error::{Error, Result};

/// Extras the source understands. Anything else is refused, so a setting a
/// user expects to matter never silently does nothing.
const KNOWN_EXTRAS: &[&str] = &["sslmode", "connect_timeout"];

/// The driver configuration of a connection's typed fields, as the agent
/// hands them to the engine (ADR 0129 item 5). The engine owns the
/// connection type; this function only reads its fields.
///
/// Encrypted connections are not supported yet: `sslmode` must be
/// `disable`, stated explicitly, so a stream never falls back to plain text
/// without the connection saying it may.
///
/// # Errors
///
/// Fails without a host, on an unknown extra, a `sslmode` other than
/// `disable`, or a malformed timeout.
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
    let sslmode = extra("sslmode");
    if sslmode.as_deref() != Some("disable") {
        return Err(Error::InvalidRequest(format!(
            "sslmode {sslmode:?}: encrypted connections to the source are not supported yet; \
             set sslmode=disable only on a network you trust"
        )));
    }
    let host = host
        .filter(|h| !h.is_empty())
        .ok_or_else(|| Error::InvalidRequest("the connection has no host".into()))?;
    let mut config = Config::new();
    config
        .host(host)
        .port(port.unwrap_or(5432))
        .dbname(database)
        .user(user)
        .ssl_mode(SslMode::Disable)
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

/// Whether to measure the source's CPU on this connection.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CostMode {
    /// Measure when the role may; otherwise count the connection unmeasured.
    #[default]
    Auto,
    /// Never measure.
    Off,
}

/// Settings every session gets, so values cast to text read the same on
/// every server. `TimeZone` is set here and not at connect time so the
/// database's own setting stays readable as the reset value.
const SESSION_SETUP: &str = "SET client_encoding = 'UTF8'; SET DateStyle = 'ISO, YMD'; \
     SET IntervalStyle = 'postgres'; SET extra_float_digits = 3; SET TimeZone = 'UTC'";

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
    pub(crate) async fn connect(config: &Config, mode: CostMode) -> Result<Self> {
        let (client, mut connection) = config.connect(NoTls).await?;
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
        client.batch_execute(SESSION_SETUP).await?;
        let session = Self { client, cost };
        if mode == CostMode::Auto {
            session.measure().await?;
        } else {
            session.unmeasured();
        }
        Ok(session)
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
    fn plain_text_must_be_asked_for() {
        for e in [
            extras(&[]),
            extras(&[("sslmode", "prefer".into())]),
            extras(&[("sslmode", "require".into())]),
        ] {
            let err = config(Some("h"), None, "d", "u", None, &e)
                .unwrap_err()
                .to_string();
            assert!(err.contains("not supported yet"), "{err}");
        }
    }

    #[test]
    fn missing_hosts_unknown_extras_and_bad_timeouts_are_refused() {
        for host in [None, Some("")] {
            let err = config(host, None, "d", "u", None, &disabled())
                .unwrap_err()
                .to_string();
            assert!(err.contains("no host"), "{err}");
        }
        let e = extras(&[("sslmode", "disable".into()), ("sslrootcert", "x".into())]);
        let err = config(Some("h"), None, "d", "u", None, &e)
            .unwrap_err()
            .to_string();
        assert!(err.contains("\"sslrootcert\""), "{err}");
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
