//! How an Airflow MongoDB connection becomes a client.
//!
//! The connection's host is a host name, a list `h1:p1,h2:p2`, or a whole
//! `mongodb://` or `mongodb+srv://` URL; its schema is the database; its
//! login and password are the credentials, never written into a URL. The
//! extras read are the MongoDB provider's `srv` and `ssl` (or `tls`) plus
//! `replicaSet`, `authSource`, `authMechanism`, `directConnection`,
//! `connect_timeout` (seconds) and the CA (`tls_ca_pem`, the PEM text, or
//! `tlsCAFile`, a path). Any other extra is refused by name, so a setting
//! the engine would not apply is never silently dropped.
//!
//! TLS is on and verifies the server unless the connection says
//! `ssl: false` (or `tls: false`); the provider's `allow_insecure` is
//! refused: a private CA goes in `tls_ca_pem`.

use std::io::Write;
use std::time::Duration;

use mongodb::options::{AuthMechanism, ClientOptions, Credential, Tls, TlsOptions};
use serde_json::{Map, Value};

use crate::error::{Error, Result};

/// The extras a connection may carry.
pub const KNOWN_EXTRAS: [&str; 10] = [
    "srv",
    "ssl",
    "tls",
    "tls_ca_pem",
    "tlsCAFile",
    "replicaSet",
    "authSource",
    "authMechanism",
    "directConnection",
    "connect_timeout",
];

/// What a client is built from.
#[derive(Clone, PartialEq, Eq)]
pub struct Config {
    /// The URL without credentials.
    pub url: String,
    /// The database a stream reads when its table names none.
    pub database: Option<String>,
    /// Login.
    pub user: Option<String>,
    /// Password.
    pub password: Option<String>,
    /// Where the credentials are checked.
    pub auth_source: Option<String>,
    /// The authentication mechanism, the driver's choice when unset.
    pub auth_mechanism: Option<String>,
    /// TLS on, and verifying the server.
    pub tls: bool,
    /// A CA bundle as PEM text.
    pub ca_pem: Option<String>,
    /// A CA bundle path.
    pub ca_file: Option<String>,
    /// How long the driver waits for a server.
    pub connect_timeout: Duration,
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("url", &self.url)
            .field("database", &self.database)
            .field("user", &self.user)
            .field("tls", &self.tls)
            .finish_non_exhaustive()
    }
}

fn text(extras: &Map<String, Value>, key: &str) -> Option<String> {
    extras.get(key).map(|v| match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    })
}

fn flag(extras: &Map<String, Value>, key: &str) -> Result<Option<bool>> {
    match extras.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Bool(b)) => Ok(Some(*b)),
        Some(Value::String(s)) if s.eq_ignore_ascii_case("true") => Ok(Some(true)),
        Some(Value::String(s)) if s.eq_ignore_ascii_case("false") => Ok(Some(false)),
        Some(other) => Err(Error::Config(format!(
            "extra {key:?} is {other}, not true or false"
        ))),
    }
}

impl Config {
    /// The client settings of a connection's fields.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] for a missing host, an unknown or malformed extra.
    pub fn from_connection(
        host: Option<&str>,
        port: Option<u16>,
        database: Option<&str>,
        user: Option<&str>,
        password: Option<&str>,
        extras: &Map<String, Value>,
    ) -> Result<Self> {
        if extras.contains_key("allow_insecure") {
            return Err(Error::Config(
                "extra \"allow_insecure\" is refused: the engine always verifies the server; put \
                 a private CA in tls_ca_pem"
                    .into(),
            ));
        }
        if let Some(k) = extras.keys().find(|k| !KNOWN_EXTRAS.contains(&k.as_str())) {
            return Err(Error::Config(format!(
                "extra {k:?} is not supported; supported: {}",
                KNOWN_EXTRAS.join(", ")
            )));
        }
        let host = host
            .map(str::trim)
            .filter(|h| !h.is_empty())
            .ok_or_else(|| Error::Config("the connection has no host".into()))?;
        let srv = flag(extras, "srv")?.unwrap_or(false);
        let tls = match (flag(extras, "ssl")?, flag(extras, "tls")?) {
            (Some(a), Some(b)) if a != b => {
                return Err(Error::Config("extras ssl and tls disagree".into()));
            }
            (a, b) => a.or(b).unwrap_or(true),
        };
        let mut params = Vec::new();
        for key in ["replicaSet", "directConnection"] {
            if let Some(v) = text(extras, key) {
                params.push(format!("{key}={}", encode(&v)));
            }
        }
        let url = if host.starts_with("mongodb://") || host.starts_with("mongodb+srv://") {
            if host.contains('@') {
                return Err(Error::Config(
                    "the host URL holds credentials; put them in the connection's login and \
                     password"
                        .into(),
                ));
            }
            if params.is_empty() {
                host.to_owned()
            } else {
                let sep = if host.contains('?') { '&' } else { '?' };
                format!("{host}{sep}{}", params.join("&"))
            }
        } else {
            let scheme = if srv { "mongodb+srv" } else { "mongodb" };
            let hosts = match port {
                Some(p) if !srv && !host.contains(',') && !host.contains(':') => {
                    format!("{host}:{p}")
                }
                _ => host.to_owned(),
            };
            let query = if params.is_empty() {
                String::new()
            } else {
                format!("?{}", params.join("&"))
            };
            format!("{scheme}://{hosts}/{query}")
        };
        let connect_timeout = match text(extras, "connect_timeout") {
            None => Duration::from_secs(30),
            Some(t) => Duration::from_secs(t.parse().map_err(|_| {
                Error::Config(format!("connect_timeout {t:?} is not a number of seconds"))
            })?),
        };
        Ok(Self {
            url,
            database: database.filter(|d| !d.is_empty()).map(str::to_owned),
            user: user.filter(|u| !u.is_empty()).map(str::to_owned),
            password: password.map(str::to_owned),
            auth_source: text(extras, "authSource"),
            auth_mechanism: text(extras, "authMechanism"),
            tls,
            ca_pem: text(extras, "tls_ca_pem"),
            ca_file: text(extras, "tlsCAFile"),
            connect_timeout,
        })
    }

    /// The driver's options, with a pool of `max_pool` connections.
    ///
    /// # Errors
    ///
    /// When the URL does not parse, its SRV record cannot be resolved, or
    /// the CA cannot be written for the driver.
    pub async fn client_options(&self, max_pool: u32) -> Result<ClientOptions> {
        let mut options = ClientOptions::parse(&self.url).await?;
        options.app_name = Some("dexaflow-engine".into());
        options.max_pool_size = Some(max_pool.max(1));
        options.min_pool_size = Some(0);
        options.connect_timeout = Some(self.connect_timeout);
        options.server_selection_timeout = Some(self.connect_timeout);
        options.retry_reads = Some(true);
        if let Some(user) = &self.user {
            let mechanism = self
                .auth_mechanism
                .as_deref()
                .map(str::parse::<AuthMechanism>)
                .transpose()
                .map_err(|e| Error::Config(format!("authMechanism: {e}")))?;
            options.credential = Some(
                Credential::builder()
                    .username(user.clone())
                    .password(self.password.clone())
                    .source(self.auth_source.clone())
                    .mechanism(mechanism)
                    .build(),
            );
        }
        options.tls = Some(if self.tls {
            let ca = match (&self.ca_pem, &self.ca_file) {
                (Some(pem), _) => Some(write_ca(pem)?),
                (None, Some(path)) => Some(path.into()),
                (None, None) => None,
            };
            Tls::Enabled(TlsOptions::builder().ca_file_path(ca).build())
        } else {
            Tls::Disabled
        });
        Ok(options)
    }
}

/// The driver reads a CA from a file: write the PEM text to one, named by
/// its content so every client of the process shares it.
fn write_ca(pem: &str) -> Result<std::path::PathBuf> {
    use std::hash::{DefaultHasher, Hash, Hasher};
    if !pem.contains("-----BEGIN CERTIFICATE-----") {
        return Err(Error::Config(
            "tls_ca_pem is not PEM text (no BEGIN CERTIFICATE line); a path goes in tlsCAFile"
                .into(),
        ));
    }
    let mut h = DefaultHasher::new();
    pem.hash(&mut h);
    let path = std::env::temp_dir().join(format!("dexaflow-mongodb-ca-{:016x}.pem", h.finish()));
    if !path.exists() {
        let tmp = path.with_extension(format!("{}.tmp", std::process::id()));
        let mut f = std::fs::File::create(&tmp)
            .map_err(|e| Error::Config(format!("writing the CA for the driver: {e}")))?;
        f.write_all(pem.as_bytes())
            .and_then(|()| f.sync_all())
            .and_then(|()| std::fs::rename(&tmp, &path))
            .map_err(|e| Error::Config(format!("writing the CA for the driver: {e}")))?;
    }
    Ok(path)
}

const HEX: &[u8; 16] = b"0123456789ABCDEF";

/// Percent encodes a URL query value.
fn encode(v: &str) -> String {
    let mut out = String::with_capacity(v.len());
    for b in v.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(char::from(b));
        } else {
            out.push('%');
            out.push(char::from(HEX[usize::from(b >> 4)]));
            out.push(char::from(HEX[usize::from(b & 0xf)]));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn extras(v: &Value) -> Map<String, Value> {
        v.as_object().cloned().unwrap_or_default()
    }

    fn cfg(host: &str, port: Option<u16>, e: &Value) -> Result<Config> {
        Config::from_connection(
            Some(host),
            port,
            Some("shop"),
            Some("u"),
            Some("p"),
            &extras(e),
        )
    }

    #[test]
    fn airflow_fields_become_a_url_without_credentials() {
        let c = cfg(
            "db.local",
            Some(27018),
            &json!({"replicaSet": "rs 0", "ssl": false}),
        )
        .unwrap();
        assert_eq!(c.url, "mongodb://db.local:27018/?replicaSet=rs%200");
        assert_eq!(c.database.as_deref(), Some("shop"));
        assert_eq!(
            (c.user.as_deref(), c.password.as_deref()),
            (Some("u"), Some("p"))
        );
        assert!(!c.tls);
        let c = cfg("cluster0.example.net", Some(27017), &json!({"srv": true})).unwrap();
        assert_eq!(c.url, "mongodb+srv://cluster0.example.net/");
        assert!(c.tls, "TLS is on by default");
        let c = cfg("a:1,b:2", Some(9), &json!({"tls": "true"})).unwrap();
        assert_eq!(c.url, "mongodb://a:1,b:2/");
        let c = cfg("mongodb://h/?w=1", None, &json!({"directConnection": true})).unwrap();
        assert_eq!(c.url, "mongodb://h/?w=1&directConnection=true");
        let c = cfg("mongodb://h", None, &json!({})).unwrap();
        assert_eq!(c.url, "mongodb://h");
        let c = cfg("h", None, &json!({"ssl": "FALSE"})).unwrap();
        assert!(!c.tls, "the text false turns TLS off");
        let c = cfg("h", None, &json!({"ssl": "True", "tls": true})).unwrap();
        assert!(c.tls, "ssl and tls may both be given when they agree");
        let c = cfg("h", None, &json!({"ssl": false, "tls": "false"})).unwrap();
        assert!(!c.tls);
    }

    #[test]
    fn unknown_insecure_and_contradictory_settings_are_refused() {
        let e = cfg("h", None, &json!({"maxPoolSize": 3})).unwrap_err();
        assert!(
            e.to_string().contains("\"maxPoolSize\" is not supported"),
            "{e}"
        );
        let e = cfg("h", None, &json!({"allow_insecure": true})).unwrap_err();
        assert!(e.to_string().contains("tls_ca_pem"), "{e}");
        let e = cfg("h", None, &json!({"ssl": true, "tls": false})).unwrap_err();
        assert!(e.to_string().contains("disagree"), "{e}");
        let e = cfg("h", None, &json!({"ssl": 1})).unwrap_err();
        assert!(e.to_string().contains("not true or false"), "{e}");
        let e = cfg("h", None, &json!({"tls": "yes"})).unwrap_err();
        assert!(e.to_string().contains("not true or false"), "{e}");
        let e = cfg("mongodb://u:p@h", None, &json!({})).unwrap_err();
        assert!(e.to_string().contains("holds credentials"), "{e}");
        let e = cfg("h", None, &json!({"connect_timeout": "soon"})).unwrap_err();
        assert!(e.to_string().contains("number of seconds"), "{e}");
        let e =
            Config::from_connection(Some(" "), None, None, None, None, &Map::new()).unwrap_err();
        assert!(e.to_string().contains("no host"), "{e}");
    }

    #[test]
    fn the_debug_form_hides_the_password() {
        let c = cfg("h", None, &json!({"connect_timeout": 5})).unwrap();
        assert_eq!(c.connect_timeout, Duration::from_secs(5));
        let debug = format!("{c:?}");
        assert!(!debug.contains("password"), "{debug}");
        assert!(debug.starts_with("Config {"), "{debug}");
        assert!(debug.contains("url: \"mongodb://h/\""), "{debug}");
    }

    #[tokio::test]
    async fn options_carry_the_credentials_the_pool_and_the_ca() {
        // A fresh PEM per run, so the file does not exist yet.
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let pem = format!("-----BEGIN CERTIFICATE-----\nMIIB{nonce}\n-----END CERTIFICATE-----\n");
        let pem = pem.as_str();
        let c = cfg(
            "h",
            Some(1),
            &json!({"authSource": "admin", "authMechanism": "SCRAM-SHA-256", "tls_ca_pem": pem}),
        )
        .unwrap();
        let o = c.client_options(3).await.unwrap();
        assert_eq!(o.max_pool_size, Some(3));
        let cred = o.credential.unwrap();
        assert_eq!(cred.username.as_deref(), Some("u"));
        assert_eq!(cred.source.as_deref(), Some("admin"));
        assert_eq!(cred.mechanism, Some(AuthMechanism::ScramSha256));
        let Some(Tls::Enabled(tls)) = o.tls else {
            panic!("TLS is on")
        };
        let path = tls.ca_file_path.unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), pem);
        std::fs::remove_file(&path).unwrap();
        let c = cfg("h", None, &json!({"tls_ca_pem": "/etc/ca.pem"})).unwrap();
        let e = c.client_options(1).await.unwrap_err();
        assert!(e.to_string().contains("tlsCAFile"), "{e}");
        let c = cfg("h", None, &json!({"ssl": false, "authMechanism": "NOPE"})).unwrap();
        let e = c.client_options(1).await.unwrap_err();
        assert!(e.to_string().contains("authMechanism"), "{e}");
        let c = Config::from_connection(Some("h"), None, None, None, None, &Map::new()).unwrap();
        let o = c.client_options(0).await.unwrap();
        assert!(o.credential.is_none());
        assert_eq!(o.max_pool_size, Some(1));
    }
}
