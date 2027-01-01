//! The MySQL client protocol, as much as the source needs: connect and
//! authenticate, run text queries for the control path, and stream the rows
//! of a prepared statement in the binary protocol for the bulk path.
//!
//! The packet structures and the authentication plugins come from
//! `mysql_common`, the protocol crate of the Rust MySQL drivers; framing,
//! the command flow and row access are here, so a bulk read hands the
//! decoder each row as a slice of the read buffer, with no allocation per
//! row or per value (ADR 0129 item 4).
//!
//! # Buffers
//!
//! One read buffer per connection, 256 KiB to start. A packet is returned
//! as a slice of it; the next read compacts the buffer first, so a slice
//! lives until the next call. A packet larger than the buffer grows it to
//! the packet's size; a payload of 16 MiB or more, which MySQL sends as
//! several packets, is joined in a second buffer. Writes are framed in a
//! reused buffer.

use std::time::Duration;

use mysql_common::auth::plugins::{ChallengeResponsePlugin, Context, Response};
use mysql_common::constants::{CapabilityFlags, ColumnType};
use mysql_common::io::ParseBuf;
use mysql_common::packets::{
    AuthMoreData, AuthPlugin, AuthSwitchRequest, Column, HandshakePacket, HandshakeResponse,
    SslRequest,
};
use mysql_common::proto::{MyDeserialize, MySerialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::error::{Error, Result};
use crate::tls::{Tls, Transport};

/// Largest payload of one packet; a payload this long continues in the next.
const MAX_PAYLOAD: usize = 0x00FF_FFFF;
/// Initial size of the read buffer.
const READ_BUFFER: usize = 256 << 10;
/// What the client asks for; the server's own flags narrow it.
const CLIENT_CAPS: [CapabilityFlags; 8] = [
    CapabilityFlags::CLIENT_PROTOCOL_41,
    CapabilityFlags::CLIENT_SECURE_CONNECTION,
    CapabilityFlags::CLIENT_PLUGIN_AUTH,
    CapabilityFlags::CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA,
    CapabilityFlags::CLIENT_DEPRECATE_EOF,
    CapabilityFlags::CLIENT_TRANSACTIONS,
    CapabilityFlags::CLIENT_LONG_PASSWORD,
    CapabilityFlags::CLIENT_LONG_FLAG,
];
/// `utf8mb4_0900_ai_ci`, the default collation of MySQL 8 and later.
const UTF8MB4_COLLATION: u8 = 255;

const COM_QUIT: u8 = 0x01;
const COM_QUERY: u8 = 0x03;
const COM_STMT_PREPARE: u8 = 0x16;
const COM_STMT_EXECUTE: u8 = 0x17;
const COM_STMT_CLOSE: u8 = 0x19;

/// Where and as whom to connect.
#[derive(Clone)]
pub struct Config {
    /// Host name or address.
    pub host: String,
    /// TCP port.
    pub port: u16,
    /// User name.
    pub user: String,
    /// Password; empty for none.
    pub password: String,
    /// Default database, if any.
    pub database: Option<String>,
    /// Longest a connection attempt may take.
    pub connect_timeout: Duration,
    /// Longest the client waits for the server's next bytes once
    /// connected; a server that stays silent longer fails the statement
    /// with a timeout instead of holding the read forever.
    pub read_timeout: Duration,
    /// TLS: required and verified unless disabled ([`crate::tls`]).
    pub tls: Tls,
    /// Largest payload the client accepts, so a broken or hostile server
    /// cannot make it allocate without bound: 1 GiB, MySQL's own ceiling
    /// for `max_allowed_packet`, by default.
    pub max_payload: usize,
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("user", &self.user)
            .field("password", &"<redacted>")
            .field("database", &self.database)
            .field("tls", &self.tls)
            .finish_non_exhaustive()
    }
}

impl Config {
    /// A configuration for `user` at `host:port`, with no password, no
    /// default database, and TLS verified against the public roots.
    #[must_use]
    pub fn new(host: impl Into<String>, port: u16, user: impl Into<String>) -> Self {
        Self {
            host: host.into(),
            port,
            user: user.into(),
            password: String::new(),
            database: None,
            connect_timeout: Duration::from_secs(10),
            read_timeout: Duration::from_mins(30),
            tls: Tls::verify_identity(),
            max_payload: 1 << 30,
        }
    }

    /// The configuration of a Dexaflow connection: its host, port (3306 when
    /// unset), database, user and password, and the extras `ssl-mode`
    /// (`VERIFY_IDENTITY`, the default, or `DISABLED`), `ssl-ca` (the PEM
    /// text of the roots, or the path of a PEM file of them) and
    /// `connect_timeout` (seconds).
    ///
    /// # Errors
    ///
    /// [`Error::InvalidRequest`] without a host, for another extra or
    /// `ssl-mode`, a timeout that is not a whole number of seconds, or an
    /// `ssl-ca` that cannot be read.
    pub fn from_connection(
        host: Option<&str>,
        port: Option<u16>,
        database: Option<&str>,
        user: &str,
        password: Option<&str>,
        extras: &serde_json::Map<String, serde_json::Value>,
    ) -> Result<Self> {
        const KNOWN: [&str; 3] = ["ssl-mode", "ssl-ca", "connect_timeout"];
        if let Some(k) = extras.keys().find(|k| !KNOWN.contains(&k.as_str())) {
            return Err(Error::InvalidRequest(format!(
                "connection extra {k:?} is not supported; supported: {}",
                KNOWN.join(", ")
            )));
        }
        let text = |k: &str| {
            extras.get(k).map(|v| match v {
                serde_json::Value::String(s) => s.clone(),
                other => other.to_string(),
            })
        };
        let host = host
            .filter(|h| !h.is_empty())
            .ok_or_else(|| Error::InvalidRequest("the connection has no host".into()))?;
        let mut config = Self::new(host, port.unwrap_or(3306), user);
        password
            .unwrap_or_default()
            .clone_into(&mut config.password);
        config.database = database.filter(|d| !d.is_empty()).map(str::to_owned);
        config.tls = tls_of(text("ssl-mode").as_deref(), text("ssl-ca"))?;
        if let Some(t) = text("connect_timeout") {
            let secs: u64 = t.parse().map_err(|_| {
                Error::InvalidRequest(format!("connect_timeout {t:?} is not a number of seconds"))
            })?;
            config.connect_timeout = Duration::from_secs(secs);
        }
        Ok(config)
    }

    /// Parses `mysql://user[:password]@host[:port][/database][?options]`.
    /// User and password may be percent encoded. The options are
    /// `ssl-mode`, `VERIFY_IDENTITY` (the default) or `DISABLED`, and
    /// `ssl-ca`, the path of a PEM file of roots to verify the server with
    /// instead of the public ones.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidRequest`] when the URL does not have that shape, for
    /// another `ssl-mode` or option, or when `ssl-ca` cannot be read.
    pub fn from_url(url: &str) -> Result<Self> {
        let bad = || {
            Error::InvalidRequest(
                "expected mysql://user[:password]@host[:port][/database][?options]".into(),
            )
        };
        let rest = url.strip_prefix("mysql://").ok_or_else(bad)?;
        let (rest, options) = rest.split_once('?').unwrap_or((rest, ""));
        let tls = tls_options(options)?;
        let (auth, rest) = rest.rsplit_once('@').ok_or_else(bad)?;
        let (user, password) = match auth.split_once(':') {
            Some((u, p)) => (percent_decode(u)?, percent_decode(p)?),
            None => (percent_decode(auth)?, String::new()),
        };
        let (hostport, database) = match rest.split_once('/') {
            Some((h, d)) if !d.is_empty() => (h, Some(percent_decode(d)?)),
            Some((h, _)) => (h, None),
            None => (rest, None),
        };
        let (host, port) = match hostport.rsplit_once(':') {
            Some((h, p)) => (h, p.parse().map_err(|_| bad())?),
            None => (hostport, 3306),
        };
        if host.is_empty() || user.is_empty() {
            return Err(bad());
        }
        Ok(Self {
            password,
            database,
            tls,
            ..Self::new(host, port, user)
        })
    }
}

/// The TLS of the `ssl-mode` and `ssl-ca` options of a URL.
fn tls_options(options: &str) -> Result<Tls> {
    let mut mode = None;
    let mut ca = None;
    for pair in options.split('&').filter(|p| !p.is_empty()) {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        let v = percent_decode(v)?;
        match k {
            "ssl-mode" => mode = Some(v),
            "ssl-ca" => ca = Some(v),
            _ => {
                return Err(Error::InvalidRequest(format!(
                    "unknown connection option {k:?}: only ssl-mode and ssl-ca are read"
                )));
            }
        }
    }
    tls_of(mode.as_deref(), ca)
}

/// The TLS of an `ssl-mode` and an `ssl-ca`: the PEM text of the roots,
/// as a connection extra can carry it into a pod that has no file of it,
/// or the path of a PEM file.
fn tls_of(mode: Option<&str>, ca: Option<String>) -> Result<Tls> {
    match (mode.unwrap_or("VERIFY_IDENTITY"), ca) {
        ("DISABLED", None) => Ok(Tls::disabled()),
        ("DISABLED", Some(_)) => Err(Error::InvalidRequest(
            "ssl-ca needs ssl-mode=VERIFY_IDENTITY".into(),
        )),
        ("VERIFY_IDENTITY", None) => Ok(Tls::verify_identity()),
        ("VERIFY_IDENTITY", Some(ca)) if ca.contains("-----BEGIN ") => {
            Tls::verify_identity_with_roots(ca.as_bytes())
        }
        ("VERIFY_IDENTITY", Some(path)) => {
            let pem = std::fs::read(&path).map_err(|e| {
                Error::InvalidRequest(format!("ssl-ca {path:?} cannot be read: {e}"))
            })?;
            Tls::verify_identity_with_roots(&pem)
        }
        (other, _) => Err(Error::InvalidRequest(format!(
            "ssl-mode={other} is not supported: use VERIFY_IDENTITY, or DISABLED on a \
             network you trust (PREFERRED, REQUIRED and VERIFY_CA let someone on the path \
             read or change the rows)"
        ))),
    }
}

fn percent_decode(s: &str) -> Result<String> {
    let bad = || Error::InvalidRequest(format!("bad percent escape in {s:?}"));
    let mut out = Vec::with_capacity(s.len());
    let mut bytes = s.bytes();
    while let Some(b) = bytes.next() {
        if b == b'%' {
            let hex = [bytes.next().ok_or_else(bad)?, bytes.next().ok_or_else(bad)?];
            let hex = std::str::from_utf8(&hex)
                .ok()
                .and_then(|h| u8::from_str_radix(h, 16).ok())
                .ok_or_else(bad)?;
            out.push(hex);
        } else {
            out.push(b);
        }
    }
    String::from_utf8(out).map_err(|_| Error::InvalidRequest(format!("{s:?} is not UTF-8")))
}

/// One column of a result, as the source needs it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResultColumn {
    pub(crate) name: String,
    pub(crate) column_type: ColumnType,
    pub(crate) unsigned: bool,
    pub(crate) binary_charset: bool,
}

impl ResultColumn {
    fn from_column(c: &Column) -> Self {
        Self {
            name: c.name_str().into_owned(),
            column_type: c.column_type(),
            unsigned: c
                .flags()
                .contains(mysql_common::constants::ColumnFlags::UNSIGNED_FLAG),
            binary_charset: c.character_set() == 63,
        }
    }
}

/// The rows of a text query: each value as the server printed it, `None`
/// for NULL.
pub type TextRows = Vec<Vec<Option<String>>>;

/// Where the last payload is.
enum At {
    Buf(usize, usize),
    Joined,
}

/// One connection. The source uses it for every statement; it is public
/// for tools and tests that need the control path (DDL, text queries).
pub struct Conn {
    stream: Transport,
    read_timeout: Duration,
    max_payload: usize,
    buf: Vec<u8>,
    start: usize,
    end: usize,
    joined: Vec<u8>,
    /// Whether `joined` holds the first packets of a payload that goes on.
    joining: bool,
    out: Vec<u8>,
    seq: u8,
    connection_id: u32,
    server_version: (u16, u16, u16),
    /// Rows of an executed statement are still on the wire.
    streaming: bool,
}

impl std::fmt::Debug for Conn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Conn")
            .field("connection_id", &self.connection_id)
            .field("server_version", &self.server_version)
            .finish_non_exhaustive()
    }
}

struct AuthCtx<'a> {
    pass: &'a [u8],
    scramble: &'a [u8],
    tls: bool,
}

impl Context for AuthCtx<'_> {
    fn pass(&self) -> &[u8] {
        self.pass
    }
    fn is_ipc_transport(&self) -> bool {
        false
    }
    fn is_tls_transport(&self) -> bool {
        self.tls
    }
    fn scramble(&self) -> &[u8] {
        self.scramble
    }
    /// No key is known up front: `caching_sha2_password` then asks the
    /// server for it.
    fn server_key_pem(&self) -> Option<&[u8]> {
        None
    }
}

/// `mysql_clear_password` sends the password as is: only inside TLS.
fn refuse_clear_password(plugin: &AuthPlugin<'_>, tls: bool) -> Result<()> {
    if !tls && matches!(plugin, AuthPlugin::MysqlClearPassword) {
        return Err(Error::Auth(
            "the server asks for the password in clear on a connection without TLS".into(),
        ));
    }
    Ok(())
}

fn protocol(what: impl std::fmt::Display) -> Error {
    Error::Protocol(what.to_string())
}

impl Conn {
    /// Connects and authenticates.
    ///
    /// # Errors
    ///
    /// The network's, the server's or the authentication's errors.
    pub async fn connect(config: &Config) -> Result<Self> {
        let stream = tokio::time::timeout(
            config.connect_timeout,
            TcpStream::connect((config.host.as_str(), config.port)),
        )
        .await
        .map_err(|_| {
            Error::Io(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!("connecting to {}:{}", config.host, config.port),
            ))
        })??;
        stream.set_nodelay(true)?;
        let mut conn = Self {
            stream: Transport::Plain(stream),
            read_timeout: config.read_timeout,
            max_payload: config.max_payload,
            buf: vec![0; READ_BUFFER],
            start: 0,
            end: 0,
            joined: Vec::new(),
            joining: false,
            out: Vec::with_capacity(256),
            seq: 0,
            connection_id: 0,
            server_version: (0, 0, 0),
            streaming: false,
        };
        tokio::time::timeout(config.connect_timeout, conn.handshake(config))
            .await
            .map_err(|_| {
                Error::Io(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "MySQL handshake",
                ))
            })??;
        Ok(conn)
    }

    /// The server's id of this connection.
    #[must_use]
    pub fn connection_id(&self) -> u32 {
        self.connection_id
    }

    /// The server version.
    #[must_use]
    pub fn server_version(&self) -> (u16, u16, u16) {
        self.server_version
    }

    fn client_caps() -> CapabilityFlags {
        CLIENT_CAPS.into_iter().collect()
    }

    async fn handshake(&mut self, config: &Config) -> Result<()> {
        let (nonce, plugin, server_caps, id, version) = {
            let p = self.read_payload().await?;
            if p.first() == Some(&0xFF) {
                return Err(server_error(p));
            }
            let hs = HandshakePacket::deserialize((), &mut ParseBuf(p))
                .map_err(|e| protocol(format!("handshake: {e}")))?;
            let plugin = hs
                .auth_plugin()
                .unwrap_or(AuthPlugin::MysqlNativePassword)
                .into_owned();
            (
                hs.nonce(),
                plugin,
                hs.capabilities(),
                hs.connection_id(),
                hs.server_version_parsed().unwrap_or_default(),
            )
        };
        self.connection_id = id;
        self.server_version = version;
        // `HandshakeResponse` adds `CLIENT_CONNECT_WITH_DB` when a database
        // is given.
        let mut caps = Self::client_caps() & server_caps;
        if !(caps.contains(CapabilityFlags::CLIENT_PROTOCOL_41)
            && caps.contains(CapabilityFlags::CLIENT_PLUGIN_AUTH))
        {
            return Err(protocol("the server speaks a protocol older than 4.1"));
        }
        if config.tls.is_enabled() {
            if !server_caps.contains(CapabilityFlags::CLIENT_SSL) {
                return Err(Error::InvalidRequest(format!(
                    "{}:{} does not offer TLS; give it a certificate, or say \
                     ssl-mode=DISABLED for a network you trust",
                    config.host, config.port
                )));
            }
            caps.insert(CapabilityFlags::CLIENT_SSL);
            let mut request = Vec::new();
            SslRequest::new(caps, 1 << 30, UTF8MB4_COLLATION).serialize(&mut request);
            self.write_payload(&request).await?;
            let Transport::Plain(tcp) = std::mem::replace(&mut self.stream, Transport::Upgrading)
            else {
                return Err(protocol("the connection is already encrypted"));
            };
            self.stream = config.tls.upgrade(tcp, &config.host).await?;
        }
        refuse_clear_password(&plugin, self.stream.is_tls())?;
        let pass = config.password.as_bytes();
        let mut proc = plugin.init().map_err(|e| Error::Auth(e.to_string()))?;
        let first = proc
            .run(
                AuthCtx {
                    pass,
                    scramble: &nonce,
                    tls: self.stream.is_tls(),
                },
                &nonce,
            )
            .map_err(|e| Error::Auth(format!("{e:?}")))?;
        let response = HandshakeResponse::new(
            first.data().map(<[u8]>::to_vec),
            self.server_version,
            Some(config.user.as_bytes().to_vec()),
            config.database.as_ref().map(|d| d.as_bytes().to_vec()),
            Some(plugin.clone()),
            caps,
            None,
            1 << 30,
        );
        // The collation byte of the response says how the server talks to
        // this connection.
        let mut payload = Vec::new();
        response.serialize(&mut payload);
        if let Some(c) = payload.get_mut(8) {
            *c = UTF8MB4_COLLATION;
        }
        self.write_payload(&payload).await?;
        self.authenticate(proc, nonce, pass).await
    }

    /// Answers the server's authentication packets until it accepts or
    /// refuses: plugin switches, extra data (the RSA key exchange of
    /// `caching_sha2_password`), and the final OK or error.
    async fn authenticate(
        &mut self,
        mut proc: mysql_common::auth::plugins::AuthProc,
        mut nonce: Vec<u8>,
        pass: &[u8],
    ) -> Result<()> {
        let tls = self.stream.is_tls();
        loop {
            let reply = {
                let p = self.read_payload().await?;
                match p.first() {
                    Some(0x00) => return Ok(()),
                    Some(0xFF) => return Err(server_error(p)),
                    Some(0xFE) => {
                        let sw = AuthSwitchRequest::deserialize((), &mut ParseBuf(p))
                            .map_err(|e| protocol(format!("auth switch: {e}")))?;
                        nonce = sw.plugin_data().to_vec();
                        refuse_clear_password(&sw.auth_plugin(), tls)?;
                        proc = sw
                            .auth_plugin()
                            .init()
                            .map_err(|e| Error::Auth(e.to_string()))?;
                        proc.run(
                            AuthCtx {
                                pass,
                                scramble: &nonce,
                                tls,
                            },
                            &nonce,
                        )
                    }
                    Some(0x01) => {
                        let more = AuthMoreData::deserialize((), &mut ParseBuf(p))
                            .map_err(|e| protocol(format!("auth data: {e}")))?;
                        proc.run(
                            AuthCtx {
                                pass,
                                scramble: &nonce,
                                tls,
                            },
                            more.data(),
                        )
                    }
                    _ => return Err(protocol("unexpected packet during authentication")),
                }
            }
            .map_err(|e| Error::Auth(format!("{e:?}")))?;
            match reply {
                Response::Next { packet: Some(p) } | Response::Last { packet: Some(p) } => {
                    self.write_payload(&p).await?;
                }
                Response::Next { packet: None } | Response::Last { packet: None } => {}
            }
        }
    }

    /// Sends a command: the sequence starts again at zero.
    async fn command(&mut self, cmd: u8, body: &[u8]) -> Result<()> {
        if self.streaming {
            return Err(protocol(
                "a command was sent while rows are still streaming",
            ));
        }
        self.seq = 0;
        let mut payload = std::mem::take(&mut self.out);
        payload.clear();
        payload.push(cmd);
        payload.extend_from_slice(body);
        let r = self.write_payload(&payload).await;
        self.out = payload;
        r
    }

    async fn write_payload(&mut self, payload: &[u8]) -> Result<()> {
        let mut framed = Vec::with_capacity(payload.len() + 4);
        let mut chunks = payload.chunks(MAX_PAYLOAD).peekable();
        while let Some(chunk) = chunks.next() {
            push_header(&mut framed, chunk.len(), self.seq);
            self.seq = self.seq.wrapping_add(1);
            framed.extend_from_slice(chunk);
            if chunks.peek().is_none() && chunk.len() == MAX_PAYLOAD {
                push_header(&mut framed, 0, self.seq);
                self.seq = self.seq.wrapping_add(1);
            }
        }
        if payload.is_empty() {
            push_header(&mut framed, 0, self.seq);
            self.seq = self.seq.wrapping_add(1);
        }
        self.stream.write_all(&framed).await?;
        Ok(())
    }

    /// Makes at least `need` bytes available from `start`, compacting the
    /// buffer first and growing it when it is too small.
    async fn fill(&mut self, need: usize) -> Result<()> {
        if self.end - self.start >= need {
            return Ok(());
        }
        if self.start != 0 {
            self.buf.copy_within(self.start..self.end, 0);
            self.end -= self.start;
            self.start = 0;
        }
        self.buf.resize(self.buf.len().max(need), 0);
        while self.end < need {
            let n = tokio::time::timeout(
                self.read_timeout,
                self.stream.read(&mut self.buf[self.end..]),
            )
            .await
            .map_err(|_| {
                Error::Io(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    format!(
                        "the server sent nothing for {} s",
                        self.read_timeout.as_secs()
                    ),
                ))
            })??;
            if n == 0 {
                return Err(Error::Io(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "the server closed the connection",
                )));
            }
            self.end += n;
        }
        Ok(())
    }

    /// The next packet's payload, joined when it spans several packets.
    async fn read_payload(&mut self) -> Result<&[u8]> {
        let at = self.read_at().await?;
        Ok(self.slice(&at))
    }

    fn slice(&self, at: &At) -> &[u8] {
        match *at {
            At::Buf(s, e) => &self.buf[s..e],
            At::Joined => &self.joined,
        }
    }

    /// Reads the next payload and says where it is. It stays there until
    /// the next read.
    ///
    /// A read dropped at an await loses nothing: each packet is checked
    /// and consumed only once it is whole in the buffer, and the part of a
    /// payload already joined stays in `joined`, so the next call goes on
    /// where the dropped one stopped.
    async fn read_at(&mut self) -> Result<At> {
        loop {
            self.fill(4).await?;
            let (len, seq) = header(&self.buf[self.start..self.start + 4]);
            if !self.joining && len < MAX_PAYLOAD {
                self.fill(4 + len).await?;
                self.check_seq(seq)?;
                let s = self.start + 4;
                self.start = s + len;
                return Ok(At::Buf(s, s + len));
            }
            let have = if self.joining { self.joined.len() } else { 0 };
            if have + len > self.max_payload {
                self.joining = false;
                return Err(protocol(format!(
                    "the server sent a payload larger than {} bytes",
                    self.max_payload
                )));
            }
            self.fill(4 + len).await?;
            // Nothing below awaits.
            self.check_seq(seq)?;
            if !self.joining {
                self.joined.clear();
                self.joining = true;
            }
            let s = self.start + 4;
            self.joined.extend_from_slice(&self.buf[s..s + len]);
            self.start = s + len;
            if len < MAX_PAYLOAD {
                self.joining = false;
                return Ok(At::Joined);
            }
        }
    }

    fn check_seq(&mut self, seq: u8) -> Result<()> {
        if seq != self.seq {
            return Err(protocol(format!(
                "packet out of order: got {seq}, expected {}",
                self.seq
            )));
        }
        self.seq = self.seq.wrapping_add(1);
        Ok(())
    }

    /// Runs a statement that returns no rows; rows it returns anyway are
    /// read and dropped.
    ///
    /// # Errors
    ///
    /// The server's errors.
    pub async fn exec(&mut self, sql: &str) -> Result<()> {
        self.query(sql).await.map(|_| ())
    }

    /// Runs a text query and returns every row.
    ///
    /// # Errors
    ///
    /// The server's errors.
    pub async fn query(&mut self, sql: &str) -> Result<TextRows> {
        self.command(COM_QUERY, sql.as_bytes()).await?;
        let count = {
            let p = self.read_payload().await?;
            match p.first() {
                Some(0x00) => return Ok(Vec::new()),
                Some(0xFF) => return Err(server_error(p)),
                Some(0xFB) => return Err(protocol("the server asked for a local file")),
                _ => column_count(p)?,
            }
        };
        self.skip_definitions(count).await?;
        let mut rows = Vec::new();
        loop {
            let p = self.read_payload().await?;
            if is_terminator(p) {
                return Ok(rows);
            }
            if p.first() == Some(&0xFF) {
                return Err(server_error(p));
            }
            rows.push(text_row(p, count)?);
        }
    }

    async fn skip_definitions(&mut self, count: usize) -> Result<()> {
        for _ in 0..count {
            self.read_payload().await?;
        }
        Ok(())
    }

    async fn definitions(&mut self, count: usize) -> Result<Vec<ResultColumn>> {
        let mut out = Vec::with_capacity(count);
        for _ in 0..count {
            let p = self.read_payload().await?;
            let c = Column::deserialize((), &mut ParseBuf(p))
                .map_err(|e| protocol(format!("column definition: {e}")))?;
            out.push(ResultColumn::from_column(&c));
        }
        Ok(out)
    }

    /// Prepares a statement without parameters; returns its id and the
    /// columns it will return.
    pub(crate) async fn prepare(&mut self, sql: &str) -> Result<(u32, Vec<ResultColumn>)> {
        self.command(COM_STMT_PREPARE, sql.as_bytes()).await?;
        let (id, columns, params) = {
            let p = self.read_payload().await?;
            match p.first() {
                Some(0x00) if p.len() >= 9 => (
                    u32::from_le_bytes([p[1], p[2], p[3], p[4]]),
                    usize::from(u16::from_le_bytes([p[5], p[6]])),
                    usize::from(u16::from_le_bytes([p[7], p[8]])),
                ),
                Some(0xFF) => return Err(server_error(p)),
                _ => return Err(protocol("bad prepare response")),
            }
        };
        self.skip_definitions(params).await?;
        let cols = self.definitions(columns).await?;
        Ok((id, cols))
    }

    /// Executes a prepared statement; its rows are then read with
    /// [`Conn::next_row`] until it returns `None`.
    pub(crate) async fn execute(&mut self, id: u32) -> Result<Vec<ResultColumn>> {
        let mut body = [0u8; 9];
        body[..4].copy_from_slice(&id.to_le_bytes());
        // No cursor, one iteration.
        body[5..9].copy_from_slice(&1u32.to_le_bytes());
        self.command(COM_STMT_EXECUTE, &body).await?;
        let count = {
            let p = self.read_payload().await?;
            match p.first() {
                Some(0x00) => return Ok(Vec::new()),
                Some(0xFF) => return Err(server_error(p)),
                _ => column_count(p)?,
            }
        };
        let cols = self.definitions(count).await?;
        self.streaming = true;
        Ok(cols)
    }

    /// The next binary row of the executing statement, as its payload, or
    /// `None` after the last. An error the server sends mid stream (a
    /// killed query, a table definition that changed) ends the stream.
    pub(crate) async fn next_row(&mut self) -> Result<Option<&[u8]>> {
        if !self.streaming {
            return Ok(None);
        }
        let at = self.read_at().await?;
        let p = self.slice(&at);
        if is_terminator(p) {
            self.streaming = false;
            return Ok(None);
        }
        if p.first() == Some(&0xFF) {
            self.streaming = false;
            return Err(server_error(self.slice(&at)));
        }
        Ok(Some(self.slice(&at)))
    }

    /// Sends a command packet that `mysql_common` serialized, command byte
    /// first, and reads its OK or error reply.
    pub(crate) async fn command_ok(&mut self, packet: &[u8]) -> Result<()> {
        let (&cmd, body) = packet
            .split_first()
            .ok_or_else(|| protocol("an empty command packet"))?;
        self.command(cmd, body).await?;
        let p = self.read_payload().await?;
        match p.first() {
            Some(0x00) => Ok(()),
            Some(0xFF) => Err(server_error(p)),
            _ => Err(protocol("the server did not answer the command with OK")),
        }
    }

    /// Asks for the binlog with a serialized `COM_BINLOG_DUMP_GTID` packet;
    /// the connection then only reads events with
    /// [`Conn::next_binlog_event`].
    pub(crate) async fn start_binlog(&mut self, dump: &[u8]) -> Result<()> {
        let (&cmd, body) = dump
            .split_first()
            .ok_or_else(|| protocol("an empty command packet"))?;
        self.command(cmd, body).await?;
        self.streaming = true;
        Ok(())
    }

    /// The next binlog event of the dump, without the OK byte the server
    /// puts before each, or `None` when the server ends the stream. The
    /// event stays in the buffer until the next read. An error the server
    /// sends (a purged binlog, a GTID it cannot serve) ends the stream.
    pub(crate) async fn next_binlog_event(&mut self) -> Result<Option<&[u8]>> {
        if !self.streaming {
            return Ok(None);
        }
        let at = self.read_at().await?;
        let p = self.slice(&at);
        match p.first() {
            Some(0x00) => Ok(Some(&self.slice(&at)[1..])),
            Some(0xFE) if p.len() < 9 => {
                self.streaming = false;
                Ok(None)
            }
            Some(0xFF) => {
                self.streaming = false;
                Err(server_error(self.slice(&at)))
            }
            _ => {
                self.streaming = false;
                Err(protocol(
                    "a binlog packet that is neither an event nor an end",
                ))
            }
        }
    }

    /// Closes a prepared statement. The server sends no reply.
    pub(crate) async fn close_stmt(&mut self, id: u32) -> Result<()> {
        self.command(COM_STMT_CLOSE, &id.to_le_bytes()).await
    }

    /// Tells the server the connection ends.
    ///
    /// # Errors
    ///
    /// The network's errors.
    pub async fn quit(mut self) -> Result<()> {
        if self.streaming {
            return Ok(());
        }
        self.command(COM_QUIT, &[]).await?;
        self.stream.shutdown().await.ok();
        Ok(())
    }
}

/// Reads a length encoded integer at `p[*at]`, advancing `at`. `None` is
/// the NULL marker of a text row.
pub(crate) fn lenenc(p: &[u8], at: &mut usize) -> Result<Option<u64>> {
    let first = *p.get(*at).ok_or_else(|| protocol("truncated length"))?;
    let len = match first {
        0xFB => {
            *at += 1;
            return Ok(None);
        }
        0xFC => 2,
        0xFD => 3,
        0xFE => 8,
        0xFF => return Err(protocol("bad length marker")),
        v => {
            *at += 1;
            return Ok(Some(u64::from(v)));
        }
    };
    let bytes = p
        .get(*at + 1..*at + 1 + len)
        .ok_or_else(|| protocol("truncated length"))?;
    let mut v = 0u64;
    for (i, b) in bytes.iter().enumerate() {
        v |= u64::from(*b) << (8 * i);
    }
    *at += 1 + len;
    Ok(Some(v))
}

/// The column count that starts a result set. A prepared statement's
/// count is two bytes, and no server sends more columns than that in a
/// result: a larger count is refused before anything is allocated for it.
fn column_count(p: &[u8]) -> Result<usize> {
    let mut at = 0;
    lenenc(p, &mut at)?
        .and_then(|v| u16::try_from(v).ok())
        .map(usize::from)
        .ok_or_else(|| protocol("bad column count"))
}

/// The OK packet that ends a result set when `CLIENT_DEPRECATE_EOF` is on.
/// A text row can start with 0xFE only when its first value is 16 MiB or
/// longer, which makes the packet longer than any terminator.
fn is_terminator(p: &[u8]) -> bool {
    p.first() == Some(&0xFE) && p.len() < 0xFF_FFFF
}

fn text_row(p: &[u8], count: usize) -> Result<Vec<Option<String>>> {
    let mut at = 0;
    let mut row = Vec::with_capacity(count);
    for _ in 0..count {
        match lenenc(p, &mut at)? {
            None => row.push(None),
            Some(len) => {
                let len = usize::try_from(len).map_err(|_| protocol("bad value length"))?;
                let v = p
                    .get(at..at + len)
                    .ok_or_else(|| protocol("truncated value"))?;
                row.push(Some(String::from_utf8_lossy(v).into_owned()));
                at += len;
            }
        }
    }
    Ok(row)
}

fn push_header(out: &mut Vec<u8>, len: usize, seq: u8) {
    let l = u32::try_from(len).unwrap_or(0).to_le_bytes();
    out.extend_from_slice(&[l[0], l[1], l[2], seq]);
}

fn header(h: &[u8]) -> (usize, u8) {
    let len = u32::from_le_bytes([h[0], h[1], h[2], 0]);
    (usize::try_from(len).unwrap_or(usize::MAX), h[3])
}

/// The error a server sent in an ERR packet.
pub(crate) fn server_error(p: &[u8]) -> Error {
    if p.len() < 3 {
        return protocol("short error packet");
    }
    let code = u16::from_le_bytes([p[1], p[2]]);
    let (state, msg) = if p.get(3) == Some(&b'#') && p.len() >= 9 {
        (String::from_utf8_lossy(&p[4..9]).into_owned(), &p[9..])
    } else {
        (String::new(), &p[3..])
    };
    Error::Server {
        code,
        state,
        message: String::from_utf8_lossy(msg).into_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn urls_parse_with_defaults_and_escapes() {
        let c = Config::from_url("mysql://u%40x:p%3Aw@db.local:3307/app").unwrap();
        assert_eq!(
            (
                c.host.as_str(),
                c.port,
                c.user.as_str(),
                c.password.as_str()
            ),
            ("db.local", 3307, "u@x", "p:w")
        );
        assert_eq!(c.database.as_deref(), Some("app"));
        let c = Config::from_url("mysql://root@127.0.0.1").unwrap();
        assert_eq!((c.port, c.password.as_str(), c.database), (3306, "", None));
        let c = Config::from_url("mysql://root:a@b@h/").unwrap();
        assert_eq!(
            (c.password.as_str(), c.host.as_str(), c.database),
            ("a@b", "h", None)
        );
        for bad in [
            "postgres://u@h",
            "mysql://h",
            "mysql://@h",
            "mysql://u@",
            "mysql://u@h:port",
            "mysql://u%zz@h",
            "mysql://u%ff@h",
        ] {
            assert!(Config::from_url(bad).is_err(), "{bad}");
        }
        assert!(
            !format!("{:?}", Config::from_url("mysql://u:secret@h").unwrap()).contains("secret")
        );
    }

    #[test]
    fn length_encoded_integers() {
        let cases: [(&[u8], Option<u64>, usize); 5] = [
            (&[0x05], Some(5), 1),
            (&[0xFB], None, 1),
            (&[0xFC, 0x34, 0x12], Some(0x1234), 3),
            (&[0xFD, 0x01, 0x02, 0x03], Some(0x03_0201), 4),
            (
                &[0xFE, 1, 0, 0, 0, 0, 0, 0, 0x80],
                Some(0x8000_0000_0000_0001),
                9,
            ),
        ];
        for (bytes, value, used) in cases {
            let mut at = 0;
            assert_eq!(lenenc(bytes, &mut at).unwrap(), value, "{bytes:?}");
            assert_eq!(at, used);
        }
        for bad in [&[][..], &[0xFF], &[0xFC, 0x01], &[0xFE, 1, 2]] {
            assert!(lenenc(bad, &mut 0).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn headers_and_terminators() {
        let mut out = Vec::new();
        push_header(&mut out, 0x01_0203, 7);
        assert_eq!(out, [0x03, 0x02, 0x01, 7]);
        assert_eq!(header(&out), (0x01_0203, 7));
        assert!(is_terminator(&[0xFE, 0, 0, 2, 0]));
        assert!(!is_terminator(&[0x00, 0xFE]));
        assert!(!is_terminator(&[]));
        assert_eq!(column_count(&[3]).unwrap(), 3);
        assert_eq!(column_count(&[0xFC, 0xFF, 0xFF]).unwrap(), 65_535);
        assert!(column_count(&[0xFD, 0, 0, 1]).is_err());
        assert!(column_count(&[0xFB]).is_err());
    }

    #[test]
    fn text_rows_hold_nulls_and_values() {
        let row = text_row(&[1, b'a', 0xFB, 0], 3).unwrap();
        assert_eq!(row, vec![Some("a".into()), None, Some(String::new())]);
        assert!(text_row(&[5, b'a'], 1).is_err());
    }

    #[test]
    fn error_packets_carry_code_state_and_message() {
        let e = server_error(b"\xFF\x7A\x04#42S02no table");
        assert_eq!(
            e.to_string(),
            "mysql: no table (error 1146, SQLSTATE 42S02)"
        );
        let e = server_error(b"\xFF\x7A\x04old");
        assert!(
            matches!(e, Error::Server { code: 1146, ref state, ref message } if state.is_empty() && message == "old")
        );
        assert!(matches!(server_error(b"\xFF\x01"), Error::Protocol(_)));
    }

    fn server() -> Option<Config> {
        std::env::var("DEXAFLOW_ENGINE_TEST_MYSQL").ok().map(|u| {
            let mut c = Config::from_url(&u).unwrap();
            // The server answers in milliseconds; a read that hangs fails
            // the test well inside the mutation limit.
            c.read_timeout = Duration::from_secs(3);
            c
        })
    }

    #[tokio::test]
    async fn text_and_binary_results_from_a_real_server() {
        let Some(config) = server() else { return };
        let mut c = Conn::connect(&config).await.unwrap();
        assert!(c.connection_id() > 0);
        assert!(c.server_version().0 >= 8);
        let rows = c
            .query("SELECT 1, NULL, 'é' UNION ALL SELECT 2, 'x', ''")
            .await
            .unwrap();
        assert_eq!(
            rows,
            vec![
                vec![Some("1".into()), None, Some("é".into())],
                vec![Some("2".into()), Some("x".into()), Some(String::new())],
            ]
        );
        c.exec("SET @a = 1").await.unwrap();
        assert!(c.query("SELECT 1").await.is_ok());
        let e = c
            .query("SELECT * FROM mysql.no_such_table")
            .await
            .unwrap_err();
        assert_eq!(e.server_code(), Some(1146), "{e}");
        let (id, cols) = c
            .prepare("SELECT CAST(7 AS SIGNED) AS a, REPEAT('z', 300000) AS b")
            .await
            .unwrap();
        assert_eq!(cols.len(), 2);
        assert_eq!(cols[0].name, "a");
        let cols = c.execute(id).await.unwrap();
        assert_eq!(cols[0].column_type, ColumnType::MYSQL_TYPE_LONGLONG);
        let row = c.next_row().await.unwrap().unwrap().to_vec();
        assert_eq!(row[0], 0x00);
        assert!(row.len() > 300_000);
        assert!(
            c.query("SELECT 1").await.is_err(),
            "commands wait for the rows"
        );
        assert!(c.next_row().await.unwrap().is_none());
        assert!(c.next_row().await.unwrap().is_none());
        c.close_stmt(id).await.unwrap();
        assert_eq!(
            c.query("SELECT 3").await.unwrap(),
            vec![vec![Some("3".into())]]
        );
        c.quit().await.unwrap();
    }

    #[tokio::test]
    async fn payloads_of_16_mib_and_more_are_joined() {
        let Some(config) = server() else { return };
        let mut c = Conn::connect(&config).await.unwrap();
        for len in [MAX_PAYLOAD - 8, MAX_PAYLOAD + 10, 2 * MAX_PAYLOAD + 3] {
            let rows = c
                .query(&format!("SELECT REPEAT('q', {len}) AS v, 'tail'"))
                .await
                .unwrap();
            let v = rows[0][0].as_ref().unwrap();
            assert_eq!(v.len(), len);
            assert_eq!(rows[0][1].as_deref(), Some("tail"));
        }
        // A statement of more than 16 MiB is split on the way out too.
        let big = "x".repeat(MAX_PAYLOAD + 1);
        let rows = c.query(&format!("SELECT LENGTH('{big}')")).await.unwrap();
        assert_eq!(
            rows[0][0].as_deref(),
            Some((MAX_PAYLOAD + 1).to_string().as_str())
        );
    }

    #[tokio::test]
    async fn bad_credentials_are_refused() {
        let Some(mut config) = server() else { return };
        config.password = "wrong".into();
        let e = Conn::connect(&config).await.unwrap_err();
        assert_eq!(e.server_code(), Some(1045), "{e}");
        config.port = 1;
        assert!(matches!(
            Conn::connect(&config).await.unwrap_err(),
            Error::Io(_)
        ));
    }

    /// A server that plays a script, for the replies a real server sends
    /// only in rare cases.
    enum Step {
        /// Sends one payload, continuing the sequence.
        Send(Vec<u8>),
        /// Reads one payload from the client; the sequence follows it.
        Recv,
    }

    async fn scripted(steps: Vec<Step>) -> (Config, tokio::task::JoinHandle<Vec<Vec<u8>>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let task = tokio::spawn(async move {
            let (mut s, _) = listener.accept().await.unwrap();
            let mut seq = 0u8;
            let mut got = Vec::new();
            for step in steps {
                match step {
                    Step::Send(p) => {
                        // A payload of 16 MiB or more goes as several
                        // packets, as a server sends it.
                        let mut framed = Vec::new();
                        let mut rest = &p[..];
                        loop {
                            let n = rest.len().min(MAX_PAYLOAD);
                            push_header(&mut framed, n, seq);
                            framed.extend_from_slice(&rest[..n]);
                            seq = seq.wrapping_add(1);
                            rest = &rest[n..];
                            if n < MAX_PAYLOAD {
                                break;
                            }
                        }
                        s.write_all(&framed).await.unwrap();
                    }
                    Step::Recv => {
                        // A client that sends nothing, or hangs up, ends
                        // the script, so a test of a broken client fails
                        // instead of hanging.
                        let mut h = [0u8; 4];
                        let read = s.read_exact(&mut h);
                        if !matches!(
                            tokio::time::timeout(Duration::from_secs(5), read).await,
                            Ok(Ok(_))
                        ) {
                            break;
                        }
                        let (len, at) = header(&h);
                        let mut p = vec![0; len];
                        s.read_exact(&mut p).await.unwrap();
                        got.push(p);
                        seq = at.wrapping_add(1);
                    }
                }
            }
            got
        });
        let mut config = Config::new("127.0.0.1", port, "u");
        config.password = "pw".into();
        config.read_timeout = Duration::from_secs(10);
        config.tls = Tls::disabled();
        (config, task)
    }

    fn greeting(caps: CapabilityFlags, plugin: &[u8], id: u32) -> Vec<u8> {
        let hs = HandshakePacket::new(
            10,
            &b"8.4.0-scripted"[..],
            id,
            *b"abcdefgh",
            Some(&b"ijklmnopqrst\0"[..]),
            caps,
            255,
            mysql_common::constants::StatusFlags::empty(),
            Some(plugin),
        );
        let mut v = Vec::new();
        hs.serialize(&mut v);
        v
    }

    const OK: [u8; 7] = [0x00, 0, 0, 2, 0, 0, 0];
    const DONE: [u8; 7] = [0xFE, 0, 0, 2, 0, 0, 0];

    fn err(code: u16) -> Vec<u8> {
        let mut v = vec![0xFF];
        v.extend_from_slice(&code.to_le_bytes());
        v.extend_from_slice(b"#HY000scripted");
        v
    }

    /// Greeting, response and OK.
    fn login(caps: CapabilityFlags) -> Vec<Step> {
        vec![
            Step::Send(greeting(caps, b"mysql_native_password", 4242)),
            Step::Recv,
            Step::Send(OK.to_vec()),
        ]
    }

    fn caps_of(response: &[u8]) -> CapabilityFlags {
        CapabilityFlags::from_bits_retain(u32::from_le_bytes(response[..4].try_into().unwrap()))
    }

    #[tokio::test]
    async fn the_response_asks_for_the_client_flags_the_server_has() {
        let (config, server) = scripted(login(CapabilityFlags::all())).await;
        let c = Conn::connect(&config).await.unwrap();
        assert_eq!(c.connection_id(), 4242);
        assert_eq!(c.server_version(), (8, 4, 0));
        assert_eq!(c.buf.len(), 262_144);
        assert!(format!("{c:?}").contains("connection_id: 4242"));
        let response = server.await.unwrap().remove(0);
        let wanted = CapabilityFlags::CLIENT_PROTOCOL_41
            .union(CapabilityFlags::CLIENT_SECURE_CONNECTION)
            .union(CapabilityFlags::CLIENT_PLUGIN_AUTH)
            .union(CapabilityFlags::CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA)
            .union(CapabilityFlags::CLIENT_DEPRECATE_EOF)
            .union(CapabilityFlags::CLIENT_TRANSACTIONS)
            .union(CapabilityFlags::CLIENT_LONG_PASSWORD)
            .union(CapabilityFlags::CLIENT_LONG_FLAG);
        assert_eq!(caps_of(&response), wanted);
        assert_eq!(response[4..8], 1_073_741_824u32.to_le_bytes());
        assert_eq!(response[8], 255);
        let scramble = mysql_common::auth::plugins::mysql_native_password::scramble_native(
            b"abcdefghijklmnopqrst",
            b"pw",
        )
        .unwrap();
        assert!(response.windows(20).any(|w| w == scramble));

        // A database is asked for only when the server takes one.
        let (mut config, server) = scripted(login(CapabilityFlags::all())).await;
        config.database = Some("app".into());
        Conn::connect(&config).await.unwrap();
        let caps = caps_of(&server.await.unwrap()[0]);
        assert_eq!(caps, wanted.union(CapabilityFlags::CLIENT_CONNECT_WITH_DB));
        let narrow = CapabilityFlags::all().difference(CapabilityFlags::CLIENT_LONG_FLAG);
        let (config, server) = scripted(login(narrow)).await;
        Conn::connect(&config).await.unwrap();
        assert_eq!(
            caps_of(&server.await.unwrap()[0]),
            wanted.difference(CapabilityFlags::CLIENT_LONG_FLAG)
        );
    }

    #[tokio::test]
    async fn old_servers_and_error_greetings_are_refused() {
        for missing in [
            CapabilityFlags::CLIENT_PLUGIN_AUTH,
            CapabilityFlags::CLIENT_PROTOCOL_41,
        ] {
            let caps = CapabilityFlags::all().difference(missing);
            let (config, _server) = scripted(vec![Step::Send(greeting(
                caps,
                b"mysql_native_password",
                1,
            ))])
            .await;
            let e = Conn::connect(&config).await.unwrap_err();
            assert!(e.to_string().contains("older than 4.1"), "{e}");
        }
        let (config, _server) = scripted(vec![Step::Send(err(1040))]).await;
        let e = Conn::connect(&config).await.unwrap_err();
        assert_eq!(e.server_code(), Some(1040), "{e}");
    }

    #[tokio::test]
    async fn an_auth_switch_is_answered_with_the_new_plugin() {
        let mut switch = vec![0xFE];
        switch.extend_from_slice(b"mysql_native_password\0");
        switch.extend_from_slice(b"ABCDEFGHIJKLMNOPQRST\0");
        let (config, server) = scripted(vec![
            Step::Send(greeting(
                CapabilityFlags::all(),
                b"caching_sha2_password",
                7,
            )),
            Step::Recv,
            Step::Send(switch),
            Step::Recv,
            Step::Send(OK.to_vec()),
        ])
        .await;
        Conn::connect(&config).await.unwrap();
        let got = server.await.unwrap();
        let scramble = mysql_common::auth::plugins::mysql_native_password::scramble_native(
            b"ABCDEFGHIJKLMNOPQRST",
            b"pw",
        )
        .unwrap();
        assert_eq!(got[1], scramble);
    }

    /// Login, then for each reply: read the command and send the reply.
    fn session(replies: Vec<Vec<Vec<u8>>>) -> Vec<Step> {
        let mut steps = login(CapabilityFlags::all());
        for reply in replies {
            steps.push(Step::Recv);
            steps.extend(reply.into_iter().map(Step::Send));
        }
        steps
    }

    #[tokio::test]
    async fn rare_replies_to_queries_and_statements() {
        let mut prepared = vec![0x00];
        prepared.extend_from_slice(&9u32.to_le_bytes());
        prepared.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0]);
        let (config, server) = scripted(session(vec![
            vec![b"\xFBfile.csv".to_vec()],
            vec![OK.to_vec()],
            vec![err(1064)],
            vec![vec![0x00, 1, 2]],
            vec![prepared],
            vec![OK.to_vec()],
            vec![err(1412)],
            vec![],
            vec![],
        ]))
        .await;
        let mut c = Conn::connect(&config).await.unwrap();
        let e = c
            .query("LOAD DATA LOCAL INFILE 'file.csv'")
            .await
            .unwrap_err();
        assert!(e.to_string().contains("local file"), "{e}");
        assert_eq!(c.query("DO 1").await.unwrap(), TextRows::new());
        let e = c.prepare("SELEC").await.unwrap_err();
        assert_eq!(e.server_code(), Some(1064), "{e}");
        let e = c.prepare("SELECT 1").await.unwrap_err();
        assert!(e.to_string().contains("bad prepare response"), "{e}");
        let (id, cols) = c.prepare("DO 1").await.unwrap();
        assert_eq!((id, cols.len()), (9, 0));
        assert_eq!(c.execute(id).await.unwrap().len(), 0);
        assert!(c.next_row().await.unwrap().is_none());
        let e = c.execute(id).await.unwrap_err();
        assert_eq!(e.server_code(), Some(1412), "{e}");
        c.close_stmt(id).await.unwrap();
        c.quit().await.unwrap();
        let got = server.await.unwrap();
        assert_eq!(got[1], b"\x03LOAD DATA LOCAL INFILE 'file.csv'");
        assert_eq!(got[6][..5], [0x17, 9, 0, 0, 0]);
        assert_eq!(got[8], [0x19, 9, 0, 0, 0]);
        assert_eq!(got[9], [0x01]);
    }

    #[tokio::test]
    async fn rows_past_the_buffer_compact_it_and_small_packets_stay_in_it() {
        let mut def = Vec::new();
        Column::new(ColumnType::MYSQL_TYPE_VAR_STRING)
            .with_name(b"v")
            .serialize(&mut def);
        let row = {
            let mut r = vec![0xFC, 0xE8, 0x03];
            r.extend(std::iter::repeat_n(b'r', 1000));
            r
        };
        let mut reply = vec![vec![1], def];
        reply.extend(std::iter::repeat_n(row, 600));
        reply.push(DONE.to_vec());
        let mut steps = session(vec![reply]);
        steps.push(Step::Send(vec![0x00, 5]));
        let (config, _server) = scripted(steps).await;
        let mut c = Conn::connect(&config).await.unwrap();
        let rows = c.query("SELECT v").await.unwrap();
        assert_eq!(rows.len(), 600);
        assert!(
            rows.iter()
                .all(|r| r[0].as_ref().is_some_and(|v| v.len() == 1000))
        );
        assert_eq!(c.buf.len(), 262_144);
        // An unasked packet, to look at where a small payload lands.
        // 603 packets answered the query from sequence 1.
        c.seq = 92;
        let at = c.read_at().await.unwrap();
        assert!(matches!(at, At::Buf(_, _)));
        assert_eq!(c.slice(&at), [0x00, 5]);
    }

    #[tokio::test]
    async fn payloads_past_one_packet_are_joined_from_a_script() {
        for len in [
            MAX_PAYLOAD - 1,
            MAX_PAYLOAD,
            MAX_PAYLOAD + 5,
            2 * MAX_PAYLOAD,
        ] {
            let mut def = Vec::new();
            Column::new(ColumnType::MYSQL_TYPE_VAR_STRING)
                .with_name(b"v")
                .serialize(&mut def);
            let (mut row, value) = if len - 4 <= 0xFF_FFFF {
                let mut r = vec![0xFD];
                r.extend_from_slice(&u32::try_from(len - 4).unwrap().to_le_bytes()[..3]);
                (r, len - 4)
            } else {
                let mut r = vec![0xFE];
                r.extend_from_slice(&u64::try_from(len - 9).unwrap().to_le_bytes());
                (r, len - 9)
            };
            row.resize(len, b'j');
            let (config, _server) =
                scripted(session(vec![vec![vec![1], def, row, DONE.to_vec()]])).await;
            let mut c = Conn::connect(&config).await.unwrap();
            let rows = c.query("SELECT v").await.unwrap();
            assert_eq!(rows[0][0].as_ref().map(String::len), Some(value), "{len}");
        }
    }

    #[tokio::test]
    async fn a_silent_server_times_out() {
        let mut steps = login(CapabilityFlags::all());
        steps.push(Step::Recv);
        steps.push(Step::Recv);
        let (mut config, _server) = scripted(steps).await;
        config.read_timeout = Duration::from_millis(200);
        let mut c = Conn::connect(&config).await.unwrap();
        let e = c.query("SELECT 1").await.unwrap_err();
        assert!(
            matches!(&e, Error::Io(io) if io.kind() == std::io::ErrorKind::TimedOut),
            "{e}"
        );
    }

    #[test]
    fn a_dexaflow_connection_becomes_a_config() {
        let extras = |v: serde_json::Value| v.as_object().unwrap().clone();
        let c = Config::from_connection(
            Some("db"),
            None,
            Some("shop"),
            "u",
            Some("pw"),
            &extras(serde_json::json!({"ssl-mode": "DISABLED", "connect_timeout": 7})),
        )
        .unwrap();
        assert_eq!((c.host.as_str(), c.port), ("db", 3306));
        assert_eq!(c.database.as_deref(), Some("shop"));
        assert_eq!(c.password, "pw");
        assert!(!c.tls.is_enabled());
        assert_eq!(c.connect_timeout, Duration::from_secs(7));
        let c = Config::from_connection(
            Some("db"),
            Some(1),
            Some(""),
            "u",
            None,
            &extras(serde_json::json!({})),
        )
        .unwrap();
        assert!(c.tls.is_enabled());
        assert_eq!((c.port, c.database, c.password.as_str()), (1, None, ""));
        assert_eq!(c.connect_timeout, Duration::from_secs(10));
        for (host, extra, says) in [
            (None, serde_json::json!({}), "no host"),
            (Some(""), serde_json::json!({}), "no host"),
            (
                Some("h"),
                serde_json::json!({"sslmode": "x"}),
                "not supported",
            ),
            (
                Some("h"),
                serde_json::json!({"ssl-mode": "REQUIRED"}),
                "REQUIRED",
            ),
            (
                Some("h"),
                serde_json::json!({"connect_timeout": "soon"}),
                "number of seconds",
            ),
        ] {
            let e =
                Config::from_connection(host, None, None, "u", None, &extras(extra)).unwrap_err();
            assert!(e.to_string().contains(says), "{e}");
        }
    }

    #[test]
    fn tls_options_of_a_url() {
        let tls = |url: &str| Config::from_url(url).map(|c| c.tls.is_enabled());
        assert!(tls("mysql://u@h").unwrap());
        assert!(tls("mysql://u@h/db?ssl-mode=VERIFY_IDENTITY").unwrap());
        assert!(!tls("mysql://u@h/db?ssl-mode=DISABLED").unwrap());
        assert!(!tls("mysql://u@h?ssl-mode=DISABLED&").unwrap());
        for (url, says) in [
            ("mysql://u@h?ssl-mode=REQUIRED", "REQUIRED is not supported"),
            (
                "mysql://u@h?ssl-mode=VERIFY_CA",
                "VERIFY_CA is not supported",
            ),
            (
                "mysql://u@h?ssl-mode=PREFERRED",
                "PREFERRED is not supported",
            ),
            ("mysql://u@h?sslmode=disable", "unknown connection option"),
            (
                "mysql://u@h?ssl-mode=DISABLED&ssl-ca=x",
                "needs ssl-mode=VERIFY_IDENTITY",
            ),
            ("mysql://u@h?ssl-ca=/no/such/file", "cannot be read"),
            ("mysql://u@h?ssl-ca=/dev/null", "no certificate"),
            ("mysql://u@h?ssl-mode=%zz", "percent"),
        ] {
            let e = Config::from_url(url).unwrap_err().to_string();
            assert!(e.contains(says), "{url}: {e}");
        }
        assert!(format!("{:?}", Config::new("h", 1, "u")).contains("Tls::VerifyIdentity"));
        assert_eq!(format!("{:?}", Tls::disabled()), "Tls::Disabled");
    }

    #[test]
    fn ssl_ca_takes_the_roots_as_pem_text_or_as_a_path() {
        let pem = include_str!("../../source-postgres/tests/testdata/root.pem");
        let extras = |ca: &str| {
            let mut m = serde_json::Map::new();
            m.insert("ssl-ca".into(), serde_json::Value::String(ca.into()));
            m
        };
        let c = Config::from_connection(Some("h"), None, None, "u", None, &extras(pem)).unwrap();
        assert!(format!("{c:?}").contains("Tls::VerifyIdentity"), "{c:?}");
        // Text that looks like PEM is never read as a path.
        let bad = "-----BEGIN CERTIFICATE-----\nnot base64!\n-----END CERTIFICATE-----\n";
        let e = Config::from_connection(Some("h"), None, None, "u", None, &extras(bad))
            .unwrap_err()
            .to_string();
        assert!(e.contains("ssl-ca") && !e.contains("cannot be read"), "{e}");
        let path = std::env::temp_dir().join(format!("ssl-ca-{}.pem", std::process::id()));
        std::fs::write(&path, pem).unwrap();
        let c = Config::from_connection(
            Some("h"),
            None,
            None,
            "u",
            None,
            &extras(path.to_str().unwrap()),
        );
        std::fs::remove_file(&path).unwrap();
        assert!(c.is_ok(), "{c:?}");
    }

    #[tokio::test]
    async fn tls_is_asked_for_and_never_skipped() {
        // A server without TLS is refused when TLS is required.
        let caps = CapabilityFlags::all().difference(CapabilityFlags::CLIENT_SSL);
        let (mut config, _server) = scripted(vec![Step::Send(greeting(
            caps,
            b"mysql_native_password",
            1,
        ))])
        .await;
        config.tls = Tls::verify_identity();
        let e = Conn::connect(&config).await.unwrap_err();
        assert!(e.to_string().contains("does not offer TLS"), "{e}");
        // A server that offers it gets the TLS request first, before any
        // credential; here the script ends, so the TLS handshake fails.
        let (mut config, server) = scripted(vec![
            Step::Send(greeting(
                CapabilityFlags::all(),
                b"mysql_native_password",
                1,
            )),
            Step::Recv,
        ])
        .await;
        config.tls = Tls::verify_identity();
        assert!(Conn::connect(&config).await.is_err());
        let request = server.await.unwrap().remove(0);
        assert_eq!(request.len(), 32);
        // The packet limit and collation of the TLS request.
        assert_eq!(request[4..8], (1u32 << 30).to_le_bytes());
        assert_eq!(request[8], UTF8MB4_COLLATION);
        assert!(caps_of(&request).contains(CapabilityFlags::CLIENT_SSL));
        assert!(!request.windows(2).any(|w| w == b"pw"));
    }

    #[tokio::test]
    async fn a_clear_password_is_refused_without_tls() {
        let (config, _server) = scripted(vec![Step::Send(greeting(
            CapabilityFlags::all(),
            b"mysql_clear_password",
            1,
        ))])
        .await;
        let e = Conn::connect(&config).await.unwrap_err();
        assert!(e.to_string().contains("in clear"), "{e}");
        let mut switch = vec![0xFE];
        switch.extend_from_slice(b"mysql_clear_password\0");
        let (config, server) = scripted(vec![
            Step::Send(greeting(
                CapabilityFlags::all(),
                b"mysql_native_password",
                1,
            )),
            Step::Recv,
            Step::Send(switch),
            Step::Recv,
        ])
        .await;
        let e = Conn::connect(&config).await.unwrap_err();
        assert!(e.to_string().contains("in clear"), "{e}");
        // Only the first response reached the server, never the password.
        let got = server.await.unwrap();
        assert_eq!(got.len(), 1, "{got:?}");
        assert!(!got[0].windows(2).any(|w| w == b"pw"));
    }

    #[tokio::test]
    async fn tls_to_a_real_server_verifies_its_name_and_root() {
        let Some(config) = server() else { return };
        let Ok(root) = std::env::var("DEXAFLOW_ENGINE_TEST_MYSQL_TLS_ROOT") else {
            return;
        };
        let pem = std::fs::read(root).unwrap();
        let mut tls = config.clone();
        tls.host = "localhost".into();
        tls.tls = Tls::verify_identity_with_roots(&pem).unwrap();
        let mut c = Conn::connect(&tls).await.unwrap();
        assert!(c.stream.is_tls());
        let rows = c
            .query("SHOW SESSION STATUS LIKE 'Ssl_version'")
            .await
            .unwrap();
        assert!(
            rows[0][1].as_deref().is_some_and(|v| v.starts_with("TLS")),
            "{rows:?}"
        );
        assert_eq!(
            c.query("SELECT 1").await.unwrap(),
            vec![vec![Some("1".into())]]
        );
        c.quit().await.unwrap();
        // The public roots do not vouch for the test root.
        let mut public = tls.clone();
        public.tls = Tls::verify_identity();
        assert!(matches!(Conn::connect(&public).await, Err(Error::Io(_))));
        // The certificate names localhost, not the address.
        let mut by_address = tls.clone();
        by_address.host = "127.0.0.1".into();
        assert!(matches!(
            Conn::connect(&by_address).await,
            Err(Error::Io(_))
        ));
    }

    /// A small, seeded generator, so a failure names its case.
    struct Bytes(u64);

    impl Bytes {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }

        fn below(&mut self, n: usize) -> usize {
            usize::try_from(self.next() % u64::try_from(n).unwrap()).unwrap()
        }

        fn take(&mut self, max: usize) -> Vec<u8> {
            let n = self.below(max + 1);
            (0..n).map(|_| self.next().to_le_bytes()[0]).collect()
        }

        /// Random bytes, often starting with a byte the parsers branch on.
        fn packet(&mut self, max: usize) -> Vec<u8> {
            let mut p = self.take(max);
            if let Some(first) = p.first_mut()
                && self.below(2) == 0
            {
                *first = [0x00, 0x01, 0xFB, 0xFC, 0xFD, 0xFE, 0xFF][self.below(7)];
            }
            p
        }
    }

    #[test]
    fn parsers_take_arbitrary_bytes_without_panicking() {
        let mut g = Bytes(0x9E37_79B9_7F4A_7C15);
        for _ in 0..20_000 {
            let p = g.packet(40);
            let _ = lenenc(&p, &mut 0);
            let _ = column_count(&p);
            let _ = text_row(&p, g.below(6));
            let _ = server_error(&p);
            let _ = is_terminator(&p);
            let _ = HandshakePacket::deserialize((), &mut ParseBuf(&p));
            let _ = Column::deserialize((), &mut ParseBuf(&p));
            let _ = AuthSwitchRequest::deserialize((), &mut ParseBuf(&p));
        }
    }

    #[tokio::test]
    async fn arbitrary_server_replies_fail_cleanly() {
        let mut g = Bytes(0xD1B5_4A32_D192_ED03);
        let mut logged_in = 0;
        for case in 0..300 {
            // Either the greeting is noise, or a good login is followed by
            // noise in reply to a query, a prepare or an execute.
            let noise: Vec<Vec<u8>> = (0..=g.below(4)).map(|_| g.packet(64)).collect();
            let early = g.below(3) == 0;
            let steps = if early {
                noise.into_iter().map(Step::Send).collect()
            } else {
                let mut s = login(CapabilityFlags::all());
                s.push(Step::Recv);
                s.extend(noise.into_iter().map(Step::Send));
                s
            };
            let (mut config, _server) = scripted(steps).await;
            // The script answers at once: a short limit keeps the 300
            // cases within seconds even when every read waits it out.
            config.read_timeout = Duration::from_millis(30);
            let Ok(mut c) = Conn::connect(&config).await else {
                continue;
            };
            logged_in += 1;
            let r = match case % 3 {
                0 => c.query("SELECT 1").await.map(|_| ()),
                1 => c.prepare("SELECT 1").await.map(|_| ()),
                _ => c.execute(1).await.map(|_| ()),
            };
            if r.is_ok() {
                // Whatever the noise let through, reading on ends: a few
                // KiB of noise hold far fewer rows than this bound.
                let mut rows = 0_u32;
                while let Ok(Some(_)) = c.next_row().await {
                    rows += 1;
                    assert!(rows < 100_000, "case {case}: reading never ends");
                }
            }
        }
        // The good logins get through: the noise, not the client, fails.
        assert!(logged_in > 100, "{logged_in} of 300 logins");
    }

    #[tokio::test]
    async fn binlog_commands_read_their_ok_or_error() {
        let (config, _server) = scripted(session(vec![
            vec![OK.to_vec()],
            vec![err(1236)],
            vec![vec![0xFE, 0, 0, 0, 0]],
        ]))
        .await;
        let mut c = Conn::connect(&config).await.unwrap();
        c.command_ok(&[0x15, 1, 2]).await.unwrap();
        let e = c.command_ok(&[0x15]).await.unwrap_err();
        assert_eq!(e.server_code(), Some(1236), "{e}");
        let e = c.command_ok(&[0x15]).await.unwrap_err();
        assert!(e.to_string().contains("did not answer"), "{e}");
        assert!(c.command_ok(&[]).await.is_err());
    }

    #[tokio::test]
    async fn a_binlog_dump_reads_events_ends_and_errors() {
        // An event, then the end of the stream: an EOF packet.
        let (config, _server) = scripted(session(vec![vec![
            vec![0x00, 7, 8, 9],
            vec![0xFE, 0, 0, 0, 0],
        ]]))
        .await;
        let mut c = Conn::connect(&config).await.unwrap();
        assert_eq!(
            c.next_binlog_event().await.unwrap(),
            None,
            "not streaming yet"
        );
        c.start_binlog(&[0x1E, 1]).await.unwrap();
        assert_eq!(
            c.next_binlog_event().await.unwrap(),
            Some(&[7_u8, 8, 9][..])
        );
        assert_eq!(c.next_binlog_event().await.unwrap(), None);
        assert_eq!(
            c.next_binlog_event().await.unwrap(),
            None,
            "the stream stays ended"
        );
        // An error of the server ends it with the server's code.
        let (config, _server) = scripted(session(vec![vec![err(1236)]])).await;
        let mut c = Conn::connect(&config).await.unwrap();
        c.start_binlog(&[0x1E]).await.unwrap();
        let e = c.next_binlog_event().await.unwrap_err();
        assert_eq!(e.server_code(), Some(1236), "{e}");
        // A packet of nine bytes or more that starts as an EOF is no end,
        // and nothing a dump sends.
        let (config, _server) = scripted(session(vec![vec![vec![0xFE; 9]]])).await;
        let mut c = Conn::connect(&config).await.unwrap();
        c.start_binlog(&[0x1E]).await.unwrap();
        let e = c.next_binlog_event().await.unwrap_err();
        assert!(e.to_string().contains("neither an event nor an end"), "{e}");
        assert!(c.start_binlog(&[]).await.is_err());
    }

    #[tokio::test]
    async fn payloads_past_the_limit_are_refused_before_they_are_held() {
        let mut def = Vec::new();
        Column::new(ColumnType::MYSQL_TYPE_VAR_STRING)
            .with_name(b"v")
            .serialize(&mut def);
        let mut row = vec![0xFE];
        row.extend_from_slice(&u64::try_from(3 * MAX_PAYLOAD).unwrap().to_le_bytes());
        row.resize(3 * MAX_PAYLOAD + 9, b'x');
        let reply = vec![vec![1], def, row.clone(), DONE.to_vec()];
        // One byte over two packets' worth: refused at the third packet,
        // before it is read.
        let (mut config, _server) = scripted(session(vec![reply.clone()])).await;
        config.max_payload = 2 * MAX_PAYLOAD + 1;
        let mut c = Conn::connect(&config).await.unwrap();
        let e = c.query("SELECT v").await.unwrap_err();
        assert!(e.to_string().contains("larger than"), "{e}");
        assert!(
            c.joined.capacity() <= 2 * MAX_PAYLOAD + 1,
            "{}",
            c.joined.capacity()
        );
        // A payload of exactly the limit is read.
        let (mut config, _server) = scripted(session(vec![reply])).await;
        config.max_payload = row.len();
        let mut c = Conn::connect(&config).await.unwrap();
        let rows = c.query("SELECT v").await.unwrap();
        assert_eq!(rows.len(), 1);
    }

    #[test]
    fn the_plugins_learn_whether_the_transport_is_encrypted() {
        // caching_sha2_password sends the password in clear only when told
        // the transport is TLS, and RSA encrypts it otherwise.
        for tls in [false, true] {
            let ctx = AuthCtx {
                pass: b"pw",
                scramble: b"s",
                tls,
            };
            assert_eq!(ctx.is_tls_transport(), tls);
            assert!(!ctx.is_ipc_transport());
        }
    }

    #[test]
    fn short_and_odd_error_packets() {
        assert!(matches!(
            server_error(b"\xFF\x01\x02"),
            Error::Server { code: 0x0201, ref state, ref message } if state.is_empty() && message.is_empty()
        ));
        assert!(matches!(
            server_error(b"\xFF\x01\x02#ab"),
            Error::Server { ref state, ref message, .. } if state.is_empty() && message == "#ab"
        ));
        let long = {
            let mut v = vec![0xFE];
            v.resize(MAX_PAYLOAD, 0);
            v
        };
        assert!(!is_terminator(&long));
        assert!(is_terminator(&long[..MAX_PAYLOAD - 1]));
        assert!(format!("{:?}", Config::new("h", 1, "u")).contains("port: 1"));
    }
}
