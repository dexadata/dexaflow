//! The replication connection: startup, authentication, `START_REPLICATION`
//! and the stream of `XLogData` and keepalive messages, with the standby
//! status the server needs to keep the connection and to move the slot.
//!
//! `tokio-postgres` has no replication mode, so this module speaks the
//! protocol itself over the same TLS setup the scheduled read uses
//! ([`Tls`]). A task of its own owns the socket: it answers the server's
//! keepalives and sends the status on a timer while the driver is busy
//! publishing, so a slow publish never looks like a dead reader.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use dexaflow_engine_core::Error;
use postgres_protocol::authentication::{md5_hash, sasl};
use postgres_protocol::message::frontend;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{Notify, mpsc};
use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;
use tokio_postgres::Config;
use tokio_postgres::config::{ChannelBinding, Host};
use tokio_postgres::tls::{MakeTlsConnect, TlsConnect};
use tokio_postgres_rustls::MakeRustlsConnect;

use crate::connection::Tls;
use crate::sql::quote_ident;

/// Microseconds between 1970-01-01 and 2000-01-01, the Postgres epoch.
pub(crate) const PG_EPOCH_MICROS: i64 = 946_684_800_000_000;

/// Time allowed to reach the server when the connection names none.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// One message of the stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Frame {
    /// A `pgoutput` message.
    Data(Bytes),
    /// The server has sent everything before `wal_end`.
    KeepAlive {
        /// The end of the log the server has sent.
        wal_end: u64,
    },
    /// The server sent nothing for the silence limit, not even an answer
    /// to the statuses that asked for one. A sender that decodes a large
    /// transaction of tables outside the publication is silent like this
    /// and alive; the reader finds out which it is.
    Quiet,
}

/// What to read and how patient to be.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Options {
    /// The replication slot.
    pub(crate) slot: String,
    /// The publication.
    pub(crate) publication: String,
    /// The position to start after.
    pub(crate) start: u64,
    /// How often the status is sent and a keepalive asked for.
    pub(crate) status_every: Duration,
    /// How long the server may send nothing, keepalives included, before
    /// the connection counts as lost.
    pub(crate) silence: Duration,
    /// Messages held between the socket and the reader.
    pub(crate) queue: usize,
}

fn store(text: impl Into<String>) -> Error {
    Error::Store(text.into().into())
}

fn io(e: &std::io::Error) -> Error {
    store(format!("postgres log connection: {e}"))
}

fn protocol(text: &str) -> Error {
    Error::Invalid(format!("postgres log protocol: {text}"))
}

/// The socket, plain or under TLS.
pub(crate) trait Io: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Io for T {}

/// The longest message the server sends. It builds a message in one
/// buffer, which its memory allocator keeps under 1 GiB (`0x3fff_ffff`
/// bytes), and the length counts its own 4 bytes. A longer one is a
/// stream read out of step.
const MAX_MESSAGE: usize = 0x3fff_ffff + 4;

/// The most room made ahead for one message: 1 MiB.
const ROOM: usize = 1_048_576;

/// A connection that reads whole protocol messages.
pub(crate) struct Conn {
    io: Box<dyn Io>,
    buf: BytesMut,
    /// The process id of the server's end, when the server told it.
    pid: Option<i32>,
}

impl Conn {
    pub(crate) fn new(io: Box<dyn Io>) -> Self {
        Self {
            io,
            buf: BytesMut::with_capacity(64 * 1024),
            pid: None,
        }
    }

    /// A whole message already read: its tag and its body.
    fn buffered(&mut self) -> Result<Option<(u8, Bytes)>, Error> {
        let Some(head) = self.buf.get(..5) else {
            return Ok(None);
        };
        let tag = head[0];
        let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]);
        let len = usize::try_from(len)
            .ok()
            .filter(|len| (4..=MAX_MESSAGE).contains(len))
            .ok_or_else(|| protocol("a message with an impossible length"))?;
        if self.buf.len() <= len {
            self.room(len);
            return Ok(None);
        }
        let mut message = self.buf.split_to(len + 1);
        message.advance(5);
        Ok(Some((tag, message.freeze())))
    }

    /// Makes room for a message of length `len`, its tag apart, that is
    /// not all read yet, up to [`ROOM`] at a time. Only a hint: a read
    /// grows the buffer by itself, in more steps.
    fn room(&mut self, len: usize) {
        let missing = (len + 1).saturating_sub(self.buf.len());
        self.buf.reserve(missing.min(ROOM));
    }

    /// Reads more bytes. Safe to drop unfinished: nothing read is lost.
    async fn fill(&mut self) -> Result<(), Error> {
        match self.io.read_buf(&mut self.buf).await {
            Ok(0) => Err(store("postgres log connection: closed by the server")),
            Ok(_) => Ok(()),
            Err(e) => Err(io(&e)),
        }
    }

    async fn message(&mut self) -> Result<(u8, Bytes), Error> {
        loop {
            if let Some(m) = self.buffered()? {
                return Ok(m);
            }
            self.fill().await?;
        }
    }

    async fn send(&mut self, bytes: &[u8]) -> Result<(), Error> {
        self.io.write_all(bytes).await.map_err(|e| io(&e))?;
        self.io.flush().await.map_err(|e| io(&e))
    }
}

/// The text of an `ErrorResponse`: the message and its SQLSTATE.
fn server_error(mut body: Bytes) -> Error {
    let mut code = String::new();
    let mut message = String::new();
    while body.has_remaining() {
        let kind = body.get_u8();
        if kind == 0 {
            break;
        }
        let end = body.iter().position(|b| *b == 0).unwrap_or(body.len());
        let text = String::from_utf8_lossy(&body[..end]).into_owned();
        body.advance((end + 1).min(body.len()));
        match kind {
            b'C' => code = text,
            b'M' => message = text,
            _ => {}
        }
    }
    store(format!("postgres: {message} (SQLSTATE {code})"))
}

fn encode(e: &std::io::Error) -> Error {
    Error::Invalid(format!("postgres log connection: {e}"))
}

/// Opens the socket of `config`, under TLS when `tls` asks for it.
async fn socket(config: &Config, tls: &Tls) -> Result<Box<dyn Io>, Error> {
    let host = match config.get_hosts().first() {
        Some(Host::Tcp(host)) => host.clone(),
        _ => {
            return Err(Error::Invalid(
                "log capture needs a TCP host in the connection".to_owned(),
            ));
        }
    };
    let port = config.get_ports().first().copied().unwrap_or(5432);
    let limit = config
        .get_connect_timeout()
        .copied()
        .unwrap_or(CONNECT_TIMEOUT);
    let mut tcp = tokio::time::timeout(limit, TcpStream::connect((host.as_str(), port)))
        .await
        .map_err(|_| {
            store(format!(
                "postgres log connection: no answer from {host}:{port}"
            ))
        })?
        .map_err(|e| io(&e))?;
    tcp.set_nodelay(true).map_err(|e| io(&e))?;
    let Some(mut make) = tls.connector().map_err(|e| Error::Invalid(e.to_string()))? else {
        return Ok(Box::new(tcp));
    };
    let mut request = BytesMut::new();
    frontend::ssl_request(&mut request);
    tcp.write_all(&request).await.map_err(|e| io(&e))?;
    let mut answer = [0u8];
    tcp.read_exact(&mut answer).await.map_err(|e| io(&e))?;
    if answer[0] != b'S' {
        // Never in plain text when the connection asked for TLS.
        return Err(store("postgres log connection: the server refused TLS"));
    }
    let connect =
        <MakeRustlsConnect as MakeTlsConnect<TcpStream>>::make_tls_connect(&mut make, &host)
            .map_err(|e| Error::Invalid(format!("TLS: {e}")))?;
    let stream = connect
        .connect(tcp)
        .await
        .map_err(|e| store(format!("postgres log connection: TLS: {e}")))?;
    Ok(Box::new(stream))
}

/// Starts a session in logical replication mode and authenticates.
pub(crate) async fn handshake(io: Box<dyn Io>, config: &Config) -> Result<Conn, Error> {
    if config.get_channel_binding() == ChannelBinding::Require {
        return Err(Error::Invalid(
            "log capture does not do channel binding; set channel_binding to prefer".to_owned(),
        ));
    }
    let user = config
        .get_user()
        .ok_or_else(|| Error::Invalid("the connection names no user".to_owned()))?;
    let mut params = vec![
        ("user", user),
        ("database", config.get_dbname().unwrap_or(user)),
        ("replication", "database"),
        ("client_encoding", "UTF8"),
        (
            "application_name",
            config.get_application_name().unwrap_or("dexaflow-engine"),
        ),
    ];
    if let Some(options) = config.get_options() {
        params.push(("options", options));
    }
    let mut conn = Conn::new(io);
    let mut out = BytesMut::new();
    frontend::startup_message(params, &mut out).map_err(|e| encode(&e))?;
    conn.send(&out).await?;
    authenticate(&mut conn, user, config.get_password()).await?;
    loop {
        match conn.message().await? {
            (b'Z', _) => return Ok(conn),
            (b'E', body) => return Err(server_error(body)),
            (b'K', mut body) if body.len() >= 4 => conn.pid = Some(body.get_i32()),
            _ => {}
        }
    }
}

async fn authenticate(conn: &mut Conn, user: &str, password: Option<&[u8]>) -> Result<(), Error> {
    let password =
        || password.ok_or_else(|| Error::Invalid("the connection has no password".to_owned()));
    let mut scram: Option<sasl::ScramSha256> = None;
    loop {
        let (tag, mut body) = conn.message().await?;
        match tag {
            b'R' => {}
            b'E' => return Err(server_error(body)),
            _ => return Err(protocol("a message other than authentication at startup")),
        }
        if body.len() < 4 {
            return Err(protocol("an authentication message cut short"));
        }
        let mut out = BytesMut::new();
        match body.get_i32() {
            0 => return Ok(()),
            3 => frontend::password_message(password()?, &mut out).map_err(|e| encode(&e))?,
            5 if body.len() == 4 => {
                let salt = [body[0], body[1], body[2], body[3]];
                let hash = md5_hash(user.as_bytes(), password()?, salt);
                frontend::password_message(hash.as_bytes(), &mut out).map_err(|e| encode(&e))?;
            }
            10 => {
                let offered = body
                    .split(|b| *b == 0)
                    .any(|m| m == sasl::SCRAM_SHA_256.as_bytes());
                if !offered {
                    return Err(Error::Invalid(
                        "the server offers no SCRAM-SHA-256 authentication".to_owned(),
                    ));
                }
                let state =
                    sasl::ScramSha256::new(password()?, sasl::ChannelBinding::unsupported());
                frontend::sasl_initial_response(sasl::SCRAM_SHA_256, state.message(), &mut out)
                    .map_err(|e| encode(&e))?;
                scram = Some(state);
            }
            step @ (11 | 12) => {
                let state = scram
                    .as_mut()
                    .ok_or_else(|| protocol("a SCRAM step before its start"))?;
                if step == 11 {
                    state
                        .update(&body)
                        .map_err(|e| store(format!("postgres authentication: {e}")))?;
                    frontend::sasl_response(state.message(), &mut out).map_err(|e| encode(&e))?;
                } else {
                    // The server proves it knows the password too.
                    state
                        .finish(&body)
                        .map_err(|e| store(format!("postgres authentication: {e}")))?;
                }
            }
            other => {
                return Err(Error::Invalid(format!(
                    "the server asks for authentication method {other}, which log capture \
                     does not do"
                )));
            }
        }
        if !out.is_empty() {
            conn.send(&out).await?;
        }
    }
}

/// A log position as the server prints it.
pub(crate) fn format_lsn(lsn: u64) -> String {
    format!("{:X}/{:X}", lsn >> 32, lsn & 0xffff_ffff)
}

/// The command that starts the stream.
pub(crate) fn start_replication(slot: &str, publication: &str, start: u64) -> String {
    // The publication list is itself a list of quoted names inside a
    // string literal, so a quote in the name is doubled for each.
    let names = quote_ident(publication).replace('\'', "''");
    format!(
        "START_REPLICATION SLOT {} LOGICAL {} (proto_version '1', publication_names '{names}', \
         binary 'true')",
        quote_ident(slot),
        format_lsn(start),
    )
}

/// The standby status: how far the reader received and how far the stream
/// head holds.
fn status(received: u64, flushed: u64, reply: bool) -> BytesMut {
    let micros = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| i64::try_from(d.as_micros()).ok())
        .unwrap_or(PG_EPOCH_MICROS);
    let mut out = BytesMut::with_capacity(39);
    out.put_u8(b'd');
    out.put_i32(38);
    out.put_u8(b'r');
    out.put_u64(received.max(flushed));
    out.put_u64(flushed);
    out.put_u64(flushed);
    out.put_i64(micros - PG_EPOCH_MICROS);
    out.put_u8(u8::from(reply));
    out
}

/// What one `CopyData` of the stream holds.
#[derive(Debug, PartialEq, Eq)]
struct Copy {
    frame: Frame,
    /// The log position the message reached.
    reached: u64,
    /// The server asks for a status now.
    reply: bool,
}

fn copy_data(mut body: Bytes) -> Result<Copy, Error> {
    if !body.has_remaining() {
        return Err(protocol("an empty stream message"));
    }
    match body.get_u8() {
        b'w' if body.len() >= 24 => {
            let start = body.get_u64();
            body.advance(16);
            Ok(Copy {
                frame: Frame::Data(body),
                reached: start,
                reply: false,
            })
        }
        b'k' if body.len() == 17 => {
            let wal_end = body.get_u64();
            body.advance(8);
            Ok(Copy {
                frame: Frame::KeepAlive { wal_end },
                reached: wal_end,
                reply: body.get_u8() != 0,
            })
        }
        _ => Err(protocol("an unknown or cut stream message")),
    }
}

struct Shared {
    flushed: AtomicU64,
    wake: Notify,
}

/// The running stream.
pub(crate) struct Stream {
    rx: mpsc::Receiver<Result<Frame, Error>>,
    shared: Arc<Shared>,
    task: JoinHandle<()>,
    pid: Option<i32>,
}

impl Drop for Stream {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Stream {
    /// Connects and starts the stream.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the server cannot be reached or refuses;
    /// [`Error::Invalid`] when the connection cannot be used for capture.
    pub(crate) async fn start(config: &Config, tls: &Tls, options: Options) -> Result<Self, Error> {
        let conn = handshake(socket(config, tls).await?, config).await?;
        Self::over(conn, options).await
    }

    /// Starts the stream on an authenticated connection.
    pub(crate) async fn over(mut conn: Conn, options: Options) -> Result<Self, Error> {
        let mut out = BytesMut::new();
        let command = start_replication(&options.slot, &options.publication, options.start);
        frontend::query(&command, &mut out).map_err(|e| encode(&e))?;
        conn.send(&out).await?;
        loop {
            match conn.message().await? {
                (b'W', _) => break,
                (b'E', body) => return Err(server_error(body)),
                _ => {}
            }
        }
        let shared = Arc::new(Shared {
            flushed: AtomicU64::new(options.start),
            wake: Notify::new(),
        });
        let (tx, rx) = mpsc::channel(options.queue.max(1));
        let pid = conn.pid;
        let task = tokio::spawn(pump(conn, tx, Arc::clone(&shared), options));
        Ok(Self {
            rx,
            shared,
            task,
            pid,
        })
    }

    /// The process id of the server process that sends the stream, when
    /// the server told it.
    pub(crate) fn sender(&self) -> Option<i32> {
        self.pid
    }

    /// The next message. Safe to drop unfinished: no message is lost.
    ///
    /// # Errors
    ///
    /// What ended the stream; every later call fails too.
    pub(crate) async fn recv(&mut self) -> Result<Frame, Error> {
        self.rx
            .recv()
            .await
            .unwrap_or_else(|| Err(store("postgres log connection: the stream ended")))
    }

    /// Tells the server the stream head holds everything before `lsn`.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the stream has ended, so the server was not
    /// told.
    pub(crate) fn flushed(&self, lsn: u64) -> Result<(), Error> {
        if self.task.is_finished() {
            return Err(store("postgres log connection: the stream ended"));
        }
        self.shared.flushed.fetch_max(lsn, Ordering::SeqCst);
        self.shared.wake.notify_one();
        Ok(())
    }
}

async fn pump(
    conn: Conn,
    tx: mpsc::Sender<Result<Frame, Error>>,
    shared: Arc<Shared>,
    options: Options,
) {
    if let Err(e) = run(conn, &tx, &shared, &options).await {
        // The reader may be gone; then nobody needs the reason.
        let _ = tx.send(Err(e)).await;
    }
}

async fn run(
    mut conn: Conn,
    tx: &mpsc::Sender<Result<Frame, Error>>,
    shared: &Shared,
    options: &Options,
) -> Result<(), Error> {
    let mut received = options.start;
    let mut tick = tokio::time::interval(options.status_every);
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut heard = Instant::now();
    let mut pending: Option<Frame> = None;
    loop {
        if pending.is_none() {
            match conn.buffered()? {
                Some((b'd', body)) => {
                    heard = Instant::now();
                    let copy = copy_data(body)?;
                    received = received.max(copy.reached);
                    pending = Some(copy.frame);
                    if copy.reply {
                        let flushed = shared.flushed.load(Ordering::SeqCst);
                        conn.send(&status(received, flushed, false)).await?;
                    }
                    continue;
                }
                Some((b'E', body)) => return Err(server_error(body)),
                Some((b'c', _)) => {
                    return Err(store(
                        "postgres log connection: the server ended the stream",
                    ));
                }
                Some(_) => continue,
                None => {}
            }
        }
        tokio::select! {
            permit = tx.reserve(), if pending.is_some() => {
                let Ok(permit) = permit else {
                    return Ok(());
                };
                if let Some(frame) = pending.take() {
                    permit.send(Ok(frame));
                }
                // The wait for the reader is not the server's silence.
                heard = Instant::now();
            }
            read = conn.fill(), if pending.is_none() => read?,
            _ = tick.tick() => {
                if pending.is_none() && heard.elapsed() > options.silence {
                    // Told once for each silence limit that passes.
                    pending = Some(Frame::Quiet);
                    heard = Instant::now();
                }
                let flushed = shared.flushed.load(Ordering::SeqCst);
                conn.send(&status(received, flushed, true)).await?;
            }
            () = shared.wake.notified() => {
                let flushed = shared.flushed.load(Ordering::SeqCst);
                conn.send(&status(received, flushed, false)).await?;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bytes::{Buf, BufMut, Bytes, BytesMut};
    use dexaflow_engine_core::Error;
    use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
    use tokio_postgres::Config;

    use super::{
        Conn, Frame, Options, Stream, copy_data, format_lsn, handshake, start_replication, status,
    };

    /// Ends the test process when the test that holds the answer still
    /// runs after ten seconds. A connection that spins without waiting
    /// cannot be stopped from inside its test, and would hang the suite
    /// instead of failing it.
    fn watch() -> std::sync::mpsc::Sender<()> {
        let (tx, rx) = std::sync::mpsc::channel::<()>();
        std::thread::spawn(move || {
            let waited = rx.recv_timeout(Duration::from_secs(10));
            if waited == Err(std::sync::mpsc::RecvTimeoutError::Timeout) {
                std::process::abort();
            }
        });
        tx
    }

    fn options() -> Options {
        Options {
            slot: "s".into(),
            publication: "p".into(),
            start: 0x10,
            status_every: Duration::from_secs(3600),
            silence: Duration::from_secs(3600),
            queue: 4,
        }
    }

    fn message(tag: u8, body: &[u8]) -> Vec<u8> {
        let mut out = vec![tag];
        out.put_i32(i32::try_from(body.len() + 4).unwrap());
        out.extend_from_slice(body);
        out
    }

    fn error_response(code: &str, text: &str) -> Vec<u8> {
        let mut body = Vec::new();
        for (kind, value) in [(b'S', "ERROR"), (b'C', code), (b'M', text)] {
            body.push(kind);
            body.extend_from_slice(value.as_bytes());
            body.push(0);
        }
        body.push(0);
        message(b'E', &body)
    }

    fn xlog(start: u64, data: &[u8]) -> Vec<u8> {
        let mut body = vec![b'w'];
        body.put_u64(start);
        body.put_u64(start);
        body.put_i64(0);
        body.extend_from_slice(data);
        message(b'd', &body)
    }

    fn keepalive(wal_end: u64, reply: bool) -> Vec<u8> {
        let mut body = vec![b'k'];
        body.put_u64(wal_end);
        body.put_i64(0);
        body.put_u8(u8::from(reply));
        message(b'd', &body)
    }

    /// Reads one frontend message with a tag from the server's side.
    async fn read_message(server: &mut DuplexStream) -> (u8, Bytes) {
        let tag = server.read_u8().await.unwrap();
        let len = usize::try_from(server.read_i32().await.unwrap()).unwrap();
        let mut body = vec![0; len - 4];
        server.read_exact(&mut body).await.unwrap();
        (tag, Bytes::from(body))
    }

    /// Reads the startup message, which has no tag.
    async fn read_startup(server: &mut DuplexStream) -> Vec<String> {
        let len = usize::try_from(server.read_i32().await.unwrap()).unwrap();
        let mut body = vec![0; len - 4];
        server.read_exact(&mut body).await.unwrap();
        body[4..]
            .split(|b| *b == 0)
            .filter(|s| !s.is_empty())
            .map(|s| String::from_utf8(s.to_vec()).unwrap())
            .collect()
    }

    fn config(text: &str) -> Config {
        text.parse().unwrap()
    }

    #[test]
    fn positions_print_as_the_server_prints_them() {
        assert_eq!(format_lsn(0), "0/0");
        assert_eq!(format_lsn(0x16_B374_D848), "16/B374D848");
        assert_eq!(format_lsn(u64::MAX), "FFFFFFFF/FFFFFFFF");
    }

    #[test]
    fn the_start_command_quotes_the_slot_and_the_publication() {
        assert_eq!(
            start_replication("orders_slot", "orders", 0x1_0000_0002),
            "START_REPLICATION SLOT \"orders_slot\" LOGICAL 1/2 (proto_version '1', \
             publication_names '\"orders\"', binary 'true')"
        );
        assert!(
            start_replication("s", "it's \"odd\"", 0)
                .contains("publication_names '\"it''s \"\"odd\"\"\"'")
        );
    }

    #[test]
    fn the_status_reports_what_was_received_and_what_the_head_holds() {
        let mut s = status(0x30, 0x20, true).freeze();
        assert_eq!(s.len(), 39);
        assert_eq!((s.get_u8(), s.get_i32(), s.get_u8()), (b'd', 38, b'r'));
        assert_eq!((s.get_u64(), s.get_u64(), s.get_u64()), (0x30, 0x20, 0x20));
        // After 2026 and before 2100, in microseconds since 2000.
        let micros = s.get_i64();
        // Microseconds since 2000, not since 1970.
        assert!((820_454_400_000_000..1_600_000_000_000_000).contains(&micros));
        assert_eq!(s.get_u8(), 1);
        // The head is never behind what the status says was received.
        let mut s = status(0x10, 0x20, false).freeze();
        s.advance(6);
        assert_eq!(s.get_u64(), 0x20);
        s.advance(24);
        assert_eq!(s.get_u8(), 0);
    }

    #[test]
    fn stream_messages_are_data_or_keepalives() {
        let data = copy_data(Bytes::from(xlog(0x40, b"B...")).slice(5..)).unwrap();
        assert_eq!(data.frame, Frame::Data(Bytes::from_static(b"B...")));
        assert_eq!((data.reached, data.reply), (0x40, false));
        let empty = copy_data(Bytes::from(xlog(0x40, b"")).slice(5..)).unwrap();
        assert_eq!(empty.frame, Frame::Data(Bytes::new()));
        for reply in [false, true] {
            let k = copy_data(Bytes::from(keepalive(0x50, reply)).slice(5..)).unwrap();
            assert_eq!(k.frame, Frame::KeepAlive { wal_end: 0x50 });
            assert_eq!((k.reached, k.reply), (0x50, reply));
        }
        for bad in [
            &b""[..],
            &b"x"[..],
            &b"w12345678901234567890123"[..],
            &b"k1234567890123456"[..],
            &b"k123456789012345678"[..],
        ] {
            let err = copy_data(Bytes::copy_from_slice(bad)).unwrap_err();
            assert!(matches!(err, Error::Invalid(_)), "{bad:?}");
        }
    }

    #[tokio::test]
    async fn messages_are_read_whole_across_reads() {
        let _watch = watch();
        let (client, mut server) = tokio::io::duplex(64);
        let mut conn = Conn::new(Box::new(client));
        let whole = message(b'N', b"note");
        let writer = tokio::spawn(async move {
            for byte in whole.iter().chain(&message(b'Z', b"I")) {
                server.write_all(&[*byte]).await.unwrap();
                tokio::task::yield_now().await;
            }
            server
        });
        assert_eq!(
            conn.message().await.unwrap(),
            (b'N', Bytes::from_static(b"note"))
        );
        assert_eq!(
            conn.message().await.unwrap(),
            (b'Z', Bytes::from_static(b"I"))
        );
        drop(writer.await.unwrap());
        let closed = conn.message().await.unwrap_err();
        assert!(matches!(closed, Error::Store(e) if e.to_string().contains("closed")));
    }

    #[tokio::test]
    async fn a_message_with_an_impossible_length_is_refused() {
        let _watch = watch();
        let (client, mut server) = tokio::io::duplex(64);
        let mut conn = Conn::new(Box::new(client));
        server.write_all(&[b'N', 0, 0, 0, 3, 0]).await.unwrap();
        assert!(matches!(conn.message().await, Err(Error::Invalid(_))));
    }

    #[tokio::test]
    async fn a_message_longer_than_the_server_sends_is_refused_before_it_is_waited_for() {
        let _watch = watch();
        // The server builds a message in one buffer of at most 1 GiB, and
        // the length counts its own 4 bytes. A longer one is
        // a stream read out of step: it is refused at its first bytes,
        // and no room is made for it.
        for (len, fits) in [(0x4000_0003_u32, true), (0x4000_0004, false)] {
            let (client, mut server) = tokio::io::duplex(64);
            let mut conn = Conn::new(Box::new(client));
            let mut head = vec![b'd'];
            head.extend_from_slice(&len.to_be_bytes());
            server.write_all(&head).await.unwrap();
            drop(server);
            let got = conn.message().await.unwrap_err();
            assert_eq!(
                matches!(&got, Error::Store(e) if e.to_string().contains("closed")),
                fits,
                "{got:?}"
            );
            assert_eq!(matches!(got, Error::Invalid(_)), !fits);
        }
    }

    #[test]
    fn messages_already_read_come_out_one_by_one_and_whole() {
        let (client, _server) = tokio::io::duplex(64);
        let mut conn = Conn::new(Box::new(client));
        conn.buf.extend_from_slice(&message(b'N', b"note"));
        conn.buf.extend_from_slice(&message(b'Z', b"I"));
        conn.buf.extend_from_slice(&message(b'C', b"")[..4]);
        assert_eq!(
            conn.buffered().unwrap(),
            Some((b'N', Bytes::from_static(b"note")))
        );
        assert_eq!(
            conn.buffered().unwrap(),
            Some((b'Z', Bytes::from_static(b"I")))
        );
        assert_eq!(conn.buffered().unwrap(), None);
    }

    #[tokio::test]
    async fn startup_asks_for_logical_replication_and_answers_a_password_request() {
        let _watch = watch();
        for (code, extra, want) in [
            (3, &b""[..], "secret".to_owned()),
            // md5(md5(password + user) + salt), as the server computes it.
            (
                5,
                &b"salt"[..],
                postgres_protocol::authentication::md5_hash(b"ana", b"secret", *b"salt"),
            ),
        ] {
            let (client, mut server) = tokio::io::duplex(4096);
            let cfg = config("host=h user=ana password=secret dbname=shop options=-cx=1");
            let task =
                tokio::spawn(async move { handshake(Box::new(client), &cfg).await.map(|_| ()) });
            let params = read_startup(&mut server).await;
            assert_eq!(
                params,
                [
                    "user",
                    "ana",
                    "database",
                    "shop",
                    "replication",
                    "database",
                    "client_encoding",
                    "UTF8",
                    "application_name",
                    "dexaflow-engine",
                    "options",
                    "-cx=1"
                ]
            );
            let mut ask = Vec::new();
            ask.put_i32(code);
            ask.extend_from_slice(extra);
            server.write_all(&message(b'R', &ask)).await.unwrap();
            let (tag, body) = read_message(&mut server).await;
            assert_eq!(tag, b'p');
            assert_eq!(&body[..body.len() - 1], want.as_bytes());
            server
                .write_all(&message(b'R', &[0, 0, 0, 0]))
                .await
                .unwrap();
            server.write_all(&message(b'S', b"a\0b\0")).await.unwrap();
            server.write_all(&message(b'Z', b"I")).await.unwrap();
            task.await.unwrap().unwrap();
        }
    }

    #[tokio::test]
    async fn a_scram_exchange_answers_each_step_and_checks_the_servers_proof() {
        let _watch = watch();
        let (client, mut server) = tokio::io::duplex(4096);
        let cfg = config("host=h user=ana password=secret");
        let task = tokio::spawn(async move { handshake(Box::new(client), &cfg).await.map(|_| ()) });
        read_startup(&mut server).await;
        let mut ask = Vec::new();
        ask.put_i32(10);
        ask.extend_from_slice(b"SCRAM-SHA-256\0\0");
        server.write_all(&message(b'R', &ask)).await.unwrap();

        // The first message names the mechanism and carries the nonce.
        let (tag, body) = read_message(&mut server).await;
        assert_eq!(tag, b'p');
        assert!(body.starts_with(b"SCRAM-SHA-256\0"));
        let first = String::from_utf8(body[18..].to_vec()).unwrap();
        let nonce = first.strip_prefix("n,,n=,r=").unwrap().to_owned();

        // The server's challenge is answered with the proof.
        let mut challenge = Vec::new();
        challenge.put_i32(11);
        challenge.extend_from_slice(format!("r={nonce}server,s=c2FsdA==,i=4096").as_bytes());
        server.write_all(&message(b'R', &challenge)).await.unwrap();
        let (tag, body) = read_message(&mut server).await;
        assert_eq!(tag, b'p');
        let answer = String::from_utf8(body.to_vec()).unwrap();
        assert!(
            answer.starts_with(&format!("c=biws,r={nonce}server,p=")),
            "{answer}"
        );

        // A server that cannot prove it knows the password is not believed.
        let mut last = Vec::new();
        last.put_i32(12);
        last.extend_from_slice(b"v=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=");
        server.write_all(&message(b'R', &last)).await.unwrap();
        let refused = task.await.unwrap().unwrap_err();
        assert!(
            matches!(&refused, Error::Store(e) if e.to_string().contains("authentication")),
            "{refused:?}"
        );
    }

    #[tokio::test]
    async fn a_scram_step_out_of_turn_or_another_mechanism_is_refused() {
        let _watch = watch();
        for (code, extra) in [(11, &b"r=x"[..]), (10, &b"SCRAM-SHA-1\0\0"[..])] {
            let (client, mut server) = tokio::io::duplex(4096);
            let cfg = config("host=h user=ana password=secret");
            let task =
                tokio::spawn(async move { handshake(Box::new(client), &cfg).await.map(|_| ()) });
            read_startup(&mut server).await;
            let mut ask = Vec::new();
            ask.put_i32(code);
            ask.extend_from_slice(extra);
            server.write_all(&message(b'R', &ask)).await.unwrap();
            assert!(
                matches!(task.await.unwrap(), Err(Error::Invalid(_))),
                "{code}"
            );
        }
    }

    #[tokio::test]
    async fn a_server_that_refuses_tls_is_not_spoken_to_in_plain_text() {
        let _watch = watch();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut peer, _) = listener.accept().await.unwrap();
            let mut request = [0u8; 8];
            peer.read_exact(&mut request).await.unwrap();
            peer.write_all(b"N").await.unwrap();
            // Nothing follows the refusal.
            let mut rest = Vec::new();
            peer.read_to_end(&mut rest).await.unwrap();
            (request, rest)
        });
        let cfg = config(&format!("host=127.0.0.1 port={port} user=ana"));
        let Err(refused) = super::socket(&cfg, &crate::Tls::verify_full()).await else {
            panic!("a connection without TLS");
        };
        assert!(
            matches!(&refused, Error::Store(e) if e.to_string().contains("refused TLS")),
            "{refused:?}"
        );
        let (request, rest) = server.await.unwrap();
        assert_eq!(request, [0, 0, 0, 8, 4, 210, 22, 47]);
        assert_eq!(rest, Vec::<u8>::new());
    }

    #[tokio::test]
    async fn the_servers_process_id_is_kept_when_it_is_whole() {
        let _watch = watch();
        for (key, want) in [
            (&[0, 0, 1, 2, 9, 9, 9, 9][..], Some(258)),
            // Cut short: no id, and no fault.
            (&[0, 1][..], None),
        ] {
            let (client, mut server) = tokio::io::duplex(4096);
            let cfg = config("host=h user=ana");
            let task = tokio::spawn(async move { handshake(Box::new(client), &cfg).await });
            read_startup(&mut server).await;
            server
                .write_all(&message(b'R', &[0, 0, 0, 0]))
                .await
                .unwrap();
            server.write_all(&message(b'K', key)).await.unwrap();
            server.write_all(&message(b'Z', b"I")).await.unwrap();
            assert_eq!(task.await.unwrap().unwrap().pid, want);
        }
    }

    #[tokio::test]
    async fn the_database_defaults_to_the_user() {
        let _watch = watch();
        let (client, mut server) = tokio::io::duplex(4096);
        let cfg = config("host=h user=ana application_name=mine");
        let task = tokio::spawn(async move { handshake(Box::new(client), &cfg).await.map(|_| ()) });
        let params = read_startup(&mut server).await;
        assert_eq!(params[3], "ana");
        assert_eq!(params[9], "mine");
        assert_eq!(params.len(), 10);
        server
            .write_all(&message(b'R', &[0, 0, 0, 0]))
            .await
            .unwrap();
        server
            .write_all(&error_response("53300", "too many connections"))
            .await
            .unwrap();
        let err = task.await.unwrap().unwrap_err();
        assert!(
            matches!(&err, Error::Store(e) if e.to_string() == "postgres: too many connections (SQLSTATE 53300)"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn startup_failures_say_what_to_change() {
        let _watch = watch();
        // (connection, what the server sends, the error's kind and text)
        let cases: Vec<(&str, Vec<u8>, bool, &str)> = vec![
            (
                "host=h user=ana",
                message(b'R', &[0, 0, 0, 3]),
                false,
                "no password",
            ),
            (
                "host=h user=ana password=x",
                message(b'R', &[0, 0, 0, 7]),
                false,
                "method 7",
            ),
            (
                "host=h user=ana password=x",
                message(b'R', &[0, 0]),
                false,
                "cut short",
            ),
            (
                "host=h user=ana password=x",
                message(b'R', &[0, 0, 0, 5, 1]),
                false,
                "method 5",
            ),
            (
                "host=h user=ana password=x",
                message(b'R', b"\0\0\0\x0aSCRAM-SHA-1\0\0"),
                false,
                "no SCRAM-SHA-256",
            ),
            (
                "host=h user=ana password=x",
                message(b'R', &[0, 0, 0, 11]),
                false,
                "before its start",
            ),
            (
                "host=h user=ana password=x",
                message(b'Z', b"I"),
                false,
                "other than authentication",
            ),
            (
                "host=h user=ana password=x",
                error_response("28P01", "password authentication failed"),
                true,
                "SQLSTATE 28P01",
            ),
        ];
        for (text, answer, retry, want) in cases {
            let (client, mut server) = tokio::io::duplex(4096);
            let cfg = config(text);
            let task =
                tokio::spawn(async move { handshake(Box::new(client), &cfg).await.map(|_| ()) });
            read_startup(&mut server).await;
            server.write_all(&answer).await.unwrap();
            let err = task.await.unwrap().unwrap_err();
            assert_eq!(matches!(err, Error::Store(_)), retry, "{err}");
            assert!(err.to_string().contains(want), "{err}");
        }
        let (client, _server) = tokio::io::duplex(64);
        let no_user = handshake(Box::new(client), &config("host=h")).await;
        assert!(matches!(no_user, Err(Error::Invalid(m)) if m.contains("no user")));
        let (client, _server) = tokio::io::duplex(64);
        let binding = handshake(
            Box::new(client),
            &config("host=h user=a channel_binding=require"),
        )
        .await;
        assert!(matches!(binding, Err(Error::Invalid(m)) if m.contains("channel binding")));
    }

    /// A stream over a fake server that already accepted the command.
    async fn started(options: Options) -> (Stream, DuplexStream) {
        let (client, mut server) = tokio::io::duplex(1 << 16);
        let conn = Conn::new(Box::new(client));
        let task = tokio::spawn(Stream::over(conn, options));
        let (tag, body) = read_message(&mut server).await;
        assert_eq!(tag, b'Q');
        assert!(body.starts_with(b"START_REPLICATION SLOT \"s\" LOGICAL 0/10 "));
        server.write_all(&message(b'N', b"note\0\0")).await.unwrap();
        server.write_all(&message(b'W', &[0, 0, 0])).await.unwrap();
        (task.await.unwrap().unwrap(), server)
    }

    async fn read_status(server: &mut DuplexStream) -> (u64, u64, u8) {
        let (tag, mut body) = read_message(server).await;
        assert_eq!((tag, body.get_u8()), (b'd', b'r'));
        let received = body.get_u64();
        let flushed = body.get_u64();
        body.advance(16);
        (received, flushed, body.get_u8())
    }

    #[tokio::test]
    async fn a_refused_start_is_the_servers_error() {
        let _watch = watch();
        let (client, mut server) = tokio::io::duplex(4096);
        let task = tokio::spawn(Stream::over(Conn::new(Box::new(client)), options()));
        read_message(&mut server).await;
        server
            .write_all(&error_response("55006", "slot is active"))
            .await
            .unwrap();
        let Err(err) = task.await.unwrap() else {
            panic!("started");
        };
        assert!(matches!(&err, Error::Store(e) if e.to_string().contains("slot is active")));
    }

    #[tokio::test]
    async fn data_and_keepalives_arrive_in_order_and_a_keepalive_is_answered() {
        let _watch = watch();
        let (mut stream, mut server) = started(options()).await;
        // The first tick of the timer.
        assert_eq!(read_status(&mut server).await, (0x10, 0x10, 1));
        server.write_all(&xlog(0x40, b"one")).await.unwrap();
        server.write_all(&message(b'N', b"x\0\0")).await.unwrap();
        server.write_all(&keepalive(0x60, true)).await.unwrap();
        server.write_all(&xlog(0x50, b"two")).await.unwrap();
        assert_eq!(
            stream.recv().await.unwrap(),
            Frame::Data(Bytes::from_static(b"one"))
        );
        assert_eq!(
            stream.recv().await.unwrap(),
            Frame::KeepAlive { wal_end: 0x60 }
        );
        assert_eq!(
            stream.recv().await.unwrap(),
            Frame::Data(Bytes::from_static(b"two"))
        );
        assert_eq!(read_status(&mut server).await, (0x60, 0x10, 0));
    }

    #[tokio::test]
    async fn the_server_is_told_what_the_head_holds_and_never_less() {
        let _watch = watch();
        let (stream, mut server) = started(options()).await;
        assert_eq!(read_status(&mut server).await, (0x10, 0x10, 1));
        stream.flushed(0x80).unwrap();
        assert_eq!(read_status(&mut server).await, (0x80, 0x80, 0));
        stream.flushed(0x70).unwrap();
        assert_eq!(read_status(&mut server).await, (0x80, 0x80, 0));
    }

    #[tokio::test]
    async fn the_status_keeps_going_while_the_reader_is_busy() {
        let _watch = watch();
        let (mut stream, mut server) = started(Options {
            status_every: Duration::from_millis(20),
            queue: 1,
            ..options()
        })
        .await;
        for i in 0..4u8 {
            server.write_all(&xlog(0x40, &[i])).await.unwrap();
        }
        // Nobody reads the stream; the server still hears from the reader.
        for _ in 0..3 {
            assert_eq!(read_status(&mut server).await.2, 1);
        }
        for i in 0..4u8 {
            assert_eq!(
                stream.recv().await.unwrap(),
                Frame::Data(Bytes::copy_from_slice(&[i]))
            );
        }
    }

    #[tokio::test]
    async fn every_way_the_stream_ends_is_an_error_and_stays_one() {
        let _watch = watch();
        // A server error.
        let (mut stream, mut server) = started(options()).await;
        server
            .write_all(&error_response("57P01", "terminating connection"))
            .await
            .unwrap();
        let err = stream.recv().await.unwrap_err();
        assert!(matches!(&err, Error::Store(e) if e.to_string().contains("SQLSTATE 57P01")));
        assert!(matches!(stream.recv().await, Err(Error::Store(_))));
        while !stream.task.is_finished() {
            tokio::task::yield_now().await;
        }
        assert!(stream.flushed(0x90).is_err());

        // The server ends the copy.
        let (mut stream, mut server) = started(options()).await;
        server.write_all(&message(b'c', b"")).await.unwrap();
        let err = stream.recv().await.unwrap_err();
        assert!(matches!(&err, Error::Store(e) if e.to_string().contains("ended the stream")));

        // The connection drops.
        let (mut stream, server) = started(options()).await;
        drop(server);
        assert!(matches!(stream.recv().await, Err(Error::Store(_))));

        // A message the protocol does not have.
        let (mut stream, mut server) = started(options()).await;
        server.write_all(&message(b'd', b"?")).await.unwrap();
        assert!(matches!(stream.recv().await, Err(Error::Invalid(_))));
    }

    #[tokio::test]
    async fn a_silent_server_is_told_to_the_reader_once_for_each_limit() {
        let _watch = watch();
        let (mut stream, mut server) = started(Options {
            status_every: Duration::from_millis(10),
            silence: Duration::from_millis(40),
            ..options()
        })
        .await;
        let began = std::time::Instant::now();
        assert_eq!(stream.recv().await.unwrap(), Frame::Quiet);
        assert_eq!(stream.recv().await.unwrap(), Frame::Quiet);
        assert!(began.elapsed() >= Duration::from_millis(80));
        // The stream goes on when the server speaks again.
        server.write_all(&xlog(0x40, b"a")).await.unwrap();
        assert_eq!(
            stream.recv().await.unwrap(),
            Frame::Data(Bytes::from_static(b"a"))
        );
    }

    #[tokio::test]
    async fn a_reader_that_is_slow_is_not_a_silent_server() {
        let _watch = watch();
        let (mut stream, mut server) = started(Options {
            status_every: Duration::from_millis(10),
            silence: Duration::from_millis(60),
            queue: 1,
            ..options()
        })
        .await;
        server.write_all(&xlog(0x40, b"a")).await.unwrap();
        server.write_all(&xlog(0x40, b"b")).await.unwrap();
        // Longer than the silence limit with a message waiting for the
        // reader: the stream is still alive.
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(stream.recv().await.is_ok());
        assert!(stream.recv().await.is_ok());
        server.write_all(&xlog(0x40, b"c")).await.unwrap();
        assert!(stream.recv().await.is_ok());
    }

    #[tokio::test]
    async fn dropping_the_stream_closes_the_connection() {
        let _watch = watch();
        let (stream, mut server) = started(options()).await;
        drop(stream);
        let mut rest = BytesMut::new();
        while server.read_buf(&mut rest).await.unwrap() > 0 {}
    }
}
