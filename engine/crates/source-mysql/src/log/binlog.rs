//! The binlog stream of one reader: `COM_BINLOG_DUMP_GTID` on our own
//! wire, each event checked against its checksum, compressed transactions
//! unpacked in place.
//!
//! The checksum algorithm is the one each `FORMAT_DESCRIPTION_EVENT`
//! announces, so a `binlog_checksum` changed while the reader streams
//! applies from the next binlog file on (hazard H-MY-02). A
//! `TRANSACTION_PAYLOAD_EVENT` (`binlog_transaction_compression`) is
//! expanded into the events it holds before any of them is handed out
//! (H-MY-08): the reader never sees the difference.

use std::collections::VecDeque;
use std::time::Duration;

use mysql_common::binlog::EventStreamReader;
use mysql_common::binlog::consts::{BinlogChecksumAlg, BinlogVersion, EventType};
use mysql_common::binlog::events::{Event, TransactionPayloadEvent};
use mysql_common::packets::{BinlogDumpFlags, ComBinlogDumpGtid, ComRegisterSlave, GnoInterval};
use mysql_common::proto::MySerialize;

use crate::error::{Error, Result};
use crate::log::gtid::GtidSet;
use crate::wire::{Config, Conn};

/// Bytes of the common event header.
const HEADER_LEN: usize = 19;
/// `HEARTBEAT_LOG_EVENT_V2` of MySQL 8.0.26 and later, which
/// `mysql_common` does not name.
const HEARTBEAT_V2: u8 = 41;

/// What a reader asks of the server.
#[derive(Debug, Clone)]
pub struct DumpRequest {
    /// The replica id the dump runs under. The server ends an older dump
    /// with the same id, which is how a new attempt of the same stream
    /// takes over from a frozen one; two streams must never share it.
    pub server_id: u32,
    /// Every transaction the reader already has: the server sends the
    /// rest.
    pub from: GtidSet,
    /// How often the server sends a heartbeat when it has nothing else,
    /// so a quiet source and a dead connection are told apart.
    pub heartbeat: Duration,
    /// The name the dump reports in `SHOW REPLICAS`.
    pub report_host: String,
}

/// An open binlog dump.
pub struct BinlogStream {
    conn: Conn,
    reader: EventStreamReader,
    /// Events of an expanded compressed transaction, not handed out yet.
    pending: VecDeque<Event>,
}

impl std::fmt::Debug for BinlogStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BinlogStream")
            .field("conn", &self.conn)
            .field("pending", &self.pending.len())
            .finish_non_exhaustive()
    }
}

/// The serialized `COM_BINLOG_DUMP_GTID` of a request.
fn dump_packet(request: &DumpRequest) -> Vec<u8> {
    let sids: Vec<mysql_common::packets::Sid<'static>> = request
        .from
        .ranges()
        .map(|(sid, ranges)| {
            let mut s = mysql_common::packets::Sid::new(sid.uuid);
            if let Some(tag) = &sid.tag {
                // Tags were checked when the set was read.
                if let Ok(t) = mysql_common::packets::Tag::new(tag.clone()) {
                    s = s.with_tag(t);
                }
            }
            s.with_intervals(
                ranges
                    .iter()
                    .map(|&(start, end)| GnoInterval::new(start, end))
                    .collect(),
            )
        })
        .collect();
    let cmd = ComBinlogDumpGtid::new(request.server_id)
        .with_flags(BinlogDumpFlags::empty())
        .with_pos(4_u64)
        .with_sids(sids);
    let mut out = Vec::new();
    cmd.serialize(&mut out);
    out
}

impl BinlogStream {
    /// Connects and starts the dump after `request.from`.
    ///
    /// # Errors
    ///
    /// The server's and the network's errors; the server refuses here a
    /// set it cannot serve (purged binlogs), as error 1236.
    pub async fn open(config: &Config, request: &DumpRequest) -> Result<Self> {
        // The dump stays silent between heartbeats, so the read timeout
        // must outlast a few of them.
        let mut config = config.clone();
        config.read_timeout = config.read_timeout.max(request.heartbeat * 4);
        let mut conn = Conn::connect(&config).await?;
        let period = request.heartbeat.as_nanos();
        // A replica tells the source it checks checksums and how often to
        // send heartbeats through these session variables; 8.4 reads the
        // `source_` names, 8.0 the `master_` ones.
        conn.exec(&format!(
            "SET @source_binlog_checksum = @@global.binlog_checksum, \
             @master_binlog_checksum = @@global.binlog_checksum, \
             @source_heartbeat_period = {period}, @master_heartbeat_period = {period}"
        ))
        .await?;
        let mut register = Vec::new();
        ComRegisterSlave::new(request.server_id)
            .with_hostname(request.report_host.as_bytes().to_vec())
            .serialize(&mut register);
        conn.command_ok(&register).await?;
        conn.start_binlog(&dump_packet(request)).await?;
        Ok(Self {
            conn,
            reader: EventStreamReader::new(BinlogVersion::Version4),
            pending: VecDeque::new(),
        })
    }

    /// The next event, heartbeats included, with every compressed
    /// transaction already expanded.
    ///
    /// # Errors
    ///
    /// [`Error::Protocol`] for an event that fails its checksum or does
    /// not parse; the server's errors; [`Error::Io`] when the server ends
    /// the dump, since a dump that follows the log never ends by itself.
    pub async fn next(&mut self) -> Result<Event> {
        if let Some(e) = self.pending.pop_front() {
            return Ok(e);
        }
        let bytes = self.conn.next_binlog_event().await?.ok_or_else(|| {
            Error::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "the server ended the binlog dump",
            ))
        })?;
        let event = read_event(&mut self.reader, bytes)?;
        if event.header().event_type_raw() != EventType::TRANSACTION_PAYLOAD_EVENT as u8 {
            return Ok(event);
        }
        let payload = event
            .read_event::<TransactionPayloadEvent<'_>>()
            .map_err(|e| bad_event("a compressed transaction", &e))?;
        let mut inner = payload
            .decompressed()
            .map_err(|e| bad_event("a compressed transaction", &e))?;
        while let Some(e) = self
            .reader
            .read_decompressed(&mut inner)
            .map_err(|e| bad_event("an event of a compressed transaction", &e))?
        {
            self.pending.push_back(e);
        }
        self.pending
            .pop_front()
            .ok_or_else(|| Error::Protocol("a compressed transaction with no event".into()))
    }

    /// The last table map the stream read for `table_id`.
    #[must_use]
    pub fn table_map(
        &self,
        table_id: u64,
    ) -> Option<&mysql_common::binlog::events::TableMapEvent<'static>> {
        self.reader.get_tme(table_id)
    }

    /// Whether an event only tells the reader the connection is alive.
    #[must_use]
    pub fn is_heartbeat(event: &Event) -> bool {
        let t = event.header().event_type_raw();
        t == EventType::HEARTBEAT_EVENT as u8 || t == HEARTBEAT_V2
    }
}

fn bad_event(what: &str, e: &std::io::Error) -> Error {
    Error::Protocol(format!("{what} does not parse: {e}"))
}

/// Reads one event from the bytes of a dump packet and checks its
/// checksum.
fn read_event(reader: &mut EventStreamReader, bytes: &[u8]) -> Result<Event> {
    // `Event::read` trusts the size in the header; check it first.
    let size = bytes
        .get(9..13)
        .map(|b| u32::from_le_bytes([b[0], b[1], b[2], b[3]]) as usize)
        .ok_or_else(|| Error::Protocol("a binlog event shorter than its header".into()))?;
    if size < HEADER_LEN || size != bytes.len() {
        return Err(Error::Protocol(format!(
            "a binlog event says it has {size} bytes and has {}",
            bytes.len()
        )));
    }
    let event = reader
        .read(bytes)
        .map_err(|e| bad_event("a binlog event", &e))?
        .ok_or_else(|| Error::Protocol("an empty binlog event".into()))?;
    verify_checksum(&event)?;
    Ok(event)
}

/// Checks the CRC32 an event carries, when its binlog has checksums.
fn verify_checksum(event: &Event) -> Result<()> {
    let footer = event.footer();
    let Ok(Some(alg)) = footer.get_checksum_alg() else {
        return Ok(());
    };
    if alg != BinlogChecksumAlg::BINLOG_CHECKSUM_ALG_CRC32 {
        return Ok(());
    }
    let Some(stored) = event.checksum() else {
        return Ok(());
    };
    if event.calc_checksum(alg).to_le_bytes() != stored {
        return Err(Error::Protocol(format!(
            "binlog event of type {} at log position {} fails its checksum",
            event.header().event_type_raw(),
            event.header().log_pos()
        )));
    }
    Ok(())
}
