//! The binlog stream of one reader: `COM_BINLOG_DUMP_GTID` on our own
//! wire, each event checked against its checksum, compressed transactions
//! unpacked in place.
//!
//! The checksum algorithm is the one each `FORMAT_DESCRIPTION_EVENT`
//! announces, so a `binlog_checksum` changed while the reader streams
//! applies from the next binlog file on (hazard H-MY-02). A
//! `TRANSACTION_PAYLOAD_EVENT` (`binlog_transaction_compression`) is
//! decompressed one inner event at a time and its events handed out in
//! place (H-MY-08): the reader never sees the difference. The server sends
//! a compressed transaction as one event, so it costs about twice its
//! compressed bytes (the connection's buffer and the event); one over
//! [`DumpRequest::max_event_bytes`] is refused with the setting to change.

use std::io::{BufRead, BufReader, Cursor};
use std::time::Duration;

use mysql_common::binlog::EventStreamReader;
use mysql_common::binlog::consts::{
    BinlogChecksumAlg, BinlogVersion, EventType, TransactionPayloadCompressionType,
};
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
    /// The largest event the stream holds. Only a compressed transaction
    /// comes near it: a row event is at most `binlog_row_event_max_size`.
    pub max_event_bytes: usize,
}

/// An open binlog dump.
pub struct BinlogStream {
    conn: Conn,
    reader: EventStreamReader,
    max_event_bytes: usize,
    /// The compressed transaction being handed out, read one event at a
    /// time.
    payload: Option<Box<dyn BufRead + Send>>,
}

impl std::fmt::Debug for BinlogStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BinlogStream")
            .field("conn", &self.conn)
            .field("in_payload", &self.payload.is_some())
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
            max_event_bytes: request.max_event_bytes,
            payload: None,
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
        loop {
            if let Some(payload) = self.payload.as_mut() {
                match self
                    .reader
                    .read_decompressed(payload)
                    .map_err(|e| bad_event("an event of a compressed transaction", &e))?
                {
                    Some(e) => return Ok(e),
                    None => self.payload = None,
                }
            }
            let bytes = self.conn.next_binlog_event().await?.ok_or_else(|| {
                Error::Io(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "the server ended the binlog dump",
                ))
            })?;
            if bytes.len() > self.max_event_bytes {
                return Err(Error::InvalidRequest(format!(
                    "a binlog event of {} MiB is over the stream's memory budget of {} MiB: a \
                     compressed transaction is held whole, so turn \
                     binlog_transaction_compression off for the sessions that write large \
                     transactions, or raise the budget",
                    bytes.len() >> 20,
                    self.max_event_bytes >> 20
                )));
            }
            let event = read_event(&mut self.reader, bytes)?;
            if event.header().event_type_raw() != EventType::TRANSACTION_PAYLOAD_EVENT as u8 {
                return Ok(event);
            }
            self.payload = Some(payload_reader(event)?);
        }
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

/// The compressed bytes of a `TRANSACTION_PAYLOAD_EVENT`, kept in the
/// event that holds them.
struct Payload {
    event: Event,
    start: usize,
    end: usize,
}

impl AsRef<[u8]> for Payload {
    fn as_ref(&self) -> &[u8] {
        self.event
            .data()
            .get(self.start..self.end)
            .unwrap_or_default()
    }
}

/// The events a `TRANSACTION_PAYLOAD_EVENT` holds, as a reader that owns
/// the event and expands its bytes as they are read.
fn payload_reader(event: Event) -> Result<Box<dyn BufRead + Send>> {
    let (algorithm, start, len) = {
        let payload = event
            .read_event::<TransactionPayloadEvent<'_>>()
            .map_err(|e| bad_event("a compressed transaction", &e))?;
        let raw = payload.payload_raw();
        let start = (raw.as_ptr() as usize).wrapping_sub(event.data().as_ptr() as usize);
        (payload.algorithm(), start, raw.len())
    };
    let end = start.checked_add(len).filter(|e| *e <= event.data().len());
    let Some(end) = end else {
        return Err(Error::Protocol(
            "a compressed transaction whose payload is outside its event".into(),
        ));
    };
    let bytes = Cursor::new(Payload { event, start, end });
    if algorithm == TransactionPayloadCompressionType::NONE {
        return Ok(Box::new(bytes));
    }
    let decoder = zstd::stream::read::Decoder::with_buffer(bytes)
        .map_err(|e| bad_event("a compressed transaction", &e))?;
    Ok(Box::new(BufReader::new(decoder)))
}

fn bad_event(what: &str, e: &std::io::Error) -> Error {
    Error::Protocol(format!("{what} does not parse: {e}"))
}

/// Reads one event from the bytes of a dump packet and checks its
/// checksum.
pub(crate) fn read_event(reader: &mut EventStreamReader, bytes: &[u8]) -> Result<Event> {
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

#[cfg(test)]
mod tests {
    use super::*;

    /// The events of `tests/fixtures/binlog-events.hex`: a rotate, the
    /// format description, the previous GTIDs, a heartbeat, then
    /// transactions.
    fn fixture() -> Vec<Vec<u8>> {
        include_str!("../../tests/fixtures/binlog-events.hex")
            .lines()
            .map(|l| {
                (0..l.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(&l[i..i + 2], 16).unwrap_or_default())
                    .collect()
            })
            .collect()
    }

    /// A reader that has read the format description.
    fn reader() -> EventStreamReader {
        let events = fixture();
        let mut reader = EventStreamReader::new(BinlogVersion::Version4);
        for e in &events[..2] {
            read_event(&mut reader, e).unwrap();
        }
        reader
    }

    /// `event` with another type and its checksum made good again.
    fn retyped(event: &[u8], kind: u8) -> Vec<u8> {
        let mut e = event.to_vec();
        e[4] = kind;
        let n = e.len();
        let crc = crc32(&e[..n - 4]);
        e[n - 4..].copy_from_slice(&crc.to_le_bytes());
        e
    }

    fn crc32(bytes: &[u8]) -> u32 {
        let mut crc = !0_u32;
        for &b in bytes {
            crc ^= u32::from(b);
            for _ in 0..8 {
                crc = if crc & 1 == 1 {
                    (crc >> 1) ^ 0xEDB8_8320
                } else {
                    crc >> 1
                };
            }
        }
        !crc
    }

    #[test]
    fn heartbeats_of_both_versions_and_nothing_else_are_heartbeats() {
        let events = fixture();
        let heartbeat = events.iter().find(|e| e[4] == 27).unwrap();
        let mut r = reader();
        let v1 = read_event(&mut r, heartbeat).unwrap();
        assert!(BinlogStream::is_heartbeat(&v1));
        let v2 = read_event(&mut r, &retyped(heartbeat, HEARTBEAT_V2)).unwrap();
        assert!(BinlogStream::is_heartbeat(&v2));
        let other = read_event(&mut r, &retyped(heartbeat, 99)).unwrap();
        assert!(!BinlogStream::is_heartbeat(&other));
        let gtid = events.iter().find(|e| e[4] == 33).unwrap();
        assert!(!BinlogStream::is_heartbeat(
            &read_event(&mut r, gtid).unwrap()
        ));
    }

    #[test]
    fn an_event_whose_size_is_its_length_but_below_a_header_is_refused() {
        let gtid = fixture().into_iter().find(|e| e[4] == 33).unwrap();
        for len in 13..HEADER_LEN {
            let mut e = gtid[..len].to_vec();
            e[9..13].copy_from_slice(&u32::try_from(len).unwrap().to_le_bytes());
            let err = read_event(&mut reader(), &e).unwrap_err();
            assert!(err.to_string().contains("says it has"), "{len}: {err}");
        }
    }

    #[test]
    fn an_event_of_only_a_header_passes_the_size_check() {
        // A stop event before any format description carries no body and
        // no checksum: nineteen bytes.
        let mut e = vec![0_u8; HEADER_LEN];
        e[4] = EventType::STOP_EVENT as u8;
        e[9..13].copy_from_slice(&u32::try_from(HEADER_LEN).unwrap().to_le_bytes());
        let mut r = EventStreamReader::new(BinlogVersion::Version4);
        let event = read_event(&mut r, &e).unwrap();
        assert_eq!(event.header().event_size() as usize, HEADER_LEN);
    }
}
