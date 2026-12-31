//! What a MySQL server must have before its binlog is captured, checked
//! before the first read and on every open, each failure naming the
//! setting to change.

use crate::error::{Error, Result};
use crate::wire::Conn;

/// What the preflight read from the server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerLog {
    /// `@@global.gtid_executed`, as the server printed it.
    pub executed: String,
    /// `@@global.gtid_purged`: what the binlogs no longer hold.
    pub purged: String,
    /// `@@global.binlog_expire_logs_seconds`: how long a stopped stream
    /// may wait before its log is gone (0 when binlogs never expire).
    pub retention_seconds: u64,
    /// `@@global.server_id` of the source.
    pub server_id: u32,
}

/// One rule the server breaks, and what to change.
fn rule(setting: &str, found: &str, want: &str, why: &str) -> String {
    format!("{setting} is {found:?}, capture needs {want}: {why}")
}

fn var(rows: &[Vec<Option<String>>], i: usize) -> String {
    rows.first()
        .and_then(|r| r.get(i))
        .cloned()
        .flatten()
        .unwrap_or_default()
}

/// Checks the server and returns what capture needs from it.
///
/// # Errors
///
/// [`Error::Refused`] listing every rule the server breaks; the server's
/// and the network's errors.
pub async fn check(conn: &mut Conn, reader_server_id: u32) -> Result<ServerLog> {
    let rows = conn
        .query(
            "SELECT VERSION(), @@global.log_bin, @@global.binlog_format, \
             @@global.binlog_row_image, @@global.binlog_row_metadata, @@global.gtid_mode, \
             @@global.binlog_row_value_options, @@global.server_id, \
             @@global.binlog_expire_logs_seconds, @@global.gtid_executed, @@global.gtid_purged",
        )
        .await?;
    let version = var(&rows, 0);
    let mut broken = Vec::new();
    if version.to_ascii_lowercase().contains("mariadb") {
        broken.push(format!(
            "the server is MariaDB {version}; its GTIDs differ from MySQL's and its reader is not \
             written yet"
        ));
    }
    let checks = [
        (1, "log_bin", "1", "the server writes no binlog"),
        (
            2,
            "binlog_format",
            "ROW",
            "the binlog must carry rows, not statements",
        ),
        (
            3,
            "binlog_row_image",
            "FULL",
            "every column of the old and new row must be in the log",
        ),
        (
            4,
            "binlog_row_metadata",
            "FULL",
            "the binlog must carry column names and keys, so no DDL is parsed",
        ),
        (
            5,
            "gtid_mode",
            "ON",
            "a binlog file and offset do not survive a failover, a GTID set does",
        ),
    ];
    for (i, setting, want, why) in checks {
        let found = var(&rows, i);
        if !found.eq_ignore_ascii_case(want) {
            broken.push(rule(setting, &found, want, why));
        }
    }
    let value_options = var(&rows, 6);
    if !value_options.is_empty() {
        broken.push(rule(
            "binlog_row_value_options",
            &value_options,
            "''",
            "partial JSON updates log a diff, not the value",
        ));
    }
    let server_id: u32 = var(&rows, 7).parse().unwrap_or(0);
    if server_id == reader_server_id {
        broken.push(format!(
            "the reader's server_id {reader_server_id} is the source's own; give the stream another"
        ));
    }
    // A registered replica with the reader's id would have its dump ended
    // by ours, and end ours in turn (hazard H-MY-06).
    let replicas = conn.query("SHOW REPLICAS").await.unwrap_or_default();
    for r in &replicas {
        let id: Option<u32> = r.first().cloned().flatten().and_then(|s| s.parse().ok());
        let host = r.get(1).cloned().flatten().unwrap_or_default();
        if id == Some(reader_server_id) && !host.starts_with("dexaflow") {
            broken.push(format!(
                "server_id {reader_server_id} is taken by the replica {host:?}; two readers with one id \
                 end each other's dump"
            ));
        }
    }
    if !broken.is_empty() {
        return Err(Error::Refused {
            column: "*".into(),
            source_type: format!("MySQL {version}"),
            reason: broken.join("; "),
        });
    }
    Ok(ServerLog {
        executed: var(&rows, 9),
        purged: var(&rows, 10),
        retention_seconds: var(&rows, 8).parse().unwrap_or(0),
        server_id,
    })
}

/// The replica id of a stream: stable across its attempts, so a new
/// attempt ends the dump of a frozen one, and spread over the ids people
/// rarely pick by hand (2^30 and up).
#[must_use]
pub fn server_id_for(stream: &str) -> u32 {
    // FNV-1a.
    let mut h: u32 = 0x811c_9dc5;
    for b in stream.as_bytes() {
        h ^= u32::from(*b);
        h = h.wrapping_mul(0x0100_0193);
    }
    (h & 0x3FFF_FFFF) + (1 << 30)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `0x4000_0000 + (fnv1a("orders") & 0x3FFF_FFFF)`.
    const FNV_ORDERS: u32 = 0x725e_96ec;

    #[test]
    fn a_stream_keeps_its_replica_id_and_two_streams_differ() {
        assert_eq!(server_id_for("orders"), server_id_for("orders"));
        // FNV-1a of the name, pinned: a stream keeps its id across
        // versions.
        assert_eq!(server_id_for(""), 0x411c_9dc5);
        assert_eq!(server_id_for("orders"), FNV_ORDERS);
        assert_ne!(server_id_for("orders"), server_id_for("customers"));
        for s in ["", "a", "orders", "x".repeat(300).as_str()] {
            assert!(server_id_for(s) >= 1 << 30, "{s}");
        }
    }
}
