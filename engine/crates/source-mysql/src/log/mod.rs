//! Log capture from the MySQL binlog (#3188): positions, preflight and the
//! reader that turns row events into committed transactions.
//!
//! Experimental: no stream runs it yet; the capture driver of the log
//! capture streams ADR calls it.
//!
//! # What the server needs
//!
//! [`preflight::check`] refuses a server that breaks any of these, naming
//! each setting:
//!
//! - `log_bin` on, `binlog_format=ROW`, `binlog_row_image=FULL` and
//!   `binlog_row_metadata=FULL` (the table maps carry the column names and
//!   keys, so no DDL is parsed), `binlog_row_value_options` empty (no
//!   partial JSON), `gtid_mode=ON` (positions survive a failover);
//! - MySQL, not MariaDB.
//!
//! Keep `binlog_expire_logs_seconds` longer than the longest pause of a
//! stream: a position whose binlogs are purged is a log gap, which needs a
//! new snapshot.
//!
//! The user needs `REPLICATION SLAVE` to read the binlog, and nothing on the
//! tables; the snapshot of a table is a scheduled read, which needs
//! `SELECT`. A reader sees every change of the server, so the stream
//! filters by table: give the grant to a user for capture only.
//!
//! # The replica id
//!
//! A binlog dump runs under a `server_id`, and the server ends an older
//! dump when a new one registers with the same id. Each stream takes its
//! id from its name ([`preflight::server_id_for`]: a hash with bit 30 set,
//! away from the small ids people give servers), so a new attempt of a
//! stream ends a frozen one, and two streams never end each other. The
//! preflight refuses an id that is the source's own or that a replica not
//! named `dexaflow-...` already uses; set another stream name to move off a
//! clash. The dump reports itself as `dexaflow-<stream>` in `SHOW REPLICAS`.

pub mod binlog;
mod ddl;
pub mod gtid;
mod json;
pub mod preflight;
pub mod reader;
pub mod table;

pub use gtid::{Gtid, GtidSet, MySqlPositions, Sid};
pub use reader::{MySqlLogReader, MySqlLogSource};
