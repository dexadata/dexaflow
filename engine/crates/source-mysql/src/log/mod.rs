//! Log capture from the MySQL binlog (#3188): positions, preflight and the
//! reader that turns row events into whole transactions.
//!
//! Experimental: no stream runs it yet; the capture driver of the log
//! capture streams ADR calls it.

pub mod binlog;
pub mod gtid;

pub use gtid::{Gtid, GtidSet, MySqlPositions, Sid};
