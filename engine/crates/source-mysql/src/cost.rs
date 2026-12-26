//! The server CPU a connection spent, from the Performance Schema (ADR 0128
//! item 5).
//!
//! MySQL counts statement CPU per thread in
//! `events_statements_summary_by_thread_by_event_name.SUM_CPU_TIME` when the
//! `events_statements_cpu` consumer is on (it is off by default). A meter
//! reads the thread's total when the connection starts and again when it
//! ends; the difference, measurement statements included, is the
//! connection's cost. A connection whose user may not read the Performance
//! Schema, or a server with the consumer off, counts as unmeasured; any
//! other error fails, it does not hide a fault.

use dexaflow_engine_core::SourceCost;
use serde::{Deserialize, Serialize};

use crate::error::Result;
use crate::wire::Conn;

/// Whether reads measure the server's CPU.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CostMode {
    /// Measure where the server allows it.
    #[default]
    Measure,
    /// Do not query the Performance Schema.
    Off,
}

const THREAD_CPU: &str = "SELECT \
    (SELECT ENABLED FROM performance_schema.setup_consumers WHERE NAME = 'events_statements_cpu'), \
    (SELECT SUM(SUM_CPU_TIME) FROM performance_schema.events_statements_summary_by_thread_by_event_name \
     WHERE THREAD_ID = PS_CURRENT_THREAD_ID())";

/// Picoseconds per second.
const PICOS: f64 = 1e12;

/// The CPU baseline of one connection.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Meter {
    /// Measuring from this many picoseconds.
    From(u64),
    /// The connection cannot be measured.
    Unmeasured,
    /// Measurement is off.
    Off,
}

impl Meter {
    /// Reads the baseline.
    pub(crate) async fn start(c: &mut Conn, mode: CostMode) -> Result<Self> {
        if mode == CostMode::Off {
            return Ok(Self::Off);
        }
        Ok(match read(c).await? {
            Some(v) => Self::From(v),
            None => Self::Unmeasured,
        })
    }

    /// Reads the total again and returns the difference.
    pub(crate) async fn finish(&mut self, c: &mut Conn) -> Result<SourceCost> {
        let cost = match *self {
            Self::Off => SourceCost::default(),
            Self::Unmeasured => unmeasured(),
            Self::From(start) => match read(c).await? {
                Some(end) => SourceCost {
                    // The Performance Schema does not split user and
                    // system time: all of it is counted as user time.
                    user_seconds: picos_to_seconds(end.saturating_sub(start)),
                    statements: 1,
                    ..SourceCost::default()
                },
                None => unmeasured(),
            },
        };
        *self = Self::Off;
        Ok(cost)
    }
}

fn unmeasured() -> SourceCost {
    SourceCost {
        unmeasured_connections: 1,
        ..SourceCost::default()
    }
}

#[allow(clippy::cast_precision_loss)]
fn picos_to_seconds(p: u64) -> f64 {
    p as f64 / PICOS
}

/// The thread's CPU picoseconds, or `None` when the server does not count
/// them or the user may not read them.
async fn read(c: &mut Conn) -> Result<Option<u64>> {
    match c.query(THREAD_CPU).await {
        Ok(rows) => {
            let row = rows.first();
            let enabled = row.and_then(|r| r[0].as_deref()) == Some("YES");
            let total = row
                .and_then(|r| r[1].as_deref())
                .and_then(|v| v.parse::<u64>().ok());
            Ok(if enabled {
                Some(total.unwrap_or(0))
            } else {
                None
            })
        }
        Err(e) if e.is_privilege() => Ok(None),
        Err(e) => Err(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_failure_other_than_a_privilege_is_an_error() {
        // A real server, as in the conformance kit; skipped without one.
        let Ok(url) = std::env::var("DEXAFLOW_ENGINE_TEST_MYSQL") else {
            return;
        };
        let mut config = crate::wire::Config::from_url(&url).unwrap();
        config.read_timeout = std::time::Duration::from_secs(20);
        let mut c = Conn::connect(&config).await.unwrap();
        // The server ends the connection: the next read fails with I/O.
        let _ = c.exec("KILL CONNECTION_ID()").await;
        assert!(read(&mut c).await.is_err());
    }

    #[test]
    fn picoseconds_become_seconds() {
        assert!((picos_to_seconds(1_500_000_000_000) - 1.5).abs() < 1e-9);
        assert_eq!(unmeasured().unmeasured_connections, 1);
        assert_eq!(CostMode::default(), CostMode::Measure);
    }
}
