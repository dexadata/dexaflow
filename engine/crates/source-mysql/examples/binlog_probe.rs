//! Prints the events of a binlog dump: a tool for checking what the
//! reader sees. `binlog_probe mysql://root:pw@host:port [gtid set]`.
#![allow(clippy::print_stdout, clippy::unwrap_used, clippy::expect_used)]

use std::time::Duration;

use dexaflow_source_mysql::Config;
use dexaflow_source_mysql::log::GtidSet;
use dexaflow_source_mysql::log::binlog::{BinlogStream, DumpRequest};

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let mut args = std::env::args().skip(1);
    let config = Config::from_url(&args.next().expect("url")).expect("url");
    let from = GtidSet::parse(&args.next().unwrap_or_default()).expect("gtid set");
    let limit: usize = args.next().map_or(200, |n| n.parse().unwrap());
    let mut s = BinlogStream::open(
        &config,
        &DumpRequest {
            server_id: 4242,
            from,
            heartbeat: Duration::from_secs(2),
            report_host: "probe".into(),
        },
    )
    .await
    .expect("open");
    for _ in 0..limit {
        let e = s.next().await.expect("event");
        let data = e.read_data();
        println!(
            "{:?} {:?}",
            e.header().event_type(),
            data.map(|d| format!("{d:?}").chars().take(400).collect::<String>())
        );
    }
}
