//! The CPU the source spends serving a read (ADR 0128 item 5).
//!
//! Postgres has no view of a backend's CPU, but with `log_statement_stats`
//! on it measures each statement with `getrusage` and, when the session's
//! `client_min_messages` is `log`, sends the result to the client as a
//! notice. The source turns that on for its own connections when the role
//! may set it (superusers, or a role granted `SET` on the parameter since
//! Postgres 15) and sums the notices. Otherwise the connection is counted as
//! unmeasured and nothing else changes. The server also writes each of these
//! notices to its log, one entry per statement; a stream reads with few
//! statements, so that is a few lines per split.

use crate::contract::SourceCost;

/// Messages of the notices `log_statement_stats` sends, and whether the
/// notice closes a statement. A simple query sends one notice; the extended
/// protocol, which the driver uses for prepared statements and for COPY,
/// sends one per message, and its execute message carries the cost of the
/// read itself.
const TITLES: [(&str, bool); 4] = [
    ("QUERY STATISTICS", true),
    ("EXECUTE MESSAGE STATISTICS", true),
    ("PARSE MESSAGE STATISTICS", false),
    ("BIND MESSAGE STATISTICS", false),
];

/// Reads the CPU times of one statistics notice, `None` for any other
/// notice. The detail's line of interest reads
/// `!\t0.006373 s user, 0.000000 s system, 0.006374 s elapsed`.
#[must_use]
pub(crate) fn parse_notice(message: &str, detail: Option<&str>) -> Option<SourceCost> {
    let (_, closes_statement) = TITLES.iter().find(|(title, _)| *title == message)?;
    let line = detail?
        .lines()
        .map(|l| l.trim_start_matches('!').trim())
        .find(|l| l.contains(" s user, "))?;
    let mut parts = line.split(',').map(str::trim);
    let user = parts.next()?.strip_suffix(" s user")?.parse::<f64>().ok()?;
    let system = parts
        .next()?
        .strip_suffix(" s system")?
        .parse::<f64>()
        .ok()?;
    Some(SourceCost {
        user_seconds: user,
        system_seconds: system,
        statements: u64::from(*closes_statement),
        unmeasured_connections: 0,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const DETAIL: &str = "! system usage stats:\n\
        !\t0.006373 s user, 0.000125 s system, 0.006374 s elapsed\n\
        !\t[0.007863 s user, 0.000000 s system total]\n\
        !\t15104 kB max resident size";

    #[test]
    fn reads_user_and_system_seconds_of_the_statement() {
        let c = parse_notice("QUERY STATISTICS", Some(DETAIL)).unwrap();
        assert!((c.user_seconds - 0.006_373).abs() < 1e-12);
        assert!((c.system_seconds - 0.000_125).abs() < 1e-12);
        assert_eq!(c.statements, 1);
        assert_eq!(c.unmeasured_connections, 0);
        let c = parse_notice("EXECUTE MESSAGE STATISTICS", Some(DETAIL)).unwrap();
        assert_eq!(c.statements, 1);
        assert!((c.user_seconds - 0.006_373).abs() < 1e-12);
        for title in ["PARSE MESSAGE STATISTICS", "BIND MESSAGE STATISTICS"] {
            let c = parse_notice(title, Some(DETAIL)).unwrap();
            assert_eq!(c.statements, 0, "{title}");
            assert!((c.system_seconds - 0.000_125).abs() < 1e-12, "{title}");
        }
    }

    #[test]
    fn ignores_other_notices_and_malformed_details() {
        assert_eq!(parse_notice("relation exists", Some(DETAIL)), None);
        assert_eq!(parse_notice("QUERY STATISTICS", None), None);
        assert_eq!(parse_notice("QUERY STATISTICS", Some("! nothing")), None);
        assert_eq!(
            parse_notice(
                "QUERY STATISTICS",
                Some("!\tx s user, 0.1 s system, 1 s elapsed")
            ),
            None
        );
        assert_eq!(
            parse_notice(
                "QUERY STATISTICS",
                Some("!\t0.1 s user, y s system, 1 s elapsed")
            ),
            None
        );
        assert_eq!(
            parse_notice("QUERY STATISTICS", Some("!\t0.1 s users, 0.1 s system")),
            None
        );
    }
}
