//! The head of a log capture stream: what a sink stores, in the same
//! atomic step as the data, about how far the source's log was applied.
//!
//! It travels as the stream's [`Cursor`], so the publish precondition of
//! ADR 0127 item 6 (the stored cursor equals the one the reader started
//! from) is what makes a position advance exactly once.

#[cfg(test)]
mod tests {
    use std::cmp::Ordering;

    use super::{LogHead, PositionOrder, Snapshot, TableState};
    use crate::{Cursor, Error};

    /// Positions are decimal numbers in these tests.
    struct Numbers;

    impl PositionOrder for Numbers {
        fn compare(&self, a: &str, b: &str) -> Result<Ordering, Error> {
            let n = |s: &str| {
                s.parse::<u64>()
                    .map_err(|_| Error::Invalid(format!("position {s}")))
            };
            Ok(n(a)?.cmp(&n(b)?))
        }
    }

    fn head(epoch: u64, position: &str) -> LogHead {
        LogHead::first(epoch, position)
    }

    #[test]
    fn a_head_survives_the_cursor_it_travels_in() {
        let mut h = head(3, "100");
        h.complete_to_micros = Some(1_798_670_000_000_000);
        h.tables.insert(
            "public.t".to_owned(),
            TableState {
                schema_version: 2,
                snapshot: Snapshot::Running {
                    chunks_done: 4,
                    next_key: Some("[41]".to_owned()),
                },
            },
        );
        let cursor = h.encode().expect("encode");
        assert_eq!(LogHead::decode(&cursor).expect("decode"), h);
    }

    #[test]
    fn a_cursor_of_a_scheduled_stream_is_not_a_log_head() {
        for text in ["2026-12-30T00:00:00Z", "42", "{}", r#"{"log_head":2}"#] {
            let got = LogHead::decode(&Cursor(text.to_owned()));
            assert!(matches!(got, Err(Error::Invalid(_))), "{text}: {got:?}");
        }
    }

    #[test]
    fn a_transaction_at_or_below_the_head_is_already_applied() {
        let h = head(1, "100");
        assert!(h.covers("99", &Numbers).expect("order"));
        assert!(h.covers("100", &Numbers).expect("order"));
        assert!(!h.covers("101", &Numbers).expect("order"));
    }

    #[test]
    fn a_position_the_source_cannot_order_is_an_error_not_a_skip() {
        let got = head(1, "100").covers("0/16B3748", &Numbers);
        assert!(matches!(got, Err(Error::Invalid(_))), "{got:?}");
    }

    #[test]
    fn an_older_attempt_cannot_advance_the_head() {
        let got = head(5, "100").advance(4, "200", &Numbers);
        assert!(matches!(got, Err(Error::NotLive)), "{got:?}");
    }

    #[test]
    fn the_head_never_moves_backwards() {
        let got = head(5, "100").advance(5, "99", &Numbers);
        assert!(matches!(got, Err(Error::Invalid(_))), "{got:?}");
    }

    #[test]
    fn advancing_keeps_table_state_and_takes_the_newer_epoch() {
        let mut h = head(5, "100");
        h.tables.insert(
            "public.t".to_owned(),
            TableState {
                schema_version: 1,
                snapshot: Snapshot::Done,
            },
        );
        let next = h.advance(6, "250", &Numbers).expect("advance");
        assert_eq!(next.position, "250");
        assert_eq!(next.epoch, 6);
        assert_eq!(next.tables, h.tables);
        // Publishing snapshot progress or a watermark alone keeps the position.
        assert_eq!(
            next.advance(6, "250", &Numbers).expect("same").position,
            "250"
        );
    }
}
