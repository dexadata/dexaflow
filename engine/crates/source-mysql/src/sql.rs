//! SQL text the source writes: quoted names and literals, and the select of
//! one split.
//!
//! Names are quoted with backticks, a backtick doubled. String literals are
//! only written on the control connection, whose `sql_mode` the source sets
//! without `NO_BACKSLASH_ESCAPES`, so a backslash and a quote are escaped
//! with a backslash. Values in the select of a split are numbers and
//! timestamps the source formats itself, never text from a user.

use std::fmt::Write as _;

use serde::{Deserialize, Serialize};

use dexaflow_source_contract::{CursorValue, Window};

use crate::decode::civil_from_days;
use crate::types::PlannedColumn;

/// A table or view: its database and its name.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct TableRef {
    /// Database (`TABLE_SCHEMA`).
    pub database: String,
    /// Table or view name.
    pub name: String,
}

impl TableRef {
    /// A reference to `database.name`.
    pub fn new(database: impl Into<String>, name: impl Into<String>) -> Self {
        Self {
            database: database.into(),
            name: name.into(),
        }
    }

    /// The reference as SQL.
    #[must_use]
    pub fn quoted(&self) -> String {
        format!("{}.{}", ident(&self.database), ident(&self.name))
    }
}

impl std::fmt::Display for TableRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.quoted())
    }
}

/// A quoted identifier.
#[must_use]
pub fn ident(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

/// A quoted string literal, for a session without `NO_BACKSLASH_ESCAPES`.
#[must_use]
pub fn literal(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    out.push('\'');
    for c in value.chars() {
        match c {
            '\'' => out.push_str("\\'"),
            '\\' => out.push_str("\\\\"),
            '\0' => out.push_str("\\0"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\u{1a}' => out.push_str("\\Z"),
            c => out.push(c),
        }
    }
    out.push('\'');
    out
}

/// The column list of a select: each column, cast when the plan says so,
/// under its own name.
#[must_use]
pub fn select_list(columns: &[PlannedColumn]) -> String {
    let mut out = String::new();
    for (i, c) in columns.iter().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        match &c.cast {
            Some(target) => {
                let _ = write!(
                    out,
                    "CAST({} AS {target}) AS {}",
                    ident(&c.name),
                    ident(&c.name)
                );
            }
            None => out.push_str(&ident(&c.name)),
        }
    }
    out
}

/// A cursor value as a SQL expression comparable with its column. Instants
/// are written with `FROM_UNIXTIME`, which a UTC session compares with a
/// `timestamp` column exactly; times without a zone as literals.
#[must_use]
pub fn cursor_sql(v: CursorValue) -> String {
    match v {
        CursorValue::Integer(i) => i.to_string(),
        CursorValue::TimestampTz(us) => {
            let (s, frac) = (us.div_euclid(1_000_000), us.rem_euclid(1_000_000));
            format!("FROM_UNIXTIME({s}.{frac:06})")
        }
        CursorValue::Timestamp(us) => format!("'{}'", datetime_text(us)),
        // MySQL times stop at microseconds, so its plans never make ticks;
        // a stored tick bound is refused before it gets here.
        CursorValue::TimestampTzTicks(t) => cursor_sql(CursorValue::TimestampTz(t.div_euclid(10))),
        CursorValue::TimestampTicks(t) => cursor_sql(CursorValue::Timestamp(t.div_euclid(10))),
    }
}

/// `YYYY-MM-DD HH:MM:SS.ffffff` of microseconds since 1970 as written.
#[must_use]
pub fn datetime_text(us: i64) -> String {
    let days = us.div_euclid(86_400_000_000);
    let rest = us.rem_euclid(86_400_000_000);
    let (y, m, d) = civil_from_days(days);
    let secs = rest / 1_000_000;
    format!(
        "{y:04}-{m:02}-{d:02} {:02}:{:02}:{:02}.{:06}",
        secs / 3600,
        secs / 60 % 60,
        secs % 60,
        rest % 1_000_000
    )
}

/// Parses `YYYY-MM-DD[ HH:MM:SS[.f...]]` into microseconds since 1970 as
/// written.
#[must_use]
pub fn parse_datetime(text: &str) -> Option<i64> {
    let (date, time) = text.split_once(' ').unwrap_or((text, "00:00:00"));
    let mut ymd = date.splitn(3, '-').map(str::parse::<i64>);
    let (year, month, day) = (ymd.next()?.ok()?, ymd.next()?.ok()?, ymd.next()?.ok()?);
    let (hms, frac) = time.split_once('.').unwrap_or((time, ""));
    let mut parts = hms.splitn(3, ':').map(str::parse::<i64>);
    let (hour, minute, second) = (
        parts.next()?.ok()?,
        parts.next()?.ok()?,
        parts.next()?.ok()?,
    );
    if frac.len() > 6 || !frac.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let us = if frac.is_empty() {
        0
    } else {
        format!("{frac:0<6}").parse::<i64>().ok()?
    };
    if !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || hour > 23
        || minute > 59
        || second > 59
    {
        return None;
    }
    Some(
        crate::decode::days_from_civil(year, month, day) * 86_400_000_000
            + ((hour * 60 + minute) * 60 + second) * 1_000_000
            + us,
    )
}

/// Parses a decimal number of seconds, as `UNIX_TIMESTAMP` prints it, into
/// microseconds.
#[must_use]
pub fn parse_epoch_micros(text: &str) -> Option<i64> {
    let (int, frac) = text.split_once('.').unwrap_or((text, ""));
    if frac.len() > 6 || !frac.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let neg = int.starts_with('-');
    let secs: i64 = int.parse().ok()?;
    let us = if frac.is_empty() {
        0
    } else {
        format!("{frac:0<6}").parse::<i64>().ok()?
    };
    let micros = secs.checked_mul(1_000_000)?;
    Some(if neg { micros - us } else { micros + us })
}

/// A half open integer key range: `low` inclusive, `high` exclusive, `None`
/// open.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyRange<'a> {
    /// Key column.
    pub column: &'a str,
    /// Lowest key, or open.
    pub low: Option<i64>,
    /// Key after the highest, or open.
    pub high: Option<i64>,
}

/// The select of one split: the planned columns of the table, inside the
/// key range and the window when there are.
#[must_use]
pub fn split_select(
    table: &TableRef,
    columns: &[PlannedColumn],
    range: Option<&KeyRange<'_>>,
    window: Option<&Window>,
) -> String {
    let mut sql = format!("SELECT {} FROM {}", select_list(columns), table.quoted());
    let mut conds = Vec::new();
    if let Some(r) = range {
        if let Some(low) = r.low {
            conds.push(format!("{} >= {low}", ident(r.column)));
        }
        if let Some(high) = r.high {
            conds.push(format!("{} < {high}", ident(r.column)));
        }
    }
    if let Some(w) = window {
        if let Some(low) = w.lower_exclusive {
            conds.push(format!("{} > {}", ident(&w.column), cursor_sql(low)));
        }
        conds.push(format!(
            "{} <= {}",
            ident(&w.column),
            cursor_sql(w.upper_inclusive)
        ));
    }
    if !conds.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&conds.join(" AND "));
    }
    sql
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Decoder;

    #[test]
    fn names_and_literals_are_quoted() {
        assert_eq!(ident("a`b"), "`a``b`");
        assert_eq!(TableRef::new("d b", "t`").quoted(), "`d b`.`t```");
        assert_eq!(TableRef::new("d", "t").to_string(), "`d`.`t`");
        assert_eq!(
            literal("it's a \\ \0\n\r\u{1a}é"),
            "'it\\'s a \\\\ \\0\\n\\r\\Zé'"
        );
    }

    fn col(name: &str, cast: Option<&str>) -> PlannedColumn {
        PlannedColumn {
            name: name.into(),
            source_type: "int".into(),
            cast: cast.map(Into::into),
            decoder: Decoder::Int32,
        }
    }

    #[test]
    fn selects_carry_casts_ranges_and_windows() {
        let t = TableRef::new("d", "t");
        let cols = [col("a", None), col("g", Some("BINARY"))];
        assert_eq!(
            split_select(&t, &cols, None, None),
            "SELECT `a`, CAST(`g` AS BINARY) AS `g` FROM `d`.`t`"
        );
        let r = KeyRange {
            column: "id",
            low: Some(10),
            high: Some(20),
        };
        let w = Window {
            column: "u".into(),
            lower_exclusive: Some(CursorValue::Integer(5)),
            upper_inclusive: CursorValue::Integer(9),
        };
        assert_eq!(
            split_select(&t, &cols[..1], Some(&r), Some(&w)),
            "SELECT `a` FROM `d`.`t` WHERE `id` >= 10 AND `id` < 20 AND `u` > 5 AND `u` <= 9"
        );
        let open = KeyRange {
            column: "id",
            low: None,
            high: None,
        };
        let w = Window {
            column: "u".into(),
            lower_exclusive: None,
            upper_inclusive: CursorValue::Integer(9),
        };
        assert_eq!(
            split_select(&t, &cols[..1], Some(&open), Some(&w)),
            "SELECT `a` FROM `d`.`t` WHERE `u` <= 9"
        );
        assert_eq!(
            split_select(&t, &cols[..1], Some(&open), None),
            "SELECT `a` FROM `d`.`t`"
        );
    }

    #[test]
    fn cursor_values_become_comparable_sql() {
        assert_eq!(cursor_sql(CursorValue::Integer(-3)), "-3");
        assert_eq!(
            cursor_sql(CursorValue::TimestampTz(1_700_000_000_000_001)),
            "FROM_UNIXTIME(1700000000.000001)"
        );
        assert_eq!(
            cursor_sql(CursorValue::TimestampTz(5)),
            "FROM_UNIXTIME(0.000005)"
        );
        assert_eq!(
            cursor_sql(CursorValue::Timestamp(86_400_000_000 + 3_723_000_042)),
            "'1970-01-02 01:02:03.000042'"
        );
        assert_eq!(datetime_text(-1), "1969-12-31 23:59:59.999999");
    }

    #[test]
    fn datetimes_and_epochs_parse() {
        assert_eq!(
            parse_datetime("1970-01-02 01:02:03.000042"),
            Some(86_400_000_000 + 3_723_000_042)
        );
        assert_eq!(parse_datetime("1970-01-01 00:00:00.5"), Some(500_000));
        assert_eq!(parse_datetime("1970-01-02"), Some(86_400_000_000));
        assert_eq!(parse_datetime("1969-12-31 23:59:59.999999"), Some(-1));
        for bad in [
            "x",
            "2020-13-01",
            "2020-01-32",
            "2020-00-01",
            "2020-01-00",
            "2020-01-01 24:00:00",
            "2020-01-01 00:60:00",
            "2020-01-01 00:00:60",
            "2020-01-01 00:00:00.1234567",
            "2020-01-01 00:00:00.12a",
            "2020-01",
            "2020-01-01 00:00",
        ] {
            assert_eq!(parse_datetime(bad), None, "{bad}");
        }
        for us in [0, 1, -1, 86_399_999_999, 253_402_300_799_999_999] {
            assert_eq!(parse_datetime(&datetime_text(us)), Some(us), "{us}");
        }
        assert_eq!(
            parse_epoch_micros("1700000000.123456"),
            Some(1_700_000_000_123_456)
        );
        assert_eq!(parse_epoch_micros("12"), Some(12_000_000));
        assert_eq!(parse_epoch_micros("1.5"), Some(1_500_000));
        assert_eq!(parse_epoch_micros("-1.5"), Some(-1_500_000));
        for bad in ["", "a", "1.1234567", "1.x", "99999999999999999999"] {
            assert_eq!(parse_epoch_micros(bad), None, "{bad}");
        }
    }
}
