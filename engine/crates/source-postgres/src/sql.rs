//! SQL text the source sends. Every identifier is quoted and every literal is
//! built from a typed value, so nothing from a stream definition reaches the
//! server as raw SQL. Casts are the one place a stream names a type: they
//! are parsed by a small grammar and re-emitted quoted.

use std::fmt::Write as _;

use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};

/// A relation, by schema and name.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TableRef {
    /// Schema.
    pub schema: String,
    /// Relation name.
    pub name: String,
}

impl TableRef {
    /// A relation in a schema.
    #[must_use]
    pub fn new(schema: impl Into<String>, name: impl Into<String>) -> Self {
        Self {
            schema: schema.into(),
            name: name.into(),
        }
    }

    /// The quoted SQL name, `"schema"."name"`.
    #[must_use]
    pub fn sql(&self) -> String {
        format!("{}.{}", quote_ident(&self.schema), quote_ident(&self.name))
    }
}

impl std::fmt::Display for TableRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.sql())
    }
}

/// Quotes an identifier: wraps it in double quotes and doubles the quotes
/// inside. Postgres identifiers cannot hold NUL, which the server refuses.
#[must_use]
pub fn quote_ident(ident: &str) -> String {
    let mut out = String::with_capacity(ident.len() + 2);
    out.push('"');
    for c in ident.chars() {
        if c == '"' {
            out.push('"');
        }
        out.push(c);
    }
    out.push('"');
    out
}

/// A cast a stream names for a column with no lossless Arrow type, such as
/// `numeric(38,9)`, `text` or `pg_catalog.float8[]`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cast {
    schema: Option<String>,
    name: String,
    modifiers: Vec<i32>,
    array: bool,
}

impl Cast {
    /// Parses a cast target. The grammar is `[schema.]name[(int[,int])][[]]`,
    /// with names made of lowercase letters, digits and underscores. Spaced
    /// spellings such as `double precision` are written by their internal
    /// names (`float8`, `timestamptz`).
    ///
    /// # Errors
    ///
    /// Fails on anything outside the grammar.
    pub fn parse(text: &str) -> Result<Self> {
        let bad = || {
            Error::InvalidRequest(format!(
                "cast {text:?} is not [schema.]type[(n[,m])][[]] with lowercase type names"
            ))
        };
        let mut rest = text.trim();
        let array = if let Some(r) = rest.strip_suffix("[]") {
            rest = r;
            true
        } else {
            false
        };
        let mut modifiers = Vec::new();
        if let Some(open) = rest.find('(') {
            let inner = rest[open..]
                .strip_prefix('(')
                .and_then(|r| r.strip_suffix(')'))
                .ok_or_else(bad)?;
            for m in inner.split(',') {
                modifiers.push(m.trim().parse::<i32>().map_err(|_| bad())?);
            }
            if modifiers.len() > 2 {
                return Err(bad());
            }
            rest = &rest[..open];
        }
        let (schema, name) = match rest.split_once('.') {
            Some((s, n)) => (Some(s), n),
            None => (None, rest),
        };
        let valid = |s: &str| {
            s.chars()
                .next()
                .is_some_and(|c| c.is_ascii_lowercase() || c == '_')
                && s.chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
        };
        if !valid(name) || schema.is_some_and(|s| !valid(s)) {
            return Err(bad());
        }
        Ok(Self {
            schema: schema.map(str::to_string),
            name: name.to_string(),
            modifiers,
            array,
        })
    }

    /// The quoted SQL type, `"schema"."name"(m)[]`.
    #[must_use]
    pub fn sql(&self) -> String {
        let mut out = String::new();
        if let Some(s) = &self.schema {
            out.push_str(&quote_ident(s));
            out.push('.');
        }
        out.push_str(&quote_ident(&self.name));
        if !self.modifiers.is_empty() {
            let mods: Vec<String> = self.modifiers.iter().map(i32::to_string).collect();
            let _ = write!(out, "({})", mods.join(","));
        }
        if self.array {
            out.push_str("[]");
        }
        out
    }
}

/// One output column of a read: a source column, optionally cast.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SelectColumn {
    /// Source column name, also the output name.
    pub name: String,
    /// Cast applied in the query.
    pub cast: Option<Cast>,
}

/// The select list of a read, each column named after its source column.
#[must_use]
pub fn select_list(columns: &[SelectColumn]) -> String {
    columns
        .iter()
        .map(|c| {
            let ident = quote_ident(&c.name);
            match &c.cast {
                Some(cast) => format!("CAST({ident} AS {}) AS {ident}", cast.sql()),
                None => ident,
            }
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// `SELECT <columns> FROM <table> [WHERE <predicates joined by AND>]`.
#[must_use]
pub fn select(table: &TableRef, columns: &[SelectColumn], predicates: &[String]) -> String {
    let list = if columns.is_empty() {
        String::new()
    } else {
        select_list(columns)
    };
    let mut sql = format!("SELECT {list} FROM {}", table.sql());
    if !predicates.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&predicates.join(" AND "));
    }
    sql
}

/// `SELECT * FROM <table>`, to describe every column.
#[must_use]
pub fn select_all(table: &TableRef) -> String {
    format!("SELECT * FROM {}", table.sql())
}

/// Wraps a query in a binary COPY to the client.
#[must_use]
pub fn copy_binary(query: &str) -> String {
    format!("COPY ({query}) TO STDOUT (FORMAT binary)")
}

/// A timestamp literal for microseconds since 1970-01-01, in the ISO form
/// Postgres parses whatever its `DateStyle`: `2026-12-26 04:00:00.000001`,
/// with ` BC` for years before 1.
#[must_use]
pub fn timestamp_literal(micros: i64) -> String {
    let days = micros.div_euclid(86_400_000_000);
    let in_day = micros.rem_euclid(86_400_000_000);
    let (y, m, d) = civil_from_days(days);
    let (secs, frac) = (in_day / 1_000_000, in_day % 1_000_000);
    let (hh, mm, ss) = (secs / 3600, secs / 60 % 60, secs % 60);
    let (year, era) = if y <= 0 { (1 - y, " BC") } else { (y, "") };
    format!("{year:04}-{m:02}-{d:02} {hh:02}:{mm:02}:{ss:02}.{frac:06}{era}")
}

/// Proleptic Gregorian date of a day count from 1970-01-01, with year 0
/// meaning 1 BC (H. Hinnant's `civil_from_days`).
fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (if m <= 2 { y + 1 } else { y }, m, d)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identifiers_are_quoted_and_inner_quotes_doubled() {
        assert_eq!(quote_ident("a"), r#""a""#);
        assert_eq!(quote_ident(r#"we"ird"#), r#""we""ird""#);
        assert_eq!(quote_ident("Mixed Case"), r#""Mixed Case""#);
        assert_eq!(TableRef::new("public", "t").sql(), r#""public"."t""#);
        assert_eq!(TableRef::new("s", "t").to_string(), r#""s"."t""#);
    }

    #[test]
    fn casts_parse_the_small_grammar_and_requote() {
        let cases = [
            ("text", r#""text""#),
            ("numeric(38,9)", r#""numeric"(38,9)"#),
            (" numeric( 10 , 2 ) ", r#""numeric"(10,2)"#),
            ("varchar(3)", r#""varchar"(3)"#),
            ("pg_catalog.int8[]", r#""pg_catalog"."int8"[]"#),
            ("timestamptz(0)", r#""timestamptz"(0)"#),
            ("_t1", r#""_t1""#),
        ];
        for (text, want) in cases {
            assert_eq!(Cast::parse(text).unwrap().sql(), want, "{text}");
        }
    }

    #[test]
    fn casts_outside_the_grammar_are_refused() {
        for text in [
            "",
            "Text",
            "double precision",
            "text; drop table t",
            "numeric(1,2,3)",
            "numeric(a)",
            "numeric(1",
            "numeric)1(",
            "1abc",
            "a.b.c",
            ".text",
            "text.",
            "\"text\"",
            "text[][]x",
            "numeric()",
        ] {
            assert!(Cast::parse(text).is_err(), "{text:?} was accepted");
        }
    }

    #[test]
    fn queries_quote_every_name() {
        let t = TableRef::new("s", "t");
        let cols = vec![
            SelectColumn {
                name: "a".into(),
                cast: None,
            },
            SelectColumn {
                name: "b\"".into(),
                cast: Some(Cast::parse("text").unwrap()),
            },
        ];
        assert_eq!(
            select(&t, &cols, &[]),
            r#"SELECT "a", CAST("b""" AS "text") AS "b""" FROM "s"."t""#
        );
        assert_eq!(
            select(&t, &cols[..1], &["x".into(), "y".into()]),
            r#"SELECT "a" FROM "s"."t" WHERE x AND y"#
        );
        assert_eq!(select(&t, &[], &[]), r#"SELECT  FROM "s"."t""#);
        assert_eq!(select_all(&t), r#"SELECT * FROM "s"."t""#);
        assert_eq!(
            copy_binary("SELECT 1"),
            "COPY (SELECT 1) TO STDOUT (FORMAT binary)"
        );
    }

    /// Days from 1970-01-01 of a proleptic Gregorian date, by counting
    /// whole years and months: a reference independent of the era
    /// arithmetic it checks.
    fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
        let leap = |y: i64| (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
        let year_days = |y: i64| if leap(y) { 366 } else { 365 };
        let month_days = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
        let mut days = 0i64;
        if y >= 1970 {
            for yy in 1970..y {
                days += year_days(yy);
            }
        } else {
            for yy in y..1970 {
                days -= year_days(yy);
            }
        }
        for mm in 1..m {
            days += month_days[usize::try_from(mm - 1).unwrap()];
            if mm == 2 && leap(y) {
                days += 1;
            }
        }
        days + d - 1
    }

    #[test]
    fn civil_dates_match_a_reference_across_four_centuries() {
        // Every day from 1599-01-01 to 2401-12-31 crosses each kind of
        // leap rule and both era boundaries around 1600 and 2000.
        let start = days_from_civil(1599, 1, 1);
        let end = days_from_civil(2401, 12, 31);
        let (mut y, mut m, mut d) = (1599, 1, 1);
        for z in start..=end {
            assert_eq!(civil_from_days(z), (y, m, d), "day {z}");
            let leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
            let len = match m {
                2 if leap => 29,
                2 => 28,
                4 | 6 | 9 | 11 => 30,
                _ => 31,
            };
            d += 1;
            if d > len {
                d = 1;
                m += 1;
                if m > 12 {
                    m = 1;
                    y += 1;
                }
            }
        }
        assert_eq!(days_from_civil(1970, 1, 1), 0);
        assert_eq!(days_from_civil(2000, 3, 1), 11_017);
        assert_eq!(civil_from_days(-719_468), (0, 3, 1));
    }

    #[test]
    fn timestamp_literals_cover_eras_and_fractions() {
        assert_eq!(timestamp_literal(0), "1970-01-01 00:00:00.000000");
        assert_eq!(timestamp_literal(-1), "1969-12-31 23:59:59.999999");
        assert_eq!(
            timestamp_literal(1_798_257_600_123_456),
            "2026-12-26 04:00:00.123456"
        );
        assert_eq!(
            timestamp_literal(951_782_400_000_000),
            "2000-02-29 00:00:00.000000"
        );
        // 0001-01-01 and the day before it, 0001-12-31 BC.
        assert_eq!(
            timestamp_literal(-62_135_596_800_000_000),
            "0001-01-01 00:00:00.000000"
        );
        assert_eq!(
            timestamp_literal(-62_135_596_800_000_001),
            "0001-12-31 23:59:59.999999 BC"
        );
        assert_eq!(
            timestamp_literal(4_102_444_799_000_000),
            "2099-12-31 23:59:59.000000"
        );
        assert_eq!(
            timestamp_literal(1_900_000_000_000_000 + 3_723_000_000),
            "2030-03-17 18:48:43.000000"
        );
    }
}
