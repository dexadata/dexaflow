//! SQL text the source writes: quoted names and literals, the expression
//! that reads each column, and the select of one split.
//!
//! Names are quoted with brackets, a closing bracket doubled. String
//! literals are `N'...'` with a quote doubled. Values in the select of a
//! split are numbers and times the source formats itself, never text from
//! a user. Times are written with an explicit `CONVERT` style, so
//! `SET LANGUAGE` and `SET DATEFORMAT` never change how they parse.

use std::fmt::Write as _;

use dexaflow_source_contract::civil::civil_from_days;
use dexaflow_source_contract::{CursorValue, Window};
use serde::{Deserialize, Serialize};

use crate::types::{PlannedColumn, ReadAs, Render};

/// A table or view: its schema and its name.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct TableRef {
    /// Schema (`dbo` unless named).
    pub schema: String,
    /// Table or view name.
    pub name: String,
}

impl TableRef {
    /// A reference to `schema.name`.
    pub fn new(schema: impl Into<String>, name: impl Into<String>) -> Self {
        Self {
            schema: schema.into(),
            name: name.into(),
        }
    }

    /// The reference as SQL.
    #[must_use]
    pub fn quoted(&self) -> String {
        format!("{}.{}", ident(&self.schema), ident(&self.name))
    }

    /// The reference as a string literal, for `OBJECT_ID`.
    #[must_use]
    pub fn literal(&self) -> String {
        literal(&self.quoted())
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
    format!("[{}]", name.replace(']', "]]"))
}

/// A quoted Unicode string literal.
#[must_use]
pub fn literal(value: &str) -> String {
    format!("N'{}'", value.replace('\'', "''"))
}

/// The expression that reads one column, under its own name.
#[must_use]
pub fn column_expr(c: &PlannedColumn) -> String {
    let q = ident(&c.name);
    let value = match &c.read {
        ReadAs::Column => q.clone(),
        ReadAs::Convert { target } => format!("CONVERT({target}, {q})"),
        ReadAs::Text { render } => text_expr(&q, *render),
    };
    if value == q {
        q
    } else {
        format!("{value} AS {q}")
    }
}

/// The server's text of a value with no Arrow type. Every style is
/// explicit, so the text depends on the value only.
#[must_use]
pub fn text_expr(q: &str, render: Render) -> String {
    match render {
        Render::ToString => format!("{q}.ToString()"),
        Render::Convert => format!("CONVERT(nvarchar(max), {q})"),
        Render::Variant => format!(
            "CASE CONVERT(sysname, SQL_VARIANT_PROPERTY({q}, 'BaseType')) \
             WHEN 'datetimeoffset' THEN CONVERT(nvarchar(max), CONVERT(datetimeoffset(7), {q}), 121) \
             WHEN 'datetime2' THEN CONVERT(nvarchar(max), CONVERT(datetime2(7), {q}), 121) \
             WHEN 'datetime' THEN CONVERT(nvarchar(max), CONVERT(datetime2(7), {q}), 121) \
             WHEN 'smalldatetime' THEN CONVERT(nvarchar(max), CONVERT(datetime2(7), {q}), 121) \
             WHEN 'date' THEN CONVERT(nvarchar(max), CONVERT(date, {q}), 23) \
             WHEN 'time' THEN CONVERT(nvarchar(max), CONVERT(time(7), {q}), 121) \
             WHEN 'float' THEN CONVERT(nvarchar(max), CONVERT(float, {q}), 3) \
             WHEN 'real' THEN CONVERT(nvarchar(max), CONVERT(real, {q}), 3) \
             WHEN 'binary' THEN CONVERT(nvarchar(max), CONVERT(varbinary(max), {q}), 1) \
             WHEN 'varbinary' THEN CONVERT(nvarchar(max), CONVERT(varbinary(max), {q}), 1) \
             ELSE CONVERT(nvarchar(max), {q}) END"
        ),
    }
}

/// The column list of a select.
#[must_use]
pub fn select_list(columns: &[PlannedColumn]) -> String {
    columns
        .iter()
        .map(column_expr)
        .collect::<Vec<_>>()
        .join(", ")
}

/// The SQL type a cursor of a kind is compared in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CursorKind {
    /// An integer column.
    Integer,
    /// A `rowversion` column, compared as `binary(8)`.
    Rowversion,
    /// `datetime2`, `datetime`, `smalldatetime`: the time as written.
    DateTime,
    /// `datetimeoffset`: the instant.
    DateTimeOffset,
}

/// A cursor value as an expression comparable with its column in the
/// column's own type, at full precision.
#[must_use]
pub fn cursor_sql(kind: CursorKind, v: CursorValue) -> String {
    match (kind, v) {
        (CursorKind::Rowversion, CursorValue::Integer(i)) => {
            format!("CONVERT(binary(8), CONVERT(bigint, {i}))")
        }
        (_, CursorValue::Integer(i)) => i.to_string(),
        (_, CursorValue::Timestamp(us)) => {
            format!("CONVERT(datetime2(7), '{}', 121)", datetime_text(us))
        }
        (_, CursorValue::TimestampTz(us)) => format!(
            "CONVERT(datetimeoffset(7), '{} +00:00', 121)",
            datetime_text(us)
        ),
        (_, CursorValue::TimestampTicks(t)) => {
            format!("CONVERT(datetime2(7), '{}', 121)", ticks_text(t))
        }
        (_, CursorValue::TimestampTzTicks(t)) => format!(
            "CONVERT(datetimeoffset(7), '{} +00:00', 121)",
            ticks_text(t)
        ),
    }
}

/// `YYYY-MM-DD HH:MM:SS.fffffff` of 100 ns ticks since 1970 as written:
/// every digit of a scale 7 value.
#[must_use]
pub fn ticks_text(ticks: i64) -> String {
    let us = datetime_text(ticks.div_euclid(10));
    format!("{us}{}", ticks.rem_euclid(10))
}

/// `YYYY-MM-DD HH:MM:SS.ffffff` of microseconds since 1970 as written.
#[must_use]
pub fn datetime_text(us: i64) -> String {
    let days = us.div_euclid(86_400_000_000);
    let rest = us.rem_euclid(86_400_000_000);
    let (y, m, d) = civil_from_days(days);
    let (secs, frac) = (rest / 1_000_000, rest % 1_000_000);
    format!(
        "{y:04}-{m:02}-{d:02} {:02}:{:02}:{:02}.{frac:06}",
        secs / 3600,
        secs / 60 % 60,
        secs % 60
    )
}

/// A range of an integer key: `low` inclusive, `high` exclusive.
#[derive(Debug, Clone, Copy)]
pub struct KeyRange<'a> {
    /// Key column.
    pub column: &'a str,
    /// Lowest key, or open.
    pub low: Option<i64>,
    /// Key after the highest, or open.
    pub high: Option<i64>,
}

/// The predicate of a cursor window, in the column's own type.
#[must_use]
pub fn window_predicate(window: &Window, kind: CursorKind) -> String {
    let q = ident(&window.column);
    let mut p = format!("{q} <= {}", cursor_sql(kind, window.upper_inclusive));
    if let Some(low) = window.lower_exclusive {
        p = format!("{q} > {} AND {p}", cursor_sql(kind, low));
    }
    p
}

/// The select of one split: its key range and the cursor window, if any.
/// `ORDER BY` is left out: a split is read in whatever order the server
/// finds cheapest.
#[must_use]
pub fn split_select(
    table: &TableRef,
    columns: &[PlannedColumn],
    range: Option<&KeyRange<'_>>,
    window: Option<(&Window, CursorKind)>,
) -> String {
    let mut sql = format!("SELECT {} FROM {}", select_list(columns), table.quoted());
    let mut predicates = Vec::new();
    if let Some(r) = range {
        let k = ident(r.column);
        if let Some(low) = r.low {
            predicates.push(format!("{k} >= {low}"));
        }
        if let Some(high) = r.high {
            predicates.push(format!("{k} < {high}"));
        }
    }
    if let Some((w, kind)) = window {
        predicates.push(window_predicate(w, kind));
    }
    for (i, p) in predicates.iter().enumerate() {
        let _ = write!(sql, "{} {p}", if i == 0 { " WHERE" } else { " AND" });
    }
    sql
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Decoder;

    fn planned(name: &str, read: ReadAs) -> PlannedColumn {
        PlannedColumn {
            name: name.into(),
            source_type: "t".into(),
            nullable: true,
            read,
            cast: None,
            decoder: Decoder::Text,
            truncated: false,
        }
    }

    #[test]
    fn names_and_literals_are_quoted() {
        assert_eq!(ident("a]b"), "[a]]b]");
        assert_eq!(ident("x"), "[x]");
        assert_eq!(literal("it's"), "N'it''s'");
        let t = TableRef::new("dbo", "Order Lines");
        assert_eq!(t.quoted(), "[dbo].[Order Lines]");
        assert_eq!(t.literal(), "N'[dbo].[Order Lines]'");
        assert_eq!(t.to_string(), "[dbo].[Order Lines]");
    }

    #[test]
    fn columns_are_read_as_the_plan_says() {
        assert_eq!(column_expr(&planned("id", ReadAs::Column)), "[id]");
        assert_eq!(
            column_expr(&planned(
                "price",
                ReadAs::Convert {
                    target: "decimal(19,4)".into()
                }
            )),
            "CONVERT(decimal(19,4), [price]) AS [price]"
        );
        assert_eq!(
            column_expr(&planned(
                "shape",
                ReadAs::Text {
                    render: Render::ToString
                }
            )),
            "[shape].ToString() AS [shape]"
        );
        let v = column_expr(&planned(
            "v",
            ReadAs::Text {
                render: Render::Variant,
            },
        ));
        assert!(
            v.starts_with("CASE CONVERT(sysname, SQL_VARIANT_PROPERTY([v]"),
            "{v}"
        );
        assert!(v.contains("CONVERT(datetime2(7), [v]), 121)"), "{v}");
        assert!(v.contains("CONVERT(float, [v]), 3)"), "{v}");
        assert!(
            v.ends_with("ELSE CONVERT(nvarchar(max), [v]) END AS [v]"),
            "{v}"
        );
    }

    #[test]
    fn cursors_compare_in_the_column_type() {
        assert_eq!(
            cursor_sql(CursorKind::Integer, CursorValue::Integer(-3)),
            "-3"
        );
        assert_eq!(
            cursor_sql(CursorKind::Rowversion, CursorValue::Integer(2001)),
            "CONVERT(binary(8), CONVERT(bigint, 2001))"
        );
        assert_eq!(
            cursor_sql(CursorKind::DateTime, CursorValue::Timestamp(1_500_000)),
            "CONVERT(datetime2(7), '1970-01-01 00:00:01.500000', 121)"
        );
        assert_eq!(
            cursor_sql(CursorKind::DateTimeOffset, CursorValue::TimestampTz(-1)),
            "CONVERT(datetimeoffset(7), '1969-12-31 23:59:59.999999 +00:00', 121)"
        );
        assert_eq!(
            cursor_sql(
                CursorKind::DateTime,
                CursorValue::TimestampTicks(15_000_001)
            ),
            "CONVERT(datetime2(7), '1970-01-01 00:00:01.5000001', 121)"
        );
        assert_eq!(
            cursor_sql(
                CursorKind::DateTimeOffset,
                CursorValue::TimestampTzTicks(-1)
            ),
            "CONVERT(datetimeoffset(7), '1969-12-31 23:59:59.9999999 +00:00', 121)"
        );
        assert_eq!(
            ticks_text(-621_355_968_000_000_000),
            "0001-01-01 00:00:00.0000000"
        );
        assert_eq!(
            ticks_text(2_534_023_007_999_999_999),
            "9999-12-31 23:59:59.9999999"
        );
        // 0001-01-01 and 9999-12-31 23:59:59.999999, the ends of the range.
        assert_eq!(
            datetime_text(-62_135_596_800_000_000),
            "0001-01-01 00:00:00.000000"
        );
        assert_eq!(
            datetime_text(253_402_300_799_999_999),
            "9999-12-31 23:59:59.999999"
        );
    }

    #[test]
    fn a_split_select_joins_its_predicates() {
        let t = TableRef::new("dbo", "t");
        let cols = [planned("id", ReadAs::Column)];
        assert_eq!(
            split_select(&t, &cols, None, None),
            "SELECT [id] FROM [dbo].[t]"
        );
        let r = KeyRange {
            column: "id",
            low: Some(10),
            high: Some(20),
        };
        assert_eq!(
            split_select(&t, &cols, Some(&r), None),
            "SELECT [id] FROM [dbo].[t] WHERE [id] >= 10 AND [id] < 20"
        );
        let open = KeyRange {
            column: "id",
            low: None,
            high: Some(20),
        };
        let w = Window {
            column: "rv".into(),
            lower_exclusive: Some(CursorValue::Integer(5)),
            upper_inclusive: CursorValue::Integer(9),
        };
        assert_eq!(
            split_select(&t, &cols, Some(&open), Some((&w, CursorKind::Rowversion))),
            "SELECT [id] FROM [dbo].[t] WHERE [id] < 20 AND \
             [rv] > CONVERT(binary(8), CONVERT(bigint, 5)) AND \
             [rv] <= CONVERT(binary(8), CONVERT(bigint, 9))"
        );
        let first = Window {
            column: "n".into(),
            lower_exclusive: None,
            upper_inclusive: CursorValue::Integer(9),
        };
        assert_eq!(
            split_select(&t, &cols, None, Some((&first, CursorKind::Integer))),
            "SELECT [id] FROM [dbo].[t] WHERE [n] <= 9"
        );
    }
}
