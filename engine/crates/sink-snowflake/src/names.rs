//! Snowflake names, checked once so every statement can quote them without
//! escaping, and the statement ids the SQL API can be asked about again.

use dexaflow_engine_core::{CommitId, Error};
use sha2::{Digest, Sha256};

/// The longest identifier Snowflake takes.
pub const MAX_IDENTIFIER: usize = 255;

/// A table, by database, schema and table.
///
/// A part written without quotes is folded to upper case, as Snowflake
/// stores it (`lake.raw.orders` is `LAKE.RAW.ORDERS`); a part in double
/// quotes keeps its case. Every part is quoted in SQL, so the name is
/// exactly the one Snowflake resolves.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SnowflakeTable {
    database: String,
    schema: String,
    table: String,
}

/// One identifier, folded unless quoted, refused when it would need
/// escaping.
fn part(what: &str, raw: &str) -> Result<String, Error> {
    let value = match raw.strip_prefix('"').and_then(|r| r.strip_suffix('"')) {
        Some(quoted) => quoted.to_owned(),
        None => raw.to_ascii_uppercase(),
    };
    if value.is_empty()
        || value.chars().count() > MAX_IDENTIFIER
        || value.chars().any(|c| c == '"' || c.is_control())
    {
        return Err(Error::Invalid(format!(
            "Snowflake {what} {raw:?} is not valid"
        )));
    }
    Ok(value)
}

impl SnowflakeTable {
    /// A table from its three parts, each folded unless in double quotes.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] for an empty part, one over 255 characters, or
    /// one with a double quote or a control character.
    pub fn new(database: &str, schema: &str, table: &str) -> Result<Self, Error> {
        Ok(Self {
            database: part("database", database)?,
            schema: part("schema", schema)?,
            table: part("table", table)?,
        })
    }

    /// A table from `database.schema.table`, a part with a dot written in
    /// double quotes.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the name does not have three valid parts.
    pub fn parse(name: &str) -> Result<Self, Error> {
        let mut parts = Vec::new();
        let mut cur = String::new();
        let mut quoted = false;
        for c in name.chars() {
            match c {
                '"' => {
                    quoted = !quoted;
                    cur.push(c);
                }
                '.' if !quoted => parts.push(std::mem::take(&mut cur)),
                _ => cur.push(c),
            }
        }
        parts.push(cur);
        match parts.as_slice() {
            [d, s, t] => Self::new(d, s, t),
            _ => Err(Error::Invalid(format!(
                "Snowflake table {name:?} must be database.schema.table"
            ))),
        }
    }

    /// The database.
    #[must_use]
    pub fn database(&self) -> &str {
        &self.database
    }

    /// The schema.
    #[must_use]
    pub fn schema(&self) -> &str {
        &self.schema
    }

    /// The table quoted for SQL.
    #[must_use]
    pub fn sql(&self) -> String {
        format!(r#""{}"."{}"."{}""#, self.database, self.schema, self.table)
    }

    /// A schema level object beside this table (a file format), quoted.
    #[must_use]
    pub(crate) fn object(&self, name: &str) -> String {
        format!(r#""{}"."{}"."{}""#, self.database, self.schema, name)
    }
}

impl dexaflow_sink_warehouse::TableName for SnowflakeTable {
    fn table(&self) -> &str {
        &self.table
    }

    fn key(&self) -> String {
        format!("{}.{}.{}", self.database, self.schema, self.table)
    }

    fn sibling(&self, table: &str) -> Result<Self, Error> {
        // The sink's own tables keep the target's case and add a lower
        // case prefix and suffix, so they are written quoted.
        let t = part("table", &format!("\"{table}\""))?;
        Ok(Self {
            database: self.database.clone(),
            schema: self.schema.clone(),
            table: t,
        })
    }
}

/// A column as the target holds it: folded to upper case (Spec 0002, a
/// stream's `order_id` is `ORDER_ID`), and quoted.
///
/// # Errors
///
/// [`Error::Invalid`] for a name Snowflake refuses or that would need
/// escaping.
pub fn quote_column(name: &str) -> Result<String, Error> {
    let folded = part("column", &fold_column(name)).map_err(|_| {
        Error::Invalid(format!(
            "column name {name:?} cannot be loaded into Snowflake"
        ))
    })?;
    Ok(format!("\"{folded}\""))
}

/// The name Snowflake stores a stream's column under: folded to upper
/// case, as [`quote_column`] writes it.
pub(crate) fn fold_column(name: &str) -> String {
    name.to_ascii_uppercase()
}

/// The statement id of the `run`-th statement of `kind` of `commit_id` for
/// one commit task attempt: a UUID (the SQL API's `requestId`) derived
/// from all of them, so the same statement is asked about again under the
/// same id and a new run gets a new one.
#[must_use]
pub fn statement_id(
    kind: &str,
    commit_id: &CommitId,
    (task_try, epoch): (u32, u64),
    run: u32,
) -> String {
    let digest = Sha256::digest(format!(
        "dexaflow/{kind}/{commit_id}/{task_try}/{epoch}/{run}"
    ));
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    // Version 8 (custom) and the RFC 9562 variant.
    bytes[6] = (bytes[6] & 0x0f) | 0x80;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let h = hex(&bytes, false);
    format!(
        "{}-{}-{}-{}-{}",
        &h[0..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..32]
    )
}

/// `bytes` as hex digits, upper or lower case.
pub(crate) fn hex(bytes: &[u8], upper: bool) -> String {
    use std::fmt::Write as _;
    bytes.iter().fold(String::new(), |mut out, b| {
        let _ = if upper {
            write!(out, "{b:02X}")
        } else {
            write!(out, "{b:02x}")
        };
        out
    })
}

#[cfg(test)]
mod tests {
    use dexaflow_sink_warehouse::TableName;

    use super::*;

    #[test]
    fn unquoted_parts_fold_and_quoted_parts_keep_their_case() {
        let t = SnowflakeTable::parse(r#"lake."Raw.Zone".orders"#).unwrap();
        assert_eq!(t.sql(), r#""LAKE"."Raw.Zone"."ORDERS""#);
        assert_eq!(t.key(), "LAKE.Raw.Zone.ORDERS");
        assert_eq!(
            t.sibling("_dexaflow_ORDERS_head").unwrap().sql(),
            r#""LAKE"."Raw.Zone"."_dexaflow_ORDERS_head""#
        );
        assert_eq!(
            t.object("_DEXAFLOW_PARQUET"),
            r#""LAKE"."Raw.Zone"."_DEXAFLOW_PARQUET""#
        );
    }

    #[test]
    fn names_that_would_need_escaping_are_refused() {
        for bad in ["a.b", "a.b.c.d", r#"a.b."c"d""#, "a..c", "a.b.\u{1}"] {
            assert!(SnowflakeTable::parse(bad).is_err(), "{bad}");
        }
        assert!(SnowflakeTable::new("d", "s", &"t".repeat(256)).is_err());
        assert!(SnowflakeTable::new("d", "s", &"t".repeat(255)).is_ok());
    }

    #[test]
    fn columns_fold_to_upper_case() {
        assert_eq!(quote_column("order id").unwrap(), r#""ORDER ID""#);
        assert_eq!(quote_column("ação").unwrap(), r#""AçãO""#);
        assert!(quote_column(r#"a"b"#).is_err());
        assert!(quote_column("").is_err());
    }

    #[test]
    fn statement_ids_are_uuids_fixed_by_their_inputs() {
        let c = CommitId::parse(&"a".repeat(64)).unwrap();
        let id = statement_id("publish", &c, (1, 7), 0);
        assert_eq!(id, statement_id("publish", &c, (1, 7), 0));
        assert_ne!(id, statement_id("publish", &c, (1, 7), 1));
        assert_ne!(id, statement_id("load", &c, (1, 7), 0));
        assert_ne!(id, statement_id("publish", &c, (2, 7), 0));
        assert_ne!(id, statement_id("publish", &c, (1, 8), 0));
        let parts: Vec<&str> = id.split('-').collect();
        assert_eq!(
            parts.iter().map(|p| p.len()).collect::<Vec<_>>(),
            [8, 4, 4, 4, 12]
        );
        assert!(parts[2].starts_with('8'));
        assert!(matches!(
            parts[3].chars().next(),
            Some('8' | '9' | 'a' | 'b')
        ));
    }
}
