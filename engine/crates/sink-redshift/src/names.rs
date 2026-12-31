//! Redshift names, checked once so every statement can quote them without
//! escaping, and the client tokens the Data API can be asked about again.

use dexaflow_engine_core::{CommitId, Error, NameFold};
use sha2::{Digest, Sha256};

/// The longest identifier Redshift takes, in bytes.
pub const MAX_IDENTIFIER_BYTES: usize = 127;

/// The most sort key columns the sink asks for.
pub const MAX_SORT_COLUMNS: usize = 8;

/// A table, by schema and table, in the database the Data API connects
/// to. Redshift folds identifiers to lower case (unless
/// `enable_case_sensitive_identifier` is on, which the sink does not
/// support), so each part is folded; every part is quoted in SQL.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RedshiftTable {
    schema: String,
    table: String,
}

/// One identifier, folded, refused when it would need escaping.
fn part(what: &str, raw: &str) -> Result<String, Error> {
    let value = NameFold::Lower.apply(raw);
    if value.is_empty()
        || value.len() > MAX_IDENTIFIER_BYTES
        || value.chars().any(|c| c == '"' || c.is_control())
    {
        return Err(Error::Invalid(format!(
            "Redshift {what} {raw:?} is not valid"
        )));
    }
    Ok(value)
}

impl RedshiftTable {
    /// A table from its schema and name.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] for an empty part, one over 127 bytes, or one with
    /// a double quote or a control character.
    pub fn new(schema: &str, table: &str) -> Result<Self, Error> {
        Ok(Self {
            schema: part("schema", schema)?,
            table: part("table", table)?,
        })
    }

    /// A table from `schema.table`.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the name does not have two valid parts.
    pub fn parse(name: &str) -> Result<Self, Error> {
        match name.split('.').collect::<Vec<_>>().as_slice() {
            [s, t] => Self::new(s, t),
            _ => Err(Error::Invalid(format!(
                "Redshift table {name:?} must be schema.table (the database is the connection's)"
            ))),
        }
    }

    /// The schema.
    #[must_use]
    pub fn schema(&self) -> &str {
        &self.schema
    }

    /// The table quoted for SQL.
    #[must_use]
    pub fn sql(&self) -> String {
        format!(r#""{}"."{}""#, self.schema, self.table)
    }
}

impl dexaflow_sink_warehouse::TableName for RedshiftTable {
    fn table(&self) -> &str {
        &self.table
    }

    fn key(&self) -> String {
        format!("{}.{}", self.schema, self.table)
    }

    fn sibling(&self, table: &str) -> Result<Self, Error> {
        Ok(Self {
            schema: self.schema.clone(),
            table: part("table", table)?,
        })
    }
}

/// A column as the target holds it: folded to lower case, and quoted.
///
/// # Errors
///
/// [`Error::Invalid`] for a name Redshift refuses or that would need
/// escaping.
pub fn quote_column(name: &str) -> Result<String, Error> {
    let folded = part("column", name).map_err(|_| {
        Error::Invalid(format!(
            "column name {name:?} cannot be loaded into Redshift"
        ))
    })?;
    Ok(format!("\"{folded}\""))
}

/// The client token of the `run`-th statement of `kind` of `commit_id` for
/// one commit task attempt: 32 hex digits derived from all of them (the
/// Data API takes at most 64 characters), so the same batch is asked about
/// again under the same token and a new run gets a new one.
#[must_use]
pub fn statement_id(
    kind: &str,
    commit_id: &CommitId,
    (task_try, epoch): (u32, u64),
    run: u32,
) -> String {
    use std::fmt::Write as _;
    let digest = Sha256::digest(format!(
        "dexaflow/{kind}/{commit_id}/{task_try}/{epoch}/{run}"
    ));
    digest[..16].iter().fold(String::new(), |mut out, b| {
        let _ = write!(out, "{b:02x}");
        out
    })
}

#[cfg(test)]
mod tests {
    use dexaflow_sink_warehouse::TableName;

    use super::*;

    #[test]
    fn names_fold_to_lower_case_and_are_quoted() {
        let t = RedshiftTable::parse("Raw.Orders").unwrap();
        assert_eq!(t.sql(), r#""raw"."orders""#);
        assert_eq!(t.key(), "raw.orders");
        assert_eq!(t.schema(), "raw");
        assert_eq!(
            t.sibling("_dexaflow_orders_head").unwrap().sql(),
            r#""raw"."_dexaflow_orders_head""#
        );
    }

    #[test]
    fn names_that_would_need_escaping_are_refused() {
        for bad in ["a", "a.b.c", r#"a.b"c"#, "a.", ".b", "a.b\u{1}"] {
            assert!(RedshiftTable::parse(bad).is_err(), "{bad}");
        }
        assert!(RedshiftTable::new("s", &"t".repeat(128)).is_err());
        assert!(RedshiftTable::new("s", &"t".repeat(127)).is_ok());
        // 127 bytes, not characters.
        assert!(RedshiftTable::new("s", &"ã".repeat(64)).is_err());
    }

    #[test]
    fn columns_fold_to_lower_case() {
        assert_eq!(quote_column("Order Id").unwrap(), r#""order id""#);
        assert!(quote_column(r#"a"b"#).is_err());
        assert!(quote_column("").is_err());
    }

    #[test]
    fn tokens_are_fixed_by_their_inputs() {
        let c = CommitId::parse(&"a".repeat(64)).unwrap();
        let id = statement_id("publish", &c, (1, 7), 0);
        assert_eq!(id.len(), 32);
        assert!(id.chars().all(|c| c.is_ascii_hexdigit()));
        assert_eq!(id, statement_id("publish", &c, (1, 7), 0));
        assert_ne!(id, statement_id("publish", &c, (1, 7), 1));
        assert_ne!(id, statement_id("load", &c, (1, 7), 0));
        assert_ne!(id, statement_id("publish", &c, (2, 7), 0));
        assert_ne!(id, statement_id("publish", &c, (1, 8), 0));
    }
}
