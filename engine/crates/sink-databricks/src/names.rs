//! Unity Catalog names, checked once so every statement can quote them
//! without escaping.

use dexaflow_engine_core::{CommitId, Error, NameFold};

/// The longest name Unity Catalog takes for a catalog, schema or table.
pub const MAX_IDENTIFIER: usize = 255;

/// The most liquid clustering keys a Delta table takes.
pub const MAX_CLUSTER_COLUMNS: usize = 4;

/// A table, by catalog, schema and table. Unity Catalog stores these names
/// in lower case, so each part is folded to lower case; every part is
/// quoted with backticks in SQL.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DatabricksTable {
    catalog: String,
    schema: String,
    table: String,
}

/// One name, folded, refused when Unity Catalog would refuse it (a period,
/// a space, a slash, a control character) or it would need escaping (a
/// backtick).
fn part(what: &str, raw: &str) -> Result<String, Error> {
    let raw = raw
        .strip_prefix('`')
        .and_then(|r| r.strip_suffix('`'))
        .unwrap_or(raw);
    let value = NameFold::Lower.apply(raw);
    if value.is_empty()
        || value.chars().count() > MAX_IDENTIFIER
        || value
            .chars()
            .any(|c| matches!(c, '.' | ' ' | '/' | '`') || c.is_control())
    {
        return Err(Error::Invalid(format!(
            "Unity Catalog {what} {raw:?} is not valid"
        )));
    }
    Ok(value)
}

impl DatabricksTable {
    /// A table from its three parts.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] for an empty part, one over 255 characters, or
    /// one with a period, a space, a slash, a backtick or a control
    /// character.
    pub fn new(catalog: &str, schema: &str, table: &str) -> Result<Self, Error> {
        Ok(Self {
            catalog: part("catalog", catalog)?,
            schema: part("schema", schema)?,
            table: part("table", table)?,
        })
    }

    /// A table from `catalog.schema.table`.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the name does not have three valid parts.
    pub fn parse(name: &str) -> Result<Self, Error> {
        match name.split('.').collect::<Vec<_>>().as_slice() {
            [c, s, t] => Self::new(c, s, t),
            _ => Err(Error::Invalid(format!(
                "Databricks table {name:?} must be catalog.schema.table"
            ))),
        }
    }

    /// The catalog.
    #[must_use]
    pub fn catalog(&self) -> &str {
        &self.catalog
    }

    /// The schema.
    #[must_use]
    pub fn schema(&self) -> &str {
        &self.schema
    }

    /// The table quoted for SQL.
    #[must_use]
    pub fn sql(&self) -> String {
        format!("`{}`.`{}`.`{}`", self.catalog, self.schema, self.table)
    }
}

impl dexaflow_sink_warehouse::TableName for DatabricksTable {
    fn table(&self) -> &str {
        &self.table
    }

    fn key(&self) -> String {
        format!("{}.{}.{}", self.catalog, self.schema, self.table)
    }

    fn sibling(&self, table: &str) -> Result<Self, Error> {
        Ok(Self {
            catalog: self.catalog.clone(),
            schema: self.schema.clone(),
            table: part("table", table)?,
        })
    }
}

/// A column quoted for SQL. Delta keeps a column's case; without column
/// mapping it refuses ` ,;{}()=` and tabs and new lines in a name, and a
/// backtick would need escaping.
///
/// # Errors
///
/// [`Error::Invalid`] for an empty name or one Delta refuses.
pub fn quote_column(name: &str) -> Result<String, Error> {
    if name.is_empty()
        || name.chars().count() > MAX_IDENTIFIER
        || name
            .chars()
            .any(|c| " ,;{}()=`".contains(c) || c.is_control())
    {
        return Err(Error::Invalid(format!(
            "column name {name:?} cannot be loaded into a Delta table"
        )));
    }
    Ok(format!("`{name}`"))
}

/// The statement id of the `run`-th statement of `kind` of `commit_id` for
/// one commit task attempt. The Statement Execution API takes no id of the
/// client's, so this one only names the statement in a comment of its SQL,
/// for the query history; what makes a retry safe is that every statement
/// is idempotent by itself.
#[must_use]
pub fn statement_id(
    kind: &str,
    commit_id: &CommitId,
    (task_try, epoch): (u32, u64),
    run: u32,
) -> String {
    format!("dexaflow_{kind}_{commit_id}_{task_try}_{epoch}_{run}")
}

#[cfg(test)]
mod tests {
    use dexaflow_sink_warehouse::TableName;

    use super::*;

    #[test]
    fn names_fold_to_lower_case_and_are_quoted() {
        let t = DatabricksTable::parse("Main.`Raw`.Orders").unwrap();
        assert_eq!(t.sql(), "`main`.`raw`.`orders`");
        assert_eq!(t.key(), "main.raw.orders");
        assert_eq!((t.catalog(), t.schema()), ("main", "raw"));
        assert_eq!(
            t.sibling("_dexaflow_orders_head").unwrap().sql(),
            "`main`.`raw`.`_dexaflow_orders_head`"
        );
    }

    #[test]
    fn names_unity_catalog_refuses_are_refused() {
        for bad in [
            "a.b",
            "a.b.c.d",
            "a.b.c d",
            "a.b.c/d",
            "a.b.`c`d`",
            "a..c",
            "a.b.\u{1}",
        ] {
            assert!(DatabricksTable::parse(bad).is_err(), "{bad}");
        }
        assert!(DatabricksTable::new("c", "s", &"t".repeat(256)).is_err());
        assert!(DatabricksTable::new("c", "s", &"t".repeat(255)).is_ok());
    }

    #[test]
    fn columns_keep_their_case() {
        assert_eq!(quote_column("Order_Id").unwrap(), "`Order_Id`");
        assert_eq!(quote_column("ação").unwrap(), "`ação`");
        for bad in [
            "", "a b", "a,b", "a;b", "a{b", "a}b", "a(b", "a)b", "a=b", "a`b", "a\tb", "a\nb",
        ] {
            assert!(quote_column(bad).is_err(), "{bad:?}");
        }
        assert!(quote_column(&"c".repeat(256)).is_err());
        assert!(quote_column(&"c".repeat(255)).is_ok());
    }

    #[test]
    fn statement_ids_name_every_input() {
        let c = CommitId::parse(&"a".repeat(64)).unwrap();
        assert_eq!(
            statement_id("publish", &c, (2, 7), 1),
            format!("dexaflow_publish_{}_2_7_1", "a".repeat(64))
        );
    }
}
