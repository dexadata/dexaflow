//! The columns every change row of a log capture stream carries, the same
//! on every sink, so a merge is written once per sink family.
//!
//! A key change is two rows at the same position: a `delete` that carries
//! the old key, then an `insert` with the new row. A `delete` row carries
//! the key columns (every column when the source logs the whole old row).
//! `_seq` alone orders the changes of one table.

use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, TimeUnit};

use crate::Error;

/// The operation: one of [`Op::as_str`]. Text, not null.
pub const OP: &str = "_op";
/// The order of the change within its table: a 64 bit integer that grows
/// by one per row over the life of the table's changelog, across
/// publishes and attempts. Not null. A merge orders by it alone.
pub const SEQ: &str = "_seq";
/// The source's commit position of the transaction, as text the source
/// wrote; opaque and not sortable. Not null.
pub const POSITION: &str = "_position";
/// The source's transaction id as text; null for a snapshot row.
pub const XID: &str = "_xid";
/// The source's commit time, in microseconds, UTC; null for a snapshot row.
pub const COMMIT_TS: &str = "_commit_ts";
/// The names of the columns whose value the log did not carry because the
/// change did not touch them (a Postgres TOAST value); null when every
/// column is present. Such a column is null in the row, and a merge keeps
/// the value it has.
pub const UNCHANGED: &str = "_unchanged";

/// What a change row records.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Op {
    /// A row read by the initial load.
    Read,
    /// A row inserted.
    Insert,
    /// A row updated; the key did not change.
    Update,
    /// A row deleted.
    Delete,
}

impl Op {
    /// The text stored in [`OP`].
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Insert => "insert",
            Self::Update => "update",
            Self::Delete => "delete",
        }
    }
}

/// The schema of the changelog of a table with schema `source` and key
/// columns `key`: the source columns, then the change columns.
///
/// # Errors
///
/// [`Error::Invalid`] when a source column has the name of a change
/// column, or a key column is not in `source`.
pub fn changelog_schema(source: &Schema, key: &[&str]) -> Result<Schema, Error> {
    const RESERVED: [&str; 6] = [OP, SEQ, POSITION, XID, COMMIT_TS, UNCHANGED];
    if let Some(k) = key.iter().find(|k| source.field_with_name(k).is_err()) {
        return Err(Error::Invalid(format!(
            "key column {k} is not a column of the table"
        )));
    }
    let mut fields = Vec::with_capacity(source.fields().len() + RESERVED.len());
    for f in source.fields() {
        if RESERVED.contains(&f.name().as_str()) {
            return Err(Error::Invalid(format!(
                "source column {} has the name of a change column; rename it in the stream",
                f.name()
            )));
        }
        let nullable = f.is_nullable() || !key.contains(&f.name().as_str());
        fields.push(Arc::new(f.as_ref().clone().with_nullable(nullable)));
    }
    let micros = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    let names = DataType::List(Arc::new(Field::new("item", DataType::Utf8, false)));
    for (name, kind, nullable) in [
        (OP, DataType::Utf8, false),
        (SEQ, DataType::Int64, false),
        (POSITION, DataType::Utf8, false),
        (XID, DataType::Utf8, true),
        (COMMIT_TS, micros, true),
        (UNCHANGED, names, true),
    ] {
        fields.push(Arc::new(Field::new(name, kind, nullable)));
    }
    Ok(Schema::new(fields))
}

#[cfg(test)]
mod tests {
    use arrow_schema::{DataType, Field, Schema, TimeUnit};

    use super::{COMMIT_TS, OP, Op, POSITION, SEQ, UNCHANGED, XID, changelog_schema};
    use crate::Error;

    fn source() -> Schema {
        Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("note", DataType::Utf8, true),
        ])
    }

    #[test]
    fn a_changelog_has_the_source_columns_then_the_change_columns() -> Result<(), Error> {
        let got = changelog_schema(&source(), &["id"])?;
        let names: Vec<&str> = got.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(
            names,
            [
                "id", "name", "note", OP, SEQ, POSITION, XID, COMMIT_TS, UNCHANGED
            ]
        );
        let field = |n: &str| {
            got.field_with_name(n)
                .map(|f| (f.data_type().clone(), f.is_nullable()))
        };
        assert_eq!(field(OP).ok(), Some((DataType::Utf8, false)));
        assert_eq!(field(SEQ).ok(), Some((DataType::Int64, false)));
        assert_eq!(field(POSITION).ok(), Some((DataType::Utf8, false)));
        assert_eq!(field(XID).ok(), Some((DataType::Utf8, true)));
        assert_eq!(
            field(COMMIT_TS).ok(),
            Some((
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true
            ))
        );
        assert!(matches!(
            field(UNCHANGED).ok(),
            Some((DataType::List(_), true))
        ));
        Ok(())
    }

    /// A delete row carries only the key, so every other source column is
    /// nullable in a changelog whatever the source declares.
    #[test]
    fn only_key_columns_stay_not_null() -> Result<(), Error> {
        let got = changelog_schema(&source(), &["id"])?;
        let nullable = |n: &str| got.field_with_name(n).map(Field::is_nullable).ok();
        assert_eq!(nullable("id"), Some(false));
        assert_eq!(nullable("name"), Some(true));
        assert_eq!(nullable("note"), Some(true));
        // With no key every column is nullable.
        let keyless = changelog_schema(&source(), &[])?;
        assert_eq!(
            keyless.field_with_name("id").map(Field::is_nullable).ok(),
            Some(true)
        );
        Ok(())
    }

    #[test]
    fn a_source_column_named_like_a_change_column_is_refused() {
        let clash = Schema::new(vec![Field::new(SEQ, DataType::Int64, false)]);
        let got = changelog_schema(&clash, &[]);
        assert!(
            matches!(&got, Err(Error::Invalid(m)) if m.contains(SEQ)),
            "{got:?}"
        );
        let got = changelog_schema(&source(), &["missing"]);
        assert!(
            matches!(&got, Err(Error::Invalid(m)) if m.contains("missing")),
            "{got:?}"
        );
    }

    #[test]
    fn operations_have_fixed_names() {
        let names: Vec<&str> = [Op::Read, Op::Insert, Op::Update, Op::Delete]
            .iter()
            .map(|o| o.as_str())
            .collect();
        assert_eq!(names, ["read", "insert", "update", "delete"]);
    }
}
