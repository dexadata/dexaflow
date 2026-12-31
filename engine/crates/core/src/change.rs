//! The columns every change row of a log capture stream carries, the same
//! on every sink, so a merge is written once per sink family.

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
