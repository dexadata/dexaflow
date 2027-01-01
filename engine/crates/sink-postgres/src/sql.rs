//! The SQL the sink runs. Every name in it is quoted by
//! [`dexaflow_source_postgres::sql::quote_ident`]; every value from the
//! stream (commit id, cursor, generation) is a statement parameter.

use std::fmt::Write as _;

use arrow_schema::Schema;
use dexaflow_engine_core::Error;
use dexaflow_source_postgres::TableRef;
use dexaflow_source_postgres::sql::quote_ident;

use crate::names::Tables;

/// The head, the log and the marker tables, created when missing. The head
/// holds exactly one row: its key column admits only `true`.
pub(crate) fn prepare_tables(t: &Tables) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {head} (one boolean PRIMARY KEY DEFAULT true CHECK (one), \
         commit_id text, cursor text, identity text, published_at timestamptz);\n\
         INSERT INTO {head} (one) VALUES (true) ON CONFLICT (one) DO NOTHING;\n\
         CREATE TABLE IF NOT EXISTS {log} (commit_id text PRIMARY KEY, stream text NOT NULL, \
         generation text NOT NULL, cursor text, row_count bigint NOT NULL, \
         published_at timestamptz NOT NULL);\n\
         CREATE TABLE IF NOT EXISTS {marker} (location text PRIMARY KEY, generation text NOT NULL, \
         stage text NOT NULL, marker text, written_at timestamptz NOT NULL DEFAULT now());",
        head = t.head.sql(),
        log = t.log.sql(),
        marker = t.marker.sql(),
    )
}

/// The column list of `schema` with the sink's types, for a `CREATE TABLE`.
///
/// # Errors
///
/// [`Error::SchemaMismatch`] for a column the type table refuses.
pub(crate) fn column_defs(schema: &Schema) -> Result<String, Error> {
    crate::types::check_writable(schema)?;
    let mut s = String::new();
    for (i, f) in schema.fields().iter().enumerate() {
        crate::names::check_ident(f.name())?;
        if i > 0 {
            s.push_str(", ");
        }
        let kind = crate::types::column_type(f.data_type()).map_err(Error::SchemaMismatch)?;
        let _ = write!(s, "{} {kind}", quote_ident(f.name()));
        if !f.is_nullable() {
            s.push_str(" NOT NULL");
        }
    }
    Ok(s)
}

/// A fresh unlogged stage table: an attempt that runs again under the same
/// name starts empty.
pub(crate) fn create_stage(stage: &TableRef, defs: &str) -> String {
    format!(
        "DROP TABLE IF EXISTS {s};\nCREATE UNLOGGED TABLE {s} ({defs});",
        s = stage.sql()
    )
}

pub(crate) fn copy_into(stage: &TableRef) -> String {
    format!("COPY {} FROM STDIN (FORMAT binary)", stage.sql())
}

/// The target, created like the first stage (columns, types and not null,
/// never the stage's unlogged storage).
pub(crate) fn create_target(t: &Tables, stage: &TableRef) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {} (LIKE {} INCLUDING DEFAULTS)",
        t.target.sql(),
        stage.sql()
    )
}

/// The unique index a merge target gets on its key.
pub(crate) fn create_key_index(t: &Tables, key: &[String]) -> String {
    format!(
        "CREATE UNIQUE INDEX IF NOT EXISTS {} ON {} ({})",
        quote_ident(&t.key_index()),
        t.target.sql(),
        list(key)
    )
}

/// Whether the target has a unique index on exactly the key columns, in
/// any order, with no predicate or expression. Parameters: schema, table,
/// the key's column names as a text array.
pub(crate) const HAS_KEY_INDEX: &str = "SELECT EXISTS (SELECT 1 FROM pg_index i \
     JOIN pg_class c ON c.oid = i.indrelid JOIN pg_namespace n ON n.oid = c.relnamespace \
     WHERE n.nspname = $1 AND c.relname = $2 AND i.indisunique AND i.indisvalid \
     AND i.indpred IS NULL AND i.indexprs IS NULL \
     AND (SELECT array_agg(a.attname::text ORDER BY a.attname) FROM pg_attribute a \
          WHERE a.attrelid = c.oid AND a.attnum = ANY(i.indkey)) \
         = (SELECT array_agg(k ORDER BY k) FROM unnest($3::text[]) k) \
     AND cardinality(i.indkey) = cardinality($3::text[]))";

/// The columns of a table, in order. Parameters: schema, table.
pub(crate) const COLUMNS: &str = "SELECT a.attname::text FROM pg_attribute a \
     JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace \
     WHERE n.nspname = $1 AND c.relname = $2 AND a.attnum > 0 AND NOT a.attisdropped \
     ORDER BY a.attnum";

/// The columns of a table with their types as `format_type` spells them,
/// in order. Parameters: schema, table.
pub(crate) const TYPED_COLUMNS: &str = "SELECT a.attname::text, format_type(a.atttypid, a.atttypmod) \
     FROM pg_attribute a \
     JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace \
     WHERE n.nspname = $1 AND c.relname = $2 AND a.attnum > 0 AND NOT a.attisdropped \
     ORDER BY a.attnum";

/// Whether a table exists. Parameters: schema, table.
pub(crate) const EXISTS: &str = "SELECT EXISTS (SELECT 1 FROM pg_class c \
     JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND c.relname = $2)";

/// Quoted, comma separated names.
pub(crate) fn list(names: &[String]) -> String {
    names
        .iter()
        .map(|n| quote_ident(n))
        .collect::<Vec<_>>()
        .join(", ")
}

/// `SELECT cols FROM s1 UNION ALL SELECT cols FROM s2 ...`.
pub(crate) fn staged(stages: &[TableRef], cols: &str) -> String {
    stages
        .iter()
        .map(|s| format!("SELECT {cols} FROM {}", s.sql()))
        .collect::<Vec<_>>()
        .join(" UNION ALL ")
}

/// The publish of the rows, inside the transaction, after the head is
/// locked and checked. `None` for a generation without rows and nothing to
/// replace.
pub(crate) fn publish_rows(
    t: &Tables,
    stages: &[TableRef],
    columns: &[String],
    replace: bool,
    key: Option<&[String]>,
) -> Vec<String> {
    let mut out = Vec::new();
    if replace {
        // DELETE, not TRUNCATE: TRUNCATE takes an exclusive lock that
        // blocks readers and is not MVCC safe for them.
        out.push(format!("DELETE FROM {}", t.target.sql()));
    }
    if stages.is_empty() {
        return out;
    }
    let cols = list(columns);
    let rows = staged(stages, &cols);
    let mut insert = format!("INSERT INTO {} ({cols}) {rows}", t.target.sql());
    if let Some(key) = key {
        let sets: Vec<String> = columns
            .iter()
            .filter(|c| !key.contains(c))
            .map(|c| format!("{q} = EXCLUDED.{q}", q = quote_ident(c)))
            .collect();
        let _ = write!(insert, " ON CONFLICT ({}) DO ", list(key));
        if sets.is_empty() {
            insert.push_str("NOTHING");
        } else {
            let _ = write!(insert, "UPDATE SET {}", sets.join(", "));
        }
    }
    out.push(insert);
    out
}

/// A key the staged rows hold twice, as text, or no row. A batch merge
/// refuses it before it changes the target (ADR 0127 amendment of
/// 2026-12-31, item 4).
pub(crate) fn duplicate_key(stages: &[TableRef], key: &[String]) -> String {
    let k = list(key);
    format!(
        "SELECT row({k})::text FROM ({}) s GROUP BY {k} HAVING count(*) > 1 LIMIT 1",
        staged(stages, &k)
    )
}

/// A staged row with a null in its key, as text, or no row.
pub(crate) fn null_key(stages: &[TableRef], key: &[String]) -> String {
    let k = list(key);
    let nulls = key
        .iter()
        .map(|c| format!("{} IS NULL", quote_ident(c)))
        .collect::<Vec<_>>()
        .join(" OR ");
    format!(
        "SELECT row({k})::text FROM ({}) s WHERE {nulls} LIMIT 1",
        staged(stages, &k)
    )
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, reason = "tests")]

    use arrow_schema::{DataType, Field};

    use super::*;

    fn tables() -> Tables {
        Tables::of(TableRef::new("lake", "orders")).unwrap()
    }

    fn stage(n: &str) -> TableRef {
        TableRef::new("lake", n)
    }

    fn cols(c: &[&str]) -> Vec<String> {
        c.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn a_replace_deletes_then_inserts_every_stage() {
        let t = tables();
        let sql = publish_rows(
            &t,
            &[stage("a"), stage("b")],
            &cols(&["id", "name"]),
            true,
            None,
        );
        assert_eq!(
            sql,
            [
                r#"DELETE FROM "lake"."orders""#.to_owned(),
                r#"INSERT INTO "lake"."orders" ("id", "name") SELECT "id", "name" FROM "lake"."a" UNION ALL SELECT "id", "name" FROM "lake"."b""#.to_owned(),
            ]
        );
        // A replace by an empty generation empties the target.
        assert_eq!(publish_rows(&t, &[], &cols(&["id"]), true, None).len(), 1);
        assert_eq!(
            publish_rows(&t, &[], &cols(&["id"]), false, None),
            Vec::<String>::new()
        );
    }

    #[test]
    fn a_merge_upserts_on_its_key() {
        let t = tables();
        let key = cols(&["id"]);
        let sql = publish_rows(&t, &[stage("a")], &cols(&["id", "name"]), false, Some(&key));
        assert_eq!(
            sql,
            [
                r#"INSERT INTO "lake"."orders" ("id", "name") SELECT "id", "name" FROM "lake"."a" ON CONFLICT ("id") DO UPDATE SET "name" = EXCLUDED."name""#
            ]
        );
        let only = publish_rows(&t, &[stage("a")], &key, false, Some(&key));
        assert!(
            only[0].ends_with(r#"ON CONFLICT ("id") DO NOTHING"#),
            "{only:?}"
        );
        assert_eq!(
            duplicate_key(&[stage("a"), stage("b")], &cols(&["id", "at"])),
            r#"SELECT row("id", "at")::text FROM (SELECT "id", "at" FROM "lake"."a" UNION ALL SELECT "id", "at" FROM "lake"."b") s GROUP BY "id", "at" HAVING count(*) > 1 LIMIT 1"#
        );
        assert!(
            null_key(&[stage("a")], &cols(&["id", "at"]))
                .contains(r#"WHERE "id" IS NULL OR "at" IS NULL LIMIT 1"#)
        );
        assert_eq!(
            create_key_index(&t, &cols(&["id", "at"])),
            format!(
                r#"CREATE UNIQUE INDEX IF NOT EXISTS "{}" ON "lake"."orders" ("id", "at")"#,
                t.key_index()
            )
        );
    }

    #[test]
    fn stages_are_unlogged_and_the_target_is_made_like_them() {
        let t = tables();
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("say \"hi\"", DataType::Utf8, true),
        ]);
        let defs = column_defs(&schema).unwrap();
        assert_eq!(defs, r#""id" bigint NOT NULL, "say ""hi""" text"#);
        assert_eq!(
            create_stage(&stage("s"), &defs),
            format!(
                "DROP TABLE IF EXISTS \"lake\".\"s\";\nCREATE UNLOGGED TABLE \"lake\".\"s\" ({defs});"
            )
        );
        assert_eq!(
            create_target(&t, &stage("s")),
            r#"CREATE TABLE IF NOT EXISTS "lake"."orders" (LIKE "lake"."s" INCLUDING DEFAULTS)"#
        );
        assert!(prepare_tables(&t).contains("one boolean PRIMARY KEY DEFAULT true CHECK (one)"));
        assert!(matches!(
            column_defs(&Schema::new(vec![Field::new("u", DataType::UInt64, false)])),
            Err(Error::SchemaMismatch(_))
        ));
    }
}
