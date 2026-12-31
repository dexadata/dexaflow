//! The SQL the sink runs. Every name in it is quoted by
//! [`dexaflow_source_postgres::sql::quote_ident`]; every value from the
//! stream (commit id, cursor, generation) is a statement parameter.

use std::fmt::Write as _;

use arrow_schema::Schema;
use dexaflow_engine_core::{COMMIT_TS, Error, OP, POSITION, SEQ, UNCHANGED, XID};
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

/// The change columns a merge target does not keep: what a reader of the
/// merged table needs is the row, its `_seq` and its `_commit_ts`.
pub(crate) const STAGE_ONLY: [&str; 4] = [OP, POSITION, XID, UNCHANGED];

/// The temporary table of a change merge: one row per key.
const CHANGES: &str = "_dexaflow_changes";

/// Drops the change columns a merge target does not keep, from a target
/// just created like the stage.
pub(crate) fn drop_stage_only(t: &Tables) -> String {
    format!(
        "ALTER TABLE {} {}",
        t.target.sql(),
        STAGE_ONLY
            .iter()
            .map(|c| format!("DROP COLUMN IF EXISTS {}", quote_ident(c)))
            .collect::<Vec<_>>()
            .join(", ")
    )
}

/// A string literal of `s`.
fn literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// The statement that folds the staged changes to one row per key: the
/// last operation, `_seq` and `_commit_ts` by `_seq`, and each other column
/// from the last change that gave it, with a flag that says whether any
/// change of the commit did.
fn fold_changes(
    stages: &[TableRef],
    columns: &[String],
    key: &[String],
    rest: &[&String],
) -> String {
    let k = list(key);
    let (op, seq, ts) = (quote_ident(OP), quote_ident(SEQ), quote_ident(COMMIT_TS));
    let unchanged = quote_ident(UNCHANGED);
    let mut fold = vec![
        k.clone(),
        format!("(array_agg({op} ORDER BY {seq} DESC))[1] AS {op}"),
        format!("max({seq}) AS {seq}"),
        format!("(array_agg({ts} ORDER BY {seq} DESC))[1] AS {ts}"),
    ];
    for (i, c) in rest.iter().enumerate() {
        let q = quote_ident(c);
        let given = format!(
            "{op} <> 'delete' AND NOT coalesce({unchanged}::jsonb ? {}, false)",
            literal(c)
        );
        fold.push(format!(
            "(array_agg({q} ORDER BY {seq} DESC) FILTER (WHERE {given}))[1] AS {q}"
        ));
        fold.push(format!(
            "coalesce(bool_or({given}), false) AS \"_dexaflow_known_{i}\""
        ));
    }
    let stage_cols = list(columns);
    format!(
        "CREATE TEMP TABLE {CHANGES} ON COMMIT DROP AS SELECT {} FROM ({}) s GROUP BY {k}",
        fold.join(", "),
        staged(stages, &stage_cols)
    )
}

/// The merge of log changes, inside the publish transaction: the changes
/// folded to one row per key (the last by `_seq`, each column from the last
/// change that did not leave it unchanged), a check that every kept value
/// is known, then the deletes and the upserts, each over a lower `_seq`
/// only. `columns` are the stage's.
pub(crate) fn change_merge(
    t: &Tables,
    stages: &[TableRef],
    columns: &[String],
    key: &[String],
) -> ChangeMerge {
    let change = [OP, SEQ, POSITION, XID, COMMIT_TS, UNCHANGED];
    let rest: Vec<&String> = columns
        .iter()
        .filter(|c| !change.contains(&c.as_str()) && !key.contains(c))
        .collect();
    let k = list(key);
    let (op, seq, ts) = (quote_ident(OP), quote_ident(SEQ), quote_ident(COMMIT_TS));
    let mut cols = key.iter().map(|c| quote_ident(c)).collect::<Vec<_>>();
    cols.extend(rest.iter().map(|c| quote_ident(c)));
    cols.extend([seq.clone(), ts.clone()]);
    let fold = fold_changes(stages, columns, key, &rest);
    let on = |a: &str, b: &str| {
        key.iter()
            .map(|c| format!("{a}.{q} = {b}.{q}", q = quote_ident(c)))
            .collect::<Vec<_>>()
            .join(" AND ")
    };
    let unknown = if rest.is_empty() {
        None
    } else {
        let missing = (0..rest.len())
            .map(|i| format!("NOT S.\"_dexaflow_known_{i}\""))
            .collect::<Vec<_>>()
            .join(" OR ");
        Some(format!(
            "SELECT row({})::text FROM {CHANGES} S WHERE S.{op} <> 'delete' AND ({missing}) \
             AND NOT EXISTS (SELECT 1 FROM {target} T WHERE {}) LIMIT 1",
            key.iter()
                .map(|c| format!("S.{}", quote_ident(c)))
                .collect::<Vec<_>>()
                .join(", "),
            on("T", "S"),
            target = t.target.sql()
        ))
    };
    let newer = |target: &str, change: &str| {
        format!("({target}.{seq} IS NULL OR {change}.{seq} > {target}.{seq})")
    };
    let delete = format!(
        "DELETE FROM {target} T USING {CHANGES} S WHERE {} AND S.{op} = 'delete' AND {}",
        on("T", "S"),
        newer("T", "S"),
        target = t.target.sql()
    );
    let mut values = key
        .iter()
        .map(|c| format!("S.{}", quote_ident(c)))
        .collect::<Vec<_>>();
    for (i, c) in rest.iter().enumerate() {
        let q = quote_ident(c);
        values.push(format!(
            "CASE WHEN S.\"_dexaflow_known_{i}\" THEN S.{q} ELSE C.{q} END"
        ));
    }
    values.extend([format!("S.{seq}"), format!("S.{ts}")]);
    let sets = rest
        .iter()
        .map(|c| quote_ident(c))
        .chain([seq.clone(), ts.clone()])
        .map(|q| format!("{q} = EXCLUDED.{q}"))
        .collect::<Vec<_>>()
        .join(", ");
    let upsert = format!(
        "INSERT INTO {target} AS T ({}) SELECT {} FROM {CHANGES} S LEFT JOIN {target} C ON {} \
         WHERE S.{op} <> 'delete' ON CONFLICT ({k}) DO UPDATE SET {sets} WHERE {}",
        cols.join(", "),
        values.join(", "),
        on("C", "S"),
        newer("T", "EXCLUDED"),
        target = t.target.sql()
    );
    ChangeMerge {
        fold,
        unknown,
        apply: vec![delete, upsert],
    }
}

/// The statements of a change merge, in order.
pub(crate) struct ChangeMerge {
    /// Folds the changes into the temporary table.
    pub(crate) fold: String,
    /// A key whose kept value neither the commit nor the target holds, as
    /// text, or no row; `None` when no column can be kept.
    pub(crate) unknown: Option<String>,
    /// The deletes, then the upserts.
    pub(crate) apply: Vec<String>,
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
