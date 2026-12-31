//! The Redshift SQL the warehouse runs over the Data API, as batches: a
//! batch runs as one transaction, and its statements share named
//! parameters, so values from the stream are never written into the SQL.
//!
//! Redshift has no procedural block a batch can run, so the publish ends
//! its transaction with an error of its own by casting a marker to an
//! integer: `CAST(CASE WHEN <bad> THEN 'dexaflow-conflict' ELSE '0' END AS
//! INTEGER)` fails with the marker in the message, and the batch rolls
//! back.

use std::fmt::Write as _;

use dexaflow_engine_core::{CommitId, Error, Expected, LoadMode};
use dexaflow_sink_warehouse::{Publish, Tables};

use crate::{RedshiftTable, quote_column};

/// The message the publish raises when the precondition does not hold.
pub(crate) const CONFLICT: &str = "dexaflow-conflict";

/// The message the publish raises when the head table is not one row.
pub(crate) const BAD_HEAD: &str = "dexaflow-head-is-not-one-row";

/// The message the publish raises when the log already has the commit.
pub(crate) const ALREADY_APPLIED: &str = "dexaflow-already-applied";

/// The most statements one Data API batch takes.
pub const MAX_BATCH: usize = 40;

/// One batch: its statements and the named parameters they use.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Batch {
    pub(crate) sqls: Vec<String>,
    pub(crate) params: Vec<(&'static str, String)>,
}

impl Batch {
    fn one(sql: String) -> Self {
        Self {
            sqls: vec![sql],
            params: Vec::new(),
        }
    }
}

type T = Tables<RedshiftTable>;

pub(crate) fn head(t: &T) -> Batch {
    Batch::one(format!(
        r#"SELECT commit_id, "cursor", identity FROM {}"#,
        t.head.sql()
    ))
}

pub(crate) fn committed(t: &T, id: &CommitId) -> Batch {
    Batch {
        sqls: vec![format!(
            "SELECT COUNT(*) FROM {} WHERE commit_id = :commit_id",
            t.log.sql()
        )],
        params: vec![("commit_id", id.to_string())],
    }
}

/// The columns of `table` and their types, in order; no rows when the
/// table does not exist.
pub(crate) fn columns(table: &RedshiftTable) -> Batch {
    use dexaflow_sink_warehouse::TableName as _;
    Batch {
        sqls: vec![
            "SELECT column_name, data_type FROM svv_columns \
             WHERE table_schema = :schema AND table_name = :table ORDER BY ordinal_position"
                .to_owned(),
        ],
        params: vec![
            ("schema", table.schema().to_owned()),
            ("table", table.table().to_owned()),
        ],
    }
}

/// The Redshift type of a staged column of Iceberg type `iceberg` (the
/// types the Parquet staging writes).
///
/// # Errors
///
/// [`Error::Invalid`] for a type Redshift has no column for.
pub(crate) fn column_type(iceberg: &str) -> Result<String, Error> {
    Ok(match iceberg {
        "boolean" => "BOOLEAN".into(),
        "int" => "INTEGER".into(),
        "long" => "BIGINT".into(),
        "float" => "REAL".into(),
        "double" => "DOUBLE PRECISION".into(),
        "date" => "DATE".into(),
        "time" => "TIME".into(),
        "timestamp" => "TIMESTAMP".into(),
        "timestamptz" => "TIMESTAMPTZ".into(),
        // The longest VARCHAR, in bytes.
        "string" => "VARCHAR(65535)".into(),
        // The longest VARBYTE, in bytes.
        "binary" => "VARBYTE(1024000)".into(),
        other => {
            if let Some((p, s)) = other
                .strip_prefix("decimal(")
                .and_then(|r| r.strip_suffix(')'))
                .and_then(|r| r.split_once(','))
            {
                let (p, s) = (p.trim(), s.trim());
                if let (Ok(p), Ok(s)) = (p.parse::<u8>(), s.parse::<u8>())
                    && (1..=38).contains(&p)
                    && s <= p
                {
                    return Ok(format!("DECIMAL({p},{s})"));
                }
            }
            if let Some(n) = other
                .strip_prefix("fixed[")
                .and_then(|r| r.strip_suffix(']'))
                .and_then(|n| n.parse::<u32>().ok())
                .filter(|n| (1..=1_024_000).contains(n))
            {
                return Ok(format!("VARBYTE({n})"));
            }
            return Err(Error::Invalid(format!(
                "a staged column of type {other} has no Redshift type"
            )));
        }
    })
}

/// Refuses a staged URI that a plain literal could not hold. `COPY` reads
/// from S3 only.
pub(crate) fn check_uri(uri: &str) -> Result<(), Error> {
    let ok = uri.strip_prefix("s3://").is_some_and(|rest| {
        rest.contains('/')
            && rest
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '/' | '_' | '-' | '.' | '='))
    });
    if ok {
        Ok(())
    } else {
        Err(Error::Invalid(format!(
            "staged file {uri:?} is not an S3 object Redshift COPY can name"
        )))
    }
}

/// Refuses an IAM role that a plain literal could not hold.
pub(crate) fn check_role(role: &str) -> Result<(), Error> {
    let ok = role == "default"
        || (role.starts_with("arn:aws")
            && role.chars().all(|c| {
                c.is_ascii_alphanumeric()
                    || matches!(c, ':' | '/' | '-' | '_' | '+' | '=' | ',' | '.' | '@')
            }));
    if ok {
        Ok(())
    } else {
        Err(Error::Invalid(format!(
            "IAM role {role:?} must be default or a role ARN"
        )))
    }
}

/// The batches that replace `stage` with the rows of the files at `uris`:
/// the first drops and creates the stage with `columns` (name and DDL
/// type), each copies up to the batch's room in files, and every batch is
/// one transaction. The count is asked for after.
///
/// # Errors
///
/// [`Error::Invalid`] when a URI cannot be named.
pub(crate) fn load(
    stage: &RedshiftTable,
    columns: &[(String, String)],
    uris: &[String],
    role: &str,
) -> Result<Vec<Batch>, Error> {
    for u in uris {
        check_uri(u)?;
    }
    let defs = columns
        .iter()
        .map(|(n, t)| quote_column(n).map(|q| format!("{q} {t}")))
        .collect::<Result<Vec<_>, _>>()?
        .join(", ");
    let copy = |u: &String| {
        format!(
            "COPY {} FROM '{u}' IAM_ROLE '{role}' FORMAT AS PARQUET",
            stage.sql()
        )
    };
    let mut first = vec![
        format!("DROP TABLE IF EXISTS {}", stage.sql()),
        format!("CREATE TABLE {} ({defs})", stage.sql()),
    ];
    let room = MAX_BATCH - first.len();
    first.extend(uris.iter().take(room).map(copy));
    let mut batches = vec![Batch {
        sqls: first,
        params: Vec::new(),
    }];
    for chunk in uris.get(room..).unwrap_or_default().chunks(MAX_BATCH) {
        batches.push(Batch {
            sqls: chunk.iter().map(copy).collect(),
            params: Vec::new(),
        });
    }
    Ok(batches)
}

pub(crate) fn count(table: &RedshiftTable) -> Batch {
    Batch::one(format!("SELECT COUNT(*) FROM {}", table.sql()))
}

/// Creates the head with its one row (under a lock, so two prepares that
/// race leave one row), the log, and the target with `columns` and the
/// sort key when the sink creates it, in one transaction.
///
/// # Errors
///
/// When a column cannot be quoted.
pub(crate) fn prepare(
    t: &T,
    columns: Option<&[(String, String)]>,
    sort: &[String],
) -> Result<Batch, Error> {
    let head = t.head.sql();
    let mut sqls = vec![
        format!(
            r#"CREATE TABLE IF NOT EXISTS {head} (commit_id VARCHAR(64), "cursor" VARCHAR(65535), identity VARCHAR(65535), published_at TIMESTAMPTZ)"#
        ),
        format!("LOCK {head}"),
        format!(
            "INSERT INTO {head} SELECT NULL, NULL, NULL, NULL WHERE NOT EXISTS (SELECT 1 FROM {head})"
        ),
        format!(
            r#"CREATE TABLE IF NOT EXISTS {} (commit_id VARCHAR(64) NOT NULL, stream VARCHAR(65535) NOT NULL, generation VARCHAR(65535) NOT NULL, "cursor" VARCHAR(65535), row_count BIGINT NOT NULL, published_at TIMESTAMPTZ NOT NULL)"#,
            t.log.sql()
        ),
    ];
    if let Some(columns) = columns {
        let defs = columns
            .iter()
            .map(|(n, ty)| quote_column(n).map(|q| format!("{q} {ty}")))
            .collect::<Result<Vec<_>, _>>()?
            .join(", ");
        let mut s = format!("CREATE TABLE IF NOT EXISTS {} ({defs})", t.target.sql());
        if !sort.is_empty() {
            let keys = sort
                .iter()
                .map(|c| quote_column(c))
                .collect::<Result<Vec<_>, _>>()?;
            let _ = write!(s, " SORTKEY ({})", keys.join(", "));
        }
        sqls.push(s);
    }
    Ok(Batch {
        sqls,
        params: Vec::new(),
    })
}

pub(crate) fn drop_table(t: &RedshiftTable) -> Batch {
    Batch::one(format!("DROP TABLE IF EXISTS {}", t.sql()))
}

fn raise_if(condition: &str, marker: &str) -> String {
    format!("SELECT CAST(CASE WHEN {condition} THEN '{marker}' ELSE '0' END AS INTEGER)")
}

/// The publish transaction (ADR 0127 item 6) as one batch. It locks the
/// head first, so a publish that races waits and then finds the
/// precondition gone; a commit the log already has, a head that is not
/// one row and a precondition that does not hold each end the batch with
/// an error of their own before anything changed.
///
/// # Errors
///
/// When a column name cannot be quoted.
pub(crate) fn publish(p: &Publish<RedshiftTable>) -> Result<Batch, Error> {
    let t = &p.tables;
    let head = t.head.sql();
    let log = t.log.sql();
    let mut params: Vec<(&'static str, String)> = vec![
        ("commit_id", p.commit_id.to_string()),
        // Serializing names and an enum cannot fail.
        (
            "identity",
            serde_json::to_string(&p.identity).unwrap_or_default(),
        ),
        ("stream", p.stream.clone()),
        ("generation", p.generation.clone()),
    ];
    let check = match &p.expected {
        Expected::Cursor(Some(c)) => {
            params.push(("expected", c.0.clone()));
            r#""cursor" = :expected"#.to_owned()
        }
        Expected::Cursor(None) => r#""cursor" IS NULL"#.to_owned(),
        Expected::Replaces(Some(id)) => {
            params.push(("expected", id.to_string()));
            "commit_id = :expected".to_owned()
        }
        Expected::Replaces(None) => "commit_id IS NULL".to_owned(),
    };
    let cursor = match &p.cursor_to {
        Some(c) => {
            params.push(("cursor_to", c.0.clone()));
            ":cursor_to"
        }
        None => "NULL",
    };
    let mut sqls = vec![
        format!("LOCK {head}"),
        raise_if(
            &format!("EXISTS (SELECT 1 FROM {log} WHERE commit_id = :commit_id)"),
            ALREADY_APPLIED,
        ),
        raise_if(&format!("(SELECT COUNT(*) FROM {head}) <> 1"), BAD_HEAD),
        raise_if(
            &format!("(SELECT COUNT(*) FROM {head} WHERE {check}) <> 1"),
            CONFLICT,
        ),
        format!(
            r#"UPDATE {head} SET commit_id = :commit_id, "cursor" = {cursor}, identity = :identity, published_at = GETDATE()"#
        ),
    ];
    if p.mode == LoadMode::Replace {
        sqls.push(format!("DELETE FROM {}", t.target.sql()));
    }
    if let Some(stage) = &p.stage {
        let cols = p
            .columns
            .iter()
            .map(|c| quote_column(c))
            .collect::<Result<Vec<_>, _>>()?
            .join(", ");
        sqls.push(format!(
            "INSERT INTO {} ({cols}) SELECT {cols} FROM {}",
            t.target.sql(),
            stage.sql()
        ));
    }
    sqls.push(format!(
        r#"INSERT INTO {log} (commit_id, stream, generation, "cursor", row_count, published_at) VALUES (:commit_id, :stream, :generation, {cursor}, {}, GETDATE())"#,
        p.rows
    ));
    Ok(Batch { sqls, params })
}

#[cfg(test)]
mod tests {
    use dexaflow_engine_core::{Cursor, StreamIdentity, StreamRef};

    use super::*;

    fn tables() -> T {
        Tables::of(RedshiftTable::parse("raw.orders").unwrap()).unwrap()
    }

    fn publish_of(mode: LoadMode, expected: Expected, stage: bool) -> Publish<RedshiftTable> {
        let t = tables();
        let id = CommitId::parse(&"c".repeat(64)).unwrap();
        Publish {
            stage: stage.then(|| t.stage(&id).unwrap()),
            tables: t,
            columns: vec!["id".into(), "Total".into()],
            mode,
            expected,
            commit_id: id,
            cursor_to: Some(Cursor("it's 9".into())),
            identity: StreamIdentity {
                stream: StreamRef::new("a", "b", "c").unwrap(),
                mode,
                cursor_column: Some("id".into()),
            },
            stream: "a/b/c".into(),
            generation: "g'1".into(),
            rows: 3,
        }
    }

    fn param<'a>(b: &'a Batch, name: &str) -> Option<&'a str> {
        b.params
            .iter()
            .find(|(n, _)| *n == name)
            .map(|(_, v)| v.as_str())
    }

    #[test]
    fn values_travel_as_parameters_each_one_used() {
        let b = publish(&publish_of(
            LoadMode::Append,
            Expected::Cursor(Some(Cursor("x'y".into()))),
            true,
        ))
        .unwrap();
        let all = b.sqls.join("\n");
        assert!(!all.contains("it's") && !all.contains("x'y") && !all.contains("g'1"));
        assert_eq!(param(&b, "expected"), Some("x'y"));
        assert_eq!(param(&b, "cursor_to"), Some("it's 9"));
        assert_eq!(param(&b, "generation"), Some("g'1"));
        assert_eq!(param(&b, "stream"), Some("a/b/c"));
        assert_eq!(param(&b, "commit_id"), Some("c".repeat(64).as_str()));
        assert!(
            param(&b, "identity")
                .unwrap()
                .contains("\"cursor_column\":\"id\"")
        );
        // The Data API refuses a parameter no statement names.
        for (name, _) in &b.params {
            assert!(all.contains(&format!(":{name}")), "{name}");
        }
    }

    #[test]
    fn an_append_locks_checks_then_writes() {
        let b = publish(&publish_of(
            LoadMode::Append,
            Expected::Replaces(None),
            true,
        ))
        .unwrap();
        let head = r#""raw"."_dexaflow_orders_head""#;
        let log = r#""raw"."_dexaflow_orders_log""#;
        assert_eq!(
            b.sqls,
            vec![
                format!("LOCK {head}"),
                format!(
                    "SELECT CAST(CASE WHEN EXISTS (SELECT 1 FROM {log} WHERE commit_id = :commit_id) THEN 'dexaflow-already-applied' ELSE '0' END AS INTEGER)"
                ),
                format!(
                    "SELECT CAST(CASE WHEN (SELECT COUNT(*) FROM {head}) <> 1 THEN 'dexaflow-head-is-not-one-row' ELSE '0' END AS INTEGER)"
                ),
                format!(
                    "SELECT CAST(CASE WHEN (SELECT COUNT(*) FROM {head} WHERE commit_id IS NULL) <> 1 THEN 'dexaflow-conflict' ELSE '0' END AS INTEGER)"
                ),
                format!(
                    r#"UPDATE {head} SET commit_id = :commit_id, "cursor" = :cursor_to, identity = :identity, published_at = GETDATE()"#
                ),
                format!(
                    r#"INSERT INTO "raw"."orders" ("id", "total") SELECT "id", "total" FROM "raw"."_dexaflow_orders_stage_{}""#,
                    "c".repeat(64)
                ),
                format!(
                    r#"INSERT INTO {log} (commit_id, stream, generation, "cursor", row_count, published_at) VALUES (:commit_id, :stream, :generation, :cursor_to, 3, GETDATE())"#
                ),
            ]
        );
        assert_eq!(param(&b, "expected"), None);
    }

    #[test]
    fn a_replace_deletes_and_a_cursorless_head_stores_null() {
        let mut p = publish_of(
            LoadMode::Replace,
            Expected::Replaces(Some(CommitId::parse(&"d".repeat(64)).unwrap())),
            false,
        );
        p.cursor_to = None;
        let b = publish(&p).unwrap();
        assert!(
            b.sqls[3].contains("WHERE commit_id = :expected) <> 1"),
            "{}",
            b.sqls[3]
        );
        assert_eq!(param(&b, "expected"), Some("d".repeat(64).as_str()));
        assert!(b.sqls[4].contains(r#""cursor" = NULL,"#));
        assert_eq!(b.sqls[5], r#"DELETE FROM "raw"."orders""#);
        assert!(b.sqls[6].contains(":generation, NULL, 3,"), "{}", b.sqls[6]);
        assert_eq!(b.sqls.len(), 7, "no stage, no insert");
        assert_eq!(param(&b, "cursor_to"), None);

        let b = publish(&publish_of(LoadMode::Append, Expected::Cursor(None), true)).unwrap();
        assert!(b.sqls[3].contains(r#"WHERE "cursor" IS NULL) <> 1"#));
        let mut p = publish_of(LoadMode::Append, Expected::Cursor(None), true);
        p.columns.push("a\"b".into());
        assert!(publish(&p).is_err());
    }

    #[test]
    fn staged_types_map_to_redshift_types() {
        for (iceberg, want) in [
            ("boolean", "BOOLEAN"),
            ("int", "INTEGER"),
            ("long", "BIGINT"),
            ("float", "REAL"),
            ("double", "DOUBLE PRECISION"),
            ("date", "DATE"),
            ("time", "TIME"),
            ("timestamp", "TIMESTAMP"),
            ("timestamptz", "TIMESTAMPTZ"),
            ("string", "VARCHAR(65535)"),
            ("binary", "VARBYTE(1024000)"),
            ("decimal(20, 0)", "DECIMAL(20,0)"),
            ("decimal(38,38)", "DECIMAL(38,38)"),
            ("decimal(1, 0)", "DECIMAL(1,0)"),
            ("fixed[16]", "VARBYTE(16)"),
            ("fixed[1024000]", "VARBYTE(1024000)"),
        ] {
            assert_eq!(column_type(iceberg).unwrap(), want, "{iceberg}");
        }
        for bad in [
            "uuid",
            "decimal(39, 0)",
            "decimal(0, 0)",
            "decimal(5, 6)",
            "decimal(x, 1)",
            "fixed[0]",
            "fixed[1024001]",
            "list",
        ] {
            assert!(column_type(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn load_drops_creates_and_copies_in_batches_of_forty() {
        let stage = tables()
            .stage(&CommitId::parse(&"e".repeat(64)).unwrap())
            .unwrap();
        let cols = vec![
            ("ID".to_owned(), "BIGINT".to_owned()),
            ("Note".to_owned(), "VARCHAR(65535)".to_owned()),
        ];
        let uris: Vec<String> = (0..80)
            .map(|i| format!("s3://b/stage/g/part-{i}.parquet"))
            .collect();
        let batches = load(&stage, &cols, &uris, "default").unwrap();
        assert_eq!(
            batches.iter().map(|b| b.sqls.len()).collect::<Vec<_>>(),
            [40, 40, 2]
        );
        let first = &batches[0].sqls;
        assert_eq!(first[0], format!("DROP TABLE IF EXISTS {}", stage.sql()));
        assert_eq!(
            first[1],
            format!(
                r#"CREATE TABLE {} ("id" BIGINT, "note" VARCHAR(65535))"#,
                stage.sql()
            )
        );
        assert_eq!(
            first[2],
            format!(
                "COPY {} FROM 's3://b/stage/g/part-0.parquet' IAM_ROLE 'default' FORMAT AS PARQUET",
                stage.sql()
            )
        );
        assert!(batches[1].sqls[0].contains("part-38.parquet"));
        assert!(batches[2].sqls[1].contains("part-79.parquet"));
        let one = load(
            &stage,
            &cols,
            &uris[..1],
            "arn:aws:iam::123456789012:role/load",
        )
        .unwrap();
        assert_eq!(one.len(), 1);
        assert_eq!(one[0].sqls.len(), 3);
        assert!(load(&stage, &cols, &["gs://b/x.parquet".into()], "default").is_err());
        assert!(
            load(
                &stage,
                &[("a\"b".into(), "INT".into())],
                &uris[..1],
                "default"
            )
            .is_err()
        );
        for bad in ["", "s3://b", "s3://b/a'b", "s3://b/a b", "/x"] {
            assert!(check_uri(bad).is_err(), "{bad}");
        }
        assert!(check_role("default").is_ok());
        assert!(check_role("arn:aws:iam::123456789012:role/load").is_ok());
        for bad in [
            "",
            "role",
            "arn:aws:iam::1:role/x'y",
            "arn:aws:iam::1:role/x y",
        ] {
            assert!(check_role(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn prepare_makes_the_head_row_under_a_lock() {
        let t = tables();
        let cols = vec![("id".to_owned(), "BIGINT".to_owned())];
        let b = prepare(&t, Some(&cols), &["id".into()]).unwrap();
        let head = r#""raw"."_dexaflow_orders_head""#;
        assert!(b.sqls[0].starts_with(&format!(
            "CREATE TABLE IF NOT EXISTS {head} (commit_id VARCHAR(64)"
        )));
        assert_eq!(b.sqls[1], format!("LOCK {head}"));
        assert_eq!(
            b.sqls[2],
            format!(
                "INSERT INTO {head} SELECT NULL, NULL, NULL, NULL WHERE NOT EXISTS (SELECT 1 FROM {head})"
            )
        );
        assert!(b.sqls[3].starts_with(r#"CREATE TABLE IF NOT EXISTS "raw"."_dexaflow_orders_log" (commit_id VARCHAR(64) NOT NULL"#));
        assert_eq!(
            b.sqls[4],
            r#"CREATE TABLE IF NOT EXISTS "raw"."orders" ("id" BIGINT) SORTKEY ("id")"#
        );
        assert_eq!(
            prepare(&t, Some(&cols), &[]).unwrap().sqls[4],
            r#"CREATE TABLE IF NOT EXISTS "raw"."orders" ("id" BIGINT)"#
        );
        assert_eq!(prepare(&t, None, &[]).unwrap().sqls.len(), 4);
        assert!(prepare(&t, Some(&cols), &["a\"b".into()]).is_err());
        assert!(prepare(&t, Some(&[("a\"b".into(), "INT".into())]), &[]).is_err());
    }

    #[test]
    fn the_small_statements() {
        let t = tables();
        assert_eq!(
            head(&t).sqls,
            [r#"SELECT commit_id, "cursor", identity FROM "raw"."_dexaflow_orders_head""#]
        );
        let c = committed(&t, &CommitId::parse(&"b".repeat(64)).unwrap());
        assert_eq!(
            c.sqls,
            [r#"SELECT COUNT(*) FROM "raw"."_dexaflow_orders_log" WHERE commit_id = :commit_id"#]
        );
        assert_eq!(c.params, [("commit_id", "b".repeat(64))]);
        let cols = columns(&t.target);
        assert!(cols.sqls[0].starts_with("SELECT column_name, data_type FROM svv_columns WHERE table_schema = :schema AND table_name = :table"));
        assert_eq!(
            cols.params,
            [("schema", "raw".to_owned()), ("table", "orders".to_owned())]
        );
        assert_eq!(
            count(&t.target).sqls,
            [r#"SELECT COUNT(*) FROM "raw"."orders""#]
        );
        assert_eq!(
            drop_table(&t.target).sqls,
            [r#"DROP TABLE IF EXISTS "raw"."orders""#]
        );
    }
}
