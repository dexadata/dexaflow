//! The Snowflake SQL the warehouse runs over the SQL API.
//!
//! Every name in it was checked by [`crate::SnowflakeTable`] or
//! [`crate::quote_column`]. The SQL API takes no bind variables in a
//! Snowflake Scripting block, so every value that comes from the stream
//! (cursor, identity, stream, generation) is written as
//! `HEX_DECODE_STRING('<hex>')`: hex digits need no escaping and cannot end
//! the block. The commit id is hex already.

use std::fmt::Write as _;

use dexaflow_engine_core::{CommitId, Error, Expected, LoadMode};
use dexaflow_sink_warehouse::{Publish, Tables};

use crate::{SnowflakeTable, quote_column};

/// The message the publish raises when the precondition does not hold.
pub(crate) const CONFLICT: &str = "dexaflow-conflict";

/// The message the publish raises when the head table is not one row.
pub(crate) const BAD_HEAD: &str = "dexaflow-head-is-not-one-row";

/// The file format object the sink keeps beside the target.
pub(crate) const PARQUET_FORMAT: &str = "_DEXAFLOW_PARQUET";

/// How long an unpublished stage table is kept, in days of Time Travel
/// (none: a stage is rebuilt from the staged files).
pub(crate) const STAGE_RETENTION_DAYS: u32 = 0;

type T = Tables<SnowflakeTable>;

/// A string value as SQL that needs no escaping.
pub(crate) fn text(value: &str) -> String {
    format!(
        "HEX_DECODE_STRING('{}')",
        crate::names::hex(value.as_bytes(), true)
    )
}

fn commit(id: &CommitId) -> String {
    // A commit id is 64 lower case hex digits (CommitId::parse checks it).
    format!("'{id}'")
}

pub(crate) fn head(t: &T) -> String {
    format!("SELECT commit_id, cursor, identity FROM {}", t.head.sql())
}

/// The columns of `table` and their types, in order; no rows when the
/// table does not exist.
pub(crate) fn columns(table: &SnowflakeTable) -> String {
    use dexaflow_sink_warehouse::TableName as _;
    format!(
        "SELECT COLUMN_NAME, DATA_TYPE FROM \"{}\".INFORMATION_SCHEMA.COLUMNS \
         WHERE TABLE_SCHEMA = {} AND TABLE_NAME = {} ORDER BY ORDINAL_POSITION",
        table.database(),
        text(table.schema()),
        text(table.table())
    )
}

pub(crate) fn committed(t: &T, id: &CommitId) -> String {
    format!(
        "SELECT COUNT(*) FROM {} WHERE commit_id = {}",
        t.log.sql(),
        commit(id)
    )
}

/// Loads the staged files into `stage`: the file format when missing, the
/// stage rebuilt with the files' columns folded to upper case (Spec 0002),
/// the rows copied by name, and the stage's row count as the block's value.
/// `files` are paths relative to the external stage `external`.
pub(crate) fn load(stage: &SnowflakeTable, external: &str, files: &[String]) -> String {
    let format = stage.object(PARQUET_FORMAT);
    let list = files
        .iter()
        .map(|f| text_literal(f))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "EXECUTE IMMEDIATE $$\n\
         DECLARE\n\
         \x20 n INTEGER;\n\
         BEGIN\n\
         \x20 CREATE FILE FORMAT IF NOT EXISTS {format} TYPE = PARQUET BINARY_AS_TEXT = FALSE;\n\
         \x20 CREATE OR REPLACE TRANSIENT TABLE {stage} DATA_RETENTION_TIME_IN_DAYS = {STAGE_RETENTION_DAYS} \
         USING TEMPLATE (SELECT ARRAY_AGG(OBJECT_CONSTRUCT('COLUMN_NAME', UPPER(COLUMN_NAME), \
         'TYPE', TYPE, 'NULLABLE', TRUE)) WITHIN GROUP (ORDER BY ORDER_ID) \
         FROM TABLE(INFER_SCHEMA(LOCATION => '@{external}', FILES => ({list}), FILE_FORMAT => '{format}')));\n\
         \x20 COPY INTO {stage} FROM '@{external}' FILES = ({list}) \
         FILE_FORMAT = (FORMAT_NAME = '{format}') MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE \
         ON_ERROR = ABORT_STATEMENT FORCE = TRUE;\n\
         \x20 SELECT COUNT(*) INTO :n FROM {stage};\n\
         \x20 RETURN n;\n\
         END;\n\
         $$",
        stage = stage.sql(),
    )
}

/// A file path as a plain quoted literal: staged paths are made of the
/// stream's checked names and hex ids, and anything else is refused by
/// [`check_path`].
fn text_literal(path: &str) -> String {
    format!("'{path}'")
}

/// Refuses a staged path that a plain literal could not hold.
pub(crate) fn check_path(path: &str) -> Result<(), Error> {
    if path.is_empty()
        || path
            .chars()
            .any(|c| !(c.is_ascii_alphanumeric() || matches!(c, '/' | '_' | '-' | '.' | '=')))
    {
        return Err(Error::Invalid(format!(
            "staged path {path:?} cannot be named in a Snowflake COPY"
        )));
    }
    Ok(())
}

/// Creates the head (with its one row, in one statement) and the log when
/// missing, and the
/// target with the stage's columns, clustered by `cluster` when the sink
/// creates it.
pub(crate) fn prepare(
    t: &T,
    stage: Option<&SnowflakeTable>,
    cluster: &[String],
) -> Result<String, Error> {
    let mut s = format!(
        "EXECUTE IMMEDIATE $$\n\
         BEGIN\n\
         \x20 CREATE TABLE IF NOT EXISTS {head} AS SELECT CAST(NULL AS VARCHAR(64)) AS commit_id, \
         CAST(NULL AS VARCHAR) AS cursor, CAST(NULL AS VARCHAR) AS identity, \
         CAST(NULL AS TIMESTAMP_TZ) AS published_at;\n\
         \x20 CREATE TABLE IF NOT EXISTS {log} (commit_id VARCHAR(64) NOT NULL, stream VARCHAR NOT NULL, \
         generation VARCHAR NOT NULL, cursor VARCHAR, row_count NUMBER(20,0) NOT NULL, \
         published_at TIMESTAMP_TZ NOT NULL);\n",
        head = t.head.sql(),
        log = t.log.sql()
    );
    if let Some(stage) = stage {
        let mut clause = String::new();
        if !cluster.is_empty() {
            let cols = cluster
                .iter()
                .map(|c| quote_column(c))
                .collect::<Result<Vec<_>, _>>()?;
            let _ = write!(clause, " CLUSTER BY ({})", cols.join(", "));
        }
        let _ = writeln!(
            s,
            "\x20 CREATE TABLE IF NOT EXISTS {}{clause} AS SELECT * FROM {} WHERE FALSE;",
            t.target.sql(),
            stage.sql()
        );
    }
    s.push_str("  RETURN 'prepared';\nEND;\n$$");
    Ok(s)
}

pub(crate) fn drop_table(t: &SnowflakeTable) -> String {
    format!("DROP TABLE IF EXISTS {}", t.sql())
}

fn check(expected: &Expected) -> String {
    match expected {
        Expected::Cursor(Some(c)) => format!("cursor = {}", text(&c.0)),
        Expected::Cursor(None) => "cursor IS NULL".to_owned(),
        Expected::Replaces(Some(id)) => format!("commit_id = {}", commit(id)),
        Expected::Replaces(None) => "commit_id IS NULL".to_owned(),
    }
}

/// The publish transaction (ADR 0127 item 6) as one Snowflake Scripting
/// block; its value is `applied` or `already_applied`. The head is updated
/// first, with the precondition in its `WHERE`: the update locks the head,
/// so a concurrent publish of the same target waits and then finds the
/// precondition gone.
///
/// # Errors
///
/// When a column name cannot be quoted.
pub(crate) fn publish(p: &Publish<SnowflakeTable>) -> Result<String, Error> {
    let t = &p.tables;
    let cursor = p
        .cursor_to
        .as_ref()
        .map_or_else(|| "NULL".to_owned(), |c| text(&c.0));
    // Serializing names and an enum cannot fail.
    let identity = text(&serde_json::to_string(&p.identity).unwrap_or_default());
    let mut s = format!(
        "EXECUTE IMMEDIATE $$\n\
         DECLARE\n\
         \x20 n INTEGER;\n\
         \x20 conflict EXCEPTION (-20001, '{CONFLICT}');\n\
         \x20 bad_head EXCEPTION (-20002, '{BAD_HEAD}');\n\
         BEGIN\n\
         \x20 BEGIN TRANSACTION;\n\
         \x20 SELECT COUNT(*) INTO :n FROM {log} WHERE commit_id = {id};\n\
         \x20 IF (n > 0) THEN\n\
         \x20   COMMIT;\n\
         \x20   RETURN 'already_applied';\n\
         \x20 END IF;\n\
         \x20 SELECT COUNT(*) INTO :n FROM {head};\n\
         \x20 IF (n != 1) THEN\n\
         \x20   ROLLBACK;\n\
         \x20   RAISE bad_head;\n\
         \x20 END IF;\n\
         \x20 UPDATE {head} SET commit_id = {id}, cursor = {cursor}, identity = {identity}, \
         published_at = CURRENT_TIMESTAMP() WHERE {check};\n\
         \x20 IF (SQLROWCOUNT != 1) THEN\n\
         \x20   ROLLBACK;\n\
         \x20   RAISE conflict;\n\
         \x20 END IF;\n",
        log = t.log.sql(),
        head = t.head.sql(),
        id = commit(&p.commit_id),
        check = check(&p.expected),
    );
    if p.mode == LoadMode::Replace {
        let _ = writeln!(s, "\x20 DELETE FROM {};", t.target.sql());
    }
    if let Some(stage) = &p.stage {
        let cols = p
            .columns
            .iter()
            .map(|c| quote_column(c))
            .collect::<Result<Vec<_>, _>>()?
            .join(", ");
        let _ = writeln!(
            s,
            "\x20 INSERT INTO {} ({cols}) SELECT {cols} FROM {};",
            t.target.sql(),
            stage.sql()
        );
    }
    let _ = write!(
        s,
        "\x20 INSERT INTO {log} (commit_id, stream, generation, cursor, row_count, published_at) \
         VALUES ({id}, {stream}, {generation}, {cursor}, {rows}, CURRENT_TIMESTAMP());\n\
         \x20 COMMIT;\n\
         \x20 RETURN 'applied';\n\
         END;\n\
         $$",
        log = t.log.sql(),
        id = commit(&p.commit_id),
        stream = text(&p.stream),
        generation = text(&p.generation),
        rows = p.rows,
    );
    Ok(s)
}

#[cfg(test)]
mod tests {
    use dexaflow_engine_core::{Cursor, StreamIdentity, StreamRef};

    use super::*;

    fn tables() -> T {
        Tables::of(SnowflakeTable::parse("lake.raw.orders").unwrap()).unwrap()
    }

    fn publish_of(mode: LoadMode, expected: Expected, stage: bool) -> Publish<SnowflakeTable> {
        let t = tables();
        let id = CommitId::parse(&"c".repeat(64)).unwrap();
        Publish {
            stage: stage.then(|| t.stage(&id).unwrap()),
            tables: t,
            columns: vec!["id".into(), "order total".into()],
            mode,
            expected,
            commit_id: id,
            cursor_to: Some(Cursor("it's $$ 9".into())),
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

    #[test]
    fn values_are_hex_so_nothing_can_end_the_block() {
        let s = publish(&publish_of(
            LoadMode::Append,
            Expected::Cursor(Some(Cursor("x'$$y".into()))),
            true,
        ))
        .unwrap();
        assert_eq!(s.matches("$$").count(), 2, "only the block's own: {s}");
        assert!(!s.contains("it's"));
        assert!(s.contains(&text("it's $$ 9")));
        assert!(s.contains(&format!("WHERE cursor = {}", text("x'$$y"))));
        assert_eq!(text("a'"), "HEX_DECODE_STRING('6127')");
    }

    #[test]
    fn an_append_checks_the_head_then_inserts_by_name_and_logs() {
        let s = publish(&publish_of(
            LoadMode::Append,
            Expected::Replaces(None),
            true,
        ))
        .unwrap();
        let head = r#""LAKE"."RAW"."_dexaflow_ORDERS_head""#;
        let log = r#""LAKE"."RAW"."_dexaflow_ORDERS_log""#;
        let update = s.find(&format!("UPDATE {head}")).unwrap();
        let insert = s.find(r#"INSERT INTO "LAKE"."RAW"."ORDERS" ("ID", "ORDER TOTAL") SELECT "ID", "ORDER TOTAL" FROM "LAKE"."RAW"."_dexaflow_ORDERS_stage_"#).unwrap();
        let logged = s.find(&format!("INSERT INTO {log}")).unwrap();
        assert!(
            s.find("BEGIN TRANSACTION").unwrap() < update && update < insert && insert < logged
        );
        assert!(s.contains("WHERE commit_id IS NULL;"));
        assert!(s.contains("IF (SQLROWCOUNT != 1) THEN\n    ROLLBACK;\n    RAISE conflict;"));
        assert!(!s.contains("DELETE FROM"));
        assert!(s.contains(&format!("'{}'", "c".repeat(64))));
        assert!(s.ends_with("RETURN 'applied';\nEND;\n$$"));
    }

    #[test]
    fn a_replace_deletes_the_target_inside_the_transaction() {
        let s = publish(&publish_of(
            LoadMode::Replace,
            Expected::Replaces(Some(CommitId::parse(&"d".repeat(64)).unwrap())),
            true,
        ))
        .unwrap();
        let del = s.find(r#"DELETE FROM "LAKE"."RAW"."ORDERS";"#).unwrap();
        assert!(s.find("RAISE conflict").unwrap() < del);
        assert!(del < s.find("COMMIT;\n  RETURN 'applied'").unwrap());
        assert!(s.contains(&format!("WHERE commit_id = '{}'", "d".repeat(64))));
    }

    #[test]
    fn a_generation_without_rows_moves_the_head_only() {
        let s = publish(&publish_of(LoadMode::Append, Expected::Cursor(None), false)).unwrap();
        assert!(!s.contains(r#"INSERT INTO "LAKE"."RAW"."ORDERS""#));
        assert!(s.contains("WHERE cursor IS NULL;"));
    }

    #[test]
    fn a_column_that_cannot_be_quoted_is_refused() {
        let mut p = publish_of(LoadMode::Append, Expected::Cursor(None), true);
        p.columns.push(r#"a"b"#.into());
        assert!(publish(&p).is_err());
    }

    #[test]
    fn prepare_creates_the_head_row_log_and_a_clustered_target() {
        let t = tables();
        let stage = t.stage(&CommitId::parse(&"e".repeat(64)).unwrap()).unwrap();
        let s = prepare(&t, Some(&stage), &["region".into(), "day".into()]).unwrap();
        // One statement creates the head with its row, so two prepares
        // racing cannot leave two rows.
        assert!(s.contains(r#"CREATE TABLE IF NOT EXISTS "LAKE"."RAW"."_dexaflow_ORDERS_head" AS SELECT CAST(NULL AS VARCHAR(64)) AS commit_id, CAST(NULL AS VARCHAR) AS cursor, CAST(NULL AS VARCHAR) AS identity, CAST(NULL AS TIMESTAMP_TZ) AS published_at;"#), "{s}");
        assert!(!s.contains("INSERT INTO"), "{s}");
        assert!(s.contains(r#"CREATE TABLE IF NOT EXISTS "LAKE"."RAW"."ORDERS" CLUSTER BY ("REGION", "DAY") AS SELECT * FROM"#));
        let bare = prepare(&t, None, &[]).unwrap();
        assert!(!bare.contains(r#"EXISTS "LAKE"."RAW"."ORDERS""#));
        assert!(prepare(&t, Some(&stage), &[r#"x"y"#.into()]).is_err());
    }

    #[test]
    fn load_rebuilds_the_stage_from_the_files_and_counts_it() {
        let t = tables();
        let stage = t.stage(&CommitId::parse(&"e".repeat(64)).unwrap()).unwrap();
        let s = load(
            &stage,
            "LAKE.RAW.DEXAFLOW_STAGE/team",
            &["a/p-0.parquet".into(), "a/p-1.parquet".into()],
        );
        assert!(s.contains("FILES => ('a/p-0.parquet', 'a/p-1.parquet')"));
        assert!(s.contains("MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE"));
        assert!(s.contains("FORCE = TRUE"));
        assert!(s.contains("'COLUMN_NAME', UPPER(COLUMN_NAME)"));
        assert!(s.contains(
            r#"CREATE FILE FORMAT IF NOT EXISTS "LAKE"."RAW"."_DEXAFLOW_PARQUET" TYPE = PARQUET"#
        ));
        assert!(s.contains("RETURN n;"));
        assert!(check_path("t/b/c/gen/a-1/part-0.parquet").is_ok());
        for bad in ["", "a'b", "a b", "a$$b", "a\\b"] {
            assert!(check_path(bad).is_err(), "{bad}");
        }
    }
}
