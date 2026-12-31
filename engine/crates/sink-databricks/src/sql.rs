//! The Databricks SQL the warehouse runs over the Statement Execution API.
//!
//! Every name in it was checked by [`crate::DatabricksTable`] or
//! [`crate::quote_column`]. Values that come from the stream (cursor,
//! identity, stream, generation) are written as `decode(X'<hex>', 'UTF-8')`:
//! hex digits need no escaping. The commit id is hex already.
//!
//! The API takes no id of the client's, so a request whose answer was lost
//! may run twice; every statement here is safe to run again. The publish
//! checks the log inside its transaction, the load replaces the stage in
//! one statement, and the head is created with its row in one statement.

use std::fmt::Write as _;

use dexaflow_engine_core::{CommitId, Error, Expected, LoadMode};
use dexaflow_sink_warehouse::{Publish, Tables};

use crate::{DatabricksTable, quote_column};

/// The message the publish raises when the precondition does not hold.
pub(crate) const CONFLICT: &str = "dexaflow-conflict";

/// The message the publish raises when the head table is not one row.
pub(crate) const BAD_HEAD: &str = "dexaflow-head-is-not-one-row";

/// The message the publish raises when the log already has the commit.
pub(crate) const ALREADY_APPLIED: &str = "dexaflow-already-applied";

/// The table property that turns on catalog commits, which a table written
/// in a multi statement transaction needs.
pub(crate) const CATALOG_MANAGED: &str = "'delta.feature.catalogManaged' = 'supported'";

type T = Tables<DatabricksTable>;

/// A string value as SQL that needs no escaping.
pub(crate) fn text(value: &str) -> String {
    use std::fmt::Write as _;
    let hex = value.bytes().fold(String::new(), |mut out, b| {
        let _ = write!(out, "{b:02X}");
        out
    });
    format!("decode(X'{hex}', 'UTF-8')")
}

fn commit(id: &CommitId) -> String {
    format!("'{id}'")
}

/// `statement` with a comment that names it, for the query history.
pub(crate) fn tagged(id: &str, statement: &str) -> String {
    // Statement ids are made of a kind, hex and digits.
    format!("/* {id} */ {statement}")
}

pub(crate) fn head(t: &T) -> String {
    format!("SELECT commit_id, `cursor`, identity FROM {}", t.head.sql())
}

pub(crate) fn committed(t: &T, id: &CommitId) -> String {
    format!(
        "SELECT COUNT(*) FROM {} WHERE commit_id = {}",
        t.log.sql(),
        commit(id)
    )
}

/// The columns of `table` and their types, in order; no rows when the
/// table does not exist.
pub(crate) fn columns(table: &DatabricksTable) -> String {
    use dexaflow_sink_warehouse::TableName as _;
    format!(
        "SELECT column_name, data_type FROM `{}`.information_schema.columns \
         WHERE table_schema = {} AND table_name = {} ORDER BY ordinal_position",
        table.catalog(),
        text(table.schema()),
        text(table.table())
    )
}

/// What Delta records about `table`, `tableFeatures` among it.
pub(crate) fn detail(table: &DatabricksTable) -> String {
    format!("DESCRIBE DETAIL {}", table.sql())
}

/// Refuses a staged URI that a plain literal could not hold.
pub(crate) fn check_uri(uri: &str) -> Result<(), Error> {
    if uri.is_empty()
        || !uri.contains("://")
        || uri
            .chars()
            .any(|c| !(c.is_ascii_alphanumeric() || matches!(c, '/' | '_' | '-' | '.' | '=' | ':')))
    {
        return Err(Error::Invalid(format!(
            "staged file {uri:?} cannot be named in a Databricks statement"
        )));
    }
    Ok(())
}

/// The longest directory every one of `uris` is under.
pub(crate) fn common_dir(uris: &[String]) -> String {
    let Some(first) = uris.first() else {
        return String::new();
    };
    let mut dir = first.rsplit_once('/').map_or("", |(d, _)| d).to_owned();
    for u in &uris[1..] {
        while !u.starts_with(&format!("{dir}/")) {
            match dir.rsplit_once('/') {
                Some((d, _)) => dir = d.to_owned(),
                None => return String::new(),
            }
        }
    }
    dir
}

/// Replaces `stage` with the rows of the staged files at `uris`, in one
/// statement, so two loads that race leave the files' rows once. The
/// files are read from their common directory and kept by path: the
/// directory may hold files of other attempts.
///
/// # Errors
///
/// [`Error::Invalid`] when a URI cannot be named or the files share no
/// directory.
pub(crate) fn load(stage: &DatabricksTable, uris: &[String]) -> Result<String, Error> {
    for u in uris {
        check_uri(u)?;
    }
    let dir = common_dir(uris);
    // A directory below the bucket: a bucket's root would read everything.
    let below_bucket = dir
        .split_once("://")
        .is_some_and(|(_, rest)| rest.trim_end_matches('/').contains('/'));
    if !below_bucket {
        return Err(Error::Invalid(
            "the staged files share no directory to read them from".into(),
        ));
    }
    let list = uris
        .iter()
        .map(|u| format!("'{u}'"))
        .collect::<Vec<_>>()
        .join(", ");
    Ok(format!(
        "CREATE OR REPLACE TABLE {} AS SELECT * FROM read_files('{dir}/', format => 'parquet', \
         recursiveFileLookup => 'true') WHERE _metadata.file_path IN ({list})",
        stage.sql()
    ))
}

pub(crate) fn count(table: &DatabricksTable) -> String {
    format!("SELECT COUNT(*) FROM {}", table.sql())
}

/// Creates the head (with its one row, in one statement) and the log when
/// missing, and the target with the stage's columns, clustered by
/// `cluster` when the sink creates it. Every table the publish writes has
/// catalog commits.
///
/// # Errors
///
/// When a clustering column cannot be quoted.
pub(crate) fn prepare(
    t: &T,
    stage: Option<&DatabricksTable>,
    cluster: &[String],
) -> Result<String, Error> {
    let mut s = format!(
        "BEGIN\n\
         \x20 CREATE TABLE IF NOT EXISTS {head} TBLPROPERTIES ({CATALOG_MANAGED}) AS SELECT \
         CAST(NULL AS STRING) AS commit_id, CAST(NULL AS STRING) AS `cursor`, \
         CAST(NULL AS STRING) AS identity, CAST(NULL AS TIMESTAMP) AS published_at;\n\
         \x20 CREATE TABLE IF NOT EXISTS {log} (commit_id STRING NOT NULL, stream STRING NOT NULL, \
         generation STRING NOT NULL, `cursor` STRING, row_count BIGINT NOT NULL, \
         published_at TIMESTAMP NOT NULL) TBLPROPERTIES ({CATALOG_MANAGED});\n",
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
            "\x20 CREATE TABLE IF NOT EXISTS {}{clause} TBLPROPERTIES ({CATALOG_MANAGED}) \
             AS SELECT * FROM {} WHERE FALSE;",
            t.target.sql(),
            stage.sql()
        );
    }
    s.push_str("END");
    Ok(s)
}

pub(crate) fn drop_table(t: &DatabricksTable) -> String {
    format!("DROP TABLE IF EXISTS {}", t.sql())
}

fn check(expected: &Expected) -> String {
    match expected {
        Expected::Cursor(Some(c)) => format!("`cursor` = {}", text(&c.0)),
        Expected::Cursor(None) => "`cursor` IS NULL".to_owned(),
        Expected::Replaces(Some(id)) => format!("commit_id = {}", commit(id)),
        Expected::Replaces(None) => "commit_id IS NULL".to_owned(),
    }
}

fn signal(message: &str) -> String {
    format!("SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = '{message}'")
}

/// The publish transaction (ADR 0127 item 6) as one `BEGIN ATOMIC` block,
/// which commits when it ends and rolls back on any error. A commit the
/// log already has, a head that is not one row and a precondition that
/// does not hold each end the block with an error of their own. Two
/// publishes that race both write the head, so the second to commit fails
/// on the conflict and its retry finds the precondition gone.
///
/// # Errors
///
/// When a column name cannot be quoted.
pub(crate) fn publish(p: &Publish<DatabricksTable>) -> Result<String, Error> {
    let t = &p.tables;
    let cursor = p
        .cursor_to
        .as_ref()
        .map_or_else(|| "NULL".to_owned(), |c| text(&c.0));
    // Serializing names and an enum cannot fail.
    let identity = text(&serde_json::to_string(&p.identity).unwrap_or_default());
    let mut s = format!(
        "BEGIN ATOMIC\n\
         \x20 IF (SELECT COUNT(*) FROM {log} WHERE commit_id = {id}) > 0 THEN\n\
         \x20   {already};\n\
         \x20 END IF;\n\
         \x20 IF (SELECT COUNT(*) FROM {head}) != 1 THEN\n\
         \x20   {bad_head};\n\
         \x20 END IF;\n\
         \x20 IF (SELECT COUNT(*) FROM {head} WHERE {check}) != 1 THEN\n\
         \x20   {conflict};\n\
         \x20 END IF;\n\
         \x20 UPDATE {head} SET commit_id = {id}, `cursor` = {cursor}, identity = {identity}, \
         published_at = current_timestamp();\n",
        log = t.log.sql(),
        head = t.head.sql(),
        id = commit(&p.commit_id),
        check = check(&p.expected),
        already = signal(ALREADY_APPLIED),
        bad_head = signal(BAD_HEAD),
        conflict = signal(CONFLICT),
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
        "\x20 INSERT INTO {log} (commit_id, stream, generation, `cursor`, row_count, published_at) \
         VALUES ({id}, {stream}, {generation}, {cursor}, {rows}, current_timestamp());\n\
         END",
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
        Tables::of(DatabricksTable::parse("main.raw.orders").unwrap()).unwrap()
    }

    fn publish_of(mode: LoadMode, expected: Expected, stage: bool) -> Publish<DatabricksTable> {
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

    #[test]
    fn values_are_hex() {
        assert_eq!(text("a'"), "decode(X'6127', 'UTF-8')");
        let s = publish(&publish_of(
            LoadMode::Append,
            Expected::Cursor(Some(Cursor("x'y".into()))),
            true,
        ))
        .unwrap();
        assert!(
            !s.contains("it's") && !s.contains("x'y") && !s.contains("g'1"),
            "{s}"
        );
        assert!(
            s.contains(&format!("WHERE `cursor` = {}", text("x'y"))),
            "{s}"
        );
        assert!(
            s.contains(&text("it's 9")) && s.contains(&text("g'1")),
            "{s}"
        );
        assert_eq!(
            tagged("dexaflow_load_x_1_2_0", "SELECT 1"),
            "/* dexaflow_load_x_1_2_0 */ SELECT 1"
        );
    }

    #[test]
    fn an_append_checks_the_log_head_and_precondition_then_writes() {
        let s = publish(&publish_of(
            LoadMode::Append,
            Expected::Replaces(None),
            true,
        ))
        .unwrap();
        let log = "`main`.`raw`.`_dexaflow_orders_log`";
        let head = "`main`.`raw`.`_dexaflow_orders_head`";
        let at = |needle: &str| s.find(needle).unwrap_or_else(|| panic!("{needle} in {s}"));
        let already = at(&format!(
            "IF (SELECT COUNT(*) FROM {log} WHERE commit_id = '{}') > 0 THEN\n    SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'dexaflow-already-applied';",
            "c".repeat(64)
        ));
        let bad = at(&format!(
            "IF (SELECT COUNT(*) FROM {head}) != 1 THEN\n    SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'dexaflow-head-is-not-one-row';"
        ));
        let conflict = at(&format!(
            "IF (SELECT COUNT(*) FROM {head} WHERE commit_id IS NULL) != 1 THEN\n    SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'dexaflow-conflict';"
        ));
        let update = at(&format!(
            "UPDATE {head} SET commit_id = '{}'",
            "c".repeat(64)
        ));
        let insert = at(
            "INSERT INTO `main`.`raw`.`orders` (`id`, `Total`) SELECT `id`, `Total` FROM `main`.`raw`.`_dexaflow_orders_stage_",
        );
        let logged = at(&format!("INSERT INTO {log} (commit_id"));
        assert!(
            s.starts_with("BEGIN ATOMIC\n") && s.ends_with("\nEND"),
            "{s}"
        );
        assert!(
            already < bad
                && bad < conflict
                && conflict < update
                && update < insert
                && insert < logged
        );
        assert!(!s.contains("DELETE FROM"), "{s}");
        assert!(s.contains(", 3, current_timestamp());"), "{s}");
    }

    #[test]
    fn a_replace_deletes_the_target_inside_the_block() {
        let s = publish(&publish_of(
            LoadMode::Replace,
            Expected::Replaces(Some(CommitId::parse(&"d".repeat(64)).unwrap())),
            true,
        ))
        .unwrap();
        let del = s.find("DELETE FROM `main`.`raw`.`orders`;").unwrap();
        assert!(
            s.find("UPDATE").unwrap() < del
                && del < s.find("INSERT INTO `main`.`raw`.`orders`").unwrap()
        );
        assert!(
            s.contains(&format!("WHERE commit_id = '{}') != 1", "d".repeat(64))),
            "{s}"
        );
    }

    #[test]
    fn a_generation_without_rows_moves_the_head_only() {
        let s = publish(&publish_of(LoadMode::Append, Expected::Cursor(None), false)).unwrap();
        assert!(!s.contains("INSERT INTO `main`.`raw`.`orders`"), "{s}");
        assert!(s.contains("WHERE `cursor` IS NULL) != 1"), "{s}");
        let mut p = publish_of(LoadMode::Append, Expected::Cursor(None), true);
        p.columns.push("a b".into());
        assert!(publish(&p).is_err());
    }

    #[test]
    fn prepare_creates_the_head_with_its_row_and_catalog_commits() {
        let t = tables();
        let stage = t.stage(&CommitId::parse(&"e".repeat(64)).unwrap()).unwrap();
        let s = prepare(&t, Some(&stage), &["region".into(), "Day".into()]).unwrap();
        assert!(s.contains("CREATE TABLE IF NOT EXISTS `main`.`raw`.`_dexaflow_orders_head` TBLPROPERTIES ('delta.feature.catalogManaged' = 'supported') AS SELECT CAST(NULL AS STRING) AS commit_id"), "{s}");
        assert!(s.contains("CREATE TABLE IF NOT EXISTS `main`.`raw`.`_dexaflow_orders_log` (commit_id STRING NOT NULL"), "{s}");
        assert!(s.contains("CREATE TABLE IF NOT EXISTS `main`.`raw`.`orders` CLUSTER BY (`region`, `Day`) TBLPROPERTIES ('delta.feature.catalogManaged' = 'supported') AS SELECT * FROM"), "{s}");
        assert!(!s.contains("INSERT"), "{s}");
        assert_eq!(s.matches("catalogManaged").count(), 3);
        let bare = prepare(&t, None, &[]).unwrap();
        assert!(!bare.contains("`main`.`raw`.`orders`"), "{bare}");
        assert!(bare.starts_with("BEGIN\n") && bare.ends_with("END"));
        assert!(prepare(&t, Some(&stage), &["a b".into()]).is_err());
    }

    #[test]
    fn load_reads_the_files_by_path_from_their_directory() {
        let t = tables();
        let stage = t.stage(&CommitId::parse(&"e".repeat(64)).unwrap()).unwrap();
        let uris = vec![
            "s3://b/stage/t/g1/a-1/part-0.parquet".to_owned(),
            "s3://b/stage/t/g1/a-2/part-0.parquet".to_owned(),
        ];
        let s = load(&stage, &uris).unwrap();
        assert!(s.starts_with(&format!("CREATE OR REPLACE TABLE {} AS SELECT * FROM read_files('s3://b/stage/t/g1/', format => 'parquet', recursiveFileLookup => 'true') WHERE _metadata.file_path IN ('s3://b/stage/t/g1/a-1/part-0.parquet', 's3://b/stage/t/g1/a-2/part-0.parquet')", stage.sql())), "{s}");
        assert_eq!(common_dir(&uris[..1]), "s3://b/stage/t/g1/a-1");
        assert_eq!(common_dir(&[]), "");
        assert_eq!(
            common_dir(&["s3://b/x/y.parquet".into(), "s3://b/xy/z.parquet".into()]),
            "s3://b"
        );
        assert!(
            load(
                &stage,
                &["s3://a/x.parquet".into(), "gs://b/y.parquet".into()]
            )
            .is_err()
        );
        assert!(
            load(&stage, &["s3://b/x.parquet".into()]).is_err(),
            "a bucket root is no directory"
        );
        assert!(load(&stage, &["noscheme/x.parquet".into()]).is_err());
        for bad in [
            "",
            "s3://b/a'b.parquet",
            "s3://b/a b.parquet",
            "/local/x.parquet",
        ] {
            assert!(check_uri(bad).is_err(), "{bad}");
        }
        assert!(
            check_uri("abfss://c@acct.dfs.core.windows.net/p/x.parquet").is_err(),
            "@ is not taken yet"
        );
        assert!(check_uri("gs://b/t/gen=1/part-0.parquet").is_ok());
    }

    #[test]
    fn the_small_statements() {
        let t = tables();
        assert_eq!(
            head(&t),
            "SELECT commit_id, `cursor`, identity FROM `main`.`raw`.`_dexaflow_orders_head`"
        );
        assert_eq!(
            committed(&t, &CommitId::parse(&"b".repeat(64)).unwrap()),
            format!(
                "SELECT COUNT(*) FROM `main`.`raw`.`_dexaflow_orders_log` WHERE commit_id = '{}'",
                "b".repeat(64)
            )
        );
        assert_eq!(
            columns(&t.target),
            "SELECT column_name, data_type FROM `main`.information_schema.columns WHERE table_schema = decode(X'726177', 'UTF-8') AND table_name = decode(X'6F7264657273', 'UTF-8') ORDER BY ordinal_position"
        );
        assert_eq!(detail(&t.target), "DESCRIBE DETAIL `main`.`raw`.`orders`");
        assert_eq!(
            count(&t.target),
            "SELECT COUNT(*) FROM `main`.`raw`.`orders`"
        );
        assert_eq!(
            drop_table(&t.target),
            "DROP TABLE IF EXISTS `main`.`raw`.`orders`"
        );
    }
}
