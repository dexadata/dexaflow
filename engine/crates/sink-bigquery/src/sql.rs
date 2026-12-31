//! The GoogleSQL the REST warehouse runs. Every name in it was checked by
//! [`crate::TableId`] or [`crate::quote_column`]; every value that comes
//! from the stream (commit id, cursor, generation) is a query parameter.

use std::fmt::Write as _;

use dexaflow_engine_core::{Error, Expected, LoadMode};

use crate::warehouse::{Granularity, HeadWrite, Layout, Publish, Tables, TimeType};
use crate::{TableId, quote_column};

/// The message the publish raises when the precondition does not hold.
pub(crate) const CONFLICT: &str = "dexaflow-conflict";

/// The message the publish raises when the head table is not one row.
pub(crate) const BAD_HEAD: &str = "dexaflow-head-is-not-one-row";

/// How long an unpublished stage table lives.
pub(crate) const STAGE_DAYS: u32 = 7;

pub(crate) fn head(t: &Tables) -> String {
    format!("SELECT commit_id, cursor, identity FROM {}", t.head.sql())
}

pub(crate) fn committed(t: &Tables) -> String {
    format!(
        "SELECT COUNT(*) FROM {} WHERE commit_id = @commit_id",
        t.log.sql()
    )
}

/// Creates the head (with its one row) and the log when missing, and the
/// target with the stage's schema. None of them may expire: a head or log
/// that a dataset's default expiration removed would replan from nothing
/// and load every row again, so their expiration is cleared on every
/// prepare; the target is created without one (`LIKE` would otherwise copy
/// the stage's options).
pub(crate) fn prepare(
    t: &Tables,
    stage: Option<&TableId>,
    layout: &Layout,
) -> Result<String, Error> {
    let mut s = format!(
        "CREATE TABLE IF NOT EXISTS {head} AS SELECT CAST(NULL AS STRING) AS commit_id, \
         CAST(NULL AS STRING) AS cursor, CAST(NULL AS STRING) AS identity, \
         CAST(NULL AS TIMESTAMP) AS published_at;\n\
         CREATE TABLE IF NOT EXISTS {log} (commit_id STRING NOT NULL, stream STRING NOT NULL, \
         generation STRING NOT NULL, cursor STRING, row_count INT64 NOT NULL, \
         published_at TIMESTAMP NOT NULL);\n\
         ALTER TABLE {head} SET OPTIONS (expiration_timestamp = NULL);\n\
         ALTER TABLE {log} SET OPTIONS (expiration_timestamp = NULL);",
        head = t.head.sql(),
        log = t.log.sql()
    );
    if let Some(stage) = stage {
        // The stage gets its expiration after the target was made from it.
        let create = if layout.is_empty() {
            format!(
                "CREATE TABLE IF NOT EXISTS {} LIKE {} OPTIONS (expiration_timestamp = NULL)",
                t.target.sql(),
                stage.sql()
            )
        } else {
            // LIKE takes no layout of its own; an empty select of the stage
            // gives the columns and their types.
            format!(
                "CREATE TABLE IF NOT EXISTS {}{} OPTIONS (expiration_timestamp = NULL) \
                 AS SELECT * FROM {} WHERE FALSE",
                t.target.sql(),
                layout_clauses(layout)?,
                stage.sql()
            )
        };
        let _ = write!(s, "\n{create};\n{};", expire_stage(stage));
    }
    Ok(s)
}

/// ` PARTITION BY ... CLUSTER BY ...` for a non-empty layout.
fn layout_clauses(layout: &Layout) -> Result<String, Error> {
    let mut s = String::new();
    if let Some(p) = &layout.partition {
        let col = quote_column(&p.field)?;
        let unit = p.granularity.name();
        let expr = match (p.kind, p.granularity) {
            (TimeType::Date, Granularity::Hour) => {
                return Err(Error::Invalid(format!(
                    "partition_by {}: a DATE column has no hour partitions",
                    p.field
                )));
            }
            (TimeType::Date, Granularity::Day) => col,
            (TimeType::Date, _) => format!("DATE_TRUNC({col}, {unit})"),
            (TimeType::Timestamp, _) => format!("TIMESTAMP_TRUNC({col}, {unit})"),
            (TimeType::Datetime, _) => format!("DATETIME_TRUNC({col}, {unit})"),
        };
        let _ = write!(s, " PARTITION BY {expr}");
    }
    if !layout.cluster.is_empty() {
        let cols = layout
            .cluster
            .iter()
            .map(|c| quote_column(c))
            .collect::<Result<Vec<_>, _>>()?;
        let _ = write!(s, " CLUSTER BY {}", cols.join(", "));
    }
    Ok(s)
}

pub(crate) fn expire_stage(stage: &TableId) -> String {
    format!(
        "ALTER TABLE {} SET OPTIONS (expiration_timestamp = \
         TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL {STAGE_DAYS} DAY))",
        stage.sql()
    )
}

pub(crate) fn drop_table(t: &TableId) -> String {
    format!("DROP TABLE IF EXISTS {}", t.sql())
}

fn check(expected: &Expected) -> &'static str {
    match expected {
        Expected::Cursor(Some(_)) => "cursor = @expected",
        Expected::Cursor(None) => "cursor IS NULL",
        Expected::Replaces(Some(_)) => "commit_id = @expected",
        Expected::Replaces(None) => "commit_id IS NULL",
    }
}

/// The publish transaction (ADR 0127 item 6). Its last statement's single
/// value is `applied` or `already_applied`.
///
/// # Errors
///
/// When a column name cannot be quoted.
pub(crate) fn publish(p: &Publish) -> Result<String, dexaflow_engine_core::Error> {
    let t = &p.tables;
    let cursor = if p.cursor_to.is_some() {
        "@cursor_to"
    } else {
        "CAST(NULL AS STRING)"
    };
    // The head is updated first: the statement that checks the
    // precondition is the one that changes the head, and it takes the
    // head's table lock at the start of the transaction, so a concurrent
    // publish of the same target conflicts before it writes anything.
    let mut s = format!(
        "BEGIN TRANSACTION;\n\
         IF EXISTS (SELECT 1 FROM {log} WHERE commit_id = @commit_id) THEN\n\
         \x20 COMMIT TRANSACTION;\n\
         \x20 SELECT 'already_applied' AS outcome;\n\
         \x20 RETURN;\n\
         END IF;\n\
         IF (SELECT COUNT(*) FROM {head}) != 1 THEN\n\
         \x20 ROLLBACK TRANSACTION;\n\
         \x20 RAISE USING MESSAGE = '{BAD_HEAD}';\n\
         END IF;\n\
         UPDATE {head} SET commit_id = @commit_id, cursor = {cursor}, identity = @identity, \
         published_at = CURRENT_TIMESTAMP() WHERE {check};\n\
         IF @@row_count != 1 THEN\n\
         \x20 ROLLBACK TRANSACTION;\n\
         \x20 RAISE USING MESSAGE = '{CONFLICT}';\n\
         END IF;\n",
        log = t.log.sql(),
        head = t.head.sql(),
        check = check(&p.expected),
    );
    if p.mode == LoadMode::Replace {
        let _ = writeln!(s, "DELETE FROM {} WHERE TRUE;", t.target.sql());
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
            "INSERT INTO {} ({cols}) SELECT {cols} FROM {};",
            t.target.sql(),
            stage.sql()
        );
    }
    let _ = write!(
        s,
        "INSERT INTO {log} (commit_id, stream, generation, cursor, row_count, published_at) \
         VALUES (@commit_id, @stream, @generation, {cursor}, @rows, CURRENT_TIMESTAMP());\n\
         COMMIT TRANSACTION;\n\
         SELECT 'applied' AS outcome;",
        log = t.log.sql(),
    );
    Ok(s)
}

/// The named parameters of [`publish`]: `(name, type, value)`.
pub(crate) fn publish_params(p: &Publish) -> Vec<(&'static str, &'static str, String)> {
    let mut v = vec![
        ("commit_id", "STRING", p.commit_id.to_string()),
        // Serializing names and an enum cannot fail.
        (
            "identity",
            "STRING",
            serde_json::to_string(&p.identity).unwrap_or_default(),
        ),
        ("stream", "STRING", p.stream.clone()),
        ("generation", "STRING", p.generation.clone()),
        ("rows", "INT64", p.rows.to_string()),
    ];
    match &p.expected {
        Expected::Cursor(Some(c)) => v.push(("expected", "STRING", c.0.clone())),
        Expected::Replaces(Some(id)) => v.push(("expected", "STRING", id.to_string())),
        Expected::Cursor(None) | Expected::Replaces(None) => {}
    }
    if let Some(c) = &p.cursor_to {
        v.push(("cursor_to", "STRING", c.0.clone()));
    }
    v
}

/// The message the stream head write raises when the row has another
/// version or a newer epoch.
pub(crate) const HEAD_CONFLICT: &str = "dexaflow-stream-head-conflict";

/// Reads the stream head row.
pub(crate) fn stream_head(table: &TableId) -> String {
    format!("SELECT head, version, epoch FROM {}", table.sql())
}

/// The conditional write of a stream head row. The first write creates
/// the table, outside the transaction (BigQuery runs no DDL inside one);
/// later writes run no DDL at all, since BigQuery allows five metadata
/// updates per table every ten seconds. Inside the transaction, a write
/// already stored answers `already_applied`, and any other row than the
/// one read raises [`HEAD_CONFLICT`]. Its last statement's single value is
/// `applied` or `already_applied`.
pub(crate) fn replace_stream_head(w: &HeadWrite) -> String {
    let t = w.table.sql();
    let (create, change) = if w.found.is_some() {
        (
            String::new(),
            format!(
                "UPDATE {t} SET head = @head, version = @version, epoch = @epoch, \
                 written_at = CURRENT_TIMESTAMP() WHERE version = @found AND epoch <= @epoch;\n\
                 IF @@row_count != 1 THEN\n\
                 \x20 ROLLBACK TRANSACTION;\n\
                 \x20 RAISE USING MESSAGE = '{HEAD_CONFLICT}';\n\
                 END IF;\n"
            ),
        )
    } else {
        (
            format!(
                "CREATE TABLE IF NOT EXISTS {t} (head STRING NOT NULL, version INT64 NOT NULL, \
                 epoch INT64 NOT NULL, written_at TIMESTAMP NOT NULL) \
                 OPTIONS (expiration_timestamp = NULL);\n\
                 ALTER TABLE {t} SET OPTIONS (expiration_timestamp = NULL);\n"
            ),
            format!(
                "IF (SELECT COUNT(*) FROM {t}) != 0 THEN\n\
                 \x20 ROLLBACK TRANSACTION;\n\
                 \x20 RAISE USING MESSAGE = '{HEAD_CONFLICT}';\n\
                 END IF;\n\
                 INSERT INTO {t} (head, version, epoch, written_at) \
                 VALUES (@head, @version, @epoch, CURRENT_TIMESTAMP());\n"
            ),
        )
    };
    format!(
        "{create}BEGIN TRANSACTION;\n\
         IF EXISTS (SELECT 1 FROM {t} WHERE version = @version AND head = @head) THEN\n\
         \x20 COMMIT TRANSACTION;\n\
         \x20 SELECT 'already_applied' AS outcome;\n\
         \x20 RETURN;\n\
         END IF;\n\
         {change}\
         IF (SELECT COUNT(*) FROM {t}) != 1 THEN\n\
         \x20 ROLLBACK TRANSACTION;\n\
         \x20 RAISE USING MESSAGE = '{BAD_HEAD}';\n\
         END IF;\n\
         COMMIT TRANSACTION;\n\
         SELECT 'applied' AS outcome;"
    )
}

/// The named parameters of [`replace_stream_head`].
pub(crate) fn replace_stream_head_params(
    w: &HeadWrite,
) -> Vec<(&'static str, &'static str, String)> {
    let mut v = vec![
        ("head", "STRING", w.head.clone()),
        ("version", "INT64", w.version.to_string()),
        ("epoch", "INT64", w.epoch.to_string()),
    ];
    if let Some(f) = w.found {
        v.push(("found", "INT64", f.to_string()));
    }
    v
}

#[cfg(test)]
mod tests {
    use dexaflow_engine_core::{CommitId, Cursor};

    use super::*;

    fn tables() -> Tables {
        Tables::of(TableId::new("p", "d", "t").unwrap()).unwrap()
    }

    fn publish_of(mode: LoadMode, expected: Expected, stage: bool) -> Publish {
        let t = tables();
        let id = CommitId::parse(&"c".repeat(64)).unwrap();
        Publish {
            stage: stage.then(|| t.stage(&id).unwrap()),
            tables: t,
            columns: vec!["id".into(), "order total".into()],
            mode,
            expected,
            commit_id: id,
            cursor_to: Some(Cursor(r#"{"type":"integer","value":9}"#.into())),
            identity: dexaflow_engine_core::StreamIdentity {
                stream: dexaflow_engine_core::StreamRef::new("a", "b", "c").unwrap(),
                mode,
                cursor_column: Some("id".into()),
                capture: dexaflow_engine_core::Capture::Cursor,
                unique_key: Vec::new(),
            },
            stream: "a/b/c".into(),
            generation: "g".into(),
            rows: 3,
        }
    }

    #[test]
    fn an_incremental_append_checks_the_cursor_and_inserts_by_name() {
        let p = publish_of(
            LoadMode::Append,
            Expected::Cursor(Some(Cursor("x".into()))),
            true,
        );
        let sql = publish(&p).unwrap();
        let stage = "`p.d._dexaflow_t_stage_cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc`";
        assert_eq!(
            sql,
            format!(
                "BEGIN TRANSACTION;
IF EXISTS (SELECT 1 FROM `p.d._dexaflow_t_log` WHERE commit_id = @commit_id) THEN
  COMMIT TRANSACTION;
  SELECT 'already_applied' AS outcome;
  RETURN;
END IF;
IF (SELECT COUNT(*) FROM `p.d._dexaflow_t_head`) != 1 THEN
  ROLLBACK TRANSACTION;
  RAISE USING MESSAGE = 'dexaflow-head-is-not-one-row';
END IF;
UPDATE `p.d._dexaflow_t_head` SET commit_id = @commit_id, cursor = @cursor_to, identity = @identity, published_at = CURRENT_TIMESTAMP() WHERE cursor = @expected;
IF @@row_count != 1 THEN
  ROLLBACK TRANSACTION;
  RAISE USING MESSAGE = 'dexaflow-conflict';
END IF;
INSERT INTO `p.d.t` (`id`, `order total`) SELECT `id`, `order total` FROM {stage};
INSERT INTO `p.d._dexaflow_t_log` (commit_id, stream, generation, cursor, row_count, published_at) VALUES (@commit_id, @stream, @generation, @cursor_to, @rows, CURRENT_TIMESTAMP());
COMMIT TRANSACTION;
SELECT 'applied' AS outcome;"
            )
        );
        let params = publish_params(&p);
        assert!(params.contains(&("expected", "STRING", "x".into())));
        assert!(params.contains(&("rows", "INT64", "3".into())));
        assert!(params.contains(&(
            "cursor_to",
            "STRING",
            r#"{"type":"integer","value":9}"#.into()
        )));
    }

    #[test]
    fn a_replace_deletes_in_the_same_transaction_and_checks_the_last_commit() {
        let mut p = publish_of(LoadMode::Replace, Expected::Replaces(None), true);
        p.cursor_to = None;
        let sql = publish(&p).unwrap();
        assert!(sql.contains("WHERE commit_id IS NULL;"), "{sql}");
        let update = sql.find("UPDATE `p.d._dexaflow_t_head`").unwrap();
        let delete = sql.find("DELETE FROM `p.d.t` WHERE TRUE;").unwrap();
        let insert = sql.find("INSERT INTO `p.d.t`").unwrap();
        let commit = sql.rfind("COMMIT TRANSACTION").unwrap();
        assert!(
            update < delete && delete < insert && insert < commit,
            "{sql}"
        );
        assert!(sql.contains("cursor = CAST(NULL AS STRING)"), "{sql}");
        let params = publish_params(&p);
        assert!(
            params
                .iter()
                .all(|(n, _, _)| *n != "expected" && *n != "cursor_to")
        );
    }

    #[test]
    fn a_generation_without_rows_moves_only_the_head() {
        let p = publish_of(LoadMode::Append, Expected::Cursor(None), false);
        let sql = publish(&p).unwrap();
        assert!(!sql.contains("INSERT INTO `p.d.t`"), "{sql}");
        assert!(sql.contains("WHERE cursor IS NULL;"), "{sql}");
        let mut p = publish_of(
            LoadMode::Replace,
            Expected::Replaces(Some(CommitId::parse(&"e".repeat(64)).unwrap())),
            false,
        );
        p.columns.clear();
        let sql = publish(&p).unwrap();
        assert!(sql.contains("DELETE FROM `p.d.t` WHERE TRUE;"), "{sql}");
        assert!(sql.contains("WHERE commit_id = @expected;"), "{sql}");
        assert!(publish_params(&p).contains(&("expected", "STRING", "e".repeat(64))));
    }

    #[test]
    fn a_column_that_cannot_be_quoted_is_refused() {
        let mut p = publish_of(LoadMode::Append, Expected::Cursor(None), true);
        p.columns.push("a`b".into());
        assert!(publish(&p).is_err());
    }

    #[test]
    fn preparation_creates_the_head_with_its_one_row_and_the_target_like_the_stage() {
        let t = tables();
        let stage = t.stage(&CommitId::parse(&"a".repeat(64)).unwrap()).unwrap();
        let sql = prepare(&t, Some(&stage), &Layout::default()).unwrap();
        assert!(
            sql.starts_with("CREATE TABLE IF NOT EXISTS `p.d._dexaflow_t_head` AS SELECT"),
            "{sql}"
        );
        assert!(sql.contains("CREATE TABLE IF NOT EXISTS `p.d._dexaflow_t_log` ("));
        assert!(sql.ends_with(&format!(
            "CREATE TABLE IF NOT EXISTS `p.d.t` LIKE {} OPTIONS (expiration_timestamp = NULL);\n{};",
            stage.sql(),
            expire_stage(&stage)
        )));
        assert!(sql.contains(
            "ALTER TABLE `p.d._dexaflow_t_head` SET OPTIONS (expiration_timestamp = NULL);"
        ));
        assert!(sql.contains(
            "ALTER TABLE `p.d._dexaflow_t_log` SET OPTIONS (expiration_timestamp = NULL);"
        ));
        assert!(
            !prepare(&t, None, &Layout::default())
                .unwrap()
                .contains("LIKE")
        );
        assert_eq!(
            head(&t),
            "SELECT commit_id, cursor, identity FROM `p.d._dexaflow_t_head`"
        );
        assert_eq!(
            committed(&t),
            "SELECT COUNT(*) FROM `p.d._dexaflow_t_log` WHERE commit_id = @commit_id"
        );
        assert_eq!(
            drop_table(&stage),
            format!("DROP TABLE IF EXISTS {}", stage.sql())
        );
        assert!(expire_stage(&stage).contains("INTERVAL 7 DAY"));
    }

    fn layout(field: &str, kind: TimeType, granularity: Granularity, cluster: &[&str]) -> Layout {
        Layout {
            partition: Some(crate::Partition {
                field: field.into(),
                kind,
                granularity,
            }),
            cluster: cluster.iter().map(|c| (*c).to_owned()).collect(),
        }
    }

    #[test]
    fn a_layout_creates_the_target_partitioned_and_clustered() {
        let t = tables();
        let stage = t.stage(&CommitId::parse(&"a".repeat(64)).unwrap()).unwrap();
        let sql = prepare(
            &t,
            Some(&stage),
            &layout(
                "at",
                TimeType::Timestamp,
                Granularity::Day,
                &["customer id", "id"],
            ),
        )
        .unwrap();
        assert!(
            sql.ends_with(&format!(
                "CREATE TABLE IF NOT EXISTS `p.d.t` PARTITION BY TIMESTAMP_TRUNC(`at`, DAY) \
                 CLUSTER BY `customer id`, `id` OPTIONS (expiration_timestamp = NULL) \
                 AS SELECT * FROM {} WHERE FALSE;\n{};",
                stage.sql(),
                expire_stage(&stage)
            )),
            "{sql}"
        );
        let only_cluster = Layout {
            partition: None,
            cluster: vec!["id".into()],
        };
        let sql = prepare(&t, Some(&stage), &only_cluster).unwrap();
        assert!(sql.contains("`p.d.t` CLUSTER BY `id` OPTIONS"), "{sql}");
        assert!(!sql.contains("PARTITION BY"), "{sql}");
    }

    #[test]
    fn each_time_type_partitions_by_its_own_expression() {
        let t = tables();
        let stage = t.stage(&CommitId::parse(&"a".repeat(64)).unwrap()).unwrap();
        for (kind, g, want) in [
            (TimeType::Date, Granularity::Day, "PARTITION BY `d` OPTIONS"),
            (
                TimeType::Date,
                Granularity::Month,
                "PARTITION BY DATE_TRUNC(`d`, MONTH)",
            ),
            (
                TimeType::Date,
                Granularity::Year,
                "PARTITION BY DATE_TRUNC(`d`, YEAR)",
            ),
            (
                TimeType::Timestamp,
                Granularity::Hour,
                "PARTITION BY TIMESTAMP_TRUNC(`d`, HOUR)",
            ),
            (
                TimeType::Datetime,
                Granularity::Month,
                "PARTITION BY DATETIME_TRUNC(`d`, MONTH)",
            ),
        ] {
            let sql = prepare(&t, Some(&stage), &layout("d", kind, g, &[])).unwrap();
            assert!(sql.contains(want), "{kind:?} {g:?}: {sql}");
        }
        let err = prepare(
            &t,
            Some(&stage),
            &layout("d", TimeType::Date, Granularity::Hour, &[]),
        );
        assert!(matches!(err, Err(Error::Invalid(_))), "{err:?}");
        let err = prepare(
            &t,
            Some(&stage),
            &layout("a`b", TimeType::Date, Granularity::Day, &[]),
        );
        assert!(err.is_err());
        // Without a stage the target is never created, whatever the layout.
        let sql = prepare(
            &t,
            None,
            &layout("d", TimeType::Date, Granularity::Day, &["x"]),
        )
        .unwrap();
        assert!(!sql.contains("PARTITION"), "{sql}");
    }

    fn head_write(found: Option<u64>) -> HeadWrite {
        HeadWrite {
            table: TableId::new("p", "d", "_dexaflow_stream_s_0123456789abcdef_head").unwrap(),
            found,
            version: found.map_or(1, |f| f + 1),
            epoch: 7,
            head: r#"{"stream_head":1}"#.into(),
        }
    }

    #[test]
    fn a_stream_head_write_replaces_only_the_version_it_read() {
        let w = head_write(Some(4));
        let s = replace_stream_head(&w);
        // A later write runs no DDL: the table exists since the first.
        let begin = s.find("BEGIN TRANSACTION").unwrap();
        assert_eq!(begin, 0, "{s}");
        assert!(!s.contains("CREATE") && !s.contains("ALTER"), "{s}");
        // A write already stored is answered, not repeated.
        let already = s.find("'already_applied'").unwrap();
        let update = s
            .find("UPDATE `p.d._dexaflow_stream_s_0123456789abcdef_head`")
            .unwrap();
        assert!(begin < already && already < update, "{s}");
        assert!(
            s.contains("WHERE version = @found AND epoch <= @epoch;\nIF @@row_count != 1 THEN\n  ROLLBACK TRANSACTION;\n  RAISE USING MESSAGE = 'dexaflow-stream-head-conflict';"),
            "{s}"
        );
        assert!(!s.contains("INSERT"), "{s}");
        assert!(
            s.contains(&format!(
                "!= 1 THEN\n  ROLLBACK TRANSACTION;\n  RAISE USING MESSAGE = '{BAD_HEAD}'"
            )),
            "{s}"
        );
        assert!(
            s.ends_with("COMMIT TRANSACTION;\nSELECT 'applied' AS outcome;"),
            "{s}"
        );
        let params = replace_stream_head_params(&w);
        assert_eq!(
            params,
            vec![
                ("head", "STRING", r#"{"stream_head":1}"#.to_owned()),
                ("version", "INT64", "5".to_owned()),
                ("epoch", "INT64", "7".to_owned()),
                ("found", "INT64", "4".to_owned()),
            ]
        );
    }

    #[test]
    fn the_first_stream_head_write_inserts_into_an_empty_table_only() {
        let w = head_write(None);
        let s = replace_stream_head(&w);
        assert!(!s.contains("UPDATE"), "{s}");
        // The first write makes the table, before the transaction: BigQuery
        // takes no DDL inside one.
        let begin = s.find("BEGIN TRANSACTION").unwrap();
        assert!(s.starts_with("CREATE TABLE IF NOT EXISTS `p.d._dexaflow_stream_s_0123456789abcdef_head` (head STRING NOT NULL, version INT64 NOT NULL, epoch INT64 NOT NULL, written_at TIMESTAMP NOT NULL) OPTIONS (expiration_timestamp = NULL);"), "{s}");
        assert!(s.find("ALTER TABLE").unwrap() < begin, "{s}");
        let empty = s
            .find("IF (SELECT COUNT(*) FROM `p.d._dexaflow_stream_s_0123456789abcdef_head`) != 0 THEN\n  ROLLBACK TRANSACTION;\n  RAISE USING MESSAGE = 'dexaflow-stream-head-conflict';")
            .unwrap();
        let insert = s
            .find("INSERT INTO `p.d._dexaflow_stream_s_0123456789abcdef_head` (head, version, epoch, written_at) VALUES (@head, @version, @epoch, CURRENT_TIMESTAMP());")
            .unwrap();
        assert!(empty < insert, "{s}");
        assert!(
            !replace_stream_head_params(&w)
                .iter()
                .any(|(n, _, _)| *n == "found"),
            "no found parameter before the first write"
        );
        assert_eq!(
            stream_head(&w.table),
            "SELECT head, version, epoch FROM `p.d._dexaflow_stream_s_0123456789abcdef_head`"
        );
    }
}
