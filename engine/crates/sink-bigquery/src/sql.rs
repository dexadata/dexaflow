//! The GoogleSQL the REST warehouse runs. Every name in it was checked by
//! [`crate::TableId`] or [`crate::quote_column`]; every value that comes
//! from the stream (commit id, cursor, generation) is a query parameter.

use std::fmt::Write as _;

use dexaflow_engine_core::{Error, Expected, LoadMode};

use crate::warehouse::{Granularity, HeadWrite, Layout, MergeBy, Publish, Tables, TimeType};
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
        let create = if !layout.omit.is_empty() {
            // A merge target leaves out the change columns only the stage
            // keeps.
            let omit = layout
                .omit
                .iter()
                .map(|c| quote_column(c))
                .collect::<Result<Vec<_>, _>>()?
                .join(", ");
            format!(
                "CREATE TABLE IF NOT EXISTS {}{} OPTIONS (expiration_timestamp = NULL) \
                 AS SELECT * EXCEPT ({omit}) FROM {} WHERE FALSE",
                t.target.sql(),
                layout_clauses(layout)?,
                stage.sql()
            )
        } else if layout.is_empty() {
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
        "{declare}BEGIN TRANSACTION;\n\
         IF EXISTS (SELECT 1 FROM {log} WHERE commit_id = @commit_id) THEN\n\
         \x20 COMMIT TRANSACTION;\n\
         \x20 SELECT 'already_applied' AS outcome;\n\
         \x20 RETURN;\n\
         END IF;\n\
         IF (SELECT COUNT(*) FROM {head}) != 1 THEN\n\
         \x20 ROLLBACK TRANSACTION;\n\
         \x20 RAISE USING MESSAGE = '{BAD_HEAD}';\n\
         END IF;\n\
         {first}UPDATE {head} SET commit_id = @commit_id, cursor = {cursor}, identity = @identity, \
         published_at = CURRENT_TIMESTAMP() WHERE {check};\n\
         IF @@row_count != 1 THEN\n\
         \x20 ROLLBACK TRANSACTION;\n\
         \x20 RAISE USING MESSAGE = '{CONFLICT}';\n\
         END IF;\n",
        log = t.log.sql(),
        head = t.head.sql(),
        check = check(&p.expected),
        first = first_merge(p)?,
        declare = declare(p),
    );
    if p.mode == LoadMode::Replace {
        let _ = writeln!(s, "DELETE FROM {} WHERE TRUE;", t.target.sql());
    }
    if let (Some(stage), Some(m)) = (&p.stage, &p.merge) {
        s.push_str(&merge(&p.tables.target, stage, &p.columns, m)?);
    } else if let Some(stage) = &p.stage {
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
         SELECT 'applied' AS outcome{whole};",
        log = t.log.sql(),
        // A pruning merge says whether it had to read the whole target.
        whole = if declare(p).is_empty() {
            ""
        } else {
            ", _dexaflow_whole AS merged_unpruned"
        },
    );
    Ok(s)
}

/// The message a merge raises for a stage row whose key has a null.
pub(crate) const NULL_KEY: &str = "dexaflow-merge-null-key";

/// The message a batch merge raises for a key the stage holds twice, and
/// the first merge for a key the target already holds twice.
pub(crate) const DUPLICATE_KEY: &str = "dexaflow-merge-duplicate-key";

/// The message a log capture merge raises for a change that keeps a
/// column's value (`_unchanged`) for a key the target does not hold.
pub(crate) const UNKNOWN_VALUE: &str = "dexaflow-merge-unchanged-value-unknown";

/// The change columns a log capture stage holds besides the source's.
const CHANGE_COLUMNS: [&str; 6] = [
    "_op",
    "_seq",
    "_position",
    "_xid",
    "_commit_ts",
    "_unchanged",
];

/// The temporary table a log capture merge keeps its winning changes in.
const CHANGES: &str = "_dexaflow_changes";

/// A GoogleSQL string literal of a column name ([`quote_column`] refused
/// backslashes and control characters already).
fn literal(name: &str) -> String {
    format!("'{}'", name.replace('\'', "\\'"))
}

/// `ROLLBACK` and `RAISE` with `message`, which may be an expression.
fn fail(message: &str) -> String {
    format!("\x20 ROLLBACK TRANSACTION;\n\x20 RAISE USING MESSAGE = {message};\n")
}

/// `TO_JSON_STRING(STRUCT(k...))` of `rows`, the sample a key error names.
fn sample(key: &[String], from: &str, rest: &str) -> String {
    format!(
        "CONCAT(' ', (SELECT TO_JSON_STRING(STRUCT({k})) FROM {from} {rest} LIMIT 1))",
        k = key.join(", ")
    )
}

/// The check, before the head moves, that a merge into a target the
/// stream did not create (the head has no commit yet) finds one row per
/// key there: BigQuery keeps no unique constraint, and a merge keeps one
/// row per key only if the target starts with one (item 7). Empty for
/// every other publish.
fn first_merge(p: &Publish) -> Result<String, Error> {
    let (Some(m), Some(_)) = (&p.merge, &p.stage) else {
        return Ok(String::new());
    };
    let key = quoted(&m.key)?;
    let target = p.tables.target.sql();
    let dup = format!("GROUP BY {k} HAVING COUNT(*) > 1", k = key.join(", "));
    Ok(format!(
        "IF (SELECT commit_id FROM {head}) IS NULL THEN\n\
         \x20 IF EXISTS (SELECT 1 FROM {target} {dup}) THEN\n\
         {fail}\
         \x20 END IF;\n\
         END IF;\n",
        head = p.tables.head.sql(),
        fail = fail(&format!(
            "CONCAT('{DUPLICATE_KEY}: {target} already holds a key twice:', {})",
            sample(&key, &target, &dup)
        )),
    ))
}

fn quoted(names: &[String]) -> Result<Vec<String>, Error> {
    names.iter().map(|c| quote_column(c)).collect()
}

/// The statements of a merge publish (ADR 0127 amendment of 2026-12-31),
/// after the head moved, inside the transaction.
///
/// A batch stage must hold one row per key and its rows update or insert;
/// a batch merge never deletes. A log capture stage keeps, per key, the
/// change with the highest `_seq`, with every column named in its
/// `_unchanged` taken from the latest earlier change of the commit that
/// carried it, else from the target; the change applies only over a row
/// with a lower `_seq`, and a winning delete removes the row.
fn merge(
    target: &TableId,
    stage: &TableId,
    columns: &[String],
    m: &MergeBy,
) -> Result<String, Error> {
    if m.key.is_empty() {
        return Err(Error::Invalid("a merge needs a unique_key".into()));
    }
    for k in &m.key {
        if !columns.contains(k) {
            return Err(Error::Invalid(format!("the stream has no key column {k}")));
        }
    }
    let key = quoted(&m.key)?;
    let stage = stage.sql();
    let target = target.sql();
    let mut s = String::new();
    let nulls = key
        .iter()
        .map(|k| format!("{k} IS NULL"))
        .collect::<Vec<_>>()
        .join(" OR ");
    let _ = write!(
        s,
        "IF EXISTS (SELECT 1 FROM {stage} WHERE {nulls}) THEN\n{}END IF;\n",
        fail(&format!(
            "CONCAT('{NULL_KEY}: a row of the stage has a null in its key {}')",
            m.key.join(", ").replace('\'', "\\'")
        ))
    );
    let on = key
        .iter()
        .map(|k| format!("T.{k} = S.{k}"))
        .collect::<Vec<_>>()
        .join(" AND ");
    if m.changes {
        change_merge(&mut s, &target, &stage, columns, m, &key, &on)?;
    } else {
        batch_merge(&mut s, &target, &stage, columns, m, &key, &on)?;
    }
    Ok(s)
}

/// The log capture part of [`merge`].
fn change_merge(
    s: &mut String,
    target: &str,
    stage: &str,
    columns: &[String],
    m: &MergeBy,
    key: &[String],
    on: &str,
) -> Result<(), Error> {
    let data: Vec<&String> = columns
        .iter()
        .filter(|c| !CHANGE_COLUMNS.contains(&c.as_str()))
        .collect();
    let rest: Vec<&String> = data
        .iter()
        .copied()
        .filter(|c| !m.key.contains(c))
        .collect();
    let partition = key.join(", ");
    let mut select = key.to_vec();
    for c in &rest {
        let q = quote_column(c)?;
        select.push(format!(
            "LAST_VALUE(IF(_unchanged IS NOT NULL AND {lit} IN UNNEST(JSON_VALUE_ARRAY(_unchanged)), \
             NULL, STRUCT({q} AS v)) IGNORE NULLS) OVER w AS {q}",
            lit = literal(c)
        ));
    }
    let _ = writeln!(
        s,
        "CREATE TEMP TABLE {CHANGES} AS SELECT {cols}, _op, _seq, _commit_ts FROM {stage} WHERE TRUE \
         QUALIFY ROW_NUMBER() OVER (PARTITION BY {partition} ORDER BY _seq DESC) = 1 \
         WINDOW w AS (PARTITION BY {partition} ORDER BY _seq ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW);",
        cols = select.join(", ")
    );
    if !rest.is_empty() {
        let unknown = rest
            .iter()
            .map(|c| quote_column(c).map(|q| format!("S.{q} IS NULL")))
            .collect::<Result<Vec<_>, _>>()?
            .join(" OR ");
        let found = format!(
            "S WHERE S._op != 'delete' AND ({unknown}) AND NOT EXISTS (SELECT 1 FROM {target} T WHERE {on})"
        );
        let _ = write!(
            s,
            "IF EXISTS (SELECT 1 FROM {CHANGES} {found}) THEN\n{}END IF;\n",
            fail(&format!(
                "CONCAT('{UNKNOWN_VALUE}: a change keeps a value the target does not hold, for key', {})",
                sample(
                    &key.iter().map(|k| format!("S.{k}")).collect::<Vec<_>>(),
                    CHANGES,
                    &found
                )
            ))
        );
    }
    let mut sets = Vec::new();
    let mut values = key.iter().map(|k| format!("S.{k}")).collect::<Vec<_>>();
    let mut names = key.to_vec();
    for c in &rest {
        let q = quote_column(c)?;
        sets.push(format!("{q} = IF(S.{q} IS NULL, T.{q}, S.{q}.v)"));
        values.push(format!("S.{q}.v"));
        names.push(q);
    }
    sets.push("_seq = S._seq".into());
    sets.push("_commit_ts = S._commit_ts".into());
    names.extend(["_seq".to_owned(), "_commit_ts".to_owned()]);
    values.extend(["S._seq".to_owned(), "S._commit_ts".to_owned()]);
    let newer = "(T._seq IS NULL OR S._seq > T._seq)";
    let body = |on: &str| {
        format!(
            "MERGE {target} T USING {CHANGES} S ON {on}\n\
             WHEN MATCHED AND {newer} AND S._op = 'delete' THEN DELETE\n\
             WHEN MATCHED AND {newer} THEN UPDATE SET {sets}\n\
             WHEN NOT MATCHED AND S._op != 'delete' THEN INSERT ({names}) VALUES ({values});\n",
            sets = sets.join(", "),
            names = names.join(", "),
            values = values.join(", "),
        )
    };
    let value = |c: &str| {
        if m.key.iter().any(|k| k == c) {
            quote_column(c)
        } else {
            quote_column(c).map(|q| format!("{q}.v"))
        }
    };
    s.push_str(&pruned(m.prune.as_ref(), CHANGES, on, value, body)?);
    let _ = writeln!(s, "DROP TABLE {CHANGES};");
    Ok(())
}

/// The batch part of [`merge`].
fn batch_merge(
    s: &mut String,
    target: &str,
    stage: &str,
    columns: &[String],
    m: &MergeBy,
    key: &[String],
    on: &str,
) -> Result<(), Error> {
    let _ = write!(
        s,
        "IF EXISTS (SELECT 1 FROM {stage} GROUP BY {k} HAVING COUNT(*) > 1) THEN\n{}END IF;\n",
        fail(&format!(
            "CONCAT('{DUPLICATE_KEY}: the stream holds a key twice in one run; give each key one row in the source or the transform:', {})",
            sample(
                key,
                stage,
                &format!("GROUP BY {} HAVING COUNT(*) > 1", key.join(", "))
            )
        )),
        k = key.join(", ")
    );
    let all = quoted(columns)?;
    let sets: Vec<String> = columns
        .iter()
        .filter(|c| !m.key.contains(c))
        .map(|c| quote_column(c).map(|q| format!("{q} = S.{q}")))
        .collect::<Result<_, _>>()?;
    let matched = if sets.is_empty() {
        String::new()
    } else {
        format!("WHEN MATCHED THEN UPDATE SET {}\n", sets.join(", "))
    };
    let body = |on: &str| {
        format!(
            "MERGE {target} T USING {stage} S ON {on}\n\
             {matched}\
             WHEN NOT MATCHED THEN INSERT ({names}) VALUES ({values});\n",
            names = all.join(", "),
            values = all
                .iter()
                .map(|c| format!("S.{c}"))
                .collect::<Vec<_>>()
                .join(", "),
        )
    };
    s.push_str(&pruned(m.prune.as_ref(), stage, on, quote_column, body)?);
    Ok(())
}

/// The merge `body` makes for a join condition, bounded to the partitions
/// the rows of `from` fall in when the merge may prune: only when every
/// row there has a value in the partition column (a delete may carry its
/// key alone), else over the whole target. The bounds are script
/// variables, so BigQuery prunes before it reads.
fn pruned(
    prune: Option<&crate::warehouse::Partition>,
    from: &str,
    on: &str,
    value: impl Fn(&str) -> Result<String, Error>,
    body: impl Fn(&str) -> String,
) -> Result<String, Error> {
    let Some(p) = prune else {
        return Ok(body(on));
    };
    let col = quote_column(&p.field)?;
    let v = value(&p.field)?;
    Ok(format!(
        "SET (_dexaflow_lo, _dexaflow_hi) = (SELECT AS STRUCT MIN({v}), MAX({v}) FROM {from});\n\
         IF _dexaflow_lo IS NOT NULL AND NOT EXISTS (SELECT 1 FROM {from} WHERE {v} IS NULL) THEN\n\
         {pruned}\
         ELSE\n\
         \x20 SET _dexaflow_whole = TRUE;\n\
         {whole}\
         END IF;\n",
        pruned = body(&format!(
            "{on} AND T.{col} BETWEEN _dexaflow_lo AND _dexaflow_hi"
        )),
        whole = body(on),
    ))
}

/// The `DECLARE` a pruned merge needs at the start of its script.
fn declare(p: &Publish) -> String {
    match p.merge.as_ref().and_then(|m| m.prune.as_ref()) {
        Some(part) if p.stage.is_some() => {
            let kind = match part.kind {
                TimeType::Date => "DATE",
                TimeType::Timestamp => "TIMESTAMP",
                TimeType::Datetime => "DATETIME",
            };
            format!(
                "DECLARE _dexaflow_lo, _dexaflow_hi {kind};\n\
                 DECLARE _dexaflow_whole BOOL DEFAULT FALSE;\n"
            )
        }
        _ => String::new(),
    }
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
            merge: None,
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
            omit: Vec::new(),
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
            omit: Vec::new(),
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

    fn merge_of(changes: bool, columns: &[&str], prune: Option<crate::Partition>) -> Publish {
        let mut p = publish_of(LoadMode::Merge, Expected::Replaces(None), true);
        p.columns = columns.iter().map(|c| (*c).to_owned()).collect();
        p.merge = Some(MergeBy {
            key: vec!["id".into()],
            changes,
            prune,
        });
        p
    }

    fn at_hour() -> crate::Partition {
        crate::Partition {
            field: "at".into(),
            kind: TimeType::Timestamp,
            granularity: Granularity::Hour,
        }
    }

    fn position(sql: &str, part: &str) -> usize {
        sql.find(part)
            .unwrap_or_else(|| panic!("no {part:?} in {sql}"))
    }

    #[test]
    fn a_batch_merge_upserts_by_key_and_refuses_a_key_twice_or_null() {
        let sql = publish(&merge_of(false, &["id", "name"], None)).unwrap();
        let first = position(
            &sql,
            "IF (SELECT commit_id FROM `p.d._dexaflow_t_head`) IS NULL",
        );
        let head = position(&sql, "UPDATE `p.d._dexaflow_t_head`");
        let nulls = position(&sql, "WHERE `id` IS NULL) THEN");
        let dup = position(&sql, "the stream holds a key twice");
        let merge = position(&sql, "MERGE `p.d.t` T USING");
        let log = position(&sql, "INSERT INTO `p.d._dexaflow_t_log`");
        assert!(
            first < head && head < nulls && nulls < dup && dup < merge && merge < log,
            "{sql}"
        );
        assert!(sql.contains(" S ON T.`id` = S.`id`\n"), "{sql}");
        assert!(
            sql.contains("WHEN MATCHED THEN UPDATE SET `name` = S.`name`\n"),
            "{sql}"
        );
        assert!(
            sql.contains("WHEN NOT MATCHED THEN INSERT (`id`, `name`) VALUES (S.`id`, S.`name`);"),
            "{sql}"
        );
        // A batch never deletes, and inserts nothing outside the merge.
        assert!(!sql.contains("DELETE"), "{sql}");
        assert!(!sql.contains("INSERT INTO `p.d.t`"), "{sql}");
        assert!(
            sql.contains(DUPLICATE_KEY) && sql.contains(NULL_KEY),
            "{sql}"
        );
        // The error names a sample key.
        assert!(
            sql.contains(
                "CONCAT(' ', (SELECT TO_JSON_STRING(STRUCT(`id`)) FROM `p.d._dexaflow_t_stage_"
            ),
            "{sql}"
        );
        // The target is checked for a key held twice on the first merge
        // only.
        assert!(
            sql.contains("IF EXISTS (SELECT 1 FROM `p.d.t` GROUP BY `id` HAVING COUNT(*) > 1)"),
            "{sql}"
        );
        assert!(!sql.starts_with("DECLARE"), "{sql}");
    }

    #[test]
    fn a_batch_merge_of_key_columns_only_inserts_what_is_missing() {
        let sql = publish(&merge_of(false, &["id"], None)).unwrap();
        assert!(!sql.contains("WHEN MATCHED"), "{sql}");
        assert!(
            sql.contains("WHEN NOT MATCHED THEN INSERT (`id`) VALUES (S.`id`);"),
            "{sql}"
        );
    }

    #[test]
    fn a_change_merge_applies_the_newest_change_per_key_over_an_older_row() {
        let cols = [
            "id",
            "name",
            "_op",
            "_seq",
            "_position",
            "_xid",
            "_commit_ts",
            "_unchanged",
        ];
        let sql = publish(&merge_of(true, &cols, None)).unwrap();
        assert!(
            sql.contains(
                "CREATE TEMP TABLE _dexaflow_changes AS SELECT `id`, LAST_VALUE(IF(_unchanged IS NOT NULL \
                 AND 'name' IN UNNEST(JSON_VALUE_ARRAY(_unchanged)), NULL, STRUCT(`name` AS v)) IGNORE NULLS) \
                 OVER w AS `name`, _op, _seq, _commit_ts FROM `p.d._dexaflow_t_stage_"
            ),
            "{sql}"
        );
        assert!(
            sql.contains(
                "WHERE TRUE QUALIFY ROW_NUMBER() OVER (PARTITION BY `id` ORDER BY _seq DESC) = 1 \
                 WINDOW w AS (PARTITION BY `id` ORDER BY _seq ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW);"
            ),
            "{sql}"
        );
        assert!(
            sql.contains("MERGE `p.d.t` T USING _dexaflow_changes S ON T.`id` = S.`id`\n"),
            "{sql}"
        );
        let newer = "(T._seq IS NULL OR S._seq > T._seq)";
        assert!(
            sql.contains(&format!(
                "WHEN MATCHED AND {newer} AND S._op = 'delete' THEN DELETE\n"
            )),
            "{sql}"
        );
        assert!(
            sql.contains(&format!(
                "WHEN MATCHED AND {newer} THEN UPDATE SET `name` = IF(S.`name` IS NULL, T.`name`, S.`name`.v), \
                 _seq = S._seq, _commit_ts = S._commit_ts\n"
            )),
            "{sql}"
        );
        // The target holds the source columns with `_seq` and `_commit_ts`.
        assert!(
            sql.contains(
                "WHEN NOT MATCHED AND S._op != 'delete' THEN INSERT (`id`, `name`, _seq, _commit_ts) \
                 VALUES (S.`id`, S.`name`.v, S._seq, S._commit_ts);"
            ),
            "{sql}"
        );
        // A kept value the target does not hold fails before the merge.
        let unknown = position(&sql, UNKNOWN_VALUE);
        assert!(unknown < position(&sql, "MERGE `p.d.t`"), "{sql}");
        assert!(
            sql.contains("NOT EXISTS (SELECT 1 FROM `p.d.t` T WHERE T.`id` = S.`id`)"),
            "{sql}"
        );
        assert!(
            position(&sql, "DROP TABLE _dexaflow_changes;")
                < position(&sql, "COMMIT TRANSACTION;\nSELECT 'applied'")
        );
        // No duplicate check of the stage: the newest change wins.
        assert!(!sql.contains("the stream holds a key twice"), "{sql}");
    }

    #[test]
    fn a_column_name_with_a_quote_is_a_safe_literal() {
        let sql = publish(&merge_of(
            true,
            &["id", "it's", "_op", "_seq", "_commit_ts", "_unchanged"],
            None,
        ))
        .unwrap();
        assert!(sql.contains(r"AND 'it\'s' IN UNNEST"), "{sql}");
    }

    #[test]
    fn a_merge_prunes_by_its_partition_only_when_every_row_has_one() {
        let sql = publish(&merge_of(false, &["id", "at"], Some(at_hour()))).unwrap();
        assert!(
            sql.starts_with(
                "DECLARE _dexaflow_lo, _dexaflow_hi TIMESTAMP;\n\
                 DECLARE _dexaflow_whole BOOL DEFAULT FALSE;\nBEGIN TRANSACTION;"
            ),
            "{sql}"
        );
        assert!(sql.contains("SET (_dexaflow_lo, _dexaflow_hi) = (SELECT AS STRUCT MIN(`at`), MAX(`at`) FROM `p.d._dexaflow_t_stage_"), "{sql}");
        assert!(
            sql.contains(
                "IF _dexaflow_lo IS NOT NULL AND NOT EXISTS (SELECT 1 FROM `p.d._dexaflow_t_stage_"
            ),
            "{sql}"
        );
        assert!(
            sql.contains("S ON T.`id` = S.`id` AND T.`at` BETWEEN _dexaflow_lo AND _dexaflow_hi\n"),
            "{sql}"
        );
        assert_eq!(sql.matches("MERGE `p.d.t`").count(), 2, "{sql}");
        // The whole table branch says so in the script's answer.
        assert!(
            position(&sql, "\nELSE\n  SET _dexaflow_whole = TRUE;\n")
                < position(&sql, "S ON T.`id` = S.`id`\n"),
            "{sql}"
        );
        assert!(
            sql.ends_with("SELECT 'applied' AS outcome, _dexaflow_whole AS merged_unpruned;"),
            "{sql}"
        );
        assert!(
            position(&sql, "\nELSE\n") < position(&sql, "S ON T.`id` = S.`id`\n"),
            "{sql}"
        );
        // A change's partition value sits in its struct unless it is a key.
        let changes = publish(&merge_of(
            true,
            &["id", "at", "_op", "_seq", "_commit_ts", "_unchanged"],
            Some(at_hour()),
        ))
        .unwrap();
        assert!(
            changes.contains("MIN(`at`.v), MAX(`at`.v) FROM _dexaflow_changes"),
            "{changes}"
        );
        assert!(changes.contains("WHERE `at`.v IS NULL"), "{changes}");
        // With the partition column in the key, every change carries it,
        // deletes included, so the merge prunes on the plain column.
        let mut keyed = merge_of(
            true,
            &["id", "at", "_op", "_seq", "_commit_ts", "_unchanged"],
            Some(at_hour()),
        );
        keyed.merge.as_mut().unwrap().key = vec!["id".into(), "at".into()];
        let keyed = publish(&keyed).unwrap();
        assert!(
            keyed.contains("MIN(`at`), MAX(`at`) FROM _dexaflow_changes"),
            "{keyed}"
        );
        assert!(keyed.contains("WHERE `at` IS NULL)"), "{keyed}");
        assert!(
            keyed.contains("S ON T.`id` = S.`id` AND T.`at` = S.`at` AND T.`at` BETWEEN"),
            "{keyed}"
        );
        let mut date = at_hour();
        date.kind = TimeType::Date;
        assert!(
            publish(&merge_of(false, &["id", "at"], Some(date)))
                .unwrap()
                .starts_with("DECLARE _dexaflow_lo, _dexaflow_hi DATE;")
        );
        // A merge that cannot prune answers with the outcome alone.
        assert!(
            publish(&merge_of(false, &["id", "at"], None))
                .unwrap()
                .ends_with("SELECT 'applied' AS outcome;")
        );
    }

    #[test]
    fn a_merge_without_rows_moves_only_the_head() {
        let mut p = merge_of(false, &["id"], Some(at_hour()));
        p.stage = None;
        let sql = publish(&p).unwrap();
        assert!(
            !sql.contains("MERGE") && !sql.contains("DECLARE") && !sql.contains("GROUP BY"),
            "{sql}"
        );
    }

    #[test]
    fn a_merge_needs_its_key_among_the_columns() {
        let mut p = merge_of(false, &["name"], None);
        assert!(matches!(publish(&p), Err(Error::Invalid(m)) if m.contains("no key column id")));
        p.merge.as_mut().unwrap().key.clear();
        assert!(matches!(publish(&p), Err(Error::Invalid(_))));
    }

    #[test]
    fn a_change_merge_target_leaves_out_the_stage_only_columns() {
        let t = tables();
        let stage = t.stage(&CommitId::parse(&"c".repeat(64)).unwrap()).unwrap();
        let layout = Layout {
            omit: vec![
                "_op".into(),
                "_position".into(),
                "_xid".into(),
                "_unchanged".into(),
            ],
            ..Layout::default()
        };
        let sql = prepare(&t, Some(&stage), &layout).unwrap();
        assert!(
            sql.contains(&format!(
                "CREATE TABLE IF NOT EXISTS `p.d.t` OPTIONS (expiration_timestamp = NULL) AS SELECT * EXCEPT \
                 (`_op`, `_position`, `_xid`, `_unchanged`) FROM {} WHERE FALSE;",
                stage.sql()
            )),
            "{sql}"
        );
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
