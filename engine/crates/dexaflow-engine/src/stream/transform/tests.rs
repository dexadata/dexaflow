#![allow(clippy::panic, clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;

use arrow_array::{Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};

use super::*;

fn input() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amount", DataType::Int64, true),
        Field::new("note", DataType::Utf8, true),
    ]))
}

fn batch(from: i64, to: i64) -> RecordBatch {
    let ids: Vec<i64> = (from..to).collect();
    RecordBatch::try_new(
        input(),
        vec![
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(Int64Array::from(
                ids.iter()
                    .map(|i| if i % 5 == 0 { None } else { Some(i * 10) })
                    .collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                ids.iter().map(|i| format!("n{i}")).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap()
}

fn plan(sql: &str) -> Result<Transform, String> {
    Transform::plan(sql, input())
}

#[test]
fn a_row_by_row_query_projects_filters_and_renames() {
    let t = plan(
        "SELECT id, amount * 2 AS doubled, upper(note) AS note FROM source WHERE id % 2 = 0 AND amount IS NOT NULL",
    )
    .unwrap();
    let names: Vec<_> = t
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    assert_eq!(names, ["id", "doubled", "note"]);
    let out = t.apply(&batch(1, 21)).unwrap();
    assert_eq!(out.schema(), t.schema());
    let ids = out.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(ids.values(), &[2, 4, 6, 8, 12, 14, 16, 18]);
    let doubled = out.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(doubled.value(0), 40);
    let note = out
        .column(2)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(note.value(0), "N2");
}

#[test]
fn select_star_keeps_every_column_and_row() {
    let t = plan("SELECT * FROM source").unwrap();
    assert_eq!(t.schema().fields().len(), 3);
    let b = batch(0, 7);
    let out = t.apply(&b).unwrap();
    assert_eq!(out.num_rows(), 7);
    assert_eq!(out.column(2).len(), 7);
}

#[test]
fn a_subquery_alias_and_nested_selects_still_run_row_by_row() {
    let t = plan(
        "SELECT s.id AS key FROM (SELECT id, note FROM source WHERE id > 3) AS s WHERE s.id < 6",
    )
    .unwrap();
    let out = t.apply(&batch(0, 10)).unwrap();
    let ids = out.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(ids.values(), &[4, 5]);
    assert_eq!(t.schema().field(0).name(), "key");
}

#[test]
fn the_result_does_not_depend_on_how_the_rows_are_split() {
    // A data task reads splits in any order and a split arrives in batches
    // of any size, so a transform must give the same rows per row.
    let t = plan("SELECT id, coalesce(amount, -1) AS amount FROM source WHERE note LIKE 'n1%'")
        .unwrap();
    let whole = t.apply(&batch(0, 300)).unwrap();
    let mut parts = Vec::new();
    for (a, b) in [(0, 1), (1, 77), (77, 78), (78, 300)] {
        parts.push(t.apply(&batch(a, b)).unwrap());
    }
    let joined = arrow_select::concat::concat_batches(&t.schema(), &parts).unwrap();
    assert_eq!(joined, whole);
}

#[test]
fn a_query_over_many_rows_at_once_is_refused_with_why() {
    for sql in [
        "SELECT count(*) FROM source",
        "SELECT note, sum(amount) FROM source GROUP BY note",
        "SELECT DISTINCT note FROM source",
        "SELECT * FROM source ORDER BY id",
        "SELECT * FROM source LIMIT 10",
        "SELECT id, row_number() OVER (ORDER BY id) FROM source",
        "SELECT a.id FROM source a JOIN source b ON a.id = b.id",
        "SELECT id FROM source UNION ALL SELECT id FROM source",
        "SELECT id FROM source WHERE id IN (SELECT id FROM source WHERE amount > 1)",
    ] {
        let e = plan(sql)
            .err()
            .unwrap_or_else(|| panic!("{sql} was planned"));
        assert!(e.contains("row by row"), "{sql}: {e}");
    }
}

#[test]
fn a_subquery_is_refused_as_one_before_the_optimizer_turns_it_into_a_join() {
    for sql in [
        "SELECT id FROM source WHERE id IN (SELECT id FROM source WHERE amount > 1)",
        "SELECT id FROM source WHERE EXISTS (SELECT 1 FROM source)",
        "SELECT id, (SELECT abs(id) FROM source LIMIT 1) AS m FROM source",
    ] {
        let e = plan(sql).err().unwrap_or_default();
        assert!(
            e.contains("a subquery needs more than one row at once"),
            "{sql}: {e}"
        );
    }
}

#[test]
fn a_volatile_function_is_refused_because_a_retry_would_load_other_rows() {
    for sql in [
        "SELECT id, random() AS r FROM source",
        "SELECT id FROM source WHERE random() > 0.5",
    ] {
        let e = plan(sql)
            .err()
            .unwrap_or_else(|| panic!("{sql} was planned"));
        assert!(e.contains("random"), "{sql}: {e}");
        assert!(e.contains("retry"), "{sql}: {e}");
    }
}

#[test]
fn a_stable_function_is_refused_since_it_folds_to_each_attempts_time() {
    for (sql, name) in [
        (
            "SELECT id FROM source WHERE now() > TIMESTAMP '2026-01-01 00:00:00'",
            "now",
        ),
        ("SELECT id, current_date() AS d FROM source", "current_date"),
    ] {
        let e = plan(sql)
            .err()
            .unwrap_or_else(|| panic!("{sql} was planned"));
        assert!(
            e.contains(name) && e.contains("not immutable"),
            "{sql}: {e}"
        );
    }
    // An immutable function is fine.
    assert!(plan("SELECT id, abs(id) AS a FROM source").is_ok());
}

#[test]
fn the_query_reads_only_the_source_table() {
    let e = plan("SELECT * FROM orders").err().unwrap();
    assert!(e.contains("orders"), "{e}");
    assert!(e.contains("source"), "{e}");
}

#[test]
fn a_statement_that_is_not_a_query_is_refused() {
    for sql in [
        "CREATE TABLE t AS SELECT * FROM source",
        "SELECT 1; SELECT 2",
        "",
        "SELECT FROM WHERE",
    ] {
        assert!(plan(sql).is_err(), "{sql:?} was planned");
    }
}

#[test]
fn a_cast_that_fails_on_a_row_fails_the_batch() {
    let t = plan("SELECT CAST(note AS BIGINT) AS n FROM source").unwrap();
    assert!(t.apply(&batch(0, 3)).is_err());
}

#[test]
fn an_empty_sql_says_so() {
    assert_eq!(
        plan("").err().as_deref(),
        Some("transform: the SQL is empty")
    );
}

#[test]
fn a_misspelled_function_names_the_one_meant() {
    let e = plan("SELECT abss(id) AS a FROM source")
        .err()
        .unwrap_or_default();
    assert!(e.contains("Did you mean 'abs'?"), "{e}");
}

#[test]
fn sql_forms_that_need_the_expression_planners_plan_and_run() {
    // POSITION ... IN and SUBSTRING ... FROM are rewritten by the unicode
    // planner; without it they do not plan.
    let t = plan("SELECT id, position('1' IN note) AS p, substring(note FROM 2) AS s FROM source")
        .unwrap();
    let out = t.apply(&batch(10, 12)).unwrap();
    let p = out
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .map(|a| a.value(0));
    let p = p.or_else(|| {
        out.column(1)
            .as_any()
            .downcast_ref::<arrow_array::Int32Array>()
            .map(|a| i64::from(a.value(0)))
    });
    assert_eq!(p, Some(2), "{out:?}");
    let s = out
        .column(2)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(s.value(0), "10");
}

#[test]
fn a_transform_debugs_as_its_step_count_and_schema() {
    let t = plan("SELECT id FROM source WHERE amount > 0").unwrap();
    let shown = format!("{t:?}");
    assert!(shown.starts_with("Transform { steps: "), "{shown}");
    assert!(shown.contains("\"id\""), "{shown}");
}
