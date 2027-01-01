//! The Postgres sink merging a log capture's changes by key (ADR 0127
//! amendment of 2026-12-31): the last change of a key by `_seq` wins, a
//! winning delete removes the row, a change applies only over a lower
//! `_seq`, and a column a change left unchanged keeps the value of an
//! earlier change of the commit or of the target. Each test needs
//! `DEXAFLOW_ENGINE_TEST_PG` (see `common`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "tests"
)]

mod common;

use common::{Change, Pg, changes, commit, generation, stage};
use dexaflow_engine_core::{
    Capture, CommitOutcome, CommitPlan, Cursor, Error, Expected, Generation, LoadMode, Sink,
};

fn plan(g: &Generation, from: Option<&str>, to: &str) -> CommitPlan {
    CommitPlan {
        stream: common::stream(),
        generation: g.clone(),
        mode: LoadMode::Merge,
        expected: Expected::Cursor(from.map(|c| Cursor(c.into()))),
        cursor_to: Some(Cursor(to.into())),
        cursor_column: None,
        capture: Capture::Log,
        unique_key: vec!["id".into()],
    }
}

/// The target as `id, name, note, _seq` rows, in key order.
async fn target(pg: &Pg) -> Vec<Vec<Option<String>>> {
    pg.rows(&format!(
        "SELECT id, name, note, _seq FROM {} ORDER BY id",
        pg.target().sql()
    ))
    .await
}

fn row(id: i64, name: &str, seq: i64) -> Vec<Option<String>> {
    vec![
        Some(id.to_string()),
        Some(name.into()),
        Some(format!("note of {name}")),
        Some(seq.to_string()),
    ]
}

async fn run(
    pg: &Pg,
    run: &str,
    from: Option<&str>,
    to: &str,
    rows: &[Change<'_>],
) -> Result<CommitOutcome, Error> {
    let sink = pg.sink();
    let g = generation(run);
    let m = stage(&sink, &g, "orders.data", vec![changes(rows)]).await;
    commit(&sink, plan(&g, from, to), &[m])
        .await
        .map(|r| r.outcome)
}

#[tokio::test]
async fn the_last_change_of_each_key_wins_and_a_delete_removes_the_row() {
    let Some(pg) = Pg::new().await else { return };
    let first = [
        (1, Some("a"), "insert", 1, &[][..]),
        (2, Some("b"), "insert", 2, &[]),
        (3, Some("c"), "insert", 3, &[]),
        (1, Some("a2"), "update", 4, &[]),
        (2, Some("b"), "delete", 5, &[]),
        (4, Some("d"), "read", 6, &[]),
    ];
    assert_eq!(
        run(&pg, "r1", None, "6", &first).await.unwrap(),
        CommitOutcome::Applied
    );
    assert_eq!(
        target(&pg).await,
        vec![row(1, "a2", 4), row(3, "c", 3), row(4, "d", 6)]
    );
    // The target keeps the source columns, `_seq` and `_commit_ts`, and
    // none of the columns only the stage needs.
    let cols = pg
        .rows(&format!(
            "SELECT string_agg(attname, ',' ORDER BY attnum) FROM pg_attribute \
             WHERE attrelid = '{}'::regclass AND attnum > 0 AND NOT attisdropped",
            pg.target().sql()
        ))
        .await;
    assert_eq!(cols[0][0].as_deref(), Some("id,name,note,_seq,_commit_ts"));

    // A key deleted and inserted again in one commit ends inserted; a key
    // inserted and deleted ends gone.
    let second = [
        (3, Some("c"), "delete", 7, &[][..]),
        (3, Some("c2"), "insert", 8, &[]),
        (5, Some("e"), "insert", 9, &[]),
        (5, Some("e"), "delete", 10, &[]),
    ];
    assert_eq!(
        run(&pg, "r2", Some("6"), "10", &second).await.unwrap(),
        CommitOutcome::Applied
    );
    assert_eq!(
        target(&pg).await,
        vec![row(1, "a2", 4), row(3, "c2", 8), row(4, "d", 6)]
    );
    pg.drop().await;
}

#[tokio::test]
async fn a_change_applies_only_over_a_lower_seq() {
    let Some(pg) = Pg::new().await else { return };
    run(
        &pg,
        "r1",
        None,
        "5",
        &[
            (1, Some("new"), "insert", 5, &[][..]),
            (2, Some("b"), "insert", 2, &[]),
        ],
    )
    .await
    .unwrap();
    // A snapshot row read before the change (a lower `_seq`) neither
    // overwrites nor deletes what a later change wrote.
    run(
        &pg,
        "r2",
        Some("5"),
        "6",
        &[
            (1, Some("old"), "read", 3, &[][..]),
            (1, Some("old"), "delete", 4, &[]),
            (2, Some("b2"), "update", 6, &[]),
        ],
    )
    .await
    .unwrap();
    assert_eq!(target(&pg).await, vec![row(1, "new", 5), row(2, "b2", 6)]);
    pg.drop().await;
}

#[tokio::test]
async fn an_unchanged_column_keeps_the_commits_or_the_targets_value() {
    let Some(pg) = Pg::new().await else { return };
    run(
        &pg,
        "r1",
        None,
        "1",
        &[(1, Some("a"), "insert", 1, &[][..])],
    )
    .await
    .unwrap();
    // `note` unchanged: its value stays the target's. `name` of key 2
    // comes from the insert earlier in the same commit.
    run(
        &pg,
        "r2",
        Some("1"),
        "4",
        &[
            (1, Some("a2"), "update", 2, &["note"][..]),
            (2, Some("b"), "insert", 3, &[]),
            (2, None, "update", 4, &["name", "note"]),
        ],
    )
    .await
    .unwrap();
    let got = target(&pg).await;
    assert_eq!(
        got,
        vec![
            vec![
                Some("1".into()),
                Some("a2".into()),
                Some("note of a".into()),
                Some("2".into())
            ],
            vec![
                Some("2".into()),
                Some("b".into()),
                Some("note of b".into()),
                Some("4".into())
            ],
        ]
    );
    pg.drop().await;
}

#[tokio::test]
async fn a_kept_value_neither_the_commit_nor_the_target_holds_is_refused() {
    let Some(pg) = Pg::new().await else { return };
    run(
        &pg,
        "r1",
        None,
        "1",
        &[(1, Some("a"), "insert", 1, &[][..])],
    )
    .await
    .unwrap();
    let err = run(
        &pg,
        "r2",
        Some("1"),
        "3",
        &[
            (1, Some("a2"), "update", 2, &[][..]),
            (9, Some("z"), "update", 3, &["note"]),
        ],
    )
    .await;
    assert!(
        matches!(&err, Err(Error::Invalid(m)) if m.contains("unchanged") && m.contains('9')),
        "{err:?}"
    );
    assert_eq!(
        target(&pg).await,
        vec![row(1, "a", 1)],
        "nothing of the commit applied"
    );
    pg.drop().await;
}

#[tokio::test]
async fn a_replayed_change_commit_changes_nothing() {
    let Some(pg) = Pg::new().await else { return };
    let sink = pg.sink();
    let g = generation("r1");
    let m = stage(
        &sink,
        &g,
        "orders.data",
        vec![changes(&[(1, Some("a"), "insert", 1, &[][..])])],
    )
    .await;
    let p = plan(&g, None, "1");
    assert_eq!(
        commit(&sink, p.clone(), std::slice::from_ref(&m))
            .await
            .unwrap()
            .outcome,
        CommitOutcome::Applied
    );
    assert_eq!(
        commit(&sink, p, &[m]).await.unwrap().outcome,
        CommitOutcome::AlreadyApplied
    );
    assert_eq!(target(&pg).await, vec![row(1, "a", 1)]);
    pg.drop().await;
}

#[tokio::test]
async fn a_change_log_appended_keeps_every_change_column() {
    let Some(pg) = Pg::new().await else { return };
    let sink = pg.sink();
    let g = generation("r1");
    let m = stage(
        &sink,
        &g,
        "orders.data",
        vec![changes(&[
            (1, Some("a"), "insert", 1, &[][..]),
            (1, None, "delete", 2, &[]),
        ])],
    )
    .await;
    let mut p = plan(&g, None, "2");
    p.mode = LoadMode::Append;
    p.unique_key = Vec::new();
    commit(&sink, p, &[m]).await.unwrap();
    let rows = pg
        .rows(&format!(
            "SELECT id, _op, _seq, _position FROM {} ORDER BY _seq",
            pg.target().sql()
        ))
        .await;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[1][1].as_deref(), Some("delete"));
    assert_eq!(rows[1][3].as_deref(), Some("0/2"));
    pg.drop().await;
}

#[tokio::test]
async fn a_merged_target_accepts_the_change_stream_it_lacks_columns_of() {
    let Some(pg) = Pg::new().await else { return };
    let rows = [(1, Some("a"), "insert", 1, &[][..])];
    run(&pg, "r1", None, "1", &rows).await.unwrap();
    let sink = pg.sink();
    // The target has none of the columns only the stage needs, and the
    // next commit of the same stream writes it all the same.
    let schema = changes(&rows).schema();
    dexaflow_engine_core::Sink::accepts(&sink, &schema)
        .await
        .unwrap();
    // A column the stream adds, other than those, is still reported.
    let mut fields: Vec<_> = schema.fields().iter().cloned().collect();
    fields.push(std::sync::Arc::new(arrow_schema::Field::new(
        "extra",
        arrow_schema::DataType::Utf8,
        true,
    )));
    let more = arrow_schema::Schema::new(fields);
    let err = dexaflow_engine_core::Sink::accepts(&sink, &more)
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("extra") && !err.contains("_op"), "{err}");
    pg.drop().await;
}

/// A key change is a delete then an insert; a row created and removed in
/// one commit is an insert then a delete. Both end by the last change, on
/// a target that holds the key at a lower `_seq` and on one that does not.
#[tokio::test]
async fn a_delete_and_insert_of_one_key_ends_by_the_last_change() {
    let Some(pg) = Pg::new().await else { return };
    let held = [
        (1, Some("old"), "insert", 1, &[][..]),
        (2, Some("old"), "insert", 2, &[]),
    ];
    run(&pg, "r1", None, "2", &held).await.unwrap();
    let commit = [
        // Held at a lower `_seq`: delete then insert, insert then delete.
        (1, Some("x"), "delete", 5, &[][..]),
        (1, Some("new"), "insert", 6, &[]),
        (2, Some("new"), "insert", 7, &[]),
        (2, Some("x"), "delete", 8, &[]),
        // Not held: the same two orders.
        (3, Some("x"), "delete", 9, &[]),
        (3, Some("new"), "insert", 10, &[]),
        (4, Some("new"), "insert", 11, &[]),
        (4, Some("x"), "delete", 12, &[]),
    ];
    run(&pg, "r2", Some("2"), "12", &commit).await.unwrap();
    assert_eq!(target(&pg).await, vec![row(1, "new", 6), row(3, "new", 10)]);
    pg.drop().await;
}

#[tokio::test]
async fn a_publish_with_no_changes_moves_only_the_cursor_of_a_merged_table() {
    // The capture driver publishes a commit with no staged files to store a
    // position alone (a truncate kept, an idle table): the rows stay and the
    // next commit expects the new cursor.
    let Some(pg) = Pg::new().await else { return };
    let first = [(1, Some("a"), "insert", 1, &[][..])];
    run(&pg, "r1", None, "1", &first).await.unwrap();
    let sink = pg.sink();
    let g = generation("r2");
    let r = commit(&sink, plan(&g, Some("1"), "2"), &[]).await.unwrap();
    assert_eq!(r.outcome, CommitOutcome::Applied);
    assert_eq!(target(&pg).await, vec![row(1, "a", 1)]);
    assert_eq!(
        sink.read_cursor().await.unwrap().and_then(|h| h.cursor),
        Some(Cursor("2".into()))
    );
    let next = [(2, Some("b"), "insert", 2, &[][..])];
    assert_eq!(
        run(&pg, "r3", Some("2"), "3", &next).await.unwrap(),
        CommitOutcome::Applied
    );
    assert_eq!(target(&pg).await, vec![row(1, "a", 1), row(2, "b", 2)]);
    pg.drop().await;
}
