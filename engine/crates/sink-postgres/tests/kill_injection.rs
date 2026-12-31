//! The kill injection suite of ADR 0127 item 13 for the Postgres sink,
//! against a real server (`DEXAFLOW_ENGINE_TEST_PG`, see `common`). A
//! commit task runs as a child process (this binary, started again in
//! child mode), freezes at the named step and is killed with SIGKILL; the
//! parent retries it with the next try number, as the scheduler would, and
//! checks that the target holds every row exactly once, merged rows once
//! per key, and that the head moved once.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "tests"
)]

mod common;

use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};
use std::str::FromStr as _;
use std::sync::Arc;

use common::{Pg, batch, generation, plan, stage};
use dexaflow_engine_commit::{AssumeLive, run_commit_task};
use dexaflow_engine_core::{
    Capture, CommitOutcome, Cursor, Error, Expected, Generation, LoadMode, Step, StepObserver,
};
use dexaflow_sink_postgres::PostgresSink;
use dexaflow_source_postgres::{TableRef, Tls};
use serde::{Deserialize, Serialize};

const SPEC_ENV: &str = "DEXAFLOW_PG_KILL_SPEC";
const TAG: &str = "PGKILL";

const COMMIT_STEPS: [&str; 5] = [
    "commit_started",
    "markers_read",
    "snapshot_written",
    "published",
    "cleaned_up",
];

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Spec {
    schema: String,
    kill_at: Option<String>,
    try_number: u32,
    generation: Generation,
    expected: Expected,
    cursor_to: Option<String>,
    markers: Vec<String>,
    mode: LoadMode,
    #[serde(default)]
    capture: Capture,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum Outcome {
    Applied,
    AlreadyApplied,
    Conflict,
    Failed(String),
}

fn sink_in(schema: &str) -> PostgresSink {
    let config = tokio_postgres::Config::from_str(&std::env::var(common::ENV).unwrap()).unwrap();
    PostgresSink::new(config, Tls::disabled(), TableRef::new(schema, "orders")).unwrap()
}

struct Freeze(Option<String>);

impl StepObserver for Freeze {
    fn reached(&self, step: Step) {
        let name = step.to_string();
        let mut out = std::io::stdout().lock();
        let _ = writeln!(out, "{TAG} STEP {name}");
        if self.0.as_deref() == Some(name.as_str()) {
            let _ = writeln!(out, "{TAG} HALT {name}");
            let _ = out.flush();
            drop(out);
            loop {
                std::thread::park();
            }
        }
    }
}

#[test]
fn child_process() {
    let Ok(raw) = std::env::var(SPEC_ENV) else {
        return;
    };
    let spec: Spec = serde_json::from_str(&raw).unwrap();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let observer = Arc::new(Freeze(spec.kill_at.clone()));
    let outcome = rt.block_on(async {
        let sink = sink_in(&spec.schema).with_observer(observer.clone());
        let mut p = plan(
            &spec.generation,
            spec.mode,
            spec.expected.clone(),
            spec.cursor_to.as_deref(),
        );
        p.cursor_to = spec.cursor_to.clone().map(Cursor);
        p.capture = spec.capture;
        match run_commit_task(&sink, p, &spec.markers, &AssumeLive, observer.as_ref()).await {
            Ok(r) if r.outcome == CommitOutcome::Applied => Outcome::Applied,
            Ok(_) => Outcome::AlreadyApplied,
            Err(Error::Conflict) => Outcome::Conflict,
            Err(e) => Outcome::Failed(e.to_string()),
        }
    });
    let mut out = std::io::stdout().lock();
    writeln!(
        out,
        "{TAG} RESULT {}",
        serde_json::to_string(&outcome).unwrap()
    )
    .unwrap();
    out.flush().unwrap();
}

#[derive(Debug, PartialEq, Eq)]
enum End {
    Killed(String),
    Done(Outcome),
}

fn spawn(spec: &Spec) -> std::process::Child {
    Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "child_process",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(SPEC_ENV, serde_json::to_string(spec).unwrap())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap()
}

fn end(mut child: std::process::Child) -> End {
    let lines = BufReader::new(child.stdout.take().unwrap()).lines();
    for line in lines {
        let line = line.unwrap();
        // libtest may print the test name on the same line first.
        let Some(at) = line.find(&format!("{TAG} ")) else {
            continue;
        };
        let rest = &line[at + TAG.len() + 1..];
        if let Some(step) = rest.strip_prefix("HALT ") {
            child.kill().unwrap();
            assert!(!child.wait().unwrap().success());
            return End::Killed(step.to_owned());
        }
        if let Some(json) = rest.strip_prefix("RESULT ") {
            assert!(child.wait().unwrap().success());
            return End::Done(serde_json::from_str(json).unwrap());
        }
    }
    panic!("child ended with {} and no result", child.wait().unwrap());
}

fn run(spec: &Spec) -> End {
    end(spawn(spec))
}

fn spec(
    pg: &Pg,
    g: &Generation,
    mode: LoadMode,
    expected: Expected,
    to: Option<&str>,
    markers: Vec<String>,
) -> Spec {
    Spec {
        schema: pg.schema.clone(),
        kill_at: None,
        try_number: 1,
        generation: g.clone(),
        expected,
        cursor_to: to.map(str::to_owned),
        markers,
        mode,
        capture: Capture::Cursor,
    }
}

fn ids(r: std::ops::Range<i64>) -> Vec<i64> {
    r.collect()
}

#[test]
fn a_commit_killed_at_any_step_then_retried_publishes_once() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let published = COMMIT_STEPS.iter().position(|s| *s == "published").unwrap();
    for (i, at) in COMMIT_STEPS.iter().enumerate() {
        let Some(pg) = rt.block_on(Pg::new()) else {
            return;
        };
        let sink = pg.sink();
        let g1 = generation("r1");
        let m = rt.block_on(stage(
            &sink,
            &g1,
            "orders.data",
            vec![batch(&ids(0..100), "a")],
        ));
        let first = spec(
            &pg,
            &g1,
            LoadMode::Append,
            Expected::Cursor(None),
            Some("99"),
            vec![m],
        );
        assert_eq!(run(&first), End::Done(Outcome::Applied));

        let g2 = generation("r2");
        let m = rt.block_on(stage(
            &sink,
            &g2,
            "orders.data",
            vec![batch(&ids(100..250), "a")],
        ));
        let mut second = spec(
            &pg,
            &g2,
            LoadMode::Append,
            Expected::Cursor(Some(Cursor("99".into()))),
            Some("249"),
            vec![m],
        );
        second.kill_at = Some((*at).into());
        assert_eq!(run(&second), End::Killed((*at).into()), "kill at {at}");
        second.kill_at = None;
        second.try_number = 2;
        let want = if i >= published {
            Outcome::AlreadyApplied
        } else {
            Outcome::Applied
        };
        assert_eq!(run(&second), End::Done(want), "kill at {at}");
        let got: Vec<i64> = rt.block_on(pg.orders()).into_iter().map(|r| r.0).collect();
        assert_eq!(got, ids(0..250), "kill at {at}");
        let log = rt.block_on(pg.rows(&format!(
            "SELECT cursor FROM {}.{} ORDER BY published_at",
            pg.schema,
            pg.sink().tables().log.name
        )));
        assert_eq!(
            log,
            [[Some("99".to_owned())], [Some("249".to_owned())]],
            "kill at {at}"
        );
        rt.block_on(pg.drop());
    }
}

#[test]
fn a_merge_killed_at_any_step_then_retried_keeps_one_row_per_key() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let published = COMMIT_STEPS.iter().position(|s| *s == "published").unwrap();
    for (i, at) in COMMIT_STEPS.iter().enumerate() {
        let Some(pg) = rt.block_on(Pg::new()) else {
            return;
        };
        let sink = pg.sink();
        let g1 = generation("r1");
        let m = rt.block_on(stage(
            &sink,
            &g1,
            "orders.data",
            vec![batch(&ids(0..100), "a")],
        ));
        let first = spec(
            &pg,
            &g1,
            LoadMode::Merge,
            Expected::Replaces(None),
            None,
            vec![m],
        );
        assert_eq!(run(&first), End::Done(Outcome::Applied));
        let c1 = dexaflow_engine_core::CommitId::of(&common::stream(), &g1);

        let g2 = generation("r2");
        let m = rt.block_on(stage(
            &sink,
            &g2,
            "orders.data",
            vec![batch(&ids(50..150), "b")],
        ));
        let mut second = spec(
            &pg,
            &g2,
            LoadMode::Merge,
            Expected::Replaces(Some(c1)),
            None,
            vec![m],
        );
        second.kill_at = Some((*at).into());
        assert_eq!(run(&second), End::Killed((*at).into()), "kill at {at}");
        second.kill_at = None;
        second.try_number = 2;
        let want = if i >= published {
            Outcome::AlreadyApplied
        } else {
            Outcome::Applied
        };
        assert_eq!(run(&second), End::Done(want), "kill at {at}");
        let got = rt.block_on(pg.orders());
        assert_eq!(got.len(), 150, "kill at {at}");
        assert!(
            got[..50].iter().all(|r| r.1.as_deref() == Some("a")),
            "kill at {at}"
        );
        assert!(
            got[50..].iter().all(|r| r.1.as_deref() == Some("b")),
            "kill at {at}"
        );
        rt.block_on(pg.drop());
    }
}

#[test]
fn commit_processes_racing_on_one_generation_publish_once() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let Some(pg) = rt.block_on(Pg::new()) else {
        return;
    };
    let sink = pg.sink();
    let g = generation("r1");
    let m = rt.block_on(stage(
        &sink,
        &g,
        "orders.data",
        vec![batch(&ids(0..300), "a")],
    ));
    let children: Vec<_> = (1..=4)
        .map(|t| {
            let mut s = spec(
                &pg,
                &g,
                LoadMode::Append,
                Expected::Cursor(None),
                Some("299"),
                vec![m.clone()],
            );
            s.try_number = t;
            spawn(&s)
        })
        .collect();
    let outcomes: Vec<End> = children.into_iter().map(end).collect();
    let applied = outcomes
        .iter()
        .filter(|o| **o == End::Done(Outcome::Applied))
        .count();
    assert_eq!(applied, 1, "{outcomes:?}");
    assert!(
        outcomes
            .iter()
            .all(|o| matches!(o, End::Done(Outcome::Applied | Outcome::AlreadyApplied))),
        "{outcomes:?}"
    );
    let got: Vec<i64> = rt.block_on(pg.orders()).into_iter().map(|r| r.0).collect();
    assert_eq!(got, ids(0..300));
    rt.block_on(pg.drop());
}

#[test]
fn two_generations_racing_publish_one_and_the_other_conflicts() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let Some(pg) = rt.block_on(Pg::new()) else {
        return;
    };
    let sink = pg.sink();
    let (ga, gb) = (generation("ra"), generation("rb"));
    let a = rt.block_on(stage(
        &sink,
        &ga,
        "orders.data",
        vec![batch(&ids(0..10), "a")],
    ));
    let b = rt.block_on(stage(
        &sink,
        &gb,
        "orders.data",
        vec![batch(&ids(0..10), "b")],
    ));
    let children = [
        spawn(&spec(
            &pg,
            &ga,
            LoadMode::Append,
            Expected::Cursor(None),
            Some("9"),
            vec![a],
        )),
        spawn(&spec(
            &pg,
            &gb,
            LoadMode::Append,
            Expected::Cursor(None),
            Some("9"),
            vec![b],
        )),
    ];
    let mut outcomes: Vec<End> = children.into_iter().map(end).collect();
    outcomes.sort_by_key(|o| format!("{o:?}"));
    assert_eq!(
        outcomes,
        [End::Done(Outcome::Applied), End::Done(Outcome::Conflict)],
    );
    assert_eq!(rt.block_on(pg.orders()).len(), 10);
    rt.block_on(pg.drop());
}

/// The change merge of a log capture, killed at each step of its commit
/// and retried: every change applies once, the deletes included.
#[test]
fn a_change_merge_killed_at_any_step_then_retried_applies_each_change_once() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let published = COMMIT_STEPS.iter().position(|s| *s == "published").unwrap();
    for (i, at) in COMMIT_STEPS.iter().enumerate() {
        let Some(pg) = rt.block_on(Pg::new()) else {
            return;
        };
        let sink = pg.sink();
        let g1 = generation("r1");
        let inserts: Vec<common::Change<'_>> = (0..100)
            .map(|k| (k, Some("a"), "insert", k + 1, &[][..]))
            .collect();
        let m = rt.block_on(stage(
            &sink,
            &g1,
            "orders.data",
            vec![common::changes(&inserts)],
        ));
        let mut first = spec(
            &pg,
            &g1,
            LoadMode::Merge,
            Expected::Cursor(None),
            Some("100"),
            vec![m],
        );
        first.capture = Capture::Log;
        assert_eq!(run(&first), End::Done(Outcome::Applied));

        let g2 = generation("r2");
        let mut later: Vec<common::Change<'_>> = (50..150)
            .map(|k| (k, Some("b"), "update", 200 + k, &[][..]))
            .collect();
        later.extend((0..10).map(|k| (k, None, "delete", 400 + k, &[][..])));
        let m = rt.block_on(stage(
            &sink,
            &g2,
            "orders.data",
            vec![common::changes(&later)],
        ));
        let mut second = spec(
            &pg,
            &g2,
            LoadMode::Merge,
            Expected::Cursor(Some(Cursor("100".into()))),
            Some("409"),
            vec![m],
        );
        second.capture = Capture::Log;
        second.kill_at = Some((*at).into());
        assert_eq!(run(&second), End::Killed((*at).into()), "kill at {at}");
        second.kill_at = None;
        second.try_number = 2;
        let want = if i >= published {
            Outcome::AlreadyApplied
        } else {
            Outcome::Applied
        };
        assert_eq!(run(&second), End::Done(want), "kill at {at}");
        let got = rt.block_on(pg.orders());
        assert_eq!(got.len(), 140, "kill at {at}");
        assert_eq!(got[0].0, 10, "kill at {at}");
        assert!(
            got[..40].iter().all(|r| r.1.as_deref() == Some("a")),
            "kill at {at}"
        );
        assert!(
            got[40..].iter().all(|r| r.1.as_deref() == Some("b")),
            "kill at {at}"
        );
        rt.block_on(pg.drop());
    }
}
