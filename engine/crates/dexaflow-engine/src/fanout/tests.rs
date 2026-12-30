//! Tests of the static fan out: how a plan spreads its splits over a
//! stream's data tasks, and what the commit checks before it publishes.

use std::collections::BTreeSet;

use super::{Assignment, FanOutError, MAX_DATA_TASKS, View, Work, assign};

fn shares(a: &Assignment) -> Vec<Vec<usize>> {
    (0..a.data_tasks())
        .map(|i| match a.work(i) {
            Ok(Work::Read(s)) => s.to_vec(),
            Ok(Work::Skip) => Vec::new(),
            Err(e) => vec![usize::MAX, e.to_string().len()],
        })
        .collect()
}

fn set(v: &[u32]) -> BTreeSet<u32> {
    v.iter().copied().collect()
}

#[test]
fn a_view_that_cannot_cross_pods_reads_on_the_first_data_task_only() {
    for view in [View::Session, View::Single] {
        let a = assign(view, &[10, 20, 30], 4, None).unwrap_or_else(|_| Assignment::empty());
        assert_eq!(
            shares(&a),
            vec![vec![0, 1, 2], vec![], vec![], vec![]],
            "{view:?}"
        );
        assert_eq!(a.work(1).ok(), Some(Work::Skip), "{view:?}");
        assert_eq!(
            a.expected_markers().collect::<Vec<_>>(),
            vec![0],
            "{view:?}"
        );
    }
}

#[test]
fn views_that_cross_pods_spread_the_splits() {
    for view in [View::Durable, View::BoundedWindow, View::Immutable] {
        assert!(view.crosses_pods(), "{view:?}");
        let a = assign(view, &[5, 5, 5, 5], 2, None).map_err(|e| e.to_string());
        assert_eq!(
            a.map(|a| shares(&a)),
            Ok(vec![vec![0, 2], vec![1, 3]]),
            "{view:?}"
        );
    }
    assert!(!View::Session.crosses_pods());
    assert!(!View::Single.crosses_pods());
}

#[test]
fn the_largest_splits_are_placed_first_on_the_least_loaded_task() {
    // Sizes 100, 60, 50, 40, 10 on 2 tasks: 100 -> t0, 60 -> t1, 50 -> t1
    // (110), 40 -> t0 (140), 10 -> t1 (120).
    let a = assign(View::Durable, &[10, 100, 40, 60, 50], 2, None).map_err(|e| e.to_string());
    assert_eq!(a.map(|a| shares(&a)), Ok(vec![vec![1, 2], vec![0, 3, 4]]));
}

#[test]
fn equal_loads_go_to_the_lowest_index_and_the_result_is_deterministic() {
    let sizes = [7_u64; 9];
    let first = assign(View::BoundedWindow, &sizes, 4, None)
        .map(|a| shares(&a))
        .ok();
    assert_eq!(
        first,
        Some(vec![vec![0, 4, 8], vec![1, 5], vec![2, 6], vec![3, 7]])
    );
    for _ in 0..10 {
        assert_eq!(
            assign(View::BoundedWindow, &sizes, 4, None)
                .map(|a| shares(&a))
                .ok(),
            first
        );
    }
}

#[test]
fn fewer_splits_than_data_tasks_skip_the_rest_and_task_zero_always_reads() {
    let a = assign(View::Durable, &[3, 9], 5, None).unwrap_or_else(|_| Assignment::empty());
    assert_eq!(shares(&a), vec![vec![1], vec![0], vec![], vec![], vec![]]);
    assert_eq!(a.work(4).ok(), Some(Work::Skip));
    assert_eq!(a.expected_markers().collect::<Vec<_>>(), vec![0, 1]);

    // No split at all (an empty window): task zero still runs, reads
    // nothing and writes an empty marker, so the commit has one to publish.
    let none = assign(View::Durable, &[], 3, None).unwrap_or_else(|_| Assignment::empty());
    assert_eq!(none.work(0).ok(), Some(Work::Read(&[])));
    assert_eq!(none.work(2).ok(), Some(Work::Skip));
    assert_eq!(none.expected_markers().collect::<Vec<_>>(), vec![0]);
}

#[test]
fn zero_sized_splits_still_count() {
    let a = assign(View::Immutable, &[0, 0, 0], 3, None)
        .map(|a| shares(&a))
        .ok();
    assert_eq!(a, Some(vec![vec![0], vec![1], vec![2]]));
}

#[test]
fn one_data_task_reads_everything() {
    let a = assign(View::Durable, &[1, 2, 3], 1, None)
        .map(|a| shares(&a))
        .ok();
    assert_eq!(a, Some(vec![vec![0, 1, 2]]));
}

#[test]
fn the_data_task_count_is_bounded() {
    assert_eq!(
        assign(View::Durable, &[1], 0, None).err(),
        Some(FanOutError::DataTasks(0))
    );
    assert_eq!(
        assign(View::Durable, &[1], MAX_DATA_TASKS + 1, None).err(),
        Some(FanOutError::DataTasks(MAX_DATA_TASKS + 1))
    );
    assert!(assign(View::Durable, &[1], MAX_DATA_TASKS, None).is_ok());
    assert_eq!(MAX_DATA_TASKS, 64, "the Go side bounds data_tasks at 64");
}

#[test]
fn an_index_outside_the_stream_is_an_error() {
    let a = assign(View::Durable, &[1], 2, None).unwrap_or_else(|_| Assignment::empty());
    assert_eq!(
        a.work(2).err(),
        Some(FanOutError::Index {
            index: 2,
            data_tasks: 2
        })
    );
}

#[test]
fn the_commit_needs_a_marker_from_every_task_that_got_work() {
    let a = assign(View::Durable, &[4, 4, 4], 4, None).unwrap_or_else(|_| Assignment::empty());
    // Tasks 0, 1 and 2 got a split, task 3 skipped itself.
    assert_eq!(a.check_markers(&set(&[0, 1, 2])), Ok(()));
    // A data task with work that was marked skipped by hand (or never ran)
    // must stop the publish: its rows would be missing.
    assert_eq!(
        a.check_markers(&set(&[0, 2])),
        Err(FanOutError::MissingMarker(1))
    );
    // A marker from a task the plan gave nothing means another plan's
    // marker reached this commit.
    assert_eq!(
        a.check_markers(&set(&[0, 1, 2, 3])),
        Err(FanOutError::UnexpectedMarker(3))
    );
    assert_eq!(
        a.check_markers(&set(&[0, 1, 2, 9])),
        Err(FanOutError::UnexpectedMarker(9))
    );
}

#[test]
fn errors_say_what_is_wrong() {
    assert_eq!(
        FanOutError::DataTasks(0).to_string(),
        "data_tasks 0 is not between 1 and 64"
    );
    assert_eq!(
        FanOutError::Index {
            index: 5,
            data_tasks: 3
        }
        .to_string(),
        "data task index 5 is outside a stream of 3 data tasks"
    );
    assert_eq!(
        FanOutError::MissingMarker(2).to_string(),
        "data task 2 got splits from the plan but returned no done marker; clear it to read them before the commit"
    );
    assert_eq!(
        FanOutError::UnexpectedMarker(3).to_string(),
        "data task 3 returned a done marker but the plan gave it no split; clear the plan to start a new generation"
    );
}

#[test]
fn the_connection_limit_caps_the_tasks_that_read() {
    // Where no pool bounds the data tasks together (the Local edition, ADR
    // 0128 item 4), the plan spreads over at most `limit` tasks, so the tasks
    // that read never open more connections than the connection allows.
    let capped =
        assign(View::Durable, &[1, 1, 1, 1], 4, Some(3)).unwrap_or_else(|_| Assignment::empty());
    assert_eq!(shares(&capped), vec![vec![0, 3], vec![1], vec![2], vec![]]);
    assert_eq!(capped.connection_share(3), 1);
    let readers = u32::try_from(capped.expected_markers().count()).unwrap_or(u32::MAX);
    assert!(readers * capped.connection_share(3) <= 3);

    let spread =
        assign(View::Durable, &[1, 1, 1, 1], 4, Some(10)).unwrap_or_else(|_| Assignment::empty());
    assert_eq!(spread.connection_share(10), 2);
    // Two of four tasks read: each gets half.
    let two = assign(View::Durable, &[1, 1], 4, Some(8)).unwrap_or_else(|_| Assignment::empty());
    assert_eq!(two.connection_share(8), 4);
    // Under a session snapshot only the first task reads, with the whole
    // limit.
    let one = assign(View::Session, &[1, 1, 1], 4, Some(8)).unwrap_or_else(|_| Assignment::empty());
    assert_eq!(one.connection_share(8), 8);
    // A limit of 0 is refused: no read could run.
    assert_eq!(
        assign(View::Durable, &[1], 2, Some(0)).err(),
        Some(FanOutError::ConnectionLimit)
    );
    assert_eq!(
        FanOutError::ConnectionLimit.to_string(),
        "the connection allows no concurrent read"
    );
}

#[test]
fn from_shares_round_trips_an_assignment() {
    let a = assign(View::BoundedWindow, &[5, 4, 3, 2, 1], 3, None)
        .unwrap_or_else(|_| Assignment::empty());
    let back = Assignment::from_shares(a.shares().to_vec(), 5);
    assert_eq!(back.as_ref().map(Assignment::shares), Ok(a.shares()));
    // An empty share is a data task that skips; no split at all is one
    // task reading nothing.
    assert_eq!(
        Assignment::from_shares(vec![vec![], vec![0]], 1).map(|a| a.data_tasks()),
        Ok(2)
    );
    assert_eq!(
        Assignment::from_shares(vec![vec![]], 0).map(|a| a.data_tasks()),
        Ok(1)
    );
    // The bound itself is a valid count.
    assert_eq!(
        Assignment::from_shares(vec![vec![]; 64], 0).map(|a| a.data_tasks()),
        Ok(MAX_DATA_TASKS)
    );
}

#[test]
fn from_shares_refuses_what_no_plan_makes() {
    let cases: [(Vec<Vec<usize>>, usize, FanOutError); 5] = [
        (vec![], 0, FanOutError::DataTasks(0)),
        (vec![vec![]; 65], 0, FanOutError::DataTasks(65)),
        (
            vec![vec![0, 2]],
            2,
            FanOutError::Shares("split 2 is outside a plan of 2 splits".to_owned()),
        ),
        (
            vec![vec![0], vec![0, 1]],
            2,
            FanOutError::Shares("split 0 is given to two data tasks".to_owned()),
        ),
        (
            vec![vec![0], vec![2]],
            3,
            FanOutError::Shares("split 1 is given to no data task".to_owned()),
        ),
    ];
    for (shares, splits, want) in cases {
        assert_eq!(
            Assignment::from_shares(shares.clone(), splits),
            Err(want),
            "{shares:?}"
        );
    }
    assert!(
        FanOutError::Shares("x".to_owned())
            .to_string()
            .starts_with("the plan's assignment of splits is not usable: x")
    );
}
