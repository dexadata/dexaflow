//! The source side of the connector contract (ADR 0129 item 1).
//!
//! A read has three stages. [`Source::plan`] runs in the plan task: it fixes
//! the view, the schema and the splits, and its result is serialized into
//! the stream's manifest. [`Source::open`] runs in each data task: it takes
//! the plan back and opens what every split of that task reads through, such
//! as a snapshot held on one connection. [`Session::read`] reads one split,
//! and several reads of one session may run at once, within the plan's
//! connection count. [`Session::close`] releases what the session holds and
//! returns what the source spent serving it (ADR 0128 item 5).
//!
//! The plan, the split and the request are the connector's own types: a
//! database plan names relations and key ranges, a file plan names objects.
//! [`SourcePlan`] is what the drivers read from any of them.

use std::future::Future;

use arrow_array::RecordBatch;
use futures::Stream;
use serde::{Deserialize, Serialize};

use crate::Cursor;

/// How every data task and retry of a stream reads the same rows
/// (ADR 0128 item 1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ViewKind {
    /// One data task holds a snapshot and reads every split on connections
    /// that share it.
    SessionSnapshot,
    /// Reads select rows at or below an upper bound fixed by the plan, so
    /// data tasks may run apart.
    BoundedWindow,
    /// The input does not change (files that are never rewritten).
    Immutable,
}

impl ViewKind {
    /// Whether the view lets the splits run in more than one data task.
    #[must_use]
    pub fn allows_many_data_tasks(self) -> bool {
        !matches!(self, Self::SessionSnapshot)
    }
}

/// The size a plan expects.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Estimate {
    /// Bytes to read.
    pub bytes: u64,
    /// Rows to read.
    pub rows: u64,
    /// Expected read time, in seconds, at the connection's assumed rate.
    pub seconds: u64,
}

/// What the source spent serving a plan or a session, where it can be read
/// (ADR 0128 item 5).
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct SourceCost {
    /// Server user CPU seconds.
    pub user_seconds: f64,
    /// Server system CPU seconds.
    pub system_seconds: f64,
    /// Statements measured.
    pub statements: u64,
    /// Connections that could not be measured, for lack of permission or
    /// because the source has no such counter.
    pub unmeasured_connections: u64,
}

impl SourceCost {
    /// Adds another measurement.
    pub fn add(&mut self, other: &Self) {
        self.user_seconds += other.user_seconds;
        self.system_seconds += other.system_seconds;
        self.statements += other.statements;
        self.unmeasured_connections += other.unmeasured_connections;
    }
}

/// What the drivers read from a connector's plan.
pub trait SourcePlan: Serialize + for<'de> Deserialize<'de> + Send + Sync {
    /// One unit of reading.
    type Split: Serialize + for<'de> Deserialize<'de> + Send + Sync;

    /// The view every split reads.
    fn view(&self) -> ViewKind;

    /// The splits, empty when there is nothing to read.
    fn splits(&self) -> &[Self::Split];

    /// Most data tasks the view allows: 1 for a session snapshot.
    fn max_data_tasks(&self) -> usize;

    /// Most connections one data task opens: the slots it takes in the
    /// connection's pool (ADR 0128 item 4).
    fn connections(&self) -> usize;

    /// The size the choices came from.
    fn estimate(&self) -> Estimate;

    /// What the source spent on planning.
    fn planning_cost(&self) -> SourceCost;

    /// The cursor an incremental stream stores when this plan's generation
    /// publishes: the upper bound of its window (ADR 0128 item 3). `None`
    /// for a full refresh, or when nothing is past the previous bound.
    ///
    /// A bound is always above the cursor the plan was made from: the
    /// engine compares cursors only for equality, so a source that returned
    /// a lower one would move the stored cursor backward (ADR 0127 item 13).
    fn bound(&self) -> Option<Cursor> {
        None
    }
}

/// A source connector.
pub trait Source: Send + Sync {
    /// A table or object the source offers, with its schema.
    type Relation: Send;
    /// A stream's request to plan a read.
    type Request: Send + Sync;
    /// What a plan fixes for every read of the stream.
    type Plan: SourcePlan;
    /// An open read of one plan inside one data task.
    type Session: Session<Split = <Self::Plan as SourcePlan>::Split, Error = Self::Error>;
    /// The connector's error.
    type Error: std::error::Error + Send + Sync + 'static;

    /// Lists the relations and their schemas.
    ///
    /// # Errors
    ///
    /// When the source fails.
    fn discover(&self) -> impl Future<Output = Result<Vec<Self::Relation>, Self::Error>> + Send;

    /// Fixes the view, the schema and the splits of one stream.
    ///
    /// # Errors
    ///
    /// When the request is invalid or the source fails.
    fn plan(
        &self,
        request: &Self::Request,
    ) -> impl Future<Output = Result<Self::Plan, Self::Error>> + Send;

    /// Opens the read of a plan; its splits are read through the session.
    ///
    /// # Errors
    ///
    /// When the source no longer has the plan's schema or fails.
    fn open(
        &self,
        plan: &Self::Plan,
    ) -> impl Future<Output = Result<Self::Session, Self::Error>> + Send;
}

/// An open read of one plan.
pub trait Session: Send + Sync {
    /// The plan's unit of reading.
    type Split;
    /// The connector's error.
    type Error: std::error::Error + Send + Sync + 'static;
    /// The batches of one split, read under backpressure.
    type Reader: Stream<Item = Result<RecordBatch, Self::Error>> + Send;

    /// Starts reading one split of the plan. Waits while every connection
    /// of the plan's count is in use.
    ///
    /// # Errors
    ///
    /// When the split is not one of the plan's, the source schema differs
    /// from the plan's, or the source fails.
    fn read(
        &self,
        split: &Self::Split,
    ) -> impl Future<Output = Result<Self::Reader, Self::Error>> + Send;

    /// Ends the read, releases what the session holds and returns what the
    /// source spent on every connection of the session.
    ///
    /// # Errors
    ///
    /// When the source fails to release what the session holds.
    fn close(self) -> impl Future<Output = Result<SourceCost, Self::Error>> + Send;
}

#[cfg(test)]
#[allow(
    clippy::unused_async_trait_impl,
    reason = "the test source is in memory, yet implements the async contract"
)]
#[allow(clippy::unwrap_used, reason = "a helper shared by the tests")]
mod tests {
    use std::sync::{Arc, Mutex, PoisonError};

    use arrow_array::Int64Array;
    use futures::stream::{self, StreamExt, TryStreamExt};

    use super::*;

    #[derive(Debug, thiserror::Error)]
    #[error("{0}")]
    struct Fault(String);

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct RangePlan {
        view: ViewKind,
        splits: Vec<(i64, i64)>,
        connections: usize,
    }

    impl SourcePlan for RangePlan {
        type Split = (i64, i64);

        fn view(&self) -> ViewKind {
            self.view
        }

        fn splits(&self) -> &[(i64, i64)] {
            &self.splits
        }

        fn max_data_tasks(&self) -> usize {
            if self.view.allows_many_data_tasks() {
                self.splits.len().max(1)
            } else {
                1
            }
        }

        fn connections(&self) -> usize {
            self.connections
        }

        fn estimate(&self) -> Estimate {
            let rows = self.splits.iter().map(|(lo, hi)| hi - lo).sum::<i64>();
            Estimate {
                bytes: 8 * u64::try_from(rows).unwrap_or(0),
                rows: u64::try_from(rows).unwrap_or(0),
                seconds: 0,
            }
        }

        fn planning_cost(&self) -> SourceCost {
            SourceCost {
                statements: 1,
                ..SourceCost::default()
            }
        }
    }

    /// Integers in `[0, rows)`, cut into ranges.
    struct Ranges {
        rows: i64,
    }

    struct RangeSession {
        plan: RangePlan,
        cost: Arc<Mutex<SourceCost>>,
    }

    impl Source for Ranges {
        type Relation = String;
        type Request = i64;
        type Plan = RangePlan;
        type Session = RangeSession;
        type Error = Fault;

        async fn discover(&self) -> Result<Vec<String>, Fault> {
            Ok(vec!["numbers".into()])
        }

        async fn plan(&self, per_split: &i64) -> Result<RangePlan, Fault> {
            if *per_split <= 0 {
                return Err(Fault("a split holds at least one row".into()));
            }
            let mut splits = Vec::new();
            let mut lo = 0;
            while lo < self.rows {
                splits.push((lo, (lo + per_split).min(self.rows)));
                lo += per_split;
            }
            Ok(RangePlan {
                view: ViewKind::BoundedWindow,
                splits,
                connections: 2,
            })
        }

        async fn open(&self, plan: &RangePlan) -> Result<RangeSession, Fault> {
            Ok(RangeSession {
                plan: plan.clone(),
                cost: Arc::default(),
            })
        }
    }

    impl Session for RangeSession {
        type Split = (i64, i64);
        type Error = Fault;
        type Reader = stream::Iter<std::vec::IntoIter<Result<RecordBatch, Fault>>>;

        async fn read(&self, split: &(i64, i64)) -> Result<Self::Reader, Fault> {
            if !self.plan.splits.contains(split) {
                return Err(Fault(format!("split {split:?} is not one of the plan's")));
            }
            self.cost
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .statements += 1;
            let values = Int64Array::from_iter_values(split.0..split.1);
            let batch = RecordBatch::try_from_iter([("n", Arc::new(values) as _)])
                .map_err(|e| Fault(e.to_string()))?;
            Ok(stream::iter(vec![Ok(batch)]))
        }

        async fn close(self) -> Result<SourceCost, Fault> {
            Ok(*self.cost.lock().unwrap_or_else(PoisonError::into_inner))
        }
    }

    async fn read_all(source: &Ranges, per_split: i64) -> (Vec<i64>, SourceCost, RangePlan) {
        let plan = source.plan(&per_split).await.unwrap();
        let json = serde_json::to_string(&plan).unwrap();
        let back: RangePlan = serde_json::from_str(&json).unwrap();
        assert_eq!(back, plan);
        let session = source.open(&back).await.unwrap();
        let mut seen = Vec::new();
        for split in back.splits() {
            let batches: Vec<RecordBatch> = session
                .read(split)
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            for b in batches {
                let col = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                seen.extend(col.values().iter().copied());
            }
        }
        let cost = session.close().await.unwrap();
        (seen, cost, plan)
    }

    #[tokio::test]
    async fn a_plan_is_opened_read_split_by_split_and_closed_with_its_cost() {
        let source = Ranges { rows: 10 };
        assert_eq!(source.discover().await.unwrap(), vec!["numbers".to_owned()]);
        let (seen, cost, plan) = read_all(&source, 4).await;
        assert_eq!(seen, (0..10).collect::<Vec<_>>());
        assert_eq!(plan.splits(), &[(0, 4), (4, 8), (8, 10)]);
        assert_eq!(plan.max_data_tasks(), 3);
        assert_eq!(plan.connections(), 2);
        assert_eq!(plan.estimate().rows, 10);
        assert_eq!(cost.statements, 3);
        let mut total = plan.planning_cost();
        total.add(&cost);
        assert_eq!(total.statements, 4);
    }

    #[tokio::test]
    async fn a_session_refuses_a_split_of_another_plan() {
        let source = Ranges { rows: 10 };
        let plan = source.plan(&5).await.unwrap();
        let session = source.open(&plan).await.unwrap();
        let err = session.read(&(1, 2)).await.err().unwrap();
        assert!(err.to_string().contains("not one of the plan's"), "{err}");
        assert!(source.plan(&0).await.is_err());
        let reader = session.read(&(5, 10)).await.unwrap();
        assert_eq!(reader.count().await, 1);
    }

    #[test]
    fn only_a_session_snapshot_pins_one_data_task() {
        assert!(!ViewKind::SessionSnapshot.allows_many_data_tasks());
        assert!(ViewKind::BoundedWindow.allows_many_data_tasks());
        assert!(ViewKind::Immutable.allows_many_data_tasks());
    }

    #[test]
    fn views_and_costs_round_trip_through_json() {
        let json = serde_json::to_string(&ViewKind::SessionSnapshot).unwrap();
        assert_eq!(json, r#""session_snapshot""#);
        let cost = SourceCost {
            user_seconds: 1.5,
            system_seconds: 0.25,
            statements: 2,
            unmeasured_connections: 1,
        };
        let back: SourceCost =
            serde_json::from_str(&serde_json::to_string(&cost).unwrap()).unwrap();
        assert_eq!(back, cost);
        let estimate = Estimate {
            bytes: 1,
            rows: 2,
            seconds: 3,
        };
        let back: Estimate =
            serde_json::from_str(&serde_json::to_string(&estimate).unwrap()).unwrap();
        assert_eq!(back, estimate);
    }

    #[test]
    fn costs_add_up() {
        let mut a = SourceCost {
            user_seconds: 1.0,
            system_seconds: 0.5,
            statements: 2,
            unmeasured_connections: 0,
        };
        a.add(&SourceCost {
            user_seconds: 0.25,
            system_seconds: 0.25,
            statements: 1,
            unmeasured_connections: 1,
        });
        assert_eq!(
            a,
            SourceCost {
                user_seconds: 1.25,
                system_seconds: 0.75,
                statements: 3,
                unmeasured_connections: 1,
            }
        );
    }
}
