//! The static fan out of a stream (ADR 0126 item 11): a stream compiled with
//! `data_tasks` N has N data tasks, fixed at compile time, and the plan
//! decides at run time which of them read what.
//!
//! [`assign`] spreads the plan's splits over the data tasks. It is pure.
//! [`Assignment::check_markers`] is the commit's check that every data task
//! that got work returned its done marker before anything is published.
//!
//! Which view lets splits go to different pods is ADR 0128 item 1: a durable
//! snapshot, a bounded window or immutable input can be read from any pod
//! and any retry; a session snapshot lives in one transaction, so a stream in
//! that mode reads every split on the first data task, over parallel
//! connections inside its transaction, and the other data tasks skip
//! themselves. That is slower and correct.
//!
//! The first data task always has work, even with no split (an empty
//! window): it writes an empty marker, so a commit that runs always has a
//! marker to publish. The commit is skipped, publishing nothing and leaving
//! the cursor where it was, only when no data task succeeded: the plan was
//! skipped, or the first data task was marked skipped by hand.

use std::cmp::Reverse;
use std::collections::{BTreeSet, BinaryHeap};
use std::fmt;

#[cfg(test)]
mod tests;

/// The largest `data_tasks` a stream may set; the Go compiler and the
/// `dag.json` schema hold the same bound.
pub const MAX_DATA_TASKS: u32 = 64;

/// The view the plan fixed for every data task and retry (ADR 0128 item 1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum View {
    /// An identifier that outlives the plan pod.
    Durable,
    /// A snapshot that lives only in the exporting transaction.
    Session,
    /// An upper bound on the cursor column fixed at plan time.
    BoundedWindow,
    /// Files or objects listed with their versions at plan time.
    Immutable,
    /// None of the above: one read only.
    Single,
}

impl View {
    /// Whether splits of this view may be read by different pods.
    #[must_use]
    pub fn crosses_pods(self) -> bool {
        matches!(self, Self::Durable | Self::BoundedWindow | Self::Immutable)
    }
}

/// What one data task does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Work<'a> {
    /// Read these splits, by their index in the plan, in ascending order.
    /// The first data task may read none.
    Read(&'a [usize]),
    /// The plan gave this data task nothing: it skips itself.
    Skip,
}

/// Why a fan out is refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FanOutError {
    /// `data_tasks` is zero or above [`MAX_DATA_TASKS`].
    DataTasks(u32),
    /// A data task index the stream does not have.
    Index {
        /// The index asked for.
        index: u32,
        /// The stream's data task count.
        data_tasks: u32,
    },
    /// A data task that got splits returned no done marker.
    MissingMarker(u32),
    /// A done marker from a data task the plan gave nothing.
    UnexpectedMarker(u32),
    /// A connection limit of zero: no read could run.
    ConnectionLimit,
    /// A plan value's shares that are not an assignment of its splits: a
    /// split out of range, or one given to no task or to two.
    Shares(String),
}

impl fmt::Display for FanOutError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DataTasks(n) => {
                write!(f, "data_tasks {n} is not between 1 and {MAX_DATA_TASKS}")
            }
            Self::Index { index, data_tasks } => write!(
                f,
                "data task index {index} is outside a stream of {data_tasks} data tasks"
            ),
            Self::MissingMarker(i) => write!(
                f,
                "data task {i} got splits from the plan but returned no done marker; clear it to read them before the commit"
            ),
            Self::ConnectionLimit => f.write_str("the connection allows no concurrent read"),
            Self::Shares(why) => write!(f, "the plan's assignment of splits is not usable: {why}"),
            Self::UnexpectedMarker(i) => write!(
                f,
                "data task {i} returned a done marker but the plan gave it no split; clear the plan to start a new generation"
            ),
        }
    }
}

impl std::error::Error for FanOutError {}

/// The splits of each data task, by data task index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Assignment {
    shares: Vec<Vec<usize>>,
}

impl Assignment {
    /// An assignment of no data task, for a caller that needs a value
    /// before it has a plan.
    #[must_use]
    pub fn empty() -> Self {
        Self { shares: Vec::new() }
    }

    /// The assignment a plan value carries: `shares[t]` are the splits of
    /// data task `t`, out of `splits`. O(splits + shares).
    ///
    /// # Errors
    ///
    /// [`FanOutError::DataTasks`] for no share or more than
    /// [`MAX_DATA_TASKS`], and [`FanOutError::Shares`] unless every split
    /// below `splits` is in exactly one share.
    pub fn from_shares(shares: Vec<Vec<usize>>, splits: usize) -> Result<Self, FanOutError> {
        let n = u32::try_from(shares.len()).unwrap_or(u32::MAX);
        if n == 0 || n > MAX_DATA_TASKS {
            return Err(FanOutError::DataTasks(n));
        }
        let mut seen = vec![false; splits];
        for share in &shares {
            for &split in share {
                match seen.get_mut(split) {
                    None => {
                        return Err(FanOutError::Shares(format!(
                            "split {split} is outside a plan of {splits} splits"
                        )));
                    }
                    Some(true) => {
                        return Err(FanOutError::Shares(format!(
                            "split {split} is given to two data tasks"
                        )));
                    }
                    Some(s) => *s = true,
                }
            }
        }
        if let Some(missing) = seen.iter().position(|s| !s) {
            return Err(FanOutError::Shares(format!(
                "split {missing} is given to no data task"
            )));
        }
        Ok(Self { shares })
    }

    /// The splits of each data task, by data task index.
    #[must_use]
    pub fn shares(&self) -> &[Vec<usize>] {
        &self.shares
    }

    /// The number of data tasks.
    #[must_use]
    pub fn data_tasks(&self) -> u32 {
        u32::try_from(self.shares.len()).unwrap_or(u32::MAX)
    }

    /// What data task `index` does.
    ///
    /// # Errors
    ///
    /// Returns [`FanOutError::Index`] for an index the stream does not have.
    pub fn work(&self, index: u32) -> Result<Work<'_>, FanOutError> {
        let share = usize::try_from(index)
            .ok()
            .and_then(|i| self.shares.get(i))
            .ok_or(FanOutError::Index {
                index,
                data_tasks: self.data_tasks(),
            })?;
        Ok(if index == 0 || !share.is_empty() {
            Work::Read(share)
        } else {
            Work::Skip
        })
    }

    /// The data tasks whose done marker the commit must have: the first one
    /// and every one with a split, in ascending order.
    pub fn expected_markers(&self) -> impl Iterator<Item = u32> + '_ {
        (0..self.data_tasks()).filter(|&i| matches!(self.work(i), Ok(Work::Read(_))))
    }

    /// The connections each reading data task may open when nothing outside
    /// the tasks bounds them together (the Local edition has no pools, ADR
    /// 0128 item 4): `limit`, the connection's limit, split evenly over the
    /// tasks that read, rounded down. When the assignment was made with the
    /// same limit ([`assign`]), there are at most `limit` readers, so every
    /// share is at least one and the shares never add up past the limit.
    #[must_use]
    pub fn connection_share(&self, limit: u32) -> u32 {
        let readers = u32::try_from(self.expected_markers().count()).unwrap_or(u32::MAX);
        limit / readers.max(1)
    }

    /// The commit's check before it publishes (ADR 0127 item 4): `present`
    /// are the indexes of the data tasks whose done marker it was given.
    /// Every task with work must be among them, since a missing one would
    /// publish without its rows (a task marked skipped by hand looks like
    /// this), and none without work, since such a marker cannot come from
    /// this plan. O(data tasks + markers).
    ///
    /// # Errors
    ///
    /// Returns the first index, in ascending order, that is missing, else
    /// the first that is unexpected.
    pub fn check_markers(&self, present: &BTreeSet<u32>) -> Result<(), FanOutError> {
        let expected: BTreeSet<u32> = self.expected_markers().collect();
        if let Some(&i) = expected.difference(present).next() {
            return Err(FanOutError::MissingMarker(i));
        }
        if let Some(&i) = present.difference(&expected).next() {
            return Err(FanOutError::UnexpectedMarker(i));
        }
        Ok(())
    }
}

/// Spreads splits over `data_tasks` data tasks. `sizes` are the splits'
/// estimated sizes in plan order; a split is named by its index there.
/// `connection_limit` is the source connection's limit where nothing outside
/// the tasks bounds their reads together (the Local edition); the plan then
/// spreads over at most that many tasks, so the readers never open more
/// connections than it allows (ADR 0128 item 4). `None` where a pool per
/// connection already bounds them.
///
/// Under a view that cannot cross pods, or with one data task, every split
/// goes to data task 0. Otherwise the largest split goes first to the least
/// loaded data task, ties to the one with fewer splits, then to the lowest
/// index (longest processing time first, within 4/3 of the best makespan),
/// so the result depends only on the sizes and the count. O(S log S + S log N) time, O(S + N) memory.
///
/// # Errors
///
/// Returns [`FanOutError::DataTasks`] when `data_tasks` is zero or above
/// [`MAX_DATA_TASKS`], and [`FanOutError::ConnectionLimit`] for a limit of
/// zero.
pub fn assign(
    view: View,
    sizes: &[u64],
    data_tasks: u32,
    connection_limit: Option<u32>,
) -> Result<Assignment, FanOutError> {
    if data_tasks == 0 || data_tasks > MAX_DATA_TASKS {
        return Err(FanOutError::DataTasks(data_tasks));
    }
    if connection_limit == Some(0) {
        return Err(FanOutError::ConnectionLimit);
    }
    let n = usize::try_from(data_tasks).map_err(|_| FanOutError::DataTasks(data_tasks))?;
    let readers = connection_limit
        .and_then(|l| usize::try_from(l).ok())
        .map_or(n, |l| l.min(n));
    let mut shares = vec![Vec::new(); n];
    if readers == 1 || !view.crosses_pods() {
        shares[0] = (0..sizes.len()).collect();
        return Ok(Assignment { shares });
    }
    let mut order: Vec<usize> = (0..sizes.len()).collect();
    order.sort_by_key(|&i| (Reverse(sizes[i]), i));
    // A min heap on (load, splits, index): the least loaded task, among
    // equal loads the one with fewer splits (so splits estimated at zero
    // still spread), then the lowest index.
    let mut heap: BinaryHeap<Reverse<(u128, usize, usize)>> =
        (0..readers).map(|t| Reverse((0, 0, t))).collect();
    for split in order {
        if let Some(Reverse((load, count, task))) = heap.pop() {
            shares[task].push(split);
            heap.push(Reverse((load + u128::from(sizes[split]), count + 1, task)));
        }
    }
    for share in &mut shares {
        share.sort_unstable();
    }
    Ok(Assignment { shares })
}
