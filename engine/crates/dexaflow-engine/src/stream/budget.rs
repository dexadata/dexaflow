//! The memory budget of a data task (ADR 0126): the batch, row group,
//! upload and connection settings a task may use under the memory limit of
//! its pod.
//!
//! The engine holds a bounded amount of memory by construction, but the
//! bound was fixed: four connections, batches of 16 MiB and row groups of
//! 64 MiB need about 490 MiB whatever the pod was given, and under a
//! smaller limit the kernel killed the task with no message. The limit is
//! read from the task's cgroup, and the settings are scaled down to fit
//! it; the defaults are the ceiling. A limit under what the smallest
//! settings need fails the task with a message before it reads a row, and
//! a single value larger than the budget can hold fails with its column.
//!
//! The model, checked against measurements of the real binary:
//!
//! ```text
//! peak = BASE + connections * 4 * batch_bytes
//!             + 2 * row_group_bytes
//!             + upload_part_bytes * (upload_concurrency + 1)
//! ```
//!
//! A connection holds the wire bytes of a batch, the Arrow builders they
//! decode into, and the two finished batches its read task is ahead of the
//! writer by; the writer
//! holds a row group as raw pages and as compressed pages.

use std::path::Path;

use dexaflow_sink_parquet::WriterOptions;
use dexaflow_source_postgres::decode::BatchLimits;

const MIB: u64 = 1024 * 1024;

/// What the process holds apart from data: the runtime, TLS, the planner
/// and the allocator's own overhead.
const BASE: u64 = 64 * MIB;

/// The share of the limit the model may plan for. The rest is room for
/// allocator fragmentation and for what the model does not see.
const USABLE_PERCENT: u64 = 85;

/// Copies of a batch a connection holds at its peak: the wire bytes, the
/// builders, the batch its read task holds until the writer has room, and
/// the one that waits for the writer.
const COPIES_PER_CONNECTION: u64 = 4;

/// Smallest batch, row group and upload part the budget goes down to.
const MIN_BATCH: u64 = MIB;
const MIN_ROW_GROUP: u64 = 8 * MIB;
/// The smallest part an S3 multipart upload accepts.
const MIN_PART: u64 = 5 * MIB;

/// A cgroup file holds a number this large, or `max`, when there is no
/// limit.
const NO_LIMIT: u64 = 1 << 60;

/// The settings of one data task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Budget {
    /// The memory limit the settings were made for, when there is one.
    pub limit: Option<u64>,
    /// The limits of one batch of a read, with the largest value a column
    /// may hold.
    pub batch: BatchLimits,
    /// The sink writer's row group and upload settings.
    pub writer: WriterOptions,
    /// Most source connections the task reads with at once.
    pub connections: usize,
}

impl Budget {
    /// The settings of a task with no memory limit: the defaults.
    #[must_use]
    pub fn unlimited() -> Self {
        Self {
            limit: None,
            batch: BatchLimits::default(),
            writer: WriterOptions::default(),
            connections: usize::MAX,
        }
    }

    /// The settings that fit a memory limit of `limit` bytes, or the
    /// defaults with no limit.
    ///
    /// # Errors
    ///
    /// The message for the task log when `limit` is under what the smallest
    /// settings need.
    pub fn of(limit: Option<u64>) -> Result<Self, String> {
        let Some(limit) = limit else {
            return Ok(Self::unlimited());
        };
        let usable = limit / 100 * USABLE_PERCENT;
        let floor = BASE + smallest();
        let Some(data) = usable.checked_sub(BASE).filter(|d| *d >= smallest()) else {
            return Err(format!(
                "the memory limit of this task is {} MiB and a stream data task needs {} MiB at least; raise the task's memory",
                limit / MIB,
                (floor * 100).div_ceil(USABLE_PERCENT).div_ceil(MIB)
            ));
        };
        let defaults = Self::unlimited();
        let ceiling = Sizes::of(&defaults.batch, &defaults.writer, 4);
        let sizes = if data >= ceiling.total() {
            ceiling
        } else {
            Sizes::fitting(data, &ceiling)
        };
        debug_assert!(sizes.total() <= data, "{sizes:?} over {data}");
        Ok(Self {
            limit: Some(limit),
            batch: BatchLimits {
                rows: defaults.batch.rows,
                bytes: to_usize(sizes.batch),
                // A value larger than a batch is held about six times on
                // its way through a connection and the writer, whatever the
                // batch and row group sizes. A sixteenth of the data budget
                // kept the measured peak under four fifths of the limit.
                max_value_bytes: to_usize(data / 16),
            },
            writer: WriterOptions {
                max_row_group_bytes: to_usize(sizes.row_group),
                upload_part_bytes: to_usize(sizes.part),
                upload_concurrency: to_usize(sizes.concurrency),
                ..defaults.writer
            },
            connections: to_usize(sizes.connections),
        })
    }

    /// The connections a data task reads with: `width`, its share of the
    /// plan's, within what the memory of this pod holds, as each open read
    /// keeps a batch.
    #[must_use]
    pub fn read_width(&self, width: usize) -> usize {
        width.min(self.connections).max(1)
    }

    /// The bytes the reads of a data task may hold under its memory limit:
    /// what the model leaves once the base, the writer's row groups and its
    /// uploads are counted, whatever share of it the connections of the
    /// defaults would take. `None` with no limit. A source whose responses
    /// the service sizes (BigQuery) shares it out itself.
    #[must_use]
    pub fn read_memory(&self) -> Option<u64> {
        let limit = self.limit?;
        let writer = 2 * self.writer.max_row_group_bytes as u64
            + self.writer.upload_part_bytes as u64 * (self.writer.upload_concurrency as u64 + 1);
        Some(
            (limit / 100 * USABLE_PERCENT)
                .saturating_sub(BASE)
                .saturating_sub(writer),
        )
    }

    /// The fields of the "memory budget" log line, in MiB, with the
    /// connections the task reads with.
    #[must_use]
    pub fn fields(&self, read_width: usize) -> Vec<(&'static str, serde_json::Value)> {
        use serde_json::json;
        let mib = |b: usize| json!(b as u64 / MIB);
        vec![
            ("limit_mib", json!(self.limit.map(|l| l / MIB))),
            ("read_width", json!(read_width)),
            ("batch_mib", mib(self.batch.bytes)),
            ("row_group_mib", mib(self.writer.max_row_group_bytes)),
            ("upload_part_mib", mib(self.writer.upload_part_bytes)),
            ("upload_concurrency", json!(self.writer.upload_concurrency)),
            (
                "connections",
                json!((self.connections != usize::MAX).then_some(self.connections)),
            ),
            (
                "max_value_mib",
                json!(
                    (self.batch.max_value_bytes != usize::MAX)
                        .then_some(self.batch.max_value_bytes as u64 / MIB)
                ),
            ),
        ]
    }
}

fn to_usize(v: u64) -> usize {
    usize::try_from(v).unwrap_or(usize::MAX)
}

/// What the smallest settings hold besides [`BASE`].
fn smallest() -> u64 {
    Sizes {
        connections: 1,
        batch: MIN_BATCH,
        row_group: MIN_ROW_GROUP,
        part: MIN_PART,
        concurrency: 1,
    }
    .total()
}

/// The sizes the model is made of, in bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Sizes {
    connections: u64,
    batch: u64,
    row_group: u64,
    part: u64,
    concurrency: u64,
}

impl Sizes {
    fn of(batch: &BatchLimits, writer: &WriterOptions, connections: u64) -> Self {
        Self {
            connections,
            batch: batch.bytes as u64,
            row_group: writer.max_row_group_bytes as u64,
            part: writer.upload_part_bytes as u64,
            concurrency: writer.upload_concurrency as u64,
        }
    }

    fn uploads(&self) -> u64 {
        self.part * (self.concurrency + 1)
    }

    fn total(&self) -> u64 {
        self.connections * COPIES_PER_CONNECTION * self.batch + 2 * self.row_group + self.uploads()
    }

    /// The largest sizes under `ceiling` whose total is at most `data`,
    /// which is at least [`smallest`]. Uploads shrink first, as they only
    /// cost round trips; then the writer takes two fifths of what is left
    /// and the readers the rest, with as many connections as keep a batch
    /// at 4 MiB.
    fn fitting(data: u64, ceiling: &Self) -> Self {
        let (part, concurrency) = if data >= 5 * 3 * ceiling.part {
            (ceiling.part, 2.min(ceiling.concurrency))
        } else {
            (MIN_PART, 1)
        };
        let uploads = part * (concurrency + 1);
        let rest = data - uploads;
        // Two row groups take two fifths, so one takes a fifth.
        let row_group = (rest / 5).clamp(MIN_ROW_GROUP, ceiling.row_group);
        let readers = rest - 2 * row_group;
        let per_connection = COPIES_PER_CONNECTION * 4 * MIB;
        let connections = (readers / per_connection).clamp(1, ceiling.connections);
        let batch =
            (readers / (COPIES_PER_CONNECTION * connections)).clamp(MIN_BATCH, ceiling.batch);
        Self {
            connections,
            batch,
            row_group,
            part,
            concurrency,
        }
    }
}

/// The setting of the C library's allocator a stream task runs with, as an
/// environment variable the allocator reads when the process starts: blocks
/// of 1 MiB and more are mapped on their own and go back to the system when
/// freed. Left to itself, glibc raises that threshold up to 32 MiB as large
/// blocks are freed and then keeps them in its heap: measured with the real
/// binary, rows with 8 MiB values peaked at 490 MiB without the setting and
/// at 279 MiB with it, and rows of 2 KB at 358 MiB and 228 MiB. The budget
/// model above holds only with it.
pub const ALLOCATOR_ENV: (&str, &str) = ("MALLOC_MMAP_THRESHOLD_", "1048576");

/// Whether the process should start itself again with [`ALLOCATOR_ENV`]
/// set: a stream task on Linux with glibc whose environment does not set
/// the variable. `set` is whether the variable is in the environment, so
/// an operator's own value, and the second start, are left alone.
#[must_use]
pub fn restart_for_allocator(command: Option<&std::ffi::OsStr>, set: bool) -> bool {
    cfg!(all(target_os = "linux", target_env = "gnu"))
        && !set
        && command.is_some_and(|c| c == "stream")
}

/// The memory limit of this process: the smallest limit of its cgroup and
/// of every cgroup above it, read under `sys` (`/sys/fs/cgroup`) with the
/// process's own cgroup from `proc_cgroup` (`/proc/self/cgroup`). `None`
/// with no limit, off Linux, or when the files cannot be read.
#[must_use]
pub fn memory_limit(sys: &Path, proc_cgroup: &Path) -> Option<u64> {
    let own = std::fs::read_to_string(proc_cgroup).unwrap_or_default();
    // cgroup v2 is the line `0::/path`; v1 names its controllers.
    let (root, file, path) = own
        .lines()
        .find_map(|l| {
            let mut parts = l.splitn(3, ':');
            let (id, controllers, path) = (parts.next()?, parts.next()?, parts.next()?);
            if controllers.split(',').any(|c| c == "memory") {
                Some((sys.join("memory"), "memory.limit_in_bytes", path))
            } else if id == "0" && controllers.is_empty() {
                Some((sys.to_path_buf(), "memory.max", path))
            } else {
                None
            }
        })
        .or_else(|| {
            sys.join("memory.max")
                .exists()
                .then(|| (sys.to_path_buf(), "memory.max", "/"))
        })?;
    let mut dir = root.clone();
    let mut dirs = vec![dir.clone()];
    for part in path.split('/').filter(|p| !p.is_empty() && *p != "..") {
        dir = dir.join(part);
        dirs.push(dir.clone());
    }
    dirs.iter()
        .filter_map(|d| std::fs::read_to_string(d.join(file)).ok())
        .filter_map(|v| v.trim().parse::<u64>().ok())
        .filter(|v| *v < NO_LIMIT)
        .min()
}

/// The memory limit of this process on this machine.
#[must_use]
pub fn detect() -> Option<u64> {
    // The two paths are fixed; `memory_limit` is the tested part.
    memory_limit(Path::new("/sys/fs/cgroup"), Path::new("/proc/self/cgroup"))
}

#[cfg(test)]
mod tests;
