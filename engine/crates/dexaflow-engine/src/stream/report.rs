//! What a stream task tells the outside: JSON log lines on stderr with the
//! attempt keys of the observability conventions, the result file the agent
//! pushes as the task's return value, and the outcome metrics file the agent
//! reports to the control plane (rows and bytes; the agent measures CPU and
//! peak memory itself).

use std::io::Write;
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{Map, Value, json};

use super::{Identity, Role};

/// Names the file the outcome metrics go to (ADR 0126, the task outcome's
/// optional fields). Unset, nothing is written.
pub const METRICS_FILE_ENV: &str = "DEXAFLOW_TASK_METRICS_PATH";

/// Writes one JSON object per line, with the keys every Dexaflow component
/// uses for an attempt.
pub struct Log<'a> {
    out: &'a mut dyn Write,
    base: Map<String, Value>,
}

impl<'a> Log<'a> {
    /// A log for one attempt of `stream`'s `role` task.
    pub fn new(out: &'a mut dyn Write, task: &Identity, stream: &str, role: Role) -> Self {
        let mut base = Map::new();
        base.insert("tenant_id".into(), json!(task.tenant_id));
        base.insert("dag_id".into(), json!(task.dag_id));
        base.insert("run_id".into(), json!(task.run_id));
        base.insert("task_id".into(), json!(task.task_id));
        base.insert("try_number".into(), json!(task.try_number));
        base.insert("stream".into(), json!(stream));
        base.insert("role".into(), json!(role.to_string()));
        Self { out, base }
    }

    /// Writes one line at `level` with `msg` and `fields`.
    ///
    /// # Errors
    ///
    /// Returns the error of a failed write.
    pub fn line(
        &mut self,
        level: &str,
        msg: &str,
        fields: &[(&str, Value)],
    ) -> std::io::Result<()> {
        let mut obj = Map::new();
        let millis = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis());
        obj.insert(
            "time_unix_ms".into(),
            json!(u64::try_from(millis).unwrap_or(u64::MAX)),
        );
        obj.insert("level".into(), json!(level));
        obj.insert("msg".into(), json!(msg));
        obj.insert("component".into(), json!("dexaflow-engine"));
        for (k, v) in &self.base {
            obj.insert(k.clone(), v.clone());
        }
        for (k, v) in fields {
            obj.insert((*k).to_owned(), v.clone());
        }
        writeln!(self.out, "{}", Value::Object(obj))
    }

    /// An info line.
    ///
    /// # Errors
    ///
    /// Returns the error of a failed write.
    pub fn info(&mut self, msg: &str, fields: &[(&str, Value)]) -> std::io::Result<()> {
        self.line("INFO", msg, fields)
    }

    /// A warning line.
    ///
    /// # Errors
    ///
    /// Returns the error of a failed write.
    pub fn warn(&mut self, msg: &str, fields: &[(&str, Value)]) -> std::io::Result<()> {
        self.line("WARN", msg, fields)
    }

    /// An error line.
    ///
    /// # Errors
    ///
    /// Returns the error of a failed write.
    pub fn error(&mut self, msg: &str, error: &str) -> std::io::Result<()> {
        self.line("ERROR", msg, &[("error", json!(error))])
    }
}

/// The rows and bytes of one attempt, the fields of the outcome metrics file
/// a stream task fills.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Counts {
    /// Rows read from the source.
    pub rows_read: u64,
    /// Rows written to staging.
    pub rows_written: u64,
    /// Bytes read from the source, as Arrow holds them.
    pub bytes_read: u64,
    /// Bytes of the files written.
    pub bytes_written: u64,
    /// Values the read kept in `_rescued_data` (ADR 0128 item 6).
    pub values_rescued: u64,
}

/// Writes `counts` to the metrics file `env` names, if any.
///
/// # Errors
///
/// Returns the error of a failed write.
pub fn write_metrics(env: &dyn Fn(&str) -> Option<String>, counts: Counts) -> std::io::Result<()> {
    let Some(path) = env(METRICS_FILE_ENV).filter(|p| !p.is_empty()) else {
        return Ok(());
    };
    let mut body = json!({
        "rows_read": counts.rows_read,
        "rows_written": counts.rows_written,
        "bytes_read": counts.bytes_read,
        "bytes_written": counts.bytes_written,
    });
    // Only a run that rescued values says so, so every other run writes
    // the file it always wrote.
    if counts.values_rescued > 0 {
        body["values_rescued"] = json!(counts.values_rescued);
    }
    std::fs::write(path, body.to_string())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    #[test]
    fn an_error_line_carries_the_level_the_message_and_the_error() {
        let mut out = Vec::new();
        let task = Identity {
            dag_id: "etl".into(),
            ..Identity::default()
        };
        Log::new(&mut out, &task, "orders", Role::Data)
            .error("stage failed", "disk full")
            .unwrap();
        let line: Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(line["level"], "ERROR");
        assert_eq!(line["msg"], "stage failed");
        assert_eq!(line["error"], "disk full");
        assert_eq!(line["dag_id"], "etl");
        assert_eq!(line["stream"], "orders");
    }
}
