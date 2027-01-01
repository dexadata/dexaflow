//! Errors of the object storage source.
//!
//! Every error says which side is at fault: the stream definition
//! (`InvalidRequest`, `Refused`), the data (`Value`, `Format`), the input
//! changing under the plan (`ObjectChanged`, `SchemaChanged`), or the store
//! (`Store`).

pub use dexaflow_source_contract::SchemaChange;

/// Result of every fallible call of this crate.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Everything the object storage source can fail with.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The store failed.
    #[error("object store: {0}")]
    Store(#[from] object_store::Error),

    /// An object listed by the plan is gone or was rewritten: the input is
    /// no longer the one the plan fixed (ADR 0128 item 1). A retry cannot
    /// help; a new plan is needed.
    #[error("{path} changed after the plan listed it; a new plan is needed")]
    ObjectChanged {
        /// The object.
        path: String,
    },

    /// A file is not valid in its format.
    #[error("{path}: {reason}")]
    Format {
        /// The object.
        path: String,
        /// What is wrong.
        reason: String,
    },

    /// A column type with no lossless Arrow mapping, or a declared type the
    /// source does not parse (ADR 0128 item 6).
    #[error("column {column:?}: {reason}")]
    Refused {
        /// Column name.
        column: String,
        /// Why, and what to do instead.
        reason: String,
    },

    /// A value does not parse as its column's declared type. The read
    /// fails, it never guesses.
    #[error("{path}, column {column:?}, row {row}: {reason}")]
    Value {
        /// The object.
        path: String,
        /// Column name.
        column: String,
        /// Row number inside the file, counted from 0, header excluded.
        row: u64,
        /// What is wrong with the value.
        reason: String,
    },

    /// The files of one plan disagree on their schema, or the schema
    /// differs from the previous plan's under `on_schema_change: fail`.
    #[error("schema of {dataset} changed: {change}")]
    SchemaChanged {
        /// The dataset or the object.
        dataset: String,
        /// What changed.
        change: SchemaChange,
    },

    /// The request itself is invalid.
    #[error("invalid stream: {0}")]
    InvalidRequest(String),
}

impl From<parquet::errors::ParquetError> for Error {
    fn from(e: parquet::errors::ParquetError) -> Self {
        Self::Format {
            path: String::new(),
            reason: e.to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn errors_name_the_object() {
        let e = Error::ObjectChanged {
            path: "b/x.parquet".into(),
        };
        assert_eq!(
            e.to_string(),
            "b/x.parquet changed after the plan listed it; a new plan is needed"
        );
        let e = Error::Value {
            path: "a.csv".into(),
            column: "n".into(),
            row: 3,
            reason: "bad".into(),
        };
        assert_eq!(e.to_string(), "a.csv, column \"n\", row 3: bad");
        let e: Error = parquet::errors::ParquetError::General("broken".into()).into();
        assert!(matches!(e, Error::Format { ref reason, .. } if reason.contains("broken")));
    }
}
