//! Table names and the SQL text a row restriction is made of.

use serde::{Deserialize, Serialize};

use crate::{Error, Result};

/// A BigQuery table, `project.dataset.table`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableRef {
    project: String,
    dataset: String,
    table: String,
}

impl TableRef {
    /// Parses `project.dataset.table`, or `dataset.table` in
    /// `default_project`.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidRequest`] for another shape or for a part BigQuery
    /// would refuse.
    pub fn parse(name: &str, default_project: Option<&str>) -> Result<Self> {
        let parts: Vec<&str> = name.split('.').collect();
        let (project, dataset, table) = match parts.as_slice() {
            [p, d, t] => (*p, *d, *t),
            [d, t] => (
                default_project.ok_or_else(|| {
                    Error::InvalidRequest(format!(
                        "table {name:?} names no project and the connection has none"
                    ))
                })?,
                *d,
                *t,
            ),
            _ => {
                return Err(Error::InvalidRequest(format!(
                    "table {name:?} is not dataset.table or project.dataset.table"
                )));
            }
        };
        Self::new(project, dataset, table)
    }

    /// A table from its parts.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidRequest`] when a part has characters BigQuery
    /// refuses there: a project of letters, digits and `-` (a legacy
    /// `domain:` prefix allowed), a dataset of letters, digits and `_`, a
    /// table of letters, digits, `_`, `-`, `$` (a partition decorator is
    /// refused) and spaces.
    pub fn new(project: &str, dataset: &str, table: &str) -> Result<Self> {
        let bad = |what: &str, v: &str| {
            Error::InvalidRequest(format!("{what} {v:?} is not a valid BigQuery {what} name"))
        };
        let project_ok = !project.is_empty()
            && project.len() <= 128
            && project
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | ':' | '.'));
        if !project_ok {
            return Err(bad("project", project));
        }
        let dataset_ok = !dataset.is_empty()
            && dataset.len() <= 1024
            && dataset
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_');
        if !dataset_ok {
            return Err(bad("dataset", dataset));
        }
        let table_ok = !table.is_empty()
            && table.len() <= 1024
            && table
                .chars()
                .all(|c| c.is_alphanumeric() || matches!(c, '_' | '-' | ' '));
        if !table_ok {
            return Err(bad("table", table));
        }
        Ok(Self {
            project: project.to_owned(),
            dataset: dataset.to_owned(),
            table: table.to_owned(),
        })
    }

    /// The project.
    #[must_use]
    pub fn project(&self) -> &str {
        &self.project
    }

    /// The Storage API resource name,
    /// `projects/p/datasets/d/tables/t`.
    #[must_use]
    pub fn resource(&self) -> String {
        format!(
            "projects/{}/datasets/{}/tables/{}",
            self.project, self.dataset, self.table
        )
    }
}

impl std::fmt::Display for TableRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}.{}.{}", self.project, self.dataset, self.table)
    }
}

/// A column name quoted for a row restriction.
///
/// # Errors
///
/// [`Error::InvalidRequest`] for a name BigQuery cannot have (empty, longer
/// than 300 characters) or one with a backtick, a backslash or a control
/// character, which no quoting here may carry.
pub(crate) fn quote_column(name: &str) -> Result<String> {
    let ok = !name.is_empty()
        && name.chars().count() <= 300
        && !name
            .chars()
            .any(|c| c == '`' || c == '\\' || c.is_control());
    if ok {
        Ok(format!("`{name}`"))
    } else {
        Err(Error::InvalidRequest(format!(
            "column {name:?} cannot be named in a row restriction"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_parse_with_and_without_a_project() {
        let t = TableRef::parse("p-1.ds_a.events", None).unwrap();
        assert_eq!(t.resource(), "projects/p-1/datasets/ds_a/tables/events");
        assert_eq!(t.to_string(), "p-1.ds_a.events");
        let t = TableRef::parse("ds.t", Some("billing-p")).unwrap();
        assert_eq!(t.project(), "billing-p");
        assert!(TableRef::parse("ds.t", None).is_err());
        assert!(TableRef::parse("t", Some("p")).is_err());
        assert!(TableRef::parse("a.b.c.d", Some("p")).is_err());
    }

    #[test]
    fn parts_bigquery_refuses_are_refused() {
        for (p, d, t) in [
            ("p", "d-x", "t"),
            ("p", "d", "t$20260101"),
            ("p/x", "d", "t"),
            ("", "d", "t"),
            ("p", "", "t"),
            ("p", "d", ""),
            ("p", "d", "t/../u"),
        ] {
            assert!(TableRef::new(p, d, t).is_err(), "{p}.{d}.{t}");
        }
        assert!(TableRef::new("example.com:p", "d", "t x").is_ok());
    }

    #[test]
    fn columns_are_quoted_or_refused() {
        assert_eq!(quote_column("updated at").unwrap(), "`updated at`");
        for bad in ["", "a`b", "a\\b", "a\nb", &"x".repeat(301)] {
            assert!(quote_column(bad).is_err(), "{bad:?}");
        }
    }
}
