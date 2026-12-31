//! BigQuery names the sink writes into SQL and job ids, checked once so
//! every statement can quote them without escaping.

use dexaflow_engine_core::Error;

/// A table, by project, dataset and table id.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TableId {
    project: String,
    dataset: String,
    table: String,
}

fn check(what: &str, value: &str, max: usize, ok: impl Fn(char) -> bool) -> Result<(), Error> {
    if value.is_empty() || value.len() > max || !value.chars().all(ok) {
        return Err(Error::Invalid(format!(
            "BigQuery {what} {value:?} is not valid"
        )));
    }
    Ok(())
}

impl TableId {
    /// A table id. The project allows lowercase letters, digits, hyphens,
    /// dots and colons (a domain scoped project); the dataset letters,
    /// digits and underscores; the table those and hyphens. Wider table
    /// names that BigQuery accepts (Unicode, spaces) are refused here.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when a part breaks these rules.
    pub fn new(project: &str, dataset: &str, table: &str) -> Result<Self, Error> {
        check("project", project, 128, |c| {
            c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '-' | '.' | ':')
        })?;
        check("dataset", dataset, 1024, |c| {
            c.is_ascii_alphanumeric() || c == '_'
        })?;
        check("table", table, 1024, |c| {
            c.is_ascii_alphanumeric() || matches!(c, '_' | '-')
        })?;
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

    /// The dataset.
    #[must_use]
    pub fn dataset(&self) -> &str {
        &self.dataset
    }

    /// The table.
    #[must_use]
    pub fn table(&self) -> &str {
        &self.table
    }

    /// The table quoted for GoogleSQL.
    #[must_use]
    pub fn sql(&self) -> String {
        format!("`{}.{}.{}`", self.project, self.dataset, self.table)
    }

    /// The table as `project.dataset.table`, the key the sink's own tables
    /// record it by.
    #[must_use]
    pub fn key(&self) -> String {
        format!("{}.{}.{}", self.project, self.dataset, self.table)
    }

    /// Another table of the same dataset. `table` follows the rules of
    /// [`TableId::new`].
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when `table` is not valid.
    pub fn sibling(&self, table: &str) -> Result<Self, Error> {
        Self::new(&self.project, &self.dataset, table)
    }
}

/// A column name quoted for GoogleSQL.
///
/// # Errors
///
/// [`Error::Invalid`] for a name BigQuery refuses or that would need
/// escaping: empty, over 300 characters, or with a backtick, a backslash or
/// a control character.
pub fn quote_column(name: &str) -> Result<String, Error> {
    if name.is_empty()
        || name.chars().count() > 300
        || name
            .chars()
            .any(|c| c == '`' || c == '\\' || c.is_control())
    {
        return Err(Error::Invalid(format!(
            "column name {name:?} cannot be loaded into BigQuery"
        )));
    }
    Ok(format!("`{name}`"))
}

/// A job id: letters, digits, underscores and hyphens, at most 1024.
///
/// # Errors
///
/// [`Error::Invalid`] otherwise.
pub fn check_job_id(id: &str) -> Result<(), Error> {
    check("job id", id, 1024, |c| {
        c.is_ascii_alphanumeric() || matches!(c, '_' | '-')
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn table_ids_quote_and_key_the_three_parts() {
        let t = TableId::new("my-proj", "lake_1", "orders-v2").unwrap();
        assert_eq!(t.sql(), "`my-proj.lake_1.orders-v2`");
        assert_eq!(t.key(), "my-proj.lake_1.orders-v2");
        assert_eq!(
            t.sibling("_dexaflow_streams").unwrap().sql(),
            "`my-proj.lake_1._dexaflow_streams`"
        );
        assert_eq!(
            TableId::new("example.com:p", "d", "t").unwrap().project(),
            "example.com:p"
        );
    }

    #[test]
    fn table_ids_refuse_what_would_need_escaping() {
        for (p, d, t) in [
            ("", "d", "t"),
            ("P", "d", "t"),
            ("p`x", "d", "t"),
            ("p", "d-x", "t"),
            ("p", "", "t"),
            ("p", "d", ""),
            ("p", "d", "t`;DROP"),
            ("p", "d", "a b"),
            ("p", "d", "a.b"),
        ] {
            assert!(TableId::new(p, d, t).is_err(), "{p} {d} {t}");
        }
        assert!(TableId::new(&"p".repeat(129), "d", "t").is_err());
        assert!(TableId::new(&"p".repeat(128), "d", "t").is_ok());
    }

    #[test]
    fn columns_are_quoted_or_refused() {
        assert_eq!(quote_column("order id").unwrap(), "`order id`");
        assert_eq!(quote_column("ação").unwrap(), "`ação`");
        for bad in ["", "a`b", "a\\b", "a\nb"] {
            assert!(quote_column(bad).is_err(), "{bad:?}");
        }
        assert!(quote_column(&"x".repeat(301)).is_err());
        assert!(quote_column(&"x".repeat(300)).is_ok());
    }

    #[test]
    fn job_ids_are_checked() {
        assert!(check_job_id("dexaflow_load_ab-1").is_ok());
        assert!(check_job_id("a.b").is_err());
        assert!(check_job_id("").is_err());
        assert!(check_job_id(&"a".repeat(1025)).is_err());
    }
}
