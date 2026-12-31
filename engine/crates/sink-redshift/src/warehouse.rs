//! The Redshift side of the warehouse commit protocol.

use dexaflow_engine_core::{CommitId, Cursor, Error, NameFold, SinkHead};
use dexaflow_sink_warehouse::{Column, Publish, PublishOutcome, Tables, Warehouse};

use crate::api::{DataApi, Outcome, Rows};
use crate::{MAX_SORT_COLUMNS, RedshiftTable, names, quote_column, sql};

/// What the stream asks of the target's layout: the sort key of a new
/// target.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LayoutSpec {
    /// Sort key columns, as the stream names them.
    pub sort_by: Vec<String>,
}

/// The staged columns with their Redshift types (the stage and a new
/// target are created with them), and the sort key.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Layout {
    /// Each column's name and Redshift type, in the staged order.
    pub columns: Vec<(String, String)>,
    /// The sort key columns.
    pub sort_by: Vec<String>,
}

/// Redshift, reached through the Data API, reading the staged files from
/// S3 with `COPY` as `iam_role` (`default`, or a role ARN the cluster or
/// workgroup may assume).
#[derive(Debug)]
pub struct Redshift {
    api: DataApi,
    iam_role: String,
}

fn one_value(rows: &Rows, what: &str) -> Result<String, Error> {
    match rows.as_slice() {
        [row] => match row.first() {
            Some(Some(v)) => Ok(v.clone()),
            _ => Err(Error::store(format!(
                "Redshift returned no value for {what}"
            ))),
        },
        _ => Err(Error::store(format!(
            "Redshift returned {} rows for {what}, expected one",
            rows.len()
        ))),
    }
}

fn count(rows: &Rows, what: &str) -> Result<u64, Error> {
    let v = one_value(rows, what)?;
    v.parse()
        .map_err(|_| Error::store(format!("Redshift returned {v:?} as the count of {what}")))
}

/// Each top level field of an Iceberg JSON schema with its Redshift type.
fn staged_columns(table_schema: &str) -> Result<Vec<(String, String)>, Error> {
    let v: serde_json::Value = serde_json::from_str(table_schema)
        .map_err(|e| Error::Invalid(format!("the staged schema does not decode: {e}")))?;
    let fields = v
        .get("fields")
        .and_then(|f| f.as_array())
        .ok_or_else(|| Error::Invalid("the staged schema has no fields".into()))?;
    fields
        .iter()
        .map(|f| {
            let name = f
                .get("name")
                .and_then(|n| n.as_str())
                .ok_or_else(|| Error::Invalid("a staged field has no name".into()))?;
            let kind = f.get("type").and_then(|t| t.as_str()).ok_or_else(|| {
                Error::Invalid(format!(
                    "staged column {name} has a nested type Redshift does not load"
                ))
            })?;
            quote_column(name)?;
            Ok((name.to_owned(), sql::column_type(kind)?))
        })
        .collect()
}

impl Redshift {
    /// A warehouse that runs batches through `api` and copies as
    /// `iam_role`.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the role is neither `default` nor a role ARN.
    pub fn new(api: DataApi, iam_role: &str) -> Result<Self, Error> {
        sql::check_role(iam_role)?;
        Ok(Self {
            api,
            iam_role: iam_role.to_owned(),
        })
    }
}

impl Warehouse for Redshift {
    type Table = RedshiftTable;
    type LayoutSpec = LayoutSpec;
    type Layout = Layout;

    fn statement_id(
        &self,
        kind: &str,
        commit_id: &CommitId,
        attempt: (u32, u64),
        run: u32,
    ) -> Result<String, Error> {
        Ok(names::statement_id(kind, commit_id, attempt, run))
    }

    fn check_column(&self, name: &str) -> Result<(), Error> {
        quote_column(name).map(|_| ())
    }

    fn resolve_layout(&self, spec: &LayoutSpec, table_schema: &str) -> Result<Layout, Error> {
        let columns = staged_columns(table_schema)?;
        if spec.sort_by.len() > MAX_SORT_COLUMNS {
            return Err(Error::Invalid(format!(
                "sort_by names {} columns; the sink sorts by at most {MAX_SORT_COLUMNS}",
                spec.sort_by.len()
            )));
        }
        for c in &spec.sort_by {
            if !columns.iter().any(|(n, _)| n == c) {
                return Err(Error::Invalid(format!(
                    "sort column {c:?} is not a column of the stream"
                )));
            }
        }
        Ok(Layout {
            columns,
            sort_by: spec.sort_by.clone(),
        })
    }

    fn name_fold(&self) -> NameFold {
        NameFold::Lower
    }

    async fn head(&self, tables: &Tables<RedshiftTable>) -> Result<Option<SinkHead>, Error> {
        let rows = self.api.run(None, &sql::head(tables)).await?;
        let row = match rows.as_slice() {
            [] => return Ok(None),
            [row] => row,
            more => {
                return Err(Error::Invalid(format!(
                    "{} holds {} rows, not one",
                    tables.head.sql(),
                    more.len()
                )));
            }
        };
        let Some(Some(commit)) = row.first() else {
            return Ok(None);
        };
        let commit_id = CommitId::parse(commit)
            .map_err(|_| Error::Invalid(format!("the head holds commit id {commit:?}")))?;
        let cursor = row.get(1).cloned().flatten().map(Cursor);
        let identity = match row.get(2).cloned().flatten() {
            Some(json) => Some(serde_json::from_str(&json).map_err(|e| {
                Error::Invalid(format!("the head's identity does not decode: {e}"))
            })?),
            None => None,
        };
        Ok(Some(SinkHead {
            commit_id,
            cursor,
            identity,
        }))
    }

    async fn committed(
        &self,
        tables: &Tables<RedshiftTable>,
        commit_id: &CommitId,
    ) -> Result<bool, Error> {
        let rows = self
            .api
            .run(None, &sql::committed(tables, commit_id))
            .await?;
        Ok(count(&rows, "the log")? > 0)
    }

    async fn load(
        &self,
        statement_id: &str,
        uris: &[String],
        stage: &RedshiftTable,
        layout: &Layout,
    ) -> Result<u64, Error> {
        let batches = sql::load(stage, &layout.columns, uris, &self.iam_role)?;
        for (k, b) in batches.iter().enumerate() {
            self.api
                .run(Some(&format!("{statement_id}-{k}")), b)
                .await?;
        }
        let rows = self
            .api
            .run(Some(&format!("{statement_id}-count")), &sql::count(stage))
            .await?;
        count(&rows, "the stage")
    }

    async fn prepare(
        &self,
        tables: &Tables<RedshiftTable>,
        stage: Option<&RedshiftTable>,
        layout: &Layout,
    ) -> Result<(), Error> {
        let columns = stage.map(|_| layout.columns.as_slice());
        self.api
            .run(None, &sql::prepare(tables, columns, &layout.sort_by)?)
            .await
            .map(|_| ())
    }

    async fn publish(
        &self,
        statement_id: &str,
        publish: &Publish<RedshiftTable>,
    ) -> Result<PublishOutcome, Error> {
        match self
            .api
            .outcome(Some(statement_id), &sql::publish(publish)?)
            .await?
        {
            Outcome::Rows(_) => Ok(PublishOutcome::Applied),
            Outcome::AlreadyApplied => Ok(PublishOutcome::AlreadyApplied),
        }
    }

    async fn columns(&self, table: &RedshiftTable) -> Result<Option<Vec<Column>>, Error> {
        let rows = self.api.run(None, &sql::columns(table)).await?;
        if rows.is_empty() {
            return Ok(None);
        }
        rows.into_iter()
            .map(|row| match row.as_slice() {
                [Some(name), Some(kind), ..] => Ok(Column {
                    name: name.clone(),
                    kind: kind.clone(),
                }),
                _ => Err(Error::store(format!(
                    "Redshift listed a column of {} without a name or type",
                    table.sql()
                ))),
            })
            .collect::<Result<Vec<_>, _>>()
            .map(Some)
    }

    async fn drop_table(&self, table: &RedshiftTable) -> Result<(), Error> {
        self.api
            .run(None, &sql::drop_table(table))
            .await
            .map(|_| ())
    }
}
