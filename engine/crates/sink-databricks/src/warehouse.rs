//! The Databricks side of the warehouse commit protocol.

use dexaflow_engine_core::{CommitId, Cursor, Error, SinkHead};
use dexaflow_engine_credentials::{Bearer, Fetch};
use dexaflow_sink_warehouse::{Column, Publish, PublishOutcome, Tables, Warehouse};

use crate::api::{Outcome, Rows, StatementApi};
use crate::{DatabricksTable, MAX_CLUSTER_COLUMNS, names, quote_column, sql};

/// What the stream asks of the target's layout: the liquid clustering
/// keys of a new target.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LayoutSpec {
    /// Clustering columns, as the stream names them.
    pub cluster_by: Vec<String>,
}

/// The clustering columns, checked against the staged schema.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Layout {
    /// The columns.
    pub cluster_by: Vec<String>,
}

/// Databricks, reached through the Statement Execution API on one SQL
/// warehouse, reading the staged files through Unity Catalog (an external
/// location or a volume must grant the warehouse's principal read on the
/// staging prefix).
#[derive(Debug)]
pub struct Databricks<F: Fetch<Output = Bearer>> {
    api: StatementApi<F>,
}

fn one_value(rows: &Rows, what: &str) -> Result<String, Error> {
    match rows.rows.as_slice() {
        [row] => match row.first() {
            Some(Some(v)) => Ok(v.clone()),
            _ => Err(Error::store(format!(
                "Databricks returned no value for {what}"
            ))),
        },
        _ => Err(Error::store(format!(
            "Databricks returned {} rows for {what}, expected one",
            rows.rows.len()
        ))),
    }
}

fn count(rows: &Rows, what: &str) -> Result<u64, Error> {
    let v = one_value(rows, what)?;
    v.parse()
        .map_err(|_| Error::store(format!("Databricks returned {v:?} as the count of {what}")))
}

/// The names of the top level fields of an Iceberg JSON schema.
fn field_names(table_schema: &str) -> Result<Vec<String>, Error> {
    let v: serde_json::Value = serde_json::from_str(table_schema)
        .map_err(|e| Error::Invalid(format!("the staged schema does not decode: {e}")))?;
    Ok(v.get("fields")
        .and_then(|f| f.as_array())
        .map_or_else(Vec::new, |fs| {
            fs.iter()
                .filter_map(|f| f.get("name").and_then(|n| n.as_str()).map(str::to_owned))
                .collect()
        }))
}

impl<F: Fetch<Output = Bearer>> Databricks<F> {
    /// A warehouse that runs statements through `api`.
    #[must_use]
    pub const fn new(api: StatementApi<F>) -> Self {
        Self { api }
    }

    /// Whether `table` has catalog commits, which a table written in a
    /// multi statement transaction needs.
    async fn catalog_managed(&self, table: &DatabricksTable) -> Result<bool, Error> {
        let rows = self.api.run(&sql::detail(table)).await?;
        let features = rows.first("tableFeatures").unwrap_or("");
        Ok(features.contains("\"catalogManaged\""))
    }
}

impl<F: Fetch<Output = Bearer>> Warehouse for Databricks<F> {
    type Table = DatabricksTable;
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
        if spec.cluster_by.is_empty() {
            return Ok(Layout::default());
        }
        if spec.cluster_by.len() > MAX_CLUSTER_COLUMNS {
            return Err(Error::Invalid(format!(
                "cluster_by names {} columns; Delta clusters by at most {MAX_CLUSTER_COLUMNS}",
                spec.cluster_by.len()
            )));
        }
        let fields = field_names(table_schema)?;
        for c in &spec.cluster_by {
            quote_column(c)?;
            if !fields.iter().any(|f| f == c) {
                return Err(Error::Invalid(format!(
                    "cluster column {c:?} is not a column of the stream"
                )));
            }
        }
        Ok(Layout {
            cluster_by: spec.cluster_by.clone(),
        })
    }

    async fn check_target(&self, tables: &Tables<DatabricksTable>) -> Result<(), Error> {
        if self.catalog_managed(&tables.target).await? {
            return Ok(());
        }
        Err(Error::Invalid(format!(
            "{} must be a Unity Catalog managed table with catalog commits, which the publish \
             transaction needs; run ALTER TABLE {} SET TBLPROPERTIES ({})",
            tables.target.sql(),
            tables.target.sql(),
            sql::CATALOG_MANAGED
        )))
    }

    async fn head(&self, tables: &Tables<DatabricksTable>) -> Result<Option<SinkHead>, Error> {
        let rows = self.api.run(&sql::head(tables)).await?;
        let row = match rows.rows.as_slice() {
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
        tables: &Tables<DatabricksTable>,
        commit_id: &CommitId,
    ) -> Result<bool, Error> {
        let rows = self.api.run(&sql::committed(tables, commit_id)).await?;
        Ok(count(&rows, "the log")? > 0)
    }

    async fn load(
        &self,
        statement_id: &str,
        uris: &[String],
        stage: &DatabricksTable,
        _layout: &Layout,
    ) -> Result<u64, Error> {
        let statement = sql::tagged(statement_id, &sql::load(stage, uris)?);
        self.api.run(&statement).await?;
        let rows = self.api.run(&sql::count(stage)).await?;
        count(&rows, "the stage")
    }

    async fn prepare(
        &self,
        tables: &Tables<DatabricksTable>,
        stage: Option<&DatabricksTable>,
        layout: &Layout,
    ) -> Result<(), Error> {
        self.api
            .run(&sql::prepare(tables, stage, &layout.cluster_by)?)
            .await
            .map(|_| ())
    }

    async fn publish(
        &self,
        statement_id: &str,
        publish: &Publish<DatabricksTable>,
    ) -> Result<PublishOutcome, Error> {
        let statement = sql::tagged(statement_id, &sql::publish(publish)?);
        match self.api.outcome(&statement).await? {
            Outcome::Rows(_) => Ok(PublishOutcome::Applied),
            Outcome::AlreadyApplied => Ok(PublishOutcome::AlreadyApplied),
        }
    }

    async fn columns(&self, table: &DatabricksTable) -> Result<Option<Vec<Column>>, Error> {
        let rows = self.api.run(&sql::columns(table)).await?;
        if rows.rows.is_empty() {
            return Ok(None);
        }
        rows.rows
            .into_iter()
            .map(|row| match row.as_slice() {
                [Some(name), Some(kind), ..] => Ok(Column {
                    name: name.clone(),
                    kind: kind.clone(),
                }),
                _ => Err(Error::store(format!(
                    "Databricks listed a column of {} without a name or type",
                    table.sql()
                ))),
            })
            .collect::<Result<Vec<_>, _>>()
            .map(Some)
    }

    async fn drop_table(&self, table: &DatabricksTable) -> Result<(), Error> {
        self.api.run(&sql::drop_table(table)).await.map(|_| ())
    }
}
