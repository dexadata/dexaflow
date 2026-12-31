//! The Snowflake side of the warehouse commit protocol.

use dexaflow_engine_core::{CommitId, Cursor, Error, NameFold, SinkHead};
use dexaflow_engine_credentials::{Bearer, Fetch};
use dexaflow_sink_warehouse::{Column, Publish, PublishOutcome, Tables, Warehouse};

use crate::api::{Rows, SqlApi};
use crate::{SnowflakeTable, names, quote_column, sql};

/// What the stream asks of the target's layout: the columns Snowflake
/// clusters a new target by.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LayoutSpec {
    /// Clustering columns, as the stream names them.
    pub cluster_by: Vec<String>,
}

/// The clustering columns, checked against the staged schema.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Layout {
    /// The columns, as the stream names them.
    pub cluster_by: Vec<String>,
}

/// Snowflake, reached through the SQL API, reading the staged files
/// through an external stage.
#[derive(Debug)]
pub struct Snowflake<F: Fetch<Output = Bearer>> {
    api: SqlApi<F>,
    external_stage: String,
    stage_url: String,
}

fn check_stage(name: &str) -> Result<(), Error> {
    let ok = !name.is_empty()
        && name.split('.').all(|p| {
            !p.is_empty()
                && p.chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$')
        });
    if ok {
        Ok(())
    } else {
        Err(Error::Invalid(format!(
            "external stage {name:?} must be a plain database.schema.stage name"
        )))
    }
}

fn one_value(rows: &Rows, what: &str) -> Result<String, Error> {
    match rows.as_slice() {
        [row] => match row.first() {
            Some(Some(v)) => Ok(v.clone()),
            _ => Err(Error::store(format!(
                "Snowflake returned no value for {what}"
            ))),
        },
        _ => Err(Error::store(format!(
            "Snowflake returned {} rows for {what}, expected one",
            rows.len()
        ))),
    }
}

fn count(rows: &Rows, what: &str) -> Result<u64, Error> {
    let v = one_value(rows, what)?;
    v.parse()
        .map_err(|_| Error::store(format!("Snowflake returned {v:?} as the count of {what}")))
}

impl<F: Fetch<Output = Bearer>> Snowflake<F> {
    /// A warehouse that runs statements through `api` and reads staged
    /// files through `external_stage` (`DB.SCHEMA.STAGE`, created by the
    /// account's administrator), whose URL is `stage_url`: every staged URI
    /// must start with it.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the stage name is not plain or the URL is
    /// empty.
    pub fn new(api: SqlApi<F>, external_stage: &str, stage_url: &str) -> Result<Self, Error> {
        check_stage(external_stage)?;
        if stage_url.is_empty() {
            return Err(Error::Invalid("the external stage URL is empty".into()));
        }
        let mut url = stage_url.to_owned();
        if !url.ends_with('/') {
            url.push('/');
        }
        Ok(Self {
            api,
            external_stage: external_stage.to_owned(),
            stage_url: url,
        })
    }

    /// The paths of `uris` within the external stage.
    fn relative(&self, uris: &[String]) -> Result<Vec<String>, Error> {
        uris.iter()
            .map(|u| {
                let p = u.strip_prefix(&self.stage_url).ok_or_else(|| {
                    Error::Invalid(format!(
                        "staged file {u} is not under the external stage URL {}",
                        self.stage_url
                    ))
                })?;
                sql::check_path(p)?;
                Ok(p.to_owned())
            })
            .collect()
    }

    async fn once(&self, statement: &str) -> Result<Rows, Error> {
        // A statement the driver never asks about again still gets one id
        // for all the requests that send it.
        let id = uuid::Uuid::new_v4().to_string();
        self.api.run(&id, statement).await
    }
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

impl<F: Fetch<Output = Bearer>> Warehouse for Snowflake<F> {
    type Table = SnowflakeTable;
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

    async fn head(&self, tables: &Tables<SnowflakeTable>) -> Result<Option<SinkHead>, Error> {
        let rows = self.once(&sql::head(tables)).await?;
        let row = match rows.as_slice() {
            [] => return Ok(None),
            [row] => row,
            _ => {
                return Err(Error::Invalid(format!(
                    "{} holds {} rows, not one",
                    tables.head.sql(),
                    rows.len()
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
        tables: &Tables<SnowflakeTable>,
        commit_id: &CommitId,
    ) -> Result<bool, Error> {
        let rows = self.once(&sql::committed(tables, commit_id)).await?;
        Ok(count(&rows, "the log")? > 0)
    }

    async fn load(
        &self,
        statement_id: &str,
        uris: &[String],
        stage: &SnowflakeTable,
        _layout: &Layout,
    ) -> Result<u64, Error> {
        let files = self.relative(uris)?;
        let rows = self
            .api
            .run(
                statement_id,
                &sql::load(stage, &self.external_stage, &files),
            )
            .await?;
        count(&rows, "the stage")
    }

    async fn prepare(
        &self,
        tables: &Tables<SnowflakeTable>,
        stage: Option<&SnowflakeTable>,
        layout: &Layout,
    ) -> Result<(), Error> {
        self.once(&sql::prepare(tables, stage, &layout.cluster_by)?)
            .await
            .map(|_| ())
    }

    async fn publish(
        &self,
        statement_id: &str,
        publish: &Publish<SnowflakeTable>,
    ) -> Result<PublishOutcome, Error> {
        let rows = self.api.run(statement_id, &sql::publish(publish)?).await?;
        match one_value(&rows, "the publish")?.as_str() {
            "applied" => Ok(PublishOutcome::Applied),
            "already_applied" => Ok(PublishOutcome::AlreadyApplied),
            other => Err(Error::store(format!("the publish answered {other:?}"))),
        }
    }

    fn name_fold(&self) -> NameFold {
        NameFold::Upper
    }

    async fn columns(&self, table: &SnowflakeTable) -> Result<Option<Vec<Column>>, Error> {
        let rows = self.once(&sql::columns(table)).await?;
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
                    "Snowflake listed a column of {} without a name or type",
                    table.sql()
                ))),
            })
            .collect::<Result<Vec<_>, _>>()
            .map(Some)
    }

    async fn drop_table(&self, table: &SnowflakeTable) -> Result<(), Error> {
        self.once(&sql::drop_table(table)).await.map(|_| ())
    }
}
