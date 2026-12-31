//! What a warehouse sink asks of its warehouse, as operations rather than
//! SQL, so the protocol is tested against an in memory warehouse with the
//! same rules and the SQL against the real service.

use std::fmt::Debug;
use std::future::Future;

use arrow_schema::DataType;
use dexaflow_engine_core::{
    CommitId, Cursor, Error, Expected, LoadMode, NameFold, SinkHead, StreamIdentity,
};

/// A table name of one warehouse, checked so every statement can quote it
/// without escaping.
pub trait TableName: Debug + Clone + PartialEq + Eq + Send + Sync {
    /// The table's own name, without its schema or project.
    fn table(&self) -> &str;

    /// The fully qualified name, the key the sink's own tables record it
    /// by.
    fn key(&self) -> String;

    /// Another table beside this one.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when `table` is not a valid name there.
    fn sibling(&self, table: &str) -> Result<Self, Error>;
}

/// The tables of one target: the target itself, its head (one row: the
/// last commit and the stored cursor) and its commit log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tables<T> {
    /// The table readers query.
    pub target: T,
    /// `_dexaflow_<table>_head`.
    pub head: T,
    /// `_dexaflow_<table>_log`.
    pub log: T,
}

impl<T: TableName> Tables<T> {
    /// The tables of `target`. Each target has its own head and log, so
    /// publishes to different targets never conflict.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the derived names are too long.
    pub fn of(target: T) -> Result<Self, Error> {
        let head = target.sibling(&format!("_dexaflow_{}_head", target.table()))?;
        let log = target.sibling(&format!("_dexaflow_{}_log", target.table()))?;
        Ok(Self { target, head, log })
    }

    /// The staging table of one commit.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the derived name is too long.
    pub fn stage(&self, commit_id: &CommitId) -> Result<T, Error> {
        self.target.sibling(&format!(
            "_dexaflow_{}_stage_{}",
            self.target.table(),
            commit_id
        ))
    }
}

/// One publish: the transaction of ADR 0127 item 6.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Publish<T> {
    /// The tables.
    pub tables: Tables<T>,
    /// The loaded stage, or `None` for a generation without rows.
    pub stage: Option<T>,
    /// The columns, in the order the stage has them.
    pub columns: Vec<String>,
    /// Replace or append.
    pub mode: LoadMode,
    /// The precondition, checked against the head row.
    pub expected: Expected,
    /// The commit id, recorded in the log.
    pub commit_id: CommitId,
    /// The cursor the head row stores.
    pub cursor_to: Option<Cursor>,
    /// Who publishes, which the head row records (ADR 0127 amendment of
    /// 2026-12-30).
    pub identity: StreamIdentity,
    /// `tenant/dag/stream`, for the log.
    pub stream: String,
    /// The generation key, for the log.
    pub generation: String,
    /// Rows the generation publishes.
    pub rows: u64,
}

/// What a publish did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublishOutcome {
    /// This transaction published.
    Applied,
    /// The log already had the commit id; nothing changed.
    AlreadyApplied,
}

/// A column of a table, with the type name the warehouse gives it
/// (`INT64`, `NUMBER`, `BIGINT`, ...).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Column {
    /// The column name.
    pub name: String,
    /// The type, as the warehouse names it.
    pub kind: String,
}

/// The operations a warehouse sink needs.
///
/// A statement id names one statement for good: a second call with the
/// same id returns what the first did and never runs it again, and a failed
/// statement's id is not reused. `BigQuery` job ids, Snowflake request ids,
/// Databricks statement ids and Redshift statement ids can all be asked
/// about again; that is what makes a load or a publish idempotent within
/// one commit task attempt.
pub trait Warehouse: Send + Sync {
    /// The warehouse's table names.
    type Table: TableName;
    /// What the stream asks of the target's layout (partitioning,
    /// clustering), as the stream wrote it.
    type LayoutSpec: Debug + Default + Send + Sync;
    /// The layout resolved against the staged schema, as `prepare` needs it.
    type Layout: Debug + Default + Send + Sync;

    /// The statement id of the `run`-th statement of `kind` (`load`,
    /// `publish`) of `commit_id`, for the commit task's try and attempt
    /// epoch. The same arguments give the same id.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the id does not fit the warehouse's rules.
    fn statement_id(
        &self,
        kind: &str,
        commit_id: &CommitId,
        attempt: (u32, u64),
        run: u32,
    ) -> Result<String, Error>;

    /// Checks that `name` can be loaded as a column.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] for a name the warehouse refuses.
    fn check_column(&self, name: &str) -> Result<(), Error>;

    /// The layout of the target for `spec` and the staged `table_schema`
    /// (the Iceberg JSON schema of the manifest).
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the stream asks for a layout its columns
    /// cannot have.
    fn resolve_layout(
        &self,
        spec: &Self::LayoutSpec,
        table_schema: &str,
    ) -> Result<Self::Layout, Error>;

    /// The head row of `tables`, or `None` before the first publish.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the head table holds more than one row;
    /// [`Error::Store`] when the service fails.
    fn head(
        &self,
        tables: &Tables<Self::Table>,
    ) -> impl Future<Output = Result<Option<SinkHead>, Error>> + Send;

    /// Whether the log of `tables` records `commit_id`.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the service fails.
    fn committed(
        &self,
        tables: &Tables<Self::Table>,
        commit_id: &CommitId,
    ) -> impl Future<Output = Result<bool, Error>> + Send;

    /// Loads the Parquet files at `uris` into `stage`, replacing what it
    /// held, under `statement_id`, and returns the rows it loaded. `layout`
    /// is the one [`Warehouse::resolve_layout`] built from the staged
    /// schema, for a warehouse that must create the stage's columns itself.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the files cannot be loaded as they are;
    /// [`Error::Store`] when the service fails or the id belongs to a
    /// failed statement.
    fn load(
        &self,
        statement_id: &str,
        uris: &[String],
        stage: &Self::Table,
        layout: &Self::Layout,
    ) -> impl Future<Output = Result<u64, Error>> + Send;

    /// Creates the head and log tables when missing, and the target with
    /// the stage's schema and `layout` when missing. A target that exists
    /// must have `layout`, unless `layout` is empty.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the target is missing and there is no stage
    /// to take its schema from, or exists with another layout;
    /// [`Error::Store`] when the service fails.
    fn prepare(
        &self,
        tables: &Tables<Self::Table>,
        stage: Option<&Self::Table>,
        layout: &Self::Layout,
    ) -> impl Future<Output = Result<(), Error>> + Send;

    /// Adds `columns` (names of the staged schema the target lacks) to the
    /// target, as its own step before the data commit: a warehouse whose
    /// DDL commits an open transaction (Snowflake) cannot add them inside
    /// the publish. Adding a column that is already there does nothing.
    /// The default refuses.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the warehouse does not add columns.
    fn add_columns(
        &self,
        tables: &Tables<Self::Table>,
        columns: &[String],
    ) -> impl Future<Output = Result<(), Error>> + Send {
        let _ = (tables, columns);
        async { Err(Error::Invalid("this sink does not add columns".into())) }
    }

    /// Runs the publish transaction under `statement_id`.
    ///
    /// # Errors
    ///
    /// [`Error::Conflict`] when the precondition does not hold;
    /// [`Error::Invalid`] when the stage does not fit the target;
    /// [`Error::Store`] when the service fails, a concurrent transaction on
    /// the same tables won, or the id belongs to a failed statement.
    fn publish(
        &self,
        statement_id: &str,
        publish: &Publish<Self::Table>,
    ) -> impl Future<Output = Result<PublishOutcome, Error>> + Send;

    /// The columns of `table`, in order, or `None` when it does not exist.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the service fails or the table has no schema.
    fn columns(
        &self,
        table: &Self::Table,
    ) -> impl Future<Output = Result<Option<Vec<Column>>, Error>> + Send;

    /// Fails unless the target that exists can take a publish, for what the
    /// warehouse needs beyond its columns (Databricks: catalog commits on
    /// every table the transaction writes). The plan calls it before any
    /// row is read, so the refusal comes then, naming what to change. The
    /// default needs nothing.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] naming what the target lacks;
    /// [`Error::Store`] when the service fails.
    fn check_target(
        &self,
        tables: &Tables<Self::Table>,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        let _ = tables;
        async { Ok(()) }
    }

    /// How the target folds the column names it is given (Spec 0002):
    /// Snowflake stores `order_id` as `ORDER_ID`. The default stores names
    /// as given.
    fn name_fold(&self) -> NameFold {
        NameFold::Exact
    }

    /// The type names a staged column of type `arrow` loads as, in the
    /// warehouse's own names; empty when the warehouse does not say, and
    /// then the plan compares column names only. The default says nothing.
    fn load_types(&self, arrow: &DataType) -> &'static [&'static str] {
        let _ = arrow;
        &[]
    }

    /// What the statement `statement_id` used, as metric attributes the
    /// commit task sets on its span (`dexaflow.sink.bytes_billed`, ...).
    /// The default reports none.
    fn statement_cost(&self, statement_id: &str) -> Vec<(&'static str, u64)> {
        let _ = statement_id;
        Vec::new()
    }

    /// Drops `table` if it exists.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the service fails.
    fn drop_table(&self, table: &Self::Table) -> impl Future<Output = Result<(), Error>> + Send;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct Name(String, String);

    impl TableName for Name {
        fn table(&self) -> &str {
            &self.1
        }
        fn key(&self) -> String {
            format!("{}.{}", self.0, self.1)
        }
        fn sibling(&self, table: &str) -> Result<Self, Error> {
            if table.len() > 200 {
                return Err(Error::Invalid("too long".into()));
            }
            Ok(Self(self.0.clone(), table.to_owned()))
        }
    }

    #[test]
    fn each_target_has_its_own_head_log_and_stages() {
        let t = Tables::of(Name("d".into(), "orders".into())).unwrap();
        assert_eq!(t.head.key(), "d._dexaflow_orders_head");
        assert_eq!(t.log.key(), "d._dexaflow_orders_log");
        let id = CommitId::parse(&"a".repeat(64)).unwrap();
        assert_eq!(
            t.stage(&id).unwrap().key(),
            format!("d._dexaflow_orders_stage_{}", "a".repeat(64))
        );
        assert!(Tables::of(Name("d".into(), "x".repeat(190))).is_err());
    }

    /// A warehouse that keeps every default.
    struct Defaults;

    fn no() -> Error {
        Error::Invalid("not in this test".into())
    }

    #[allow(
        clippy::unused_async_trait_impl,
        reason = "a stub that answers at once"
    )]
    impl Warehouse for Defaults {
        type Table = Name;
        type LayoutSpec = ();
        type Layout = ();

        fn statement_id(
            &self,
            _: &str,
            _: &CommitId,
            _: (u32, u64),
            _: u32,
        ) -> Result<String, Error> {
            Err(no())
        }
        fn check_column(&self, _: &str) -> Result<(), Error> {
            Err(no())
        }
        fn resolve_layout(&self, (): &(), _: &str) -> Result<(), Error> {
            Err(no())
        }
        async fn head(&self, _: &Tables<Name>) -> Result<Option<SinkHead>, Error> {
            Err(no())
        }
        async fn committed(&self, _: &Tables<Name>, _: &CommitId) -> Result<bool, Error> {
            Err(no())
        }
        async fn load(&self, _: &str, _: &[String], _: &Name, (): &()) -> Result<u64, Error> {
            Err(no())
        }
        async fn prepare(&self, _: &Tables<Name>, _: Option<&Name>, (): &()) -> Result<(), Error> {
            Err(no())
        }
        async fn publish(&self, _: &str, _: &Publish<Name>) -> Result<PublishOutcome, Error> {
            Err(no())
        }
        async fn columns(&self, _: &Name) -> Result<Option<Vec<Column>>, Error> {
            Err(no())
        }
        async fn drop_table(&self, _: &Name) -> Result<(), Error> {
            Err(no())
        }
    }

    #[test]
    fn the_defaults_keep_names_and_report_nothing() {
        let w = Defaults;
        assert_eq!(w.name_fold(), NameFold::Exact);
        assert_eq!(w.load_types(&DataType::Int64), &[] as &[&str]);
        assert_eq!(w.statement_cost("id"), vec![]);
        let t = Tables::of(Name("d".into(), "orders".into())).unwrap();
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        assert!(rt.block_on(w.check_target(&t)).is_ok());
    }
}
