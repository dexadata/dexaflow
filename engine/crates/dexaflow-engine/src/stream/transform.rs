//! The SQL transform of a stream: a query over the table `source`, the rows
//! the source reads, planned with `DataFusion` (ADR 0126 item 5) and applied
//! to each batch on its way to the sink.
//!
//! Only a query that works row by row is accepted: projections, filters,
//! casts, scalar functions, aliases and nested selects of those. A data task
//! reads its splits in any order and each split in batches of any size, and
//! a stream may fan out to several data tasks, so a query that looks at more
//! than one row at once (an aggregate, `DISTINCT`, a window, `ORDER BY`,
//! `LIMIT`, a join, a union, a subquery) would return rows that depend on
//! how the table was split. Such a query belongs in the source (a view) or
//! in a later task over the published table. A volatile function
//! (`random()`, `uuid()`) is refused too: the retry of a data task must load
//! the same rows as the attempt it replaces.
//!
//! The plan is compiled once into physical expressions; applying it to a
//! batch evaluates them, with no planning per batch and no buffering.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, BooleanArray, RecordBatch};
use arrow_schema::{DataType, SchemaRef};
use arrow_select::filter::filter_record_batch;
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{DFSchema, DataFusionError, TableReference};
use datafusion_expr::logical_plan::builder::LogicalTableSource;
use datafusion_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion_expr::planner::{ContextProvider, ExprPlanner};
use datafusion_expr::{
    AggregateUDF, Expr, HigherOrderUDF, LogicalPlan, ScalarUDF, TableSource, Volatility, WindowUDF,
};
use datafusion_optimizer::analyzer::Analyzer;
use datafusion_optimizer::optimizer::{Optimizer, OptimizerContext};
use datafusion_physical_expr::{
    PhysicalExpr, create_physical_expr, execution_props::ExecutionProps,
};
use datafusion_sql::parser::{DFParser, Statement as DFStatement};
use datafusion_sql::planner::SqlToRel;

/// The name the query reads the source's rows by.
pub const SOURCE_TABLE: &str = "source";

/// One step of a compiled transform, applied in order.
enum Step {
    /// Keeps the columns at these indices (a scan's projection).
    Columns(Vec<usize>),
    /// Keeps the rows the predicate is true for.
    Filter(Arc<dyn PhysicalExpr>),
    /// Computes the output columns.
    Project(Vec<Arc<dyn PhysicalExpr>>, SchemaRef),
}

/// A transform planned for one input schema.
pub struct Transform {
    steps: Vec<Step>,
    schema: SchemaRef,
}

impl std::fmt::Debug for Transform {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Transform")
            .field("steps", &self.steps.len())
            .field("schema", &self.schema)
            .finish()
    }
}

const ROW_BY_ROW: &str = "a stream's transform runs row by row (projections, filters, casts and scalar functions over the table source)";

impl Transform {
    /// Plans `sql` over the table `source` of schema `input`.
    ///
    /// # Errors
    ///
    /// Why the SQL cannot run: it does not parse, reads another table, is
    /// not a query, needs more than one row at once, or calls a volatile
    /// function.
    pub fn plan(sql: &str, input: SchemaRef) -> Result<Self, String> {
        let provider = Provider::new(input);
        let mut statements = DFParser::parse_sql(sql).map_err(|e| format!("transform: {e}"))?;
        let statement = match (statements.pop_front(), statements.is_empty()) {
            (Some(s @ DFStatement::Statement(_)), true) => s,
            (None, _) => return Err("transform: the SQL is empty".to_owned()),
            _ => {
                return Err(format!(
                    "transform: one SELECT over the table {SOURCE_TABLE} is expected"
                ));
            }
        };
        let plan = SqlToRel::new(&provider)
            .statement_to_plan(statement)
            .map_err(|e| planning_error(&e))?;
        check(&plan)?;
        let plan = Analyzer::new()
            .execute_and_check(plan, &provider.options, |_, _| {})
            .map_err(|e| format!("transform: {e}"))?;
        let plan = Optimizer::new()
            .optimize(plan, &OptimizerContext::new(), |_, _| {})
            .map_err(|e| format!("transform: {e}"))?;
        let mut steps = Vec::new();
        compile(&plan, &mut steps)?;
        Ok(Self {
            steps,
            schema: Arc::new(plan.schema().as_arrow().clone()),
        })
    }

    /// The schema of the rows the transform returns.
    #[must_use]
    pub fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    /// Applies the transform to one batch of the source's rows.
    ///
    /// # Errors
    ///
    /// Why a row could not be computed (a cast that fails, a division by
    /// zero).
    pub fn apply(&self, batch: &RecordBatch) -> Result<RecordBatch, String> {
        let mut b = batch.clone();
        for step in &self.steps {
            b = match step {
                Step::Columns(idx) => b.project(idx).map_err(|e| format!("transform: {e}"))?,
                Step::Filter(pred) => {
                    let mask = pred
                        .evaluate(&b)
                        .and_then(|v| v.into_array(b.num_rows()))
                        .map_err(|e| format!("transform: {e}"))?;
                    let mask = mask
                        .as_any()
                        .downcast_ref::<BooleanArray>()
                        .ok_or_else(|| "transform: a filter is not a boolean".to_owned())?;
                    filter_record_batch(&b, mask).map_err(|e| format!("transform: {e}"))?
                }
                Step::Project(exprs, schema) => {
                    let cols = exprs
                        .iter()
                        .map(|e| e.evaluate(&b).and_then(|v| v.into_array(b.num_rows())))
                        .collect::<Result<Vec<ArrayRef>, _>>()
                        .map_err(|e| format!("transform: {e}"))?;
                    RecordBatch::try_new(Arc::clone(schema), cols)
                        .map_err(|e| format!("transform: {e}"))?
                }
            };
        }
        Ok(b)
    }
}

/// The planner's view of the query: one table, `source`, and the scalar
/// functions of `datafusion-functions`. No aggregate or window function is
/// known, so a query that calls one fails to plan, and [`planning_error`]
/// says why.
struct Provider {
    source: Arc<dyn TableSource>,
    functions: HashMap<String, Arc<ScalarUDF>>,
    planners: Vec<Arc<dyn ExprPlanner>>,
    options: ConfigOptions,
}

impl Provider {
    fn new(input: SchemaRef) -> Self {
        let mut functions = HashMap::new();
        for f in datafusion_functions::all_default_functions() {
            for name in std::iter::once(f.name()).chain(f.aliases().iter().map(String::as_str)) {
                functions.insert(name.to_owned(), Arc::clone(&f));
            }
        }
        let planners: Vec<Arc<dyn ExprPlanner>> = vec![
            Arc::new(datafusion_functions::core::planner::CoreFunctionPlanner::default()),
            Arc::new(datafusion_functions::datetime::planner::DatetimeFunctionPlanner),
            Arc::new(datafusion_functions::unicode::planner::UnicodeFunctionPlanner),
        ];
        Self {
            source: Arc::new(LogicalTableSource::new(input)),
            functions,
            planners,
            options: ConfigOptions::default(),
        }
    }
}

impl ContextProvider for Provider {
    fn get_table_source(
        &self,
        name: TableReference,
    ) -> datafusion_common::Result<Arc<dyn TableSource>> {
        if name == TableReference::bare(SOURCE_TABLE) {
            Ok(Arc::clone(&self.source))
        } else {
            Err(DataFusionError::Plan(format!(
                "the query reads {name}; it may only read the table {SOURCE_TABLE}"
            )))
        }
    }

    fn get_expr_planners(&self) -> &[Arc<dyn ExprPlanner>] {
        &self.planners
    }

    fn get_function_meta(&self, name: &str) -> Option<Arc<ScalarUDF>> {
        self.functions.get(name).cloned()
    }

    fn get_higher_order_meta(&self, _name: &str) -> Option<Arc<HigherOrderUDF>> {
        None
    }

    fn get_aggregate_meta(&self, _name: &str) -> Option<Arc<AggregateUDF>> {
        None
    }

    fn get_window_meta(&self, _name: &str) -> Option<Arc<WindowUDF>> {
        None
    }

    fn get_variable_type(&self, _variable_names: &[String]) -> Option<DataType> {
        None
    }

    fn options(&self) -> &ConfigOptions {
        &self.options
    }

    fn udf_names(&self) -> Vec<String> {
        self.functions.keys().cloned().collect()
    }

    fn higher_order_function_names(&self) -> Vec<String> {
        Vec::new()
    }

    fn udaf_names(&self) -> Vec<String> {
        Vec::new()
    }

    fn udwf_names(&self) -> Vec<String> {
        Vec::new()
    }
}

/// The planner's error, with the reason when the query calls a function
/// that is not row by row: only scalar functions are known.
fn planning_error(e: &DataFusionError) -> String {
    let msg = e.to_string();
    let lower = msg.to_lowercase();
    if lower.contains("invalid function") || lower.contains("no functions registered") {
        format!(
            "transform: {msg}; {ROW_BY_ROW}, so aggregate and window functions are not available"
        )
    } else {
        format!("transform: {msg}")
    }
}

/// Refuses a plan that is not row by row, reads another table, or calls a
/// volatile function. Runs on the plan as written, before the optimizer
/// folds a `LIMIT` into the scan.
fn check(plan: &LogicalPlan) -> Result<(), String> {
    let mut found: Result<(), String> = Ok(());
    let _ = plan.apply(|node| {
        let verdict = match node {
            LogicalPlan::Projection(_) | LogicalPlan::Filter(_) | LogicalPlan::SubqueryAlias(_) => {
                Ok(())
            }
            LogicalPlan::TableScan(scan) => {
                if scan.table_name == TableReference::bare(SOURCE_TABLE) {
                    Ok(())
                } else {
                    Err(format!(
                        "transform: the query reads {}; it may only read the table {SOURCE_TABLE}",
                        scan.table_name
                    ))
                }
            }
            other => Err(format!(
                "transform: {ROW_BY_ROW}; {} needs more than one row at once, so put it in the source or in a later task",
                other.display()
            )),
        }
        .and_then(|()| node.expressions().iter().try_for_each(check_expr));
        match verdict {
            Ok(()) => Ok(TreeNodeRecursion::Continue),
            Err(e) => {
                found = Err(e);
                Ok(TreeNodeRecursion::Stop)
            }
        }
    });
    found
}

fn check_expr(expr: &Expr) -> Result<(), String> {
    let mut found: Result<(), String> = Ok(());
    let _ = expr.apply(|e| {
        let verdict = match e {
            // A stable function such as now() is folded to the planning time
            // of each data task attempt, so it is refused like a volatile one.
            Expr::ScalarFunction(f) if f.func.signature().volatility != Volatility::Immutable => {
                Err(format!(
                    "transform: {}() is not immutable; a retry of the data task would load other rows",
                    f.func.name()
                ))
            }
            Expr::ScalarSubquery(_) | Expr::InSubquery(_) | Expr::Exists(_) => Err(format!(
                "transform: {ROW_BY_ROW}; a subquery needs more than one row at once"
            )),
            Expr::AggregateFunction(_) | Expr::WindowFunction(_) => Err(format!(
                "transform: {ROW_BY_ROW}; {e} needs more than one row at once"
            )),
            _ => Ok(()),
        };
        match verdict {
            Ok(()) => Ok(TreeNodeRecursion::Continue),
            Err(err) => {
                found = Err(err);
                Ok(TreeNodeRecursion::Stop)
            }
        }
    });
    found
}

/// Compiles the optimized plan, inputs first, into `steps`.
fn compile(plan: &LogicalPlan, steps: &mut Vec<Step>) -> Result<(), String> {
    let props = ExecutionProps::new();
    let physical = |e: &Expr, schema: &DFSchema| {
        create_physical_expr(e, schema, &props, &PhysicalPlanningContext::default())
            .map_err(|err| format!("transform: {err}"))
    };
    match plan {
        LogicalPlan::TableScan(scan) => {
            if scan.fetch.is_some() {
                return Err(format!("transform: {ROW_BY_ROW}"));
            }
            // The optimizer moves filters into the scan (the source table
            // takes them exactly); they read the whole table's columns, so
            // they run before the scan's projection.
            if !scan.filters.is_empty() {
                let full = DFSchema::try_from_qualified_schema(
                    scan.table_name.clone(),
                    &scan.source.schema(),
                )
                .map_err(|e| format!("transform: {e}"))?;
                for f in &scan.filters {
                    steps.push(Step::Filter(physical(f, &full)?));
                }
            }
            if let Some(idx) = &scan.projection {
                steps.push(Step::Columns(idx.clone()));
            }
            Ok(())
        }
        LogicalPlan::SubqueryAlias(a) => compile(&a.input, steps),
        LogicalPlan::Filter(f) => {
            compile(&f.input, steps)?;
            steps.push(Step::Filter(physical(&f.predicate, f.input.schema())?));
            Ok(())
        }
        LogicalPlan::Projection(p) => {
            compile(&p.input, steps)?;
            let exprs = p
                .expr
                .iter()
                .map(|e| physical(e, p.input.schema()))
                .collect::<Result<Vec<_>, _>>()?;
            steps.push(Step::Project(exprs, Arc::new(p.schema.as_arrow().clone())));
            Ok(())
        }
        other => Err(format!(
            "transform: {ROW_BY_ROW}; the planner produced {}",
            other.display()
        )),
    }
}

#[cfg(test)]
mod tests;
