//! A WITH query named more than once gives the same rows to each use. DataFusion plans a copy of the query at each use, and a
//! copy that calls a volatile function, or a LIMIT or DISTINCT ON whose order doesn't settle its rows, draws its own: a
//! self-join of `WITH q AS (SELECT u, random() AS x …)` on `x` answered 0. Postgres and DuckDB run such a query once and read
//! its rows at each use. `marked` puts a `Once` node over the query, which the physical plan holds once for all its uses
//! (`OnceExec`, which `reuse::Onces` makes a held copy of). The steps that give other rows each time are found by
//! `steady::redrawn`.
//!
//! Every use must read the same rows in the same order, so no physical rule may change one use's copy for what stands above it:
//! a top-N's bound pushed into it would hold fewer rows for the other uses, and a window's sort would hold them in an order the
//! other uses were not planned for. The query is planned whole where the `Once` is (`Extended`), and `OnceExec` is a leaf: the
//! rules over it see its rows, their order and their count, and nothing below.
//!
//! The `Once` is made only for a WITH query named twice, that holds such a step and reads no outer row. A query named once, or
//! one named twice with nothing that redraws, is left as it is. A view inlined twice shares its inner plans, so a WITH query
//! named once inside it is counted once; a view's own top is a new plan at each use, so a view is never held here.

use crate::optimize::{any_step, plans_down};
use crate::pushed::{open, subquery};
use crate::steady::{redrawn, volatile};
use datafusion::catalog::Session;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNodeRecursion};
use datafusion::common::{internal_err, DFSchemaRef, Result, Statistics};
use datafusion::execution::context::QueryPlanner;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{Expr, Extension, LogicalPlan, UserDefinedLogicalNode, UserDefinedLogicalNodeCore};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion::physical_optimizer::PhysicalOptimizerContext;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::operator_statistics::StatisticsRegistry;
use datafusion::physical_plan::statistics::StatisticsContext;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PhysicalExpr, PlanProperties, StatisticsArgs};
use datafusion::physical_planner::{DefaultPhysicalPlanner, ExtensionPlanner, PhysicalPlanner};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;

/// Whether `sql` may name a WITH query more than once: a look at the text, as `whole_windows::wanted` is.
pub(crate) fn wanted(sql: &str) -> bool {
    crate::text::has_word_ci(sql, &["with"])
}

/// A plan's `Once`: the plan a WITH query named more than once is held as, for all its uses. `id` is one each `Once` made
/// gets (a process-wide counter's), so the physical plan knows the uses of one held copy.
#[derive(Debug, Hash, PartialEq, Eq, PartialOrd)]
pub(crate) struct Once {
    pub(crate) id: u64,
    pub(crate) input: LogicalPlan,
}

impl UserDefinedLogicalNodeCore for Once {
    fn name(&self) -> &str {
        "Once"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }
    fn schema(&self) -> &DFSchemaRef {
        self.input.schema()
    }
    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }
    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "Once")
    }
    fn with_exprs_and_inputs(&self, _: Vec<Expr>, mut inputs: Vec<LogicalPlan>) -> Result<Self> {
        Ok(Once { id: self.id, input: inputs.swap_remove(0) })
    }
}

/// Whether `plan` is a `Once`.
pub(crate) fn is_once(plan: &LogicalPlan) -> bool {
    matches!(plan, LogicalPlan::Extension(e) if e.node.as_any().is::<Once>())
}

/// `input` under a new `Once`.
fn once(input: LogicalPlan) -> LogicalPlan {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let id = NEXT.fetch_add(1, Relaxed);
    LogicalPlan::Extension(Extension { node: Arc::new(Once { id, input }) })
}

/// Each address of a plan once, and how many `SubqueryAlias`es stand over each plan.
type Uses = HashMap<*const LogicalPlan, usize>;

/// `plan`, its subqueries too, walked once for each address: a `Once` is not looked into.
fn walk(plan: &LogicalPlan, seen: &mut HashSet<*const LogicalPlan>, uses: &mut Uses) -> Result<()> {
    if is_once(plan) {
        return Ok(());
    }
    if let LogicalPlan::SubqueryAlias(a) = plan {
        *uses.entry(Arc::as_ptr(&a.input)).or_default() += 1;
    }
    for child in plan.inputs() {
        enter(child, seen, uses)?;
    }
    crate::optimize::exprs_seen(plan, &mut |e| {
        crate::optimize::expr_seen(e, &mut |x| {
            if let Some(s) = subquery(x) {
                enter(s, seen, uses)?;
            }
            Ok(TreeNodeRecursion::Continue)
        })
    })?;
    Ok(())
}

/// `walk` of a plan not walked yet.
fn enter(plan: &LogicalPlan, seen: &mut HashSet<*const LogicalPlan>, uses: &mut Uses) -> Result<()> {
    match seen.insert(plan as *const LogicalPlan) {
        true => walk(plan, seen, uses),
        false => Ok(()),
    }
}

/// The rewrite of one plan: which WITH queries are named more than once, and each one's `Once`, made once.
struct Named {
    uses: Uses,
    /// The names of the recursive queries in the plan. A plan that reads one of their working tables is left as it is.
    recursive: HashSet<String>,
    /// Each WITH query held, by its address: all its uses take this one plan.
    held: HashMap<*const LogicalPlan, Arc<LogicalPlan>>,
}

impl Named {
    /// Whether `input`, a WITH query, is named more than once, gives other rows (or other values) each time it is read, and reads
    /// no outer row or working table of a recursive query.
    fn wanted(&self, input: &Arc<LogicalPlan>) -> Result<bool> {
        if self.uses.get(&Arc::as_ptr(input)).is_none_or(|&n| n < 2) {
            return Ok(false);
        }
        if !any_step(input, &mut |p| redrawn(p).unwrap_or(true)) {
            return Ok(false);
        }
        let whole = recursive_names(input); // (a recursive query that is in `input` whole reads its working table there: no matter)
        let working = any_step(input, &mut |p| matches!(p, LogicalPlan::TableScan(s) if self.recursive.contains(s.table_name.table()) && !whole.contains(s.table_name.table())));
        Ok(!working && open(input)?.is_empty())
    }

    /// `plan` with each WITH query that `wanted` takes held at its uses. Inner ones first; a recursive query is left as it is.
    fn rewrite(&mut self, plan: LogicalPlan) -> Result<LogicalPlan> {
        Ok(plans_down(plan, &mut |p| {
            if is_once(&p) || matches!(p, LogicalPlan::RecursiveQuery(_)) {
                return Ok(Transformed::new(p, false, TreeNodeRecursion::Jump));
            }
            let LogicalPlan::SubqueryAlias(a) = &p else { return Ok(Transformed::no(p)) };
            if !self.wanted(&a.input)? {
                return Ok(Transformed::no(p));
            }
            let key = Arc::as_ptr(&a.input);
            let known = self.held.get(&key).cloned();
            let held = match known {
                Some(held) => held,
                None => {
                    let inner = self.rewrite(a.input.as_ref().clone())?;
                    let held = Arc::new(once_over(inner)?);
                    self.held.insert(key, held.clone());
                    held
                }
            };
            let LogicalPlan::SubqueryAlias(mut a) = p else { return internal_err!("a WITH query's alias moved") };
            a.input = held;
            Ok(Transformed::new(LogicalPlan::SubqueryAlias(a), true, TreeNodeRecursion::Jump))
        })?
        .data)
    }
}

/// The names of the recursive queries in `plan`.
fn recursive_names(plan: &LogicalPlan) -> HashSet<String> {
    let mut names = HashSet::new();
    any_step(plan, &mut |p| {
        if let LogicalPlan::RecursiveQuery(r) = p {
            names.insert(r.name.clone());
        }
        false
    });
    names
}

/// `plan` (a WITH query named more than once) held once: one `Once` over the whole of it when a step calls a volatile
/// function, under a Sort with no fetch, which keeps the order each use reads; else one `Once` over each topmost step that
/// gives other rows each time (a LIMIT, a DISTINCT ON), the rest left free, so that each use's filters reach its joins and scans.
fn once_over(plan: LogicalPlan) -> Result<LogicalPlan> {
    if any_step(&plan, &mut |p| volatile(p)) {
        return Ok(match plan {
            LogicalPlan::Sort(mut s) if s.fetch.is_none() => {
                s.input = Arc::new(once(Arc::unwrap_or_clone(s.input)));
                LogicalPlan::Sort(s)
            }
            plan => once(plan),
        });
    }
    Ok(plans_down(plan, &mut |p| {
        if is_once(&p) {
            return Ok(Transformed::new(p, false, TreeNodeRecursion::Jump));
        }
        if redrawn(&p)? {
            return Ok(Transformed::new(once(p), true, TreeNodeRecursion::Jump));
        }
        Ok(Transformed::no(p))
    })?
    .data)
}

/// `plan` with each WITH query named more than once, and holding a step that gives other rows each time, held once for its uses
/// (the module's doc). The same plan back where there is none.
pub(crate) fn marked(plan: LogicalPlan) -> Result<LogicalPlan> {
    let keep = plan.clone(); // (the plan's own Arcs stay alive while their addresses are held)
    let (mut seen, mut uses) = (HashSet::new(), Uses::new());
    enter(&plan, &mut seen, &mut uses)?;
    if !uses.values().any(|&n| n >= 2) {
        return Ok(plan);
    }
    let out = Named { uses, recursive: recursive_names(&plan), held: HashMap::new() }.rewrite(plan)?;
    drop(keep);
    Ok(out)
}

/// A filter that comes down to a `Once` names no column, and would go into the copy one use reads: so `push_down_filter` leaves
/// a filter (or a chain of them) right over a `Once` where it is. Every other use keeps the rows its filter gives.
#[derive(Debug)]
pub(crate) struct Filters(pub(crate) Arc<dyn OptimizerRule + Send + Sync>);

impl OptimizerRule for Filters {
    fn name(&self) -> &str {
        self.0.name()
    }
    fn supports_rewrite(&self) -> bool {
        true
    }
    fn apply_order(&self) -> Option<ApplyOrder> {
        self.0.apply_order()
    }
    fn rewrite(&self, plan: LogicalPlan, config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        if over_once(&plan) {
            return Ok(Transformed::no(plan));
        }
        self.0.rewrite(plan, config)
    }
}

/// Whether `plan` is a filter, or a chain of them, over a `Once`.
fn over_once(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Filter(f) => is_once(&f.input) || over_once(&f.input),
        _ => false,
    }
}

/// The physical step of a `Once`: a leaf that gives `input`'s rows, planned already, in its one partition and its order. The
/// last physical rule makes the uses of one id share a held copy (`reuse::Onces`). It is never run as it is: a plan that reaches
/// `execute` without that rule is refused.
#[derive(Debug)]
pub(crate) struct OnceExec {
    pub(crate) id: u64,
    pub(crate) input: Arc<dyn ExecutionPlan>,
}

impl DisplayAs for OnceExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "OnceExec: id={}", self.id)
    }
}

impl ExecutionPlan for OnceExec {
    fn name(&self) -> &str {
        "OnceExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![] // (`input` is no rule's to change)
    }

    fn with_new_children(self: Arc<Self>, _: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn apply_expressions(&self, _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn statistics_from_inputs(&self, _: &[Arc<Statistics>], args: &StatisticsArgs) -> Result<Arc<Statistics>> {
        StatisticsContext::new().compute(self.input.as_ref(), args)
    }

    fn execute(&self, _: usize, _: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        internal_err!("OnceExec: a copy with no reuse pass over its plan, so its rows would be drawn at each use")
    }
}

/// The `Once`s as physical steps: DataFusion's planner, with this one for a `Once` (`Planner`).
#[derive(Debug)]
pub(crate) struct Planner;

#[async_trait::async_trait]
impl QueryPlanner for Planner {
    async fn create_physical_plan(&self, plan: &LogicalPlan, session: &dyn Session) -> Result<Arc<dyn ExecutionPlan>> {
        DefaultPhysicalPlanner::with_extension_planners(vec![Arc::new(Extended)]).create_physical_plan(plan, session).await
    }
}

/// Plans a `Once` as an `OnceExec` over its input's physical plan, which every physical rule of the session has seen but the
/// last (`reuse::Onces`: a `Once` inside may have uses outside it), brought to one partition.
struct Extended;

#[async_trait::async_trait]
impl ExtensionPlanner for Extended {
    async fn plan_extension(&self, _: &dyn PhysicalPlanner, node: &dyn UserDefinedLogicalNode, _: &[&LogicalPlan], physical: &[Arc<dyn ExecutionPlan>], session: &dyn Session, _: &PhysicalPlanningContext) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(once) = node.as_any().downcast_ref::<Once>() else { return Ok(None) };
        let [input] = physical else { return internal_err!("a Once has one input, not {}", physical.len()) };
        let mut input = input.clone();
        for rule in session.physical_optimizers().iter().filter(|r| r.name() != crate::reuse::ONCES) {
            input = rule.optimize_with_context(input, &Rules(session))?;
        }
        if input.output_partitioning().partition_count() > 1 {
            input = Arc::new(CoalescePartitionsExec::new(input)); // (rows under an ORDER BY are in one partition by now)
        }
        Ok(Some(Arc::new(OnceExec { id: once.id, input })))
    }
}

/// What the session's physical rules are given: its settings.
struct Rules<'a>(&'a dyn Session);

impl PhysicalOptimizerContext for Rules<'_> {
    fn config_options(&self) -> &ConfigOptions {
        self.0.config_options()
    }
    fn statistics_registry(&self) -> Option<&StatisticsRegistry> {
        self.0.statistics_registry()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Array, Int64Array};
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::common::DataFusionError;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::{SessionConfig, SessionContext};

    /// A session with `o` (100 rows: `u` 1 to 100, `h` its `u` mod 7, so the ties of an ORDER BY `h`) and `i` (`k` 1 to 50).
    async fn session() -> Result<SessionContext> {
        let ctx = crate::engine::session(SessionConfig::new().with_target_partitions(4), Arc::new(RuntimeEnv::default()));
        ctx.sql("CREATE TABLE o AS SELECT v AS u, v % 7 AS h FROM generate_series(1, 100) AS t(v)").await?.collect().await?;
        ctx.sql("CREATE TABLE i AS SELECT v AS k FROM generate_series(1, 50) AS t(v)").await?.collect().await?;
        Ok(ctx)
    }

    /// The one number a query answers (a count).
    async fn count(ctx: &SessionContext, sql: &str) -> Result<i64> {
        let read = crate::engine::sql(ctx, sql).await.map_err(|e| DataFusionError::External(e.into()))?; // (with the engine's passes, which hold the query)
        let batches = read.collect().await?;
        let column = batches[0].column(0);
        Ok(column.as_any().downcast_ref::<Int64Array>().expect("a count").value(0))
    }

    /// Each query named more than once answers the rows its one run gives (the number each is said to give).
    #[tokio::test]
    async fn a_named_twice_query_runs_once() -> Result<()> {
        let ctx = session().await?;
        let cases: &[(&str, i64)] = &[
            ("WITH q AS (SELECT u, random() AS x FROM o) SELECT count(*) FROM q a JOIN q b ON a.u = b.u WHERE a.x = b.x", 100),
            ("WITH q AS (SELECT u, gen_random_uuid() AS x FROM o) SELECT count(*) FROM q a JOIN q b ON a.u = b.u WHERE a.x = b.x", 100),
            ("WITH t AS (SELECT u FROM o ORDER BY random() LIMIT 5) SELECT count(*) FROM t a JOIN t b ON a.u = b.u", 5),
            ("WITH t AS (SELECT u, h FROM o ORDER BY h LIMIT 5) SELECT count(*) FROM t a JOIN t b ON a.u = b.u", 5),
            ("WITH d AS (SELECT DISTINCT ON (h) u, h FROM o) SELECT count(*) FROM d a JOIN d b ON a.h = b.h AND a.u = b.u", 7),
            ("WITH q AS (SELECT u, random() AS x FROM o) SELECT count(*) FROM q a JOIN q b ON a.u = b.u JOIN q c ON c.u = a.u WHERE a.x = b.x AND b.x = c.x", 100),
            ("WITH q AS (SELECT u, random() AS x FROM o) SELECT count(*) FROM q a WHERE a.x >= 0.5 AND a.u IN (SELECT b.u FROM q b WHERE b.x < 0.5)", 0),
            ("WITH q AS (SELECT u, random() x FROM o WHERE u < (SELECT max(k) + 2 FROM i)) SELECT count(*) FROM q WHERE x = (SELECT max(x) FROM q)", 1),
            ("WITH q AS (SELECT u, random() x FROM o) SELECT count(*) FROM q a JOIN q b USING (u) WHERE (SELECT max(k) FROM i) > 100", 0),
            ("WITH q AS (SELECT u, random() x FROM o) SELECT count(*) FROM q a JOIN q b USING (u) WHERE (SELECT max(k) FROM i) < 100", 100),
            ("WITH q AS (SELECT u, random() x FROM o LIMIT 5) SELECT count(*) FROM (SELECT * FROM q UNION SELECT * FROM q)", 5),
            ("WITH q AS (SELECT u, random() x FROM o), r AS (SELECT u, x FROM q) SELECT count(*) FROM r a JOIN r b ON a.u = b.u WHERE a.x = b.x", 100),
            ("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 5), q AS (SELECT n, random() x FROM r) SELECT count(*) FROM q a JOIN q b USING (n, x)", 5),
            ("SELECT count(*) FROM (WITH q AS (SELECT u, random() x FROM o) SELECT * FROM q) a JOIN (WITH q AS (SELECT u, random() x FROM o) SELECT * FROM q) b ON a.x = b.x", 0),
        ];
        for (sql, wanted) in cases {
            assert_eq!(count(&ctx, sql).await?, *wanted, "{sql}");
        }
        Ok(())
    }

    /// What stands over one use changes nothing in the rows, or in their order, that the other uses read: two windows that sort
    /// apart, and a top-N whose bound would drop rows.
    #[tokio::test]
    async fn one_use_takes_nothing_from_another() -> anyhow::Result<()> {
        let ctx = session().await?;
        ctx.sql("CREATE TABLE w AS SELECT v AS u, (v * 7919) % 10007 AS h FROM generate_series(1, 10000) AS t(v)").await?.collect().await?;
        let ranked = "WITH q AS (SELECT u, h FROM w LIMIT 10000) SELECT count(*) FROM (SELECT u, row_number() OVER (ORDER BY u) AS r FROM q) a, \
                      (SELECT h, rank() OVER (ORDER BY h) AS k, lag(h) OVER (ORDER BY h) AS p FROM q) b WHERE u = 9000 AND r = 9000 AND (p IS NULL) AND k = 1";
        let bound = "WITH q AS (SELECT h % 1000 AS g, max(u) AS m FROM w WHERE random() < 2 GROUP BY 1) \
                     SELECT count(*) FROM q WHERE m < (SELECT m FROM q ORDER BY m DESC NULLS LAST LIMIT 1)";
        for (sql, wanted) in [(ranked, 1), (bound, 999)] {
            assert_eq!(count(&ctx, sql).await?, wanted, "{sql}");
        }
        Ok(())
    }

    /// A WITH query named once, or named twice with nothing that gives other rows each time, has no `Once` in its plan.
    #[tokio::test]
    async fn a_query_that_needs_no_hold_has_no_once() -> anyhow::Result<()> {
        let ctx = session().await?;
        for sql in [
            "WITH q AS (SELECT u, random() AS x FROM o) SELECT count(*) FROM q",
            "WITH q AS (SELECT u, h FROM o WHERE h > 2) SELECT count(*) FROM q a JOIN q b ON a.u = b.u",
        ] {
            let plan = crate::engine::planned(&ctx, sql).await?;
            assert!(!plan.display_indent().to_string().contains("Once"), "{sql}");
        }
        let plan = crate::engine::planned(&ctx, "WITH q AS (SELECT u, random() AS x FROM o) SELECT count(*) FROM q a JOIN q b ON a.u = b.u").await?;
        assert!(plan.display_indent().to_string().contains("Once"), "a WITH named twice that draws is held");
        Ok(())
    }

    /// The same plan run twice (a prepared statement's) draws anew each time, as a query run twice does.
    #[tokio::test]
    async fn the_same_plan_run_twice_draws_anew() -> anyhow::Result<()> {
        let ctx = session().await?;
        let plan = crate::engine::planned(&ctx, "WITH q AS (SELECT u, random() AS x FROM o) SELECT u, x FROM q").await?;
        let mut runs = vec![];
        for _ in 0..2 {
            let batches = ctx.execute_logical_plan(plan.clone()).await?.collect().await?;
            runs.push(pretty_format_batches(&batches)?.to_string());
        }
        assert_ne!(runs[0], runs[1]);
        Ok(())
    }

    /// A WITH query that orders and limits its rows comes in the order its ORDER BY gives, the outer query's rows too.
    #[tokio::test]
    async fn a_top_n_keeps_its_order_under_a_hold() -> anyhow::Result<()> {
        let ctx = session().await?;
        let batches = ctx.sql("WITH top AS (SELECT u, h FROM o ORDER BY h DESC LIMIT 5) SELECT u, h, (SELECT sum(h) FROM top) FROM top").await?.collect().await?;
        let mut hs = vec![];
        for b in &batches {
            let h = b.column(1).as_any().downcast_ref::<Int64Array>().expect("h");
            hs.extend((0..h.len()).map(|i| h.value(i)));
        }
        assert_eq!(hs.len(), 5);
        assert!(hs.windows(2).all(|w| w[0] >= w[1]), "{hs:?}");
        Ok(())
    }
}
