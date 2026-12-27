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
//! The columns are all the uses' together (`Columns`): one that no use reads is not held, and not read from its table.
//!
//! The `Once` is made only for a WITH query named twice, that holds such a step and reads no outer row. A query named once, or
//! one named twice with nothing that redraws, is left as it is. A view inlined twice shares its inner plans, so a WITH query
//! named once inside it is counted once; a view's own top is a new plan at each use, so a view is never held here.
//!
//! The rows a subquery reads its outer values of a second time are held the same way, where they may be others then (`held`).

use crate::optimize::{any_step, plans_down, plans_typed};
use crate::pushed::{open, subquery};
use crate::reuse::Held;
use crate::steady::{redrawn, volatile};
use crate::with_parts::{Part, Planned};
use datafusion::catalog::Session;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNodeRecursion};
use datafusion::common::{internal_err, Column, DFSchema, DFSchemaRef, Result, Statistics};
use datafusion::execution::context::QueryPlanner;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{Expr, Extension, LogicalPlan, Projection, UserDefinedLogicalNode, UserDefinedLogicalNodeCore};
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

/// `plan`, where it is a `Once`.
pub(crate) fn as_once(plan: &LogicalPlan) -> Option<&Once> {
    let LogicalPlan::Extension(e) = plan else { return None };
    e.node.as_any().downcast_ref()
}

/// Whether `plan` is a `Once`, or a part of a statement planned apart (`with_parts`): what holds its rows for all its uses.
pub(crate) fn is_once(plan: &LogicalPlan) -> bool {
    as_once(plan).is_some() || crate::with_parts::as_part(plan).is_some()
}

/// The plan whose rows `plan`, one that `is_once` says holds some, gives as they are.
pub(crate) fn within(plan: &LogicalPlan) -> Option<&LogicalPlan> {
    as_once(plan).map(|o| &o.input).or_else(|| crate::with_parts::under(plan).map(|(_, p)| p))
}

/// `plan`, which a rule puts in the plan twice, so that both read the same rows of it (`outer_rows`). It reads no row of a query
/// around it.
pub(crate) fn held(plan: LogicalPlan) -> LogicalPlan { once(plan) }

/// `input` under a new `Once`.
fn once(input: LogicalPlan) -> LogicalPlan {
    LogicalPlan::Extension(Extension { node: Arc::new(Once { id: next_id(), input }) })
}

/// An id no `Once` and no part has, greater than those made before it.
pub(crate) fn next_id() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Relaxed)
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

/// Whether a step of `plan`, or of its subqueries, gives other rows each time it is read (`steady::redrawn`); each step looked at once.
fn draws(plan: &LogicalPlan, seen: &mut HashSet<*const LogicalPlan>) -> Result<bool> {
    if !seen.insert(plan as *const LogicalPlan) || is_once(plan) {
        return Ok(false);
    }
    if redrawn(plan).unwrap_or(true) {
        return Ok(true);
    }
    for input in plan.inputs() {
        if draws(input, seen)? {
            return Ok(true);
        }
    }
    let mut any = false;
    crate::optimize::exprs_seen(plan, &mut |e| {
        crate::optimize::expr_seen(e, &mut |x| {
            any = any || subquery(x).map_or(Ok(false), |s| draws(s, seen))?;
            Ok(if any { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
        })
    })?;
    Ok(any)
}

/// The rewrite of one plan: which WITH queries are named more than once, and each one's `Once`, made once.
struct Named {
    uses: Uses,
    /// The names of the recursive queries in the plan. A plan that reads one of their working tables is left as it is.
    recursive: HashSet<String>,
    /// What each WITH query named more than once is now, by its address then: all its uses take this one plan, held or not. (A
    /// copy for each use would be twice as many at each query that reads another twice.)
    made: HashMap<*const LogicalPlan, Arc<LogicalPlan>>,
}

impl Named {
    /// Whether `input`, a WITH query named more than once, gives other rows (or other values) each time it is read, and reads no
    /// outer row or working table of a recursive query.
    fn wanted(&self, input: &LogicalPlan) -> Result<bool> {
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
            let LogicalPlan::SubqueryAlias(mut a) = p else { return Ok(Transformed::no(p)) };
            let key = Arc::as_ptr(&a.input);
            if self.uses.get(&key).is_none_or(|&n| n < 2) {
                return Ok(Transformed::no(LogicalPlan::SubqueryAlias(a)));
            }
            a.input = match self.made.get(&key) {
                Some(made) => made.clone(),
                None => {
                    let inner = self.rewrite(a.input.as_ref().clone())?;
                    let made = Arc::new(if self.wanted(&a.input)? { self.once_over(inner)? } else { inner });
                    self.made.insert(key, made.clone());
                    made
                }
            };
            Ok(Transformed::new(LogicalPlan::SubqueryAlias(a), true, TreeNodeRecursion::Jump))
        })?
        .data)
    }

    /// `plan` (a WITH query named more than once, those in it done) held once: one `Once` over the whole of it when a step calls a
    /// volatile function, under a Sort with no fetch, which keeps the order each use reads; else one `Once` over each topmost step
    /// that gives other rows each time (a LIMIT, a DISTINCT ON), the rest left free, so that each use's filters reach its joins and
    /// scans.
    fn once_over(&self, plan: LogicalPlan) -> Result<LogicalPlan> {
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
            if is_once(&p) || matches!(&p, LogicalPlan::SubqueryAlias(a) if self.made.values().any(|made| Arc::ptr_eq(made, &a.input))) {
                return Ok(Transformed::new(p, false, TreeNodeRecursion::Jump));
            }
            if redrawn(&p)? {
                return Ok(Transformed::new(once(p), true, TreeNodeRecursion::Jump));
            }
            Ok(Transformed::no(p))
        })?
        .data)
    }
}

/// The names of the recursive queries in `plan`.
pub(crate) fn recursive_names(plan: &LogicalPlan) -> HashSet<String> {
    let mut names = HashSet::new();
    any_step(plan, &mut |p| {
        if let LogicalPlan::RecursiveQuery(r) = p {
            names.insert(r.name.clone());
        }
        false
    });
    names
}

/// `plan` with each WITH query named more than once, and holding a step that gives other rows each time, held once for its uses
/// (the module's doc). The same plan back where there is none.
pub(crate) fn marked(plan: LogicalPlan) -> Result<LogicalPlan> {
    let keep = plan.clone(); // (the plan's own Arcs stay alive while their addresses are held)
    let (mut seen, mut uses) = (HashSet::new(), Uses::new());
    enter(&plan, &mut seen, &mut uses)?;
    // (each step looked at once, and the plan left as it is where none draws)
    if !uses.values().any(|&n| n >= 2) || !draws(&plan, &mut HashSet::new())? {
        return Ok(plan);
    }
    let out = Named { uses, recursive: recursive_names(&plan), made: HashMap::new() }.rewrite(plan)?;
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

/// DataFusion's `optimize_projections`, which cuts each step to the columns the one step over it reads, and so takes all of a
/// `Once`'s for read: its uses are cut together here, to the columns any of them reads, and the rule run again for what is under
/// them. (`WITH latest AS (SELECT DISTINCT ON (id) * FROM events …)` named twice would hold every column of `events`.)
#[derive(Debug)]
pub(crate) struct Columns(pub(crate) Arc<dyn OptimizerRule + Send + Sync>);

impl OptimizerRule for Columns {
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
        let first = self.0.rewrite(plan, config)?;
        if !any_step(&first.data, &mut is_once) {
            return Ok(first);
        }
        let mut read = Read { names: vec![HashSet::new()], ..Read::default() };
        read.of(&first.data, 0, true)?;
        let cut = plans_typed(first.data, &mut |p| read.cut(p))?;
        Ok(match cut.transformed {
            true => Transformed::yes(self.0.rewrite(cut.data, config)?.data),
            false => Transformed::new(cut.data, first.transformed, TreeNodeRecursion::Continue),
        })
    }
}

/// What a plan reads of its `Once`s, by the names its expressions give: a column of the same name read elsewhere counts, so more
/// may be kept than is read, never less.
#[derive(Default)]
pub(crate) struct Read {
    /// The names read in the plan over the `Once`s, then in each `Once`'s own plan, which reads the `Once`s in it alone.
    names: Vec<HashSet<String>>,
    /// Each `Once` and each part met, by its id, and which of those plans use it.
    used: HashMap<u64, HashSet<usize>>,
    /// The ids of those a step takes whole, with no expression that names their columns (a UNION's side, a plan's own answer).
    whole: HashSet<u64>,
}

impl Read {
    /// Adds what `plan`, one of a statement's own, reads.
    pub(crate) fn add(&mut self, plan: &LogicalPlan) -> Result<()> {
        self.names.push(HashSet::new());
        self.of(plan, self.names.len() - 1, true)
    }

    /// Adds what `plan`, a step of the plan whose names are `names[at]`, reads; `whole`: all its own columns are read.
    fn of(&mut self, plan: &LogicalPlan, at: usize, whole: bool) -> Result<()> {
        use LogicalPlan as P;
        if let Some((id, _)) = crate::with_parts::under(plan) {
            if whole {
                self.whole.insert(id);
            }
            self.used.entry(id).or_default().insert(at); // (what its own plan reads is told of once it is cut: `with_parts::planned`)
            return Ok(());
        }
        if let Some(once) = as_once(plan) {
            if whole {
                self.whole.insert(once.id);
            }
            let first = !self.used.contains_key(&once.id);
            self.used.entry(once.id).or_default().insert(at);
            if first {
                self.names.push(HashSet::new());
                self.of(&once.input, self.names.len() - 1, true)?; // (the first use's: the others' copies are the same plan)
            }
            return Ok(());
        }
        crate::optimize::exprs_seen(plan, &mut |e| {
            crate::optimize::expr_seen(e, &mut |x| {
                match x {
                    Expr::Column(c) | Expr::OuterReferenceColumn(_, c) => {
                        self.names[at].insert(c.name.clone());
                    }
                    x => {
                        if let Some(s) = subquery(x) {
                            self.of(s, at, true)?;
                        }
                    }
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })?;
        let whole = match plan {
            P::Projection(_) | P::Aggregate(_) => false,
            P::Filter(_) | P::Join(_) | P::Sort(_) | P::Limit(_) | P::SubqueryAlias(_) | P::Window(_) => whole,
            _ => true,
        };
        plan.inputs().into_iter().try_for_each(|p| self.of(p, at, whole))
    }

    /// `plan`, a `Once` with a column no use reads, cut to those that are read (its first where a use only counts its rows).
    fn cut(&self, plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
        let Some(once) = as_once(&plan) else { return Ok(Transformed::no(plan)) };
        let Some(kept) = self.kept(once.id, once.input.schema()) else { return Ok(Transformed::no(plan)) };
        let input = LogicalPlan::Projection(Projection::try_new(kept, Arc::new(once.input.clone()))?);
        Ok(Transformed::yes(LogicalPlan::Extension(Extension { node: Arc::new(Once { id: once.id, input }) })))
    }

    /// The columns of `schema`, those of `id`'s rows, that its uses read (its first where they only count the rows). None where they
    /// read them all.
    pub(crate) fn kept(&self, id: u64, schema: &DFSchema) -> Option<Vec<Expr>> {
        if self.whole.contains(&id) {
            return None;
        }
        let read = |name: &String| self.used.get(&id).is_none_or(|plans| plans.iter().any(|&p| self.names[p].contains(name)));
        let mut kept = schema.iter().filter(|(_, f)| read(f.name())).map(|c| Expr::Column(Column::from(c))).collect::<Vec<_>>();
        if kept.is_empty() {
            kept.extend(schema.iter().take(1).map(|c| Expr::Column(Column::from(c))));
        }
        (kept.len() < schema.fields().len()).then_some(kept)
    }
}

/// The physical step of a `Once`: a leaf that gives `input`'s rows, planned already, in its one partition and its order. The
/// last physical rule makes the uses of one id share a held copy (`reuse::Onces`). It is never run as it is: a plan that reaches
/// `execute` without that rule is refused.
#[derive(Debug)]
pub(crate) struct OnceExec {
    pub(crate) id: u64,
    pub(crate) input: Arc<dyn ExecutionPlan>,
    /// A part's rows (`with_parts`), which all its uses share from the start.
    pub(crate) part: Option<Arc<Held>>,
}

impl OnceExec {
    /// One use of a part.
    pub(crate) fn of_part(id: u64, part: Arc<Held>) -> Result<OnceExec> { Ok(OnceExec { id, input: part.used()?, part: Some(part) }) }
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
        match &self.part {
            Some(part) => Ok(part.statistics(args, &self.input)),
            None => StatisticsContext::new().compute(self.input.as_ref(), args),
        }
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
        match crate::with_parts::planned(plan, session).await? {
            Some((plan, parts)) => planner(parts).create_physical_plan(&plan, session).await,
            None => planner(Planned::default()).create_physical_plan(plan, session).await,
        }
    }
}

/// DataFusion's planner, with this one for a `Once`, and for the uses of `parts`.
pub(crate) fn planner(parts: Planned) -> DefaultPhysicalPlanner { DefaultPhysicalPlanner::with_extension_planners(vec![Arc::new(Extended(parts))]) }

/// Plans a `Once` as an `OnceExec` over its input's physical plan, which every physical rule of the session has seen but the
/// last (`reuse::Onces`: a `Once` inside may have uses outside it), brought to one partition. A part is planned already.
struct Extended(Planned);

#[async_trait::async_trait]
impl ExtensionPlanner for Extended {
    async fn plan_extension(&self, _: &dyn PhysicalPlanner, node: &dyn UserDefinedLogicalNode, _: &[&LogicalPlan], physical: &[Arc<dyn ExecutionPlan>], session: &dyn Session, _: &PhysicalPlanningContext) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        if let Some(part) = node.as_any().downcast_ref::<Part>() {
            return self.0.used(part).map(Some);
        }
        let Some(once) = node.as_any().downcast_ref::<Once>() else { return Ok(None) };
        let [input] = physical else { return internal_err!("a Once has one input, not {}", physical.len()) };
        let mut input = input.clone();
        for rule in session.physical_optimizers().iter().filter(|r| r.name() != crate::reuse::ONCES) {
            input = rule.optimize_with_context(input, &Rules(session))?;
        }
        if input.output_partitioning().partition_count() > 1 {
            input = Arc::new(CoalescePartitionsExec::new(input)); // (rows under an ORDER BY are in one partition by now)
        }
        Ok(Some(Arc::new(OnceExec { id: once.id, input, part: None })))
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

    /// A held query reads the columns any of its uses reads (and those its own steps need), and no other.
    #[tokio::test]
    async fn a_held_query_reads_what_its_uses_read() -> anyhow::Result<()> {
        let ctx = session().await?;
        ctx.sql("CREATE TABLE wide AS SELECT v AS id, v % 7 AS h, v * 2 AS a, v * 3 AS b, v * 4 AS c, v * 5 AS d FROM generate_series(1, 100) AS t(v)").await?.collect().await?;
        let latest = "WITH q AS (SELECT DISTINCT ON (h) * FROM wide ORDER BY h, id DESC)";
        let top = "WITH q AS (SELECT * FROM wide ORDER BY id DESC LIMIT 5)";
        let cases = [
            (format!("{latest} SELECT sum(x.a + y.b) FROM q x JOIN q y USING (h)"), "id, h, a, b", 3395),
            (format!("{latest} SELECT sum(a) + (SELECT max(b) FROM q) FROM q"), "id, h, a, b", 1658),
            (format!("{latest} SELECT count(*) + (SELECT count(*) FROM q) FROM q"), "id, h", 14),
            (format!("{latest}, r AS (SELECT * FROM q WHERE c > 0) SELECT sum(x.a) FROM r x JOIN r y USING (h)"), "id, h, a, c", 1358),
            (format!("{top} SELECT sum(x.a) FROM q x JOIN q y ON x.b = y.b"), "id, a, b", 980),
            (format!("{top} SELECT sum(a) FROM q WHERE b IN (SELECT b FROM q WHERE c > 0)"), "id, a, b, c", 980),
            (format!("{top} SELECT sum(a) FROM (SELECT * FROM q UNION ALL SELECT * FROM q)"), "id, a", 1960),
            (format!("{top}, p AS (SELECT id, a, b, d FROM q LIMIT 3) SELECT sum(x.a) FROM p x JOIN p y USING (id) JOIN q z USING (id)"), "id, a", 594),
            ("WITH q AS (SELECT *, random() AS r FROM wide) SELECT sum(x.a) FROM q x JOIN q y USING (id) WHERE x.r = y.r".to_string(), "id, a", 10100),
        ];
        for (sql, columns, wanted) in cases {
            let read = crate::engine::sql(&ctx, &sql).await?;
            let plan = read.clone().into_optimized_plan()?;
            let mut scans = HashSet::new();
            any_step(&plan, &mut |p| {
                if let LogicalPlan::TableScan(s) = p {
                    scans.insert(s.projected_schema.fields().iter().map(|f| f.name().as_str()).collect::<Vec<_>>().join(", "));
                }
                false
            });
            assert_eq!(scans, HashSet::from([columns.to_string()]), "{sql}");
            let batches = read.collect().await?;
            let sum = datafusion::arrow::compute::cast(batches[0].column(0), &datafusion::arrow::datatypes::DataType::Int64)?;
            assert_eq!(sum.as_any().downcast_ref::<Int64Array>().expect("a sum").value(0), wanted, "{sql}");
        }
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
