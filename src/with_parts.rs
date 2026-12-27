//! A WITH query named more than once is planned at each use, a copy each, so that each use's filters reach its own
//! (`named_once` has the few that must not be), and so is a view read more than once. Where such queries read one another, each
//! twice, the copies double at each step: twelve of them are 4,096 copies of the first, which the optimizer, the physical
//! planner and the run each went through. It took 9 s, and the 20 of a longer script more memory than there is.
//!
//! So a statement's own plan of more than `MOST` steps, every use's counted, is cut (`parted`): a query used more than once that
//! has `LEAST` steps or more becomes a `Part`, a leaf of the plan around it, inner queries first, each counted as one step from
//! then on. A part is planned once, cut to the columns its uses read, and its rows are held for all of them (`Held`), as DuckDB
//! and Postgres hold a WITH query named twice. Where every use keeps some of its rows alone, those that no use keeps are left out of
//! it (`Kept`); which of them a use keeps doesn't reach further in, which is what a smaller plan is left whole for.
//!
//! What a statement reads, calls and may read is asked of its parts too: `optimize::steps_seen` goes into each once. A
//! recursive query is left as it is, and so is one that reads an outer row, whose rows come in an order, or that calls a volatile
//! function (a view's: `named_once` holds a WITH query's). A plan that is analysed and not run is never cut: a kept view's, a
//! column's sources.

use crate::named_once::{as_once, planner, recursive_names, OnceExec, Read};
use crate::optimize::{any_step, inputs_mapped, plans_typed, reschema, steps_seen, subqueries_mapped};
use crate::reuse::Held;
use datafusion::catalog::Session;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNodeRecursion};
use datafusion::common::{internal_err, DFSchema, DFSchemaRef, Result};
use datafusion::execution::SessionState;
use datafusion::logical_expr::utils::{conjunction, disjunction, split_conjunction};
use datafusion::logical_expr::{Expr, Extension, Filter, LogicalPlan, Projection, SubqueryAlias, UserDefinedLogicalNodeCore};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion::physical_planner::PhysicalPlanner;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

/// The most steps a statement's plan may have, every use of a query counted, and be planned whole: such a plan takes a second
/// or two, the largest of TPC-DS (q64) has some 500.
const MOST: usize = 4_000;
/// The fewest steps a query has that is planned apart. A smaller one is planned at each use still, where its filters reach it.
const LEAST: usize = 400;

/// In a session's settings: what is planned in it is a statement's own query, planned to be run (`engine::sql_from`), so its plan may
/// be cut.
pub(crate) struct Runs;

/// A query planned apart from the statement around it, once for all its uses. `id` is greater than those of the parts in it.
#[derive(Debug, Clone)]
pub(crate) struct Part {
    id: u64,
    /// The WITH query's name, or the view's.
    name: String,
    /// Its plan as the analyzer leaves it, whole.
    plan: Arc<LogicalPlan>,
    /// The columns of `plan` that are read: all of them until the statement is planned (`planned`).
    schema: DFSchemaRef,
    /// Whether every use reads its rows in one order (`named_once::Once`).
    one: bool,
}

impl PartialEq for Part {
    fn eq(&self, other: &Self) -> bool { self.id == other.id && self.schema == other.schema }
}

impl Eq for Part {}

impl std::hash::Hash for Part {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) { self.id.hash(state) }
}

impl PartialOrd for Part {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> { (self == other).then_some(std::cmp::Ordering::Equal).or_else(|| Some(self.id.cmp(&other.id)).filter(|o| o.is_ne())) }
}

impl UserDefinedLogicalNodeCore for Part {
    fn name(&self) -> &str { "Part" }
    // (none that a rule may change: `Part::plan` is for those that only look)
    fn inputs(&self) -> Vec<&LogicalPlan> { vec![] }
    fn schema(&self) -> &DFSchemaRef { &self.schema }
    fn expressions(&self) -> Vec<Expr> { vec![] }
    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { write!(f, "Part: {}, planned once for all its uses", self.name) }
    fn with_exprs_and_inputs(&self, _: Vec<Expr>, _: Vec<LogicalPlan>) -> Result<Self> { Ok(self.clone()) }
}

/// `plan`, where it is a part.
pub(crate) fn as_part(plan: &LogicalPlan) -> Option<&Part> {
    let LogicalPlan::Extension(e) = plan else { return None };
    e.node.as_any().downcast_ref()
}

/// Whether a statement's plan has parts.
pub(crate) fn any(plan: &LogicalPlan) -> bool { any_step(plan, &mut |p| as_part(p).is_some()) }

/// The id of the part `plan` is, and the plan of it, for a walk that goes into it.
pub(crate) fn under(plan: &LogicalPlan) -> Option<(u64, &LogicalPlan)> { as_part(plan).map(|p| (p.id, p.plan.as_ref())) }

/// `plan`, a statement's own, as SQL gives it, with its larger queries that are used more than once planned apart where it has
/// more than `MOST` steps (the module's doc). The same plan back where it has fewer.
pub(crate) fn parted(plan: LogicalPlan, state: &SessionState) -> Result<LogicalPlan> {
    if steps(&plan) <= MOST {
        return Ok(plan);
    }
    let keep = plan.clone(); // (the plan's own Arcs stay alive while their addresses are held)
    let cut = Cut { state, uses: uses(&keep)?, made: HashMap::new(), onces: HashMap::new() }.of(plan)?;
    drop(keep);
    Ok(cut.0)
}

/// How many steps `plan` has, every use of a query counted, up to one more than `MOST`.
fn steps(plan: &LogicalPlan) -> usize {
    let mut n = 0;
    let _ = steps_seen(plan, &mut |_| {
        n += 1;
        Ok(if n > MOST { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    });
    n
}

/// What tells the plan of a WITH query, or of a view, from another. Each use has a top of its own (a view's) or an alias of its own
/// (a WITH query's), over the very same steps, with the very same schema.
type Top = (*const DFSchema, *const LogicalPlan);

/// The `Top` of the query that `plan` is an alias of. (An alias of an alias, `FROM q AS a`, is one of `q`'s uses.)
fn top(plan: &LogicalPlan) -> Option<Top> {
    match plan {
        LogicalPlan::SubqueryAlias(a) if !matches!(a.input.as_ref(), LogicalPlan::SubqueryAlias(_)) => Some((Arc::as_ptr(a.input.schema()), *a.input.inputs().first()? as *const LogicalPlan)),
        _ => None,
    }
}

/// How often `plan` uses each query it names, each counted once for each place that names it: a query in one used twice is
/// used once by it.
fn uses(plan: &LogicalPlan) -> Result<HashMap<Top, usize>> {
    fn walk(plan: &LogicalPlan, uses: &mut HashMap<Top, usize>) -> Result<()> {
        if let Some(top) = top(plan) {
            let n = uses.entry(top).or_default();
            *n += 1;
            if *n > 1 {
                return Ok(());
            }
        }
        plan.inputs().into_iter().try_for_each(|p| walk(p, uses))?;
        crate::optimize::exprs_seen(plan, &mut |e| {
            crate::optimize::expr_seen(e, &mut |e| {
                crate::pushed::subquery(e).map_or(Ok(()), |s| walk(s, uses))?;
                Ok(TreeNodeRecursion::Continue)
            })
        })?;
        Ok(())
    }
    let mut out = HashMap::new();
    walk(plan, &mut out)?;
    Ok(out)
}

/// A plan being cut.
struct Cut<'a> {
    state: &'a SessionState,
    uses: HashMap<Top, usize>,
    /// Each query used more than once: its top as it was, what stands for it, and how many steps that has.
    made: HashMap<Top, (LogicalPlan, Arc<LogicalPlan>, usize)>,
    /// The part each `Once` became, by its id.
    onces: HashMap<u64, LogicalPlan>,
}

impl Cut<'_> {
    /// `plan` with the queries in it that are worth it planned apart, and how many steps it has then, every use's counted.
    fn of(&mut self, plan: LogicalPlan) -> Result<(LogicalPlan, usize)> {
        if let LogicalPlan::RecursiveQuery(_) = plan {
            let steps = steps(&plan);
            return Ok((plan, steps));
        }
        // (each of a `Once`'s uses reads the same rows, in whichever part it is)
        if let Some(once) = as_once(&plan) {
            if let Some(part) = self.onces.get(&once.id) {
                return Ok((part.clone(), 1));
            }
            let input = self.of(once.input.clone())?.0;
            let part = self.part(input, "a query that draws its rows".into(), true)?;
            self.onces.insert(once.id, part.clone());
            return Ok((part, 1));
        }
        if let (Some(top), LogicalPlan::SubqueryAlias(a)) = (top(&plan).filter(|t| self.uses.get(t).is_some_and(|&n| n > 1)), &plan) {
            let known = self.made.get(&top).filter(|(was, ..)| same(was, &a.input)).map(|(_, now, steps)| (now.clone(), *steps));
            let (now, steps) = match known {
                Some(known) => known,
                None => {
                    let (now, steps) = self.query(&a.input, a.alias.table())?;
                    self.made.insert(top, (a.input.as_ref().clone(), now.clone(), steps));
                    (now, steps)
                }
            };
            return Ok((LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(now, a.alias.clone())?), steps + 1));
        }
        let (mut steps, mut other) = (1_usize, false);
        let mut each = |p: LogicalPlan| {
            let before = p.schema().clone();
            let (p, n) = self.of(p)?;
            (steps, other) = (steps.saturating_add(n), other || *p.schema() != before);
            Ok(Transformed::yes(p))
        };
        let plan = subqueries_mapped(inputs_mapped(plan, &mut each)?.data, &mut each)?.data;
        Ok((if other { reschema(plan)? } else { plan }, steps))
    }

    /// What stands for `query`, used more than once under `name`, and how many steps that has.
    fn query(&mut self, query: &LogicalPlan, name: &str) -> Result<(Arc<LogicalPlan>, usize)> {
        let (plan, steps) = self.of(query.clone())?;
        if steps < LEAST || !alone(&plan)? {
            return Ok((Arc::new(plan), steps));
        }
        Ok((Arc::new(self.part(plan, name.to_string(), false)?), 1))
    }

    fn part(&self, plan: LogicalPlan, name: String, one: bool) -> Result<LogicalPlan> {
        // (as the analyzer types its columns, which is what the steps over it read)
        let plan = self.state.analyzer().execute_and_check(crate::kept_order::kept(plan)?, self.state.config_options(), |_, _| {})?;
        let part = Part { id: crate::named_once::next_id(), name, schema: plan.schema().clone(), plan: Arc::new(plan), one };
        Ok(LogicalPlan::Extension(Extension { node: Arc::new(part) }))
    }
}

/// Whether two plans of one `Top` are one query's.
fn same(a: &LogicalPlan, b: &LogicalPlan) -> bool { std::mem::discriminant(a) == std::mem::discriminant(b) && a.expressions() == b.expressions() }

/// Whether `plan` gives the same rows wherever it is read, and in no order: it reads no outer row and no working table of a recursive
/// query around it, and calls no volatile function.
fn alone(plan: &LogicalPlan) -> Result<bool> {
    let whole = recursive_names(plan);
    let working = any_step(plan, &mut |p| matches!(p, LogicalPlan::TableScan(s) if crate::optimize::recursive(s) && !whole.contains(s.table_name.table())));
    let mut draws = false;
    steps_seen(plan, &mut |p| {
        draws = as_part(p).is_none() && crate::steady::volatile(p);
        // (a part in it is drawn once for all, whatever it calls)
        Ok(if draws { TreeNodeRecursion::Stop } else if as_part(p).is_some() { TreeNodeRecursion::Jump } else { TreeNodeRecursion::Continue })
    })?;
    Ok(!working && !draws && !crate::kept_order::in_order(plan) && crate::pushed::open(plan)?.is_empty())
}

/// The parts of a statement, planned, by their ids: what each of their uses reads (`named_once::Extended`).
#[derive(Clone, Default)]
pub(crate) struct Planned(HashMap<u64, Arc<Held>>);

impl Planned {
    /// One more use of the part `plan` is.
    pub(crate) fn used(&self, part: &Part) -> Result<Arc<dyn ExecutionPlan>> {
        let Some(held) = self.0.get(&part.id) else { return internal_err!("the part {} has no plan", part.name) };
        Ok(Arc::new(OnceExec::of_part(part.id, held.clone())?))
    }
}

/// Which rows of each part its uses keep, by the part's id: the filters right over it in the plans that read it, as the optimizer
/// leaves them. None for a part that a use reads whole, or that has more of them than are worth asking of each row.
#[derive(Default)]
struct Kept(HashMap<u64, Option<Vec<Expr>>>);

impl Kept {
    /// The most filters a part takes.
    const MOST: usize = 16;

    /// Adds what `plan` keeps of each part it reads.
    fn add(&mut self, plan: &LogicalPlan) -> Result<()> {
        steps_seen(plan, &mut |p| {
            let (part, filter) = match p {
                LogicalPlan::Filter(f) => (as_part(&f.input), Some(&f.predicate)),
                p => (as_part(p), None),
            };
            let Some(part) = part else { return Ok(TreeNodeRecursion::Continue) };
            // (what a row of the part itself doesn't tell, or tells otherwise when asked again, is left to the use)
            let own = |e: &Expr| !e.is_volatile() && !crate::optimize::any_in(e, &mut |e| matches!(e, Expr::OuterReferenceColumn(..)) || crate::pushed::subquery(e).is_some());
            let filter = filter.and_then(|f| conjunction(split_conjunction(f).into_iter().filter(|e| own(e)).cloned()));
            let kept = self.0.entry(part.id).or_insert_with(|| Some(vec![]));
            match (&mut *kept, filter) {
                (Some(all), Some(f)) if all.contains(&f) => {}
                (Some(all), Some(f)) if all.len() < Self::MOST => all.push(f),
                _ => *kept = None,
            }
            Ok(TreeNodeRecursion::Jump)
        })?;
        Ok(())
    }

    /// `part`'s plan, with the rows that none of its uses keeps left out.
    fn of(&mut self, part: &Part) -> Result<Arc<LogicalPlan>> {
        Ok(match self.0.remove(&part.id).flatten().and_then(disjunction) {
            Some(any) if !part.one => Arc::new(LogicalPlan::Filter(Filter::try_new(any, part.plan.clone())?)),
            _ => part.plan.clone(),
        })
    }
}

/// `plan`, a statement's as the optimizer leaves it, with each part in it cut to the columns and the rows that are read, and those
/// parts planned. None where it has none.
pub(crate) async fn planned(plan: &LogicalPlan, session: &dyn Session) -> Result<Option<(LogicalPlan, Planned)>> {
    let mut parts = BTreeMap::new();
    steps_seen(plan, &mut |p| {
        if let Some(part) = as_part(p) {
            parts.insert(part.id, part.clone());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    if parts.is_empty() {
        return Ok(None);
    }
    let Some(state) = session.as_any().downcast_ref::<SessionState>() else { return internal_err!("a part is planned in a session's state") };
    // (the outer first: once a part is reached, every plan that reads it has said which of its columns and rows)
    let (mut read, mut kept) = (Read::default(), Kept::default());
    read.add(plan)?;
    kept.add(plan)?;
    let mut plans = Vec::with_capacity(parts.len());
    let mut schemas = HashMap::new();
    for part in parts.into_values().rev() {
        let rows = kept.of(&part)?;
        let cut = match read.kept(part.id, rows.schema()) {
            Some(columns) => LogicalPlan::Projection(Projection::try_new(columns, rows)?),
            None => Arc::unwrap_or_clone(rows),
        };
        schemas.insert(part.id, cut.schema().clone());
        let cut = state.optimizer().optimize(cut, state, |_, _| {})?;
        read.add(&cut)?;
        kept.add(&cut)?;
        plans.push((part, cut));
    }
    // (then the inner first: each plan's uses are of parts planned already)
    let mut made = Planned::default();
    for (part, plan) in plans.into_iter().rev() {
        let mut physical = planner(made.clone()).create_physical_plan(&narrowed(plan, &schemas)?, session).await?;
        if part.one && physical.output_partitioning().partition_count() > 1 {
            physical = Arc::new(CoalescePartitionsExec::new(physical));
        }
        made.0.insert(part.id, Arc::new(Held::of_part(part.name, physical)?));
    }
    Ok(Some((narrowed(plan.clone(), &schemas)?, made)))
}

/// `plan` with the parts in it cut to the columns `schemas` has of them.
fn narrowed(plan: LogicalPlan, schemas: &HashMap<u64, DFSchemaRef>) -> Result<LogicalPlan> {
    plans_typed(plan, &mut |p| {
        Ok(match as_part(&p).and_then(|part| Some((part, schemas.get(&part.id)?))) {
            Some((part, schema)) if *schema != part.schema => Transformed::yes(LogicalPlan::Extension(Extension { node: Arc::new(Part { schema: schema.clone(), ..part.clone() }) })),
            _ => Transformed::no(p),
        })
    })
    .data()
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
    use datafusion::physical_plan::displayable;

    /// A chain of `n` WITH queries over `first`, each `step` over the one before it (`{}` in it), and `last` over the last.
    fn chain(first: &str, step: &str, n: usize, last: &str) -> String {
        let steps = (1..=n).map(|i| format!(", a{i} AS ({})", step.replace("{}", &format!("a{}", i - 1)))).collect::<String>();
        format!("WITH RECURSIVE a0 AS ({first}){steps} {}", last.replace("{}", &format!("a{n}")))
    }

    /// The first row of `sql`, planned as a statement's own query is, its values parted by `|`, its plan and the text of the plan it runs.
    async fn ran(sql: &str) -> anyhow::Result<(String, LogicalPlan, String)> { ran_in(&crate::engine::session(Default::default(), Default::default()), sql).await }

    async fn ran_in(ctx: &datafusion::prelude::SessionContext, sql: &str) -> anyhow::Result<(String, LogicalPlan, String)> {
        let df = crate::engine::sql_from(ctx, sql, None, &vec![]).await?;
        let plan = df.logical_plan().clone();
        let physical = df.create_physical_plan().await?;
        let shown = displayable(physical.as_ref()).indent(false).to_string();
        let rows = datafusion::physical_plan::collect(physical, ctx.task_ctx()).await?;
        let rows = rows.iter().find(|b| b.num_rows() > 0).expect("a row");
        let row = rows.columns().iter().map(|c| Ok(ArrayFormatter::try_new(c, &FormatOptions::default())?.value(0).to_string())).collect::<anyhow::Result<Vec<_>>>()?;
        Ok((row.join("|"), plan, shown))
    }

    const FIRST: &str = "SELECT value AS id, value * 10 AS v, 'unread' || value AS w FROM generate_series(1, 5)";

    #[tokio::test]
    async fn a_chain_of_queries_each_read_twice_is_planned_in_parts() -> anyhow::Result<()> {
        // (2^16 copies of the first without them)
        let (row, plan, shown) = ran(&chain(FIRST, "SELECT p.id, p.v + q.v AS v, p.w FROM {} AS p JOIN {} AS q ON p.id = q.id", 16, "SELECT count(*), sum(v) FROM {}")).await?;
        assert_eq!(row, format!("5|{}", 150_i64 << 16));
        assert!(any(&plan));
        let mut parts = 0;
        steps_seen(&plan, &mut |p| {
            parts += as_part(p).is_some() as usize;
            Ok(TreeNodeRecursion::Continue)
        })?;
        assert!(shown.lines().count() < 4 * MOST && shown.contains("ReuseExec: uses="), "{} lines, {parts} uses of parts", shown.lines().count());
        assert!(!shown.contains("unread"), "a column no use reads is left out of a part:\n{shown}");
        Ok(())
    }

    #[tokio::test]
    async fn a_smaller_plan_is_left_whole() -> anyhow::Result<()> {
        let (row, plan, _) = ran(&chain(FIRST, "SELECT p.id, p.v + q.v AS v FROM {} AS p JOIN {} AS q ON p.id = q.id", 4, "SELECT count(*), sum(v) FROM {}")).await?;
        assert_eq!((row, any(&plan)), ("5|2400".to_string(), false));
        Ok(())
    }

    /// A query read inside a subquery is one of its uses, in an expression as in a FROM.
    #[tokio::test]
    async fn a_part_is_read_in_a_subquery_too() -> anyhow::Result<()> {
        // (the greatest doubles at each step, and is what is added to each row: v + 50 * (2^n - 1))
        let step = "SELECT id, v + (SELECT max(v) FROM {}) AS v FROM {} WHERE id IN (SELECT id FROM {})";
        let (row, plan, _) = ran(&chain(FIRST, step, 9, "SELECT count(*), sum(v) FROM {}")).await?;
        assert_eq!((row, any(&plan)), (format!("5|{}", 150 + 5 * 50 * ((1 << 9) - 1)), true));
        Ok(())
    }

    /// A query that draws its rows is drawn once, whichever parts read it.
    #[tokio::test]
    async fn rows_drawn_at_random_are_the_same_in_every_part() -> anyhow::Result<()> {
        let first = "SELECT value AS id, random() AS r FROM generate_series(1, 50)";
        let (row, plan, _) = ran(&chain(first, "SELECT p.id, p.r FROM {} AS p JOIN {} AS q ON p.r = q.r", 14, "SELECT count(*) FROM {} JOIN a0 USING (id, r)")).await?;
        assert_eq!((row, any(&plan)), ("50".to_string(), true));
        Ok(())
    }

    /// A view that draws its rows, whichever step of it does, draws them at each use, as its text written there would.
    #[tokio::test]
    async fn a_view_read_twice_draws_twice() -> anyhow::Result<()> {
        let ctx = crate::engine::session(Default::default(), Default::default());
        let step = "SELECT p.id, p.v + q.v AS v FROM {} AS p JOIN {} AS q ON p.id = q.id";
        let view = chain(FIRST, step, 9, "SELECT id, r FROM (SELECT id, random() AS r FROM {}) AS s");
        ctx.sql(&format!("CREATE VIEW drawn AS {view}")).await?.collect().await?;
        let (row, plan, _) = ran_in(&ctx, "SELECT count(*) FROM drawn AS p JOIN drawn AS q ON p.r = q.r").await?;
        assert_eq!((row, any(&plan)), ("0".to_string(), true));
        Ok(())
    }

    /// The rows that no use of a part keeps are left out of it, and a LIMIT over it all changes nothing of how it is cut.
    #[tokio::test]
    async fn a_part_has_the_rows_its_uses_keep() -> anyhow::Result<()> {
        let step = "SELECT p.id, p.v + q.v AS v FROM {} AS p JOIN {} AS q ON p.id = q.id";
        let (row, plan, shown) = ran(&chain(FIRST, step, 13, "SELECT count(*), sum(v) FROM (SELECT * FROM {} WHERE id > 4 UNION ALL SELECT * FROM {} WHERE id < 2) AS u")).await?;
        assert_eq!((row, any(&plan)), (format!("2|{}", 60_i64 << 13), true));
        let kept = |l: &str| l.contains("FilterExec") && l.contains("> 4") && l.contains("< 2");
        assert!(shown.lines().any(kept), "both uses' filters reach the part:\n{shown}");
        let (row, plan, _) = ran(&chain(FIRST, step, 13, "SELECT id > 0, v % 10 FROM {} LIMIT 1")).await?;
        assert_eq!((row, any(&plan)), ("true|0".to_string(), true));
        Ok(())
    }

    /// A recursive query is planned whole, inside a part as anywhere, and what reads its working table is never one.
    #[tokio::test]
    async fn a_recursive_query_stands_in_a_part_whole() -> anyhow::Result<()> {
        let first = "SELECT 1 AS id, 10 AS v UNION ALL SELECT id + 1, v + 10 FROM a0 WHERE id < 5";
        let (row, plan, _) = ran(&chain(first, "SELECT p.id, p.v + q.v AS v FROM {} AS p JOIN {} AS q ON p.id = q.id", 13, "SELECT count(*), sum(v) FROM {}")).await?;
        assert_eq!((row, any(&plan)), (format!("5|{}", 150_i64 << 13), true));
        Ok(())
    }

    /// Parts differ in the columns they are cut to, and the answer's own names and order stay.
    #[tokio::test]
    async fn the_answer_of_a_plan_in_parts_keeps_its_columns() -> anyhow::Result<()> {
        let sql = chain(FIRST, "SELECT q.w, p.v + q.v AS v, p.id FROM {} AS p JOIN {} AS q ON p.id = q.id", 13, "SELECT * FROM {} ORDER BY id DESC");
        let (row, plan, _) = ran(&sql).await?;
        assert_eq!((row, any(&plan)), (format!("unread5|{}|5", 50_i64 << 13), true));
        assert_eq!(plan.schema().fields().iter().map(|f| f.name().as_str()).collect::<Vec<_>>(), ["w", "v", "id"]);
        Ok(())
    }
}
