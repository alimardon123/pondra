//! The keys a plan says its rows have are keys its rows do have. DataFusion carries each table's PRIMARY KEY and each GROUP
//! BY's columns up through a plan (`FunctionalDependencies`: these columns tell those) and plans by them: a DISTINCT over a
//! key is dropped, a sort key or a grouping column that an earlier one tells is left out, a join to a table joined by its
//! key is only a look whether a row is there, and a window ordered by a key takes its rows one by one. Three of its nodes
//! say more than is so (55.1), and each of those then gave a wrong answer without a word (12-22):
//!
//! - an unnest says the keys of its input, which it repeats for each value of the list: `SELECT DISTINCT id FROM (SELECT
//!   id, unnest(tags) …)` gave each id as often as it has tags;
//! - a GROUP BY says that a key of one joined table tells all it gives: `GROUP BY c.id, o.status ORDER BY c.id, o.status`,
//!   `c.id` the PRIMARY KEY, came back unordered by `status`;
//! - a table says that a UNIQUE column tells its rows, though many may hold NULL there: `GROUP BY email, name` made one
//!   group of them.
//!
//! `told` is what each of the three does tell, and `kept` a plan with it in the schemas from there up. It is put right where
//! DataFusion reads it: in each relation as it is planned (`Relations`: what a SELECT may name beside its GROUP BY, and a
//! window's frame), and before each optimizer rule that goes by keys (`ByKeys`), since the rules before make nodes anew.
//!
//! A physical plan says of its rows which columns are a key, hold one value, are equal, or in order, by which sorts and sort
//! keys are left out. GROUPING SETS, ROLLUP and CUBE make several rows of one of their input's and leave columns NULL in
//! them, but say what their input says: `GROUP BY GROUPING SETS ((id, n, c), (id, c))` over a `GROUP BY id` came back
//! unordered by `n`, and `GROUP BY ROLLUP (email, 1)` unordered by the `1`. `SetsRepeat` has them say nothing.

use crate::optimize::{any_exec, PhysicalLooks};
use crate::shown::Runs;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{DFSchema, DFSchemaRef, Dependency, FunctionalDependence, FunctionalDependencies, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::planner::{PlannedRelation, RelationPlanner, RelationPlannerContext, RelationPlanning};
use datafusion::logical_expr::{Aggregate, Expr, LogicalPlan, TableScan, Unnest};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::{ExecutionPlan, PlanProperties};
use datafusion::sql::sqlparser::ast::TableFactor;
use std::sync::Arc;

/// Whether a node of `plan` says more, or other, than its columns tell. (Each is asked by its input's word: with no such
/// node below it, that is right.)
fn doubts(plan: &LogicalPlan) -> bool {
    let mut any = false;
    let _ = plan.apply_with_subqueries(|p| {
        any = told(p).is_some_and(|t| t != *p.schema().functional_dependencies());
        Ok(if any { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    });
    any
}

/// A UNIQUE constraint's word, where many rows may hold NULL.
fn many_nulls(d: &FunctionalDependence, schema: &DFSchema) -> bool {
    d.nullable && d.source_indices.iter().any(|i| schema.field(*i).is_nullable())
}

/// What the columns of `plan` do tell, by what its input's do, where DataFusion's word may be too much; None for any other
/// node, whose word is right where its input's is.
fn told(plan: &LogicalPlan) -> Option<FunctionalDependencies> {
    match plan {
        LogicalPlan::Unnest(u) => Some(unnested(u)),
        LogicalPlan::Aggregate(a) => (!a.group_expr.iter().any(|g| matches!(g, Expr::GroupingSet(_)))).then(|| grouped(a)),
        LogicalPlan::TableScan(TableScan { projected_schema: s, .. }) => {
            let says = s.functional_dependencies();
            says.iter().any(|d| many_nulls(d, s)).then(|| FunctionalDependencies::new(says.iter().filter(|d| !many_nulls(d, s)).cloned().collect()))
        }
        _ => None,
    }
}

/// Rows repeated for each value of a list: a key tells the columns it told, but is one no more. (A struct's fields side by
/// side repeat no row.)
fn unnested(u: &Unnest) -> FunctionalDependencies {
    let once = u.list_type_columns.is_empty();
    let whole = |i: &usize| !u.struct_type_columns.contains(i) && !u.list_type_columns.iter().any(|(l, _)| l == i);
    let columns = u.dependency_indices.len();
    let mut tell = vec![];
    for d in u.input.schema().functional_dependencies().iter() {
        let at = |i: &usize| u.dependency_indices.iter().position(|from| from == i).filter(|_| whole(i));
        let Some(key) = d.source_indices.iter().map(at).collect::<Option<Vec<_>>>() else { continue };
        let (tells, mode) = match once && d.mode == Dependency::Single {
            true => ((0..columns).collect(), Dependency::Single),
            false => (d.target_indices.iter().filter_map(at).collect(), Dependency::Multi),
        };
        tell.push(FunctionalDependence::new(key, tells, d.nullable).with_mode(mode));
    }
    FunctionalDependencies::new(tell)
}

/// A group is one row, told by its columns together; and by a key of the input among them alone where that key tells every
/// other of them.
fn grouped(a: &Aggregate) -> FunctionalDependencies {
    let (input, keys) = (a.input.schema(), a.input.schema().functional_dependencies());
    let names = if keys.is_empty() { vec![] } else { input.field_names() };
    let groups: Vec<Option<usize>> = a.group_expr.iter().map(|g| (!names.is_empty()).then(|| g.schema_name().to_string()).and_then(|g| names.iter().position(|n| *n == g))).collect();
    let all: Vec<usize> = (0..a.schema.fields().len()).collect();
    let mut tell = vec![];
    for d in keys.iter() {
        let Some(mut key) = d.source_indices.iter().map(|i| groups.iter().position(|g| *g == Some(*i))).collect::<Option<Vec<_>>>() else { continue };
        key.sort_unstable();
        let tells: Vec<usize> = (0..groups.len()).filter(|g| groups[*g].is_some_and(|i| d.target_indices.contains(&i) || d.source_indices.contains(&i))).collect();
        let (tells, mode) = if tells.len() == groups.len() { (all.clone(), Dependency::Single) } else { (tells, Dependency::Multi) };
        tell.push(FunctionalDependence::new(key, tells, d.nullable).with_mode(mode));
    }
    if !groups.is_empty() && !tell.iter().any(|d| d.mode == Dependency::Single) {
        let nullable = (0..groups.len()).any(|g| a.schema.field(g).is_nullable());
        tell.push(FunctionalDependence::new((0..groups.len()).collect(), all, nullable).with_mode(Dependency::Single));
    }
    FunctionalDependencies::new(tell)
}

/// `plan` with what its columns tell put right, from the lowest node up.
fn kept(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    let below = plan.map_children(kept)?.transform_data(|p| p.map_subqueries(kept))?;
    let (plan, changed) = (below.data, below.transformed);
    let says_its_inputs = matches!(plan, LogicalPlan::Projection(_) | LogicalPlan::SubqueryAlias(_) | LogicalPlan::Window(_) | LogicalPlan::Join(_));
    let plan = if changed && says_its_inputs { plan.recompute_schema()? } else { plan };
    let Some(tell) = told(&plan).filter(|t| t != plan.schema().functional_dependencies()) else {
        return Ok(Transformed::new_transformed(plan, changed));
    };
    let schema = |s: &DFSchemaRef| DFSchema::clone(s).with_functional_dependencies(tell).map(Arc::new);
    Ok(Transformed::yes(match plan {
        LogicalPlan::Unnest(mut u) => {
            u.schema = schema(&u.schema)?;
            LogicalPlan::Unnest(u)
        }
        LogicalPlan::Aggregate(mut a) => {
            a.schema = schema(&a.schema)?;
            LogicalPlan::Aggregate(a)
        }
        LogicalPlan::TableScan(mut t) => {
            t.projected_schema = schema(&t.projected_schema)?;
            LogicalPlan::TableScan(t)
        }
        other => other,
    }))
}

/// Each relation of a FROM planned as DataFusion plans it, its keys put right before the SELECT over it reads them.
#[derive(Debug)]
pub struct Relations;

thread_local! {
    /// Set while `Relations` asks for DataFusion's own plan of the relation it was given.
    static ASKED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

impl RelationPlanner for Relations {
    fn plan_relation(&self, relation: TableFactor, context: &mut dyn RelationPlannerContext) -> Result<RelationPlanning> {
        if ASKED.replace(false) {
            return Ok(RelationPlanning::Original(Box::new(relation)));
        }
        ASKED.set(true); // (the planner asks its planners first, so the call below clears it before it plans anything within)
        let plan = context.plan(relation);
        ASKED.set(false);
        let plan = plan?;
        let plan = if doubts(&plan) { kept(plan)?.data } else { plan };
        Ok(RelationPlanning::Planned(Box::new(PlannedRelation::new(plan, None))))
    }
}

/// An optimizer rule that goes by keys, over a plan that tells its own.
#[derive(Debug)]
pub struct ByKeys(pub Arc<dyn OptimizerRule + Send + Sync>);

/// The rules of DataFusion's that read them.
pub const BY_KEYS: [&str; 4] = ["eliminate_join", "optimize_projections", "eliminate_duplicated_expr", "replace_distinct_aggregate"];

impl OptimizerRule for ByKeys {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        self.0.apply_order()
    }

    fn rewrite(&self, plan: LogicalPlan, config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        // (a rule asked node by node reads a sort's or a DISTINCT's input; one given the whole plan, any node's)
        let reads = self.0.apply_order().is_none() || matches!(&plan, LogicalPlan::Sort(s) if s.expr.len() > 1) || matches!(plan, LogicalPlan::Distinct(_));
        let plan = if reads && doubts(&plan) { kept(plan)?.data } else { plan };
        self.0.rewrite(plan, config)
    }
}

/// A physical GROUP BY of GROUPING SETS, ROLLUP or CUBE, as it is but for what it says of its rows: nothing.
#[derive(Debug)]
struct Untold {
    plan: Arc<dyn ExecutionPlan>,
    says: Arc<PlanProperties>,
}

/// `plan` saying nothing of its rows, where it makes several of one of its input's.
fn untold(plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn Runs>>> {
    let several = plan.downcast_ref::<AggregateExec>().is_some_and(|a| a.group_expr().has_grouping_set());
    let says = || Arc::new(PlanProperties::clone(plan.properties()).with_eq_properties(EquivalenceProperties::new(plan.schema())));
    Ok(several.then(|| Arc::new(Untold { plan: plan.clone(), says: says() }) as _))
}

impl Runs for Untold {
    fn again(&self, plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn Runs>>> {
        untold(plan)
    }

    fn execute(&self, shown: &Arc<dyn ExecutionPlan>, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        shown.execute(partition, context)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        self.plan.metrics()
    }

    fn properties(&self) -> Option<&Arc<PlanProperties>> {
        Some(&self.says)
    }
}

/// The rule that has each such GROUP BY say nothing of its rows, before the rules that place the sorts read it.
#[derive(Debug)]
pub struct SetsRepeat;

impl PhysicalLooks for SetsRepeat {
    fn looks(&self, plan: &Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> bool {
        any_exec(plan, |p| p.downcast_ref::<AggregateExec>().is_some_and(|a| a.group_expr().has_grouping_set()))
    }
}

impl PhysicalOptimizerRule for SetsRepeat {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        crate::shown::each(plan, &untold)
    }

    fn name(&self) -> &str {
        "sets_repeat"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use std::sync::Arc;

    /// `ctx` with a table of each kind of key, and one that joins to the first.
    async fn filled(ctx: SessionContext) -> SessionContext {
        for sql in [
            "CREATE TABLE c (id BIGINT PRIMARY KEY, name TEXT) AS VALUES (1, 'x'), (2, 'y'), (3, 'x')",
            "CREATE TABLE o AS SELECT * FROM (VALUES (1, 'z'), (1, 'a'), (1, 'm'), (2, 'k'), (2, 'b'), (1, 'a')) AS t(cid, status)",
            "CREATE TABLE tags (id BIGINT PRIMARY KEY, xs BIGINT[]) AS VALUES (1, [3, 1, 1]), (2, [2, 1])",
            "CREATE TABLE u (email TEXT, name TEXT, n BIGINT, UNIQUE (email)) AS VALUES ('a@x', 'ann', 1), (NULL, 'bob', 2), (NULL, 'cat', 3)",
        ] {
            ctx.sql(sql).await.unwrap().collect().await.unwrap();
        }
        ctx
    }

    fn ours() -> SessionContext {
        crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()))
    }

    /// The rows of `sql` in their order, each as its columns' text joined by commas.
    async fn rows(ctx: &SessionContext, sql: &str) -> Vec<String> {
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        batches.iter().flat_map(|b| (0..b.num_rows()).map(|r| b.columns().iter().map(|c| array_value_to_string(c, r).unwrap()).collect::<Vec<_>>().join(","))).collect()
    }

    async fn planned(ctx: &SessionContext, sql: &str) -> String {
        ctx.sql(sql).await.unwrap().into_optimized_plan().unwrap().display_indent().to_string()
    }

    async fn steps(ctx: &SessionContext, sql: &str) -> String {
        let plan = ctx.sql(sql).await.unwrap().create_physical_plan().await.unwrap();
        let shown = datafusion::physical_plan::displayable(plan.as_ref()).indent(false).to_string();
        shown
    }

    /// One query for each node that said too much, and each thing done with it; Postgres's answers. DataFusion's own
    /// session gives another one to each: the day it gives this one to all of a node's, that node can go from `told`.
    #[tokio::test]
    async fn a_row_is_told_by_a_key_only_where_it_is_one() {
        let (ctx, theirs) = (filled(ours()).await, filled(SessionContext::new()).await);
        const TAGGED: &str = "(SELECT id, unnest(xs) AS x FROM tags)";
        for (sql, want) in [
            ("SELECT c.id, o.status, count(*) AS n FROM c JOIN o ON c.id = o.cid GROUP BY c.id, o.status ORDER BY c.id, o.status".to_string(), &["1,a,2", "1,m,1", "1,z,1", "2,b,1", "2,k,1"][..]),
            (format!("SELECT DISTINCT id FROM {TAGGED} q ORDER BY id"), &["1", "2"]),
            (format!("SELECT id, x FROM {TAGGED} q ORDER BY id, x"), &["1,1", "1,1", "1,3", "2,1", "2,2"]),
            (format!("SELECT c.name FROM c JOIN {TAGGED} q ON c.id = q.id ORDER BY 1"), &["x", "x", "x", "y", "y"]),
            (format!("SELECT id, sum(x) OVER (ORDER BY id) AS s FROM {TAGGED} q ORDER BY 1, 2"), &["1,5", "1,5", "1,5", "2,8", "2,8"]),
            ("SELECT count(*) AS n FROM (SELECT email, name FROM u GROUP BY email, name) q".to_string(), &["3"]),
        ] {
            assert_eq!(rows(&ctx, &sql).await, want, "{sql}");
            assert_ne!(rows(&theirs, &sql).await, want, "DataFusion answers this right now: {sql}");
        }
    }

    /// GROUPING SETS over a key make several rows of one, and leave a constant or an equal column NULL in some: each sort
    /// key still counts. (DataFusion's own plan sorts by one column or none.)
    #[tokio::test]
    async fn nothing_told_of_the_rows_holds_after_grouping_sets() {
        let (ctx, theirs) = (filled(ours()).await, filled(SessionContext::new()).await);
        const KEYED: &str = "(SELECT id, max(name) AS n, count(*) AS c FROM (VALUES (1, 'x'), (2, 'y'), (3, 'x')) AS t(id, name) GROUP BY id) q";
        for (sql, want) in [
            (format!("SELECT id, n, c FROM {KEYED} GROUP BY GROUPING SETS ((id, n, c), (id, c)) ORDER BY id, n, c"), &["1,x,1", "1,,1", "2,y,1", "2,,1", "3,x,1", "3,,1"][..]),
            (format!("SELECT id, c, grouping(n) AS g FROM {KEYED} GROUP BY GROUPING SETS ((id, c), (id, n, c)) ORDER BY id, c, g DESC"), &["1,1,1", "1,1,0", "2,1,1", "2,1,0", "3,1,1", "3,1,0"]),
            ("SELECT status, one FROM (SELECT status, 1 AS one FROM o WHERE cid = 2) q GROUP BY ROLLUP (status, one) ORDER BY one, status".to_string(), &["b,1", "k,1", "b,", "k,", ","]),
            ("SELECT x, y FROM (VALUES (3, 3), (1, 1), (4, 5)) AS t(x, y) WHERE x = y GROUP BY ROLLUP (x, y) ORDER BY y, x".to_string(), &["1,1", "3,3", "1,", "3,", ","]),
        ] {
            assert_eq!(rows(&ctx, &sql).await, want, "{sql}");
            let sorts = |plan: String| plan.lines().any(|l| l.contains("SortExec") && l.matches(" ASC").count() + l.matches(" DESC").count() >= 2);
            assert!(sorts(steps(&ctx, &sql).await), "{sql}");
            assert!(!sorts(steps(&theirs, &sql).await), "DataFusion sorts by each column now: {sql}");
        }
    }

    /// A key that is one is still used: no DISTINCT, no second sort key, no second grouping column, and a join to it is a
    /// look whether a row is there.
    #[tokio::test]
    async fn a_key_that_is_one_saves_its_work() {
        let ctx = filled(ours()).await;
        for (sql, without) in [
            ("SELECT DISTINCT id FROM c", "Aggregate"),
            ("SELECT id, name FROM c ORDER BY id, name", "c.name ASC"),
            ("SELECT c.id, c.name, count(*) AS n FROM c JOIN o ON c.id = o.cid GROUP BY c.id, c.name ORDER BY c.id, c.name", "c.name ASC"),
            ("SELECT o.status FROM o JOIN c ON c.id = o.cid", "Inner Join"),
            ("SELECT DISTINCT cid, status FROM (SELECT cid, status, count(*) AS n FROM o GROUP BY cid, status) q", "Distinct"),
        ] {
            let plan = planned(&ctx, sql).await;
            assert!(!plan.contains(without), "{sql}\n{plan}");
        }
    }

    /// A column beside the GROUP BY is one the grouped key tells.
    #[tokio::test]
    async fn a_grouped_key_names_only_its_own_columns() {
        let ctx = filled(ours()).await;
        assert_eq!(rows(&ctx, "SELECT c.id, c.name, count(o.cid) AS n FROM c LEFT JOIN o ON c.id = o.cid GROUP BY c.id ORDER BY c.id").await, ["1,x,4", "2,y,2", "3,x,0"]);
        for sql in ["SELECT id, x FROM (SELECT id, unnest(xs) AS x FROM tags) q GROUP BY id", "SELECT email, name FROM u GROUP BY email"] {
            assert!(ctx.sql(sql).await.unwrap_err().to_string().contains("GROUP BY"), "{sql}");
        }
    }
}
