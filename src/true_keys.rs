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
//! A lake's table tells that its key is one, wherever its rows lie (`Relations`); that the key tells its other columns too, only
//! to a statement refused without it (`Keyed`): `GROUP BY c.id` beside `c.name`.
//!
//! `told` is what each of the three does tell, and `kept` a plan with it in the schemas from there up. It is put right where
//! DataFusion reads it: in each relation as it is planned (`Relations`: what a SELECT may name beside its GROUP BY, and a
//! window's frame), and before each optimizer rule that goes by keys (`ByKeys`), since the rules before make nodes anew.

use datafusion::common::tree_node::{Transformed, TreeNodeRecursion};
use datafusion::common::{aggregate_functional_dependencies, Constraint, DFSchema, DFSchemaRef, Dependency, FunctionalDependence, FunctionalDependencies, Result};
use datafusion::datasource::source_as_provider;
use datafusion::logical_expr::planner::{PlannedRelation, RelationPlanner, RelationPlannerContext, RelationPlanning};
use datafusion::logical_expr::utils::grouping_set_to_exprlist;
use datafusion::logical_expr::{Aggregate, Expr, LogicalPlan, TableScan, TableSource, Unnest};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion::sql::sqlparser::ast::TableFactor;
use std::sync::Arc;

/// Whether a node of `plan` says more, or other, than its columns tell, or was made to say so: the nodes over it may hold what
/// it said then, though it has been put right since. (Each is asked by its input's word: with no such node below it, that is
/// right.)
fn doubts(plan: &LogicalPlan) -> bool {
    let mut any = false;
    let _ = crate::optimize::steps_seen(plan, &mut |p| {
        any = told(p).is_some_and(|t| t != *p.schema().functional_dependencies() || oversaid(p, &t));
        Ok(if any { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    });
    any
}

/// A UNIQUE constraint's word, where many rows may hold NULL.
fn many_nulls(d: &FunctionalDependence, schema: &DFSchema) -> bool {
    d.nullable && d.source_indices.iter().any(|i| schema.field(*i).is_nullable())
}

/// Whether the table of a scan has a UNIQUE constraint over columns that may be NULL, all of which the scan reads.
fn unique_of_nulls(t: &TableScan) -> bool {
    let (of, reads) = (t.source.schema(), |i: &usize| t.projection.as_ref().is_none_or(|p| p.contains(i)));
    let nulls = |c: &Constraint| matches!(c, Constraint::Unique(at) if at.iter().all(reads) && at.iter().any(|i| of.field(*i).is_nullable()));
    t.source.constraints().is_some_and(|all| all.iter().any(nulls))
}

/// What the columns of `plan` do tell, by what its input's do, where DataFusion's word may be too much; None for any other
/// node, whose word is right where its input's is.
fn told(plan: &LogicalPlan) -> Option<FunctionalDependencies> {
    match plan {
        LogicalPlan::Unnest(u) => Some(unnested(u)),
        LogicalPlan::Aggregate(a) => (!a.group_expr.iter().any(|g| matches!(g, Expr::GroupingSet(_)))).then(|| grouped(a)),
        LogicalPlan::TableScan(t) => {
            let (s, says) = (&t.projected_schema, t.projected_schema.functional_dependencies());
            let tells = || FunctionalDependencies::new(says.iter().filter(|d| !many_nulls(d, s)).cloned().collect());
            (says.iter().any(|d| many_nulls(d, s)) || unique_of_nulls(t)).then(tells)
        }
        _ => None,
    }
}

/// Whether DataFusion, making the node `plan`, says other of it than `tell`, what its columns do tell.
fn oversaid(plan: &LogicalPlan, tell: &FunctionalDependencies) -> bool {
    match plan {
        LogicalPlan::Unnest(u) => u.input.schema().functional_dependencies() != tell,
        LogicalPlan::Aggregate(a) if !a.input.schema().functional_dependencies().is_empty() => {
            let mut names: Vec<String> = vec![];
            for name in a.group_expr.iter().map(|g| g.schema_name().to_string()) {
                if !names.contains(&name) {
                    names.push(name);
                }
            }
            aggregate_functional_dependencies(a.input.schema(), &names, &a.schema) != *tell
        }
        LogicalPlan::TableScan(t) => unique_of_nulls(t),
        _ => false,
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
    // A thing named twice (`GROUP BY k, k`, or `GROUP BY 1, 2` of one column) is one column of the aggregate.
    let named = grouping_set_to_exprlist(&a.group_expr).unwrap_or_default();
    let groups: Vec<Option<usize>> = named.into_iter().map(|g| (!names.is_empty()).then(|| g.schema_name().to_string()).and_then(|g| names.iter().position(|n| *n == g))).collect();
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

/// `plan` with what its columns tell put right, from the lowest node up; and what each node over one that says too much says,
/// told anew: a rule asked of a Sort puts right the plan below it and no node above, and DISTINCT over the unnest of a sorted
/// subquery then went by the word of one of those (12-26: `SELECT DISTINCT id FROM (SELECT id, unnest(tags) … ORDER BY id LIMIT
/// 9)` gave each id as often as it has tags).
fn kept(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    let below = crate::optimize::inputs_mapped(plan, &mut kept)?.transform_data(|p| crate::optimize::subqueries_mapped(p, &mut kept))?;
    let (plan, changed) = (below.data, below.transformed);
    let says_its_inputs = matches!(plan, LogicalPlan::Projection(_) | LogicalPlan::SubqueryAlias(_) | LogicalPlan::Window(_) | LogicalPlan::Join(_));
    let plan = if changed && says_its_inputs { plan.recompute_schema()? } else { plan };
    let Some(tell) = told(&plan) else { return Ok(Transformed::new_transformed(plan, changed)) };
    if tell == *plan.schema().functional_dependencies() {
        let anew = changed || oversaid(&plan, &tell);
        return Ok(Transformed::new_transformed(plan, anew));
    }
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

/// Each relation of a FROM planned as DataFusion plans it, its keys put right before the SELECT over it reads them, a lake's
/// table's key told (`one_row::single` finds one row by it), and what it reads of the rows outside it under the names SQL has
/// (`pushed`).
#[derive(Debug)]
pub struct Relations;

thread_local! {
    /// Set while `Relations` asks for DataFusion's own plan of the relation it was given.
    static ASKED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// The same, for `Keyed`.
    static ASKED_KEYED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

impl RelationPlanner for Relations {
    fn plan_relation(&self, mut relation: TableFactor, context: &mut dyn RelationPlannerContext) -> Result<RelationPlanning> {
        if ASKED.replace(false) {
            return Ok(RelationPlanning::Original(Box::new(relation)));
        }
        let names = crate::short_lists::taken(&mut relation);
        let is_lateral = matches!(relation, TableFactor::Derived { lateral: true, .. });
        let table = named(&relation, context);
        ASKED.set(true); // (the planner asks its planners first, so the call below clears it before it plans anything within)
        let plan = context.plan(relation);
        ASKED.set(false);
        let mut plan = plan?;
        if let Some(key) = key_read(&plan, table) {
            // (a read of the table's log tells its other columns too, by its own GROUP BY, which takes the key for one that may be
            // NULL)
            let says = |d: &&FunctionalDependence| d.mode == Dependency::Single && d.source_indices.len() == key.len() && d.source_indices.iter().all(|i| key.contains(i));
            let tells = plan.schema().functional_dependencies().iter().find(says).map_or(key.clone(), |d| d.target_indices.clone());
            plan = telling(plan, key, tells)?;
        }
        let plan = crate::pushed::outer_named(plan)?;
        let plan = match names.is_empty() {
            true => plan,
            false => crate::short_lists::named(plan, names.into_iter().map(|c| context.normalize_ident(c.name)).collect())?,
        };
        let plan = if is_lateral { crate::pushed::marked(plan)? } else { plan };
        let plan = if doubts(&plan) { kept(plan)?.data } else { plan };
        Ok(RelationPlanning::Planned(Box::new(PlannedRelation::new(plan, None))))
    }
}

/// Was a statement refused for a column it reads beside its GROUP BY?
pub fn ungrouped(refused: &str) -> bool { refused.contains("must appear in the GROUP BY clause") }

/// The relations of a statement refused so (`ungrouped`), each lake's table telling its key: `GROUP BY c.id` reads the one `c.name`
/// of each `id`, as SQL has it. Only for one refused, as DataFusion groups by every column a key tells: a key is told to tell
/// those the statement names alone. (A read of a table's log says its key itself, by its own GROUP BY; one of its files says none.)
#[derive(Debug)]
pub struct Keyed {
    names: Option<std::collections::HashSet<String>>, // (the words of the statement; None: a `*` reads every column)
}

impl Keyed {
    pub fn of(sql: &str) -> Keyed {
        use datafusion::sql::sqlparser::{keywords::Keyword, tokenizer::Token};
        let Some(tokens) = crate::text::tokens(sql) else { return Keyed { names: None } };
        let tokens = tokens.solid_refs();
        // (`SELECT *`, `t.*`, `a, *`: not a product, nor `count(*)`)
        let all = |w: &[&Token]| matches!(w, [Token::Period | Token::Comma, Token::Mul]) || matches!(w, [Token::Word(k), Token::Mul] if k.keyword == Keyword::SELECT);
        let words = tokens.iter().filter_map(|t| match t {
            Token::Word(w) if w.quote_style.is_none() => Some(w.value.to_ascii_lowercase()),
            Token::Word(w) => Some(w.value.clone()),
            _ => None,
        });
        Keyed { names: (!tokens.windows(2).any(all)).then(|| words.collect()) }
    }
}

/// The places of the key's columns of the table that `plan` reads, `table` by the name its FROM gives; None where it reads no
/// lake's table, or one with no key. (A WITH of a table's name isn't it: its plan isn't the table's.)
fn key_read(plan: &LogicalPlan, table: Option<Arc<dyn TableSource>>) -> Option<Vec<usize>> {
    let key = |s: &Arc<dyn TableSource>| crate::query::key_of(source_as_provider(s).ok()?.as_ref());
    match plan {
        LogicalPlan::SubqueryAlias(a) => key_read(&a.input, table),
        LogicalPlan::TableScan(t) => key(&t.source),
        plan => key(&table.filter(|t| t.get_logical_plan().is_some_and(|p| *p == *plan))?),
    }
}

/// The table a FROM's item names, where it is a name alone.
fn named(relation: &TableFactor, context: &dyn RelationPlannerContext) -> Option<Arc<dyn TableSource>> {
    match relation {
        TableFactor::Table { name, args: None, .. } => context.object_name_to_table_reference(name.clone()).and_then(|t| context.context_provider().get_table_source(t)).ok(),
        _ => None,
    }
}

/// `plan`, a read of a table, telling that the columns at `key` are its key and tell those at `tells`.
fn telling(mut plan: LogicalPlan, key: Vec<usize>, tells: Vec<usize>) -> Result<LogicalPlan> {
    let schema = match &mut plan {
        LogicalPlan::SubqueryAlias(a) => &mut a.schema,
        LogicalPlan::TableScan(t) => &mut t.projected_schema, // (a table its reader may read some of, under its own name: `Guarded`)
        _ => return Ok(plan),
    };
    let tell = FunctionalDependence::new(key, tells, false).with_mode(Dependency::Single);
    *schema = Arc::new(DFSchema::clone(schema).with_functional_dependencies(FunctionalDependencies::new(vec![tell]))?);
    Ok(plan)
}

impl RelationPlanner for Keyed {
    fn plan_relation(&self, relation: TableFactor, context: &mut dyn RelationPlannerContext) -> Result<RelationPlanning> {
        if ASKED_KEYED.replace(false) {
            return Ok(RelationPlanning::Original(Box::new(relation)));
        }
        let table = named(&relation, context);
        ASKED_KEYED.set(true); // (as `Relations` asks)
        let plan = context.plan(relation);
        ASKED_KEYED.set(false);
        let mut plan = plan?;
        if let Some(key) = key_read(&plan, table) {
            let told = |f: &str| self.names.as_ref().is_none_or(|n| n.contains(f));
            let tells = plan.schema().fields().iter().enumerate().filter(|(i, f)| key.contains(i) || told(f.name())).map(|(i, _)| i).collect();
            plan = telling(plan, key, tells)?;
        }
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
            ("SELECT DISTINCT id FROM (SELECT id, unnest(xs) AS x FROM tags ORDER BY id, x LIMIT 9) q ORDER BY id".to_string(), &["1", "2"]),
            ("SELECT c.name FROM c JOIN (SELECT id, unnest(xs) AS x FROM tags ORDER BY id, x LIMIT 9) q ON c.id = q.id ORDER BY 1".to_string(), &["x", "x", "x", "y", "y"]),
            (format!("SELECT c.name FROM c JOIN {TAGGED} q ON c.id = q.id ORDER BY 1"), &["x", "x", "x", "y", "y"]),
            (format!("SELECT id, sum(x) OVER (ORDER BY id) AS s FROM {TAGGED} q ORDER BY 1, 2"), &["1,5", "1,5", "1,5", "2,8", "2,8"]),
            ("SELECT count(*) AS n FROM (SELECT email, name FROM u GROUP BY email, name) q".to_string(), &["3"]),
        ] {
            assert_eq!(rows(&ctx, &sql).await, want, "{sql}");
            assert_ne!(rows(&theirs, &sql).await, want, "DataFusion answers this right now: {sql}");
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
