//! A subquery that reads the outer row, inside an aggregate, a window function or an ORDER BY: `sum(coalesce((SELECT
//! c.price FROM c WHERE c.id = p.id), 0))`, a GROUP BY key, an aggregate's FILTER, a window's PARTITION BY or ORDER BY,
//! `ORDER BY (SELECT …)`. Postgres and DuckDB take each. DataFusion joins such a subquery in a projection or a filter, and
//! an EXISTS or IN one in an aggregate too, but a scalar one in an aggregate is left for the physical planner, which
//! can't run it ("does not support logical expression ScalarSubquery"), and one in a window or a sort is refused ("can
//! only be used in Projection, Filter, Aggregate plan nodes") or left too.
//!
//! `Lifted` (an analyzer rule) works each one out in a projection of its own under the node, which keeps every column of
//! what the node reads and adds the subquery's value as a column, and reads that column where the subquery was. What the
//! node gives is named as before, so nothing over it changes: an aggregate's expressions keep their names, and over a
//! window or a sort a projection gives its columns, without the ones added. DataFusion then joins the subquery in the
//! projection as it joins any other, and `one_row::OneRow` (the rule after this one) makes one that isn't aggregated
//! give its one row.
//!
//! The same holds for an EXISTS, an IN or an `ANY`/`ALL` subquery in a window or a sort, read or not the outer row
//! (`ORDER BY p.id IN (SELECT id FROM c)` is refused, and `PARTITION BY EXISTS (…)` left for the physical planner).
//!
//! A scalar subquery that reads no outer row is DataFusion's, as before, wherever it is: it runs once. One in a join's ON,
//! and one that compares the outer row by other than `=` (`c.day < p.day`), are `correlated::Correlated`'s, which comes after.
//!
//! A sort's subquery may read a column its select list leaves out, `SELECT x FROM t ORDER BY (SELECT … t.k …)`: `reached`.
//!
//! A window aggregate's FILTER and arguments, where they work out arithmetic, are worked out under the window the same
//! way (12-07 audit H1): DataFusion's window evaluates them itself, `+`, `-` and `*` wrapping round past a whole number's
//! range, and keeps a FILTER where `checked` can't reach it. In the projection under it they refuse (22003), as a
//! query's own columns do: `sum(x) FILTER (WHERE x * 2 > 10) OVER ()`.
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNodeRecursion};
use datafusion::common::{Column, Result};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::logical_plan::{Aggregate, Projection, Sort, Window};
use datafusion::logical_expr::expr::WindowFunction;
use datafusion::logical_expr::{Case, Expr, LogicalPlan, Operator, SortExpr, WindowFunctionDefinition};
use datafusion::optimizer::analyzer::AnalyzerRule;
use crate::optimize::Looks;
use crate::pushed::{open, project, subquery};
use std::collections::BTreeSet;
use std::sync::Arc;

/// The analyzer rule. Runs before `OneRow` and type coercion, so what it moves is typed and made one row as before.
#[derive(Debug)]
pub struct Lifted;

impl Looks for Lifted {
    fn looks(&self, step: &LogicalPlan, _: &ConfigOptions) -> bool {
        lifts(step).unwrap_or(true)
    }
}

impl AnalyzerRule for Lifted {
    fn name(&self) -> &str { "pondra_lifted" }

    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<LogicalPlan> {
        // (most plans have no such subquery: they are handed back as they came, never rebuilt)
        let mut any = false;
        crate::optimize::steps_seen(&plan, &mut |p| {
            any = lifts(p)?;
            Ok(if any { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
        })?;
        if !any {
            return Ok(plan);
        }
        let mut n = 0;
        crate::optimize::plans_told(plan, &mut |plan| {
            if !lifts(&plan)? {
                return Ok(Transformed::no(plan));
            }
            let (scalar_only, window, mut lifted) = (matches!(plan, LogicalPlan::Aggregate(_)), matches!(plan, LogicalPlan::Window(_)), vec![]);
            let mut lift = |e: Expr| -> Result<Expr> {
                // (from the top down: a window aggregate's argument or FILTER goes under it whole, any subquery in it too)
                crate::optimize::expr_down(e, &mut |e| {
                    let column = |n: &mut usize| {
                        *n += 1;
                        format!("__pondra_lifted_{}", *n - 1)
                    };
                    let e = match e {
                        // (an argument is worked out for the rows the FILTER keeps only, as Postgres works it out: `sum(x * 2)
                        // FILTER (WHERE x < 10)` refuses no row it leaves out)
                        Expr::WindowFunction(mut f) if window && reckoned(&f) => {
                            let mut under = |e: Expr| match plain(&e) {
                                true => e,
                                false => {
                                    let name = column(&mut n);
                                    lifted.push(e.alias(&name));
                                    Expr::Column(Column::from_name(name))
                                }
                            };
                            if let Some(when) = f.params.filter.take().map(|w| *w) {
                                // (a volatile FILTER is drawn once, in its own column; its arguments aren't wrapped in it, so a row it drops may overflow: a smaller fault than a wrong answer)
                                let steady = !when.is_volatile();
                                let only = |a: Expr| match plain(&a) || !steady {
                                    true => a,
                                    false => Expr::Case(Case { expr: None, when_then_expr: vec![(Box::new(when.clone()), Box::new(a))], else_expr: None }),
                                };
                                f.params.args = std::mem::take(&mut f.params.args).into_iter().map(only).map(&mut under).collect();
                                f.params.filter = Some(Box::new(under(when)));
                            }
                            return Ok(Transformed::new(Expr::WindowFunction(f), true, TreeNodeRecursion::Jump));
                        }
                        e => e,
                    };
                    if !correlated(&e, scalar_only) {
                        return Ok(Transformed::no(e));
                    }
                    let name = column(&mut n);
                    lifted.push(e.alias(&name));
                    Ok(Transformed::yes(Expr::Column(Column::from_name(name))))
                })
                .data()
            };
            let names = NamePreserver::new_for_projection();
            let mut named = |exprs: Vec<Expr>| -> Result<Vec<Expr>> {
                exprs.into_iter().map(|e| {
                    let name = names.save(&e);
                    Ok(name.restore(lift(e)?))
                })
                .collect()
            };
            Ok(Transformed::yes(match plan {
                LogicalPlan::Aggregate(a) => {
                    let (group, aggr) = (named(a.group_expr)?, named(a.aggr_expr)?);
                    LogicalPlan::Aggregate(Aggregate::try_new(below(&a.input, lifted)?, group, aggr)?)
                }
                LogicalPlan::Window(w) => {
                    let window = named(w.window_expr)?;
                    over(&w.schema, LogicalPlan::Window(Window::try_new(window, below(&w.input, lifted)?)?))?
                }
                LogicalPlan::Sort(s) => {
                    let schema = s.input.schema().clone();
                    let mut fresh = || {
                        n += 1;
                        format!("__pondra_lifted_{}", n - 1)
                    };
                    over(&schema, LogicalPlan::Sort(keyed(s, &mut fresh)?))?
                }
                plan => plan, // (`lifts` says which)
            }))
        })
        .data()
    }
}

/// `s` with each subquery its keys read worked out as a column of what it sorts, by a name `fresh` gives, and the keys over those.
pub(crate) fn keyed(s: Sort, fresh: &mut dyn FnMut() -> String) -> Result<Sort> {
    let (input, mut lifted) = (reached(&s)?, vec![]);
    let keys = s.expr.into_iter().map(|o| {
        let key = crate::optimize::expr_down(o.expr, &mut |e| {
            if !correlated(&e, false) {
                return Ok(Transformed::no(e));
            }
            let name = fresh();
            lifted.push(e.alias(&name));
            Ok(Transformed::yes(Expr::Column(Column::from_name(name))))
        });
        Ok(SortExpr { expr: key.data()?, ..o })
    });
    let expr = keys.collect::<Result<Vec<_>>>()?;
    let input = if lifted.is_empty() { s.input } else { below(&input, lifted)? };
    Ok(Sort { expr, input, fetch: s.fetch })
}

/// What `s` sorts, with the columns its subqueries read that the select list leaves out, where that list's own rows have them:
/// `SELECT x FROM t ORDER BY (SELECT … t.k …)` (the planner reaches past a select list for a sort's own columns alone).
fn reached(s: &Sort) -> Result<Arc<LogicalPlan>> {
    let LogicalPlan::Projection(list) = s.input.as_ref() else { return Ok(s.input.clone()) };
    let mut wants = BTreeSet::new();
    for o in &s.expr {
        crate::optimize::expr_seen(&o.expr, &mut |e| {
            if let Some(q) = subquery(e) {
                wants.extend(open(q)?.into_iter().map(|(c, _)| c).filter(|c| !list.schema.has_column(c) && list.input.schema().has_column(c)));
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
    }
    Ok(match wants.is_empty() {
        true => s.input.clone(),
        false => Arc::new(project(list.input.as_ref().clone(), list.expr.iter().cloned().chain(wants.into_iter().map(Expr::Column)).collect())?),
    })
}

/// Does `plan` hold a subquery of the outer row where DataFusion can't join it: an aggregate (not one of GROUPING SETS,
/// CUBE or ROLLUP, whose keys are DataFusion's as before), a window or a sort.
fn lifts(plan: &LogicalPlan) -> Result<bool> {
    let (exprs, scalar_only) = match plan {
        LogicalPlan::Aggregate(a) if !a.group_expr.iter().any(|e| matches!(e, Expr::GroupingSet(_))) => (a.group_expr.iter().chain(&a.aggr_expr).collect::<Vec<_>>(), true),
        LogicalPlan::Window(w) if w.window_expr.iter().any(|e| crate::optimize::any_in(e, &mut |e| matches!(e, Expr::WindowFunction(f) if reckoned(f)))) => return Ok(true),
        LogicalPlan::Window(w) => (w.window_expr.iter().collect(), false),
        LogicalPlan::Sort(s) => (s.expr.iter().map(|o| &o.expr).collect(), false),
        _ => return Ok(false),
    };
    for e in exprs {
        if crate::optimize::any_in(e, &mut |e| correlated(e, scalar_only)) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Is `e` one `Lifted` works out under its node: a scalar subquery that reads the outer row, and, in a window or a sort
/// (`!scalar_only`), any EXISTS, IN or `ANY`/`ALL`, which DataFusion runs in a projection, a filter and an aggregate only.
fn correlated(e: &Expr, scalar_only: bool) -> bool {
    match e {
        Expr::ScalarSubquery(s) => !s.outer_ref_columns.is_empty(),
        Expr::Exists(_) | Expr::InSubquery(_) | Expr::SetComparison(_) => !scalar_only,
        _ => false,
    }
}

/// Is `f` a window aggregate with a FILTER whose FILTER or an argument works out arithmetic (`+`, `-`, `*`, `/`, `%`, a
/// minus sign, or a cast to a type that isn't text, which can fail on a value), which `checked` can't check in the window:
/// `Lifted` works them out under it.
fn reckoned(f: &WindowFunction) -> bool {
    let arithmetic = |e: &Expr| {
        crate::optimize::any_in(e, &mut |e| {
            matches!(e, Expr::Negative(_))
                || matches!(e, Expr::Cast(c) if !c.field.data_type().is_string())
                || matches!(e, Expr::BinaryExpr(b) if matches!(b.op, Operator::Plus | Operator::Minus | Operator::Multiply | Operator::Divide | Operator::Modulo))
        })
    };
    matches!(f.fun, WindowFunctionDefinition::AggregateUDF(_)) && f.params.filter.as_deref().is_some_and(|w| arithmetic(w) || f.params.args.iter().any(arithmetic))
}

/// An expression a window reads as it is: a column or a constant.
fn plain(e: &Expr) -> bool { matches!(e, Expr::Column(_) | Expr::Literal(..)) }

/// What the node reads, with each lifted subquery as a column after its own: a projection of every column of `input`.
fn below(input: &Arc<LogicalPlan>, lifted: Vec<Expr>) -> Result<Arc<LogicalPlan>> {
    let exprs = input.schema().columns().into_iter().map(Expr::Column).chain(lifted).collect();
    Ok(Arc::new(LogicalPlan::Projection(Projection::try_new(exprs, input.clone())?)))
}

/// `node` giving the columns of `schema`, the node's own before the lifted ones were added.
fn over(schema: &datafusion::common::DFSchemaRef, node: LogicalPlan) -> Result<LogicalPlan> {
    Ok(LogicalPlan::Projection(Projection::try_new(schema.columns().into_iter().map(Expr::Column).collect(), Arc::new(node))?))
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use std::sync::Arc;

    /// A session as a node's (`engine::session`), with `p` (1, 10), (2, 20), (3, 30) and `c` (1, 11), (3, 33): each `p`
    /// row's price, and a changed price for 1 and 3; and `twice`, where 1 changed twice.
    async fn session() -> SessionContext {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        for (name, sql) in [
            ("p", "SELECT * FROM (VALUES (1, 10), (2, 20), (3, 30)) AS x(id, price)"),
            ("c", "SELECT * FROM (VALUES (1, 11), (3, 33)) AS y(id, price)"),
            ("twice", "SELECT * FROM (VALUES (1, 11), (1, 12)) AS z(id, price)"),
        ] {
            ctx.sql(&format!("CREATE TABLE {name} AS {sql}")).await.unwrap().collect().await.unwrap(); // (a table scanned, as a node's are)
        }
        ctx
    }

    /// The rows of `sql`, each as its columns' text joined by commas, in its order; or the error's words.
    async fn rows(ctx: &SessionContext, sql: &str) -> Result<Vec<String>, String> {
        let batches = async { ctx.sql(sql).await?.collect().await }.await.map_err(|e| crate::codes::words(&e.into()))?;
        let mut out = vec![];
        for b in batches {
            for r in 0..b.num_rows() {
                out.push(b.columns().iter().map(|c| array_value_to_string(c, r).unwrap()).collect::<Vec<_>>().join(","));
            }
        }
        Ok(out)
    }

    fn want(rows: &[&str]) -> Result<Vec<String>, String> { Ok(rows.iter().map(|s| s.to_string()).collect()) }

    const CHANGED: &str = "(SELECT c.price FROM c WHERE c.id = p.id)";

    /// A subquery of the outer row in an aggregate's argument, its FILTER, a GROUP BY key and a window's ORDER BY answers
    /// as Postgres does, and each output column keeps its name.
    #[tokio::test]
    async fn a_subquery_of_the_outer_row_runs_in_an_aggregate_and_a_window() {
        let ctx = session().await;
        assert_eq!(rows(&ctx, &format!("SELECT sum(coalesce({CHANGED}, 0)) AS s FROM p")).await, want(&["44"]));
        assert_eq!(rows(&ctx, &format!("SELECT sum(coalesce({CHANGED}, p.price)) AS s, count({CHANGED}) AS n FROM p")).await, want(&["64,2"]));
        assert_eq!(rows(&ctx, &format!("SELECT p.id % 2 AS g, max({CHANGED}) AS m FROM p GROUP BY 1 ORDER BY 1")).await, want(&["0,", "1,33"]));
        assert_eq!(rows(&ctx, &format!("SELECT count(*) FILTER (WHERE {CHANGED} > 20) AS n FROM p")).await, want(&["1"]));
        assert_eq!(rows(&ctx, &format!("SELECT {CHANGED} AS k, count(*) AS n FROM p GROUP BY 1 ORDER BY 1 NULLS FIRST")).await, want(&[",1", "11,1", "33,1"]));
        assert_eq!(rows(&ctx, &format!("SELECT p.id, sum(p.price) OVER (ORDER BY {CHANGED} NULLS FIRST, p.id) AS w FROM p ORDER BY p.id")).await, want(&["1,30", "2,20", "3,60"]));
        assert_eq!(rows(&ctx, &format!("SELECT p.id, first_value(p.id) OVER (PARTITION BY {CHANGED} IS NULL ORDER BY p.id) AS f FROM p ORDER BY p.id")).await, want(&["1,1", "2,2", "3,1"]));
        // (an ORDER BY, and an EXISTS and an IN in a window, which DataFusion doesn't join there either)
        assert_eq!(rows(&ctx, &format!("SELECT p.id FROM p ORDER BY {CHANGED} NULLS FIRST, p.id")).await, want(&["2", "1", "3"]));
        assert_eq!(rows(&ctx, &format!("SELECT p.id FROM p ORDER BY {CHANGED} DESC NULLS LAST LIMIT 2")).await, want(&["3", "1"]));
        assert_eq!(rows(&ctx, "SELECT p.id, row_number() OVER (PARTITION BY EXISTS (SELECT 1 FROM c WHERE c.id = p.id) ORDER BY p.id) AS r FROM p ORDER BY 1").await, want(&["1,1", "2,1", "3,2"]));
        assert_eq!(rows(&ctx, "SELECT p.id, count(*) OVER (PARTITION BY p.id IN (SELECT c.id FROM c WHERE c.price > p.price)) AS n FROM p ORDER BY 1").await, want(&["1,2", "2,1", "3,2"]));
        // (and ones that read no outer row: an EXISTS in a window, an IN and an ANY in an ORDER BY)
        assert_eq!(rows(&ctx, "SELECT p.id, row_number() OVER (PARTITION BY EXISTS (SELECT 1 FROM c WHERE c.price > 30) ORDER BY p.id DESC) AS r FROM p ORDER BY 1").await, want(&["1,3", "2,2", "3,1"]));
        assert_eq!(rows(&ctx, "SELECT p.id FROM p ORDER BY p.id IN (SELECT id FROM c), p.id").await, want(&["2", "1", "3"]));
        assert_eq!(rows(&ctx, "SELECT p.id FROM p ORDER BY p.price > ANY (SELECT price FROM c) DESC, p.id").await, want(&["2", "3", "1"]));
        // (DISTINCT, and the subquery's value under HAVING)
        assert_eq!(rows(&ctx, &format!("SELECT count(DISTINCT coalesce({CHANGED}, 0) > 0) AS n FROM p")).await, want(&["2"]));
        assert_eq!(rows(&ctx, &format!("SELECT p.id % 2 AS g FROM p GROUP BY 1 HAVING sum(coalesce({CHANGED}, 0)) > 40 ORDER BY 1")).await, want(&["1"]));
        // (the names a client reads, with no alias: the ones DataFusion's planner gave the query, before the rule moved
        // anything, and none of the columns added)
        for sql in [format!("SELECT p.id, sum(p.price) OVER (ORDER BY {CHANGED}) FROM p"), format!("SELECT sum(coalesce({CHANGED}, 0)), p.id % 2 FROM p GROUP BY 2")] {
            let df = ctx.sql(&sql).await.unwrap();
            let planned = df.schema().fields().iter().map(|f| f.name().clone()).collect::<Vec<_>>();
            let ran = df.collect().await.unwrap().first().map(|b| b.schema().fields().iter().map(|f| f.name().clone()).collect::<Vec<_>>()).unwrap_or_default();
            assert!(planned == ran && ran.len() == 2 && ran.iter().all(|n| !n.contains("__pondra")), "{sql}: planned {planned:?}, ran as {ran:?}");
        }
    }

    /// A subquery that gives more than one row for a row still raises 21000, and one that reads no outer row, or is in a
    /// projection, is DataFusion's as before.
    #[tokio::test]
    async fn the_rest_is_as_before() {
        let ctx = session().await;
        let e = rows(&ctx, "SELECT sum((SELECT t.price FROM twice t WHERE t.id = p.id)) AS s FROM p").await.unwrap_err();
        assert!(e.starts_with("more than one row returned by a subquery used as an expression"), "{e}");
        assert_eq!(rows(&ctx, "SELECT sum((SELECT max(c.price) FROM c)) AS s FROM p").await, want(&["99"]));
        assert_eq!(rows(&ctx, "SELECT sum(p.price) AS s FROM p HAVING sum(p.price) > (SELECT max(price) FROM c)").await, want(&["60"]));
        assert_eq!(rows(&ctx, &format!("SELECT p.id, {CHANGED} AS v FROM p ORDER BY 1")).await, want(&["1,11", "2,", "3,33"]));
    }

    /// A window aggregate's FILTER and arguments are checked as a projection's are (12-07 audit H1): past BIGINT's range
    /// they refuse (22003) where the window wrapped round, an argument for the rows the FILTER keeps only, as Postgres
    /// (checked 12-07); answers in range and the columns' names are as before.
    #[tokio::test]
    async fn a_window_aggregates_filter_and_arguments_are_checked() {
        let ctx = session().await;
        let big = "(VALUES (CAST(9223372036854775807 AS BIGINT)), (CAST(3 AS BIGINT))) v(x)";
        for sql in [format!("SELECT sum(x) FILTER (WHERE x * 2 > 10) OVER () AS s FROM {big}"), "SELECT count(*) FILTER (WHERE -x < 0) OVER () AS n FROM (VALUES (CAST(-9223372036854775808 AS BIGINT))) v(x)".to_string()] {
            let e = async { ctx.sql(&sql).await?.collect().await }.await.expect_err(&sql);
            assert_eq!(crate::codes::of(&anyhow::Error::from(e)), "22003", "{sql}");
        }
        assert_eq!(rows(&ctx, &format!("SELECT sum(x * 2) FILTER (WHERE x < 10) OVER () AS s FROM {big}")).await, want(&["6", "6"]));
        let three = "(VALUES (1), (2), (3)) v(x)";
        assert_eq!(rows(&ctx, &format!("SELECT x, sum(x + 1) FILTER (WHERE x > 1) OVER (ORDER BY x) AS s FROM {three} ORDER BY x")).await, want(&["1,", "2,3", "3,7"]));
        assert_eq!(rows(&ctx, &format!("SELECT x, sum(x) FILTER (WHERE x - 1 > 0) OVER (ORDER BY x ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS s FROM {three} ORDER BY x")).await, want(&["1,", "2,2", "3,5"]));
        let sql = format!("SELECT x, sum(x + 1) FILTER (WHERE x > 1) OVER (ORDER BY x) FROM {three}");
        let df = ctx.sql(&sql).await.unwrap();
        let planned = df.schema().fields().iter().map(|f| f.name().clone()).collect::<Vec<_>>();
        let ran = df.collect().await.unwrap().first().map(|b| b.schema().fields().iter().map(|f| f.name().clone()).collect::<Vec<_>>()).unwrap_or_default();
        assert!(planned == ran && ran.len() == 2 && ran.iter().all(|n| !n.contains("__pondra")), "{sql}: planned {planned:?}, ran as {ran:?}");
    }

    /// A volatile FILTER is drawn once, in its own column below the window (audit L9): its arguments aren't wrapped in a CASE
    /// over it, where a steady FILTER's are (`CASE WHEN x < 10 THEN x * 2 END`), as the plan's text shows.
    #[tokio::test]
    async fn a_volatile_filter_is_drawn_once() {
        let ctx = session().await;
        let volatile = rows(&ctx, "EXPLAIN SELECT sum(x * 2) FILTER (WHERE random() < 2) OVER () FROM (VALUES (1), (2)) v(x)").await.unwrap().join("\n");
        assert!(!volatile.contains("CASE WHEN"), "{volatile}");
        let steady = rows(&ctx, "EXPLAIN SELECT sum(x * 2) FILTER (WHERE x < 10) OVER () FROM (VALUES (1), (2)) v(x)").await.unwrap().join("\n");
        assert!(steady.contains("CASE WHEN"), "{steady}");
    }
}
