//! A subquery's ORDER BY holds for what reads its rows in turn: `SELECT array_agg(x) FROM (SELECT x FROM t ORDER BY x) q`,
//! `SELECT * FROM (… ORDER BY x) q`, `row_number() OVER ()` over one. Postgres and DuckDB run a query's steps over the rows as
//! they come, so its order is theirs. DataFusion's planner drops it, since SQL promises none
//! (`sql_parser.enable_subquery_sort_elimination`, off here: `optimize::config`), and its rows came as the files' parts were
//! read: `string_agg(x, ',')` gave `7,5,4,2,3` over a subquery ordered by x, another list each run.
//!
//! `kept` reads a statement's plan as it was made (`engine::planned_in`). A sort whose rows' order nothing reads is dropped, as
//! DataFusion drops it: under a join, a GROUP BY's sums, a DISTINCT, another sort. One under a LIMIT, or whose rows are the
//! statement's own answer through steps that keep them in turn (a filter, a projection, `*` of a view), stays, and so does one
//! whose rows take a sequence's numbers, in its order. And an
//! aggregate, a window function or a DISTINCT ON that takes rows in turn, and says no order of its own, is given the
//! subquery's (`carried`): each key is a column its rows have, one the subquery doesn't select under a name of its own
//! (`HIDDEN`). So the order holds however the rows are split among threads and nodes.
use crate::optimize::{any_step, expr_down, expr_up, exprs_mapped, inputs_mapped};
use datafusion::common::tree_node::{Transformed, TransformedResult};
use datafusion::common::{Column, Result};
use datafusion::logical_expr::expr::{AggregateFunction, WindowFunction};
use datafusion::logical_expr::logical_plan::{Distinct, DistinctOn, Filter, Limit, Projection, Sort, SubqueryAlias, Window};
use datafusion::logical_expr::{Aggregate, Expr, LogicalPlan, SortExpr, Subquery, WindowFrameUnits, WindowFunctionDefinition};
use std::sync::Arc;

/// The aggregates that take their rows in turn, by DataFusion's name for each (`list` and `json_agg` are `array_agg`'s, `first`
/// is `first_value`'s). `any_value` is any of them.
const IN_TURN: &[&str] = &["array_agg", "string_agg", "first_value", "last_value", "nth_value", "collect_list", "json_group_array", "json_group_object"];

/// The window functions that do.
const WINDOWS_IN_TURN: &[&str] = &["row_number", "ntile", "lag", "lead", "first_value", "last_value", "nth_value"];

/// What a key the subquery doesn't select is called, numbered.
const HIDDEN: &str = "__pondra_order";

/// `plan`, a statement's or a view's, with each of its subqueries' orders kept where it is read, and dropped where it isn't.
pub(crate) fn kept(plan: LogicalPlan) -> Result<LogicalPlan> {
    let mut sorts = 0;
    any_step(&plan, &mut |p| {
        sorts += usize::from(matches!(p, LogicalPlan::Sort(_)));
        false
    });
    if sorts == usize::from(sorted(&plan)) {
        return Ok(plan); // (most statements: no ORDER BY but their own)
    }
    Keeps { hidden: 0 }.read(plan, true)
}

/// Whether a statement ends in its own ORDER BY.
fn sorted(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Sort(_) => true,
        LogicalPlan::Limit(Limit { input, .. }) | LogicalPlan::Projection(Projection { input, .. }) => sorted(input),
        _ => false,
    }
}

/// The walk down a plan, and how many hidden keys it has named.
struct Keeps {
    hidden: usize,
}

impl Keeps {
    /// `plan` as the module says; `turn`: whether what reads its rows reads them in turn.
    fn read(&mut self, plan: LogicalPlan, turn: bool) -> Result<LogicalPlan> {
        use LogicalPlan as P;
        let plan = exprs_mapped(plan, &mut |e| expr_up(e, &mut |e| self.within(e))).data()?;
        let below = match &plan {
            P::Sort(s) if !turn && !numbers(&s.input) => {
                let P::Sort(Sort { input, .. }) = plan else { unreachable!() };
                return self.read(Arc::unwrap_or_clone(input), false);
            }
            P::Aggregate(a) if a.aggr_expr.iter().any(aggregates_in_turn) => return self.aggregate(plan),
            P::Window(w) if w.window_expr.iter().any(windows_in_turn) => return self.window(plan, turn),
            P::Distinct(Distinct::On(_)) => return self.distinct_on(plan),
            P::Limit(_) => true, // (the first rows of an order are its own)
            P::Projection(_) | P::Filter(_) | P::SubqueryAlias(_) | P::Unnest(_) => turn,
            P::Window(w) => turn && !w.window_expr.iter().any(sorts), // (a window's own order is what its rows come out in)
            P::Explain(_) | P::Analyze(_) | P::Statement(_) | P::Dml(_) | P::Ddl(_) | P::Copy(_) | P::Extension(_) | P::RecursiveQuery(_) => true,
            _ => false, // (a join, a union, a GROUP BY, a DISTINCT, a sort)
        };
        inputs_mapped(plan, &mut |p| self.read(p, below).map(Transformed::yes)).data()
    }

    /// An expression's own subquery, whose rows `IN` and `EXISTS` read in no order.
    fn within(&mut self, e: Expr) -> Result<Transformed<Expr>> {
        let mut read = |s: Subquery, turn| -> Result<Subquery> {
            Ok(Subquery { subquery: Arc::new(self.read(Arc::unwrap_or_clone(s.subquery), turn)?), ..s })
        };
        Ok(Transformed::yes(match e {
            Expr::ScalarSubquery(s) => Expr::ScalarSubquery(read(s, true)?),
            Expr::Exists(mut x) => {
                x.subquery = read(x.subquery, false)?;
                Expr::Exists(x)
            }
            Expr::InSubquery(mut x) => {
                x.subquery = read(x.subquery, false)?;
                Expr::InSubquery(x)
            }
            Expr::SetComparison(mut x) => {
                x.subquery = read(x.subquery, false)?;
                Expr::SetComparison(x)
            }
            e => return Ok(Transformed::no(e)),
        }))
    }

    /// An aggregation some of whose aggregates take rows in turn, each given its input's order.
    fn aggregate(&mut self, plan: LogicalPlan) -> Result<LogicalPlan> {
        let LogicalPlan::Aggregate(Aggregate { input, group_expr, aggr_expr, .. }) = plan else { return Ok(plan) };
        let input = Arc::unwrap_or_clone(input);
        let Some((rows, keys)) = self.ordered(&input, false)? else {
            return Ok(LogicalPlan::Aggregate(Aggregate::try_new(Arc::new(self.read(input, false)?), group_expr, aggr_expr)?));
        };
        let aggr_expr = aggr_expr.into_iter().map(|e| named(e, &mut |e| match e {
            Expr::AggregateFunction(mut f) if takes_turns(&f) => {
                f.params.order_by.clone_from(&keys);
                Transformed::yes(Expr::AggregateFunction(f))
            }
            e => Transformed::no(e),
        })).collect::<Result<Vec<_>>>()?;
        Ok(LogicalPlan::Aggregate(Aggregate::try_new(Arc::new(rows), group_expr, aggr_expr)?))
    }

    /// A window step some of whose functions take rows in turn: those in a step of their own, over their input's order.
    fn window(&mut self, plan: LogicalPlan, turn: bool) -> Result<LogicalPlan> {
        let LogicalPlan::Window(Window { input, window_expr, schema }) = plan else { return Ok(plan) };
        let input = Arc::unwrap_or_clone(input);
        let turn = turn && !window_expr.iter().any(sorts);
        let Some((mut rows, keys)) = self.ordered(&input, turn)? else {
            return Ok(LogicalPlan::Window(Window::try_new(window_expr, Arc::new(self.read(input, turn)?))?));
        };
        // (DataFusion runs the functions of one step over one order)
        let (told, rest): (Vec<_>, Vec<_>) = window_expr.into_iter().partition(windows_in_turn);
        if !rest.is_empty() {
            rows = LogicalPlan::Window(Window::try_new(rest, Arc::new(rows))?);
        }
        let told = told.into_iter().map(|e| named(e, &mut |e| match e {
            Expr::WindowFunction(mut f) => {
                f.params.order_by.clone_from(&keys);
                Transformed::yes(Expr::WindowFunction(f))
            }
            e => Transformed::no(e),
        })).collect::<Result<Vec<_>>>()?;
        let made = LogicalPlan::Window(Window::try_new(told, Arc::new(rows))?);
        let columns = schema.columns().into_iter().map(Expr::Column).collect();
        Ok(LogicalPlan::Projection(Projection::try_new(columns, Arc::new(made))?))
    }

    /// A `DISTINCT ON`: each group's first row in its own ORDER BY, and among those alike in its input's order.
    fn distinct_on(&mut self, plan: LogicalPlan) -> Result<LogicalPlan> {
        let LogicalPlan::Distinct(Distinct::On(d)) = plan else { return Ok(plan) };
        let input = Arc::unwrap_or_clone(d.input);
        let (rows, order) = match self.ordered(&input, false)? {
            Some((rows, keys)) => {
                // (the ORDER BY of one starts with its ON's expressions)
                let on = d.on_expr.iter().map(|e| keys.iter().find(|k| k.expr == *e).cloned().unwrap_or_else(|| e.clone().sort(true, false)));
                let mut order = d.sort_expr.unwrap_or_else(|| on.collect());
                for k in &keys {
                    if !order.iter().any(|o| o.expr == k.expr) {
                        order.push(k.clone());
                    }
                }
                (rows, Some(order))
            }
            None => (self.read(input, false)?, d.sort_expr),
        };
        Ok(LogicalPlan::Distinct(Distinct::On(DistinctOn::try_new(d.on_expr, d.select_expr, order, Arc::new(rows))?)))
    }

    /// `plan` read, and the keys its own ORDER BY gives its rows, each over the columns of what comes back; None where no sort
    /// orders them. `stays`: the sort stays in the plan, for another who reads the rows in turn.
    fn ordered(&mut self, plan: &LogicalPlan, stays: bool) -> Result<Option<(LogicalPlan, Vec<SortExpr>)>> {
        if !in_order(plan) {
            return Ok(None);
        }
        let read = self.read(plan.clone(), true)?;
        self.carried(read, stays)
    }

    /// `ordered`, of a plan already read.
    fn carried(&mut self, plan: LogicalPlan, stays: bool) -> Result<Option<(LogicalPlan, Vec<SortExpr>)>> {
        use LogicalPlan as P;
        Ok(match plan {
            P::Sort(s) if stays || s.fetch.is_some() || numbers(&s.input) => {
                let keys = s.expr.clone();
                Some((P::Sort(s), keys))
            }
            P::Sort(s) => Some((Arc::unwrap_or_clone(s.input), s.expr)),
            P::Limit(l) => self.carried(Arc::unwrap_or_clone(l.input), true)?.map(|(rows, keys)| (P::Limit(Limit { input: Arc::new(rows), ..l }), keys)),
            P::Filter(f) => match self.carried(Arc::unwrap_or_clone(f.input), stays)? {
                Some((rows, keys)) => Some((P::Filter(Filter::try_new(f.predicate, Arc::new(rows))?), keys)),
                None => None,
            },
            P::Window(w) => match self.carried(Arc::unwrap_or_clone(w.input), stays)? {
                Some((rows, keys)) => Some((P::Window(Window::try_new(w.window_expr, Arc::new(rows))?), keys)),
                None => None,
            },
            P::Projection(p) => match self.carried(Arc::unwrap_or_clone(p.input), stays)? {
                Some((rows, keys)) => Some(self.beside(p.expr, rows, keys)?),
                None => None,
            },
            P::SubqueryAlias(a) => match self.carried(Arc::unwrap_or_clone(a.input), stays)? {
                Some((mut rows, mut keys)) => {
                    if !keys.iter().all(|k| matches!(k.expr, Expr::Column(_))) {
                        let all = rows.schema().columns().into_iter().map(Expr::Column).collect();
                        (rows, keys) = self.beside(all, rows, keys)?;
                    }
                    let places = keys.iter().map(|k| match &k.expr {
                        Expr::Column(c) => rows.schema().index_of_column(c),
                        e => datafusion::common::internal_err!("an order's key {e} is no column"),
                    }).collect::<Result<Vec<_>>>()?;
                    let rows = P::SubqueryAlias(SubqueryAlias::try_new(Arc::new(rows), a.alias)?);
                    let keys = keys.into_iter().zip(places).map(|(k, at)| k.with_expr(Expr::Column(Column::from(rows.schema().qualified_field(at))))).collect();
                    Some((rows, keys))
                }
                None => None,
            },
            _ => None,
        })
    }

    /// The projection of `rows` to `exprs` and to each of `keys` it has not, and the keys as its columns.
    fn beside(&mut self, mut exprs: Vec<Expr>, rows: LogicalPlan, keys: Vec<SortExpr>) -> Result<(LogicalPlan, Vec<SortExpr>)> {
        let mut places = vec![];
        for k in &keys {
            let at = exprs.iter().position(|e| unnamed(e) == &k.expr).unwrap_or_else(|| {
                exprs.push(k.expr.clone().alias(format!("{HIDDEN}_{}", self.hidden)));
                self.hidden += 1;
                exprs.len() - 1
            });
            places.push(at);
        }
        let made = LogicalPlan::Projection(Projection::try_new(exprs, Arc::new(rows))?);
        let keys = keys.into_iter().zip(places).map(|(k, at)| k.with_expr(Expr::Column(Column::from(made.schema().qualified_field(at))))).collect();
        Ok((made, keys))
    }
}

/// Whether a sort's rows are numbered in its order, so it stays whoever reads them (`numbers_in_turn`).
fn numbers(_rows: &LogicalPlan) -> bool {
    #[cfg(feature = "lake")]
    return crate::numbers_in_turn::numbered_after(_rows);
    #[cfg(not(feature = "lake"))]
    false
}

/// Whether a sort orders a plan's rows, through steps that keep them in turn and that `carried` reads.
fn in_order(plan: &LogicalPlan) -> bool {
    use LogicalPlan as P;
    match plan {
        P::Sort(_) => true,
        P::Limit(Limit { input, .. }) | P::Filter(Filter { input, .. }) | P::Projection(Projection { input, .. }) | P::SubqueryAlias(SubqueryAlias { input, .. }) => in_order(input),
        P::Window(w) => !w.window_expr.iter().any(sorts) && in_order(&w.input),
        _ => false,
    }
}

pub(crate) fn unnamed(e: &Expr) -> &Expr {
    match e {
        Expr::Alias(a) => unnamed(&a.expr),
        e => e,
    }
}

/// `e` with `f` told of its function, under the name it had, which the step above reads its column by.
fn named(e: Expr, f: &mut dyn FnMut(Expr) -> Transformed<Expr>) -> Result<Expr> {
    let name = e.schema_name().to_string();
    let e = expr_down(e, &mut |e| Ok(f(e)))?;
    Ok(if e.transformed && !matches!(e.data, Expr::Alias(_)) { e.data.alias(name) } else { e.data })
}

/// Whether an aggregate takes its rows in turn and says no order of its own. (A DISTINCT one's order is its values'.)
fn takes_turns(f: &AggregateFunction) -> bool {
    f.params.order_by.is_empty() && !f.params.distinct && IN_TURN.contains(&f.func.name())
}

fn aggregates_in_turn(e: &Expr) -> bool { crate::optimize::any_in(e, &mut |e| matches!(e, Expr::AggregateFunction(f) if takes_turns(f))) }

/// Whether a window function takes its rows in turn and says no order of its own: a ranking has none to tell (each row is the
/// first), and a RANGE is of rows that all stand alike.
fn windows_in_turn(e: &Expr) -> bool {
    let Expr::WindowFunction(f) = unnamed(e) else { return false };
    let WindowFunction { fun, params } = f.as_ref();
    let frame = &params.window_frame;
    let whole = frame.start_bound.is_unbounded() && frame.end_bound.is_unbounded();
    let by_rows = whole || frame.units == WindowFrameUnits::Rows;
    params.order_by.is_empty() && match fun {
        WindowFunctionDefinition::WindowUDF(u) => WINDOWS_IN_TURN.contains(&u.name()) && (by_rows || !u.name().ends_with("_value")),
        WindowFunctionDefinition::AggregateUDF(u) => by_rows && (!whole || IN_TURN.contains(&u.name())),
    }
}

/// Whether a window function sorts its rows.
fn sorts(e: &Expr) -> bool { matches!(unnamed(e), Expr::WindowFunction(f) if !(f.params.order_by.is_empty() && f.params.partition_by.is_empty())) }

#[cfg(test)]
mod tests {
    use datafusion::logical_expr::LogicalPlan;
    use datafusion::prelude::SessionContext;
    use std::sync::Arc;

    async fn tables() -> SessionContext {
        let ctx = crate::engine::session(Default::default(), Arc::new(Default::default()));
        ctx.sql("CREATE TABLE t (a BIGINT, b BIGINT, g TEXT) AS VALUES (3, 1, 'x'), (1, 2, 'y'), (2, 3, 'x')").await.unwrap().collect().await.unwrap();
        ctx
    }

    async fn planned(ctx: &SessionContext, sql: &str) -> LogicalPlan { crate::engine::planned(ctx, sql).await.unwrap() }

    fn sorts(plan: &LogicalPlan) -> usize { plan.display_indent().to_string().matches("Sort:").count() }

    /// What reads rows in turn is given its input's order, by the column's name where the subquery selects it, by a hidden
    /// one where it doesn't, and the sort itself goes.
    #[tokio::test]
    async fn what_reads_rows_in_turn_is_given_their_order() {
        let ctx = tables().await;
        for (sql, said) in [
            ("SELECT array_agg(a) AS l FROM (SELECT a FROM t ORDER BY a DESC) q", "ORDER BY [q.a DESC NULLS FIRST]"),
            ("SELECT array_agg(a) AS l FROM (SELECT a FROM t ORDER BY b) q", "ORDER BY [q.__pondra_order_0 ASC NULLS LAST]"),
            ("SELECT g, string_agg(a::text, ',') AS l FROM (SELECT * FROM t ORDER BY a) q WHERE b > 1 GROUP BY g", "ORDER BY [q.a ASC NULLS LAST]"),
            ("SELECT row_number() OVER () AS n FROM (SELECT a FROM t ORDER BY a) q", "row_number() ORDER BY [q.a ASC NULLS LAST]"),
        ] {
            let plan = planned(&ctx, sql).await;
            assert!(plan.display_indent().to_string().contains(said), "{sql}\n{plan}");
            // (a window's rows come out in turn themselves, so its input's sort stays for them)
            assert_eq!(sorts(&plan), usize::from(sql.contains("OVER")), "{sql}\n{plan}");
        }
    }

    /// A statement's columns are named as they were, whatever its aggregates and windows are given.
    #[tokio::test]
    async fn a_column_keeps_its_name() {
        let ctx = tables().await;
        for sql in ["SELECT array_agg(a), count(*), lag(count(*)) OVER () FROM (SELECT a FROM t ORDER BY b) q", "SELECT *, row_number() OVER (), sum(a) OVER () FROM (SELECT * FROM t ORDER BY b) q"] {
            let plan = planned(&ctx, sql).await;
            let named = ctx.state().create_logical_plan(sql).await.unwrap();
            assert_eq!(plan.schema().field_names(), named.schema().field_names(), "{sql}");
        }
    }

    /// An order nothing reads is dropped, as DataFusion drops it, and the statement's own answer and a LIMIT's rows keep theirs.
    #[tokio::test]
    async fn an_order_nothing_reads_is_dropped() {
        let ctx = tables().await;
        for (sql, left) in [
            ("SELECT count(*), sum(a) FROM (SELECT a FROM t ORDER BY a) q", 0),
            ("SELECT x.a FROM (SELECT a FROM t ORDER BY a) x JOIN (SELECT a FROM t ORDER BY a) y ON x.a = y.a", 0),
            ("SELECT DISTINCT a FROM (SELECT a FROM t ORDER BY a) q", 0),
            ("SELECT a FROM t WHERE a IN (SELECT a FROM t ORDER BY b)", 0),
            ("SELECT a FROM (SELECT a FROM t ORDER BY a) q ORDER BY a DESC", 1),
            ("SELECT a + 1 FROM (SELECT a FROM t ORDER BY a) q WHERE a > 1", 1),
            ("SELECT sum(a) FROM (SELECT a FROM t ORDER BY a LIMIT 2) q", 1),
        ] {
            let plan = planned(&ctx, sql).await;
            assert_eq!(sorts(&plan), left, "{sql}\n{plan}");
        }
    }
}
