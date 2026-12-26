//! Whether some columns of a plan hold the same values each time it is read. `correlated` may read the outer rows more
//! than once, and what one reading gives must be there in the next. Most plans' are, however their rows come; a LIMIT
//! keeps any of the rows that tie at its end, a `row_number()` numbers tied rows either way, a sum of floats ends in
//! another digit with its rows in another order. Such a step is steady still for the columns a tie can't change:
//! `SELECT * FROM t ORDER BY d LIMIT 10` gives the same `d`s each time, whichever rows they are of, and all of its columns
//! where `d` tells the rows apart (`settled`).

use std::collections::BTreeSet;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Column, DFSchema, DataFusionError, Dependency, JoinType, Result};
use datafusion::logical_expr::expr::AggregateFunction;
use datafusion::logical_expr::logical_plan::{Aggregate, Distinct, FetchType, SkipType, Window};
use datafusion::logical_expr::{Expr, LogicalPlan, SortExpr, WindowFrameUnits, WindowFunctionDefinition};

use crate::optimize::{any_expr, expr_seen};
use crate::outer_rows::exactly;
use crate::pushed::{open, subquery};
use crate::sql_order::UNORDERED;

pub(crate) type Columns = BTreeSet<Column>;

/// The window functions that give tied rows one value.
const RANKS: &[&str] = &["rank", "dense_rank", "percent_rank", "cume_dist"];

/// Whether `cols`, columns of `plan`, hold the same values, row for row, each time it is read; with none, whether it has as many rows.
pub(crate) fn steady(plan: &LogicalPlan, cols: &Columns) -> Result<bool> {
    // Whether an input's are, those of `cols` and those the expressions read; false where one of them isn't steady itself.
    macro_rules! from {
        ($input:expr, $cols:expr, $exprs:expr) => {
            match reads($exprs)? {
                Some(read) => steady($input, &$cols.union(&read).cloned().collect())?,
                None => false,
            }
        };
    }
    Ok(match plan {
        LogicalPlan::TableScan(_) | LogicalPlan::EmptyRelation(_) => true,
        LogicalPlan::Values(v) => reads(v.values.iter().flatten())?.is_some(),
        LogicalPlan::SubqueryAlias(a) => steady(&a.input, &placed(cols, &a.schema, a.input.schema()))?,
        LogicalPlan::Subquery(s) => steady(&s.subquery, cols)?,
        LogicalPlan::Projection(p) => from!(&p.input, Columns::new(), given(cols, &p.schema, &p.expr)),
        LogicalPlan::Filter(f) => from!(&f.input, cols, [&f.predicate]),
        LogicalPlan::Sort(s) => s.fetch.is_none() && from!(&s.input, cols, s.expr.iter().map(|o| &o.expr)),
        LogicalPlan::Limit(l) => {
            let all = matches!((l.get_skip_type()?, l.get_fetch_type()?), (SkipType::Literal(0), FetchType::Literal(None)));
            (all || settled(&l.input, cols)?) && steady(&l.input, cols)?
        }
        LogicalPlan::Distinct(Distinct::All(input)) => steady(input, &all(input.schema()))?,
        LogicalPlan::Distinct(Distinct::On(d)) => {
            let (Some(on), Some(read)) = (reads(&d.on_expr)?, reads(given(cols, &d.schema, &d.select_expr))?) else { return Ok(false) };
            let by = on.union(&keys(d.sort_expr.iter().flatten())).cloned().collect();
            pins(&d.input, &by, &read) && from!(&d.input, on.union(&read).cloned().collect::<Columns>(), d.sort_expr.iter().flatten().map(|o| &o.expr))
        }
        LogicalPlan::Aggregate(a) => {
            let mine = last(cols, &a.schema, &a.aggr_expr);
            for e in &mine {
                if !gathers(e, a)? {
                    return Ok(false);
                }
            }
            from!(&a.input, Columns::new(), a.group_expr.iter().chain(mine))
        }
        LogicalPlan::Window(w) => {
            let mine = last(cols, &w.schema, &w.window_expr);
            let passed = cols.iter().filter(|c| w.input.schema().has_column(c)).cloned().collect();
            for e in &mine {
                if !counts(e, w, mine.len() == 1, &passed)? {
                    return Ok(false);
                }
            }
            from!(&w.input, passed, mine)
        }
        LogicalPlan::Union(u) => {
            for i in &u.inputs {
                if !steady(i, &placed(cols, &u.schema, i.schema()))? {
                    return Ok(false);
                }
            }
            true
        }
        LogicalPlan::Join(j) => {
            let Some(mut read) = reads(j.on.iter().flat_map(|(l, r)| [l, r]).chain(&j.filter))? else { return Ok(false) };
            read.extend(cols.iter().cloned());
            read.extend(open(&j.right)?.into_iter().map(|(c, _)| c)); // (a LATERAL's)
            let of = |side: &LogicalPlan| steady(side, &read.iter().filter(|c| side.schema().has_column(c)).cloned().collect());
            of(&j.left)? && of(&j.right)?
        }
        LogicalPlan::Unnest(u) => steady(&u.input, &all(u.input.schema()))?,
        // (a `Once` holds its rows: the same at each read, as `named_once` makes it for a WITH query named more than once)
        LogicalPlan::Extension(_) if crate::named_once::is_once(plan) => true,
        _ => false,
    })
}

/// Whether `step`, by itself (not its inputs), gives other rows, or other values for its rows, each time it is read: a
/// volatile expression (`volatile`), a LIMIT whose order doesn't settle which of its tied rows it keeps, a DISTINCT ON whose
/// ORDER BY doesn't pin the row each key keeps. A window function over ties (`row_number()`) is left out, though a second read may
/// number its ties another way: holding every WITH query with one would cost each its filters.
pub(crate) fn redrawn(step: &LogicalPlan) -> Result<bool> {
    if volatile(step) {
        return Ok(true);
    }
    Ok(match step {
        LogicalPlan::Limit(l) => {
            let unbounded = matches!((l.get_skip_type()?, l.get_fetch_type()?), (SkipType::Literal(0), FetchType::Literal(None)));
            !unbounded && !settled(&l.input, &all(l.input.schema()))?
        }
        LogicalPlan::Distinct(Distinct::On(d)) => {
            let (Some(on), Some(read)) = (reads(&d.on_expr)?, reads(&d.select_expr)?) else { return Ok(true) };
            let by: Columns = on.union(&keys(d.sort_expr.iter().flatten())).cloned().collect();
            !pins(&d.input, &by, &read)
        }
        _ => false,
    })
}

/// Whether one of `step`'s own expressions calls a volatile function (`random()`, `uuidv7()`), anywhere in it.
pub(crate) fn volatile(step: &LogicalPlan) -> bool {
    any_expr(step, &mut |e| e.is_volatile_node())
}

pub(crate) fn all(schema: &DFSchema) -> Columns { schema.columns().into_iter().collect() }

/// `cols` of one schema by their places in another.
fn placed(cols: &Columns, from: &DFSchema, to: &DFSchema) -> Columns {
    from.columns().into_iter().zip(to.columns()).filter(|(c, _)| cols.contains(c)).map(|(_, c)| c).collect()
}

/// Those of `exprs`, one for each column of `schema`, that give `cols`.
fn given<'e>(cols: &Columns, schema: &DFSchema, exprs: impl IntoIterator<Item = &'e Expr>) -> Vec<&'e Expr> {
    schema.columns().into_iter().zip(exprs).filter(|(c, _)| cols.contains(c)).map(|(_, e)| e).collect()
}

/// `given`, of the expressions a step's last columns are.
fn last<'e>(cols: &Columns, schema: &DFSchema, exprs: &'e [Expr]) -> Vec<&'e Expr> {
    let named = schema.columns();
    named[named.len() - exprs.len()..].iter().zip(exprs).filter(|(c, _)| cols.contains(c)).map(|(_, e)| e).collect()
}

/// The columns `exprs` read, a subquery's of the row it is asked for among them; None where one gives a row another value
/// each time.
fn reads<'e>(exprs: impl IntoIterator<Item = &'e Expr>) -> Result<Option<Columns>> {
    let (mut out, mut same) = (Columns::new(), true);
    for e in exprs {
        same &= !e.is_volatile();
        expr_seen(e, &mut |e| {
            if let Expr::Column(c) = e {
                out.insert(c.clone());
            } else if let Some(s) = subquery(e) {
                // (an EXISTS asks whether there is a row, not which)
                same &= steady(s, &if matches!(e, Expr::Exists(_)) { Columns::new() } else { all(s.schema()) })?;
                out.extend(open(s)?.into_iter().map(|(c, _)| c));
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
    }
    Ok(same.then_some(out))
}

/// The columns an ORDER BY sorts by.
fn keys<'e>(order: impl IntoIterator<Item = &'e SortExpr>) -> Columns { columns(order.into_iter().map(|o| &o.expr)) }

/// Those of `exprs` that are columns.
fn columns<'e>(exprs: impl IntoIterator<Item = &'e Expr>) -> Columns { exprs.into_iter().filter_map(|e| e.try_as_col().cloned()).collect() }

/// The columns of `plan` that tell its rows apart, no two alike in all of them; none of them where it has one row. None
/// where the plan doesn't say. (A NULL a GROUP BY groups by is one group's, which a dependency of DataFusion's doesn't tell.)
pub(crate) fn keyed(plan: &LogicalPlan) -> Option<Columns> {
    Some(match plan {
        LogicalPlan::EmptyRelation(_) => Columns::new(),
        LogicalPlan::Values(v) if v.values.len() < 2 => Columns::new(),
        LogicalPlan::TableScan(_) => {
            let named = plan.schema().columns();
            let key = plan.schema().functional_dependencies().iter().find(|d| d.mode == Dependency::Single && !d.nullable)?;
            key.source_indices.iter().map(|i| named.get(*i).cloned()).collect::<Option<_>>()?
        }
        LogicalPlan::Aggregate(a) if a.group_expr.iter().any(|g| matches!(g, Expr::GroupingSet(_))) => return None,
        LogicalPlan::Aggregate(a) => a.schema.columns().into_iter().take(a.group_expr.len()).collect(),
        LogicalPlan::Distinct(Distinct::All(input)) => keyed(input).unwrap_or_else(|| all(input.schema())),
        LogicalPlan::Filter(_) | LogicalPlan::Sort(_) | LogicalPlan::Limit(_) | LogicalPlan::Window(_) | LogicalPlan::Subquery(_) => keyed(plan.inputs().first()?)?,
        LogicalPlan::Extension(_) if crate::named_once::is_once(plan) => keyed(plan.inputs().first()?)?,
        LogicalPlan::SubqueryAlias(a) => placed(&keyed(&a.input)?, a.input.schema(), &a.schema),
        LogicalPlan::Projection(p) => {
            let named = p.schema.columns();
            let given = |k: &Column| p.expr.iter().position(|e| bare(e) == Some(k)).map(|i| named[i].clone());
            keyed(&p.input)?.iter().map(given).collect::<Option<_>>()?
        }
        LogicalPlan::Join(j) => match j.join_type {
            JoinType::Inner | JoinType::Left | JoinType::Right => keyed(&j.left)?.union(&keyed(&j.right)?).cloned().collect(),
            JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark => keyed(&j.left)?,
            JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => keyed(&j.right)?,
            JoinType::Full => return None, // (a NULL key on either side may stand for no row there)
        },
        _ => return None,
    })
}

/// The column `e` is, under whatever name.
fn bare(e: &Expr) -> Option<&Column> {
    match e {
        Expr::Alias(a) => bare(&a.expr),
        e => e.try_as_col(),
    }
}

/// Whether rows of `plan` alike in `keys` are alike in `cols` too: they are among them, or `keys` hold what tells the rows
/// apart, or a key of one of its tables, or are the exact form of them all (`outer_rows`).
fn pins(plan: &LogicalPlan, keys: &Columns, cols: &Columns) -> bool {
    let named = plan.schema().columns();
    let of_keys = |i: &usize| named.get(*i).is_some_and(|c| keys.contains(c));
    let exact = || match plan {
        LogicalPlan::Projection(p) => given(keys, &p.schema, &p.expr).into_iter().filter_map(exactly).any(|read| {
            named.iter().zip(&p.expr).filter(|(c, _)| cols.contains(c) && !keys.contains(c)).all(|(_, e)| bare(e).is_some_and(|c| read.contains(c)))
        }),
        _ => false,
    };
    cols.is_subset(keys)
        || keyed(plan).is_some_and(|k| k.is_subset(keys))
        || exact()
        || plan.schema().functional_dependencies().iter().any(|d| !d.nullable && d.source_indices.iter().all(of_keys) && cols.iter().all(|c| keys.contains(c) || d.target_indices.iter().any(|i| named.get(*i) == Some(c))))
}

/// Whether rows of `plan` that tie in the order it gives them in are alike in `cols`.
fn settled(plan: &LogicalPlan, cols: &Columns) -> Result<bool> {
    Ok(match plan {
        _ if cols.is_empty() => true,
        LogicalPlan::Sort(s) => pins(&s.input, &keys(&s.expr), cols),
        LogicalPlan::Projection(p) => match reads(given(cols, &p.schema, &p.expr))? {
            Some(read) => settled(&p.input, &read)?,
            None => false,
        },
        LogicalPlan::SubqueryAlias(a) => settled(&a.input, &placed(cols, &a.schema, a.input.schema()))?,
        LogicalPlan::Aggregate(a) => a.group_expr.is_empty(), // (one row)
        _ => false,
    })
}

/// Whether `f` gives the same rows one answer in whatever order they come. (An average of whole numbers of four bytes adds
/// them as doubles, exactly up to four million rows of the greatest.)
fn unordered(f: &AggregateFunction, schema: &DFSchema) -> Result<bool> {
    use datafusion::logical_expr::ExprSchemable;
    let whole = |e: &Expr| Ok::<_, DataFusionError>(matches!(e.get_type(schema)?, DataType::Int8 | DataType::Int16 | DataType::Int32));
    let adds = matches!(f.func.name(), "sum" | "avg") && !f.params.args.iter().map(whole).collect::<Result<Vec<_>>>()?.contains(&true);
    Ok(UNORDERED.contains(&f.func.name()) && !(adds && Expr::AggregateFunction(f.clone()).get_type(schema)?.is_floating()))
}

/// Whether `e`, an aggregate of `a`'s, is the same each time.
fn gathers(e: &Expr, a: &Aggregate) -> Result<bool> {
    let Expr::AggregateFunction(f) = e.clone().unalias() else { return Ok(false) };
    if unordered(&f, a.input.schema())? {
        return Ok(true);
    }
    // One that takes its rows in an order, `first_value(x ORDER BY y)`, is where rows that tie in it hold one `x`. (A keyed
    // table is one, its key's newest rows by their place in the log: `query::latest_sql`. No two of a key's have one place.)
    let by = keys(&f.params.order_by);
    let placed = by.iter().any(|c| c.name == "_ord");
    let by = columns(&a.group_expr).union(&by).cloned().collect();
    Ok(placed || !f.params.order_by.is_empty() && reads(&f.params.args)?.is_some_and(|read| pins(&a.input, &by, &read)))
}

/// Whether `e`, a window function of `w`'s, is the same each time, in each row told by `passed`, the input's columns.
/// `alone`: whether it is the only one.
fn counts(e: &Expr, w: &Window, alone: bool, passed: &Columns) -> Result<bool> {
    let Expr::WindowFunction(f) = e.clone().unalias() else { return Ok(false) };
    let whole = f.params.window_frame.units != WindowFrameUnits::Rows || f.params.order_by.is_empty();
    let tied = match &f.fun {
        WindowFunctionDefinition::WindowUDF(u) => RANKS.contains(&u.name()),
        WindowFunctionDefinition::AggregateUDF(u) => {
            let own = AggregateFunction::new_udf(u.clone(), f.params.args.clone(), f.params.distinct, f.params.filter.clone(), vec![], None);
            whole && unordered(&own, w.input.schema())?
        }
    };
    if tied {
        return Ok(true);
    }
    let by = columns(&f.params.partition_by).union(&keys(&f.params.order_by)).cloned().collect();
    Ok(alone && reads(&f.params.args)?.is_some_and(|read| pins(&w.input, &by, &read.union(passed).cloned().collect())))
}
