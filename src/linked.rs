//! A page over a JOIN by a FOREIGN KEY that Pondra enforces is taken before the join, as `page_first` takes one over a LEFT
//! JOIN: `FROM orders o JOIN customers c ON c.id = o.customer ORDER BY o.id DESC LIMIT 20`, as an ORM reads a row's parent.
//!
//! A JOIN drops the rows that meet none. But each order that names a customer meets the one it names, and that one alone, as
//! the key says of every commit. So the join is the LEFT JOIN of the orders whose `customer` isn't NULL, and is said so here.
//!
//! As a statement is planned, where a table's read is still what its entry gave: a side is the whole parent where it is
//! that read and nothing else (no WHERE, no rows its reader may not see, no other version), and what names the parent is the
//! child's own column, whatever the statement leaves out of the child. Not in a transaction that wrote: its rows' keys are
//! looked up again as it commits, and a parent may have gone since they were.

use crate::page_first::{few, under};
use datafusion::catalog::TableProvider;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, JoinType, Result};
use datafusion::datasource::source_as_provider;
use datafusion::logical_expr::utils::split_conjunction;
use datafusion::logical_expr::{BinaryExpr, Expr, Filter, Join, LogicalPlan, Operator, Projection, Sort, SubqueryAlias};
use datafusion::prelude::SessionContext;
use std::sync::Arc;

/// A FOREIGN KEY of a lake's table as its reads have it (`query::links_of`): the places of its columns, its parent, and the
/// parent's columns, as SQL names them.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Link {
    pub columns: Vec<usize>,
    pub parent: String,
    pub keys: Vec<String>,
}

/// `plan`, a statement's as SQL planned it, with the joins under its page as LEFT JOINs where they are ones (the module's doc).
pub(crate) fn paged(ctx: &SessionContext, plan: LogicalPlan) -> Result<LogicalPlan> {
    Ok(match plan {
        LogicalPlan::Limit(mut l) if few(&l) && crate::txn::reads_as_anyone() => {
            if let Some(input) = sorted(ctx, &l.input)? {
                l.input = Arc::new(input);
            }
            LogicalPlan::Limit(l)
        }
        LogicalPlan::Explain(mut e) => {
            e.plan = Arc::new(paged(ctx, Arc::unwrap_or_clone(e.plan))?);
            LogicalPlan::Explain(e)
        }
        LogicalPlan::Analyze(mut a) => {
            a.input = Arc::new(paged(ctx, Arc::unwrap_or_clone(a.input))?);
            LogicalPlan::Analyze(a)
        }
        plan => plan,
    })
}

/// `plan`, what a page reads, down to its sort; None where nothing changes.
fn sorted(ctx: &SessionContext, plan: &LogicalPlan) -> Result<Option<LogicalPlan>> {
    Ok(match plan {
        LogicalPlan::Projection(p) => sorted(ctx, &p.input)?.map(|input| Projection::try_new(p.expr.clone(), Arc::new(input))).transpose()?.map(LogicalPlan::Projection),
        LogicalPlan::Sort(s) => {
            let Some(by) = s.expr.iter().map(|k| k.expr.try_as_col().cloned()).collect::<Option<Vec<_>>>() else { return Ok(None) };
            joined(ctx, &s.input, by)?.map(|input| LogicalPlan::Sort(Sort { expr: s.expr.clone(), input: Arc::new(input), fetch: s.fetch }))
        }
        _ => None,
    })
}

/// `plan` with each JOIN that is a LEFT JOIN as one, where the side it keeps has all of `by`: the columns that the sort and the
/// WHEREs above read. None where nothing changes.
fn joined(ctx: &SessionContext, plan: &LogicalPlan, mut by: Vec<Column>) -> Result<Option<LogicalPlan>> {
    let below = |by: Vec<Column>| by.iter().map(|c| under(plan, c)).collect::<Option<Vec<_>>>();
    Ok(match plan {
        LogicalPlan::Projection(p) => {
            let Some(by) = below(by) else { return Ok(None) };
            joined(ctx, &p.input, by)?.map(|input| Projection::try_new(p.expr.clone(), Arc::new(input))).transpose()?.map(LogicalPlan::Projection)
        }
        LogicalPlan::SubqueryAlias(a) => {
            let Some(by) = below(by) else { return Ok(None) };
            joined(ctx, &a.input, by)?.map(|input| SubqueryAlias::try_new(Arc::new(input), a.alias.clone())).transpose()?.map(LogicalPlan::SubqueryAlias)
        }
        LogicalPlan::Filter(f) => {
            if subqueried(&f.predicate)? {
                return Ok(None);
            }
            by.extend(f.predicate.column_refs().into_iter().cloned());
            joined(ctx, &f.input, by)?.map(|input| Filter::try_new(f.predicate.clone(), Arc::new(input))).transpose()?.map(LogicalPlan::Filter)
        }
        LogicalPlan::Join(j) => {
            let on_left = match j.join_type {
                JoinType::Left => true,
                JoinType::Right => false,
                JoinType::Inner => by.iter().all(|c| j.left.schema().has_column(c)),
                _ => return Ok(None),
            };
            let (kept, other) = if on_left { (&j.left, &j.right) } else { (&j.right, &j.left) };
            if !by.iter().all(|c| kept.schema().has_column(c)) {
                return Ok(None);
            }
            let named = match j.join_type {
                JoinType::Inner => match names(ctx, j, kept, other) {
                    Some(columns) => columns,
                    None => return Ok(None),
                },
                _ => vec![],
            };
            by.extend(named.iter().cloned());
            let within = joined(ctx, kept, by)?;
            if named.is_empty() && within.is_none() {
                return Ok(None);
            }
            let mut kept = within.map_or_else(|| Arc::clone(kept), Arc::new);
            if let Some(given) = named.into_iter().map(|c| Expr::Column(c).is_not_null()).reduce(Expr::and) {
                kept = Arc::new(LogicalPlan::Filter(Filter::try_new(given, kept)?));
            }
            let (left, right, kind) = if on_left { (kept, Arc::clone(&j.right), JoinType::Left) } else { (Arc::clone(&j.left), kept, JoinType::Right) };
            Some(LogicalPlan::Join(Join::try_new(left, right, j.on.clone(), j.filter.clone(), kind, j.join_constraint, j.null_equality, j.null_aware)?))
        }
        _ => None,
    })
}

/// The columns of `kept` by which the INNER JOIN `j` meets one row of `parent` for each of its rows: those of a FOREIGN KEY of
/// the table they are of, which its ON holds to the key's in the whole of its parent, and nothing else.
fn names(ctx: &SessionContext, j: &Join, kept: &LogicalPlan, parent: &LogicalPlan) -> Option<Vec<Column>> {
    let ons = j.filter.iter().flat_map(split_conjunction).map(|e| match e {
        Expr::BinaryExpr(BinaryExpr { left, op: Operator::Eq, right }) => Some((left.as_ref(), right.as_ref())),
        _ => None,
    });
    let (mut mine, mut its) = (vec![], vec![]);
    for pair in j.on.iter().map(|(l, r)| Some((l, r))).chain(ons) {
        let (l, r) = pair?;
        let (l, r) = (l.try_as_col()?, r.try_as_col()?);
        let (c, p) = if kept.schema().has_column(l) { (l, r) } else { (r, l) };
        if !kept.schema().has_column(c) || !parent.schema().has_column(p) || inexact(c, kept)? || inexact(p, parent)? {
            return None;
        }
        mine.push(c.clone());
        its.push(p.name.as_str());
    }
    let (child, places) = read(ctx, kept, mine.clone())?;
    let links = crate::query::links_of(child.as_ref())?;
    // (each of its columns once, held to its own of the parent's)
    let link = links.iter().find(|l| l.columns.len() == its.len() && l.columns.iter().zip(&l.keys).all(|(c, k)| places.iter().zip(&its).any(|(p, i)| p == c && i == k)))?;
    let of = provider(ctx, &crate::query::table_ref(&link.parent))?;
    (Arc::ptr_eq(&of, &whole(ctx, parent)?) && crate::query::links_of(of.as_ref()).is_some()).then_some(mine)
}

/// The lake's table that `columns` of `plan` are of, all of one read of it, and their places there: through what hands a row on, or leaves it
/// out.
fn read(ctx: &SessionContext, plan: &LogicalPlan, columns: Vec<Column>) -> Option<(Arc<dyn TableProvider>, Vec<usize>)> {
    if let Some(table) = whole(ctx, plan) {
        return Some((table, columns.iter().map(|c| plan.schema().maybe_index_of_column(c)).collect::<Option<Vec<_>>>()?));
    }
    match plan {
        LogicalPlan::Projection(p) => read(ctx, &p.input, columns.iter().map(|c| under(plan, c)).collect::<Option<Vec<_>>>()?),
        LogicalPlan::SubqueryAlias(a) => read(ctx, &a.input, columns.iter().map(|c| under(plan, c)).collect::<Option<Vec<_>>>()?),
        LogicalPlan::Filter(f) => read(ctx, &f.input, columns),
        LogicalPlan::Join(j) => [&j.left, &j.right].into_iter().find(|side| columns.iter().all(|c| side.schema().has_column(c))).and_then(|side| read(ctx, side, columns)),
        _ => None,
    }
}

/// The lake's table whose rows `plan` reads, each and nothing else, under whatever names.
fn whole(ctx: &SessionContext, plan: &LogicalPlan) -> Option<Arc<dyn TableProvider>> {
    match plan {
        // (a table with rows in its log is read by a query, planned in its place under its name)
        LogicalPlan::SubqueryAlias(a) => whole(ctx, &a.input).or_else(|| provider(ctx, &a.alias).filter(|t| t.get_logical_plan().is_some_and(|p| *p == *a.input))),
        LogicalPlan::TableScan(t) if t.projection.is_none() && t.filters.is_empty() && t.fetch.is_none() => source_as_provider(&t.source).ok(),
        _ => None,
    }
}

/// The table `name` of the session, whose tables are at hand by the time a statement is planned.
fn provider(ctx: &SessionContext, name: &datafusion::common::TableReference) -> Option<Arc<dyn TableProvider>> {
    use futures::FutureExt;
    ctx.table_provider(name.clone()).now_or_never()?.ok()
}

/// Whether `c` is of a type that has two spellings of one number (`-0`), which a key and a join may tell apart otherwise.
fn inexact(c: &Column, plan: &LogicalPlan) -> Option<bool> { Some(plan.schema().field(plan.schema().maybe_index_of_column(c)?).data_type().is_floating()) }

/// Whether `e` asks a subquery, whose outer columns `column_refs` doesn't say.
pub(crate) fn subqueried(e: &Expr) -> Result<bool> {
    let mut any = false;
    e.apply(|e| {
        any |= matches!(e, Expr::ScalarSubquery(_) | Expr::Exists(_) | Expr::InSubquery(_) | Expr::SetComparison(_));
        Ok(if any { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    })?;
    Ok(any)
}
