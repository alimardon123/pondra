//! A WHERE over a step whose subquery reads the outer row goes down to the rows that subquery runs for:
//! `FROM t, LATERAL (SELECT … u.y / t.x …) q WHERE t.x <> 0`, and `WHERE id = 5` over a view with such a subquery in its select
//! list. `pushed` reads those rows twice, and DataFusion's own push of a WHERE comes after it and reaches one of the two: the
//! subquery ran for rows the WHERE drops, whose `t.x` may be 0, and for each pair of a join its ON was to match.
//!
//! `Correlated` does this first. A term goes where Postgres takes it: to the side of a join, or through the select list, that
//! gives all of its columns. One with a subquery of its own, with a value that is another each time, or that reads a row
//! further out, stays, and so do all of them over a step that isn't one of those here (a GROUP BY, a LIMIT, a window).
//!
//! What each part of an OR asks is a term of its own first, where a subquery's WHERE reads the outer row (`shared`): `(u.k = t.k
//! AND a) OR (u.k = t.k AND b)` joins by `k` (TPC-DS 41). DataFusion takes it out too, after `Correlated` has looked.
use std::collections::HashMap;
use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TransformedResult};
use datafusion::common::{Column, JoinType, Result};
use datafusion::logical_expr::logical_plan::SubqueryAlias;
use datafusion::logical_expr::utils::{conjunction, disjunction, split_binary, split_conjunction, split_conjunction_owned};
use datafusion::logical_expr::{Expr, Filter, LogicalPlan, Operator};

use crate::optimize::{any_expr, any_in, any_step, expr_up, plans_down};
use crate::pushed::{lateral, subquery};

/// `plan` as the module says, its subqueries' plans too.
pub(crate) fn sifted(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    plans_down(plan, &mut |p| match p {
        LogicalPlan::Filter(mut f) => {
            let mut moved = false;
            if let Some(by) = any_in(&f.predicate, &mut |e| matches!(e, Expr::OuterReferenceColumn(..))).then(|| shared(&f.predicate)).flatten() {
                (f.predicate, moved) = (by, true);
            }
            let plan = if asks(&f.input) { down(LogicalPlan::Filter(f), vec![], &mut moved)? } else { LogicalPlan::Filter(f) };
            Ok(if moved { Transformed::yes(plan) } else { Transformed::no(plan) })
        }
        LogicalPlan::Join(mut j) if j.join_type == JoinType::Inner && j.filter.is_some() && lateral(&j.right).is_some() => {
            let (below, rest) = parted(j.filter.take().map(split_conjunction_owned).unwrap_or_default(), &own(&j.left))?;
            let moved = !below.is_empty();
            j.left = Arc::new(over(Arc::unwrap_or_clone(j.left), below)?);
            j.filter = conjunction(rest);
            Ok(Transformed::new(LogicalPlan::Join(j), moved, datafusion::common::tree_node::TreeNodeRecursion::Continue))
        }
        p => Ok(Transformed::no(p)),
    })
}

/// Whether a step of `plan` has a subquery that reads its rows.
fn asks(plan: &LogicalPlan) -> bool {
    let open = |s: &LogicalPlan| any_step(s, &mut |p| any_expr(p, &mut |e| matches!(e, Expr::OuterReferenceColumn(..))));
    any_step(plan, &mut |p| matches!(p, LogicalPlan::Join(j) if lateral(&j.right).is_some()) || any_expr(p, &mut |e| subquery(e).is_some_and(open)))
}

/// `plan` under a WHERE of `terms`, each as far down as it goes; `moved`: whether one passed a step.
fn down(plan: LogicalPlan, mut terms: Vec<Expr>, moved: &mut bool) -> Result<LogicalPlan> {
    if let LogicalPlan::Filter(f) = plan {
        // (one WHERE's terms before those of the next one out, which may lean on them)
        terms.splice(0..0, split_conjunction_owned(f.predicate));
        return down(Arc::unwrap_or_clone(f.input), terms, moved);
    }
    if terms.is_empty() || !asks(&plan) {
        return over(plan, terms);
    }
    let mut into = |input: Arc<LogicalPlan>, by: HashMap<Column, Expr>, terms| -> Result<(Arc<LogicalPlan>, Vec<Expr>)> {
        let (below, rest) = parted(terms, &by)?;
        *moved |= !below.is_empty();
        Ok((Arc::new(down(Arc::unwrap_or_clone(input), below, moved)?), rest))
    };
    let (plan, rest) = match plan {
        LogicalPlan::SubqueryAlias(a) => {
            let by = a.schema.columns().into_iter().zip(a.input.schema().columns().into_iter().map(Expr::Column)).collect();
            let (input, rest) = into(a.input, by, terms)?;
            (LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(input, a.alias)?), rest)
        }
        LogicalPlan::Projection(mut p) if !p.expr.iter().any(Expr::is_volatile) => {
            let by = p.schema.columns().into_iter().zip(&p.expr).filter(|(_, e)| !any_in(e, &mut |e| subquery(e).is_some())).map(|(c, e)| (c, e.clone().unalias())).collect();
            let (input, rest) = into(p.input, by, terms)?;
            p.input = input;
            (LogicalPlan::Projection(p), rest)
        }
        LogicalPlan::Join(mut j) if matches!(j.join_type, JoinType::Inner | JoinType::Left) => {
            let (by, mut rest) = (own(&j.left), terms);
            (j.left, rest) = into(j.left, by, rest)?;
            if j.join_type == JoinType::Inner && lateral(&j.right).is_none() {
                let by = own(&j.right);
                (j.right, rest) = into(j.right, by, rest)?;
            }
            (LogicalPlan::Join(j), rest)
        }
        plan => (plan, terms),
    };
    over(plan, rest)
}

/// `by` with what each part of an OR of its asks beside that OR, once: `(a AND b) OR (a AND c)` is `a AND (b OR c)`, and `a OR
/// (a AND b)` is `a`. None where no OR of its shares a term.
fn shared(by: &Expr) -> Option<Expr> {
    let mut any = false;
    let mut out = vec![];
    for term in split_conjunction(by) {
        let ors: Vec<_> = split_binary(term, Operator::Or).into_iter().map(split_conjunction).collect();
        let all: Vec<&Expr> = ors[0].iter().copied().filter(|e| ors.len() > 1 && !e.is_volatile() && ors.iter().all(|or| or.contains(e))).collect();
        if all.is_empty() {
            out.push(term.clone());
            continue;
        }
        let rest: Option<Vec<Expr>> = ors.iter().map(|or| conjunction(or.iter().filter(|e| !all.contains(e)).map(|e| (*e).clone()))).collect();
        out.extend(all.into_iter().cloned().chain(rest.and_then(disjunction)));
        any = true;
    }
    if any { conjunction(out) } else { None }
}

/// `plan` under a WHERE of `terms`; itself where there are none.
fn over(plan: LogicalPlan, terms: Vec<Expr>) -> Result<LogicalPlan> {
    match conjunction(terms) {
        Some(by) => Ok(LogicalPlan::Filter(Filter::try_new(by, Arc::new(plan))?)),
        None => Ok(plan),
    }
}

/// `plan`'s columns, each as itself.
fn own(plan: &LogicalPlan) -> HashMap<Column, Expr> { plan.schema().columns().into_iter().map(|c| (c.clone(), Expr::Column(c))).collect() }

/// Those of `terms` that go below a step, each of whose columns is what `by` has for it there, and the others as they are.
fn parted(terms: Vec<Expr>, by: &HashMap<Column, Expr>) -> Result<(Vec<Expr>, Vec<Expr>)> {
    let goes = |e: &Expr| !e.is_volatile() && !any_in(e, &mut |e| subquery(e).is_some() || matches!(e, Expr::OuterReferenceColumn(..))) && e.column_refs().into_iter().all(|c| by.contains_key(c));
    let (below, rest): (Vec<_>, Vec<_>) = terms.into_iter().partition(goes);
    let read = |e: Expr| expr_up(e, &mut |e| Ok(match &e {
        Expr::Column(c) => by.get(c).cloned().map_or(Transformed::no(e), Transformed::yes),
        _ => Transformed::no(e),
    })).data();
    Ok((below.into_iter().map(read).collect::<Result<_>>()?, rest))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::logical_expr::{col, lit};

    #[test]
    fn what_each_part_of_an_or_asks_stands_beside_it() {
        let (a, b, c, d) = (|| col("a").eq(lit(1)), || col("b").gt(lit(2)), || col("c").lt(lit(3)), || col("d").eq(lit(4)));
        for (by, wanted) in [
            (a().and(b()).or(a().and(c())), Some(a().and(b().or(c())))),
            (d().and(b().and(a()).or(a().and(c()).and(d())).or(a())), Some(d().and(a()))),
            (a().or(a().and(b())), Some(a())),
            (a().and(b()).or(c().and(d())), None),
            (a().and(b()), None),
        ] {
            assert_eq!(shared(&by), wanted, "{by}");
        }
    }
}
