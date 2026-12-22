//! Joins that match NULL to NULL (`ON a.x IS NOT DISTINCT FROM b.x`, an INTERSECT, our own over groups' keys) beside plain
//! equalities, which don't. DataFusion's join holds one answer for all its keys (`Join::null_equality`), and two of its
//! rules give a join more keys without asking which it holds:
//! - `extract_equijoin_predicate` adds the equalities of a join's filter to its keys, and `WHERE a.y = b.y` over a join on
//!   `IS NOT DISTINCT FROM` is one of them once it is pushed down: NULL = NULL matched. `Told` says beside it that such a
//!   key isn't NULL, so the join still finds its rows by both keys;
//! - `eliminate_cross_join` makes one list of nested inner joins and gives every join it builds the top one's answer.
//!   `Fenced` keeps joins of two answers apart while it runs.

use std::sync::Arc;

use datafusion::common::tree_node::Transformed;
use datafusion::common::{JoinType, NullEquality, Result};
use datafusion::logical_expr::{Expr, ExprSchemable, Join, LogicalPlan, Projection};
use datafusion::optimizer::optimizer::ApplyOrder;
use datafusion::optimizer::{OptimizerConfig, OptimizerRule};

type Rule = Arc<dyn OptimizerRule + Send + Sync>;

/// DataFusion's `extract_equijoin_predicate`, a plain equality it adds to a join that matches NULLs said not to be NULL.
#[derive(Debug)]
pub struct Told(pub Rule);

impl OptimizerRule for Told {
    fn name(&self) -> &str { self.0.name() }
    fn apply_order(&self) -> Option<ApplyOrder> { self.0.apply_order() }
    fn supports_rewrite(&self) -> bool { true }
    fn rewrite(&self, plan: LogicalPlan, config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        let keys = match plan {
            LogicalPlan::Join(ref j) if j.null_equality == NullEquality::NullEqualsNull => j.on.len(),
            _ => return self.0.rewrite(plan, config),
        };
        if keys == 0 {
            // (none of its own to match NULLs by: the rule says which kind it finds)
            let LogicalPlan::Join(j) = plan else { return Ok(Transformed::no(plan)) };
            return self.0.rewrite(LogicalPlan::Join(Join { null_equality: NullEquality::NullEqualsNothing, ..j }), config);
        }
        let mut t = self.0.rewrite(plan, config)?;
        if let LogicalPlan::Join(j) = &mut t.data {
            for (l, _) in j.on.get(keys..).unwrap_or_default() {
                if l.nullable(j.left.schema())? {
                    let there = l.clone().is_not_null();
                    j.filter = Some(match j.filter.take() {
                        Some(f) => f.and(there),
                        None => there,
                    });
                }
            }
        }
        Ok(t)
    }
}

/// DataFusion's `eliminate_cross_join`, which never makes one list of joins of two answers for NULL keys, nor takes a
/// WHERE's equality for a key of a join that matches NULLs.
#[derive(Debug)]
pub struct Fenced(pub Rule);

/// The inner join `p` is.
fn inner(p: &LogicalPlan) -> Option<&Join> {
    match p {
        LogicalPlan::Join(j) if j.join_type == JoinType::Inner => Some(j),
        _ => None,
    }
}

/// `p`, a projection of all its columns over it, which the rule doesn't look through.
fn fence(p: &mut Arc<LogicalPlan>) {
    let schema = p.schema().clone();
    *p = Arc::new(LogicalPlan::Projection(Projection::new_from_schema(p.clone(), schema)));
}

/// Whether `p` changes nothing over an inner join, as `fence` makes one.
fn fences(p: &Projection) -> bool {
    inner(&p.input).is_some()
        && p.schema == *p.input.schema()
        && p.expr.len() == p.input.schema().fields().len()
        && p.expr.iter().zip(p.input.schema().columns()).all(|(e, c)| matches!(e, Expr::Column(e) if *e == c))
}

impl OptimizerRule for Fenced {
    fn name(&self) -> &str { self.0.name() }
    fn apply_order(&self) -> Option<ApplyOrder> { self.0.apply_order() }
    fn supports_rewrite(&self) -> bool { true }
    fn rewrite(&self, plan: LogicalPlan, config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        let safe = |p: &LogicalPlan| inner(p).is_some_and(|j| j.null_equality == NullEquality::NullEqualsNull);
        if !crate::optimize::any_step(&plan, &mut |p| safe(p)) {
            return self.0.rewrite(plan, config);
        }
        let fenced = plan.transform_up_with_subqueries(|mut p| {
            let mut changed = false;
            match &mut p {
                LogicalPlan::Filter(f) if safe(&f.input) => {
                    fence(&mut f.input);
                    changed = true;
                }
                LogicalPlan::Join(j) if j.join_type == JoinType::Inner => {
                    for side in [&mut j.left, &mut j.right] {
                        if inner(side).is_some_and(|s| s.null_equality != j.null_equality) {
                            fence(side);
                            changed = true;
                        }
                    }
                }
                _ => {}
            }
            Ok(if changed { Transformed::yes(p) } else { Transformed::no(p) })
        })?;
        let t = self.0.rewrite(fenced.data, config)?;
        let open = t.data.transform_up_with_subqueries(|p| {
            Ok(match p {
                LogicalPlan::Projection(q) if fences(&q) => Transformed::yes(Arc::unwrap_or_clone(q.input)),
                p => Transformed::no(p),
            })
        })?;
        Ok(Transformed::new_transformed(open.data, t.transformed))
    }
}
