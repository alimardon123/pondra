//! Three of DataFusion's logical rules mix up what they shouldn't, and answered wrongly without a sign. Each is wrapped
//! here (`optimize::rules`), so that it meets the plan without what it mixes up, and every other plan as it was.
//!
//! `CrossJoins`: `eliminate_cross_join` gathers the inner joins under a filter, their keys and the filter's own `=`s into
//! one set of keys, and gives every join it makes of them the topmost join's word on NULLs. A join whose NULLs match (`IS
//! NOT DISTINCT FROM`, `<=>`, and those `frugal` makes) beside a plain `=` then matched the other's NULLs too, or neither's:
//! `t x JOIN t y ON x.k IS NOT DISTINCT FROM y.k WHERE x.v = y.v` paired the rows whose `v` is NULL, and a DELETE by
//! such a query took rows it must not (12-22). Those joins are set aside while the rule runs, and it runs on each of
//! their sides by itself.
//!
//! `Equals`: `extract_equijoin_predicate` makes a key of each `=` in a join's filter. A join whose NULLs match keeps that word
//! for all its keys, so an `=` that comes down to it from a WHERE, a pass after its own keys were made, matched NULLs too:
//! the same query went wrong here as well. Such an `=` still becomes a key, and its left side is asked to be no NULL.
//!
//! `Leaves`: `push_down_leaf_projections` works a struct's field, a map's key or a JSON path out beside the scan, so that a
//! file's other fields aren't read. Into a UNION ALL it hands each side the new column, last where the side ends in a
//! projection and first where it doesn't, and a union pairs its sides' columns by place: `SELECT s['a'], x` over two such
//! sides gave `x` from `s.a`. A table with rows in files and in its log is such a union, and so is one a transaction
//! wrote. After the rule, each side gives its columns in the first one's order again. A union whose sides name their
//! columns otherwise, where a name can't say which column is which, is set aside. And where the step below gives two
//! columns of one name, the rule fails; it only saves work, so the plan goes on without it there.
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, DFSchemaRef, JoinType, NullEquality, Result};
use datafusion::logical_expr::{EmptyRelation, Expr, ExpressionPlacement, ExprSchemable, LogicalPlan, Projection};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use std::collections::HashSet;
use std::sync::Arc;

/// `run` over `plan` without the steps `picks` names (`Picks`), each left an empty step of its own schema in its place, by
/// which it is found again (a schema made for it alone). It runs on each of their sides by itself.
fn around(plan: LogicalPlan, picks: Picks, run: Run<'_>) -> Result<Transformed<LogicalPlan>> {
    if !crate::optimize::any_step(&plan, &mut |p| picks(p)) {
        return run(plan);
    }
    let mut held: Vec<(DFSchemaRef, LogicalPlan)> = vec![];
    let rest = plan.transform_down_with_subqueries(|p| {
        if !picks(&p) {
            return Ok(Transformed::no(p));
        }
        let schema: DFSchemaRef = Arc::new(p.schema().as_ref().clone());
        held.push((schema.clone(), p));
        Ok(Transformed::new(LogicalPlan::EmptyRelation(EmptyRelation { produce_one_row: false, schema }), true, TreeNodeRecursion::Jump))
    })?;
    let mut out = run(rest.data)?;
    for (_, step) in &mut held {
        let sides = std::mem::take(step).map_children(|side| around(side, picks, run))?;
        out.transformed |= sides.transformed;
        *step = sides.data;
    }
    let back = out.data.transform_down_with_subqueries(|p| {
        let at = match &p {
            LogicalPlan::EmptyRelation(e) => held.iter().position(|(s, _)| Arc::ptr_eq(s, &e.schema)),
            _ => None,
        };
        Ok(match at {
            Some(i) => Transformed::new(held.swap_remove(i).1, true, TreeNodeRecursion::Jump),
            None => Transformed::no(p),
        })
    })?;
    match held.is_empty() {
        true => Ok(Transformed::new_transformed(back.data, out.transformed)),
        false => datafusion::common::internal_err!("a step set aside has no place in the plan any more"),
    }
}

/// Which steps of a plan are set aside, and a rule over the rest of it.
type Picks = fn(&LogicalPlan) -> bool;
type Run<'a> = &'a dyn Fn(LogicalPlan) -> Result<Transformed<LogicalPlan>>;

/// `eliminate_cross_join`, each inner join whose NULLs match set aside (the module's doc).
#[derive(Debug)]
pub(crate) struct CrossJoins(pub(crate) Arc<dyn OptimizerRule + Send + Sync>);

impl OptimizerRule for CrossJoins {
    fn name(&self) -> &str { self.0.name() }
    fn supports_rewrite(&self) -> bool { true }
    fn rewrite(&self, plan: LogicalPlan, config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        around(plan, nulls_match, &|p| self.0.rewrite(p, config))
    }
}

/// Whether `p` is an inner join whose NULL keys match each other.
fn nulls_match(p: &LogicalPlan) -> bool {
    matches!(p, LogicalPlan::Join(j) if j.join_type == JoinType::Inner && j.null_equality == NullEquality::NullEqualsNull && !j.on.is_empty())
}

/// `extract_equijoin_predicate`, an `=` it makes a key of beside keys whose NULLs match still true of no NULL (the module's doc).
#[derive(Debug)]
pub(crate) struct Equals(pub(crate) Arc<dyn OptimizerRule + Send + Sync>);

impl OptimizerRule for Equals {
    fn name(&self) -> &str { self.0.name() }
    fn supports_rewrite(&self) -> bool { true }
    fn apply_order(&self) -> Option<ApplyOrder> { self.0.apply_order() }
    fn rewrite(&self, plan: LogicalPlan, config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Join(mut j) = plan else { return self.0.rewrite(plan, config) };
        if j.null_equality == NullEquality::NullEqualsNothing || j.filter.is_none() {
            return self.0.rewrite(LogicalPlan::Join(j), config);
        }
        let held = j.on.len();
        if held == 0 {
            j.null_equality = NullEquality::NullEqualsNothing; // (no key, so the word is of nothing: the rule gives its own)
            return self.0.rewrite(LogicalPlan::Join(j), config);
        }
        let mut out = self.0.rewrite(LogicalPlan::Join(j), config)?;
        if let LogicalPlan::Join(j) = &mut out.data {
            for (l, r) in &j.on[held..] {
                if l.nullable(j.left.schema())? && r.nullable(j.right.schema())? {
                    let some = l.clone().is_not_null();
                    j.filter = Some(j.filter.take().map_or(some.clone(), |f| f.and(some)));
                }
            }
        }
        Ok(out)
    }
}

/// `push_down_leaf_projections`, each union's sides in one order again after it (the module's doc). It takes the whole
/// plan, and goes down it as the optimizer takes DataFusion's rule down one: a side is taken by itself too, and given
/// its columns in another order there, so the unions are looked at once it is done.
#[derive(Debug)]
pub(crate) struct Leaves(pub(crate) Arc<dyn OptimizerRule + Send + Sync>);

impl OptimizerRule for Leaves {
    fn name(&self) -> &str { self.0.name() }
    fn supports_rewrite(&self) -> bool { true }
    fn rewrite(&self, plan: LogicalPlan, config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        around(plan, named_apart, &|p| {
            let out = p.transform_down_with_subqueries(|p| match &p {
                // (it only saves work: where it fails, over two columns of one name in the step below, the step stays as it was)
                LogicalPlan::Projection(x) if moves(x) => Ok(self.0.rewrite(p.clone(), config).unwrap_or_else(|_| Transformed::no(p))),
                _ => Ok(Transformed::no(p)),
            })?;
            match out.transformed {
                true => Ok(Transformed::yes(out.data.transform_up_with_subqueries(in_one_order)?.data)),
                false => Ok(out),
            }
        })
    }
}

/// Whether the rule finds something to move in `p`: a field, key or path read, or one it moved here before (its own look).
fn moves(p: &Projection) -> bool {
    p.expr.iter().any(|e| {
        matches!(e, Expr::Alias(a) if a.name.starts_with("__datafusion_extracted")) || e.exists(|x| Ok(x.placement() == ExpressionPlacement::MoveTowardsLeafNodes)).unwrap_or(true)
    })
}

/// Whether `p` is a union a side of which gives its columns under other names than the union's, or in another order, or
/// which gives two of one name.
fn named_apart(p: &LogicalPlan) -> bool {
    let LogicalPlan::Union(u) = p else { return false };
    let mut seen = HashSet::new();
    !names(&u.schema).all(|n| seen.insert(n)) || u.inputs.iter().any(|i| !names(i.schema()).eq(names(&u.schema)))
}

/// The names of a step's columns, in their order.
fn names(s: &DFSchema) -> impl Iterator<Item = &str> + Clone { s.fields().iter().map(|f| f.name().as_str()) }

/// A union whose sides give the same columns in several orders gives them in its first side's, which is its own.
fn in_one_order(p: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    let LogicalPlan::Union(mut u) = p else { return Ok(Transformed::no(p)) };
    let mut moved = false;
    for i in 1..u.inputs.len() {
        let (first, side) = (u.inputs[0].schema(), u.inputs[i].schema());
        if names(side).eq(names(first)) {
            continue;
        }
        let column = |n: &str| match side.index_of_column_by_name(None, n) {
            Some(at) => Ok(Expr::Column(Column::from(side.qualified_field(at)))),
            None => datafusion::common::internal_err!("a side of a union has no column {n} beside {}", names(side).collect::<Vec<_>>().join(", ")),
        };
        let ordered = names(first).map(column).collect::<Result<Vec<_>>>()?;
        u.inputs[i] = Arc::new(LogicalPlan::Projection(Projection::try_new(ordered, u.inputs[i].clone())?));
        moved = true;
    }
    Ok(Transformed::new_transformed(LogicalPlan::Union(u), moved))
}
