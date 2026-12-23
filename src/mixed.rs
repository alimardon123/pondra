//! A column whose values come of several types: a UNION's (`SELECT an_int … UNION ALL SELECT a_bigint …`) and a CASE's. The
//! planner gives it the first one's type, DataFusion's type coercion the one all of them fit, and every step planned in
//! between by the first is wrong about it: `u.f = q.n`, a DOUBLE beside a column of 1 and 1.5, became two DECIMALs and
//! failed on a NaN, and `(SELECT … WHERE v.big = q.n)` looked for its rows by INTs, where no big value is.
//!
//! `Mixed` (an analyzer rule) casts such a column's values where they are made, each to the type they unite as, and has the
//! steps above read it so: their comparisons by `WiderWins`' rule, and a subquery's columns of the outer row by the types
//! that row has now. Run last of the rules that change a value's type (`divide::Quotients`), and before those that go by
//! the outer row's types (`correlated`).

use std::sync::Arc;

use datafusion::arrow::datatypes::FieldRef;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult};
use datafusion::common::{not_impl_err, Column, DFSchemaRef, Result};
use datafusion::logical_expr::{Expr, LogicalPlan, Subquery};
use datafusion::optimizer::analyzer::AnalyzerRule;

use crate::optimize::{any_expr, any_in, any_step, expr_up, exprs_mapped, inputs_mapped, settled, subqueries_mapped, unmixed, Looks};
use crate::pushed::{lateral, subquery};

/// The analyzer rule.
#[derive(Debug)]
pub struct Mixed;

impl Looks for Mixed {
    fn looks(&self, step: &LogicalPlan, _: &ConfigOptions) -> bool { mixes(step) || matches!(step, LogicalPlan::Join(j) if lateral(&j.right).is_some()) }

    fn looks_in(&self, e: &Expr, _: &ConfigOptions) -> bool { matches!(e, Expr::Case(_)) || subquery(e).is_some_and(reads_out) }

    fn analyze_told(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<Transformed<LogicalPlan>> { typed(plan, false) }
}

impl AnalyzerRule for Mixed {
    fn name(&self) -> &str { "pondra_mixed" }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> { self.analyze_told(plan, config).data() }
}

/// Whether `step` is a UNION with a column of two types.
fn mixes(step: &LogicalPlan) -> bool {
    let LogicalPlan::Union(u) = step else { return false };
    u.inputs.iter().any(|i| i.schema().fields().iter().zip(u.schema.fields()).any(|(a, b)| a.data_type() != b.data_type()))
}

/// Whether `s`, a subquery, reads a row outside it.
fn reads_out(s: &LogicalPlan) -> bool { any_step(s, &mut |p| any_expr(p, &mut |e| matches!(e, Expr::OuterReferenceColumn(..)))) }

/// `p` with each such column's values of one type, from its lowest step up. `anew`: whether a column that `p` reads of the
/// row outside it has another type than it was planned with, so that each of its steps is looked at.
fn typed(p: LogicalPlan, anew: bool) -> Result<Transformed<LogicalPlan>> {
    let below = match p {
        // (a LATERAL reads the join's left side)
        LogicalPlan::Join(mut j) if lateral(&j.right).is_some() => {
            let left = typed(Arc::unwrap_or_clone(j.left), anew)?;
            let right = within(Arc::unwrap_or_clone(j.right), &[left.data.schema().clone()], anew)?;
            let changed = left.transformed || right.transformed;
            (j.left, j.right) = (Arc::new(left.data), Arc::new(right.data));
            Transformed::new_transformed(LogicalPlan::Join(j), changed)
        }
        p => inputs_mapped(p, &mut |p| typed(p, anew))?,
    };
    let anew = anew || below.transformed;
    let outer: Vec<DFSchemaRef> = below.data.inputs().iter().map(|i| i.schema().clone()).collect();
    let step = below.transform_data(|p| subqueries_mapped(p, &mut |s| within(s, &outer, anew)))?;
    let changed = step.transformed;
    let step = if changed { settled(step.data)? } else { step.data };
    if !(anew || changed || mixes(&step) || any_expr(&step, &mut |e| matches!(e, Expr::Case(_)))) {
        return Ok(Transformed::no(step));
    }
    let step = unmixed(step)?;
    Ok(Transformed::new_transformed(step.data, changed || step.transformed))
}

/// `typed`, of a subquery whose outer row has the columns of `outer`.
fn within(s: LogicalPlan, outer: &[DFSchemaRef], anew: bool) -> Result<Transformed<LogicalPlan>> {
    let told = told(s, outer)?;
    let step = typed(told.data, anew || told.transformed)?;
    Ok(Transformed::new_transformed(step.data, told.transformed || step.transformed))
}

/// The column of `outer` that `c` is, as a subquery that knows it as `f` is to know it; None where that is what it knows.
fn other(outer: &[DFSchemaRef], f: &FieldRef, c: &Column) -> Option<FieldRef> {
    let now = outer.iter().find_map(|s| Some(s.field(s.maybe_index_of_column(c)?)))?;
    (now.data_type() != f.data_type() || now.metadata() != f.metadata()).then(|| Arc::new(f.as_ref().clone().with_data_type(now.data_type().clone()).with_metadata(now.metadata().clone())))
}

/// The column of `outer` that `e`, a VALUES's, casts to a type which can't hold all it has now: the planner casts a VALUES's rows
/// to the type they had in common, and that cast can't be told from a written one. `(VALUES (o.big), (o.k))` would give a k of
/// 1.5 as a BIGINT.
fn cut(e: &Expr, outer: &[DFSchemaRef]) -> Option<Column> {
    let Expr::Cast(cast) = e else { return None };
    let mut found = None;
    any_in(&cast.expr, &mut |e| {
        if let Expr::OuterReferenceColumn(f, c) = e {
            found = other(outer, f, c).filter(|f| !crate::casts::widens(f.data_type(), cast.field.data_type())).map(|_| c.clone());
        }
        found.is_some()
    });
    found
}

/// `s`, a subquery, with each column of `outer` that it reads as it is there, those a subquery inside it reads too.
fn told(s: LogicalPlan, outer: &[DFSchemaRef]) -> Result<Transformed<LogicalPlan>> {
    if !any_step(&s, &mut |p| any_expr(p, &mut |e| matches!(e, Expr::OuterReferenceColumn(f, c) if other(outer, f, c).is_some()))) {
        return Ok(Transformed::no(s));
    }
    crate::optimize::plans_told(s, &mut |p| {
        if let LogicalPlan::Values(v) = &p {
            if let Some(c) = v.values.iter().flatten().find_map(|e| cut(e, outer)) {
                return not_impl_err!("a VALUES that casts {c}, whose values are of several types, to a type not all of them fit: give {c} its type where it is made, as CAST(… AS NUMERIC)");
            }
        }
        let p = exprs_mapped(p, &mut |e| {
            expr_up(e, &mut |e| match &e {
                Expr::OuterReferenceColumn(f, c) => Ok(match other(outer, f, c) {
                    Some(f) => Transformed::yes(Expr::OuterReferenceColumn(f, c.clone())),
                    None => Transformed::no(e),
                }),
                _ => Ok(Transformed::no(e)),
            })
        })?.data;
        Ok(Transformed::yes(match p {
            LogicalPlan::Subquery(s) => LogicalPlan::Subquery(Subquery { outer_ref_columns: s.subquery.all_out_ref_exprs(), ..s }),
            p => settled(p)?,
        }))
    })
}
