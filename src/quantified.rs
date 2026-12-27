//! `x = ANY (SELECT …)` and `x <> ALL (SELECT …)`, before DataFusion reads them. It writes each as `EXISTS` of the comparison
//! over the subquery's rows, a loop over both sides where `IN` is a hash join's key. `Quantified` (an analyzer rule) writes them
//! as `IN` and `NOT IN`, which they are in the SQL standard, NULLs and all. Any other comparison (`x > ANY`) stays, and
//! `apart::Compared` gives its rows a name of their own.
use crate::optimize::{expr_up, named_exprs, plans_up, wants, Looks};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::Transformed;
use datafusion::common::Result;
use datafusion::logical_expr::expr::{InSubquery, SetQuantifier};
use datafusion::logical_expr::{lit, Expr, LogicalPlan, LogicalPlanBuilder, Operator};
use datafusion::optimizer::analyzer::AnalyzerRule;
use std::sync::Arc;

/// The analyzer rule. Before type coercion, which types `IN` and the comparison alike.
#[derive(Debug)]
pub struct Quantified;

/// Whether `e` is one of the two, and if so whether it is `NOT IN`.
fn negated(e: &Expr) -> Option<bool> {
    let Expr::SetComparison(c) = e else { return None };
    match (c.op, &c.quantifier) {
        (Operator::Eq, SetQuantifier::Any) => Some(false),
        (Operator::NotEq, SetQuantifier::All) => Some(true),
        _ => None,
    }
}

/// Whether `e` is `EXISTS (SELECT FROM t …)`, whose subquery gives rows of no column: what reads a subquery, here and in
/// DataFusion, reads its first.
fn bare(e: &Expr) -> bool { matches!(e, Expr::Exists(x) if x.subquery.subquery.schema().fields().is_empty()) }

impl Looks for Quantified {
    fn looks_in(&self, e: &Expr, _: &ConfigOptions) -> bool { negated(e).is_some() || bare(e) }
}

impl AnalyzerRule for Quantified {
    fn name(&self) -> &str { "pondra_quantified" }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        plans_up(plan, &mut |plan| {
            if !wants(self, &plan, config) {
                return Ok(Transformed::no(plan));
            }
            named_exprs(plan, &mut |e| {
                expr_up(e, &mut |e| match (negated(&e), e) {
                    (Some(not), Expr::SetComparison(c)) => Ok(Transformed::yes(Expr::InSubquery(InSubquery::new(c.expr, c.subquery, not)))),
                    (_, Expr::Exists(mut x)) if x.subquery.subquery.schema().fields().is_empty() => {
                        x.subquery.subquery = Arc::new(LogicalPlanBuilder::from(x.subquery.subquery).project([lit(1)])?.build()?);
                        Ok(Transformed::yes(Expr::Exists(x)))
                    }
                    (_, e) => Ok(Transformed::no(e)),
                })
            })
        })
    }
}
