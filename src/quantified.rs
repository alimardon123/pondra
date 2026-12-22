//! `x op ANY (SELECT …)` and `x op ALL (SELECT …)`, before DataFusion reads them. It writes each as `EXISTS` of `x op y` over
//! the subquery's rows, `y` their column, which went wrong where `y` has the name `x`'s own column has:
//! `x = ANY (SELECT x FROM t WHERE …)` over the `t` outside compared the subquery's `x` with itself, so every row matched and
//! no row was refused. And its `=` was a loop over both sides, not a hash join's key.
//!
//! `Quantified` (an analyzer rule) writes `= ANY` as `IN` and `<> ALL` as `NOT IN`, which they are in the SQL standard, NULLs
//! and all, and gives the rows of any other a name of their own (`ROWS`).
use crate::optimize::{expr_up, exprs_mapped, plans_up, wants, Looks};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::Transformed;
use datafusion::common::Result;
use datafusion::logical_expr::expr::{InSubquery, SetQuantifier};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder, Operator, Subquery};
use datafusion::optimizer::analyzer::AnalyzerRule;
use std::sync::Arc;

/// What a subquery's rows are called beside the outer row's, whose columns no query names so.
const ROWS: &str = "__compared";

/// The analyzer rule. Before type coercion, which types `IN` and the comparison alike.
#[derive(Debug)]
pub struct Quantified;

impl Looks for Quantified {
    fn looks_in(&self, e: &Expr, _: &ConfigOptions) -> bool {
        matches!(e, Expr::SetComparison(_))
    }
}

impl AnalyzerRule for Quantified {
    fn name(&self) -> &str { "pondra_quantified" }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        plans_up(plan, &mut |plan| {
            if !wants(self, &plan, config) {
                return Ok(Transformed::no(plan));
            }
            let names = NamePreserver::new(&plan);
            let columns = matches!(plan, LogicalPlan::Projection(_));
            exprs_mapped(plan, &mut |e| {
                // (DataFusion writes a CASE for one left as it is, and loses its column's name if it has none written)
                let own = (columns && !matches!(e, Expr::Alias(_))).then(|| e.qualified_name());
                let name = names.save(&e);
                Ok(expr_up(e, &mut written)?.update_data(|e| match own {
                    Some((of, named)) => e.alias_qualified(of, named),
                    None => name.restore(e),
                }))
            })
        })
    }
}

/// A quantified comparison as `IN`, `NOT IN`, or itself over rows with a name of their own.
fn written(e: Expr) -> Result<Transformed<Expr>> {
    let Expr::SetComparison(mut c) = e else { return Ok(Transformed::no(e)) };
    Ok(Transformed::yes(match (c.op, &c.quantifier) {
        (Operator::Eq, SetQuantifier::Any) => Expr::InSubquery(InSubquery::new(c.expr, c.subquery, false)),
        (Operator::NotEq, SetQuantifier::All) => Expr::InSubquery(InSubquery::new(c.expr, c.subquery, true)),
        _ => {
            let rows = LogicalPlanBuilder::from(c.subquery.subquery.as_ref().clone()).alias(ROWS)?.build()?;
            c.subquery = Subquery { subquery: Arc::new(rows), ..c.subquery };
            Expr::SetComparison(c)
        }
    }))
}
