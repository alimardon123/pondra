//! A condition that stays over the step it stands over. DataFusion's `push_down_filter` takes a condition below a step that hands
//! on every column it names, so one that names none goes below any step. Two kinds of them must not:
//!
//! - One over an aggregate that gives a row where it reads none: with no GROUP BY, or a ROLLUP's, a CUBE's or a GROUPING SETS'.
//!   `SELECT count(*) FROM t HAVING count(*) = 1 AND count(*) = 2` is never true, which left the count no rows to count, and it
//!   gave 0 where Postgres gives no row; a condition on a subquery alone went the same way. All that such a step's conditions
//!   can name is what it works out, so none goes below it.
//! - One that draws a value for each row (`random() < 0.1`). Below a join it was drawn for the rows of one side, and kept or
//!   dropped all the pairs of each together; below a GROUP BY or a window for the rows they read, so a sample of groups counted
//!   too few in every group; below a DISTINCT once for each copy of a row. Only a step that hands on its rows one for one lets
//!   it by.
//!
//! The physical plan's own pushdown (`FilterPushdown`) takes neither.
use datafusion::common::tree_node::Transformed;
use datafusion::common::Result;
use datafusion::logical_expr::utils::{conjunction, split_conjunction_owned};
use datafusion::logical_expr::{Expr, Filter, LogicalPlan};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use std::sync::Arc;

/// `push_down_filter`, told of neither kind.
#[derive(Debug)]
pub(crate) struct Stays(pub(crate) Arc<dyn OptimizerRule + Send + Sync>);

impl OptimizerRule for Stays {
    fn name(&self) -> &str { self.0.name() }
    fn supports_rewrite(&self) -> bool { true }
    fn apply_order(&self) -> Option<ApplyOrder> { self.0.apply_order() }
    fn rewrite(&self, plan: LogicalPlan, config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        let under = under(&plan);
        if gives_a_row_of_none(under) {
            return Ok(Transformed::no(plan));
        }
        let pairs = matches!(under, LogicalPlan::Join(j) if j.filter.as_ref().is_some_and(Expr::is_volatile));
        if !pairs && (one_for_one(under) || !draws(&plan)) {
            return self.0.rewrite(plan, config);
        }
        let (mut conditions, mut step) = (vec![], plan);
        while let LogicalPlan::Filter(f) = step {
            conditions.splice(0..0, split_conjunction_owned(f.predicate)); // (the lowest first, as they are asked)
            step = Arc::unwrap_or_clone(f.input);
        }
        let mut drawn = vec![];
        if let LogicalPlan::Join(j) = &mut step {
            let on;
            (drawn, on) = apart(j.filter.take().map(split_conjunction_owned).unwrap_or_default());
            j.filter = conjunction(on);
        }
        let (over, rest) = apart(conditions);
        let below = match conjunction(rest) {
            Some(rest) => self.0.rewrite(LogicalPlan::Filter(Filter::try_new(rest, Arc::new(step))?), config)?,
            None if matches!(step, LogicalPlan::Join(_)) => self.0.rewrite(step, config)?,
            None => Transformed::no(step),
        };
        below.map_data(|p| {
            let p = paired(p, drawn)?;
            Ok(match conjunction(over) {
                Some(over) => LogicalPlan::Filter(Filter::try_new(over, Arc::new(p))?),
                None => p,
            })
        })
    }
}

/// What the filters at the top of `plan` stand over; `plan` itself where it is none.
fn under(plan: &LogicalPlan) -> &LogicalPlan {
    match plan {
        LogicalPlan::Filter(f) => under(&f.input),
        step => step,
    }
}

/// Does one of the filters at the top of `plan` draw a value for each row?
fn draws(plan: &LogicalPlan) -> bool { matches!(plan, LogicalPlan::Filter(f) if f.predicate.is_volatile() || draws(&f.input)) }

fn gives_a_row_of_none(step: &LogicalPlan) -> bool { matches!(step, LogicalPlan::Aggregate(a) if a.group_expr.is_empty() || a.group_expr.iter().any(|g| matches!(g, Expr::GroupingSet(_)))) }

/// Does each row `step` gives come from one it reads, and each it reads give one? (A LIMIT's filter stays over it anyway.)
fn one_for_one(step: &LogicalPlan) -> bool {
    matches!(step, LogicalPlan::Projection(_) | LogicalPlan::SubqueryAlias(_) | LogicalPlan::TableScan(_) | LogicalPlan::Union(_) | LogicalPlan::Sort(_) | LogicalPlan::Repartition(_) | LogicalPlan::Limit(_))
}

/// The conditions that draw a value for each row, and the rest.
fn apart(conditions: Vec<Expr>) -> (Vec<Expr>, Vec<Expr>) { conditions.into_iter().partition(Expr::is_volatile) }

/// `plan`, a join or what its rule left over it, with `drawn` among the join's conditions again.
fn paired(plan: LogicalPlan, drawn: Vec<Expr>) -> Result<LogicalPlan> {
    match plan {
        p if drawn.is_empty() => Ok(p),
        LogicalPlan::Join(mut j) => {
            j.filter = conjunction(j.filter.into_iter().chain(drawn));
            Ok(LogicalPlan::Join(j))
        }
        LogicalPlan::Filter(f) => Ok(LogicalPlan::Filter(Filter::try_new(f.predicate, Arc::new(paired(Arc::unwrap_or_clone(f.input), drawn)?))?)),
        p => datafusion::common::internal_err!("a join's filters left no join: {}", p.display()),
    }
}
