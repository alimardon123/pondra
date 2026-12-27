//! `SELECT store, count(DISTINCT product), sum(price) … GROUP BY store` in one grouping, where the products are few.
//!
//! DataFusion makes the only DISTINCT of an aggregate a GROUP BY of its own, by (store, product), and a second one over it, by store:
//! two groupings, each with a step on every core and an exchange. That shares out the work where the values are many. Where they
//! are few, the counts' own table does it in one: each value has a number and a bit says whether a store has met it
//! (`distinct_counts.rs` in our copy of DataFusion, invariant 671), and a step hands on no more than the few values for each group.
use crate::optimize::weighed;
use datafusion::common::tree_node::Transformed;
use datafusion::common::Result;
use datafusion::logical_expr::expr::AggregateFunction;
use datafusion::logical_expr::{Aggregate, Expr, LogicalPlan};
use datafusion::optimizer::optimizer::ApplyOrder;
use datafusion::optimizer::{OptimizerConfig, OptimizerRule};
use std::sync::Arc;

/// The most values whose table stays in a core's cache.
const FEW: u64 = 1 << 15;

/// As many (store, product) pairs as fit in the cache too: there a GROUP BY of both is quicker yet (10 stores with 97 values each
/// over 2 million rows: 7.5 ms for 10, with 5,003 values each 27 for 16).
const CACHED: u64 = 1 << 15;

/// DataFusion's `single_distinct_aggregation_to_group_by`, but where the values are known to be few.
#[derive(Debug)]
pub struct FewValues(pub Arc<dyn OptimizerRule + Send + Sync>);

impl OptimizerRule for FewValues {
    fn name(&self) -> &str { self.0.name() }

    fn apply_order(&self) -> Option<ApplyOrder> { self.0.apply_order() }

    fn supports_rewrite(&self) -> bool { true }

    fn rewrite(&self, plan: LogicalPlan, config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        match &plan {
            LogicalPlan::Aggregate(a) if few(a, config.options().execution.target_partitions as u64) => Ok(Transformed::no(plan)),
            _ => self.0.rewrite(plan, config),
        }
    }
}

/// The DISTINCT call that `e` is, if it is one.
fn call(e: &Expr) -> Option<&AggregateFunction> {
    match e {
        Expr::Alias(a) => call(&a.expr),
        Expr::AggregateFunction(f) if f.params.distinct => Some(f),
        _ => None,
    }
}

/// Whether `a` counts few values DISTINCT beside a key, and nothing else DISTINCT, so that each of `cores` meets most pairs of a key
/// and a value more than once, and one key's values from all of them are fewer than the rows a core reads: they meet on one core.
/// (Of columns: the ones whose values the catalog counts are numbers, texts and dates, whose counts have one table for all groups.)
fn few(a: &Aggregate, cores: u64) -> bool {
    let distinct = || a.aggr_expr.iter().filter_map(call);
    if a.group_expr.is_empty() || distinct().next().is_none() || distinct().any(|f| f.func.name() != "count" || !matches!(f.params.args[..], [Expr::Column(_)])) {
        return false;
    }
    weighed(&a.input).is_some_and(|input| {
        let values = distinct().map(|f| input.of(&f.params.args[0])).try_fold(0, |most, n| Some(n?.max(most)));
        let pairs = values.zip(input.groups(&a.group_expr)).map(|(v, g)| v.saturating_mul(g));
        values.is_some_and(|v| v <= FEW && v.saturating_mul(cores * cores) <= input.rows) && pairs.is_some_and(|p| (CACHED..=input.rows).contains(&p))
    })
}

#[cfg(test)]
mod tests {
    use crate::optimize::tests::counted;
    use datafusion::common::Result;
    use datafusion::prelude::{SessionConfig, SessionContext};

    /// How many groupings `sql` has on 4 cores over a table of a million rows: `k` of 1,000 values, `few` of 50, `many` of 500,000.
    async fn groupings(sql: &str) -> Result<usize> {
        let ctx = SessionContext::new_with_config(crate::optimize::config(SessionConfig::new().with_target_partitions(4)));
        let state = datafusion::execution::SessionStateBuilder::new_from_existing(ctx.state()).with_optimizer_rules(crate::optimize::rules()).build();
        let ctx = SessionContext::new_with_state(state);
        ctx.register_table("t", counted(1_000_000, &[("k", 1000, 999), ("few", 50, 49), ("many", 500_000, 499_999)]))?;
        let plan = ctx.sql(sql).await?.into_optimized_plan()?.display_indent().to_string();
        Ok(plan.matches("Aggregate:").count())
    }

    #[tokio::test]
    async fn a_count_of_few_values_is_one_grouping() -> Result<()> {
        for (sql, steps) in [
            ("SELECT k, count(DISTINCT few) FROM t GROUP BY k", 1),
            ("SELECT k, count(DISTINCT few) AS n, sum(many), min(many) FROM t GROUP BY k", 1),
            ("SELECT k, count(DISTINCT few) FROM t WHERE many > 7 GROUP BY k", 1),
            ("SELECT k, count(DISTINCT many) FROM t GROUP BY k", 2),
            ("SELECT many, count(DISTINCT few) FROM t GROUP BY many", 2), // (nearly every pair is a new one)
            ("SELECT few AS f, count(DISTINCT k) FROM t WHERE many = 7 GROUP BY few", 2), // (a handful of rows)
            ("SELECT few, count(DISTINCT few) FROM t GROUP BY few", 2), // (2,500 pairs)
            ("SELECT k, count(DISTINCT few + many) FROM t GROUP BY k", 2), // (nothing says how many)
            ("SELECT k, count(DISTINCT CAST(few AS BOOLEAN)) FROM t GROUP BY k", 2), // (a hash table for each group)
            ("SELECT k, sum(DISTINCT few) FROM t GROUP BY k", 2),
            ("SELECT k, count(DISTINCT few) FROM (SELECT k, many AS few FROM t WHERE k <> 3) GROUP BY k", 2), // (many, by another name)
            ("SELECT k, count(DISTINCT many) FROM (SELECT k, few AS many FROM t WHERE k <> 3) GROUP BY k", 1),
            ("SELECT count(DISTINCT few) FROM t", 2),
            ("SELECT DISTINCT k, few FROM t", 1),
        ] {
            assert_eq!(groupings(sql).await?, steps, "{sql}");
        }
        Ok(())
    }
}
