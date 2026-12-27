//! The condition a sort-merge join asks beside its keys. DataFusion 55.1 reads it from other columns than it names, or passes over
//! it (12-26). Its sort-merge joins are those of a session with `prefer_hash_join` off: a query run again because it ran out of
//! memory (`frugal`), so the same statement answered otherwise once memory was short.
//!
//! - A projection over such a join goes below it (`ProjectionPushdown`) and the condition goes on by the places its columns had:
//!   `SELECT a.id, a.v, b.id, b.w FROM a JOIN b ON a.id = b.id AND a.x < b.p` compared `a.v` with `b.w`, or failed. Here it stays
//!   over the join, which costs next to nothing: the join's inputs hold only what it and the condition read (`around`).
//! - The join gives a condition the left input's columns and then the right's, in whatever order it names them. The planner names
//!   them so, but a join whose sides were turned doesn't (`frugal::SpillingJoins` makes a merge join of it).
//! - A condition that reads no column (`random() < 0.5`) is passed over, and every pair kept.

use crate::optimize::{any_exec, execs_down, execs_up, values_up};
use datafusion::arrow::datatypes::Schema;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult};
use datafusion::common::{JoinSide, Result};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::execution_plan::replace_children_if_necessary;
use datafusion::physical_plan::joins::utils::{ColumnIndex, JoinFilter};
use datafusion::physical_plan::joins::SortMergeJoinExec;
use datafusion::physical_plan::ExecutionPlan;
use std::sync::Arc;

/// `rule` over the parts of `plan` above and below its merge joins that ask a condition, and nothing moved through one.
pub(crate) fn around(rule: &dyn PhysicalOptimizerRule, plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
    let asks = |p: &Arc<dyn ExecutionPlan>| p.downcast_ref::<SortMergeJoinExec>().is_some_and(|j| j.filter().is_some());
    if config.optimizer.prefer_hash_join || !any_exec(&plan, &mut |p| asks(p)) {
        return rule.optimize(plan, config);
    }
    let apart = execs_down(plan, &mut |p| {
        if !asks(&p) {
            return Ok(Transformed::no(p));
        }
        let below = p.children().into_iter().map(|c| around(rule, c.clone(), config)).collect::<Result<Vec<_>>>()?;
        Ok(Transformed::yes(crate::cut_first::one_step(replace_children_if_necessary(p, below)?)))
    });
    crate::cut_first::opened(rule.optimize(apart.data()?, config)?)
}

/// Each merge join's condition as the join reads it (`straight`).
#[derive(Debug)]
pub(crate) struct Conditions;

impl PhysicalOptimizerRule for Conditions {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        if config.optimizer.prefer_hash_join {
            return Ok(plan);
        }
        execs_up(plan, &mut |p| {
            let Some(j) = p.downcast_ref::<SortMergeJoinExec>() else { return Ok(Transformed::no(p)) };
            let Some(filter) = j.filter().as_ref().map(|f| straight(f, &j.left().schema())).transpose()?.flatten() else { return Ok(Transformed::no(p)) };
            let (left, right, on) = (j.left().clone(), j.right().clone(), j.on().to_vec());
            Ok(Transformed::yes(Arc::new(SortMergeJoinExec::try_new(left, right, on, Some(filter), j.join_type(), j.sort_options().to_vec(), j.null_equality())?)))
        })
        .data()
    }

    fn name(&self) -> &str { "merge_join_conditions" }

    fn schema_check(&self) -> bool { true }
}

/// `filter` reading at least one column, and those of the join's `left` input first; None where it does.
fn straight(filter: &JoinFilter, left: &Schema) -> Result<Option<JoinFilter>> {
    let read = filter.column_indices();
    if read.is_empty() {
        let first = ColumnIndex { index: 0, side: JoinSide::Left };
        return Ok(Some(JoinFilter::new(filter.expression().clone(), vec![first], Arc::new(left.project(&[0])?))));
    }
    let right = |i: &usize| read[*i].side == JoinSide::Right;
    let mut order: Vec<usize> = (0..read.len()).collect();
    if order.is_sorted_by_key(right) {
        return Ok(None);
    }
    order.sort_by_key(right);
    let moved = values_up(filter.expression().clone(), &mut |e| {
        let Some(c) = e.downcast_ref::<Column>() else { return Ok(Transformed::no(e)) };
        let to = order.iter().position(|i| *i == c.index()).unwrap_or(c.index());
        Ok(Transformed::yes(Arc::new(Column::new(c.name(), to))))
    });
    Ok(Some(JoinFilter::new(moved.data()?, order.iter().map(|i| read[*i].clone()).collect(), Arc::new(filter.schema().project(&order)?))))
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use std::sync::Arc;

    /// A join run again because memory ran out answers as it does while there is room, on one core (whose merge joins are made of
    /// hash joins with their sides turned) and on four.
    #[tokio::test]
    async fn a_merge_joins_condition_reads_the_columns_it_names() {
        for cores in [1, 4] {
            let made = || crate::engine::session(SessionConfig::new().with_target_partitions(cores), Arc::new(RuntimeEnv::default()));
            let (plain, frugal) = (made(), made());
            crate::query::frugal(&frugal);
            for ctx in [&plain, &frugal] {
                for sql in [
                    "CREATE TABLE a AS SELECT i % 50 AS id, i AS x, 1000 - i AS y, i * 10 AS v FROM generate_series(1, 1000) AS s(i)",
                    "CREATE TABLE b AS SELECT i % 5 AS id, i * 90 AS p, 7 AS q, i * 100 AS w FROM generate_series(1, 10) AS s(i)",
                ] {
                    ctx.sql(sql).await.unwrap().collect().await.unwrap();
                }
            }
            for kind in ["JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"] {
                for (list, on) in [
                    ("a.id, a.v, b.id AS bid, b.w", "a.x < b.p"), // (what the condition reads isn't shown)
                    ("a.v, a.id, b.w, b.id AS bid", "a.x + b.q > b.p"),
                    ("b.w, a.x, a.id, b.id AS bid", "b.p > a.y"),
                    ("a.y, a.id, a.x, b.p, b.id AS bid", "a.x < b.p AND a.y > b.q"),
                    ("count(*), sum(a.v), sum(b.w), sum(b.q)", "a.x < b.p"),
                    ("count(b.id) BETWEEN 1 AND 199", "random() < 0.5"),
                ] {
                    let sql = format!("SELECT {list} FROM a {kind} b ON a.id = b.id AND {on} ORDER BY 1, 2, 3, 4").replace("0.5 ORDER BY 1, 2, 3, 4", "0.5");
                    let answer = async |ctx: &SessionContext| pretty_format_batches(&ctx.sql(&sql).await.unwrap().collect().await.unwrap()).unwrap().to_string();
                    let plan = pretty_format_batches(&frugal.sql(&format!("EXPLAIN {sql}")).await.unwrap().collect().await.unwrap()).unwrap().to_string();
                    assert!(plan.contains("SortMergeJoin"), "{cores}: {sql}: {plan}");
                    let (want, got) = (answer(&plain).await, answer(&frugal).await);
                    assert!(want == got, "{cores}: {sql}\n{}\n{}", &want[..want.len().min(900)], &got[..got.len().min(900)]);
                }
            }
        }
    }
}
