//! A hash join that builds one table for all its parts (`mode=CollectLeft`) tells its keys to the scans of its other
//! side (a dynamic filter), and DataFusion has each part wait there until every part has said the table is built. A
//! part nobody reads never says so, and the parts that are read then wait for ever: `a JOIN (SELECT … FROM small JOIN
//! big …)` where the outer join hashes both its sides in parts and one part of `a` has no rows. That part of the outer
//! join is done without a look at its other side, which it drops, and with it one part of the inner join. The query
//! hung with nothing running, by chance: whether the part had said so by then (12-22, a correlated EXISTS over a UNION).
//!
//! The wait has no use. The parts share one table, so each says the same, and the first says all there is. DataFusion
//! counts the parts it waits for by those its other side says it has: `OneReport` has such a join run over an other side
//! that says it has one (`OnePart`), where each part still reads its own. So the first part to come has the filter made,
//! and none waits for another. A join that puts out its build side's rows at the end (LEFT, LEFT SEMI, LEFT ANTI and the
//! like) counts its parts to tell the last one too, so it stays as it is; no part of one is dropped alone, since nothing
//! knows how its rows are spread over its parts, and an exchange that reads them all stands above it.
//!
//! A join that builds a table a part (`mode=Partitioned`) hears of a dropped part from DataFusion itself.

use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{internal_err, JoinType, Result};
use datafusion::execution::TaskContext;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning, PhysicalExpr, PlanProperties, SendableRecordBatchStream};
use std::sync::Arc;

/// Whether the parts of `j` wait for each other, and need not (the module's doc).
fn waits(j: &HashJoinExec) -> bool {
    *j.partition_mode() == PartitionMode::CollectLeft
        && !j.dynamic_expressions_produced().is_empty()
        && matches!(j.join_type(), JoinType::Inner | JoinType::RightSemi) // (of those that tell their keys: `on_lr_is_preserved`)
        && j.right().output_partitioning().partition_count() > 1
}

/// `join`, its parts waiting for the first one's report; None for a join whose parts don't wait, or another operator.
fn told_once(join: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let Some(j) = join.downcast_ref::<HashJoinExec>().filter(|j| waits(j)) else { return Ok(None) };
    let probe = Arc::new(OnePart::over(j.right().clone()));
    Ok(Some(j.builder().with_new_children(vec![j.left().clone(), probe])?.build_exec()?))
}

/// A join's other side that says it comes in one part, each of its parts there to be read (the module's doc). Only the
/// join that runs sees it, never what looks at a plan.
#[derive(Debug)]
struct OnePart {
    input: Arc<dyn ExecutionPlan>,
    properties: Arc<PlanProperties>,
}

impl OnePart {
    fn over(input: Arc<dyn ExecutionPlan>) -> Self {
        let properties = PlanProperties::clone(input.properties()).with_partitioning(Partitioning::UnknownPartitioning(1));
        OnePart { input, properties: Arc::new(properties) }
    }
}

impl DisplayAs for OnePart {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "OnePart")
    }
}

impl ExecutionPlan for OnePart {
    fn name(&self) -> &str {
        "OnePart"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn apply_expressions(&self, _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    // (the join looks below it for the scans that read its filter)
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        match <[_; 1]>::try_from(children) {
            Ok([input]) => Ok(Arc::new(OnePart::over(input))),
            Err(c) => internal_err!("OnePart has one input, not {}", c.len()),
        }
    }

    fn execute(&self, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        self.input.execute(partition, context)
    }
}

/// Each join whose parts wait for each other's report waits for the first one's alone (the module's doc).
#[derive(Debug)]
pub struct OneReport;

/// It changes a join whose parts wait and nothing else (`told_once`).
impl crate::optimize::PhysicalLooks for OneReport {
    fn looks(&self, plan: &Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> bool {
        crate::optimize::any_exec(plan, &mut |p| crate::shown::ShownExec::as_is(p) && p.downcast_ref::<HashJoinExec>().is_some_and(waits))
    }
}

impl PhysicalOptimizerRule for OneReport {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        crate::shown::each(plan, &|p| crate::shown::in_place(told_once, p))
    }

    fn name(&self) -> &str {
        "one_report"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int64Array, RecordBatch};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::NullEquality;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_expr::expressions::{lit, Column, DynamicFilterPhysicalExpr};
    use datafusion::physical_plan::{displayable, filter::FilterExec};
    use datafusion::prelude::SessionContext;
    use futures::TryStreamExt;
    use std::time::Duration;

    /// A table of one column of numbers, `name`, in the parts given.
    fn numbers(name: &str, parts: &[&[i64]]) -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(Schema::new(vec![Field::new(name, DataType::Int64, false)]));
        let batch = |rows: &[i64]| RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(rows.to_vec()))]).unwrap();
        let parts: Vec<Vec<RecordBatch>> = parts.iter().map(|rows| vec![batch(rows)]).collect();
        MemorySourceConfig::try_new_exec(&parts, schema.clone(), None).unwrap()
    }

    /// `left` joined to `right` on their first columns.
    fn joined(left: Arc<dyn ExecutionPlan>, right: Arc<dyn ExecutionPlan>, mode: PartitionMode, kind: JoinType) -> HashJoinExec {
        let first = |p: &Arc<dyn ExecutionPlan>| Arc::new(Column::new(p.schema().field(0).name(), 0)) as Arc<dyn PhysicalExpr>;
        let on = vec![(first(&left), first(&right))];
        HashJoinExec::try_new(left, right, on, None, &kind, None, mode, NullEquality::NullEqualsNothing, false).unwrap()
    }

    /// `a JOIN (small JOIN big)`, both sides of the outer join in two parts and `a`'s first with no rows; the inner join
    /// builds one table and tells its keys to `big`'s scan.
    fn plan(kind: JoinType) -> Arc<dyn ExecutionPlan> {
        let keys = Arc::new(DynamicFilterPhysicalExpr::new(vec![Arc::new(Column::new("b", 0))], lit(true)));
        let big = Arc::new(FilterExec::try_new(keys.clone(), numbers("b", &[&[2, 4], &[1, 3]])).unwrap());
        let inner = joined(numbers("s", &[&[1, 2, 3]]), big, PartitionMode::CollectLeft, kind).with_dynamic_filter_expr(keys).unwrap();
        Arc::new(joined(numbers("a", &[&[], &[1, 3]]), Arc::new(inner), PartitionMode::Partitioned, JoinType::Inner))
    }

    /// The plan's parts read one after another, each dropped once it's done, or None where one is still waiting after `within`.
    async fn rows(plan: &Arc<dyn ExecutionPlan>, within: Duration) -> Option<usize> {
        let ctx = SessionContext::new().task_ctx();
        let parts: Vec<_> = (0..2).map(|i| plan.execute(i, ctx.clone()).unwrap()).collect();
        let mut n = 0;
        for part in parts {
            let batches: Vec<RecordBatch> = tokio::time::timeout(within, part.try_collect()).await.ok()?.unwrap();
            n += batches.iter().map(|b| b.num_rows()).sum::<usize>();
        }
        Some(n)
    }

    /// A part of the outer join with nothing to join drops its part of the inner one, and the part that has rows doesn't
    /// wait for it. DataFusion's own join does wait: the day the first assertion fails, this rule can go.
    #[tokio::test]
    async fn no_part_waits_for_one_nobody_reads() {
        for kind in [JoinType::Inner, JoinType::RightSemi] {
            let before = plan(kind);
            assert_eq!(rows(&before, Duration::from_millis(300)).await, None, "DataFusion's join waits no more ({kind})");
            let after = OneReport.optimize(plan(kind), &ConfigOptions::default()).unwrap();
            assert_eq!(displayable(after.as_ref()).indent(true).to_string(), displayable(before.as_ref()).indent(true).to_string());
            assert_eq!(rows(&after, Duration::from_secs(30)).await, Some(2), "{kind}");
        }
    }

    /// A join that counts its parts for its build side's rows, one that tells no keys, and one over a
    /// single part are left as they are; a join is changed once; and a fresh run's join (a recursive query's next round)
    /// starts with no table of the last one's.
    #[tokio::test]
    async fn only_a_join_whose_parts_need_not_wait() {
        let config = ConfigOptions::default();
        let same = |p: Arc<dyn ExecutionPlan>| Arc::ptr_eq(&OneReport.optimize(p.clone(), &config).unwrap(), &p);
        let told = |parts: &[&[i64]], kind| {
            let keys = Arc::new(DynamicFilterPhysicalExpr::new(vec![Arc::new(Column::new("b", 0))], lit(true)));
            Arc::new(joined(numbers("s", &[&[1]]), numbers("b", parts), PartitionMode::CollectLeft, kind).with_dynamic_filter_expr(keys).unwrap()) as Arc<dyn ExecutionPlan>
        };
        for kind in [JoinType::Left, JoinType::LeftSemi, JoinType::LeftAnti, JoinType::LeftMark, JoinType::Right, JoinType::RightAnti] {
            assert!(same(told(&[&[1], &[2]], kind)), "{kind}");
        }
        assert!(same(told(&[&[1]], JoinType::Inner)));
        assert!(same(Arc::new(joined(numbers("s", &[&[1]]), numbers("b", &[&[1], &[2]]), PartitionMode::CollectLeft, JoinType::Inner))));
        let changed = OneReport.optimize(told(&[&[1], &[2]], JoinType::Inner), &config).unwrap();
        assert!(crate::shown::ShownExec::is(&changed).is_some() && same(changed.clone()));
        assert_eq!(changed.properties().output_partitioning().partition_count(), 2);
        assert_eq!(rows(&changed, Duration::from_secs(30)).await, Some(1));
        // (a join that already says less of its rows runs as it is, so it is changed too, and the look sees it)
        #[derive(Debug)]
        struct Less(Arc<PlanProperties>);
        impl crate::shown::Runs for Less {
            fn again(&self, _: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn crate::shown::Runs>>> {
                Ok(Some(Arc::new(Less(self.0.clone()))))
            }
            fn execute(&self, shown: &Arc<dyn ExecutionPlan>, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
                shown.execute(partition, context)
            }
            fn metrics(&self) -> Option<datafusion::physical_plan::metrics::MetricsSet> {
                None
            }
            fn properties(&self) -> Option<&Arc<PlanProperties>> {
                Some(&self.0)
            }
        }
        let bare = told(&[&[1], &[2]], JoinType::Inner);
        let less = crate::shown::ShownExec::over(bare.clone(), Some(Arc::new(Less(bare.properties().clone()))));
        let rule = crate::optimize::PhysicalLooked(Arc::new(OneReport));
        let changed_too = rule.optimize(less.clone(), &config).unwrap();
        assert!(!Arc::ptr_eq(&changed_too, &less) && Arc::ptr_eq(&rule.optimize(changed_too.clone(), &config).unwrap(), &changed_too));
        let again = changed.reset_state().unwrap();
        assert_eq!(rows(&again, Duration::from_secs(30)).await, Some(1));
    }
}
