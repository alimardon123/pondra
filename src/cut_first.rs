//! The rows of a LIMIT and an OFFSET are cut before another order sorts them. DataFusion places a sort as far down as an order is
//! kept (`EnsureRequirements`), and a limit keeps its input's: so the sort of `SELECT * FROM (SELECT * FROM t ORDER BY a OFFSET
//! 6) q ORDER BY b` went below the OFFSET, which then left out the first six by `b`; and `LIMIT 3 OFFSET 6` lost rows, as the
//! sort was given the three for a count of its own (55.1, 12-26). A window's or a merge's order went down the same way.
//!
//! The rule also takes a sort away whose order doesn't show over it, `SELECT a FROM t ORDER BY b OFFSET 6`: any six rows were
//! left out then. (So does a step over one that doesn't show it, below the limit: `over_sort` leaves it neither.)
//!
//! So what a limit cuts by an order that doesn't show is planned by itself, and so is a limit below a step that asks for an
//! order: the rule sees each as one step with nothing below.

use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNodeRecursion};
use datafusion::common::Result;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_optimizer::output_requirements::OutputRequirementExec;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::execution_plan::replace_children_if_necessary;
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::statistics::StatisticsContext;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PhysicalExpr, PlanProperties, Statistics, StatisticsArgs};
use std::sync::Arc;

/// `plan` as `rule`, which places the sorts, makes it: each limit below an order asked for by itself, and then what is over it.
pub(crate) fn placed(rule: &dyn PhysicalOptimizerRule, plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
    let apart = held(rule, plan, config, false)?;
    let placed = rule.optimize(apart.data, config)?;
    if !apart.transformed {
        return Ok(placed);
    }
    crate::optimize::execs_up(placed, &mut |p| {
        let cut = p.downcast_ref::<CutExec>().map(|c| c.0.clone());
        Ok(cut.map_or_else(|| Transformed::no(p), Transformed::yes))
    })
    .data()
}

/// `plan` with each limit below a step that asks for an order (`asked`: one over `plan` does), and the rows of one that are sorted
/// by a column they don't show, placed and held as one step.
fn held(rule: &dyn PhysicalOptimizerRule, plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions, asked: bool) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    if plan.is::<GlobalLimitExec>() {
        if asked {
            return Ok(Transformed::yes(Arc::new(CutExec(placed(rule, plan, config)?))));
        }
        let rows = plan.children()[0].clone();
        if rows.output_ordering().is_none() && sorted(&rows) {
            let rows = Arc::new(CutExec(over_sort(rule, rows, config)?));
            return replace_children_if_necessary(plan, vec![rows]).map(Transformed::yes);
        }
    }
    // (the statement's own order is asked for by a step of its own, over a sort where it needs one)
    let asked = asked || plan.is::<SortExec>() || !plan.is::<OutputRequirementExec>() && plan.required_input_ordering().iter().any(Option::is_some);
    let mut any = false;
    let below = plan.children().into_iter().map(|c| {
        let c = held(rule, c.clone(), config, asked)?;
        any |= c.transformed;
        Ok(c.data)
    });
    let below = below.collect::<Result<Vec<_>>>()?;
    match any {
        true => replace_children_if_necessary(plan, below).map(Transformed::yes),
        false => Ok(Transformed::no(plan)),
    }
}

/// Whether a sort's rows come through to `plan` in its order, by steps that take one input and ask for no order.
fn sorted(plan: &Arc<dyn ExecutionPlan>) -> bool {
    let through = || matches!((&plan.children()[..], &plan.maintains_input_order()[..], &plan.required_input_ordering()[..]), ([c], [true], [None]) if sorted(c));
    plan.is::<SortExec>() || through()
}

/// `plan`, which a sort's rows come through to (`sorted`), over that sort placed by itself. The steps between take its one
/// partition as it comes: nobody asks for an order there, so the rule would deal the rows out and gather them in any.
fn over_sort(rule: &dyn PhysicalOptimizerRule, plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
    if plan.is::<SortExec>() {
        return placed(rule, plan, config);
    }
    let below = over_sort(rule, plan.children()[0].clone(), config)?;
    replace_children_if_necessary(plan, vec![below])
}

/// A plan whose sorts are placed, with nothing below it to whoever asks.
#[derive(Debug)]
struct CutExec(Arc<dyn ExecutionPlan>);

impl DisplayAs for CutExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result { self.0.fmt_as(t, f) }
}

impl ExecutionPlan for CutExec {
    fn name(&self) -> &str { "CutExec" }
    fn properties(&self) -> &Arc<PlanProperties> { self.0.properties() }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> { vec![] }
    fn apply_expressions(&self, _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> { Ok(TreeNodeRecursion::Continue) }
    fn with_new_children(self: Arc<Self>, _: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> { Ok(self) }
    fn execute(&self, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> { self.0.execute(partition, context) }
    fn statistics_from_inputs(&self, _: &[Arc<Statistics>], args: &StatisticsArgs) -> Result<Arc<Statistics>> { StatisticsContext::new().compute(self.0.as_ref(), args) }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use std::sync::Arc;

    async fn rows(ctx: &SessionContext, sql: &str) -> Vec<String> {
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        let row = |b: &datafusion::arrow::record_batch::RecordBatch, r| b.columns().iter().map(|c| array_value_to_string(c, r).unwrap()).collect::<Vec<_>>().join(",");
        batches.iter().flat_map(|b| (0..b.num_rows()).map(|r| row(b, r))).collect()
    }

    /// Each order over a cut one, on one core and on four; DataFusion's own session gives other rows for each: the day it gives
    /// these, the module can go.
    #[tokio::test]
    async fn rows_are_cut_by_their_own_order_and_then_sorted() {
        const N: &str = "SELECT i AS a, 10 - i AS b, i % 2 AS c FROM generate_series(1, 9) AS s(i)";
        for cores in [1, 4] {
            let config = SessionConfig::new().with_target_partitions(cores);
            let (ours, theirs) = (crate::engine::session(config.clone(), Arc::new(RuntimeEnv::default())), SessionContext::new_with_config(config));
            for (sql, want) in [
                (format!("SELECT a FROM (SELECT * FROM ({N}) n ORDER BY a OFFSET 6) q ORDER BY b"), &["9", "8", "7"][..]),
                (format!("SELECT b FROM (SELECT b FROM ({N}) n ORDER BY a OFFSET 6) q ORDER BY b"), &["1", "2", "3"]),
                (format!("SELECT count(*) FROM (SELECT a, row_number() OVER (ORDER BY b) AS r FROM (SELECT * FROM ({N}) n LIMIT 3 OFFSET 6) q) z"), &["3"]),
                (format!("SELECT a, sum(a) OVER (PARTITION BY c ORDER BY b) AS s FROM (SELECT * FROM ({N}) n ORDER BY a OFFSET 6) q ORDER BY a"), &["7,16", "8,8", "9,9"]),
                (format!("SELECT a FROM (SELECT * FROM (SELECT * FROM ({N}) n ORDER BY a OFFSET 2) p ORDER BY b OFFSET 3) q ORDER BY a"), &["3", "4", "5", "6"]),
                (format!("SELECT sum(a) FROM (SELECT a FROM ({N}) n ORDER BY b OFFSET 6) q"), &["6"]),
                (format!("SELECT a FROM (SELECT a FROM ({N}) n ORDER BY b OFFSET 6) q ORDER BY a"), &["1", "2", "3"]),
                (format!("SELECT sum(a) FROM (SELECT a FROM (SELECT a, max(b) AS b FROM ({N}) n GROUP BY a) g ORDER BY b OFFSET 6) q"), &["6"]),
                (format!("SELECT sum(x) FROM (SELECT unnest([a, a]) AS x FROM (SELECT a, max(b) AS b FROM ({N}) n GROUP BY a) g ORDER BY b OFFSET 13) q"), &["9"]),
            ] {
                assert_eq!(rows(&ours, &sql).await, want, "{cores}: {sql}");
                assert_ne!(rows(&theirs, &sql).await, want, "DataFusion answers this right now: {cores}: {sql}");
            }
        }
    }
}
