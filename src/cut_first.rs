//! Rows that come in an order, and the steps over them that nobody asks for one. DataFusion places a sort as far down as an order is
//! kept (`EnsureRequirements`), and a limit keeps its input's: so the sort of `SELECT * FROM (SELECT * FROM t ORDER BY a OFFSET
//! 6) q ORDER BY b` went below the OFFSET, which then left out the first six by `b`; and `LIMIT 3 OFFSET 6` lost rows, as the
//! sort was given the three for a count of its own (55.1, 12-26). A window's or a merge's order went down the same way.
//!
//! The rule also takes a sort away whose order doesn't show over it, `SELECT a FROM t ORDER BY b OFFSET 6`: any six rows were
//! left out then. And where a step over a sort works something out, it deals the rows out to every core and gathers them as they
//! come: `SELECT upper(name) FROM (SELECT * FROM t ORDER BY a) q` gave rows in any order once they were more than one batch.
//!
//! And a sort by `y, x` over the first rows by `y` of partitions that each come sorted by both went below their merge, which
//! still merged by `y` alone: the rows came in the order of `y` only (12-27).
//!
//! So what a limit cuts by an order that doesn't show is planned by itself, and so is a limit below a step that asks for an
//! order: the rule sees each as one step with nothing below. The steps over a sort, up to the limit or to the answer, take its
//! rows as they come (`over`).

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
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PhysicalExpr, PlanProperties, Statistics, StatisticsArgs};
use std::sync::Arc;

/// `plan` as `rule`, which places the sorts, makes it: each limit below an order asked for by itself, and then what is over it.
pub(crate) fn placed(rule: &dyn PhysicalOptimizerRule, plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
    if !said(&plan) && through(&plan, said) {
        return over(rule, plan, said, config);
    }
    let apart = held(rule, plan, config, false)?;
    let placed = rule.optimize(apart.data, config)?;
    match apart.transformed {
        true => opened(placed),
        false => Ok(placed),
    }
}

/// `plan` as one step with nothing below it, to a rule that isn't to look into it.
pub(crate) fn one_step(plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> { Arc::new(CutExec(plan)) }

/// `plan` with each such step what it was.
pub(crate) fn opened(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    crate::optimize::execs_up(plan, &mut |p| {
        let cut = p.downcast_ref::<CutExec>().map(|c| c.0.clone());
        Ok(cut.map_or_else(|| Transformed::no(p), Transformed::yes))
    })
    .data()
}

/// `plan` with each limit below a step that asks for an order (`asked`: one over `plan` does), and the rows of one that are sorted
/// by a column they don't show, placed and held as one step.
fn held(rule: &dyn PhysicalOptimizerRule, plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions, asked: bool) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    let firsts = || plan.is::<SortExec>() && plan.fetch().is_some(); // (a sort that has its LIMIT)
    if asked && (plan.is::<GlobalLimitExec>() || firsts()) {
        return Ok(Transformed::yes(one_step(placed(rule, plan, config)?)));
    }
    if plan.is::<GlobalLimitExec>() {
        let rows = plan.children()[0].clone();
        if !sort(&rows) && through(&rows, sort) {
            let rows = one_step(over(rule, rows, sort, config)?);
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

fn sort(plan: &Arc<dyn ExecutionPlan>) -> bool { plan.is::<SortExec>() }

/// Whether `plan` holds the order of the whole statement (`OutputRequirements` puts one over its sort).
fn said(plan: &Arc<dyn ExecutionPlan>) -> bool { plan.is::<OutputRequirementExec>() && plan.required_input_ordering()[0].is_some() }

/// Whether the rows of the step that `ends` come through to `plan` in their order, by steps that take one input and ask for no
/// order.
fn through(plan: &Arc<dyn ExecutionPlan>, ends: fn(&Arc<dyn ExecutionPlan>) -> bool) -> bool {
    let kept = || matches!((&plan.children()[..], &plan.maintains_input_order()[..], &plan.required_input_ordering()[..]), ([c], [true], [None]) if through(c, ends));
    ends(plan) || kept()
}

/// `plan` over the step that `ends` (`through`) placed by itself. The steps between take its one partition as it comes: nobody
/// asks for an order there, so the rule would deal the rows out and gather them in any.
fn over(rule: &dyn PhysicalOptimizerRule, plan: Arc<dyn ExecutionPlan>, ends: fn(&Arc<dyn ExecutionPlan>) -> bool, config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
    if ends(&plan) {
        return placed(rule, plan, config);
    }
    let below = over(rule, plan.children()[0].clone(), ends, config)?;
    replace_children_if_necessary(plan, vec![below])
}

/// A plan with nothing below it to whoever asks (`one_step`).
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
        let batches = ctx.sql(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}")).collect().await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        let row = |b: &datafusion::arrow::record_batch::RecordBatch, r| b.columns().iter().map(|c| array_value_to_string(c, r).unwrap()).collect::<Vec<_>>().join(",");
        batches.iter().flat_map(|b| (0..b.num_rows()).map(|r| row(b, r))).collect()
    }

    /// A statement's order holds under what is worked out over it, in batches of two rows dealt out to four cores.
    #[tokio::test]
    async fn an_order_holds_under_what_is_worked_out_over_it() {
        const N: &str = "SELECT i AS a, 100 - i AS b, i % 3 AS c FROM generate_series(1, 99) AS s(i)";
        let ctx = crate::engine::session(SessionConfig::new().with_target_partitions(4).with_batch_size(2), Arc::new(RuntimeEnv::default()));
        let by = |key: &dyn Fn(i64) -> (i64, i64)| {
            let mut all: Vec<i64> = (1..100).collect();
            all.sort_by_key(|a| key(*a));
            all.into_iter().map(|a| (a * 2).to_string()).collect::<Vec<_>>()
        };
        for (sql, want) in [
            (format!("SELECT a * 2 AS x FROM (SELECT * FROM ({N}) n ORDER BY b) q"), by(&|a| (-a, 0))),
            (format!("SELECT x + x AS x FROM (SELECT a + 0 AS x FROM (SELECT a, b, c FROM ({N}) n ORDER BY c, b) p) q"), by(&|a| (a % 3, -a))),
            (format!("SELECT a * 2 AS x FROM (SELECT * FROM ({N}) n ORDER BY b) q OFFSET 90"), by(&|a| (-a, 0))[90..].to_vec()),
            (format!("SELECT a * 2 AS x FROM (SELECT a FROM (SELECT * FROM ({N}) n ORDER BY c, b LIMIT 50) p) q"), by(&|a| (a % 3, -a))[..50].to_vec()),
        ] {
            assert_eq!(rows(&ctx, &sql).await, want, "{sql}");
        }
    }

    /// Each order over a cut one, on one core and on four; DataFusion's own session gives other rows for
    /// each but the one with a LIMIT: the day it gives these, the module can go. (It is asked on one core alone: on four, which
    /// rows it cuts depends on which core comes first, so now and then it cuts the right ones.)
    #[tokio::test]
    async fn rows_are_cut_by_their_own_order_and_then_sorted() {
        const N: &str = "SELECT i AS a, 10 - i AS b, i % 2 AS c FROM generate_series(1, 9) AS s(i)";
        let mut right = vec![];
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
            ] {
                assert_eq!(rows(&ours, &sql).await, want, "{cores}: {sql}");
                if cores == 1 && rows(&theirs, &sql).await == want {
                    right.push(sql);
                }
            }
            let twice = format!("SELECT sum(x) FROM (SELECT x FROM (SELECT unnest([a, a]) AS x, b FROM (SELECT a, max(b) AS b FROM ({N}) n GROUP BY a) g) u ORDER BY b OFFSET 13) q");
            assert_eq!(rows(&ours, &twice).await, ["9"], "{cores}: {twice}");
        }
        assert!(right.iter().all(|sql| sql.contains("LIMIT 3 OFFSET 6")), "DataFusion answers these right now: {right:#?}");
    }
}
