//! An operator that runs another way than the one it was made from, and is that one to everything that looks at a plan:
//! its downcasts (`downcast_delegate`), its name, its text in EXPLAIN, its properties, its children, its estimates. So a
//! rule that finds a better way to run a filter (`in_turn`), an aggregate (`few_groups`) or a join (`one_report`) says
//! only how it runs (`Runs`), and what other rules, the spread steps and EXPLAIN read stays DataFusion's own operator. One
//! that says too much of its own rows says less this way too (`Runs::properties`: `true_orders`).
//! These rules run last, where the operators are where they will run (that of `true_orders` before the sorts are placed). What changes one afterwards (new children, a
//! limit, a filter offered from above within a spread step) changes the operator shown, and how it runs is asked again.

use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNodeRecursion};
use datafusion::common::Result;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::OrderingRequirements;
use datafusion::physical_plan::execution_plan::CardinalityEffect;
use datafusion::physical_plan::filter_pushdown::{ChildPushdownResult, FilterDescription, FilterPushdownPhase, FilterPushdownPropagation};
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::{
    ChildStats, ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, InputDistributionRequirements, PhysicalExpr, PlanProperties,
    ReplaceChildrenOptions, SendableRecordBatchStream, Statistics, StatisticsArgs,
};
use std::any::Any;
use std::fmt::Debug;
use std::sync::Arc;

/// How an operator runs.
pub trait Runs: Any + Debug + Send + Sync {
    /// How `plan`, the same operator changed, runs this way; None where it runs as it is.
    fn again(&self, plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn Runs>>>;

    /// The same, where only its inputs changed and each says of its rows what the one before it did.
    fn over_alike(&self, plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn Runs>>> {
        self.again(plan)
    }

    /// The same, for a fresh run of it.
    fn reset(&self, plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn Runs>>> {
        self.again(plan)
    }

    /// A part of what `shown`, the operator, puts out.
    fn execute(&self, shown: &Arc<dyn ExecutionPlan>, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream>;

    fn metrics(&self) -> Option<MetricsSet>;

    /// What is so of the rows it puts out, where the operator's own word isn't.
    fn properties(&self) -> Option<&Arc<PlanProperties>> {
        None
    }
}

/// Another plan to run in an operator's place, over the same children; None where the operator runs as it is.
pub type InPlace = fn(&Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn ExecutionPlan>>>;

/// An operator run as the plan `by` makes of it.
#[derive(Debug)]
struct Plan {
    runs: Arc<dyn ExecutionPlan>,
    by: InPlace,
}

/// How `plan` runs as the plan `by` makes of it.
pub fn in_place(by: InPlace, plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn Runs>>> {
    Ok(by(plan)?.map(|runs| Arc::new(Plan { runs, by }) as _))
}

impl Runs for Plan {
    fn again(&self, plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn Runs>>> {
        in_place(self.by, plan)
    }

    fn execute(&self, _: &Arc<dyn ExecutionPlan>, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        self.runs.execute(partition, context)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        self.runs.metrics()
    }
}

/// An operator shown as itself and run another way (the module's doc).
#[derive(Debug)]
pub struct ShownExec {
    shown: Arc<dyn ExecutionPlan>,
    runs: Arc<dyn Runs>,
}

impl ShownExec {
    /// `shown`, run as `runs` says; itself where that is None.
    pub fn over(shown: Arc<dyn ExecutionPlan>, runs: Option<Arc<dyn Runs>>) -> Arc<dyn ExecutionPlan> {
        match runs {
            Some(runs) => Arc::new(ShownExec { shown, runs }),
            None => shown,
        }
    }

    /// `plan` as one of these, where it is one.
    pub fn is(plan: &Arc<dyn ExecutionPlan>) -> Option<&ShownExec> {
        (plan.as_ref() as &dyn Any).downcast_ref()
    }

    /// Whether `plan` runs as it is, so another way may be found for it: it is none of these, or one that only says less of
    /// its rows.
    pub fn as_is(plan: &Arc<dyn ExecutionPlan>) -> bool { ShownExec::is(plan).is_none_or(|s| s.runs.properties().is_some()) }

    /// Whether it runs as a `T` says.
    pub fn runs_as<T: Runs>(&self) -> bool { (self.runs.as_ref() as &dyn Any).is::<T>() }

    /// The operator changed to `shown`, run this way again where it can.
    fn again(&self, shown: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        let runs = self.runs.again(&shown)?;
        Ok(ShownExec::over(shown, runs))
    }
}

/// `plan` with each operator `how` finds another way for run that way; one that already runs another way stays.
pub fn each(plan: Arc<dyn ExecutionPlan>, how: &dyn Fn(&Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn Runs>>>) -> Result<Arc<dyn ExecutionPlan>> {
    crate::optimize::execs_up(plan, &mut |p| {
        let runs = if ShownExec::as_is(&p) { how(&p)? } else { None };
        Ok(match runs {
            Some(_) => Transformed::yes(ShownExec::over(p, runs)),
            None => Transformed::no(p),
        })
    })
    .data()
}

impl DisplayAs for ShownExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        self.shown.fmt_as(t, f)
    }
}

impl ExecutionPlan for ShownExec {
    fn name(&self) -> &str {
        self.shown.name()
    }

    fn downcast_delegate(&self) -> Option<&dyn ExecutionPlan> {
        Some(self.shown.as_ref())
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.runs.properties().unwrap_or_else(|| self.shown.properties())
    }

    fn dynamic_expressions_produced(&self) -> Vec<Arc<dyn PhysicalExpr>> {
        self.shown.dynamic_expressions_produced()
    }

    fn apply_expressions(&self, f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
        self.shown.apply_expressions(f)
    }

    fn input_distribution_requirements(&self) -> InputDistributionRequirements {
        self.shown.input_distribution_requirements()
    }

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        self.shown.required_input_ordering()
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        self.shown.maintains_input_order()
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        self.shown.benefits_from_input_partitioning()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.shown.children()
    }

    /// (Inputs that say what those before did leave what this says as it is: worked out again, it would be for every step
    /// above too, at each rule that changes a scan.)
    fn replace_children(self: Arc<Self>, children: Vec<Arc<dyn ExecutionPlan>>, options: ReplaceChildrenOptions) -> Result<Arc<dyn ExecutionPlan>> {
        let alike = options.children_properties == ChildrenPropertiesMode::Keep;
        let shown = self.shown.clone().replace_children(children, options)?;
        let runs = if alike { self.runs.over_alike(&shown)? } else { self.runs.again(&shown)? };
        Ok(ShownExec::over(shown, runs))
    }

    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(children, ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute))
    }

    /// A fresh run's operator (a recursive query's next round): what the last run left in it is gone, as its own
    /// `reset_state` says (a join's table of its build side).
    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        let shown = self.shown.clone().reset_state()?;
        let runs = self.runs.reset(&shown)?;
        Ok(ShownExec::over(shown, runs))
    }

    /// (The table a recursive query's rows are in, given to the step that reads them.)
    fn with_new_state(&self, state: Arc<dyn Any + Send + Sync>) -> Option<Arc<dyn ExecutionPlan>> {
        self.again(self.shown.with_new_state(state)?).ok()
    }

    fn execute(&self, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        self.runs.execute(&self.shown, partition, context)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        self.runs.metrics()
    }

    #[allow(deprecated)]
    fn partition_statistics(&self, partition: Option<usize>) -> Result<Arc<Statistics>> {
        self.shown.partition_statistics(partition)
    }

    fn statistics_from_inputs(&self, input_stats: &[Arc<Statistics>], args: &StatisticsArgs) -> Result<Arc<Statistics>> {
        self.shown.statistics_from_inputs(input_stats, args)
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        self.shown.child_stats_requests(partition)
    }

    fn supports_limit_pushdown(&self) -> bool {
        self.shown.supports_limit_pushdown()
    }

    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        self.again(self.shown.with_fetch(limit)?).ok()
    }

    fn fetch(&self) -> Option<usize> {
        self.shown.fetch()
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        self.shown.cardinality_effect()
    }

    fn repartitioned(&self, target_partitions: usize, config: &ConfigOptions) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        self.shown.repartitioned(target_partitions, config)?.map(|p| self.again(p)).transpose()
    }

    fn try_swapping_with_projection(&self, projection: &ProjectionExec) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        self.shown.try_swapping_with_projection(projection)?.map(|p| self.again(p)).transpose()
    }

    /// A filter offered from above goes on to the scans below as through the operator shown (a join's filter within a
    /// spread step, `spmd::filtered`: DataFusion's Post pushdown, after these operators are in place), and the filters
    /// of its own as it sends them.
    fn gather_filters_for_pushdown(&self, phase: FilterPushdownPhase, parent_filters: Vec<Arc<dyn PhysicalExpr>>, config: &ConfigOptions) -> Result<FilterDescription> {
        self.shown.gather_filters_for_pushdown(phase, parent_filters, config)
    }

    /// As the operator takes what its input took; one it then makes anew runs this way again.
    fn handle_child_pushdown_result(&self, phase: FilterPushdownPhase, child_pushdown_result: ChildPushdownResult, config: &ConfigOptions) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        let mut done = self.shown.handle_child_pushdown_result(phase, child_pushdown_result, config)?;
        if let Some(node) = done.updated_node.take() {
            done.updated_node = Some(self.again(node)?);
        }
        Ok(done)
    }
}

#[cfg(test)]
impl ShownExec {
    /// The operator it is shown as (for the tests that compare the two).
    pub fn shown(&self) -> &Arc<dyn ExecutionPlan> {
        &self.shown
    }
}
