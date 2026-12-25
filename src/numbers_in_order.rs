//! The rows of an ORDER BY are numbered in its order (`numbers_in_turn.rs`, whose `nextval` stands above the sort). To
//! DataFusion no step above that sort asks for an order, so it plans the sort away, or deals its rows out over many parts,
//! each numbered as they come. So the steps from the one that numbers down to the sort are one operator, `InOrder`: it asks
//! for its rows sorted and in one part, and runs the steps over them itself. How the rows are sorted stays DataFusion's:
//! in parts put together again, or the first few that a LIMIT keeps.
//!
//! And an asynchronous call that a step's expressions make twice is made once (`made_once`): DataFusion makes both and reads
//! the first one's answers for each, so a row's numbers were taken twice, and a call that costs money was paid twice.

use crate::numbers_in_turn::NUMBERS;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNodeRecursion};
use datafusion::common::{internal_err, Result};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::{EquivalenceProperties, LexOrdering, OrderingRequirements, ScalarFunctionExpr};
use datafusion::physical_expr::async_scalar_function::AsyncFuncExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::projection::ProjectionExpr;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::async_func::AsyncFuncExec;
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, Distribution, ExecutionPlan, ExecutionPlanProperties, Partitioning, PhysicalExpr, PlanProperties, ReplaceChildrenOptions, SendableRecordBatchStream,
};
use std::sync::Arc;

/// The asynchronous calls `plan` makes itself.
fn calls(plan: &Arc<dyn ExecutionPlan>) -> Vec<Arc<AsyncFuncExpr>> {
    let mut calls = vec![];
    if plan.is::<AsyncFuncExec>() {
        let _ = plan.apply_expressions(&mut |e| {
            calls.extend(e.downcast_ref::<AsyncFuncExpr>().cloned().map(Arc::new));
            Ok(TreeNodeRecursion::Continue)
        });
    }
    calls
}

/// Whether `plan` runs a sequence's calls.
pub(crate) fn numbers(plan: &Arc<dyn ExecutionPlan>) -> bool {
    calls(plan).iter().any(|c| c.func.downcast_ref::<ScalarFunctionExpr>().is_some_and(|f| matches!(f.fun().name(), "nextval" | NUMBERS)))
}

/// A step of asynchronous calls with each made once, its columns as they were: the step above reads the first of two equal
/// calls for both (DataFusion's `AsyncMapper::map_expr`).
fn made_once(plan: Arc<dyn ExecutionPlan>) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    let calls = calls(&plan);
    let (mut once, mut reads): (Vec<Arc<AsyncFuncExpr>>, Vec<usize>) = (vec![], vec![]);
    for c in &calls {
        reads.push(once.iter().position(|o| o.func.eq(&c.func)).unwrap_or_else(|| {
            once.push(c.clone());
            once.len() - 1
        }));
    }
    let Some(input) = plan.children().first().copied().filter(|_| once.len() < calls.len()) else { return Ok(Transformed::no(plan)) };
    let below = input.schema().fields().len();
    let step = Arc::new(AsyncFuncExec::try_new(once, input.clone())?);
    let (schema, was) = (step.schema(), plan.schema());
    let columns = (0..below).chain(reads.into_iter().map(|at| below + at)).zip(was.fields()).map(|(at, f)| ProjectionExpr { expr: Arc::new(Column::new(schema.field(at).name(), at)), alias: f.name().clone() });
    Ok(Transformed::yes(Arc::new(ProjectionExec::try_new(columns.collect::<Vec<_>>(), step)?)))
}

/// The steps from `plan`, which numbers its rows, down to the sort under it, and the sort; None where another operator
/// stands between, whose rows come in no order anyone asked for.
fn over_a_sort(plan: &Arc<dyn ExecutionPlan>) -> Option<(Vec<Arc<dyn ExecutionPlan>>, LexOrdering, Arc<dyn ExecutionPlan>)> {
    let (mut steps, mut at) = (vec![plan.clone()], plan.children().first().copied()?);
    loop {
        if let Some(sort) = at.downcast_ref::<SortExec>() {
            return (at.output_partitioning().partition_count() == 1).then(|| (steps, sort.expr().clone(), at.clone()));
        }
        let through = at.downcast_ref::<ProjectionExec>().is_some() || at.downcast_ref::<AsyncFuncExec>().is_some() || at.downcast_ref::<GlobalLimitExec>().is_some();
        if !through {
            return None;
        }
        steps.push(at.clone());
        at = at.children().first().copied()?;
    }
}

/// The steps that number rows, run over them in the order of `order` (the module's doc).
#[derive(Debug)]
struct InOrder {
    steps: Vec<Arc<dyn ExecutionPlan>>, // (the last to run first)
    order: LexOrdering,
    input: Arc<dyn ExecutionPlan>,
    properties: Arc<PlanProperties>,
}

impl InOrder {
    fn over(steps: Vec<Arc<dyn ExecutionPlan>>, order: LexOrdering, input: Arc<dyn ExecutionPlan>) -> Self {
        let alike = EquivalenceProperties::new(steps[0].schema());
        let properties = PlanProperties::new(alike, Partitioning::UnknownPartitioning(1), input.pipeline_behavior(), input.boundedness());
        InOrder { steps, order, input, properties: Arc::new(properties) }
    }
}

impl DisplayAs for InOrder {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "InOrder: order=[{}]", self.order)?;
        for s in &self.steps {
            write!(f, ", ")?;
            s.fmt_as(t, f)?;
        }
        Ok(())
    }
}

impl ExecutionPlan for InOrder {
    fn name(&self) -> &str {
        "InOrder"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![Distribution::SinglePartition]
    }

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        vec![Some(OrderingRequirements::from(self.order.clone()))]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn apply_expressions(&self, f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
        for s in &self.steps {
            if s.apply_expressions(f)? == TreeNodeRecursion::Stop {
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        match <[_; 1]>::try_from(children) {
            Ok([input]) => Ok(Arc::new(InOrder::over(self.steps.clone(), self.order.clone(), input))),
            Err(c) => internal_err!("InOrder has one input, not {}", c.len()),
        }
    }

    fn execute(&self, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let steps = self.steps.iter().rev().try_fold(self.input.clone(), |input, step| step.clone().replace_children(vec![input], ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute)))?;
        steps.execute(partition, context)
    }
}

/// Each step that numbers rows sorted below it runs over them in that order, and makes each of its calls once (the
/// module's doc).
#[derive(Debug)]
pub struct NumbersInOrder;

impl crate::optimize::PhysicalLooks for NumbersInOrder {
    fn looks(&self, plan: &Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> bool {
        crate::optimize::any_exec(plan, &mut |p| p.is::<AsyncFuncExec>())
    }
}

impl PhysicalOptimizerRule for NumbersInOrder {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        // (from the top: the projections over the numbers' step, which read them, run with it)
        crate::optimize::execs_down(crate::optimize::execs_up(plan, &mut made_once)?.data, &mut |p| {
            let mut at = &p;
            while let Some(read) = at.downcast_ref::<ProjectionExec>() {
                at = read.input();
            }
            Ok(match numbers(at).then(|| over_a_sort(&p)).flatten() {
                Some((steps, order, sorted)) => Transformed::yes(Arc::new(InOrder::over(steps, order, sorted)) as Arc<dyn ExecutionPlan>),
                None => Transformed::no(p),
            })
        })
        .data()
    }

    fn name(&self) -> &str {
        "numbers_in_order"
    }

    fn schema_check(&self) -> bool {
        true
    }
}
