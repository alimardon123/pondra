//! Each group's first row, where that is all a query reads: `row_number() OVER (PARTITION BY k ORDER BY o) = 1` (each key's
//! newest row; QUALIFY's too), and `DISTINCT ON (k) … ORDER BY k, o`, which is a GROUP BY of `first_value(x ORDER BY o)`s.
//! DataFusion sorts every row by `k, o`, numbers them, and then drops all but one of each group; for the second it keeps each
//! column's own first value beside its own copy of the order.
//!
//! `FirstRowsExec` holds, for each group it has met, the one row that comes first by `o`, and hands those up once its input is
//! read. It stands twice, as a GROUP BY does: over each partition as it comes, so few rows cross the exchange, and over each
//! group's rows in one partition, for the answer. The first of the two may hand up more than it has to: where most rows are
//! groups of their own (as a partial GROUP BY's) or no memory is left, it hands up what it holds and then its input as it comes. The second
//! answers one row for each group, whatever it takes: with no memory left it sorts what it holds and the rest of its input by
//! `k, o`, which spills, and takes each group's first of that.
//!
//! Which of two rows that tie by `o` is a group's first is not settled in SQL: the one met first stays, as in a sort of one run.

use crate::optimize::{any_exec, execs_up, PhysicalLooks};
use crate::ordered_aggs::sorts_as_groups;
use datafusion::arrow::array::{ArrayRef, BooleanArray, RecordBatch, UInt32Array};
use datafusion::arrow::compute::{filter_record_batch, interleave_record_batch, take_record_batch};
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::arrow::row::{OwnedRow, RowConverter, SortField};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNodeRecursion};
use datafusion::common::stats::Precision;
use datafusion::common::{Result, ScalarValue, Statistics};
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
use datafusion::physical_expr::utils::split_conjunction;
use datafusion::physical_expr::window::StandardWindowExpr;
use datafusion::physical_expr::{Distribution, LexOrdering, PhysicalSortExpr, PhysicalSortRequirement};
use datafusion::physical_expr_common::physical_expr::is_volatile;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::group_values::{new_group_values, GroupValues};
use datafusion::physical_plan::aggregates::order::GroupOrdering;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::execution_plan::{CardinalityEffect, EmissionType};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::filter_pushdown::{ChildFilterDescription, FilterDescription, FilterPushdownPhase};
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::statistics::ChildStats;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::windows::{BoundedWindowAggExec, WindowUDFExpr};
use datafusion::physical_plan::{
    replace_children_if_necessary, DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PhysicalExpr, PlanProperties, SendableRecordBatchStream, StatisticsArgs,
};
use futures::{StreamExt, TryStreamExt};
use std::sync::Arc;

/// The least memory the sort works in that takes a group's first where no more is to be had.
const LEAST: usize = 2 << 20;

/// Plans a query that reads each group's first row alone with `FirstRowsExec` (the module's doc). Before the rule that places
/// the sorts and the exchanges, which then puts an exchange between its two steps, and a sort where the rows' order is asked for.
#[derive(Debug)]
pub(crate) struct FirstRows;

impl PhysicalLooks for FirstRows {
    fn looks(&self, plan: &Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> bool { any_exec(plan, &mut |p| numbered(p).is_some() || picked(p).is_some()) }
}

impl PhysicalOptimizerRule for FirstRows {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        execs_up(plan, &mut |p| {
            let new = match (numbered(&p), picked(&p)) {
                (Some(of), _) => Some(all_ones(Arc::clone(&p), &of)?),
                (_, Some((of, input))) => Some(picks(&p, of, input)?),
                _ => None,
            };
            Ok(match new {
                Some(new) if same_columns(&new, &p) => Transformed::yes(new),
                _ => Transformed::no(p),
            })
        })
        .data()
    }

    fn name(&self) -> &str { "first_rows" }

    fn schema_check(&self) -> bool { true }
}

/// Whether two plans answer columns of the same names, types and marks (a first value may be NULL, the column it is of not).
fn same_columns(a: &Arc<dyn ExecutionPlan>, b: &Arc<dyn ExecutionPlan>) -> bool {
    let (a, b) = (a.schema(), b.schema());
    a.fields().len() == b.fields().len() && a.fields().iter().zip(b.fields()).all(|(a, b)| a.name() == b.name() && a.data_type() == b.data_type() && a.metadata() == b.metadata() && (b.is_nullable() || !a.is_nullable()))
}

/// What says which row of a group is its first: the group's columns, and the order in it.
#[derive(Debug, Clone)]
struct First {
    by: Vec<Arc<dyn PhysicalExpr>>,
    order: Vec<PhysicalSortExpr>,
}

impl First {
    /// Whether every key of the two can be held and compared here. (`ORDER BY random()` says another place each time it is
    /// asked: a pick among picks isn't even.)
    fn holds(&self, schema: &Schema) -> bool {
        let kept = |e: &Arc<dyn PhysicalExpr>| !is_volatile(e) && e.data_type(schema).is_ok_and(|t| RowConverter::supports_fields(&[SortField::new(t)]));
        !self.by.is_empty() && self.by.iter().chain(self.order.iter().map(|o| &o.expr)).all(kept) && self.by.iter().all(|e| sorts_as_groups(e, schema))
    }

    /// Whether `input`'s rows come with each group's together, in the order: its first rows are read as they come then.
    fn comes(&self, input: &Arc<dyn ExecutionPlan>) -> bool {
        // (a group's rows are together whichever way its columns go)
        let sort = self.by.iter().map(|e| PhysicalSortRequirement::new(Arc::clone(e), None)).chain(self.order.iter().cloned().map(Into::into));
        input.equivalence_properties().ordering_satisfy_requirement(sort).unwrap_or(false)
    }

    /// How many groups `rows` are in, by their columns' distinct values; None where one's aren't known.
    fn groups(&self, rows: &Statistics) -> Option<usize> {
        let of = |e: &Arc<dyn PhysicalExpr>| rows.column_statistics.get(e.downcast_ref::<Column>()?.index())?.distinct_count.get_value().copied();
        self.by.iter().try_fold(1usize, |n, e| Some(n.saturating_mul(of(e)?.max(1))))
    }

    /// The sort that puts each group's rows together, its first row first.
    fn sort(&self) -> Option<LexOrdering> { LexOrdering::new(self.by.iter().cloned().map(PhysicalSortExpr::new_default).chain(self.order.iter().cloned())) }

    /// The first row of each group of `input`'s rows, in two steps.
    fn of(self, input: &Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        let some = Arc::new(FirstRowsExec::new(Arc::clone(input), self.clone(), false)?);
        Ok(Arc::new(FirstRowsExec::new(some, self, true)?))
    }
}

/// Where `plan` is a filter that keeps the rows numbered 1 by a `row_number() OVER (PARTITION BY … ORDER BY …)` right under it
/// (projections between): the window's groups and order. The window computes nothing else, which would read the rows dropped,
/// and its rows don't come in its order already, when it needs no sort.
fn numbered(plan: &Arc<dyn ExecutionPlan>) -> Option<First> {
    let filter = plan.downcast_ref::<FilterExec>()?;
    let mut columns = split_conjunction(filter.predicate()).into_iter().filter_map(only_first).collect::<Vec<_>>();
    let mut below = filter.input();
    while let Some(p) = below.downcast_ref::<ProjectionExec>() {
        columns = columns.into_iter().filter_map(|c| Some(p.expr().get(c)?.expr.downcast_ref::<Column>()?.index())).collect();
        below = p.input();
    }
    if columns.is_empty() {
        return None;
    }
    let window = below.downcast_ref::<BoundedWindowAggExec>()?;
    let [of] = window.window_expr() else { return None };
    let function = of.as_any().downcast_ref::<StandardWindowExpr>()?.get_standard_func_expr().as_any().downcast_ref::<WindowUDFExpr>()?;
    let first = First { by: of.partition_by().to_vec(), order: of.order_by().to_vec() };
    let input = window.input();
    (function.fun().name() == "row_number" && columns.contains(&input.schema().fields().len()) && first.holds(&input.schema()) && !first.comes(input)).then_some(first)
}

/// The column `e` compares with a number so that 1 alone is left of 1, 2, 3, …: `c = 1`, `c <= 1`, `c < 2`, either way round.
fn only_first(e: &Arc<dyn PhysicalExpr>) -> Option<usize> {
    let b = e.downcast_ref::<BinaryExpr>()?;
    let (column, op, number) = match (b.left().downcast_ref::<Column>(), b.right().downcast_ref::<Column>()) {
        (Some(c), None) => (c, *b.op(), b.right()),
        (None, Some(c)) => (c, b.op().swap()?, b.left()),
        _ => return None,
    };
    let n = match number.downcast_ref::<Literal>()?.value() {
        ScalarValue::Int64(Some(n)) => *n,
        ScalarValue::UInt64(Some(n)) => i64::try_from(*n).ok()?,
        _ => return None,
    };
    matches!((op, n), (Operator::Eq | Operator::LtEq, 1) | (Operator::Lt, 2)).then_some(column.index())
}

/// `plan`, what `numbered` found `of` in, over each group's first row, whose number is 1.
fn all_ones(plan: Arc<dyn ExecutionPlan>, of: &First) -> Result<Arc<dyn ExecutionPlan>> {
    let Some(window) = plan.downcast_ref::<BoundedWindowAggExec>() else {
        let below = plan.children().into_iter().map(|p| all_ones(Arc::clone(p), of)).collect::<Result<Vec<_>>>()?;
        return replace_children_if_necessary(plan, below);
    };
    let (schema, input) = (plan.schema(), window.input());
    let kept = input.schema().fields().len();
    let columns = (0..kept).map(|i| (Arc::new(Column::new(schema.field(i).name(), i)) as Arc<dyn PhysicalExpr>, schema.field(i).name().clone()));
    let one = ScalarValue::Int64(Some(1)).cast_to(schema.field(kept).data_type())?;
    let one = (Arc::new(Literal::new(one)) as Arc<dyn PhysicalExpr>, schema.field(kept).name().clone());
    Ok(Arc::new(ProjectionExec::try_new(columns.chain([one]).map(ProjectionExpr::from), of.clone().of(input)?)?))
}

/// Where `plan` is a GROUP BY's last step that answers `first_value(x ORDER BY o)`s of one same order (a DISTINCT ON): its groups
/// and that order, and its first step, whose input the rows are.
fn picked(plan: &Arc<dyn ExecutionPlan>) -> Option<(First, &AggregateExec)> {
    let last = plan.downcast_ref::<AggregateExec>().filter(|a| matches!(a.mode(), AggregateMode::Final | AggregateMode::FinalPartitioned) && a.limit_options().is_none())?;
    let first = last.input().downcast_ref::<AggregateExec>().filter(|a| *a.mode() == AggregateMode::Partial && a.group_expr().is_single())?;
    let order = first.aggr_expr().first()?.order_bys();
    let all = first.aggr_expr().iter().zip(first.filter_expr()).all(|(a, filter)| {
        a.fun().name() == "first_value" && filter.is_none() && !a.is_distinct() && !a.is_reversed() && !a.ignore_nulls() && a.order_bys() == order && a.expressions().len() == 1
    });
    let of = First { by: first.group_expr().input_exprs(), order: order.to_vec() };
    (all && !order.is_empty() && of.holds(&first.input_schema()) && !of.comes(first.input())).then_some((of, first))
}

/// The columns of `plan`, a GROUP BY that `picked` takes, read from each group's first row.
fn picks(plan: &Arc<dyn ExecutionPlan>, of: First, first: &AggregateExec) -> Result<Arc<dyn ExecutionPlan>> {
    let values = of.by.iter().cloned().chain(first.aggr_expr().iter().flat_map(|a| a.expressions()));
    let columns = values.zip(plan.schema().fields().iter().map(|f| f.name().clone())).map(ProjectionExpr::from).collect::<Vec<_>>();
    Ok(Arc::new(ProjectionExec::try_new(columns, of.of(first.input())?)?))
}

/// The first row of each group of its input's partition, in no order. Not `whole`, maybe others of the group too.
#[derive(Debug)]
pub(crate) struct FirstRowsExec {
    input: Arc<dyn ExecutionPlan>,
    of: First,
    whole: bool,
    props: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl FirstRowsExec {
    fn new(input: Arc<dyn ExecutionPlan>, of: First, whole: bool) -> Result<Self> {
        let mut same = input.equivalence_properties().clone();
        same.clear_orderings();
        let props = PlanProperties::new(same, input.output_partitioning().clone(), EmissionType::Final, input.boundedness());
        Ok(FirstRowsExec { input, of, whole, props: Arc::new(props), metrics: ExecutionPlanMetricsSet::new() })
    }

    /// The columns that say a row's group.
    pub(crate) fn keys(&self) -> &[Arc<dyn PhysicalExpr>] { &self.of.by }

    /// Whether it answers one row a group: the second of the two steps.
    pub(crate) fn whole(&self) -> bool { self.whole }

    /// What it reads: its input, past the first of the two steps where no exchange came between them (one partition).
    fn read(&self) -> &Arc<dyn ExecutionPlan> {
        match self.input.downcast_ref::<FirstRowsExec>() {
            Some(some) if self.whole => &some.input,
            _ => &self.input,
        }
    }
}

impl DisplayAs for FirstRowsExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        let said = |all: Vec<String>| all.join(", ");
        let step = if self.whole { "each" } else { "some" };
        write!(f, "FirstRowsExec: {step} by=[{}], order=[{}]", said(self.of.by.iter().map(|e| e.to_string()).collect()), said(self.of.order.iter().map(|o| o.to_string()).collect()))
    }
}

impl ExecutionPlan for FirstRowsExec {
    fn name(&self) -> &str { "FirstRowsExec" }

    fn properties(&self) -> &Arc<PlanProperties> { &self.props }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> { vec![&self.input] }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![if self.whole { Distribution::HashPartitioned(self.of.by.clone()) } else { Distribution::UnspecifiedDistribution }]
    }

    fn apply_expressions(&self, f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
        let mut next = TreeNodeRecursion::Continue;
        for e in self.of.by.iter().chain(self.of.order.iter().map(|o| &o.expr)) {
            next = f(e)?;
            if next == TreeNodeRecursion::Stop {
                break;
            }
        }
        Ok(next)
    }

    fn with_new_children(self: Arc<Self>, mut children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(FirstRowsExec::new(children.swap_remove(0), self.of.clone(), self.whole)?))
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> { vec![ChildStats::At(partition)] }

    fn statistics_from_inputs(&self, input: &[Arc<Statistics>], _: &StatisticsArgs) -> Result<Arc<Statistics>> {
        let mut out = input[0].as_ref().clone().to_inexact();
        if let (Some(&rows), Some(groups)) = (out.num_rows.get_value(), self.of.groups(&input[0])) {
            let groups = groups.min(rows);
            out.num_rows = Precision::Inexact(groups);
            out.total_byte_size = out.total_byte_size.map(|b| (b as u128 * groups as u128 / rows.max(1) as u128) as usize);
        }
        Ok(Arc::new(out))
    }

    /// A filter of the groups' own columns alone (a join's keys) takes whole groups away: it goes below, as through a GROUP BY.
    fn gather_filters_for_pushdown(&self, _: FilterPushdownPhase, filters: Vec<Arc<dyn PhysicalExpr>>, _: &ConfigOptions) -> Result<FilterDescription> {
        let columns = self.of.by.iter().filter_map(|e| Some(e.downcast_ref::<Column>()?.index())).collect();
        Ok(FilterDescription::new().with_child(ChildFilterDescription::from_child_with_allowed_indices(&filters, columns, &self.input)?))
    }

    fn cardinality_effect(&self) -> CardinalityEffect { CardinalityEffect::LowerEqual }

    fn metrics(&self) -> Option<MetricsSet> { Some(self.metrics.clone_inner()) }

    fn execute(&self, p: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let schema = self.schema();
        let mut held = Held::new(&self.of, &schema, ctx.session_config().batch_size())?;
        let memory = MemoryConsumer::new(format!("FirstRows[{p}]")).with_can_spill(true).register(ctx.memory_pool());
        let mut input = self.read().execute(p, Arc::clone(&ctx))?;
        let baseline = BaselineMetrics::new(&self.metrics, p);
        let handed = MetricBuilder::new(&self.metrics).counter("handed_on", p);
        let elapsed = baseline.elapsed_compute().clone();
        let (of, whole, shape) = (self.of.clone(), self.whole, Arc::clone(&schema));
        // The share of the rows read that may be groups of their own before the first of the two steps hands its rows on as they
        // come, as a partial GROUP BY's. Asked first at `asked` rows, then each time twice as many have come: a group's rows may
        // lie far apart.
        let probe = &ctx.session_config().options().execution;
        let (many, mut asked) = (probe.skip_partial_aggregation_probe_ratio_threshold, probe.skip_partial_aggregation_probe_rows_threshold);
        let out = futures::stream::once(async move {
            let (mut seen, mut largest, mut rest) = (0, 0, false);
            while let Some(batch) = input.next().await {
                let batch = batch?;
                let _timer = elapsed.timer();
                held.take(&batch)?;
                seen += batch.num_rows();
                largest = largest.max(crate::answer::size(&batch));
                if !whole && seen >= asked {
                    asked = seen * 2;
                    rest = held.at.len() as f64 > many * seen as f64;
                }
                if rest || memory.try_resize(held.size()).is_err() {
                    rest = true;
                    handed.add(1);
                    break;
                }
            }
            if !rest {
                let firsts = (0..held.at.len()).step_by(held.rows).map(move |at| {
                    let _memory = &memory; // (held till the last of its rows is out)
                    held.given(at)
                });
                return Ok(futures::stream::iter(firsts).boxed());
            }
            // (all the rows held, those behind another of their group too)
            let (size, mut left) = (held.size(), held.bytes);
            let batches = held.batches.into_iter().filter(|b| b.num_rows() > 0);
            if whole {
                // (what is held may be next to nothing, where others had taken the memory first: a sort works with some batches)
                let bytes = size.max(8 * largest).max(LEAST);
                memory.resize(bytes);
                let rows = futures::stream::iter(batches.map(Ok)).chain(input.map_ok(crate::answer::compact)); // (a batch's own rows alone, as the sort counts what they hold on to)
                let firsts = sorted(of, RecordBatchStreamAdapter::new(shape, rows), with_its_own(&ctx, bytes)?)?;
                return Ok(firsts.inspect(move |_| _ = &memory).boxed()); // (held till the sort's last row is out)
            }
            let handed = futures::stream::iter(batches.map(move |batch| {
                left -= crate::answer::size(&batch); // (each batch let go as it is handed on)
                memory.resize(left);
                Ok(batch)
            }));
            Ok::<_, datafusion::error::DataFusionError>(handed.chain(input).boxed())
        })
        .try_flatten()
        .inspect_ok(move |b: &RecordBatch| baseline.record_output(b.num_rows()));
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, out)))
    }
}

/// `ctx` with `bytes` of memory of its own, which its caller has reserved, for a sort that starts when no more is to be had: beside
/// the statement's others, whose merges take what is free, it might not get its first batch's.
fn with_its_own(ctx: &TaskContext, bytes: usize) -> Result<Arc<TaskContext>> {
    let runtime = RuntimeEnvBuilder::from_runtime_env(&ctx.runtime_env()).with_memory_pool(Arc::new(GreedyMemoryPool::new(bytes))).build_arc()?;
    let config = ctx.session_config().clone().with_sort_spill_reservation_bytes(bytes / 4);
    let (scalar, higher, aggregate, window) = (ctx.scalar_functions().clone(), ctx.higher_order_functions().clone(), ctx.aggregate_functions().clone(), ctx.window_functions().clone());
    Ok(Arc::new(TaskContext::new(ctx.task_id(), ctx.session_id(), config, scalar, higher, aggregate, window, runtime)))
}

/// Each group's first row of `rows` by a sort of them all, which spills.
fn sorted(of: First, rows: impl futures::Stream<Item = Result<RecordBatch>> + datafusion::physical_plan::RecordBatchStream + Send + 'static, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
    let schema = rows.schema();
    let Some(order) = of.sort() else { return datafusion::common::internal_err!("a group's first row with no key") };
    let sorted = SortExec::new(order, crate::few_groups::Rest::over(Box::pin(rows))).execute(0, ctx)?;
    let keys = RowConverter::new(of.by.iter().map(|e| Ok(SortField::new(e.data_type(&schema)?))).collect::<Result<_>>()?)?;
    let mut last: Option<OwnedRow> = None;
    let firsts = sorted.map(move |batch| {
        let batch = batch?;
        let rows = keys.convert_columns(&worked(&of.by, &batch)?)?;
        let first = (0..rows.num_rows()).map(|i| Some(if i == 0 { last.as_ref().is_none_or(|l| l.row() != rows.row(0)) } else { rows.row(i) != rows.row(i - 1) }));
        let first = first.collect::<BooleanArray>();
        last = rows.num_rows().checked_sub(1).map(|i| rows.row(i).owned()).or(last.take());
        Ok(filter_record_batch(&batch, &first)?)
    });
    Ok(Box::pin(RecordBatchStreamAdapter::new(schema, firsts)))
}

/// `exprs` over a batch's rows.
fn worked(exprs: &[Arc<dyn PhysicalExpr>], batch: &RecordBatch) -> Result<Vec<ArrayRef>> { exprs.iter().map(|e| e.evaluate(batch)?.into_array(batch.num_rows())).collect() }

/// Where the first row of a group just met is, till its row is read.
const NONE: (usize, usize) = (usize::MAX, 0);

/// The groups met, and the first row of each so far.
struct Held {
    by: Vec<Arc<dyn PhysicalExpr>>,
    groups: Box<dyn GroupValues>,
    order: Option<(RowConverter, Vec<Arc<dyn PhysicalExpr>>)>,
    /// Each group's first row: which of `batches` it is in, and where.
    at: Vec<(usize, usize)>,
    /// Its place in the order, as the bytes a row format gives, which compare as the rows do.
    places: Places,
    /// The rows held: the first rows, and others that were till a row before them came.
    batches: Vec<RecordBatch>,
    /// How many of a batch's rows are still a group's first.
    live: Vec<usize>,
    total: usize,
    bytes: usize,
    /// The rows of a batch given out.
    rows: usize,
    // (kept for their room)
    ids: Vec<usize>,
    won: Vec<usize>,
}

impl Held {
    fn new(of: &First, schema: &SchemaRef, rows: usize) -> Result<Self> {
        let keys = of.by.iter().map(|e| e.return_field(schema)).collect::<Result<Vec<_>>>()?;
        let groups = new_group_values(Arc::new(Schema::new(keys)), &GroupOrdering::None)?;
        let sorts = of.order.iter().map(|o| Ok(SortField::new_with_options(o.expr.data_type(schema)?, o.options))).collect::<Result<Vec<_>>>()?;
        let order = if sorts.is_empty() { None } else { Some((RowConverter::new(sorts)?, of.order.iter().map(|o| Arc::clone(&o.expr)).collect())) };
        Ok(Held { by: of.by.clone(), groups, order, at: vec![], places: Places::default(), batches: vec![], live: vec![], total: 0, bytes: 0, rows: rows.max(1), ids: vec![], won: vec![] })
    }

    /// Takes a batch's rows: those that are a group's first so far are held.
    fn take(&mut self, batch: &RecordBatch) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        self.groups.intern(&worked(&self.by, batch)?, &mut self.ids)?;
        let order = match &self.order {
            Some((rows, exprs)) => Some(rows.convert_columns(&worked(exprs, batch)?)?),
            None => None,
        };
        let now = self.batches.len();
        self.won.clear();
        // (a batch's new groups are numbered in any order: those whose hashes are the same come last)
        self.at.resize(self.groups.len(), NONE);
        self.places.ends.resize(self.groups.len(), (0, 0));
        for (row, &g) in self.ids.iter().enumerate() {
            let place = order.as_ref().map(|o| o.row(row));
            let place = place.as_ref().map_or(&[][..], |r| r.data());
            let was = self.at[g].0;
            if was != NONE.0 && place >= self.places.of(g) {
                continue;
            }
            if was != now {
                self.won.push(g);
                if was != NONE.0 {
                    self.live[was] -= 1;
                }
            }
            self.at[g] = (now, row);
            self.places.set(g, place);
        }
        if self.won.is_empty() {
            return Ok(());
        }
        let kept = match self.won.len() == batch.num_rows() {
            true => batch.clone(), // (each row is its group's first)
            false => take_record_batch(batch, &UInt32Array::from_iter_values(self.won.iter().map(|&g| self.at[g].1 as u32)))?,
        };
        for (row, &g) in self.won.iter().enumerate() {
            self.at[g].1 = row;
        }
        self.hold(kept);
        for b in 0..now {
            if self.live[b] == 0 && self.batches[b].num_rows() > 0 {
                self.total -= self.batches[b].num_rows();
                self.bytes -= crate::answer::size(&self.batches[b]);
                self.batches[b] = RecordBatch::new_empty(batch.schema());
            }
        }
        // (as many rows let go as are held, or as many batches as would hold them many times over)
        if self.total > 2 * self.at.len() + self.rows || self.batches.len() > 2 * (self.at.len() / self.rows) + 256 {
            self.pack()?;
        }
        Ok(())
    }

    fn hold(&mut self, batch: RecordBatch) {
        let batch = crate::answer::compact(batch); // (only its own rows' strings, not the page's they came in)
        self.total += batch.num_rows();
        self.bytes += crate::answer::size(&batch);
        self.live.push(batch.num_rows());
        self.batches.push(batch);
    }

    /// The first rows alone, in new batches: the others held go.
    fn pack(&mut self) -> Result<()> {
        let packed = (0..self.at.len()).step_by(self.rows).map(|at| self.given(at)).collect::<Result<Vec<_>>>()?;
        (self.total, self.bytes) = (0, 0);
        self.batches.clear();
        self.live.clear();
        for batch in packed {
            self.hold(batch);
        }
        for (g, at) in self.at.iter_mut().enumerate() {
            *at = (g / self.rows, g % self.rows);
        }
        Ok(())
    }

    /// The first rows of the groups from `at` on, a batch of them, which holds no other batch's strings.
    fn given(&self, at: usize) -> Result<RecordBatch> {
        let batches = self.batches.iter().collect::<Vec<_>>();
        Ok(crate::answer::compact(interleave_record_batch(&batches, &self.at[at..self.at.len().min(at + self.rows)])?))
    }

    fn size(&self) -> usize { self.bytes + self.groups.size() + self.places.size() + self.at.capacity() * size_of::<(usize, usize)>() }
}

/// Each group's place in the order, as bytes.
#[derive(Default)]
struct Places {
    /// The bytes of a place, the same for each where all the order's columns are of a fixed width.
    bytes: Vec<u8>,
    ends: Vec<(usize, usize)>,
    /// How many of the bytes are no group's any more.
    gone: usize,
}

impl Places {
    fn of(&self, g: usize) -> &[u8] {
        let (start, len) = self.ends[g];
        &self.bytes[start..start + len]
    }

    /// A place of the length the group's was is written over it, any other at the end, and all anew once half the bytes are gone.
    fn set(&mut self, g: usize, place: &[u8]) {
        let (start, len) = self.ends[g];
        if len == place.len() {
            self.bytes[start..start + len].copy_from_slice(place);
            return;
        }
        self.ends[g] = (self.bytes.len(), place.len());
        self.bytes.extend_from_slice(place);
        self.gone += len;
        if self.gone > 1 << 20 && self.gone > self.bytes.len() / 2 {
            let mut kept = Vec::with_capacity(self.bytes.len() - self.gone);
            for (start, len) in &mut self.ends {
                let from = std::mem::replace(start, kept.len());
                kept.extend_from_slice(&self.bytes[from..from + *len]);
            }
            (self.bytes, self.gone) = (kept, 0);
        }
    }

    fn size(&self) -> usize { self.bytes.capacity() + self.ends.capacity() * size_of::<(usize, usize)>() }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Array, AsArray, RecordBatch};
    use datafusion::arrow::compute::cast;
    use datafusion::arrow::datatypes::{DataType, Int64Type};
    use datafusion::execution::memory_pool::FairSpillPool;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use std::collections::BTreeMap;
    use std::sync::Arc;

    /// `t` with `rows` rows (`v` from 0) in `groups` groups `g`, one NULL; `o`, which many rows share and some have none of; and `s`,
    /// a text past the twelve bytes a view holds itself.
    async fn session(rows: i64, groups: i64, memory: usize) -> SessionContext {
        let runtime = RuntimeEnvBuilder::new().with_memory_pool(Arc::new(FairSpillPool::new(memory))).build_arc().unwrap();
        // (a statement's own ORDER BY reserves 10 MB for its merge by default, on each partition)
        let ctx = crate::engine::session(SessionConfig::new().with_target_partitions(4).with_sort_spill_reservation_bytes(1 << 20), runtime);
        let sql = format!("CREATE TABLE t AS SELECT v, nullif(v * 7919 % {groups}, 3) AS g, nullif(v * 104729 % 997, 5) AS o, 'the text of row ' || v AS s FROM generate_series(0, {}) x(v)", rows - 1);
        ctx.sql(&sql).await.unwrap().collect().await.unwrap();
        ctx
    }

    fn place(rows: i64, groups: i64) -> impl Iterator<Item = (i64, Option<i64>, Option<i64>)> {
        (0..rows).map(move |v| (v, Some(v * 7919 % groups).filter(|g| *g != 3), Some(v * 104_729 % 997).filter(|o| *o != 5)))
    }

    async fn asked(ctx: &SessionContext, sql: &str) -> (String, Vec<RecordBatch>) {
        let read = crate::engine::sql(ctx, sql).await.unwrap();
        let plan = read.clone().create_physical_plan().await.unwrap();
        let plan = datafusion::physical_plan::displayable(plan.as_ref()).indent(false).to_string();
        (plan, read.collect().await.unwrap())
    }

    /// Each group's `v` by group, from an answer of `g, v, s`, its text that row's.
    fn by_group(batches: &[RecordBatch]) -> BTreeMap<Option<i64>, i64> {
        let mut got = BTreeMap::new();
        for b in batches {
            let (g, v, s) = (b.column(0).as_primitive::<Int64Type>(), b.column(1).as_primitive::<Int64Type>(), cast(b.column(2), &DataType::Utf8).unwrap());
            for i in 0..b.num_rows() {
                assert_eq!(s.as_string::<i32>().value(i), format!("the text of row {}", v.value(i)));
                assert!(got.insert(g.is_valid(i).then(|| g.value(i)), v.value(i)).is_none(), "a group's row twice");
            }
        }
        got
    }

    /// Few groups, many, one of each row, and more than the memory holds: the row numbered 1 is each group's first, and so is a
    /// DISTINCT ON's.
    #[tokio::test]
    async fn a_groups_first_row_is_the_one_its_order_puts_first() {
        for (rows, groups, memory) in [(3_000, 7, 1 << 30), (60_000, 20_000, 1 << 30), (450_000, 1 << 40, 1 << 30), (200_000, 60_000, 24 << 20)] {
            let ctx = session(rows, groups, memory).await;
            for (order, last) in [("o DESC NULLS LAST, v", false), ("o, v DESC", true)] {
                let mut wanted: BTreeMap<Option<i64>, (i64, i64, i64)> = BTreeMap::new();
                for (v, g, o) in place(rows, groups) {
                    // (the least of these is the first)
                    let place = if last { (o.unwrap_or(i64::MAX), -v, v) } else { (o.map_or(i64::MAX, |o| -o), v, v) };
                    wanted.entry(g).and_modify(|p| *p = place.min(*p)).or_insert(place);
                }
                let wanted: BTreeMap<_, _> = wanted.into_iter().map(|(g, p)| (g, p.2)).collect();
                for sql in [
                    format!("SELECT g, v, s FROM (SELECT *, row_number() OVER (PARTITION BY g ORDER BY {order}) AS rn FROM t) WHERE rn = 1 AND s <> ''"),
                    format!("SELECT DISTINCT ON (g) g, v, s FROM t ORDER BY g, {order}"),
                    format!("SELECT g, first_value(v ORDER BY {order}), first_value(s ORDER BY {order}) FROM t GROUP BY g"),
                ] {
                    let (plan, batches) = asked(&ctx, &sql).await;
                    assert!(plan.matches("FirstRowsExec").count() == 2 && !plan.contains("WindowAgg") && !plan.contains("AggregateExec"), "{plan}");
                    assert_eq!(by_group(&batches), wanted, "{rows} rows, {groups} groups, {sql}");
                }
            }
        }
    }

    /// The other spellings of a first row are read as one; a filter that keeps another row, another function of the window and a
    /// window with no groups keep every row for the sort.
    #[tokio::test]
    async fn only_a_filter_for_the_first_row_cuts() {
        let ctx = session(100, 7, 1 << 30).await;
        for (sql, cut) in [
            ("SELECT g, v FROM t QUALIFY row_number() OVER (PARTITION BY g ORDER BY v) <= 1", true),
            ("SELECT g, v FROM t QUALIFY 2 > row_number() OVER (PARTITION BY g ORDER BY v)", true),
            ("SELECT g, v + 1 AS w FROM (SELECT g, v, row_number() OVER (PARTITION BY g ORDER BY v) AS n FROM t) WHERE n = 1 AND v > 4", true),
            ("SELECT g, v FROM t QUALIFY row_number() OVER (PARTITION BY g) = 1", true),
            ("SELECT g, v FROM (SELECT g, v, o, row_number() OVER (PARTITION BY g ORDER BY v) AS n FROM t) WHERE o = 1 AND n = 1", true),
            ("SELECT g, v FROM t QUALIFY row_number() OVER (PARTITION BY g ORDER BY v) = 2", false),
            ("SELECT g, v FROM t QUALIFY row_number() OVER (PARTITION BY g ORDER BY v) >= 1", false),
            ("SELECT g, v FROM t QUALIFY rank() OVER (PARTITION BY g ORDER BY o) = 1", false),
            ("SELECT g, v, n FROM (SELECT g, v, row_number() OVER w AS r, count(*) OVER w AS n FROM t WINDOW w AS (PARTITION BY g ORDER BY v)) WHERE r = 1", false),
            ("SELECT g, v FROM t QUALIFY row_number() OVER (ORDER BY v) = 1", false),
            ("SELECT g, v FROM t QUALIFY row_number() OVER (PARTITION BY g ORDER BY random()) = 1", false),
            ("SELECT DISTINCT ON (g) g, v, s FROM (SELECT * FROM t ORDER BY g, o LIMIT 50) ORDER BY g, o", false),
            ("SELECT g / 2.0::float8 AS f, first_value(v ORDER BY o) FROM t GROUP BY f", false),
            ("SELECT DISTINCT ON (g / 2.0::float8) v FROM t ORDER BY g / 2.0::float8, o", false), // (0.0 and -0.0: one group, two places)
            ("SELECT g, v FROM (SELECT * FROM t ORDER BY g, v LIMIT 50) QUALIFY row_number() OVER (PARTITION BY g ORDER BY v) = 1", false),
            ("SELECT DISTINCT ON (g % 3, o) v FROM t ORDER BY g % 3, o, v DESC", true),
            ("SELECT DISTINCT ON (g) g FROM t ORDER BY g, v", true),
            ("SELECT g, first_value(v ORDER BY o), first_value(v ORDER BY v) FROM t GROUP BY g", false),
            ("SELECT g, first_value(v ORDER BY o), count(*) FROM t GROUP BY g", false),
            ("SELECT g, first_value(v ORDER BY o) FILTER (WHERE v > 3) FROM t GROUP BY g", false),
            ("SELECT g, first_value(o) IGNORE NULLS FROM t GROUP BY g", false),
            ("SELECT first_value(v ORDER BY o) FROM t", false),
        ] {
            let (plan, _) = asked(&ctx, sql).await;
            assert_eq!(plan.contains("FirstRowsExec"), cut, "{sql}\n{plan}");
        }
    }

    /// Rows in their order's order, each batch's newer than all before it: the first of the two steps lets each batch go for the
    /// next, and hands on what it holds in the middle of it.
    #[tokio::test]
    async fn rows_in_order_are_let_go_and_handed_on() {
        let ctx = session(10, 3, 1 << 30).await;
        for set in ["probe_rows_threshold = 20000", "probe_ratio_threshold = 0"] {
            ctx.sql(&format!("SET datafusion.execution.skip_partial_aggregation_{set}")).await.unwrap();
        }
        ctx.sql("CREATE TABLE u AS SELECT v, v % 7 AS g, make_array(v) AS l, arrow_cast('text ' || v, 'Utf8') AS s FROM generate_series(0, 199999) x(v)").await.unwrap().collect().await.unwrap();
        let sql = "SELECT string_agg(v || ' ' || l[1] || ' ' || s, ',' ORDER BY v) FROM (SELECT DISTINCT ON (g) g, v, l, s FROM u ORDER BY g, v DESC)";
        let (plan, batches) = asked(&ctx, sql).await;
        assert!(plan.contains("FirstRowsExec"), "{plan}");
        let wanted = (199_993..200_000).map(|v| format!("{v} {v} text {v}")).collect::<Vec<_>>().join(",");
        assert_eq!(datafusion::arrow::util::display::array_value_to_string(batches[0].column(0), 0).unwrap(), wanted);
    }
}
