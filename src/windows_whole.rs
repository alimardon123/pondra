//! Window functions that read whole groups, answered many groups at a time: MATCH_RECOGNIZE's (`matcher`) and `ntile`.
//! DataFusion's window joins all the rows of its partition into one batch and answers each group alone: an evaluator, the
//! function's arguments over the group's rows, and arrays for its answer, all of them held to the end. A million users of ten
//! rows each took 5.5 GB and three times the time of a thousand users of ten thousand. Here the groups that a batch ends are
//! answered in one call, over the arguments' columns, and go on; only the rows of the group still coming are held.
//!
//! A function is an `InGroups`, and `window` makes it the window function a session registers: beside one that isn't, and
//! wherever DataFusion's window runs it, it answers a group at a time (`Alone`).

use crate::checked::window_flags;
use crate::held::refusal;
use crate::shown::Runs;
use crate::windows_by_batch::{breaks, columns};
use datafusion::arrow::array::{ArrayRef, RecordBatch};
use datafusion::arrow::compute::concat;
use datafusion::arrow::datatypes::{FieldRef, SchemaRef};
use datafusion::common::utils::get_row_at_idx;
use datafusion::common::{internal_err, Result, ScalarValue};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::function::{PartitionEvaluatorArgs, WindowFunctionSimplification, WindowUDFFieldArgs};
use datafusion::logical_expr::{ColumnarValue, Documentation, PartitionEvaluator, Signature, WindowUDF, WindowUDFImpl};
use datafusion::physical_expr::expressions::Literal;
use datafusion::physical_expr::window::{StandardWindowExpr, WindowExpr};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::coop::make_cooperative;
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::windows::{WindowAggExec, WindowUDFExpr};
use datafusion::physical_plan::ExecutionPlan;
use futures::StreamExt;
use std::any::Any;
use std::collections::VecDeque;
use std::fmt::Debug;
use std::hash::{Hash, Hasher};
use std::iter::once;
use std::sync::Arc;

/// A window function that reads whole groups and answers many of them in one call.
pub(crate) trait InGroups: Debug + Send + Sync {
    /// Its name, which is what tells it from another.
    fn name(&self) -> &str;
    fn signature(&self) -> &Signature;
    fn field(&self, args: WindowUDFFieldArgs) -> Result<FieldRef>;
    fn simplify(&self) -> Option<WindowFunctionSimplification> { None }
    fn documentation(&self) -> Option<&Documentation> { None }
    /// What answers a call with these arguments.
    fn groups(&self, args: PartitionEvaluatorArgs) -> Result<Box<dyn Groups>>;
}

/// What answers a call of an `InGroups`.
pub(crate) trait Groups: Send {
    /// The answers for rows whose groups begin at `starts` (the first at 0): an array for the rows up to each of `cuts`, whose
    /// last is the number of rows. An argument is a column, or one value where the call has a literal.
    fn answer(&mut self, args: &[ColumnarValue], starts: &[usize], cuts: &[usize]) -> Result<Vec<ArrayRef>>;
}

/// The rows of each group of `rows`, or those between the cuts of an answer: from each of `starts` to the next.
pub(crate) fn spans(starts: &[usize], rows: usize) -> impl Iterator<Item = (usize, usize)> + '_ {
    starts.iter().copied().zip(starts.iter().copied().skip(1).chain(once(rows)))
}

/// The rows of each array of an answer cut at `cuts`.
pub(crate) fn pieces(cuts: &[usize]) -> impl Iterator<Item = (usize, usize)> + '_ { once(0).chain(cuts.iter().copied()).zip(cuts.iter().copied()) }

/// `f` as a window function.
pub(crate) fn window(f: impl InGroups + 'static) -> WindowUDF { WindowUDF::from(Whole(Arc::new(f))) }

/// An `InGroups` as DataFusion knows it.
#[derive(Debug)]
struct Whole(Arc<dyn InGroups>);

impl PartialEq for Whole {
    fn eq(&self, other: &Self) -> bool { self.0.name() == other.0.name() }
}

impl Eq for Whole {}

impl Hash for Whole {
    fn hash<H: Hasher>(&self, state: &mut H) { self.0.name().hash(state) }
}

impl WindowUDFImpl for Whole {
    fn name(&self) -> &str { self.0.name() }
    fn signature(&self) -> &Signature { self.0.signature() }
    fn field(&self, args: WindowUDFFieldArgs) -> Result<FieldRef> { self.0.field(args) }
    fn simplify(&self) -> Option<WindowFunctionSimplification> { self.0.simplify() }
    fn documentation(&self) -> Option<&Documentation> { self.0.documentation() }
    fn partition_evaluator(&self, args: PartitionEvaluatorArgs) -> Result<Box<dyn PartitionEvaluator>> { Ok(Box::new(Alone(self.0.groups(args)?))) }
}

/// A group at a time, as DataFusion's window asks.
struct Alone(Box<dyn Groups>);

impl Debug for Alone {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str("Alone") }
}

impl PartitionEvaluator for Alone {
    fn uses_window_frame(&self) -> bool { false }
    fn supports_bounded_execution(&self) -> bool { false }
    fn evaluate_all(&mut self, values: &[ArrayRef], rows: usize) -> Result<ArrayRef> {
        let args: Vec<ColumnarValue> = values.iter().cloned().map(ColumnarValue::Array).collect();
        let starts: &[usize] = if rows == 0 { &[] } else { &[0] };
        match self.0.answer(&args, starts, &[rows])?.pop() {
            Some(answer) => Ok(answer),
            None => internal_err!("a window function without an answer"),
        }
    }
}

/// How `plan` runs its groups many at a time; None where it isn't a window whose functions are all an `InGroups`.
pub(crate) fn by_groups(plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn Runs>>> {
    let ours = plan.downcast_ref::<WindowAggExec>().is_some_and(|w| w.window_expr().iter().all(|e| called(e).is_some()));
    Ok(ours.then(|| Arc::new(ByGroups(ExecutionPlanMetricsSet::new())) as _))
}

/// The call `w` is, with its function, where that is an `InGroups`.
fn called(w: &Arc<dyn WindowExpr>) -> Option<(&WindowUDFExpr, &dyn InGroups)> {
    let call = w.as_any().downcast_ref::<StandardWindowExpr>()?.get_standard_func_expr().as_any().downcast_ref::<WindowUDFExpr>()?;
    let of: &dyn Any = call.fun().inner().as_ref();
    Some((call, of.downcast_ref::<Whole>()?.0.as_ref()))
}

/// A window run as this file's head says.
#[derive(Debug)]
struct ByGroups(ExecutionPlanMetricsSet);

impl Runs for ByGroups {
    fn again(&self, plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn Runs>>> { by_groups(plan) }

    fn execute(&self, shown: &Arc<dyn ExecutionPlan>, partition: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let Some(w) = shown.downcast_ref::<WindowAggExec>() else { return internal_err!("{} is no window over whole groups", shown.name()) };
        let schema = w.input().schema();
        let mut calls = vec![];
        for e in w.window_expr() {
            let Some((call, of)) = called(e) else { return internal_err!("{} doesn't answer in groups", e.name()) };
            let fields = call.args().iter().map(|a| a.return_field(&schema)).collect::<Result<Vec<_>>>()?;
            let (reversed, ignore_nulls) = window_flags(call).unwrap_or_default();
            calls.push(Call { args: call.args().to_vec(), of: of.groups(PartitionEvaluatorArgs::new(call.args(), &fields, reversed, ignore_nulls))? });
        }
        let pool = Arc::clone(ctx.memory_pool());
        let run = Run {
            schema: w.schema(),
            keys: w.window_expr().first().map(|e| e.partition_by().to_vec()).unwrap_or_default(),
            calls,
            held: vec![],
            rows: 0,
            starts: vec![],
            last: None,
            ready: VecDeque::new(),
            done: false,
            size: 0,
            reservation: MemoryConsumer::new(format!("WindowsWhole[{partition}]")).with_can_spill(true).register(&pool),
            pool,
            baseline: BaselineMetrics::new(&self.0, partition),
        };
        // (the sort below merges fewer spilled runs at once, so the pool keeps room for the rows held here)
        let input = w.input().execute(partition, crate::store::window_sorts(ctx))?;
        let stream = futures::stream::try_unfold((input, run), |(input, run)| next(input, run));
        Ok(make_cooperative(Box::pin(RecordBatchStreamAdapter::new(w.schema(), stream))))
    }

    fn metrics(&self) -> Option<MetricsSet> { Some(self.0.clone_inner()) }
}

/// The next batch the window hands up: input is read until a group ends.
async fn next(mut input: SendableRecordBatchStream, mut run: Run) -> Result<Option<(RecordBatch, (SendableRecordBatchStream, Run))>> {
    loop {
        if let Some(batch) = run.ready.pop_front() {
            run.baseline.record_output(batch.num_rows());
            return Ok(Some((batch, (input, run))));
        }
        if run.done {
            return Ok(None);
        }
        match input.next().await {
            Some(batch) => run.take(batch?)?,
            None => {
                run.done = true;
                run.answer()?;
            }
        }
    }
}

struct Call {
    args: Vec<Arc<dyn PhysicalExpr>>,
    of: Box<dyn Groups>,
}

/// A batch's rows not answered yet, with each call's arguments over them.
struct Rows {
    batch: RecordBatch,
    args: Vec<Vec<ColumnarValue>>,
}

impl Rows {
    fn slice(&self, from: usize, rows: usize) -> Rows {
        let cut = |v: &ColumnarValue| match v {
            ColumnarValue::Array(a) => ColumnarValue::Array(a.slice(from, rows)),
            one => one.clone(),
        };
        Rows { batch: self.batch.slice(from, rows), args: self.args.iter().map(|args| args.iter().map(cut).collect()).collect() }
    }

    fn size(&self) -> usize { crate::answer::size(&self.batch) + self.args.iter().flatten().map(size).sum::<usize>() }
}

fn size(v: &ColumnarValue) -> usize {
    match v {
        ColumnarValue::Array(a) => crate::answer::values_size(a),
        ColumnarValue::Scalar(_) => 0,
    }
}

/// One partition's run of the window.
struct Run {
    schema: SchemaRef,
    keys: Vec<Arc<dyn PhysicalExpr>>,
    calls: Vec<Call>,
    /// The rows of the groups not answered yet, how many they are, and where each group starts among them.
    held: Vec<Rows>,
    rows: usize,
    starts: Vec<usize>,
    /// The keys of the last row taken in.
    last: Option<Vec<ScalarValue>>,
    ready: VecDeque<RecordBatch>,
    done: bool,
    /// What the held rows take of memory.
    size: usize,
    reservation: MemoryReservation,
    pool: Arc<dyn MemoryPool>,
    baseline: BaselineMetrics,
}

impl Run {
    /// Takes in a batch, and answers the groups that end in it: all but the one its last row is in.
    fn take(&mut self, batch: RecordBatch) -> Result<()> {
        let elapsed = self.baseline.elapsed_compute().clone();
        let _timer = elapsed.timer();
        let n = batch.num_rows();
        if n == 0 {
            return Ok(());
        }
        let keys = columns(&self.keys, &batch)?;
        let first = get_row_at_idx(&keys, 0)?;
        let mut starts = breaks(&keys, self.last.as_ref().is_none_or(|last| *last != first))?;
        self.last = Some(get_row_at_idx(&keys, n - 1)?);
        // (a literal stays one value; anything else is a column of the batch's rows)
        let value = |e: &Arc<dyn PhysicalExpr>| -> Result<ColumnarValue> {
            Ok(match e.evaluate(&batch)? {
                one @ ColumnarValue::Scalar(_) if e.is::<Literal>() => one,
                many => ColumnarValue::Array(many.into_array(n)?),
            })
        };
        let args = self.calls.iter().map(|c| c.args.iter().map(value).collect()).collect::<Result<_>>()?;
        let rows = Rows { batch, args };
        let Some(at) = starts.pop() else { return self.hold(rows) };
        self.starts.extend(starts.iter().map(|s| self.rows + s));
        if at > 0 {
            self.hold(rows.slice(0, at))?;
        }
        self.answer()?;
        self.starts.push(0);
        self.hold(if at > 0 { rows.slice(at, n - at) } else { rows })
    }

    fn hold(&mut self, rows: Rows) -> Result<()> {
        self.size += rows.size();
        self.rows += rows.batch.num_rows();
        self.held.push(rows);
        self.reserve(self.size)
    }

    /// Answers the held rows, whose groups have all ended.
    fn answer(&mut self) -> Result<()> {
        let held = std::mem::take(&mut self.held);
        if held.is_empty() {
            return Ok(());
        }
        if held.len() > 1 {
            // (the arguments' columns are joined: that much again)
            self.reserve(self.size + held.iter().flat_map(|r| r.args.iter().flatten()).map(size).sum::<usize>())?;
        }
        let cuts: Vec<usize> = held.iter().scan(0, |at, r| { *at += r.batch.num_rows(); Some(*at) }).collect();
        let mut answers = vec![];
        for (c, call) in self.calls.iter_mut().enumerate() {
            let args = (0..call.args.len()).map(|j| joined(held.iter().map(|r| &r.args[c][j]))).collect::<Result<Vec<_>>>()?;
            answers.push(call.of.answer(&args, &self.starts, &cuts)?);
        }
        for (i, rows) in held.into_iter().enumerate() {
            let columns = rows.batch.columns().iter().chain(answers.iter().map(|a| &a[i])).cloned().collect();
            self.ready.push_back(RecordBatch::try_new(Arc::clone(&self.schema), columns)?);
        }
        (self.rows, self.size) = (0, 0);
        self.starts.clear();
        self.reserve(0)
    }

    fn reserve(&self, size: usize) -> Result<()> { self.reservation.try_resize(size).map_err(|_| refusal(self.pool.as_ref(), true)) }
}

/// One argument over some batches as one column; a literal's one value as it is.
fn joined<'a>(parts: impl Iterator<Item = &'a ColumnarValue>) -> Result<ColumnarValue> {
    let (mut arrays, mut one) = (vec![], None);
    for part in parts {
        match part {
            ColumnarValue::Array(a) => arrays.push(a.as_ref()),
            value => one = Some(value.clone()),
        }
    }
    Ok(match one {
        Some(value) => value,
        None => ColumnarValue::Array(concat(&arrays)?),
    })
}
