//! Window functions that read whole groups, answered many groups at a time: MATCH_RECOGNIZE's (`matcher`) and `ntile`.
//! DataFusion's window joins all the rows of its partition into one batch and answers each group alone: an evaluator, the
//! function's arguments over the group's rows, and arrays for its answer, all of them held to the end. A million users of ten
//! rows each took 5.5 GB and three times the time of a thousand users of ten thousand. Here the groups that a batch ends are
//! answered in one call, over the arguments' columns, and a batch goes on as it came once its last group has ended.
//!
//! A function is an `InGroups`, and `window` makes it the window function a session registers: beside one that isn't, and
//! wherever DataFusion's window runs it, it answers a group at a time (`Alone`).

use crate::answer::values_size;
use crate::checked::window_flags;
use crate::held::refusal;
use crate::shown::Runs;
use crate::windows_by_batch::{breaks, columns};
use datafusion::arrow::array::{ArrayRef, RecordBatch};
use datafusion::arrow::compute::concat;
use datafusion::arrow::datatypes::{DataType, FieldRef, SchemaRef};
use datafusion::common::utils::get_row_at_idx;
use datafusion::common::{internal_err, Result, ScalarValue};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::function::{PartitionEvaluatorArgs, WindowFunctionSimplification, WindowUDFFieldArgs};
use datafusion::logical_expr::{ColumnarValue, Documentation, PartitionEvaluator, Signature, WindowUDF, WindowUDFImpl};
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_expr::window::{StandardWindowExpr, WindowExpr};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::coop::make_cooperative;
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, RecordOutput};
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

/// The rows of an answer cut at `cuts`.
pub(crate) fn rows_of(cuts: &[usize]) -> usize { cuts.last().copied().unwrap_or(0) }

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
            held: VecDeque::new(),
            starts: vec![],
            last: None,
            size: 0,
            reservation: MemoryConsumer::new(format!("WindowsWhole[{partition}]")).with_can_spill(true).register(&pool),
            pool,
            baseline: BaselineMetrics::new(&self.0, partition),
        };
        // (the sort below merges fewer spilled runs at once, so the pool keeps room for the rows held here)
        let input = w.input().execute(partition, crate::store::window_sorts(ctx))?;
        let stream = futures::stream::try_unfold((Some(input), run), |(input, run)| next(input, run));
        Ok(make_cooperative(Box::pin(RecordBatchStreamAdapter::new(w.schema(), stream))))
    }

    fn metrics(&self) -> Option<MetricsSet> { Some(self.0.clone_inner()) }
}

/// The next batch the window hands up: input is read until the oldest batch's last group ends. (The input goes once it is read: a
/// sort's rows, beside those held here.)
async fn next(mut input: Option<SendableRecordBatchStream>, mut run: Run) -> Result<Option<(RecordBatch, (Option<SendableRecordBatchStream>, Run))>> {
    loop {
        if let Some(batch) = run.whole()? {
            return Ok(Some((batch, (input, run))));
        }
        let Some(rows) = &mut input else { return Ok(None) };
        match rows.next().await {
            Some(batch) => run.take(batch?)?,
            None => {
                input = None;
                run.end()?;
            }
        }
    }
}

struct Call {
    args: Vec<Arc<dyn PhysicalExpr>>,
    of: Box<dyn Groups>,
}

/// A batch, with each call's arguments over its rows and its answers for the first `at` of them, and what it takes of memory.
struct Held {
    batch: RecordBatch,
    args: Vec<Vec<ColumnarValue>>,
    answers: Vec<Vec<ArrayRef>>,
    at: usize,
    size: usize,
}

/// One partition's run of the window.
struct Run {
    schema: SchemaRef,
    keys: Vec<Arc<dyn PhysicalExpr>>,
    calls: Vec<Call>,
    /// The batches not handed up yet: some whose rows all have their answers, and then those of the groups still to end.
    held: VecDeque<Held>,
    /// Where each group starts among the rows not answered yet.
    starts: Vec<usize>,
    /// The keys of the last row taken in.
    last: Option<Vec<ScalarValue>>,
    /// What the held batches take of memory.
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
        let starts = breaks(&keys, self.last.as_ref().is_none_or(|last| *last != first))?;
        self.last = Some(get_row_at_idx(&keys, n - 1)?);
        let mut size = crate::answer::size(&batch);
        // (a literal stays one value; anything else is a column of the batch's rows, which adds to them unless it is the batch's own)
        let mut value = |e: &Arc<dyn PhysicalExpr>| -> Result<ColumnarValue> {
            Ok(match e.evaluate(&batch)? {
                one @ ColumnarValue::Scalar(_) if e.is::<Literal>() => one,
                many => {
                    let column = many.into_array(n)?;
                    size += if e.is::<Column>() { 0 } else { values_size(&column) };
                    ColumnarValue::Array(column)
                }
            })
        };
        let args = self.calls.iter().map(|c| c.args.iter().map(&mut value).collect()).collect::<Result<_>>()?;
        let before: usize = self.held.iter().map(|h| h.batch.num_rows() - h.at).sum();
        self.starts.extend(starts.iter().map(|s| before + s));
        self.held.push_back(Held { batch, args, answers: self.calls.iter().map(|_| vec![]).collect(), at: 0, size });
        self.size += size;
        self.reserve(0)?;
        let Some(last) = starts.last() else { return Ok(()) };
        self.starts.pop();
        self.answer(before + last)?;
        self.starts.push(0);
        Ok(())
    }

    /// The input has ended, and so has the last group.
    fn end(&mut self) -> Result<()> {
        let elapsed = self.baseline.elapsed_compute().clone();
        let _timer = elapsed.timer();
        self.answer(self.held.iter().map(|h| h.batch.num_rows() - h.at).sum())
    }

    /// Answers the next `rows` rows, which are those of whole groups.
    fn answer(&mut self, mut rows: usize) -> Result<()> {
        if rows == 0 {
            return Ok(());
        }
        // (which batches they are in, and up to which row of each)
        let mut parts: Vec<(usize, usize)> = vec![];
        for (i, h) in self.held.iter().enumerate() {
            let some = rows.min(h.batch.num_rows() - h.at);
            if some > 0 {
                parts.push((i, h.at + some));
                rows -= some;
            }
        }
        let cuts: Vec<usize> = parts.iter().scan(0, |all, (i, to)| { *all += to - self.held[*i].at; Some(*all) }).collect();
        for c in 0..self.calls.len() {
            let held = &self.held;
            let part = |j: usize| parts.iter().map(move |(i, to)| (&held[*i].args[c][j], held[*i].at, *to));
            let args = 0..self.calls[c].args.len();
            if parts.len() > 1 {
                self.reserve(args.clone().flat_map(part).map(copied).sum())?; // (what `joined` copies)
            }
            let args = args.map(|j| joined(part(j))).collect::<Result<Vec<_>>>()?;
            let answers = self.calls[c].of.answer(&args, &self.starts, &cuts)?;
            for ((i, _), answer) in parts.iter().zip(answers) {
                let (h, more) = (&mut self.held[*i], values_size(&answer));
                h.answers[c].push(answer);
                h.size += more;
                self.size += more;
            }
        }
        for (i, to) in parts {
            self.held[i].at = to;
        }
        self.starts.clear();
        self.reserve(0)
    }

    /// The oldest batch with its answers, once all its rows have theirs.
    fn whole(&mut self) -> Result<Option<RecordBatch>> {
        let Some(h) = self.held.pop_front_if(|h| h.at == h.batch.num_rows()) else { return Ok(None) };
        let mut columns = h.batch.columns().to_vec();
        for answers in h.answers {
            columns.push(match &answers[..] {
                [answer] => Arc::clone(answer),
                parts => concat(&parts.iter().map(|a| a.as_ref()).collect::<Vec<_>>())?,
            });
        }
        self.size -= h.size;
        self.reserve(0)?;
        Ok(Some(RecordBatch::try_new(Arc::clone(&self.schema), columns)?.record_output(&self.baseline)))
    }

    /// Sets the reservation to what the held batches take, and `more`.
    fn reserve(&self, more: usize) -> Result<()> { self.reservation.try_resize(self.size + more).map_err(|_| refusal(self.pool.as_ref(), true)) }
}

/// The bytes that joining a part of an argument to others copies: of a view, the view alone.
fn copied((value, from, to): (&ColumnarValue, usize, usize)) -> usize {
    match value {
        ColumnarValue::Array(a) if matches!(a.data_type(), DataType::Utf8View | DataType::BinaryView) => (to - from) * size_of::<u128>(),
        ColumnarValue::Array(a) => values_size(&a.slice(from, to - from)),
        ColumnarValue::Scalar(_) => 0,
    }
}

/// One argument over parts of some batches, rows `from..to` of each, as one column; a literal's one value as it is.
fn joined<'a>(parts: impl Iterator<Item = (&'a ColumnarValue, usize, usize)>) -> Result<ColumnarValue> {
    let mut arrays = vec![];
    for (value, from, to) in parts {
        match value {
            ColumnarValue::Array(a) => arrays.push(a.slice(from, to - from)),
            one => return Ok(one.clone()),
        }
    }
    Ok(ColumnarValue::Array(match &arrays[..] {
        [one] => Arc::clone(one),
        parts => concat(&parts.iter().map(|a| a.as_ref()).collect::<Vec<_>>())?,
    }))
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Int32Array, RecordBatch, StringViewArray};
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::datasource::MemTable;
    use datafusion::execution::memory_pool::FairSpillPool;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::prelude::{col, SessionConfig, SessionContext};
    use std::sync::Arc;

    /// 2,000 rows in order, of groups of one to seven rows (or one of them all), in batches of `batch`.
    fn session(batch: usize, one: bool, pool: usize) -> SessionContext {
        let runtime = RuntimeEnvBuilder::new().with_memory_pool(Arc::new(FairSpillPool::new(pool))).build_arc().unwrap();
        let ctx = crate::engine::session(SessionConfig::new().with_target_partitions(1).with_batch_size(batch), runtime);
        let mut groups = (0..2000).flat_map(|g| std::iter::repeat_n(g, if one { 2000 } else { 1 + g as usize * 5 % 7 }));
        let batches: Vec<RecordBatch> = (0..2000usize).step_by(batch).map(|from| {
            let rows = from as i32..(from + batch).min(2000) as i32;
            let g: Int32Array = groups.by_ref().take(rows.len()).collect();
            let s: StringViewArray = rows.clone().map(|v| Some(format!("{v:0100}"))).collect();
            RecordBatch::try_from_iter([("g", Arc::new(g) as _), ("id", Arc::new(Int32Array::from_iter_values(rows)) as _), ("s", Arc::new(s) as _)]).unwrap()
        }).collect();
        let order = vec![vec![col("g").sort(true, false), col("id").sort(true, false)]]; // (so that no sort holds the rows too)
        ctx.register_table("t", Arc::new(MemTable::try_new(batches[0].schema(), vec![batches]).unwrap().with_sort_order(order))).unwrap();
        ctx
    }

    async fn rows(ctx: &SessionContext, sql: &str) -> (Vec<String>, usize) {
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        let row = |b: &RecordBatch, r: usize| b.columns().iter().map(|c| array_value_to_string(c, r).unwrap()).collect::<Vec<_>>().join("|");
        (batches.iter().flat_map(|b| (0..b.num_rows()).map(|r| row(b, r)).collect::<Vec<_>>()).collect(), batches.len())
    }

    /// Groups within a batch, across some and over all of them answer as DataFusion's window answers each alone (as it does beside
    /// a function of its own), and the batches go on as they came.
    #[tokio::test]
    async fn groups_answer_as_each_alone() {
        for (batch, one) in [(1, false), (3, false), (64, false), (2000, false), (64, true), (2000, true)] {
            let ctx = session(batch, one, 64 << 20);
            let over = "OVER (PARTITION BY g ORDER BY id) AS";
            let (ours, batches) = rows(&ctx, &format!("SELECT id, ntile(3) {over} a, ntile(2) {over} b FROM t")).await;
            let (alone, _) = rows(&ctx, &format!("SELECT id, a, b FROM (SELECT id, ntile(3) {over} a, ntile(2) {over} b, percent_rank() {over} c FROM t) x WHERE c >= 0")).await;
            assert_eq!((ours.len(), batches), (2000, 2000usize.div_ceil(batch)), "batches of {batch}");
            assert!(ours == alone, "batches of {batch}: {:?}", ours.iter().zip(&alone).find(|(a, b)| a != b));
        }
        let none = session(64, false, 64 << 20);
        assert_eq!(rows(&none, "SELECT ntile(0) OVER (ORDER BY id) FROM t WHERE id < 0").await.0.len(), 0); // (as Postgres: no row asks)
        assert!(none.sql("SELECT ntile(0) OVER (ORDER BY id) FROM t").await.unwrap().collect().await.is_err());
    }

    /// The rows of a group still to end are counted, once: 2,000 of 120 bytes fit in 400 KB and not in 100, and where they are
    /// groups of a few rows 100 KB are plenty.
    #[tokio::test]
    async fn what_is_held_is_counted_once() {
        let sql = "SELECT s, g, id, ntile(3) OVER (PARTITION BY g ORDER BY id) AS a FROM t";
        assert_eq!(rows(&session(64, true, 400 << 10), sql).await.0.len(), 2000);
        assert_eq!(rows(&session(64, false, 100 << 10), sql).await.0.len(), 2000);
        let refused = session(64, true, 100 << 10).sql(sql).await.unwrap().collect().await.unwrap_err().to_string();
        assert!(refused.contains("a window holds more rows"), "{refused}");
    }
}
