//! A batch whose columns are made as a query reads them only once something reads them. The columns held in memory are
//! narrow (`narrow`), and a scan that hands them up makes every number of every row wide, where a filter right above it
//! drops most rows of most scans: TPC-H q14 keeps one line item in eighty, and the price, the discount and the part of all
//! eighty were made for it, 3 ms of its 19. So such a filter runs as one step with its scan (`Sifts`). Each of its
//! conditions is given the columns it reads, the later ones for the rows still kept alone (`in_turn`), and the rows it
//! hands up are picked from the columns as they are held and made wide then. The keys of a join checked over a scan
//! (`keys_below::KeysExec`), and those the scan looks up itself (`kept_keys`), pick theirs the same way.
//!
//! Where the scan both looks keys up and is filtered, whichever takes less time goes first (`First`): a year's orders are a
//! seventh of them all, but those of the hundred customers a change is of are one in fifteen hundred, so their year is asked
//! of those alone. So do the rows it leaves out by a key that takes a hash to find (`left_out`, `Unread::later`). A condition that may fail on a row goes first always: no key's lookup is to hide what it says.
//!
//! The rows, their order, their errors and the plan (`shown`) are the filter's own.
use crate::clock::Instant;
use crate::in_turn::{trues, turned, InTurn, Kept, Term};
use crate::kept_keys::{Asks, Lookups};
use crate::left_out::LeftOut;
use crate::narrow::{compared, wide, Base};
use crate::shown::{each, in_place, Runs, ShownExec};
use crate::undecided::may_fail;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, RecordBatch, RecordBatchOptions, Scalar, UInt32Array};
use datafusion::arrow::buffer::BooleanBuffer;
#[cfg(feature = "lake")]
use datafusion::arrow::compute::kernels::cmp::{eq, gt, gt_eq, lt, lt_eq, neq};
use datafusion::arrow::compute::{take, FilterBuilder};
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::common::config::ConfigOptions;
use datafusion::common::{internal_err, Result};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{ColumnarValue, Operator};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::coalesce::{LimitedBatchCoalescer, PushBatchStatus};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricBuilder, MetricType, MetricsSet, RatioMetrics};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream};
use futures::{future::BoxFuture, stream::poll_fn, Stream, StreamExt, TryFutureExt, TryStreamExt};
use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

/// A column of a batch as it is held, and how a query reads it.
#[derive(Clone)]
pub(crate) struct Cell {
    pub array: ArrayRef,
    pub of: DataType,
    pub from: Base,
}

impl From<ArrayRef> for Cell {
    /// A column held as a query reads it.
    fn from(array: ArrayRef) -> Cell { Cell { of: array.data_type().clone(), array, from: Base::Itself } }
}

impl Cell {
    /// The column as a query reads it, of the rows `at` or of all of them: made wide once for all.
    pub fn read(&mut self, at: Option<&UInt32Array>) -> Result<ArrayRef> {
        if let Some(at) = at {
            return Ok(wide(&take(&self.array, at, None)?, &self.of, self.from)?);
        }
        self.array = wide(&self.array, &self.of, self.from)?;
        self.from = Base::Itself;
        Ok(self.array.clone())
    }

    /// The rows `at` of it, as they are held.
    pub fn at(&self, at: &UInt32Array) -> Result<Cell> { Ok(Cell { array: take(&self.array, at, None)?, ..self.clone() }) }

    /// The rows, `at` or all, whose value compares so with `than`, where that is told from how it is held (`narrow::compared`).
    fn compared(&self, at: Option<&UInt32Array>, op: Operator, than: &ArrayRef) -> Result<Option<BooleanBuffer>> {
        if matches!(self.from, Base::Itself) && self.of != DataType::Boolean {
            return Ok(None);
        }
        let some = at.map(|at| take(&self.array, at, None)).transpose()?;
        let held = some.as_ref().unwrap_or(&self.array);
        Ok(match (held.as_boolean_opt(), than.as_boolean_opt()) {
            (Some(held), Some(than)) => flags(held, op, than.value(0)),
            _ => compared(held, &self.of, self.from, op, than),
        })
    }

    /// The rows whose value, no NULL, compares so with `value`, one of the column's type: told from how the column is held
    /// where that tells it, or once it is made wide.
    #[cfg(feature = "lake")]
    pub fn compares(&mut self, op: Operator, value: &ArrayRef) -> Result<BooleanBuffer> {
        if let Some(is) = self.compared(None, op, value)? {
            return Ok(is);
        }
        let by = match op {
            Operator::Eq => eq,
            Operator::NotEq => neq,
            Operator::Lt => lt,
            Operator::LtEq => lt_eq,
            Operator::Gt => gt,
            Operator::GtEq => gt_eq,
            op => return internal_err!("{op} compares no two values"),
        };
        let is = by(&self.read(None)?, &Scalar::new(value))?;
        trues(ColumnarValue::from(Arc::new(is) as ArrayRef), self.array.len())
    }
}

/// The rows of a BOOLEAN that compare so with `than`, 64 at once: Arrow's kernel makes a byte's work of each row, a third of a sum
/// over a keyed table, whose every scan asks `_deleted IS DISTINCT FROM true`.
fn flags(held: &BooleanArray, op: Operator, than: bool) -> Option<BooleanBuffer> {
    if !matches!(op, Operator::Eq | Operator::NotEq | Operator::IsDistinctFrom | Operator::IsNotDistinctFrom) {
        return None;
    }
    let is = if than != (op == Operator::NotEq) { held.values().clone() } else { !held.values() };
    let is = held.nulls().map_or_else(|| is.clone(), |valid| &is & valid.inner()); // (a null compares with neither)
    Some(if op == Operator::IsDistinctFrom { !&is } else { is })
}

/// A batch's columns as they are held (the module's doc), and its rows.
pub(crate) struct Unread {
    pub cells: Vec<Cell>,
    pub rows: usize,
    /// What some of its rows are to be left out by yet, each beside the columns of their key (`Unread::stay`).
    pub later: Vec<(Vec<Cell>, Arc<LeftOut>)>,
}

impl From<RecordBatch> for Unread {
    fn from(b: RecordBatch) -> Unread {
        let rows = b.num_rows();
        Unread::of(b.columns().iter().map(|a| Cell::from(a.clone())).collect(), rows)
    }
}

impl Unread {
    /// `rows` rows, the columns `cells`.
    pub fn of(cells: Vec<Cell>, rows: usize) -> Unread { Unread { cells, rows, later: vec![] } }

    /// Those of the rows `kept` that aren't left out by their key.
    fn stay(&mut self, kept: Kept) -> Result<Kept> { self.later.iter_mut().try_fold(kept, |kept, (key, out)| out.among(key, kept)) }

    /// The rows (`at`, or all) a condition is true on: it is given the columns it reads, which `schema` names.
    pub fn trues(&mut self, t: &Term, schema: &SchemaRef, at: Option<&UInt32Array>) -> Result<BooleanBuffer> {
        if let (Some((op, than)), &[c]) = (&t.than, &t.reads[..]) {
            if let Some(is) = self.cells[c].compared(at, *op, than)? {
                return Ok(is);
            }
        }
        let rows = at.map_or(self.rows, |at| at.len());
        let columns = t.reads.iter().map(|&c| self.cells[c].read(at)).collect::<Result<_>>()?;
        let read = RecordBatch::try_new_with_options(schema.clone(), columns, &RecordBatchOptions::new().with_row_count(Some(rows)))?;
        trues(t.narrow.evaluate(&read)?, rows)
    }

    /// Its columns `out` (all of them: None) of the rows kept, still unread. (None are left out later: `stay` said which are kept.)
    pub fn kept(self, kept: Kept, out: Option<&[usize]>) -> Result<Unread> {
        let cells = match out {
            Some(out) => out.iter().map(|&c| self.cells[c].clone()).collect(),
            None => self.cells,
        };
        let of = |rows: usize, pick: &dyn Fn(&ArrayRef) -> Result<ArrayRef>| {
            Ok(Unread::of(cells.iter().map(|c| Ok(Cell { array: pick(&c.array)?, ..c.clone() })).collect::<Result<_>>()?, rows))
        };
        match kept {
            Kept::All => Ok(Unread::of(cells, self.rows)),
            Kept::At(at) => of(at.len(), &|a| Ok(take(a, &at, None)?)),
            Kept::Some(mask) => {
                let f = FilterBuilder::new(&BooleanArray::new(mask, None)).optimize().build();
                of(f.count(), &|a| Ok(f.filter(a)?))
            }
        }
    }

    /// The batch as a query reads it, `schema` its columns'.
    pub fn whole(mut self, schema: &SchemaRef) -> Result<RecordBatch> {
        let columns = self.cells.iter_mut().map(|c| c.read(None)).collect::<Result<_>>()?;
        Ok(RecordBatch::try_new_with_options(schema.clone(), columns, &RecordBatchOptions::new().with_row_count(Some(self.rows)))?)
    }

    /// The same rows in batches of at most `most`, as a scan gives them out (`datafusion.execution.batch_size`).
    fn split(self, most: usize) -> impl Iterator<Item = Unread> + Send {
        let most = most.max(1);
        (0..self.rows.div_ceil(most).max(1)).map(move |i| {
            let (at, rows) = (i * most, most.min(self.rows - i * most));
            let cut = |cells: &[Cell]| cells.iter().map(|c| Cell { array: c.array.slice(at, rows), ..c.clone() }).collect();
            Unread { cells: cut(&self.cells), rows, later: self.later.iter().map(|(key, out)| (cut(key), out.clone())).collect() }
        })
    }

    /// The memory its columns hold.
    pub fn bytes(&self) -> usize { self.cells.iter().map(|c| c.array.get_array_memory_size()).sum() }
}

/// The batches of a scan's partition, as they are held.
pub(crate) type Batches = Box<dyn Iterator<Item = Result<Unread>> + Send>;

/// The batches a step takes in one go before it lets the other tasks on its thread run.
pub(crate) const TURN: usize = 64;

/// `plan`'s partition `p` where it is a scan of columns held narrow, and the keys to look its rows up by; None for any
/// other step. `later`: does the caller leave out the rows whose key is found by a hash itself (`Unread::stay`)?
#[cfg(feature = "lake")]
fn held(plan: &Arc<dyn ExecutionPlan>, p: usize, ctx: &TaskContext, later: bool) -> Option<(Batches, Lookups)> {
    let most = ctx.session_config().batch_size();
    let (batches, keys) = crate::hot::unread(plan, p, later)?;
    let split = move |b: Result<Unread>| {
        let (b, e) = b.map_or_else(|e| (None, Some(Err(e))), |b| (Some(b), None));
        b.into_iter().flat_map(move |b| b.split(most)).map(Ok).chain(e)
    };
    Some((Box::new(batches.flat_map(split)), keys))
}
#[cfg(not(feature = "lake"))]
fn held(_: &Arc<dyn ExecutionPlan>, _: usize, _: &TaskContext, _: bool) -> Option<(Batches, Lookups)> { None }

/// What a scan of columns held in memory waits for before its rows are read (`hot::ready`): None where it waits for nothing.
#[cfg(feature = "lake")]
fn ready(plan: &Arc<dyn ExecutionPlan>, ctx: &Arc<TaskContext>) -> Option<BoxFuture<'static, Result<()>>> { crate::hot::ready(plan, ctx) }
#[cfg(not(feature = "lake"))]
fn ready(_: &Arc<dyn ExecutionPlan>, _: &Arc<TaskContext>) -> Option<BoxFuture<'static, Result<()>>> { None }

/// Whether `plan` is a scan of columns held narrow.
#[cfg(feature = "lake")]
fn holds(plan: &Arc<dyn ExecutionPlan>) -> bool { crate::hot::narrow(plan) }
#[cfg(not(feature = "lake"))]
fn holds(_: &Arc<dyn ExecutionPlan>) -> bool { false }

/// `plan` as a scan of hot columns that looks up the keys of a join with its `column` (`kept_keys`); None for another step,
/// or where it doesn't pay.
#[cfg(feature = "lake")]
pub(crate) fn asked(plan: &Arc<dyn ExecutionPlan>, column: usize, join: &Asks) -> Option<Arc<dyn ExecutionPlan>> { crate::hot::asked(plan, column, join) }
#[cfg(not(feature = "lake"))]
pub(crate) fn asked(_: &Arc<dyn ExecutionPlan>, _: usize, _: &Asks) -> Option<Arc<dyn ExecutionPlan>> { None }

/// `plan` as a scan of hot columns that leaves out the rows whose key, its `column`, is one of `out` (`left_out`); None for
/// another step, or a column that isn't looked up by its number (the join's own may be a wider one, cast from it).
#[cfg(feature = "lake")]
pub(crate) fn leaving(plan: &Arc<dyn ExecutionPlan>, column: usize, out: &Arc<LeftOut>) -> Option<Arc<dyn ExecutionPlan>> {
    let number = plan.schema().fields().get(column).is_some_and(|f| crate::kept_keys::told(f.data_type()));
    if number { crate::hot::leaving(plan, &[column], out) } else { None }
}
#[cfg(not(feature = "lake"))]
pub(crate) fn leaving(_: &Arc<dyn ExecutionPlan>, _: usize, _: &Arc<LeftOut>) -> Option<Arc<dyn ExecutionPlan>> { None }

/// `plan` where it is a scan that does so.
#[cfg(feature = "lake")]
pub(crate) fn leaves(plan: &Arc<dyn ExecutionPlan>, column: usize, out: &Arc<LeftOut>) -> Option<Arc<dyn ExecutionPlan>> { crate::hot::leaves(plan, &[column], out).then(|| plan.clone()) }
#[cfg(not(feature = "lake"))]
pub(crate) fn leaves(_: &Arc<dyn ExecutionPlan>, _: usize, _: &Arc<LeftOut>) -> Option<Arc<dyn ExecutionPlan>> { None }

/// A plan's batches, some or all of their columns unread.
pub(crate) type Rows = Pin<Box<dyn Stream<Item = Result<Unread>> + Send>>;

/// The batches of `s`, read already.
pub(crate) fn rows(s: SendableRecordBatchStream) -> Rows { s.map_ok(Unread::from).boxed() }

/// `plan`'s partition `p`, its columns as they are held where it is a scan of columns held narrow.
pub(crate) fn stream(plan: &Arc<dyn ExecutionPlan>, p: usize, ctx: Arc<TaskContext>) -> Result<Rows> {
    if let Some(ready) = ready(plan, &ctx) {
        let plan = plan.clone();
        return Ok(async move { ready.await?; stream(&plan, p, ctx) }.try_flatten_stream().boxed());
    }
    let Some((mut batches, keys)) = held(plan, p, &ctx, false) else { return Ok(rows(plan.execute(p, ctx)?)) };
    let mut took = 0;
    Ok(poll_fn(move |cx| loop {
        took += 1;
        if took % TURN == 0 {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        let Some(b) = batches.next() else { return Poll::Ready(None) };
        let cut = |b: Unread| {
            let kept = keys.cut(&b, Kept::All);
            b.kept(kept, None)
        };
        match b.and_then(cut) {
            Ok(b) if b.rows == 0 => {}
            b => return Poll::Ready(Some(b)),
        }
    }).boxed())
}

/// How a filter runs as one step with its scan (the module's doc).
#[derive(Debug, Clone)]
struct Sifted {
    turn: Arc<InTurn>,
    schemas: Arc<[Vec<SchemaRef>]>, // (each condition's columns, as each of its `ways` reads them)
    fails: bool, // (some condition may, on some row)
    metrics: ExecutionPlanMetricsSet,
}

/// `plan`, a filter right above a scan of columns held narrow, as one step with it.
fn sifted(plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn Runs>>> {
    let Some(f) = plan.downcast_ref::<FilterExec>().filter(|f| holds(f.input())) else { return Ok(None) };
    let turn = InTurn::of(f.predicate())?;
    let schema = f.input().schema();
    let schemas = turn.terms().iter().map(|t| t.ways().map(|t| Ok(Arc::new(schema.project(&t.reads)?))).collect()).collect::<Result<_>>()?;
    let fails = may_fail(f.predicate(), &schema);
    Ok(Some(Arc::new(Sifted { turn: Arc::new(turn), schemas, fails, metrics: ExecutionPlanMetricsSet::new() })))
}

impl Runs for Sifted {
    fn again(&self, plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn Runs>>> {
        match sifted(plan)? {
            Some(runs) => Ok(Some(runs)),
            None => in_place(turned, plan), // (over another scan now: a filter as any other)
        }
    }

    fn execute(&self, shown: &Arc<dyn ExecutionPlan>, p: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let Some(f) = shown.downcast_ref::<FilterExec>() else { return internal_err!("a filter was sifted, not {}", shown.name()) };
        if let Some(ready) = ready(f.input(), &ctx) {
            let (own, plan) = (self.clone(), shown.clone());
            let rows = async move { ready.await?; own.execute(&plan, p, ctx) }.try_flatten_stream();
            return Ok(Box::pin(RecordBatchStreamAdapter::new(shown.schema(), rows)));
        }
        // (a condition that may fail asks no row that is left out: the scan leaves them out itself then)
        let turns = !self.fails;
        let Some((batches, keys)) = held(f.input(), p, &ctx, turns) else { return shown.clone().execute(p, ctx) };
        let schema = shown.schema();
        let mut sift = Sift::new(batches, schema.clone(), f.batch_size(), f.fetch());
        let (turn, schemas, out) = (self.turn.clone(), self.schemas.clone(), f.projection().as_ref().map(|out| out.to_vec()));
        let baseline = BaselineMetrics::new(&self.metrics, p);
        let selectivity: RatioMetrics = MetricBuilder::new(&self.metrics).with_type(MetricType::Summary).ratio_metrics("selectivity", p);
        let mut first = First::default();
        let sifted = move |cx: &mut Context<'_>| {
            let time = baseline.elapsed_compute().timer();
            let got = sift.poll(cx, &mut |mut b| {
                selectivity.add_total(b.rows);
                let of = b.rows;
                let filter = |b: &mut Unread, kept| turn.kept(of, kept, &mut |i, t, at| t.settled(&mut |way, t| b.trues(t, &schemas[i][way], at)));
                let by_keys = |b: &mut Unread, kept| b.stay(keys.cut(b, kept));
                let kept = match turns && (keys.told() || !b.later.is_empty()) {
                    true => first.of(of, |keys_first| match keys_first {
                        true => by_keys(&mut b, Kept::All).and_then(|kept| filter(&mut b, kept)),
                        false => filter(&mut b, Kept::All).and_then(|kept| by_keys(&mut b, kept)),
                    })?,
                    false => filter(&mut b, Kept::All).map(|kept| keys.cut(&b, kept))?,
                };
                b.kept(kept, out.as_deref())
            });
            drop(time);
            if let Poll::Ready(Some(Ok(b))) = &got {
                selectivity.add_part(b.num_rows());
            }
            baseline.record_poll(got)
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, poll_fn(sifted))))
    }

    fn metrics(&self) -> Option<MetricsSet> { Some(self.metrics.clone_inner()) }
}

/// Which goes first over a scan's batches, its filter or its lookup of keys: each does in turn for a few of them, and then the
/// one that took less time a row. (What they cost and how many rows each leaves the other isn't known before.)
struct First {
    tried: usize,
    least: [f64; 2], // (seconds a row: the filter first, the keys first. The least, as a thread may be made to wait)
}

impl Default for First {
    fn default() -> First { First { tried: 0, least: [f64::INFINITY; 2] } }
}

impl First {
    /// The batches each goes first for before one does.
    const TRIES: usize = 3;

    /// Does what `cut` does to a batch of `rows`, told whether the keys go first.
    fn of<T>(&mut self, rows: usize, cut: impl FnOnce(bool) -> T) -> T {
        if self.tried == 2 * Self::TRIES {
            return cut(self.least[1] < self.least[0]);
        }
        let (keys, began) = (self.tried % 2, Instant::now());
        let kept = cut(keys == 1);
        self.least[keys] = self.least[keys].min(began.elapsed().as_secs_f64() / rows.max(1) as f64);
        self.tried += 1;
        kept
    }
}

/// A partition of a scan whose batches are cut as they are read (a filter's conditions, a join's keys), and small ones put
/// together, as a filter puts its own.
pub(crate) struct Sift {
    batches: Option<Batches>, // (None: read to the end, or as many rows as were asked for)
    took: usize, // (of them, so far)
    schema: SchemaRef,
    most: usize,
    fetch: Option<usize>,
    made: LimitedBatchCoalescer,
    ready: VecDeque<RecordBatch>, // (those that go up before what `made` holds)
}

impl Sift {
    /// Of `schema`'s columns, in batches of about `most` rows; `fetch` rows in all.
    pub fn new(batches: Batches, schema: SchemaRef, most: usize, fetch: Option<usize>) -> Sift {
        Sift { batches: Some(batches), took: 0, made: LimitedBatchCoalescer::new(schema.clone(), most, fetch), ready: VecDeque::new(), most, fetch, schema }
    }

    /// Its next batch, of what `cut` leaves of the scan's.
    pub fn poll(&mut self, cx: &mut Context<'_>, cut: &mut dyn FnMut(Unread) -> Result<Unread>) -> Poll<Option<Result<RecordBatch>>> {
        loop {
            if let Some(b) = self.ready.pop_front().or_else(|| self.made.next_completed_batch()) {
                return Poll::Ready(Some(Ok(b)));
            }
            let Some(batches) = &mut self.batches else { return Poll::Ready(None) };
            self.took += 1;
            if self.took % TURN == 0 {
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            let more = match batches.next() {
                Some(b) => b.and_then(|b| {
                    let read = b.rows;
                    cut(b).and_then(|b| self.push(b, read))
                }),
                None => Ok(false),
            };
            match more {
                Ok(true) => {}
                Ok(false) => {
                    self.batches = None;
                    if let Err(e) = self.made.finish() {
                        return Poll::Ready(Some(Err(e)));
                    }
                }
                Err(e) => return Poll::Ready(Some(Err(e))),
            }
        }
    }

    /// Takes the rows `b` has left of the `read` it came with, made wide; whether it takes more. A big batch that lost none
    /// goes up as it is, after what came before it: the rows of a scan nothing is dropped from are never copied.
    fn push(&mut self, b: Unread, read: usize) -> Result<bool> {
        if b.rows == 0 {
            return Ok(true);
        }
        let b = b.whole(&self.schema)?;
        if b.num_rows() < read || read * 2 < self.most || self.fetch.is_some() {
            return Ok(matches!(self.made.push_batch(b)?, PushBatchStatus::Continue));
        }
        if !self.made.is_empty() {
            let mut before = std::mem::replace(&mut self.made, LimitedBatchCoalescer::new(self.schema.clone(), self.most, None));
            before.finish()?;
            self.ready.extend(std::iter::from_fn(|| before.next_completed_batch()));
        }
        self.ready.push_back(b);
        Ok(true)
    }
}

/// Each filter right above a scan of columns held narrow runs as one step with it (the module's doc).
#[derive(Debug)]
pub struct Sifts;

impl crate::optimize::PhysicalLooks for Sifts {
    fn looks(&self, plan: &Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> bool {
        crate::optimize::any_exec(plan, &mut |p| ShownExec::as_is(p) && p.downcast_ref::<FilterExec>().is_some_and(|f| holds(f.input())))
    }
}

impl PhysicalOptimizerRule for Sifts {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> { each(plan, &sifted) }
    fn name(&self) -> &str { "sifts" }
    fn schema_check(&self) -> bool { true }
}

#[cfg(all(test, feature = "lake"))]
pub(crate) mod tests {
    use super::*;
    use crate::narrow::narrow;
    use datafusion::arrow::array::{Date32Array, Decimal128Array, Float64Array, Int64Array, StringViewArray};
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::physical_plan::displayable;
    use datafusion::prelude::{SessionConfig, SessionContext};

    /// 20 batches of 1,000 rows, whose numbers are held in one, two or four bytes: `k` 0..20,000, `p` a price with NULLs, `d` a
    /// day, `x` a double of two places, `s` a text with NULLs.
    fn batches() -> Vec<RecordBatch> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("p", DataType::Decimal128(15, 2), true),
            Field::new("d", DataType::Date32, false),
            Field::new("x", DataType::Float64, false),
            Field::new("s", DataType::Utf8View, true),
        ]));
        (0..20i64).map(|b| {
            let of = move || b * 1000..b * 1000 + 1000;
            let price = Decimal128Array::from_iter(of().map(|i| (i % 7 != 0).then_some((i * 7919 % 1_000_000) as i128))).with_precision_and_scale(15, 2).unwrap();
            let columns: Vec<ArrayRef> = vec![
                Arc::new(Int64Array::from_iter_values(of())),
                Arc::new(price),
                Arc::new(Date32Array::from_iter_values(of().map(|i| 19_000 + (i * 17 % 900) as i32))),
                Arc::new(Float64Array::from_iter_values(of().map(|i| (i * 13 % 1001) as f64 / 100.0))),
                Arc::new(StringViewArray::from_iter(of().map(|i| (i % 5 != 0).then(|| ["x", "y", "a text past twelve bytes"][i as usize % 3])))),
            ];
            RecordBatch::try_new(schema.clone(), columns).unwrap()
        }).collect()
    }

    /// A column as a scan holds it.
    pub(crate) fn held(a: ArrayRef) -> Cell {
        let ranges = crate::scan::bounds(std::slice::from_ref(&a));
        let of = a.data_type().clone();
        let (mut arrays, from) = narrow(vec![a], ranges.as_ref());
        Cell { array: arrays.swap_remove(0), of, from: from[0] }
    }

    /// A session as the engine's over `t`, held in memory, but for the physical rule named.
    pub(crate) fn session_of(t: &[RecordBatch], without: &str) -> SessionContext {
        let rules = crate::optimize::physical_rules().into_iter().filter(|r| r.name() != without).collect();
        let state = SessionStateBuilder::new()
            .with_config(crate::optimize::config(SessionConfig::new().with_target_partitions(2)))
            .with_default_features()
            .with_analyzer_rules(crate::optimize::analyzer_rules())
            .with_optimizer_rules(crate::optimize::rules())
            .with_physical_optimizer_rules(rules)
            .build();
        let ctx = SessionContext::new_with_state(state);
        ctx.register_table("t", crate::hot::tests::table(t)).unwrap();
        ctx
    }

    /// One over the batches and `few`, 3 keys; with `Sifts` or without it.
    fn session(sifts: bool) -> SessionContext {
        let ctx = session_of(&batches(), if sifts { "" } else { "sifts" });
        ctx.register_batch("few", RecordBatch::try_from_iter([("k", Arc::new(Int64Array::from(vec![7, 3001, 19_999])) as ArrayRef)]).unwrap()).unwrap();
        ctx
    }

    /// The query's plan text, its rows (sorted) or its error, and whether a filter ran as one step with its scan.
    async fn run(ctx: &SessionContext, sql: &str) -> (String, String, bool) {
        let (plan, rows) = ran(ctx, sql).await;
        let text = displayable(plan.as_ref()).indent(true).to_string();
        (text, rows, format!("{plan:?}").contains("Sifted {"))
    }

    /// The query's plan, once run, and its rows (sorted) or its error.
    pub(crate) async fn ran(ctx: &SessionContext, sql: &str) -> (Arc<dyn ExecutionPlan>, String) {
        let plan = ctx.sql(sql).await.unwrap().create_physical_plan().await.unwrap();
        (plan.clone(), rows_of(ctx, plan).await)
    }

    /// The rows of `plan`, sorted, or its error.
    pub(crate) async fn rows_of(ctx: &SessionContext, plan: Arc<dyn ExecutionPlan>) -> String {
        match datafusion::physical_plan::collect(plan, ctx.task_ctx()).await {
            Ok(rows) => {
                let text = pretty_format_batches(&rows).unwrap().to_string();
                let mut lines: Vec<&str> = text.lines().collect();
                lines.sort_unstable();
                lines.join("\n")
            }
            Err(e) => e.to_string(),
        }
    }

    /// The rows of a batch none were dropped from go up as they are, in their order, though a part of a batch came before it.
    #[test]
    fn a_batch_nothing_is_dropped_from_is_not_copied() {
        let batch = |from: i64| RecordBatch::try_from_iter([("k", Arc::new(Int64Array::from_iter_values(from..from + 1000)) as ArrayRef)]).unwrap();
        let all: Vec<RecordBatch> = (0..5).map(|b| batch(b * 1000)).collect();
        let mut sift = Sift::new(Box::new(all.clone().into_iter().map(|b| Ok(Unread::from(b)))), all[0].schema(), 1000, None);
        let mut n = 0;
        let mut cut = |b: Unread| {
            n += 1;
            let some = UInt32Array::from_iter_values(0..100);
            b.kept(if n == 1 || n == 4 { Kept::At(some) } else { Kept::All }, None)
        };
        let mut got = vec![];
        while let Poll::Ready(Some(b)) = sift.poll(&mut Context::from_waker(std::task::Waker::noop()), &mut cut) {
            got.push(b.unwrap());
        }
        assert_eq!(got.iter().map(|b| b.num_rows()).collect::<Vec<_>>(), [100, 1000, 1000, 100, 1000]);
        for (b, of) in [(1, 1), (2, 2), (4, 4)] {
            assert_eq!(got[b].column(0).to_data().buffers()[0].as_ptr(), all[of].column(0).to_data().buffers()[0].as_ptr(), "not a copy");
        }
    }

    #[tokio::test]
    async fn a_filter_over_columns_held_narrow_keeps_the_rows_and_the_plan_it_did() {
        let (with, without) = (session(true), session(false));
        for sql in [
            "SELECT * FROM t WHERE d = DATE '2023-01-05'",
            "SELECT k, p * x AS y FROM t WHERE d >= DATE '2022-06-01' AND d < DATE '2022-07-01' AND x > 2.5 AND s = 'y'",
            "SELECT s, count(*), sum(p), min(x) FROM t WHERE p > 5000 AND x < 3 GROUP BY s",
            "SELECT p FROM t WHERE k % 2 = 0", // (half, past the narrow way to pick rows)
            "SELECT p, s FROM t WHERE x >= 0", // (all)
            "SELECT * FROM t WHERE p > 5000 AND p < 100", // (none)
            "SELECT count(*) FROM t WHERE s IS NULL AND p IS NULL",
            "SELECT count(*) FROM (SELECT * FROM t WHERE x > 1 LIMIT 1234)",
            "SELECT k FROM t WHERE k < 50 AND 100 / (k - 7) > 1", // (an error on a row both work the division out for)
            "SELECT t.* FROM t JOIN few USING (k) WHERE d > DATE '2022-01-01' AND x >= 0 AND p > 0 AND length(s) > 0 AND t.k % 3 < 3 AND p * 2 > 1",
            "SELECT count(*), sum(n) FROM few JOIN (SELECT k, count(p) AS n FROM t WHERE x < 9 GROUP BY k) USING (k)",
        ] {
            let ((plan, rows, sifted), (as_was, expected, no)) = (run(&with, sql).await, run(&without, sql).await);
            assert!(sifted || plan.contains("KeysExec"), "{sql}: no filter runs with its scan\n{plan}");
            assert!(!no, "{sql}");
            assert_eq!(plan, as_was, "{sql}");
            assert_eq!(rows, expected, "{sql}");
        }
    }

    /// A condition that fails on a row another settles is worked out beside it (`undecided.rs`), over all the rows or the few
    /// that are left.
    #[tokio::test]
    async fn a_sifted_condition_fails_on_no_row_another_settles() {
        let (with, without) = (session(true), session(false));
        for sql in [
            "SELECT k FROM t WHERE k <> 7 AND 100 / (k - 7) > 1",
            "SELECT k, s FROM t WHERE 100 / (k - 7007) > 1 AND k <> 7007 AND s = 'y'",
            "SELECT k, p FROM t WHERE d = DATE '2023-01-05' AND 1000 / (k % 3) > 1 AND k % 3 <> 0",
        ] {
            let ((plan, rows, sifted), (_, expected, _)) = (run(&with, sql).await, run(&without, sql).await);
            assert!(sifted && rows.contains("| k"), "{sql}: {rows}\n{plan}");
            assert_eq!(rows, expected, "{sql}");
        }
    }

    /// EXPLAIN ANALYZE says of the filter and the scan what it did.
    #[tokio::test]
    async fn a_sifted_filter_counts_the_rows_it_read_and_kept() {
        for sifts in [true, false] {
            let ctx = session(sifts);
            let plan = ctx.sql("SELECT p FROM t WHERE x < 1").await.unwrap().create_physical_plan().await.unwrap();
            let kept: usize = datafusion::physical_plan::collect(plan.clone(), ctx.task_ctx()).await.unwrap().iter().map(|b| b.num_rows()).sum();
            let mut seen = vec![];
            fn walk(p: &Arc<dyn ExecutionPlan>, seen: &mut Vec<(String, Option<usize>)>) {
                seen.push((p.name().to_string(), p.metrics().and_then(|m| m.output_rows())));
                p.children().into_iter().for_each(|c| walk(c, seen));
            }
            walk(&plan, &mut seen);
            assert!(seen.contains(&("FilterExec".into(), Some(kept))), "{sifts}: {kept} {seen:?}");
            assert!(seen.contains(&("DataSourceExec".into(), Some(20_000))), "{sifts}: {seen:?}");
        }
    }

    /// The rows a filter keeps are picked from the columns as they are held: only what a condition or the query reads is
    /// made wide, and of the rows still kept alone.
    #[test]
    fn a_column_no_condition_reads_is_made_wide_for_the_rows_kept_alone() {
        let b = batches().swap_remove(3);
        let mut unread = Unread::of(b.columns().iter().cloned().map(held).collect(), 1000);
        assert!(unread.cells[1].array.data_type() != b.column(1).data_type(), "the price is held narrow");
        unread.cells[0].read(None).unwrap();
        assert_eq!(&unread.cells[0].array, b.column(0), "a column read whole is wide from then on");
        let at = UInt32Array::from(vec![4, 8, 900]);
        assert_eq!(&unread.cells[1].read(Some(&at)).unwrap(), &take(b.column(1), &at, None).unwrap());
        for (kept, rows) in [(Kept::At(at.clone()), at.clone()), (Kept::Some(BooleanBuffer::collect_bool(1000, |i| i % 3 == 0)), (0..1000).filter(|i| i % 3 == 0).collect()), (Kept::All, (0..1000).collect())] {
            let all = Unread::of(unread.cells.clone(), 1000);
            let some = all.kept(kept, Some(&[3, 1])).unwrap();
            assert_eq!(some.rows, rows.len());
            assert!(some.cells[1].array.data_type() != b.column(1).data_type() && some.cells[1].array.len() == rows.len(), "still narrow, and the rows kept alone");
            let schema = Arc::new(b.schema().project(&[3, 1]).unwrap());
            let expected: Vec<ArrayRef> = [3, 1].iter().map(|&c| take(b.column(c), &rows, None).unwrap()).collect();
            assert_eq!(some.whole(&schema).unwrap(), RecordBatch::try_new(schema, expected).unwrap());
        }
    }

    /// A BOOLEAN compared with a constant 64 rows at once says what Arrow says of each row, nulls and a batch's part too.
    #[test]
    fn a_boolean_is_compared_as_arrow_compares_it() {
        use datafusion::arrow::compute::kernels::cmp::{distinct, not_distinct};
        let some = BooleanArray::from_iter((0..200).map(|i| (i % 7 != 0).then_some(i % 3 == 0)));
        let all = BooleanArray::from_iter((0..200).map(|i| Some(i % 5 == 0)));
        for of in [some.slice(3, 150), all.slice(1, 70), some, all.slice(0, 0)] {
            for than in [true, false] {
                let value = BooleanArray::from(vec![than]);
                let value = Scalar::new(&value);
                let kernels: [(Operator, fn(&dyn datafusion::arrow::array::Datum, &dyn datafusion::arrow::array::Datum) -> _); 4] =
                    [(Operator::Eq, eq), (Operator::NotEq, neq), (Operator::IsDistinctFrom, distinct), (Operator::IsNotDistinctFrom, not_distinct)];
                for (op, kernel) in kernels {
                    let want: BooleanArray = kernel(&of, &value).unwrap();
                    let want: Vec<bool> = want.iter().map(|b| b.unwrap_or(false)).collect();
                    assert_eq!(flags(&of, op, than).unwrap().iter().collect::<Vec<_>>(), want, "{op} {than}");
                }
                assert!(flags(&of, Operator::Lt, than).is_none());
            }
        }
    }

    /// The filter and the lookup of keys each go first for a few batches, and then the one that took less time a row does.
    #[test]
    fn what_takes_less_time_goes_first() {
        for slow in [true, false] {
            let mut first = First::default();
            let went: Vec<bool> = (0..12).map(|_| first.of(100, |keys_first| {
                if keys_first == slow {
                    std::thread::sleep(std::time::Duration::from_millis(3));
                }
                keys_first
            })).collect();
            assert_eq!(went[..6], [false, true, false, true, false, true]);
            assert_eq!(went[6..], [!slow; 6]);
        }
    }
}
