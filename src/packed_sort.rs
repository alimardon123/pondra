//! A sort by numbers, moments and booleans, which packs a row's keys into one number.
//!
//! DataFusion's sort puts each batch of 8,192 rows in order as it comes and then merges as many runs as there were batches, by
//! comparing the rows at the runs' heads: seven or eight comparisons a row, each of two places in memory. Where the keys hold
//! numbers, their places in the order fit in few bits: a key of half a million values takes 19, a moment to the microsecond in
//! a year 45. `PackedSortExec` holds its input, writes each row as one number of 128 bits (every key's place between the
//! least and the greatest value met, a NULL's before or after them all, and last where the row is held), and sorts those numbers.
//! They are dealt by their first bits into runs as they are written, and a run is sorted when its rows are asked for: one that
//! is long still, as where a few values are far from the others, is dealt again first.
//!
//! The order is the one DataFusion's sort gives, and rows that tie by every key stay as they came (its own may give them in any
//! order). Where a row's keys take more than 128 bits, or the memory for all the rows is refused, DataFusion's sort takes what is
//! held and the rest: it spills.

use crate::optimize::execs_up;
use datafusion::arrow::array::{make_array, Array, ArrayData, ArrayRef, AsArray, BooleanBufferBuilder, RecordBatch};
use datafusion::arrow::buffer::{Buffer, NullBuffer};
use datafusion::arrow::compute::interleave_record_batch;
use datafusion::arrow::datatypes::{ArrowNativeType, DataType, Decimal128Type, Schema, SchemaRef};
use datafusion::arrow::error::ArrowError;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNodeRecursion};
use datafusion::common::{Result, Statistics};
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::{Distribution, LexOrdering, PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::coop::make_cooperative;
use datafusion::physical_plan::execution_plan::CardinalityEffect;
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, Time};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::stream::{EmptyRecordBatchStream, RecordBatchStreamAdapter};
use datafusion::physical_plan::{ChildStats, DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties, SendableRecordBatchStream, StatisticsArgs};
use futures::{StreamExt, TryStreamExt};
use std::sync::{Arc, Mutex};

/// Puts `PackedSortExec` in the place of each sort of all its rows by keys it can pack.
#[derive(Debug)]
pub struct PackedSorts;

impl PhysicalOptimizerRule for PackedSorts {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        execs_up(plan, &mut |p| {
            let packed = p.downcast_ref::<SortExec>().filter(|s| packs(s)).map(|s| PackedSortExec::new(s.clone()));
            Ok(match packed {
                Some(s) => Transformed::yes(Arc::new(s) as Arc<dyn ExecutionPlan>),
                None => Transformed::no(p),
            })
        })
        .data()
    }

    fn name(&self) -> &str { "packed_sorts" }

    fn schema_check(&self) -> bool { true }
}

/// Whether `sort` puts all its rows in order, by keys whose values `places` tells.
fn packs(sort: &SortExec) -> bool {
    let schema = sort.input().schema();
    sort.fetch().is_none() && !schema.fields().is_empty() && sort.expr().iter().all(|k| k.expr.data_type(&schema).is_ok_and(|t| places(&t).is_some()))
}

/// The memory a sort that spills starts with, at least.
const LEAST: usize = 2 << 20;

/// The most runs the rows are dealt into, as bits, and the rows a run is worth its own for. A run past `LONG` rows is dealt
/// into runs of its own before it is sorted.
const RUNS: u32 = 8;
const RUN: usize = 8192;
const LONG: usize = 8 * RUN;

/// `sort`, done as this file's head says. It tells and shows itself as DataFusion's: how it sorts is its own affair.
#[derive(Debug)]
pub(crate) struct PackedSortExec {
    sort: SortExec,
    metrics: ExecutionPlanMetricsSet,
    /// The sorts of DataFusion's that took over: what they spilled is told as this one's.
    others: Arc<Mutex<Vec<Arc<dyn ExecutionPlan>>>>,
}

impl PackedSortExec {
    fn new(sort: SortExec) -> Self { PackedSortExec { sort, metrics: ExecutionPlanMetricsSet::new(), others: Arc::default() } }
}

impl DisplayAs for PackedSortExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result { self.sort.fmt_as(t, f) }
}

impl ExecutionPlan for PackedSortExec {
    fn name(&self) -> &str { "SortExec" }

    fn properties(&self) -> &Arc<PlanProperties> { self.sort.properties() }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> { self.sort.children() }

    fn required_input_distribution(&self) -> Vec<Distribution> { self.sort.required_input_distribution() }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> { self.sort.benefits_from_input_partitioning() }

    fn apply_expressions(&self, f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> { self.sort.apply_expressions(f) }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> { self.sort.child_stats_requests(partition) }

    fn statistics_from_inputs(&self, input: &[Arc<Statistics>], args: &StatisticsArgs) -> Result<Arc<Statistics>> { self.sort.statistics_from_inputs(input, args) }

    fn cardinality_effect(&self) -> CardinalityEffect { self.sort.cardinality_effect() }

    fn with_new_children(self: Arc<Self>, mut children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        let sort = SortExec::new(self.sort.expr().clone(), children.swap_remove(0)).with_preserve_partitioning(self.sort.preserve_partitioning());
        Ok(Arc::new(PackedSortExec::new(sort)))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        let mut all = self.metrics.clone_inner();
        for m in self.others.lock().unwrap().iter().filter_map(|o| o.metrics()) {
            m.iter().for_each(|m| all.push(Arc::clone(m)));
        }
        Some(all)
    }

    fn execute(&self, p: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        if self.sort.input().equivalence_properties().ordering_satisfy(self.sort.expr().clone())? {
            return self.sort.execute(p, ctx); // (its rows come in the order)
        }
        let (schema, keys, rows) = (self.schema(), self.sort.expr().clone(), ctx.session_config().batch_size().max(1));
        let mut input = self.sort.input().execute(p, Arc::clone(&ctx))?;
        let memory = MemoryConsumer::new(format!("PackedSort[{p}]")).with_can_spill(true).register(ctx.memory_pool());
        let baseline = BaselineMetrics::new(&self.metrics, p);
        let elapsed = baseline.elapsed_compute().clone();
        let (shape, others) = (Arc::clone(&schema), Arc::clone(&self.others));
        let out = futures::stream::once(async move {
            let mut held = Held::new(&keys, &shape)?;
            while let Some(batch) = input.next().await {
                let batch = batch?;
                let _timer = elapsed.timer();
                if batch.num_rows() == 0 {
                    continue;
                }
                let told = held.take(batch)?;
                // (twice that, as DataFusion's sort asks for: half of what a sort may have is left for the steps above it)
                let refused = memory.try_resize(2 * (held.bytes + held.rows * size_of::<u128>())).is_err();
                if refused || !told {
                    let (sort, rows) = by_merging(keys, shape, held.batches, input, memory, refused, &ctx)?;
                    others.lock().unwrap().push(sort);
                    return Ok(rows);
                }
            }
            drop(input); // (its memory is the next step's)
            let (mut runs, mut room) = (held.runs(), vec![]);
            for n in 0..held.batches.len() {
                {
                    let _timer = elapsed.timer();
                    held.deal(n, &mut runs, &mut room);
                }
                // (a run many rows' first bits are the same in has grown past its share, and is dealt again beside itself)
                let long = runs.iter().map(Vec::len).max().filter(|n| *n > LONG).unwrap_or(0);
                if memory.try_resize(held.bytes + (runs.iter().map(Vec::capacity).sum::<usize>() + long) * size_of::<u128>()).is_err() {
                    drop(runs);
                    let nothing = Box::pin(EmptyRecordBatchStream::new(Arc::clone(&shape)));
                    let (sort, rows) = by_merging(keys, shape, held.batches, nothing, memory, true, &ctx)?;
                    others.lock().unwrap().push(sort);
                    return Ok(rows);
                }
                if n % 64 == 63 {
                    tokio::task::yield_now().await; // (a statement told to stop stops here)
                }
            }
            runs.reverse(); // (the next is the last)
            let sorted = Sorted { at: held.at(), batches: held.batches, runs, run: vec![].into_iter(), rows };
            let state = (sorted, memory, baseline); // (the memory held till the last of its rows is out)
            let batches = futures::stream::unfold(state, |(mut sorted, memory, baseline)| async move {
                let batch = sorted.next(baseline.elapsed_compute()).await?;
                if let Ok(batch) = &batch {
                    baseline.record_output(batch.num_rows());
                }
                Some((batch, (sorted, memory, baseline)))
            });
            Ok::<_, datafusion::error::DataFusionError>(batches.boxed())
        })
        .try_flatten();
        Ok(make_cooperative(Box::pin(RecordBatchStreamAdapter::new(schema, out)))) // (its rows are all there: a step that reads them would never let another run)
    }
}

/// `held` and then `input`, sorted by `keys` as DataFusion does it: runs that are merged, and spilled where the memory is
/// refused. With its step, which tells what it spilled. `memory` is what the rows held take: where more was `refused` the sort
/// works in as much of it as it had (`Lent`).
pub(crate) fn by_merging(
    keys: LexOrdering, shape: SchemaRef, held: Vec<RecordBatch>, input: SendableRecordBatchStream, memory: MemoryReservation, refused: bool, ctx: &Arc<TaskContext>,
) -> Result<(Arc<dyn ExecutionPlan>, futures::stream::BoxStream<'static, Result<RecordBatch>>)> {
    let sizes = held.iter().map(crate::answer::size).collect::<Vec<_>>();
    let (total, largest) = (sizes.iter().sum::<usize>(), sizes.iter().copied().max().unwrap_or(0));
    let over = |rows: SendableRecordBatchStream| Arc::new(SortExec::new(keys, crate::few_groups::Rest::over(rows))) as Arc<dyn ExecutionPlan>;
    if refused {
        // (what is held may be next to nothing, where others had taken the memory first: a sort works with some batches)
        let bytes = memory.size().max(total).max(8 * largest).max(LEAST);
        memory.resize(bytes);
        let rows = futures::stream::iter(held.into_iter().map(Ok)).chain(input).map_ok(crate::answer::compact); // (a batch's own rows alone: the sort counts what they hold on to)
        let sorted = over(Box::pin(RecordBatchStreamAdapter::new(shape, rows)));
        let lent = Arc::new(Lent { used: GreedyMemoryPool::new(bytes), of: Mutex::new((memory, bytes / 2)) });
        let rows = sorted.execute(0, with_its_own(ctx, Arc::clone(&lent) as _, bytes)?)?;
        return Ok((sorted, rows.inspect(move |_| lent.sorted()).boxed()));
    }
    let mut left = total;
    let handed = held.into_iter().zip(sizes).map(move |(batch, size)| {
        left -= size; // (each batch let go as it is handed on)
        memory.resize(left);
        Ok(batch)
    });
    let sorted = over(Box::pin(RecordBatchStreamAdapter::new(shape, futures::stream::iter(handed).chain(input))));
    let rows = sorted.execute(0, Arc::clone(ctx))?;
    Ok((sorted, rows.boxed()))
}

/// The memory of a sort that spills, out of what it had of the statement's before it was refused more. Beside the statement's other
/// steps, which take what is free, it might not get its first batch's: so much stays reserved (the second number) whatever it
/// uses, half at first (a quarter for its merges, `with_its_own`, and as much for a batch). The rest is reserved as the sort
/// takes it and given back as it spills: the steps above it (a file being written) and its neighbours need it meanwhile. Rows
/// taken in are spilled where another has it by then; a merge of them has nothing left to spill, so it takes what it had lent
/// back whatever is left (as `Ledger::lend` does for one that holds little).
#[derive(Debug)]
struct Lent {
    used: GreedyMemoryPool,
    of: Mutex<(MemoryReservation, usize)>,
}

impl Lent {
    /// Its rows go out: the merge of what it spilled takes little. (A batch read back may be larger than the one before it.)
    fn sorted(&self) {
        let mut of = self.of.lock().unwrap();
        let used = self.used.reserved();
        of.1 = of.1.min(used + used / 2 + LEAST / 8);
        of.0.resize(used.max(of.1));
    }
}

impl std::fmt::Display for Lent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "lent({})", self.used) }
}

impl MemoryPool for Lent {
    fn name(&self) -> &str { "lent" }

    fn grow(&self, reservation: &MemoryReservation, more: usize) {
        let of = self.of.lock().unwrap();
        self.used.grow(reservation, more);
        of.0.resize(self.used.reserved().max(of.1));
    }

    fn shrink(&self, reservation: &MemoryReservation, less: usize) {
        let of = self.of.lock().unwrap();
        self.used.shrink(reservation, less);
        of.0.resize(self.used.reserved().max(of.1));
    }

    fn try_grow(&self, reservation: &MemoryReservation, more: usize) -> Result<()> {
        let of = self.of.lock().unwrap();
        self.used.try_grow(reservation, more)?;
        let used = self.used.reserved();
        if used <= of.0.size() || !reservation.consumer().can_spill() {
            of.0.resize(used.max(of.0.size()));
            return Ok(());
        }
        of.0.try_resize(used).inspect_err(|_| self.used.shrink(reservation, more))
    }

    fn reserved(&self) -> usize { self.used.reserved() }

    fn memory_limit(&self) -> MemoryLimit { self.used.memory_limit() }
}

/// `ctx` with memory of its own: `own`, of `bytes`.
fn with_its_own(ctx: &TaskContext, own: Arc<dyn MemoryPool>, bytes: usize) -> Result<Arc<TaskContext>> {
    let runtime = RuntimeEnvBuilder::from_runtime_env(&ctx.runtime_env()).with_memory_pool(own).build_arc()?;
    let config = ctx.session_config().clone().with_sort_spill_reservation_bytes(bytes / 4);
    let (scalar, higher, aggregate, window) = (ctx.scalar_functions().clone(), ctx.higher_order_functions().clone(), ctx.aggregate_functions().clone(), ctx.window_functions().clone());
    Ok(Arc::new(TaskContext::new(ctx.task_id(), ctx.session_id(), config, scalar, higher, aggregate, window, runtime)))
}

/// Adds each value's place in its type's order to the numbers given, whatever is at a NULL's; false where one's takes more
/// than 64 bits.
pub(crate) type Places = fn(&ArrayRef, &mut Vec<u64>) -> bool;

/// How `t`'s values are told as numbers that compare as arrow compares them, if they are.
pub(crate) fn places(t: &DataType) -> Option<Places> {
    /// (read by their bytes: a DATE's are a whole number's, a TIMESTAMP's too)
    fn of<T: ArrowNativeType>(a: &ArrayRef, out: &mut Vec<u64>, place: impl Fn(T) -> u64) -> bool {
        out.extend(a.to_data().buffer::<T>(0)[..a.len()].iter().map(|v| place(*v)));
        true
    }
    #[inline(always)]
    const fn signed(v: i64) -> u64 { v as u64 ^ (1 << 63) }
    Some(match t {
        DataType::Boolean => |a, out| {
            out.extend(a.as_boolean().values().iter().map(u64::from));
            true
        },
        DataType::Int8 => |a, out| of::<i8>(a, out, |v| signed(v.into())),
        DataType::Int16 => |a, out| of::<i16>(a, out, |v| signed(v.into())),
        DataType::Int32 | DataType::Date32 | DataType::Time32(_) | DataType::Decimal32(..) => |a, out| of::<i32>(a, out, |v| signed(v.into())),
        DataType::Int64 | DataType::Date64 | DataType::Time64(_) | DataType::Timestamp(..) | DataType::Duration(_) | DataType::Decimal64(..) => |a, out| of::<i64>(a, out, signed),
        DataType::UInt8 => |a, out| of::<u8>(a, out, u64::from),
        DataType::UInt16 => |a, out| of::<u16>(a, out, u64::from),
        DataType::UInt32 => |a, out| of::<u32>(a, out, u64::from),
        DataType::UInt64 => |a, out| of::<u64>(a, out, |v| v),
        // (as `total_cmp`, which arrow compares by: below zero the other bits are turned round)
        DataType::Float32 => |a, out| of::<i32>(a, out, |v| signed((v ^ ((v >> 31) as u32 >> 1) as i32).into())),
        DataType::Float64 => |a, out| of::<i64>(a, out, |v| signed(v ^ ((v >> 63) as u64 >> 1) as i64)),
        DataType::Decimal128(..) => |a, out| {
            let values = a.as_primitive::<Decimal128Type>().values();
            out.extend(values.iter().map(|v| signed(*v as i64)));
            values.iter().all(|v| i128::from(*v as i64) == *v)
        },
        _ => return None,
    })
}

/// The values of type `t`, not a BOOLEAN, that `places` tells these of: its other way round.
pub(crate) fn placed(t: &DataType, places: impl Iterator<Item = Option<u64>>) -> Result<ArrayRef, ArrowError> {
    let (mut valid, mut values) = (BooleanBufferBuilder::new(0), Vec::<i64>::new());
    for place in places {
        valid.append(place.is_some());
        let v = (place.unwrap_or(1 << 63) ^ (1 << 63)) as i64;
        values.push(match t {
            _ if t.is_unsigned_integer() => place.unwrap_or(0) as i64,
            DataType::Float32 => (v as i32 ^ ((v as i32 >> 31) as u32 >> 1) as i32).into(),
            DataType::Float64 => v ^ ((v >> 63) as u64 >> 1) as i64,
            _ => v,
        });
    }
    let bytes = match t.primitive_width() {
        Some(1) => Buffer::from_vec(values.iter().map(|v| *v as i8).collect()),
        Some(2) => Buffer::from_vec(values.iter().map(|v| *v as i16).collect()),
        Some(4) => Buffer::from_vec(values.iter().map(|v| *v as i32).collect()),
        Some(16) => Buffer::from_vec(values.iter().map(|v| i128::from(*v)).collect()),
        _ => Buffer::from_vec(values),
    };
    let nulls = NullBuffer::new(valid.finish());
    Ok(make_array(ArrayData::builder(t.clone()).len(nulls.len()).add_buffer(bytes).nulls(Some(nulls)).build()?))
}

/// One key: how its values' places are told, and what has been met of them.
struct Key {
    of: PhysicalSortExpr,
    places: Places,
    least: u64,
    most: u64,
    nulls: bool,
}

impl Key {
    /// Notes `values`' places; false where they aren't told.
    fn meet(&mut self, values: &ArrayRef, places: &mut Vec<u64>) -> bool {
        places.clear();
        if !(self.places)(values, places) {
            return false;
        }
        match values.nulls().filter(|n| n.null_count() > 0) {
            None => (self.least, self.most) = places.iter().fold((self.least, self.most), |(a, b), v| (a.min(*v), b.max(*v))),
            Some(nulls) => {
                self.nulls = true;
                (self.least, self.most) = nulls.valid_indices().fold((self.least, self.most), |(a, b), i| (a.min(places[i]), b.max(places[i])));
            }
        }
        true
    }

    /// The places from the least value's to the greatest's.
    fn span(&self) -> u64 { self.most.saturating_sub(self.least) }

    /// How many bits a place takes, a NULL's among them.
    fn bits(&self) -> u32 { bits(u128::from(self.span()) + u128::from(self.nulls)) }

    /// Adds each of `values`' places to what is written of its row.
    fn write(&self, values: &ArrayRef, places: &mut Vec<u64>, rows: &mut [u128]) {
        places.clear();
        (self.places)(values, places);
        let (bits, first) = (self.bits(), u128::from(self.nulls && self.of.options.nulls_first));
        let null = if first == 1 { 0 } else { u128::from(self.span()) + 1 };
        let (least, most) = (self.least, self.most);
        let up = |v: u64| u128::from(v.wrapping_sub(least)) + first;
        let down = |v: u64| u128::from(most.wrapping_sub(v)) + first;
        match (values.nulls().filter(|n| n.null_count() > 0), self.of.options.descending) {
            (None, false) => rows.iter_mut().zip(places).for_each(|(r, v)| *r = *r << bits | up(*v)),
            (None, true) => rows.iter_mut().zip(places).for_each(|(r, v)| *r = *r << bits | down(*v)),
            (Some(nulls), desc) => rows.iter_mut().zip(places).zip(nulls).for_each(|((r, v), there)| {
                *r = *r << bits | if !there { null } else if desc { down(*v) } else { up(*v) }
            }),
        }
    }
}

/// How many bits the numbers up to `most` take.
fn bits(most: u128) -> u32 { u128::BITS - most.leading_zeros() }

/// The rows held, with each batch's keys worked out (once: `ORDER BY random()` says another each time it is asked).
struct Held {
    by: Vec<Key>,
    batches: Vec<RecordBatch>,
    keys: Vec<Vec<ArrayRef>>,
    rows: usize,
    /// The rows of the largest batch.
    most: usize,
    bytes: usize,
    // (kept for its room)
    places: Vec<u64>,
}

impl Held {
    fn new(by: &LexOrdering, schema: &Schema) -> Result<Self> {
        let by = by.iter().map(|k| {
            let Some(places) = places(&k.expr.data_type(schema)?) else { return datafusion::common::internal_err!("a key whose values have no places: {k}") };
            Ok(Key { of: k.clone(), places, least: u64::MAX, most: 0, nulls: false })
        });
        Ok(Held { by: by.collect::<Result<_>>()?, batches: vec![], keys: vec![], rows: 0, most: 0, bytes: 0, places: vec![] })
    }

    /// Holds a batch; false where a row's keys may no longer be told in one number.
    fn take(&mut self, batch: RecordBatch) -> Result<bool> {
        let batch = crate::answer::compact(batch); // (only its own rows' strings, which are what is counted)
        let keys = self.by.iter().map(|k| k.of.expr.evaluate(&batch)?.into_array(batch.num_rows())).collect::<Result<Vec<_>>>()?;
        // (a column of the batch's own is counted with it)
        let own = |k: &(&Key, &ArrayRef)| !k.0.of.expr.is::<datafusion::physical_expr::expressions::Column>();
        self.bytes += crate::answer::size(&batch) + self.by.iter().zip(&keys).filter(own).map(|(_, a)| crate::answer::values_size(a)).sum::<usize>();
        self.rows += batch.num_rows();
        self.most = self.most.max(batch.num_rows());
        self.batches.push(batch);
        let mut told = true;
        for (k, values) in self.by.iter_mut().zip(&keys) {
            told &= k.meet(values, &mut self.places);
        }
        self.keys.push(keys);
        Ok(told && self.width() <= u128::BITS)
    }

    /// How many bits say where in its batch a row is, and which batch that is.
    fn at(&self) -> (u32, u32) { (bits(self.most as u128), bits(self.batches.len() as u128)) }

    /// How many bits a row takes.
    fn width(&self) -> u32 { self.by.iter().map(Key::bits).sum::<u32>() + self.at().0 + self.at().1 }

    /// The runs its rows' numbers are dealt into: empty, with room for an even share and an eighth. The last ones get no row where
    /// the first key's places don't fill its bits.
    fn runs(&self) -> Vec<Vec<u128>> {
        let deal = runs_of(self.rows);
        let met = self.by.iter().find(|k| k.bits() > 0).map_or(1, |k| {
            let places = u128::from(k.span()) + u128::from(k.nulls) + 1;
            (places << deal).div_ceil(1 << k.bits()) as usize
        });
        let share = self.rows / met;
        (0..1 << deal).map(|n| Vec::with_capacity(if n < met { share + share / 8 } else { 0 })).collect()
    }

    /// Writes the numbers of batch `n`'s rows, each into the run its first bits say.
    fn deal(&mut self, n: usize, runs: &mut [Vec<u128>], room: &mut Vec<u128>) {
        room.clear();
        room.resize(self.batches[n].num_rows(), 0);
        for (k, values) in self.by.iter().zip(&self.keys[n]) {
            k.write(values, &mut self.places, room);
        }
        let ((row, batch), past) = (self.at(), self.width() - runs.len().trailing_zeros());
        for (i, r) in room.iter().enumerate() {
            let number = *r << (row + batch) | (n as u128) << row | i as u128;
            runs[number.checked_shr(past).unwrap_or(0) as usize].push(number);
        }
    }
}

/// How many runs `rows` rows are worth, as bits.
fn runs_of(rows: usize) -> u32 { bits((rows / RUN) as u128).min(RUNS) }

/// The rows held, in order: each run is sorted when its first row is asked for.
struct Sorted {
    batches: Vec<RecordBatch>,
    /// The runs still to come, the next one last.
    runs: Vec<Vec<u128>>,
    run: std::vec::IntoIter<u128>,
    /// `Held::at`.
    at: (u32, u32),
    rows: usize,
}

impl Sorted {
    async fn next(&mut self, elapsed: &Time) -> Option<Result<RecordBatch>> {
        let mut picked = Vec::with_capacity(self.rows);
        let (row, batch) = self.at;
        let low = |n: u128, bits: u32| (n & ((1 << bits) - 1)) as usize;
        while picked.len() < self.rows {
            let left = self.rows - picked.len();
            picked.extend(self.run.by_ref().take(left).map(|n| (low(n >> row, batch), low(n, row))));
            if picked.len() < self.rows {
                let Some(mut run) = self.runs.pop() else { break };
                if run.len() > LONG {
                    self.runs.extend(dealt(run, elapsed).await.into_iter().rev());
                    continue;
                }
                let _timer = elapsed.timer();
                run.sort_unstable(); // (no two are the same)
                self.run = run.into_iter();
            }
        }
        if picked.is_empty() {
            return None;
        }
        let _timer = elapsed.timer();
        Some(interleave_record_batch(&self.batches.iter().collect::<Vec<_>>(), &picked).map_err(Into::into))
    }
}

/// A long run in runs of its own, in order, by the first bits its least and greatest number differ in: a few far values (a
/// `valid_to` of 9999-12-31) leave all the others the same first bits. Those two are in two of the runs, so each is shorter.
async fn dealt(run: Vec<u128>, elapsed: &Time) -> Vec<Vec<u128>> {
    let (mut least, mut most) = (u128::MAX, 0);
    in_parts(&run, elapsed, &mut |some| some.iter().for_each(|n| (least, most) = (least.min(*n), most.max(*n)))).await;
    let deal = runs_of(run.len());
    let past = bits(least ^ most).saturating_sub(deal);
    let of = |n: &u128| (n >> past) as usize & ((1 << deal) - 1);
    let mut rows = vec![0; 1 << deal];
    in_parts(&run, elapsed, &mut |some| some.iter().for_each(|n| rows[of(n)] += 1)).await;
    let mut runs: Vec<Vec<u128>> = rows.into_iter().map(Vec::with_capacity).collect();
    in_parts(&run, elapsed, &mut |some| some.iter().for_each(|n| runs[of(n)].push(*n))).await;
    runs
}

/// Hands `f` the numbers of `run` a part at a time: a statement told to stop stops between two.
async fn in_parts(run: &[u128], elapsed: &Time, f: &mut (dyn FnMut(&[u128]) + Send)) {
    for some in run.chunks(1 << 20) {
        {
            let _timer = elapsed.timer();
            f(some);
        }
        tokio::task::yield_now().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{new_null_array, BooleanArray, Float32Array, Float64Array, Int32Array, Int64Array, PrimitiveArray, StringArray, StringViewArray, UInt32Array};
    use datafusion::arrow::compute::kernels::sort::SortOptions;
    use datafusion::arrow::compute::{concat, concat_batches};
    use datafusion::arrow::datatypes::{
        ArrowPrimitiveType, Date32Type, Date64Type, Decimal32Type, Decimal64Type, DurationMillisecondType, Field, Float32Type, Float64Type, Int16Type, Int32Type,
        Int64Type, Int8Type, TimeUnit, Time32SecondType, Time64MicrosecondType, TimestampMicrosecondType, TimestampNanosecondType, UInt16Type, UInt32Type, UInt64Type, UInt8Type,
    };
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::execution::memory_pool::FairSpillPool;
    use datafusion::physical_expr::expressions::col;
    use datafusion::physical_plan::displayable;
    use datafusion::prelude::{SessionConfig, SessionContext};

    const ASC: SortOptions = SortOptions { descending: false, nulls_first: false };

    /// Deterministic numbers: xorshift64, from a seed that is not 0.
    fn xorshift(s: &mut u64) -> u64 {
        *s ^= *s << 13;
        *s ^= *s >> 7;
        *s ^= *s << 17;
        *s
    }

    fn opts(descending: bool, nulls_first: bool) -> SortOptions { SortOptions { descending, nulls_first } }

    /// How many distinct values a key of `keys_of` has: few, so that rows tie.
    const VALUES: usize = 37;

    /// `n` codes below `VALUES`, a tenth of them NULL.
    fn codes(n: usize, s: &mut u64) -> Vec<Option<usize>> {
        (0..n).map(|_| (xorshift(s) % 10 != 0).then(|| (xorshift(s) % VALUES as u64) as usize)).collect()
    }

    /// The codes as numbers from `lo` (code 0) to `hi` (the last code).
    fn between(codes: &[Option<usize>], lo: i128, hi: i128) -> Vec<Option<i128>> {
        codes.iter().map(|c| c.map(|c| lo + (hi - lo) * c as i128 / (VALUES as i128 - 1))).collect()
    }

    /// `values` as an array of `t`, each value turned by `native`.
    fn typed<T: ArrowPrimitiveType + 'static>(t: &DataType, values: &[Option<i128>], native: fn(i128) -> T::Native) -> ArrayRef {
        let array = values.iter().map(|v| v.map(native)).collect::<PrimitiveArray<T>>();
        Arc::new(array.with_data_type(t.clone()))
    }

    /// `n` values of `t` with ties, a tenth NULL, and the type's least and greatest among them. Floats take the values that
    /// matter: both zeros, both infinities, and NaNs with and without the sign bit.
    fn keys_of(t: &DataType, n: usize, s: &mut u64) -> ArrayRef {
        let c = codes(n, s);
        let ints = |lo: i128, hi: i128| between(&c, lo, hi);
        let special32: [f32; 8] = [f32::from_bits(0xffc0_0001), f32::NEG_INFINITY, -1.5, -0.0, 0.0, 0.25, f32::INFINITY, f32::NAN];
        let special64: [f64; 8] = [f64::from_bits(0xfff8_0000_0000_0001), f64::NEG_INFINITY, -1.5, -0.0, 0.0, 0.25, f64::INFINITY, f64::NAN];
        match t {
            DataType::Boolean => Arc::new(c.iter().map(|v| v.map(|v| v % 2 == 1)).collect::<BooleanArray>()) as ArrayRef,
            DataType::Int8 => typed::<Int8Type>(t, &ints(i8::MIN as i128, i8::MAX as i128), |v| v as i8),
            DataType::Int16 => typed::<Int16Type>(t, &ints(i16::MIN as i128, i16::MAX as i128), |v| v as i16),
            DataType::Int32 => typed::<Int32Type>(t, &ints(i32::MIN as i128, i32::MAX as i128), |v| v as i32),
            DataType::Int64 => typed::<Int64Type>(t, &ints(i64::MIN as i128, i64::MAX as i128), |v| v as i64),
            DataType::UInt8 => typed::<UInt8Type>(t, &ints(0, u8::MAX as i128), |v| v as u8),
            DataType::UInt16 => typed::<UInt16Type>(t, &ints(0, u16::MAX as i128), |v| v as u16),
            DataType::UInt32 => typed::<UInt32Type>(t, &ints(0, u32::MAX as i128), |v| v as u32),
            DataType::UInt64 => typed::<UInt64Type>(t, &ints(0, u64::MAX as i128), |v| v as u64),
            DataType::Float32 => Arc::new(c.iter().map(|v| v.map(|v| special32[v % special32.len()])).collect::<Float32Array>()) as ArrayRef,
            DataType::Float64 => Arc::new(c.iter().map(|v| v.map(|v| special64[v % special64.len()])).collect::<Float64Array>()) as ArrayRef,
            DataType::Date32 => typed::<Date32Type>(t, &ints(-50_000, 50_000), |v| v as i32),
            DataType::Date64 => typed::<Date64Type>(t, &ints(-4_000_000_000_000, 4_000_000_000_000), |v| v as i64),
            DataType::Time32(TimeUnit::Second) => typed::<Time32SecondType>(t, &ints(0, 86_399), |v| v as i32),
            DataType::Time64(TimeUnit::Microsecond) => typed::<Time64MicrosecondType>(t, &ints(0, 86_399_999_999), |v| v as i64),
            DataType::Timestamp(TimeUnit::Nanosecond, None) => typed::<TimestampNanosecondType>(t, &ints(i64::MIN as i128, i64::MAX as i128), |v| v as i64),
            DataType::Duration(TimeUnit::Millisecond) => typed::<DurationMillisecondType>(t, &ints(i64::MIN as i128, i64::MAX as i128), |v| v as i64),
            DataType::Decimal32(..) => typed::<Decimal32Type>(t, &ints(-99_999, 99_999), |v| v as i32),
            DataType::Decimal64(..) => typed::<Decimal64Type>(t, &ints(-999_999_999_999, 999_999_999_999), |v| v as i64),
            DataType::Decimal128(..) => typed::<Decimal128Type>(t, &ints(-1_000_000_000_000_000, 1_000_000_000_000_000), |v| v),
            other => unreachable!("no keys of {other}"),
        }
    }

    /// A second key of three values, a tenth NULL.
    fn three(n: usize, s: &mut u64) -> ArrayRef {
        let values = (0..n).map(|_| (xorshift(s) % 10 != 0).then(|| (xorshift(s) % 3) as i32)).collect::<Int32Array>();
        Arc::new(values)
    }

    /// `n` random numbers below `hi`, none NULL.
    fn random(n: usize, hi: u64, s: &mut u64) -> Vec<Option<i128>> { (0..n).map(|_| Some((xorshift(s) % hi) as i128)).collect() }

    /// The batch sizes the rows are cut into, in turn.
    const SIZES: [usize; 10] = [0, 1, 7, 8192, 3000, 0, 5, 8191, 2500, 1];

    /// `columns` (all of one length) cut into batches of `sizes` in turn, the last of them as many as are left. Each batch is a slice
    /// that starts past the first row, so no batch starts at 0. The last column is `at`, an Int64 counting the rows in the order they come.
    fn uneven(columns: Vec<(&str, ArrayRef)>, sizes: &[usize]) -> Vec<RecordBatch> {
        let (mut fields, mut arrays) = (vec![], vec![]);
        for (name, col) in columns {
            // (a NULL row first, which no batch gives out)
            let nulls = new_null_array(col.data_type(), 1);
            arrays.push(concat(&[nulls.as_ref(), col.as_ref()]).unwrap());
            fields.push(Field::new(name, col.data_type().clone(), true));
        }
        let n = arrays[0].len() - 1;
        arrays.push(Arc::new(Int64Array::from_iter_values(0..=n as i64)));
        fields.push(Field::new("at", DataType::Int64, false));
        let full = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap();
        let (mut batches, mut start, mut left, mut turn) = (vec![], 1, n, 0);
        while left > 0 {
            let len = sizes[turn % sizes.len()].min(left);
            batches.push(full.slice(start, len));
            (start, left, turn) = (start + len, left - len, turn + 1);
        }
        batches
    }

    /// `batches` as one partition of a memory source.
    fn source(batches: Vec<RecordBatch>) -> Arc<dyn ExecutionPlan> {
        let schema = batches[0].schema();
        let input: Arc<dyn ExecutionPlan> = MemorySourceConfig::try_new_exec(&[batches], schema, None).unwrap();
        input
    }

    fn dynamic(plan: impl ExecutionPlan + 'static) -> Arc<dyn ExecutionPlan> { Arc::new(plan) }

    fn one_line(plan: &Arc<dyn ExecutionPlan>) -> String { displayable(plan.as_ref()).one_line().to_string() }

    /// `input` sorted by `by`, as DataFusion's sort plan.
    fn sort_of(input: &Arc<dyn ExecutionPlan>, by: &[(&str, SortOptions)]) -> SortExec { SortExec::new(ordering(input, by), Arc::clone(input)) }

    /// `by`, the names of `input`'s columns with their options, as an ordering.
    fn ordering(input: &Arc<dyn ExecutionPlan>, by: &[(&str, SortOptions)]) -> LexOrdering {
        let schema = input.schema();
        LexOrdering::new(by.iter().map(|(name, options)| PhysicalSortExpr::new(col(name, &schema).unwrap(), *options))).unwrap()
    }

    /// The rows of `plan`, each partition's stream after the other, as one batch.
    async fn sorted_by(plan: Arc<dyn ExecutionPlan>, ctx: &Arc<TaskContext>) -> RecordBatch {
        let mut out = vec![];
        for p in 0..plan.output_partitioning().partition_count() {
            out.extend(plan.execute(p, Arc::clone(ctx)).unwrap().try_collect::<Vec<_>>().await.unwrap());
        }
        concat_batches(&plan.schema(), &out).unwrap()
    }

    fn bits32(a: &ArrayRef) -> Vec<Option<u32>> { a.as_primitive::<Float32Type>().iter().map(|v| v.map(f32::to_bits)).collect() }

    fn bits64(a: &ArrayRef) -> Vec<Option<u64>> { a.as_primitive::<Float64Type>().iter().map(|v| v.map(f64::to_bits)).collect() }

    /// Asserts two answers are the same, column by column; floats by their bits, as NaN is not NaN.
    fn assert_same(got: &RecordBatch, want: &RecordBatch) {
        assert_eq!(got.num_rows(), want.num_rows(), "rows");
        for (i, (g, w)) in got.columns().iter().zip(want.columns()).enumerate() {
            match g.data_type() {
                DataType::Float32 => assert_eq!(bits32(g), bits32(w), "column {i}"),
                DataType::Float64 => assert_eq!(bits64(g), bits64(w), "column {i}"),
                _ => assert_eq!(g, w, "column {i}"),
            }
        }
    }

    /// Asserts `PackedSortExec` over `input` by `by` gives the answer of DataFusion's sort by `by` and then `at`, which tells a row's
    /// place in the input. Returns the packed plan.
    async fn assert_as_sort(input: Arc<dyn ExecutionPlan>, by: &[(&str, SortOptions)], ctx: &Arc<TaskContext>) -> Arc<PackedSortExec> {
        let packed = Arc::new(PackedSortExec::new(sort_of(&input, by)));
        let mut keys = by.to_vec();
        keys.push(("at", ASC));
        let sort = dynamic(sort_of(&input, &keys));
        assert_same(&sorted_by(packed.clone(), ctx).await, &sorted_by(sort, ctx).await);
        packed
    }

    #[tokio::test]
    async fn packed_rows_come_as_datafusions_sort_gives_them() {
        let types = [
            DataType::Boolean, DataType::Int8, DataType::Int16, DataType::Int32, DataType::Int64, DataType::UInt8, DataType::UInt16, DataType::UInt32,
            DataType::UInt64, DataType::Float32, DataType::Float64, DataType::Date32, DataType::Date64, DataType::Time32(TimeUnit::Second),
            DataType::Time64(TimeUnit::Microsecond), DataType::Timestamp(TimeUnit::Nanosecond, None), DataType::Duration(TimeUnit::Millisecond),
            DataType::Decimal32(5, 1), DataType::Decimal64(12, 2), DataType::Decimal128(30, 3),
        ];
        let ctx = SessionContext::new().task_ctx();
        let mut s: u64 = 0x2545_f491_4f6c_dd1d;
        for t in types {
            let (keys, mut told) = (keys_of(&t, 500, &mut 0x9e37_79b9_7f4a_7c15), vec![]);
            assert!(places(&t).unwrap()(&keys, &mut told));
            let given = |(i, place)| keys.is_valid(i).then_some(place);
            assert!(t == DataType::Boolean || placed(&t, told.into_iter().enumerate().map(given)).unwrap() == keys, "{t}: a place's value");
            let input = source(uneven(vec![("k", keys_of(&t, 5000, &mut s)), ("s", three(5000, &mut s))], &SIZES));
            for (descending, nulls_first) in [(false, false), (false, true), (true, false), (true, true)] {
                let by = [("k", opts(descending, nulls_first)), ("s", opts(!descending, !nulls_first))];
                let packed = assert_as_sort(input.clone(), &by, &ctx).await;
                assert!(packed.others.lock().unwrap().is_empty(), "{t} {descending} {nulls_first}: fell back to DataFusion's sort");
            }
        }
    }

    #[tokio::test]
    async fn many_rows_are_dealt_into_runs() {
        let ctx = SessionContext::new().task_ctx();
        let mut s: u64 = 0x9e37_79b9_7f4a_7c15;
        let n = 200_000;
        let mut key = random(n, 50_000, &mut s);
        for v in key.iter_mut() {
            if xorshift(&mut s) % 10 == 0 {
                *v = None;
            }
        }
        let key = typed::<Int32Type>(&DataType::Int32, &key, |v| v as i32);
        let micros = typed::<TimestampMicrosecondType>(&DataType::Timestamp(TimeUnit::Microsecond, None), &random(n, 365 * 86_400 * 1_000_000, &mut s), |v| v as i64);
        let batches = uneven(vec![("k", key), ("ts", micros)], &[8192]);
        let input = source(batches.clone());
        let by = [("k", opts(true, false)), ("ts", opts(false, true))];
        assert_as_sort(input.clone(), &by, &ctx).await;

        // (`Held` takes the rows and deals their numbers into runs)
        let mut held = Held::new(&ordering(&input, &by), &batches[0].schema()).unwrap();
        for b in batches.iter().filter(|b| b.num_rows() > 0) {
            assert!(held.take(b.clone()).unwrap(), "the rows' keys fit one number");
        }
        assert!(held.runs().len() > 1, "{} runs", held.runs().len());
    }

    /// One far date leaves all the others in one run: that is dealt again, so no run that is sorted at once is long.
    #[tokio::test]
    async fn a_far_value_leaves_no_long_run() {
        let ctx = SessionContext::new().task_ctx();
        let mut s: u64 = 0x1357_9bdf_0246_8ace;
        let mut days = random(200_000, 2500, &mut s).into_iter().map(|d| d.map(|d| d + 18_262)).collect::<Vec<_>>();
        days[77_777] = Some(2_932_896); // (9999-12-31)
        let batches = uneven(vec![("d", typed::<Date32Type>(&DataType::Date32, &days, |v| v as i32))], &[8192]);
        let input = source(batches.clone());
        let by = [("d", ASC)];
        assert_as_sort(input.clone(), &by, &ctx).await;

        let mut held = Held::new(&ordering(&input, &by), &batches[0].schema()).unwrap();
        for b in batches.iter().filter(|b| b.num_rows() > 0) {
            assert!(held.take(b.clone()).unwrap());
        }
        let (mut runs, mut room) = (held.runs(), vec![]);
        (0..held.batches.len()).for_each(|n| held.deal(n, &mut runs, &mut room));
        let long = runs.into_iter().max_by_key(Vec::len).unwrap();
        assert_eq!(long.len(), 199_999, "all but the far one");
        let mut sorted = long.clone();
        sorted.sort_unstable();
        let mut again = dealt(long, &Time::new()).await;
        assert!(again.iter().all(|r| r.len() <= LONG), "{:?}", again.iter().map(Vec::len).collect::<Vec<_>>());
        again.iter_mut().for_each(|r| r.sort_unstable());
        assert!(again.concat() == sorted, "the same numbers, in order");
    }

    /// A few rows of a page with long texts hold those rows' texts, and not the page's.
    #[test]
    fn rows_held_hold_their_own_texts() {
        let n = 8192;
        let texts = Arc::new(StringViewArray::from_iter_values((0..n).map(|i| format!("{i:0>200}")))) as ArrayRef;
        let page = RecordBatch::try_from_iter([("k", Arc::new(Int32Array::from_iter_values(0..n)) as ArrayRef), ("t", texts)]).unwrap();
        let few = datafusion::arrow::compute::take_record_batch(&page, &UInt32Array::from(vec![5, 7000])).unwrap();
        let input = source(vec![page]);
        let mut held = Held::new(&ordering(&input, &[("k", ASC)]), &input.schema()).unwrap();
        assert!(held.take(few).unwrap());
        let buffers: usize = held.batches[0].column(1).as_string_view().data_buffers().iter().map(|b| b.len()).sum();
        assert_eq!(buffers, 400);
    }

    #[tokio::test]
    async fn keys_past_one_number_are_sorted_by_merging() {
        let ctx = SessionContext::new().task_ctx();
        let mut s: u64 = 0x0123_4567_89ab_cdef;
        let n = 20_000;
        // (whole ranges of bits: NaNs, both zeros, infinities, and negative numbers among them)
        let float = |s: &mut u64| Float64Array::from_iter((0..n).map(|_| (xorshift(s) % 10 != 0).then(|| f64::from_bits(xorshift(s)))));
        let int = |s: &mut u64| Int64Array::from_iter((0..n).map(|_| (xorshift(s) % 10 != 0).then(|| xorshift(s) as i64)));
        let (f, i) = (Arc::new(float(&mut s)) as ArrayRef, Arc::new(int(&mut s)) as ArrayRef);
        let g = Arc::new(float(&mut s)) as ArrayRef;
        let input = source(uneven(vec![("f", f), ("i", i), ("g", g)], &SIZES));
        // (`at` too: DataFusion's sort may give rows that tie in any order)
        let by = [("f", opts(true, true)), ("i", opts(false, false)), ("g", opts(false, true)), ("at", opts(true, false))];
        let packed = assert_as_sort(input, &by, &ctx).await;
        assert_eq!(packed.others.lock().unwrap().len(), 1, "one sort by merging");
    }

    #[tokio::test]
    async fn a_sort_refused_memory_spills_and_loses_no_row() {
        let n = 300_000;
        let mut s: u64 = 0x5851_f42d_4c95_7f2d;
        let k = Int32Array::from_iter_values((0..n).map(|_| (xorshift(&mut s) % 500) as i32));
        let v = Int64Array::from_iter_values((0..n).map(|_| xorshift(&mut s) as i64));
        let text = StringArray::from_iter_values((0..n).map(|_| format!("{:0>40}", xorshift(&mut s))));
        let batches = uneven(vec![("k", Arc::new(k) as ArrayRef), ("v", Arc::new(v) as ArrayRef), ("t", Arc::new(text) as ArrayRef)], &SIZES);
        // (each batch its own: a sort counts a slice of a bigger one as all of that)
        let own = |b: &RecordBatch| interleave_record_batch(&[b], &(0..b.num_rows()).map(|i| (0, i)).collect::<Vec<_>>()).unwrap();
        let input = source(batches.iter().map(own).collect());
        let by = [("k", opts(false, true)), ("v", opts(true, false))];

        // (an 8 MB pool; the session reserves 1 MB for a sort's merge, as first_rows' test does, where a statement's ORDER BY reserves 10 MB)
        let runtime = RuntimeEnvBuilder::new().with_memory_pool(Arc::new(FairSpillPool::new(8 << 20))).build_arc().unwrap();
        let tight = crate::engine::session(SessionConfig::new().with_sort_spill_reservation_bytes(1 << 20), runtime).task_ctx();
        let free = SessionContext::new().task_ctx();

        let packed = Arc::new(PackedSortExec::new(sort_of(&input, &by)));
        let got = sorted_by(packed.clone(), &tight).await;
        let mut keys = by.to_vec();
        keys.push(("at", ASC));
        let want = sorted_by(dynamic(sort_of(&input, &keys)), &free).await;
        assert_same(&got, &want);
        assert_eq!(packed.others.lock().unwrap().len(), 1, "one sort");
        let spills = packed.metrics().and_then(|m| m.spill_count()).unwrap_or(0);
        assert!(spills > 0, "no spill was counted");
    }

    /// A spilling sort's memory: half stays reserved, the rest goes back as it is let go of and may be another's meanwhile.
    #[test]
    fn lent_memory_goes_back_as_it_is_let_go_of() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100 << 20));
        let of = MemoryConsumer::new("sort").register(&pool);
        of.resize(40 << 20);
        let lent = Arc::new(Lent { used: GreedyMemoryPool::new(40 << 20), of: Mutex::new((of, 20 << 20)) });
        let own = Arc::clone(&lent) as Arc<dyn MemoryPool>;
        let (sort, merge) = (MemoryConsumer::new("rows").with_can_spill(true).register(&own), MemoryConsumer::new("merge").register(&own));
        let is = |used: usize, reserved: usize| assert_eq!((lent.reserved() >> 20, pool.reserved() >> 20), (used, reserved));
        sort.try_grow(30 << 20).unwrap();
        is(30, 40);
        assert!(sort.try_grow(11 << 20).is_err(), "more than it had");
        sort.shrink(25 << 20);
        is(5, 20);
        let other = MemoryConsumer::new("file").register(&pool);
        other.try_grow(75 << 20).unwrap();
        sort.try_grow(20 << 20).unwrap();
        is(25, 100);
        assert!(sort.try_grow(1 << 20).is_err(), "what another has");
        merge.try_grow(3 << 20).unwrap();
        is(28, 103);
        assert!(merge.try_grow(13 << 20).is_err(), "more than it had");
        merge.shrink(3 << 20);
        sort.shrink(23 << 20);
        lent.sorted();
        is(2, 78);
        drop((sort, merge, own, lent));
        assert_eq!(pool.reserved(), 75 << 20);
    }

    /// However many rows a sort holds or spills, once its rows go out about half of what it may have is free for the steps above it.
    #[tokio::test]
    async fn a_sort_leaves_room_for_the_steps_above() {
        let mut spilled = vec![];
        for n in [30_000, 60_000, 90_000, 120_000, 200_000, 400_000] {
            let mut s: u64 = 0x5851_f42d_4c95_7f2d;
            let k = Arc::new(Int64Array::from_iter_values((0..n).map(|_| (xorshift(&mut s) % 100_000) as i64))) as ArrayRef;
            let v = Arc::new(Int64Array::from_iter_values(0..n)) as ArrayRef;
            let batches = (0..n as usize).step_by(8192).map(|at| {
                let rows = UInt32Array::from_iter_values(at as u32..(n as u32).min(at as u32 + 8192));
                let taken = |a: &ArrayRef| datafusion::arrow::compute::take(a, &rows, None).unwrap();
                RecordBatch::try_from_iter([("k", taken(&k)), ("v", taken(&v))]).unwrap()
            });
            let input = source(batches.collect());
            let runtime = RuntimeEnvBuilder::new().with_memory_pool(Arc::new(FairSpillPool::new(8 << 20))).build_arc().unwrap();
            let ctx = crate::engine::session(SessionConfig::new().with_sort_spill_reservation_bytes(1 << 20), Arc::clone(&runtime)).task_ctx();
            let packed = PackedSortExec::new(sort_of(&input, &[("k", ASC)]));
            let mut rows = packed.execute(0, ctx).unwrap();
            let (mut got, mut most) = (0, 0);
            while let Some(batch) = rows.next().await {
                got += batch.unwrap().num_rows() as i64;
                most = most.max(runtime.memory_pool.reserved());
            }
            assert_eq!(got, n);
            assert!(most <= 5 << 20, "{n} rows: {most} bytes of 8 MB held");
            spilled.push(packed.metrics().and_then(|m| m.spill_count()).unwrap_or(0) > 0);
        }
        assert_eq!((spilled[0], spilled[5]), (false, true), "{spilled:?}");
    }

    #[test]
    fn only_whole_sorts_by_numbers_are_packed() {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, true), Field::new("s", DataType::Utf8View, true)]));
        let ints = Arc::new(Int32Array::from(vec![Some(2), None, Some(1)])) as ArrayRef;
        let texts = Arc::new(StringViewArray::from(vec!["b", "a", "c"])) as ArrayRef;
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![ints, texts]).unwrap();
        let input: Arc<dyn ExecutionPlan> = MemorySourceConfig::try_new_exec(&[vec![batch]], schema, None).unwrap();
        let cases = [
            (dynamic(sort_of(&input, &[("n", opts(false, false))])), true),
            (dynamic(sort_of(&input, &[("n", opts(false, false))]).with_fetch(Some(5))), false),
            (dynamic(sort_of(&input, &[("s", opts(false, false))])), false),
            (dynamic(sort_of(&input, &[("n", opts(false, false)), ("s", opts(false, false))])), false),
        ];
        for (plan, packs) in cases {
            let before = one_line(&plan);
            let after = PackedSorts.optimize(Arc::clone(&plan), &ConfigOptions::new()).unwrap();
            assert_eq!(after.is::<PackedSortExec>(), packs, "{before}");
            assert_eq!(after.name(), plan.name(), "{before}");
            assert_eq!(one_line(&after), before);
            if !packs {
                assert!(Arc::ptr_eq(&after, &plan), "{before} was changed");
            }
        }
    }
}
