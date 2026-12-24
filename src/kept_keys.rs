//! A scan of columns held in memory drops the rows whose key a join above it hasn't, before anything else of them is read.
//! A hash join reads its build side whole before a row of the other, and then hashes and looks up each row of that: at
//! about 6 ns a row, beside the 2 it takes to make the row's narrow columns wide (`narrow`), for rows most of which it
//! drops. TPC-H q17 reads 6 million line items so for 204 parts among 200,000, q5 for a year's orders of one region; a view
//! that joins a big table does at each small change of a table it joins.
//!
//! A table's keys are mostly whole numbers and dense, so the scan keeps a bit for each value its key may hold (`KeptKeys`).
//! The join's build side sets the bits of the keys it has as the join reads it (`Tells`), and once it is read, each row's
//! key, packed as it is held, is looked up in them for under a nanosecond. Till then rows go up as they did.
//!
//! It is for a join that drops most rows of a long scan, and nothing is to get slower by it. So `KeysInScan`, planning,
//! asks it of a scan of `LONG` rows or more, where a value for every quarter of a row is all the key may hold (`WIDE`: half
//! a byte a row), and where the join is expected to keep one row in `FEW` or its build side to have one value in `RARE`.
//! Setting a bit takes a tenth of what the join takes to put the row into its table. A lookup that keeps more than `KEPT`
//! of the rows is let go after `TRIAL` of them, and one whose bits the query's memory has no room for isn't begun. A filter
//! right above a narrow scan and the lookup take turns, whichever is less work first (`unread::First`).
//!
//! No row the join would keep is dropped: the bits are its own keys', a NULL has none (a join where NULLs meet isn't
//! asked, nor a NOT IN's, which a NULL alone empties), and only a key that is the scan's column as it is counts. Only a
//! join that builds one table is asked (`CollectLeft`): its probe side is read once that is built. The plan's text is as
//! it was (`shown`). A plan run again from the start, as a recursive query's step is each round, tells and looks up nothing.
use crate::in_turn::Kept;
use crate::narrow::Base;
use crate::optimize::rows;
use crate::shown::{Runs, ShownExec};
use crate::undecided::may_fail;
use crate::unread::{Cell, Unread};
use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, RecordBatch, UInt32Array};
use datafusion::arrow::buffer::{BooleanBuffer, NullBuffer};
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::common::config::ConfigOptions;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{ColumnStatistics, JoinType, NullEquality, Result, ScalarValue};
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::ColumnarValue;
use datafusion::physical_expr::expressions::{CastExpr, Column};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::buffer::BufferExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::replace_children_if_necessary;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties, PhysicalExpr, SendableRecordBatchStream};
use futures::StreamExt;
use std::cell::{OnceCell, RefCell};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, OnceLock};
use std::task::Poll;

/// The rows of a scan it is asked of, at least: fewer take no time.
pub(crate) const LONG: usize = 1 << 17;

/// The values its key may hold for each row of the scan, at most.
const WIDE: usize = 4;

/// The rows of its probe side for each a join is expected to keep, at least.
const FEW: usize = 4;

/// Or the values the key may hold for each row the join's build side is expected to have, at least.
const RARE: usize = 8;

/// The rows looked up before a lookup is judged by them.
const TRIAL: u64 = 1 << 15;

/// The share of the rows looked up that, kept, makes them not worth looking up.
const KEPT: f64 = 0.5;

/// The values apart that the keys of 64 rows may lie to be looked up together, fewer than these.
const NEAR: usize = 1 << 10;

/// The blocks of 64 rows of a batch that may be looked at together in vain.
const TRIES: usize = 8;

/// Whether a column's type is one whose keys are looked up.
pub(crate) fn told(of: &DataType) -> bool { matches!(of, DataType::Int16 | DataType::Int32 | DataType::Int64 | DataType::Date32) }

/// `$do` of the numbers of `$held`, an array's data, as they are held; `$or` where they are no whole numbers.
macro_rules! numbers {
    ($held:expr, |$n:ident| $do:expr, $or:expr) => {
        match $held.data_type() {
            DataType::UInt8 => { let $n = $held.buffer::<u8>(0); $do }
            DataType::UInt16 => { let $n = $held.buffer::<u16>(0); $do }
            DataType::UInt32 => { let $n = $held.buffer::<u32>(0); $do }
            DataType::Int16 => { let $n = $held.buffer::<i16>(0); $do }
            DataType::Int32 | DataType::Date32 => { let $n = $held.buffer::<i32>(0); $do }
            DataType::Int64 => { let $n = $held.buffer::<i64>(0); $do }
            _ => $or,
        }
    };
}

/// The keys a join's build side has, as a scan of its probe side looks them up (the module's doc): a bit for each of the
/// `span` values its `column` may hold, from `least` on. The scan's partitions share it.
#[derive(Debug)]
pub(crate) struct KeptKeys {
    pub column: usize, // (its place in the scan's schema)
    least: i64,
    span: usize,
    bits: OnceLock<Bits>, // (once the join has read its build side)
    off: AtomicBool,
    looked: AtomicU64,
    kept: AtomicU64,
}

/// The bits, and the room they take of the query's memory.
#[derive(Debug)]
struct Bits {
    words: Vec<u64>,
    _room: MemoryReservation,
}

impl Bits {
    /// For the keys of `span` values, none set; None where the query has no room for them. (Zeroed memory costs nothing until
    /// it is touched, and a few keys near each other touch little of it.)
    fn new(span: usize, ctx: &TaskContext) -> Option<Bits> {
        let words = span.div_ceil(64);
        let room = MemoryConsumer::new("KeysInScan").register(ctx.memory_pool());
        room.try_grow(words * 8).ok()?;
        Some(Bits { words: vec![0; words], _room: room })
    }

    /// Sets those of `keys`, a NULL none, the values beginning at `least`; whether they are whole numbers.
    fn set(&mut self, keys: &ArrayRef, least: i64) -> bool {
        let held = keys.to_data();
        let nulls = held.nulls();
        numbers!(held, |all| {
            for (i, &key) in all[..keys.len()].iter().enumerate() {
                let at = i64::from(key).wrapping_sub(least) as usize;
                if let Some(word) = self.words.get_mut(at / 64).filter(|_| nulls.is_none_or(|n| n.is_valid(i))) {
                    *word |= 1 << (at % 64); // (a key past them is no row's)
                }
            }
            true
        }, false)
    }
}

impl KeptKeys {
    fn new(column: usize, least: i64, span: usize) -> KeptKeys {
        KeptKeys { column, least, span, bits: OnceLock::new(), off: AtomicBool::new(false), looked: AtomicU64::new(0), kept: AtomicU64::new(0) }
    }

    fn let_go(&self) { self.off.store(true, Relaxed) }

    /// The rows of `kept`, of a batch of `rows`, whose key the join may have.
    fn cut(&self, key: &Cell, rows: usize, kept: Kept) -> Kept {
        let Some(bits) = self.bits.get().filter(|_| !self.off.load(Relaxed)) else { return kept };
        let less = match key.from {
            Base::Itself => self.least,
            Base::Least(least) => self.least.wrapping_sub(least as i64),
            Base::Counts { .. } => return kept, // (no whole number)
        };
        let kept = match kept {
            Kept::Some(mask) => Kept::of(mask), // (a few are looked up alone)
            kept => kept,
        };
        let looked = kept.count(rows) as u64;
        let held = key.array.to_data();
        let kept = numbers!(held, |all| among(&all[..rows], less, &bits.words, held.nulls(), kept), return kept);
        let looked = self.looked.fetch_add(looked, Relaxed) + looked;
        let left = kept.count(rows) as u64;
        let left = self.kept.fetch_add(left, Relaxed) + left;
        if looked >= TRIAL && left as f64 > KEPT * looked as f64 {
            self.let_go();
        }
        kept
    }
}

/// The rows of `kept` whose key, `held` less `less`, has its bit. (A null's slot holds any number.)
///
/// A table is mostly loaded in the order of its own keys, so 64 rows beside each other have keys beside each other, and a small
/// change asks for few: that none of the 64 is asked for is a look at a word or two of the bits, not 64 looks (a customer's
/// change reads all the line items by their order). Where most blocks do have one, or a block's keys are apart, no more are
/// looked at so.
fn among<T: Copy + Ord + Into<i64>>(held: &[T], less: i64, bits: &[u64], nulls: Option<&NullBuffer>, kept: Kept) -> Kept {
    let at = |key: T| Into::<i64>::into(key).wrapping_sub(less) as usize;
    let has = |key: T| bits.get(at(key) / 64).map_or(1, |word| word >> (at(key) % 64) & 1);
    let all = match kept {
        Kept::At(rows) => return Kept::At(rows.values().iter().copied().filter(|&i| has(held[i as usize]) == 1 && nulls.is_none_or(|n| n.is_valid(i as usize))).collect::<UInt32Array>()),
        Kept::Some(some) => Some(some),
        Kept::All => None,
    };
    let near = |a: usize, b: usize| a.abs_diff(b) < NEAR;
    let none = |block: &[T]| {
        let (Some(first), Some(last)) = (block.first(), block.last()) else { return true };
        near(at(*first), at(*last)) && {
            let (least, most) = block.iter().fold((*first, *first), |(least, most), &key| (least.min(key), most.max(key)));
            near(at(least), at(most)) && bits.get(at(least) / 64..=at(most) / 64).is_some_and(|words| words.iter().all(|word| *word == 0))
        }
    };
    let mut worth = TRIES; // (a block passed over pays for one looked at in vain)
    let words = held.chunks(64).map(|block| {
        if worth > 0 {
            if none(block) {
                worth += 1;
                return 0;
            }
            worth -= 1;
        }
        block.iter().rev().fold(0, |word, &key| word << 1 | has(key)) // (from the last row: a shift by one takes a third of one by the row's place)
    });
    let mut mask = BooleanBuffer::new(words.collect::<Vec<u64>>().into(), 0, held.len());
    for also in [nulls.map(|n| n.inner()), all.as_ref()].into_iter().flatten() {
        mask = &mask & also;
    }
    Kept::of(mask)
}

/// The keys a scan looks up, each with its column's place in the scan's batches.
#[derive(Clone, Debug, Default)]
pub(crate) struct Lookups(pub Vec<(usize, Arc<KeptKeys>)>);

impl Lookups {
    /// Whether it has keys to look up now.
    pub fn told(&self) -> bool { self.0.iter().any(|(_, keys)| keys.bits.get().is_some() && !keys.off.load(Relaxed)) }

    /// The rows of `kept` whose keys the joins above may have.
    pub fn cut(&self, b: &Unread, kept: Kept) -> Kept { self.0.iter().fold(kept, |kept, (c, keys)| keys.cut(&b.cells[*c], b.rows, kept)) }
}

/// A join's build side, which sets the bits of its keys for the scans that look them up as the join reads it.
#[derive(Debug)]
struct Tells {
    build: Arc<dyn ExecutionPlan>,
    key: Arc<dyn PhysicalExpr>,
    to: Vec<Arc<KeptKeys>>,
}

impl Runs for Tells {
    fn again(&self, plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn Runs>>> {
        Ok(Some(Arc::new(Tells { build: plan.clone(), key: self.key.clone(), to: self.to.clone() })))
    }

    /// (Its rows may be others now, and the bits are of those it had.)
    fn reset(&self, _: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn Runs>>> {
        self.to.iter().for_each(|keys| keys.let_go());
        Ok(None)
    }

    fn execute(&self, build: &Arc<dyn ExecutionPlan>, partition: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let mut rows = build.execute(partition, ctx.clone())?;
        if build.output_partitioning().partition_count() != 1 {
            return Ok(rows); // (no join that is asked reads it in parts: this one's end is not every key's)
        }
        let mut to: Vec<_> = self.to.iter().filter_map(|keys| Some((keys.clone(), Bits::new(keys.span, &ctx)?))).collect();
        let key = self.key.clone();
        let schema = rows.schema();
        let told = futures::stream::poll_fn(move |cx| {
            let got = std::task::ready!(rows.poll_next_unpin(cx));
            match &got {
                Some(Ok(b)) if !to.is_empty() => {
                    let read = key.evaluate(b).and_then(|k| k.into_array(b.num_rows()));
                    to.retain_mut(|(keys, bits)| read.as_ref().is_ok_and(|read| bits.set(read, keys.least))); // (an error is the join's to say)
                }
                Some(Ok(_)) => {}
                Some(Err(_)) => to.clear(),
                None => to.drain(..).for_each(|(keys, bits)| _ = keys.bits.set(bits)),
            }
            Poll::Ready(got)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, told)))
    }

    fn metrics(&self) -> Option<MetricsSet> { self.build.metrics() }
}

/// A join planning may have scans look the keys of up, and those that do. What is expected of it is worked out once a scan
/// may, for it reads the statistics of every step below.
pub(crate) struct Asks<'a> {
    join: &'a Arc<dyn ExecutionPlan>,
    build: OnceCell<Option<usize>>,
    few: OnceCell<bool>,
    to: RefCell<Vec<Arc<KeptKeys>>>,
}

impl<'a> Asks<'a> {
    fn of(join: &'a Arc<dyn ExecutionPlan>) -> Asks<'a> { Asks { join, build: OnceCell::new(), few: OnceCell::new(), to: RefCell::default() } }

    /// Its keys, for a scan of `rows` rows to look up by its `column`, which holds one of `span` values from `least` on; None
    /// where it doesn't pay (the module's doc).
    pub fn keys(&self, column: usize, least: i64, span: usize, scanned: usize) -> Option<Arc<KeptKeys>> {
        if scanned < LONG || span > scanned.saturating_mul(WIDE) {
            return None;
        }
        let [build, probe] = self.join.children()[..] else { return None };
        let rare = || self.build.get_or_init(|| rows(build)).is_some_and(|b| b.saturating_mul(RARE) <= span);
        // (another join puts out its build side's rows, and no fewer of them where every row of the other has its key there)
        let kept = || self.join.downcast_ref::<HashJoinExec>().filter(|j| matches!(j.join_type(), JoinType::Inner | JoinType::RightSemi)).and_then(|_| rows(self.join));
        let few = || *self.few.get_or_init(|| kept().zip(rows(probe)).is_some_and(|(kept, of)| kept.saturating_mul(FEW) <= of));
        (rare() || few()).then(|| {
            let keys = Arc::new(KeptKeys::new(column, least, span));
            self.to.borrow_mut().push(keys.clone());
            keys
        })
    }
}

/// Has the scans of a join's probe side look its keys up (the module's doc). The last of the rules: it goes by where the
/// joins, their filters and their scans are. As `keys_below::KeysBelow`, not on a spread query's slices as they are
/// planned, and on each step's own plan as it runs.
#[derive(Debug, Default)]
pub struct KeysInScan {
    step: bool,
}

impl KeysInScan {
    pub fn in_step() -> Self { KeysInScan { step: true } }
}

impl crate::optimize::PhysicalLooks for KeysInScan {
    fn looks(&self, plan: &Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> bool {
        config.optimizer.enable_join_dynamic_filter_pushdown && crate::optimize::any_exec(plan, &mut |p| p.is::<HashJoinExec>())
    }
}

/// Whether `j` keeps no row of its probe side whose key its build side hasn't, and reads that first, whole. (Not one that
/// stops at so many rows, a LIMIT's: the scan gathers a batch of rows left before it hands any up.)
fn asks(j: &HashJoinExec) -> bool {
    j.fetch().is_none() && *j.partition_mode() == PartitionMode::CollectLeft && j.join_type().on_lr_is_preserved().1 && j.null_equality() == NullEquality::NullEqualsNothing && !j.null_aware
}

impl PhysicalOptimizerRule for KeysInScan {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        if !config.optimizer.enable_join_dynamic_filter_pushdown || !self.step && crate::optimize::spread(&plan) {
            return Ok(plan);
        }
        plan.transform_up(|p| {
            let Some(j) = p.downcast_ref::<HashJoinExec>().filter(|j| asks(j)) else { return Ok(Transformed::no(p)) };
            let [(key, probed)] = j.on() else { return Ok(Transformed::no(p)) };
            let Some(column) = column(probed) else { return Ok(Transformed::no(p)) };
            let join = Asks::of(&p);
            let Some(probe) = asked(j.right(), column, &join)? else { return Ok(Transformed::no(p)) };
            let build = j.left().clone();
            let tells = Tells { build: build.clone(), key: key.clone(), to: join.to.take() };
            Ok(Transformed::yes(replace_children_if_necessary(p.clone(), vec![ShownExec::over(build, Some(Arc::new(tells))), probe])?))
        })
        .data()
    }

    fn name(&self) -> &str { "keys_in_scan" }

    fn schema_check(&self) -> bool { true }
}

/// The column whose numbers are what `e` is, made longer at most.
fn column(e: &Arc<dyn PhysicalExpr>) -> Option<usize> {
    let e = match e.downcast_ref::<CastExpr>() {
        Some(c) if *c.cast_type() == DataType::Int64 => c.expr(),
        _ => e,
    };
    e.downcast_ref::<Column>().map(|c| c.index())
}

/// Whether the joins above may have a row's key: what a scan of files asks before it decodes the row's other columns.
#[derive(Debug, Clone)]
struct MayHave {
    key: Arc<dyn PhysicalExpr>,
    keys: Arc<KeptKeys>,
}

impl PartialEq for MayHave {
    fn eq(&self, o: &MayHave) -> bool { self.key.eq(&o.key) && Arc::ptr_eq(&self.keys, &o.keys) }
}

impl Eq for MayHave {}

impl std::hash::Hash for MayHave {
    fn hash<H: std::hash::Hasher>(&self, h: &mut H) { self.key.hash(h) }
}

impl std::fmt::Display for MayHave {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { write!(f, "{} in keys", self.key) }
}

impl PhysicalExpr for MayHave {
    fn data_type(&self, _: &Schema) -> Result<DataType> { Ok(DataType::Boolean) }
    fn nullable(&self, _: &Schema) -> Result<bool> { Ok(false) }
    fn evaluate(&self, b: &RecordBatch) -> Result<ColumnarValue> {
        let array = self.key.evaluate(b)?.into_array(b.num_rows())?;
        let kept = self.keys.cut(&Cell { of: array.data_type().clone(), array, from: Base::Itself }, b.num_rows(), Kept::All);
        Ok(match kept.mask(b.num_rows()) {
            Some(mask) => ColumnarValue::Array(Arc::new(BooleanArray::new(mask, None))),
            None => ColumnarValue::Scalar(ScalarValue::from(true)),
        })
    }
    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> { vec![&self.key] }
    fn with_new_children(self: Arc<Self>, mut children: Vec<Arc<dyn PhysicalExpr>>) -> Result<Arc<dyn PhysicalExpr>> {
        Ok(Arc::new(MayHave { key: children.remove(0), keys: self.keys.clone() }))
    }
    fn fmt_sql(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{self}") }
}

/// `plan` as a scan of files that looks up the keys of `join` with its `column`; None for another step, or where it doesn't pay.
/// (Its files' footers say how many rows it has, and its key's least and greatest value: a key past those goes up.)
fn read(plan: &Arc<dyn ExecutionPlan>, column: usize, join: &Asks) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let Some(scan) = plan.downcast_ref::<DataSourceExec>().filter(|s| s.fetch().is_none() && s.data_source().is::<FileScanConfig>()) else { return Ok(None) };
    let known = StatisticsContext::new().compute(plan.as_ref(), &StatisticsArgs::new())?;
    let whole = |n: &Precision<ScalarValue>| n.get_value().filter(|n| told(&n.data_type())).and_then(|n| n.cast_to(&DataType::Int64).ok()).and_then(|n| i64::try_from(n).ok());
    let of = |c: &ColumnStatistics| Some((whole(&c.min_value)?, whole(&c.max_value)?));
    let (Some(rows), Some((least, most))) = (known.num_rows.get_value(), known.column_statistics.get(column).and_then(of)) else { return Ok(None) };
    let Some(span) = most.checked_sub(least).and_then(|n| usize::try_from(n).ok()?.checked_add(1)) else { return Ok(None) };
    let keep = |key: Arc<dyn PhysicalExpr>| Some(Arc::new(MayHave { key, keys: join.keys(column, least, span, *rows)? }) as Arc<dyn PhysicalExpr>);
    Ok(crate::file_formats::all().find_map(|f| f.keeping(scan, column, &keep)))
}

/// `plan` with the scans its `column` comes from looking up the keys of `join`; None where none does, or where a step between
/// counts its rows (a LIMIT's).
fn asked(plan: &Arc<dyn ExecutionPlan>, at: usize, join: &Asks) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if let Some(scan) = crate::unread::asked(plan, at, join).map_or_else(|| read(plan, at, join), |s| Ok(Some(s)))? {
        return Ok(Some(scan));
    }
    if plan.fetch().is_some() {
        return Ok(None);
    }
    let below = if let Some(p) = plan.downcast_ref::<ProjectionExec>() {
        p.expr().get(at).and_then(|e| column(&e.expr))
    } else if let Some(f) = plan.downcast_ref::<FilterExec>() {
        // (what a filter says of a row by failing on it isn't to be hidden: one right above a narrow scan asks it first, `unread`)
        let first = !crate::unread::holds(f.input()) && may_fail(f.predicate(), &f.input().schema());
        f.projection().as_ref().map_or(Some(at), |p| p.get(at).copied()).filter(|_| !first)
    } else if let Some(a) = plan.downcast_ref::<AggregateExec>().filter(|a| a.group_expr().is_single() && a.limit_options().is_none()) {
        a.group_expr().expr().get(at).and_then(|(e, _)| column(e))
    } else if let Some(j) = plan.downcast_ref::<HashJoinExec>() {
        // (from its probe side alone: the build side is read before the join above has its keys, or without need)
        let at = j.projection.as_ref().map_or(Some(at), |p| p.get(at).copied());
        let probe = match j.join_type() {
            JoinType::Inner => at.and_then(|at| at.checked_sub(j.left().schema().fields().len())),
            JoinType::RightSemi => at,
            _ => None,
        };
        let Some(probe) = probe else { return Ok(None) };
        let Some(right) = asked(j.right(), probe, join)? else { return Ok(None) };
        return Ok(Some(replace_children_if_necessary(plan.clone(), vec![j.left().clone(), right])?));
    } else if plan.is::<BufferExec>() || plan.is::<CoalescePartitionsExec>() || plan.is::<RepartitionExec>() || plan.is::<UnionExec>()
        || plan.is::<crate::spmd::ShareExec>() || plan.is::<crate::keys_below::KeysExec>() {
        Some(at)
    } else {
        None
    };
    let Some(below) = below else { return Ok(None) };
    let mut any = false;
    let mut inputs = vec![];
    for c in plan.children() {
        let scan = asked(c, below, join)?;
        any |= scan.is_some();
        inputs.push(scan.unwrap_or_else(|| c.clone()));
    }
    any.then(|| replace_children_if_necessary(plan.clone(), inputs)).transpose()
}

#[cfg(all(test, feature = "lake"))]
mod tests {
    use super::*;
    use crate::unread::tests::{held, ran, rows_of, session_of};
    use datafusion::arrow::array::{Date32Array, Decimal128Array, Int16Array, Int32Array, Int64Array};
    use datafusion::arrow::compute::cast;
    use datafusion::arrow::datatypes::Field;
    use datafusion::execution::memory_pool::GreedyMemoryPool;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::object_store::{memory::InMemory, ObjectStoreExt};
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::parquet::file::properties::WriterProperties;
    use datafusion::physical_plan::displayable;
    use datafusion::prelude::{SessionConfig, SessionContext};

    fn picked(kept: Kept, rows: usize) -> Vec<u32> {
        match kept {
            Kept::All => (0..rows as u32).collect(),
            Kept::Some(mask) => mask.set_indices().map(|i| i as u32).collect(),
            Kept::At(at) => at.values().to_vec(),
        }
    }

    /// `keys` told as a join tells them that reads `build` in two batches.
    fn tell(keys: &KeptKeys, build: &ArrayRef) {
        let mut bits = Bits::new(keys.span, &TaskContext::default()).unwrap();
        let half = build.len() / 2;
        assert!(bits.set(&build.slice(0, half), keys.least) && bits.set(&build.slice(half, build.len() - half), keys.least));
        keys.bits.set(bits).unwrap();
    }

    /// Of each type, held in one, two, four bytes or as it is, with NULLs or none, whole or some rows of it: the rows left are
    /// those whose key the join has. Until its build side is read, all are.
    #[test]
    fn the_rows_left_are_those_whose_key_the_join_has() {
        let ints = |least: i64, step: i64, nulls: bool| Int64Array::from_iter((0..5000i64).map(|i| (!nulls || i % 11 != 0).then_some(least + i * 7919 % 4999 * step)));
        let some = BooleanBuffer::collect_bool(5000, |i| i % 3 != 0);
        let few = UInt32Array::from_iter_values((0..5000).step_by(9));
        for of in [DataType::Int16, DataType::Int32, DataType::Int64, DataType::Date32] {
            for (least, step) in [(-21, 0), (-20, 1), (900, 6), (-100_000, 40), (i64::from(i32::MIN), 1)] {
                if of == DataType::Int16 && least + step * 5000 > 32_000 || of == DataType::Int16 && least < -30_000 {
                    continue;
                }
                let typed = |wide: &Int64Array| match of {
                    DataType::Date32 => cast(&cast(wide, &DataType::Int32).unwrap(), &DataType::Date32).unwrap(),
                    _ => cast(wide, &of).unwrap(),
                };
                for nulls in [true, false] {
                    let wide = ints(least, step, nulls);
                    let key = held(typed(&wide));
                    // (one in five of the values, a NULL among them, and two no row has, below them all and past them)
                    let of_join = |i: i64| i % 5 == 0;
                    let near = |n: i64| if of == DataType::Int64 { n } else { n.clamp(i64::from(i16::MIN), i64::from(i16::MAX)) };
                    let build = (0..5000i64).filter(|&i| of_join(i)).map(|i| Some(least + i * step)).chain([None, Some(near(least - 70)), Some(near(least + step * 5000 + 900))]);
                    let build = typed(&Int64Array::from_iter(build.filter(|n| n.is_none_or(|n| of == DataType::Int64 || i32::try_from(n).is_ok()))));
                    let has = |i: &u32| wide.is_valid(*i as usize) && (step == 0 || of_join((wide.value(*i as usize) - least) / step));
                    let span = (step * 4998 + 1) as usize;
                    let keys = KeptKeys::new(0, least, span);
                    assert_eq!(picked(keys.cut(&key, 5000, Kept::All), 5000).len(), 5000, "its join is still reading them");
                    tell(&keys, &build);
                    for kept in [|_: &BooleanBuffer, _: &UInt32Array| Kept::All, |s: &BooleanBuffer, _: &UInt32Array| Kept::Some(s.clone()), |_: &BooleanBuffer, f: &UInt32Array| Kept::At(f.clone())] {
                        let expected: Vec<u32> = picked(kept(&some, &few), 5000).into_iter().filter(has).collect();
                        assert_eq!(picked(keys.cut(&key, 5000, kept(&some, &few)), 5000), expected, "{of} from {least} by {step}, held as {}", key.array.data_type());
                    }
                    // (a key past the values known goes up, whatever the join has)
                    let part = KeptKeys::new(0, least, (step * 3000 + 1) as usize);
                    tell(&part, &build);
                    let known = least + (step as usize * 3000 + 1).next_multiple_of(64) as i64;
                    let up: Vec<u32> = (0..5000).filter(|i| has(i) || wide.is_valid(*i as usize) && wide.value(*i as usize) >= known).collect();
                    assert_eq!(picked(part.cut(&key, 5000, Kept::All), 5000), up, "{of} from {least} by {step}");
                }
            }
        }
    }

    /// Rows in their keys' order, four a key, of which the join has few: whole blocks are passed over, and the rows left are those
    /// whose key it has, wherever in a block they lie, with a key far from its neighbours, below the least or past the bits.
    #[test]
    fn rows_in_their_keys_order_are_passed_over_by_the_block() {
        let least = 1000i64;
        let ordered: Vec<i64> = (0..8200).map(|i| least + i / 4).collect();
        let back: Vec<i64> = ordered.iter().rev().copied().collect();
        let odd: Vec<i64> = ordered.iter().enumerate().map(|(i, &key)| match i { 30 => least + 2040, 1000 => least - 5, 2000 => least + 1_000_000, _ => key }).collect();
        for asked in [vec![], vec![0, 15, 16, 700, 1023, 1024, 2040, 2049], (0..2050).step_by(20).collect::<Vec<i64>>()] {
            for rows in [&ordered, &back, &odd] {
                let wide = Int64Array::from(rows.clone());
                let keys = KeptKeys::new(0, least, 2050);
                tell(&keys, &(Arc::new(Int64Array::from_iter_values(asked.iter().map(|k| least + k))) as ArrayRef));
                let has = |key: i64| asked.contains(&(key - least)) || !(least..least + 2112).contains(&key); // (past the bits' last word: it goes up)
                let expected: Vec<u32> = (0..8200).filter(|&i| has(rows[i as usize])).collect();
                for key in [held(Arc::new(wide.clone())), held(cast(&wide, &DataType::Int32).unwrap())] {
                    assert_eq!(picked(keys.cut(&key, 8200, Kept::All), 8200), expected, "{} asked", asked.len());
                }
            }
        }
    }

    /// Keys most rows have are let go once enough rows are looked up, keys of another kind of number at once, and bits the
    /// query's memory has no room for are never made: every row goes up, as before.
    #[test]
    fn a_lookup_not_worth_it_is_let_go() {
        let key = held(Arc::new(Int32Array::from_iter_values((0..8192).map(|i| i % 1000 * 2))));
        let left = |build: i32, times: usize| {
            let keys = KeptKeys::new(0, 0, 1999);
            tell(&keys, &(Arc::new(Int32Array::from_iter_values(0..build)) as ArrayRef));
            (0..times).map(|_| keys.cut(&key, 8192, Kept::All).count(8192)).last().unwrap()
        };
        let few = (0..8192).filter(|i| i % 1000 < 100).count();
        assert_eq!((left(200, 1), left(200, 9)), (few, few), "one in ten");
        assert_eq!((left(1500, 4), left(1500, 5)), ((0..8192).filter(|i| i % 1000 < 750).count(), 8192), "three in four");
        let mut bits = Bits::new(1999, &TaskContext::default()).unwrap();
        assert!(!bits.set(&(Arc::new(Decimal128Array::from_iter_values([4])) as ArrayRef), 0));
        let small = RuntimeEnvBuilder::new().with_memory_pool(Arc::new(GreedyMemoryPool::new(200))).build_arc().unwrap();
        let ctx = SessionContext::new_with_config_rt(SessionConfig::new(), small).task_ctx();
        assert!(Bits::new(1999, &ctx).is_none() && Bits::new(1500, &ctx).is_some(), "256 bytes, and 192");
    }

    /// 160,000 rows: `k` one of 4,000 keys (every third number from 10 on) or NULL, `s` one of 100, `i` counts them, `o` every
    /// sixteenth of them, `p` a price; and a `dim` of 60 keys of `k`, a NULL among them, `far` of 9 of `s`, `all_k` of every key,
    /// `few_o` of 60 of `o`, `few_i` of 60 of `i`. `t` is held in memory, or in a Parquet file of 30,000 rows a group.
    async fn session(asked: bool, file: bool) -> SessionContext {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("s", DataType::Int32, false),
            Field::new("i", DataType::Int64, false),
            Field::new("o", DataType::Int64, false),
            Field::new("p", DataType::Decimal128(15, 2), false),
        ]));
        let key = |n: i64| 10 + n * 3;
        let batches: Vec<RecordBatch> = (0..20i64).map(|b| {
            let of = move || b * 8000..(b + 1) * 8000;
            let columns: Vec<ArrayRef> = vec![
                Arc::new(Int64Array::from_iter(of().map(|i| (i % 97 != 0).then_some(key(i * 7919 % 4000))))),
                Arc::new(Int32Array::from_iter_values(of().map(|i| (i * 31 % 100) as i32))),
                Arc::new(Int64Array::from_iter_values(of())),
                Arc::new(Int64Array::from_iter_values(of().map(|i| i / 16))),
                Arc::new(Decimal128Array::from_iter_values(of().map(|i| (i % 9000) as i128)).with_precision_and_scale(15, 2).unwrap()),
            ];
            RecordBatch::try_new(schema.clone(), columns).unwrap()
        }).collect();
        let ctx = session_of(&batches, if asked { "" } else { "keys_in_scan" });
        if file {
            let groups = WriterProperties::builder().set_max_row_group_row_count(Some(30_000)).build();
            let mut w = ArrowWriter::try_new(vec![], schema, Some(groups)).unwrap();
            batches.iter().for_each(|b| w.write(b).unwrap());
            let store = InMemory::new();
            store.put(&"t.parquet".into(), w.into_inner().unwrap().into()).await.unwrap();
            ctx.register_object_store(&"memory://t".try_into().unwrap(), Arc::new(store));
            ctx.deregister_table("t").unwrap();
            ctx.register_parquet("t", "memory://t/t.parquet", Default::default()).await.unwrap();
        }
        let table = |name: &str, columns: Vec<(&str, ArrayRef)>| ctx.register_batch(name, RecordBatch::try_from_iter(columns).unwrap()).unwrap();
        table("dim", vec![
            ("k", Arc::new(Int64Array::from_iter((0..60).map(|n| (n != 9).then_some(key(n * 61)))))),
            ("name", Arc::new(Int16Array::from_iter_values(0..60))),
        ]);
        table("far", vec![("s", Arc::new(Int32Array::from_iter_values(0..9))), ("d", Arc::new(Date32Array::from_iter_values(0..9)))]);
        table("all_k", vec![("k", Arc::new(Int64Array::from_iter_values((0..4000).map(key))))]);
        table("few_i", vec![("i", Arc::new(Int64Array::from_iter_values((0..60).map(|n| n * 2500)))), ("name", Arc::new(Int16Array::from_iter_values(0..60)))]);
        table("few_o", vec![("o", Arc::new(Int64Array::from_iter_values((0..60).map(|n| n * 100))))]);
        ctx
    }

    /// The rows the scans of `t` handed up.
    fn read(plan: &Arc<dyn ExecutionPlan>) -> usize {
        let here = if plan.name() == "DataSourceExec" && plan.schema().fields().iter().any(|f| f.name() == "i" || f.name() == "p") { plan.metrics().and_then(|m| m.output_rows()).unwrap_or(0) } else { 0 };
        here + plan.children().into_iter().map(read).sum::<usize>()
    }

    /// Every query gives the rows and the plan it gave, its scan handing up few rows where a join's keys are looked up, and all
    /// of them where the join keeps a row whose key it hasn't or is no such join.
    #[tokio::test]
    async fn a_scan_that_looks_a_joins_keys_up_gives_the_join_its_rows() {
        for file in [false, true] {
            let (with, without) = (session(true, file).await, session(false, file).await);
            let mut wrong = vec![];
            for (sql, few) in [
                ("SELECT t.i, t.p, dim.name FROM t JOIN dim USING (k)", true),
                ("SELECT dim.name, count(*), sum(p) FROM t JOIN dim ON t.k = dim.k GROUP BY dim.name", true),
                ("SELECT i, p FROM t WHERE k IN (SELECT k FROM dim WHERE name < 20)", true),
                ("SELECT i, p FROM t WHERE k IN (SELECT k + 1000000 FROM dim)", true), // (no key of its)
                ("SELECT i, p FROM (SELECT k - 1 AS j, i, p FROM t) x JOIN dim ON dim.k = x.j + 1", false), // (a key worked out)
                ("SELECT i, p FROM (SELECT k + CAST(random() * 0 AS BIGINT) AS j, i, p FROM t) x JOIN dim ON dim.k = x.j", false), // (each time anew)
                ("SELECT x.i, x.p, dim.name FROM (SELECT * FROM t LIMIT 1000000) x JOIN dim USING (k)", false), // (it counts its rows)
                ("SELECT t.i, t.p, dim.name FROM t JOIN dim USING (k) JOIN all_k ON all_k.k = t.k", true),
                ("SELECT t.i, t.p, dim.name FROM t JOIN dim USING (k) JOIN (SELECT k + 183 AS k FROM dim) d ON d.k = t.k", true),
                ("SELECT t.k, t.i, dim.name FROM t JOIN dim USING (k) ORDER BY t.k, t.i LIMIT 10", true),
                ("SELECT x.i, x.p, dim.name FROM (SELECT * FROM t UNION ALL SELECT * FROM t) x JOIN dim USING (k)", true),
                // (a scan under a filter, or under the keys' own step, counts the rows it read, not those it hands up)
                ("SELECT x.i, x.p, dim.name FROM (SELECT * FROM t UNION ALL SELECT * FROM t WHERE i % 2 = 0) x JOIN dim USING (k)", false),
                ("SELECT t.i, t.p FROM t JOIN dim USING (k) JOIN far ON far.s = t.s", true),
                // (a key of as many values as rows)
                ("SELECT t.k, t.p, few_i.name FROM t JOIN few_i USING (i)", true),
                ("SELECT t.p, few_i.name FROM t JOIN few_i USING (i) JOIN dim USING (k)", true),
                ("SELECT count(*) FROM t JOIN few_i USING (i)", true),
                ("SELECT t.i, t.p, d.name FROM t JOIN (SELECT CAST(k AS SMALLINT) AS k, name FROM dim) d ON d.k = t.k", true), // (its key made longer)
                ("SELECT dim.name, x.n FROM dim JOIN (SELECT k, count(p) AS n, max(i) AS i FROM t GROUP BY k) x USING (k)", false),
                ("SELECT t.i, t.p, dim.name FROM t LEFT JOIN dim USING (k)", false),
                ("SELECT count(*), min(i), min(p) FROM t WHERE k NOT IN (SELECT k FROM dim WHERE k IS NOT NULL)", false),
                ("SELECT count(*), min(i), min(p) FROM t WHERE NOT EXISTS (SELECT 1 FROM dim WHERE dim.k = t.k)", false),
                ("SELECT t.i, t.p, dim.name FROM t JOIN dim ON t.k IS NOT DISTINCT FROM dim.k", false), // (a NULL key meets a NULL)
                ("SELECT count(*), sum(p) FROM t JOIN all_k USING (k)", false), // (every key)
                ("WITH RECURSIVE r(id) AS (SELECT CAST(13 AS BIGINT) UNION ALL SELECT t.i + 13 FROM r JOIN t ON t.k = r.id WHERE t.p < 3 AND r.id < 2000) SELECT * FROM r", false),
            ] {
                let ((plan, rows), (was, expected)) = (ran(&with, sql).await, ran(&without, sql).await);
                // (a file's scan says which keys it looks up)
                let text = |p: &Arc<dyn ExecutionPlan>| {
                    let (mut text, says) = (displayable(p.as_ref()).indent(true).to_string(), " in keys AND ");
                    while let Some(at) = text.find(says) {
                        let from = text[..at].rfind([' ', '=']).unwrap() + 1;
                        text.replace_range(from..at + says.len(), "");
                    }
                    text
                };
                assert_eq!(text(&plan), text(&was), "{sql}");
                assert_eq!(rows, expected, "{sql}");
                // (a file's scan counts the rows it hands up, whatever is above it, and reads no row group whose keys are none of the join's)
                let few = few || file && ["i % 2 = 0", "GROUP BY k"].iter().any(|s| sql.contains(s));
                if read(&was) < 100_000 && !sql.contains("RECURSIVE") && !(file && read(&was) == 0) || (read(&plan) * 4 < read(&was).max(1)) != few {
                    wrong.push(format!("{sql}: {} of {}, few is {few}\n{}", read(&plan), read(&was), text(&plan)));
                }
                if !sql.contains("RECURSIVE") {
                    let again = datafusion::physical_plan::execution_plan::reset_plan_states(plan).unwrap();
                    assert_eq!(rows_of(&with, again).await, expected, "{sql}, run again");
                }
            }
            assert!(wrong.is_empty(), "in a file: {file}\n{}", wrong.join("\n"));
        }
    }

    /// A top-N over the column a join asks for skips the batches its bound rules out, as it did: its filter is not the join's.
    #[tokio::test]
    async fn a_top_n_over_a_column_looked_up_skips_its_batches_still() {
        for file in [false, true] {
            let (with, without) = (session(true, file).await, session(false, file).await);
            let sql = "SELECT t.o, t.i FROM t JOIN few_o USING (o) ORDER BY t.o, t.i LIMIT 10";
            let ((plan, rows), (was, expected)) = (ran(&with, sql).await, ran(&without, sql).await);
            assert_eq!(rows, expected);
            assert!(read(&was) < 120_000 && read(&plan) <= read(&was), "{} of {}", read(&plan), read(&was));
        }
    }

    /// Which joins ask: not one that stops at a LIMIT's rows, for which the scan would read on till it has a batch of them, nor
    /// one that puts out its build side's rows, unless that has few of the values.
    #[tokio::test]
    async fn a_join_that_stops_early_or_keeps_its_build_side_asks_nothing() {
        for file in [false, true] {
            let ctx = session(true, file).await;
            for (sql, asks) in [
                ("SELECT t.i, t.p FROM t JOIN few_i USING (i)", true),
                ("SELECT t.i, t.p FROM t JOIN few_i USING (i) LIMIT 2", false),
                ("SELECT k FROM all_k WHERE EXISTS (SELECT 1 FROM t WHERE t.k = all_k.k AND t.p > all_k.k)", false),
                ("SELECT k FROM dim WHERE EXISTS (SELECT 1 FROM t WHERE t.k = dim.k AND t.p > dim.name)", true),
            ] {
                let (plan, _) = ran(&ctx, sql).await;
                assert_eq!(format!("{plan:?}").contains("Tells {"), asks, "{sql}\n{}", displayable(plan.as_ref()).indent(true));
            }
        }
    }

    /// Under a filter, the scan's rows are counted as read, and the join gets those both keep, whichever goes first. (Under one
    /// of many terms the join's keys come first, looked up a row at a time: `keys_below`.)
    #[tokio::test]
    async fn a_filter_over_the_scan_and_its_lookup_both_cut_it() {
        for file in [false, true] {
            let (with, without) = (session(true, file).await, session(false, file).await);
            for (sql, less) in [
                ("SELECT t.i, t.p, dim.name FROM t JOIN dim USING (k) WHERE t.p <= 80 AND t.i >= 1500 AND 158000 > t.i AND t.s <> 4", 4),
                ("SELECT t.i, t.k, dim.name FROM t JOIN dim USING (k) WHERE t.k > 100 AND t.k <= 9000", 4), // (the key's own column)
                ("SELECT t.i, t.p FROM t JOIN dim USING (k) WHERE t.p > 5 AND t.s + 1 <> 4", 4),
                ("SELECT t.i, t.p, dim.name FROM t JOIN dim USING (k) WHERE t.p > 5 AND t.s <> 4", 4),
                ("SELECT t.i, t.p, dim.name FROM t JOIN dim USING (k) WHERE t.p < 1", 4),
                ("SELECT dim.name, count(*) FROM t JOIN dim USING (k) WHERE (p < 1 OR p > 80) AND (s < 4 OR s > 9) AND i <> 5 AND i <> 7 AND i <> 9 GROUP BY 1", 1),
            ] {
                let ((plan, rows), (was, expected)) = (ran(&with, sql).await, ran(&without, sql).await);
                assert_eq!(rows, expected, "{sql}");
                fn kept(p: &Arc<dyn ExecutionPlan>) -> usize {
                    let here = if p.name() == "FilterExec" { p.metrics().and_then(|m| m.output_rows()).unwrap_or(0) } else { 0 };
                    here + p.children().into_iter().map(kept).sum::<usize>()
                }
                let fails = file && sql.contains(" + 1 "); // (it may, on some row: a file's scan then hands up every row)
                assert!(if fails { kept(&plan) == kept(&was) } else { kept(&plan) * less <= kept(&was) && kept(&plan) < 20_000 }, "{sql}: {} of {}\n{}", kept(&plan), kept(&was), displayable(plan.as_ref()).indent(true));
            }
        }
    }

    /// A row a filter fails on fails the query though the join has no such key: a filter that may is worked out first.
    #[tokio::test]
    async fn a_filter_that_may_fail_is_never_hidden_by_a_lookup() {
        for file in [false, true] {
            for asked in [true, false] {
                let failed = session(asked, file).await.sql("SELECT t.i, dim.name FROM t JOIN dim USING (k) WHERE 100 / (t.i - 90003) > 0").await.unwrap().collect().await;
                assert!(failed.unwrap_err().to_string().contains("ivide by zero"), "asked: {asked}");
            }
        }
    }
}
