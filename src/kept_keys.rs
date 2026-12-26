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
use crate::unread::{Cell, Unread};
use datafusion::arrow::array::{Array, ArrayRef, ArrowNativeTypeOp, UInt32Array};
use datafusion::arrow::buffer::{BooleanBuffer, NullBuffer};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult};
use datafusion::common::{JoinType, NullEquality, Result};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::TaskContext;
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
fn among<T: ArrowNativeTypeOp + Ord + Into<i64>>(held: &[T], less: i64, bits: &[u64], nulls: Option<&NullBuffer>, kept: Kept) -> Kept {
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
    let eights = Eights::of::<T>(less, bits);
    let mut worth = TRIES; // (a block passed over pays for one looked at in vain)
    let words = held.chunks(64).map(|block| {
        if worth > 0 {
            if none(block) {
                worth += 1;
                return 0;
            }
            worth -= 1;
        }
        let whole = <&[T; 64]>::try_from(block).ok().inspect(|block| crate::narrow::ahead(block));
        match (&eights, whole) {
            (Some(eights), Some(block)) => eights.look(block),
            _ => block.iter().rev().fold(0, |word, &key| word << 1 | has(key)), // (from the last row: a shift by one takes a third of one by the row's place)
        }
    });
    let mut mask = BooleanBuffer::new(words.collect::<Vec<u64>>().into(), 0, held.len());
    for also in [nulls.map(|n| n.inner()), all.as_ref()].into_iter().flatten() {
        mask = &mask & also;
    }
    Kept::of(mask)
}

/// The bits as eight keys at once are looked up in them, where the processor can (AVX2): a third of the time of one after
/// another. The keys, of four bytes or fewer, are taken as their distance past `first`, the least one that may have a bit.
#[cfg(target_arch = "x86_64")]
struct Eights<'a> {
    first: u32,
    span: u32, // (what the last one that may have a bit is past it)
    at: u32,   // (the place of the first one's bit)
    bits: &'a [u64],
}

#[cfg(target_arch = "x86_64")]
impl<'a> Eights<'a> {
    fn of<T: ArrowNativeTypeOp + Into<i64>>(less: i64, bits: &'a [u64]) -> Option<Eights<'a>> {
        if size_of::<T>() > 4 || bits.len() > 1 << 26 || !std::arch::is_x86_feature_detected!("avx2") {
            return None; // (a key, or a bit's place, of more than 32 bits)
        }
        let past = less.checked_add(bits.len() as i64 * 64)?;
        let (first, last) = (less.max(T::MIN_TOTAL_ORDER.into()), (past - 1).min(T::MAX_TOTAL_ORDER.into()));
        (first <= last).then(|| Eights { first: first as u32, span: (last - first) as u32, at: (first - less) as u32, bits })
    }

    /// A bit for each of 64 keys: its own, or 1 for one that has none here.
    fn look<T: Copy + Into<i64>>(&self, keys: &[T; 64]) -> u64 {
        // Safety: `of` makes one only where the processor has AVX2.
        unsafe { self.avx2(keys) }
    }

    // (Plain loops and no closures: one made here has AVX2 too, so what it is given to can't take it in, and each key was a call.)
    #[target_feature(enable = "avx2")]
    fn avx2<T: Copy + Into<i64>>(&self, keys: &[T; 64]) -> u64 {
        use std::arch::x86_64::*;
        let mut past = [0u32; 64];
        for (past, key) in past.iter_mut().zip(keys) {
            *past = (Into::<i64>::into(*key) as u32).wrapping_sub(self.first);
        }
        let (span, first) = (_mm256_set1_epi32(self.span as i32), _mm256_set1_epi32(self.at as i32));
        let (ones, low) = (_mm256_set1_epi32(-1), _mm256_set1_epi32(31));
        let mut word = 0;
        for (i, past) in past.as_chunks::<8>().0.iter().enumerate() {
            // Safety: the load is of the eight it is given; a key past `span` reads nothing, and any other a half of a word of `bits`.
            let past = unsafe { _mm256_loadu_si256(past.as_ptr().cast()) };
            let has = _mm256_cmpeq_epi32(_mm256_min_epu32(past, span), past);
            let at = _mm256_add_epi32(past, first);
            let halves = unsafe { _mm256_mask_i32gather_epi32::<4>(ones, self.bits.as_ptr().cast(), _mm256_srli_epi32::<5>(at), has) };
            let bit = _mm256_sllv_epi32(halves, _mm256_andnot_si256(at, low)); // (its bit as the sign)
            word |= u64::from(_mm256_movemask_ps(_mm256_castsi256_ps(bit)) as u8) << (8 * i);
        }
        word
    }
}

/// (No other processor has a load of eight places at once worth its time.)
#[cfg(not(target_arch = "x86_64"))]
enum Eights {}

#[cfg(not(target_arch = "x86_64"))]
impl Eights {
    fn of<T>(_: i64, _: &[u64]) -> Option<Eights> { None }
    fn look<T>(&self, _: &[T; 64]) -> u64 { match *self {} }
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
        crate::optimize::execs_up(plan, &mut |p| {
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

/// `plan` with the scans its `column` comes from looking up the keys of `join`; None where none does, or where a step between
/// counts its rows (a LIMIT's).
fn asked(plan: &Arc<dyn ExecutionPlan>, at: usize, join: &Asks) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if let Some(scan) = crate::unread::asked(plan, at, join) {
        return Ok(Some(scan));
    }
    if plan.fetch().is_some() {
        return Ok(None);
    }
    let below = if let Some(p) = plan.downcast_ref::<ProjectionExec>() {
        p.expr().get(at).and_then(|e| column(&e.expr))
    } else if let Some(f) = plan.downcast_ref::<FilterExec>() {
        f.projection().as_ref().map_or(Some(at), |p| p.get(at).copied())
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
    use datafusion::arrow::array::{Date32Array, Decimal128Array, Int16Array, Int32Array, Int64Array, RecordBatch};
    use datafusion::arrow::compute::cast;
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::execution::memory_pool::GreedyMemoryPool;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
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

    /// 64 keys looked up eight at a time have the bits they have one after another: those at the ends of their type and of the
    /// bits, and those with no bit, below or past them.
    #[test]
    fn eight_keys_at_once_have_the_bits_they_have_alone() {
        fn told<T: ArrowNativeTypeOp + Into<i64>>(of: impl Fn(u64) -> T) {
            let mut dice = 7u64;
            let mut next = || {
                dice = dice.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                dice >> 20
            };
            for words in [1, 3, 1000] {
                let bits: Vec<u64> = (0..words).map(|_| next() << 32 ^ next()).collect();
                let (least, most, span): (i64, i64, i64) = (T::MIN_TOTAL_ORDER.into(), T::MAX_TOTAL_ORDER.into(), words * 64);
                for less in [0, 5, -5, least, least - 9, least - span + 1, least - span, most, most - 1, most - span, most + 1, 1 << 33, -(1 << 33), i64::MAX, i64::MIN] {
                    let Some(eights) = Eights::of::<T>(less, &bits) else { continue };
                    for round in 0..50 {
                        // (every other round's keys lie about the bits)
                        let keys: [T; 64] = std::array::from_fn(|_| if round % 2 == 0 { of(next()) } else { of(less.wrapping_add(next() as i64 % (2 * span) - span / 2) as u64) });
                        let alone = |key: T| {
                            let at = Into::<i64>::into(key).wrapping_sub(less) as usize;
                            bits.get(at / 64).map_or(1, |word| word >> (at % 64) & 1)
                        };
                        let expected = keys.iter().rev().fold(0, |word, &key| word << 1 | alone(key));
                        assert_eq!(eights.look(&keys), expected, "{words} words from {less}: {keys:?}");
                    }
                }
            }
        }
        told(|n| n as u8);
        told(|n| n as u16);
        told(|n| n as u32);
        told(|n| n as i16);
        told(|n| n as i32);
        #[cfg(target_arch = "x86_64")]
        assert!(!std::arch::is_x86_feature_detected!("avx2") || Eights::of::<u32>(-5, &[1]).is_some());
        assert!(Eights::of::<i64>(0, &[1]).is_none() && Eights::of::<u8>(300, &[1]).is_none());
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
    /// `few_o` of 60 of `o`, `few_i` of 60 of `i`.
    fn session(asked: bool) -> SessionContext {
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
        let (with, without) = (session(true), session(false));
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
            let text = |p: &Arc<dyn ExecutionPlan>| displayable(p.as_ref()).indent(true).to_string();
            assert_eq!(text(&plan), text(&was), "{sql}");
            assert_eq!(rows, expected, "{sql}");
            if read(&was) < 100_000 && !sql.contains("RECURSIVE") || (read(&plan) * 4 < read(&was)) != few {
                wrong.push(format!("{sql}: {} of {}, few is {few}\n{}", read(&plan), read(&was), text(&plan)));
            }
            if !sql.contains("RECURSIVE") {
                let again = datafusion::physical_plan::execution_plan::reset_plan_states(plan).unwrap();
                assert_eq!(rows_of(&with, again).await, expected, "{sql}, run again");
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    /// A top-N over the column a join asks for skips the batches its bound rules out, as it did: its filter is not the join's.
    #[tokio::test]
    async fn a_top_n_over_a_column_looked_up_skips_its_batches_still() {
        let (with, without) = (session(true), session(false));
        let sql = "SELECT t.o, t.i FROM t JOIN few_o USING (o) ORDER BY t.o, t.i LIMIT 10";
        let ((plan, rows), (was, expected)) = (ran(&with, sql).await, ran(&without, sql).await);
        assert_eq!(rows, expected);
        assert!(read(&was) < 100_000 && read(&plan) <= read(&was), "{} of {}", read(&plan), read(&was));
    }

    /// Which joins ask: not one that stops at a LIMIT's rows, for which the scan would read on till it has a batch of them, nor
    /// one that puts out its build side's rows, unless that has few of the values.
    #[tokio::test]
    async fn a_join_that_stops_early_or_keeps_its_build_side_asks_nothing() {
        let ctx = session(true);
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

    /// Under a filter, the scan's rows are counted as read, and the join gets those both keep, whichever goes first. (Under one
    /// of many terms the join's keys come first, looked up a row at a time: `keys_below`.)
    #[tokio::test]
    async fn a_filter_over_the_scan_and_its_lookup_both_cut_it() {
        let (with, without) = (session(true), session(false));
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
            assert!(kept(&plan) * less <= kept(&was) && kept(&plan) < 20_000, "{sql}: {} of {}\n{}", kept(&plan), kept(&was), displayable(plan.as_ref()).indent(true));
        }
    }

    /// A row a filter fails on fails the query though the join has no such key: a filter that may is worked out first.
    #[tokio::test]
    async fn a_filter_that_may_fail_is_never_hidden_by_a_lookup() {
        for asked in [true, false] {
            let failed = session(asked).sql("SELECT t.i, dim.name FROM t JOIN dim USING (k) WHERE 100 / (t.i - 90003) > 0").await.unwrap().collect().await;
            assert!(failed.unwrap_err().to_string().contains("ivide by zero"), "asked: {asked}");
        }
    }
}
