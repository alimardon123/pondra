//! A scan of columns held in memory drops the rows whose key a join above it hasn't, before anything else of them is read.
//! A hash join tells its probe side the keys its build side has (DataFusion's dynamic filter), and a scan of hot columns
//! only skipped batches by them (`hot::HotSource`): each row's columns were made wide (`narrow`) and handed up for the join
//! to look its key up and drop it. TPC-H q17 reads the 6 million line items of 204 parts among 200,000 twice so, at 2.8 ns
//! a key looked up beside what making four columns wide takes; a view that joins a big table does at each small change of
//! a table it joins.
//!
//! The filter of a join on one column of whole numbers says yes or no by the column's value alone, and a table's keys are
//! mostly dense, so the scan works it out once for each value the column may hold (`KeptKeys`): a bit a value, and a row's
//! key, packed as it is held, is looked up in them for under a nanosecond. The bits are made once the join is built, by
//! whichever partitions come to read (`PARTS_A_BATCH` before each batch, so none waits for another and none holds its
//! thread long); till they are, rows go up as they did.
//!
//! It is for a join that drops most rows of a scan far longer than its key's range, and nothing is to get slower by it. So
//! `KeysInScan`, planning, asks it of a scan only where a value has `ROWS` rows or more, which makes the bits an eighth of
//! a lookup a row at most, and where the build side is expected to have a `FEW`th of the values or fewer: a join's filter
//! costs its making, and only one that a scan asked for is made (`HotSource::apply_expressions`). A filter that keeps more
//! than `KEPT` of the values, or of the rows once `TRIAL` are looked up, is let go. The rows a filter above the scan has
//! dropped already are never looked up (`unread::Sifts`).
//!
//! Where a key's values are too many for that (an order's number, among the line items), the scan asks the filter of each
//! row's own key instead (`Way::Rows`). That lookup is the join's, made before it, so it costs nothing but for the rows it
//! keeps, which the join looks up again; and the other columns of the rows it drops are never made wide. TPC-H q5 keeps a
//! line item in 33 so. It is asked where the join is expected to keep a row in `HARDLY` or fewer and the scan reads another
//! column held narrow, and let go at a fourth of `KEPT`: a lookup in a big join's table takes longer than widening a number.
//!
//! No row a join would keep is dropped, since the filter is the join's own; an error in working it out (a key that is an
//! expression, for a value no row has) lets it go, and one that would come out another way for the same value (`random()`)
//! is never asked for. Only a join that builds one table is asked (`CollectLeft`): its probe side is read once that is
//! built. The plan's text is as it was. A recursive query's step is reset before its first run too, and a join that is
//! makes no filter (`keys_below`), so its scans are told nothing; any other plan run again joins the rows it did.
use crate::in_turn::{trues, Kept, Term};
use crate::narrow::{wide, Base};
use crate::unread::{Cell, Unread};
use datafusion::arrow::array::{new_null_array, Array, ArrayRef, RecordBatch, UInt16Array};
use datafusion::arrow::buffer::{BooleanBuffer, NullBuffer};
use datafusion::arrow::datatypes::{ArrowNativeType, DataType, Field, Schema, SchemaRef};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{JoinType, Result};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::DynamicFilterTracking;
use datafusion::physical_expr_common::physical_expr::{is_volatile, snapshot_physical_expr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::buffer::BufferExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::replace_children_if_necessary;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{ExecutionPlan, PhysicalExpr};
use std::cell::OnceCell;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Acquire, Ordering::Relaxed, Ordering::Release};
use std::sync::{Arc, OnceLock};

/// The rows a scan has for each value its key may hold, at least.
const ROWS: usize = 8;

/// The values a key may hold for each row the join's build side is expected to have, at least.
const FEW: usize = 4;

/// The rows of its probe side for each a join is expected to keep, at least, for a lookup by each row's own key.
const HARDLY: usize = 16;

/// The rows of a scan it is asked of, at least: fewer take no time.
const LONG: usize = 1 << 17;

/// The rows that are to be looked up for each value its bits are made of, at least, past the filters under the join.
const LEFT: usize = 2;

/// The values a filter is worked out for in one go (whole words of bits).
const PART: usize = 8192;

/// The parts of them a partition works out before each batch it reads, while some are left, at most: about a millisecond. One
/// at first, then as many as are done already, so a query that ends after a few batches (a LIMIT's) has made few of them.
const PARTS_A_BATCH: usize = 32;

/// The rows looked up before a filter is judged by them.
const TRIAL: u64 = 1 << 15;

/// The share of the values, or of the rows looked up, that, kept, makes a filter not worth its lookups.
const KEPT: f64 = 0.5;

/// How a scan looks a join's keys up (the module's doc).
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Way {
    /// In a bit for each value the key may hold.
    Bits,
    /// In the join's filter, by each row's own.
    Rows,
}

/// A whole-number column of a scan, and the values it holds: `span` of them from `least` on.
#[derive(Clone, Debug)]
pub(crate) struct Values {
    pub column: usize, // (its place in the scan's schema)
    pub of: DataType,
    pub least: i64,
    pub span: usize,
    pub way: Way,
}

/// What planning expects of a join that asks scans to look its keys up: worked out once one may, for it reads the statistics of
/// every step below.
pub(crate) struct Asks<'a> {
    join: &'a Arc<dyn ExecutionPlan>,
    build: OnceCell<Option<usize>>,
    kept: OnceCell<bool>,
}

impl<'a> Asks<'a> {
    fn of(join: &'a Arc<dyn ExecutionPlan>) -> Asks<'a> { Asks { join, build: OnceCell::new(), kept: OnceCell::new() } }

    /// The rows of its build side.
    fn build(&self) -> Option<usize> { *self.build.get_or_init(|| crate::optimize::rows(self.join.children()[0])) }

    /// Whether it keeps a row of its probe side in `HARDLY`, or fewer.
    fn hardly(&self) -> bool {
        let rows = |p| crate::optimize::rows(p);
        *self.kept.get_or_init(|| rows(self.join).zip(rows(self.join.children()[1])).is_some_and(|(kept, of)| kept.saturating_mul(HARDLY) <= of))
    }
}

impl Values {
    /// Whether a column's type is one a filter is worked out for.
    pub fn told(of: &DataType) -> bool { matches!(of, DataType::Int16 | DataType::Int32 | DataType::Int64 | DataType::Date32) }

    /// How looking a join's keys up pays (the module's doc) in a scan of `rows` rows, `under` the filter right above it, if
    /// any, that reads other columns held narrow, or none (`beside`); None where it doesn't.
    pub fn way(&self, rows: usize, under: Option<&Arc<dyn ExecutionPlan>>, beside: bool, join: &Asks) -> Option<Way> {
        if rows < LONG {
            return None;
        }
        let left = || under.and_then(crate::optimize::rows).unwrap_or(rows);
        if self.span.saturating_mul(ROWS) <= rows && join.build().is_some_and(|b| b.saturating_mul(FEW) <= self.span) && self.span.saturating_mul(LEFT) <= left() {
            return Some(Way::Bits);
        }
        (beside && join.hardly()).then_some(Way::Rows)
    }
}

/// A join's filter over a scan's key as a bit for each value the key may hold (the module's doc), which the scan's
/// partitions share.
#[derive(Debug)]
pub(crate) struct KeptKeys {
    pub values: Values,
    filter: Arc<dyn PhysicalExpr>, // (of the key alone)
    made: OnceLock<Option<Bits>>, // (None: it can't be worked out)
    looked: AtomicU64,
    kept: AtomicU64,
    off: AtomicBool,
}

/// The filter, and its bits as they are made (`Way::Rows`: none).
#[derive(Debug)]
struct Bits {
    filter: Arc<dyn PhysicalExpr>, // (as the join left it, over `key`)
    key: SchemaRef,
    words: Box<[AtomicU64]>,
    parts: usize,
    begun: AtomicUsize, // (the parts some partition took, and those done)
    done: AtomicUsize,
    set: AtomicUsize,
}

impl KeptKeys {
    pub fn new(values: Values, filter: Arc<dyn PhysicalExpr>) -> KeptKeys {
        KeptKeys { values, filter, made: OnceLock::new(), looked: AtomicU64::new(0), kept: AtomicU64::new(0), off: AtomicBool::new(false) }
    }

    /// The filter once all its bits are made: None until then, or once it is let go.
    fn bits(&self) -> Option<&Bits> {
        if self.off.load(Relaxed) {
            return None;
        }
        if self.made.get().is_none() && !matches!(DynamicFilterTracking::classify(&self.filter), DynamicFilterTracking::AllComplete) {
            return None; // (its join isn't built)
        }
        let Some(bits) = self.made.get_or_init(|| Bits::new(&self.filter, &self.values).unwrap_or(None)) else { return self.let_go() };
        let parts = bits.parts;
        if bits.done.load(Acquire) < parts {
            for _ in 0..(bits.begun.load(Relaxed) + 1).min(PARTS_A_BATCH) {
                let part = bits.begun.fetch_add(1, Relaxed);
                if part >= parts {
                    break;
                }
                let Ok(set) = bits.make(part, &self.values) else { return self.let_go() };
                bits.set.fetch_add(set, Relaxed);
                bits.done.fetch_add(1, Release);
            }
            if bits.done.load(Acquire) < parts {
                return None;
            }
            if bits.set.load(Relaxed) as f64 > KEPT * self.values.span as f64 {
                return self.let_go();
            }
        }
        Some(bits)
    }

    fn let_go<T>(&self) -> Option<T> {
        self.off.store(true, Relaxed);
        None
    }

    /// The rows of `kept`, of a batch of `rows`, whose key the join may have.
    fn cut(&self, key: &Cell, rows: usize, kept: Kept) -> Kept {
        let Some(bits) = self.bits() else { return kept };
        let kept = match kept {
            Kept::Some(mask) if self.values.way == Way::Rows => Kept::At(mask.set_indices().map(|i| i as u32).collect()),
            Kept::Some(mask) => Kept::of(mask),
            kept => kept,
        };
        let looked = kept.count(rows) as u64;
        let (kept, most) = match self.values.way {
            Way::Bits => (self.among(bits, key, rows, kept), KEPT),
            Way::Rows => match bits.asked(key, &kept) {
                Ok(kept) => (kept, KEPT / 4.0),
                Err(_) => {
                    self.off.store(true, Relaxed);
                    return kept;
                }
            },
        };
        let looked = self.looked.fetch_add(looked, Relaxed) + looked;
        let left = kept.count(rows) as u64;
        let left = self.kept.fetch_add(left, Relaxed) + left;
        if looked >= TRIAL && left as f64 > most * looked as f64 {
            self.off.store(true, Relaxed);
        }
        kept
    }

    /// The rows of `kept` whose key has its bit.
    fn among(&self, bits: &Bits, key: &Cell, rows: usize, kept: Kept) -> Kept {
        let less = match key.from {
            Base::Itself => self.values.least,
            Base::Least(least) => self.values.least.wrapping_sub(least as i64),
            Base::Counts { .. } => return kept, // (no whole number)
        };
        let held = key.array.to_data();
        macro_rules! among { ($held:ty) => { among(&held.buffer::<$held>(0)[..rows], less, &bits.words, held.nulls(), kept) }; }
        match held.data_type() {
            DataType::UInt8 => among!(u8),
            DataType::UInt16 => among!(u16),
            DataType::UInt32 => among!(u32),
            DataType::Int16 => among!(i16),
            DataType::Int32 | DataType::Date32 => among!(i32),
            DataType::Int64 => among!(i64),
            _ => kept,
        }
    }
}

impl Bits {
    /// None for a filter that keeps a NULL key, as one of a join whose NULLs meet may: a NULL has no bit.
    fn new(filter: &Arc<dyn PhysicalExpr>, values: &Values) -> Result<Option<Bits>> {
        let filter = Term::new(snapshot_physical_expr(filter.clone())?)?.narrow;
        let key = Arc::new(Schema::new(vec![Field::new("key", values.of.clone(), true)]));
        let span = if values.way == Way::Bits { values.span } else { 0 };
        let words = (0..span.div_ceil(64)).map(|_| AtomicU64::new(0)).collect();
        let bits = Bits { filter, key, words, parts: span.div_ceil(PART), begun: AtomicUsize::new(0), done: AtomicUsize::new(0), set: AtomicUsize::new(0) };
        Ok(if bits.trues(new_null_array(&values.of, 1))?.value(0) { None } else { Some(bits) })
    }

    /// Which of `keys` the filter keeps.
    fn trues(&self, keys: ArrayRef) -> Result<BooleanBuffer> {
        let rows = keys.len();
        trues(self.filter.evaluate(&RecordBatch::try_new(self.key.clone(), vec![keys])?)?, rows)
    }

    /// The rows of `kept` whose own key the filter keeps.
    fn asked(&self, key: &Cell, kept: &Kept) -> Result<Kept> {
        let mut key = key.clone();
        Ok(match kept {
            Kept::All => Kept::of(self.trues(key.read(None)?)?),
            Kept::At(at) => Kept::At(self.trues(key.read(Some(at))?)?.set_indices().map(|i| at.value(i)).collect()),
            Kept::Some(mask) => Kept::of(mask & &self.trues(key.read(None)?)?),
        })
    }

    /// Makes the bits of one part of the values; how many are set.
    fn make(&self, part: usize, values: &Values) -> Result<usize> {
        let from = part * PART;
        let rows = PART.min(values.span - from);
        let far: ArrayRef = Arc::new(UInt16Array::from_iter_values(0..rows as u16));
        let keys = wide(&far, &values.of, Base::Least(i128::from(values.least) + from as i128))?;
        let set = self.trues(keys)?;
        for (word, bits) in self.words[from / 64..].iter().zip(set.bit_chunks().iter_padded()).take(rows.div_ceil(64)) {
            word.store(bits, Relaxed); // (seen by who reads them through `done`)
        }
        if rows % 64 != 0 {
            self.words[(from + rows) / 64].fetch_or(u64::MAX << (rows % 64), Relaxed); // (past the values: such a key goes up)
        }
        Ok(set.count_set_bits())
    }
}

/// The rows of `kept` whose key, `held` less `less`, has its bit. (A null's slot holds any number.)
fn among<T: ArrowNativeType + Into<i64>>(held: &[T], less: i64, bits: &[AtomicU64], nulls: Option<&NullBuffer>, kept: Kept) -> Kept {
    let has = |i: usize| {
        let at = Into::<i64>::into(held[i]).wrapping_sub(less) as usize;
        bits.get(at / 64).is_none_or(|word| word.load(Relaxed) >> (at % 64) & 1 == 1)
    };
    let all = match kept {
        Kept::At(at) => return Kept::At(at.values().iter().copied().filter(|&i| has(i as usize) && nulls.is_none_or(|n| n.is_valid(i as usize))).collect()),
        Kept::Some(some) => Some(some),
        Kept::All => None,
    };
    let mut mask = BooleanBuffer::collect_bool(held.len(), has);
    for also in [nulls.map(|n| n.inner()), all.as_ref()].into_iter().flatten() {
        mask = &mask & also;
    }
    Kept::of(mask)
}

/// The keys a scan looks up, each with its column's place in the scan's batches.
#[derive(Clone, Debug, Default)]
pub(crate) struct Lookups(pub Vec<(usize, Arc<KeptKeys>)>);

impl Lookups {
    /// The rows of `kept` whose keys the joins above may have.
    pub fn cut(&self, b: &Unread, kept: Kept) -> Kept { self.0.iter().fold(kept, |kept, (c, keys)| keys.cut(&b.cells[*c], b.rows, kept)) }
}

/// Asks the scans of a join's probe side to look its keys up (the module's doc). It runs just before DataFusion's
/// `FilterPushdown(Post)`, whose filters come down to them. As `keys_below::KeysBelow`, not on a spread query's slices as
/// they are planned, and on each step's own plan as it runs.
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

impl PhysicalOptimizerRule for KeysInScan {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        if !config.optimizer.enable_join_dynamic_filter_pushdown || !self.step && crate::optimize::spread(&plan)? {
            return Ok(plan);
        }
        plan.transform_up(|p| {
            // (one that keeps each row of its probe side makes no filter for it: a filter that comes down is another step's)
            let asks = |j: &&HashJoinExec| *j.partition_mode() == PartitionMode::CollectLeft && j.join_type().on_lr_is_preserved().1;
            let Some(j) = p.downcast_ref::<HashJoinExec>().filter(asks) else { return Ok(Transformed::no(p)) };
            let [(_, key)] = j.on() else { return Ok(Transformed::no(p)) };
            let Some(column) = only(key).map(|c| c.index()) else { return Ok(Transformed::no(p)) };
            match asked(j.right(), column, &Asks::of(&p), None)? {
                Some(probe) => Ok(Transformed::yes(replace_children_if_necessary(p.clone(), vec![j.left().clone(), probe])?)),
                None => Ok(Transformed::no(p)),
            }
        })
        .data()
    }

    fn name(&self) -> &str { "keys_in_scan" }

    fn schema_check(&self) -> bool { true }
}

/// The one column whose value alone says what `e` is. (`k + random()` is another each time it is worked out.)
pub(crate) fn only(e: &Arc<dyn PhysicalExpr>) -> Option<Column> {
    let columns = collect_columns(e);
    (columns.len() == 1 && !is_volatile(e)).then(|| columns.into_iter().next()).flatten()
}

/// `plan` with the scans its `column` comes from asked to look up the keys of `join`; None where none is, or where a step
/// between counts its rows (a LIMIT's). `under`: the last filter between. (Which rows go is the filter's say, that
/// DataFusion pushes down as it will: this only tells where one is wanted.)
fn asked<'p>(plan: &'p Arc<dyn ExecutionPlan>, column: usize, join: &Asks, mut under: Option<&'p Arc<dyn ExecutionPlan>>) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if let Some(scan) = crate::unread::asked(plan, column, join, under) {
        return Ok(Some(scan));
    }
    if plan.fetch().is_some() {
        return Ok(None);
    }
    let below = if let Some(p) = plan.downcast_ref::<ProjectionExec>() {
        p.expr().get(column).and_then(|e| only(&e.expr)).map(|c| c.index())
    } else if let Some(f) = plan.downcast_ref::<FilterExec>() {
        under = Some(plan);
        f.projection().as_ref().map_or(Some(column), |p| p.get(column).copied())
    } else if let Some(a) = plan.downcast_ref::<AggregateExec>().filter(|a| a.group_expr().is_single() && a.limit_options().is_none()) {
        a.group_expr().expr().get(column).and_then(|(e, _)| only(e)).map(|c| c.index())
    } else if let Some(j) = plan.downcast_ref::<HashJoinExec>() {
        // (from its probe side alone: the build side is read before the join above has its keys, or without need)
        let at = j.projection.as_ref().map_or(Some(column), |p| p.get(column).copied());
        let probe = match j.join_type() {
            JoinType::Inner => at.and_then(|at| at.checked_sub(j.left().schema().fields().len())),
            JoinType::RightSemi => at,
            _ => None,
        };
        let Some(probe) = probe else { return Ok(None) };
        let Some(right) = asked(j.right(), probe, join, under)? else { return Ok(None) };
        return Ok(Some(replace_children_if_necessary(plan.clone(), vec![j.left().clone(), right])?));
    } else if plan.is::<BufferExec>() || plan.is::<CoalescePartitionsExec>() || plan.is::<RepartitionExec>() || plan.is::<UnionExec>()
        || plan.is::<crate::spmd::ShareExec>() || plan.is::<crate::keys_below::KeysExec>() {
        Some(column)
    } else {
        None
    };
    let Some(below) = below else { return Ok(None) };
    let mut any = false;
    let mut inputs = vec![];
    for c in plan.children() {
        let scan = asked(c, below, join, under)?;
        any |= scan.is_some();
        inputs.push(scan.unwrap_or_else(|| c.clone()));
    }
    any.then(|| replace_children_if_necessary(plan.clone(), inputs)).transpose()
}

#[cfg(all(test, feature = "lake"))]
mod tests {
    use super::*;
    use crate::unread::tests::{held, ran, rows_of, session_of};
    use datafusion::arrow::array::{Date32Array, Decimal128Array, Int16Array, Int32Array, Int64Array, UInt32Array};
    use datafusion::arrow::compute::cast;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{binary, col, lit, DynamicFilterPhysicalExpr};
    use datafusion::physical_plan::displayable;
    use datafusion::prelude::SessionContext;

    /// Every part of the bits made, as batches enough do. (Few values are done with the first.)
    fn ready(keys: KeptKeys) -> KeptKeys {
        while keys.bits().is_none() && !keys.off.load(Relaxed) {}
        keys
    }

    fn picked(kept: Kept, rows: usize) -> Vec<u32> {
        match kept {
            Kept::All => (0..rows as u32).collect(),
            Kept::Some(mask) => mask.set_indices().map(|i| i as u32).collect(),
            Kept::At(at) => at.values().to_vec(),
        }
    }

    /// A join's filter on a key of type `of`, and what the join will say in it, by `rule` of the key.
    fn filter(of: &DataType, rule: impl Fn(Arc<dyn PhysicalExpr>, &Schema) -> Arc<dyn PhysicalExpr>) -> (Arc<DynamicFilterPhysicalExpr>, Arc<dyn PhysicalExpr>) {
        let schema = Schema::new(vec![Field::new("k", of.clone(), true)]);
        let k = datafusion::physical_expr::expressions::cast(col("k", &schema).unwrap(), &schema, DataType::Int64).unwrap();
        let of_join = Arc::new(DynamicFilterPhysicalExpr::new(vec![col("k", &schema).unwrap()], lit(true)));
        (of_join.clone(), rule(k, &schema))
    }

    fn math(a: Arc<dyn PhysicalExpr>, op: Operator, n: i64, schema: &Schema) -> Arc<dyn PhysicalExpr> { binary(a, op, lit(n), schema).unwrap() }

    /// Of each type, held in one, two, four bytes or as it is, with NULLs or none, whole or some rows of it: the rows left are
    /// those whose key the join has. Until it is built, all are.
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
                for nulls in [true, false] {
                    let wide = ints(least, step, nulls);
                    let key = held(match of {
                        DataType::Date32 => cast(&cast(&wide, &DataType::Int32).unwrap(), &DataType::Date32).unwrap(),
                        _ => cast(&wide, &of).unwrap(),
                    });
                    let (join, rule) = filter(&of, |k, s| math(math(k, Operator::Modulo, 5, s), Operator::Eq, 0, s));
                    let keys = KeptKeys::new(Values { column: 0, of: of.clone(), least, span: (step * 4998 + 1) as usize, way: Way::Bits }, join.clone());
                    assert_eq!(picked(keys.cut(&key, 5000, Kept::All), 5000).len(), 5000, "its join isn't built");
                    join.update(rule).unwrap();
                    join.mark_complete();
                    let keys = ready(keys);
                    let known = least + step * 3000;
                    let part = ready(KeptKeys::new(Values { column: 0, of: of.clone(), least, span: (known - least + 1) as usize, way: Way::Bits }, join.clone()));
                    let up: Vec<u32> = (0..5000).filter(|&i| wide.is_valid(i as usize) && (wide.value(i as usize) % 5 == 0 || wide.value(i as usize) > known)).collect();
                    assert_eq!(picked(part.cut(&key, 5000, Kept::All), 5000), up, "{of}: keys past the values known go up");
                    let has = |i: &u32| wide.is_valid(*i as usize) && wide.value(*i as usize) % 5 == 0;
                    let by_row = KeptKeys::new(Values { column: 0, of: of.clone(), least, span: 1, way: Way::Rows }, join.clone());
                    for kept in [|_: &BooleanBuffer, _: &UInt32Array| Kept::All, |s: &BooleanBuffer, _: &UInt32Array| Kept::Some(s.clone()), |_: &BooleanBuffer, f: &UInt32Array| Kept::At(f.clone())] {
                        let expected: Vec<u32> = picked(kept(&some, &few), 5000).into_iter().filter(has).collect();
                        for keys in [&keys, &by_row] {
                            assert_eq!(picked(keys.cut(&key, 5000, kept(&some, &few)), 5000), expected, "{of} from {least} by {step}, held as {}, {:?}", key.array.data_type(), keys.values.way);
                        }
                    }
                }
            }
        }
    }

    /// A filter that keeps most of the values or of the rows, that can't be worked out for a value no row has, or that keeps a
    /// NULL, is let go: every row goes up, as before.
    #[test]
    fn a_filter_not_worth_it_or_not_told_by_the_value_is_let_go() {
        let key = held(Arc::new(Int32Array::from_iter_values((0..8192).map(|i| i % 1000 * 2))));
        let by = |way: Way, rule: &dyn Fn(Arc<dyn PhysicalExpr>, &Schema) -> Arc<dyn PhysicalExpr>, times: usize| {
            let (join, rule) = filter(&DataType::Int32, rule);
            join.update(rule).unwrap();
            join.mark_complete();
            let keys = KeptKeys::new(Values { column: 0, of: DataType::Int32, least: 0, span: 1999, way }, join);
            (0..times).map(|_| keys.cut(&key, 8192, Kept::All).count(8192)).last().unwrap()
        };
        let left = |rule: &dyn Fn(Arc<dyn PhysicalExpr>, &Schema) -> Arc<dyn PhysicalExpr>, times: usize| by(Way::Bits, rule, times);
        assert_eq!(left(&|k, s| math(k, Operator::Lt, 1500, s), 1), 8192, "three values in four");
        assert_eq!(left(&|k, s| math(k, Operator::Lt, 200, s), 9), (0..8192).filter(|i| i % 1000 < 100).count(), "one in ten");
        // (half the values, the even ones, and every row has one)
        let even = |k: Arc<dyn PhysicalExpr>, s: &Schema| math(math(k, Operator::Modulo, 4, s), Operator::NotEq, 1, s);
        assert_eq!(left(&|k, s| binary(even(k.clone(), s), Operator::And, math(math(k, Operator::Modulo, 4, s), Operator::NotEq, 3, s), s).unwrap(), 5), 8192, "every row");
        let fails = |k: Arc<dyn PhysicalExpr>, s: &Schema| math(binary(lit(1000i64), Operator::Divide, math(k, Operator::Minus, 7, s), s).unwrap(), Operator::Gt, 100, s);
        assert_eq!(left(&fails, 1), 8192, "7 is no row's, and 1000 / 0 fails");
        let null = |k: Arc<dyn PhysicalExpr>, s: &Schema| binary(math(k.clone(), Operator::Eq, 4, s), Operator::Or, datafusion::physical_expr::expressions::is_null(k).unwrap(), s).unwrap();
        assert_eq!(left(&null, 1), 8192, "a NULL key is kept");
        // (each row's own key: a third of the rows is too many, a tenth is not, no value but a row's is worked out, and one that fails lets it go)
        let few = (0..8192).filter(|i| i % 1000 < 100).count();
        assert_eq!((by(Way::Rows, &|k, s| math(k, Operator::Lt, 200, s), 9), by(Way::Rows, &null, 1)), (few, 8192));
        assert_eq!(by(Way::Rows, &|k, s| math(k, Operator::Lt, 667, s), 9), 8192, "one in three: more than an eighth");
        assert_eq!(by(Way::Rows, &fails, 1), (0..8192).filter(|i| (1..10).contains(&(i % 1000 * 2 - 7))).count(), "1000 over it, less 7, is over 100");
        let fails = |k: Arc<dyn PhysicalExpr>, s: &Schema| math(binary(lit(1000i64), Operator::Divide, math(k, Operator::Minus, 8, s), s).unwrap(), Operator::Gt, 100, s);
        assert_eq!(by(Way::Rows, &fails, 1), 8192, "8 is a row's");
    }

    /// Of keys of many values, a few parts are worked out before each batch, more each time, and every row goes up till all are.
    /// One that fails lets the filter go, however far it is.
    #[test]
    fn many_values_are_worked_out_a_few_at_a_time() {
        let wide = Int64Array::from_iter_values((0..5000).map(|i| 50 + i * 7919 % 4999 * 120));
        let key = held(Arc::new(wide.clone()));
        let of = |rule: &dyn Fn(Arc<dyn PhysicalExpr>, &Schema) -> Arc<dyn PhysicalExpr>| {
            let (join, rule) = filter(&DataType::Int64, rule);
            join.update(rule).unwrap();
            join.mark_complete();
            KeptKeys::new(Values { column: 0, of: DataType::Int64, least: 100, span: 600_000, way: Way::Bits }, join) // (50 is below them)
        };
        let keys = of(&|k, s| math(math(k, Operator::Modulo, 1000, s), Operator::Eq, 50, s));
        let mut calls = 1;
        while keys.cut(&key, 5000, Kept::All).count(5000) == 5000 {
            assert_eq!(keys.made.get().unwrap().as_ref().unwrap().begun.load(Relaxed), (1 << calls) - 1, "as many again each time");
            calls += 1;
        }
        assert_eq!(calls, 7, "74 parts");
        let up: Vec<u32> = (0..5000).filter(|&i| wide.value(i as usize) % 1000 == 50).collect();
        assert_eq!(picked(keys.cut(&key, 5000, Kept::All), 5000), up);
        let fails = of(&|k, s| math(binary(lit(1000i64), Operator::Divide, math(k, Operator::Minus, 500_001, s), s).unwrap(), Operator::Gt, 100, s));
        assert!((0..9).all(|_| fails.cut(&key, 5000, Kept::All).count(5000) == 5000));
        assert!(fails.off.load(Relaxed));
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
            ("SELECT i, p FROM (SELECT k - 1 AS j, i, p FROM t) x JOIN dim ON dim.k = x.j + 1", true), // (a key worked out)
            ("SELECT i, p FROM (SELECT k + CAST(random() * 0 AS BIGINT) AS j, i, p FROM t) x JOIN dim ON dim.k = x.j", false), // (each time anew)
            ("SELECT x.i, x.p, dim.name FROM (SELECT * FROM t LIMIT 1000000) x JOIN dim USING (k)", false), // (it counts its rows)
            ("SELECT t.i, t.p, dim.name FROM t JOIN dim USING (k) JOIN all_k ON all_k.k = t.k", true),
            ("SELECT t.i, t.p, dim.name FROM t JOIN dim USING (k) JOIN (SELECT k + 183 AS k FROM dim) d ON d.k = t.k", true),
            ("SELECT t.k, t.i, dim.name FROM t JOIN dim USING (k) ORDER BY t.k, t.i LIMIT 10", true),
            ("SELECT x.i, x.p, dim.name FROM (SELECT * FROM t UNION ALL SELECT * FROM t) x JOIN dim USING (k)", true),
            // (a scan under a filter, or under the keys' own step, counts the rows it read, not those it hands up)
            ("SELECT x.i, x.p, dim.name FROM (SELECT * FROM t UNION ALL SELECT * FROM t WHERE i % 2 = 0) x JOIN dim USING (k)", false),
            ("SELECT t.i, t.p FROM t JOIN dim USING (k) JOIN far ON far.s = t.s", true),
            // (a key of as many values as rows: each row's own is looked up)
            ("SELECT t.k, t.p, few_i.name FROM t JOIN few_i USING (i)", true),
            ("SELECT t.p, few_i.name FROM t JOIN few_i USING (i) JOIN dim USING (k)", true),
            ("SELECT count(*) FROM t JOIN few_i USING (i)", false), // (nothing else to read)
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

    /// Under a filter, the scan's rows are counted as read, and only those the filter keeps are looked up. (Under one of many
    /// terms the join's keys come first, looked up a row at a time: `keys_below`.)
    #[tokio::test]
    async fn a_filter_over_the_scan_comes_first() {
        let (with, without) = (session(true), session(false));
        for (sql, less) in [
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
}
