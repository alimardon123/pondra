//! A partial aggregate's groups found with a table of its own while they are few and their keys short. DataFusion finds
//! the group of a row of two or more keys column by column (a hash of each, a probe, then each column compared in a
//! pass of its own), and of one string key by its bytes: TPC-H q1's `GROUP BY l_returnflag, l_linestatus` took
//! 14.6 ns a row at SF10, a third of the query. Here a row's key is one 128-bit word a column, read once: a
//! fixed-width value's bits, a text's word (`Texts`), NULL a word no value has; and its group is found with one hash and
//! one probe of a table that stays in cache.
//!
//! The answer is the same: the same accumulators, made as DataFusion makes them, take the same rows, arguments and
//! filters, and the output is the partial aggregate's (its group columns, then each accumulator's state). Past `most`
//! groups, once more than half of `most / 2` or more rows began a group of their own (a sign of many), at a batch whose
//! longer texts are too much to keep or whose groups aren't known to be few for the rows, or where the memory pool
//! refuses the table's growth, the groups so far go up as they are and the rest of the input, that batch first, goes to
//! DataFusion's own partial aggregate: a partial aggregate may send a group up more than once (DataFusion's does when
//! memory runs short), and the final one merges them.
//!
//! While nearly every row is a group of its own (`Alone`), none is grouped here at all: each goes up as the state its
//! values alone make, as DataFusion's partial aggregate sends them up after its first 100,000 rows. TPC-DS q97 grouped
//! 840,000 sales by customer and item, no two of them alike, and then did it again.
//!
//! Where most rows follow one of their group, as a log's do, a visitor at a time (`runs.rs` in our copy of DataFusion), it is the
//! runs that are looked at so, and a run goes up as one row: the state its rows make. ClickBench's 4 million rows are of 890,000
//! users in 910,000 runs, which each partition held in a table and handed on nearly whole.
//!
//! `FewGroups` has each partial aggregate of one grouping set run so, of input in no order, with no limit, no dynamic
//! filter and no DISTINCT or ordered aggregate, whose keys are of the types `Kind` takes; last of the physical rules. The
//! groups of one fixed-width key DataFusion finds about as fast: past the rows or runs that are groups of their own it has
//! them all. To everything that looks at a plan it stays the partial aggregate it was (`shown`).

use datafusion::arrow::array::{Array, ArrayData, ArrayRef, AsArray, BooleanArray, RecordBatch};
use datafusion::arrow::buffer::{BooleanBuffer, MutableBuffer, NullBuffer};
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::arrow::util::bit_util::get_bit;
use datafusion::common::config::ConfigOptions;
use datafusion::common::hash_utils::{create_hashes, RandomState};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{internal_err, Result};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{EmitTo, Expr, ExprSchemable, GroupsAccumulator, LogicalPlan};
use datafusion::physical_expr::aggregate::AggregateFunctionExpr;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::aggregates::group_values::runs::{first_rows, run_numbers, RunStarts};
use datafusion::physical_plan::aggregates::{aggregate_expressions, create_group_accumulator, evaluate_group_by, AggregateExec, AggregateMode};
use datafusion::physical_plan::metrics::{BaselineMetrics, Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet, RecordOutput};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, InputOrderMode, PhysicalExpr, PlanProperties, ReplaceChildrenOptions,
    SendableRecordBatchStream,
};
use crate::batch_sums::{BatchSums, Gives};
use crate::places::Places;
use crate::shown::{Runs, ShownExec};
use crate::texts::{self, views, Texts};
use futures::stream::BoxStream;
use futures::{Stream, StreamExt, TryStreamExt};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

/// Groups a partial aggregate keeps in its own table before it hands the rest of its input on: past them the table
/// no longer stays in cache, and DataFusion's finds a group as fast.
pub const MOST: usize = 1 << 13;
/// Where the rows' groups are found by their keys' places (`Places`), without the table, as many more are kept as there are times
/// this many rows for.
const ROWS_A_GROUP: usize = 16;

/// How a key column's values become words.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Kind {
    /// A value of this many bytes (an integer, a date, a time, a timestamp, a duration, a DECIMAL of up to 38 digits).
    Fixed(usize),
    Bool,
    /// Strings or bytes as views.
    View,
}

impl Kind {
    fn of(t: &DataType) -> Option<Kind> {
        use DataType::*;
        Some(match t {
            Int8 | UInt8 => Kind::Fixed(1),
            Int16 | UInt16 => Kind::Fixed(2),
            Int32 | UInt32 | Date32 | Time32(_) => Kind::Fixed(4),
            Int64 | UInt64 | Date64 | Time64(_) | Timestamp(_, _) | Duration(_) => Kind::Fixed(8),
            Decimal128(_, _) => Kind::Fixed(16),
            Boolean => Kind::Bool,
            Utf8View | BinaryView => Kind::View,
            _ => return None,
        })
    }

    /// The word of a NULL, which no value's word is: a fixed value fills at most 64 bits, or 127 for a DECIMAL (its 38
    /// digits are less than 2^127, so it is never i128::MIN); a string's view has its length, at most 12, in its low
    /// 32 bits.
    fn null(self) -> u128 {
        match self {
            Kind::Fixed(16) => 1 << 127,
            Kind::Fixed(_) => 1 << 64,
            Kind::Bool => 2,
            Kind::View => texts::NULL,
        }
    }

    /// Whether its values may lie close together (`Places`).
    fn near(&self) -> bool { *self != Kind::Fixed(16) }

    /// The word of one row of a column.
    fn word(self, column: &ArrayData, row: usize) -> u128 {
        let (buffer, at) = (&column.buffers()[0], column.offset() + row);
        match self {
            _ if column.is_null(row) => self.null(),
            Kind::Bool => get_bit(buffer, at) as u128,
            Kind::Fixed(1) => buffer.as_slice()[at] as u128,
            Kind::Fixed(2) => buffer.typed_data::<u16>()[at] as u128,
            Kind::Fixed(4) => buffer.typed_data::<u32>()[at] as u128,
            Kind::Fixed(8) => buffer.typed_data::<u64>()[at] as u128,
            Kind::Fixed(_) | Kind::View => buffer.typed_data::<u128>()[at],
        }
    }
}

/// Whether `keys` are whole numbers all, by whose places the groups of `plan`'s rows may be found (`Places`).
pub(crate) fn by_places(plan: &LogicalPlan, keys: &[Expr]) -> bool {
    keys.iter().all(|k| k.get_type(plan.schema()).is_ok_and(|t| matches!(Kind::of(&t), Some(Kind::Fixed(1..=8)))))
}

/// How many rows `plan` gives, by the tables' counts, where they are many and their few groups by `keys` are found by their places.
/// Each of `parts` cores makes the groups of its own rows, so each needs the rows: TPC-DS q62's 144,000 rows of 3,000 groups were
/// quicker joined first (22 ms, 23 grouped first), its 720,000 of 4,800 grouped first (50 ms, 43).
pub(crate) fn near(plan: &LogicalPlan, keys: &[Expr], parts: usize) -> Option<u64> {
    if !by_places(plan, keys) {
        return None;
    }
    let all = crate::optimize::weighed(plan)?;
    let groups = all.groups(keys)?;
    (groups <= MOST as u64 && all.rows >= MANY.max(groups * (ROWS_A_GROUP * parts) as u64)).then_some(all.rows)
}

/// The rows that are worth a plan of their own, at least.
pub(crate) const MANY: u64 = 100_000;

/// The groups' keys, a word a key column each, and an open-addressed table of their numbers.
struct Table {
    keys: Vec<u128>,
    hashes: Vec<u64>,
    slots: Vec<u32>,
    bits: u32,
}

const EMPTY: u32 = u32::MAX;

impl Table {
    fn new() -> Self {
        Table { keys: vec![], hashes: vec![], slots: vec![EMPTY; 64], bits: 6 }
    }

    fn len(&self) -> usize {
        self.hashes.len()
    }

    fn size(&self) -> usize {
        self.keys.capacity() * 16 + self.hashes.capacity() * 8 + self.slots.capacity() * 4
    }

    #[inline(always)]
    fn hash(key: &[u128]) -> u64 {
        let mut h = 0u64;
        for w in key {
            h = (h.rotate_left(5) ^ *w as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
            h = (h.rotate_left(5) ^ (*w >> 64) as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        }
        h
    }

    /// Each row's group, numbered as they first come: its key is a word from each of `keys`.
    fn assign(&mut self, keys: &[Src], rows: usize, groups: &mut Vec<usize>) {
        groups.clear();
        match keys.len() {
            1 => self.assign_k::<1>(keys, rows, groups),
            2 => self.assign_k::<2>(keys, rows, groups),
            3 => self.assign_k::<3>(keys, rows, groups),
            4 => self.assign_k::<4>(keys, rows, groups),
            k => {
                let mut key = vec![0u128; k];
                for r in 0..rows {
                    key.iter_mut().zip(keys).for_each(|(w, c)| *w = c.word(r));
                    groups.push(self.find(&key) as usize);
                }
            }
        }
    }

    fn assign_k<const K: usize>(&mut self, keys: &[Src], rows: usize, groups: &mut Vec<usize>) {
        let keys: &[Src; K] = keys.try_into().expect("K columns");
        for r in 0..rows {
            let key: [u128; K] = std::array::from_fn(|j| keys[j].word(r));
            groups.push(self.find(&key) as usize);
        }
    }

    #[inline(always)]
    fn find(&mut self, key: &[u128]) -> u32 {
        let h = Self::hash(key);
        let mask = (1usize << self.bits) - 1;
        let mut i = (h >> (64 - self.bits)) as usize;
        loop {
            let s = self.slots[i];
            if s == EMPTY {
                return self.insert(i, h, key);
            }
            let at = s as usize;
            let mut same = self.hashes[at] == h;
            for (a, b) in self.keys[at * key.len()..(at + 1) * key.len()].iter().zip(key) {
                same &= a == b;
            }
            if same {
                return s;
            }
            i = (i + 1) & mask;
        }
    }

    #[cold]
    #[inline(never)]
    fn insert(&mut self, i: usize, h: u64, key: &[u128]) -> u32 {
        let g = self.hashes.len() as u32;
        self.keys.extend_from_slice(key);
        self.hashes.push(h);
        self.slots[i] = g;
        if self.hashes.len() * 2 > self.slots.len() {
            self.bits += 1;
            self.slots = vec![EMPTY; 1 << self.bits];
            let mask = (1usize << self.bits) - 1;
            for (g, h) in self.hashes.iter().enumerate() {
                let mut i = (h >> (64 - self.bits)) as usize;
                while self.slots[i] != EMPTY {
                    i = (i + 1) & mask;
                }
                self.slots[i] = g as u32;
            }
        }
        g
    }
}

/// Where one batch's words of a key column come from: its values as they are (a view of 12 bytes or fewer is the
/// text's word as it stands), or words worked out for it (where it has NULLs or longer texts).
enum Src<'a> {
    U8(&'a [u8]),
    U16(&'a [u16]),
    U32(&'a [u32]),
    U64(&'a [u64]),
    I128(&'a [i128]),
    Bool(BooleanBuffer),
    Words(&'a [u128]),
}

impl Src<'_> {
    #[inline(always)]
    fn word(&self, r: usize) -> u128 {
        match self {
            Src::U8(v) => v[r] as u128,
            Src::U16(v) => v[r] as u128,
            Src::U32(v) => v[r] as u128,
            Src::U64(v) => v[r] as u128,
            Src::I128(v) => v[r] as u128,
            Src::Bool(v) => v.value(r) as u128,
            Src::Words(v) => v[r],
        }
    }
}

/// An aggregate's accumulator, its arguments and its FILTER, as DataFusion's partial aggregate has them.
struct Acc {
    args: Vec<Arc<dyn PhysicalExpr>>,
    filter: Option<Arc<dyn PhysicalExpr>>,
    groups: Box<dyn GroupsAccumulator>,
}

impl Acc {
    /// Its arguments over the rows of `batch`, and which of them its FILTER takes.
    fn given(&self, batch: &RecordBatch) -> Result<(Vec<ArrayRef>, Option<ArrayRef>)> {
        let over = |e: &Arc<dyn PhysicalExpr>| e.evaluate(batch).and_then(|v| v.into_array(batch.num_rows()));
        Ok((self.args.iter().map(over).collect::<Result<_>>()?, self.filter.as_ref().map(over).transpose()?))
    }
}

/// How many rows the tables' counts expect `plan` to give, in one partition or all.
fn counted(counts: &StatisticsContext, plan: &Arc<dyn ExecutionPlan>, partition: Option<usize>) -> Option<usize> { counts.compute(plan.as_ref(), &StatisticsArgs::new().with_partition(partition)).ok()?.num_rows.get_value().copied() }

/// Whether the tables' counts say that the groups of `grouped` are few for the rows that each partition gets.
fn known_few(grouped: &Arc<dyn ExecutionPlan>) -> bool {
    let (counts, input) = (StatisticsContext::new(), grouped.children()[0]);
    let parts = input.properties().partitioning.partition_count().max(1);
    counted(&counts, grouped, None).zip(counted(&counts, input, None)).is_some_and(|(groups, rows)| groups <= rows / parts / ROWS_A_GROUP)
}

/// Whether nearly every row met so far is a group of its own, so that to group them here would be work for nothing. The rows of
/// some keys are counted, of all at first and of half as many each time they are more than `KEYS`, whatever batch they come in:
/// thousands of groups that come round again and again (each device's reading, minute by minute) look like rows of their own in
/// any one batch.
#[derive(Default)]
struct Alone {
    /// The keys counted, by their hashes, with how many rows each has, and those rows in all.
    met: HashMap<u64, usize>,
    rows: usize,
    /// They are those whose hash begins with so many zeros.
    zeros: u32,
    runs: RunStarts,
}

impl Alone {
    const KEYS: usize = 1024;
    /// The rows of the first batch looked at before the others: that they are of a few groups costs little to see. (Of a later batch the
    /// rows close together say little: the keys counted so far say more.)
    const FIRST: usize = 256;

    /// Whether they still are, with the rows whose key columns are `keys`.
    fn still(&mut self, keys: &[ArrayRef]) -> Result<bool> {
        let hashed = |keys: &[ArrayRef]| -> Result<Vec<u64>> {
            let mut hashes = vec![0; keys.first().map_or(0, |k| k.len())];
            create_hashes(keys, &RandomState::with_seed(97), &mut hashes)?;
            Ok(hashes)
        };
        if self.rows == 0 {
            let first: Vec<ArrayRef> = keys.iter().map(|k| k.slice(0, k.len().min(Self::FIRST))).collect();
            let mut first = hashed(&first)?;
            let rows = first.len();
            first.sort_unstable();
            first.dedup();
            if first.len() * 10 < rows * 9 {
                return Ok(false);
            }
        }
        for hash in hashed(keys)? {
            if hash.leading_zeros() < self.zeros {
                continue;
            }
            *self.met.entry(hash).or_default() += 1;
            self.rows += 1;
            if self.met.len() > Self::KEYS {
                self.zeros += 1;
                self.met.retain(|hash, _| hash.leading_zeros() >= self.zeros);
                self.rows = self.met.values().sum();
            }
        }
        Ok(self.met.len() * 10 >= self.rows * 8)
    }
}

/// One partition's run: its groups' keys and the accumulators.
struct Run {
    shown: Arc<dyn ExecutionPlan>,
    kinds: Vec<Kind>,
    table: Table,
    places: Option<Places>, // (before the table, while the keys lie close together)
    accs: Vec<Acc>,
    sums: Option<BatchSums>,
    /// Each key column's texts, and its words where they are worked out (`Src::Words`).
    texts: Vec<Texts>,
    /// Whether longer texts are kept: where the tables' counts say that their groups are few for the rows that come. Where they are
    /// many, or unknown, finding a few thousand of them first is work twice (TPC-DS q57 was 4% slower).
    named: Arc<OnceLock<bool>>,
    worked: Vec<Vec<u128>>,
    groups: Vec<usize>,
    memory: MemoryReservation,
    baseline: BaselineMetrics,
}

impl Run {
    fn size(&self) -> usize {
        self.table.size() + self.places.as_ref().map_or(0, Places::size) + self.texts.iter().map(Texts::size).sum::<usize>() + self.accs.iter().map(|a| a.groups.size()).sum::<usize>()
    }

    /// The rows' key columns.
    fn keys(&self, batch: &RecordBatch) -> Result<Vec<ArrayRef>> {
        let Some(agg) = self.shown.downcast_ref::<AggregateExec>() else { return internal_err!("few groups of no aggregate") };
        match evaluate_group_by(agg.group_expr(), batch)?.into_iter().next() {
            Some(keys) => Ok(keys),
            None => internal_err!("a partial aggregate with no grouping set"),
        }
    }

    /// The rows of `batch`, or its runs, as they go up where each is a group: its keys, and the state its values alone make of each
    /// aggregate. None where they are not (`Alone`).
    fn alone(&mut self, batch: &RecordBatch, so_far: &mut Alone) -> Result<Option<RecordBatch>> {
        let mut columns = self.keys(batch)?;
        let starts = so_far.runs.of(&columns);
        if let Some(starts) = &starts {
            columns = first_rows(starts, &columns)?;
            self.groups.clear();
            self.groups.extend(run_numbers(starts));
        }
        if !so_far.still(&columns)? {
            return Ok(None);
        }
        let groups = columns[0].len();
        for acc in &mut self.accs {
            let (args, filter) = acc.given(batch)?;
            let filter = filter.as_ref().map(|f| f.as_boolean());
            columns.extend(match starts {
                Some(_) => {
                    acc.groups.update_batch(&args, &self.groups, filter, groups)?;
                    acc.groups.state(EmitTo::All)?
                }
                None => acc.groups.convert_to_state(&args, filter)?,
            });
        }
        Ok(Some(RecordBatch::try_new(self.shown.schema(), columns)?))
    }

    /// One batch's rows into their groups and the accumulators; false, with nothing taken, where a key's texts are too much to keep.
    fn take(&mut self, batch: &RecordBatch) -> Result<bool> {
        let rows = batch.num_rows();
        let keys = self.keys(batch)?;
        let named = || *self.named.get_or_init(|| known_few(&self.shown));
        let words = |(((key, kind), texts), worked): (((&ArrayRef, &Kind), &mut Texts), &mut Vec<u128>)| if *kind == Kind::View { texts.words(key, worked, named) } else { Some(true) };
        let plain: Option<Vec<bool>> = keys.iter().zip(&self.kinds).zip(&mut self.texts).zip(&mut self.worked).map(words).collect();
        let Some(plain) = plain else { return Ok(false) };
        if !self.placed(&keys, &plain) {
            self.assigned(&keys, plain, rows);
        }
        let total = self.table.len();
        let given = self.sums.as_ref().map(|sums| sums.given(batch, &self.groups, total)).transpose()?.flatten();
        let (met, mut gives) = given.unwrap_or_default();
        gives.resize_with(self.accs.len(), || None);
        for (acc, gives) in self.accs.iter_mut().zip(gives) {
            match gives {
                Some(Gives::State(state)) => acc.groups.merge_batch(&state, &met, total)?,
                Some(Gives::Rows(x)) => acc.groups.update_batch(&[x], &self.groups, None, total)?,
                None => {
                    let (args, filter) = acc.given(batch)?;
                    acc.groups.update_batch(&args, &self.groups, filter.as_ref().map(|f| f.as_boolean()), total)?;
                }
            }
        }
        Ok(true)
    }

    /// The rows' groups by their keys' places; false where the keys don't lie close together (`Places`). A text column's words are its
    /// views where it is `plain`, else worked out.
    fn placed(&mut self, keys: &[ArrayRef], plain: &[bool]) -> bool {
        let Some(places) = &mut self.places else { return false };
        let data: Vec<ArrayData> = keys.iter().map(|c| c.to_data()).collect();
        let (table, kinds) = (&mut self.table, &self.kinds);
        let texts: Vec<Option<&[u128]>> = (0..keys.len()).map(|j| (kinds[j] == Kind::View).then(|| if plain[j] { views(&keys[j]) } else { &self.worked[j][..] })).collect();
        let found = |row: usize| table.find(&(0..data.len()).map(|j| texts[j].map_or_else(|| kinds[j].word(&data[j], row), |words| words[row])).collect::<Vec<_>>());
        let placed = places.groups(keys, &texts, found, &mut self.groups);
        if !placed {
            self.places = None;
        }
        placed
    }

    /// The rows' groups by the table, each row's key hashed.
    fn assigned(&mut self, keys: &[ArrayRef], mut plain: Vec<bool>, rows: usize) {
        for (j, key) in keys.iter().enumerate() {
            plain[j] = plain[j] && self.work(j, key);
        }
        let data: Vec<ArrayData> = keys.iter().map(|c| c.to_data()).collect();
        let srcs: Vec<Src> = (0..keys.len())
            .map(|j| {
                let (d, at) = (&data[j], data[j].offset());
                match (plain[j], self.kinds[j]) {
                    (false, _) => Src::Words(&self.worked[j][..rows]),
                    (true, Kind::Fixed(1)) => Src::U8(&d.buffers()[0].typed_data::<u8>()[at..at + rows]),
                    (true, Kind::Fixed(2)) => Src::U16(&d.buffers()[0].typed_data::<u16>()[at..at + rows]),
                    (true, Kind::Fixed(4)) => Src::U32(&d.buffers()[0].typed_data::<u32>()[at..at + rows]),
                    (true, Kind::Fixed(8)) => Src::U64(&d.buffers()[0].typed_data::<u64>()[at..at + rows]),
                    (true, Kind::Fixed(_)) => Src::I128(&d.buffers()[0].typed_data::<i128>()[at..at + rows]),
                    (true, Kind::Bool) => Src::Bool(BooleanBuffer::new(d.buffers()[0].clone(), at, rows)),
                    (true, Kind::View) => Src::Words(views(&keys[j])),
                }
            })
            .collect();
        self.table.assign(&srcs, rows, &mut self.groups);
    }

    /// Whether the values of key column `j` are its words as they stand (it has no NULLs); otherwise its words worked out into
    /// `worked[j]`. (One of texts has them from `Texts` by now.)
    fn work(&mut self, j: usize, column: &ArrayRef) -> bool {
        let kind = self.kinds[j];
        let Some(nulls) = column.logical_nulls().filter(|n| n.null_count() > 0 && kind != Kind::View) else { return true };
        let words = &mut self.worked[j];
        words.clear();
        match kind {
            Kind::Fixed(width) => {
                let data = column.to_data();
                let values = &data.buffers()[0].as_slice()[data.offset() * width..];
                match width {
                    1 => words.extend(values.iter().take(column.len()).map(|v| *v as u128)),
                    2 => words.extend(values.chunks_exact(2).take(column.len()).map(|v| u16::from_le_bytes([v[0], v[1]]) as u128)),
                    4 => words.extend(values.chunks_exact(4).take(column.len()).map(|v| u32::from_le_bytes(v.try_into().expect("4")) as u128)),
                    8 => words.extend(values.chunks_exact(8).take(column.len()).map(|v| u64::from_le_bytes(v.try_into().expect("8")) as u128)),
                    _ => words.extend(values.chunks_exact(16).take(column.len()).map(|v| u128::from_le_bytes(v.try_into().expect("16")))),
                }
            }
            Kind::Bool => words.extend(column.as_boolean().values().iter().map(|b| b as u128)),
            Kind::View => unreachable!("a text's word is `Texts`'"),
        }
        let null = kind.null();
        nulls.iter().zip(words.iter_mut()).filter(|(valid, _)| !valid).for_each(|(_, w)| *w = null);
        false
    }

    /// The groups' key columns and accumulators' states, `size` rows a batch.
    fn emit(&mut self, schema: &SchemaRef, size: usize) -> Result<Vec<RecordBatch>> {
        let n = self.table.len();
        if n == 0 {
            return Ok(vec![]);
        }
        let k = self.kinds.len();
        let mut columns = Vec::with_capacity(schema.fields().len());
        for (j, kind) in self.kinds.iter().enumerate() {
            let words: Vec<u128> = (0..n).map(|g| self.table.keys[g * k + j]).collect();
            let t = schema.field(j).data_type();
            columns.push(if *kind == Kind::View { std::mem::take(&mut self.texts[j]).column(words, t)? } else { column(*kind, t, &words)? });
        }
        for acc in &mut self.accs {
            columns.extend(acc.groups.state(EmitTo::All)?);
        }
        let batch = RecordBatch::try_new(schema.clone(), columns)?;
        let size = size.max(1);
        Ok((0..n).step_by(size).map(|o| batch.slice(o, size.min(n - o))).collect())
    }

    /// What goes up: the groups, and then `rest`, what the aggregate made of the rows left.
    fn out(mut self, schema: &SchemaRef, size: usize, rest: Option<SendableRecordBatchStream>) -> Result<impl Stream<Item = Result<RecordBatch>>> {
        let groups = self.emit(schema, size)?;
        let Run { memory, baseline, .. } = self;
        let up = move |batch: RecordBatch| {
            let _held = &memory; // (till the last of them is read)
            Ok(batch.record_output(&baseline))
        };
        Ok(futures::stream::iter(groups.into_iter().map(up)).chain(futures::stream::iter(rest).flatten()))
    }
}

/// A key column of the groups from their words, of the type `t` the aggregate gives it; one of texts is `Texts::column`'s.
fn column(kind: Kind, t: &DataType, words: &[u128]) -> Result<ArrayRef> {
    let null = kind.null();
    let nulls = words.iter().any(|w| *w == null).then(|| NullBuffer::from_iter(words.iter().map(|w| *w != null)));
    Ok(match kind {
        Kind::Fixed(width) => {
            let mut values = MutableBuffer::new(words.len() * width);
            words.iter().for_each(|w| values.extend_from_slice(&(if *w == null { 0 } else { *w }).to_le_bytes()[..width]));
            datafusion::arrow::array::make_array(ArrayData::try_new(t.clone(), words.len(), nulls.map(|n| n.into_inner().into_inner()), 0, vec![values.into()], vec![])?)
        }
        Kind::Bool => Arc::new(BooleanArray::from_iter(words.iter().map(|w| (*w != null).then_some(*w == 1)))),
        Kind::View => return internal_err!("texts are their words' (`Texts`)"),
    })
}

/// The input left once a run hands on: a step of DataFusion's (a partial aggregate, `first_rows`' sort) reads it as its child.
pub(crate) struct Rest {
    rows: Mutex<Option<SendableRecordBatchStream>>,
    properties: Arc<PlanProperties>,
}

impl Rest {
    /// `rows` as a plan of one partition.
    pub(crate) fn over(rows: SendableRecordBatchStream) -> Arc<dyn ExecutionPlan> {
        let same = datafusion::physical_expr::EquivalenceProperties::new(rows.schema());
        let properties = PlanProperties::new(same, datafusion::physical_plan::Partitioning::UnknownPartitioning(1), EmissionType::Incremental, Boundedness::Bounded);
        Arc::new(Rest { rows: Mutex::new(Some(rows)), properties: Arc::new(properties) })
    }
}

/// `plan` over `rows` as its input.
pub(crate) fn over_rows(plan: &Arc<dyn ExecutionPlan>, rows: SendableRecordBatchStream) -> Result<Arc<dyn ExecutionPlan>> {
    let rest = Arc::new(Rest { rows: Mutex::new(Some(rows)), properties: plan.children()[0].properties().clone() });
    plan.clone().replace_children(vec![rest], ReplaceChildrenOptions::new(ChildrenPropertiesMode::Keep))
}

impl std::fmt::Debug for Rest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Rest")
    }
}

impl DisplayAs for Rest {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "Rest")
    }
}

impl ExecutionPlan for Rest {
    fn name(&self) -> &str {
        "Rest"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn apply_expressions(&self, _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(self: Arc<Self>, _: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(&self, _: usize, _: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        match self.rows.lock().expect("rows").take() {
            Some(rows) => Ok(rows),
            None => internal_err!("a few groups' rest of rows read twice"),
        }
    }
}

/// How a partial aggregate runs whose groups are found with a table of its own while they are few (the module's doc).
#[derive(Debug)]
pub(crate) struct Few {
    kinds: Vec<Kind>,
    most: usize,
    named: Arc<OnceLock<bool>>, // (`Run::named`, asked once for all partitions)
    metrics: ExecutionPlanMetricsSet,
    /// The aggregates each partition handed its rows on to, so what they did shows with what this did.
    handed: Arc<Mutex<Vec<Arc<dyn ExecutionPlan>>>>,
}

impl Few {
    /// `plan` (a partial `AggregateExec` the module's doc names) with groups found here while there are `most` or
    /// fewer (none by a number alone: DataFusion's finds those as fast); None for any other plan.
    pub(crate) fn of(plan: &Arc<dyn ExecutionPlan>, most: usize) -> Result<Option<Few>> {
        let Some(a) = plan.downcast_ref::<AggregateExec>() else { return Ok(None) };
        let g = a.group_expr();
        if *a.mode() != AggregateMode::Partial
            || !g.is_single()
            || g.expr().is_empty()
            || a.limit_options().is_some()
            || !a.dynamic_expressions_produced().is_empty()
            || *a.input_order_mode() != InputOrderMode::Linear
            || a.aggr_expr().iter().any(|e| e.is_distinct() || !e.order_bys().is_empty())
        {
            return Ok(None);
        }
        let schema = g.group_schema(&a.input_schema())?;
        let Some(kinds) = schema.fields().iter().map(|f| Kind::of(f.data_type())).collect::<Option<Vec<_>>>() else { return Ok(None) };
        let most = if kinds.len() > 1 || kinds == [Kind::View] { most } else { 0 };
        Ok(Some(Few { kinds, most, named: Default::default(), metrics: ExecutionPlanMetricsSet::new(), handed: Default::default() }))
    }

    fn run(&self, shown: &Arc<dyn ExecutionPlan>, partition: usize, ctx: &Arc<TaskContext>) -> Result<Run> {
        let Some(a) = shown.downcast_ref::<AggregateExec>() else { return internal_err!("few groups of no aggregate") };
        let args = aggregate_expressions(a.aggr_expr(), a.mode(), a.group_expr().num_group_exprs())?;
        let accs = a
            .aggr_expr()
            .iter()
            .zip(args)
            .zip(a.filter_expr())
            .map(|((e, args), filter)| Ok(Acc { args, filter: filter.clone(), groups: create_group_accumulator(e)? }))
            .collect::<Result<Vec<_>>>()?;
        let sums = BatchSums::of(a.aggr_expr().iter().zip(&accs).map(|(e, acc)| (&**e, &acc.args[..], acc.filter.is_some())), &a.input().schema())?;
        let most = self.most;
        let input = a.input().clone();
        let worth = move || (counted(&StatisticsContext::new(), &input, Some(partition)).unwrap_or(0) / ROWS_A_GROUP).max(most);
        let near = self.kinds.iter().all(Kind::near).then(|| Places::new(self.kinds.len(), worth));
        Ok(Run {
            shown: shown.clone(),
            kinds: self.kinds.clone(),
            table: Table::new(),
            places: near,
            accs,
            sums,
            texts: self.kinds.iter().map(|_| Texts::default()).collect(),
            named: self.named.clone(),
            worked: self.kinds.iter().map(|_| vec![]).collect(),
            groups: vec![],
            memory: MemoryConsumer::new(format!("FewGroups[{partition}]")).register(ctx.memory_pool()),
            baseline: BaselineMetrics::new(&self.metrics, partition),
        })
    }
}

/// One partition on its way.
struct Going {
    input: SendableRecordBatchStream,
    run: Run,
    /// While nearly every row is a group of its own.
    alone: Option<Alone>,
    most: usize,
    passed: Count,
    groups: Count,
    handed_on: Count,
    handed: Arc<Mutex<Vec<Arc<dyn ExecutionPlan>>>>,
}

impl Going {
    /// What goes up next, and what is left after it: a batch whose rows are groups of their own, as it came; else the groups of
    /// all the rows left.
    async fn next(mut self, partition: usize, ctx: Arc<TaskContext>) -> Result<(BoxStream<'static, Result<RecordBatch>>, Option<Going>)> {
        let elapsed = self.run.baseline.elapsed_compute().clone();
        let mut next = loop {
            match self.input.next().await.transpose()? {
                Some(none) if none.num_rows() == 0 => {}
                next => break next,
            }
        };
        if let Some((batch, alone)) = next.as_ref().zip(self.alone.as_mut()) {
            let _timer = elapsed.timer();
            if let Some(up) = self.run.alone(batch, alone)? {
                self.passed.add(up.num_rows());
                let up = up.record_output(&self.run.baseline);
                return Ok((futures::stream::iter([Ok(up)]).boxed(), Some(self)));
            }
        }
        let Going { mut input, mut run, most, .. } = self;
        let (plan, mut seen, mut rest) = (run.shown.clone(), 0, None);
        while let Some(batch) = next {
            let timer = elapsed.timer();
            let took = most > 0 && run.take(&batch)?;
            seen += batch.num_rows();
            // (past `most` groups, or a sign there will be: once half as many rows have come, more than half of them
            // began a group of their own, so TPC-DS q01's customers by store go on after a batch, not after two)
            let past = |most: usize| run.table.len() > most || seen >= most / 2 && run.table.len() * 2 > seen;
            let many = past(most) && run.places.as_ref().is_none_or(|p| p.len() > p.most() && past(p.most()));
            let over = !took || many || run.memory.try_resize(run.size()).is_err();
            timer.done();
            if over {
                self.handed_on.add(1);
                let left = if took { None } else { Some(Ok(batch)) };
                let rows = Box::pin(RecordBatchStreamAdapter::new(input.schema(), futures::stream::iter(left).chain(input)));
                let on = over_rows(&plan, rows)?;
                self.handed.lock().unwrap().push(on.clone());
                rest = Some(on.execute(partition, ctx.clone())?);
                break;
            }
            next = input.next().await.transpose()?;
        }
        self.groups.add(run.table.len());
        Ok((run.out(&plan.schema(), ctx.session_config().batch_size(), rest)?.boxed(), None))
    }
}

impl Runs for Few {
    fn again(&self, plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn Runs>>> { Ok(Few::of(plan, self.most)?.map(|f| Arc::new(f) as _)) }

    fn execute(&self, shown: &Arc<dyn ExecutionPlan>, partition: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let going = Going {
            input: shown.children()[0].execute(partition, ctx.clone())?,
            run: self.run(shown, partition, &ctx)?,
            // (a session may ask that all rows are grouped first, however many groups they are)
            alone: (ctx.session_config().options().execution.skip_partial_aggregation_probe_ratio_threshold < 1.0).then(Alone::default),
            most: self.most,
            passed: MetricBuilder::new(&self.metrics).counter("alone", partition),
            groups: MetricBuilder::new(&self.metrics).counter("groups", partition),
            handed_on: MetricBuilder::new(&self.metrics).counter("handed_on", partition),
            handed: self.handed.clone(),
        };
        let out = futures::stream::try_unfold(Some(going), move |going| {
            let ctx = ctx.clone();
            async move {
                match going {
                    Some(going) => going.next(partition, ctx).await.map(Some),
                    None => Ok(None),
                }
            }
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(shown.schema(), out.try_flatten())))
    }

    /// Its own metrics, and those of the aggregates it handed rows on to (EXPLAIN ANALYZE adds them up by name).
    fn metrics(&self) -> Option<MetricsSet> {
        let mut all = self.metrics.clone_inner();
        for plan in self.handed.lock().unwrap().iter() {
            plan.metrics().iter().flat_map(|m| m.iter()).for_each(|m| all.push(m.clone()));
        }
        Some(all)
    }
}

/// Each partial aggregate the module's doc names finds its groups with a table of its own while they are `most` or
/// fewer.
#[derive(Debug)]
pub struct FewGroups {
    pub most: usize,
}

impl Default for FewGroups {
    fn default() -> Self {
        FewGroups { most: MOST }
    }
}

impl FewGroups {
    fn of(&self, plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn Runs>>> {
        Ok(match Few::of(plan, self.most)? {
            Some(few) => Some(Arc::new(few)),
            None => crate::sets_once::of(plan, self.most)?,
        })
    }
}

/// It changes a partial aggregate `Few::of` or `sets_once::of` takes and nothing else (a look that fails says yes: the rule fails as it did).
impl crate::optimize::PhysicalLooks for FewGroups {
    fn looks(&self, plan: &Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> bool {
        crate::optimize::any_exec(plan, &mut |p| ShownExec::as_is(p) && self.of(p).map_or(true, |f| f.is_some()))
    }
}

impl PhysicalOptimizerRule for FewGroups {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        crate::shown::each(plan, &|p| self.of(p))
    }

    fn name(&self) -> &str {
        "few_groups"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::common::tree_node::TreeNode;
    use datafusion::arrow::array::{Date32Array, Decimal128Array, Float64Array, Int32Array, Int64Array, StringArray, StringViewArray};
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::execution::SessionStateBuilder;
    use datafusion::physical_plan::displayable;
    use datafusion::prelude::{SessionConfig, SessionContext};

    /// 2,000 rows: `a` 0..2000, `n` with NULLs, `d` dates, `p` prices, `s` short strings (an empty one, NULLs), `l`
    /// strings of 12 bytes and fewer with longer ones from row 1,500 on (NULLs), `b` booleans, `m` DECIMALs, `o` `s`
    /// by offsets.
    fn table() -> RecordBatch {
        let rows = 0..2000i32;
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("n", DataType::Int32, true),
            Field::new("d", DataType::Date32, false),
            Field::new("p", DataType::Float64, false),
            Field::new("s", DataType::Utf8View, true),
            Field::new("l", DataType::Utf8View, true),
            Field::new("b", DataType::Boolean, true),
            Field::new("m", DataType::Decimal128(15, 2), false),
            Field::new("o", DataType::Utf8, true),
        ]);
        let short = |i: i32| (i % 5 != 0).then(|| ["x", "y", "xz", ""][i as usize % 4]);
        let long = |i: i32| (i % 11 != 0).then(|| if i < 1500 { ["SAUDI ARABIA", "PERU", "x"][i as usize % 3] } else { ["UNITED KINGDOM", "UNITED STATES"][i as usize % 2] });
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int32Array::from(rows.clone().collect::<Vec<_>>())),
            Arc::new(Int32Array::from(rows.clone().map(|i| (i % 7 != 0).then_some(i * 31 % 5)).collect::<Vec<_>>())),
            Arc::new(Date32Array::from(rows.clone().map(|i| 19_000 + i * 17 % 3).collect::<Vec<_>>())),
            Arc::new(Float64Array::from(rows.clone().map(|i| (i * 13 % 101) as f64 / 4.0).collect::<Vec<_>>())),
            Arc::new(StringViewArray::from(rows.clone().map(short).collect::<Vec<_>>())),
            Arc::new(StringViewArray::from(rows.clone().map(long).collect::<Vec<_>>())),
            Arc::new(BooleanArray::from(rows.clone().map(|i| (i % 13 != 0).then_some(i % 3 == 0)).collect::<Vec<_>>())),
            Arc::new(Decimal128Array::from(rows.clone().map(|i| (i as i128 % 4) * 125 - 200).collect::<Vec<_>>()).with_precision_and_scale(15, 2).unwrap()),
            Arc::new(StringArray::from(rows.map(short).collect::<Vec<_>>())),
        ];
        RecordBatch::try_new(Arc::new(schema), columns).unwrap()
    }

    /// A session as the engine's, in 100-row batches, with `FewGroups` keeping `most` groups, or without it.
    fn session(most: Option<usize>) -> SessionContext { session_by(most, 100) }

    /// The same in batches of `batch` rows.
    fn session_by(most: Option<usize>, batch: usize) -> SessionContext {
        let rules = crate::optimize::physical_rules()
            .into_iter()
            .filter_map(|r| match (r.name() == "few_groups", most) {
                (false, _) => Some(r),
                (true, Some(most)) => Some(Arc::new(FewGroups { most }) as Arc<dyn PhysicalOptimizerRule + Send + Sync>),
                (true, None) => None,
            })
            .collect();
        let state = SessionStateBuilder::new()
            .with_config(crate::optimize::config(SessionConfig::new().with_target_partitions(2).with_batch_size(batch)))
            .with_default_features()
            .with_analyzer_rules(crate::optimize::analyzer_rules())
            .with_optimizer_rules(crate::optimize::rules())
            .with_physical_optimizer_rules(rules)
            .build();
        let ctx = SessionContext::new_with_state(state);
        let t = table();
        let parts: Vec<Vec<RecordBatch>> = (0..4).map(|i| vec![t.slice(i * 500, 500)]).collect();
        ctx.register_table("t", Arc::new(datafusion::datasource::MemTable::try_new(t.schema(), parts).unwrap())).unwrap();
        ctx
    }

    /// Whether this aggregate finds its groups here.
    fn is_few(plan: &Arc<dyn ExecutionPlan>) -> bool {
        ShownExec::is(plan).is_some() && plan.downcast_ref::<AggregateExec>().is_some()
    }

    fn few(plan: &Arc<dyn ExecutionPlan>) -> usize {
        let here = usize::from(is_few(plan));
        here + plan.children().into_iter().map(few).sum::<usize>()
    }

    /// The rows each aggregate whose groups are found here says it sent up, with those of the aggregates it handed on to.
    fn sent(plan: &Arc<dyn ExecutionPlan>) -> Vec<usize> {
        let here = is_few(plan).then(|| plan.metrics().and_then(|m| m.output_rows()).unwrap_or(0));
        here.into_iter().chain(plan.children().into_iter().flat_map(sent)).collect()
    }

    /// The query's plan text, its rows, and how many of its aggregates find their groups here (each says what it sent
    /// up, handed on or not).
    async fn run(ctx: SessionContext, sql: &str) -> (String, String, usize) {
        let plan = ctx.sql(sql).await.unwrap().create_physical_plan().await.unwrap();
        let text = displayable(plan.as_ref()).indent(true).to_string();
        let n = few(&plan);
        let rows = datafusion::physical_plan::collect(plan.clone(), ctx.task_ctx()).await.unwrap();
        assert!(sent(&plan).iter().all(|&r| r > 0), "{sql}: {:?}", sent(&plan));
        (text, datafusion::arrow::util::pretty::pretty_format_batches(&rows).unwrap().to_string(), n)
    }

    /// A partial aggregate of the keys the module's doc names finds its groups here, and the query's rows and plan text
    /// are DataFusion's: keys of every kind (strings short, empty, of 12 bytes, NULL; booleans, dates, DECIMALs,
    /// integers), one to five of them, aggregates with FILTERs and others; texts longer than 12 bytes from some
    /// batch on; the same past the groups it keeps (here 50), where the rest goes to DataFusion's; a COUNT(DISTINCT)
    /// as the two groupings DataFusion makes of it; one integer key, whose groups DataFusion's finds. Strings by offsets, and a
    /// median (`held::HeldValues` keeps its values) are left as they were.
    /// A few-groups aggregate's statistics are the aggregate's it wraps, by DataFusion 55's walk (`StatisticsContext::compute`,
    /// which calls `statistics_from_inputs` with its children's), whole and per partition, so a join above it sizes its
    /// sides as above the aggregate: none are lost to the deprecated `partition_statistics` answering unknown (L2's #1616
    /// finding).
    #[tokio::test]
    async fn its_statistics_are_the_aggregates() {
        let ctx = session(Some(MOST));
        let plan = ctx.sql("SELECT s, n, count(*) FROM t WHERE a < 1500 GROUP BY s, n").await.unwrap().create_physical_plan().await.unwrap();
        let mut found: Option<(Arc<dyn ExecutionPlan>, Arc<dyn ExecutionPlan>)> = None;
        plan.apply(|p| {
            if let Some(f) = ShownExec::is(p).filter(|_| is_few(p)) {
                found = Some((p.clone(), f.shown().clone()));
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        let (wrapped, shown) = found.expect("a few-groups aggregate");
        let walk = |p: &Arc<dyn ExecutionPlan>, part: Option<usize>| StatisticsContext::new().compute(p.as_ref(), &StatisticsArgs::new().with_partition(part)).unwrap();
        assert_eq!(walk(&wrapped, None), walk(&shown, None));
        for part in 0..shown.properties().partitioning.partition_count() {
            assert_eq!(walk(&wrapped, Some(part)), walk(&shown, Some(part)), "partition {part}");
        }
    }

    #[tokio::test]
    async fn few_groups_answer_as_datafusions_aggregate() {
        for (sql, n) in [
            ("SELECT s, n, count(*), sum(a), avg(p), min(l), max(d) FROM t GROUP BY s, n ORDER BY s, n", 1),
            ("SELECT s, b, sum(m), count(n) FROM t GROUP BY 1, 2 ORDER BY 1, 2", 1),
            ("SELECT l, count(*) FILTER (WHERE a > 100), sum(p) FROM t GROUP BY l ORDER BY l", 1),
            ("SELECT l, m, d FROM t GROUP BY 1, 2, 3 ORDER BY 1, 2, 3", 1),
            ("SELECT a % 7 k, n, d, b, s, count(*) FROM t GROUP BY 1, 2, 3, 4, 5 ORDER BY 1, 2, 3, 4, 5", 1),
            ("SELECT arrow_cast(s, 'BinaryView') x, l, approx_distinct(a), max(s) FROM t GROUP BY 1, 2 ORDER BY 1, 2", 1),
            ("SELECT a, s, count(*), sum(m) FROM t GROUP BY a, s ORDER BY a, s", 1),
            ("SELECT l, a % 300 k, count(*) FROM t WHERE n IS NOT NULL GROUP BY 1, 2 ORDER BY 1, 2", 1),
            ("SELECT s, n, b, sum(a) FROM t WHERE n = 2 GROUP BY 1, 2, 3 ORDER BY 1, 2, 3", 1), // (one value of `n` in every row: no order)
            ("SELECT s, count(DISTINCT a) FROM t GROUP BY s ORDER BY s", 2),
            ("SELECT n, count(*) FROM t GROUP BY n ORDER BY n", 1),
            ("SELECT s, sum(m), avg(m), count(*), count(m), count(n), sum(m * a), avg(m * a), max(a), sum(m) FILTER (WHERE a > 100) FROM t GROUP BY s ORDER BY s", 1),
            ("SELECT s, sum(nullif(m, 0.50)), avg(nullif(m, 0.50)), avg(m), count(*), count(1), count(NULL) FROM t GROUP BY s ORDER BY s", 1),
            // (a group that has only NULLs, in a batch before those of a value in every row, stays NULL)
            ("SELECT arrow_cast(CASE WHEN a % 500 < 100 THEN 'first' ELSE 'rest' END, 'Utf8View') k, count(*), sum(CASE WHEN a % 500 >= 100 THEN m END), avg(CASE WHEN a % 500 >= 100 THEN m END) FROM t GROUP BY 1 ORDER BY 1", 1),
            ("SELECT o, count(*) FROM t GROUP BY o ORDER BY o", 0),
            ("SELECT s, b, median(a) FROM t GROUP BY 1, 2 ORDER BY 1, 2", 0),
        ] {
            let plain = run(session(None), sql).await;
            assert_eq!(plain.2, 0, "{sql}");
            for most in [MOST, 50] {
                let (text, rows, found) = run(session(Some(most)), sql).await;
                assert_eq!(found, n, "{sql}: {text}");
                assert_eq!(text, plain.0, "{sql}");
                assert_eq!(rows, plain.1, "{sql} (most {most})");
            }
        }
    }

    /// Past the groups the table keeps (10 here), keys that lie close together keep theirs while there are 16 rows a group: 18 or 22
    /// groups of each partition's 500 rows, and not 54; a DECIMAL's go on.
    #[tokio::test]
    async fn near_keys_keep_as_many_groups_as_the_rows_are_worth() {
        for (sql, on) in [("SELECT n, d, count(*) FROM t GROUP BY 1, 2", false), ("SELECT s, n, count(*) FROM t GROUP BY 1, 2", false), ("SELECT n, m, count(*) FROM t GROUP BY 1, 2", true), ("SELECT n, a % 9 k, count(*) FROM t GROUP BY 1, 2", true)] {
            let ctx = session(Some(10));
            let plan = ctx.sql(sql).await.unwrap().create_physical_plan().await.unwrap();
            datafusion::physical_plan::collect(plan.clone(), ctx.task_ctx()).await.unwrap();
            let mut handed = 0;
            plan.apply(|p| {
                handed += p.metrics().and_then(|m| m.sum_by_name("handed_on")).map_or(0, |v| v.as_usize());
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
            assert_eq!(handed > 0, on, "{sql}: {}", displayable(plan.as_ref()).indent(true));
        }
    }

    /// How many rows the few-groups aggregates of `sql` sent up as groups of their own, how many groups they found, and its answer
    /// without them beside its answer with them.
    async fn passed(sql: &str) -> (usize, usize) { passed_by(sql, 100).await }

    /// The same of batches of `batch` rows.
    async fn passed_by(sql: &str, batch: usize) -> (usize, usize) {
        let ctx = session_by(Some(MOST), batch);
        let plan = ctx.sql(sql).await.unwrap().create_physical_plan().await.unwrap();
        let rows = datafusion::physical_plan::collect(plan.clone(), ctx.task_ctx()).await.unwrap();
        let shown = |rows: &[RecordBatch]| datafusion::arrow::util::pretty::pretty_format_batches(rows).unwrap().to_string();
        assert_eq!(shown(&rows), shown(&session_by(None, batch).sql(sql).await.unwrap().collect().await.unwrap()), "{sql}");
        let (mut alone, mut groups) = (0, 0);
        plan.apply(|p| {
            let of = |name: &str| p.metrics().and_then(|m| m.sum_by_name(name)).map_or(0, |v| v.as_usize());
            (alone, groups) = (alone + of("alone"), groups + of("groups"));
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        (alone, groups)
    }

    /// Rows that are groups of their own go up as they came, each with the state its values make, a FILTER's and a NULL's too; those of
    /// few groups never do; and those of groups that come round again and again do until they have.
    #[tokio::test]
    async fn rows_that_are_groups_of_their_own_are_not_grouped() {
        let all = "count(*), count(n), count(*) FILTER (WHERE a > 100), sum(n), sum(m), avg(p), avg(m), min(l), max(d), stddev(p), approx_distinct(n)";
        assert_eq!(passed(&format!("SELECT a, s, {all} FROM t GROUP BY a, s ORDER BY a")).await, (2000, 0));
        assert_eq!(passed(&format!("SELECT s, n, {all} FROM t GROUP BY s, n ORDER BY s, n")).await.0, 0);
        let round = |keys: usize| format!("SELECT v % {keys} k, v % 2 b, count(*), sum(v) FROM generate_series(1, 200000) g(v) GROUP BY 1, 2 ORDER BY 1, 2");
        let (alone, _) = passed(&round(20_000)).await;
        assert!((20_000..40_000).contains(&alone), "{alone} of 200,000 rows, 20,000 groups");
        let (alone, _) = passed(&round(200)).await;
        assert!(alone < 1_000, "{alone} of 200,000 rows, 200 groups (a batch here is 100 rows: each by itself looks so)");
    }

    /// Runs of five rows of a group go up as one row each, with the state the five make, whatever the key; until the groups come
    /// round again.
    #[tokio::test]
    async fn a_run_of_a_groups_rows_goes_up_as_one() {
        let all = "count(*), count(nullif(v % 7, 3)), count(*) FILTER (WHERE v % 3 = 1), sum(v), sum(nullif(v % 7, 3)) FILTER (WHERE v % 2 = 1), avg(v / 4.0), min(v), max(v % 11), stddev(v % 5), approx_distinct(v)";
        for key in ["v / 5", "v / 5 k, v / 5 % 3", "nullif(v / 5 % 20000, 77)", "arrow_cast('a user of a long name ' || (v / 5), 'Utf8View')", "v / 5 k, arrow_cast(nullif('u' || (v / 5), 'u99'), 'Utf8View')", "CAST(v / 5 AS DECIMAL(12, 2))", "DATE '2020-01-01' + CAST(v / 5 AS INT)"] {
            let by = if key.starts_with("v / 5 k,") { "1, 2" } else { "1" };
            let sql = format!("SELECT {key} b, {all} FROM generate_series(0, 99999) g(v) GROUP BY {by} ORDER BY {by}");
            assert_eq!(passed_by(&sql, 1000).await, (20_000, 0), "{key}");
        }
        // (and aggregates whose states are of other kinds: a sum of floats, texts, a boolean, an adapter's rows)
        let others = "sum(v / 3.0::double), min('u' || v), bool_or(v % 2 = 0), regr_slope(v, v * 2), count(*)";
        let sql = format!("SELECT v / 5 b, {others} FROM generate_series(0, 99999) g(v) GROUP BY 1 ORDER BY 1");
        assert_eq!(passed_by(&sql, 1000).await, (20_000, 0), "{others}");
        let (runs, _) = passed_by(&format!("SELECT v / 5 % 2000 k, v % 5 < 9 b, {all} FROM generate_series(0, 99999) g(v) GROUP BY 1, 2 ORDER BY 1, 2"), 1000).await;
        assert!(runs < 10_000, "{runs} of 20,000 runs of 2,000 groups");
    }

    /// `Alone` lets all of a million rows by where each is one, none where they are of a few hundred groups or a few thousand, and few
    /// more than one round of 30,000 devices that each say something in turn.
    #[test]
    fn groups_that_come_round_again_are_told_from_rows_of_their_own() {
        let let_by = |key: &dyn Fn(i64) -> i64| {
            let mut alone = Alone::default();
            let batch = |b: i64| vec![Arc::new(Int64Array::from_iter_values((b * 8192..(b + 1) * 8192).map(key))) as ArrayRef];
            (0..128).take_while(|b| alone.still(&batch(*b)).unwrap()).count()
        };
        assert_eq!(let_by(&|v| v), 128);
        assert_eq!(let_by(&|v| v * 7919 % 1_000_003), 128);
        assert_eq!(let_by(&|v| v % 300), 0);
        let mut alone = Alone::default();
        let one: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(vec![7]))];
        assert_eq!((0..9).take_while(|_| alone.still(&one).unwrap()).count(), 1, "a batch of one row, and the same again");
        assert_eq!(let_by(&|v| v % 5000), 0);
        assert!((3..=6).contains(&let_by(&|v| v % 30_000)));
    }

    /// A NULL's word is no value's: not a fixed value's of 64 bits, a DECIMAL's of 38 digits, a boolean's, nor a view's
    /// of up to 12 bytes.
    #[test]
    fn a_null_is_no_value() {
        assert_ne!(Kind::Fixed(8).null(), u64::MAX as u128);
        assert_ne!(Kind::Fixed(16).null(), (-(10i128.pow(38) - 1)) as u128);
        assert!(Kind::Bool.null() > 1);
        assert!(Kind::View.null() as u32 > 12);
    }
}
