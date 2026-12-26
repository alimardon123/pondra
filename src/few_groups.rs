//! A partial aggregate's groups found with a table of its own while they are few and their keys short. DataFusion finds
//! the group of a row of two or more keys column by column (a hash of each, a probe, then each column compared in a
//! pass of its own), and of one string key by its bytes: TPC-H q1's `GROUP BY l_returnflag, l_linestatus` took
//! 14.6 ns a row at SF10, a third of the query. Here a row's key is one 128-bit word a column, read once: a
//! fixed-width value's bits, a string of 12 bytes or fewer its view (which holds all of it), NULL a word no value
//! has; and its group is found with one hash and one probe of a table that stays in cache.
//!
//! The answer is the same: the same accumulators, made as DataFusion makes them, take the same rows, arguments and
//! filters, and the output is the partial aggregate's (its group columns, then each accumulator's state). Past `most`
//! groups, once more than half of `most / 2` or more rows began a group of their own (a sign of many), at a batch with a
//! string longer than 12 bytes in a key, or where the memory pool refuses the table's growth,
//! the groups so far go up as they are and the rest of the input, that batch first, goes to DataFusion's own partial
//! aggregate: a partial aggregate may send a group up more than once (DataFusion's does when memory runs short), and
//! the final one merges them.
//!
//! `FewGroups` has each partial aggregate of one grouping set run so, of input in no order, with no limit, no dynamic
//! filter and no DISTINCT or ordered aggregate, whose keys are of the types `Kind` takes and are two or more columns or a
//! string one (one fixed-width key DataFusion finds about as fast); last of the physical rules. To everything that looks
//! at a plan it stays the partial aggregate it was (`shown`).
//!
//! Longer strings are taken for grouping sets (`sets_once`), which look a row up once here and once a set otherwise: a longer
//! string's word is its view in bytes of ours that hold each such string once (`Longs`). For one set DataFusion's finds such
//! rows' groups as fast (TPC-DS q43, q62 and q99, by a store's, a warehouse's and a shipping's names: 1.04 to 1.08 with it).

use datafusion::arrow::array::{Array, ArrayData, ArrayRef, AsArray, BinaryViewArray, BooleanArray, RecordBatch};
use datafusion::arrow::buffer::{BooleanBuffer, Buffer, MutableBuffer, NullBuffer};
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{internal_err, Result};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{EmitTo, GroupsAccumulator};
use datafusion::physical_expr::aggregate::AggregateFunctionExpr;
use datafusion::physical_expr::GroupsAccumulatorAdapter;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::aggregates::{aggregate_expressions, evaluate_group_by, AggregateExec, AggregateMode};
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet, RecordOutput};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, InputOrderMode, PhysicalExpr, PlanProperties, ReplaceChildrenOptions,
    SendableRecordBatchStream,
};
use crate::shown::{Runs, ShownExec};
use futures::{Stream, StreamExt, TryStreamExt};
use hashbrown::HashTable;
use std::future::Future;
use std::sync::{Arc, Mutex};

/// Groups a partial aggregate keeps in its own table before it hands the rest of its input on: past them the table
/// no longer stays in cache, and DataFusion's finds a group as fast.
pub const MOST: usize = 1 << 13;

/// The longest string a key's word stands for where it is a longer one's too: with `MOST` groups each column's are 2 MB at most, and a longer one costs
/// more to read than to find.
const LONG: u32 = 256;

/// The longest string a view holds all of.
const SHORT: u32 = 12;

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
    /// digits are less than 2^127, so it is never i128::MIN); a string's view has its length, at most `LONG`, in its
    /// low 32 bits.
    fn null(self) -> u128 {
        match self {
            Kind::Fixed(16) => 1 << 127,
            Kind::Fixed(_) => 1 << 64,
            Kind::Bool => 2,
            Kind::View => u32::MAX as u128,
        }
    }
}

/// The groups' keys, a word a key column each, and an open-addressed table of their numbers.
struct Table {
    keys: Vec<u128>,
    hashes: Vec<u64>,
    slots: Vec<u32>,
    bits: u32,
}

const EMPTY: u32 = u32::MAX;

/// A hash with one more word in it; its high bits are the best mixed.
#[inline(always)]
fn mix(h: u64, word: u128) -> u64 {
    let h = (h.rotate_left(5) ^ word as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    (h.rotate_left(5) ^ (word >> 64) as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)
}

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
        key.iter().fold(0, |h, w| mix(h, *w))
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

/// A key column's strings longer than a view holds, each written once in `bytes`: a string's word is its view there, so
/// it is one word whatever batch, buffer and place it came from.
#[derive(Default)]
struct Longs {
    bytes: Vec<u8>,
    words: HashTable<u128>,
    /// The words of the views met last, each at a place by its own bits: rows whose strings are one entry of a file's
    /// dictionary, or one row of a join's table, have one view, and take no look at the string.
    met: Vec<Met>,
    /// What the views met last point into (held, so that no other bytes come to lie there), and which such lot this is.
    buffers: Vec<Buffer>,
    lot: u32,
}

/// A view longer than it holds (where it points, and its length), of which lot of buffers, and its word's place in `bytes`.
#[derive(Default, Clone, Copy)]
struct Met {
    place: u64,
    length: u32,
    lot: u32,
    at: u32,
}

impl Longs {
    /// The views met last, as a power of two: they stay in the first cache.
    const MET: u32 = 11;

    fn size(&self) -> usize {
        self.bytes.capacity() + self.words.capacity() * 17 + self.met.capacity() * size_of::<Met>()
    }

    /// The views to come are of a batch whose strings lie in `buffers`.
    fn over(&mut self, buffers: &[Buffer]) {
        if self.lot > 0 && self.buffers.len() == buffers.len() && self.buffers.iter().zip(buffers).all(|(a, b)| a.ptr_eq(b)) {
            return;
        }
        self.buffers = buffers.to_vec();
        self.lot += 1;
        self.met.resize(1 << Self::MET, Met::default());
    }

    /// The word of `view`'s string, which is longer than `SHORT`.
    #[inline(always)]
    fn word(&mut self, view: u128) -> u128 {
        let (place, length) = ((view >> 64) as u64, view as u32);
        let i = (mix(0, view) >> (64 - Self::MET)) as usize;
        let met = self.met[i];
        let at = if (met.place, met.length, met.lot) == (place, length, self.lot) { met.at } else { self.find(i, place, length) };
        view as u64 as u128 | (at as u128) << 96
    }

    /// The place in `bytes` of a string not met lately; it is written there where it is new.
    #[inline(never)]
    fn find(&mut self, i: usize, place: u64, length: u32) -> u32 {
        let from = (place >> 32) as usize;
        let string = &self.buffers[place as u32 as usize][from..from + length as usize];
        let hash = |s: &[u8]| {
            s.chunks(16).fold(s.len() as u64, |h, c| {
                let mut word = [0; 16];
                word[..c.len()].copy_from_slice(c);
                mix(h, u128::from_le_bytes(word))
            })
        };
        let bytes = &self.bytes;
        let of = |w: &u128| &bytes[(w >> 96) as usize..][..*w as u32 as usize];
        let h = hash(string);
        let at = match self.words.find(h, |w| of(w) == string) {
            Some(w) => (w >> 96) as u32,
            None => {
                let at = bytes.len() as u32;
                self.words.insert_unique(h, length as u128 | (at as u128) << 96, |w| hash(of(w)));
                self.bytes.extend_from_slice(string);
                at
            }
        };
        self.met[i] = Met { place, length, lot: self.lot, at };
        at
    }
}

/// Where one batch's words of a key column come from: its values as they are (a view of 12 bytes or fewer is the
/// string's word as it stands), or words worked out for it (where it has NULLs or longer strings).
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

/// A view column's views: its strings of 12 bytes or fewer are their own words (their bytes past their length are
/// zeros, as Arrow writes them; were they not, one string would be two groups here, which the final aggregate merges).
fn views(c: &ArrayRef) -> &[u128] {
    match c.data_type() {
        DataType::Utf8View => c.as_string_view().views(),
        _ => c.as_binary_view().views(),
    }
}

/// What a view column's longer views point into.
fn buffers(c: &ArrayRef) -> &[Buffer] {
    match c.data_type() {
        DataType::Utf8View => c.as_string_view().data_buffers(),
        _ => c.as_binary_view().data_buffers(),
    }
}

/// An aggregate's accumulator, its arguments and its FILTER, as DataFusion's partial aggregate has them.
struct Acc {
    args: Vec<Arc<dyn PhysicalExpr>>,
    filter: Option<Arc<dyn PhysicalExpr>>,
    groups: Box<dyn GroupsAccumulator>,
}

/// An aggregate's accumulator of all groups, as DataFusion makes it (its `create_group_accumulator`).
fn accumulator(a: &Arc<AggregateFunctionExpr>) -> Result<Box<dyn GroupsAccumulator>> {
    if a.groups_accumulator_supported() {
        return a.create_groups_accumulator();
    }
    let a = a.clone();
    Ok(Box::new(GroupsAccumulatorAdapter::new(move || a.create_accumulator())))
}

/// One partition's run: its groups' keys and the accumulators.
struct Run {
    shown: Arc<dyn ExecutionPlan>,
    kinds: Vec<Kind>,
    table: Table,
    accs: Vec<Acc>,
    /// Each key column's words where they are worked out (`Src::Words`), and its longer strings.
    worked: Vec<Vec<u128>>,
    longs: Vec<Longs>,
    longest: u32,
    groups: Vec<usize>,
    memory: MemoryReservation,
    baseline: BaselineMetrics,
}

impl Run {
    fn size(&self) -> usize {
        self.table.size() + self.longs.iter().map(Longs::size).sum::<usize>() + self.accs.iter().map(|a| a.groups.size()).sum::<usize>()
    }

    /// One batch's rows into their groups and the accumulators; false, with nothing taken, where a key has a string
    /// longer than `LONG` bytes.
    fn take(&mut self, batch: &RecordBatch) -> Result<bool> {
        let rows = batch.num_rows();
        let Some(agg) = self.shown.downcast_ref::<AggregateExec>() else { return internal_err!("few groups of no aggregate") };
        let Some(keys) = evaluate_group_by(agg.group_expr(), batch)?.into_iter().next() else { return internal_err!("a partial aggregate with no grouping set") };
        let mut plain = Vec::with_capacity(keys.len());
        for (j, c) in keys.iter().enumerate() {
            match self.work(j, c) {
                Some(p) => plain.push(p),
                None => return Ok(false),
            }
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
        let total = self.table.len();
        for acc in &mut self.accs {
            let args = acc.args.iter().map(|e| e.evaluate(batch).and_then(|v| v.into_array(rows))).collect::<Result<Vec<_>>>()?;
            let filter = acc.filter.as_ref().map(|e| e.evaluate(batch).and_then(|v| v.into_array(rows))).transpose()?;
            acc.groups.update_batch(&args, &self.groups, filter.as_ref().map(|f| f.as_boolean()), total)?;
        }
        Ok(true)
    }

    /// Whether key column `j`'s values are its words as they stand (it has no NULLs and no string longer than a view
    /// holds); otherwise its words worked out into `worked[j]`. None where it has a string longer than `LONG` bytes.
    fn work(&mut self, j: usize, column: &ArrayRef) -> Option<bool> {
        let kind = self.kinds[j];
        let nulls = column.logical_nulls().filter(|n| n.null_count() > 0);
        let is = |r: usize| nulls.as_ref().is_none_or(|n| n.is_valid(r));
        let longest = match kind {
            Kind::View => views(column).iter().enumerate().filter(|(r, v)| **v as u32 > SHORT && is(*r)).map(|(_, v)| *v as u32).max().unwrap_or(0),
            _ => 0,
        };
        if longest > self.longest {
            return None;
        }
        if nulls.is_none() && longest <= SHORT {
            return Some(true);
        }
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
            Kind::View if longest <= SHORT => words.extend_from_slice(views(column)),
            Kind::View => {
                let longs = &mut self.longs[j];
                longs.over(buffers(column));
                words.extend(views(column).iter().enumerate().map(|(r, v)| if *v as u32 > SHORT && is(r) { longs.word(*v) } else { *v }));
            }
        }
        let null = kind.null();
        nulls.iter().flatten().zip(words.iter_mut()).filter(|(valid, _)| !valid).for_each(|(_, w)| *w = null);
        Some(false)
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
            columns.push(column(*kind, schema.field(j).data_type(), words, std::mem::take(&mut self.longs[j].bytes))?);
        }
        for acc in &mut self.accs {
            columns.extend(acc.groups.state(EmitTo::All)?);
        }
        let batch = RecordBatch::try_new(schema.clone(), columns)?;
        let size = size.max(1);
        Ok((0..n).step_by(size).map(|o| batch.slice(o, size.min(n - o))).collect())
    }

    fn begun(mut self, schema: &SchemaRef, size: usize, rest: Option<SendableRecordBatchStream>) -> Result<Begun> {
        let groups = self.emit(schema, size)?;
        Ok(Begun { groups, rest, memory: self.memory, baseline: self.baseline })
    }
}

/// A key column of the groups from their words, of the type `t` the aggregate gives it: a string's word is its view, the
/// longer ones' in `longs` (a short one's bytes past its length are made zeros, as Arrow asks).
fn column(kind: Kind, t: &DataType, mut words: Vec<u128>, longs: Vec<u8>) -> Result<ArrayRef> {
    let null = kind.null();
    let nulls = words.iter().any(|w| *w == null).then(|| NullBuffer::from_iter(words.iter().map(|w| *w != null)));
    Ok(match kind {
        Kind::Fixed(width) => {
            let mut values = MutableBuffer::new(words.len() * width);
            words.iter().for_each(|w| values.extend_from_slice(&(if *w == null { 0 } else { *w }).to_le_bytes()[..width]));
            datafusion::arrow::array::make_array(ArrayData::try_new(t.clone(), words.len(), nulls.map(|n| n.into_inner().into_inner()), 0, vec![values.into()], vec![])?)
        }
        Kind::Bool => Arc::new(BooleanArray::from_iter(words.iter().map(|w| (*w != null).then_some(*w == 1)))),
        Kind::View => {
            for w in words.iter_mut().filter(|w| **w as u32 <= SHORT || **w == null) {
                *w = if *w == null { 0 } else { *w & (u128::MAX >> (8 * (SHORT - *w as u32))) };
            }
            let b = BinaryViewArray::try_new(words.into(), if longs.is_empty() { vec![] } else { vec![Buffer::from_vec(longs)] }, nulls)?;
            match t {
                DataType::Utf8View => Arc::new(b.to_string_view()?),
                _ => Arc::new(b),
            }
        }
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
    /// The longest string of a key it takes: `SHORT`, or `LONG` for grouping sets.
    longest: u32,
    metrics: ExecutionPlanMetricsSet,
    /// The aggregates each partition handed its rows on to, so what they did shows with what this did.
    handed: Arc<Mutex<Vec<Arc<dyn ExecutionPlan>>>>,
}

impl Few {
    /// `plan` (a partial `AggregateExec` the module's doc names) with groups found here while there are `most` or
    /// fewer; None for any other plan, or one by a number alone, whose groups DataFusion's finds as fast.
    fn of(plan: &Arc<dyn ExecutionPlan>, most: usize) -> Result<Option<Few>> { Ok(Few::over(plan, most)?.filter(|f| f.kinds.len() > 1 || f.kinds == [Kind::View]).map(|f| Few { longest: SHORT, ..f })) }

    /// The same, by a number alone too (`sets_once`).
    pub(crate) fn over(plan: &Arc<dyn ExecutionPlan>, most: usize) -> Result<Option<Few>> {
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
        Ok(Some(Few { kinds, most, longest: LONG, metrics: ExecutionPlanMetricsSet::new(), handed: Default::default() }))
    }

    fn run(&self, shown: &Arc<dyn ExecutionPlan>, partition: usize, ctx: &Arc<TaskContext>) -> Result<Run> {
        let Some(a) = shown.downcast_ref::<AggregateExec>() else { return internal_err!("few groups of no aggregate") };
        let args = aggregate_expressions(a.aggr_expr(), a.mode(), a.group_expr().num_group_exprs())?;
        let accs = a
            .aggr_expr()
            .iter()
            .zip(args)
            .zip(a.filter_expr())
            .map(|((e, args), filter)| Ok(Acc { args, filter: filter.clone(), groups: accumulator(e)? }))
            .collect::<Result<Vec<_>>>()?;
        Ok(Run {
            shown: shown.clone(),
            kinds: self.kinds.clone(),
            table: Table::new(),
            accs,
            worked: self.kinds.iter().map(|_| vec![]).collect(),
            longs: self.kinds.iter().map(|_| Longs::default()).collect(),
            longest: self.longest,
            groups: vec![],
            memory: MemoryConsumer::new(format!("FewGroups[{partition}]")).register(ctx.memory_pool()),
            baseline: BaselineMetrics::new(&self.metrics, partition),
        })
    }
}

/// What a partition comes to: the groups found here, as the aggregate puts them out, with the memory they take, and the rows left
/// once there were too many.
pub(crate) struct Begun {
    pub(crate) groups: Vec<RecordBatch>,
    pub(crate) rest: Option<SendableRecordBatchStream>,
    memory: MemoryReservation,
    baseline: BaselineMetrics,
}

impl Begun {
    /// What goes up: what `each` makes of the groups, a batch of them at a time, and then `rest`, what the aggregate made of the
    /// rows left.
    pub(crate) fn out(self, each: impl Fn(RecordBatch) -> Result<Vec<RecordBatch>> + Send + 'static, rest: Option<SendableRecordBatchStream>) -> impl Stream<Item = Result<RecordBatch>> {
        let Begun { groups, memory, baseline, .. } = self;
        let up = move |batch| {
            let _held = &memory; // (till the last of them is read)
            match each(batch) {
                Ok(all) => all.into_iter().map(|b| Ok(b.record_output(&baseline))).collect(),
                Err(e) => vec![Err(e)],
            }
        };
        futures::stream::iter(groups).flat_map(move |batch| futures::stream::iter(up(batch))).chain(futures::stream::iter(rest).flatten())
    }
}

impl Few {
    pub(crate) fn begin(&self, shown: &Arc<dyn ExecutionPlan>, partition: usize, ctx: &Arc<TaskContext>) -> Result<impl Future<Output = Result<Begun>> + Send + 'static> {
        let mut input = shown.children()[0].execute(partition, ctx.clone())?;
        let mut run = self.run(shown, partition, ctx)?;
        let (schema, most, size) = (shown.schema(), self.most, ctx.session_config().batch_size());
        let handed = MetricBuilder::new(&self.metrics).counter("handed_on", partition);
        let groups = MetricBuilder::new(&self.metrics).counter("groups", partition);
        let elapsed = run.baseline.elapsed_compute().clone();
        Ok(async move {
            let mut seen = 0;
            while let Some(batch) = input.next().await {
                let batch = batch?;
                let timer = elapsed.timer();
                let took = run.take(&batch)?;
                seen += batch.num_rows();
                // (past `most` groups, or a sign there will be: once half as many rows have come, more than half of them
                // began a group of their own, so TPC-DS q01's customers by store go on after a batch, not after two)
                let many = run.table.len() > most || seen >= most / 2 && run.table.len() * 2 > seen;
                let over = !took || many || run.memory.try_resize(run.size()).is_err();
                timer.done();
                if over {
                    groups.add(run.table.len());
                    handed.add(1);
                    let left = if took { None } else { Some(Ok(batch)) };
                    let rows: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(input.schema(), futures::stream::iter(left).chain(input)));
                    return run.begun(&schema, size, Some(rows));
                }
            }
            groups.add(run.table.len());
            run.begun(&schema, size, None)
        })
    }

    /// Runs `plan` over `rows` as its input, for one of its partitions; what it did shows with what this did.
    pub(crate) fn hand(&self, plan: &Arc<dyn ExecutionPlan>) -> impl FnOnce(SendableRecordBatchStream, usize, Arc<TaskContext>) -> Result<SendableRecordBatchStream> + Send + 'static {
        let (plan, handed) = (plan.clone(), self.handed.clone());
        move |rows, partition, ctx| {
            let rest = Arc::new(Rest { rows: Mutex::new(Some(rows)), properties: plan.children()[0].properties().clone() });
            let over = plan.replace_children(vec![rest], ReplaceChildrenOptions::new(ChildrenPropertiesMode::Keep))?;
            handed.lock().unwrap().push(over.clone());
            over.execute(partition, ctx)
        }
    }
}

impl Runs for Few {
    fn again(&self, plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn Runs>>> { Ok(Few::of(plan, self.most)?.map(|f| Arc::new(f) as _)) }

    fn execute(&self, shown: &Arc<dyn ExecutionPlan>, partition: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let (begun, on) = (self.begin(shown, partition, &ctx)?, self.hand(shown));
        let out = futures::stream::once(async move {
            let mut begun = begun.await?;
            let rest = begun.rest.take().map(|rows| on(rows, partition, ctx)).transpose()?;
            Ok::<_, datafusion::error::DataFusionError>(begun.out(|groups| Ok(vec![groups]), rest))
        })
        .try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(shown.schema(), out)))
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
    use datafusion::arrow::array::{Date32Array, Decimal128Array, Float64Array, Int32Array, StringArray, StringViewArray};
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::execution::SessionStateBuilder;
    use datafusion::physical_plan::displayable;
    use datafusion::prelude::{SessionConfig, SessionContext};

    /// 2,000 rows: `a` 0..2000, `n` with NULLs, `d` dates, `p` prices, `s` short strings (an empty one, NULLs), `l`
    /// strings of 12 bytes and fewer with longer ones from row 1,500 on (NULLs), `b` booleans, `m` DECIMALs, `o` `s`
    /// by offsets, `t` texts, some longer than `LONG` from row 1,700 on.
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
            Field::new("t", DataType::Utf8View, false),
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
            Arc::new(StringArray::from(rows.clone().map(short).collect::<Vec<_>>())),
            Arc::new(StringViewArray::from(rows.map(|i| "text ".repeat(if i < 1700 { 3 + i % 4 } else { 50 + i % 4 } as usize)).collect::<Vec<_>>())),
        ];
        RecordBatch::try_new(Arc::new(schema), columns).unwrap()
    }

    /// A session as the engine's, in 100-row batches, with `FewGroups` keeping `most` groups, or without it.
    fn session(most: Option<usize>) -> SessionContext {
        let rules = crate::optimize::physical_rules()
            .into_iter()
            .filter_map(|r| match (r.name() == "few_groups", most) {
                (false, _) => Some(r),
                (true, Some(most)) => Some(Arc::new(FewGroups { most }) as Arc<dyn PhysicalOptimizerRule + Send + Sync>),
                (true, None) => None,
            })
            .collect();
        let state = SessionStateBuilder::new()
            .with_config(crate::optimize::config(SessionConfig::new().with_target_partitions(2).with_batch_size(100)))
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
    /// integers), one to five of them, aggregates with FILTERs and others; strings longer than a view holds, and than
    /// `LONG` from some batch on, where the rest goes to DataFusion's; the same past the groups it keeps (here 50); a COUNT(DISTINCT)
    /// as the two groupings DataFusion makes of it. One integer key, strings by offsets, and a median
    /// (`held::HeldValues` keeps its values) are left as they were.
    /// A few-groups aggregate's statistics are the aggregate's it wraps, by DataFusion 55's walk (`StatisticsContext::compute`,
    /// which calls `statistics_from_inputs` with its children's), whole and per partition, so a join above it sizes its
    /// sides as above the aggregate: none are lost to the deprecated `partition_statistics` answering unknown (L2's #1616
    /// finding).
    #[tokio::test]
    async fn its_statistics_are_the_aggregates() {
        use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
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
            ("SELECT t, count(*), min(l) FROM t GROUP BY t ORDER BY t", 1),
            ("SELECT l, arrow_cast(t, 'BinaryView') x, sum(a) FROM t GROUP BY 1, 2 ORDER BY 1, 2", 1),
            ("SELECT a % 7 k, n, d, b, s, count(*) FROM t GROUP BY 1, 2, 3, 4, 5 ORDER BY 1, 2, 3, 4, 5", 1),
            ("SELECT arrow_cast(s, 'BinaryView') x, l, approx_distinct(a), max(s) FROM t GROUP BY 1, 2 ORDER BY 1, 2", 1),
            ("SELECT a, s, count(*), sum(m) FROM t GROUP BY a, s ORDER BY a, s", 1),
            ("SELECT l, a % 300 k, count(*) FROM t WHERE n IS NOT NULL GROUP BY 1, 2 ORDER BY 1, 2", 1),
            ("SELECT s, count(DISTINCT a) FROM t GROUP BY s ORDER BY s", 2),
            ("SELECT n, count(*) FROM t GROUP BY n ORDER BY n", 0),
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

    /// A string longer than a view holds is one word whatever batch and place in it it comes from, with more of them than the
    /// views met last hold; and the words are the strings again.
    #[test]
    fn a_long_string_is_one_word_wherever_it_lies() {
        let strings = || -> ArrayRef { Arc::new(StringViewArray::from_iter((0..20_000).map(|i| (i % 10 != 9).then(|| format!("a string of some length {}", i % 6000))))) };
        let mut longs = Longs::default();
        let mut words = |column: &ArrayRef| -> Vec<u128> {
            longs.over(buffers(column));
            views(column).iter().enumerate().filter(|(r, _)| column.is_valid(*r)).map(|(_, v)| longs.word(*v)).collect()
        };
        let first = words(&strings());
        assert_eq!(first.iter().collect::<std::collections::HashSet<_>>().len(), 5400);
        assert_eq!(first, words(&strings()));
        assert_eq!(first[90..900], words(&strings().slice(100, 900)));
        let again = column(Kind::View, &DataType::Utf8View, first, longs.bytes).unwrap();
        assert_eq!(again.as_string_view().iter().collect::<Vec<_>>(), strings().as_string_view().iter().filter(|s| s.is_some()).collect::<Vec<_>>());
    }

    /// A NULL's word is no value's: not a fixed value's of 64 bits, a DECIMAL's of 38 digits, a boolean's, nor a view's
    /// of up to `LONG` bytes.
    #[test]
    fn a_null_is_no_value() {
        assert_ne!(Kind::Fixed(8).null(), u64::MAX as u128);
        assert_ne!(Kind::Fixed(16).null(), (-(10i128.pow(38) - 1)) as u128);
        assert!(Kind::Bool.null() > 1);
        assert!(Kind::View.null() as u32 > LONG);
    }
}
