//! Pondra's own distinct counts: `approx_distinct`, and the sketch behind it as BINARY (`hll_accumulate`, `hll_combine`,
//! `hll_estimate`). Adapted from Apache DataFusion 55.1's approx_distinct and hyperloglog (Apache-2.0): the same
//! registers and the same estimator, with three changes. Every hash is `hashes::value_hashes` (a stable hash, the same on
//! every build and machine), so a sketch written to disk merges right later. The estimate is a function of the set of
//! distinct hashes alone, so one pass, a GROUP BY's groups and any merge of any split agree exactly. And the state is one
//! BINARY in Pondra's format (`view`): a small table of up to 256 distinct hashes, or 16,384 registers.
//!
//! The estimator uses IEEE-exact operations only (no `powi`, no `ln`), so its answer is the same on every platform.

use crate::hashes::{bool_hash, hashable, int_hash, value_hashes};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BinaryArray, BinaryBuilder, BinaryViewArray, BooleanArray, LargeBinaryArray, UInt64Array};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::datatypes::{ArrowPrimitiveType, DataType, Field, FieldRef, Int16Type, Int8Type, UInt16Type, UInt8Type};
use datafusion::common::{exec_err, not_impl_err, Result, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::format_state_name;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, ColumnarValue, Documentation, EmitTo, GroupsAccumulator, ReturnFieldArgs,
    ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::prelude::SessionContext;
use std::fmt::Display;
use std::mem::size_of;
use std::sync::Arc;

/// Registers `approx_distinct` (over DataFusion's), `hll_accumulate`, `hll_combine` and `hll_estimate` in a session.
pub fn register(ctx: &SessionContext) {
    for udaf in [Distinct::approx(), Distinct::accumulate(), Distinct::combine()] {
        ctx.register_udaf(AggregateUDF::from(udaf));
    }
    ctx.register_udf(ScalarUDF::new_from_impl(Estimate::new()));
}

/// 2^14 registers (p = 14): a 16 KiB dense sketch. The sparse form holds up to `SPARSE_LIMIT` distinct hashes.
const HLL_P: usize = 14;
const NUM_REGISTERS: usize = 1 << HLL_P;
/// The bits of a hash that set a register's rho: 64 - p. The largest rho is `HLL_Q + 1`.
const HLL_Q: usize = 64 - HLL_P;
const MAX_RHO: u8 = (HLL_Q + 1) as u8;
const P_MASK: u64 = NUM_REGISTERS as u64 - 1;
const SPARSE_LIMIT: usize = 256;
/// A sketch's first byte: the sparse list of hashes, or the dense registers.
const SPARSE: u8 = 1;
const DENSE: u8 = 2;
/// The empty sketch, as every aggregate's default and every NULL or filtered row's state.
const EMPTY: [u8; 1] = [SPARSE];

type Registers = [u8; NUM_REGISTERS];

/// How a row feeds a sketch: its value's hash (`approx_distinct`, `hll_accumulate`), or a state merged (`hll_combine`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Adds {
    Values,
    States,
}

/// What the aggregate gives: the estimate, or the encoded sketch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Gives {
    Count,
    State,
}

/// Up to `SPARSE_LIMIT` distinct hashes, in an open-addressing table (linear probing); 0 marks an empty slot, so the
/// hash 0 is kept as a flag.
#[derive(Debug, Default)]
struct Small {
    slots: Box<[u64]>,
    len: u16,
    zero: bool,
}

/// The index of `h`'s slot, and whether it holds `h`; else the empty slot `h` goes to. `slots` is never empty, has a
/// power-of-two length, and is never full.
#[inline(always)]
fn find(slots: &[u64], h: u64) -> (usize, bool) {
    let n = slots.len();
    let mut i = (h >> (64 - n.trailing_zeros())) as usize;
    loop {
        let s = slots[i];
        if s == h || s == 0 {
            return (i, s == h);
        }
        i = (i + 1) & (n - 1);
    }
}

impl Small {
    /// The held hashes, 0 included if held, sorted ascending.
    fn sorted(&self) -> Vec<u64> {
        let mut v: Vec<u64> = self.slots.iter().copied().filter(|&h| h != 0).collect();
        if self.zero {
            v.push(0);
        }
        v.sort_unstable();
        v
    }

    /// Re-hashes the held hashes into `n` slots (8 for an empty table); returns the change in heap bytes.
    #[cold]
    #[inline(never)]
    fn grow(&mut self, n: usize) -> isize {
        let old = std::mem::replace(&mut self.slots, vec![0u64; n].into_boxed_slice());
        for &h in old.iter().filter(|&&h| h != 0) {
            let (i, _) = find(&self.slots, h);
            self.slots[i] = h;
        }
        ((n - old.len()) * size_of::<u64>()) as isize
    }
}

/// One group's sketch: the distinct hashes while there are at most `SPARSE_LIMIT` of them (a small table, always exact),
/// else the registers.
#[derive(Debug)]
enum GroupHll {
    Sparse(Small),
    Dense(Box<Registers>),
}

impl Default for GroupHll {
    fn default() -> Self {
        GroupHll::Sparse(Small::default())
    }
}

impl GroupHll {
    /// Adds one hash; returns the change in heap bytes (for `Hlls`'s accounting).
    #[inline(always)]
    fn add_hash(&mut self, hash: u64) -> isize {
        match self {
            GroupHll::Dense(regs) => {
                add_hashed(regs, hash);
                0
            }
            GroupHll::Sparse(s) => {
                if hash != 0 && !s.slots.is_empty() && find(&s.slots, hash).1 {
                    return 0; // already held
                }
                self.add_sparse(hash)
            }
        }
    }

    /// Adds a hash a sparse sketch does not hold: a new slot (the table grows when it passes 3/4 full), or the registers
    /// once the 257th distinct hash would come.
    #[cold]
    #[inline(never)]
    fn add_sparse(&mut self, hash: u64) -> isize {
        if let GroupHll::Dense(regs) = self {
            add_hashed(regs, hash);
            return 0;
        }
        let GroupHll::Sparse(s) = self else {
            return 0;
        };
        if hash == 0 && s.zero {
            return 0;
        }
        if usize::from(s.len) + usize::from(s.zero) == SPARSE_LIMIT {
            return self.go_dense(hash);
        }
        if hash == 0 {
            s.zero = true;
            return 0;
        }
        let mut delta = 0;
        let n = s.slots.len();
        if n == 0 {
            delta = s.grow(8);
        } else if (usize::from(s.len) + 1) * 4 > n * 3 {
            delta = s.grow(2 * n);
        }
        let (i, _) = find(&s.slots, hash);
        s.slots[i] = hash;
        s.len += 1;
        delta
    }

    /// The sparse sketch and `hash` folded into registers: the group is dense from now on. Returns the change in heap
    /// bytes.
    #[cold]
    #[inline(never)]
    fn go_dense(&mut self, hash: u64) -> isize {
        let GroupHll::Sparse(s) = self else {
            return 0;
        };
        let mut regs = Box::new([0u8; NUM_REGISTERS]);
        for &h in s.slots.iter().filter(|&&h| h != 0) {
            add_hashed(&mut regs, h);
        }
        if s.zero {
            add_hashed(&mut regs, 0);
        }
        add_hashed(&mut regs, hash);
        let freed = s.slots.len() * size_of::<u64>();
        *self = GroupHll::Dense(regs);
        NUM_REGISTERS as isize - freed as isize
    }

    /// Merges one state (validated first: a refused state changes nothing it wouldn't have changed before).
    fn merge_state(&mut self, bytes: &[u8]) -> Result<isize> {
        match view(bytes)? {
            View::Sparse(body) => {
                let mut delta = 0;
                for word in body.chunks_exact(size_of::<u64>()) {
                    delta += self.add_hash(read_word(word));
                }
                Ok(delta)
            }
            View::Dense(regs) => self.merge_dense(regs),
        }
    }

    /// Merges registers into this sketch, which becomes dense if it was sparse.
    fn merge_dense(&mut self, other: &[u8]) -> Result<isize> {
        match self {
            GroupHll::Dense(regs) => {
                for (a, &b) in regs.iter_mut().zip(other) {
                    *a = (*a).max(b);
                }
                Ok(0)
            }
            GroupHll::Sparse(s) => {
                let freed = s.slots.len() * size_of::<u64>();
                let mut regs = Box::new([0u8; NUM_REGISTERS]);
                regs.copy_from_slice(other);
                for &h in s.slots.iter().filter(|&&h| h != 0) {
                    add_hashed(&mut regs, h);
                }
                if s.zero {
                    add_hashed(&mut regs, 0);
                }
                *self = GroupHll::Dense(regs);
                Ok(NUM_REGISTERS as isize - freed as isize)
            }
        }
    }

    /// Heap bytes held by this sketch.
    fn heap_bytes(&self) -> usize {
        match self {
            GroupHll::Sparse(s) => s.slots.len() * size_of::<u64>(),
            GroupHll::Dense(_) => NUM_REGISTERS,
        }
    }

    /// The estimate: the distinct count while sparse, which is exact.
    fn count(&self) -> u64 {
        match self {
            GroupHll::Sparse(s) => u64::from(s.len) + u64::from(s.zero),
            GroupHll::Dense(regs) => count_from_histogram(&histogram(&regs[..])),
        }
    }

    /// The sketch's bytes (`out` is cleared).
    fn encode(&self, out: &mut Vec<u8>) {
        out.clear();
        match self {
            GroupHll::Sparse(s) => {
                out.push(SPARSE);
                for h in s.sorted() {
                    out.extend_from_slice(&h.to_le_bytes());
                }
            }
            GroupHll::Dense(regs) => {
                out.push(DENSE);
                out.extend_from_slice(&regs[..]);
            }
        }
    }
}

/// A sketch's bytes, checked: the sparse hashes after their format byte, or the dense registers after theirs.
enum View<'a> {
    Sparse(&'a [u8]),
    Dense(&'a [u8]),
}

/// Checks a state's bytes; a state that isn't a Pondra sketch is refused, never merged and never a panic.
fn view(bytes: &[u8]) -> Result<View<'_>> {
    let Some((&format, body)) = bytes.split_first() else {
        return refuse("no bytes (a sketch has at least its format byte)");
    };
    match format {
        SPARSE => {
            if body.len() % size_of::<u64>() != 0 || body.len() > SPARSE_LIMIT * size_of::<u64>() {
                return refuse(format!("a sparse sketch is up to {SPARSE_LIMIT} hashes of 8 bytes, not {} bytes after its format byte", body.len()));
            }
            let mut prev: Option<u64> = None;
            for word in body.chunks_exact(size_of::<u64>()) {
                let h = read_word(word);
                if prev.is_some_and(|p| p >= h) {
                    return refuse("a sparse sketch's hashes are not strictly ascending");
                }
                prev = Some(h);
            }
            Ok(View::Sparse(body))
        }
        DENSE => {
            if body.len() != NUM_REGISTERS {
                return refuse(format!("a dense sketch has {NUM_REGISTERS} registers, not {}", body.len()));
            }
            if let Some(r) = body.iter().find(|&&r| r > MAX_RHO) {
                return refuse(format!("a register of {r} is past {MAX_RHO}"));
            }
            Ok(View::Dense(body))
        }
        f => refuse(format!("its first byte is {f}, neither {SPARSE} (sparse) nor {DENSE} (dense)")),
    }
}

fn refuse<T>(why: impl Display) -> Result<T> {
    exec_err!("not a Pondra distinct-count sketch: {why}")
}

fn read_word(bytes: &[u8]) -> u64 {
    let mut word = [0u8; 8];
    word.copy_from_slice(bytes);
    u64::from_le_bytes(word)
}

/// A checked state's estimate, read without building a sketch: a sparse list's length, or the registers' estimate.
fn estimate(bytes: &[u8]) -> Result<u64> {
    Ok(match view(bytes)? {
        View::Sparse(body) => (body.len() / size_of::<u64>()) as u64,
        View::Dense(regs) => count_from_histogram(&histogram(regs)),
    })
}

/// Compute `index` and `rho` (register value) for a hash.
#[inline]
fn register_for_hash(hash: u64) -> (usize, u8) {
    let index = (hash & P_MASK) as usize;
    let rho = (((hash >> HLL_P) | (1_u64 << HLL_Q)).trailing_zeros() + 1) as u8;
    (index, rho)
}

#[inline]
fn add_hashed(regs: &mut Registers, hash: u64) {
    let (index, rho) = register_for_hash(hash);
    regs[index] = regs[index].max(rho);
}

fn histogram(regs: &[u8]) -> [u32; HLL_Q + 2] {
    let mut histogram = [0u32; HLL_Q + 2];
    for &r in regs {
        histogram[r as usize] += 1;
    }
    histogram
}

/// The estimator of "New cardinality estimation algorithms for HyperLogLog sketches" (Otmar Ertl, arXiv:1702.01284), over
/// a register histogram. `0.5 / ln 2` is written as its bits, the same value (0.7213475204444817).
fn count_from_histogram(histogram: &[u32; HLL_Q + 2]) -> u64 {
    let m = NUM_REGISTERS as f64;
    let mut z = m * hll_tau((m - histogram[HLL_Q + 1] as f64) / m);
    for i in histogram[1..=HLL_Q].iter().rev() {
        z += *i as f64;
        z *= 0.5;
    }
    z += m * hll_sigma(histogram[0] as f64 / m);
    (f64::from_bits(0x3FE7_1547_652B_82FE) * m * m / z).round() as u64
}

/// Helper sigma of the estimator above.
#[inline]
fn hll_sigma(x: f64) -> f64 {
    if x == 1. {
        f64::INFINITY
    } else {
        let mut y = 1.0;
        let mut z = x;
        let mut x = x;
        loop {
            x *= x;
            let z_prime = z;
            z += x * y;
            y += y;
            if z_prime == z {
                break;
            }
        }
        z
    }
}

/// Helper tau of the estimator above.
#[inline]
fn hll_tau(x: f64) -> f64 {
    if x == 0.0 || x == 1.0 {
        0.0
    } else {
        let mut y = 1.0;
        let mut z = 1.0 - x;
        let mut x = x;
        loop {
            x = x.sqrt();
            let z_prime = z;
            y *= 0.5;
            z -= (1.0 - x) * (1.0 - x) * y;
            if z_prime == z {
                break;
            }
        }
        z / 3.0
    }
}

/// A row's filter as a NullBuffer: rows the filter keeps (its value true, and not NULL).
pub(crate) fn filter_to_nulls(f: &BooleanArray) -> NullBuffer {
    match f.nulls() {
        None => NullBuffer::new(f.values().clone()),
        Some(n) => NullBuffer::new(f.values() & n.inner()),
    }
}

pub(crate) fn valid_at(valid: &Option<NullBuffer>, row: usize) -> bool {
    valid.as_ref().is_none_or(|n| n.is_valid(row))
}

/// Runs `$body` for each counted row: every row below `$len`, or only the valid ones when `$valid` (an
/// `Option<&NullBuffer>`) has nulls. A macro, not a closure: a closure called per row was not inlined in the
/// release build, so each row paid a call.
macro_rules! for_counted {
    ($len:expr, $valid:expr, $row:ident => $body:block) => {
        // (a null buffer with no nulls, as a nullable column's batches often carry, takes the plain loop)
        match $valid.filter(|n: &&NullBuffer| n.null_count() > 0) {
            None => for $row in 0..$len $body,
            Some(n) => for $row in n.valid_indices() $body,
        }
    };
}
pub(crate) use for_counted;

/// Every counted row's hash into one dense group's registers. Its own function, so the registers and the hashes are
/// known apart (no reload per row): the loop is DataFusion's own.
#[inline(never)]
fn add_dense(regs: &mut Registers, hashes: &[u64], valid: Option<&NullBuffer>) {
    for_counted!(hashes.len(), valid, row => {
        add_hashed(regs, hashes[row]);
    });
}

/// Every counted row's hash into one group that is sparse when the batch starts (it may turn dense on the way).
/// Returns the change in heap bytes.
#[inline(never)]
fn add_one(g: &mut GroupHll, hashes: &[u64], valid: Option<&NullBuffer>) -> isize {
    let mut delta = 0;
    for_counted!(hashes.len(), valid, row => {
        delta += g.add_hash(hashes[row]);
    });
    delta
}

/// Every counted row's hash into its own group. Returns the change in heap bytes.
#[inline(never)]
fn add_grouped(groups: &mut [GroupHll], group_indices: &[usize], hashes: &[u64], valid: Option<&NullBuffer>) -> isize {
    let mut delta = 0;
    for_counted!(hashes.len(), valid, row => {
        delta += groups[group_indices[row]].add_hash(hashes[row]);
    });
    delta
}

/// Where a batch's rows go: all to group 0 (an accumulator), or each to its group.
#[derive(Clone, Copy)]
pub(crate) enum To<'a> {
    One,
    Groups(&'a [usize]),
}

/// A state column, whichever of the three BINARY types it is (DataFusion reads Parquet BINARY as BinaryView).
#[derive(Clone, Copy)]
pub(crate) enum Bytes<'a> {
    Bin(&'a BinaryArray),
    Large(&'a LargeBinaryArray),
    View(&'a BinaryViewArray),
}

impl<'a> Bytes<'a> {
    pub(crate) fn of(a: &'a dyn Array, what: &str) -> Result<Self> {
        Ok(match a.data_type() {
            DataType::Binary => Bytes::Bin(a.as_binary::<i32>()),
            DataType::LargeBinary => Bytes::Large(a.as_binary::<i64>()),
            DataType::BinaryView => Bytes::View(a.as_binary_view()),
            t => return exec_err!("a Pondra {what} sketch is BINARY, not {t}"),
        })
    }

    /// The row's bytes; None for a NULL.
    pub(crate) fn get(&self, i: usize) -> Option<&'a [u8]> {
        match *self {
            Bytes::Bin(a) => a.is_valid(i).then(|| a.value(i)),
            Bytes::Large(a) => a.is_valid(i).then(|| a.value(i)),
            Bytes::View(a) => a.is_valid(i).then(|| a.value(i)),
        }
    }
}

/// The sketches of one aggregate: one per group, the same code for `GROUP BY` and for a single group (`One`).
#[derive(Debug)]
struct Hlls {
    adds: Adds,
    gives: Gives,
    groups: Vec<GroupHll>,
    /// Heap bytes of `groups`, kept as they change.
    allocated: usize,
    /// Reused workspace for the value hashes of one batch.
    hashes: Vec<u64>,
}

impl Hlls {
    fn new(adds: Adds, gives: Gives) -> Self {
        Self { adds, gives, groups: Vec::new(), allocated: 0, hashes: Vec::new() }
    }

    fn ensure(&mut self, total: usize) {
        if total > self.groups.len() {
            self.groups.resize_with(total, GroupHll::default);
        }
    }

    fn apply(&mut self, delta: isize) {
        self.allocated = (self.allocated as isize).saturating_add(delta).max(0) as usize;
    }

    /// Adds the counted rows of `values[0]`, each into the group `to` gives its row.
    fn update(&mut self, values: &[ArrayRef], to: To, filter: Option<&BooleanArray>, total: usize) -> Result<()> {
        self.ensure(total);
        let array = values[0].as_ref();
        let filter_nulls = filter.map(filter_to_nulls);
        let value_nulls = array.logical_nulls();
        let valid = NullBuffer::union(filter_nulls.as_ref(), value_nulls.as_ref());
        let mut delta = 0;
        match self.adds {
            Adds::Values => {
                value_hashes(array, &mut self.hashes)?;
                let hashes = &self.hashes;
                delta = match (to, &mut self.groups[..]) {
                    (To::One, [GroupHll::Dense(regs), ..]) => {
                        add_dense(regs, hashes, valid.as_ref());
                        0
                    }
                    (To::One, [g, ..]) => add_one(g, hashes, valid.as_ref()),
                    (To::One, []) => 0, // (`ensure(1)` made the group)
                    (To::Groups(gi), groups) => add_grouped(groups, gi, hashes, valid.as_ref()),
                };
            }
            Adds::States => {
                let states = Bytes::of(array, "distinct-count")?;
                let groups = &mut self.groups;
                for_counted!(array.len(), valid.as_ref(), row => {
                    if let Some(state) = states.get(row) {
                        let g = match to {
                            To::One => 0,
                            To::Groups(gi) => gi[row],
                        };
                        delta += groups[g].merge_state(state)?;
                    }
                });
            }
        }
        self.apply(delta);
        Ok(())
    }

    /// The states of `values[0]` merged, each into its group; a NULL state is skipped.
    fn merge(&mut self, values: &[ArrayRef], group_indices: &[usize], total: usize) -> Result<()> {
        self.ensure(total);
        let states = Bytes::of(values[0].as_ref(), "distinct-count")?;
        let mut delta = 0;
        for (row, &g) in group_indices.iter().enumerate() {
            if let Some(state) = states.get(row) {
                delta += self.groups[g].merge_state(state)?;
            }
        }
        self.apply(delta);
        Ok(())
    }

    /// The groups `emit_to` takes, and their heap bytes given back.
    fn take(&mut self, emit_to: EmitTo) -> Vec<GroupHll> {
        let groups = emit_to.take_needed(&mut self.groups);
        let freed: usize = groups.iter().map(GroupHll::heap_bytes).sum();
        self.apply(-(freed as isize));
        groups
    }

    fn size(&self) -> usize {
        self.groups.capacity() * size_of::<GroupHll>() + self.allocated + self.hashes.capacity() * size_of::<u64>()
    }
}

/// One group's sketch, for an accumulator (no GROUP BY): the same `Hlls`, with its one group at index 0.
#[derive(Debug)]
struct One {
    hlls: Hlls,
    /// For a SMALLINT, TINYINT or their unsigned kinds (`Adds::Values`): which values were hashed, one bit per value
    /// (65,536 bits), made on first use. The sketch is a function of the hash set, so the bitmap changes the work only.
    seen: Option<Box<[u64; 1024]>>,
}

impl One {
    fn new(hlls: Hlls) -> Self {
        Self { hlls, seen: None }
    }

    /// The one group, made first (an accumulator may be read before any row).
    fn group(&mut self) -> &GroupHll {
        self.hlls.ensure(1);
        &self.hlls.groups[0]
    }

    /// A batch of one small integer type: each valid value's hash added once, across all batches.
    fn small<T: ArrowPrimitiveType>(&mut self, a: &dyn Array) -> Result<()>
    where
        T::Native: Into<i64>,
    {
        self.hlls.ensure(1);
        let seen = self.seen.get_or_insert_with(|| Box::new([0u64; 1024]));
        let hlls = &mut self.hlls;
        let values = a.as_primitive::<T>().values();
        let nulls = a.logical_nulls();
        let mut delta = 0;
        for_counted!(a.len(), nulls.as_ref(), row => {
            let w: i64 = values[row].into();
            let idx = w as u16 as usize; // injective over each of these four types
            let bit = 1u64 << (idx % 64);
            if seen[idx / 64] & bit == 0 {
                seen[idx / 64] |= bit;
                delta += hlls.groups[0].add_hash(int_hash(w));
            }
        });
        hlls.apply(delta);
        Ok(())
    }

    /// A batch of booleans: each value that occurs (of the two) hashed once.
    fn boolean(&mut self, a: &BooleanArray) {
        self.hlls.ensure(1);
        let mut delta = 0;
        let group = &mut self.hlls.groups[0];
        if a.has_false() {
            delta += group.add_hash(bool_hash(false));
        }
        if a.has_true() {
            delta += group.add_hash(bool_hash(true));
        }
        self.hlls.apply(delta);
    }
}

impl Accumulator for One {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        if self.hlls.adds == Adds::Values {
            let array = values[0].as_ref();
            match array.data_type() {
                DataType::Boolean => {
                    self.boolean(array.as_boolean());
                    return Ok(());
                }
                DataType::Int8 => return self.small::<Int8Type>(array),
                DataType::UInt8 => return self.small::<UInt8Type>(array),
                DataType::Int16 => return self.small::<Int16Type>(array),
                DataType::UInt16 => return self.small::<UInt16Type>(array),
                _ => {}
            }
        }
        self.hlls.update(values, To::One, None, 1)
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.hlls.merge(states, &vec![0; states[0].len()], 1)
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let gives = self.hlls.gives;
        let group = self.group();
        Ok(match gives {
            Gives::Count => ScalarValue::UInt64(Some(group.count())),
            Gives::State => ScalarValue::Binary(Some(encoded(group))),
        })
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let bytes = encoded(self.group());
        Ok(vec![ScalarValue::Binary(Some(bytes))])
    }

    fn size(&self) -> usize {
        self.hlls.size() + self.seen.as_ref().map_or(0, |_| size_of::<[u64; 1024]>())
    }
}

fn encoded(g: &GroupHll) -> Vec<u8> {
    let mut out = Vec::new();
    g.encode(&mut out);
    out
}

impl GroupsAccumulator for Hlls {
    fn update_batch(&mut self, values: &[ArrayRef], group_indices: &[usize], opt_filter: Option<&BooleanArray>, total_num_groups: usize) -> Result<()> {
        self.update(values, To::Groups(group_indices), opt_filter, total_num_groups)
    }

    fn merge_batch(&mut self, values: &[ArrayRef], group_indices: &[usize], total_num_groups: usize) -> Result<()> {
        self.merge(values, group_indices, total_num_groups)
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        let groups = self.take(emit_to);
        Ok(match self.gives {
            Gives::Count => Arc::new(groups.iter().map(|g| Some(g.count())).collect::<UInt64Array>()),
            Gives::State => {
                let mut builder = BinaryBuilder::new();
                let mut scratch = Vec::new();
                for g in &groups {
                    g.encode(&mut scratch);
                    builder.append_value(&scratch);
                }
                Arc::new(builder.finish())
            }
        })
    }

    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        let groups = self.take(emit_to);
        let mut builder = BinaryBuilder::new();
        let mut scratch = Vec::new();
        for g in &groups {
            g.encode(&mut scratch);
            builder.append_value(&scratch);
        }
        Ok(vec![Arc::new(builder.finish())])
    }

    /// One state per row: `[1]` and the hash for a counted row, `[1]` for a NULL or filtered one (for `hll_combine`, each
    /// state as it is, once checked). Never empty bytes.
    fn convert_to_state(&self, values: &[ArrayRef], opt_filter: Option<&BooleanArray>) -> Result<Vec<ArrayRef>> {
        let array = values[0].as_ref();
        let filter_nulls = opt_filter.map(filter_to_nulls);
        let value_nulls = array.logical_nulls();
        let valid = NullBuffer::union(filter_nulls.as_ref(), value_nulls.as_ref());
        let mut builder = BinaryBuilder::new();
        let mut scratch = Vec::new();
        match self.adds {
            Adds::Values => {
                let mut hashes = Vec::new();
                value_hashes(array, &mut hashes)?;
                for (row, &hash) in hashes.iter().enumerate() {
                    scratch.clear();
                    scratch.push(SPARSE);
                    if valid_at(&valid, row) {
                        scratch.extend_from_slice(&hash.to_le_bytes());
                    }
                    builder.append_value(&scratch);
                }
            }
            Adds::States => {
                let states = Bytes::of(array, "distinct-count")?;
                for row in 0..array.len() {
                    match (valid_at(&valid, row), states.get(row)) {
                        (true, Some(state)) => {
                            view(state)?;
                            builder.append_value(state);
                        }
                        _ => builder.append_value(EMPTY),
                    }
                }
            }
        }
        Ok(vec![Arc::new(builder.finish())])
    }

    fn size(&self) -> usize {
        Hlls::size(self)
    }
}

/// The aggregates: `approx_distinct` (a value's hash in, the estimate out), `hll_accumulate` (in, the sketch out),
/// `hll_combine` (sketches in, the sketch out). Each carries its doc, in the "Approximate Functions" section.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Distinct {
    name: &'static str,
    adds: Adds,
    gives: Gives,
    signature: Signature,
    docs: Documentation,
}

impl Distinct {
    fn approx() -> Self {
        Self {
            name: "approx_distinct",
            adds: Adds::Values,
            gives: Gives::Count,
            signature: Signature::any(1, Volatility::Immutable),
            docs: doc("Returns the approximate number of distinct input values calculated using the HyperLogLog algorithm. Exact up to 256 distinct values, and an estimate past that (standard error 0.8%), for every type. The same on every build and machine: the hash is a stable one.", "approx_distinct(expression)"),
        }
    }

    fn accumulate() -> Self {
        Self {
            name: "hll_accumulate",
            adds: Adds::Values,
            gives: Gives::State,
            signature: Signature::any(1, Volatility::Immutable),
            docs: doc("Returns the HyperLogLog sketch of the distinct input values, as BINARY: merge sketches with hll_combine, and read a count with hll_estimate. The same bytes on every build and machine.", "hll_accumulate(expression)"),
        }
    }

    fn combine() -> Self {
        let binary = vec![DataType::Binary, DataType::LargeBinary, DataType::BinaryView];
        Self {
            name: "hll_combine",
            adds: Adds::States,
            gives: Gives::State,
            signature: Signature::uniform(1, binary, Volatility::Immutable),
            docs: doc("Merges HyperLogLog sketches from hll_accumulate or hll_combine into one sketch, as BINARY. NULL sketches are skipped.", "hll_combine(sketch)"),
        }
    }
}

pub(crate) fn doc(description: &'static str, syntax: &'static str) -> Documentation {
    Documentation::builder(
        datafusion::logical_expr::DocSection { include: true, label: "Approximate Functions", description: None },
        description,
        syntax,
    )
    .build()
}

impl AggregateUDFImpl for Distinct {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(match self.gives {
            Gives::Count => DataType::UInt64,
            Gives::State => DataType::Binary,
        })
    }

    fn default_value(&self, _: &DataType) -> Result<ScalarValue> {
        Ok(match self.gives {
            Gives::Count => ScalarValue::UInt64(Some(0)),
            Gives::State => ScalarValue::Binary(Some(EMPTY.to_vec())),
        })
    }

    fn is_nullable(&self) -> bool {
        false
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(format_state_name(args.name, "hll_state"), DataType::Binary, false))])
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let t = args.expr_fields[0].data_type();
        if !hashable(t) {
            return not_impl_err!("{} has no stable hash for {t}", self.name);
        }
        Ok(Box::new(One::new(Hlls::new(self.adds, self.gives))))
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        hashable(args.expr_fields[0].data_type())
    }

    fn create_groups_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn GroupsAccumulator>> {
        let t = args.expr_fields[0].data_type();
        if !hashable(t) {
            return not_impl_err!("{} has no stable hash for {t}", self.name);
        }
        Ok(Box::new(Hlls::new(self.adds, self.gives)))
    }

    fn documentation(&self) -> Option<&Documentation> {
        Some(&self.docs)
    }
}

/// `hll_estimate(sketch)`: the estimate of a sketch; NULL for NULL, and nullable only when its argument is.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Estimate {
    signature: Signature,
    docs: Documentation,
}

impl Estimate {
    fn new() -> Self {
        let binary = vec![DataType::Binary, DataType::LargeBinary, DataType::BinaryView];
        Self {
            signature: Signature::uniform(1, binary, Volatility::Immutable),
            docs: doc("Returns the approximate number of distinct values in a sketch from hll_accumulate or hll_combine: exact up to 256 values, and an estimate past that.", "hll_estimate(sketch)"),
        }
    }
}

impl ScalarUDFImpl for Estimate {
    fn name(&self) -> &str {
        "hll_estimate"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::UInt64)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let nullable = args.arg_fields.iter().any(|f| f.is_nullable());
        Ok(Arc::new(Field::new(self.name(), DataType::UInt64, nullable)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arr = args.args[0].to_array(args.number_rows)?;
        let states = Bytes::of(arr.as_ref(), "distinct-count")?;
        let mut out: Vec<Option<u64>> = Vec::with_capacity(arr.len());
        for row in 0..arr.len() {
            out.push(match states.get(row) {
                Some(state) => Some(estimate(state)?),
                None => None,
            });
        }
        Ok(ColumnarValue::Array(Arc::new(UInt64Array::from(out))))
    }

    fn documentation(&self) -> Option<&Documentation> {
        Some(&self.docs)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hashes::{mix, xxh64};
    use datafusion::arrow::array::{Float64Array, Int16Array, Int64Array, Int8Array, StringArray, TimestampMicrosecondArray, UInt16Array, UInt8Array};
    use datafusion::arrow::compute::cast;
    use datafusion::arrow::datatypes::TimeUnit;
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::datasource::MemTable;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::SessionConfig;

    fn ctx() -> SessionContext {
        crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()))
    }

    /// `sql`'s batches, or the error's words.
    async fn run(ctx: &SessionContext, sql: &str) -> std::result::Result<Vec<RecordBatch>, String> {
        crate::engine::sql(ctx, sql).await.map_err(|e| format!("{e:#}"))?.collect().await.map_err(|e| format!("{e:#}"))
    }

    /// The first column of the first row, as text ("NULL" for NULL).
    async fn text(ctx: &SessionContext, sql: &str) -> String {
        let batches = run(ctx, sql).await.unwrap();
        let c = batches[0].column(0);
        if c.is_null(0) { "NULL".to_string() } else { array_value_to_string(c, 0).unwrap() }
    }

    async fn count(ctx: &SessionContext, sql: &str) -> u64 {
        text(ctx, sql).await.parse().unwrap()
    }

    /// The first column of the first row, as BINARY (`hll_accumulate`, `hll_combine`).
    async fn bytes(ctx: &SessionContext, sql: &str) -> Vec<u8> {
        let batches = run(ctx, sql).await.unwrap();
        batches[0].column(0).as_binary::<i32>().value(0).to_vec()
    }

    /// A table `name` over these batches, one partition each.
    fn table(ctx: &SessionContext, name: &str, batches: Vec<RecordBatch>) {
        let schema = batches[0].schema();
        let parts = batches.into_iter().map(|b| vec![b]).collect();
        ctx.register_table(name, Arc::new(MemTable::try_new(schema, parts).unwrap())).unwrap();
    }

    fn batch(cols: Vec<(&str, datafusion::arrow::array::ArrayRef)>) -> RecordBatch {
        RecordBatch::try_from_iter(cols).unwrap()
    }

    /// The HyperLogLog standard error at p = 14, three of them (the test's margin, as DataFusion's).
    fn margin() -> f64 {
        3.0 * 1.04 / (NUM_REGISTERS as f64).sqrt()
    }

    #[tokio::test]
    async fn counts_are_exact_through_256_and_near_past_it() {
        let ctx = ctx();
        for n in [0u64, 1, 200, 256, 257, 1_000, 100_000] {
            let values = format!("(SELECT unnest(generate_series(1, {n})) AS v)");
            let got = count(&ctx, &format!("SELECT approx_distinct(v) FROM {values}")).await;
            let via_sketch = count(&ctx, &format!("SELECT hll_estimate(hll_accumulate(v)) FROM {values}")).await;
            assert_eq!(got, via_sketch, "n = {n}");
            if n <= 256 {
                assert_eq!(got, n);
            } else {
                assert!(((got as f64) - n as f64).abs() <= margin() * n as f64, "n = {n}: got {got}");
            }
        }
    }

    /// 20,000 values cut into seven parts by `mix(i) % 7`: the parts' sketches merge to the sketch of everything, in
    /// either order, and the estimate is `approx_distinct`'s over everything.
    #[tokio::test]
    async fn merged_parts_equal_the_whole() {
        let ctx = ctx();
        let xs: Vec<i64> = (0..20_000).collect();
        let parts: Vec<i64> = xs.iter().map(|&i| (mix(i as u64) % 7) as i64).collect();
        table(&ctx, "t", vec![batch(vec![("x", Arc::new(Int64Array::from(xs.clone()))), ("p", Arc::new(Int64Array::from(parts)))])]);
        let mut states = Vec::new();
        for k in 0..7 {
            states.push(bytes(&ctx, &format!("SELECT hll_accumulate(x) FROM t WHERE p = {k}")).await);
        }
        let whole = bytes(&ctx, "SELECT hll_accumulate(x) FROM t").await;
        let as_table = |rows: &[Vec<u8>]| {
            let col: BinaryArray = rows.iter().map(|r| Some(r.as_slice())).collect();
            batch(vec![("s", Arc::new(col))])
        };
        let forward: Vec<Vec<u8>> = states.clone();
        let mut backward = states.clone();
        backward.reverse();
        table(&ctx, "forward", vec![as_table(&forward)]);
        table(&ctx, "backward", vec![as_table(&backward)]);
        let a = bytes(&ctx, "SELECT hll_combine(s) FROM forward").await;
        let b = bytes(&ctx, "SELECT hll_combine(s) FROM backward").await;
        assert_eq!(a, b);
        assert_eq!(a, whole);
        let exact = count(&ctx, "SELECT approx_distinct(x) FROM t").await;
        assert_eq!(count(&ctx, "SELECT hll_estimate(hll_combine(s)) FROM forward").await, exact);
        assert_eq!(exact, count(&ctx, "SELECT hll_estimate(hll_accumulate(x)) FROM t").await);
    }

    #[tokio::test]
    async fn a_hundred_values_stay_sparse() {
        let ctx = ctx();
        let b = bytes(&ctx, "SELECT hll_accumulate(v) FROM (SELECT unnest(generate_series(1, 100)) AS v)").await;
        assert_eq!(b.len(), 1 + 8 * 100);
        assert_eq!(b[0], SPARSE);
        assert_eq!(count(&ctx, "SELECT approx_distinct(v) FROM (SELECT unnest(generate_series(1, 100)) AS v)").await, 100);
    }

    /// Groups of 1, 300 and 5,000 values: each group's count is its own alone's, through both the partial phase and
    /// the path that passes states on (`convert_to_state`, once the partial phase stops aggregating).
    #[tokio::test]
    async fn group_by_equals_each_group_alone() {
        let mut g = vec![1i64];
        let mut x = vec![42i64];
        for i in 0..600u64 {
            g.push(2);
            x.push((i % 300) as i64 * 3);
        }
        for i in 0..7_000u64 {
            g.push(3);
            x.push((i % 5_000) as i64);
        }
        let b = batch(vec![("g", Arc::new(Int64Array::from(g))), ("x", Arc::new(Int64Array::from(x)))]);
        let ctx = ctx();
        ctx.register_table("g", Arc::new(MemTable::try_new(b.schema(), vec![vec![b.clone()]]).unwrap())).unwrap();
        let mut alone = Vec::new();
        for k in [1, 2, 3] {
            alone.push(count(&ctx, &format!("SELECT approx_distinct(x) FROM g WHERE g = {k}")).await);
        }
        assert_eq!(alone[0], 1);
        assert!(((alone[1] as f64) - 300.0).abs() <= margin() * 300.0, "{}", alone[1]);
        assert!(((alone[2] as f64) - 5000.0).abs() <= margin() * 5000.0, "{}", alone[2]);
        let grouped = run(&ctx, "SELECT g, approx_distinct(x) FROM g GROUP BY g ORDER BY g").await.unwrap();
        let got: Vec<u64> = grouped[0].column(1).as_primitive::<datafusion::arrow::datatypes::UInt64Type>().values().iter().copied().collect();
        assert_eq!(got, alone);
    }

    #[tokio::test]
    async fn group_by_through_convert_to_state_equals_the_partial_path() {
        let mut g = Vec::new();
        let mut x = Vec::new();
        for i in 0..6_000u64 {
            g.push((i % 40) as i64);
            x.push(((i * 37) % 900) as i64);
        }
        let b = batch(vec![("g", Arc::new(Int64Array::from(g))), ("x", Arc::new(Int64Array::from(x)))]);
        let per = |b: &RecordBatch| {
            let quarter = b.num_rows() / 4;
            (0..4).map(|k| b.slice(k * quarter, quarter)).collect::<Vec<_>>()
        };
        let sql = "SELECT g, approx_distinct(x) FROM t GROUP BY g ORDER BY g";
        let run_with = |ratio: &'static str| {
            let b = b.clone();
            async move {
                let ctx = ctx();
                ctx.sql("SET datafusion.execution.target_partitions = 4").await.unwrap();
                ctx.sql("SET datafusion.execution.skip_partial_aggregation_probe_rows_threshold = 1").await.unwrap();
                ctx.sql(&format!("SET datafusion.execution.skip_partial_aggregation_probe_ratio_threshold = {ratio}")).await.unwrap();
                let parts = per(&b).into_iter().map(|p| vec![p]).collect();
                ctx.register_table("t", Arc::new(MemTable::try_new(b.schema(), parts).unwrap())).unwrap();
                let batches = run(&ctx, sql).await.unwrap();
                let c = batches[0].column(1).as_primitive::<datafusion::arrow::datatypes::UInt64Type>().values().to_vec();
                c
            }
        };
        // x = 37g + 580k (mod 900) for group g: 45 distinct values in each group, all exact (below 256).
        let skipped = run_with("0").await;
        let kept = run_with("1.0").await;
        assert_eq!(skipped, kept);
        assert_eq!(skipped, vec![45u64; 40]);
    }

    #[tokio::test]
    async fn widths_units_and_zeros_hash_alike() {
        let ctx = ctx();
        let narrow = bytes(&ctx, "SELECT hll_accumulate(CAST(v AS INT)) FROM (SELECT unnest(generate_series(1, 300)) AS v)").await;
        let wide = bytes(&ctx, "SELECT hll_accumulate(CAST(v AS BIGINT)) FROM (SELECT unnest(generate_series(1, 300)) AS v)").await;
        assert_eq!(narrow, wide);
        let zeros = batch(vec![("x", Arc::new(Float64Array::from(vec![0.0, -0.0])))]);
        table(&ctx, "zeros", vec![zeros]);
        assert_eq!(count(&ctx, "SELECT approx_distinct(x) FROM zeros").await, 1);
        let nans = batch(vec![("x", Arc::new(Float64Array::from(vec![f64::NAN, f64::from_bits(0x7ff8_0000_0000_0001)])))]);
        table(&ctx, "nans", vec![nans]);
        assert_eq!(count(&ctx, "SELECT approx_distinct(x) FROM nans").await, 1);
    }

    #[tokio::test]
    async fn strings_dictionaries_timestamps_and_nested_values_count() {
        let ctx = ctx();
        let words: ArrayRef = Arc::new(StringArray::from(vec![Some("a"), Some("b"), Some("a"), None]));
        table(&ctx, "words", vec![batch(vec![("s", words.clone())])]);
        assert_eq!(count(&ctx, "SELECT approx_distinct(s) FROM words").await, 2);
        let dict = cast(&words, &DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8))).unwrap();
        table(&ctx, "dict", vec![batch(vec![("s", dict)])]);
        assert_eq!(
            bytes(&ctx, "SELECT hll_accumulate(s) FROM dict").await,
            bytes(&ctx, "SELECT hll_accumulate(s) FROM words").await
        );
        let micros: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![1_000_000i64, 1_000_000, 2_000_000]));
        let seconds = cast(&micros, &DataType::Timestamp(TimeUnit::Second, None)).unwrap();
        table(&ctx, "micros", vec![batch(vec![("t", micros)])]);
        table(&ctx, "seconds", vec![batch(vec![("t", seconds)])]);
        assert_eq!(count(&ctx, "SELECT approx_distinct(t) FROM micros").await, 2);
        assert_eq!(bytes(&ctx, "SELECT hll_accumulate(t) FROM micros").await, bytes(&ctx, "SELECT hll_accumulate(t) FROM seconds").await);
        let rows = "SELECT named_struct('a', 1, 'b', CAST(NULL AS INT)) AS v UNION ALL SELECT named_struct('a', 1, 'b', 2) UNION ALL SELECT named_struct('a', 1, 'b', CAST(NULL AS INT))";
        assert_eq!(count(&ctx, &format!("SELECT approx_distinct(v) FROM ({rows}) t")).await, 2);
        let lists = "SELECT make_array(1, CAST(NULL AS INT)) AS v UNION ALL SELECT make_array(1, 2) UNION ALL SELECT make_array(1) UNION ALL SELECT make_array(1, CAST(NULL AS INT))";
        assert_eq!(count(&ctx, &format!("SELECT approx_distinct(v) FROM ({lists}) t")).await, 3);
        let json = "SELECT json_get(v, 'a') AS v FROM (VALUES ('{\"a\":1}'), ('{\"a\":\"x\"}'), ('{\"a\":1}')) t(v)";
        assert_eq!(count(&ctx, &format!("SELECT approx_distinct(v) FROM ({json}) u")).await, 2);
    }

    #[tokio::test]
    async fn null_counts_are_zero_and_nulls_are_skipped() {
        let ctx = ctx();
        assert_eq!(count(&ctx, "SELECT approx_distinct(NULL)").await, 0);
        assert_eq!(count(&ctx, "SELECT approx_distinct(CAST(NULL AS BIGINT))").await, 0);
        assert_eq!(count(&ctx, "SELECT approx_distinct(v) FROM (SELECT CAST(NULL AS BIGINT) AS v UNION ALL SELECT 5) t").await, 1);
        assert_eq!(bytes(&ctx, "SELECT hll_combine(b) FROM (SELECT arrow_cast(NULL, 'Binary') AS b) t WHERE false").await, vec![SPARSE]);
        assert_eq!(bytes(&ctx, "SELECT hll_combine(b) FROM (SELECT arrow_cast(NULL, 'Binary') AS b) t").await, vec![SPARSE]);
        assert_eq!(count(&ctx, "SELECT hll_estimate(X'01')").await, 0);
    }

    /// Refused in the same words, with no panic: the states that are not Pondra's sketches.
    #[tokio::test]
    async fn malformed_states_are_refused() {
        let ctx = ctx();
        let mut unsorted = vec![SPARSE];
        unsorted.extend_from_slice(&2u64.to_le_bytes());
        unsorted.extend_from_slice(&1u64.to_le_bytes());
        let bad: Vec<Vec<u8>> = vec![
            vec![],
            vec![7],
            vec![SPARSE, 1, 2, 3],
            unsorted,
            {
                let mut v = vec![DENSE];
                v.extend(vec![255u8; NUM_REGISTERS]);
                v
            },
        ];
        for (i, state) in bad.into_iter().enumerate() {
            let col: BinaryArray = vec![Some(state.as_slice())].into_iter().collect();
            table(&ctx, &format!("bad{i}"), vec![batch(vec![("s", Arc::new(col))])]);
            for sql in [format!("SELECT hll_estimate(s) FROM bad{i}"), format!("SELECT hll_combine(s) FROM bad{i}")] {
                let err = run(&ctx, &sql).await.expect_err(&sql);
                assert!(err.contains("not a Pondra distinct-count sketch"), "{sql}: {err}");
            }
        }
    }

    /// The pinned bytes, checked by an independent computation: xxh64 of `hll_accumulate`'s bytes (the sparse form of 1..=3,
    /// the dense form of 1..=300). A change to a hash rule or to the format changes these.
    #[tokio::test]
    async fn pinned_sketch_bytes() {
        let ctx = ctx();
        let small = bytes(&ctx, "SELECT hll_accumulate(v) FROM (SELECT unnest(generate_series(1, 3)) AS v)").await;
        assert_eq!(xxh64(&small), 0x1B6C_37CA_27B4_BCC4);
        let big = bytes(&ctx, "SELECT hll_accumulate(v) FROM (SELECT unnest(generate_series(1, 300)) AS v)").await;
        assert_eq!(big.len(), 1 + NUM_REGISTERS);
        assert_eq!(xxh64(&big), 0xFA31_B2A9_DCFF_4447);
    }

    /// `hll_estimate(hll_combine(s))` has approx_distinct's field: not nullable.
    #[tokio::test]
    async fn estimate_has_the_field_of_approx_distinct() {
        let ctx = ctx();
        let approx = crate::engine::sql(&ctx, "SELECT approx_distinct(v) FROM (SELECT 1 AS v) t").await.unwrap();
        assert!(!approx.schema().field(0).is_nullable());
        let estimate = crate::engine::sql(&ctx, "SELECT hll_estimate(hll_combine(b)) FROM (SELECT arrow_cast(NULL, 'Binary') AS b) t").await.unwrap();
        assert!(!estimate.schema().field(0).is_nullable());
    }

    /// The `GroupHll` states merged two ways give identical bytes, sparse and dense.
    #[test]
    fn merged_states_do_not_depend_on_the_order() {
        let state = |range: std::ops::Range<u64>| {
            let mut g = GroupHll::default();
            for i in range {
                g.add_hash(mix(i));
            }
            let mut out = Vec::new();
            g.encode(&mut out);
            out
        };
        for (a, b) in [(0..100u64, 50..200u64), (0..300, 150..500)] {
            let (sa, sb) = (state(a.clone()), state(b.clone()));
            let mut ab = GroupHll::default();
            ab.merge_state(&sa).unwrap();
            ab.merge_state(&sb).unwrap();
            let mut ba = GroupHll::default();
            ba.merge_state(&sb).unwrap();
            ba.merge_state(&sa).unwrap();
            let (mut x, mut y) = (Vec::new(), Vec::new());
            ab.encode(&mut x);
            ba.encode(&mut y);
            assert_eq!(x, y);
            assert_eq!(x, state(a.start..b.end));
        }
    }

    /// `x_i = (i * 97) % 257 + 1` for i in 0..256: distinct and non-zero. Their complements start at the table's last slot,
    /// so their probes wrap around to the first.
    fn table_hashes() -> (Vec<u64>, Vec<u64>) {
        let xs: Vec<u64> = (0..256u64).map(|i| (i * 97) % 257 + 1).collect();
        let complements = xs.iter().map(|&x| !x).collect();
        (xs, complements)
    }

    fn is_sparse(g: &GroupHll) -> bool {
        matches!(g, GroupHll::Sparse(_))
    }

    /// A sparse sketch's held hashes, as its bytes say them: the format byte, then the words.
    fn sparse_words(g: &GroupHll) -> Vec<u64> {
        let mut out = Vec::new();
        g.encode(&mut out);
        assert_eq!(out[0], SPARSE);
        assert_eq!((out.len() - 1) % 8, 0);
        out[1..].chunks_exact(8).map(read_word).collect()
    }

    /// The estimate of `hashes` as one dense sketch counts them.
    fn dense_count(hashes: &[u64]) -> u64 {
        let mut regs = Box::new([0u8; NUM_REGISTERS]);
        for &h in hashes {
            add_hashed(&mut regs, h);
        }
        count_from_histogram(&histogram(&regs[..]))
    }

    fn sorted(mut v: Vec<u64>) -> Vec<u64> {
        v.sort_unstable();
        v
    }

    #[test]
    fn a_zero_then_255_hashes_stay_sparse_and_the_257th_goes_dense() {
        let (xs, _) = table_hashes();
        let mut g = GroupHll::default();
        assert_eq!(g.add_hash(0), 0);
        for &x in &xs[..255] {
            g.add_hash(x);
            assert_eq!(g.add_hash(x), 0, "a held hash re-inserted changes nothing");
        }
        assert!(is_sparse(&g));
        assert_eq!(g.count(), 256);
        let mut want = vec![0];
        want.extend_from_slice(&xs[..255]);
        assert_eq!(sparse_words(&g), sorted(want.clone()));
        // one more absent hash makes 257 distinct: dense
        let delta = g.add_hash(xs[255]);
        assert!(!is_sparse(&g));
        assert_eq!(delta, NUM_REGISTERS as isize - 512 * 8, "the 512-slot table is freed");
        want.push(xs[255]);
        assert_eq!(g.count(), dense_count(&want));
    }

    #[test]
    fn two_hundred_fifty_six_hashes_then_zero_go_dense() {
        let (xs, _) = table_hashes();
        let mut g = GroupHll::default();
        for &x in &xs {
            g.add_hash(x);
        }
        assert!(is_sparse(&g));
        assert_eq!(g.count(), 256);
        assert_eq!(sparse_words(&g), sorted(xs.clone()));
        g.add_hash(0);
        assert!(!is_sparse(&g));
        let mut all = xs;
        all.push(0);
        assert_eq!(g.count(), dense_count(&all));
    }

    #[test]
    fn complements_wrap_and_stay_sparse_and_sorted() {
        let (_, cs) = table_hashes();
        let mut g = GroupHll::default();
        for &c in &cs {
            g.add_hash(c);
        }
        assert!(is_sparse(&g));
        assert_eq!(g.count(), 256);
        assert_eq!(sparse_words(&g), sorted(cs.clone()));
        for &c in &cs {
            assert_eq!(g.add_hash(c), 0);
        }
        assert_eq!(sparse_words(&g), sorted(cs));
    }

    /// `One` over `batches` (the bitmap path for the small types) and `Hlls` as one group over the same rows (no bitmap)
    /// give the same state bytes; a count of at most 256 is exact.
    fn assert_one_equals_grouped(batches: &[ArrayRef], distinct: u64) {
        let mut one = One::new(Hlls::new(Adds::Values, Gives::State));
        let mut grouped = Hlls::new(Adds::Values, Gives::State);
        for b in batches {
            one.update_batch(std::slice::from_ref(b)).unwrap();
            grouped.update_batch(std::slice::from_ref(b), &vec![0; b.len()], None, 1).unwrap();
        }
        let ScalarValue::Binary(Some(a)) = one.evaluate().unwrap() else {
            panic!("a binary state")
        };
        let g = grouped.evaluate(EmitTo::All).unwrap();
        assert_eq!(a, g.as_binary::<i32>().value(0));
        if distinct <= 256 {
            assert_eq!(estimate(&a).unwrap(), distinct);
        }
    }

    /// Rows cut into three batches, each made into an array.
    fn in_three<T: Clone>(rows: &[T], make: impl Fn(Vec<T>) -> ArrayRef) -> Vec<ArrayRef> {
        rows.chunks(rows.len() / 3 + 1).map(|c| make(c.to_vec())).collect()
    }

    fn distinct_of<T: std::hash::Hash + Eq + Copy>(rows: &[Option<T>]) -> u64 {
        rows.iter().flatten().copied().collect::<std::collections::HashSet<T>>().len() as u64
    }

    /// The seen bitmap of SMALLINT, TINYINT and BOOLEAN in `One` gives the grouped path's bytes, with nulls in each batch
    /// and (for the first rows of each type) a value 0 that only the nulls' storage holds.
    #[test]
    fn small_domains_hash_each_value_once_and_agree_with_the_grouped_path() {
        // SMALLINT and USMALLINT: 200 and 1,000 distinct values; a null every fourth row; 0 is never a value.
        for d in [200i64, 1_000] {
            let signed: Vec<Option<i16>> = (0..3_000i64)
                .map(|r| {
                    (r % 4 != 0).then(|| {
                        let k = (r * 7) % d;
                        (if k < d / 2 { k - d / 2 } else { k - d / 2 + 1 }) as i16
                    })
                })
                .collect();
            assert_one_equals_grouped(&in_three(&signed, |v| Arc::new(Int16Array::from(v)) as ArrayRef), distinct_of(&signed));
            let unsigned: Vec<Option<u16>> = (0..3_000i64).map(|r| (r % 4 != 0).then(|| ((r * 7) % d + 1) as u16)).collect();
            assert_one_equals_grouped(&in_three(&unsigned, |v| Arc::new(UInt16Array::from(v)) as ArrayRef), distinct_of(&unsigned));
        }
        // TINYINT and UTINYINT with all 256 values (the signed one's 0 included), and the signed one without 0.
        let all_signed: Vec<Option<i8>> = (0..1_000i64).map(|r| (r % 5 != 0).then(|| ((r * 3) % 256 - 128) as i8)).collect();
        assert_one_equals_grouped(&in_three(&all_signed, |v| Arc::new(Int8Array::from(v)) as ArrayRef), distinct_of(&all_signed));
        let no_zero_signed: Vec<Option<i8>> = (0..1_000i64)
            .map(|r| {
                (r % 5 != 0).then(|| {
                    let k = (r * 7) % 255;
                    (if k < 128 { k - 128 } else { k - 127 }) as i8
                })
            })
            .collect();
        assert_one_equals_grouped(&in_three(&no_zero_signed, |v| Arc::new(Int8Array::from(v)) as ArrayRef), distinct_of(&no_zero_signed));
        let all_unsigned: Vec<Option<u8>> = (0..1_000i64).map(|r| (r % 5 != 0).then(|| ((r * 3) % 256) as u8)).collect();
        assert_one_equals_grouped(&in_three(&all_unsigned, |v| Arc::new(UInt8Array::from(v)) as ArrayRef), distinct_of(&all_unsigned));
        let no_zero_unsigned: Vec<Option<u8>> = (0..1_000i64).map(|r| (r % 5 != 0).then(|| ((r * 7) % 255 + 1) as u8)).collect();
        assert_one_equals_grouped(&in_three(&no_zero_unsigned, |v| Arc::new(UInt8Array::from(v)) as ArrayRef), distinct_of(&no_zero_unsigned));
        // BOOLEAN: both values, and each one alone
        let both: Vec<Option<bool>> = (0..900i64).map(|r| (r % 3 != 0).then(|| r % 2 == 0)).collect();
        assert_one_equals_grouped(&in_three(&both, |v| Arc::new(BooleanArray::from(v)) as ArrayRef), distinct_of(&both));
        let only_true: Vec<Option<bool>> = (0..900i64).map(|r| (r % 3 != 0).then_some(true)).collect();
        assert_one_equals_grouped(&in_three(&only_true, |v| Arc::new(BooleanArray::from(v)) as ArrayRef), distinct_of(&only_true));
        let only_false: Vec<Option<bool>> = (0..900i64).map(|r| (r % 3 != 0).then_some(false)).collect();
        assert_one_equals_grouped(&in_three(&only_false, |v| Arc::new(BooleanArray::from(v)) as ArrayRef), distinct_of(&only_false));
    }

    /// Text and decimal values count within the margin at 1,000 and at 100,000 distinct values: the bytes and decimal
    /// hashes are as good as the integers' (scales move with `v / 100.0`).
    #[tokio::test]
    async fn text_and_decimal_values_count_within_the_margin() {
        let ctx = ctx();
        for n in [1_000u64, 100_000] {
            let values = format!("(SELECT unnest(generate_series(1, {n})) AS v)");
            for expr in ["CAST(v AS VARCHAR)", "arrow_cast(CAST(v AS VARCHAR), 'Utf8View')", "CAST(v AS DECIMAL(15,2))", "CAST(v / 100.0 AS DECIMAL(15,2))"] {
                let got = count(&ctx, &format!("SELECT approx_distinct({expr}) FROM {values} t")).await;
                let via_sketch = count(&ctx, &format!("SELECT hll_estimate(hll_accumulate({expr})) FROM {values} t")).await;
                assert_eq!(got, via_sketch, "{expr}, n = {n}");
                assert!(((got as f64) - n as f64).abs() <= margin() * n as f64, "{expr}, n = {n}: got {got}");
            }
        }
    }
}
