//! A percentile sketch whose state is a function of the multiset of values alone: any split of the input, any order, any
//! node count and any merge tree give the same bytes and the same answers. The SQL face is at the end of the module: the
//! aggregates and the estimate, registered by `register`.
//!
//! Up to `EXACT_MAX` values the sketch keeps them all, and answers exactly as Postgres's `percentile_cont` does (the
//! interpolation `lo + f * (hi - lo)`), except that equal neighbours answer themselves. Past `EXACT_MAX` it keeps counts
//! in buckets of a log-scale index: each bucket is 1/100 of an octave wide, so every estimate of an order statistic is
//! within 0.5% of it (a subnormal reads as 0.0, an absolute error below 2.3e-308). The interpolated answer is within 0.5%
//! too when both neighbours share a sign, and within 0.5% of the larger |neighbour| when they straddle 0.
//!
//! Every value is normalized on the way in: -0.0 becomes 0.0 and any NaN becomes `f64::NAN`'s bits, so equal multisets
//! give equal bytes. The bucket of a value is computed from its bits alone (no `ln`, `log2`, `powi`, `powf`), so the
//! buckets, and so the bytes, are the same on every platform.
//!
//! # Encoding (stable: any later build reads it)
//!
//! Byte 0 is the form: `1` (EXACT) or `2` (BUCKETS). The empty sketch is `[1, 0, 0, 0, 0]`.
//! - EXACT: u32 LE n, then n f64 LE values (`to_bits`), ascending by `total_cmp`.
//! - BUCKETS: u64 LE n, f64 LE min, f64 LE max, then u64 LE zero, nan, pos_inf, neg_inf; then the positive buckets and
//!   then the negative ones, each as a store: a u32 LE count of its nonzero buckets, then per bucket, ascending by index,
//!   the index as an unsigned LEB128 varint of (index - previous index, the previous starting at 0), then the count as an
//!   unsigned LEB128 varint.
//!
//! `decode` refuses every other byte string, so every state it accepts is the one `encode` writes. A state that is only read or
//! passed on (`quantile_in`, `check`) costs a few of its bytes, not all: its form and its size are checked and the values that
//! are read, not the order of the others, so a view's groups are answered at the cost of a group each.

use std::collections::BTreeMap;
use std::fmt::Display;
use std::mem::size_of;

use std::sync::Arc;

use crate::held_states::{Held, Merged};
use crate::hll::{doc, filter_to_nulls, for_counted, valid_at, Adds, Bytes, To};
use datafusion::arrow::array::{new_null_array, Array, ArrayRef, AsArray, BinaryViewArray, BinaryViewBuilder, BooleanArray, Float64Array, RecordBatch};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::{cast, interleave};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Float64Type, Schema};
use datafusion::common::types::{logical_float64, NativeType};
use datafusion::common::{exec_err, internal_err, not_impl_err, plan_err, DataFusionError, Result as DfResult, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::{format_state_name, AggregateOrderSensitivity};
use datafusion::logical_expr::{Accumulator, AggregateUDF, AggregateUDFImpl, Coercion, ColumnarValue, Documentation, EmitTo, GroupsAccumulator, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature, TypeSignatureClass, Volatility};
use datafusion::physical_expr_common::physical_expr::PhysicalExpr;
use datafusion::prelude::SessionContext;

/// The most values kept as they are. A sketch with more values is buckets: its kind is a function of its count alone.
pub const EXACT_MAX: usize = 1024;

/// The form byte of an exact sketch (the values kept).
const EXACT: u8 = 1;
/// The form byte of a bucketed sketch (the counts kept).
const BUCKETS: u8 = 2;
/// The most slots a store's window holds. An index that would need a wider window counts in the store's `far` map.
const WINDOW_MAX: usize = 4096;
/// The first and last bucket index: exponents 1 to 2046, 100 buckets each.
const INDEX_MIN: i32 = 100;
const INDEX_MAX: i32 = 204_699;
/// The heap bytes an entry of a store's `far` map is counted at (its key, its count and the node's share).
const FAR_ENTRY_BYTES: usize = 24;

/// A percentile sketch (the module doc says what it is). `Default` is the empty sketch.
#[derive(Debug, Clone)]
pub struct Quantiles {
    kind: Kind,
}

#[derive(Debug, Clone)]
enum Kind {
    /// The values, normalized; `sorted` is false after an add (they are sorted when read).
    Exact { values: Vec<f64>, sorted: bool },
    /// Past `EXACT_MAX` values: the counts. Boxed, so a small group costs one Vec.
    Buckets(Box<Buckets>),
}

impl Default for Quantiles {
    fn default() -> Self {
        Self::new()
    }
}

impl Quantiles {
    /// The empty sketch: no values, so `count()` is 0.
    pub fn new() -> Self {
        Self { kind: Kind::Exact { values: Vec::new(), sorted: true } }
    }

    /// Adds one value (the caller skips NULLs). NaN and the infinities count.
    pub fn add(&mut self, x: f64) {
        let x = normal(x);
        if let Kind::Exact { values, sorted } = &mut self.kind {
            if values.len() < EXACT_MAX {
                values.push(x);
                *sorted = false;
                return;
            }
        }
        self.buckets().add(x);
    }

    /// Adds every value of `xs`: the same sketch as `add` in a loop, with the kind matched once.
    pub fn add_all(&mut self, xs: &[f64]) {
        let mut rest = xs;
        if let Kind::Exact { values, sorted } = &mut self.kind {
            let take = (EXACT_MAX - values.len()).min(rest.len());
            values.extend(rest[..take].iter().map(|&x| normal(x)));
            if take > 0 {
                *sorted = false;
            }
            rest = &rest[take..];
        }
        if rest.is_empty() {
            return;
        }
        let b = self.buckets();
        for &x in rest {
            b.add(normal(x));
        }
    }

    /// Merges `other` into this sketch: the union of the two multisets.
    pub fn merge(&mut self, other: &Quantiles) {
        match &other.kind {
            Kind::Exact { values, sorted: theirs_sorted } => {
                if let Kind::Exact { values: mine, sorted } = &mut self.kind {
                    if mine.len() + values.len() <= EXACT_MAX {
                        *sorted = mine.is_empty() && *theirs_sorted;
                        mine.extend_from_slice(values);
                        return;
                    }
                }
                let b = self.buckets();
                for &x in values {
                    b.add(x);
                }
            }
            Kind::Buckets(theirs) => self.buckets().merge(theirs),
        }
    }

    /// The values added, NaN and infinities included.
    pub fn count(&self) -> u64 {
        match &self.kind {
            Kind::Exact { values, .. } => values.len() as u64,
            Kind::Buckets(b) => b.n,
        }
    }

    /// The `p`-quantile, as percentile_cont answers it: `quantile_by(p, Rank::Cont)`.
    pub fn quantile(&mut self, p: f64) -> Option<f64> {
        self.quantile_by(p, Rank::Cont)
    }

    /// The `p`-quantile at `rank`'s position among the values: None when `count()` is 0. `p` is clamped to [0, 1]; a NaN
    /// `p` gives NaN. Sorts the exact values when they are unsorted, hence `&mut self`.
    pub fn quantile_by(&mut self, p: f64, rank: Rank) -> Option<f64> {
        match &mut self.kind {
            Kind::Exact { values, sorted } => {
                sort(values, sorted);
                quantile_at(values.len() as u64, p, rank, |k, next| (values[k as usize], if next { values[k as usize + 1] } else { 0.0 }))
            }
            Kind::Buckets(b) => quantile_at(b.n, p, rank, |k, next| b.kth_pair(k, next)),
        }
    }

    /// The `p`-quantile of the sketch that `bytes` encode, as `decode` and then `quantile` answer it: an exact sketch's one or
    /// two values are read where they lie, and refused if `encode` never writes them there.
    pub fn quantile_in(bytes: &[u8], p: f64) -> Result<Option<f64>, String> {
        let Some((&EXACT, body)) = bytes.split_first() else {
            return Ok(Self::decode(bytes)?.quantile(p));
        };
        let values = sized(body)?;
        let mut fits = true;
        let answer = quantile_at(values.len() as u64, p, Rank::Cont, |k, next| {
            let read = &values[k as usize..][..1 + next as usize];
            fits = written(read);
            (f64::from_le_bytes(read[0]), read.get(1).map_or(0.0, |v| f64::from_le_bytes(*v)))
        });
        if fits { Ok(answer) } else { misfit(values) }
    }

    /// Refuses bytes that are no sketch by their form or their size: what an exact one costs is the same however many values
    /// it holds. Their order is `decode`'s to check, which every merge goes through.
    pub fn check(bytes: &[u8]) -> Result<(), String> {
        match bytes.split_first() {
            Some((&EXACT, body)) => sized(body).map(|_| ()),
            _ => Self::decode(bytes).map(|_| ()),
        }
    }

    /// Appends the sketch's stable bytes (the module doc's encoding) to `out`.
    pub fn encode(&mut self, out: &mut Vec<u8>) {
        match &mut self.kind {
            Kind::Exact { values, sorted } => {
                sort(values, sorted);
                out.push(EXACT);
                out.extend_from_slice(&(values.len() as u32).to_le_bytes());
                let at = out.len();
                out.resize(at + size_of_val(values.as_slice()), 0);
                for (to, v) in out[at..].as_chunks_mut().0.iter_mut().zip(values) {
                    *to = v.to_le_bytes();
                }
            }
            Kind::Buckets(b) => {
                out.push(BUCKETS);
                b.encode(out);
            }
        }
    }

    /// Reads a sketch's bytes. Anything that is not an encoding `encode` writes is an Err (never a panic, and no
    /// allocation from a length before it is checked).
    pub fn decode(bytes: &[u8]) -> Result<Quantiles, String> {
        let Some((&form, body)) = bytes.split_first() else {
            return refuse("no bytes (a sketch has at least its form byte)");
        };
        let kind = match form {
            EXACT => Kind::Exact { values: exact(body)?.iter().map(|v| f64::from_le_bytes(*v)).collect(), sorted: true },
            BUCKETS => {
                let mut r = Reader { bytes: body, at: 0 };
                let b = Buckets::read(&mut r)?;
                r.end()?;
                Kind::Buckets(Box::new(b))
            }
            f => return refuse(format!("its first byte is {f}, neither {EXACT} (exact) nor {BUCKETS} (buckets)")),
        };
        Ok(Quantiles { kind })
    }

    /// The heap bytes held, plus the struct itself (for an Accumulator's `size()`).
    pub fn size(&self) -> usize {
        size_of::<Self>()
            + match &self.kind {
                Kind::Exact { values, .. } => values.capacity() * size_of::<f64>(),
                Kind::Buckets(b) => size_of::<Buckets>() + b.pos.heap() + b.neg.heap(),
            }
    }

    /// This sketch as buckets: converted first if it is exact (every value added to an empty one).
    fn buckets(&mut self) -> &mut Buckets {
        if let Kind::Exact { values, .. } = &self.kind {
            let mut b = Buckets::new();
            for &v in values {
                b.add(v);
            }
            self.kind = Kind::Buckets(Box::new(b));
        }
        match &mut self.kind {
            Kind::Buckets(b) => b,
            Kind::Exact { .. } => unreachable!("converted above"),
        }
    }
}

/// A value as it is stored: -0.0 is 0.0, and any NaN is `f64::NAN` (so equal multisets give equal bytes).
fn normal(x: f64) -> f64 {
    if x.is_nan() {
        f64::NAN
    } else if x == 0.0 {
        0.0
    } else {
        x
    }
}

/// Sorts the exact values by `total_cmp` (equal by it means equal bits, once normalized), unless they are sorted. The
/// stable sort: it merges the runs that merged sketches leave, where the unstable one starts over.
fn sort(values: &mut [f64], sorted: &mut bool) {
    if !*sorted {
        values.sort_by(f64::total_cmp);
        *sorted = true;
    }
}

/// The values of an exact sketch, in ascending order, from its bytes after the form byte: refused unless `encode` wrote
/// them.
fn exact(body: &[u8]) -> Result<&[[u8; 8]], String> {
    let values = sized(body)?;
    if written(values) { Ok(values) } else { misfit(values) }
}

/// The values of an exact sketch from its bytes after the form byte: refused unless there are as many as it says. What they
/// are isn't looked at (`written`).
fn sized(body: &[u8]) -> Result<&[[u8; 8]], String> {
    let mut r = Reader { bytes: body, at: 0 };
    let n = r.word32()? as usize;
    if n > EXACT_MAX {
        return refuse(format!("an exact sketch holds up to {EXACT_MAX} values, not {n}"));
    }
    let values = r.take(n * 8)?.as_chunks().0;
    r.end()?;
    Ok(values)
}

/// Whether `encode` writes these values one after another: each canonical, in ascending order. One pass with no way out of it,
/// which the compiler does several values at a time; `misfit` then says what is wrong.
fn written(values: &[[u8; 8]]) -> bool {
    let place = |v: &[u8; 8]| place(u64::from_le_bytes(*v));
    let (least, most, nan, minus_zero) = (place(&f64::NEG_INFINITY.to_le_bytes()), place(&f64::INFINITY.to_le_bytes()), place(&f64::NAN.to_le_bytes()), place(&(-0.0f64).to_le_bytes()));
    let canonical = values.iter().map(place).fold(true, |ok, k| ok & (((k >= least) & (k <= most) & (k != minus_zero)) | (k == nan)));
    canonical & values.iter().zip(values.iter().skip(1)).fold(true, |ok, (a, b)| ok & (place(a) <= place(b)))
}

/// Where a value's bits stand in `total_cmp`'s order.
fn place(bits: u64) -> i64 {
    let bits = bits as i64;
    bits ^ (((bits >> 63) as u64) >> 1) as i64
}

/// The refusal of values that `encode` doesn't write: the first of them.
#[cold]
fn misfit<T>(values: &[[u8; 8]]) -> Result<T, String> {
    let mut last = f64::from_bits(u64::MAX); // (the first in `total_cmp`'s order)
    for v in values {
        let x = canonical(u64::from_le_bytes(*v))?;
        if last.total_cmp(&x).is_gt() {
            break;
        }
        last = x;
    }
    refuse("exact values are not in ascending order")
}

/// An f64 by its bits, refused unless canonical: encode never writes -0.0, or a NaN other than `f64::NAN`'s bits.
fn canonical(bits: u64) -> Result<f64, String> {
    if bits == (-0.0f64).to_bits() {
        return refuse("a value is -0.0 (encode writes 0.0)");
    }
    let x = f64::from_bits(bits);
    if x.is_nan() && bits != f64::NAN.to_bits() {
        return refuse("a NaN is not f64::NAN's bits");
    }
    Ok(x)
}

/// Where the `p`-quantile of n values sits among them (0-based, between two neighbours when it has a fraction).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rank {
    /// percentile_cont's: p(n - 1). `approx_percentile_cont` and `approx_median`.
    Cont,
    /// The k-th value at k + 1/2 of n, so the rank is pn - 1/2, held to the ends: how a t-digest answers few values, and so
    /// DuckDB's `approx_quantile` (1 to 4 at 0.75 is 3.5).
    Mid,
}

impl Rank {
    /// The rank of the `p`-quantile (0 <= p <= 1) among `n` (> 0) values, from 0 to n - 1.
    fn of(self, p: f64, n: u64) -> f64 {
        let last = (n - 1) as f64;
        match self {
            Rank::Cont => p * last,
            Rank::Mid => (p * n as f64 - 0.5).clamp(0.0, last),
        }
    }
}

/// The `p`-quantile at `rank`'s position among n values (`quantile_by` says how p is read), by `answer`'s `pair`.
fn quantile_at(n: u64, p: f64, rank: Rank, pair: impl FnOnce(u64, bool) -> (f64, f64)) -> Option<f64> {
    if n == 0 {
        return None;
    }
    if p.is_nan() {
        return Some(f64::NAN);
    }
    Some(answer(n, rank.of(p.clamp(0.0, 1.0), n), pair))
}

/// The value at rank `r` (0 <= r <= n - 1) of n order statistics, between two neighbours by r's fraction: `pair(k, next)` is
/// the k-th smallest (0-based) and, when `next`, the (k+1)-th. Equal neighbours answer themselves; a NaN answer is `f64::NAN`.
fn answer(n: u64, r: f64, pair: impl FnOnce(u64, bool) -> (f64, f64)) -> f64 {
    let k = r.floor() as u64;
    let f = r - k as f64;
    let v = if f == 0.0 || k.saturating_add(1) >= n {
        pair(k, false).0
    } else {
        let (lo, hi) = pair(k, true);
        if lo == hi {
            lo
        } else {
            lo + f * (hi - lo)
        }
    };
    if v.is_nan() {
        f64::NAN
    } else {
        v
    }
}

/// The bucket of a finite normal value (by |x|): its exponent bits times 100, plus the first two decimal digits of its
/// fraction. Integer arithmetic on the bits alone: the mantissa times 100 is below 2^59.
fn index(x: f64) -> i32 {
    let bits = x.abs().to_bits();
    let exp = (bits >> 52) as i32;
    let mantissa = bits & ((1u64 << 52) - 1);
    exp * 100 + ((mantissa * 100) >> 52) as i32
}

/// Where a non-NaN value falls, in value order: -inf (0), a negative bucket (1, minus its index), the zeros and
/// subnormals (2), a positive bucket (3, its index), +inf (4). `Buckets::add` counts a value in its group.
fn group(x: f64) -> (u8, i32) {
    if x == f64::NEG_INFINITY {
        (0, 0)
    } else if x == f64::INFINITY {
        (4, 0)
    } else if (x.to_bits() >> 52) & 0x7FF == 0 {
        (2, 0)
    } else if x > 0.0 {
        (3, index(x))
    } else {
        (1, -index(x))
    }
}

/// The midpoint of bucket `i`, written so it cannot overflow: 2^(e-1023) times (201 + 2k) / 200, with e = i / 100 and
/// k = i % 100. Pure and unclamped.
fn mid(i: i32) -> f64 {
    let e = (i / 100) as u64;
    let k = (i % 100) as u64;
    f64::from_bits(e << 52) * ((201 + 2 * k) as f64 / 200.0)
}

/// The counts of one sign (or of the positive values): each nonzero bucket's count by its index.
#[derive(Debug, Clone, Default)]
struct Store {
    /// The window's first index; the window is `counts` (index `offset + j` counts `counts[j]`).
    offset: i32,
    counts: Vec<u64>,
    /// Indexes outside the window, which the window could not grow to cover. No key lies inside the window.
    far: BTreeMap<i32, u64>,
}

impl Store {
    /// Counts `c` more at bucket `idx`: in the window if it covers it, else after the window grows to cover it (if its
    /// span stays within `WINDOW_MAX`), else in `far`.
    fn add(&mut self, idx: i32, c: u64) {
        if let Some(slot) = self.slot(idx) {
            *slot += c;
            return;
        }
        self.cover(idx);
        match self.slot(idx) {
            Some(slot) => *slot += c,
            None => *self.far.entry(idx).or_insert(0) += c,
        }
    }

    fn slot(&mut self, idx: i32) -> Option<&mut u64> {
        let j = i64::from(idx) - i64::from(self.offset);
        usize::try_from(j).ok().and_then(|j| self.counts.get_mut(j))
    }

    /// Grows the window to cover `idx` if the span it would need stays within `WINDOW_MAX`: to at least twice that span
    /// (and at least twice the old window), with the new room on the side the index is on, so a run of falling indexes
    /// does not move the Vec at every value. The `far` entries the new window covers move into it.
    fn cover(&mut self, idx: i32) {
        let idx = i64::from(idx);
        let old_len = self.counts.len() as i64;
        let old_lo = i64::from(self.offset);
        let (lo, hi) = if old_len == 0 {
            (idx, idx + 1)
        } else {
            (old_lo.min(idx), (old_lo + old_len).max(idx + 1))
        };
        let need = hi - lo;
        if need > WINDOW_MAX as i64 {
            return;
        }
        let len = (2 * need).max(2 * old_len).min(WINDOW_MAX as i64);
        let extra = len - need;
        let offset = if old_len > 0 && idx < old_lo { lo - extra } else { lo };
        let mut counts = vec![0u64; len as usize];
        if old_len > 0 {
            let shift = (old_lo - offset) as usize;
            counts[shift..shift + old_len as usize].copy_from_slice(&self.counts);
        }
        self.offset = offset as i32;
        self.counts = counts;
        let end = self.offset + len as i32;
        let inside: Vec<(i32, u64)> = self.far.range(self.offset..end).map(|(&i, &c)| (i, c)).collect();
        for (i, c) in inside {
            self.far.remove(&i);
            self.counts[(i - self.offset) as usize] += c;
        }
    }

    /// The nonzero buckets as (index, count), ascending by index: `far`'s below the window, the window's, then `far`'s
    /// above it.
    fn pairs(&self) -> impl DoubleEndedIterator<Item = (i32, u64)> + '_ {
        let (offset, end) = (self.offset, self.offset + self.counts.len() as i32);
        self.far
            .range(..offset)
            .map(|(&i, &c)| (i, c))
            .chain(
                self.counts
                    .iter()
                    .enumerate()
                    .filter(|&(_, &c)| c != 0)
                    .map(move |(j, &c)| (offset + j as i32, c)),
            )
            .chain(self.far.range(end..).map(|(&i, &c)| (i, c)))
    }

    /// Adds `other`'s (index, count) pairs one by one.
    fn merge(&mut self, other: &Store) {
        for (i, c) in other.pairs() {
            self.add(i, c);
        }
    }

    /// Heap bytes: the window's capacity and the `far` entries.
    fn heap(&self) -> usize {
        self.counts.capacity() * size_of::<u64>() + self.far.len() * FAR_ENTRY_BYTES
    }

    fn encode(&self, out: &mut Vec<u8>) {
        let pairs: Vec<(i32, u64)> = self.pairs().collect();
        out.extend_from_slice(&(pairs.len() as u32).to_le_bytes());
        let mut prev = 0u64;
        for (i, c) in pairs {
            let index = i as u64;
            put_varint(out, index - prev);
            put_varint(out, c);
            prev = index;
        }
    }

    /// Reads one store; returns it with the sum of its counts.
    fn read(r: &mut Reader<'_>) -> Result<(Store, u64), String> {
        let count = r.word32()? as usize;
        if count > r.left() / 2 {
            return refuse(format!("a store has {count} buckets, more than its {} bytes allow", r.left()));
        }
        let mut store = Store::default();
        let mut prev = 0u64;
        let mut total = 0u64;
        for _ in 0..count {
            let delta = r.varint(5)?;
            if delta == 0 {
                return refuse("a bucket's index delta is 0");
            }
            let Some(index) = prev.checked_add(delta) else {
                return refuse("a bucket index overflows");
            };
            if index < INDEX_MIN as u64 || index > INDEX_MAX as u64 {
                return refuse(format!("a bucket index is {index}, outside {INDEX_MIN}..={INDEX_MAX}"));
            }
            let c = r.varint(10)?;
            if c == 0 {
                return refuse("a bucket count is 0");
            }
            let Some(sum) = total.checked_add(c) else {
                return refuse("the counts overflow");
            };
            total = sum;
            store.add(index as i32, c);
            prev = index;
        }
        Ok((store, total))
    }
}

/// The BUCKETS state: the total, the extremes, the special values' counts, and the two stores.
#[derive(Debug, Clone)]
struct Buckets {
    /// Every value added, NaN included.
    n: u64,
    /// The smallest and largest non-NaN value (NaN while there is none).
    min: f64,
    max: f64,
    /// 0.0 and every subnormal.
    zero: u64,
    nan: u64,
    pos_inf: u64,
    neg_inf: u64,
    /// Positive values by index; negative values by the index of |x|.
    pos: Store,
    neg: Store,
}

impl Buckets {
    fn new() -> Self {
        Self {
            n: 0,
            min: f64::NAN,
            max: f64::NAN,
            zero: 0,
            nan: 0,
            pos_inf: 0,
            neg_inf: 0,
            pos: Store::default(),
            neg: Store::default(),
        }
    }

    /// Counts one normalized value.
    fn add(&mut self, x: f64) {
        self.n += 1;
        if x.is_nan() {
            self.nan += 1;
            return;
        }
        self.min = self.min.min(x);
        self.max = self.max.max(x);
        if x == f64::INFINITY {
            self.pos_inf += 1;
        } else if x == f64::NEG_INFINITY {
            self.neg_inf += 1;
        } else if (x.to_bits() >> 52) & 0x7FF == 0 {
            self.zero += 1;
        } else if x > 0.0 {
            self.pos.add(index(x), 1);
        } else {
            self.neg.add(index(x), 1);
        }
    }

    fn merge(&mut self, o: &Buckets) {
        self.n += o.n;
        self.min = self.min.min(o.min);
        self.max = self.max.max(o.max);
        self.zero += o.zero;
        self.nan += o.nan;
        self.pos_inf += o.pos_inf;
        self.neg_inf += o.neg_inf;
        self.pos.merge(&o.pos);
        self.neg.merge(&o.neg);
    }

    fn encode(&self, out: &mut Vec<u8>) {
        for w in [self.n, self.min.to_bits(), self.max.to_bits(), self.zero, self.nan, self.pos_inf, self.neg_inf] {
            out.extend_from_slice(&w.to_le_bytes());
        }
        self.pos.encode(out);
        self.neg.encode(out);
    }

    fn read(r: &mut Reader<'_>) -> Result<Buckets, String> {
        let n = r.word64()?;
        if n <= EXACT_MAX as u64 {
            return refuse(format!("a buckets sketch holds more than {EXACT_MAX} values, not {n}"));
        }
        let min = r.float()?;
        let max = r.float()?;
        let zero = r.word64()?;
        let nan = r.word64()?;
        let pos_inf = r.word64()?;
        let neg_inf = r.word64()?;
        if n > nan {
            if min.is_nan() || max.is_nan() {
                return refuse("the minimum or maximum is NaN, though some values are not");
            }
            if min > max {
                return refuse("the minimum is above the maximum");
            }
        } else if !min.is_nan() || !max.is_nan() {
            return refuse("the minimum or maximum is set, though every value is NaN");
        }
        let (pos, pos_sum) = Store::read(r)?;
        let (neg, neg_sum) = Store::read(r)?;
        let sum = [zero, nan, pos_inf, neg_inf, pos_sum, neg_sum].iter().try_fold(0u64, |s, &c| s.checked_add(c));
        if sum != Some(n) {
            return refuse(format!("the counts do not add up to {n}"));
        }
        let b = Buckets { n, min, max, zero, nan, pos_inf, neg_inf, pos, neg };
        if let Some((lowest, highest)) = b.ends() {
            if group(min) != lowest || group(max) != highest {
                return refuse("the minimum or maximum is not in the lowest or highest group that holds values");
            }
        }
        Ok(b)
    }

    /// The lowest and highest groups (as `group` names them) that hold a value: None when every value is NaN.
    fn ends(&self) -> Option<((u8, i32), (u8, i32))> {
        let held = [
            (self.neg_inf > 0).then_some((0, 0)),
            self.neg.pairs().next_back().map(|(i, _)| (1, -i)),
            self.neg.pairs().next().map(|(i, _)| (1, -i)),
            (self.zero > 0).then_some((2, 0)),
            self.pos.pairs().next().map(|(i, _)| (3, i)),
            self.pos.pairs().next_back().map(|(i, _)| (3, i)),
            (self.pos_inf > 0).then_some((4, 0)),
        ];
        Some((held.iter().flatten().min().copied()?, held.iter().flatten().max().copied()?))
    }

    /// The k-th smallest (0-based) and, when `next`, the (k+1)-th, of the sorted values (the NaNs last). Requires
    /// `next` only when k + 1 < n.
    fn kth_pair(&self, k: u64, next: bool) -> (f64, f64) {
        let m = self.n - self.nan;
        // the extremes are exact; any other position is a bucket's estimate
        let edge = |i: u64| {
            if i >= m {
                Some(f64::NAN)
            } else if i == 0 {
                Some(self.min)
            } else if i == m - 1 {
                Some(self.max)
            } else {
                None
            }
        };
        let a = edge(k);
        let b = if next { edge(k + 1) } else { Some(0.0) };
        if let (Some(a), Some(b)) = (a, b) {
            return (a, b);
        }
        let (wa, wb) = self.walk(k, next.then_some(k + 1));
        (a.unwrap_or(wa), b.unwrap_or(wb))
    }

    /// One pass over the buckets in value order, answering positions `a` and `b` (both below the non-NaN count), each
    /// value clamped to [min, max].
    fn walk(&self, a: u64, b: Option<u64>) -> (f64, f64) {
        let top = b.map_or(a, |b| b.max(a));
        let groups = std::iter::once((f64::NEG_INFINITY, self.neg_inf))
            .chain(self.neg.pairs().rev().map(|(i, c)| (-mid(i), c)))
            .chain(std::iter::once((0.0, self.zero)))
            .chain(self.pos.pairs().map(|(i, c)| (mid(i), c)))
            .chain(std::iter::once((f64::INFINITY, self.pos_inf)));
        let (mut va, mut vb) = (f64::NAN, f64::NAN);
        let mut start = 0u64;
        for (v, c) in groups {
            if start > top {
                break;
            }
            if c == 0 {
                continue;
            }
            let end = start + c;
            let v = v.max(self.min).min(self.max);
            if (start..end).contains(&a) {
                va = v;
            }
            if b.is_some_and(|b| (start..end).contains(&b)) {
                vb = v;
            }
            start = end;
        }
        (va, vb)
    }
}

/// A checked read of the encoding: a cursor over the bytes after the form byte.
struct Reader<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn left(&self) -> usize {
        self.bytes.len() - self.at
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
        if n > self.left() {
            return refuse("the bytes end too soon");
        }
        let bytes: &'a [u8] = self.bytes;
        let s = &bytes[self.at..self.at + n];
        self.at += n;
        Ok(s)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], String> {
        let mut a = [0u8; N];
        a.copy_from_slice(self.take(N)?);
        Ok(a)
    }

    fn byte(&mut self) -> Result<u8, String> {
        Ok(self.array::<1>()?[0])
    }

    fn word32(&mut self) -> Result<u32, String> {
        Ok(u32::from_le_bytes(self.array()?))
    }

    fn word64(&mut self) -> Result<u64, String> {
        Ok(u64::from_le_bytes(self.array()?))
    }

    fn float(&mut self) -> Result<f64, String> {
        canonical(self.word64()?)
    }

    /// A LEB128 varint of at most `max` bytes: no bits past 64, and no overlong form (a zero last byte after the first).
    fn varint(&mut self, max: usize) -> Result<u64, String> {
        let mut v = 0u64;
        for i in 0..max {
            let b = self.byte()?;
            let bits = u64::from(b & 0x7F);
            if i == 9 && bits > 1 {
                return refuse("a varint carries bits past 64");
            }
            v |= bits << (7 * i as u32);
            if b & 0x80 == 0 {
                if i > 0 && bits == 0 {
                    return refuse("a varint has an overlong form");
                }
                return Ok(v);
            }
        }
        refuse("a varint is longer than its limit")
    }

    /// Refuses bytes after the sketch's end.
    fn end(&self) -> Result<(), String> {
        if self.left() > 0 {
            return refuse("bytes after the sketch's end");
        }
        Ok(())
    }
}

/// Appends `v` as an unsigned LEB128 varint.
fn put_varint(out: &mut Vec<u8>, mut v: u64) {
    loop {
        let b = (v & 0x7F) as u8;
        v >>= 7;
        if v == 0 {
            out.push(b);
            return;
        }
        out.push(b | 0x80);
    }
}

/// Every decode refusal goes through here: the words start the same way as hll.rs's.
fn refuse<T>(why: impl Display) -> Result<T, String> {
    Err(format!("not a Pondra percentile sketch: {why}"))
}

/// Registers the five functions in `ctx`: `approx_percentile_cont` and `approx_median` (over DataFusion's, by name), and the
/// sketch's `approx_percentile_accumulate`, `approx_percentile_combine` and `approx_percentile_estimate`.
pub fn register(ctx: &SessionContext) {
    for mode in [Mode::Percent, Mode::Median, Mode::Accumulate, Mode::Combine] {
        ctx.register_udaf(AggregateUDF::from(Percentile::new(mode)));
    }
    ctx.register_udf(ScalarUDF::new_from_impl(Estimate::new()));
}

/// The bytes of a sketch (its encoding).
fn encoded(q: &mut Quantiles) -> Vec<u8> {
    let mut out = Vec::new();
    q.encode(&mut out);
    out
}

/// The error `code` (a SQLSTATE) names, with `message`, as duck_aggs raises it.
fn coded_error(code: &'static str, message: impl Into<String>) -> DataFusionError {
    crate::codes::for_datafusion(crate::codes::coded(code, message))
}

/// What a state's bytes gave, a refusal as an execution error.
fn read<T>(from: Result<T, String>) -> DfResult<T> {
    from.or_else(|why| exec_err!("{why}"))
}

/// Merges one state's bytes into `q`; returns the change in `q`'s heap bytes.
fn merge_bytes(q: &mut Quantiles, bytes: &[u8]) -> DfResult<isize> {
    let other = read(Quantiles::decode(bytes))?;
    // every count in either sketch is at most its total, so a sum that fits keeps every count in range
    if q.count().checked_add(other.count()).is_none() {
        return exec_err!("two sketches hold {} and {} values: more than 2^64 together", q.count(), other.count());
    }
    let before = q.size();
    q.merge(&other);
    Ok(q.size() as isize - before as isize)
}

/// Adds `x` to `q`; returns the change in `q`'s heap bytes.
fn add_value(q: &mut Quantiles, x: f64) -> isize {
    let before = q.size();
    q.add(x);
    q.size() as isize - before as isize
}

/// Merges every non-NULL state of `states` into `q`, each decoded (a refusal is an execution error).
pub(crate) fn merge_states(q: &mut Quantiles, states: &dyn Array) -> DfResult<()> {
    let bytes = Bytes::of(states, "percentile")?;
    for row in 0..states.len() {
        if let Some(state) = bytes.get(row) {
            merge_bytes(q, state)?;
        }
    }
    Ok(())
}

impl Merged for Quantiles {
    fn is_empty(&self) -> bool {
        self.count() == 0
    }

    fn merge_state(&mut self, state: &[u8]) -> DfResult<isize> {
        merge_bytes(self, state)
    }

    fn check_state(state: &[u8]) -> DfResult<()> {
        read(Quantiles::check(state))
    }

    fn write_state(&mut self, out: &mut Vec<u8>) {
        self.encode(out);
    }
}

/// A literal argument's value, evaluated against no rows (as DataFusion's `get_scalar_value` does).
fn scalar_of(expr: &Arc<dyn PhysicalExpr>) -> DfResult<ScalarValue> {
    match expr.evaluate(&RecordBatch::new_empty(Arc::new(Schema::empty())))? {
        ColumnarValue::Scalar(s) => Ok(s),
        ColumnarValue::Array(_) => internal_err!("Didn't expect ColumnarValue::Array"),
    }
}

/// The percentile argument, a literal from 0 to 1 (DataFusion's `validate_percentile_expr`, with its errors).
fn percentile_arg(expr: &Arc<dyn PhysicalExpr>) -> DfResult<f64> {
    let Ok(scalar) = scalar_of(expr) else {
        return plan_err!("Percentile value for 'APPROX_PERCENTILE_CONT' must be a literal");
    };
    let p = match scalar {
        ScalarValue::Float32(Some(v)) => v as f64,
        ScalarValue::Float64(Some(v)) => v,
        ScalarValue::Float32(None) | ScalarValue::Float64(None) => {
            return plan_err!("Percentile value for 'APPROX_PERCENTILE_CONT' must be Float32 or Float64 literal (got null)");
        }
        other => {
            return plan_err!("Percentile value for 'APPROX_PERCENTILE_CONT' must be Float32 or Float64 literal (got data type {})", other.data_type());
        }
    };
    if !(0.0..=1.0).contains(&p) {
        return plan_err!("Percentile value must be between 0.0 and 1.0 inclusive, {p} is invalid");
    }
    Ok(p)
}

/// The third argument, the centroids: a literal integer above 0 (DataFusion's `validate_input_max_size_expr`). It is then
/// ignored: a sketch has no centroids.
fn centroids_arg(expr: &Arc<dyn PhysicalExpr>) -> DfResult<()> {
    let Ok(scalar) = scalar_of(expr) else {
        return plan_err!("Tdigest max_size value for 'APPROX_PERCENTILE_CONT' must be a literal");
    };
    match scalar {
        ScalarValue::UInt8(Some(_)) | ScalarValue::UInt16(Some(_)) | ScalarValue::UInt32(Some(_)) | ScalarValue::UInt64(Some(_)) => Ok(()),
        ScalarValue::Int8(Some(q)) if q > 0 => Ok(()),
        ScalarValue::Int16(Some(q)) if q > 0 => Ok(()),
        ScalarValue::Int32(Some(q)) if q > 0 => Ok(()),
        ScalarValue::Int64(Some(q)) if q > 0 => Ok(()),
        other => plan_err!("Tdigest max_size value for 'APPROX_PERCENTILE_CONT' must be UInt > 0 literal (got data type {}).", other.data_type()),
    }
}

/// The four aggregates over the sketch: `approx_percentile_cont` (x, p [, centroids], also WITHIN GROUP), `approx_median` (x),
/// and the two halves of a sketch: `approx_percentile_accumulate` (x) and `approx_percentile_combine` (a sketch).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Mode {
    Percent,
    Median,
    Accumulate,
    Combine,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Percentile {
    mode: Mode,
    name: &'static str,
    signature: Signature,
    docs: Documentation,
}

impl Percentile {
    fn new(mode: Mode) -> Self {
        let (name, signature, description, syntax) = match mode {
            Mode::Percent => {
                let x = || Coercion::new_implicit(TypeSignatureClass::Float, vec![TypeSignatureClass::Numeric], NativeType::Float64);
                let p = || Coercion::new_implicit(TypeSignatureClass::Native(logical_float64()), vec![TypeSignatureClass::Numeric], NativeType::Float64);
                let c = Coercion::new_implicit(TypeSignatureClass::Integer, vec![TypeSignatureClass::Numeric], NativeType::Int64);
                (
                    "approx_percentile_cont",
                    Signature::one_of(
                        vec![TypeSignature::Coercible(vec![x(), p()]), TypeSignature::Coercible(vec![x(), p(), c])],
                        Volatility::Immutable,
                    ),
                    "Returns the approximate percentile of input values: exact up to 1,024 values, and within 0.5% past that. Its answer is the same for any order or split of the rows. WITHIN GROUP (ORDER BY x DESC) reads the percentile from the top. A third argument (centroids) is checked and then ignored: a sketch has no centroids.",
                    "approx_percentile_cont(percentile [, centroids]) WITHIN GROUP (ORDER BY expression)",
                )
            }
            Mode::Median => (
                "approx_median",
                Signature::one_of(
                    vec![TypeSignature::Coercible(vec![Coercion::new_implicit(TypeSignatureClass::Float, vec![TypeSignatureClass::Numeric], NativeType::Float64)])],
                    Volatility::Immutable,
                ),
                "Returns the approximate median of input values: approx_percentile_cont at 0.5 (exact up to 1,024 values, within 0.5% past that).",
                "approx_median(expression)",
            ),
            Mode::Accumulate => (
                "approx_percentile_accumulate",
                Signature::one_of(
                    vec![TypeSignature::Coercible(vec![Coercion::new_implicit(
                        TypeSignatureClass::Native(logical_float64()),
                        vec![TypeSignatureClass::Numeric],
                        NativeType::Float64,
                    )])],
                    Volatility::Immutable,
                ),
                "Returns the percentile sketch of the input values, as BINARY: read a percentile with approx_percentile_estimate, and merge sketches with approx_percentile_combine. The same bytes on every build and machine.",
                "approx_percentile_accumulate(expression)",
            ),
            Mode::Combine => (
                "approx_percentile_combine",
                Signature::uniform(1, vec![DataType::Binary, DataType::LargeBinary, DataType::BinaryView], Volatility::Immutable),
                "Merges percentile sketches from approx_percentile_accumulate or approx_percentile_combine into one sketch, as BINARY. NULL sketches are skipped.",
                "approx_percentile_combine(sketch)",
            ),
        };
        Self { mode, name, signature, docs: doc(description, syntax) }
    }

    /// The sketches an aggregate of this kind starts from. Refuses DISTINCT, and checks the percentile and centroids as
    /// DataFusion does (`approx_percentile_cont` and `approx_median` are DataFusion's aggregates by name).
    fn sketches(&self, args: &AccumulatorArgs) -> DfResult<Sketches> {
        if args.is_distinct {
            return not_impl_err!("{}(DISTINCT) aggregations are not available", self.name.to_uppercase());
        }
        let answer = args.return_field.data_type().clone();
        let (adds, gives) = match self.mode {
            Mode::Percent => {
                let mut p = percentile_arg(&args.exprs[1])?;
                if args.order_bys.first().is_some_and(|s| s.options.descending) {
                    p = 1.0 - p;
                }
                if args.exprs.len() == 3 {
                    centroids_arg(&args.exprs[2])?;
                }
                (Adds::Values, Gives::Percentile { p, ty: answer })
            }
            Mode::Median => (Adds::Values, Gives::Percentile { p: 0.5, ty: answer }),
            Mode::Accumulate => (Adds::Values, Gives::Sketch),
            Mode::Combine => (Adds::States, Gives::Sketch),
        };
        Ok(Sketches::new(adds, gives))
    }
}

impl AggregateUDFImpl for Percentile {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> DfResult<DataType> {
        match self.mode {
            Mode::Percent => {
                // (DataFusion's checks, verbatim: they also refuse state types fed back to return_type)
                if arg_types.len() > 3 {
                    return plan_err!("approx_percentile_cont requires at most 3 arguments");
                }
                let Some(x) = arg_types.first() else {
                    return plan_err!("approx_percentile_cont takes a value and a percentile");
                };
                if !x.is_numeric() {
                    return plan_err!("approx_percentile_cont requires numeric input types");
                }
                if arg_types.len() == 3 && !arg_types[2].is_integer() {
                    return plan_err!("approx_percentile_cont requires integer centroids input types");
                }
                Ok(x.clone())
            }
            Mode::Median => match arg_types.first() {
                Some(x) => Ok(x.clone()),
                None => plan_err!("approx_median takes a value"),
            },
            Mode::Accumulate | Mode::Combine => Ok(DataType::BinaryView),
        }
    }

    fn default_value(&self, data_type: &DataType) -> DfResult<ScalarValue> {
        Ok(match self.mode {
            Mode::Percent | Mode::Median => ScalarValue::try_from(data_type)?,
            Mode::Accumulate | Mode::Combine => ScalarValue::BinaryView(Some(encoded(&mut Quantiles::new()))),
        })
    }

    fn is_nullable(&self) -> bool {
        matches!(self.mode, Mode::Percent | Mode::Median)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> DfResult<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(format_state_name(args.name, "sketch"), DataType::BinaryView, false))])
    }

    fn accumulator(&self, args: AccumulatorArgs) -> DfResult<Box<dyn Accumulator>> {
        Ok(Box::new(One(self.sketches(&args)?)))
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        !args.is_distinct
    }

    fn create_groups_accumulator(&self, args: AccumulatorArgs) -> DfResult<Box<dyn GroupsAccumulator>> {
        Ok(Box::new(self.sketches(&args)?))
    }

    /// The values are read in any order (the sketch is a function of the multiset), so WITHIN GROUP's order is not sorted first.
    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        AggregateOrderSensitivity::Insensitive
    }

    fn supports_within_group_clause(&self) -> bool {
        self.mode == Mode::Percent
    }

    fn documentation(&self) -> Option<&Documentation> {
        Some(&self.docs)
    }
}

/// What an aggregate gives: the percentile `p` of the sketch, as a value of type `ty` (NULL for no values; `ty` is Null for
/// a NULL column), or the sketch's bytes.
#[derive(Debug, Clone)]
enum Gives {
    Percentile { p: f64, ty: DataType },
    Sketch,
}

/// The sketches of one aggregate: one per group, the same code for `GROUP BY` and for a single group (`One`). Its heap bytes
/// are kept as a running total, each group's change taken from its `size()` before and after.
#[derive(Debug)]
struct Sketches {
    adds: Adds,
    gives: Gives,
    groups: Vec<Quantiles>,
    /// The one state that a group had, held as it came: its `groups` entry is empty.
    held: Held,
    /// Heap bytes of `groups` (each group's `size()` less the struct's own), kept as they change.
    allocated: usize,
    /// Reused workspace: one batch's valid values of one group.
    values: Vec<f64>,
}

impl Sketches {
    fn new(adds: Adds, gives: Gives) -> Self {
        Self { adds, gives, groups: Vec::new(), held: Held::default(), allocated: 0, values: Vec::new() }
    }

    fn ensure(&mut self, total: usize) {
        if total > self.groups.len() {
            self.groups.resize_with(total, Quantiles::new);
        }
    }

    fn apply(&mut self, delta: isize) {
        self.allocated = (self.allocated as isize).saturating_add(delta).max(0) as usize;
    }

    fn size(&self) -> usize {
        self.groups.capacity() * size_of::<Quantiles>() + self.held.size() + self.allocated + self.values.capacity() * size_of::<f64>()
    }

    /// The counted rows of `values[0]` (a number, read as Float64) added, each into the group `to` gives its row.
    fn update(&mut self, values: &[ArrayRef], to: To, filter: Option<&BooleanArray>, total: usize) -> DfResult<()> {
        match self.adds {
            Adds::Values => self.add_values(values, to, filter, total),
            Adds::States => self.merge(values, to, filter, total, true),
        }
    }

    fn add_values(&mut self, values: &[ArrayRef], to: To, filter: Option<&BooleanArray>, total: usize) -> DfResult<()> {
        self.ensure(total);
        let settled = self.held.settle(&mut self.groups)?;
        self.apply(settled);
        let filter_nulls = filter.map(filter_to_nulls);
        let x = cast(values[0].as_ref(), &DataType::Float64)?;
        let xs = x.as_primitive::<Float64Type>();
        let valid = NullBuffer::union(filter_nulls.as_ref(), xs.logical_nulls().as_ref());
        let vals: &[f64] = xs.values();
        let mut delta = 0;
        match to {
            To::One => {
                if valid.as_ref().is_none_or(|n| n.null_count() == 0) {
                    let g = &mut self.groups[0];
                    let before = g.size();
                    g.add_all(vals);
                    delta += g.size() as isize - before as isize;
                } else {
                    self.values.clear();
                    let kept = &mut self.values;
                    for_counted!(vals.len(), valid.as_ref(), row => {
                        kept.push(vals[row]);
                    });
                    let g = &mut self.groups[0];
                    let before = g.size();
                    g.add_all(&self.values);
                    delta += g.size() as isize - before as isize;
                }
            }
            To::Groups(gi) => {
                for_counted!(vals.len(), valid.as_ref(), row => {
                    delta += add_value(&mut self.groups[gi[row]], vals[row]);
                });
            }
        }
        self.apply(delta);
        Ok(())
    }

    /// The states of `values[0]` merged, each into the group `to` gives its row; a NULL state, or one the filter drops, is
    /// skipped. `raw`: they are a column's, not an aggregate's own, so each is checked.
    fn merge(&mut self, values: &[ArrayRef], to: To, filter: Option<&BooleanArray>, total: usize, raw: bool) -> DfResult<()> {
        self.ensure(total);
        let filter_nulls = filter.map(filter_to_nulls);
        let arr = values[0].as_ref();
        let valid = NullBuffer::union(filter_nulls.as_ref(), arr.logical_nulls().as_ref());
        let delta = match to {
            To::Groups(gi) => self.held.add(&mut self.groups, arr, gi, valid.as_ref(), raw)?,
            To::One => {
                let states = Bytes::of(arr, "percentile")?;
                let mut delta = 0;
                for_counted!(arr.len(), valid.as_ref(), row => {
                    if let Some(state) = states.get(row) {
                        delta += merge_bytes(&mut self.groups[0], state)?;
                    }
                });
                delta
            }
        };
        self.apply(delta);
        Ok(())
    }

    /// The groups `emit_to` takes, and their heap bytes given back.
    fn take(&mut self, emit_to: EmitTo) -> Vec<Quantiles> {
        let groups = emit_to.take_needed(&mut self.groups);
        let freed: usize = groups.iter().map(|g| g.size() - size_of::<Quantiles>()).sum();
        self.apply(-(freed as isize));
        groups
    }

    /// The states of the groups `emit_to` takes.
    fn states(&mut self, emit_to: EmitTo) -> DfResult<ArrayRef> {
        let mut groups = self.take(emit_to);
        let states = self.held.states(&mut groups)?;
        self.held.let_go(emit_to);
        Ok(states)
    }
}

impl GroupsAccumulator for Sketches {
    fn update_batch(&mut self, values: &[ArrayRef], group_indices: &[usize], opt_filter: Option<&BooleanArray>, total_num_groups: usize) -> DfResult<()> {
        self.update(values, To::Groups(group_indices), opt_filter, total_num_groups)
    }

    fn merge_batch(&mut self, values: &[ArrayRef], group_indices: &[usize], total_num_groups: usize) -> DfResult<()> {
        self.merge(values, To::Groups(group_indices), None, total_num_groups, false)
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> DfResult<ArrayRef> {
        let Gives::Percentile { p, ty } = self.gives.clone() else {
            return self.states(emit_to);
        };
        let mut groups = self.take(emit_to);
        if ty == DataType::Null {
            return Ok(new_null_array(&ty, groups.len()));
        }
        let answer = |(g, merged): (usize, &mut Quantiles)| match self.held.state(g) {
            Some(state) => read(Quantiles::quantile_in(state, p)),
            None => Ok(merged.quantile(p)),
        };
        let answers: Float64Array = groups.iter_mut().enumerate().map(answer).collect::<DfResult<_>>()?;
        self.held.let_go(emit_to);
        Ok(cast(&answers, &ty)?)
    }

    fn state(&mut self, emit_to: EmitTo) -> DfResult<Vec<ArrayRef>> {
        Ok(vec![self.states(emit_to)?])
    }

    /// One state per row: the one-value sketch of a counted row (through `add`, so -0.0 and NaN normalize), the state itself
    /// for `approx_percentile_combine` (checked by decode), and the empty sketch for a NULL or filtered row.
    fn convert_to_state(&self, values: &[ArrayRef], opt_filter: Option<&BooleanArray>) -> DfResult<Vec<ArrayRef>> {
        let arr = values[0].as_ref();
        let filter_nulls = opt_filter.map(filter_to_nulls);
        let empty = encoded(&mut Quantiles::new());
        Ok(vec![match self.adds {
            Adds::Values => {
                let mut builder = BinaryViewBuilder::with_capacity(arr.len());
                let x = cast(arr, &DataType::Float64)?;
                let xs = x.as_primitive::<Float64Type>();
                let valid = NullBuffer::union(filter_nulls.as_ref(), xs.logical_nulls().as_ref());
                for row in 0..xs.len() {
                    if valid_at(&valid, row) {
                        let mut one = Quantiles::new();
                        one.add(xs.value(row));
                        builder.append_value(encoded(&mut one));
                    } else {
                        builder.append_value(&empty);
                    }
                }
                Arc::new(builder.finish())
            }
            Adds::States => {
                let views = cast(arr, &DataType::BinaryView)?;
                let states = views.as_binary_view();
                let valid = NullBuffer::union(filter_nulls.as_ref(), states.nulls());
                for_counted!(states.len(), valid.as_ref(), row => {
                    read(Quantiles::check(states.value(row)))?;
                });
                if valid.as_ref().is_none_or(|n| n.null_count() == 0) {
                    views
                } else {
                    let empty = BinaryViewArray::from(vec![empty.as_slice()]);
                    let rows: Vec<(usize, usize)> = (0..states.len()).map(|row| if valid_at(&valid, row) { (0, row) } else { (1, 0) }).collect();
                    interleave(&[states, &empty], &rows)?
                }
            }
        }])
    }

    fn size(&self) -> usize {
        Sketches::size(self)
    }
}

/// One group's sketches, for an accumulator (no GROUP BY): the same `Sketches`, with its one group at index 0.
#[derive(Debug)]
struct One(Sketches);

impl Accumulator for One {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DfResult<()> {
        self.0.update(values, To::One, None, 1)
    }

    /// The state's sketch merged into the one group (`merge_states`).
    fn merge_batch(&mut self, states: &[ArrayRef]) -> DfResult<()> {
        self.0.ensure(1);
        let g = &mut self.0.groups[0];
        let before = g.size();
        merge_states(g, states[0].as_ref())?;
        let delta = g.size() as isize - before as isize;
        self.0.apply(delta);
        Ok(())
    }

    fn evaluate(&mut self) -> DfResult<ScalarValue> {
        self.0.ensure(1);
        let Sketches { groups, gives, .. } = &mut self.0;
        let g = &mut groups[0];
        Ok(match gives {
            Gives::Percentile { ty: DataType::Null, .. } => ScalarValue::Null,
            Gives::Percentile { p, ty } => ScalarValue::Float64(g.quantile(*p)).cast_to(ty)?,
            Gives::Sketch => ScalarValue::BinaryView(Some(encoded(g))),
        })
    }

    fn state(&mut self) -> DfResult<Vec<ScalarValue>> {
        self.0.ensure(1);
        Ok(vec![ScalarValue::BinaryView(Some(encoded(&mut self.0.groups[0])))])
    }

    fn size(&self) -> usize {
        self.0.size()
    }
}

/// `approx_percentile_estimate(sketch, p)`: the percentile of a sketch at p, a number from 0 to 1. NULL for a NULL sketch or
/// p, and for a sketch of no values.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Estimate {
    signature: Signature,
    docs: Documentation,
}

impl Estimate {
    fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Coercible(vec![
                    Coercion::new_exact(TypeSignatureClass::Binary),
                    Coercion::new_implicit(TypeSignatureClass::Native(logical_float64()), vec![TypeSignatureClass::Numeric], NativeType::Float64),
                ])],
                Volatility::Immutable,
            ),
            docs: doc("Returns the approximate percentile of a sketch from approx_percentile_accumulate or approx_percentile_combine, at percentile p (a number from 0 to 1): the same answer as approx_percentile_cont over the values the sketch holds. NULL for a sketch of no values.", "approx_percentile_estimate(sketch, percentile)"),
        }
    }
}

impl ScalarUDFImpl for Estimate {
    fn name(&self) -> &str {
        "approx_percentile_estimate"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Float64)
    }

    /// Decodes a scalar sketch once; reads an array's sketches where they lie, row by row.
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let n = args.number_rows;
        let ps_arr = args.args[1].to_array(n)?;
        let ps = ps_arr.as_primitive::<Float64Type>();
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let states_arr: ArrayRef = match &args.args[0] {
            ColumnarValue::Array(a) => Arc::clone(a),
            ColumnarValue::Scalar(s) => s.to_array_of_size(1)?,
        };
        // (a bare NULL is Null-typed: the signature does not coerce it to BINARY, and it is NULL for every row)
        if states_arr.data_type() == &DataType::Null {
            return Ok(ColumnarValue::Array(Arc::new(Float64Array::new_null(n))));
        }
        let states = Bytes::of(states_arr.as_ref(), "percentile")?;
        let mut once = if scalar { Some(states.get(0).map(|b| read(Quantiles::decode(b))).transpose()?) } else { None };
        let mut out: Vec<Option<f64>> = Vec::with_capacity(n);
        for row in 0..n {
            if ps.is_null(row) {
                out.push(None);
                continue;
            }
            let p = ps.value(row);
            if !(0.0..=1.0).contains(&p) {
                return Err(coded_error("22003", format!("approx_percentile_estimate's percentile is a number from 0 to 1: not {p}")));
            }
            out.push(match once.as_mut() {
                Some(q) => q.as_mut().and_then(|q| q.quantile(p)),
                None => match states.get(row) {
                    Some(state) => read(Quantiles::quantile_in(state, p))?,
                    None => None,
                },
            });
        }
        Ok(ColumnarValue::Array(Arc::new(Float64Array::from(out))))
    }

    fn documentation(&self) -> Option<&Documentation> {
        Some(&self.docs)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// splitmix64 over a seed: a small deterministic generator (the tests need no crate).
    struct Rng(u64);

    impl Rng {
        fn word(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        }

        /// A uniform in [0, 1).
        fn unit(&mut self) -> f64 {
            (self.word() >> 11) as f64 / (1u64 << 53) as f64
        }

        /// A uniform index below `n` (n > 0).
        fn below(&mut self, n: usize) -> usize {
            (self.word() % n as u64) as usize
        }
    }

    /// The number of distributions `draw` makes (test 3's six).
    const DISTS: usize = 6;

    /// One value of distribution `d`: uniform(1, 1e6); exp of a uniform in [-20, 20]; uniform(-1e3, 1e3); small ints 0..50
    /// with ties; the constant 7.5; two values (1 and 2).
    fn draw(d: usize, r: &mut Rng) -> f64 {
        match d {
            0 => 1.0 + r.unit() * 999_999.0,
            1 => (-20.0 + 40.0 * r.unit()).exp(),
            2 => -1000.0 + 2000.0 * r.unit(),
            3 => r.below(50) as f64,
            4 => 7.5,
            _ => 1.0 + r.below(2) as f64,
        }
    }

    /// The edge mix: infinities, NaN, zeros, a subnormal, f64::MAX and f64::MIN_POSITIVE.
    const EDGES: [f64; 8] = [
        f64::INFINITY,
        f64::NEG_INFINITY,
        f64::NAN,
        0.0,
        -0.0,
        f64::from_bits(1),
        f64::MAX,
        f64::MIN_POSITIVE,
    ];

    /// The quantiles every check asks for.
    const PS: [f64; 9] = [0.0, 0.01, 0.1, 0.25, 0.5, 0.75, 0.9, 0.99, 1.0];

    /// n values of distribution `d`; with `edges`, every seventh value is an edge (in turn).
    fn sample(d: usize, n: usize, seed: u64, edges: bool) -> Vec<f64> {
        let mut r = Rng(seed);
        (0..n)
            .map(|i| if edges && i % 7 == 0 { EDGES[(i / 7) % EDGES.len()] } else { draw(d, &mut r) })
            .collect()
    }

    /// A sketch of `xs`, one add at a time.
    fn by_add(xs: &[f64]) -> Quantiles {
        let mut q = Quantiles::new();
        for &x in xs {
            q.add(x);
        }
        q
    }

    /// `xs`'s `p`-quantile from a fresh sketch.
    fn at(xs: &[f64], p: f64) -> f64 {
        by_add(xs).quantile(p).unwrap()
    }

    fn bytes_of(q: &mut Quantiles) -> Vec<u8> {
        let mut out = Vec::new();
        q.encode(&mut out);
        out
    }

    fn hex(q: &mut Quantiles) -> String {
        bytes_of(q).iter().map(|b| format!("{b:02X}")).collect()
    }

    fn leb(v: u64) -> Vec<u8> {
        let mut out = Vec::new();
        put_varint(&mut out, v);
        out
    }

    /// The plain reference: sort with total_cmp, the three rules, the same expression as `answer`.
    fn reference(values: &[f64], p: f64) -> f64 {
        let mut v: Vec<f64> = values.iter().map(|&x| normal(x)).collect();
        v.sort_unstable_by(f64::total_cmp);
        let n = v.len();
        let r = p * (n - 1) as f64;
        let k = r.floor() as usize;
        let f = r - k as f64;
        let out = if f == 0.0 || k + 1 == n {
            v[k]
        } else if v[k] == v[k + 1] {
            v[k]
        } else {
            v[k] + f * (v[k + 1] - v[k])
        };
        if out.is_nan() {
            f64::NAN
        } else {
            out
        }
    }

    /// The k-th order statistic of a buckets sketch, as the estimate.
    fn kth_of(q: &Quantiles, k: u64) -> f64 {
        match &q.kind {
            Kind::Buckets(b) => b.kth_pair(k, false).0,
            Kind::Exact { .. } => panic!("expected buckets"),
        }
    }

    /// `est` is within `tol` of `t` (exactly, for an infinity or a zero).
    fn within(est: f64, t: f64, tol: f64) -> bool {
        if t.is_infinite() || t == 0.0 {
            est == t
        } else {
            (est - t).abs() <= tol * t.abs() * (1.0 + 1e-12)
        }
    }

    /// Asks every quantile of a state, merges it into a sketch and encodes that: none of it may panic.
    fn touch(q: &mut Quantiles) {
        for &p in &PS {
            let _ = q.quantile(p);
        }
        let mut merged = by_add(&[1.0, 2.0]);
        merged.merge(q);
        let _ = bytes_of(&mut merged);
    }

    /// decode refuses `bytes`, and the refusal says `why` in the Pondra prefix; so does the median that doesn't decode, and
    /// `check`, unless the fault is in the values of an exact sketch, which it doesn't look at.
    fn refused(bytes: &[u8], why: &str) {
        match Quantiles::decode(bytes) {
            Ok(_) => panic!("accepted, should be refused ({why}): {bytes:02x?}"),
            Err(e) => {
                assert!(e.starts_with("not a Pondra percentile sketch: ") && e.contains(why), "{why}: {e}");
                assert_eq!(Quantiles::quantile_in(bytes, 0.5).unwrap_err(), e);
                match bytes.split_first() {
                    Some((&EXACT, body)) if sized(body).is_ok() => assert_eq!(Quantiles::check(bytes), Ok(())),
                    _ => assert_eq!(Quantiles::check(bytes).unwrap_err(), e),
                }
            }
        }
    }

    /// A BUCKETS state's head: form 2, n, min, max, zero, nan, and no infinities. The stores follow.
    fn head(n: u64, min: f64, max: f64, zero: u64, nan: u64) -> Vec<u8> {
        let mut out = vec![BUCKETS];
        for w in [n, min.to_bits(), max.to_bits(), zero, nan, 0, 0] {
            out.extend_from_slice(&w.to_le_bytes());
        }
        out
    }

    fn u32_le(v: u32) -> Vec<u8> {
        v.to_le_bytes().to_vec()
    }

    /// Encodes round trip: encode, decode, encode gives the same bytes.
    fn round_trips(mut q: Quantiles) {
        let b = bytes_of(&mut q);
        let mut back = Quantiles::decode(&b).unwrap();
        assert_eq!(bytes_of(&mut back), b);
        Quantiles::check(&b).unwrap();
        for p in [0.0, 0.01, 0.5, 0.73, 1.0, f64::NAN] {
            assert_eq!(Quantiles::quantile_in(&b, p).unwrap().map(f64::to_bits), q.quantile(p).map(f64::to_bits), "at {p}");
        }
    }

    /// A small sketch answers as percentile_cont, bit for bit.
    #[test]
    fn a_small_sketch_answers_as_percentile_cont() {
        for &n in &[1usize, 2, 3, 10, 1000, 1024] {
            for d in 0..DISTS {
                for edges in [false, true] {
                    let xs = sample(d, n, 1 + (n * 31 + d) as u64, edges);
                    let mut q = by_add(&xs);
                    for &p in &PS {
                        let got = q.quantile(p).unwrap();
                        assert_eq!(got.to_bits(), reference(&xs, p).to_bits(), "n {n} dist {d} edges {edges} p {p}");
                    }
                }
            }
        }
        assert_eq!(at(&[1.0, 2.0, 3.0, 4.0], 0.5), 2.5);
        assert_eq!(at(&[1.0, 2.0], 0.25), 1.25);
        assert!(at(&[f64::NEG_INFINITY, f64::INFINITY], 0.5).is_nan());
        assert_eq!(at(&[f64::INFINITY, f64::INFINITY], 0.5), f64::INFINITY);
        assert_eq!(at(&[1.0, f64::NAN], 0.0), 1.0);
        assert!(at(&[1.0, f64::NAN], 0.5).is_nan());
        assert!(at(&[1.0, f64::NAN], 1.0).is_nan());
    }

    /// `Rank::Mid` answers as DuckDB 2.0's approx_quantile does over few values (its t-digest's midpoint rule), held to the
    /// ends; past the exact values it stays within 0.5% of the same rule over the values.
    #[test]
    fn the_midpoint_rank_answers_as_duckdb() {
        let mid = |xs: &[f64], p: f64| by_add(xs).quantile_by(p, Rank::Mid).unwrap();
        let four = [1.0, 2.0, 3.0, 4.0];
        assert_eq!([0.25, 0.5, 0.75].map(|p| mid(&four, p)), [1.5, 2.5, 3.5]);
        assert_eq!([0.0, 0.1, 1.0].map(|p| mid(&four, p)), [1.0, 1.0, 4.0]);
        let ten: Vec<f64> = (1..=10).map(f64::from).collect();
        assert_eq!([0.1, 0.9].map(|p| mid(&ten, p)), [1.5, 9.5]);
        let twelve: Vec<f64> = (0..12).map(|i| i as f64 * 1.5).collect();
        assert_eq!([0.25, 0.75].map(|p| mid(&twelve, p)), [3.75, 12.75]);
        let many: Vec<f64> = (1..=100_000).map(f64::from).collect();
        for p in [0.1, 0.25, 0.5, 0.75, 0.9] {
            let want = p * 100_000.0 + 0.5;
            let got = mid(&many, p);
            assert!((got - want).abs() <= want * 0.005, "p {p}: {got} vs {want}");
        }
    }

    /// Any split, order or merge tree of the same values gives the same bytes and answers.
    #[test]
    fn any_split_and_order_merges_to_the_same_bytes() {
        for &n in &[5usize, 1024, 1025, 5000, 100_000] {
            for d in 0..DISTS {
                let seed = (n * 7 + d) as u64;
                let xs = sample(d, n, seed, true);
                let mut whole = by_add(&xs);
                let want = bytes_of(&mut whole);
                let mut r = Rng(seed ^ 0xABCD);
                let mut cuts: Vec<usize> = (0..r.below(8)).map(|_| r.below(n + 1)).collect();
                cuts.sort_unstable();
                let mut bounds = vec![0];
                bounds.extend(cuts);
                bounds.push(n);
                let mut parts: Vec<Quantiles> = Vec::new();
                for (i, w) in bounds.windows(2).enumerate() {
                    let part = &xs[w[0]..w[1]];
                    let mut q = if i % 2 == 0 {
                        by_add(part)
                    } else {
                        let mut q = Quantiles::new();
                        q.add_all(part);
                        q
                    };
                    if i % 2 == 0 {
                        let b = bytes_of(&mut q);
                        q = Quantiles::decode(&b).unwrap();
                    }
                    parts.push(q);
                }
                let mut order: Vec<usize> = (0..parts.len()).collect();
                for i in (1..order.len()).rev() {
                    order.swap(i, r.below(i + 1));
                }
                let fold = |idx: &[usize]| {
                    let mut acc = Quantiles::new();
                    for &i in idx {
                        acc.merge(&parts[i]);
                    }
                    acc
                };
                let half = order.len() / 2;
                let mut left = fold(&order[..half]);
                let right = fold(&order[half..]);
                let mut right_first = right.clone();
                right_first.merge(&left);
                left.merge(&right);
                left.merge(&Quantiles::new());
                assert_eq!(bytes_of(&mut left), want, "n {n} dist {d}: halves merged");
                assert_eq!(bytes_of(&mut right_first), want, "n {n} dist {d}: the other way");
                let (small, big) = xs.split_at(10.min(n));
                let mut exact_into_buckets = by_add(big);
                exact_into_buckets.merge(&by_add(small));
                let mut buckets_into_exact = by_add(small);
                buckets_into_exact.merge(&by_add(big));
                assert_eq!(bytes_of(&mut exact_into_buckets), want, "n {n} dist {d}: exact into buckets");
                assert_eq!(bytes_of(&mut buckets_into_exact), want, "n {n} dist {d}: buckets into exact");
                for &p in &PS {
                    let w = whole.quantile(p).unwrap().to_bits();
                    assert_eq!(left.quantile(p).unwrap().to_bits(), w, "n {n} dist {d} p {p}");
                    assert_eq!(buckets_into_exact.quantile(p).unwrap().to_bits(), w, "n {n} dist {d} p {p}");
                }
            }
        }
    }

    /// Past EXACT_MAX, each estimate is within 0.5% of its order statistic, and each interpolated answer within 0.5%.
    #[test]
    fn a_large_sketch_is_within_half_a_percent() {
        const TOL: f64 = 0.005;
        for &n in &[1025usize, 100_000] {
            for d in 0..DISTS {
                let xs = sample(d, n, (n + d) as u64, false);
                let mut q = by_add(&xs);
                let mut sorted = xs.clone();
                sorted.sort_unstable_by(f64::total_cmp);
                let mut ks: Vec<u64> = vec![0, 1, (n - 2) as u64, (n - 1) as u64];
                let mut r = Rng((n * 13 + d) as u64);
                ks.extend((0..300).map(|_| r.below(n) as u64));
                for k in ks {
                    let est = kth_of(&q, k);
                    let t = sorted[k as usize];
                    assert!(within(est, t, TOL), "n {n} dist {d} k {k}: {est} vs {t}");
                }
                assert_eq!(q.quantile(0.0).unwrap().to_bits(), sorted[0].to_bits());
                assert_eq!(q.quantile(1.0).unwrap().to_bits(), sorted[n - 1].to_bits());
                for &p in &PS {
                    let est = q.quantile(p).unwrap();
                    let r = p * (n - 1) as f64;
                    let k = r.floor() as usize;
                    let f = r - k as f64;
                    let (a, b) = (sorted[k], sorted[(k + 1).min(n - 1)]);
                    let t = a + f * (b - a);
                    if (a >= 0.0 && b >= 0.0) || (a <= 0.0 && b <= 0.0) {
                        assert!(within(est, t, TOL), "n {n} dist {d} p {p}: {est} vs {t}");
                    } else {
                        assert!(
                            (est - t).abs() <= TOL * a.abs().max(b.abs()) * (1.0 + 1e-12),
                            "n {n} dist {d} p {p} straddling: {est} vs {t}"
                        );
                    }
                }
            }
        }
    }

    /// Edge values are kept in both kinds: NaN sorts last, -0.0 is 0.0, quantile 0 and 1 are min and max, and no answer
    /// is below the min.
    #[test]
    fn edges_are_kept() {
        for pad in [0usize, 1025] {
            let mut xs: Vec<f64> = EDGES.to_vec();
            xs.extend((0..pad).map(|i| 1.0 + i as f64 / 1025.0));
            let mut q = by_add(&xs);
            assert_eq!(q.quantile(0.0).unwrap(), f64::NEG_INFINITY, "pad {pad}: min");
            assert!(q.quantile(1.0).unwrap().is_nan(), "pad {pad}: NaN is the largest");
            let with = |z: f64| {
                let mut ys = vec![z];
                ys.extend(vec![1.0; pad + 1]);
                by_add(&ys)
            };
            assert_eq!(bytes_of(&mut with(0.0)), bytes_of(&mut with(-0.0)), "pad {pad}: -0.0 is 0.0");
        }
        let mut ys = vec![1e-310, 2e-310];
        ys.extend((0..1025).map(|i| 1.0 + i as f64 / 1025.0));
        let mut q = by_add(&ys);
        for &p in &PS {
            let v = q.quantile(p).unwrap();
            assert!(v >= 1e-310 && v <= 2.0, "p {p}: {v}");
        }
        assert_eq!(q.quantile(0.0).unwrap().to_bits(), 1e-310f64.to_bits());
        let mut nans = by_add(&vec![f64::NAN; 2000]);
        for p in [0.0, 0.5, 1.0] {
            assert!(nans.quantile(p).unwrap().is_nan(), "2000 NaNs at {p}");
        }
        round_trips(by_add(&vec![f64::NAN; 2000]));
    }

    /// encode, decode and encode give the same bytes for the states the tests build; each refusal names its rule.
    #[test]
    fn the_bytes_round_trip_and_bad_bytes_are_refused() {
        round_trips(Quantiles::new());
        round_trips(by_add(&[1.0, 2.0]));
        round_trips(by_add(&EDGES));
        let mut padded = EDGES.to_vec();
        padded.extend(vec![1.0; 1025]);
        round_trips(by_add(&padded));
        round_trips(by_add(&sample(0, 100_000, 3, true)));

        // EXACT: the input is too short, has trailing bytes, has -0.0, a non-canonical NaN, too many values, or is unsorted
        refused(&[1, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xF0, 0x3F], "the bytes end too soon");
        refused(&[1, 0, 0, 0, 0, 9], "bytes after the sketch's end");
        let mut neg_zero = vec![EXACT, 1, 0, 0, 0];
        neg_zero.extend((-0.0f64).to_bits().to_le_bytes());
        refused(&neg_zero, "-0.0");
        let mut nan = vec![EXACT, 1, 0, 0, 0];
        nan.extend(0x7FF8_0000_0000_0001u64.to_le_bytes());
        refused(&nan, "f64::NAN's bits");
        let mut many = vec![EXACT];
        many.extend(u32_le(1025));
        many.extend(vec![0u8; 1025 * 8]);
        refused(&many, "holds up to 1024");
        let mut unsorted = vec![EXACT, 2, 0, 0, 0];
        unsorted.extend(2.0f64.to_bits().to_le_bytes());
        unsorted.extend(1.0f64.to_bits().to_le_bytes());
        refused(&unsorted, "ascending");
        // (each in a later place too, past where a pass reads several values at once)
        for bad in [(-0.0f64).to_bits(), 0x7FF8_0000_0000_0001, 0xFFF8_0000_0000_0000, 8.5f64.to_bits()] {
            for i in 0..12 {
                let mut values: Vec<u64> = (0..12).map(|v| if v == 11 { f64::NAN.to_bits() } else { (v as f64 * 0.25).to_bits() }).collect();
                values[i] = bad;
                let fits = bad == 8.5f64.to_bits() && i >= 10; // (the last but one before the NaN, or in its place)
                let bytes = [vec![EXACT], u32_le(12), values.iter().flat_map(|v| v.to_le_bytes()).collect()].concat();
                assert_eq!(Quantiles::decode(&bytes).is_ok(), fits, "{bad:x} at {i}");
                assert!(Quantiles::check(&bytes).is_ok(), "{bad:x} at {i}: its size is right");
                // (a percentile that reads the bad value and the one after it is refused; one that reads others is answered)
                assert_eq!(Quantiles::quantile_in(&bytes, (i as f64 + 0.5) / 11.0).is_ok(), fits || i == 11 && bad == 8.5f64.to_bits(), "{bad:x} at {i}");
                let far = (i + 5) % 11;
                assert!(Quantiles::quantile_in(&bytes, (far as f64 + 0.5) / 11.0).is_ok(), "{bad:x} at {i}, read at {far}");
            }
        }

        // BUCKETS: n not above EXACT_MAX; min or max NaN with values; min above max; min set with every value NaN
        let stores = [u32_le(0), u32_le(0)].concat();
        let mut small_n = head(5, 1.0, 1.0, 0, 0);
        small_n.extend(&stores);
        refused(&small_n, "more than 1024");
        let mut nan_min = head(1025, f64::NAN, 1.0, 0, 0);
        nan_min.extend(&stores);
        refused(&nan_min, "NaN, though some values are not");
        let mut inverted = head(1025, 2.0, 1.0, 0, 0);
        inverted.extend(&stores);
        refused(&inverted, "minimum is above the maximum");
        let mut all_nan = head(1025, 1.0, 1.0, 0, 1025);
        all_nan.extend(&stores);
        refused(&all_nan, "every value is NaN");

        // a store's count above (bytes left) / 2: 1,000 buckets in 4 bytes
        let mut too_many = head(1025, 1.0, 1.0, 0, 0);
        too_many.extend(u32_le(1000));
        too_many.extend(u32_le(0));
        refused(&too_many, "bytes allow");

        // an index delta of 0
        let mut delta0 = head(1025, 1.0, 1.0, 0, 0);
        delta0.extend(u32_le(1));
        delta0.extend(leb(0));
        delta0.extend(leb(1));
        delta0.extend(u32_le(0));
        refused(&delta0, "delta is 0");

        // an index outside 100..=204699: 99, then 204700
        let mut low = head(1025, 1.0, 1.0, 0, 0);
        low.extend(u32_le(1));
        low.extend(leb(99));
        low.extend(leb(1));
        low.extend(u32_le(0));
        refused(&low, "outside 100..=204699");
        let mut high = head(1025, 1.0, 1.0, 0, 0);
        high.extend(u32_le(1));
        high.extend(leb(204_700));
        high.extend(leb(1));
        high.extend(u32_le(0));
        refused(&high, "outside 100..=204699");

        // a bucket count of 0
        let mut zero_count = head(1025, 1.0, 1.0, 0, 0);
        zero_count.extend(u32_le(1));
        zero_count.extend(leb(100));
        zero_count.extend(leb(0));
        zero_count.extend(u32_le(0));
        refused(&zero_count, "count is 0");

        // counts whose sum is not n
        let mut wrong_sum = head(1025, 1.0, 1.0, 0, 0);
        wrong_sum.extend(u32_le(1));
        wrong_sum.extend(leb(102_300));
        wrong_sum.extend(leb(5));
        wrong_sum.extend(u32_le(0));
        refused(&wrong_sum, "add up to 1025");

        // a varint in an overlong form (count 1 as 0x81 0x00), a delta longer than 5 bytes, a count with bits past 64
        let mut overlong = head(1025, 1.0, 1.0, 0, 0);
        overlong.extend(u32_le(1));
        overlong.extend(leb(102_300));
        overlong.extend([0x81, 0x00]);
        overlong.extend(u32_le(0));
        refused(&overlong, "overlong form");
        let mut long_delta = head(1025, 1.0, 1.0, 0, 0);
        long_delta.extend(u32_le(1));
        long_delta.extend([0x80, 0x80, 0x80, 0x80, 0x80, 0x01]);
        long_delta.extend(leb(1));
        long_delta.extend(u32_le(0));
        refused(&long_delta, "longer than its limit");
        let mut past_64 = head(1025, 1.0, 1.0, 0, 0);
        past_64.extend(u32_le(1));
        past_64.extend(leb(102_300));
        past_64.extend([0xFF; 9]);
        past_64.push(0x7F);
        past_64.extend(u32_le(0));
        refused(&past_64, "past 64");

        // the form byte, and no bytes at all
        refused(&[], "no bytes");
        refused(&[7], "its first byte is 7, neither 1 (exact) nor 2 (buckets)");

        // 1,000 random byte strings (900 of them starting with 1 or 2): no panic, and each accepted one is usable
        let mut r = Rng(5);
        for i in 0..1000 {
            let len = r.below(64);
            let mut s: Vec<u8> = (0..len).map(|_| r.word() as u8).collect();
            if i < 900 {
                if s.is_empty() {
                    s.push(0);
                }
                s[0] = 1 + r.below(2) as u8;
            }
            if let Ok(mut q) = Quantiles::decode(&s) {
                touch(&mut q);
            }
        }

        // every truncation and every single-byte change of a valid BUCKETS state: no panic
        let mut valid = by_add(&sample(0, 1100, 11, true));
        let enc = bytes_of(&mut valid);
        assert_eq!(enc[0], BUCKETS);
        for cut in 0..enc.len() {
            let _ = Quantiles::decode(&enc[..cut]);
        }
        for at in 0..enc.len() {
            for flip in [0x01u8, 0x80, 0xFF] {
                let mut bad = enc.clone();
                bad[at] ^= flip;
                if let Ok(mut q) = Quantiles::decode(&bad) {
                    touch(&mut q);
                }
            }
        }
    }

    /// A BUCKETS state is read only with its min and max in its lowest and highest held groups, and two states merge
    /// only when their totals fit in a u64.
    #[test]
    fn the_ends_must_be_in_the_groups_and_a_merge_must_fit() {
        // 1,025 values in 1.0's bucket (index 102,300): min and max 1.0 are read, anything outside that bucket refused
        let one_bucket = |min: f64, max: f64| {
            let mut s = head(1025, min, max, 0, 0);
            s.extend(u32_le(1));
            s.extend(leb(102_300));
            s.extend(leb(1025));
            s.extend(u32_le(0));
            s
        };
        assert!(Quantiles::decode(&one_bucket(1.0, 1.0)).is_ok());
        assert!(Quantiles::decode(&one_bucket(1.001, 1.009)).is_ok());
        for (min, max) in [(0.5, 1.0), (1.0, 2.0), (-1.0, 1.0), (0.0, 1.0), (1.0, f64::INFINITY)] {
            refused(&one_bucket(min, max), "not in the lowest or highest group");
        }

        // a -inf counted, with a finite min; then min -inf, which fits
        let with_neg_inf = |min: f64| {
            let mut s = vec![BUCKETS];
            for w in [1025, min.to_bits(), 1.0f64.to_bits(), 0, 0, 0, 1] {
                s.extend_from_slice(&w.to_le_bytes());
            }
            s.extend(u32_le(1));
            s.extend(leb(102_300));
            s.extend(leb(1024));
            s.extend(u32_le(0));
            s
        };
        refused(&with_neg_inf(1.0), "not in the lowest or highest group");
        assert!(Quantiles::decode(&with_neg_inf(f64::NEG_INFINITY)).is_ok());

        // the zeros' group holds the subnormals too, of either sign
        let mut zeros = head(1025, -f64::from_bits(1), f64::from_bits(1), 1025, 0);
        zeros.extend([u32_le(0), u32_le(0)].concat());
        assert!(Quantiles::decode(&zeros).is_ok());

        // two states of 2^63 values each: the merge is refused, not wrapped
        let half = 1u64 << 63;
        let mut big = head(half, 1.0, 1.0, 0, 0);
        big.extend(u32_le(1));
        big.extend(leb(102_300));
        big.extend(leb(half));
        big.extend(u32_le(0));
        let mut q = Quantiles::decode(&big).unwrap();
        let e = merge_bytes(&mut q, &big).unwrap_err().to_string();
        assert!(e.contains("more than 2^64 together"), "{e}");
        assert_eq!(q.count(), half, "a refused merge leaves the sketch as it was");
    }

    /// The bucket index is a function of the bits alone, and the midpoint is within 0.5% of any value in its bucket.
    #[test]
    fn the_index_is_bits_alone() {
        assert_eq!(index(1.0), 102_300);
        assert_eq!(index(1.5), 102_350);
        assert_eq!(index(2.0), 102_400);
        for k in 0..100u64 {
            let m = (k << 52).div_ceil(100);
            let x = f64::from_bits(0x3FF0_0000_0000_0000 + m);
            assert_eq!(index(x), 102_300 + k as i32, "k {k}");
            if k > 0 {
                let below = f64::from_bits(0x3FF0_0000_0000_0000 + m - 1);
                assert_eq!(index(below), 102_300 + k as i32 - 1, "k {k} just below");
            }
        }
        let mut r = Rng(3);
        let span = 0x7FEF_FFFF_FFFF_FFFF - 0x0010_0000_0000_0000 + 1;
        for _ in 0..10_000 {
            let x = f64::from_bits(0x0010_0000_0000_0000 + r.word() % span);
            assert!((mid(index(x)) - x).abs() <= 0.005 * x, "x {x:e}");
        }
    }

    /// The pinned bytes of two small states, checked by hand against the encoding.
    #[test]
    fn the_bytes_are_pinned() {
        let mut empty = Quantiles::new();
        assert_eq!(hex(&mut empty), "0100000000");
        let mut two = by_add(&[1.0, 2.0]);
        assert_eq!(hex(&mut two), concat!("01", "02000000", "000000000000F03F", "0000000000000040"));
        // 1,025 copies of 1.0: BUCKETS, n = 1025, min = max = 1.0, four zero counts, then the positive store (one bucket,
        // index 102300 as the varint 9C 9F 06, count 1025 as 81 08), then an empty negative store
        let want = concat!(
            "02",
            "0104000000000000",
            "000000000000F03F",
            "000000000000F03F",
            "0000000000000000",
            "0000000000000000",
            "0000000000000000",
            "0000000000000000",
            "01000000",
            "9C9F06",
            "8108",
            "00000000"
        );
        let mut many = by_add(&vec![1.0; 1025]);
        assert_eq!(hex(&mut many), want);
        let mut batch = Quantiles::new();
        batch.add_all(&vec![1.0; 1025]);
        assert_eq!(hex(&mut batch), want);
    }

    // ---- the aggregates and the estimate, through a session ----

    use datafusion::arrow::array::{Float32Array, Int64Array};
    use datafusion::arrow::datatypes::Int64Type;
    use datafusion::datasource::MemTable;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::SessionConfig;

    async fn session_with(settings: &[&str]) -> SessionContext {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        for s in settings {
            ctx.sql(s).await.unwrap();
        }
        ctx
    }

    /// `sql`'s batches, or the error's words.
    async fn run(ctx: &SessionContext, sql: &str) -> std::result::Result<Vec<RecordBatch>, String> {
        crate::engine::sql(ctx, sql).await.map_err(|e| format!("{e:#}"))?.collect().await.map_err(|e| format!("{e:#}"))
    }

    /// The error `sql` gives, planning or running, as anyhow (for its SQLSTATE).
    async fn refusal(ctx: &SessionContext, sql: &str) -> anyhow::Error {
        match crate::engine::sql(ctx, sql).await {
            Err(e) => e,
            Ok(df) => anyhow::Error::new(df.collect().await.unwrap_err()),
        }
    }

    /// The first cell of the first row, as a ScalarValue.
    async fn value(ctx: &SessionContext, sql: &str) -> ScalarValue {
        let batches = run(ctx, sql).await.unwrap();
        ScalarValue::try_from_array(batches[0].column(0), 0).unwrap()
    }

    /// A table `name` over these batches, one partition each.
    fn table(ctx: &SessionContext, name: &str, batches: Vec<RecordBatch>) {
        let schema = batches[0].schema();
        let parts = batches.into_iter().map(|b| vec![b]).collect();
        ctx.register_table(name, Arc::new(MemTable::try_new(schema, parts).unwrap())).unwrap();
    }

    /// `batch` cut into `parts` slices of near-equal size, in order.
    fn parts_of(batch: &RecordBatch, parts: usize) -> Vec<RecordBatch> {
        let n = batch.num_rows();
        (0..parts).map(|k| batch.slice(k * n / parts, (k + 1) * n / parts - k * n / parts)).collect()
    }

    /// The first row's cells as f64 (FLOAT8, FLOAT4 and BIGINT answers).
    fn first_row(batches: &[RecordBatch]) -> Vec<f64> {
        batches[0]
            .columns()
            .iter()
            .map(|c| match ScalarValue::try_from_array(c, 0).unwrap() {
                ScalarValue::Float64(Some(v)) => v,
                ScalarValue::Float32(Some(v)) => v as f64,
                ScalarValue::Int64(Some(v)) => v as f64,
                other => panic!("not a number: {other:?}"),
            })
            .collect()
    }

    /// Every cell of `batches`, row by row, as its ScalarValue's Debug text (equal texts are equal values, bits included).
    fn cells(batches: &[RecordBatch]) -> Vec<String> {
        let mut out = vec![];
        for b in batches {
            for r in 0..b.num_rows() {
                for c in 0..b.num_columns() {
                    out.push(format!("{:?}", ScalarValue::try_from_array(b.column(c), r).unwrap()));
                }
            }
        }
        out
    }

    /// The one-column batch of `arr` named `name`.
    fn column(name: &str, arr: ArrayRef) -> RecordBatch {
        RecordBatch::try_from_iter(vec![(name, arr)]).unwrap()
    }

    /// `approx_percentile_cont(x, p)` answers what a Quantiles over the same values answers, bit for bit, for FLOAT8, FLOAT4
    /// (the answer FLOAT4) and BIGINT (the answer FLOAT8), at 10, 1,024, 1,025 and 20,000 values.
    #[tokio::test]
    async fn the_aggregate_answers_as_the_sketch() {
        let pcts: Vec<String> = PS.iter().map(|p| format!("approx_percentile_cont(x, {p:?})")).collect();
        let list = pcts.join(", ");
        for &n in &[10usize, 1024, 1025, 20_000] {
            let xs = sample(0, n, 100 + n as u64, false);
            let mut want8 = by_add(&xs);
            let f4: Vec<f64> = xs.iter().map(|&x| x as f32 as f64).collect();
            let mut want4 = by_add(&f4);
            let ints: Vec<f64> = xs.iter().map(|&x| x as i64 as f64).collect();
            let mut want_int = by_add(&ints);
            let ctx = session_with(&[]).await;
            let f8: ArrayRef = Arc::new(Float64Array::from(xs.clone()));
            let f4a: ArrayRef = Arc::new(Float32Array::from(xs.iter().map(|&x| x as f32).collect::<Vec<_>>()));
            let ia: ArrayRef = Arc::new(Int64Array::from(xs.iter().map(|&x| x as i64).collect::<Vec<_>>()));
            table(&ctx, "t8", parts_of(&column("x", f8), 3));
            table(&ctx, "t4", parts_of(&column("x", f4a), 3));
            table(&ctx, "ti", parts_of(&column("x", ia), 3));
            let got8 = first_row(&run(&ctx, &format!("SELECT {list} FROM t8")).await.unwrap());
            let got4 = first_row(&run(&ctx, &format!("SELECT {list} FROM t4")).await.unwrap());
            let goti = first_row(&run(&ctx, &format!("SELECT {list} FROM ti")).await.unwrap());
            for (i, &p) in PS.iter().enumerate() {
                assert_eq!(got8[i].to_bits(), want8.quantile(p).unwrap().to_bits(), "FLOAT8 n {n} p {p}");
                let w4 = want4.quantile(p).unwrap() as f32 as f64;
                assert_eq!(got4[i].to_bits(), w4.to_bits(), "FLOAT4 n {n} p {p}");
                assert_eq!(goti[i].to_bits(), want_int.quantile(p).unwrap().to_bits(), "BIGINT n {n} p {p}");
            }
        }
    }

    /// The skewed table of the split test: 30,000 rows of (k, x), x from `sample` with about 1% NULL, shuffled.
    fn skewed() -> (RecordBatch, Vec<(i64, Option<f64>)>) {
        let mut keys: Vec<i64> = vec![0; 5000];
        for k in 1..=4 {
            keys.extend(std::iter::repeat(k).take(1500));
        }
        keys.extend(std::iter::repeat(5).take(1024));
        keys.extend(std::iter::repeat(6).take(1025));
        let rest = 30_000 - keys.len();
        keys.extend((0..rest).map(|i| 7 + (i % 43) as i64));
        let xs = sample(0, 30_000, 9, false);
        let mut r = Rng(77);
        let mut rows: Vec<(i64, Option<f64>)> = keys.into_iter().zip(xs).map(|(k, x)| (k, if r.below(100) == 0 && k != 5 && k != 6 { None } else { Some(x) })).collect();
        for i in (1..rows.len()).rev() {
            rows.swap(i, r.below(i + 1));
        }
        let ks: ArrayRef = Arc::new(Int64Array::from(rows.iter().map(|r| r.0).collect::<Vec<_>>()));
        let xs: ArrayRef = Arc::new(Float64Array::from(rows.iter().map(|r| r.1).collect::<Vec<_>>()));
        let batch = RecordBatch::try_from_iter(vec![("k", ks), ("x", xs)]).unwrap();
        (batch, rows)
    }

    /// Every split, order and batch size gives the same answers and the same sketch bytes: under five configs, grouped and
    /// whole, with the skewed keys (so every merge happens), and each key's answers equal a Quantiles over its values.
    #[tokio::test]
    async fn any_split_answers_the_same() {
        let (batch, rows) = skewed();
        let grouped = "SELECT k, approx_percentile_cont(x, 0.9), approx_median(x), approx_percentile_accumulate(x), approx_median(x) FILTER (WHERE x > 500000) FROM t GROUP BY k ORDER BY k";
        let whole = "SELECT approx_percentile_cont(x, 0.9), approx_median(x), approx_percentile_accumulate(x), approx_median(x) FILTER (WHERE x > 500000) FROM t";
        let one = "SET datafusion.execution.target_partitions = 1";
        let eight = "SET datafusion.execution.target_partitions = 8";
        let small = "SET datafusion.execution.batch_size = 7";
        let large = "SET datafusion.execution.batch_size = 8192";
        let probe = "SET datafusion.execution.skip_partial_aggregation_probe_rows_threshold = 1";
        let ratio = "SET datafusion.execution.skip_partial_aggregation_probe_ratio_threshold = 0";
        let configs: [Vec<&str>; 5] = [vec![one, small], vec![one, large], vec![eight, small], vec![eight, large], vec![eight, large, probe, ratio]];
        let mut first: Option<(Vec<String>, Vec<String>)> = None;
        for (i, cfg) in configs.iter().enumerate() {
            let ctx = session_with(cfg).await;
            table(&ctx, "t", parts_of(&batch, 3));
            let g = run(&ctx, grouped).await.unwrap();
            let w = run(&ctx, whole).await.unwrap();
            let got = (cells(&g), cells(&w));
            match &first {
                None => {
                    for b in &g {
                        let ks = b.column(0).as_primitive::<Int64Type>();
                        for r in 0..b.num_rows() {
                            let k = ks.value(r);
                            let vals: Vec<f64> = rows.iter().filter(|row| row.0 == k).filter_map(|row| row.1).collect();
                            let mut q = by_add(&vals);
                            let p90 = q.quantile(0.9).unwrap();
                            let med = q.quantile(0.5).unwrap();
                            assert_eq!(b.column(1).as_primitive::<Float64Type>().value(r).to_bits(), p90.to_bits(), "k {k} p90");
                            assert_eq!(b.column(2).as_primitive::<Float64Type>().value(r).to_bits(), med.to_bits(), "k {k} median");
                            assert_eq!(b.column(3).as_binary_view().value(r), bytes_of(&mut q).as_slice(), "k {k} bytes");
                            let over: Vec<f64> = vals.iter().copied().filter(|&x| x > 500_000.0).collect();
                            let half = by_add(&over).quantile(0.5).unwrap();
                            assert_eq!(b.column(4).as_primitive::<Float64Type>().value(r).to_bits(), half.to_bits(), "k {k} filtered median");
                        }
                    }
                    first = Some(got);
                }
                Some(want) => {
                    assert_eq!(&got.0, &want.0, "config {i}: grouped");
                    assert_eq!(&got.1, &want.1, "config {i}: whole");
                }
            }
        }
    }

    /// `WITHIN GROUP` reads as the two-argument form: DESC is 1 - p, a third argument is ignored, two WITHIN GROUPs run, and a
    /// window's running frame answers each prefix's Quantiles answer.
    #[tokio::test]
    async fn within_group_reads_as_the_two_argument_form() {
        let ctx = session_with(&[]).await;
        let xs = sample(0, 1500, 5, false);
        let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(1..=1500));
        let batch = RecordBatch::try_from_iter(vec![("id", ids), ("x", Arc::new(Float64Array::from(xs.clone())) as ArrayRef)]).unwrap();
        table(&ctx, "t", parts_of(&batch, 3));
        let f = |sql: &str| {
            let sql = sql.to_string();
            let ctx = &ctx;
            async move { first_row(&run(ctx, &sql).await.unwrap()) }
        };
        assert_eq!(f("SELECT approx_percentile_cont(0.3) WITHIN GROUP (ORDER BY x) FROM t").await, f("SELECT approx_percentile_cont(x, 0.3) FROM t").await);
        assert_eq!(f("SELECT approx_percentile_cont(0.3) WITHIN GROUP (ORDER BY x DESC) FROM t").await, f("SELECT approx_percentile_cont(x, 0.7) FROM t").await);
        assert_eq!(f("SELECT approx_percentile_cont(0.3, 100) WITHIN GROUP (ORDER BY x) FROM t").await, f("SELECT approx_percentile_cont(x, 0.3) FROM t").await);
        let two = f("SELECT approx_percentile_cont(0.5) WITHIN GROUP (ORDER BY x), approx_percentile_cont(0.5) WITHIN GROUP (ORDER BY id) FROM t").await;
        assert_eq!(two, vec![f("SELECT approx_percentile_cont(x, 0.5) FROM t").await[0], f("SELECT approx_percentile_cont(id, 0.5) FROM t").await[0]]);
        let rows = run(&ctx, "SELECT id, approx_percentile_cont(x, 0.5) OVER (ORDER BY id) FROM t ORDER BY id").await.unwrap();
        let mut got = vec![];
        for b in &rows {
            got.extend(b.column(1).as_primitive::<Float64Type>().values().iter().copied());
        }
        assert_eq!(got.len(), 1500);
        for i in 1..=1500usize {
            let want = by_add(&xs[..i]).quantile(0.5).unwrap();
            assert_eq!(got[i - 1].to_bits(), want.to_bits(), "prefix {i}");
        }
    }

    /// Merged partial sketches answer what the whole does: the accumulate and combine round trip, per key and in all.
    #[tokio::test]
    async fn the_sketch_functions_round_trip() {
        let ctx = session_with(&[]).await;
        let xs = sample(0, 5000, 8, false);
        let ks: ArrayRef = Arc::new(Int64Array::from((0..5000i64).map(|i| i % 4).collect::<Vec<_>>()));
        let batch = RecordBatch::try_from_iter(vec![("k", ks), ("x", Arc::new(Float64Array::from(xs)) as ArrayRef)]).unwrap();
        table(&ctx, "t", parts_of(&batch, 3));
        let whole = value(&ctx, "SELECT approx_percentile_cont(x, 0.9) FROM t").await;
        let via = value(&ctx, "SELECT approx_percentile_estimate(approx_percentile_combine(s), 0.9) FROM (SELECT k, approx_percentile_accumulate(x) AS s FROM t GROUP BY k) AS u").await;
        assert_eq!(format!("{via:?}"), format!("{whole:?}"));
        let per_key = run(&ctx, "SELECT k, approx_percentile_estimate(s, 0.9) FROM (SELECT k, approx_percentile_accumulate(x) AS s FROM t GROUP BY k) AS u ORDER BY k").await.unwrap();
        let want = run(&ctx, "SELECT k, approx_percentile_cont(x, 0.9) FROM t GROUP BY k ORDER BY k").await.unwrap();
        assert_eq!(cells(&per_key), cells(&want));

        // (a group with one row of sketches, one with several and one of a NULL alone, by the two percentiles a view reads)
        let kept = "SELECT k + 10 * (k % 2 * i) AS k, CASE WHEN k <> 3 THEN s END AS s FROM (SELECT k, approx_percentile_accumulate(x) AS s FROM t GROUP BY k) AS u CROSS JOIN generate_series(0, 1) AS g(i)";
        let read = run(&ctx, &format!("SELECT k, approx_percentile_estimate(approx_percentile_combine(s), 0.9), approx_percentile_estimate(approx_percentile_combine(s), 0.1) FROM ({kept}) AS v GROUP BY k ORDER BY k")).await.unwrap();
        let want = run(&ctx, "SELECT k + 10 * (k % 2 * i) AS k, approx_percentile_cont(CASE WHEN k <> 3 THEN x END, 0.9), approx_percentile_cont(CASE WHEN k <> 3 THEN x END, 0.1) FROM t CROSS JOIN generate_series(0, 1) AS g(i) GROUP BY 1 ORDER BY 1").await.unwrap();
        assert_eq!(cells(&read), cells(&want));
        assert_eq!(refusal(&ctx, "SELECT k, approx_percentile_combine(X'0101') FROM t GROUP BY k").await.to_string(), "Execution error: not a Pondra percentile sketch: the bytes end too soon");
    }

    /// An all-NULL column and an empty table: NULL for the percentiles, the empty sketch's bytes for the sketches; NULL
    /// sketches and percentiles estimate NULL; the bad inputs are refused with the words their fix needs.
    #[tokio::test]
    async fn nulls_and_bad_input() {
        let ctx = session_with(&[]).await;
        table(&ctx, "nulls", vec![column("x", Arc::new(Float64Array::from(vec![None::<f64>, None])))]);
        table(&ctx, "empty", vec![column("x", Arc::new(Float64Array::from(Vec::<f64>::new())))]);
        let empty_sketch = ScalarValue::BinaryView(Some(vec![1, 0, 0, 0, 0]));
        for t in ["nulls", "empty"] {
            assert_eq!(value(&ctx, &format!("SELECT approx_percentile_cont(x, 0.5) FROM {t}")).await, ScalarValue::Float64(None), "{t}");
            assert_eq!(value(&ctx, &format!("SELECT approx_median(x) FROM {t}")).await, ScalarValue::Float64(None), "{t}");
            assert_eq!(value(&ctx, &format!("SELECT approx_percentile_accumulate(x) FROM {t}")).await, empty_sketch, "{t}");
        }
        assert_eq!(value(&ctx, "SELECT approx_percentile_combine(s) FROM (SELECT CASE WHEN x < 0 THEN X'0100000000' END AS s FROM (VALUES (1)) AS v(x)) AS t").await, empty_sketch);
        assert_eq!(value(&ctx, "SELECT approx_percentile_estimate(NULL, 0.5)").await, ScalarValue::Float64(None));
        assert_eq!(value(&ctx, "SELECT approx_percentile_estimate(X'0100000000', CAST(NULL AS DOUBLE))").await, ScalarValue::Float64(None));
        assert_eq!(value(&ctx, "SELECT approx_percentile_estimate(X'0100000000', 0.5)").await, ScalarValue::Float64(None));
        assert_eq!(value(&ctx, "SELECT approx_median(NULL)").await, ScalarValue::Null);
        assert_eq!(value(&ctx, "SELECT arrow_typeof(approx_median(NULL))").await, ScalarValue::Utf8(Some("Null".to_string())));
        assert_eq!(value(&ctx, "SELECT approx_percentile_estimate(approx_percentile_accumulate(x), 0.9) = approx_percentile_cont(x, 0.9) FROM (VALUES (1.0), (2.0), (3.0)) AS t(x)").await, ScalarValue::Boolean(Some(true)));

        let e = refusal(&ctx, "SELECT approx_percentile_estimate(X'0100000000', 1.5)").await;
        assert!(format!("{e:#}").contains("0 to 1"), "{e:#}");
        let e = refusal(&ctx, "SELECT approx_percentile_estimate(X'0100000000', CAST('NaN' AS DOUBLE))").await;
        assert!(format!("{e:#}").contains("from 0 to 1: not NaN"), "{e:#}");
        assert_eq!(crate::codes::of(&e), "22003");
        let e = refusal(&ctx, "SELECT approx_percentile_estimate(X'07', 0.5)").await;
        assert!(format!("{e:#}").contains("not a Pondra percentile sketch"), "{e:#}");
        let e = refusal(&ctx, "SELECT approx_percentile_cont(x, 1.5) FROM (VALUES (1.0)) AS t(x)").await;
        assert!(format!("{e:#}").contains("between 0.0 and 1.0"), "{e:#}");
        // (one argument: the optimizer rewrites DISTINCT to a GROUP BY over the distinct values, so this is the median of 1, 2, 9)
        assert_eq!(value(&ctx, "SELECT approx_median(DISTINCT x) FROM (VALUES (1.0), (1.0), (2.0), (9.0)) AS t(x)").await, ScalarValue::Float64(Some(2.0)));
        // (two arguments: `distinct::Apart` gives the sketch each value once)
        assert_eq!(value(&ctx, "SELECT approx_percentile_cont(DISTINCT x, 0.5) FROM (VALUES (1.0), (1.0), (2.0), (9.0)) AS t(x)").await, ScalarValue::Float64(Some(2.0)));
    }
}
