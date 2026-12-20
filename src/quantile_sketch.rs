//! A percentile sketch whose state is a function of the multiset of values alone: any split of the input, any order, any
//! node count and any merge tree give the same bytes and the same answers. This module is the sketch alone (no UDF, no
//! registration); the aggregates that use it come later.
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
//! `decode` refuses every other byte string, so every state it accepts is the one `encode` writes.

use std::collections::BTreeMap;
use std::fmt::Display;
use std::mem::size_of;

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
            Kind::Exact { values, .. } => {
                if let Kind::Exact { values: mine, sorted } = &mut self.kind {
                    if mine.len() + values.len() <= EXACT_MAX {
                        mine.extend(values.iter().map(|&x| normal(x)));
                        *sorted = false;
                        return;
                    }
                }
                let b = self.buckets();
                for &x in values {
                    b.add(normal(x));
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

    /// The `p`-quantile, as percentile_cont answers it: None when `count()` is 0. `p` is clamped to [0, 1]; a NaN `p`
    /// gives NaN. Sorts the exact values when they are unsorted, hence `&mut self`.
    pub fn quantile(&mut self, p: f64) -> Option<f64> {
        let n = self.count();
        if n == 0 {
            return None;
        }
        if p.is_nan() {
            return Some(f64::NAN);
        }
        let p = p.clamp(0.0, 1.0);
        Some(match &mut self.kind {
            Kind::Exact { values, sorted } => {
                sort(values, sorted);
                let v = values.as_slice();
                answer(n, p, |k, next| (v[k as usize], if next { v[k as usize + 1] } else { 0.0 }))
            }
            Kind::Buckets(b) => answer(n, p, |k, next| b.kth_pair(k, next)),
        })
    }

    /// Appends the sketch's stable bytes (the module doc's encoding) to `out`.
    pub fn encode(&mut self, out: &mut Vec<u8>) {
        match &mut self.kind {
            Kind::Exact { values, sorted } => {
                sort(values, sorted);
                out.push(EXACT);
                out.extend_from_slice(&(values.len() as u32).to_le_bytes());
                for &v in values.iter() {
                    out.extend_from_slice(&v.to_bits().to_le_bytes());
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
        let mut r = Reader { bytes: body, at: 0 };
        let kind = match form {
            EXACT => {
                let n = r.word32()? as usize;
                if n > EXACT_MAX {
                    return refuse(format!("an exact sketch holds up to {EXACT_MAX} values, not {n}"));
                }
                let mut values: Vec<f64> = Vec::with_capacity(n);
                for _ in 0..n {
                    let x = r.float()?;
                    if values.last().is_some_and(|p| p.total_cmp(&x).is_gt()) {
                        return refuse("exact values are not in ascending order");
                    }
                    values.push(x);
                }
                Kind::Exact { values, sorted: true }
            }
            BUCKETS => Kind::Buckets(Box::new(Buckets::read(&mut r)?)),
            f => return refuse(format!("its first byte is {f}, neither {EXACT} (exact) nor {BUCKETS} (buckets)")),
        };
        r.end()?;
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

/// Sorts the exact values by `total_cmp` (equal by it means equal bits, once normalized), unless they are sorted.
fn sort(values: &mut [f64], sorted: &mut bool) {
    if !*sorted {
        values.sort_unstable_by(f64::total_cmp);
        *sorted = true;
    }
}

/// percentile_cont over order statistics: `pair(k, next)` is the k-th smallest (0-based) and, when `next`, the (k+1)-th.
/// Requires 0 <= p <= 1. Equal neighbours answer themselves; a NaN answer is `f64::NAN`.
fn answer(n: u64, p: f64, pair: impl Fn(u64, bool) -> (f64, f64)) -> f64 {
    let r = p * (n - 1) as f64;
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
        Ok(Buckets { n, min, max, zero, nan, pos_inf, neg_inf, pos, neg })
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

    /// An f64 by its bits, refused unless canonical: encode never writes -0.0, or a NaN other than `f64::NAN`'s bits.
    fn float(&mut self) -> Result<f64, String> {
        let bits = self.word64()?;
        if bits == (-0.0f64).to_bits() {
            return refuse("a value is -0.0 (encode writes 0.0)");
        }
        let x = f64::from_bits(bits);
        if x.is_nan() && bits != f64::NAN.to_bits() {
            return refuse("a NaN is not f64::NAN's bits");
        }
        Ok(x)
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

    /// decode refuses `bytes`, and the refusal says `why` in the Pondra prefix.
    fn refused(bytes: &[u8], why: &str) {
        match Quantiles::decode(bytes) {
            Ok(_) => panic!("accepted, should be refused ({why}): {bytes:02x?}"),
            Err(e) => assert!(e.starts_with("not a Pondra percentile sketch: ") && e.contains(why), "{why}: {e}"),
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
}
