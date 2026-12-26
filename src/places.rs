//! A row's group found by its keys' places: where every key is a whole number (a date too) and their values lie close together,
//! `(store, week)`'s say, each value less its column's least is a place in that column, and the columns' places put together are
//! one place in an array of groups. No hash, no probe and no key compared: a few steps a row, each of them over a column at a
//! time. `few_groups` took 26 ns a row to find the groups of TPC-DS's `ss_quantity, ss_store_sk`, and takes 3 so.
//!
//! It stands before the table that holds the groups, and only remembers what that said: a place met for the first time is asked
//! of the table (`found`), and so is every one again after a value outside the ranges has moved them. The ranges are those of
//! the values met, with room to grow; where they are more than `MOST` places in all, or far more than the rows there are, it
//! says so once and is done, and the table is asked row by row as before.
use datafusion::arrow::array::{Array, ArrayData, ArrayRef};
use datafusion::arrow::buffer::NullBuffer;

/// The places there may be: at 4 bytes each they stay in a core's own cache.
const MOST: u64 = 1 << 16;
/// And how many for each row of the batch that asks for them.
const A_ROW: u64 = 8;

const EMPTY: u32 = u32::MAX;

/// A column's range: the places of its NULL (0) and of `values` values from `least` on (1 and up), each `step` apart.
#[derive(Clone, Copy, Default)]
struct Range {
    least: i64,
    values: u64,
    step: u32,
}

pub(crate) struct Places {
    ranges: Vec<Range>,
    groups: Vec<u32>,
    places: Vec<u32>, // (one batch's)
}

/// A whole number's bits as they stand in an array.
trait Whole: Copy {
    fn wide(self) -> i64;
}

impl Whole for i8 {
    #[inline(always)]
    fn wide(self) -> i64 { self as i64 }
}
impl Whole for i16 {
    #[inline(always)]
    fn wide(self) -> i64 { self as i64 }
}
impl Whole for i32 {
    #[inline(always)]
    fn wide(self) -> i64 { self as i64 }
}
impl Whole for i64 {
    #[inline(always)]
    fn wide(self) -> i64 { self }
}

/// `$f` over the values of a column of whole numbers: an unsigned one's bits are read as a signed one's, which are as many.
macro_rules! over {
    ($data:expr, |$v:ident| $f:expr) => {{
        let (data, from) = ($data, $data.offset());
        let to = from + data.len();
        match data.data_type().primitive_width() {
            Some(1) => { let $v = &data.buffers()[0].typed_data::<i8>()[from..to]; $f }
            Some(2) => { let $v = &data.buffers()[0].typed_data::<i16>()[from..to]; $f }
            Some(4) => { let $v = &data.buffers()[0].typed_data::<i32>()[from..to]; $f }
            _ => { let $v = &data.buffers()[0].typed_data::<i64>()[from..to]; $f }
        }
    }};
}

impl Places {
    /// For `keys` columns of whole numbers.
    pub(crate) fn new(keys: usize) -> Places { Places { ranges: vec![Range::default(); keys], groups: vec![], places: vec![] } }

    pub(crate) fn size(&self) -> usize { (self.groups.capacity() + self.places.capacity()) * 4 }

    /// Each row's group into `out`; `found` says the group of a row whose place has none yet. False, with nothing asked, where the
    /// values lie too far apart, now and from then on.
    pub(crate) fn groups(&mut self, keys: &[ArrayRef], mut found: impl FnMut(usize) -> u32, out: &mut Vec<usize>) -> bool {
        let keys: Vec<(ArrayData, Option<NullBuffer>)> = keys.iter().map(|k| (k.to_data(), k.logical_nulls().filter(|n| n.null_count() > 0))).collect();
        if !self.place(&keys) && !(self.widen(&keys) && self.place(&keys)) {
            return false;
        }
        let groups = &mut self.groups[..];
        out.clear();
        let mut new = false;
        out.extend(self.places.iter().map(|&p| {
            let g = groups[p as usize];
            new |= g == EMPTY;
            g as usize
        }));
        if new {
            for (row, (g, &p)) in out.iter_mut().zip(&self.places).enumerate().filter(|(_, (g, _))| **g == EMPTY as usize) {
                let at = &mut groups[p as usize];
                if *at == EMPTY {
                    *at = found(row);
                }
                *g = *at as usize;
            }
        }
        true
    }

    /// Each row's place; false where one is outside the ranges.
    fn place(&mut self, keys: &[(ArrayData, Option<NullBuffer>)]) -> bool {
        self.places.clear();
        self.places.resize(keys[0].0.len(), 0);
        let places = &mut self.places[..];
        !self.groups.is_empty() && keys.iter().zip(&self.ranges).all(|((data, nulls), range)| over!(data, |values| put(values, nulls.as_ref(), range, places)))
    }

    /// The ranges with every value of these rows in them; false where they are too many.
    fn widen(&mut self, keys: &[(ArrayData, Option<NullBuffer>)]) -> bool {
        let rows = keys[0].0.len() as u64;
        let most = MOST.min((rows * A_ROW).max(2 * self.groups.len() as u64));
        let mut ranges = Vec::with_capacity(keys.len());
        for ((data, nulls), range) in keys.iter().zip(&self.ranges) {
            let met = over!(data, |values| ends(values, nulls.as_ref()));
            let had = (range.values > 0).then(|| (range.least, range.least + (range.values - 1) as i64));
            let ends = met.into_iter().chain(had).reduce(|a, b| (a.0.min(b.0), a.1.max(b.1)));
            let values = ends.map_or(0, |(lo, hi)| (hi as i128 - lo as i128 + 1).min(u64::MAX as i128) as u64);
            if values >= MOST {
                return false;
            }
            ranges.push(Range { least: ends.map_or(0, |e| e.0), values, step: 0 });
        }
        // (with room above each column's values, where there is some: weeks come in order)
        let all = |of: &[Range]| of.iter().try_fold(1u64, |all, r| all.checked_mul(r.values + 1)).unwrap_or(u64::MAX);
        let roomy: Vec<Range> = ranges.iter().map(|r| Range { values: r.values.next_power_of_two().min((i64::MAX as i128 - r.least as i128 + 1).min(MOST as i128) as u64), ..*r }).collect();
        let mut ranges = if all(&roomy) <= most { roomy } else { ranges };
        let places = all(&ranges);
        if places > most {
            return false;
        }
        let mut step = 1u32;
        for r in &mut ranges {
            r.step = step;
            step = step.wrapping_mul(r.values as u32 + 1);
        }
        self.ranges = ranges;
        self.groups.clear();
        self.groups.resize(places as usize, EMPTY);
        true
    }
}

/// Adds each value's place in its column to its row's; false where one is outside the range.
fn put<T: Whole>(values: &[T], nulls: Option<&NullBuffer>, range: &Range, places: &mut [u32]) -> bool {
    let mut outside = 0u32;
    let mut add = |place: &mut u32, value: T, there: u32| {
        let at = value.wide().wrapping_sub(range.least) as u64;
        outside |= (at >= range.values) as u32 & there;
        *place = place.wrapping_add((at as u32).wrapping_add(1).wrapping_mul(range.step) & there.wrapping_neg());
    };
    match nulls {
        None => places.iter_mut().zip(values).for_each(|(p, &v)| add(p, v, 1)),
        Some(nulls) => {
            for ((places, values), there) in places.chunks_mut(64).zip(values.chunks(64)).zip(nulls.inner().bit_chunks().iter_padded()) {
                places.iter_mut().zip(values).enumerate().for_each(|(i, (p, &v))| add(p, v, (there >> i) as u32 & 1));
            }
        }
    }
    outside == 0
}

/// The least and the greatest of the values that are there.
fn ends<T: Whole>(values: &[T], nulls: Option<&NullBuffer>) -> Option<(i64, i64)> {
    let (mut least, mut greatest) = (i64::MAX, i64::MIN);
    let mut meet = |v: &T| (least, greatest) = (least.min(v.wide()), greatest.max(v.wide()));
    match nulls {
        None => values.iter().for_each(meet),
        Some(nulls) => nulls.valid_indices().for_each(|i| meet(&values[i])),
    }
    (least <= greatest).then_some((least, greatest))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::*;
    use std::collections::HashMap;
    use std::sync::Arc;

    /// Batches of keys by their places have the groups a map of the keys has, numbered as they come: signed and unsigned values,
    /// NULLs with any bits under them, slices, ranges that move both ways, and values at either end of their type; and once the
    /// values lie too far apart it is done.
    #[test]
    fn a_place_is_its_keys_group() {
        let mut places = Places::new(3);
        let mut groups: HashMap<(Option<i64>, Option<i32>, Option<u8>), u32> = HashMap::new();
        let mut asked = 0;
        for (n, (from, shift)) in [(5270i64, 0), (5274, -3), (5200, 5), (5270, 0), (5300, 0)].into_iter().enumerate() {
            let rows = 2_000usize;
            let a = Int64Array::new((0..rows as i64).map(|v| if v % 23 == 0 { i64::MIN + v } else { from + v * 7 % 13 }).collect(), Some((0..rows).map(|v| v % 23 != 0).collect()));
            let b = Int32Array::from_iter((0..rows as i32).map(|v| (v % 31 != 0 || n > 1).then_some(v * 5 % 9 + shift)));
            let c = UInt8Array::from_iter_values((0..rows).map(|v| if v % 2 == 0 { 255 } else { 0 }));
            let keys: Vec<ArrayRef> = [Arc::new(a) as ArrayRef, Arc::new(b), Arc::new(c)].iter().map(|k| k.slice(n, rows - 2 * n)).collect();
            let key = |r: usize| {
                let (a, b, c) = (keys[0].as_primitive::<datafusion::arrow::datatypes::Int64Type>(), keys[1].as_primitive::<datafusion::arrow::datatypes::Int32Type>(), keys[2].as_primitive::<datafusion::arrow::datatypes::UInt8Type>());
                (a.is_valid(r).then(|| a.value(r)), b.is_valid(r).then(|| b.value(r)), c.is_valid(r).then(|| c.value(r)))
            };
            let mut out = vec![];
            let found = |r: usize| {
                asked += 1;
                let next = groups.len() as u32;
                *groups.entry(key(r)).or_insert(next)
            };
            assert!(places.groups(&keys, found, &mut out), "batch {n}");
            assert_eq!(out, (0..rows - 2 * n).map(|r| groups[&key(r)] as usize).collect::<Vec<_>>(), "batch {n}");
        }
        assert!(asked < 3 * groups.len(), "asked once a group, and again only when a range moved: {asked} for {}", groups.len());
        let far: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(vec![5270, 9_000_000])), Arc::new(Int32Array::from(vec![1, 2])), Arc::new(UInt8Array::from(vec![0, 1]))];
        assert!(!places.groups(&far, |_| unreachable!(), &mut vec![]));
    }

    #[test]
    fn the_ends_of_a_type_have_places() {
        let mut out = vec![];
        for values in [vec![i64::MAX, i64::MAX - 3, i64::MAX], vec![i64::MIN, i64::MIN + 1]] {
            let mut next = 0;
            let mut places = Places::new(1);
            let keys: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(values.clone()))];
            assert!(places.groups(&keys, |_| { next += 1; next - 1 }, &mut out));
            assert_eq!(out.len(), values.len());
            assert_ne!(out[0], out[1]);
        }
        let mut places = Places::new(1);
        let both: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(vec![i64::MIN, i64::MAX]))];
        assert!(!places.groups(&both, |_| unreachable!(), &mut out));
        let mut places = Places::new(1);
        let none: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(vec![None::<i64>; 10]))];
        assert!(places.groups(&none, |_| 0, &mut out) && out == [0; 10]);
    }
}
