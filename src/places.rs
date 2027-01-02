//! A row's group found by its keys' places. Where every key is a whole number (a date, or a boolean) or a text (by its number
//! among the column's: `Codes`) and their values lie close together, `(store, week)`'s say, each value less its column's
//! least is a place in that column, and the columns' places put together are one place in an array of groups. No hash, no probe
//! and no key compared: a few steps a row, each of them over a column at a time. `few_groups` took 26 ns a row to find the groups
//! of TPC-DS's `ss_quantity, ss_store_sk`, and takes 3 so.
//!
//! It stands before the table that holds the groups, and only remembers what that said: a place met for the first time is asked
//! of the table (`found`), and so is every one again after a value outside the ranges has moved them. The ranges are those of
//! the values met, with room to grow; where they are more places than it was given, or far more than the rows there are, it says
//! so once and is done, and the table is asked row by row as before.
use datafusion::arrow::array::{Array, ArrayData, ArrayRef, Int32Array};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::DataType;
use std::cell::LazyCell;

/// The places there may be: at 4 bytes each they stay in a core's own cache.
const MOST: u64 = 1 << 18;
/// And how many for each row of the batch that asks for them.
const A_ROW: u64 = 32;
/// How many there may be whatever the groups, and for each group worth keeping.
const FEW: u64 = 1 << 15;
const A_GROUP: u64 = 4;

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
    codes: Vec<Codes>, // (a column's, where it is one of texts)
    groups: Vec<u32>,
    places: Vec<u32>, // (one batch's)
    most: LazyCell<usize, Box<dyn FnOnce() -> usize + Send>>,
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
    /// For `keys` columns of whole numbers, booleans or texts, where `most` groups are worth keeping, which is asked once it matters.
    pub(crate) fn new(keys: usize, most: impl FnOnce() -> usize + Send + 'static) -> Places {
        let codes = (0..keys).map(|_| Codes::default()).collect();
        Places { ranges: vec![Range::default(); keys], codes, groups: vec![], places: vec![], most: LazyCell::new(Box::new(most)) }
    }

    /// The groups worth keeping.
    pub(crate) fn most(&self) -> usize { *self.most }

    /// How many groups there can be while the ranges are as they are.
    pub(crate) fn len(&self) -> usize { self.groups.len() }

    pub(crate) fn size(&self) -> usize { (self.groups.capacity() + self.places.capacity()) * 4 + self.codes.iter().map(Codes::size).sum::<usize>() }

    /// Each row's group into `out`; `texts` are the words of each key of texts (`Texts`), and `found` says the group of a row whose
    /// place has none yet. False, with nothing asked, where the values lie too far apart, now and from then on.
    pub(crate) fn groups(&mut self, keys: &[ArrayRef], texts: &[Option<&[u128]>], mut found: impl FnMut(usize) -> u32, out: &mut Vec<usize>) -> bool {
        let whole = |((key, texts), codes): ((&ArrayRef, &Option<&[u128]>), &mut Codes)| {
            Some(match (texts, key.data_type()) {
                (Some(words), _) => (Int32Array::from(codes.of(words, MOST as usize)?).to_data(), None), // (a NULL's word has a number too)
                (None, DataType::Boolean) => (cast(key, &DataType::Int8).ok()?.to_data(), key.logical_nulls().filter(|n| n.null_count() > 0)),
                _ => (key.to_data(), key.logical_nulls().filter(|n| n.null_count() > 0)),
            })
        };
        let Some(keys) = keys.iter().zip(texts).zip(&mut self.codes).map(whole).collect::<Option<Vec<_>>>() else { return false };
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
        let worth = |places: u64| places <= most && (places <= FEW || places <= A_GROUP * *self.most as u64);
        let mut ranges = if worth(all(&roomy)) { roomy } else { ranges };
        let places = all(&ranges);
        if !worth(places) {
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

/// A column's texts by their words (`Texts`), numbered as they first come, so that they are whole numbers close together too.
#[derive(Default)]
struct Codes {
    texts: Vec<u128>,
    slots: Vec<u32>, // (open addressing, twice the texts or more)
    letters: Vec<u32>, // (the number of a text of one letter by that)
}

/// The byte of a word that a text of one letter has it in: the others are its length, 1, and zeros (`texts::views`).
const LETTER: u32 = 32;

impl Codes {
    fn size(&self) -> usize { self.texts.capacity() * 16 + (self.slots.capacity() + self.letters.capacity()) * 4 }

    /// Each word's number; `None` where there are more than `most`.
    fn of(&mut self, words: &[u128], most: usize) -> Option<Vec<i32>> {
        if self.slots.is_empty() {
            self.slots = vec![EMPTY; 64];
            self.letters = vec![EMPTY; 256];
        }
        let codes = match words.iter().fold(0, |all, w| all | (w ^ 1) & !(0xff << LETTER)) {
            0 => self.of_letters(words),
            _ => words.iter().map(|&w| self.code(w) as i32).collect(),
        };
        (self.texts.len() <= most).then_some(codes)
    }

    /// The numbers of texts of one letter each, a flag's or a status's, by that: 0.7 ns a row where a hash and its slot take 3.7.
    fn of_letters(&mut self, words: &[u128]) -> Vec<i32> {
        let letter = |w: &u128| (w >> LETTER) as u8 as usize;
        let mut codes: Vec<i32> = words.iter().map(|w| self.letters[letter(w)] as i32).collect();
        if codes.contains(&(EMPTY as i32)) {
            for (w, code) in words.iter().zip(&mut codes) {
                if self.letters[letter(w)] == EMPTY {
                    self.letters[letter(w)] = self.code(*w);
                }
                *code = self.letters[letter(w)] as i32;
            }
        }
        codes
    }

    #[inline(always)]
    fn code(&mut self, word: u128) -> u32 {
        let mut at = Self::slot(word, self.slots.len());
        loop {
            match self.slots[at] {
                EMPTY => return self.met(at, word),
                code if self.texts[code as usize] == word => return code,
                _ => at = (at + 1) & (self.slots.len() - 1),
            }
        }
    }

    #[inline(always)]
    fn slot(word: u128, slots: usize) -> usize {
        let mixed = (word as u64 ^ ((word >> 64) as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)).wrapping_mul(0xD6E8_FEB8_6659_FD93);
        (mixed >> (64 - slots.trailing_zeros())) as usize
    }

    #[cold]
    #[inline(never)]
    fn met(&mut self, at: usize, word: u128) -> u32 {
        let code = self.texts.len() as u32;
        self.texts.push(word);
        self.slots[at] = code;
        if self.texts.len() * 2 > self.slots.len() {
            let more = self.slots.len() * 4;
            self.slots = vec![EMPTY; more];
            for (code, &text) in self.texts.iter().enumerate() {
                let mut at = Self::slot(text, more);
                while self.slots[at] != EMPTY {
                    at = (at + 1) & (more - 1);
                }
                self.slots[at] = code as u32;
            }
        }
        code
    }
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
        let mut places = Places::new(3, || 1 << 14);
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
            assert!(places.groups(&keys, &vec![None; keys.len()], found, &mut out), "batch {n}");
            assert_eq!(out, (0..rows - 2 * n).map(|r| groups[&key(r)] as usize).collect::<Vec<_>>(), "batch {n}");
        }
        assert!(asked < 3 * groups.len(), "asked once a group, and again only when a range moved: {asked} for {}", groups.len());
        let far: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(vec![5270, 9_000_000])), Arc::new(Int32Array::from(vec![1, 2])), Arc::new(UInt8Array::from(vec![0, 1]))];
        assert!(!places.groups(&far, &[None; 3], |_| unreachable!(), &mut vec![]));
    }

    /// Every word has a number of its own, the same each time it comes, in a batch of texts of one letter too; more than the most
    /// have none.
    #[test]
    fn a_word_has_a_number() {
        let mut codes = Codes::default();
        let mut numbers: HashMap<u128, i32> = HashMap::new();
        for batch in 1..5u128 {
            let words: Vec<u128> = (0..3_000).map(|n| (n * 7 % (400 * batch)) << (n % 3 * 45)).collect();
            let letters: Vec<u128> = (0..3_000).map(|n| 1 | (n * 7 % (50 * batch) + batch) << LETTER).collect();
            let both: Vec<u128> = words.iter().zip(&letters).flat_map(|(w, l)| [*w, *l]).collect();
            for words in [words, letters, both] {
                for (w, n) in words.iter().zip(codes.of(&words, 5_000).unwrap()) {
                    assert_eq!(*numbers.entry(*w).or_insert(n), n, "{w}");
                }
            }
        }
        assert_eq!(numbers.values().collect::<std::collections::HashSet<_>>().len(), numbers.len());
        assert!(numbers.len() > 1_500 && codes.size() > numbers.len() * 20);
        assert!(Codes::default().of(&[1, 2], 1).is_none());
    }

    #[test]
    fn the_ends_of_a_type_have_places() {
        let mut out = vec![];
        for values in [vec![i64::MAX, i64::MAX - 3, i64::MAX], vec![i64::MIN, i64::MIN + 1]] {
            let mut next = 0;
            let mut places = Places::new(1, || 1 << 14);
            let keys: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(values.clone()))];
            assert!(places.groups(&keys, &vec![None; keys.len()], |_| { next += 1; next - 1 }, &mut out));
            assert_eq!(out.len(), values.len());
            assert_ne!(out[0], out[1]);
        }
        let mut places = Places::new(1, || 1 << 14);
        let both: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(vec![i64::MIN, i64::MAX]))];
        assert!(!places.groups(&both, &[None], |_| unreachable!(), &mut out));
        let mut places = Places::new(1, || 1 << 14);
        let none: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(vec![None::<i64>; 10]))];
        assert!(places.groups(&none, &[None], |_| 0, &mut out) && out == [0; 10]);
    }
}
