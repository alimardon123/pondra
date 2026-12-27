//! A key column's texts as words of 128 bits, the same where the texts are. A text of 12 bytes or fewer is its view, which holds all
//! of it. A longer one's view says only where its bytes are, so the first time a text is met its bytes are kept here, and its word
//! is the view of those.
//!
//! Where a column has few texts its rows' views mostly name the same bytes (a page's dictionary, a joined table's column), so a row's
//! word is found by the address it names; only a new address has its text looked up. TPC-DS's `GROUP BY i_brand, ss_store_sk` hashed
//! and compared the bytes of 2.9 million brands.
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BinaryViewArray};
use datafusion::arrow::buffer::{Buffer, NullBuffer};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::hash_utils::RandomState;
use datafusion::common::Result;
use hashbrown::hash_table::{Entry, HashTable};
use std::hash::BuildHasher;
use std::sync::Arc;

/// The word of a NULL: a length no text has.
pub(crate) const NULL: u128 = u32::MAX as u128;
/// The longest text its view holds.
const SHORT: u32 = 12;
/// The texts found by address: at 16 bytes each they stay in a core's own cache.
const NEAR: usize = 1 << 12;
/// The bytes that are kept at the most: texts of more are not few, or no names.
const MOST: usize = 1 << 24;

/// Where the text of a length at an address is kept.
#[derive(Clone, Copy, Default)]
struct Near {
    at: usize,
    long: u32,
    kept: u32,
}

#[derive(Default)]
pub(crate) struct Texts {
    /// The longer texts met, one after another, and where each is, by its bytes.
    bytes: Vec<u8>,
    met: HashTable<(u32, u32)>,
    /// The texts by address, in this column's buffers (which it holds, so that no other text comes to lie there).
    near: Vec<Near>,
    column: Option<ArrayRef>,
}

/// The bytes a longer text's view names.
fn text(view: u128, buffers: &[Buffer]) -> &[u8] {
    &buffers[(view >> 64) as u32 as usize].as_slice()[(view >> 96) as usize..][..view as u32 as usize]
}

/// A column's views: its texts of 12 bytes or fewer are their own words (their bytes past their length are zeros, as Arrow writes
/// them; were they not, one text would be two groups in a partial aggregate, which the final one merges).
pub(crate) fn views(column: &ArrayRef) -> &[u128] {
    match column.data_type() {
        DataType::Utf8View => column.as_string_view().views(),
        _ => column.as_binary_view().views(),
    }
}

fn buffers(column: &ArrayRef) -> &[Buffer] {
    match column.data_type() {
        DataType::Utf8View => column.as_string_view().data_buffers(),
        _ => column.as_binary_view().data_buffers(),
    }
}

impl Texts {
    pub(crate) fn size(&self) -> usize { self.bytes.capacity() + self.met.allocation_size() + self.near.capacity() * size_of::<Near>() }

    /// Whether `column`'s views are its words as they stand (no NULLs and no longer texts); else its words are worked out into
    /// `words`. None where its longer texts are too much to keep, or aren't to be (`longer` says no).
    pub(crate) fn words(&mut self, column: &ArrayRef, words: &mut Vec<u128>, longer: impl FnOnce() -> bool) -> Option<bool> {
        let long = |words: &[u128]| words.iter().fold(0, |longest, w| longest.max(if *w == NULL { 0 } else { *w as u32 })) > SHORT;
        let (views, nulls) = (views(column), column.logical_nulls().filter(|n| n.null_count() > 0));
        if nulls.is_none() && !long(views) {
            return Some(true);
        }
        words.clear();
        words.extend_from_slice(views);
        if let Some(nulls) = &nulls {
            nulls.iter().zip(words.iter_mut()).filter(|(there, _)| !there).for_each(|(_, w)| *w = NULL); // (whatever lay under it)
        }
        (nulls.is_some() && !long(words) || longer() && self.long(column, words)).then_some(false)
    }

    /// The longer texts' views among `column`'s `words` made their words; false where they are too much to keep, or most rows
    /// have one of their own (a sign that the groups will be many too): nearly all of a thousand rows, or half of four thousand.
    fn long(&mut self, column: &ArrayRef, words: &mut [u128]) -> bool {
        const LOOK: usize = 1 << 10;
        let buffers = buffers(column);
        let same = |last: &ArrayRef| {
            let last = self::buffers(last);
            last.len() == buffers.len() && last.iter().zip(buffers).all(|(a, b)| a.as_ptr() == b.as_ptr() && a.len() == b.len())
        };
        if !self.column.as_ref().is_some_and(same) {
            self.column = Some(column.clone());
            self.near.clear();
            self.near.resize(NEAR, Near::default());
        }
        let (had, mut rows) = (self.met.len(), 0);
        words.chunks_mut(LOOK).all(|words| {
            for word in words.iter_mut().filter(|w| **w as u32 > SHORT && **w != NULL) {
                let at = (buffers[(*word >> 64) as u32 as usize].as_ptr() as usize).wrapping_add((*word >> 96) as usize);
                let slot = ((at as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> (64 - NEAR.trailing_zeros())) as usize;
                let near = self.near[slot];
                if near.at != at || near.long != *word as u32 {
                    let Some(kept) = self.meet(text(*word, buffers)) else { return false };
                    self.near[slot] = Near { at, long: *word as u32, kept };
                }
                // (its length and first letters are the view's)
                *word = *word as u64 as u128 | (self.near[slot].kept as u128) << 96;
            }
            rows += words.len();
            let new = self.met.len() - had;
            (rows < LOOK || new * 8 < rows * 7) && (rows < 4 * LOOK || new * 2 < rows)
        })
    }

    /// Where a longer text's bytes are kept, from now on where it is new; None where there is no room for them.
    #[inline(never)]
    fn meet(&mut self, text: &[u8]) -> Option<u32> {
        let (bytes, hash) = (&mut self.bytes, |text: &[u8]| RandomState::with_seed(0).hash_one(text));
        let of = |&(at, long): &(u32, u32)| at as usize..at as usize + long as usize;
        match self.met.entry(hash(text), |kept| &bytes[of(kept)] == text, |kept| hash(&bytes[of(kept)])) {
            Entry::Occupied(met) => Some(met.get().0),
            Entry::Vacant(_) if bytes.len() + text.len() > MOST => None,
            Entry::Vacant(new) => {
                let at = bytes.len() as u32;
                new.insert((at, text.len() as u32));
                bytes.extend_from_slice(text);
                Some(at)
            }
        }
    }

    /// The column of type `t` of these words, which are its views over the bytes kept: a text that many groups have is there once.
    pub(crate) fn column(self, mut words: Vec<u128>, t: &DataType) -> Result<ArrayRef> {
        let nulls = words.contains(&NULL).then(|| words.iter().map(|w| *w != NULL).collect::<NullBuffer>());
        for word in &mut words {
            match *word as u32 {
                _ if *word == NULL => *word = 0,
                short @ 0..=SHORT => *word &= u128::MAX >> (96 - 8 * short), // (zeros past its length, as Arrow asks)
                _ => {}
            }
        }
        let column = BinaryViewArray::try_new(words.into(), vec![Buffer::from(self.bytes)], nulls)?;
        Ok(match t {
            DataType::Utf8View => Arc::new(column.to_string_view()?),
            _ => Arc::new(column),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{StringViewArray, StringViewBuilder};
    use std::collections::HashMap;

    /// Batches of texts short and long, NULLs with any view under them, slices, and buffers shared and not: each text has one word
    /// however its bytes come, the words are the column again, and a batch of short texts alone is as it stands.
    #[test]
    fn a_text_has_one_word() {
        let name = |n: usize| ["", "a", "twelve bytes", "thirteen byte", "thirteen bytf", "a\0"].get(n).map_or_else(|| "a name of some length ".repeat(1 + n % 3) + &n.to_string(), |t| t.to_string());
        let (mut texts, mut words, mut all) = (Texts::default(), vec![], HashMap::new());
        let dictionary = StringViewArray::from_iter_values((0..700).map(name));
        for batch in 0..6 {
            let rows: Vec<Option<usize>> = (0..3_000).map(|n| (n % 17 != batch || batch == 3).then_some(n * 11 % 700)).collect();
            let column: ArrayRef = match batch % 3 {
                // (the texts written out, one after another; those of one dictionary, over a NULL too; and the same as bytes)
                0 => Arc::new(StringViewArray::from_iter(rows.iter().map(|r| r.map(name)))),
                1 => {
                    let views = rows.iter().zip(0..).map(|(r, n)| dictionary.views()[r.unwrap_or(n * 11 % 700)]).collect::<Vec<_>>();
                    Arc::new(StringViewArray::new(views.into(), dictionary.data_buffers().to_vec(), Some(rows.iter().map(Option::is_some).collect())))
                }
                _ => Arc::new(BinaryViewArray::from_iter(rows.iter().map(|r| r.map(|r| name(r).into_bytes())))),
            };
            let column = column.slice(batch, 3_000 - 2 * batch);
            assert_eq!(texts.words(&column, &mut words, || true), Some(false));
            for (row, word) in rows[batch..3_000 - batch].iter().zip(&words) {
                assert_eq!(*all.entry(row.map(name)).or_insert(*word), *word, "{row:?}");
            }
            let kept = Texts { bytes: texts.bytes.clone(), ..Texts::default() };
            assert_eq!(&kept.column(words.clone(), column.data_type()).unwrap(), &column, "batch {batch}");
        }
        assert_eq!(all.values().collect::<std::collections::HashSet<_>>().len(), all.len());
        assert_eq!(all[&None], NULL);
        let short: ArrayRef = Arc::new(StringViewArray::from(vec!["a", "twelve bytes"]));
        assert_eq!(texts.words(&short, &mut words, || false), Some(true));
        assert_eq!(texts.words(&(Arc::new(dictionary.clone()) as ArrayRef), &mut words, || false), None);
        // (longer texts under NULLs alone are none)
        let under: ArrayRef = Arc::new(StringViewArray::new(vec![dictionary.views()[1], dictionary.views()[9]].into(), dictionary.data_buffers().to_vec(), Some(vec![true, false].into())));
        assert_eq!(texts.words(&under, &mut words, || false), Some(false));
        assert_eq!(words, [all[&Some(name(1))], NULL]);
        assert_eq!(views(&short), [all[&Some(name(1))], all[&Some(name(2))]]);
    }

    /// Other texts at the addresses of ones that are gone are looked up again, and texts of too many bytes are said to be so.
    #[test]
    fn an_address_is_a_text_while_its_buffers_are_held() {
        let (mut texts, mut words, mut all) = (Texts::default(), vec![], HashMap::new());
        for batch in 0..200 {
            let mut column = StringViewBuilder::new().with_fixed_block_size(1 << 12);
            let names: Vec<String> = (0..40).map(|n| format!("name {:>20}", n * 31 + batch % 7)).collect();
            names.iter().for_each(|n| column.append_value(n));
            assert_eq!(texts.words(&(Arc::new(column.finish()) as ArrayRef), &mut words, || true), Some(false));
            for (n, w) in names.into_iter().zip(&words) {
                assert_eq!(*all.entry(n.clone()).or_insert(*w), *w, "{n}");
            }
        }
        let big = |n: usize| Arc::new(StringViewArray::from_iter_values([format!("{n}").repeat(MOST / 2)])) as ArrayRef;
        assert_eq!(texts.words(&big(1), &mut words, || true), Some(false));
        let word = words[0];
        assert_eq!(texts.words(&big(2), &mut words, || true), None);
        assert!((MOST / 2..2 * MOST).contains(&texts.size()), "{}", texts.size());
        // (one text of eight thousand groups goes up once)
        let one = texts.column(vec![word; 8_192], &DataType::Utf8View).unwrap();
        assert!(one.as_string_view().iter().all(|t| t.is_some_and(|t| t.len() == MOST / 2)) && one.get_array_memory_size() < 2 * MOST);
    }
}
