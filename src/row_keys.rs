//! Rows told apart by a key that isn't one whole number: a text, or several columns (ADR-149).
//!
//! What goes by its rows' key (`left_out`, `newest`, `combined`) looks one whole number or date up by its value. Any other key is
//! looked up by a hash of 64 bits, and as two keys may have the same one, a row found so is compared with the key itself before
//! anything is said of it. The keys stay in the batches they came in, uncopied: their hashes and places alone are put in order.
use crate::kept_keys::told;
use crate::left_out::whole;
use datafusion::arrow::array::{Array, ArrayRef, UInt32Array};
use datafusion::arrow::buffer::BooleanBuffer;
use datafusion::arrow::compute::kernels::cmp::{eq, not_distinct};
use datafusion::arrow::compute::{concat, interleave, take};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::hash_utils::{create_hashes, RandomState};
use datafusion::common::{resources_err, Result};
use datafusion::execution::memory_pool::MemoryReservation;
use datafusion::logical_expr::EmitTo;
use datafusion::physical_plan::aggregates::group_values::{new_group_values, GroupValues};
use datafusion::physical_plan::aggregates::order::GroupOrdering;
use std::sync::Arc;

/// May rows be told apart by this column, so that two values are one to SQL where they are the same bytes, and only there? (No float: -0.0
/// is 0.0. No jsonb: 1.0 is 1. No interval: a month may be 30 days. Nothing nested.)
pub(crate) fn tells_apart(column: &Field) -> bool {
    use DataType::*;
    let of = column.data_type();
    let bytes = matches!(of, Boolean | Utf8 | LargeUtf8 | Utf8View | Binary | LargeBinary | BinaryView | FixedSizeBinary(_));
    let time = matches!(of, Date32 | Date64 | Time32(_) | Time64(_) | Timestamp(..));
    (bytes || time || of.is_integer() || of.is_decimal()) && !crate::sql_order::keyed(column)
}

/// Is a key of these columns looked up by its value?
pub(crate) fn is_number<'a>(mut key: impl Iterator<Item = &'a DataType>) -> bool { key.next().is_some_and(told) && key.next().is_none() }

/// Each row's hash by its key's columns. A NULL is a value as any other.
pub(crate) fn hashes(key: &[ArrayRef]) -> Result<Vec<u64>> {
    let mut out = vec![0; key.first().map_or(0, |c| c.len())];
    create_hashes(key, &RandomState::with_seed(0x5EED_0F0D), &mut out)?;
    Ok(out)
}

/// Are the rows of `a` and `b`, each a key's columns, the same key, one by one? Where `nulls` don't meet, a key with one is none's.
fn same(a: &[ArrayRef], b: &[ArrayRef], nulls: bool) -> Result<BooleanBuffer> {
    let mut all = BooleanBuffer::new_set(a.first().map_or(0, |c| c.len()));
    for (a, b) in a.iter().zip(b) {
        let is = if nulls { not_distinct(a, b)? } else { eq(a, b)? };
        all = &all & is.values();
        if let Some(valid) = is.nulls() {
            all = &all & valid.inner();
        }
    }
    Ok(all)
}

/// Some rows' keys, to look others' up among them.
#[derive(Debug, Default)]
pub(crate) struct RowKeys {
    batches: Vec<Vec<ArrayRef>>, // (their columns)
    starts: Vec<usize>,          // (the place of each batch's first row among all of them)
    rows: usize,
    by_hash: Vec<(u64, u32)>, // (each one's hash and place, those of a bucket side by side)
    buckets: Vec<u32>,        // (where each bucket begins there, by the hash's high bits)
    bits: Vec<u64>,           // (a bit for each hash, its place the high bits too: most rows that are none's are told by it)
    _room: Option<MemoryReservation>,
}

impl RowKeys {
    /// The bits a key takes: one row in as many has a key's bit and not the key.
    const BITS: usize = 16;

    /// What a key takes beside its columns, about: its hash and place, twice as they are put in order, its bucket and its bits.
    pub(crate) const BYTES: usize = 2 * 16 + 8 + 4;

    /// Of every row of `batches`: a key that comes again is there again.
    pub(crate) fn of(batches: Vec<Vec<ArrayRef>>, room: Option<MemoryReservation>) -> Result<RowKeys> {
        Ok(RowKeys { _room: room, ..RowKeys::default().and(batches, None)? })
    }

    /// Of its rows and those of `more` after them, those that `count`, by their places (None: all).
    pub(crate) fn and(&self, more: Vec<Vec<ArrayRef>>, count: Option<&BooleanBuffer>) -> Result<RowKeys> {
        let counts = |k: &(u64, u32)| count.is_none_or(|count| count.value(k.1 as usize));
        let mut keys: Vec<(u64, u32)> = self.by_hash.iter().copied().filter(counts).collect();
        let (mut batches, mut rows) = (self.batches.clone(), self.rows);
        for batch in more {
            let hashes = hashes(&batch)?;
            keys.extend(hashes.iter().zip(rows as u32..).map(|(h, at)| (*h, at)).filter(counts));
            rows += hashes.len();
            batches.push(batch);
        }
        if u32::try_from(rows).is_err() {
            return resources_err!("{rows} keys at once"); // (a place is 32 bits: the query runs again without them, `frugal`)
        }
        // (many small ones, as a log's commits are, become one: each look goes over all of them)
        if batches.len() > 64 && rows < batches.len() * 4096 {
            let column = |c: usize| concat(&batches.iter().map(|b| b[c].as_ref()).collect::<Vec<_>>());
            batches = vec![(0..batches[0].len()).map(|c| Ok(column(c)?)).collect::<Result<_>>()?];
        }
        let starts = batches.iter().scan(0, |at, b| { *at += b[0].len(); Some(*at - b[0].len()) }).collect();
        Ok(RowKeys { batches, starts, rows, ..RowKeys::in_order(keys) })
    }

    /// Those keys alone, bucket by bucket.
    fn in_order(keys: Vec<(u64, u32)>) -> RowKeys {
        let mut bits = vec![0; (keys.len() * Self::BITS / 64).next_power_of_two()];
        let (n, words) = (keys.len().next_power_of_two(), bits.len());
        let mut buckets = vec![0; n + 1];
        for k in &keys {
            buckets[high(k.0, n) + 1] += 1;
            let at = high(k.0, words * 64);
            bits[at / 64] |= 1 << (at % 64);
        }
        (0..n).for_each(|b| buckets[b + 1] += buckets[b]);
        let (mut to, mut by_hash) = (buckets.clone(), vec![(0, 0); keys.len()]);
        for k in keys {
            let to = &mut to[high(k.0, n)];
            by_hash[*to as usize] = k;
            *to += 1;
        }
        RowKeys { by_hash, buckets, bits, ..RowKeys::default() }
    }

    /// Those of the rows of `key`, a batch's key columns whose hashes are `hashes`, that are one of these: each with the place of its
    /// like, once with each where these have it more than once. `nulls`: is a NULL a key as any other? Else it meets nothing.
    pub(crate) fn met(&self, key: &[ArrayRef], hashes: &[u64], nulls: bool) -> Result<Vec<(u32, u32)>> {
        let (mut own, mut like) = (vec![], vec![]);
        if !self.by_hash.is_empty() {
            let (n, bits) = (self.buckets.len() - 1, self.bits.len() * 64);
            let bit = |h: u64| { let at = high(h, bits); self.bits[at / 64] >> (at % 64) & 1 };
            for (word, some) in hashes.chunks(64).enumerate() {
                let mut may = some.iter().rev().fold(0, |all, h| all << 1 | bit(*h));
                while may != 0 {
                    let i = may.trailing_zeros() as usize;
                    may &= may - 1;
                    let bucket = high(some[i], n);
                    let there = &self.by_hash[self.buckets[bucket] as usize..self.buckets[bucket + 1] as usize];
                    for (_, at) in there.iter().filter(|k| k.0 == some[i]) {
                        own.push((word * 64 + i) as u32);
                        like.push(*at);
                    }
                }
            }
        }
        if own.is_empty() {
            return Ok(vec![]);
        }
        let own = UInt32Array::from(own);
        let here = key.iter().map(|c| Ok(take(c, &own, None)?)).collect::<Result<Vec<_>>>()?;
        let is = same(&here, &self.at(&like)?, nulls)?;
        Ok(is.set_indices().map(|k| (own.value(k), like[k])).collect())
    }

    /// The keys at `places`.
    fn at(&self, places: &[u32]) -> Result<Vec<ArrayRef>> {
        if let [one] = &self.batches[..] {
            let places = UInt32Array::from(places.to_vec());
            return one.iter().map(|c| Ok(take(c, &places, None)?)).collect();
        }
        let row = |at: &u32| {
            let batch = self.starts.partition_point(|from| *from <= *at as usize) - 1;
            (batch, *at as usize - self.starts[batch])
        };
        let rows: Vec<_> = places.iter().map(row).collect();
        (0..self.batches[0].len()).map(|c| Ok(interleave(&self.batches.iter().map(|b| b[c].as_ref()).collect::<Vec<_>>(), &rows)?)).collect()
    }
}

/// The place of a hash among `places`, a power of two, by its high bits.
fn high(hash: u64, places: usize) -> usize { (hash >> 1 >> (63 - places.trailing_zeros())) as usize }

/// Numbers that stand for keys, each for one: a whole number for itself, any other key's is its place among those met. (No NULL's
/// place is NULL: only a number's own is.)
#[derive(Default)]
pub(crate) struct Numbered(Option<Box<dyn GroupValues>>);

impl Numbered {
    /// The number of each row's key.
    pub(crate) fn of(&mut self, key: &[ArrayRef]) -> Result<Vec<Option<i64>>> {
        if is_number(key.iter().map(|c| c.data_type())) {
            return whole(&key[0]);
        }
        if self.0.is_none() {
            let fields = key.iter().enumerate().map(|(i, c)| Field::new(i.to_string(), c.data_type().clone(), true));
            self.0 = Some(new_group_values(Arc::new(Schema::new(fields.collect::<Vec<_>>())), &GroupOrdering::None)?);
        }
        let mut places = vec![];
        self.0.as_mut().map_or(Ok(()), |all| all.intern(key, &mut places))?;
        Ok(places.into_iter().map(|at| Some(at as i64)).collect())
    }

    /// The keys met, each at its place; None: they stand for themselves.
    pub(crate) fn keys(&mut self) -> Result<Option<Vec<ArrayRef>>> { self.0.as_mut().map(|all| all.emit(EmitTo::All)).transpose() }

    /// What they take, about.
    pub(crate) fn size(&self) -> usize { self.0.as_ref().map_or(0, |all| all.size()) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int64Array, StringViewArray};

    fn batch(rows: &[(Option<&str>, Option<i64>)]) -> Vec<ArrayRef> {
        vec![Arc::new(StringViewArray::from_iter(rows.iter().map(|r| r.0))), Arc::new(Int64Array::from_iter(rows.iter().map(|r| r.1)))]
    }

    /// A row is found by its whole key, wherever its like came from; a NULL is a key or meets nothing, as asked; rows that don't
    /// count aren't found, those that came before too.
    #[test]
    fn a_row_is_found_by_its_whole_key() -> Result<()> {
        let long = "a text that is longer than a view holds itself";
        let first = batch(&[(Some("a"), Some(1)), (Some("a"), Some(2)), (None, Some(1)), (Some(long), None)]);
        let more = batch(&[(Some("a"), Some(2)), (Some("b"), Some(1)), (None, Some(1))]);
        let asked = batch(&[(Some("b"), Some(1)), (Some("b"), Some(2)), (None, Some(1)), (Some("a"), Some(2)), (Some(long), None), (Some(long), Some(0)), (Some("1"), None)]);
        let by = hashes(&asked)?;
        let met = |keys: &RowKeys, nulls: bool| keys.met(&asked, &by, nulls);
        let one = RowKeys::of(vec![first.clone()], None)?;
        assert_eq!((met(&one, true)?, met(&one, false)?), (vec![(2, 2), (3, 1), (4, 3)], vec![(3, 1)]));
        let every = one.and(vec![more.clone()], None)?;
        assert_eq!(met(&every, false)?.len(), 3, "each of the two rows of one key");
        let newest = one.and(vec![more], Some(&vec![true, false, false, true, true, true, true].into()))?;
        assert_eq!((met(&newest, true)?, met(&newest, false)?), (vec![(0, 5), (2, 6), (3, 4), (4, 3)], vec![(0, 5), (3, 4)]));
        assert_eq!(met(&RowKeys::of(vec![], None)?, true)?, vec![]);
        Ok(())
    }

    /// Two keys of one hash are two keys; and of many keys, in many small batches that become one, each finds itself.
    #[test]
    fn a_hash_is_no_key() -> Result<()> {
        let keys = batch(&[(Some("a"), Some(1)), (Some("b"), Some(1))]);
        let alike = RowKeys { batches: vec![keys], starts: vec![0], rows: 2, ..RowKeys::in_order(vec![(9, 0), (9, 1)]) };
        assert_eq!(alike.met(&batch(&[(Some("b"), Some(1)), (Some("c"), Some(1))]), &[9, 9], true)?, [(0, 1)]);
        let names: Vec<String> = (0..3000).map(|i| format!("the key number {i}")).collect();
        let all: Vec<_> = names.iter().enumerate().map(|(i, n)| (Some(&n[..]), Some(i as i64 % 7))).collect();
        let (mut few, whole) = (RowKeys::default(), batch(&all));
        for some in all.chunks(9) {
            few = few.and(vec![batch(some)], None)?;
        }
        assert!(few.batches.len() <= 64, "{} batches", few.batches.len());
        for keys in [few, RowKeys::of(all.chunks(300).map(batch).collect(), None)?] {
            assert_eq!(keys.met(&whole, &hashes(&whole)?, false)?, (0..3000).map(|i| (i, i)).collect::<Vec<_>>());
        }
        Ok(())
    }

    /// Each key has one number, a whole number its own.
    #[test]
    fn a_number_stands_for_one_key() -> Result<()> {
        let mut texts = Numbered::default();
        assert_eq!(texts.of(&batch(&[(Some("a"), Some(1)), (None, Some(1)), (Some("a"), Some(1))]))?, [Some(0), Some(1), Some(0)]);
        assert_eq!(texts.of(&batch(&[(Some("a"), None), (None, Some(1))]))?, [Some(2), Some(1)]);
        assert_eq!(texts.keys()?.map(|k| (k[0].len(), k[1].null_count())), Some((3, 1)));
        let mut numbers = Numbered::default();
        assert_eq!(numbers.of(&batch(&[(None, Some(8)), (None, None)])[1..])?, [Some(8), None]);
        assert_eq!(numbers.keys()?, None);
        Ok(())
    }
}
