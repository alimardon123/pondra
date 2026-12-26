// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.
// Added for Pondra: https://github.com/alimardon123/pondra, ADR-161.

//! The best `k` rows a [`TopK`](super::TopK) has met.
//!
//! A heap of `k` rows moves a row up or down it for each row that comes in: past a few thousand rows each of those steps is a miss
//! of the cache, and each row had memory of its own for its key. [`Kept`] lets the rows that may be among the best gather
//! instead, and now and then picks the best `k` out of them by one pass (`select_nth_unstable`), which also tells the worst of
//! them: what a later row has to beat. Up to [`EXACT`] rows that is after each batch that had one, so the worst is known as
//! exactly as a heap knows it; past that when the first `k` are there, and then each time a quarter more than `k` have gathered.
//! Where a batch brings as many again as `k`, they are picked out within it: in a batch whose best rows come first, those turn
//! away the rest of it.
//!
//! Rows that tie by every key are kept in the order they came in.

use std::cmp::Ordering;
use std::mem::size_of;

use arrow::array::{RecordBatch, UInt32Array};
use arrow::compute::{interleave_record_batch, take_record_batch};
use arrow::datatypes::DataType;
use arrow::row::{RowConverter, Rows};
use datafusion_common::Result;

use crate::spill::{gc_view_arrays, get_record_batch_memory_size};

/// Up to so many rows, the best are picked out after each batch that brought one.
const EXACT: usize = 4096;

/// The rows of one batch, where the kept ones are copied together.
const TOGETHER: usize = 32 * 1024;

/// The rows are copied together once so many bytes are held for none of them: a few rows of a batch may hold all of its dictionary.
const LOOSE: usize = 8 * 1024 * 1024;

/// One row: the start of its key, and where it is held.
#[derive(Debug, Clone, Copy)]
struct KeptRow {
    /// The first 16 bytes of its key in the [`arrow::row`] format, as a number (with zeros after a shorter one).
    first: u128,
    batch: u32,
    index: u32,
    /// Its key among [`Kept::keys`], where 16 bytes don't hold every key.
    key: u32,
}

impl KeptRow {
    fn at(&self) -> (u32, u32) { (self.batch, self.index) }
}

/// The worst of the best `k` rows: its key, and where it is.
#[derive(Clone, Copy)]
pub(super) struct Worst<'a> {
    pub(super) key: &'a [u8],
    pub(super) batch: &'a RecordBatch,
    pub(super) index: usize,
}

pub(super) struct Kept {
    k: usize,
    /// In the order they came: the best `k` when they were last picked out, and those since that beat the worst of them.
    rows: Vec<KeptRow>,
    /// The room a pick works in.
    picking: Vec<KeptRow>,
    /// The batches the rows are in.
    batches: Vec<RecordBatch>,
    /// How many rows those have, kept ones or not, and their bytes.
    held: usize,
    bytes: usize,
    /// Those of them past what the kept rows' share of their batches was.
    loose: usize,
    /// The rows' whole keys; `None` where the first 16 bytes are all of each.
    keys: Option<Rows>,
    /// The worst of the best `k`, once there are `k`, with its key.
    worst: Option<(KeptRow, Vec<u8>)>,
}

/// The first 16 bytes of `key`, as a number that compares as they do.
fn first(key: &[u8]) -> u128 {
    if let Some(all) = key.first_chunk::<16>() {
        return u128::from_be_bytes(*all);
    }
    let mut some = [0; 16];
    some[..key.len()].copy_from_slice(key);
    u128::from_be_bytes(some)
}

/// Whether every key of columns of these types takes the same bytes, and at most 16 of them.
fn short(types: &[DataType]) -> bool {
    // (a byte that says NULL or not, and the value's)
    let bytes = |t: &DataType| match t {
        DataType::Boolean => Some(2),
        t => t.primitive_width().map(|w| w + 1),
    };
    types.iter().map(bytes).sum::<Option<usize>>().is_some_and(|n| n <= size_of::<u128>())
}

impl Kept {
    pub(super) fn new(k: usize, types: &[DataType], converter: &RowConverter) -> Self {
        assert!(k > 0);
        Kept {
            k,
            rows: vec![],
            picking: vec![],
            batches: vec![],
            held: 0,
            bytes: 0,
            loose: 0,
            keys: (!short(types)).then(|| converter.empty_rows(0, 0)),
            worst: None,
        }
    }

    /// The worst of the best `k` rows, once there are so many.
    pub(super) fn worst(&self) -> Option<Worst<'_>> {
        let (row, key) = self.worst.as_ref()?;
        Some(Worst { key, batch: &self.batches[row.batch as usize], index: row.index as usize })
    }

    /// Keeps those rows of `batch` that beat the worst: `rows` has the keys of the rows at `places`, in the same order, as
    /// `converter` wrote them. Says how many they were.
    pub(super) fn add(&mut self, batch: &RecordBatch, places: impl Iterator<Item = usize>, rows: &Rows, converter: &RowConverter) -> Result<usize> {
        let (n, mut added) = (self.batches.len() as u32, 0);
        let many = self.k.saturating_mul(2).max(self.k.saturating_add(16));
        for (index, row) in places.zip(rows.iter()) {
            let first = first(row.as_ref());
            if let Some((worst, key)) = &self.worst {
                let beats = first < worst.first || (first == worst.first && self.keys.is_some() && row.as_ref() < key.as_slice());
                if !beats {
                    continue;
                }
            }
            let key = self.keys.as_mut().map_or(0, |keys| {
                keys.push(row);
                keys.num_rows() as u32 - 1
            });
            self.rows.push(KeptRow { first, batch: n, index: index as u32, key });
            added += 1;
            if self.rows.len() >= many {
                self.pick();
            }
        }
        let before = self.rows.partition_point(|r| r.batch < n); // (a pick keeps the order they came in)
        let new = &mut self.rows[before..];
        if new.is_empty() {
            return Ok(added);
        }
        // (few of a batch's rows are copied out of it, and the batch let go)
        let batch = if new.len() * 2 > batch.num_rows() {
            batch.clone()
        } else {
            let places = UInt32Array::from_iter_values(new.iter().map(|r| r.index));
            if let Some((worst, _)) = self.worst.as_mut().filter(|(w, _)| w.batch == n) {
                worst.index = new.partition_point(|r| r.index < worst.index) as u32;
            }
            new.iter_mut().zip(0..).for_each(|(r, i)| r.index = i);
            let taken = gc_view_arrays(&take_record_batch(batch, &places)?)?; // (views would hold each text of the batch)
            let share = get_record_batch_memory_size(batch) as f64 * taken.num_rows() as f64 / batch.num_rows() as f64;
            self.loose += get_record_batch_memory_size(&taken).saturating_sub(share as usize);
            taken
        };
        self.hold(batch);
        self.pick();
        self.together(converter)?;
        Ok(added)
    }

    fn hold(&mut self, batch: RecordBatch) {
        self.held += batch.num_rows();
        self.bytes += get_record_batch_memory_size(&batch);
        self.batches.push(batch);
    }

    /// By the keys, then the order the rows came in.
    fn order(keys: Option<&Rows>, a: &KeptRow, b: &KeptRow) -> Ordering {
        a.first
            .cmp(&b.first)
            .then_with(|| keys.map_or(Ordering::Equal, |keys| keys.row(a.key as usize).cmp(&keys.row(b.key as usize))))
            .then_with(|| a.at().cmp(&b.at()))
    }

    /// Lets go of all but the best `k` rows, if enough have gathered.
    fn pick(&mut self) {
        // (the first time as soon as there are `k`: a scan whose best rows come first has nothing more to read then)
        let enough = if self.k <= EXACT || self.worst.is_none() { self.k } else { self.k.saturating_add(self.k / 4) };
        if self.rows.len() < enough {
            return;
        }
        let (keys, k) = (self.keys.as_ref(), self.k - 1);
        self.picking.clear();
        self.picking.extend_from_slice(&self.rows);
        let worst = *self.picking.select_nth_unstable_by(k, |a, b| Self::order(keys, a, b)).1;
        self.rows.retain(|r| Self::order(keys, r, &worst).is_le()); // (in the order they came)
        let key = match keys {
            Some(keys) => keys.row(worst.key as usize).as_ref().to_vec(),
            None => worst.first.to_be_bytes().to_vec(),
        };
        self.worst = Some((worst, key));
    }

    /// Copies the kept rows together, where the batches hold more than twice as many or many bytes for none of them, or most keys are of rows let
    /// go of.
    fn together(&mut self, converter: &RowConverter) -> Result<()> {
        let rows = self.rows.len();
        let loose = self.loose > LOOSE.max(self.bytes / 2) || self.keys.as_ref().is_some_and(|keys| keys.num_rows() > rows * 2 + TOGETHER);
        if !loose && (self.batches.len() <= 1 || self.held <= rows * 2) {
            return Ok(());
        }
        let batches = std::mem::take(&mut self.batches);
        (self.held, self.bytes, self.loose) = (0, 0, 0);
        for from in (0..self.rows.len()).step_by(TOGETHER) {
            let to = self.rows.len().min(from + TOGETHER);
            self.hold(gc_view_arrays(&copied(&batches, &self.rows[from..to])?)?);
        }
        let mut keys = self.keys.is_some().then(|| converter.empty_rows(self.rows.len(), 0));
        let worst = self.worst.as_ref().map(|(w, _)| w.at());
        for (n, row) in self.rows.iter_mut().enumerate() {
            let is_worst = worst == Some(row.at());
            if let (Some(new), Some(old)) = (&mut keys, &self.keys) {
                new.push(old.row(row.key as usize));
                row.key = n as u32;
            }
            (row.batch, row.index) = ((n / TOGETHER) as u32, (n % TOGETHER) as u32);
            if is_worst && let Some((w, _)) = &mut self.worst {
                *w = *row;
            }
        }
        self.keys = keys;
        Ok(())
    }

    /// The best `k` rows in order, `rows` in each batch.
    pub(super) fn into_batches(mut self, rows: usize) -> impl Iterator<Item = Result<RecordBatch>> + Send {
        let keys = self.keys.take();
        self.rows.sort_unstable_by(|a, b| Self::order(keys.as_ref(), a, b));
        self.rows.truncate(self.k);
        let (batches, kept) = (self.batches, self.rows);
        (0..kept.len()).step_by(rows.max(1)).map(move |from| copied(&batches, &kept[from..kept.len().min(from + rows)]))
    }

    /// The bytes it takes.
    pub(super) fn size(&self) -> usize {
        size_of::<Self>() + (self.rows.capacity() + self.picking.capacity()) * size_of::<KeptRow>() + self.keys.as_ref().map_or(0, Rows::size) + self.bytes
    }

    #[cfg(test)]
    pub(super) fn counts(&self) -> (usize, usize) { (self.rows.len(), self.batches.len()) }

    /// How many rows its batches have, those of rows let go of among them.
    #[cfg(test)]
    pub(super) fn held(&self) -> usize { self.batches.iter().map(|b| b.num_rows()).sum() }
}

/// `rows` of `batches`, as one batch.
fn copied(batches: &[RecordBatch], rows: &[KeptRow]) -> Result<RecordBatch> {
    let places = rows.iter().map(|r| (r.batch as usize, r.index as usize)).collect::<Vec<_>>();
    Ok(interleave_record_batch(&batches.iter().collect::<Vec<_>>(), &places)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ArrayRef, Decimal128Array, Int64Array, StringArray, StringViewArray};
    use arrow::compute::{SortOptions, concat_batches};
    use arrow::row::SortField;
    use std::sync::Arc;

    /// Deterministic numbers: xorshift64.
    fn next(s: &mut u64) -> u64 {
        *s ^= *s << 13;
        *s ^= *s >> 7;
        *s ^= *s << 17;
        *s
    }

    /// `n` values below `most` as keys of kind `kind`, a tenth of them NULL.
    fn keys(kind: usize, n: usize, most: u64, s: &mut u64) -> ArrayRef {
        let v: Vec<Option<u64>> = (0..n).map(|_| (!next(s).is_multiple_of(10)).then(|| next(s) % most)).collect();
        match kind {
            0 => Arc::new(Int64Array::from_iter(v.iter().map(|v| v.map(|v| v as i64 - most as i64 / 2)))),
            // (longer than 16 bytes, and the same in the first of them)
            1 => Arc::new(StringViewArray::from_iter(v.iter().map(|v| v.map(|v| format!("a customer with a long name {v}"))))),
            2 => Arc::new(StringArray::from_iter(v.iter().map(|v| v.map(|v| "x".repeat(v as usize % 20))))),
            _ => Arc::new(Decimal128Array::from_iter(v.iter().map(|v| v.map(|v| i128::from(v) - 7)))),
        }
    }

    /// A batch whose best rows come first gives those and few more: they turn away the rest of it.
    #[test]
    fn a_batchs_first_rows_turn_away_the_rest_of_it() -> Result<()> {
        for k in [1, 3, 100, 3000] {
            let batch = RecordBatch::try_from_iter([("k", Arc::new(Int64Array::from_iter_values(0..8192)) as ArrayRef)])?;
            let converter = RowConverter::new(vec![SortField::new(DataType::Int64)])?;
            let rows = converter.convert_columns(batch.columns())?;
            let mut kept = Kept::new(k, &[DataType::Int64], &converter);
            assert_eq!(kept.add(&batch, 0..8192, &rows, &converter)?, (2 * k).max(k + 16), "{k}");
            assert_eq!(kept.add(&batch, 0..8192, &rows, &converter)?, k - 1, "{k}: of the same again, those that beat the worst");
            assert_eq!(kept.worst().map(|w| w.index), Some((k - 1) / 2), "{k}");
        }
        Ok(())
    }

    /// One row kept of each of many batches doesn't hold their texts, however those lie.
    #[test]
    fn a_batchs_texts_go_with_its_rows() -> Result<()> {
        use arrow::array::{DictionaryArray, Int32Array};
        let converter = RowConverter::new(vec![SortField::new(DataType::Int64)])?;
        for kind in ["view", "plain", "dictionary"] {
            let mut kept = Kept::new(1000, &[DataType::Int64], &converter);
            for n in 0..100i64 {
                let keys: ArrayRef = Arc::new(Int64Array::from_iter_values((0..8192).map(|i| if n == 0 { i } else if i == 0 { -n } else { 10_000 })));
                let words: Vec<String> = (0..8192).map(|i| format!("{n}-{i} {}", "x".repeat(100))).collect();
                let texts: ArrayRef = match kind {
                    "view" => Arc::new(StringViewArray::from_iter_values(&words)),
                    "plain" => Arc::new(StringArray::from_iter_values(&words)),
                    _ => Arc::new(DictionaryArray::new(Int32Array::from_iter_values(0..8192), Arc::new(StringArray::from_iter_values(&words)))),
                };
                let batch = RecordBatch::try_from_iter([("k", keys), ("t", texts)])?;
                let rows = converter.convert_columns(&batch.columns()[..1])?;
                kept.add(&batch, 0..8192, &rows, &converter)?;
                assert!(kept.bytes < 24 << 20, "{kind}: {} bytes after {n} batches", kept.bytes);
            }
            let out = kept.into_batches(1000).collect::<Result<Vec<_>>>()?;
            let first = arrow::util::display::array_value_to_string(out[0].column(1), 0)?;
            assert_eq!((out[0].num_rows(), first.starts_with("99-0 x")), (1000, true), "{kind}");
        }
        Ok(())
    }

    /// The best rows are the first of all rows sorted, those that tie in the order they came, and the worst of them is told right.
    #[test]
    fn the_best_rows_are_the_first_of_all_sorted() -> Result<()> {
        let s = &mut 88_172_645_463_325_252;
        for case in 0..120 {
            let kinds = [&[0][..], &[1], &[2], &[3], &[0, 1], &[0, 0]][case % 6];
            let k = [1, 7, 300, 5000, 20_000, 1 << 40][case / 6 % 6];
            let most = [3, 1000, 1 << 40][case % 3];
            let options = SortOptions { descending: case % 2 == 1, nulls_first: case % 4 < 2 };
            let (mut batches, mut from) = (vec![], 0);
            for _ in 0..1 + next(s) % 12 {
                let n = (next(s) % 9000) as usize;
                let mut columns: Vec<(String, ArrayRef)> = kinds.iter().enumerate().map(|(i, kind)| (format!("k{i}"), keys(*kind, n, most, s))).collect();
                columns.push(("came".into(), Arc::new(Int64Array::from_iter_values(from..from + n as i64))));
                from += n as i64;
                batches.push(RecordBatch::try_from_iter(columns)?);
            }
            let all = concat_batches(&batches[0].schema(), &batches)?;
            let types: Vec<DataType> = all.columns()[..kinds.len()].iter().map(|c| c.data_type().clone()).collect();
            let converter = RowConverter::new(types.iter().map(|t| SortField::new_with_options(t.clone(), options)).collect())?;
            let mut kept = Kept::new(k, &types, &converter);
            assert_eq!(kept.keys.is_none(), !kinds.iter().any(|k| *k != 0) && kinds.len() == 1, "{kinds:?}");
            let mut met = 0;
            let wanted = |met: usize| -> Result<Vec<usize>> {
                let rows = converter.convert_columns(&all.slice(0, met).columns()[..kinds.len()])?;
                let mut places: Vec<usize> = (0..met).collect();
                places.sort_by(|a, b| rows.row(*a).cmp(&rows.row(*b)));
                places.truncate(k);
                Ok(places)
            };
            for (n, batch) in batches.iter().enumerate() {
                // (a filter before it lets some rows through, or all)
                let places: Vec<usize> = (0..batch.num_rows()).collect();
                let rows = converter.convert_columns(&batch.columns()[..kinds.len()])?;
                kept.add(batch, places.into_iter(), &rows, &converter)?;
                met += batch.num_rows();
                assert!(kept.held <= (2 * kept.rows.len()).max(batches[..=n].iter().map(|b| b.num_rows()).max().unwrap_or(0)));
                if let Some(worst) = kept.worst.as_ref().map(|(w, _)| w.at()) {
                    assert!(kept.rows.iter().any(|r| r.at() == worst), "case {case}: the worst is one of those kept");
                }
                if k <= EXACT {
                    let worst = kept.worst().map(|w| w.batch.column_by_name("came").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(w.index) as usize);
                    assert_eq!(worst, wanted(met)?.get(k - 1).copied(), "case {case}, after {met} rows");
                }
            }
            let schema = all.schema();
            let out = kept.into_batches(1000).collect::<Result<Vec<_>>>()?;
            assert!(out.iter().rev().skip(1).all(|b| b.num_rows() == 1000));
            let wanted = UInt32Array::from_iter_values(wanted(met)?.into_iter().map(|i| i as u32));
            assert_eq!(concat_batches(&schema, &out)?, take_record_batch(&all, &wanted)?, "case {case}: {kinds:?} {k}");
        }
        Ok(())
    }
}
