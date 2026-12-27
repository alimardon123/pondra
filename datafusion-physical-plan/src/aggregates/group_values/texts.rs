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

// Changed for Pondra: https://github.com/alimardon123/pondra, ADR-099.
//! [`Texts`]: a column's texts, each with a number, in the order they are met

use crate::aggregates::AGGREGATION_HASH_SEED;
use crate::aggregates::group_values::single_group_by::primitive::{hash_half, spread};
use arrow::array::{Array, ArrayData, ArrayRef, AsArray, make_array};
use arrow::buffer::{Buffer, NullBuffer};
use arrow::datatypes::DataType;
use datafusion_common::{Result, resources_datafusion_err};
use hashbrown::hash_table::{Entry, HashTable};
use std::hash::BuildHasher;

/// The longest text its view holds
const SHORT: u32 = 12;
/// What a NULL is looked up by: no text is as long as this view says.
const NULL: u128 = u128::MAX;
/// The bytes of a block of longer texts, but where one text is more
const BLOCK: usize = 2 << 20;
/// The texts from which on many rows are looked up at once: fewer are in a core's cache.
const APART: usize = 1 << 13;
/// How many rows are looked up at once
const AT_ONCE: usize = 64;

/// The texts of a column of views, each with a number, in the order they are met.
#[derive(Default)]
pub(super) struct Texts {
    /// Each text's number, by its hash's half
    map: HashTable<(u32, u32)>,
    /// Each text's view: all of a short one, and where a longer one is in `kept`
    views: Vec<u128>,
    /// The longer texts, those met last in `open`
    kept: Vec<Buffer>,
    open: Vec<u8>,
    /// NULL's number, where it has one
    null: Option<u32>,
    /// The rows of a batch whose text isn't the one before's: only their memory is kept
    rows: Vec<u32>,
}

/// The bytes a longer text's view names; none for a short one, which is all in its view.
#[inline(always)]
fn bytes<'a>(view: u128, buffer: impl Fn(usize) -> &'a [u8]) -> &'a [u8] {
    if view as u32 <= SHORT || view == NULL {
        return &[];
    }
    &buffer((view >> 64) as u32 as usize)[(view >> 96) as usize..][..view as u32 as usize]
}

/// Whether the text of `view`, whose longer bytes are `text`, is the one of `kept`.
#[inline(always)]
fn same<'a>(
    (view, text): (u128, &[u8]),
    kept: u128,
    buffer: impl Fn(usize) -> &'a [u8],
) -> bool {
    match view as u32 > SHORT {
        // (a view starts with its text's length and first letters)
        true => kept as u64 == view as u64 && bytes(kept, buffer) == text,
        false => kept == view,
    }
}

#[inline(always)]
fn hash(view: u128, text: &[u8]) -> u32 {
    hash_half(match view as u32 > SHORT {
        true => AGGREGATION_HASH_SEED.hash_one(text),
        false => AGGREGATION_HASH_SEED.hash_one(view),
    })
}

impl Texts {
    pub(super) fn len(&self) -> usize {
        self.views.len()
    }

    /// The bytes of the longer texts
    pub(super) fn bytes(&self) -> usize {
        self.open.len() + self.kept.iter().map(Buffer::len).sum::<usize>()
    }

    pub(super) fn size(&self) -> usize {
        self.map.allocation_size()
            + self.views.capacity() * size_of::<u128>()
            + self.kept.iter().map(Buffer::capacity).sum::<usize>()
            + self.open.capacity()
            + self.rows.capacity() * size_of::<u32>()
    }

    /// The number of a text by its view, a new one where none before was the same.
    #[inline(never)]
    pub(super) fn number(&mut self, view: u128, buffers: &[Buffer]) -> u32 {
        let text = bytes(view, |b| buffers[b].as_slice());
        self.number_of(view, text, hash(view, text))
    }

    #[inline(always)]
    fn number_of(&mut self, view: u128, text: &[u8], hash: u32) -> u32 {
        let (views, kept, open) = (&mut self.views, &mut self.kept, &mut self.open);
        let new = views.len() as u32;
        if view == NULL {
            return *self.null.get_or_insert_with(|| {
                views.push(0);
                new
            });
        }
        let of = |b: usize| kept.get(b).map_or(open.as_slice(), Buffer::as_slice);
        let found = self.map.entry(
            spread(hash),
            |&(other, number)| {
                hash == other && same((view, text), views[number as usize], of)
            },
            |&(hash, _)| spread(hash),
        );
        let entry = match found {
            Entry::Occupied(entry) => return entry.get().1,
            Entry::Vacant(entry) => entry,
        };
        entry.insert((hash, new));
        if open.len() + text.len() > BLOCK && !open.is_empty() {
            kept.push(std::mem::replace(open, Vec::with_capacity(BLOCK)).into());
        }
        let at = (kept.len() as u128) << 64 | (open.len() as u128) << 96;
        views.push(match view as u32 > SHORT {
            true => view as u64 as u128 | at,
            false => view,
        });
        open.extend_from_slice(text);
        new
    }

    /// The numbers of a column's texts, a row each; NULL has one too.
    ///
    /// A row of the text before it is told by its view alone. And once the texts are many, a
    /// row waits for memory four times: for its place in the table, for its text's view, for
    /// the text, each of them told by the one before. So [`AT_ONCE`] rows take each step
    /// together, and wait at the same time.
    pub(super) fn numbers(
        &mut self,
        column: &ArrayRef,
        numbers: &mut Vec<usize>,
    ) -> Result<()> {
        let (views, buffers) = match column.as_string_view_opt() {
            Some(texts) => (texts.views(), texts.data_buffers()),
            None => (
                column.as_binary_view().views(),
                column.as_binary_view().data_buffers(),
            ),
        };
        let (nulls, len) = (column.nulls(), column.len());
        if self.len() + len > u32::MAX as usize {
            return Err(resources_datafusion_err!(
                "a GROUP BY of over {} texts in one part",
                u32::MAX
            ));
        }
        let view = |row: u32| match nulls {
            Some(nulls) if nulls.is_null(row as usize) => NULL,
            _ => views[row as usize],
        };
        let text = |view: u128| bytes(view, |b| buffers[b].as_slice());
        numbers.clear();
        numbers.reserve(len);

        let mut rows = std::mem::take(&mut self.rows);
        rows.resize(len, 0);
        let (mut told, mut before) = (0, None);
        for row in 0..len as u32 {
            let view = view(row);
            rows[told] = row;
            told += (before != Some(view)) as usize;
            before = Some(view);
        }
        let mut left = &rows[..told];
        let mut hashes = [0; AT_ONCE];
        let mut found = [(0, 0); AT_ONCE];
        while !left.is_empty() {
            let (some, rest) = left.split_at(left.len().min(AT_ONCE));
            let apart = self.len() > APART;
            for (hashed, row) in hashes.iter_mut().zip(some) {
                *hashed = hash(view(*row), text(view(*row)));
            }
            if apart {
                self.look(&hashes[..some.len()], &mut found);
            }
            for (at, row) in some.iter().enumerate() {
                let (view, (number, kept)) = (view(*row), found[at]);
                let of = |b: usize| self.block(b);
                let known = apart && same((view, text(view)), kept, of) && view != 0;
                let number = match known {
                    true => number,
                    false => self.number_of(view, text(view), hashes[at]),
                };
                let next = some.get(at + 1).or(rest.first()).map_or(len as u32, |r| *r);
                for _ in *row..next {
                    numbers.push(number as usize);
                }
            }
            left = rest;
        }
        self.rows = rows;
        Ok(())
    }

    /// The numbers and the views of the texts first met by these hashes (0 where there is
    /// none), read a step of all of them at a time.
    #[inline(always)]
    fn look(&self, hashes: &[u32], found: &mut [(u32, u128); AT_ONCE]) {
        const NONE: u32 = u32::MAX;
        for ((number, _), hash) in found.iter_mut().zip(hashes) {
            let entry = self.map.find(spread(*hash), |(other, _)| other == hash);
            *number = entry.map_or(NONE, |(_, number)| *number);
        }
        for (number, view) in found[..hashes.len()].iter_mut() {
            *view = self.views.get(*number as usize).copied().unwrap_or(0);
        }
        let ends = |view: u128| {
            let text = bytes(view, |b| self.block(b));
            text.first().unwrap_or(&0) ^ text.last().unwrap_or(&0)
        };
        let read = found[..hashes.len()]
            .iter()
            .fold(0, |all, f| all ^ ends(f.1));
        std::hint::black_box(read);
    }

    #[inline(always)]
    fn block(&self, b: usize) -> &[u8] {
        self.kept.get(b).map_or(&self.open, Buffer::as_slice)
    }

    /// The view of the text of this number
    pub(super) fn view(&self, number: usize) -> u128 {
        self.views[number]
    }

    /// The texts, each at its number, and nothing is left of them here.
    pub(super) fn take(&mut self, data_type: &DataType) -> ArrayRef {
        let views = std::mem::take(&mut self.views);
        let null = self.null.take().map(|null| {
            NullBuffer::from_iter((0..views.len()).map(|n| n != null as usize))
        });
        let texts = self.column(views, null, data_type);
        *self = Self::default();
        texts
    }

    /// A column of these views of texts from here.
    pub(super) fn column(
        &mut self,
        views: Vec<u128>,
        nulls: Option<NullBuffer>,
        data_type: &DataType,
    ) -> ArrayRef {
        if !self.open.is_empty() {
            self.kept.push(std::mem::take(&mut self.open).into());
        }
        let data = ArrayData::builder(data_type.clone())
            .len(views.len())
            .buffers(vec![views.into()])
            .add_buffers(self.kept.iter().cloned())
            .nulls(nulls);
        // SAFETY: a short text's view is as it came in a column of this type, and a longer
        // one's names, in `kept`, the bytes that such a column had for it
        make_array(unsafe { data.build_unchecked() })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aggregates::group_values::GroupValues;
    use crate::aggregates::group_values::single_group_by::bytes_view::GroupValuesBytesView;
    use arrow::array::StringViewArray;
    use datafusion_expr::EmitTo;
    use std::collections::HashMap;

    /// Texts of a few and of many letters, some of them NULL, empty, as long as a view holds,
    /// or alike in length and first letters, met alone and in runs, get the numbers a plain
    /// table gives them, before the texts are many and after, and whatever was given out.
    #[test]
    fn a_text_keeps_its_number() -> Result<()> {
        let mut table = GroupValuesBytesView::new(DataType::Utf8View);
        let (mut model, mut order) = (HashMap::new(), Vec::new());
        let (mut seed, mut groups, mut many) = (1u64, Vec::new(), 0);
        let mut next = |most: u64| {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            (seed >> 33) % most
        };
        for batch in 0..60 {
            let most = [40, 1 << 12, 1 << 16][batch / 10 % 3];
            let mut texts: Vec<Option<String>> = Vec::new();
            while texts.len() < 4096 + batch {
                let n = next(most);
                let text = match n % 7 {
                    0 if n < 70 => None,
                    1 if n < 70 => Some(String::new()),
                    0 => Some(format!("{n:x}")),
                    1 => Some(format!("{n:012}")),
                    2 => Some(format!("{n:013}")),
                    3 => Some(format!("https://a.example/{n}/{}", "é".repeat(60))),
                    4 => Some(format!("https://a.example/{}/{n}", "x".repeat(60))),
                    _ => Some(format!("{n:030}")),
                };
                let run = if batch % 3 == 0 && next(4) == 0 {
                    next(90)
                } else {
                    1
                };
                texts.extend((0..run).map(|_| text.clone()));
            }
            // (a part of a column has the column's texts, and its own rows' views and NULLs)
            let (from, all) = (batch % 5, StringViewArray::from_iter(&texts));
            let texts = &texts[from..];
            let column: ArrayRef = std::sync::Arc::new(all.slice(from, texts.len()));
            table.intern(&[column], &mut groups)?;
            let expected = texts.iter().map(|text| {
                *model.entry(text.clone()).or_insert_with(|| {
                    order.push(text.clone());
                    order.len() - 1
                })
            });
            assert_eq!(groups, expected.collect::<Vec<_>>(), "batch {batch}");
            assert_eq!(table.len(), order.len());
            many += (order.len() > APART) as usize;

            let give = match batch % 20 {
                7 => EmitTo::First(order.len() / 3),
                15 => EmitTo::First(order.len()),
                19 => EmitTo::All,
                _ => continue,
            };
            let given = match give {
                EmitTo::First(n) => n,
                EmitTo::All => order.len(),
            };
            let texts = table.emit(give)?;
            let texts = texts[0].as_string_view().iter();
            assert!(
                texts.eq(order.drain(..given).as_slice().iter().map(|t| t.as_deref()))
            );
            model = order.iter().cloned().zip(0..).collect();
            assert_eq!(table.len(), order.len());
        }
        assert!(many > 5, "{many} batches met many texts");
        Ok(())
    }

    /// Texts longer than a block, and together more than several, come out as they came.
    #[test]
    fn long_texts_take_blocks_of_their_own() -> Result<()> {
        let text = |n: usize| format!("{n}").repeat([1, 3 << 20, 700_000, 5][n % 4]);
        let all: ArrayRef =
            std::sync::Arc::new(StringViewArray::from_iter_values((0..20).map(text)));
        let (mut texts, mut numbers) = (Texts::default(), Vec::new());
        for _ in 0..2 {
            texts.numbers(&all, &mut numbers)?;
            assert!(numbers.iter().copied().eq(0..20));
        }
        let blocks = || texts.kept.iter().map(Buffer::len);
        assert!(blocks().count() > 5 && texts.open.len() <= BLOCK);
        assert!(blocks().all(|b| b <= BLOCK || b % (3 << 20) == 0));
        assert_eq!(&texts.take(&DataType::Utf8View), &all);
        assert_eq!((texts.len(), texts.size()), (0, 0));
        Ok(())
    }
}
