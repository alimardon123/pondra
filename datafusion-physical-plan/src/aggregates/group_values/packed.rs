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

//! [`GroupValuesPacked`]: the groups of several columns of whole numbers and texts, by one number a row

use crate::aggregates::AGGREGATION_HASH_SEED;
use crate::aggregates::group_values::GroupValues;
use crate::aggregates::group_values::multi_group_by::GroupValuesColumn;
use crate::aggregates::group_values::single_group_by::primitive::{
    GroupValuesPrimitive, Halves, HashValue, hash_half, spread,
};
use arrow::array::types::{ArrowPrimitiveType, Decimal128Type, UInt64Type};
use arrow::array::{Array, ArrayData, ArrayRef, AsArray, make_array};
use arrow::buffer::{BooleanBuffer, Buffer, NullBuffer, ScalarBuffer};
use arrow::datatypes::{DataType, SchemaRef};
use datafusion_common::Result;
use datafusion_expr::EmitTo;
use hashbrown::hash_table::{Entry, HashTable};
use std::hash::BuildHasher;
use std::ops::{BitAnd, BitOr, BitOrAssign};

/// A [`GroupValues`] of several columns of whole numbers (dates, times and decimals
/// of up to 18 digits too) and texts.
///
/// A row's values, each less its column's least, take few bits: an item, a store
/// and a month 25 of them. A text is a number too, its place among its column's
/// ([`Words`]). Put together they are one number, whose group
/// [`GroupValuesPrimitive`] finds with one hash and one look, where a table of
/// several columns hashes, looks at and compares each of them, at a place of
/// memory of its own.
///
/// A value outside its column's bits has every group's number written again with
/// more of them, and in numbers of 128 bits once 64 don't hold them (a user's id is
/// often a hash, which takes 64 alone). Once those don't either, or a column has too
/// many texts, the groups go on in a [`GroupValuesColumn`]. Each group keeps its index
/// in all of this.
pub struct GroupValuesPacked {
    schema: SchemaRef,
    /// Where each column's values stand in a row's number
    places: Vec<Place>,
    /// A text column's texts
    words: Vec<Option<Words>>,
    /// How many rows those are the texts of
    seen: usize,
    /// How many times a value has come outside of its place
    widened: u32,
    /// How many groups' numbers were written again for that: past two for each row, where
    /// a column grows and the others leave it little room, the numbers are wider ones, or
    /// the groups go on apart
    rewritten: usize,
    /// Whether a NULL came in each column
    nulls: Vec<bool>,
    groups: Groups,
}

/// The groups by their numbers, or apart from them.
enum Groups {
    Narrow(Numbered<UInt64Type>),
    /// (numbers of 128 bits: a DECIMAL's type is one of those)
    Wide(Numbered<Decimal128Type>),
    /// Where one number doesn't hold their values
    Apart(Box<GroupValuesColumn<false>>),
}

struct Numbered<T: ArrowPrimitiveType> {
    groups: GroupValuesPrimitive<T>,
    /// One batch's numbers
    rows: Vec<T::Native>,
}

impl<T: ArrowPrimitiveType> Numbered<T>
where
    T::Native: Number,
{
    fn new() -> Self {
        Self {
            groups: GroupValuesPrimitive::new(T::DATA_TYPE),
            rows: vec![],
        }
    }

    fn size(&self) -> usize {
        self.groups.size() + self.rows.capacity() * size_of::<T::Native>()
    }

    fn clear_shrink(&mut self, num_rows: usize) {
        self.groups.clear_shrink(num_rows);
        self.rows.clear();
        self.rows.shrink_to(num_rows);
    }

    /// Gives out groups by their numbers.
    fn emit(&mut self, emit_to: EmitTo) -> Result<ScalarBuffer<T::Native>> {
        let groups = self.groups.emit(emit_to)?.remove(0);
        Ok(groups.as_primitive::<T>().values().clone())
    }
}

/// What a row's number is made of
trait Number:
    HashValue
    + Halves
    + Default
    + PartialEq
    + BitAnd<Output = Self>
    + BitOr<Output = Self>
    + BitOrAssign
{
    /// Every bit
    const ALL: Self;
    fn of(value: u64) -> Self;
    /// Every bit where `all` has them, none where it is 0
    fn spread(all: u64) -> Self;
    fn low(self) -> u64;
    fn plus(self, one: Self) -> Self;
    fn up(self, bits: u32) -> Self;
    fn down(self, bits: u32) -> Self;
    /// The first `bits` bits
    #[inline(always)]
    fn first(bits: u32) -> Self {
        Self::of(1).up(bits).plus(Self::ALL)
    }
}

macro_rules! number {
    ($($t:ty: $all:expr),+) => {
        $(impl Number for $t {
            const ALL: Self = $all;
            #[inline(always)]
            fn of(value: u64) -> Self {
                value as Self
            }
            #[inline(always)]
            fn spread(all: u64) -> Self {
                all as i64 as Self
            }
            #[inline(always)]
            fn low(self) -> u64 {
                self as u64
            }
            #[inline(always)]
            fn plus(self, one: Self) -> Self {
                self.wrapping_add(one)
            }
            #[inline(always)]
            fn up(self, bits: u32) -> Self {
                self.wrapping_shl(bits)
            }
            #[inline(always)]
            fn down(self, bits: u32) -> Self {
                self.wrapping_shr(bits)
            }
        })+
    };
}
number!(u64: u64::MAX, i128: -1);

/// A column's `bits` bits of a row's number, from `shift` on: 0 for a NULL, 1 for
/// `least` and one more for each value after it.
#[derive(Clone, Copy, Debug, Default)]
struct Place {
    least: i64,
    bits: u32,
    shift: u32,
}

impl Place {
    /// Any value of 64 bits has this place, and a NULL
    const WIDEST: u32 = 65;

    /// A row's value, None for a NULL.
    #[inline(always)]
    fn of<N: Number>(self, row: N) -> Option<i64> {
        let at = row.down(self.shift) & N::first(self.bits);
        let after = at.plus(N::ALL).low() as i64;
        (at != N::default()).then(|| self.least.wrapping_add(after))
    }

    /// A value at its place, which it has one at.
    #[inline(always)]
    fn put<N: Number>(self, value: i64) -> N {
        let after = N::of(value.wrapping_sub(self.least) as u64);
        after.plus(N::of(1)).up(self.shift)
    }
}

/// A value of up to 64 bits of a fixed width
trait Whole: Copy + Into<i128> {
    fn wide(self) -> i64;
    /// Whether it is that number: a DECIMAL past its digits may take more bits
    fn fits(self) -> bool {
        true
    }
}

macro_rules! whole {
    ($($t:ty),+) => {
        $(impl Whole for $t {
            #[inline(always)]
            fn wide(self) -> i64 {
                self as i64
            }
        })+
    };
}
whole!(i8, i16, i32, i64);

impl Whole for i128 {
    #[inline(always)]
    fn wide(self) -> i64 {
        self as i64
    }
    #[inline(always)]
    fn fits(self) -> bool {
        self as i64 as i128 == self
    }
}

/// `$f` over the values of a column of whole numbers, as signed ones of as many
/// bits, and its nulls: what order they come in is no matter here.
macro_rules! over {
    ($column:expr, |$values:ident, $nulls:ident| $f:expr) => {{
        let data = $column.to_data();
        let $nulls = data.nulls();
        match data.data_type().primitive_width() {
            Some(1) => {
                let $values = &data.buffer::<i8>(0)[..data.len()];
                $f
            }
            Some(2) => {
                let $values = &data.buffer::<i16>(0)[..data.len()];
                $f
            }
            Some(4) => {
                let $values = &data.buffer::<i32>(0)[..data.len()];
                $f
            }
            Some(16) => {
                let $values = &data.buffer::<i128>(0)[..data.len()];
                $f
            }
            _ => {
                let $values = &data.buffer::<i64>(0)[..data.len()];
                $f
            }
        }
    }};
}

impl GroupValuesPacked {
    /// Whether there are several columns, each of whole numbers or texts.
    pub fn supported_schema(schema: &SchemaRef) -> bool {
        use DataType::*;
        let whole =
            |t: &DataType| t.is_integer() || t.is_temporal() && !matches!(t, Interval(_));
        schema.fields().len() > 1
            && schema.fields().iter().all(|f| match f.data_type() {
                Decimal128(digits, _) => *digits <= 18,
                t => whole(t) || is_text(t),
            })
    }

    pub fn new(schema: SchemaRef) -> Self {
        let text = |t: &DataType| is_text(t).then(Words::default);
        Self {
            places: vec![Place::default(); schema.fields().len()],
            words: schema
                .fields()
                .iter()
                .map(|f| text(f.data_type()))
                .collect(),
            seen: 0,
            widened: 0,
            rewritten: 0,
            nulls: vec![false; schema.fields().len()],
            schema,
            groups: Groups::Narrow(Numbered::new()),
        }
    }

    /// Each row's number into `rows`; false where a value is outside its place.
    fn pack(&mut self, columns: &[ArrayRef]) -> bool {
        let keys = columns.iter().zip(self.schema.fields());
        for (is, key) in keys.map(|(c, f)| (c.data_type(), f.data_type())) {
            assert!(alike(is, key), "a key of type {key} in a column of {is}");
        }
        for (null, column) in self.nulls.iter_mut().zip(columns) {
            *null |= column.null_count() > 0;
        }
        let (places, words) = (&self.places, &mut self.words);
        match &mut self.groups {
            Groups::Narrow(of) => pack(columns, places, words, &mut of.rows),
            Groups::Wide(of) => pack(columns, places, words, &mut of.rows),
            Groups::Apart(_) => true,
        }
    }

    /// Whether one number doesn't hold the groups' values.
    fn apart(&self) -> bool {
        matches!(self.groups, Groups::Apart(_))
    }

    /// Whether a column has too many texts: more than 2^16, or twice as many beside another
    /// column of texts, since the columns' own table compares each of them.
    fn many(&self) -> bool {
        let texts = self.words.iter().flatten().count();
        let most = 16 + u32::from(texts > 1);
        let mut words = self.words.iter().flatten();
        words.any(|words| words.many(self.seen, most))
    }

    /// Whether a column has too many texts by the first of the first batch's rows.
    fn told(&mut self, columns: &[ArrayRef]) -> bool {
        if self.seen > 0
            || columns[0].len() <= LOOK
            || self.words.iter().all(Option::is_none)
        {
            return false;
        }
        self.seen = LOOK;
        let first: Vec<ArrayRef> = columns.iter().map(|c| c.slice(0, LOOK)).collect();
        self.pack(&first);
        self.many()
    }

    /// Places with room for the values of `columns` too, and the groups' numbers
    /// written again; or the groups in a table of several columns.
    fn widen(&mut self, columns: &[ArrayRef]) -> Result<()> {
        match &mut self.groups {
            Groups::Narrow(of) => {
                let held = of.emit(EmitTo::All)?;
                self.widen_from(&held, columns, false)
            }
            Groups::Wide(of) => {
                let held = of.emit(EmitTo::All)?;
                self.widen_from(&held, columns, true)
            }
            Groups::Apart(_) => Ok(()),
        }
    }

    fn widen_from<N: Number>(
        &mut self,
        held: &[N],
        columns: &[ArrayRef],
        mut wide: bool,
    ) -> Result<()> {
        let kinds = self.places.iter().zip(&self.words);
        let ends: Vec<Ends> = columns
            .iter()
            .zip(kinds)
            .map(|(column, (place, words))| match words {
                Some(words) => words.ends(),
                None => over!(column, |values, nulls| ends(values, nulls))
                    .into_iter()
                    .chain(
                        held.iter()
                            .filter_map(|row| place.of(*row).map(i128::from))
                            .map(|v| (v, v)),
                    )
                    .reduce(|a, b| (a.0.min(b.0), a.1.max(b.1))),
            })
            .collect();
        self.rewritten += held.len();
        let often = self.rewritten > 2 * self.seen;
        // (32 bits at best: the table's entries then hold all of a number)
        let widened = self.widened;
        let rooms = |bits: u32, most: u32| (0..=most).rev().map(move |room| (bits, room));
        let narrow = rooms(32, widened + 1).take(2).chain(rooms(64, widened + 1));
        let narrow = narrow.filter(|_| !wide && !often);
        let places = narrow
            .chain(rooms(128, widened + 1).filter(|_| !(wide && often)))
            .filter(|_| !self.many())
            .find_map(|(bits, room)| Some((bits, places(&ends, room, bits)?)));
        self.widened += 1;
        let Some((bits, places)) = places else {
            let mut apart = GroupValuesColumn::try_new(self.schema.clone())?;
            if !held.is_empty() {
                apart.take_groups(&self.columns(held)?)?;
            }
            self.groups = Groups::Apart(Box::new(apart));
            self.words.clear();
            return Ok(());
        };
        wide |= bits > u64::BITS;
        if wide && !matches!(self.groups, Groups::Wide(_)) {
            self.rewritten = 0;
            self.groups = Groups::Wide(Numbered::new());
        }
        let from = std::mem::replace(&mut self.places, places);
        match &mut self.groups {
            Groups::Narrow(of) => {
                let held = moved(held, &from, &self.places);
                of.groups.intern_values(&held, &mut vec![])
            }
            Groups::Wide(of) => {
                let held = moved(held, &from, &self.places);
                of.groups.intern_values(&held, &mut vec![])
            }
            Groups::Apart(_) => Ok(()),
        }
    }

    /// Gives back the memory of the texts, which no group has any more.
    fn forget_texts(&mut self) {
        self.words
            .iter_mut()
            .flatten()
            .for_each(|w| *w = Words::default());
        (self.seen, self.rewritten) = (0, 0);
    }

    /// The columns of these numbers.
    fn columns<N: Number>(&mut self, rows: &[N]) -> Result<Vec<ArrayRef>> {
        let fields = self.schema.fields().iter().zip(&self.places);
        fields
            .zip(self.words.iter_mut().zip(&self.nulls))
            .map(|((field, place), (words, null))| {
                let nulls = if *null { nulls(rows, *place) } else { None };
                match words {
                    Some(words) => {
                        Ok(words.column(rows, *place, nulls, field.data_type()))
                    }
                    None => column(rows, *place, nulls, field.data_type()),
                }
            })
            .collect()
    }
}

/// Each row's number from its columns; false where a value is outside its place.
fn pack<N: Number>(
    columns: &[ArrayRef],
    places: &[Place],
    words: &mut [Option<Words>],
    rows: &mut Vec<N>,
) -> bool {
    rows.clear();
    rows.resize(columns[0].len(), N::default());
    let kinds = places.iter().zip(words);
    let mut fits = true;
    for (column, (place, words)) in columns.iter().zip(kinds) {
        fits &= match words {
            Some(words) => words.put(column, *place, rows),
            None => over!(column, |values, nulls| put(values, nulls, *place, rows)),
        }
    }
    fits
}

/// These numbers with each value moved from its place in `from` to that in `to`.
fn moved<N: Number, M: Number>(rows: &[N], from: &[Place], to: &[Place]) -> Vec<M> {
    let moved = |row: &N| {
        let places = from.iter().zip(to);
        places.fold(M::default(), |new, (from, to)| {
            new | from.of(*row).map_or(M::default(), |value| to.put(value))
        })
    };
    rows.iter().map(moved).collect()
}

/// The least and the greatest of a column's values, None where it has none.
type Ends = Option<(i128, i128)>;

/// Places for values between `ends`, side by side in `most` bits, each with `room`
/// bits more than those values take, half of it below them (but none below 0 for values
/// that aren't: keys, amounts and the numbers of texts).
fn places(ends: &[Ends], room: u32, most: u32) -> Option<Vec<Place>> {
    let mut shift = 0;
    let place = |ends: &Ends| {
        let Some((least, greatest)) = *ends else {
            return Some(Place {
                shift,
                ..Default::default()
            });
        };
        let (first, last) = (i64::try_from(least).ok()?, i64::try_from(greatest).ok()?);
        let values = last.abs_diff(first).saturating_add(1);
        let bits = u64::BITS - values.leading_zeros() + room;
        let widest = bits >= u64::BITS;
        let bits = if widest { Place::WIDEST } else { bits };
        if shift + bits > most {
            return None;
        }
        let least = if widest {
            i64::MIN
        } else {
            // (a place past the greatest number of all would take in the least ones)
            let after = (1u64 << bits) - 2;
            let floor = if first < 0 { i64::MIN } else { 0 };
            let least = first.saturating_sub_unsigned((after + 1 - values) / 2);
            least.max(floor).min(i64::MAX.wrapping_sub_unsigned(after))
        };
        shift += bits;
        Some(Place {
            least,
            bits,
            shift: shift - bits,
        })
    };
    ends.iter().map(place).collect()
}

/// Puts each value at its place in its row's number; false where one is outside.
fn put<T: Whole, N: Number>(
    values: &[T],
    nulls: Option<&NullBuffer>,
    place: Place,
    rows: &mut [N],
) -> bool {
    // (the bits of every place asked for, and whether one is of a value that has none)
    let (mut asked, mut odd) = (0, false);
    let mut add = |row: &mut N, value: T, there: u64| {
        let after = value.wide().wrapping_sub(place.least) as u64;
        asked |= (after | after.wrapping_add(1)) & there;
        odd |= !value.fits() & (there != 0);
        *row |= (N::of(after).plus(N::of(1)) & N::spread(there)).up(place.shift);
    };
    match nulls {
        None => rows
            .iter_mut()
            .zip(values)
            .for_each(|(row, value)| add(row, *value, u64::MAX)),
        Some(nulls) => {
            let there = nulls.inner().bit_chunks();
            for ((rows, values), there) in rows
                .chunks_mut(64)
                .zip(values.chunks(64))
                .zip(there.iter_padded())
            {
                for (i, (row, value)) in rows.iter_mut().zip(values).enumerate() {
                    add(row, *value, (there >> i & 1).wrapping_neg());
                }
            }
        }
    }
    !odd && asked.checked_shr(place.bits).unwrap_or(0) == 0
}

/// The least and the greatest of the values that are there.
fn ends<T: Whole>(values: &[T], nulls: Option<&NullBuffer>) -> Ends {
    let (mut least, mut greatest) = (i64::MAX, i64::MIN);
    let mut odd = None;
    let mut meet = |value: &T| {
        if value.fits() {
            least = least.min(value.wide());
            greatest = greatest.max(value.wide());
        } else {
            odd = Some((*value).into()); // (no place holds it)
        }
    };
    match nulls {
        None => values.iter().for_each(meet),
        Some(nulls) => nulls.valid_indices().for_each(|i| meet(&values[i])),
    }
    let ends = (least <= greatest).then_some((least as i128, greatest as i128));
    odd.map(|odd| (odd, odd)).or(ends)
}

/// The column of whole numbers of type `data_type` that stand at `place` in `rows`.
fn column<N: Number>(
    rows: &[N],
    place: Place,
    nulls: Option<NullBuffer>,
    data_type: &DataType,
) -> Result<ArrayRef> {
    let value = |row: &N| place.of(*row).unwrap_or(0);
    let values: Buffer = match data_type.primitive_width() {
        Some(1) => rows
            .iter()
            .map(|r| value(r) as i8)
            .collect::<Vec<_>>()
            .into(),
        Some(2) => rows
            .iter()
            .map(|r| value(r) as i16)
            .collect::<Vec<_>>()
            .into(),
        Some(4) => rows
            .iter()
            .map(|r| value(r) as i32)
            .collect::<Vec<_>>()
            .into(),
        Some(16) => rows
            .iter()
            .map(|r| value(r) as i128)
            .collect::<Vec<_>>()
            .into(),
        _ => rows.iter().map(value).collect::<Vec<_>>().into(),
    };
    let data = ArrayData::builder(data_type.clone())
        .len(rows.len())
        .add_buffer(values)
        .nulls(nulls)
        .build()?;
    Ok(make_array(data))
}

/// Where a column's values are there, None where all are.
fn nulls<N: Number>(rows: &[N], place: Place) -> Option<NullBuffer> {
    let there = BooleanBuffer::collect_bool(rows.len(), |i| place.of(rows[i]).is_some());
    Some(NullBuffer::new(there)).filter(|n| n.null_count() > 0)
}

/// Whether the bits of a column of type `is` are those of a key's (its time zone and a DECIMAL's
/// digits are the key's).
fn alike(is: &DataType, key: &DataType) -> bool {
    use DataType::*;
    match (is, key) {
        (Timestamp(is, _), Timestamp(key, _)) => is == key,
        (Decimal128(..), Decimal128(..)) => true,
        _ => is == key,
    }
}

/// Whether a column is of texts or bytes in views.
fn is_text(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Utf8View | DataType::BinaryView)
}

/// The rows that tell first whether a column's texts are too many.
const LOOK: usize = 1 << 10;

/// A column's texts, each with a number, in the order they are met.
#[derive(Default)]
struct Words {
    /// Each text's number, by its hash's half
    map: HashTable<(u32, u32)>,
    /// Each text's view: all of a short one, and where a longer one is in `kept`
    views: Vec<u128>,
    /// The longer texts, those met since the last column was made in `open`
    kept: Vec<Buffer>,
    open: Vec<u8>,
    /// The numbers of the views met last, each at a place its bits tell
    near: Vec<Near>,
    /// How many times `put` ran
    puts: u64,
    /// How many rows had a text that wasn't among those: the batches' before, and this one's
    /// (which may be put again, at other places)
    far: (usize, usize),
}

/// A view that came in the batch of `put`: within one batch, the same view is the same text.
#[derive(Clone, Copy, Default)]
struct Near {
    view: u128,
    put: u64,
    number: u32,
}

/// The bytes a longer text's view names.
#[inline(always)]
fn text<'a>(view: u128, buffer: impl Fn(usize) -> &'a [u8]) -> &'a [u8] {
    &buffer((view >> 64) as u32 as usize)[(view >> 96) as usize..][..view as u32 as usize]
}

impl Words {
    /// The longest text its view holds
    const SHORT: u32 = 12;
    /// How many views `near` holds, by the bits of their places
    const NEAR: u32 = 10;

    /// Whether the texts are too many to be numbered: more than 2^`most`, which is what
    /// stays in a core's own cache. The first rows tell, as where each row has a text of
    /// its own (customers' names, pages' addresses): among n of them a text is met again
    /// some n²/2T times, with T texts to choose from (and five times more or less by
    /// chance, among as few as [`LOOK`]).
    ///
    /// Only the rows that look a text up count for that: where most have one of the few
    /// met just before (no phrase, on most pages), 16 times as many texts are few.
    fn many(&self, seen: usize, most: u32) -> bool {
        let (met, far) = (self.views.len(), self.far.0 + self.far.1);
        let most = most + if far * 4 <= seen { 4 } else { 0 };
        met > 1 << most
            || self.open.len() + self.kept.iter().map(Buffer::len).sum::<usize>()
                > 1 << (most + 8)
            || (LOOK..1 << 15).contains(&seen)
                && far * far > (far - met.min(far) + 5) << most
    }

    fn ends(&self) -> Ends {
        self.views
            .len()
            .checked_sub(1)
            .map(|last| (0, last as i128))
    }

    fn size(&self) -> usize {
        self.map.allocation_size()
            + self.views.capacity() * size_of::<u128>()
            + self.kept.iter().map(Buffer::capacity).sum::<usize>()
            + self.open.capacity()
            + self.near.capacity() * size_of::<Near>()
    }

    /// Puts each text's number at its place in its row's; false where one is outside.
    fn put<N: Number>(
        &mut self,
        column: &ArrayRef,
        place: Place,
        rows: &mut [N],
    ) -> bool {
        let data = column.to_data();
        let (views, buffers) = (data.buffer::<u128>(0), &data.buffers()[1..]);
        self.near.resize(1 << Self::NEAR, Near::default());
        self.puts += 1;
        self.far.1 = 0;
        match data.nulls() {
            None => {
                for (row, view) in rows.iter_mut().zip(views) {
                    *row |= place.put::<N>(self.near(*view, buffers) as i64);
                }
            }
            Some(nulls) => nulls.valid_indices().for_each(|i| {
                rows[i] |= place.put::<N>(self.near(views[i], buffers) as i64);
            }),
        }
        let after = (self.views.len() as i64).wrapping_sub(place.least) as u64;
        after.checked_shr(place.bits).unwrap_or(0) == 0
    }

    /// A text's number: a look at one view, where the batch had it before.
    #[inline(always)]
    fn near(&mut self, view: u128, buffers: &[Buffer]) -> u32 {
        let bits =
            (view as u64 ^ (view >> 64) as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let at = (bits >> (64 - Self::NEAR)) as usize;
        let near = self.near[at];
        if near.view == view && near.put == self.puts {
            return near.number;
        }
        self.far.1 += 1;
        let (put, number) = (self.puts, self.number(view, buffers));
        self.near[at] = Near { view, put, number };
        number
    }

    /// A text's number, a new one where none before was the same.
    #[inline(never)]
    fn number(&mut self, view: u128, buffers: &[Buffer]) -> u32 {
        let Self {
            map,
            views,
            kept,
            open,
            ..
        } = self;
        let long = view as u32 > Self::SHORT;
        let bytes = match long {
            true => text(view, |b| buffers[b].as_slice()),
            false => &[],
        };
        let hash = hash_half(match long {
            true => AGGREGATION_HASH_SEED.hash_one(bytes),
            false => AGGREGATION_HASH_SEED.hash_one(view),
        });
        let same = |&(other, number): &(u32, u32)| {
            let of = |b: usize| kept.get(b).map_or(open.as_slice(), Buffer::as_slice);
            // (a view starts with its text's length and first letters)
            hash == other
                && match (views[number as usize], long) {
                    (word, true) => word as u64 == view as u64 && text(word, of) == bytes,
                    (word, false) => word == view,
                }
        };
        match map.entry(spread(hash), same, |&(hash, _)| spread(hash)) {
            Entry::Occupied(entry) => entry.get().1,
            Entry::Vacant(entry) => {
                let number = views.len() as u32;
                entry.insert((hash, number));
                let at = (kept.len() as u128) << 64 | (open.len() as u128) << 96;
                views.push(if long { view as u64 as u128 | at } else { view });
                open.extend_from_slice(bytes);
                number
            }
        }
    }

    /// The column of the texts whose numbers stand at `place` in `rows`.
    fn column<N: Number>(
        &mut self,
        rows: &[N],
        place: Place,
        nulls: Option<NullBuffer>,
        data_type: &DataType,
    ) -> ArrayRef {
        if !self.open.is_empty() {
            self.kept.push(std::mem::take(&mut self.open).into());
        }
        let view = |row: &N| place.of(*row).map_or(0, |n| self.views[n as usize]);
        let views: Vec<u128> = rows.iter().map(view).collect();
        let data = ArrayData::builder(data_type.clone())
            .len(rows.len())
            .buffers(vec![views.into()])
            .add_buffers(self.kept.iter().cloned())
            .nulls(nulls);
        // SAFETY: a short text's view is as it came in a column of this type, and a longer
        // one's names, in `kept`, the bytes that such a column had for it
        make_array(unsafe { data.build_unchecked() })
    }
}

impl GroupValues for GroupValuesPacked {
    fn intern(&mut self, columns: &[ArrayRef], groups: &mut Vec<usize>) -> Result<()> {
        if !self.apart() {
            for words in self.words.iter_mut().flatten() {
                words.far = (words.far.0 + words.far.1, 0);
            }
            let (before, told) = (self.seen, self.told(columns));
            if !told {
                self.seen = before + columns[0].len();
            }
            if told || !self.pack(columns) || self.many() {
                self.widen(columns)?;
                let packed = self.pack(columns);
                debug_assert!(packed);
            }
        }
        match &mut self.groups {
            Groups::Narrow(of) => of.groups.intern_values(&of.rows, groups),
            Groups::Wide(of) => of.groups.intern_values(&of.rows, groups),
            Groups::Apart(apart) => apart.intern(columns, groups),
        }
    }

    fn size(&self) -> usize {
        let words: usize = self.words.iter().flatten().map(Words::size).sum();
        words
            + match &self.groups {
                Groups::Narrow(of) => of.size(),
                Groups::Wide(of) => of.size(),
                Groups::Apart(apart) => apart.size(),
            }
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn len(&self) -> usize {
        match &self.groups {
            Groups::Narrow(of) => of.groups.len(),
            Groups::Wide(of) => of.groups.len(),
            Groups::Apart(apart) => apart.len(),
        }
    }

    fn emit(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        let columns = match &mut self.groups {
            Groups::Narrow(of) => {
                let rows = of.emit(emit_to)?;
                self.columns(&rows)
            }
            Groups::Wide(of) => {
                let rows = of.emit(emit_to)?;
                self.columns(&rows)
            }
            Groups::Apart(apart) => apart.emit(emit_to),
        };
        if self.is_empty() {
            self.forget_texts();
        }
        columns
    }

    fn clear_shrink(&mut self, num_rows: usize) {
        match &mut self.groups {
            Groups::Narrow(of) => of.clear_shrink(num_rows),
            Groups::Wide(of) => of.clear_shrink(num_rows),
            Groups::Apart(apart) => apart.clear_shrink(num_rows),
        }
        self.forget_texts();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{
        Date32Array, Decimal128Array, Int8Array, Int32Array, Int64Array, StringViewArray,
        TimestampMicrosecondArray, UInt16Array, UInt64Array,
    };
    use arrow::datatypes::{Field, Schema, TimeUnit};
    use std::sync::Arc;

    type Row = [Option<i64>; 7];

    /// The bits of a number that holds a row, 0 where the groups are apart
    fn bits(packed: &GroupValuesPacked) -> u32 {
        match packed.groups {
            Groups::Narrow(_) => 64,
            Groups::Wide(_) => 128,
            Groups::Apart(_) => 0,
        }
    }

    /// Rows of an item's, a small number's, a day's, a moment's, a big number's, a price's and a
    /// name's columns.
    fn columns(rows: &[Row]) -> Vec<ArrayRef> {
        let of = |c: usize| rows.iter().map(move |row| row[c]);
        vec![
            Arc::new(Int64Array::from_iter(of(0))),
            Arc::new(Int8Array::from_iter(of(1).map(|v| v.map(|v| v as i8)))),
            Arc::new(Date32Array::from_iter(of(2).map(|v| v.map(|v| v as i32)))),
            Arc::new(
                TimestampMicrosecondArray::from_iter(of(3)).with_timezone("Asia/Dubai"),
            ),
            Arc::new(UInt64Array::from_iter(of(4).map(|v| v.map(|v| v as u64)))),
            Arc::new(
                Decimal128Array::from_iter(of(5).map(|v| v.map(|v| v as i128)))
                    .with_precision_and_scale(18, 2)
                    .unwrap(),
            ),
            Arc::new(StringViewArray::from_iter(of(6).map(|v| v.map(name)))),
        ]
    }

    /// A name of up to 45 bytes, some of which begin alike.
    fn name(n: i64) -> String {
        format!("{}{n}", "a name ".repeat(n as usize % 7))
    }

    fn schema() -> SchemaRef {
        let moment =
            DataType::Timestamp(TimeUnit::Microsecond, Some("Asia/Dubai".into()));
        let types = [
            DataType::Int64,
            DataType::Int8,
            DataType::Date32,
            moment,
            DataType::UInt64,
            DataType::Decimal128(18, 2),
            DataType::Utf8View,
        ];
        let fields = types.into_iter().zip(["a", "b", "c", "d", "e", "f", "g"]);
        Arc::new(Schema::new(
            fields
                .map(|(t, name)| Field::new(name, t, true))
                .collect::<Vec<_>>(),
        ))
    }

    /// Batches whose ranges move by `step` a batch give each row the group that a table
    /// of several columns gives it, and the groups are its groups, some of them given
    /// out before the rest come.
    #[test]
    fn a_rows_number_has_its_groups_index() -> Result<()> {
        // (two columns that move by 2^40 are soon too far apart for a number of 64 bits, and two whose
        // values are a third of a type's range apart for one of 128)
        for (step, spread, most) in [
            (0, 1, 64),
            (30, 40, 64),
            (-900, 1_000, 64),
            (1 << 40, 1 << 10, 128),
            (i64::MAX / 3, 7, 0),
        ] {
            let mut packed = GroupValuesPacked::new(schema());
            let mut plain = GroupValuesColumn::<false>::try_new(schema())?;
            let (mut got, mut want) = (vec![], vec![]);
            for batch in 0..9i64 {
                let value = |c: i64, r: i64| {
                    let some =
                        (r * (c + 3) + batch) % 13 != 0 || c == 2 && batch % 2 == 0;
                    let v = r * 31 % if c == 6 { 9 + batch } else { 7 + c };
                    some.then_some(match c {
                        0 | 3 => (v * spread).wrapping_add(step.wrapping_mul(batch)),
                        1 => v - 3 - batch,
                        2 => v * 1_000 - batch,
                        5 | 6 => v,
                        _ => v.wrapping_sub(3 * (batch > 3 && most != 64) as i64),
                    })
                };
                let rows: Vec<Row> = (0..1_000)
                    .map(|r| std::array::from_fn(|c| value(c as i64, r)))
                    .collect();
                let columns: Vec<ArrayRef> = columns(&rows)
                    .iter()
                    .map(|c| c.slice(batch as usize, 900))
                    .collect();
                packed.intern(&columns, &mut got)?;
                plain.intern(&columns, &mut want)?;
                assert_eq!(got, want, "step {step}, batch {batch}");
                assert_eq!(packed.len(), plain.len());
                if batch % 3 == 1 {
                    let first = EmitTo::First(plain.len() / 2);
                    assert_eq!(packed.emit(first)?, plain.emit(first)?);
                }
            }
            assert_eq!(bits(&packed), most, "step {step}");
            assert!(packed.widened > 1 || step == 0, "step {step}");
            assert!(packed.size() > 0 && !packed.is_empty());
            assert_eq!(packed.emit(EmitTo::All)?, plain.emit(EmitTo::All)?);
            packed.clear_shrink(10);
            assert!(packed.is_empty());
        }
        Ok(())
    }

    /// Columns of NULLs alone, one that has values from its second batch on, and none.
    #[test]
    fn nulls_alone_take_no_bits() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::UInt16, true),
            Field::new("b", DataType::Int64, true),
        ]));
        let batch = |a: Vec<Option<u16>>, b: Vec<Option<i64>>| -> Vec<ArrayRef> {
            vec![
                Arc::new(UInt16Array::from(a)),
                Arc::new(Int64Array::from(b)),
            ]
        };
        let mut packed = GroupValuesPacked::new(schema);
        assert_eq!(packed.emit(EmitTo::All)?, batch(vec![], vec![]));
        let mut groups = vec![];
        packed.intern(&batch(vec![None; 3], vec![None; 3]), &mut groups)?;
        assert_eq!(groups, [0, 0, 0]);
        let ends = vec![Some(i64::MIN), None, Some(i64::MIN + 9)];
        packed.intern(&batch(vec![None, None, Some(65_535)], ends), &mut groups)?;
        assert_eq!(groups, [1, 0, 2]);
        packed.intern(&batch(vec![None], vec![Some(i64::MAX)]), &mut groups)?;
        assert_eq!(groups, [3]);
        assert_eq!(bits(&packed), 128);
        let all = vec![None, Some(i64::MIN), Some(i64::MIN + 9), Some(i64::MAX)];
        let first = vec![None, None, Some(65_535), None];
        assert_eq!(packed.emit(EmitTo::All)?, batch(first, all));
        Ok(())
    }

    /// Neither end of a column's type is taken for a value at the other.
    #[test]
    fn the_greatest_number_is_not_before_the_least() -> Result<()> {
        let fields = ["a", "b"].map(|name| Field::new(name, DataType::Int64, false));
        let schema = Arc::new(Schema::new(fields.to_vec()));
        for ends in [[i64::MIN, i64::MAX], [i64::MAX, i64::MIN]] {
            let mut packed = GroupValuesPacked::new(schema.clone());
            let mut groups = vec![];
            for (at, end) in ends.into_iter().enumerate() {
                let column = || Arc::new(Int64Array::from(vec![end])) as ArrayRef;
                packed.intern(&[column(), column()], &mut groups)?;
                assert_eq!(groups, [at]);
                assert_eq!(packed.apart(), at == 1);
            }
            let column = || Arc::new(Int64Array::from(ends.to_vec())) as ArrayRef;
            assert_eq!(packed.emit(EmitTo::All)?, [column(), column()]);
        }
        Ok(())
    }

    /// Rows whose hashes are the same, for what is NULL in them leaves the hash as it was:
    /// each keeps its group in the table of several columns.
    #[test]
    fn groups_keep_their_indexes_apart() -> Result<()> {
        let field = |name| Field::new(name, DataType::Int64, true);
        let schema = Arc::new(Schema::new(["a", "b", "c"].map(field).to_vec()));
        let columns = |rows: &[[Option<i64>; 3]]| -> Vec<ArrayRef> {
            let of = |c| Int64Array::from_iter(rows.iter().map(|row| row[c]));
            (0..3).map(|c| Arc::new(of(c)) as ArrayRef).collect()
        };
        let (one, two) = (Some(1), Some(2));
        let rows = columns(&[
            [one, None, two],
            [one, two, None],
            [None, one, two],
            [two, two, two],
            [None, None, two],
            [None, two, None],
            [two, None, None],
            [one, one, one],
        ]);
        let mut groups = vec![];
        let mut packed = GroupValuesPacked::new(schema.clone());
        packed.intern(&rows, &mut groups)?;
        assert_eq!(groups, [0, 1, 2, 3, 4, 5, 6, 7]);
        let ends = columns(&[[Some(i64::MIN); 3], [Some(i64::MAX); 3]]);
        packed.intern(&ends, &mut groups)?;
        assert!(packed.apart());
        assert_eq!(groups, [8, 9]);
        packed.intern(&rows, &mut groups)?;
        assert_eq!(groups, [0, 1, 2, 3, 4, 5, 6, 7]);
        let shown = packed.emit(EmitTo::First(8))?;
        assert_eq!(shown, rows);
        Ok(())
    }

    /// A user's number that is a hash, any 64 bits, beside others: one number of 128 bits, and what comes after the first
    /// batch never changes its place; two such are apart.
    #[test]
    fn a_hash_beside_a_number_is_a_wide_number() -> Result<()> {
        let of = |r: i64| AGGREGATION_HASH_SEED.hash_one(r) as i64;
        for (second, most) in [(DataType::Int32, 128), (DataType::Int64, 0)] {
            let fields = [("a", DataType::Int64), ("b", second.clone())];
            let field = |(name, t)| Field::new(name, t, true);
            let schema = Arc::new(Schema::new(fields.map(field).to_vec()));
            let mut packed = GroupValuesPacked::new(schema.clone());
            let mut plain = GroupValuesColumn::<false>::try_new(schema)?;
            let (mut got, mut want) = (vec![], vec![]);
            for at in (0..40_000).step_by(4_000) {
                let rows = (at..at + 4_000).map(|r| r % 13_000);
                let user = |r: i64| (r % 97 > 0).then(|| of(r));
                let users = Int64Array::from_iter(rows.clone().map(user));
                let beside: ArrayRef = match second {
                    DataType::Int32 => Arc::new(Int32Array::from_iter_values(
                        rows.map(|r| of(r * r) as i32),
                    )),
                    _ => Arc::new(Int64Array::from_iter_values(rows.map(|r| of(r * r)))),
                };
                let columns: [ArrayRef; 2] = [Arc::new(users), beside];
                packed.intern(&columns, &mut got)?;
                plain.intern(&columns, &mut want)?;
                assert_eq!(got, want, "row {at}");
                assert!(packed.widened <= 2, "{}", packed.widened);
                if at == 20_000 {
                    let first = EmitTo::First(7_000);
                    assert_eq!(packed.emit(first)?, plain.emit(first)?);
                }
            }
            assert_eq!(bits(&packed), most);
            assert_eq!(packed.emit(EmitTo::All)?, plain.emit(EmitTo::All)?);
        }
        Ok(())
    }

    /// A DECIMAL that is more than its digits hold is itself, not its last 64 bits.
    #[test]
    fn a_number_of_more_bits_is_not_cut() -> Result<()> {
        let price = DataType::Decimal128(18, 2);
        let fields = ["a", "b"].map(|name| Field::new(name, price.clone(), true));
        let schema = Arc::new(Schema::new(fields.to_vec()));
        let values = Decimal128Array::from(vec![5, (1 << 64) + 5, -5, 5])
            .with_precision_and_scale(18, 2)?;
        let column: ArrayRef = Arc::new(values);
        let columns = vec![column.clone(), column.clone()];
        let (mut packed, mut groups) = (GroupValuesPacked::new(schema), vec![]);
        for _ in 0..2 {
            packed.intern(&columns, &mut groups)?;
            assert_eq!(groups, [0, 1, 2, 0]);
        }
        let shown = packed.emit(EmitTo::All)?;
        assert_eq!(&shown[0], &column.slice(0, 3));
        Ok(())
    }

    /// A column that grows, beside one that leaves it little room: its groups are not written
    /// again at every other batch.
    #[test]
    fn a_column_that_grows_soon_has_wide_numbers() -> Result<()> {
        for (far, most) in [(1 << 30, 64), (1 << 48, 128)] {
            let field = |name| Field::new(name, DataType::Int64, true);
            let schema = Arc::new(Schema::new(["a", "b"].map(field).to_vec()));
            let (mut packed, mut groups) = (GroupValuesPacked::new(schema), vec![]);
            for batch in 0..64_i64 {
                let rows = batch * 1_000..(batch + 1) * 1_000;
                let ends = rows.clone().map(|r| r % 2 * far);
                let columns: [ArrayRef; 2] = [
                    Arc::new(Int64Array::from_iter_values(rows)),
                    Arc::new(Int64Array::from_iter_values(ends)),
                ];
                packed.intern(&columns, &mut groups)?;
                assert_eq!(groups[999], packed.len() - 1);
            }
            assert_eq!(bits(&packed), most);
            assert!(packed.rewritten <= 3 * 64_000, "{}", packed.rewritten);
        }
        Ok(())
    }

    #[test]
    fn the_texts_of_no_group_are_given_back() -> Result<()> {
        let kinds = [DataType::Int64, DataType::Utf8View];
        let field = |t: &DataType| Field::new(t.to_string(), t.clone(), true);
        let schema = Arc::new(Schema::new(kinds.iter().map(field).collect::<Vec<_>>()));
        let (mut packed, mut groups) = (GroupValuesPacked::new(schema), vec![]);
        for rows in [0..1_000_i64, 1_000..2_000] {
            let names = rows.clone().map(|r| name(r % 300));
            let columns: [ArrayRef; 2] = [
                Arc::new(Int64Array::from_iter_values(rows)),
                Arc::new(StringViewArray::from_iter_values(names)),
            ];
            packed.intern(&columns, &mut groups)?;
            assert_eq!(groups, (0..1_000).collect::<Vec<_>>());
            assert_eq!(packed.emit(EmitTo::First(1_000))?, columns);
            assert!(packed.is_empty() && !packed.apart());
            assert!(packed.words.iter().flatten().all(|w| w.size() == 0));
        }
        Ok(())
    }

    /// Texts that each row has its own of, and more than a column's words may be, short and
    /// long, are grouped apart, and those before them keep their groups.
    #[test]
    fn many_texts_are_grouped_apart() -> Result<()> {
        let fields = ["a", "b"].map(|name| Field::new(name, DataType::Utf8View, true));
        let schema = Arc::new(Schema::new(fields.to_vec()));
        let few_first: fn(i64) -> i64 = |r| if r < 40_000 { r * 31 % 500 } else { r };
        let named: [(fn(i64) -> i64, i64); 2] = [(|r| r, 1 << 13), (few_first, 200_000)];
        for (of, rows) in named {
            let mut packed = GroupValuesPacked::new(schema.clone());
            let mut plain = GroupValuesColumn::<false>::try_new(schema.clone())?;
            let (mut got, mut want) = (vec![], vec![]);
            for at in (0..rows).step_by(4_096) {
                let batch = at..at + 4_096;
                let some = |r| (r % 11 > 0 || rows == 1 << 13).then(|| name(of(r)));
                let few = batch.clone().map(|r| some(r % 9));
                let columns: Vec<ArrayRef> = vec![
                    Arc::new(StringViewArray::from_iter(batch.map(some))),
                    Arc::new(StringViewArray::from_iter(few)),
                ];
                packed.intern(&columns, &mut got)?;
                plain.intern(&columns, &mut want)?;
                assert_eq!(got, want, "row {at} of {rows}");
            }
            assert!(packed.apart());
            assert_eq!(packed.widened > 1, rows > 1 << 13);
            assert_eq!(packed.emit(EmitTo::All)?, plain.emit(EmitTo::All)?);
        }
        Ok(())
    }

    /// 100,000 texts beside a number stay numbered where seven rows in eight have none, and go
    /// apart where each row has one.
    #[test]
    fn many_texts_stay_numbered_where_few_rows_look_one_up() -> Result<()> {
        let fields = [("a", DataType::Utf8View), ("b", DataType::Int64)];
        let field = |(name, t)| Field::new(name, t, true);
        let schema = Arc::new(Schema::new(fields.map(field).to_vec()));
        for (one_in, rows) in [(8, 1 << 20), (1, 1 << 17)] {
            let mut packed = GroupValuesPacked::new(schema.clone());
            let mut plain = GroupValuesColumn::<false>::try_new(schema.clone())?;
            let (mut got, mut want) = (vec![], vec![]);
            for at in (0..rows).step_by(8_192) {
                let batch = at..at + 8_192;
                let of = |r: i64| {
                    if r % one_in > 0 {
                        String::new()
                    } else {
                        name(r)
                    }
                };
                let columns: Vec<ArrayRef> = vec![
                    Arc::new(StringViewArray::from_iter_values(batch.clone().map(of))),
                    Arc::new(Int64Array::from_iter_values(batch.map(|r| r % 2 << 62))),
                ];
                packed.intern(&columns, &mut got)?;
                plain.intern(&columns, &mut want)?;
                assert_eq!(got, want, "row {at} of {rows}");
            }
            assert_eq!(packed.apart(), one_in == 1);
            assert_eq!(packed.emit(EmitTo::All)?, plain.emit(EmitTo::All)?);
        }
        Ok(())
    }

    /// 70,000 texts are numbered where another column of texts is beside them, which the
    /// columns' own table would compare too, and not beside a number.
    #[test]
    fn texts_beside_texts_may_be_twice_as_many() -> Result<()> {
        let of = |r: i64| if r < 140_000 { r % 500 } else { r % 70_000 };
        for texts in [true, false] {
            let beside = [DataType::Int64, DataType::Utf8View][texts as usize].clone();
            let fields = [("a", DataType::Utf8View), ("b", beside)];
            let field = |(name, t)| Field::new(name, t, true);
            let schema = Arc::new(Schema::new(fields.map(field).to_vec()));
            let mut packed = GroupValuesPacked::new(schema.clone());
            let mut plain = GroupValuesColumn::<false>::try_new(schema)?;
            let (mut got, mut want) = (vec![], vec![]);
            for at in (0..220_000).step_by(8_192) {
                let rows = at..at + 8_192;
                let few = rows.clone().map(|r| r % 3);
                let few: ArrayRef = match texts {
                    true => Arc::new(StringViewArray::from_iter_values(few.map(name))),
                    false => Arc::new(Int64Array::from_iter_values(few)),
                };
                let names = StringViewArray::from_iter_values(rows.map(|r| name(of(r))));
                let columns: [ArrayRef; 2] = [Arc::new(names), few];
                packed.intern(&columns, &mut got)?;
                plain.intern(&columns, &mut want)?;
                assert_eq!(got, want, "row {at}");
            }
            assert_eq!(!packed.apart(), texts);
            assert_eq!(packed.emit(EmitTo::All)?, plain.emit(EmitTo::All)?);
        }
        Ok(())
    }

    /// The first rows of 50,000 texts tell that they aren't too many, and those of 200,000
    /// that they are.
    #[test]
    fn first_rows_tell_how_many_texts() -> Result<()> {
        let fields = [("a", DataType::Utf8View), ("b", DataType::Utf8View)];
        let field = |(name, t)| Field::new(name, t, true);
        let schema = Arc::new(Schema::new(fields.map(field).to_vec()));
        for (texts, many) in [(50_000, false), (200_000, true)] {
            let mut packed = GroupValuesPacked::new(schema.clone());
            let mut groups = vec![];
            for at in (0..25).map(|n| n * 8_192_i64) {
                let of = |r| AGGREGATION_HASH_SEED.hash_one(r) >> 1;
                let rows = at..at + 8_192;
                let names = rows.clone().map(|r| name(of(r) as i64 % texts));
                let names = StringViewArray::from_iter_values(names);
                let few = StringViewArray::from_iter_values(rows.map(|r| name(r % 3)));
                packed.intern(&[Arc::new(names), Arc::new(few)], &mut groups)?;
                assert!(many || !packed.apart(), "row {at} of {texts} texts");
            }
            assert_eq!(packed.apart(), many);
        }
        Ok(())
    }
}
