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

use crate::aggregates::group_values::GroupValues;
use arrow::array::types::{IntervalDayTime, IntervalMonthDayNano};
use arrow::array::{
    ArrayRef, ArrowNativeTypeOp, ArrowPrimitiveType, NullBufferBuilder, PrimitiveArray,
    cast::AsArray,
};
use arrow::datatypes::{DataType, i256};
use datafusion_common::hash_utils::RandomState;
use datafusion_common::utils::split_vec_min_alloc;
use datafusion_common::{Result, resources_datafusion_err};
use datafusion_execution::memory_pool::proxy::VecAllocExt;
use datafusion_expr::EmitTo;
use half::f16;
use hashbrown::hash_table::HashTable;
#[cfg(not(feature = "force_hash_collisions"))]
use std::hash::BuildHasher;
use std::mem::size_of;
use std::sync::Arc;

/// A trait to allow hashing of floating point numbers
pub trait HashValue {
    fn hash(&self, state: &RandomState) -> u64;

    /// Return a canonical representative whose bit pattern is identical for
    /// all values that should be grouped together. Default is the identity;
    /// floats override this to fold `-0.0` into `+0.0` so the bit-equal
    /// `is_eq` check used during insertion treats them as the same group.
    /// NaN payload bits are preserved.
    #[inline]
    fn canonicalize(self) -> Self
    where
        Self: Sized,
    {
        self
    }
}

macro_rules! hash_integer {
    ($($t:ty),+) => {
        $(impl HashValue for $t {
            #[cfg(not(feature = "force_hash_collisions"))]
            fn hash(&self, state: &RandomState) -> u64 {
                state.hash_one(self)
            }

            #[cfg(feature = "force_hash_collisions")]
            fn hash(&self, _state: &RandomState) -> u64 {
                0
            }
        })+
    };
}
hash_integer!(i8, i16, i32, i64, i128, i256);
hash_integer!(u8, u16, u32, u64);
hash_integer!(IntervalDayTime, IntervalMonthDayNano);

macro_rules! hash_float {
    ($($t:ty),+) => {
        $(impl HashValue for $t {
            #[cfg(not(feature = "force_hash_collisions"))]
            fn hash(&self, state: &RandomState) -> u64 {
                state.hash_one(self.canonicalize().to_bits())
            }

            #[cfg(feature = "force_hash_collisions")]
            fn hash(&self, _state: &RandomState) -> u64 {
                0
            }

            #[inline]
            fn canonicalize(self) -> Self {
                let bits = self.to_bits();
                let bits = if bits << 1 == 0 { 0 } else { bits };
                Self::from_bits(bits)
            }
        })+
    };
}

hash_float!(f16, f32, f64);

/// The half of a hash that an entry holds.
#[inline]
pub(crate) fn hash_half(hash: u64) -> u32 {
    hash as u32
}

/// The hash an entry goes into the table by, from the half alone: its place is the low bits, its tag the highest.
#[inline]
pub(crate) fn spread(half: u32) -> u64 {
    (half as u64) << 32 | half as u64
}

/// A value in two parts, so that a table can keep a small one, and leave the other out while it is the same for every value.
pub trait Halves: Copy {
    /// Four of the value's bytes, those that differ the most between the values of a column.
    fn half(self) -> u32;

    /// The value whose half is `half` and whose other bytes are this one's.
    fn with_half(self, half: u32) -> Self;
}

macro_rules! halves {
    ($($t:ty),+: $half:expr, $with_half:expr) => {
        $(impl Halves for $t {
            #[inline(always)]
            fn half(self) -> u32 {
                let half: fn(Self) -> u32 = $half;
                half(self)
            }

            #[inline(always)]
            fn with_half(self, half: u32) -> Self {
                let with_half: fn(Self, u32) -> Self = $with_half;
                with_half(self, half)
            }
        })+
    };
}

halves!(i8, i16, i32, u8, u16, u32: |v| v as u32, |_, half| half as Self);
halves!(i64, u64, i128: |v| v as u32, |v, half| v >> 32 << 32 | half as Self);
halves!(i256: |v| v.to_parts().0 as u32, |v, half| {
    let (low, high) = v.to_parts();
    i256::from_parts(low >> 32 << 32 | half as u128, high)
});
halves!(IntervalDayTime: |v| v.milliseconds as u32, |v, half| Self::new(v.days, half as i32));
halves!(IntervalMonthDayNano: |v| v.nanoseconds as u32, |v, half| {
    Self::new(v.months, v.days, v.nanoseconds >> 32 << 32 | half as i64)
});
halves!(f16: |v| v.to_bits() as u32, |_, half| Self::from_bits(half as u16));
halves!(f32: |v| v.to_bits(), |_, half| Self::from_bits(half));
// (the last four bytes of a double are zero in a whole number)
halves!(f64: |v| (v.to_bits() >> 32) as u32, |v, half| {
    Self::from_bits((half as u64) << 32 | v.to_bits() as u32 as u64)
});

/// The groups from which on wide values are looked up in two steps: fewer are in a core's cache.
const APART: usize = 1 << 15;
/// How many rows take each of those steps at once
const AT_ONCE: usize = 64;

/// A [`GroupValues`] storing a single column of primitive values
///
/// This specialization is significantly faster than using the more general
/// purpose `Row`s format
pub struct GroupValuesPrimitive<T: ArrowPrimitiveType> {
    /// The data type of the output array
    data_type: DataType,
    /// Each value's group, by its hash's half: an entry is half of the value while `rest` tells the other, else the half of
    /// its hash, then the group's index.
    map: HashTable<(u32, u32)>,
    /// A value whose other bytes than its [`Halves::half`] are those of every value in `map`, while they are all the same.
    /// An equal half is then an equal value, and `values`, which a look reads at a place far from its last one's, stays
    /// unread.
    rest: Option<T::Native>,
    /// The group index of the null value if any
    null_group: Option<usize>,
    /// The values for each group index
    values: Vec<T::Native>,
    /// The random state used to generate hashes
    random_state: RandomState,
}

impl<T: ArrowPrimitiveType> GroupValuesPrimitive<T> {
    pub fn new(data_type: DataType) -> Self {
        assert!(PrimitiveArray::<T>::is_compatible(&data_type));
        Self {
            data_type,
            map: HashTable::with_capacity(128),
            rest: None,
            values: Vec::with_capacity(128),
            null_group: None,
            random_state: crate::aggregates::AGGREGATION_HASH_SEED,
        }
    }
}

impl<T: ArrowPrimitiveType> GroupValuesPrimitive<T>
where
    T::Native: HashValue + Halves,
{
    /// The group of a value, a new one where no value before was the same.
    #[inline(always)]
    fn group(&mut self, key: T::Native) -> Result<usize> {
        // Fold equivalence-class duplicates (e.g. `-0.0` → `+0.0`)
        // so the bit-equal `is_eq` matches and the stored value is
        // the canonical representative.
        let key = key.canonicalize();
        let hash = hash_half(key.hash(&self.random_state));
        if self.map.is_empty() {
            self.rest = Some(key);
        } else if self
            .rest
            .is_some_and(|rest| !rest.with_half(key.half()).is_eq(key))
        {
            self.hold_hashes();
        }
        let (rest, values, state) = (self.rest, &self.values, &self.random_state);
        let told = if rest.is_some() { key.half() } else { hash };
        let entry =
            self.map.entry(
                spread(hash),
                |&(other, group)| {
                    // SAFETY: a group in the map has its value in `values`
                    told == other
                        && (rest.is_some()
                            || unsafe { values.get_unchecked(group as usize) }.is_eq(key))
                },
                |&(other, _)| {
                    spread(rest.map_or(other, |rest| {
                        hash_half(rest.with_half(other).hash(state))
                    }))
                },
            );
        match entry {
            hashbrown::hash_table::Entry::Occupied(entry) => Ok(entry.get().1 as usize),
            hashbrown::hash_table::Entry::Vacant(entry) => {
                let group = self.values.len();
                let index = u32::try_from(group).map_err(|_| {
                    resources_datafusion_err!(
                        "a GROUP BY of over {} groups in one part",
                        u32::MAX
                    )
                })?;
                entry.insert((told, index));
                self.values.push(key);
                Ok(group)
            }
        }
    }

    /// The groups of values none of which is null.
    pub(crate) fn intern_values(
        &mut self,
        values: &[T::Native],
        groups: &mut Vec<usize>,
    ) -> Result<()> {
        groups.clear();
        groups.reserve(values.len());
        let wide = size_of::<T::Native>() > size_of::<u64>();
        if wide && self.rest.is_none() && self.values.len() > APART {
            return self.intern_apart(values, groups);
        }
        for value in values {
            groups.push(self.group(*value)?);
        }
        Ok(())
    }

    /// `intern_values` of wide values among many groups, whose entries and values no core's
    /// cache holds: a step for the entries of [`AT_ONCE`] rows and one for their groups'
    /// values, so that a row's wait for memory is every row's, and not one after another's.
    fn intern_apart(
        &mut self,
        values: &[T::Native],
        groups: &mut Vec<usize>,
    ) -> Result<()> {
        let mut at = [None; AT_ONCE];
        for values in values.chunks(AT_ONCE) {
            for (at, value) in at.iter_mut().zip(values) {
                let hash = hash_half(value.canonicalize().hash(&self.random_state));
                let entry = self.map.find(spread(hash), |(other, _)| hash == *other);
                *at = entry.map(|(_, group)| *group as usize);
            }
            for (at, value) in at.iter().zip(values) {
                let known = at.filter(|at| self.values[*at].is_eq(value.canonicalize()));
                groups.push(match known {
                    Some(group) => group,
                    None => self.group(*value)?,
                });
            }
        }
        Ok(())
    }

    /// The first value whose other bytes differ: the entries hold the halves of their hashes from here on.
    #[cold]
    fn hold_hashes(&mut self) {
        if let Some(rest) = self.rest.take() {
            for (told, _) in self.map.iter_mut() {
                *told = hash_half(rest.with_half(*told).hash(&self.random_state));
            }
        }
    }
}

impl<T: ArrowPrimitiveType> GroupValues for GroupValuesPrimitive<T>
where
    T::Native: HashValue + Halves,
{
    fn intern(&mut self, cols: &[ArrayRef], groups: &mut Vec<usize>) -> Result<()> {
        assert_eq!(cols.len(), 1);
        groups.clear();
        groups.reserve(cols[0].len());

        for v in cols[0].as_primitive::<T>() {
            let group_id = match v {
                None => *self.null_group.get_or_insert_with(|| {
                    let group_id = self.values.len();
                    self.values.push(Default::default());
                    group_id
                }),
                Some(key) => self.group(key)?,
            };
            groups.push(group_id)
        }
        Ok(())
    }

    fn size(&self) -> usize {
        self.map.capacity() * size_of::<(u32, u32)>() + self.values.allocated_size()
    }

    fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    fn len(&self) -> usize {
        self.values.len()
    }

    fn emit(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        fn build_primitive<T: ArrowPrimitiveType>(
            values: Vec<T::Native>,
            null_idx: Option<usize>,
        ) -> PrimitiveArray<T> {
            let nulls = null_idx.map(|null_idx| {
                let mut buffer = NullBufferBuilder::new(values.len());
                buffer.append_n_non_nulls(null_idx);
                buffer.append_null();
                buffer.append_n_non_nulls(values.len() - null_idx - 1);
                // NOTE: The inner builder must be constructed as there is at least one null
                buffer.finish().unwrap()
            });
            PrimitiveArray::<T>::new(values.into(), nulls)
        }

        let array: PrimitiveArray<T> = match emit_to {
            EmitTo::All => {
                self.map.clear();
                build_primitive(std::mem::take(&mut self.values), self.null_group.take())
            }
            EmitTo::First(n) => {
                self.map.retain(|entry| {
                    // Decrement group index by n
                    let group_idx = entry.1 as usize;
                    match group_idx.checked_sub(n) {
                        // Group index was >= n, shift value down
                        Some(sub) => {
                            entry.1 = sub as u32;
                            true
                        }
                        // Group index was < n, so remove from table
                        None => false,
                    }
                });
                let null_group = match &mut self.null_group {
                    Some(v) if *v >= n => {
                        *v -= n;
                        None
                    }
                    Some(_) => self.null_group.take(),
                    None => None,
                };
                build_primitive(split_vec_min_alloc(&mut self.values, n), null_group)
            }
        };

        Ok(vec![Arc::new(array.with_data_type(self.data_type.clone()))])
    }

    fn clear_shrink(&mut self, num_rows: usize) {
        self.values.clear();
        self.values.shrink_to(num_rows);
        self.map.clear();
        self.map.shrink_to(num_rows, |_| 0); // hasher does not matter since the map is cleared
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::types::Int32Type;
    use arrow::array::{ArrayRef, Int32Array};
    use arrow::datatypes::DataType;
    use datafusion_expr::EmitTo;
    use std::sync::Arc;

    /// Mirror of the `EmitTo::take_needed` regression test, applied to the
    /// concrete `GroupValuesPrimitive` accumulator.
    ///
    /// When `n` is small, the old `split_off(n) + swap` pattern used inside
    /// `emit(EmitTo::First(n))` left `self.values` with a small fresh allocation
    /// and returned the emitted prefix carrying the original large backing.
    ///
    /// With `split_vec_min_alloc` and `n * 2 <= len`, the drain branch is taken:
    /// the emitted prefix gets a compact allocation and `self.values` retains the
    /// original large one.
    #[test]
    fn emit_first_small_n_allocates_minimally() -> Result<()> {
        let mut gv = GroupValuesPrimitive::<Int32Type>::new(DataType::Int32);

        // Intern 20 distinct values; `new()` pre-allocates capacity 128 for `values`.
        let arr: ArrayRef = Arc::new(Int32Array::from_iter_values(0..20i32));
        let mut groups = vec![];
        gv.intern(&[arr], &mut groups)?;
        let capacity_before = gv.values.capacity(); // 128

        // n=4, n*2=8 <= len=20 -> drain branch
        let emitted = gv.emit(EmitTo::First(4))?;

        assert_eq!(emitted[0].len(), 4);

        // `self.values` must retain its original large allocation.
        // Old split_off+swap left it with a fresh small allocation (~16).
        assert_eq!(
            gv.values.capacity(),
            capacity_before,
            "self.values capacity {} should equal original {} after small First(n) emit",
            gv.values.capacity(),
            capacity_before,
        );

        Ok(())
    }

    /// Wide values of more groups than a core's cache holds find their groups again, those met
    /// twice in one step's rows too.
    #[test]
    fn wide_values_of_many_groups_find_their_groups_in_steps() -> Result<()> {
        use arrow::array::types::Decimal128Type;
        let mut groups =
            GroupValuesPrimitive::<Decimal128Type>::new(DataType::Decimal128(38, 0));
        let of = |r: i64| (r as i128) << 64 | (r % 7) as i128;
        let (rows, many) = (4 * APART as i64, 2 * APART as i64);
        let mut got = vec![];
        for at in (0..rows).step_by(1_000) {
            let values = (at..at + 1_000).flat_map(|r| [of(r % many), of(r / 2 % many)]);
            groups.intern_values(&values.collect::<Vec<_>>(), &mut got)?;
            for (i, group) in got.iter().enumerate() {
                let r = at + i as i64 / 2;
                let value = if i % 2 == 0 { r % many } else { r / 2 % many };
                assert_eq!(groups.values[*group], of(value), "row {r}");
            }
        }
        assert_eq!(groups.len(), many as usize);
        Ok(())
    }

    /// Values that differ in one half, in the other, or in both, NULL among them, past several times the map's first room,
    /// each find their group again; and what is left after a part is emitted too.
    #[test]
    fn a_value_finds_its_group_whichever_bytes_tell_it_apart() -> Result<()> {
        use arrow::array::types::{Float64Type, Int64Type};
        fn check<T: ArrowPrimitiveType>(values: &[Option<T::Native>]) -> Result<()>
        where
            T::Native: HashValue + Halves,
        {
            let array: ArrayRef =
                Arc::new(PrimitiveArray::<T>::from_iter(values.iter().copied()));
            let mut gv = GroupValuesPrimitive::<T>::new(T::DATA_TYPE);
            let (mut first, mut again) = (vec![], vec![]);
            gv.intern(&[Arc::clone(&array)], &mut first)?;
            assert_eq!(first, (0..values.len()).collect::<Vec<_>>());
            gv.intern(&[Arc::clone(&array)], &mut again)?;
            assert_eq!(first, again);
            let gone = values.len() / 3;
            assert_eq!(
                gv.emit(EmitTo::First(gone))?[0].as_ref(),
                &array.slice(0, gone)
            );
            gv.intern(&[array.slice(gone, values.len() - gone)], &mut again)?;
            assert_eq!(again, (0..values.len() - gone).collect::<Vec<_>>());
            gv.intern(&[array.slice(0, gone)], &mut again)?;
            assert_eq!(
                again,
                (values.len() - gone..values.len()).collect::<Vec<_>>()
            );
            Ok(())
        }
        for nulls_at in [0, 700, usize::MAX] {
            let ints = |of: fn(i64) -> i64| -> Vec<Option<i64>> {
                (0..5000)
                    .map(|i| (i as usize != nulls_at).then(|| of(i)))
                    .collect()
            };
            check::<Int64Type>(&ints(|i| i))?;
            check::<Int64Type>(&ints(|i| i << 32))?;
            check::<Int64Type>(&ints(|i| (i % 7) << 32 | (i / 7)))?;
            check::<Int64Type>(&ints(|i| if i < 3000 { i } else { -i }))?;
            let of = |i: i64| (i as usize != nulls_at).then_some(i as f64 / 3.0);
            check::<Float64Type>(&(0..5000).map(of).collect::<Vec<_>>())?;
            let of = |i: i64| (i as usize != nulls_at).then_some(i as i32 - 2500);
            check::<Int32Type>(&(0..5000).map(of).collect::<Vec<_>>())?;
        }
        Ok(())
    }

    #[test]
    fn a_value_is_its_half_and_the_other_bytes() {
        fn check<T: Halves + ArrowNativeTypeOp>(value: T, other: T) {
            assert!(!value.is_eq(other), "{value:?}");
            assert!(value.with_half(value.half()).is_eq(value), "{value:?}");
            // Its half in a value that differs there alone makes it again
            let same_rest = value.with_half(other.half());
            assert!(same_rest.with_half(value.half()).is_eq(value), "{value:?}");
            assert_eq!(same_rest.half(), other.half(), "{value:?}");
        }
        check(-3i8, 5);
        check(-300i16, 5);
        check(-70_000i32, 5);
        check(200u8, 5);
        check(60_000u16, 5);
        check(u32::MAX, 5);
        check(i64::MIN + 77, -1);
        check(u64::MAX - 77, 1 << 40);
        check(-(1i128 << 90) - 77, 5);
        check(i256::from_parts(u128::MAX - 77, -9), i256::from_i128(5));
        check(IntervalDayTime::new(-4, -77), IntervalDayTime::new(9, 5));
        check(
            IntervalMonthDayNano::new(-4, 8, i64::MIN + 77),
            IntervalMonthDayNano::new(1, 2, 5),
        );
        check(f16::from_f32(-1.5), f16::from_f32(3.25));
        check(-1.7f32, 3.25);
        check(-1.7f64, 1e300);
    }
}
