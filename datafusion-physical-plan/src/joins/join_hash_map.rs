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

//! This file contains the implementation of the `JoinHashMap` struct, which
//! is used to store the mapping between hash values based on the build side
//! ["on" values] to a list of indices with this key's value.

use std::fmt::{self, Debug};
use std::ops::Sub;

use arrow::array::BooleanArray;
use arrow::buffer::{BooleanBuffer, NullBuffer};
use arrow::datatypes::ArrowNativeType;
use hashbrown::HashTable;
use hashbrown::hash_table::Entry::{Occupied, Vacant};

/// Maps a `u64` hash value based on the build side ["on" values] to a list of indices with this key's value.
///
/// By allocating a `HashMap` with capacity for *at least* the number of rows for entries at the build side,
/// we make sure that we don't have to re-hash the hashmap, which needs access to the key (the hash in this case) value.
///
/// E.g. 1 -> [3, 6, 8] indicates that the column values map to rows 3, 6 and 8 for hash value 1
/// As the key is a hash value, we need to check possible hash collisions in the probe stage
/// During this stage it might be the case that a row is contained the same hashmap value,
/// but the values don't match. Those are checked in the `equal_rows_arr` method.
///
/// The indices (values) are stored in a separate chained list stored as `Vec<u32>` or `Vec<u64>`.
///
/// The first value (+1) is stored in the hashmap, whereas the next value is stored in array at the position value.
///
/// The chain can be followed until the value "0" has been reached, meaning the end of the list.
/// Also see chapter 5.3 of [Balancing vectorized query execution with bandwidth-optimized storage](https://dare.uva.nl/search?identifier=5ccbb60a-38b8-4eeb-858a-e7735dd37487)
///
/// # Example
///
/// ``` text
/// See the example below:
///
/// Insert (10,1)            <-- insert hash value 10 with row index 1
/// map:
/// ----------
/// | 10 | 2 |
/// ----------
/// next:
/// ---------------------
/// | 0 | 0 | 0 | 0 | 0 |
/// ---------------------
/// Insert (20,2)
/// map:
/// ----------
/// | 10 | 2 |
/// | 20 | 3 |
/// ----------
/// next:
/// ---------------------
/// | 0 | 0 | 0 | 0 | 0 |
/// ---------------------
/// Insert (10,3)           <-- collision! row index 3 has a hash value of 10 as well
/// map:
/// ----------
/// | 10 | 4 |
/// | 20 | 3 |
/// ----------
/// next:
/// ---------------------
/// | 0 | 0 | 0 | 2 | 0 |  <--- hash value 10 maps to 4,2 (which means indices values 3,1)
/// ---------------------
/// Insert (10,4)          <-- another collision! row index 4 ALSO has a hash value of 10
/// map:
/// ---------
/// | 10 | 5 |
/// | 20 | 3 |
/// ---------
/// next:
/// ---------------------
/// | 0 | 0 | 0 | 2 | 4 | <--- hash value 10 maps to 5,4,2 (which means indices values 4,3,1)
/// ---------------------
/// ```
///
/// Here we have an option between creating a `JoinHashMapType` using `u32` or `u64` indices
/// based on how many rows were being used for indices.
///
/// At runtime we choose between using `JoinHashMapU32` and `JoinHashMapU64` which oth implement
/// `JoinHashMapType`.
///
/// ## Note on use of this trait as a public API
/// This is currently a public trait but is mainly intended for internal use within DataFusion.
/// For example, we may compare references to `JoinHashMapType` implementations by pointer equality
/// rather than deep equality of contents, as deep equality would be expensive and in our usage
/// patterns it is impossible for two different hash maps to have identical contents in a practical sense.
pub trait JoinHashMapType: Send + Sync {
    fn extend_zero(&mut self, len: usize);

    fn update_from_iter<'a>(
        &mut self,
        iter: Box<dyn Iterator<Item = (usize, &'a u64)> + Send + 'a>,
        deleted_offset: usize,
    );

    /// Adds a batch's rows, whose first is the map's row `offset`, from the last to the first, so that a key's rows are
    /// met in their order. A row that `valid_keys` marks NULL is left out.
    fn update_from_last(
        &mut self,
        hash_values: &[u64],
        valid_keys: Option<&NullBuffer>,
        offset: usize,
    ) {
        let rows = hash_values.iter().enumerate().rev();
        let rows =
            rows.filter(|(i, _)| valid_keys.is_none_or(|valid| valid.is_valid(*i)));
        self.update_from_iter(Box::new(rows.map(|(i, hash)| (i + offset, hash))), 0);
    }

    fn get_matched_indices<'a>(
        &self,
        iter: Box<dyn Iterator<Item = (usize, &'a u64)> + 'a>,
        deleted_offset: Option<usize>,
    ) -> (Vec<u32>, Vec<u64>);

    /// Probe rows marked NULL in `valid_keys` are skipped without a lookup:
    /// their key contains a NULL, which cannot match any build row under
    /// `NullEquality::NullEqualsNothing`. Pass `None` when every probe key is
    /// matchable.
    fn get_matched_indices_with_limit_offset(
        &self,
        hash_values: &[u64],
        valid_keys: Option<&NullBuffer>,
        limit: usize,
        offset: MapOffset,
        input_indices: &mut Vec<u32>,
        match_indices: &mut Vec<u64>,
    ) -> Option<MapOffset>;

    /// Returns a BooleanArray indicating which of the provided hashes exist in the map.
    fn contain_hashes(&self, hash_values: &[u64]) -> BooleanArray;

    /// Returns `true` if the join hash map contains no entries.
    fn is_empty(&self) -> bool;

    /// Returns the number of entries in the join hash map.
    fn len(&self) -> usize;
}

/// A table of the hashes of a join's keys: for each, the newest row that has it, counted from 1.
pub trait NewestRows<T>: Send + Sync {
    /// Makes `row` the newest of the rows with `hash`, and says which was before it.
    fn put(&mut self, hash: u64, row: T) -> Option<T>;
    /// The newest row with `hash`.
    fn newest(&self, hash: u64) -> Option<T>;
    /// How many hashes it holds.
    fn hashes(&self) -> usize;
}

/// An entry is the hash and the row.
impl<T: Copy + Send + Sync> NewestRows<T> for HashTable<(u64, T)> {
    #[inline(always)]
    fn put(&mut self, hash: u64, row: T) -> Option<T> {
        match self.entry(hash, |&(other, _)| hash == other, |&(other, _)| other) {
            Occupied(mut entry) => Some(std::mem::replace(&mut entry.get_mut().1, row)),
            Vacant(entry) => {
                entry.insert((hash, row));
                None
            }
        }
    }
    #[inline(always)]
    fn newest(&self, hash: u64) -> Option<T> {
        self.find(hash, |&(other, _)| hash == other)
            .map(|&(_, row)| row)
    }
    fn hashes(&self) -> usize {
        self.len()
    }
}

/// An entry is one number, half as large: the row in as many low bits as the rows need, and as many of the hash's low bits
/// as fit above it.
///
/// Two hashes that look the same here are one for the whole table, so their rows share a chain, as those of two keys with one
/// hash do, and the comparison of the keys tells them apart. That needs an entry to keep every bit of the hash that says where
/// the table starts to look for it, its lowest ones: were one of them left out, the entry met first would depend on which
/// others are there, and a row put in one chain could be looked for in another. [`PackedRows::MOST`] rows leave 33 bits of the
/// hash, and their table starts at one of 2^32 places. (The table compares the hash's seven highest bits itself.)
pub struct PackedRows {
    entries: HashTable<u64>,
    row_bits: u32,
}

impl PackedRows {
    /// The most rows there is room for.
    pub const MOST: usize = i32::MAX as usize;

    fn with_capacity(rows: usize) -> Self {
        assert!(rows <= Self::MOST, "{rows} rows need whole hashes");
        Self {
            entries: HashTable::with_capacity(rows),
            row_bits: usize::BITS - rows.leading_zeros(),
        }
    }
}

impl NewestRows<u32> for PackedRows {
    #[inline(always)]
    fn put(&mut self, hash: u64, row: u32) -> Option<u32> {
        let (row_bits, kept) = (self.row_bits, hash << self.row_bits);
        let grown = |_: &u64| unreachable!("there is room for every row from the start");
        match self
            .entries
            .entry(hash, |&entry| (entry ^ kept) >> row_bits == 0, grown)
        {
            Occupied(mut entry) => {
                let before = std::mem::replace(entry.get_mut(), kept | u64::from(row));
                Some((before ^ kept) as u32)
            }
            Vacant(entry) => {
                entry.insert(kept | u64::from(row));
                None
            }
        }
    }
    #[inline(always)]
    fn newest(&self, hash: u64) -> Option<u32> {
        let kept = hash << self.row_bits;
        self.entries
            .find(hash, |&entry| (entry ^ kept) >> self.row_bits == 0)
            .map(|&entry| (entry ^ kept) as u32)
    }
    fn hashes(&self) -> usize {
        self.entries.len()
    }
}

/// The map of a hash join's build side, made with room for each of its rows.
pub struct JoinHashMap<M, T> {
    // Stores hash value to last row index
    map: M,
    // Stores indices in chained list data structure: empty until a second row has a key's hash
    next: Vec<T>,
    // The rows there is room for
    rows: usize,
}

/// [`JoinHashMap`] of up to [`PackedRows::MOST`] rows
pub type JoinHashMapU32 = JoinHashMap<PackedRows, u32>;
/// [`JoinHashMap`] of more rows
pub type JoinHashMapU64 = JoinHashMap<HashTable<(u64, u64)>, u64>;

impl JoinHashMapU32 {
    pub fn with_capacity(rows: usize) -> Self {
        Self {
            map: PackedRows::with_capacity(rows),
            next: vec![],
            rows,
        }
    }
}

impl JoinHashMapU64 {
    #[cfg(test)]
    pub(crate) fn new(map: HashTable<(u64, u64)>, next: Vec<u64>) -> Self {
        let rows = next.len();
        Self { map, next, rows }
    }

    pub fn with_capacity(rows: usize) -> Self {
        Self {
            map: HashTable::with_capacity(rows),
            next: vec![],
            rows,
        }
    }
}

impl<M: NewestRows<T>, T: ArrowNativeType> JoinHashMap<M, T> {
    #[inline(always)]
    fn add(&mut self, row: usize, hash: u64) {
        if let Some(before) = self.map.put(hash, T::usize_as(row + 1)) {
            if self.next.is_empty() {
                self.next = vec![T::usize_as(0); self.rows];
            }
            self.next[row] = before;
        }
    }
}

impl<M, T> Debug for JoinHashMap<M, T> {
    fn fmt(&self, _f: &mut fmt::Formatter) -> fmt::Result {
        Ok(())
    }
}

impl<M, T> JoinHashMapType for JoinHashMap<M, T>
where
    M: NewestRows<T>,
    T: ArrowNativeType + Into<u64> + Sub<Output = T> + TryFrom<usize>,
    <T as TryFrom<usize>>::Error: Debug,
{
    fn extend_zero(&mut self, _: usize) {}

    fn update_from_iter<'a>(
        &mut self,
        iter: Box<dyn Iterator<Item = (usize, &'a u64)> + Send + 'a>,
        deleted_offset: usize,
    ) {
        assert_eq!(deleted_offset, 0, "nothing leaves a hash join's map");
        iter.for_each(|(row, &hash)| self.add(row, hash));
    }

    fn update_from_last(
        &mut self,
        hash_values: &[u64],
        valid_keys: Option<&NullBuffer>,
        offset: usize,
    ) {
        for (i, &hash) in hash_values.iter().enumerate().rev() {
            if valid_keys.is_none_or(|valid| valid.is_valid(i)) {
                self.add(i + offset, hash);
            }
        }
    }

    fn get_matched_indices<'a>(
        &self,
        iter: Box<dyn Iterator<Item = (usize, &'a u64)> + 'a>,
        deleted_offset: Option<usize>,
    ) -> (Vec<u32>, Vec<u64>) {
        get_matched_indices(&self.map, &self.next, iter, deleted_offset)
    }

    fn get_matched_indices_with_limit_offset(
        &self,
        hash_values: &[u64],
        valid_keys: Option<&NullBuffer>,
        limit: usize,
        offset: MapOffset,
        input_indices: &mut Vec<u32>,
        match_indices: &mut Vec<u64>,
    ) -> Option<MapOffset> {
        get_matched_indices_with_limit_offset(
            &self.map,
            &self.next,
            hash_values,
            valid_keys,
            limit,
            offset,
            input_indices,
            match_indices,
        )
    }

    fn contain_hashes(&self, hash_values: &[u64]) -> BooleanArray {
        contain_hashes(&self.map, hash_values)
    }

    fn is_empty(&self) -> bool {
        self.map.hashes() == 0
    }

    fn len(&self) -> usize {
        self.map.hashes()
    }
}

use crate::joins::MapOffset;
use crate::joins::chain::traverse_chain;

pub fn update_from_iter<'a, T>(
    map: &mut impl NewestRows<T>,
    next: &mut [T],
    iter: Box<dyn Iterator<Item = (usize, &'a u64)> + Send + 'a>,
    deleted_offset: usize,
) where
    T: Copy + TryFrom<usize> + PartialOrd,
    <T as TryFrom<usize>>::Error: Debug,
{
    for (row, &hash_value) in iter {
        if let Some(before) = map.put(hash_value, T::try_from(row + 1).unwrap()) {
            // Update chained Vec at `row` with previous value
            next[row - deleted_offset] = before;
        }
    }
}

pub fn get_matched_indices<'a, T>(
    map: &impl NewestRows<T>,
    next: &[T],
    iter: Box<dyn Iterator<Item = (usize, &'a u64)> + 'a>,
    deleted_offset: Option<usize>,
) -> (Vec<u32>, Vec<u64>)
where
    T: Copy + TryFrom<usize> + PartialOrd + Into<u64> + Sub<Output = T>,
    <T as TryFrom<usize>>::Error: Debug,
{
    let mut input_indices = vec![];
    let mut match_indices = vec![];
    let zero = T::try_from(0).unwrap();
    let one = T::try_from(1).unwrap();

    for (row_idx, hash_value) in iter {
        // Get the hash and find it in the index
        if let Some(index) = map.newest(*hash_value) {
            let mut i = index - one;
            loop {
                let match_row_idx = if let Some(offset) = deleted_offset {
                    let offset = T::try_from(offset).unwrap();
                    // This arguments means that we prune the next index way before here.
                    if i < offset {
                        // End of the list due to pruning
                        break;
                    }
                    i - offset
                } else {
                    i
                };
                match_indices.push(match_row_idx.into());
                input_indices.push(row_idx as u32);
                // Follow the chain to get the next index value
                let next_chain = next.get(match_row_idx.into() as usize);
                let Some(&next_chain) = next_chain.filter(|&&row| row != zero) else {
                    // end of list
                    break;
                };
                i = next_chain - one;
            }
        }
    }

    (input_indices, match_indices)
}

#[expect(clippy::too_many_arguments)]
pub fn get_matched_indices_with_limit_offset<T>(
    map: &impl NewestRows<T>,
    next_chain: &[T],
    hash_values: &[u64],
    valid_keys: Option<&NullBuffer>,
    limit: usize,
    offset: MapOffset,
    input_indices: &mut Vec<u32>,
    match_indices: &mut Vec<u64>,
) -> Option<MapOffset>
where
    T: Copy + TryFrom<usize> + PartialOrd + Into<u64> + Sub<Output = T>,
    <T as TryFrom<usize>>::Error: Debug,
    T: ArrowNativeType,
{
    // Clear the buffer before producing new results
    input_indices.clear();
    match_indices.clear();
    let one = T::try_from(1).unwrap();

    // Check if hashmap consists of unique values
    // If so, we can skip the chain traversal
    if next_chain.is_empty() || map.hashes() == next_chain.len() {
        let start = offset.0;
        let end = (start + limit).min(hash_values.len());
        for (i, &hash) in hash_values[start..end].iter().enumerate() {
            // NULL keys cannot match any build row
            if valid_keys.is_some_and(|valid| valid.is_null(start + i)) {
                continue;
            }
            if let Some(idx) = map.newest(hash) {
                input_indices.push(start as u32 + i as u32);
                match_indices.push((idx - one).into());
            }
        }
        return if end == hash_values.len() {
            None
        } else {
            Some((end, None))
        };
    }

    let mut remaining_output = limit;

    // Calculate initial `hash_values` index before iterating
    let to_skip = match offset {
        // None `initial_next_idx` indicates that `initial_idx` processing hasn't been started
        (idx, None) => idx,
        // Zero `initial_next_idx` indicates that `initial_idx` has been processed during
        // previous iteration, and it should be skipped
        (idx, Some(0)) => idx + 1,
        // Otherwise, process remaining `initial_idx` matches by traversing `next_chain`,
        // to start with the next index
        (idx, Some(next_idx)) => {
            let next_idx: T = T::usize_as(next_idx as usize);
            let is_last = idx == hash_values.len() - 1;
            if let Some(next_offset) = traverse_chain(
                next_chain,
                idx,
                next_idx,
                &mut remaining_output,
                input_indices,
                match_indices,
                is_last,
            ) {
                return Some(next_offset);
            }
            idx + 1
        }
    };

    let hash_values_len = hash_values.len();
    for (i, &hash) in hash_values[to_skip..].iter().enumerate() {
        let row_idx = to_skip + i;
        // NULL keys cannot match any build row
        if valid_keys.is_some_and(|valid| valid.is_null(row_idx)) {
            continue;
        }
        if let Some(idx) = map.newest(hash) {
            let is_last = row_idx == hash_values_len - 1;
            if let Some(next_offset) = traverse_chain(
                next_chain,
                row_idx,
                idx,
                &mut remaining_output,
                input_indices,
                match_indices,
                is_last,
            ) {
                return Some(next_offset);
            }
        }
    }
    None
}

pub fn contain_hashes<T>(map: &impl NewestRows<T>, hash_values: &[u64]) -> BooleanArray {
    let buffer = BooleanBuffer::collect_bool(hash_values.len(), |i| {
        map.newest(hash_values[i]).is_some()
    });
    BooleanArray::new(buffer, None)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Whatever the hashes share, each row is found by its own hash, a hash's rows first to last, and at most a few others with
    /// them, which the comparison of the keys drops. (An entry that kept bits of the hash other than those that say where the
    /// table starts lost row 1 of `three`.)
    #[test]
    fn every_row_is_found_by_its_hash() {
        let three = [
            20 * ((1 << 32) + 1),
            5 * ((1 << 32) + 1),
            1 << 63 | 4,
            4 * ((1 << 32) + 1),
        ];
        let same = |k: u64| k * ((1 << 32) + 1);
        let mut n = 1u64;
        let mut any = |of: u64| {
            n = n
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (n >> 33) % of
        };
        let mut tried = vec![three.to_vec()];
        for _ in 0..3000 {
            let (rows, low, high) = (1 + any(28), 1 + any(40), 1 + any(3));
            tried.push(
                (0..rows)
                    .map(|_| {
                        [
                            any(low),
                            same(any(low)),
                            any(low) | any(high) << 40,
                            any(low) | any(high) << 62,
                        ][any(4) as usize]
                    })
                    .collect(),
            );
        }
        for hashes in tried {
            let maps: [Box<dyn JoinHashMapType>; 2] = [
                Box::new(JoinHashMapU32::with_capacity(28.max(hashes.len()))),
                Box::new(JoinHashMapU64::with_capacity(28.max(hashes.len()))),
            ];
            for (whole, mut map) in maps.into_iter().enumerate() {
                map.update_from_last(&hashes, None, 0);
                let (probe, build) =
                    map.get_matched_indices(Box::new(hashes.iter().enumerate()), None);
                for (row, hash) in hashes.iter().enumerate() {
                    let found = probe
                        .iter()
                        .zip(&build)
                        .filter(|(p, _)| **p as usize == row);
                    let found: Vec<usize> = found.map(|(_, b)| *b as usize).collect();
                    let equal: Vec<usize> =
                        (0..hashes.len()).filter(|&b| hashes[b] == *hash).collect();
                    let kept: Vec<usize> = found
                        .iter()
                        .copied()
                        .filter(|&b| hashes[b] == *hash)
                        .collect();
                    assert_eq!(kept, equal, "{hashes:x?}: row {row}");
                    assert!(whole == 0 || found == equal);
                }
            }
        }
    }

    #[test]
    fn test_contain_hashes() {
        let mut hash_map = JoinHashMapU32::with_capacity(10);
        hash_map.update_from_iter(Box::new([10u64, 20u64, 30u64].iter().enumerate()), 0);

        let probe_hashes = vec![10, 11, 20, 21, 30, 31];
        let array = hash_map.contain_hashes(&probe_hashes);

        assert_eq!(array.len(), probe_hashes.len());

        for (i, &hash) in probe_hashes.iter().enumerate() {
            if matches!(hash, 10 | 20 | 30) {
                assert!(array.value(i), "Hash {hash} should exist in the map");
            } else {
                assert!(!array.value(i), "Hash {hash} should NOT exist in the map");
            }
        }
    }

    #[test]
    fn test_get_matched_indices_skips_invalid_keys() {
        let mut hash_map = JoinHashMapU32::with_capacity(3);
        hash_map.update_from_iter(Box::new([10u64, 20u64, 30u64].iter().enumerate()), 0);

        let probe_hashes = vec![10, 20, 30];
        // The probe row for hash 20 has a NULL key and must not match.
        let valid_keys = NullBuffer::from(vec![true, false, true]);

        let mut input_indices = vec![];
        let mut match_indices = vec![];
        let next_offset = hash_map.get_matched_indices_with_limit_offset(
            &probe_hashes,
            Some(&valid_keys),
            8192,
            (0, None),
            &mut input_indices,
            &mut match_indices,
        );

        assert_eq!(next_offset, None);
        assert_eq!(input_indices, vec![0, 2]);
        assert_eq!(match_indices, vec![0, 2]);
    }

    #[test]
    fn test_get_matched_indices_skips_invalid_keys_with_duplicates() {
        // Duplicate build keys chain multiple rows under one hash value.
        let mut hash_map = JoinHashMapU32::with_capacity(4);
        hash_map.update_from_iter(
            Box::new([10u64, 20u64, 10u64, 20u64].iter().enumerate()),
            0,
        );

        let probe_hashes = vec![10, 20];
        // The probe row for hash 10 has a NULL key: none of the build rows in
        // its chain may match, while the valid probe row for hash 20 must
        // still match its entire chain.
        let valid_keys = NullBuffer::from(vec![false, true]);

        let mut input_indices = vec![];
        let mut match_indices = vec![];
        let next_offset = hash_map.get_matched_indices_with_limit_offset(
            &probe_hashes,
            Some(&valid_keys),
            8192,
            (0, None),
            &mut input_indices,
            &mut match_indices,
        );

        assert_eq!(next_offset, None);
        assert_eq!(input_indices, vec![1, 1]);
        assert_eq!(match_indices, vec![3, 1]);
    }
}
