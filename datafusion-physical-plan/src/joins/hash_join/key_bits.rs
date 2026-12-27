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

//! The keys of all the build sides of a partitioned join, as one table of bits.
//!
//! A join that builds in parts has a table for each, so the filter it gave its probe side asked each row for its part first
//! (the hash rows are dealt out by), picked each part's rows out of the batch, and looked those up by another hash: some 70 ns
//! a row for two texts and a date, more than to group them. Each part puts its keys' hashes in these bits as it builds, and a
//! row is looked up here by the one hash, whichever part it is of. A few rows in a hundred pass that no key of the join has:
//! the join drops them, as it does those that a filter still being built lets by.

use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use arrow::array::BooleanArray;
use arrow::buffer::BooleanBuffer;

/// Three bits a key, in one word that its hash picks.
pub struct KeyBits {
    words: Vec<AtomicU64>,
    /// How far down a hash's top bits go to be a word's number.
    shift: u32,
}

impl KeyBits {
    /// The words for so many keys: 8 to 16 bits each.
    fn words(keys: usize) -> usize {
        (keys / 8).next_power_of_two().max(2)
    }

    /// The bytes that the bits of so many keys take.
    pub(super) fn bytes(keys: usize) -> usize {
        Self::words(keys) * size_of::<AtomicU64>()
    }

    pub(super) fn new(keys: usize) -> Self {
        let words = Self::words(keys);
        Self {
            words: std::iter::repeat_with(AtomicU64::default)
                .take(words)
                .collect(),
            shift: 64 - words.trailing_zeros(),
        }
    }

    #[inline(always)]
    fn place(&self, hash: u64) -> (&AtomicU64, u64) {
        let bits = 1 << (hash & 63) | 1 << (hash >> 6 & 63) | 1 << (hash >> 12 & 63);
        (&self.words[(hash >> self.shift) as usize], bits)
    }

    /// Puts in keys with these hashes. Parts do so at once, and each says that it has under the lock of what they report to,
    /// before any row is looked up.
    pub(super) fn put(&self, hashes: &[u64]) {
        for &hash in hashes {
            let (word, bits) = self.place(hash);
            if word.load(Relaxed) & bits != bits {
                word.fetch_or(bits, Relaxed);
            }
        }
    }

    /// Whether a key with each of these hashes may be in; never no for one that is.
    pub(super) fn has(&self, hashes: &[u64]) -> BooleanArray {
        let has = |row: usize| {
            let (word, bits) = self.place(hashes[row]);
            word.load(Relaxed) & bits == bits
        };
        BooleanArray::new(BooleanBuffer::collect_bool(hashes.len(), has), None)
    }

    /// Whether so many bits are set that they tell little: far more keys came than the first part to end led to expect.
    pub(super) fn crowded(&self) -> bool {
        let set: usize = self
            .words
            .iter()
            .map(|word| word.load(Relaxed).count_ones() as usize)
            .sum();
        set > self.words.len() * 32
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every key put in is found, whatever part put it in, and of others few: until far more came than there is room for.
    #[test]
    fn keys_are_found_and_few_others() {
        let hash = |n: u64| {
            (n + 1)
                .wrapping_mul(0x9E37_79B9_7F4A_7C15)
                .rotate_left(29)
                .wrapping_mul(0xD6E8_FEB8_6659_FD93)
        };
        let hashes = |from: u64, to: u64| (from..to).map(hash).collect::<Vec<_>>();
        for keys in [1, 7, 1000, 100_000] {
            let bits = KeyBits::new(keys as usize);
            std::thread::scope(|threads| {
                for part in 0..4 {
                    let bits = &bits;
                    threads.spawn(move || {
                        bits.put(&hashes(keys * part / 4, keys * (part + 1) / 4))
                    });
                }
            });
            assert_eq!(bits.has(&hashes(0, keys)).true_count(), keys as usize);
            let others = bits.has(&hashes(1 << 40, (1 << 40) + 100_000)).true_count();
            assert!(others < 6_000, "{others} of 100,000 keys not among {keys}");
            assert!(!bits.crowded());
        }
        let bits = KeyBits::new(100);
        bits.put(&hashes(0, 10_000));
        assert!(bits.crowded());
    }
}
