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
//! [`Met`]: which values each group has met, a number for each of both

use std::hash::BuildHasher;

use hashbrown::hash_table::{Entry, HashTable};

use crate::aggregates::AGGREGATION_HASH_SEED;

/// Which values each group has met. Every value's number is that of one some group has met.
#[derive(Default)]
pub(super) struct Met {
    held: Held,
    /// How many times a group met a value it hadn't
    len: usize,
}

enum Held {
    /// A row of bits a group, one for each value, `words` of 64 long: a look at one place of memory, where the groups are few
    /// or most have most of the values
    Marks { marks: Vec<u64>, words: usize },
    /// Where the bits would take more: the group that met each value first, which is the only one for most values of many (a
    /// visit's id, an address), and for the others that met it their number and the value's
    Pairs {
        first: Vec<u32>,
        more: HashTable<u64>,
    },
}

/// The bytes that marks may take, however few of them are set
const MARKS: usize = 1 << 20;
/// The bytes a pair of numbers takes in a table
const PAIR: usize = 16;
/// The group of a value that none has met
const NONE: u32 = u32::MAX;

impl Default for Held {
    fn default() -> Self {
        Held::Marks {
            marks: vec![],
            words: 0,
        }
    }
}

impl Met {
    pub(super) fn len(&self) -> usize {
        self.len
    }

    /// Makes room for this many groups and values, held the way that takes less.
    pub(super) fn grow(&mut self, groups: usize, values: usize) {
        let needed = values.div_ceil(64).next_power_of_two();
        let marked = |wide: usize| groups.saturating_mul(wide).saturating_mul(8);
        let paired = values * 4 + self.len.saturating_sub(values) * PAIR;
        match &mut self.held {
            Held::Marks { marks, words } => {
                let wide = needed.max(*words);
                if marked(wide) > paired.max(MARKS) {
                    self.hold(Held::Pairs {
                        first: vec![NONE; values],
                        more: HashTable::new(),
                    });
                } else if wide == *words {
                    marks.resize(marks.len().max(groups * wide), 0);
                } else {
                    let mut wider = vec![0; groups * wide];
                    let rows = marks.chunks_exact((*words).max(1));
                    for (to, from) in wider.chunks_exact_mut(wide).zip(rows) {
                        to[..*words].copy_from_slice(from);
                    }
                    (*marks, *words) = (wider, wide);
                }
            }
            // (by half, so that it doesn't go to and fro)
            Held::Pairs { .. } if marked(needed) < paired / 2 => {
                self.hold(Held::Marks {
                    marks: vec![0; groups * needed],
                    words: needed,
                });
            }
            Held::Pairs { first, .. } => first.resize(values, NONE),
        }
    }

    /// Goes on in `held`, which is empty.
    fn hold(&mut self, mut held: Held) {
        self.each(|group, value| {
            held.first(group, value);
        });
        self.held = held;
    }

    /// Whether this is the first time that `group` meets `value`. There is room for both ([`Met::grow`]).
    #[inline(always)]
    pub(super) fn first(&mut self, group: usize, value: usize) -> bool {
        let first = self.held.first(group, value);
        self.len += first as usize;
        first
    }

    /// Every group and value that have met.
    pub(super) fn each(&self, mut f: impl FnMut(usize, usize)) {
        match &self.held {
            Held::Marks { marks, words } => {
                for (at, mark) in marks.iter().enumerate().filter(|(_, m)| **m != 0) {
                    let (group, word) = (at / words, at % words);
                    let mut left = *mark;
                    while left != 0 {
                        f(group, word * 64 + left.trailing_zeros() as usize);
                        left &= left - 1;
                    }
                }
            }
            Held::Pairs { first, more } => {
                let met = first.iter().enumerate().filter(|(_, g)| **g != NONE);
                met.for_each(|(value, group)| f(*group as usize, value));
                more.iter()
                    .for_each(|pair| f((pair >> 32) as usize, *pair as u32 as usize));
            }
        }
    }

    pub(super) fn size(&self) -> usize {
        match &self.held {
            Held::Marks { marks, .. } => marks.capacity() * size_of::<u64>(),
            Held::Pairs { first, more } => {
                first.capacity() * size_of::<u32>() + more.allocation_size()
            }
        }
    }
}

impl Held {
    #[inline(always)]
    fn first(&mut self, group: usize, value: usize) -> bool {
        match self {
            Held::Marks { marks, words } => {
                let (at, mark) = (group * *words + value / 64, 1 << (value % 64));
                let first = marks[at] & mark == 0;
                marks[at] |= mark;
                first
            }
            Held::Pairs { first, more } => {
                let met = &mut first[value];
                if *met == group as u32 {
                    return false;
                }
                if *met == NONE {
                    *met = group as u32;
                    return true;
                }
                let pair = (group as u64) << 32 | value as u64;
                match more.entry(hash(&pair), |other| *other == pair, hash) {
                    Entry::Occupied(_) => false,
                    Entry::Vacant(new) => {
                        new.insert(pair);
                        true
                    }
                }
            }
        }
    }
}

fn hash(pair: &u64) -> u64 {
    AGGREGATION_HASH_SEED.hash_one(pair)
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    /// Groups and values that become more and more, few by many and many by many, a value met by most groups or by one: each
    /// pair is met once, whichever way they are held, and all of them come out.
    #[test]
    fn a_group_meets_a_value_once() {
        // (groups, values, whether all of them come at once, whether a value is one group's alone; and whether they are held in
        // pairs at some time, and at last)
        for (groups, values, at_once, alone, some, last) in [
            (10, 5_000, false, false, false, false),
            (40, 100_000, false, false, false, false),
            (50_000, 70, false, false, false, false),
            (3_000, 20_000, true, false, true, true),
            (400, 100_000, false, true, true, true),
            (1_000, 10_000, true, false, true, false),
        ] {
            let (mut met, mut set, mut seed) = (Met::default(), HashSet::new(), 7_u64);
            let (mut paired, mut numbered) = (false, 0);
            for step in 1..=40_usize {
                let part =
                    |of: usize| (of * if at_once { 40 } else { step }).div_ceil(40);
                let (groups, most) = (part(groups), part(values));
                let mut batch = vec![];
                while batch.len() < 25_000 && !(alone && numbered == most) {
                    seed = seed
                        .wrapping_mul(6364136223846793005)
                        .wrapping_add(1442695040888963407);
                    // (a value is numbered as it is first met)
                    let value = (seed >> 16 & 0xff_ffff) as usize % most;
                    let value = if alone { numbered } else { value.min(numbered) };
                    numbered = numbered.max(value + 1);
                    batch.push(((seed >> 40) as usize % groups, value));
                }
                met.grow(groups, numbered);
                for (group, value) in batch {
                    assert_eq!(met.first(group, value), set.insert((group, value)));
                }
                paired |= matches!(met.held, Held::Pairs { .. });
            }
            let now = matches!(met.held, Held::Pairs { .. });
            assert_eq!((paired, now), (some, last), "{groups} by {values}");
            let (mut all, mut n) = (HashSet::new(), 0);
            met.each(|group, value| {
                all.insert((group, value));
                n += 1;
            });
            assert!(all == set && n == set.len() && met.len() == n);
        }
    }
}
