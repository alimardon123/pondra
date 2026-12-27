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
// Added for Pondra: https://github.com/alimardon123/pondra, ADR-168.

//! Which value of a dictionary under way a value is: a slot holds half of its word's mixed bits beside its place, so all but the value
//! itself are passed over by the slots alone, and a slot is 8 bytes whatever the values are.

/// What tells a value from others: a number's bits, a text's `Words`.
pub(crate) trait Word: Copy + Eq {
    /// Its bits mixed, the top ones best.
    fn mixed(self, by: [u64; 2]) -> u64;
}

#[inline]
fn folded(a: u64, b: u64) -> u64 {
    let wide = a as u128 * b as u128;
    wide as u64 ^ (wide >> 64) as u64
}

impl Word for u64 {
    #[inline]
    fn mixed(self, by: [u64; 2]) -> u64 {
        folded(self ^ by[0], by[1])
    }
}

impl Word for [u64; 2] {
    #[inline]
    fn mixed(self, by: [u64; 2]) -> u64 {
        folded(folded(self[0] ^ by[0], by[1]) ^ self[1], by[1])
    }
}

/// The slot of no value: a dictionary is let go long before it has as many.
const NONE: u64 = u64::MAX;

/// The place of each value of a dictionary, by an open table. The values are numbered from 0, as they come.
#[derive(Debug)]
pub(crate) struct Seen {
    slots: Vec<u64>, // (the low half of the value's mixed bits, then its place)
    held: u32,
    shift: u32,
    by: [u64; 2], // (another pair for each table, so nobody can choose values that meet in it)
}

impl Default for Seen {
    fn default() -> Self {
        Self { slots: vec![NONE; 64], held: 0, shift: u64::BITS - 6, by: two_random() } // (a wide table has many columns)
    }
}

fn two_random() -> [u64; 2] {
    let random = ahash::RandomState::new();
    [random.hash_one(0), random.hash_one(1) | 1]
}

impl Seen {
    /// The place of the value of `word`, where `same` says whether it is the one at a place, or the slot to add it at.
    #[inline]
    pub fn find(&self, word: impl Word, same: impl Fn(u32) -> bool) -> Result<u32, usize> {
        let mixed = word.mixed(self.by);
        let mut at = (mixed >> self.shift) as usize;
        loop {
            let slot = self.slots[at];
            if slot >> 32 == mixed as u32 as u64 && slot != NONE && same(slot as u32) {
                return Ok(slot as u32);
            }
            if slot == NONE {
                return Err(at);
            }
            at = (at + 1) & (self.slots.len() - 1);
        }
    }

    /// Puts the next value in the slot that `find` gave for it, and gives its place. `word_at`: the word of the value at a place.
    #[inline]
    pub fn add<W: Word>(&mut self, slot: usize, word: W, word_at: impl Fn(u32) -> W) -> u32 {
        let place = self.held;
        self.slots[slot] = (word.mixed(self.by) << 32) | place as u64;
        self.held += 1;
        if self.held as usize * 4 > self.slots.len() * 3 {
            self.grow(word_at);
        }
        place
    }

    #[cold]
    fn grow<W: Word>(&mut self, word_at: impl Fn(u32) -> W) {
        let slots = self.slots.len() * 2;
        self.shift -= 1;
        self.slots = vec![]; // (let go before the next is made)
        self.slots = vec![NONE; slots];
        for place in 0..self.held {
            let mixed = word_at(place).mixed(self.by);
            let mut at = (mixed >> self.shift) as usize;
            while self.slots[at] != NONE {
                at = (at + 1) & (slots - 1);
            }
            self.slots[at] = (mixed << 32) | place as u64;
        }
    }

    pub fn bytes(&self) -> usize {
        self.slots.capacity() * std::mem::size_of::<u64>()
    }
}

/// Up to 8 bytes as they lie, the rest zeros.
#[inline]
fn eight(b: &[u8]) -> u64 {
    let n = b.len();
    let four = |at: usize| u32::from_le_bytes(b[at..at + 4].try_into().unwrap()) as u64;
    match n {
        8.. => u64::from_le_bytes(b[..8].try_into().unwrap()),
        4..8 => four(0) | four(n - 4) << (8 * (n - 4)),
        1..4 => b[0] as u64 | (b[n / 2] as u64) << (8 * (n / 2)) | (b[n - 1] as u64) << (8 * (n - 1)),
        0 => 0,
    }
}

/// The bytes of a text of up to 16 past its first 8, the rest zeros.
#[inline]
fn rest(b: &[u8]) -> u64 {
    match b.len() {
        n @ 9.. => u64::from_le_bytes(b[n - 8..].try_into().unwrap()) >> (8 * (16 - n)),
        _ => 0,
    }
}

/// A number that orders texts as their first 16 bytes do: where two differ so do the texts, the same way.
#[inline]
pub(crate) fn first_bytes(b: &[u8]) -> u128 {
    match b.first_chunk::<16>() {
        Some(first) => u128::from_be_bytes(*first),
        None => (eight(b).swap_bytes() as u128) << 64 | rest(b).swap_bytes() as u128,
    }
}

/// The most bytes that a text's word holds whole.
const WHOLE: usize = 12;

/// What tells texts apart: how many bytes, then up to 12 of them, as Arrow's views have them, so such a view is its text's word as
/// it is. A longer one's word is its length, its first bytes and a hash, which another text may have too (`whole`).
#[derive(Debug)]
pub(crate) struct Words {
    by: [u64; 2],
    long: ahash::RandomState,
}

impl Default for Words {
    fn default() -> Self {
        Self { by: two_random(), long: ahash::RandomState::new() }
    }
}

impl Words {
    #[inline]
    pub fn of(&self, b: &[u8]) -> [u64; 2] {
        let n = b.len();
        if n > WHOLE {
            return self.long(b);
        }
        let first = eight(b);
        [n as u64 | first << 32, first >> 32 | rest(b) << 32]
    }

    /// The word of the text of a view, `b`, which isn't looked at where the view holds it.
    #[inline]
    pub fn of_view<B: AsRef<[u8]>>(&self, view: u128, b: impl FnOnce() -> B) -> [u64; 2] {
        match view as u32 as usize > WHOLE {
            true => self.long(b().as_ref()),
            false => [view as u64, (view >> 64) as u64],
        }
    }

    #[inline]
    fn long(&self, b: &[u8]) -> [u64; 2] {
        let n = b.len();
        let at = |i: usize| u64::from_le_bytes(b[i..i + 8].try_into().unwrap());
        let hash = match n {
            // (its first and last 16 bytes, or 8 of each)
            16..=32 => {
                let [a, c] = self.by;
                folded(at(0) ^ a, at(8) ^ c).rotate_left(23) ^ folded(at(n - 16) ^ c, at(n - 8) ^ a)
            }
            ..16 => folded(at(0) ^ self.by[0], at(n - 8) ^ self.by[1]),
            _ => self.long.hash_one(b),
        };
        [n as u32 as u64 | at(0) << 32, hash]
    }
}

/// Is a text's word all of it?
#[inline]
pub(crate) fn whole(word: [u64; 2]) -> bool {
    word[0] as u32 as usize <= WHOLE
}

/// Are two texts of one length, over 12 bytes, the same? (A short one's whole first and last 16 bytes: no call.)
#[inline]
pub(crate) fn same(a: &[u8], b: &[u8]) -> bool {
    let n = a.len();
    if n != b.len() || !(16..=32).contains(&n) {
        return a == b;
    }
    let at = |b: &[u8], i: usize| u128::from_le_bytes(b[i..i + 16].try_into().unwrap());
    at(a, 0) == at(b, 0) && at(a, n - 16) == at(b, n - 16)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_text_is_its_word_and_sorts_by_its_first_bytes() {
        let words = Words::default();
        let mut texts: Vec<Vec<u8>> = vec![vec![]];
        for n in 1..=40usize {
            for (i, b) in [(0, 0u8), (0, 1), (n / 2, 0), (n - 1, 0), (n - 1, 7), (n - 1, 255)] {
                let mut t: Vec<u8> = (0..n).map(|i| b'a' + i as u8).collect();
                t[i] = b;
                texts.push(t);
            }
        }
        let views = arrow_array::BinaryViewArray::from_iter_values(&texts);
        for (a, view) in texts.iter().zip(views.views()) {
            let word = words.of(a);
            assert_eq!(words.of_view(*view, || a), word, "{a:?}");
            assert_eq!(whole(word), a.len() <= 12);
            for b in &texts {
                assert_eq!(words.of(b) == word, a == b, "{a:?} {b:?}");
                assert_eq!(same(a, b), a == b, "{a:?} {b:?}");
                match first_bytes(a).cmp(&first_bytes(b)) {
                    std::cmp::Ordering::Equal => {}
                    o => assert_eq!(o, a.cmp(b), "{a:?} {b:?}"),
                }
            }
        }
    }

    #[test]
    fn each_value_has_one_place() {
        let (mut seen, mut values) = (Seen::default(), vec![]);
        for round in 0..2 {
            for i in 0..100_000u64 {
                let v = i << (i % 5 * 9);
                let place = seen.find(v, |place| values[place as usize] == v).unwrap_or_else(|slot| {
                    values.push(v);
                    seen.add(slot, v, |place| values[place as usize])
                });
                assert_eq!(values[place as usize], v);
            }
            let distinct = values.iter().collect::<std::collections::HashSet<_>>().len();
            assert_eq!(values.len(), distinct, "{round}");
        }
        // (two long texts of one word: the text at the place tells)
        let (mut seen, word) = (Seen::default(), [1u64, 99]);
        for place in 0..2 {
            let slot = seen.find(word, |p| p == place).unwrap_err();
            assert_eq!(seen.add(slot, word, |_| word), place);
        }
        assert_eq!([0, 1].map(|place| seen.find(word, |p| p == place)), [Ok(0), Ok(1)]);
    }
}
