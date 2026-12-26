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

// Added for Pondra: https://github.com/alimardon123/pondra, ADR-160.

//! Takes a whole row to the tape in one pass, the bytes of its strings and numbers sixteen at a time. A row's keys are looked for where
//! the row before had them, so most are found by one comparison, and each is on the tape once a batch.
//!
//! A row that isn't whole yet or isn't JSON is left to [`super::TapeDecoder`]'s states, from where it starts: they carry a row from one
//! buffer to the next, and word every refusal.

use super::{TapeElement, char_from_surrogate_pair, json_whitespace, parse_hex, write_char};

/// Bytes looked at together
const STEP: usize = 16;

/// Keys remembered at most
const MET: usize = 256;

/// How many of the keys after the expected one are looked at: a row may lack some
const LACKED: usize = 8;

/// Objects and lists inside each other at most
const DEEP: usize = 64;

/// The keys that a batch's rows have had, in their order
#[derive(Debug, Default)]
pub struct Keys {
    met: Vec<Key>,
    /// The keys of a row that are read, if not all of them: the others aren't put on the tape
    read: Option<Vec<String>>,
}

#[derive(Debug)]
struct Key {
    /// The key as the file spells it, and the quote that closes it
    text: Box<[u8]>,
    /// `text`'s first bytes, and which of them are its
    head: u128,
    mask: u128,
    /// Where the tape's strings have it
    index: u32,
    /// It is a key of the row, and not of an object inside it
    outer: bool,
    /// Its value goes on the tape
    kept: bool,
}

impl Key {
    fn new(text: &[u8], index: u32, outer: bool, kept: bool) -> Self {
        let mut head = [0; STEP];
        let known = text.len().min(STEP);
        head[..known].copy_from_slice(&text[..known]);
        Self {
            text: text.into(),
            head: u128::from_le_bytes(head),
            mask: u128::MAX >> (8 * (STEP - known)),
            index,
            outer,
            kept,
        }
    }
}

impl Keys {
    /// Only these keys of a row are read
    pub fn read(&mut self, keys: Vec<String>) {
        self.read = Some(keys);
    }

    /// The tape's strings are gone
    pub fn clear(&mut self) {
        self.met.clear();
    }

    /// The tape's strings from `index` on are gone
    pub fn forget(&mut self, index: usize) {
        self.met.retain(|key| (key.index as usize) < index);
    }
}

/// A row on its way to the tape
pub struct Row<'a> {
    pub buf: &'a [u8],
    pub elements: &'a mut Vec<TapeElement>,
    pub bytes: &'a mut Vec<u8>,
    pub offsets: &'a mut Vec<usize>,
    pub keys: &'a mut Keys,
    /// Which of the keys met is expected next
    pub next: usize,
}

impl Row<'_> {
    /// The value that starts at `at` and lies `deep` objects and lists inside its row, with `KEEP` put on the tape: where it ends
    pub fn value<const KEEP: bool>(&mut self, at: usize, deep: usize) -> Option<usize> {
        match *self.buf.get(at)? {
            b'"' => {
                let end = if KEEP { self.string(at + 1)? } else { self.passed(at + 1)? };
                if KEEP {
                    self.text(TapeElement::String);
                }
                Some(end)
            }
            b'-' | b'0'..=b'9' => self.number::<KEEP>(at),
            b'{' if deep < DEEP => self.object::<KEEP>(at + 1, deep),
            b'[' if deep < DEEP => self.list::<KEEP>(at + 1, deep),
            b't' => self.literal::<KEEP>(at, b"true", TapeElement::True),
            b'f' => self.literal::<KEEP>(at, b"false", TapeElement::False),
            b'n' => self.literal::<KEEP>(at, b"null", TapeElement::Null),
            _ => None,
        }
    }

    fn object<const KEEP: bool>(&mut self, at: usize, deep: usize) -> Option<usize> {
        let start = self.elements.len();
        if KEEP {
            self.elements.push(TapeElement::StartObject(u32::MAX));
        }
        let mut at = self.space(at);
        if *self.buf.get(at)? != b'}' {
            loop {
                if *self.buf.get(at)? != b'"' {
                    return None;
                }
                let (end, kept) = if KEEP { self.key(at + 1, deep == 0)? } else { (self.passed(at + 1)?, false) };
                at = self.space(end);
                if *self.buf.get(at)? != b':' {
                    return None;
                }
                at = self.space(at + 1);
                at = if kept { self.value::<true>(at, deep + 1)? } else { self.value::<false>(at, deep + 1)? };
                at = self.space(at);
                match *self.buf.get(at)? {
                    b',' => at = self.space(at + 1),
                    b'}' => break,
                    _ => return None,
                }
            }
        }
        if KEEP {
            self.elements[start] = TapeElement::StartObject(self.elements.len() as u32);
            self.elements.push(TapeElement::EndObject(start as u32));
        }
        Some(at + 1)
    }

    fn list<const KEEP: bool>(&mut self, at: usize, deep: usize) -> Option<usize> {
        let start = self.elements.len();
        if KEEP {
            self.elements.push(TapeElement::StartList(u32::MAX));
        }
        let mut at = self.space(at);
        if *self.buf.get(at)? != b']' {
            loop {
                at = self.value::<KEEP>(at, deep + 1)?;
                at = self.space(at);
                match *self.buf.get(at)? {
                    b',' => at = self.space(at + 1),
                    b']' => break,
                    _ => return None,
                }
            }
        }
        if KEEP {
            self.elements[start] = TapeElement::StartList(self.elements.len() as u32);
            self.elements.push(TapeElement::EndList(start as u32));
        }
        Some(at + 1)
    }

    fn literal<const KEEP: bool>(&mut self, at: usize, text: &[u8], element: TapeElement) -> Option<usize> {
        let end = at + text.len();
        if self.buf.get(at..end)? != text {
            return None;
        }
        if KEEP {
            self.elements.push(element);
        }
        Some(end)
    }

    /// The key that starts at `at`, after its quote: where it ends, and whether its value is kept
    #[inline(always)]
    fn key(&mut self, at: usize, outer: bool) -> Option<(usize, bool)> {
        let head = u128::from_le_bytes(*self.buf.get(at..)?.first_chunk()?);
        let ahead = self.next..self.keys.met.len().min(self.next + LACKED);
        for (i, key) in self.keys.met[ahead].iter().enumerate() {
            let len = key.text.len();
            let same = (head ^ key.head) & key.mask == 0 && key.outer == outer;
            if same && (len <= STEP || self.buf.get(at + STEP..at + len) == Some(&key.text[STEP..])) {
                self.next += i + 1;
                if key.kept {
                    self.elements.push(TapeElement::String(key.index));
                }
                return Some((at + len, key.kept));
            }
        }
        self.new_key(at, outer)
    }

    #[inline(never)]
    fn new_key(&mut self, at: usize, outer: bool) -> Option<(usize, bool)> {
        let index = self.offsets.len() - 1;
        let from = self.bytes.len();
        let end = self.string(at)?;
        let kept = match &self.keys.read {
            Some(read) if outer => read.iter().any(|key| key.as_bytes() == &self.bytes[from..]),
            _ => true,
        };
        self.offsets.push(self.bytes.len()); // (also of a key that isn't kept, so that its bytes are looked at as text)
        if kept {
            self.elements.push(TapeElement::String(index as u32));
        }
        if self.keys.met.len() < MET {
            let next = self.next.min(self.keys.met.len());
            self.keys.met.insert(next, Key::new(&self.buf[at..end], index as u32, outer, kept));
            self.next = next + 1;
        }
        Some((end, kept))
    }

    /// The bytes since the last string are the next one's, whose element this is
    #[inline(always)]
    fn text(&mut self, element: fn(u32) -> TapeElement) {
        self.elements.push(element((self.offsets.len() - 1) as u32));
        self.offsets.push(self.bytes.len());
    }

    /// Puts the bytes of the string that starts at `at`, after its quote, behind the others: where it ends
    #[inline(always)]
    fn string(&mut self, mut at: usize) -> Option<usize> {
        loop {
            let part: &[u8; STEP] = self.buf.get(at..)?.first_chunk()?;
            let (end, _) = marks(part);
            self.bytes.extend_from_slice(part);
            if end == STEP {
                at += STEP;
                continue;
            }
            self.bytes.truncate(self.bytes.len() - (STEP - end));
            at += end + 1;
            if part[end] == b'"' {
                return Some(at);
            }
            at = self.escaped(at)?;
        }
    }

    /// Goes past the string that starts at `at`, after its quote, whose bytes are kept only if some aren't ASCII: they are looked at
    /// as text then, as every string is
    fn passed(&mut self, from: usize) -> Option<usize> {
        let mut at = from;
        loop {
            let part: &[u8; STEP] = self.buf.get(at..)?.first_chunk()?;
            let (end, plain) = marks(part);
            if !plain {
                let end = self.string(from)?;
                self.offsets.push(self.bytes.len());
                return Some(end);
            }
            if end == STEP {
                at += STEP;
                continue;
            }
            at += end + 1;
            if part[end] == b'"' {
                return Some(at);
            }
            at += if *self.buf.get(at)? == b'u' { self.unicode(at + 1)?.1 - at } else { simple(self.buf[at]).map(|_| 1)? };
        }
    }

    /// The byte or character that is escaped at `at`, after the backslash
    #[inline(never)]
    fn escaped(&mut self, at: usize) -> Option<usize> {
        let b = *self.buf.get(at)?;
        if b == b'u' {
            let (c, end) = self.unicode(at + 1)?;
            write_char(c, self.bytes);
            return Some(end);
        }
        self.bytes.push(simple(b)?);
        Some(at + 1)
    }

    /// The character whose hexadecimal digits start at `at`, one half of a pair or whole, and where it ends
    fn unicode(&self, at: usize) -> Option<(char, usize)> {
        let digits = |at: usize| {
            let digits = self.buf.get(at..at + 4)?;
            digits.iter().try_fold(0u16, |n, b| Some(n << 4 | parse_hex(*b).ok()? as u16))
        };
        let high = digits(at)?;
        if let Some(c) = char::from_u32(high as u32) {
            return Some((c, at + 4));
        }
        if self.buf.get(at + 4..at + 6)? != b"\\u" {
            return None;
        }
        Some((char_from_surrogate_pair(digits(at + 6)?, high).ok()?, at + 10))
    }

    #[inline(always)]
    fn number<const KEEP: bool>(&mut self, mut at: usize) -> Option<usize> {
        loop {
            let part: &[u8; STEP] = self.buf.get(at..)?.first_chunk()?;
            let end = figures(part);
            if KEEP {
                self.bytes.extend_from_slice(part);
                self.bytes.truncate(self.bytes.len() - (STEP - end));
            }
            at += end;
            if end == STEP {
                continue;
            }
            if !matches!(part[end], b'e' | b'E' | b'+') {
                break;
            }
            if KEEP {
                self.bytes.push(part[end]);
            }
            at += 1;
        }
        if KEEP {
            self.text(TapeElement::Number);
        }
        Some(at)
    }

    #[inline(always)]
    fn space(&self, mut at: usize) -> usize {
        while self.buf.get(at).is_some_and(|b| json_whitespace(*b)) {
            at += 1;
        }
        at
    }
}

/// What a backslash and `b` stand for
fn simple(b: u8) -> Option<u8> {
    Some(match b {
        b'"' | b'\\' | b'/' => b,
        b'b' => 8,
        b'f' => 12,
        b'n' => b'\n',
        b'r' => b'\r',
        b't' => b'\t',
        _ => return None,
    })
}

/// How many of the bytes come before the first quote or backslash, and whether those are all ASCII
#[cfg(target_arch = "x86_64")]
#[inline(always)]
fn marks(part: &[u8; STEP]) -> (usize, bool) {
    use std::arch::x86_64::*;
    // SAFETY: SSE2 is part of every x86-64, and `part` is 16 bytes, read with no alignment asked
    let (marks, wide) = unsafe {
        let part = _mm_loadu_si128(part.as_ptr().cast());
        let is = |mark: u8| _mm_cmpeq_epi8(part, _mm_set1_epi8(mark as i8));
        (_mm_movemask_epi8(_mm_or_si128(is(b'"'), is(b'\\'))) as u32, _mm_movemask_epi8(part) as u32)
    };
    let first = marks | 1 << STEP;
    (first.trailing_zeros() as usize, wide & (first & first.wrapping_neg()).wrapping_sub(1) == 0)
}

#[cfg(not(target_arch = "x86_64"))]
#[inline(always)]
fn marks(part: &[u8; STEP]) -> (usize, bool) {
    marks_in_a_word(part)
}

/// `marks`, on every other processor
#[cfg(any(test, not(target_arch = "x86_64")))]
#[inline(always)]
fn marks_in_a_word(part: &[u8; STEP]) -> (usize, bool) {
    const EACH: u128 = u128::MAX / 0xff;
    const HIGH: u128 = EACH << 7;
    let word = u128::from_le_bytes(*part);
    // (the high bit of the first byte that is zero, and maybe of some after it)
    let zeros = |word: u128| word.wrapping_sub(EACH) & !word & HIGH;
    let marks = zeros(word ^ (EACH * b'"' as u128)) | zeros(word ^ (EACH * b'\\' as u128));
    let before = (marks & marks.wrapping_neg()).wrapping_sub(1);
    (marks.trailing_zeros() as usize / 8, word & HIGH & before == 0)
}

/// How many of the bytes are a number's from the first on, its exponent aside: digits, points and minus signs
#[cfg(target_arch = "x86_64")]
#[inline(always)]
fn figures(part: &[u8; STEP]) -> usize {
    use std::arch::x86_64::*;
    // SAFETY: as in `marks`
    let not = unsafe {
        let part = _mm_loadu_si128(part.as_ptr().cast());
        // (`-`, `.`, `/` and the digits follow each other)
        let from = _mm_sub_epi8(part, _mm_set1_epi8(b'-' as i8));
        let within = _mm_cmpeq_epi8(_mm_min_epu8(from, _mm_set1_epi8((b'9' - b'-') as i8)), from);
        let slash = _mm_cmpeq_epi8(part, _mm_set1_epi8(b'/' as i8));
        !_mm_movemask_epi8(_mm_andnot_si128(slash, within)) as u32
    };
    (not | 1 << STEP).trailing_zeros() as usize
}

#[cfg(not(target_arch = "x86_64"))]
#[inline(always)]
fn figures(part: &[u8; STEP]) -> usize {
    figures_one_by_one(part)
}

/// `figures`, on every other processor
#[cfg(any(test, not(target_arch = "x86_64")))]
#[inline(always)]
fn figures_one_by_one(part: &[u8; STEP]) -> usize {
    part.iter().position(|b| !matches!(b, b'0'..=b'9' | b'.' | b'-')).unwrap_or(STEP)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reader::tape::TapeDecoder;

    struct Seed(u64);

    impl Seed {
        fn below(&mut self, n: usize) -> usize {
            self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (self.0 >> 33) as usize % n
        }

        fn one_of<'a>(&mut self, of: &[&'a str]) -> &'a str {
            of[self.below(of.len())]
        }

        fn string(&mut self, out: &mut String) {
            out.push('"');
            for _ in 0..self.below(24) {
                let part = if self.below(8) == 0 {
                    self.one_of(&["\\n", "\\\"", "\\\\", "\\/", "\\u00e9", "\\ud83d\\ude00", "\\b\\f\\r\\t", "é", "😀"])
                } else {
                    self.one_of(&["a", "b", " ", "0", ",", "{", "]", ":", "end"])
                };
                out.push_str(part);
            }
            out.push('"');
        }

        fn value(&mut self, out: &mut String, deep: usize) {
            match self.below(if deep < 3 { 9 } else { 7 }) {
                0 | 1 => self.string(out),
                2 => out.push_str(self.one_of(&["7", "-1", "0.25", "1e-7", "-2.5E+3", "0.30000000000000004", "1234567890123456789012345"])),
                3 => out.push_str(self.one_of(&["true", "false", "null"])),
                4 => out.push_str(self.one_of(&["{}", "[]", "[ ]", "{ }", "[1, 2,3 ]", "[[],[null]]"])),
                5 | 6 => out.push_str(&self.below(100_000).to_string()),
                7 => self.object(out, deep + 1),
                _ => {
                    out.push('[');
                    for i in 0..self.below(4) {
                        if i > 0 {
                            out.push(',');
                        }
                        self.value(out, deep + 1);
                    }
                    out.push(']');
                }
            }
        }

        fn object(&mut self, out: &mut String, deep: usize) {
            let colon = self.one_of(&[":", ":", ": ", " :\t"]);
            out.push('{');
            let mut first = true;
            for key in ["id", "a", "exactly_fifteen", "exactly_sixteen_", "a_key_of_more_than_sixteen", "k\\u0065y", "é", ""] {
                if self.below(6) == 0 {
                    continue;
                }
                if !first {
                    out.push_str(self.one_of(&[",", ",", ", ", ",\n"]));
                }
                first = false;
                out.push('"');
                out.push_str(key);
                out.push('"');
                out.push_str(colon);
                self.value(out, deep);
            }
            out.push('}');
        }
    }

    /// What the tape holds of `text` given in pieces of so many bytes, or the refusal. A row that comes in pieces is read by the states
    fn read(text: &[u8], piece: usize, keys: Option<&[&str]>) -> Result<String, String> {
        let mut tape = TapeDecoder::new(1 << 20, 8);
        if let Some(keys) = keys {
            tape = tape.with_keys(keys.iter().map(|k| k.to_string()).collect());
        }
        for piece in text.chunks(piece) {
            assert_eq!(tape.decode(piece).map_err(|e| e.to_string())?, piece.len());
        }
        let tape = tape.finish().map_err(|e| e.to_string())?;
        let (mut out, mut at) = (String::new(), 1);
        for _ in 0..tape.num_rows() {
            // (of the keys that are read, which both have)
            let TapeElement::StartObject(end) = tape.get(at) else {
                at = tape.next(at, "row").unwrap();
                continue;
            };
            at += 1;
            while at < end {
                let TapeElement::String(key) = tape.get(at) else { unreachable!() };
                let value = at + 1;
                at = tape.next(value, "value").unwrap();
                if keys.is_none_or(|keys| keys.contains(&tape.get_string(key))) {
                    out.push_str(&format!("{:?}: {}, ", tape.get_string(key), tape.error(value, "")));
                }
            }
            out.push('\n');
            at += 1;
        }
        Ok(out)
    }

    #[test]
    fn rows_are_read_as_the_states_read_them() {
        let mut seed = Seed(7);
        let mut plain = 0;
        for _ in 0..3000 {
            let mut text = String::new();
            for _ in 0..seed.below(6) {
                seed.object(&mut text, 0);
                text.push_str(seed.one_of(&["\n", "\n", "\r\n", ""]));
            }
            let mut text = text.into_bytes();
            if seed.below(4) == 0 && !text.is_empty() {
                // (a byte that may leave it no JSON, or no text)
                let at = seed.below(text.len());
                text[at] = [b'"', b'\\', b',', b'}', b'x', b'/', 0xff, b' '][seed.below(8)];
            }
            let keys = [None, Some(&["a", "key", "a_key_of_more_than_sixteen"][..]), Some(&[][..])][seed.below(3)];
            let one_by_one = read(&text, 1, keys);
            assert_eq!(read(&text, text.len().max(1), keys), one_by_one, "{}", String::from_utf8_lossy(&text));
            // (with room behind it, the last row is read whole too)
            text.extend_from_slice(&[b' '; STEP]);
            assert_eq!(read(&text, text.len(), keys), one_by_one, "{}", String::from_utf8_lossy(&text));
            assert_eq!(read(&text, 40, keys), one_by_one, "{}", String::from_utf8_lossy(&text));
            plain += usize::from(one_by_one.is_ok());
        }
        assert!(plain > 2000, "{plain}");
    }

    #[test]
    fn a_plain_row_never_reaches_the_states() {
        let mut tape = TapeDecoder::new(100, 8);
        let row = br#"{"id": 1, "a_key_of_more_than_sixteen": "\u00e9 \"", "o": {"id": [1.5e3, {"n": null}]}}"#;
        let mut text = [&row[..], &row[..]].concat();
        text.extend_from_slice(&[b' '; STEP]);
        assert_eq!(tape.plain_row(&text, 0), Some(row.len()));
        assert_eq!(tape.offsets.len(), 9);
        assert_eq!(tape.plain_row(&text, row.len()), Some(2 * row.len()));
        assert_eq!(tape.offsets.len(), 12, "its strings and numbers, and no key again");
        // (a row that ends too near the end of the bytes is left to the states, and nothing of it stays)
        let (elements, bytes) = (tape.elements.len(), tape.bytes.len());
        assert_eq!(tape.plain_row(row, 0), None);
        assert_eq!((tape.elements.len(), tape.bytes.len(), tape.offsets.len()), (elements, bytes, 12));
    }

    #[test]
    fn marks_and_figures_are_found_the_same_way_on_every_processor() {
        let mut seed = Seed(3);
        for _ in 0..5000 {
            let part: [u8; STEP] = std::array::from_fn(|_| b"ab\"\\0123456789./-+,\x00\x21\x23\x5b\x5d\x80\xa2\xff"[seed.below(27)]);
            let first = part.iter().position(|b| matches!(b, b'"' | b'\\')).unwrap_or(STEP);
            let expected = (first, part[..first].is_ascii());
            assert_eq!(marks(&part), expected, "{part:?}");
            assert_eq!(marks_in_a_word(&part), expected, "{part:?}");
            assert_eq!(figures(&part), figures_one_by_one(&part), "{part:?}");
        }
    }
}
