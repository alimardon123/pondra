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
// Added for Pondra: https://github.com/alimardon123/pondra, ADR-158.

//! Splits whole records into their fields, many bytes at a time: the marks (delimiter, quote and line ends) of 64 bytes are
//! found at once, and only they are looked at. A record that has another number of fields, isn't whole yet or has bytes
//! after a field's closing quote is left to `csv_core`, from where it starts.

use arrow_schema::ArrowError;

/// Where a field is in its records' data
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Span {
    pub start: u32,
    pub end: u32,
}

/// The marks of a format: a record ends at `\n`, `\r` or both, and an empty line is no record
#[derive(Debug, Clone, Copy)]
pub struct Plain {
    delimiter: u8,
    quote: u8,
}

impl Plain {
    /// Marks that are ASCII and differ from each other and from the line ends
    pub fn new(delimiter: u8, quote: u8) -> Self {
        Self { delimiter, quote }
    }
}

/// A quote that doubles the one before it, inside a quoted field
#[derive(Debug, Clone, Copy)]
pub struct Double {
    /// Which of the spans it is in
    span: usize,
    at: u32,
}

/// Takes the `doubled` quotes out of their fields, in their places in `data`
pub fn undouble(doubled: &mut Vec<Double>, data: &mut [u8], spans: &mut [Span]) {
    for doubles in doubled.chunk_by(|a, b| a.span == b.span) {
        let span = &mut spans[doubles[0].span];
        let end = span.end as usize;
        let mut to = doubles[0].at as usize;
        for (i, double) in doubles.iter().enumerate() {
            let from = double.at as usize + 1;
            let until = doubles.get(i + 1).map_or(end, |next| next.at as usize);
            data.copy_within(from..until, to);
            to += until - from;
        }
        // (what is left over is in no field, but `data` stays text)
        data[to..end].fill(b' ');
        span.end = to as u32;
    }
    doubled.clear();
}

fn too_long(_: std::num::TryFromIntError) -> ArrowError {
    ArrowError::CsvError("a batch of CSV records is over 4 GB".to_string())
}

/// Keeps the fields of a record that `csv_core` read: their `ends`, from where the record's data `start`s
pub fn keep(ends: &[usize], start: usize, spans: &mut Vec<Span>) -> Result<(), ArrowError> {
    let place = |at: usize| u32::try_from(start + at).map_err(too_long);
    let mut from = place(0)?;
    for end in ends {
        let end = place(*end)?;
        spans.push(Span { start: from, end });
        from = end;
    }
    Ok(())
}

/// What `records` read
pub struct Read {
    pub records: usize,
    /// How much of the input they take
    pub bytes: usize,
}

/// Splits the first whole records of `input`, at most `most` of `columns` fields each, whose data will be kept from
/// `base` on. `doubled` gets the quotes to take out of them there (`undouble`)
pub fn records(
    plain: Plain,
    input: &[u8],
    most: usize,
    columns: usize,
    base: usize,
    spans: &mut Vec<Span>,
    doubled: &mut Vec<Double>,
) -> Read {
    let mut read = Read {
        records: 0,
        bytes: 0,
    };
    if columns == 0 {
        return read;
    }
    // (past 4 GB of a batch, `keep` tells)
    let input = &input[..input.len().min((u32::MAX as usize).saturating_sub(base))];
    let base = base as u32;
    let mut marks = Marks::new(plain, input);
    // Where the field being read starts, and how many its record has before it
    let (mut start, mut fields) = (0, 0);
    let whole = spans.len();
    while read.records < most {
        let Some(mut at) = marks.next() else { break };
        let (mut from, mut to) = (start, at);
        if input[at] == plain.quote {
            if at != start {
                continue; // (inside a field that no quote starts, a quote is one of its characters)
            }
            let double = |at: usize| Double {
                span: spans.len(),
                at: base + at as u32,
            };
            let Some((close, after)) = marks.quoted(|at| doubled.push(double(at))) else {
                break;
            };
            (from, to, at) = (start + 1, close, after);
        }
        start = at + 1;
        let ends = input[at] != plain.delimiter;
        if ends && fields == 0 && at == read.bytes {
            read.bytes = start; // (an empty line)
            continue;
        }
        fields += 1;
        if ends != (fields == columns) {
            break;
        }
        spans.push(Span {
            start: base + from as u32,
            end: base + to as u32,
        });
        if ends {
            read = Read {
                records: read.records + 1,
                bytes: start,
            };
            fields = 0;
        }
    }
    spans.truncate(whole + read.records * columns);
    while doubled.last().is_some_and(|d| d.span >= spans.len()) {
        doubled.pop();
    }
    read
}

/// The places of `input`'s marks, in order
struct Marks<'a> {
    plain: Plain,
    input: &'a [u8],
    /// Where the 64 bytes after those `found` is of start
    next: usize,
    /// The marks not given yet of the 64 bytes before `next`, one bit each
    found: u64,
}

impl<'a> Marks<'a> {
    /// After a quote that starts a field: where the one that closes it is, and the mark right after that. `double` gets
    /// each quote between the two that doubles the one before it
    #[inline(always)]
    fn quoted(&mut self, mut double: impl FnMut(usize)) -> Option<(usize, usize)> {
        loop {
            let (input, quote) = (self.input, self.plain.quote);
            let close = self.find(|at| input[*at] == quote)?;
            let after = self.next().filter(|at| *at == close + 1)?;
            if input[after] != quote {
                return Some((close, after));
            }
            double(after);
        }
    }

    fn new(plain: Plain, input: &'a [u8]) -> Self {
        Self {
            plain,
            input,
            next: 0,
            found: 0,
        }
    }
}

impl Iterator for Marks<'_> {
    type Item = usize;

    #[inline(always)]
    fn next(&mut self) -> Option<usize> {
        while self.found == 0 {
            let rest = &self.input[self.next.min(self.input.len())..];
            if rest.is_empty() {
                return None;
            }
            self.found = match rest.first_chunk::<64>() {
                Some(block) => marks(self.plain, block),
                None => {
                    let mut block = [0; 64];
                    block[..rest.len()].copy_from_slice(rest);
                    marks(self.plain, &block) & ((1 << rest.len()) - 1)
                }
            };
            self.next += 64;
        }
        let at = self.next - 64 + self.found.trailing_zeros() as usize;
        self.found &= self.found - 1;
        Some(at)
    }
}

/// Which of 64 bytes are marks, the first in the lowest bit
#[cfg(target_arch = "x86_64")]
#[inline(always)]
fn marks(plain: Plain, block: &[u8; 64]) -> u64 {
    use std::arch::x86_64::*;
    let mut found = 0;
    for (i, part) in block.chunks_exact(16).enumerate() {
        // SAFETY: SSE2 is part of every x86-64, and `part` is 16 bytes, read with no alignment asked
        let bits = unsafe {
            let part = _mm_loadu_si128(part.as_ptr().cast());
            let is = |mark: u8| _mm_cmpeq_epi8(part, _mm_set1_epi8(mark as i8));
            let any = _mm_or_si128(
                _mm_or_si128(is(plain.delimiter), is(plain.quote)),
                _mm_or_si128(is(b'\n'), is(b'\r')),
            );
            _mm_movemask_epi8(any) as u32 as u64
        };
        found |= bits << (16 * i);
    }
    found
}

/// Which of 64 bytes are marks, the first in the lowest bit: eight bytes at a time, on every other processor
#[cfg(not(target_arch = "x86_64"))]
#[inline(always)]
fn marks(plain: Plain, block: &[u8; 64]) -> u64 {
    marks_in_words(plain, block)
}

#[cfg(any(test, not(target_arch = "x86_64")))]
#[inline(always)]
fn marks_in_words(plain: Plain, block: &[u8; 64]) -> u64 {
    const LOW: u64 = 0x7f7f_7f7f_7f7f_7f7f;
    const EACH: u64 = 0x0101_0101_0101_0101;
    // (the high bit of each byte that is zero, exactly: the sum carries into no other byte)
    let zeros = |word: u64| !(((word & LOW) + LOW) | word | LOW);
    let mut found = 0;
    for (i, part) in block.chunks_exact(8).enumerate() {
        let word = u64::from_le_bytes(part.try_into().expect("8 bytes"));
        let is = |mark: u8| zeros(word ^ (EACH * mark as u64));
        let any = is(plain.delimiter) | is(plain.quote) | is(b'\n') | is(b'\r');
        // (the eight high bits, side by side)
        let bits = (any >> 7).wrapping_mul(0x0102_0408_1020_4080) >> 56;
        found |= bits << (8 * i);
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn marks_are_found_the_same_way_by_words() {
        let plain = Plain::new(b';', b'"');
        let mut seed = 7u64;
        for _ in 0..2000 {
            let block: [u8; 64] = std::array::from_fn(|_| {
                seed = seed
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                b";\"\n\rab\x00\xff\x3a\x8a\x80\x7f"[(seed >> 33) as usize % 12]
            });
            let one_by_one = (0..64)
                .filter(|i| b";\"\n\r".contains(&block[*i]))
                .fold(0u64, |m, i| m | 1 << i);
            assert_eq!(marks(plain, &block), one_by_one);
            assert_eq!(marks_in_words(plain, &block), one_by_one);
        }
    }
}
