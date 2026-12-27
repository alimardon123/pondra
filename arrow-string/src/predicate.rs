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
// Changed for Pondra: https://github.com/alimardon123/pondra, ADR-179.

use arrow_array::{Array, ArrayAccessor, BooleanArray, StringViewArray};
use arrow_buffer::BooleanBuffer;
use arrow_schema::ArrowError;
use memchr::arch::all::packedpair::Pair;
use memchr::memchr3;
use memchr::memmem::Finder;
use regex::{Regex, RegexBuilder};
use std::iter::zip;

/// A string based predicate
#[cfg_attr(target_arch = "x86_64", expect(clippy::large_enum_variant))]
pub(crate) enum Predicate<'a> {
    Eq(&'a str),
    Contains(Finder<'a>),
    StartsWith(&'a str),
    EndsWith(&'a str),

    /// Equality ignoring ASCII case
    IEqAscii(&'a str),
    /// Starts with ignoring ASCII case
    IStartsWithAscii(&'a str),
    /// Ends with ignoring ASCII case
    IEndsWithAscii(&'a str),

    /// Any other pattern of `%` and plain text
    Texts(Texts),

    Regex(Regex),
}

impl<'a> Predicate<'a> {
    /// Create a predicate for the given like pattern
    pub(crate) fn like(pattern: &'a str) -> Result<Self, ArrowError> {
        if !contains_like_pattern(pattern) {
            Ok(Self::Eq(pattern))
        } else if pattern.ends_with('%') && !contains_like_pattern(&pattern[..pattern.len() - 1]) {
            Ok(Self::StartsWith(&pattern[..pattern.len() - 1]))
        } else if pattern.starts_with('%') && !contains_like_pattern(&pattern[1..]) {
            Ok(Self::EndsWith(&pattern[1..]))
        } else if pattern.starts_with('%')
            && pattern.ends_with('%')
            && !contains_like_pattern(&pattern[1..pattern.len() - 1])
        {
            Ok(Self::contains(&pattern[1..pattern.len() - 1]))
        } else if let Some(texts) = Texts::of(pattern, false) {
            Ok(Self::Texts(texts))
        } else {
            Ok(Self::Regex(regex_like(pattern, false)?))
        }
    }

    pub(crate) fn contains(needle: &'a str) -> Self {
        Self::Contains(Finder::new(needle.as_bytes()))
    }

    /// Create a predicate for the given ilike pattern; `is_ascii` says whether every haystack is ASCII, and is asked only
    /// where that changes the answer
    pub(crate) fn ilike(
        pattern: &'a str,
        is_ascii: impl FnOnce() -> bool,
    ) -> Result<Self, ArrowError> {
        // (`\u{212a}`, the Kelvin sign, is a `k` in another case and `\u{17f}`, the long s, an `s`: no other letter past
        // ASCII is one of ASCII's)
        let another_k_or_s = || {
            let mut bytes = pattern.bytes();
            bytes.any(|b| matches!(b.to_ascii_lowercase(), b'k' | b's'))
        };
        if pattern.is_ascii() && (!another_k_or_s() || is_ascii()) {
            if !contains_like_pattern(pattern) {
                return Ok(Self::IEqAscii(pattern));
            } else if pattern.ends_with('%')
                && !pattern.ends_with("\\%")
                && !contains_like_pattern(&pattern[..pattern.len() - 1])
            {
                return Ok(Self::IStartsWithAscii(&pattern[..pattern.len() - 1]));
            } else if pattern.starts_with('%') && !contains_like_pattern(&pattern[1..]) {
                return Ok(Self::IEndsWithAscii(&pattern[1..]));
            } else if let Some(texts) = Texts::of(pattern, true) {
                return Ok(Self::Texts(texts));
            }
        }
        Ok(Self::Regex(regex_like(pattern, true)?))
    }

    /// Evaluate this predicate against the given haystack
    pub(crate) fn evaluate(&self, haystack: &str) -> bool {
        match self {
            Predicate::Eq(v) => *v == haystack,
            Predicate::IEqAscii(v) => haystack.eq_ignore_ascii_case(v),
            Predicate::Contains(finder) => finder.find(haystack.as_bytes()).is_some(),
            Predicate::StartsWith(v) => starts_with(haystack, v, equals_kernel),
            Predicate::IStartsWithAscii(v) => {
                starts_with(haystack, v, equals_ignore_ascii_case_kernel)
            }
            Predicate::EndsWith(v) => ends_with(haystack, v, equals_kernel),
            Predicate::IEndsWithAscii(v) => ends_with(haystack, v, equals_ignore_ascii_case_kernel),
            Predicate::Texts(v) => v.match_in(haystack.as_bytes()),
            Predicate::Regex(v) => v.is_match(haystack),
        }
    }

    /// Evaluate this predicate against the elements of `array`
    ///
    /// If `negate` is true the result of the predicate will be negated
    #[inline(never)]
    pub(crate) fn evaluate_array<'i, T>(&self, array: T, negate: bool) -> BooleanArray
    where
        T: ArrayAccessor<Item = &'i str>,
    {
        match self {
            Predicate::Eq(v) => BooleanArray::from_unary(array, |haystack| {
                (haystack.len() == v.len() && haystack == *v) != negate
            }),
            Predicate::IEqAscii(v) => BooleanArray::from_unary(array, |haystack| {
                haystack.eq_ignore_ascii_case(v) != negate
            }),
            Predicate::Contains(finder) => BooleanArray::from_unary(array, |haystack| {
                finder.find(haystack.as_bytes()).is_some() != negate
            }),
            Predicate::StartsWith(v) => {
                if let Some(string_view_array) = array.as_any().downcast_ref::<StringViewArray>() {
                    let nulls = string_view_array.logical_nulls();
                    let values = BooleanBuffer::from(
                        string_view_array
                            .prefix_bytes_iter(v.len())
                            .map(|haystack| {
                                equals_bytes(haystack, v.as_bytes(), equals_kernel) != negate
                            })
                            .collect::<Vec<_>>(),
                    );
                    BooleanArray::new(values, nulls)
                } else {
                    BooleanArray::from_unary(array, |haystack| {
                        starts_with(haystack, v, equals_kernel) != negate
                    })
                }
            }
            Predicate::IStartsWithAscii(v) => {
                if let Some(string_view_array) = array.as_any().downcast_ref::<StringViewArray>() {
                    let nulls = string_view_array.logical_nulls();
                    let values = BooleanBuffer::from(
                        string_view_array
                            .prefix_bytes_iter(v.len())
                            .map(|haystack| {
                                equals_bytes(
                                    haystack,
                                    v.as_bytes(),
                                    equals_ignore_ascii_case_kernel,
                                ) != negate
                            })
                            .collect::<Vec<_>>(),
                    );
                    BooleanArray::new(values, nulls)
                } else {
                    BooleanArray::from_unary(array, |haystack| {
                        starts_with(haystack, v, equals_ignore_ascii_case_kernel) != negate
                    })
                }
            }
            Predicate::EndsWith(v) => {
                if let Some(string_view_array) = array.as_any().downcast_ref::<StringViewArray>() {
                    let nulls = string_view_array.logical_nulls();
                    let values = BooleanBuffer::from(
                        string_view_array
                            .suffix_bytes_iter(v.len())
                            .map(|haystack| {
                                equals_bytes(haystack, v.as_bytes(), equals_kernel) != negate
                            })
                            .collect::<Vec<_>>(),
                    );
                    BooleanArray::new(values, nulls)
                } else {
                    BooleanArray::from_unary(array, |haystack| {
                        ends_with(haystack, v, equals_kernel) != negate
                    })
                }
            }
            Predicate::IEndsWithAscii(v) => {
                if let Some(string_view_array) = array.as_any().downcast_ref::<StringViewArray>() {
                    let nulls = string_view_array.logical_nulls();
                    let values = BooleanBuffer::from(
                        string_view_array
                            .suffix_bytes_iter(v.len())
                            .map(|haystack| {
                                equals_bytes(
                                    haystack,
                                    v.as_bytes(),
                                    equals_ignore_ascii_case_kernel,
                                ) != negate
                            })
                            .collect::<Vec<_>>(),
                    );
                    BooleanArray::new(values, nulls)
                } else {
                    BooleanArray::from_unary(array, |haystack| {
                        ends_with(haystack, v, equals_ignore_ascii_case_kernel) != negate
                    })
                }
            }
            Predicate::Texts(v) => BooleanArray::from_unary(array, |haystack| {
                v.match_in(haystack.as_bytes()) != negate
            }),
            Predicate::Regex(v) => {
                BooleanArray::from_unary(array, |haystack| v.is_match(haystack) != negate)
            }
        }
    }
}

/// A pattern of `%` and plain text alone: the text before its first `%`, the texts that follow one another in between, and
/// the text after its last one. With `ignore_case` an ASCII letter is the same in either case.
///
/// A regex reads each haystack byte by byte once its first text is found, where each of these is searched for by many
/// bytes at once.
pub(crate) struct Texts {
    start: Vec<u8>,
    middle: Vec<Middle>,
    end: Vec<u8>,
    /// The pattern has no `%`: `start` is all of it
    whole: bool,
    ignore_case: bool,
}

enum Middle {
    Exact(Finder<'static>),
    IgnoreCase(IgnoreCase),
}

impl Texts {
    /// None for a pattern with a `_`, and for one whose search ignoring case could read a haystack many times over
    fn of(pattern: &str, ignore_case: bool) -> Option<Self> {
        let mut texts = vec![vec![]];
        let mut bytes = pattern.bytes().peekable();
        while let Some(b) = bytes.next() {
            match b {
                b'_' => return None,
                b'%' => texts.push(vec![]),
                // (a character past ASCII that is escaped goes on by its other bytes, which are none of these)
                b'\\' => texts.last_mut()?.push(bytes.next().unwrap_or(b'\\')),
                b => texts.last_mut()?.push(b),
            }
        }
        let start = texts.remove(0);
        let whole = texts.is_empty();
        let end = texts.pop().unwrap_or_default();
        texts.retain(|t| !t.is_empty());
        if ignore_case && texts.iter().any(|t| t.len() > IgnoreCase::LONGEST) {
            return None;
        }
        let middle = |t: Vec<u8>| match ignore_case {
            true => Middle::IgnoreCase(IgnoreCase::new(t)),
            false => Middle::Exact(Finder::new(&t).into_owned()),
        };
        Some(Self {
            start,
            middle: texts.into_iter().map(middle).collect(),
            end,
            whole,
            ignore_case,
        })
    }

    #[inline]
    fn match_in(&self, haystack: &[u8]) -> bool {
        let Some(end) = haystack.len().checked_sub(self.end.len()) else {
            return false;
        };
        if self.start.len() > end || (self.whole && self.start.len() != end) {
            return false;
        }
        let same = |a: &[u8], b: &[u8]| match self.ignore_case {
            true => equals_bytes(a, b, equals_ignore_ascii_case_kernel),
            false => equals_bytes(a, b, equals_kernel),
        };
        if !same(&haystack[..self.start.len()], &self.start) || !same(&haystack[end..], &self.end) {
            return false;
        }
        // (the first place where a text stands leaves the most room to the ones after it)
        let mut rest = &haystack[self.start.len()..end];
        for text in &self.middle {
            let found = match text {
                Middle::Exact(t) => t.find(rest).map(|at| at + t.needle().len()),
                Middle::IgnoreCase(t) => t.find(rest).map(|at| at + t.text.len()),
            };
            match found {
                Some(after) => rest = &rest[after..],
                None => return false,
            }
        }
        true
    }
}

/// An ASCII text looked for in either case: by its two rarest bytes at eight places at once, and then by all of them.
struct IgnoreCase {
    text: Vec<u8>,
    rare: [Rare; 2],
}

/// A byte of the text, eight times over: a haystack's byte `b` is it, in either case, where `b | case` is `byte`.
struct Rare {
    at: usize,
    byte: u64,
    case: u64,
}

impl IgnoreCase {
    /// A text may be compared at each place of a haystack, so its length bounds how often the haystack is read.
    const LONGEST: usize = 64;

    fn new(text: Vec<u8>) -> Self {
        let text = text.to_ascii_lowercase();
        let pair = Pair::new(&text).map_or([0, 0], |p| [p.index1(), p.index2()]);
        let rare = pair.map(|at| {
            let byte = text[usize::from(at)];
            let case = if byte.is_ascii_lowercase() { 0x20 } else { 0 };
            Rare {
                at: usize::from(at),
                byte: u64::from_ne_bytes([byte; 8]),
                case: u64::from_ne_bytes([case; 8]),
            }
        });
        Self { text, rare }
    }

    #[inline]
    fn find(&self, haystack: &[u8]) -> Option<usize> {
        let places = (haystack.len() + 1).checked_sub(self.text.len())?;
        let [one, two] = &self.rare;
        let (ones, twos) = (&haystack[one.at..][..places], &haystack[two.at..][..places]);
        let first = |a: [u8; 8], b: [u8; 8], from: usize| {
            const LOW: u64 = u64::from_ne_bytes([1; 8]);
            let a = (u64::from_le_bytes(a) | one.case) ^ one.byte;
            let b = (u64::from_le_bytes(b) | two.case) ^ two.byte;
            // (a byte that is zero in both has its high bit set here; so may one after it, which is compared for nothing)
            let mut hits = (a | b).wrapping_sub(LOW) & !(a | b) & (LOW << 7);
            while hits != 0 {
                let at = from + hits.trailing_zeros() as usize / 8;
                let there = haystack.get(at..at + self.text.len())?;
                if equals_bytes(there, &self.text, equals_ignore_ascii_case_kernel) {
                    return Some(at);
                }
                hits &= hits - 1;
            }
            None
        };
        let (many, a_rest) = ones.as_chunks::<8>();
        let (b_many, b_rest) = twos.as_chunks::<8>();
        for (i, (a, b)) in many.iter().zip(b_many).enumerate() {
            let found = first(*a, *b, i * 8);
            if found.is_some() {
                return found;
            }
        }
        // (the places after them: with others before them read again or, in a short haystack, zeros after them)
        match (ones.last_chunk::<8>(), twos.last_chunk::<8>()) {
            _ if a_rest.is_empty() => None,
            (Some(a), Some(b)) => first(*a, *b, places - 8),
            _ => {
                let (mut a, mut b) = ([0u8; 8], [0u8; 8]);
                a[..places].copy_from_slice(a_rest);
                b[..places].copy_from_slice(b_rest);
                first(a, b, 0)
            }
        }
    }
}

fn equals_bytes(lhs: &[u8], rhs: &[u8], byte_eq_kernel: impl Fn((&u8, &u8)) -> bool) -> bool {
    lhs.len() == rhs.len() && zip(lhs, rhs).all(byte_eq_kernel)
}

/// This is faster than `str::starts_with` for small strings.
/// See <https://github.com/apache/arrow-rs/issues/6107> for more details.
fn starts_with(haystack: &str, needle: &str, byte_eq_kernel: impl Fn((&u8, &u8)) -> bool) -> bool {
    if needle.len() > haystack.len() {
        false
    } else {
        zip(haystack.as_bytes(), needle.as_bytes()).all(byte_eq_kernel)
    }
}
/// This is faster than `str::ends_with` for small strings.
/// See <https://github.com/apache/arrow-rs/issues/6107> for more details.
fn ends_with(haystack: &str, needle: &str, byte_eq_kernel: impl Fn((&u8, &u8)) -> bool) -> bool {
    if needle.len() > haystack.len() {
        false
    } else {
        zip(
            haystack.as_bytes().iter().rev(),
            needle.as_bytes().iter().rev(),
        )
        .all(byte_eq_kernel)
    }
}

fn equals_kernel((n, h): (&u8, &u8)) -> bool {
    n == h
}

fn equals_ignore_ascii_case_kernel((n, h): (&u8, &u8)) -> bool {
    n.eq_ignore_ascii_case(h)
}

/// Transforms a like `pattern` to a regex compatible pattern. To achieve that, it does:
///
/// 1. Replace `LIKE` multi-character wildcards `%` => `.*` (unless they're at the start or end of the pattern,
///    where the regex is just truncated - e.g. `%foo%` => `foo` rather than `^.*foo.*$`)
/// 2. Replace `LIKE` single-character wildcards `_` => `.`
/// 3. Escape regex meta characters to match them and not be evaluated as regex special chars. e.g. `.` => `\\.`
/// 4. Replace escaped `LIKE` wildcards removing the escape characters to be able to match it as a regex. e.g. `\\%` => `%`
fn regex_like(pattern: &str, case_insensitive: bool) -> Result<Regex, ArrowError> {
    let mut result = String::with_capacity(pattern.len() * 2);
    let mut chars_iter = pattern.chars().peekable();
    match chars_iter.peek() {
        // if the pattern starts with `%`, we avoid starting the regex with a slow but meaningless `^.*`
        Some('%') => {
            chars_iter.next();
        }
        _ => result.push('^'),
    };

    while let Some(c) = chars_iter.next() {
        match c {
            '\\' => {
                match chars_iter.peek() {
                    Some(&next) => {
                        if regex_syntax::is_meta_character(next) {
                            result.push('\\');
                        }
                        result.push(next);
                        // Skipping the next char as it is already appended
                        chars_iter.next();
                    }
                    None => {
                        // Trailing backslash in the pattern. E.g. PostgreSQL and Trino treat it as an error, but e.g. Snowflake treats it as a literal backslash
                        result.push('\\');
                        result.push('\\');
                    }
                }
            }
            '%' => result.push_str(".*"),
            '_' => result.push('.'),
            c => {
                if regex_syntax::is_meta_character(c) {
                    result.push('\\');
                }
                result.push(c);
            }
        }
    }
    // instead of ending the regex with `.*$` and making it needlessly slow, we just end the regex
    if result.ends_with(".*") {
        result.pop();
        result.pop();
    } else {
        result.push('$');
    }
    RegexBuilder::new(&result)
        .case_insensitive(case_insensitive)
        .dot_matches_new_line(true)
        .build()
        .map_err(|e| {
            ArrowError::InvalidArgumentError(format!(
                "Unable to build regex from LIKE pattern: {e}"
            ))
        })
}

fn contains_like_pattern(pattern: &str) -> bool {
    memchr3(b'%', b'_', b'\\', pattern.as_bytes()).is_some()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_regex_like() {
        let test_cases = [
            // %..%
            (r"%foobar%", r"foobar"),
            // ..%..
            (r"foo%bar", r"^foo.*bar$"),
            // .._..
            (r"foo_bar", r"^foo.bar$"),
            // escaped wildcards
            (r"\%\_", r"^%_$"),
            // escaped non-wildcard
            (r"\a", r"^a$"),
            // escaped escape and wildcard
            (r"\\%", r"^\\"),
            // escaped escape and non-wildcard
            (r"\\a", r"^\\a$"),
            // regex meta character
            (r".", r"^\.$"),
            (r"$", r"^\$$"),
            (r"\\", r"^\\$"),
        ];

        for (like_pattern, expected_regexp) in test_cases {
            let r = regex_like(like_pattern, false).unwrap();
            assert_eq!(r.to_string(), expected_regexp);
        }
    }

    #[test]
    fn test_contains() {
        assert!(Predicate::contains("hay").evaluate("haystack"));
        assert!(Predicate::contains("haystack").evaluate("haystack"));
        assert!(Predicate::contains("h").evaluate("haystack"));
        assert!(Predicate::contains("k").evaluate("haystack"));
        assert!(Predicate::contains("stack").evaluate("haystack"));
        assert!(Predicate::contains("sta").evaluate("haystack"));
        assert!(Predicate::contains("stack").evaluate("hay£stack"));
        assert!(Predicate::contains("y£s").evaluate("hay£stack"));
        assert!(Predicate::contains("£").evaluate("hay£stack"));
        assert!(Predicate::contains("a").evaluate("a"));
        // not matching
        assert!(!Predicate::contains("hy").evaluate("haystack"));
        assert!(!Predicate::contains("stackx").evaluate("haystack"));
        assert!(!Predicate::contains("x").evaluate("haystack"));
        assert!(!Predicate::contains("haystack haystack").evaluate("haystack"));
    }

    #[test]
    fn test_starts_with() {
        assert!(Predicate::StartsWith("hay").evaluate("haystack"));
        assert!(Predicate::StartsWith("h£ay").evaluate("h£aystack"));
        assert!(Predicate::StartsWith("haystack").evaluate("haystack"));
        assert!(Predicate::StartsWith("ha").evaluate("haystack"));
        assert!(Predicate::StartsWith("h").evaluate("haystack"));
        assert!(Predicate::StartsWith("").evaluate("haystack"));

        assert!(!Predicate::StartsWith("stack").evaluate("haystack"));
        assert!(!Predicate::StartsWith("haystacks").evaluate("haystack"));
        assert!(!Predicate::StartsWith("HAY").evaluate("haystack"));
        assert!(!Predicate::StartsWith("h£ay").evaluate("haystack"));
        assert!(!Predicate::StartsWith("hay").evaluate("h£aystack"));
    }

    #[test]
    fn test_ends_with() {
        assert!(Predicate::EndsWith("stack").evaluate("haystack"));
        assert!(Predicate::EndsWith("st£ack").evaluate("hayst£ack"));
        assert!(Predicate::EndsWith("haystack").evaluate("haystack"));
        assert!(Predicate::EndsWith("ck").evaluate("haystack"));
        assert!(Predicate::EndsWith("k").evaluate("haystack"));
        assert!(Predicate::EndsWith("").evaluate("haystack"));

        assert!(!Predicate::EndsWith("hay").evaluate("haystack"));
        assert!(!Predicate::EndsWith("STACK").evaluate("haystack"));
        assert!(!Predicate::EndsWith("haystacks").evaluate("haystack"));
        assert!(!Predicate::EndsWith("xhaystack").evaluate("haystack"));
        assert!(!Predicate::EndsWith("st£ack").evaluate("haystack"));
        assert!(!Predicate::EndsWith("stack").evaluate("hayst£ack"));
    }

    /// A pattern of `%` and plain text matches what its regex matches, whatever stands in the text around it.
    #[test]
    fn test_texts() {
        let parts = [
            "", "a", "b", "ab", "aB", "K", "s", "é", "É", "\u{212a}", "\u{17f}", "\\", "%", "%", "_", "\\%",
            "\\_", ".", "a longer text", "aabaab",
        ];
        let (n, mut seed) = (parts.len(), 7usize);
        let mut some = |most: usize| {
            let mut text = String::new();
            for _ in 0..most {
                seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                text.push_str(parts[(seed >> 33) % n]);
            }
            text
        };
        let mut texts = 0;
        for i in 0..4000 {
            let pattern = some(1 + i % 6);
            let haystacks = [some(0), some(2), some(6), some(20), some(6).to_uppercase()];
            let ascii = haystacks.iter().all(|h| h.is_ascii());
            for ignore_case in [false, true] {
                let as_regex = regex_like(&pattern, ignore_case).unwrap();
                let predicate = match ignore_case {
                    true => Predicate::ilike(&pattern, || ascii).unwrap(),
                    false => Predicate::like(&pattern).unwrap(),
                };
                texts += usize::from(matches!(predicate, Predicate::Texts(_)));
                for h in &haystacks {
                    assert_eq!(predicate.evaluate(h), as_regex.is_match(h), "{pattern:?} {h:?}");
                }
            }
        }
        assert!(texts > 1000, "{texts} patterns were read as texts");
        let long = format!("%{}%b", "x".repeat(65));
        assert!(matches!(Predicate::ilike(&long, || true), Ok(Predicate::Regex(_))));
        assert!(matches!(Predicate::like(&long), Ok(Predicate::Texts(_))));
    }

    #[test]
    fn test_istarts_with() {
        assert!(Predicate::IStartsWithAscii("hay").evaluate("haystack"));
        assert!(Predicate::IStartsWithAscii("hay").evaluate("HAYSTACK"));
        assert!(Predicate::IStartsWithAscii("HAY").evaluate("haystack"));
        assert!(Predicate::IStartsWithAscii("HaY").evaluate("haystack"));
        assert!(Predicate::IStartsWithAscii("hay").evaluate("HaYsTaCk"));
        assert!(Predicate::IStartsWithAscii("HAY").evaluate("HaYsTaCk"));
        assert!(Predicate::IStartsWithAscii("haystack").evaluate("HaYsTaCk"));
        assert!(Predicate::IStartsWithAscii("HaYsTaCk").evaluate("HaYsTaCk"));
        assert!(Predicate::IStartsWithAscii("").evaluate("HaYsTaCk"));

        assert!(!Predicate::IStartsWithAscii("stack").evaluate("haystack"));
        assert!(!Predicate::IStartsWithAscii("haystacks").evaluate("haystack"));
        assert!(!Predicate::IStartsWithAscii("h.ay").evaluate("haystack"));
        assert!(!Predicate::IStartsWithAscii("hay").evaluate("h£aystack"));
    }

    #[test]
    fn test_iends_with() {
        assert!(Predicate::IEndsWithAscii("stack").evaluate("haystack"));
        assert!(Predicate::IEndsWithAscii("STACK").evaluate("haystack"));
        assert!(Predicate::IEndsWithAscii("StAcK").evaluate("haystack"));
        assert!(Predicate::IEndsWithAscii("stack").evaluate("HAYSTACK"));
        assert!(Predicate::IEndsWithAscii("STACK").evaluate("HAYSTACK"));
        assert!(Predicate::IEndsWithAscii("StAcK").evaluate("HAYSTACK"));
        assert!(Predicate::IEndsWithAscii("stack").evaluate("HAYsTaCk"));
        assert!(Predicate::IEndsWithAscii("STACK").evaluate("HAYsTaCk"));
        assert!(Predicate::IEndsWithAscii("StAcK").evaluate("HAYsTaCk"));
        assert!(Predicate::IEndsWithAscii("haystack").evaluate("haystack"));
        assert!(Predicate::IEndsWithAscii("HAYSTACK").evaluate("haystack"));
        assert!(Predicate::IEndsWithAscii("haystack").evaluate("HAYSTACK"));
        assert!(Predicate::IEndsWithAscii("ck").evaluate("haystack"));
        assert!(Predicate::IEndsWithAscii("cK").evaluate("haystack"));
        assert!(Predicate::IEndsWithAscii("ck").evaluate("haystacK"));
        assert!(Predicate::IEndsWithAscii("").evaluate("haystack"));

        assert!(!Predicate::IEndsWithAscii("hay").evaluate("haystack"));
        assert!(!Predicate::IEndsWithAscii("stac").evaluate("HAYSTACK"));
        assert!(!Predicate::IEndsWithAscii("haystacks").evaluate("haystack"));
        assert!(!Predicate::IEndsWithAscii("stack").evaluate("haystac£k"));
        assert!(!Predicate::IEndsWithAscii("xhaystack").evaluate("haystack"));
    }
}
