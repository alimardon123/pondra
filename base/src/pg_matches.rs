//! Postgres's regular expression functions over whole columns (`regexp.c`): `regexp_like`, `regexp_match`, `regexp_count`,
//! `regexp_instr`, `regexp_substr`, `regexp_replace` and `regexp_split_to_array`, and `pondra_regexp_matches`, the groups of
//! every match (`regexp_matches` gives them as rows). Patterns are Postgres's, translated to the `regex` crate's syntax by
//! `pg_patterns` where each is compiled. Flags are read left to right as `parse_re_flags` reads them: the last of `i` and `c`, and the last of
//! `s`, `n`, `m`, `p` and `w`, wins. Positions count characters from 1. An empty match counts, also right after another, and
//! after one the search steps a character on, so `regexp_replace('a b', ' *', '-', 'g')` is `-a--b-`. A `start` is where the
//! search begins: `^` and `\b` still see the whole text. Each (pattern, flags) is compiled once per call.
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanBuilder, Int32Builder, ListBuilder, StringArray, StringBuilder};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Int64Type};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{ScalarUDF, Signature, TypeSignature, Volatility};
use regex::{Regex, RegexBuilder};
use std::collections::HashMap;
use std::sync::Arc;

use crate::codes::refused;
use crate::columnar;
use crate::pg_patterns;
use crate::pg_steps::{Groups, Pattern};

/// `regexp_like`, `regexp_match`, `regexp_count`, `regexp_instr`, `regexp_substr`, `regexp_replace`, `regexp_split_to_array` and
/// `pondra_regexp_matches`, as Postgres answers them.
pub fn functions() -> Vec<ScalarUDF> {
    vec![
        regexp_like(),
        columnar::function("regexp_match", args(2, 3), returns_list_text, matched),
        columnar::function("pondra_regexp_matches", args(2, 3), returns_list_list_text, all_matches),
        columnar::function("regexp_count", args(2, 4), returns_int, count),
        columnar::function("regexp_instr", args(2, 7), returns_int, instr),
        columnar::function("regexp_substr", args(2, 6), returns_text, substr),
        columnar::function("regexp_replace", args(3, 6), returns_text, replace),
        columnar::function("regexp_split_to_array", args(2, 3), returns_list_text, split),
    ]
}

/// `regexp_like`, on its own: the analyzer writes `s ~ p` over a pattern that is not a literal as this call (`pg_regex`).
pub fn regexp_like() -> ScalarUDF {
    columnar::function("regexp_like", args(2, 3), returns_bool, like)
}

/// Whether `f` is this module's `regexp_like` (`regexp_like()`), and not another function of the name.
pub fn is_regexp_like(f: &ScalarUDF) -> bool { columnar::name_of(f) == Some("regexp_like") }

fn args(lo: usize, hi: usize) -> Signature {
    Signature::one_of((lo..=hi).map(TypeSignature::Any).collect(), Volatility::Immutable)
}
fn returns_bool(_: &[DataType]) -> DataType { DataType::Boolean }
fn returns_int(_: &[DataType]) -> DataType { DataType::Int32 }
fn returns_text(_: &[DataType]) -> DataType { DataType::Utf8 }
fn returns_list_text(_: &[DataType]) -> DataType { DataType::new_list(DataType::Utf8, true) }
fn returns_list_list_text(_: &[DataType]) -> DataType { DataType::new_list(DataType::new_list(DataType::Utf8, true), true) }

fn no_global(name: &str) -> DataFusionError { refused("22023", format!("{name}() does not support the \"global\" option")) }

/// The flags of a call, as `parse_re_flags` reads them. `b` and `e` (Postgres's BRE and ERE) are read as nothing here.
#[derive(Clone, Copy)]
struct Flags {
    icase: bool,
    newline: Newline,
    expanded: bool,
    literal: bool,
    glob: bool,
}

/// What a newline does: `.` matches it and `^ $` are the text's ends (the default, `s`); `.` stops at it and `^ $` are at
/// its lines (`n`, `m`); only `.` stops at it (`p`); only `^ $` are at its lines (`w`).
#[derive(Clone, Copy, PartialEq, Eq)]
enum Newline {
    Text,
    Lines,
    DotStops,
    Anchors,
}

fn parse(flags: &str) -> Result<Flags> {
    let mut f = Flags { icase: false, newline: Newline::Text, expanded: false, literal: false, glob: false };
    for c in flags.chars() {
        match c {
            'i' => f.icase = true,
            'c' => f.icase = false,
            'n' | 'm' => f.newline = Newline::Lines,
            'p' => f.newline = Newline::DotStops,
            'w' => f.newline = Newline::Anchors,
            's' => f.newline = Newline::Text,
            'x' => f.expanded = true,
            't' => f.expanded = false, // (tight: it takes `x` back, as Postgres's does)
            'q' => f.literal = true,
            'g' => f.glob = true,
            'b' | 'e' => {}
            _ => return Err(refused("22023", format!("invalid regular expression option: \"{c}\""))),
        }
    }
    Ok(f)
}

/// A regex's error in Postgres's words: its SQLSTATE, and the regex crate's reason after the message's own.
fn invalid(e: regex::Error) -> DataFusionError {
    let said = e.to_string();
    let reason = said.lines().rev().find_map(|l| l.strip_prefix("error: ")).unwrap_or("syntax error").to_string();
    refused("2201B", format!("invalid regular expression: {reason}"))
}

/// DuckDB's options of a pattern, in Postgres's letters, for the functions DuckDB alone has: there `.` stops at a line's end (Postgres's `p`) unless `s` says
/// otherwise, which `m`, `n` and `p` ask for by name, and its `l`, a literal text, is Postgres's `q`. `g` is refused as DuckDB refuses it outside regexp_replace
/// (12-06 audit L15), and so is any other letter.
pub fn duck_flags(options: &str) -> Result<String> {
    let each = options.chars().map(|o| match o {
        'i' | 'c' | 's' => Ok(o),
        'l' => Ok('q'),
        'm' | 'n' | 'p' => Ok('p'),
        'g' => Err(refused("22023", "Option 'g' (global replace) is only valid for regexp_replace")),
        other => Err(refused("22023", format!("Unrecognized Regex option {other}"))),
    });
    std::iter::once(Ok('p')).chain(each).collect()
}

/// A pattern with Postgres's `flags`, compiled as `compile` does: for the functions that find their matches themselves
/// (`pondra_substring`, `regexp_extract_all`, the splits), so one pattern reads one way in every function.
pub fn regex(pattern: &str, flags: &str) -> Result<Regex> {
    compile(pattern, parse(flags)?)
}

/// A pattern compiled as Postgres reads it.
fn compile(pattern: &str, f: Flags) -> Result<Regex> { builder(&source(pattern, f)?, f).build().map_err(invalid) }

/// The same to look for in many texts (`pg_steps`).
fn looked_for(pattern: &str, f: Flags) -> Result<Pattern> {
    let src = source(pattern, f)?;
    let (lines, dot) = newlines(f);
    let hir = regex_syntax::ParserBuilder::new().case_insensitive(f.icase).multi_line(lines).dot_matches_new_line(dot).ignore_whitespace(f.expanded).build().parse(&src);
    Pattern::new(builder(&src, f), hir.ok().as_ref()).map_err(invalid)
}

/// A pattern in the `regex` crate's words: translated by `pg_patterns` unless it is a literal (`q`), which is the crate's.
fn source(pattern: &str, f: Flags) -> Result<String> {
    // (Postgres's regex refuses a literal text that is also expanded, `q` with `x`)
    if f.literal && f.expanded {
        return Err(refused("2201B", "invalid regular expression: invalid argument to regex function"));
    }
    Ok(if f.literal { regex::escape(pattern) } else { pg_patterns::translated(pattern).unwrap_or_else(|| pattern.to_string()) })
}

/// Whether `^ $` are at a text's lines, and whether `.` is a newline too.
fn newlines(f: Flags) -> (bool, bool) { (matches!(f.newline, Newline::Lines | Newline::Anchors), matches!(f.newline, Newline::Text | Newline::Anchors)) }

fn builder(src: &str, f: Flags) -> RegexBuilder {
    let mut builder = RegexBuilder::new(src);
    let (lines, dot) = newlines(f);
    builder.case_insensitive(f.icase).multi_line(lines).dot_matches_new_line(dot).ignore_whitespace(f.expanded);
    builder
}

/// One pattern of a call.
struct Entry {
    pattern: Pattern,
    glob: bool,
}

/// The patterns of one call, by (pattern, flags): a literal pattern is compiled once for the whole column, and the last
/// one is found without a lookup.
#[derive(Default)]
struct Patterns<'a> {
    keys: HashMap<(&'a str, &'a str), usize>,
    list: Vec<Entry>,
    last: Option<(&'a str, &'a str, usize)>,
}

impl<'a> Patterns<'a> {
    fn get(&mut self, pattern: &'a str, flags: &'a str) -> Result<&mut Entry> {
        let i = match self.last {
            Some((p, f, i)) if p == pattern && f == flags => i,
            _ => {
                let i = match self.keys.get(&(pattern, flags)) {
                    Some(&i) => i,
                    None => {
                        let f = parse(flags)?;
                        self.list.push(Entry { pattern: looked_for(pattern, f)?, glob: f.glob });
                        let i = self.list.len() - 1;
                        self.keys.insert((pattern, flags), i);
                        i
                    }
                };
                self.last = Some((pattern, flags, i));
                i
            }
        };
        self.list.get_mut(i).ok_or_else(|| DataFusionError::Internal("a pattern's index".into()))
    }
}

/// The matches of `pattern` in `text` from byte `from`, as Postgres walks them. After an empty match the search steps one
/// character on, and a match right after another still counts. `each` gets each match's span, and with `groups` the
/// groups' spans; it says whether to go on.
fn walk(pattern: &mut Pattern, text: &str, from: usize, groups: bool, mut each: impl FnMut(&Groups, usize, usize) -> bool) -> Result<()> {
    let mut at = from;
    while at <= text.len() {
        let Some((s, e)) = pattern.find(text, at, groups).map_err(invalid)? else { break };
        if !each(pattern.groups(), s, e) {
            break;
        }
        at = if s < e {
            e
        } else {
            match text.get(e..).and_then(|t| t.chars().next()) {
                Some(c) => e + c.len_utf8(),
                None => break,
            }
        };
    }
    Ok(())
}

/// The `n`-th match (from 1) of `pattern` in `text` from `from`: the span of its group `sub` (0 is the whole match, and so is 1
/// where the pattern has no group), None when there is no such match, or the group took no part, or the pattern has no
/// such group.
fn nth_span(pattern: &mut Pattern, text: &str, from: usize, n: usize, sub: usize) -> Result<Option<(usize, usize)>> {
    let mut seen = 0usize;
    let mut out = None;
    walk(pattern, text, from, sub > 0, |groups, s, e| {
        seen += 1;
        if seen == n {
            out = if sub == 0 || (sub == 1 && groups.len() == 1) { Some((s, e)) } else { groups.get(sub) };
            return false;
        }
        true
    })?;
    Ok(out)
}

/// The byte where character `start` (from 1) begins; None past the text's characters plus one (where `start` is past the end).
fn from_char(text: &str, start: i32) -> Option<usize> {
    let skip = usize::try_from(start.checked_sub(1)?).ok()?;
    text.char_indices().map(|(b, _)| b).chain(std::iter::once(text.len())).nth(skip)
}

/// The position (from 1, in characters) of the byte `at` of `text`.
fn char_at(text: &str, at: usize) -> i32 {
    let before = text.get(..at).map_or(0, |t| t.chars().count());
    i32::try_from(before).unwrap_or(i32::MAX).saturating_add(1)
}

fn uz(v: i32) -> usize { usize::try_from(v).unwrap_or(0) }

/// A text argument as Utf8, whatever text or NULL type it came as.
fn texts(a: &ArrayRef) -> Result<ArrayRef> { Ok(cast(a, &DataType::Utf8)?) }

/// Whether an argument is a text, in any of the ways a column holds one.
fn text(a: &ArrayRef) -> bool { matches!(a.data_type(), DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) }

/// An integer argument as Postgres reads it: a number as it is (out of 32 bits: 22003), a text as an integer literal (22P02).
fn ints(a: &ArrayRef) -> Result<Vec<Option<i32>>> {
    let (a, wide) = if text(a) { (&cast(a, &DataType::Utf8)?, None) } else { (a, Some(cast(a, &DataType::Int64)?)) };
    let mut out = Vec::with_capacity(a.len());
    for i in 0..a.len() {
        let v = match &wide {
            Some(w) => {
                let w = w.as_primitive::<Int64Type>();
                if w.is_null(i) {
                    None
                } else {
                    Some(i32::try_from(w.value(i)).map_err(|_| refused("22003", "integer out of range"))?)
                }
            }
            None if a.is_null(i) => None,
            None => {
                let t = a.as_string::<i32>().value(i);
                match t.trim().parse::<i32>() {
                    Ok(v) => Some(v),
                    Err(e) => match e.kind() {
                        std::num::IntErrorKind::PosOverflow | std::num::IntErrorKind::NegOverflow => {
                            return Err(refused("22003", "integer out of range"));
                        }
                        _ => return Err(refused("22P02", format!("invalid input syntax for type integer: \"{t}\""))),
                    },
                }
            }
        };
        out.push(v);
    }
    Ok(out)
}

/// The text at row `i` of a column, None where it is NULL.
fn at(c: &StringArray, i: usize) -> Option<&str> {
    if c.is_null(i) { None } else { Some(c.value(i)) }
}

/// The flags at row `i`: the empty text where the call has none (`None` in the column's place), None where it is NULL.
fn flag_at(f: Option<&StringArray>, i: usize) -> Option<&str> {
    match f {
        None => Some(""),
        Some(c) => at(c, i),
    }
}

/// An optional integer argument at row `i`: `default` where the call has none, None where it is NULL.
fn int_at(c: &Option<Vec<Option<i32>>>, i: usize, default: i32) -> Option<i32> {
    match c {
        None => Some(default),
        Some(v) => v.get(i).copied().flatten(),
    }
}

fn arg(a: &[ArrayRef], k: usize) -> Result<&ArrayRef> {
    a.get(k).ok_or_else(|| DataFusionError::Internal(format!("argument {k} is missing")))
}

/// Groups of a match into a list of text: the groups (NULL for one that took no part), or the whole match when there is none.
fn push_groups(b: &mut StringBuilder, text: &str, groups: &Groups) {
    let (from, to) = if groups.len() > 1 { (1, groups.len()) } else { (0, 1) };
    for g in from..to {
        match groups.get(g).and_then(|(s, e)| text.get(s..e)) {
            Some(t) => b.append_value(t),
            None => b.append_null(),
        }
    }
}

/// `regexp_like(s, p[, flags])`.
fn like(a: &[ArrayRef], n: usize) -> Result<ArrayRef> {
    let s = texts(arg(a, 0)?)?;
    let p = texts(arg(a, 1)?)?;
    let f = a.get(2).map(texts).transpose()?;
    let (s, p) = (s.as_string::<i32>(), p.as_string::<i32>());
    let f = f.as_ref().map(|f| f.as_string::<i32>());
    let mut out = BooleanBuilder::with_capacity(n);
    let mut pats = Patterns::default();
    for i in 0..n {
        let (Some(t), Some(pat), Some(fl)) = (at(s, i), at(p, i), flag_at(f, i)) else {
            out.append_null();
            continue;
        };
        let e = pats.get(pat, fl)?;
        if e.glob {
            return Err(no_global("regexp_like"));
        }
        out.append_value(e.pattern.is_in(t).map_err(invalid)?);
    }
    Ok(Arc::new(out.finish()))
}

/// `regexp_match(s, p[, flags])`: the groups of the first match, NULL where there is none.
fn matched(a: &[ArrayRef], n: usize) -> Result<ArrayRef> {
    let s = texts(arg(a, 0)?)?;
    let p = texts(arg(a, 1)?)?;
    let f = a.get(2).map(texts).transpose()?;
    let (s, p) = (s.as_string::<i32>(), p.as_string::<i32>());
    let f = f.as_ref().map(|f| f.as_string::<i32>());
    let mut out = ListBuilder::new(StringBuilder::new());
    let mut pats = Patterns::default();
    for i in 0..n {
        let (Some(t), Some(pat), Some(fl)) = (at(s, i), at(p, i), flag_at(f, i)) else {
            out.append_null();
            continue;
        };
        let e = pats.get(pat, fl)?;
        if e.glob {
            return Err(refused("22023", "regexp_match() does not support the \"global\" option\nHINT:  Use the regexp_matches function instead."));
        }
        if e.pattern.find(t, 0, true).map_err(invalid)?.is_some() {
            push_groups(out.values(), t, e.pattern.groups());
            out.append(true);
        } else {
            out.append_null();
        }
    }
    Ok(Arc::new(out.finish()))
}

/// `pondra_regexp_matches(s, p[, flags])`: the groups of every match (`g`) or of the first, as a list of lists; `{}` for none.
fn all_matches(a: &[ArrayRef], n: usize) -> Result<ArrayRef> {
    let s = texts(arg(a, 0)?)?;
    let p = texts(arg(a, 1)?)?;
    let f = a.get(2).map(texts).transpose()?;
    let (s, p) = (s.as_string::<i32>(), p.as_string::<i32>());
    let f = f.as_ref().map(|f| f.as_string::<i32>());
    let mut out = ListBuilder::new(ListBuilder::new(StringBuilder::new()));
    let mut pats = Patterns::default();
    for i in 0..n {
        let (Some(t), Some(pat), Some(fl)) = (at(s, i), at(p, i), flag_at(f, i)) else {
            out.append_null();
            continue;
        };
        let Entry { pattern, glob } = pats.get(pat, fl)?;
        walk(pattern, t, 0, true, |groups, _, _| {
            push_groups(out.values().values(), t, groups);
            out.values().append(true);
            *glob
        })?;
        out.append(true);
    }
    Ok(Arc::new(out.finish()))
}

/// `regexp_count(s, p[, start[, flags]])`.
fn count(a: &[ArrayRef], n: usize) -> Result<ArrayRef> {
    let s = texts(arg(a, 0)?)?;
    let p = texts(arg(a, 1)?)?;
    let start = a.get(2).map(ints).transpose()?;
    let f = a.get(3).map(texts).transpose()?;
    let (s, p) = (s.as_string::<i32>(), p.as_string::<i32>());
    let f = f.as_ref().map(|f| f.as_string::<i32>());
    let mut out = Int32Builder::with_capacity(n);
    let mut pats = Patterns::default();
    for i in 0..n {
        let (Some(t), Some(pat), Some(fl), Some(st)) = (at(s, i), at(p, i), flag_at(f, i), int_at(&start, i, 1)) else {
            out.append_null();
            continue;
        };
        if st < 1 {
            return Err(refused("22023", format!("invalid value for parameter \"start\": {st}")));
        }
        let e = pats.get(pat, fl)?;
        if e.glob {
            return Err(no_global("regexp_count"));
        }
        let Some(from) = from_char(t, st) else {
            out.append_value(0);
            continue;
        };
        let mut k = 0i32;
        walk(&mut e.pattern, t, from, false, |_, _, _| {
            k = k.saturating_add(1);
            true
        })?;
        out.append_value(k);
    }
    Ok(Arc::new(out.finish()))
}

/// `regexp_instr(s, p[, start[, n[, endoption[, flags[, subexpr]]]]])`: the position of the `n`-th match (or of its end, with
/// endoption 1), or of its group `subexpr`; 0 where there is none.
fn instr(a: &[ArrayRef], n: usize) -> Result<ArrayRef> {
    let s = texts(arg(a, 0)?)?;
    let p = texts(arg(a, 1)?)?;
    let start = a.get(2).map(ints).transpose()?;
    let nth = a.get(3).map(ints).transpose()?;
    let endo = a.get(4).map(ints).transpose()?;
    let f = a.get(5).map(texts).transpose()?;
    let sub = a.get(6).map(ints).transpose()?;
    let (s, p) = (s.as_string::<i32>(), p.as_string::<i32>());
    let f = f.as_ref().map(|f| f.as_string::<i32>());
    let mut out = Int32Builder::with_capacity(n);
    let mut pats = Patterns::default();
    for i in 0..n {
        let (Some(t), Some(pat), Some(fl), Some(st), Some(k), Some(en), Some(sb)) = (
            at(s, i),
            at(p, i),
            flag_at(f, i),
            int_at(&start, i, 1),
            int_at(&nth, i, 1),
            int_at(&endo, i, 0),
            int_at(&sub, i, 0),
        ) else {
            out.append_null();
            continue;
        };
        if st < 1 {
            return Err(refused("22023", format!("invalid value for parameter \"start\": {st}")));
        }
        if k < 1 {
            return Err(refused("22023", format!("invalid value for parameter \"n\": {k}")));
        }
        if en != 0 && en != 1 {
            return Err(refused("22023", format!("invalid value for parameter \"endoption\": {en}")));
        }
        if sb < 0 {
            return Err(refused("22023", format!("invalid value for parameter \"subexpr\": {sb}")));
        }
        let e = pats.get(pat, fl)?;
        if e.glob {
            return Err(no_global("regexp_instr"));
        }
        let Some(from) = from_char(t, st) else {
            out.append_value(0);
            continue;
        };
        let at_byte = nth_span(&mut e.pattern, t, from, uz(k), uz(sb))?;
        out.append_value(match at_byte {
            Some((b, z)) => char_at(t, if en == 1 { z } else { b }),
            None => 0,
        });
    }
    Ok(Arc::new(out.finish()))
}

/// `regexp_substr(s, p[, start[, n[, flags[, subexpr]]]])`: the text of the `n`-th match, or of its group `subexpr`; NULL where none.
fn substr(a: &[ArrayRef], n: usize) -> Result<ArrayRef> {
    let s = texts(arg(a, 0)?)?;
    let p = texts(arg(a, 1)?)?;
    let start = a.get(2).map(ints).transpose()?;
    let nth = a.get(3).map(ints).transpose()?;
    let f = a.get(4).map(texts).transpose()?;
    let sub = a.get(5).map(ints).transpose()?;
    let (s, p) = (s.as_string::<i32>(), p.as_string::<i32>());
    let f = f.as_ref().map(|f| f.as_string::<i32>());
    let mut out = StringBuilder::with_capacity(n, 0);
    let mut pats = Patterns::default();
    for i in 0..n {
        let (Some(t), Some(pat), Some(fl), Some(st), Some(k), Some(sb)) = (
            at(s, i),
            at(p, i),
            flag_at(f, i),
            int_at(&start, i, 1),
            int_at(&nth, i, 1),
            int_at(&sub, i, 0),
        ) else {
            out.append_null();
            continue;
        };
        if st < 1 {
            return Err(refused("22023", format!("invalid value for parameter \"start\": {st}")));
        }
        if k < 1 {
            return Err(refused("22023", format!("invalid value for parameter \"n\": {k}")));
        }
        if sb < 0 {
            return Err(refused("22023", format!("invalid value for parameter \"subexpr\": {sb}")));
        }
        let e = pats.get(pat, fl)?;
        if e.glob {
            return Err(no_global("regexp_substr"));
        }
        let found = match from_char(t, st) {
            Some(from) => nth_span(&mut e.pattern, t, from, uz(k), uz(sb))?,
            None => None,
        };
        out.append_option(found.and_then(|(b, z)| t.get(b..z)));
    }
    Ok(Arc::new(out.finish()))
}

/// One part of a replacement: text as it is, the whole match (`\&`), or a group (`\1` to `\9`).
enum Piece<'r> {
    Text(&'r str),
    Whole,
    Group(usize),
}

/// A replacement as its pieces, into `out` (a call's one buffer): `\\` is one backslash, and any other `\x` stays as it is.
fn pieces<'r>(r: &'r str, out: &mut Vec<Piece<'r>>) {
    out.clear();
    let b = r.as_bytes();
    let (mut lit, mut i) = (0usize, 0usize);
    while i < b.len() {
        if b[i] == b'\\' && i + 1 < b.len() {
            let piece = match b[i + 1] {
                b'&' => Some(Piece::Whole),
                b'\\' => r.get(i + 1..i + 2).map(Piece::Text),
                d @ b'1'..=b'9' => Some(Piece::Group(usize::from(d - b'0'))),
                _ => None,
            };
            if let Some(p) = piece {
                if let Some(t) = r.get(lit..i).filter(|t| !t.is_empty()) {
                    out.push(Piece::Text(t));
                }
                out.push(p);
                i += 2;
                lit = i;
                continue;
            }
        }
        i += 1;
    }
    if let Some(t) = r.get(lit..).filter(|t| !t.is_empty()) {
        out.push(Piece::Text(t));
    }
}

/// The replacement of one match, into `buf`: the groups' text (nothing for one that took no part or doesn't exist).
fn expand(pieces: &[Piece<'_>], text: &str, groups: &Groups, (s, e): (usize, usize), buf: &mut String) {
    for p in pieces {
        match p {
            Piece::Text(t) => buf.push_str(t),
            Piece::Whole => buf.push_str(text.get(s..e).unwrap_or("")),
            Piece::Group(g) => {
                if let Some((a, z)) = groups.get(*g) {
                    buf.push_str(text.get(a..z).unwrap_or(""));
                }
            }
        }
    }
}

/// Which matches `regexp_replace` replaces: all, or the `n`-th only.
#[derive(Clone, Copy)]
enum Mode {
    All,
    Nth(usize),
}

/// `regexp_replace(s, p, r[, flags])`, `regexp_replace(s, p, r, start[, n[, flags]])`. Without a start the first match is
/// replaced, or every one with `g`; with one, `n` is 1 when it isn't given, and 0 is every match. A text fourth argument is flags.
fn replace(a: &[ArrayRef], n: usize) -> Result<ArrayRef> {
    let s = texts(arg(a, 0)?)?;
    let p = texts(arg(a, 1)?)?;
    let r = texts(arg(a, 2)?)?;
    // (a text fourth argument is flags in the four-argument form only: in the six-argument one it is an integer literal)
    let four_text = a.len() == 4 && a.get(3).is_some_and(text);
    let (start, nth, flags) = if four_text {
        (None, None, a.get(3).map(texts).transpose()?)
    } else {
        (a.get(3).map(ints).transpose()?, a.get(4).map(ints).transpose()?, a.get(5).map(texts).transpose()?)
    };
    let (s, p, r) = (s.as_string::<i32>(), p.as_string::<i32>(), r.as_string::<i32>());
    let flags = flags.as_ref().map(|f| f.as_string::<i32>());
    let mut out = StringBuilder::with_capacity(n, 0);
    let mut pats = Patterns::default();
    let mut parts = Vec::new();
    let mut buf = String::new();
    for i in 0..n {
        let (Some(t), Some(pat), Some(rep)) = (at(s, i), at(p, i), at(r, i)) else {
            out.append_null();
            continue;
        };
        if four_text {
            if let Some(c) = flags.and_then(|f| at(f, i)).and_then(|f| f.chars().next()).filter(char::is_ascii_digit) {
                return Err(refused(
                    "22023",
                    format!(
                        "invalid regular expression option: \"{c}\"\nHINT:  If you meant to use regexp_replace() with a start parameter, \
                         cast the fourth argument to integer explicitly."
                    ),
                ));
            }
        }
        let Some(fl) = flag_at(flags, i) else {
            out.append_null();
            continue;
        };
        let st = match &start {
            None => None,
            Some(v) => match v.get(i).copied().flatten() {
                Some(x) => Some(x),
                None => {
                    out.append_null();
                    continue;
                }
            },
        };
        let k = match &nth {
            None => None,
            Some(v) => match v.get(i).copied().flatten() {
                Some(x) => Some(x),
                None => {
                    out.append_null();
                    continue;
                }
            },
        };
        if let Some(x) = st {
            if x < 1 {
                return Err(refused("22023", format!("invalid value for parameter \"start\": {x}")));
            }
        }
        if let Some(v) = k.filter(|v| *v < 0) {
            return Err(refused("22023", format!("invalid value for parameter \"n\": {v}")));
        }
        let e = pats.get(pat, fl)?;
        let mode = match st {
            None => {
                if e.glob {
                    Mode::All
                } else {
                    Mode::Nth(1)
                }
            }
            Some(_) => match k {
                None => Mode::Nth(1),
                Some(0) => Mode::All,
                Some(v) => Mode::Nth(uz(v)),
            },
        };
        let from = match st {
            Some(x) => match from_char(t, x) {
                Some(b) => b,
                None => {
                    out.append_value(t);
                    continue;
                }
            },
            None => 0,
        };
        pieces(rep, &mut parts);
        let groups = parts.iter().any(|p| matches!(p, Piece::Group(_)));
        buf.clear();
        buf.push_str(t.get(..from).unwrap_or(""));
        let mut copied = from;
        let mut seen = 0usize;
        walk(&mut e.pattern, t, from, groups, |groups, s, e| {
            seen += 1;
            let hit = match mode {
                Mode::All => true,
                Mode::Nth(m) => seen == m,
            };
            if hit {
                buf.push_str(t.get(copied..s).unwrap_or(""));
                expand(&parts, t, groups, (s, e), &mut buf);
                copied = e;
            }
            match mode {
                Mode::All => true,
                Mode::Nth(m) => seen < m,
            }
        });
        buf.push_str(t.get(copied..).unwrap_or(""));
        out.append_value(&buf);
    }
    Ok(Arc::new(out.finish()))
}

/// `regexp_split_to_array(s, p[, flags])`: the text between the matches. A match at the text's end, or one that doesn't end
/// past the one before, cuts nothing: `regexp_split_to_array('hello', 'l*')` is `{h,e,o}`.
fn split(a: &[ArrayRef], n: usize) -> Result<ArrayRef> {
    let s = texts(arg(a, 0)?)?;
    let p = texts(arg(a, 1)?)?;
    let f = a.get(2).map(texts).transpose()?;
    let (s, p) = (s.as_string::<i32>(), p.as_string::<i32>());
    let f = f.as_ref().map(|f| f.as_string::<i32>());
    let mut out = ListBuilder::new(StringBuilder::new());
    let mut pats = Patterns::default();
    for i in 0..n {
        let (Some(t), Some(pat), Some(fl)) = (at(s, i), at(p, i), flag_at(f, i)) else {
            out.append_null();
            continue;
        };
        let e = pats.get(pat, fl)?;
        if e.glob {
            return Err(no_global("regexp_split_to_array"));
        }
        let mut prev = 0usize;
        walk(&mut e.pattern, t, 0, false, |_, s_, e_| {
            if s_ < t.len() && e_ > prev {
                out.values().append_value(t.get(prev..s_).unwrap_or(""));
                prev = e_;
            }
            true
        })?;
        out.values().append_value(t.get(prev..).unwrap_or(""));
        out.append(true);
    }
    Ok(Arc::new(out.finish()))
}




#[cfg(test)]
mod tests {
    use super::*;
    use crate::codes::Coded;
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{Field, FieldRef, Int32Type};
    use datafusion::common::config::ConfigOptions;
    use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs};
    use serde_json::Value;

    /// An argument of a case: a text, an integer, or NULL (as text, which the integer positions read as NULL too).
    #[derive(Clone, Copy)]
    enum A {
        T(&'static str),
        I(i64),
        N,
    }

    fn col(a: &Value) -> ArrayRef {
        match a {
            Value::String(t) => Arc::new(StringArray::from(vec![Some(t.as_str())])),
            Value::Number(n) => Arc::new(Int64Array::from(vec![n.as_i64()])),
            _ => Arc::new(StringArray::from(vec![None::<&str>])),
        }
    }

    /// Calls the function `name` over one column per argument, as the engine does (`invoke_with_args`).
    fn call(name: &str, cols: Vec<ArrayRef>) -> Result<ArrayRef> {
        let f = functions().into_iter().find(|f| f.name() == name).ok_or_else(|| DataFusionError::Internal(format!("no {name}")))?;
        let n = cols.first().map_or(0, |c| c.len());
        let types: Vec<DataType> = cols.iter().map(|c| c.data_type().clone()).collect();
        let arg_fields: Vec<FieldRef> = types.iter().enumerate().map(|(i, t)| Arc::new(Field::new(format!("a{i}"), t.clone(), true))).collect();
        let ret = f.return_type(&types)?;
        let args = ScalarFunctionArgs {
            args: cols.into_iter().map(ColumnarValue::Array).collect(),
            arg_fields,
            number_rows: n,
            return_field: Arc::new(Field::new(name, ret, true)),
            config_options: Arc::new(ConfigOptions::default()),
        };
        match f.invoke_with_args(args)? {
            ColumnarValue::Array(a) => Ok(a),
            ColumnarValue::Scalar(s) => s.to_array_of_size(n),
        }
    }

    /// Row `i` of an answer as JSON, the way Postgres's `to_json` writes it.
    fn json_at(a: &ArrayRef, i: usize) -> Value {
        if a.is_null(i) {
            return Value::Null;
        }
        match a.data_type() {
            DataType::Utf8 => Value::String(a.as_string::<i32>().value(i).to_string()),
            DataType::Boolean => Value::Bool(a.as_boolean().value(i)),
            DataType::Int32 => Value::from(a.as_primitive::<Int32Type>().value(i)),
            DataType::List(_) => {
                let items = a.as_list::<i32>().value(i);
                Value::Array((0..items.len()).map(|k| json_at(&items, k)).collect())
            }
            other => Value::String(format!("{other:?}")),
        }
    }

    /// The SQLSTATE and the words of a function's error.
    fn coded(e: &DataFusionError) -> Option<(&'static str, String)> {
        match e {
            DataFusionError::External(b) => b.downcast_ref::<Coded>().map(|c| (c.0, c.1.clone())),
            _ => None,
        }
    }

    /// Runs one case and checks it: Postgres's answer as JSON, or its error's SQLSTATE and first line of words (the regex
    /// engine's own words for 2201B differ and are not compared).
    fn check(name: &str, args: &[Value], want: &str) {
        let out = call(name, args.iter().map(col).collect());
        if let Some(rest) = want.strip_prefix("ERR ") {
            let (code, words) = rest.split_once(' ').unwrap_or((rest, ""));
            match out {
                Ok(a) => panic!("{name}{args:?}: no error, Postgres says {code} {words}; got {:?}", json_at(&a, 0)),
                Err(e) => {
                    let (got, said) = coded(&e).unwrap_or(("", e.to_string()));
                    assert_eq!(got, code, "{name}{args:?}: {said}");
                    if code != "2201B" {
                        assert_eq!(said.lines().next().unwrap_or(""), words, "{name}{args:?}");
                    }
                }
            }
        } else {
            let a = out.unwrap_or_else(|e| panic!("{name}{args:?}: {e}"));
            assert_eq!(json_at(&a, 0), serde_json::from_str::<Value>(want).unwrap_or(Value::Null), "{name}{args:?}");
        }
    }

    /// Postgres 16's answers, as `to_json` writes them, or `ERR` with its SQLSTATE and words (`psql`, one call a row).
    const CASES: &[(&str, &[A], &str)] = &[
        ("regexp_replace", &[A::T("a b"), A::T(" *"), A::T("-"), A::T("g")], "\"-a--b-\""),
        ("regexp_replace", &[A::T("abc"), A::T("x*"), A::T("-")], "\"-abc\""),
        ("regexp_replace", &[A::T("abc"), A::T("x*"), A::T("-"), A::I(1), A::I(0)], "\"-a-b-c-\""),
        ("regexp_replace", &[A::T("abcabc"), A::T("b"), A::T("-"), A::I(3), A::I(2), A::T("g")], "\"abcabc\""),
        ("regexp_replace", &[A::T("abcabc"), A::T(""), A::T("-"), A::I(7)], "\"abcabc-\""),
        ("regexp_replace", &[A::T("abab"), A::T("a"), A::T("X"), A::T("2")], "ERR 22023 invalid regular expression option: \"2\""),
        ("regexp_replace", &[A::T("abab"), A::T("a"), A::T("X"), A::I(0)], "ERR 22023 invalid value for parameter \"start\": 0"),
        ("regexp_replace", &[A::T("abab"), A::T("a"), A::T("X"), A::I(2), A::I(-1)], "ERR 22023 invalid value for parameter \"n\": -1"),
        ("regexp_replace", &[A::T("abab"), A::T("a"), A::T("X"), A::I(2), A::I(1), A::T("z")], "ERR 22023 invalid regular expression option: \"z\""),
        ("regexp_replace", &[A::T("abc"), A::T("b"), A::N], "@NULL@"),
        ("regexp_replace", &[A::T("abc"), A::T("b"), A::T("x"), A::N], "@NULL@"),
        ("regexp_replace", &[A::T("abc"), A::T("b"), A::T("x"), A::I(1), A::N], "@NULL@"),
        ("regexp_replace", &[A::T("ÄbÄb"), A::T("b"), A::T("[\\&]"), A::I(2)], "\"Ä[b]Äb\""),
        ("regexp_replace", &[A::T("a\nb\nc"), A::T("^"), A::T(">"), A::I(1), A::I(0), A::T("n")], "\">a\\n>b\\n>c\""),
        ("regexp_replace", &[A::T("a\nb"), A::T("a.b"), A::T("X")], "\"X\""),
        ("regexp_count", &[A::T("abc"), A::T("a"), A::I(0)], "ERR 22023 invalid value for parameter \"start\": 0"),
        ("regexp_count", &[A::T("abc"), A::T("a"), A::I(1), A::T("z")], "ERR 22023 invalid regular expression option: \"z\""),
        ("regexp_count", &[A::T("abc"), A::T(""), A::I(2)], "3"),
        ("regexp_count", &[A::T("x,y,,z"), A::T("x*")], "7"),
        ("regexp_count", &[A::T("aaa"), A::T("^a"), A::I(2)], "0"),
        ("regexp_count", &[A::T("ab"), A::T("a"), A::I(1), A::T("g")], "ERR 22023 regexp_count() does not support the \"global\" option"),
        ("regexp_count", &[A::T("ab"), A::T("a"), A::T("g")], "ERR 22P02 invalid input syntax for type integer: \"g\""),
        ("regexp_count", &[A::T("ÄbÄ"), A::T("Ä"), A::I(2)], "1"),
        ("regexp_count", &[A::T("a\nb"), A::T("a.b"), A::I(1), A::T("n")], "0"),
        ("regexp_count", &[A::T("ab"), A::T("b*")], "3"),
        ("regexp_instr", &[A::T("abc"), A::T("a"), A::I(0)], "ERR 22023 invalid value for parameter \"start\": 0"),
        ("regexp_instr", &[A::T("abc"), A::T("a"), A::I(1), A::I(0)], "ERR 22023 invalid value for parameter \"n\": 0"),
        ("regexp_instr", &[A::T("abc"), A::T("a"), A::I(1), A::I(1), A::I(2)], "ERR 22023 invalid value for parameter \"endoption\": 2"),
        ("regexp_instr", &[A::T("abc"), A::T("a"), A::I(1), A::I(1), A::I(0), A::T(""), A::I(-1)], "ERR 22023 invalid value for parameter \"subexpr\": -1"),
        ("regexp_instr", &[A::T("abc"), A::T("a"), A::I(1), A::I(1), A::I(0), A::T(""), A::I(2)], "0"),
        ("regexp_instr", &[A::T("abc"), A::T(""), A::I(4)], "4"),
        ("regexp_instr", &[A::T("abc"), A::T(""), A::I(1), A::I(1), A::I(1)], "1"),
        ("regexp_instr", &[A::T("ÄbÄb"), A::T("b"), A::I(1), A::I(2)], "4"),
        ("regexp_instr", &[A::T("ÄbÄb"), A::T("b"), A::I(1), A::I(1), A::I(1)], "3"),
        ("regexp_instr", &[A::T("aé日b"), A::T("日"), A::I(1), A::I(1), A::I(1)], "4"),
        ("regexp_instr", &[A::T("abc"), A::T("x*"), A::I(1), A::I(2)], "2"),
        ("regexp_instr", &[A::T("hello"), A::T("l*"), A::I(1), A::I(3)], "3"),
        ("regexp_instr", &[A::T("ab"), A::T("a"), A::I(1), A::I(1), A::I(0), A::T("g")], "ERR 22023 regexp_instr() does not support the \"global\" option"),
        ("regexp_instr", &[A::T("abcabc"), A::T("b"), A::I(3), A::I(2)], "0"),
        ("regexp_instr", &[A::T("ab"), A::T("(a)(x)?"), A::I(1), A::I(1), A::I(0), A::T(""), A::I(2)], "0"),
        ("regexp_substr", &[A::T("abc"), A::T("(a)"), A::I(1), A::I(1), A::T(""), A::I(-1)], "ERR 22023 invalid value for parameter \"subexpr\": -1"),
        ("regexp_substr", &[A::T("abc"), A::T("(a)"), A::I(1), A::I(0)], "ERR 22023 invalid value for parameter \"n\": 0"),
        ("regexp_substr", &[A::T("abc"), A::T("(a)"), A::I(1), A::I(1), A::T(""), A::I(2)], "@NULL@"),
        ("regexp_substr", &[A::T("abc"), A::T("(a)"), A::I(0)], "ERR 22023 invalid value for parameter \"start\": 0"),
        ("regexp_substr", &[A::T("abc"), A::T("a"), A::I(10)], "@NULL@"),
        ("regexp_substr", &[A::T("abc"), A::T(""), A::I(4)], "\"\""),
        ("regexp_substr", &[A::T("aaa"), A::T("^a"), A::I(2)], "@NULL@"),
        ("regexp_substr", &[A::T("abc"), A::T("c$"), A::I(1), A::I(1), A::T("n")], "\"c\""),
        ("regexp_substr", &[A::T("ab"), A::T("a"), A::I(1), A::I(1), A::T("g")], "ERR 22023 regexp_substr() does not support the \"global\" option"),
        ("regexp_substr", &[A::T("日本語"), A::T("本"), A::I(2)], "\"本\""),
        ("regexp_substr", &[A::T("a\nb"), A::T("a.b"), A::I(1), A::I(1), A::T("n")], "@NULL@"),
        ("regexp_substr", &[A::T("abab"), A::T("b"), A::I(1), A::I(2)], "\"b\""),
        ("regexp_like", &[A::T("a\nb"), A::T("a.b")], "true"),
        ("regexp_like", &[A::T("a\nb"), A::T("a.b"), A::T("n")], "false"),
        ("regexp_like", &[A::T("a\nb"), A::T("a.b"), A::T("m")], "false"),
        ("regexp_like", &[A::T("a\nb"), A::T("a.b"), A::T("p")], "false"),
        ("regexp_like", &[A::T("a\nb"), A::T("a.b"), A::T("w")], "true"),
        ("regexp_like", &[A::T("a\nb"), A::T("a.b"), A::T("s")], "true"),
        ("regexp_like", &[A::T("a\nb"), A::T("a.b"), A::T("ns")], "true"),
        ("regexp_like", &[A::T("a\nb"), A::T("a.b"), A::T("np")], "false"),
        ("regexp_like", &[A::T("a\nb"), A::T("a.b"), A::T("wn")], "false"),
        ("regexp_like", &[A::T("ABC"), A::T("abc")], "false"),
        ("regexp_like", &[A::T("ABC"), A::T("abc"), A::T("i")], "true"),
        ("regexp_like", &[A::T("a.c"), A::T("a.c"), A::T("q")], "true"),
        ("regexp_like", &[A::T("abc"), A::T("a.c"), A::T("q")], "false"),
        ("regexp_like", &[A::T("A.C"), A::T("a.c"), A::T("qi")], "true"),
        ("regexp_like", &[A::T("a b"), A::T("a b"), A::T("xq")], "ERR 2201B invalid regular expression: invalid argument to regex function"),
        ("regexp_like", &[A::T("a b"), A::T("a b"), A::T("q x")], "ERR 22023 invalid regular expression option: \" \""),
        ("regexp_like", &[A::T("ab"), A::T("a b"), A::T("x")], "true"),
        ("regexp_like", &[A::T("ab"), A::T("a b"), A::T("xt")], "false"),
        ("regexp_like", &[A::T("aa"), A::T("a+"), A::T("gg")], "ERR 22023 regexp_like() does not support the \"global\" option"),
        ("regexp_like", &[A::T("aa"), A::T("a+"), A::T("gz")], "ERR 22023 invalid regular expression option: \"z\""),
        ("regexp_like", &[A::T("aa"), A::T("a"), A::T("")], "true"),
        ("regexp_like", &[A::T("aa"), A::T("a"), A::T("ii")], "true"),
        ("regexp_like", &[A::T("aa"), A::N, A::T("z")], "@NULL@"),
        ("regexp_like", &[A::T("a"), A::T("(")], "ERR 2201B invalid regular expression: parentheses () not balanced"),
        ("regexp_like", &[A::T("a"), A::T("(?i)A")], "true"),
        ("regexp_like", &[A::T("a\nb"), A::T("a.b"), A::T("x#")], "ERR 22023 invalid regular expression option: \"#\""),
        ("regexp_match", &[A::T("ab"), A::T("(a)(x)?(b)")], "[\"a\",null,\"b\"]"),
        ("regexp_match", &[A::T("ab"), A::T("a"), A::T("g")], "ERR 22023 regexp_match() does not support the \"global\" option"),
        ("regexp_match", &[A::T("aa"), A::T("a"), A::T("g")], "ERR 22023 regexp_match() does not support the \"global\" option"),
        ("regexp_match", &[A::T("ab"), A::T("(a)(b)"), A::T("i")], "[\"a\",\"b\"]"),
        ("regexp_match", &[A::T("ABc"), A::T("(b)c"), A::T("i")], "[\"B\"]"),
        ("regexp_match", &[A::T("日本"), A::T("(日)(本)")], "[\"日\",\"本\"]"),
        ("regexp_match", &[A::T("a\nb"), A::T("a.b"), A::T("n")], "@NULL@"),
        ("regexp_match", &[A::T(""), A::T("x*")], "[\"\"]"),
        ("regexp_match", &[A::N, A::T("a")], "@NULL@"),
        ("regexp_match", &[A::T("abc"), A::T("a"), A::T("z")], "ERR 22023 invalid regular expression option: \"z\""),
        ("regexp_match", &[A::T("aaa"), A::T("a*?")], "[\"\"]"),
        ("pondra_regexp_matches", &[A::T("ab"), A::T("(a)(x)?b"), A::T("g")], "[[\"a\",null]]"),
        ("pondra_regexp_matches", &[A::T("aaa"), A::T("a"), A::T("g")], "[[\"a\"], \n [\"a\"], \n [\"a\"]]"),
        ("pondra_regexp_matches", &[A::T("aaa"), A::T("a")], "[[\"a\"]]"),
        ("pondra_regexp_matches", &[A::T("xyz"), A::T("a"), A::T("g")], "[]"),
        ("pondra_regexp_matches", &[A::T("xyz"), A::T("a")], "[]"),
        ("pondra_regexp_matches", &[A::T("a b"), A::T(" *"), A::T("g")], "[[\"\"], \n [\" \"], \n [\"\"], \n [\"\"]]"),
        ("pondra_regexp_matches", &[A::T("ab"), A::T("(a)(b)"), A::T("z")], "ERR 22023 invalid regular expression option: \"z\""),
        ("pondra_regexp_matches", &[A::T("日本語 テ"), A::T("(\\w)"), A::T("g")], "[[\"日\"], \n [\"本\"], \n [\"語\"], \n [\"テ\"]]"),
        ("regexp_split_to_array", &[A::T("hello"), A::T("l*")], "[\"h\",\"e\",\"o\"]"),
        ("regexp_split_to_array", &[A::T(""), A::T("")], "[\"\"]"),
        ("regexp_split_to_array", &[A::T(""), A::T("x")], "[\"\"]"),
        ("regexp_split_to_array", &[A::T("abc"), A::T("")], "[\"a\",\"b\",\"c\"]"),
        ("regexp_split_to_array", &[A::T("ab"), A::T("b*")], "[\"a\",\"\"]"),
        ("regexp_split_to_array", &[A::T("日本語"), A::T("本")], "[\"日\",\"語\"]"),
        ("regexp_split_to_array", &[A::T("a\nb"), A::T("a.b")], "[\"\",\"\"]"),
        ("regexp_split_to_array", &[A::T("a\nb"), A::T("a.b"), A::T("n")], "[\"a\\nb\"]"),
        ("regexp_split_to_array", &[A::T("abc"), A::T("b"), A::T("g")], "ERR 22023 regexp_split_to_array() does not support the \"global\" option"),
        ("regexp_split_to_array", &[A::T("xAx"), A::T("a"), A::T("i")], "[\"x\",\"x\"]"),
        ("regexp_split_to_array", &[A::N, A::T(",")], "@NULL@"),
        ("regexp_count", &[A::T("abc"), A::T("a"), A::I(2147483647)], "0"),
        ("regexp_replace", &[A::T(""), A::T(""), A::T("-"), A::I(1), A::I(1)], "\"-\""),
        ("regexp_instr", &[A::T(""), A::T(""), A::I(1), A::I(1), A::I(1)], "1"),
        ("regexp_count", &[A::T(""), A::T(""), A::I(1)], "1"),
        ("regexp_count", &[A::T(""), A::T("x"), A::I(2)], "0"),
        ("regexp_substr", &[A::T(""), A::T(""), A::I(1), A::I(2)], "@NULL@"),
        ("regexp_match", &[A::T(""), A::T("")], "[\"\"]"),
        ("regexp_match", &[A::T("abc"), A::T("(a)"), A::T("q")], "@NULL@"),
        ("regexp_like", &[A::T("abc"), A::T("b"), A::N], "@NULL@"),
        ("regexp_instr", &[A::T("abc"), A::T("b"), A::I(1), A::I(1), A::I(0), A::N, A::I(0)], "@NULL@"),
        ("regexp_substr", &[A::T("abc"), A::T("b"), A::N], "@NULL@"),
        ("regexp_count", &[A::T("abc"), A::T("b"), A::N], "@NULL@"),
        ("pondra_regexp_matches", &[A::T(""), A::T(""), A::T("g")], "[[\"\"]]"),
        ("regexp_replace", &[A::T("日本語"), A::T(""), A::T("-"), A::T("g")], "\"-日-本-語-\""),
        ("regexp_instr", &[A::T("日本語テキスト"), A::T("テ"), A::I(1), A::I(1)], "4"),
        ("regexp_substr", &[A::T("aé日b"), A::T("é."), A::I(1), A::I(1)], "\"é日\""),
        ("regexp_split_to_array", &[A::T("日,本,,語"), A::T(",")], "[\"日\",\"本\",\"\",\"語\"]"),
        ("regexp_like", &[A::T(""), A::T("^$")], "true"),
        ("regexp_replace", &[A::T("a\nb"), A::T("$"), A::T("!"), A::T("g")], "\"a\\nb!\""),
        ("regexp_substr", &[A::T("ab"), A::T("a"), A::I(1), A::I(1), A::T("x"), A::I(0)], "\"a\""),
        ("regexp_instr", &[A::T("abc"), A::T("c"), A::I(1), A::I(1), A::I(1)], "4"),
    ];

    #[test]
    fn postgres_answers_for_each_function() {
        for (name, args, want) in CASES {
            let args: Vec<Value> = args
                .iter()
                .map(|a| match a {
                    A::T(t) => Value::String(t.to_string()),
                    A::I(i) => Value::from(*i),
                    A::N => Value::Null,
                })
                .collect();
            check(name, &args, want);
        }
    }

    /// Every answer of a function over a column of rows is the answer for each row alone, and zero rows answer an empty
    /// column of the type the function returns.
    #[test]
    fn rows_are_answered_one_by_one_and_no_rows_are_empty() {
        let texts: ArrayRef = Arc::new(StringArray::from(vec![Some("a b"), None, Some(""), Some("日本")]));
        let same = |v: &str| -> ArrayRef { Arc::new(StringArray::from(vec![Some(v); 4])) };
        let a = call("regexp_replace", vec![texts, same(" *"), same("-"), same("g")]).unwrap_or_else(|e| panic!("{e}"));
        assert_eq!((0..4).map(|i| json_at(&a, i)).collect::<Vec<_>>(), [Value::from("-a--b-"), Value::Null, Value::from("-"), Value::from("-日-本-")]);
        // (the flags a column's own, held as a table holds a text: they are no number of where to start)
        let flags = [Some("g"), Some("i"), None, Some("")];
        let views: ArrayRef = Arc::new(datafusion::arrow::array::StringViewArray::from(flags.to_vec()));
        let large: ArrayRef = Arc::new(datafusion::arrow::array::LargeStringArray::from(flags.to_vec()));
        for f in [views, large] {
            let a = call("regexp_replace", vec![same("abab"), same("a"), same("x"), f]).unwrap_or_else(|e| panic!("{e}"));
            assert_eq!((0..4).map(|i| json_at(&a, i)).collect::<Vec<_>>(), [Value::from("xbxb"), Value::from("xbab"), Value::Null, Value::from("xbab")]);
        }
        let empty: ArrayRef = Arc::new(StringArray::from(Vec::<Option<&str>>::new()));
        for name in ["regexp_like", "regexp_match", "pondra_regexp_matches", "regexp_count", "regexp_instr", "regexp_substr", "regexp_replace", "regexp_split_to_array"] {
            let out = call(name, vec![empty.clone(), empty.clone(), empty.clone()]).unwrap_or_else(|e| panic!("{name}: {e}"));
            assert_eq!(out.len(), 0, "{name}");
        }
    }

    /// DuckDB's options in Postgres's letters: `.` stops at a line's end unless the last word on it is `s`.
    #[test]
    fn duckdb_s_options_are_postgres_s_flags() {
        for (options, flags) in [("", "p"), ("i", "pi"), ("s", "ps"), ("sm", "psp"), ("cl", "pcq")] {
            assert_eq!(duck_flags(options).unwrap(), flags);
        }
        assert!(duck_flags("g").is_err() && duck_flags("e").is_err());
        for (options, whole) in [("", false), ("s", true), ("sn", false)] {
            assert_eq!(regex("^a.b$", &duck_flags(options).unwrap()).unwrap().is_match("a\nb"), whole, "{options}");
        }
    }

    /// A NULL argument answers NULL before any other is read, so a bad flag or pattern beside one is no error.
    #[test]
    fn a_null_argument_is_null_and_not_an_error() {
        assert_eq!(json_at(&call("regexp_like", vec![Arc::new(StringArray::from(vec![None::<&str>])), Arc::new(StringArray::from(vec![Some("(")]))]).unwrap_or_else(|e| panic!("{e}")), 0), Value::Null);
        assert_eq!(json_at(&call("regexp_count", vec![Arc::new(StringArray::from(vec![Some("a")])), Arc::new(StringArray::from(vec![Some("a")])), Arc::new(Int64Array::from(vec![None::<i64>]))]).unwrap_or_else(|e| panic!("{e}")), 0), Value::Null);
    }

    /// The comparison with Postgres: a file of calls and Postgres 16's answers, written by a script of the author's (outside
    /// the repo). Each row is run; a row with no note must agree, and a row with one (a known difference: BRE and ERE, the
    /// longest alternative, an escape the engine rewrites, `[^x]` at a newline) is only listed. Skipped unless
    /// `PONDRA_MATCHES_CASES` names the file.
    #[test]
    fn the_comparison_with_postgres_agrees() {
        let Ok(path) = std::env::var("PONDRA_MATCHES_CASES") else {
            eprintln!("PONDRA_MATCHES_CASES is not set: the comparison with Postgres is not run");
            return;
        };
        let text = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{path}: {e}"));
        let (mut ran, mut bad, mut known) = (0usize, Vec::new(), Vec::new());
        for line in text.lines().skip(1) {
            // (the arguments are JSON, written as they are; the answer and its words are escaped)
            let c: Vec<&str> = line.split('\t').collect();
            if c.len() < 6 {
                continue;
            }
            let note = c.get(7).copied().unwrap_or("");
            let (name, ok) = (c[0], c[3] == "1");
            let (value, words) = (unescape(c[4]), unescape(c[5]));
            let args: Vec<Value> = serde_json::from_str(c[1]).unwrap_or_default();
            let cols: Vec<ArrayRef> = args.iter().map(col).collect();
            let out = call(name, cols);
            ran += 1;
            let mismatch = match (ok, out) {
                (true, Ok(a)) => {
                    let want: Value = serde_json::from_str(&value).unwrap_or(Value::Null);
                    (json_at(&a, 0) != want).then(|| format!("got {}, Postgres {value}", json_at(&a, 0)))
                }
                (true, Err(e)) => Some(format!("error {}, Postgres {value}", e)),
                (false, Ok(a)) => Some(format!("no error, Postgres {value} {words}; got {}", json_at(&a, 0))),
                (false, Err(e)) => match coded(&e) {
                    Some((code, said)) => (code != value.as_str() || (code != "2201B" && said.lines().next().unwrap_or("") != words.as_str()))
                        .then(|| format!("{code} {said}, Postgres {value} {words}")),
                    None => Some(format!("error {e}, Postgres {value} {words}")),
                },
            };
            if let Some(m) = mismatch {
                if note.is_empty() {
                    bad.push(format!("{name} {args:?}: {m}"));
                } else {
                    known.push(format!("{name} {args:?}: {m}"));
                }
            }
        }
        eprintln!("{ran} cases from {path}: {} differ, {} known differences", bad.len(), known.len());
        for b in known.iter().chain(bad.iter()).take(80) {
            eprintln!("  {b}");
        }
        assert!(bad.is_empty(), "{} of {ran} differ from Postgres", bad.len());
    }

    /// Undoes the file's escapes (a backslash, a tab, a newline).
    fn unescape(s: &str) -> String {
        let mut out = String::with_capacity(s.len());
        let mut it = s.chars();
        while let Some(c) = it.next() {
            if c != '\\' {
                out.push(c);
                continue;
            }
            match it.next() {
                Some('n') => out.push('\n'),
                Some('t') => out.push('\t'),
                Some(other) => out.push(other),
                None => out.push('\\'),
            }
        }
        out
    }
}
