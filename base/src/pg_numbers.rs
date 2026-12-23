//! Postgres's number templates for `to_char` and `to_number`, and `to_hex`, as Postgres 16 answers them (formatting.c).
//! A template is read once into nodes. A number is laid out cell by cell: a digit cell is a digit, a blank (the leading
//! zero of a `9`), or `#` when the number is too wide; a sign goes into the blank before the first digit, or into the sign
//! slot before the number. A number stays its decimal text, so no integer or DECIMAL goes through an f64; a DOUBLE or REAL
//! is formatted by printf's rules, as Postgres formats it. `to_number` reads what the text has, at the template's
//! places (`Reading`); the digits after the point that the template has no room for are cut. And whether a float's text is past
//! its type's range (`past_range`).
use datafusion::arrow::array::{make_comparator, Array, ArrayRef, AsArray, Decimal128Array, Decimal256Array, Float32Array, Float64Array, Int32Array, StringBuilder};
use datafusion::arrow::array::Decimal128Builder;
use datafusion::arrow::compute::{cast, SortOptions};
use datafusion::arrow::datatypes::{i256, DataType, Decimal128Type, Decimal256Type, Field, FieldRef, Float32Type, Float64Type, Int32Type, Int64Type};
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::type_coercion::binary::comparison_coercion;
use datafusion::logical_expr::{ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use std::fmt::Write as _;
use std::sync::Arc;

use crate::codes::{coded, for_datafusion, refused};
use crate::order_keys;

type Res<T> = std::result::Result<T, anyhow::Error>;

/// The sign words a template may name; S is the one that goes before the number or after it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SignKind {
    S,
    Pl,
    Mi,
    Sg,
    Pr,
}

/// One pattern or piece of text of a template, in the order it is written.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Node {
    /// Text copied as it is: a letter no pattern takes, a space, a quoted char.
    Text(char),
    /// `9` or `0`; `pos` counts from the left within the integer digits, or within the digits after the point.
    Digit { zero: bool, frac: bool, pos: usize },
    /// `.` or `D`.
    Point,
    /// `,` or `G`: a group separator in the C locale.
    Group,
    /// `L`: the currency sign, a blank in the C locale.
    Blank,
    /// `B`, `C`, `SP`: nothing when formatting; reading, one char.
    Skip,
    /// A sign. `lead` is set when it comes before every digit.
    Sign { kind: SignKind, lead: bool },
    /// `FM`.
    Fill,
    /// `V`: the number is multiplied by 10 for each digit after it.
    Scale,
    /// `EEEE`.
    Exp,
    /// `RN` (upper) or `rn`.
    Roman(bool),
    /// `TH` (upper) or `th`.
    Ordinal(bool),
}

/// Which sign words a template has, and whether the sign of a lone `S` comes first.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct Signs {
    s: bool,
    s_lead: bool,
    pl: bool,
    mi: bool,
    sg: bool,
    pr: bool,
}

impl Signs {
    fn any(&self) -> bool { self.s || self.pl || self.mi || self.sg || self.pr }
    /// A sign that is written at its own place, with no sign slot before the number.
    fn no_slot(&self) -> bool { self.mi || self.sg || (self.s && !self.s_lead) }
}

impl Template {
    /// Whether the template has a `TH` or `th`.
    fn ordinal_written(&self) -> bool { self.nodes.iter().any(|n| matches!(n, Node::Ordinal(_))) }
}

/// A template, read: its nodes and what they add up to.
#[derive(Clone, Debug, PartialEq)]
pub struct Template {
    nodes: Vec<Node>,
    /// Digit positions before the point (every digit, when there is a `V`).
    int_cells: usize,
    /// Digit positions after the point.
    frac_cells: usize,
    /// The digits after a `V`: how far the number moves.
    shift: usize,
    point: bool,
    fm: bool,
    exp: bool,
    roman: bool,
    signs: Signs,
    digits: bool,
    /// The digits after the point that FM keeps when a `0` asks for them.
    zeros_kept: usize,
}

/// A template word, before its place in the template is known.
#[derive(Clone, Copy)]
enum Tok {
    Digit(bool),
    Point,
    Group,
    Blank,
    Skip,
    Sign(SignKind),
    Fill,
    Scale,
    Exp,
    Roman(bool),
    Ordinal(bool),
}

/// The words, longest first: `EEEE` before anything shorter, `SG` before `S`.
const WORDS: &[(&str, Tok)] = &[
    ("EEEE", Tok::Exp),
    ("eeee", Tok::Exp),
    ("FM", Tok::Fill),
    ("fm", Tok::Fill),
    ("TH", Tok::Ordinal(true)),
    ("th", Tok::Ordinal(false)),
    ("RN", Tok::Roman(true)),
    ("rn", Tok::Roman(false)),
    ("SP", Tok::Skip),
    ("sp", Tok::Skip),
    ("PL", Tok::Sign(SignKind::Pl)),
    ("pl", Tok::Sign(SignKind::Pl)),
    ("PR", Tok::Sign(SignKind::Pr)),
    ("pr", Tok::Sign(SignKind::Pr)),
    ("MI", Tok::Sign(SignKind::Mi)),
    ("mi", Tok::Sign(SignKind::Mi)),
    ("SG", Tok::Sign(SignKind::Sg)),
    ("sg", Tok::Sign(SignKind::Sg)),
    ("S", Tok::Sign(SignKind::S)),
    ("s", Tok::Sign(SignKind::S)),
    ("L", Tok::Blank),
    ("l", Tok::Blank),
    ("B", Tok::Skip),
    ("b", Tok::Skip),
    ("C", Tok::Skip),
    ("c", Tok::Skip),
    ("D", Tok::Point),
    ("d", Tok::Point),
    ("G", Tok::Group),
    ("g", Tok::Group),
    ("V", Tok::Scale),
    ("v", Tok::Scale),
    ("0", Tok::Digit(true)),
    ("9", Tok::Digit(false)),
    (".", Tok::Point),
    (",", Tok::Group),
];

/// The checks Postgres makes as the template is read, in the order it makes them.
#[derive(Default)]
struct Reader {
    point: bool,
    scale: bool,
    exp: bool,
    fill: bool,
    roman: bool,
    numeric: bool,
    int_pos: usize,
    frac_pos: usize,
    shift: usize,
    signs: Signs,
}

impl Reader {
    /// The node for a word, or the error Postgres gives for it where it stands.
    fn node(&mut self, tok: Tok) -> Res<Node> {
        let sg = self.signs;
        if self.exp && !matches!(tok, Tok::Exp) {
            return Err(coded("42601", "\"EEEE\" must be the last pattern used"));
        }
        let node = match tok {
            Tok::Exp => {
                if self.exp {
                    return Err(coded("42601", "cannot use \"EEEE\" twice"));
                }
                if self.fill || self.roman || self.scale || sg.any() {
                    return Err(coded("42601", "\"EEEE\" is incompatible with other formats"));
                }
                self.exp = true;
                Node::Exp
            }
            Tok::Digit(zero) => {
                if sg.pr {
                    let c = if zero { "0" } else { "9" };
                    return Err(coded("42601", format!("\"{c}\" must be ahead of \"PR\"")));
                }
                self.numeric = true;
                let (frac, pos) = if self.point { (true, self.frac_pos) } else { (false, self.int_pos) };
                if self.point {
                    self.frac_pos += 1;
                } else {
                    self.int_pos += 1;
                }
                if self.scale {
                    self.shift += 1;
                }
                Node::Digit { zero, frac, pos }
            }
            Tok::Point => {
                if self.point {
                    return Err(coded("42601", "multiple decimal points"));
                }
                if self.scale {
                    return Err(coded("42601", "cannot use \"V\" and decimal point together"));
                }
                self.point = true;
                self.numeric = true;
                Node::Point
            }
            Tok::Scale => {
                if self.point {
                    return Err(coded("42601", "cannot use \"V\" and decimal point together"));
                }
                self.scale = true;
                Node::Scale
            }
            Tok::Sign(SignKind::S) => {
                if self.signs.s {
                    return Err(coded("42601", "cannot use \"S\" twice"));
                }
                if sg.pl || sg.mi || sg.sg || sg.pr {
                    return Err(coded("42601", "cannot use \"S\" and \"PL\"/\"MI\"/\"SG\"/\"PR\" together"));
                }
                self.signs.s = true;
                self.signs.s_lead = !self.numeric;
                Node::Sign { kind: SignKind::S, lead: !self.numeric }
            }
            Tok::Sign(kind) => {
                let name = match kind {
                    SignKind::Pl => "PL",
                    SignKind::Mi => "MI",
                    SignKind::Sg => "SG",
                    _ => "PR",
                };
                if kind == SignKind::Pr {
                    if sg.s || sg.pl || sg.mi || sg.sg {
                        return Err(coded("42601", "cannot use \"PR\" and \"S\"/\"PL\"/\"MI\"/\"SG\" together"));
                    }
                    self.signs.pr = true;
                } else {
                    if sg.s {
                        return Err(coded("42601", format!("cannot use \"S\" and \"{name}\" together")));
                    }
                    match kind {
                        SignKind::Pl => self.signs.pl = true,
                        SignKind::Mi => self.signs.mi = true,
                        _ => self.signs.sg = true,
                    }
                }
                Node::Sign { kind, lead: false }
            }
            Tok::Fill => {
                self.fill = true;
                Node::Fill
            }
            Tok::Roman(upper) => {
                if self.exp {
                    return Err(coded("42601", "\"EEEE\" is incompatible with other formats"));
                }
                self.roman = true;
                Node::Roman(upper)
            }
            Tok::Group => Node::Group,
            Tok::Blank => Node::Blank,
            Tok::Skip => Node::Skip,
            Tok::Ordinal(upper) => Node::Ordinal(upper),
        };
        Ok(node)
    }
}

/// Read a template. Errors are Postgres's (42601), in its words.
fn parse(text: &str) -> Res<Template> {
    let chars: Vec<char> = text.chars().collect();
    let mut nodes = Vec::with_capacity(chars.len());
    let mut reader = Reader::default();
    let mut i = 0;
    while i < chars.len() {
        if chars[i] == '"' {
            i = quoted(&chars, i, &mut nodes);
            continue;
        }
        // Outside quotes a backslash is a plain character, as in Postgres, but `\"` is a quote character: it prints as `"`.
        if chars[i] == '\\' && chars.get(i + 1) == Some(&'"') {
            nodes.push(Node::Text('"'));
            i += 2;
            continue;
        }
        match word_at(&chars, i) {
            Some((len, tok)) => {
                nodes.push(reader.node(tok)?);
                i += len;
            }
            None => {
                nodes.push(Node::Text(chars[i]));
                i += 1;
            }
        }
    }
    // (the FM's zeros: the digits after the point that a `0` asks for, which FM keeps even when they are zero)
    let zeros_kept = nodes
        .iter()
        .filter_map(|n| match *n {
            Node::Digit { zero: true, frac: true, pos } => Some(pos + 1),
            _ => None,
        })
        .max()
        .unwrap_or(0);
    let digits = nodes.iter().any(|n| matches!(n, Node::Digit { .. }));
    Ok(Template {
        nodes,
        int_cells: reader.int_pos,
        frac_cells: reader.frac_pos,
        shift: reader.shift,
        point: reader.point,
        fm: reader.fill,
        exp: reader.exp,
        roman: reader.roman,
        signs: reader.signs,
        digits,
        zeros_kept,
    })
}

/// The word that starts at `i`, if one does: a template's pattern.
fn word_at(chars: &[char], i: usize) -> Option<(usize, Tok)> {
    WORDS.iter().find_map(|(w, tok)| {
        let n = w.chars().count();
        let same = chars.len() >= i + n && w.chars().zip(&chars[i..i + n]).all(|(a, &b)| a == b);
        same.then_some((n, *tok))
    })
}

/// Quoted text from the `"` at `i`: copied, a `\` takes the char after it as it is, and an unclosed quote runs to the end.
fn quoted(chars: &[char], i: usize, nodes: &mut Vec<Node>) -> usize {
    let mut j = i + 1;
    while j < chars.len() {
        match chars[j] {
            '"' => return j + 1,
            '\\' if j + 1 < chars.len() => {
                nodes.push(Node::Text(chars[j + 1]));
                j += 2;
            }
            c => {
                nodes.push(Node::Text(c));
                j += 1;
            }
        }
    }
    j
}

/// One number as the layout reads it: its sign, and its digits before and after the point. `int` has no leading zeros.
/// A DOUBLE keeps the sign of a zero that printf writes (`-0`), so `keeps` is set for it.
#[derive(Clone, Debug, PartialEq)]
enum Num {
    Dec { neg: bool, int: Vec<u8>, frac: Vec<u8>, fixed: bool, keeps: bool },
    Nan,
    Inf { neg: bool },
    /// A DOUBLE in EEEE: printf's mantissa and exponent, already written.
    Sci { neg: bool, text: String },
}

fn strip_zeros(mut v: Vec<u8>) -> Vec<u8> {
    let k = v.iter().take_while(|&&c| c == b'0').count();
    v.drain(..k);
    v
}

/// The digits of a plain decimal text (`-12.50`), split at its point.
fn plain(text: &str) -> (Vec<u8>, Vec<u8>) {
    let (int, frac) = text.split_once('.').unwrap_or((text, ""));
    (strip_zeros(int.bytes().collect()), frac.bytes().collect())
}

impl Num {
    /// An integer or a DECIMAL, as the digits of its text (`-1250` at scale 2 is `-12.50`).
    fn from_text(text: &str, scale: usize) -> Num {
        let (neg, digits) = match text.strip_prefix('-') {
            Some(d) => (true, d),
            None => (false, text),
        };
        let mut all: Vec<u8> = digits.bytes().collect();
        if all.len() <= scale {
            let pad = scale + 1 - all.len();
            all.splice(0..0, std::iter::repeat_n(b'0', pad));
        }
        let frac = all.split_off(all.len() - scale);
        Num::Dec { neg, int: strip_zeros(all), frac, fixed: false, keeps: false }
    }

    /// A DOUBLE or REAL (`lim` 15 or 6 digits), as printf writes it with the template's decimals (`exact`: as it is, for EEEE).
    fn from_float(x: f64, lim: usize, frac_cells: usize, shift: usize, exact: bool) -> Num {
        if x.is_nan() {
            return Num::Nan;
        }
        if x.is_infinite() {
            return Num::Inf { neg: x < 0.0 };
        }
        let x = if shift > 0 { x * 10f64.powi(shift as i32) } else { x };
        if exact {
            // (printf rounds the mantissa half to even on the binary value, and writes the exponent with a sign and two digits)
            let printed = format!("{:.*e}", frac_cells, x.abs());
            let (mantissa, exponent) = printed.split_once('e').unwrap_or((printed.as_str(), "0"));
            let e: i32 = exponent.parse().unwrap_or(0);
            let text = format!("{mantissa}e{}{:02}", if e < 0 { '-' } else { '+' }, e.abs());
            return Num::Sci { neg: x.is_sign_negative(), text };
        }
        // (the digits before the point come from `{:.0}` and the decimals are cut to 15 digits in all: 6 for a REAL)
        let p = format!("{:.0}", x.abs()).len();
        let d = frac_cells.min(lim.saturating_sub(p));
        let text = format!("{x:.d$}");
        let (int, frac) = plain(text.trim_start_matches('-'));
        Num::Dec { neg: text.starts_with('-'), int, frac, fixed: true, keeps: true }
    }
}

/// Add one to a row of digits; a carry out of the first digit makes a new first one.
fn increment(digits: &mut Vec<u8>) {
    for c in digits.iter_mut().rev() {
        if *c == b'9' {
            *c = b'0';
        } else {
            *c += 1;
            return;
        }
    }
    digits.insert(0, b'1');
}

/// Round digits at `d` decimals, half away from zero: the integer and the `d` digits after the point.
fn round_to(int: &[u8], frac: &[u8], d: usize) -> (Vec<u8>, Vec<u8>) {
    let mut digits = int.to_vec();
    digits.extend(frac.iter().take(d));
    digits.resize(int.len() + d, b'0');
    if frac.get(d).is_some_and(|&c| c >= b'5') {
        increment(&mut digits);
    }
    let frac_out = digits.split_off(digits.len() - d);
    (strip_zeros(digits), frac_out)
}

/// The number moved `k` digits to the left: what a `V` does.
fn shifted(int: &[u8], frac: &[u8], k: usize) -> (Vec<u8>, Vec<u8>) {
    let mut f = frac.to_vec();
    f.resize(f.len().max(k), b'0');
    let mut i = int.to_vec();
    i.extend(&f[..k]);
    (i, f[k..].to_vec())
}

/// The cell kinds: a literal char, a blank that FM takes away and a sign may take the place of, a digit, and the sign slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ink {
    Lit,
    Blank,
    Digit,
    Slot,
}

#[derive(Clone, Copy, Debug)]
struct Cell {
    ch: char,
    ink: Ink,
}

/// The `RN` form of `n`, in upper or lower case; `n` is 1 to 3999.
fn roman(mut n: u32, upper: bool) -> String {
    const NUMERALS: [(u32, &str); 13] =
        [(1000, "M"), (900, "CM"), (500, "D"), (400, "CD"), (100, "C"), (90, "XC"), (50, "L"), (40, "XL"), (10, "X"), (9, "IX"), (5, "V"), (4, "IV"), (1, "I")];
    let mut out = String::new();
    for (value, letters) in NUMERALS {
        while n >= value {
            out.push_str(letters);
            n -= value;
        }
    }
    if upper { out } else { out.to_lowercase() }
}

/// The `TH` suffix of a whole number: `st`, `nd`, `rd`, or `th` (11, 12 and 13 are `th`).
fn ordinal_suffix(int: &[u8], upper: bool) -> &'static str {
    let last = int.last().copied().unwrap_or(b'0');
    let second = if int.len() >= 2 { int[int.len() - 2] } else { b'0' };
    let s = match (second, last) {
        (b'1', _) => "th",
        (_, b'1') => "st",
        (_, b'2') => "nd",
        (_, b'3') => "rd",
        _ => "th",
    };
    match (s, upper) {
        ("st", true) => "ST",
        ("nd", true) => "ND",
        ("rd", true) => "RD",
        ("th", true) => "TH",
        _ => s,
    }
}

/// The `EEEE` form: one digit before the point (more when rounding carries), `p` digits after it, and the exponent.
fn scientific(int: &[u8], frac: &[u8], p: usize, out: &mut Vec<Cell>) {
    let full: Vec<u8> = int.iter().chain(frac).copied().collect();
    let (mut digits, exp) = match full.iter().position(|&c| c != b'0') {
        None => (vec![b'0'; p + 1], 0i64),
        Some(f) => {
            // (p + 1 significant digits, rounded half away from zero; a carry out of the first digit makes two before the point, as Postgres writes it)
            let sig = &full[f..];
            let mut digits: Vec<u8> = (0..=p).map(|i| sig.get(i).copied().unwrap_or(b'0')).collect();
            if sig.get(p + 1).is_some_and(|&c| c >= b'5') {
                increment(&mut digits);
            }
            (digits, int.len() as i64 - f as i64 - 1)
        }
    };
    let int_len = digits.len() - p;
    let frac_part = digits.split_off(int_len);
    for &c in digits.iter() {
        out.push(Cell { ch: c as char, ink: Ink::Digit });
    }
    if p > 0 {
        out.push(Cell { ch: '.', ink: Ink::Lit });
        for &c in frac_part.iter() {
            out.push(Cell { ch: c as char, ink: Ink::Digit });
        }
    }
    let sign = if exp < 0 { '-' } else { '+' };
    for c in format!("e{sign}{:02}", exp.abs()).chars() {
        out.push(Cell { ch: c, ink: Ink::Lit });
    }
}

/// A sign word's cell, as it stands where the word is; a `S` before the digits writes nothing there (it goes into the number).
fn sign_cell(t: &Template, neg: bool, kind: SignKind, lead: bool) -> Option<Cell> {
    let lit = |ch| Some(Cell { ch, ink: Ink::Lit });
    let blank = Some(Cell { ch: ' ', ink: Ink::Blank });
    match kind {
        SignKind::S if lead => None,
        SignKind::S => lit(if neg { '-' } else { '+' }),
        SignKind::Pl => if neg { blank } else { lit('+') },
        SignKind::Mi => if neg { lit('-') } else { blank },
        SignKind::Sg => lit(if neg { '-' } else { '+' }),
        // (a PR with no digit, or with a MI or SG beside it, writes nothing)
        SignKind::Pr => if t.digits && !(t.signs.mi || t.signs.sg) { if neg { lit('>') } else { blank } } else { None },
    }
}

/// The `RN` form in its 15 places (right-aligned, unless FM), or 15 `#` where it has no roman numeral.
fn roman_cells(t: &Template, neg: bool, int: &[u8], cells: &mut Vec<Cell>) {
    let value = if neg || int.is_empty() || int.len() > 4 { None } else { std::str::from_utf8(int).ok().and_then(|s| s.parse::<u32>().ok()).filter(|&n| (1..=3999).contains(&n)) };
    cells.clear();
    for node in &t.nodes {
        match *node {
            Node::Text(c) => cells.push(Cell { ch: c, ink: Ink::Lit }),
            Node::Blank => cells.push(Cell { ch: ' ', ink: Ink::Lit }),
            Node::Sign { kind, lead } => cells.extend(sign_cell(t, neg, kind, lead)),
            Node::Roman(upper) => {
                let text = match value {
                    Some(n) => roman(n, upper),
                    None => "#".repeat(15),
                };
                let pad = if t.fm { 0 } else { 15usize.saturating_sub(text.len()) };
                cells.extend((0..pad).map(|_| Cell { ch: ' ', ink: Ink::Lit }));
                cells.extend(text.chars().map(|ch| Cell { ch, ink: Ink::Lit }));
            }
            _ => {}
        }
    }
}

/// The digits of a number laid over the template's digit cells, with its sign written in and FM's blanks taken away.
/// `d` is the number of decimals (the digits of `frac` that the template has room for).
fn lay_out(t: &Template, neg: bool, int: &[u8], frac: &[u8], d: usize, nan: bool, inf: bool, cells: &mut Vec<Cell>) {
    cells.clear();
    let overflow = inf || (nan && t.int_cells < 3) || (!nan && (int.len() > t.int_cells || (t.int_cells == 0 && int.is_empty() && d > 0)));
    // (FM keeps the decimals that are written and the zeros a `0` asks for; the units digit is a zero when no decimal shows)
    let last_nonzero = frac.iter().take(d).rposition(|&c| c != b'0').map_or(0, |i| i + 1);
    let printed = if t.fm { last_nonzero.max(t.zeros_kept.min(d)) } else { d };
    let units_zero = printed == 0;
    let point_shown = (d > 0 && !nan) || t.int_cells == 0 || overflow;
    let numeric = t.digits || t.point;
    let slot_on = numeric && !t.signs.no_slot() && (!t.signs.any() || t.signs.s_lead || t.signs.pl || t.signs.pr);
    let ordinal_on = !neg && !overflow && !t.point && !nan;
    let writer = if t.signs.no_slot() {
        None
    } else if t.signs.s {
        Some(if neg { '-' } else { '+' })
    } else if t.signs.pr {
        Some(if neg { '<' } else { ' ' })
    } else {
        Some(if neg { '-' } else { ' ' })
    };
    let mut slot: Option<usize> = None;
    let mut seen_digit = false;
    let mut zero_seen = false; // (a `9` after a `0` writes a zero where it has no digit)
    for node in &t.nodes {
        match *node {
            Node::Text(c) => cells.push(Cell { ch: c, ink: Ink::Lit }),
            Node::Blank => cells.push(Cell { ch: ' ', ink: Ink::Lit }),
            Node::Skip | Node::Fill | Node::Scale | Node::Roman(_) | Node::Exp => {}
            Node::Ordinal(upper) => {
                if ordinal_on {
                    cells.extend(ordinal_suffix(int, upper).chars().map(|ch| Cell { ch, ink: Ink::Lit }));
                }
            }
            Node::Digit { zero, frac: is_frac, pos } => {
                if slot_on && slot.is_none() {
                    slot = Some(cells.len());
                    cells.push(Cell { ch: ' ', ink: Ink::Slot });
                }
                zero_seen |= zero && !is_frac;
                let (ch, ink) = if is_frac {
                    if pos >= d {
                        continue; // (decimals past the ones a DOUBLE is printed to are not written)
                    }
                    if overflow {
                        ('#', Ink::Digit)
                    } else if nan {
                        continue; // (a NaN has no decimals: nothing is written where they would be)
                    } else if t.fm && pos >= printed {
                        (' ', Ink::Blank)
                    } else {
                        match frac.get(pos) {
                            Some(&c) => (c as char, Ink::Digit),
                            None => (' ', Ink::Blank),
                        }
                    }
                } else {
                    let place = t.int_cells.saturating_sub(1 + pos);
                    if overflow {
                        ('#', Ink::Digit)
                    } else if nan {
                        if place < 3 { (b"NaN"[2 - place] as char, Ink::Digit) } else { (' ', Ink::Blank) }
                    } else if place < int.len() {
                        (int[int.len() - 1 - place] as char, Ink::Digit)
                    } else if zero || zero_seen || (place == 0 && units_zero) {
                        ('0', Ink::Digit)
                    } else {
                        (' ', Ink::Blank)
                    }
                };
                seen_digit |= ink == Ink::Digit;
                cells.push(Cell { ch, ink });
            }
            Node::Point => {
                if slot_on && slot.is_none() {
                    slot = Some(cells.len());
                    cells.push(Cell { ch: ' ', ink: Ink::Slot });
                }
                if point_shown {
                    cells.push(Cell { ch: '.', ink: Ink::Lit });
                }
            }
            // (a group is written where a digit shows to its left, else it is a blank)
            Node::Group => cells.push(if seen_digit { Cell { ch: ',', ink: Ink::Lit } } else { Cell { ch: ' ', ink: Ink::Blank } }),
            Node::Sign { kind, lead } => cells.extend(sign_cell(t, neg, kind, lead)),
        }
    }
    // (the sign goes into the blank that stands just before the first digit or point, else into the slot before the number)
    if let Some(w) = writer {
        if let Some(j) = cells.iter().position(|c| c.ink == Ink::Digit || (c.ink == Ink::Lit && c.ch == '.')) {
            // (the blank just before the first digit is the one the sign takes: a digit's blank, or a space of the text)
            let before_blank = j > 0 && (cells[j - 1].ink == Ink::Blank || (cells[j - 1].ink == Ink::Lit && cells[j - 1].ch == ' '));
            let target = if before_blank { Some(j - 1) } else { slot };
            if let Some(i) = target.filter(|_| w != ' ') {
                cells[i] = Cell { ch: w, ink: Ink::Lit };
            }
        }
    }
    if t.fm {
        cells.retain(|c| c.ink != Ink::Blank && !(c.ink == Ink::Slot && c.ch == ' '));
    }
}

/// The EEEE form of a number: the slot, then the mantissa and its exponent.
fn lay_out_exp(t: &Template, neg: bool, int: &[u8], frac: &[u8], cells: &mut Vec<Cell>) {
    cells.clear();
    cells.push(Cell { ch: if neg { '-' } else { ' ' }, ink: Ink::Slot });
    scientific(int, frac, t.frac_cells, cells);
}

/// A number formatted with a template, written into `out`.
fn render(t: &Template, n: Num, cells: &mut Vec<Cell>, out: &mut String) -> Res<()> {
    if let Num::Sci { neg, text } = n {
        cells.clear();
        cells.push(Cell { ch: if neg { '-' } else { ' ' }, ink: Ink::Slot });
        cells.extend(text.chars().map(|ch| Cell { ch, ink: Ink::Lit }));
        out.extend(cells.iter().map(|c| c.ch));
        return Ok(());
    }
    let (neg, int, frac, fixed, keeps, nan, inf) = match n {
        Num::Dec { neg, int, frac, fixed, keeps } => (neg, int, frac, fixed, keeps, false, false),
        Num::Inf { neg } => (neg, vec![b'1'], Vec::new(), false, true, false, true),
        Num::Nan | Num::Sci { .. } => (false, Vec::new(), Vec::new(), false, false, true, false),
    };
    if t.ordinal_written() && !t.roman && !t.exp && !t.digits {
        return Err(coded("22P02", "\".\" is not a number"));
    }
    cells.clear();
    if t.exp {
        if nan || inf {
            // (NaN and an infinity fill the template's width with `#`: the digits, the point, and the four of EEEE)
            out.push_str(&format!(" {}.{}", "#".repeat(t.int_cells), "#".repeat(t.frac_cells + 4)));
            return Ok(());
        }
        lay_out_exp(t, neg, &int, &frac, cells);
    } else if t.roman {
        // (a NaN or an infinity has no roman numeral: its integer is empty, so `roman_cells` writes `#`)
        let whole = if nan || inf { Vec::new() } else { round_to(&int, &frac, 0).0 };
        roman_cells(t, neg, &whole, cells);
    } else {
        let d = if fixed { frac.len() } else { t.frac_cells };
        let (int, frac) = if fixed || nan || inf {
            (int, frac)
        } else {
            let (i, f) = if t.shift > 0 { shifted(&int, &frac, t.shift) } else { (int, frac) };
            round_to(&i, &f, d)
        };
        let nonzero = !int.is_empty() || frac.iter().any(|&c| c != b'0');
        let neg = if keeps { neg } else { neg && nonzero };
        lay_out(t, neg, &int, &frac, d, nan, inf, cells);
    }
    out.extend(cells.iter().map(|c| c.ch));
    Ok(())
}

/// The number a column's row is, as `to_char` reads it under the template (a DOUBLE is printed with the template's decimals).
enum Raw {
    Text(String, usize),
    Float(f64, bool),
}

fn number_of(raw: &Raw, t: &Template) -> Num {
    match raw {
        Raw::Text(s, scale) => Num::from_text(s, *scale),
        Raw::Float(x, single) => Num::from_float(*x, if *single { 6 } else { 15 }, t.frac_cells, t.shift, t.exp),
    }
}

/// The numeric column `to_char` reads, its integers taken as DECIMAL(38, 0), exactly.
enum Column {
    /// A DECIMAL, or an integer (`bits` 64 or 32, which Postgres checks against its width; 0 for a DECIMAL).
    Dec(Decimal128Array, usize, u8),
    Big(Decimal256Array, usize),
    Float(Float64Array),
    Real(Float32Array),
}

fn column(a: &ArrayRef) -> Res<Column> {
    Ok(match a.data_type() {
        DataType::Decimal128(_, s) => Column::Dec(a.as_primitive::<Decimal128Type>().clone(), usize::try_from(*s).unwrap_or(0), 0),
        DataType::Decimal256(_, s) => Column::Big(a.as_primitive::<Decimal256Type>().clone(), usize::try_from(*s).unwrap_or(0)),
        DataType::Float64 => Column::Float(a.as_primitive::<Float64Type>().clone()),
        DataType::Float32 => Column::Real(a.as_primitive::<Float32Type>().clone()),
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => {
            let wide = cast(a, &DataType::Decimal128(38, 0))?;
            let bits = match a.data_type() {
                DataType::Int64 => 64,
                DataType::Int32 => 32,
                _ => 0,
            };
            Column::Dec(wide.as_primitive::<Decimal128Type>().clone(), 0, bits)
        }
        other => return Err(coded("42883", format!("function to_char({other}, text) does not exist"))),
    })
}

fn raw_at(c: &Column, i: usize) -> Raw {
    match c {
        Column::Dec(a, s, _) => Raw::Text(a.value(i).to_string(), *s),
        Column::Big(a, s) => Raw::Text(a.value(i).to_string(), *s),
        Column::Float(a) => Raw::Float(a.value(i), false),
        Column::Real(a) => Raw::Float(f64::from(a.value(i)), true),
    }
}

fn is_null_at(c: &Column, i: usize) -> bool {
    match c {
        Column::Dec(a, _, _) => a.is_null(i),
        Column::Big(a, _) => a.is_null(i),
        Column::Float(a) => a.is_null(i),
        Column::Real(a) => a.is_null(i),
    }
}

/// Postgres does an integer's `V` in its own width, and `RN` takes an integer of 64 bits as an INTEGER: past the width is an error.
fn int_limits(bits: u8, value: i128, t: &Template) -> Res<()> {
    if bits == 0 {
        return Ok(());
    }
    let (lo, hi, what) = if bits == 64 { (i128::from(i64::MIN), i128::from(i64::MAX), "bigint") } else { (i128::from(i32::MIN), i128::from(i32::MAX), "integer") };
    if t.shift > 0 {
        let scaled = 10i128.checked_pow(u32::try_from(t.shift).unwrap_or(u32::MAX)).and_then(|p| value.checked_mul(p));
        if scaled.map_or(true, |v| v < lo || v > hi) {
            return Err(coded("22003", format!("{what} out of range")));
        }
    }
    if t.roman && bits == 64 && (value < i128::from(i32::MIN) || value > i128::from(i32::MAX)) {
        return Err(coded("22003", "integer out of range"));
    }
    Ok(())
}

/// `to_char(number, template)` over whole columns: NULL where either is; a template is read once for each distinct text.
pub fn to_char(a: &ArrayRef, templates: &ArrayRef) -> Result<ArrayRef> { to_char_rows(a, templates).map_err(for_datafusion) }

fn to_char_rows(a: &ArrayRef, templates: &ArrayRef) -> Res<ArrayRef> {
    let col = column(a)?;
    let texts = cast(templates, &DataType::Utf8)?;
    let texts = texts.as_string::<i32>();
    let mut out = StringBuilder::with_capacity(a.len(), a.len() * 8);
    let (mut last_text, mut last): (String, Option<Template>) = (String::new(), None);
    let (mut cells, mut buf) = (Vec::new(), String::new());
    for row in 0..a.len() {
        if is_null_at(&col, row) || texts.is_null(row) {
            out.append_null();
            continue;
        }
        let text = texts.value(row);
        if last.is_none() || last_text != text {
            last = Some(parse(text)?);
            last_text.clear();
            last_text.push_str(text);
        }
        let Some(t) = last.as_ref() else { continue };
        if let Column::Dec(a, _, bits) = &col {
            int_limits(*bits, a.value(row), t)?;
        }
        let n = number_of(&raw_at(&col, row), t);
        buf.clear();
        render(t, n, &mut cells, &mut buf)?;
        out.append_value(&buf);
    }
    Ok(Arc::new(out.finish()))
}

/// `hex(a)`: Postgres's `to_hex` of an INT by its 32 bits (`-5` is `fffffffb`) and of a BIGINT by its 64; NULL where it is.
pub fn hex(a: &ArrayRef) -> Result<ArrayRef> { hex_rows(a).map_err(for_datafusion) }

fn hex_rows(a: &ArrayRef) -> Res<ArrayRef> {
    let mut out = StringBuilder::with_capacity(a.len(), a.len() * 8);
    let mut buf = String::new();
    if matches!(a.data_type(), DataType::Int64) {
        for v in a.as_primitive::<Int64Type>().iter() {
            match v {
                Some(x) => {
                    buf.clear();
                    write!(buf, "{:x}", x as u64)?;
                    out.append_value(&buf);
                }
                None => out.append_null(),
            }
        }
    } else {
        let narrow = cast(a, &DataType::Int32)?;
        for v in narrow.as_primitive::<Int32Type>().iter() {
            match v {
                Some(x) => {
                    buf.clear();
                    write!(buf, "{:x}", x as u32)?;
                    out.append_value(&buf);
                }
                None => out.append_null(),
            }
        }
    }
    Ok(Arc::new(out.finish()))
}

/// A text on its way through a template: how `to_number` reads (`NUM_processor` and `NUM_numpart_from_char`). It reads what
/// is there more than what the template says: a digit cell or a point takes a digit, a point or a sign, whichever stands
/// at its place, and passes over anything else.
struct Reading<'a> {
    t: &'a Template,
    text: &'a [u8],
    at: usize,
    /// `-`, `+`, or a blank while none was read.
    sign: u8,
    /// The digits read before the point and after it, and whether it was read.
    before: usize,
    after: usize,
    point: bool,
    /// The digits read, as one number.
    value: Option<i128>,
}

impl Reading<'_> {
    fn next(&self) -> Option<u8> { self.text.get(self.at).copied() }

    /// A `9`, `0`, `.` or `D` of the template: at most one digit or point, and the sign beside it.
    fn cell(&mut self, digit: bool) {
        if self.next() == Some(b' ') {
            self.at += 1;
        }
        let none = self.before + self.after == 0;
        if self.sign == b' ' && digit && none {
            let sign = match self.next() {
                Some(b'<') if self.t.signs.pr => Some(b'-'),
                c => c.filter(|c| matches!(c, b'-' | b'+')),
            };
            if let Some(c) = sign {
                self.sign = c;
                self.at += 1;
            }
        }
        let read = match self.next() {
            Some(c @ b'0'..=b'9') => {
                if self.point && self.after == self.t.frac_cells {
                    return;
                }
                *(if self.point { &mut self.after } else { &mut self.before }) += 1;
                self.value = self.value.and_then(|v| v.checked_mul(10)?.checked_add(i128::from(c - b'0')));
                true
            }
            Some(b'.') if self.t.point && !self.point => {
                self.point = true;
                true
            }
            _ => false,
        };
        if self.sign == b' ' && self.before + self.after > 0 {
            let signs = self.t.signs;
            if signs.s && read {
                // (an `S` stands right behind the last digit, wherever the text ends)
                if let Some(c @ (b'-' | b'+')) = self.text.get(self.at + 1).copied() {
                    self.sign = c;
                    self.at += 1;
                }
            } else if !read && !signs.s && (signs.pl || signs.mi || signs.sg) {
                if let Some(c @ (b'-' | b'+')) = self.next() {
                    self.sign = c;
                }
            }
        }
    }

    /// Passes over up to `n` characters that are no part of a number.
    fn pass(&mut self, n: usize) {
        for _ in 0..n {
            match self.next() {
                Some(c) if !b"0123456789.,+-".contains(&c) => self.skip(),
                _ => return,
            }
        }
    }

    /// Passes over one character.
    fn skip(&mut self) {
        self.at += 1;
        while self.next().is_some_and(|c| c & 0xC0 == 0x80) {
            self.at += 1;
        }
    }
}

/// The number that `to_number` reads in a text, unscaled at the template's scale.
fn read(t: &Template, text: &str) -> Res<i128> {
    let mut r = Reading { t, text: text.as_bytes(), at: 0, sign: b' ', before: 0, after: 0, point: false, value: Some(0) };
    for node in &t.nodes {
        if r.at >= r.text.len() {
            break;
        }
        match *node {
            Node::Digit { .. } => r.cell(true),
            Node::Point => r.cell(false),
            Node::Group if !t.fm && r.next() == Some(b',') => {}
            Node::Sign { kind, .. } if kind != SignKind::S && kind != SignKind::Pr => match r.next() {
                Some(c) if (c == b'-' && kind != SignKind::Pl) || (c == b'+' && kind != SignKind::Mi) => r.sign = c,
                _ => {
                    r.pass(1);
                    continue;
                }
            },
            Node::Blank => {
                r.pass(1);
                continue;
            }
            Node::Ordinal(_) => {
                r.pass(2);
                continue;
            }
            Node::Text(_) => {
                r.skip();
                continue;
            }
            _ => continue,
        }
        r.at += 1;
    }
    if r.before + r.after == 0 {
        return Err(coded("22P02", format!("invalid input syntax for type numeric: \"{}\"", char::from(r.sign))));
    }
    let scale = number_scale(t);
    let missing = if t.shift > 0 { 0 } else { scale - r.after };
    let room = 10i128.checked_pow(u32::try_from(t.int_cells + r.after)?);
    let value = r.value.filter(|v| room.is_none_or(|most| *v < most)).and_then(|v| v.checked_mul(10i128.checked_pow(u32::try_from(missing).ok()?)?));
    let most = 10i128.pow(38);
    match value.filter(|v| *v < most) {
        Some(v) => Ok(if r.sign == b'-' { -v } else { v }),
        None => Err(coded("22003", "numeric field overflow")),
    }
}

/// The scale of a `to_number` answer: the digits after the point, or after the `V` (0 when it has neither).
fn number_scale(t: &Template) -> usize { if t.shift > 0 { t.shift } else { t.frac_cells } }

/// Is `text`, which Rust reads as `read`, a number past the range of the float type it was read as (`1e400` and `1e-400` of a
/// DOUBLE, `1e40` of a REAL), which Postgres refuses (22003)? An infinity its text doesn't name, or a zero it isn't.
pub fn past_range(text: &str, read: f64) -> bool {
    let digit = |s: &str, least: u8| s.bytes().any(|b| (least..=b'9').contains(&b));
    read.is_infinite() && digit(text, b'0') || read == 0.0 && digit(text.split(['e', 'E']).next().unwrap_or_default(), b'1')
}

/// `to_number`'s scale, from the template as the planner sees it: a literal, which the answer's type takes its scale from.
pub fn to_number() -> ScalarUDF { ScalarUDF::new_from_impl(ToNumber { signature: Signature::any(2, Volatility::Immutable) }) }

/// `to_number(text, template)`: Decimal128(38, s), s from the literal template; `text` reads as the template says.
struct ToNumber {
    signature: Signature,
}

impl std::fmt::Debug for ToNumber {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { write!(f, "ToNumber") }
}
impl PartialEq for ToNumber {
    fn eq(&self, _: &Self) -> bool { true }
}
impl Eq for ToNumber {}
impl std::hash::Hash for ToNumber {
    fn hash<H: std::hash::Hasher>(&self, h: &mut H) { std::hash::Hash::hash("to_number", h) }
}

impl ScalarUDFImpl for ToNumber {
    fn name(&self) -> &str { "to_number" }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::Decimal128(38, 0)) }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let template = match args.scalar_arguments.get(1).copied().flatten() {
            // A NULL template makes every answer NULL, so the scale is the default.
            Some(t) if t.is_null() => return Ok(Arc::new(Field::new("to_number", DataType::Decimal128(38, 0), true))),
            Some(ScalarValue::Utf8(Some(s))) | Some(ScalarValue::LargeUtf8(Some(s))) | Some(ScalarValue::Utf8View(Some(s))) => s.clone(),
            _ => return Err(refused("0A000", "to_number's template must be written in the call as a literal: its scale is the template's")),
        };
        let scale = i8::try_from(number_scale(&parse(&template).map_err(for_datafusion)?)).map_err(|_| refused("22003", "numeric field overflow"))?;
        Ok(Arc::new(Field::new("to_number", DataType::Decimal128(38, scale), true)))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        crate::columnar::answered(args, |args| {
            let DataType::Decimal128(_, scale) = args.return_field.data_type() else { return Err(refused("42883", "to_number answers a numeric")) };
            let arrays = crate::columnar::arrays(&args)?;
            let [text, template] = arrays.as_slice() else { return Err(refused("42883", "to_number takes a text and a template")) };
            to_number_rows(text, template, usize::try_from(*scale).unwrap_or(0)).map_err(for_datafusion)
        })
    }
}

fn to_number_rows(text: &ArrayRef, template: &ArrayRef, scale: usize) -> Res<ArrayRef> {
    let text = cast(text, &DataType::Utf8)?;
    let template = cast(template, &DataType::Utf8)?;
    let (texts, templates) = (text.as_string::<i32>(), template.as_string::<i32>());
    let mut out = Decimal128Builder::with_capacity(texts.len()).with_precision_and_scale(38, i8::try_from(scale)?)?;
    let (mut last_text, mut last): (String, Option<Template>) = (String::new(), None);
    for row in 0..texts.len() {
        if texts.is_null(row) || templates.is_null(row) || templates.value(row).is_empty() {
            out.append_null();
            continue;
        }
        let tpl = templates.value(row);
        if last.is_none() || last_text != tpl {
            let t = parse(tpl)?;
            if t.exp || t.roman {
                return Err(coded("0A000", format!("\"{}\" not supported for input", if t.exp { "EEEE" } else { "RN" })));
            }
            if number_scale(&t) != scale {
                return Err(coded("0A000", "to_number's template must be the same in every row"));
            }
            last = Some(t);
            last_text.clear();
            last_text.push_str(tpl);
        }
        let Some(t) = last.as_ref() else { continue };
        out.append_value(read(t, texts.value(row))?);
    }
    Ok(Arc::new(out.finish()))
}

/// Postgres's `width_bucket(operand, low, high, count)`: the bucket of `[low, high)`, cut into `count` equal ones, that
/// `operand` falls in, counted from 1. Below the range it is 0 and past it `count + 1`; where `low` is the greater the buckets
/// count down. A NULL argument is a NULL. As Postgres works it out: in DOUBLEs, and to the digit where a DECIMAL is among the
/// three and no DOUBLE or REAL (`width_bucket(0.29, 0, 1, 100)` is 30, which 0.29's DOUBLE falls short of).
pub fn width_bucket(a: &[ArrayRef], n: usize) -> Result<ArrayRef> {
    let types: Vec<&DataType> = a.iter().map(|c| c.data_type()).collect();
    if !types.iter().all(|t| t.is_numeric() || t.is_null()) || !(types[3].is_integer() || types[3].is_null()) {
        let types = types.iter().map(|t| t.to_string()).collect::<Vec<_>>().join(", ");
        return Err(refused("42883", format!("function width_bucket({types}) does not exist: it takes three numbers and a whole number of buckets")));
    }
    let count = cast(&a[3], &DataType::Int64)?;
    let count = count.as_primitive::<Int64Type>();
    let exact = types[..3].iter().any(|t| t.is_decimal()) && !types[..3].iter().any(|t| t.is_floating());
    let of = if exact { DataType::Decimal256(76, types[..3].iter().map(|t| places(t)).max().unwrap_or(0)) } else { DataType::Float64 };
    let of: Vec<ArrayRef> = a[..3].iter().map(|c| cast(c, &of)).collect::<std::result::Result<_, _>>()?;
    let row = |i: usize| -> Result<Option<i32>> {
        if of.iter().any(|c| c.is_null(i)) || count.is_null(i) {
            return Ok(None);
        }
        let count = i32::try_from(count.value(i)).map_err(|_| refused("22003", "integer out of range"))?;
        Ok(Some(match exact {
            true => {
                let [x, low, high] = [0, 1, 2].map(|c| of[c].as_primitive::<Decimal256Type>().value(i));
                // (`div` cuts what is left, which is a floor: no share is under 0)
                bucket(x, low, high, count, |over, width| over.checked_mul(i256::from(count))?.checked_div(width)?.to_i128())?
            }
            false => {
                let [x, low, high] = [0, 1, 2].map(|c| of[c].as_primitive::<Float64Type>().value(i));
                if x.is_nan() || low.is_nan() || high.is_nan() {
                    return Err(refused("2201G", "operand, lower bound, and upper bound cannot be NaN"));
                }
                if low.is_infinite() || high.is_infinite() {
                    return Err(refused("2201G", "lower and upper bounds must be finite"));
                }
                bucket(x, low, high, count, |over, width| Some((f64::from(count) * (over / width)).floor() as i128))?
            }
        }))
    };
    Ok(Arc::new((0..n).map(row).collect::<Result<Int32Array>>()?))
}

/// How many digits a DECIMAL has after its point; no other type has any.
fn places(t: &DataType) -> i8 {
    match t {
        DataType::Decimal32(_, s) | DataType::Decimal64(_, s) | DataType::Decimal128(_, s) | DataType::Decimal256(_, s) => (*s).max(0),
        _ => 0,
    }
}

/// `width_bucket` of one row, after the checks Postgres makes of its bounds and count (2201G, and 22003 past the last bucket).
/// `share` is how many whole buckets a stretch over the start of a range that wide fills.
fn bucket<T: PartialOrd + Copy + std::ops::Sub<Output = T>>(x: T, low: T, high: T, count: i32, share: impl Fn(T, T) -> Option<i128>) -> Result<i32> {
    if count <= 0 {
        return Err(refused("2201G", "count must be greater than zero"));
    }
    if low == high {
        return Err(refused("2201G", "lower bound cannot equal upper bound"));
    }
    let (below, above, over, width) = if low < high { (x < low, x >= high, x - low, high - low) } else { (x > low, x <= high, low - x, low - high) };
    if below {
        return Ok(0);
    }
    if above {
        return past(count);
    }
    let whole = share(over, width).ok_or_else(|| refused("22003", "value out of range: overflow"))?;
    // (a value under the top is in one of the buckets; rounding can put it at `count + 1`, which is the last one)
    Ok((whole + 1).min(i128::from(count)) as i32)
}

/// The bucket past the last one: `count + 1`, which an INTEGER may not hold.
fn past(count: i32) -> Result<i32> { count.checked_add(1).ok_or_else(|| refused("22003", "integer out of range")) }

/// Postgres's `width_bucket(operand, thresholds)`: how many of the thresholds the operand is at or past, as Postgres's own
/// search finds it over the array, which is not checked to be sorted (`width_bucket(5, ARRAY[6,3,1])` is 3). The operand and
/// the items meet in one type and compare as `order_keys` orders them. A NULL operand or array is NULL, an empty array is 0,
/// and a NULL item or a list of lists is refused (22004, 2202E).
pub fn width_bucket_in(a: &[ArrayRef], n: usize) -> Result<ArrayRef> {
    let (x, list) = (&a[0], &a[1]);
    if x.data_type().is_null() || list.data_type().is_null() {
        return Ok(Arc::new(Int32Array::new_null(n)));
    }
    let Some(list) = list.as_list_opt::<i32>() else {
        return Err(refused("42883", format!("function width_bucket({}, {}) does not exist: its second argument is an array", x.data_type(), list.data_type())));
    };
    let item = list.value_type();
    if matches!(item, DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..)) {
        return Err(refused("2202E", "thresholds must be one-dimensional array"));
    }
    // (text meets text only: an INTEGER and a text are no common type in Postgres, though DataFusion reads the text as a number)
    let text = |t: &DataType| matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View);
    let common = match text(x.data_type()) == text(&item) {
        true => comparison_coercion(x.data_type(), &item),
        false => None,
    };
    let Some(common) = common else {
        return Err(refused("42883", format!("function width_bucket({}, {}) does not exist: the operand and the thresholds are not one type", x.data_type(), item)));
    };
    // (a constant array comes as the same list in every row, so its items are read once: row 0's)
    let constant = n > 0 && (0..n).all(|i| !list.is_null(i) && list.value(i) == list.value(0));
    let (values, span): (ArrayRef, Box<dyn Fn(usize) -> (usize, usize)>) = if constant {
        let first = list.value(0);
        let len = first.len();
        (first, Box::new(move |_| (0, len)) as Box<dyn Fn(usize) -> (usize, usize)>)
    } else {
        let offsets = list.value_offsets().to_vec();
        (list.values().clone(), Box::new(move |i| (offsets[i] as usize, offsets[i + 1] as usize)) as Box<dyn Fn(usize) -> (usize, usize)>)
    };
    let items = cast(&values, &common)?;
    let cmp = make_comparator(&order_keys::keys(&cast(x, &common)?)?, &order_keys::keys(&items)?, SortOptions::default())?;
    let answers = (0..n)
        .map(|i| -> Result<Option<i32>> {
            if x.is_null(i) || list.is_null(i) {
                return Ok(None);
            }
            let (start, end) = span(i);
            if (start..end).any(|j| values.is_null(j)) {
                return Err(refused("22004", "thresholds array must not contain NULLs"));
            }
            let (mut left, mut right) = (0, end - start);
            while left < right {
                let mid = (left + right) / 2;
                match cmp(i, start + mid) {
                    std::cmp::Ordering::Less => right = mid,
                    _ => left = mid + 1,
                }
            }
            Ok(Some(i32::try_from(left).map_err(|_| refused("22003", "integer out of range"))?))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(Int32Array::from(answers)))
}

/// Postgres's `scale(numeric)`: the digits after the point, which a DECIMAL's type has (its scale), 0 for a whole number
/// and NULL for NULL. A DOUBLE or a text is refused (42883).
pub fn scale(a: &[ArrayRef], n: usize) -> Result<ArrayRef> {
    let x = &a[0];
    if x.data_type().is_null() {
        return Ok(Arc::new(Int32Array::new_null(n)));
    }
    let s = type_scale("scale", x.data_type())?;
    Ok(Arc::new((0..n).map(|i| (!x.is_null(i)).then_some(s)).collect::<Int32Array>()))
}

/// Postgres's `min_scale(numeric)`: the least scale that loses no digit, value by value (1.50 is 1, 100.00 is 0, -1.250 is 2).
/// A whole number's is 0, a NULL's NULL, and a DOUBLE or a text is refused (42883).
pub fn min_scale(a: &[ArrayRef], n: usize) -> Result<ArrayRef> {
    let x = &a[0];
    if x.data_type().is_null() {
        return Ok(Arc::new(Int32Array::new_null(n)));
    }
    let s = type_scale("min_scale", x.data_type())?;
    let answers: Vec<Option<i32>> = match x.data_type() {
        DataType::Decimal128(..) => x.as_primitive::<Decimal128Type>().iter().map(|v| v.map(|v| least_scale(i256::from_i128(v), s))).collect(),
        DataType::Decimal256(..) => x.as_primitive::<Decimal256Type>().iter().map(|v| v.map(|v| least_scale(v, s))).collect(),
        _ => (0..n).map(|i| (!x.is_null(i)).then_some(0)).collect(),
    };
    Ok(Arc::new(Int32Array::from(answers)))
}

/// The scale a type has: a DECIMAL's, and 0 for a whole number; any other type is refused (42883).
fn type_scale(name: &str, t: &DataType) -> Result<i32> {
    match t {
        DataType::Decimal128(_, s) | DataType::Decimal256(_, s) => Ok(i32::from(*s)),
        t if t.is_integer() => Ok(0),
        t => Err(refused("42883", format!("function {name}({t}) does not exist: it takes a whole number or a DECIMAL"))),
    }
}

/// The least scale (at most `scale`) that keeps `v`'s value: each zero at the end of its digits lets the scale drop by one.
fn least_scale(mut v: i256, scale: i32) -> i32 {
    let ten = i256::from_i128(10);
    let mut places = scale;
    while places > 0 && v.checked_rem(ten) == Some(i256::ZERO) {
        v = v.checked_div(ten).unwrap_or(v);
        places -= 1;
    }
    places
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Decimal128Array, Float32Array, Float64Array, Int64Array, StringArray};

    /// A one-row column of the case's type, its numeric text as the type reads it (`numeric` keeps the text's scale).
    fn column_of(kind: &str, value: &str) -> Option<ArrayRef> {
        Some(match kind {
            "int8" => Arc::new(Int64Array::from(vec![value.parse::<i64>().ok()?])),
            "numeric" => {
                let (int, frac) = value.split_once('.').unwrap_or((value, ""));
                let v: i128 = format!("{int}{frac}").parse().ok()?;
                Arc::new(Decimal128Array::from(vec![Some(v)]).with_precision_and_scale(38, i8::try_from(frac.len()).ok()?).ok()?)
            }
            "float8" => Arc::new(Float64Array::from(vec![value.parse::<f64>().ok()?])),
            "real" => Arc::new(Float32Array::from(vec![value.parse::<f32>().ok()?])),
            _ => return None,
        })
    }

    #[test]
    fn a_floats_text_past_its_range_is_told_from_an_infinity_and_a_zero() {
        for (text, past) in [("1e400", true), ("-1E+400", true), ("1e-400", true), ("0.0001e-330", true), ("0", false), ("-0.0", false), ("0e400", false), (" .0 ", false), ("inf", false), ("-Infinity", false), ("NaN", false), ("4.9e-324", false), ("1e308", false)] {
            assert_eq!(past_range(text, text.trim().parse().unwrap()), past, "{text}");
        }
        assert!(past_range("1e40", f64::from("1e40".parse::<f32>().unwrap())) && !past_range("1e-45", f64::from("1e-45".parse::<f32>().unwrap())));
    }

    /// Our answer to one `to_char` case: its text, or the SQLSTATE and words of its error.
    fn ours_char(kind: &str, value: &str, tpl: &str) -> Option<Result<String, (String, String)>> {
        let col = column_of(kind, value)?;
        let templates: ArrayRef = Arc::new(StringArray::from(vec![tpl]));
        Some(match to_char_rows(&col, &templates) {
            Ok(arr) => Ok(arr.as_string::<i32>().value(0).to_string()),
            Err(e) => Err((crate::codes::of(&e).to_string(), e.to_string())),
        })
    }

    /// Compare our answers with the cases file (PG_NUMBERS_CASES, one JSON case a line, made by the comparison script);
    /// the disagreements go to PG_NUMBERS_REPORT. Does nothing when the file is not named.
    #[test]
    fn to_char_agrees_with_postgres_on_the_cases_file() {
        let Ok(path) = std::env::var("PG_NUMBERS_CASES") else { return };
        let text = std::fs::read_to_string(&path).expect("the cases file");
        let (mut total, mut agree, mut report) = (0usize, 0usize, String::new());
        for line in text.lines() {
            let case: serde_json::Value = serde_json::from_str(line).expect("a JSON case");
            let (kind, value, tpl) = (case["kind"].as_str().unwrap_or(""), case["value"].as_str().unwrap_or(""), case["template"].as_str().unwrap_or(""));
            let Some(ours) = ours_char(kind, value, tpl) else { continue };
            total += 1;
            let pg = &case["pg"];
            let same = match (&ours, pg.get("ok"), pg.get("err")) {
                (Ok(s), Some(p), _) => p.as_str() == Some(s.as_str()),
                (Err((code, _)), _, Some(p)) => p.as_str() == Some(code.as_str()),
                _ => false,
            };
            if same {
                agree += 1;
            } else {
                report.push_str(&format!("{kind} {value:?} {tpl:?}: postgres {pg} ours {ours:?}\n"));
            }
        }
        if let Ok(out) = std::env::var("PG_NUMBERS_REPORT") {
            std::fs::write(out, &report).expect("the report file");
        }
        println!("to_char: {agree} of {total} agree with Postgres");
    }

    /// Our `to_number` answer as Postgres prints a numeric: the value without trailing zeros in the fraction.
    fn plain_decimal(v: i128, scale: usize) -> String {
        let digits = format!("{:0>width$}", v.unsigned_abs(), width = scale + 1);
        let (int, frac) = digits.split_at(digits.len() - scale);
        let frac = frac.trim_end_matches('0');
        let sign = if v < 0 { "-" } else { "" };
        if frac.is_empty() { format!("{sign}{int}") } else { format!("{sign}{int}.{frac}") }
    }

    /// Compare our `to_number` and `to_hex` answers with the cases file (PG_NUMBERS_NUM_CASES, made by gen_num.py);
    /// the disagreements go to PG_NUMBERS_NUM_REPORT. Does nothing when the file is not named.
    #[test]
    fn to_number_and_hex_agree_with_postgres_on_the_cases_file() {
        let Ok(path) = std::env::var("PG_NUMBERS_NUM_CASES") else { return };
        let text = std::fs::read_to_string(&path).expect("the cases file");
        let (mut total, mut agree, mut report) = (0usize, 0usize, String::new());
        for line in text.lines() {
            let case: serde_json::Value = serde_json::from_str(line).expect("a JSON case");
            let pg = &case["pg"];
            let (ours, what): (Result<Option<String>, String>, String) = if case["fn"] == "hex" {
                let kind = case["kind"].as_str().unwrap_or("");
                let value = case["value"].as_str().unwrap_or("");
                let col: ArrayRef = if kind == "int8" {
                    Arc::new(Int64Array::from(vec![value.parse::<i64>().ok()]))
                } else {
                    Arc::new(Int32Array::from(vec![value.parse::<i32>().ok()]))
                };
                let ours = match hex_rows(&col) {
                    Ok(arr) => Ok(Some(arr.as_string::<i32>().value(0).to_string())),
                    Err(e) => Err(e.to_string()),
                };
                (ours, format!("hex {kind} {value:?}"))
            } else {
                let value = case["value"].as_str().unwrap_or("");
                let tpl = case["template"].as_str().unwrap_or("");
                let t: ArrayRef = Arc::new(StringArray::from(vec![tpl]));
                let scale = parse(tpl).map(|p| number_scale(&p)).unwrap_or(0);
                let text_arr: ArrayRef = Arc::new(StringArray::from(vec![value]));
                let ours = match to_number_rows(&text_arr, &t, scale) {
                    Ok(arr) => {
                        let dec = arr.as_primitive::<Decimal128Type>();
                        Ok(if dec.is_null(0) { None } else { Some(plain_decimal(dec.value(0), scale)) })
                    }
                    Err(e) => Err(crate::codes::of(&e).to_string()),
                };
                (ours, format!("to_number {value:?} {tpl:?}"))
            };
            total += 1;
            let same = match (&ours, pg.get("ok"), pg.get("err")) {
                (Ok(s), Some(p), _) => p.as_str() == s.as_deref() || (p.is_null() && s.is_none()),
                (Err(code), _, Some(p)) => p.as_str() == Some(code.as_str()),
                _ => false,
            };
            if same {
                agree += 1;
            } else {
                report.push_str(&format!("{what}: postgres {pg} ours {ours:?}\n"));
            }
        }
        if let Ok(out) = std::env::var("PG_NUMBERS_NUM_REPORT") {
            std::fs::write(out, &report).expect("the report file");
        }
        println!("to_number and to_hex: {agree} of {total} agree with Postgres");
    }

    /// Cases whose answers Postgres 16 gave (from gen.py and gen_num.py): each one the module must answer the same.
    const CHAR_OK: &[(&str, &str, &str, &str)] = &[
        ("int8", "0", "9999", "    0"),
        ("int8", "1", "9999", "    1"),
        ("int8", "0", "999", "   0"),
        ("int8", "1", "999", "   1"),
        ("int8", "0", "9,999", "     0"),
        ("int8", "1", "9,999", "     1"),
        ("int8", "0", "9G999", "     0"),
        ("int8", "1", "9G999", "     1"),
        ("int8", "0", "9.99", "  .00"),
        ("int8", "1", "9.99", " 1.00"),
        ("int8", "0", "99.99", "   .00"),
        ("int8", "1", "99.99", "  1.00"),
        ("int8", "0", "0.00", " 0.00"),
        ("int8", "1", "0.00", " 1.00"),
        ("int8", "0", "FM9999", "0"),
        ("int8", "1", "FM9999", "1"),
        ("int8", "0", "FM9.99", "0."),
        ("int8", "1", "FM9.99", "1."),
        ("int8", "0", "FM0.00", "0.00"),
        ("int8", "1", "FM0.00", "1.00"),
        ("int8", "0", "9", " 0"),
        ("int8", "1", "9", " 1"),
        ("int8", "0", "99", "  0"),
        ("int8", "1", "99", "  1"),
        ("int8", "0", "9.9", "  .0"),
        ("int8", "1", "9.9", " 1.0"),
        ("int8", "0", "0", " 0"),
        ("int8", "1", "0", " 1"),
        ("int8", "0", "0.9", " 0.0"),
        ("int8", "1", "0.9", " 1.0"),
        ("int8", "0", "S999", "  +0"),
        ("int8", "1", "S999", "  +1"),
        ("int8", "0", "999S", "  0+"),
        ("int8", "1", "999S", "  1+"),
        ("int8", "0", "MI999", "   0"),
        ("int8", "1", "MI999", "   1"),
        ("int8", "0", "999MI", "  0 "),
        ("int8", "1", "999MI", "  1 "),
        ("int8", "0", "PL999", "+   0"),
        ("int8", "1", "PL999", "+   1"),
        ("int8", "0", "999PL", "   0+"),
        ("int8", "1", "999PL", "   1+"),
        ("int8", "0", "SG999", "+  0"),
        ("int8", "1", "SG999", "+  1"),
        ("int8", "0", "999SG", "  0+"),
        ("int8", "1", "999SG", "  1+"),
        ("int8", "0", "FMS999", "+0"),
        ("int8", "1", "FMS999", "+1"),
        ("int8", "0", "FM999MI", "0"),
        ("int8", "1", "FM999MI", "1"),
        ("int8", "0", "FM999PL", "0+"),
        ("int8", "1", "FM999PL", "1+"),
        ("int8", "0", "FM999SG", "0+"),
        ("int8", "1", "FM999SG", "1+"),
        ("int8", "0", "999PR", "   0 "),
        ("int8", "1", "999PR", "   1 "),
        ("int8", "0", "FM999PR", "0"),
        ("int8", "1", "FM999PR", "1"),
        ("int8", "0", "<999>", "<   0>"),
        ("int8", "1", "<999>", "<   1>"),
        ("int8", "0", "S0999", "+0000"),
        ("int8", "1", "S0999", "+0001"),
        ("int8", "0", "0999S", "0000+"),
        ("int8", "1", "0999S", "0001+"),
        ("int8", "0", "MI0999", " 0000"),
        ("int8", "1", "MI0999", " 0001"),
        ("int8", "0", "0999PR", " 0000 "),
        ("int8", "1", "0999PR", " 0001 "),
        ("int8", "0", "PL0999", "+ 0000"),
        ("int8", "1", "PL0999", "+ 0001"),
        ("int8", "0", "SG0999", "+0000"),
        ("int8", "1", "SG0999", "+0001"),
        ("int8", "0", "FMS9.99", "+0."),
        ("int8", "1", "FMS9.99", "+1."),
        ("int8", "0", "MI9.99", "  .00"),
        ("int8", "1", "MI9.99", " 1.00"),
        ("int8", "0", ".99", " .##"),
        ("int8", "1", ".99", " .##"),
        ("int8", "0", "D99", " .##"),
        ("int8", "1", "D99", " .##"),
        ("int8", "0", "9D99", "  .00"),
        ("int8", "1", "9D99", " 1.00"),
        ("int8", "0", "9V9", "  0"),
        ("int8", "1", "9V9", " 10"),
        ("int8", "0", "99V99", "    0"),
        ("int8", "1", "99V99", "  100"),
        ("int8", "0", "V9", " 0"),
        ("int8", "1", "V9", " #"),
        ("int8", "0", "9999V9", "     0"),
        ("int8", "1", "9999V9", "    10"),
    ];
    /// `to_char` cases that Postgres answers with an error: (kind, value, template, SQLSTATE).
    const CHAR_ERR: &[(&str, &str, &str, &str)] = &[
        ("int8", "9223372036854775807", "9V9", "22003"),
        ("int8", "9223372036854775807", "99V99", "22003"),
        ("int8", "9223372036854775807", "V9", "22003"),
        ("int8", "9223372036854775807", "9999V9", "22003"),
        ("int8", "9223372036854775807", "FM9V9", "22003"),
        ("int8", "9223372036854775807", "RN", "22003"),
        ("int8", "9223372036854775807", "rn", "22003"),
        ("int8", "9223372036854775807", "FMRN", "22003"),
        ("int8", "9223372036854775807", "RN9", "22003"),
    ];
    const NUMBER_OK: &[(&str, &str, &str)] = &[
        ("1,234", "9999", "123"),
        ("12,345", "9,999", "123"),
        ("-12", "9999", "-12"),
        ("12-", "999S", "-12"),
        ("12-", "999MI", "-12"),
        ("12-", "9999", "12"),
        ("<12>", "999PR", "-12"),
        ("$5", "L999", "5"),
        ("0.5", "9999", "5"),
        ("3.14159", "9.99", "3.14"),
        ("99.99", "99V99", "9.99"),
        ("12", "99V99", "0.12"),
        (" 12", "999", "12"),
        ("1 2", "9 9", "12"),
        ("- 1", "S999", "-1"),
        ("1é2", "9\"é\"9", "12"),
        ("+-1", "S999", "1"),
        ("1.2.3", "9.99", "1.2"),
        (".5", "0.00", "0.5"),
        ("-.5-", "9.99MI", "-0.5"),
        ("1,2,3", "FM9,999", "12"),
        ("12", "99th", "12"),
        ("123456.789", "999999999999999999999999999999999999999", "123456789"),
        ("9.5-", "9,999.99", "9.5"),
        ("1.2.3", "999PR", "12"),
        ("123456.789", "9V9", "1.2"),
        (".5", "FM9999", "5"),
        ("-0.05", "0.9", "0"),
        ("12", "SG0999", "12"),
        ("<12>", "999S", "12"),
        ("-0.05", "99.99", "-0.05"),
        ("99.99", "9G999", "999"),
        ("00012", "999", "0"),
        ("1", "FM0.00", "1"),
        (".5", "9.99S", "0.5"),
        ("+12", "0", "1"),
        ("12", "9G999", "12"),
        ("12,345", "SG999", "12"),
        ("-12", "99th", "-12"),
        ("05.5", "9.9TH", "5"),
        ("12,345", "9 9", "1"),
        ("1.25", "9", "1"),
        ("<12>", "MI999", "12"),
        ("12", "FM9999", "12"),
        ("99.99", "<999>", "99"),
        ("1.5 +", "SG999", "15"),
        ("12,345", "999", "12"),
        ("<12>", "99G9D9PR", "-12"),
        ("1 2", "<999>", "2"),
        ("1,234", "9", "1"),
    ];
    const HEX_OK: &[(&str, &str, &str)] = &[
        ("int4", "0", "0"),
        ("int4", "1", "1"),
        ("int4", "255", "ff"),
        ("int4", "-1", "ffffffff"),
        ("int4", "-5", "fffffffb"),
        ("int4", "2147483647", "7fffffff"),
        ("int4", "-2147483648", "80000000"),
        ("int4", "65535", "ffff"),
    ];

    /// The cases above, answered by Postgres 16 and by this module: a change that moves one of them shows here, in the
    /// ordinary test run, without the cases file.
    #[test]
    fn committed_cases_match_postgres() {
        for (kind, value, tpl, out) in CHAR_OK {
            assert_eq!(ours_char(kind, value, tpl), Some(Ok(out.to_string())), "to_char({kind} {value:?} {tpl:?})");
        }
        for (kind, value, tpl, code) in CHAR_ERR {
            match ours_char(kind, value, tpl) {
                Some(Err((ours, _))) => assert_eq!(&ours, code, "to_char({kind} {value:?} {tpl:?}) error"),
                other => panic!("to_char({kind} {value:?} {tpl:?}) gave {other:?}, Postgres gives {code}"),
            }
        }
        for (text, tpl, out) in NUMBER_OK {
            let t: ArrayRef = Arc::new(StringArray::from(vec![*tpl]));
            let scale = parse(tpl).map(|p| number_scale(&p)).unwrap_or(0);
            let text_arr: ArrayRef = Arc::new(StringArray::from(vec![*text]));
            let arr = to_number_rows(&text_arr, &t, scale).expect("to_number");
            let dec = arr.as_primitive::<Decimal128Type>();
            assert_eq!(plain_decimal(dec.value(0), scale), *out, "to_number({text:?}, {tpl:?})");
        }
        for (kind, value, out) in HEX_OK {
            let col: ArrayRef = if *kind == "int8" {
                Arc::new(Int64Array::from(vec![value.parse::<i64>().ok()]))
            } else {
                Arc::new(Int32Array::from(vec![value.parse::<i32>().ok()]))
            };
            let arr = hex_rows(&col).expect("to_hex");
            assert_eq!(arr.as_string::<i32>().value(0), *out, "to_hex({kind} {value:?})");
        }
    }

    fn as_ints(a: &ArrayRef) -> Vec<Option<i32>> { a.as_primitive::<Int32Type>().iter().collect() }

    #[test]
    fn scale_and_min_scale_read_the_scale_of_a_decimal() {
        // (1.50, 100.00, 1.00, 0.00 and NULL, a column of scale 2)
        let two: ArrayRef = Arc::new(Decimal128Array::from(vec![Some(150), Some(10000), Some(100), Some(0), None]).with_precision_and_scale(38, 2).unwrap());
        assert_eq!(as_ints(&scale(&[two.clone()], 5).unwrap()), vec![Some(2), Some(2), Some(2), Some(2), None]);
        assert_eq!(as_ints(&min_scale(&[two], 5).unwrap()), vec![Some(1), Some(0), Some(0), Some(0), None]);
        // (-1.250 and 1.000, a column of scale 3)
        let three: ArrayRef = Arc::new(Decimal128Array::from(vec![Some(-1250), Some(1000)]).with_precision_and_scale(38, 3).unwrap());
        assert_eq!(as_ints(&min_scale(&[three], 2).unwrap()), vec![Some(2), Some(0)]);
        let whole = column_of("int8", "7").unwrap();
        assert_eq!(as_ints(&scale(&[whole.clone()], 1).unwrap()), vec![Some(0)]);
        assert_eq!(as_ints(&min_scale(&[whole], 1).unwrap()), vec![Some(0)]);
        let float = column_of("float8", "1.5").unwrap();
        assert!(scale(&[float.clone()], 1).unwrap_err().to_string().contains("function scale(Float64) does not exist"));
        assert!(min_scale(&[float], 1).unwrap_err().to_string().contains("function min_scale(Float64) does not exist"));
    }

    #[test]
    fn width_bucket_over_an_array_searches_it_as_postgres_does() {
        use datafusion::arrow::array::ListArray;
        let lists = |rows: Vec<Option<Vec<Option<i64>>>>| -> ArrayRef { Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(rows)) };
        let x: ArrayRef = Arc::new(Int64Array::from(vec![5, 5, 0, 9]));
        let same = lists(vec![Some(vec![Some(6), Some(3), Some(1)]); 4]);
        assert_eq!(as_ints(&width_bucket_in(&[x.clone(), same], 4).unwrap()), vec![Some(3), Some(3), Some(0), Some(3)]);
        // (each row has its own array: [1, 3] for 2 is 1, [6] for 5 is 0)
        let each = lists(vec![Some(vec![Some(1), Some(3)]), Some(vec![Some(6)])]);
        assert_eq!(as_ints(&width_bucket_in(&[Arc::new(Int64Array::from(vec![2, 5])) as ArrayRef, each], 2).unwrap()), vec![Some(1), Some(0)]);
        let floats: ArrayRef = Arc::new(Float64Array::from(vec![5.5]));
        assert_eq!(as_ints(&width_bucket_in(&[floats, lists(vec![Some(vec![Some(1), Some(6)])])], 1).unwrap()), vec![Some(1)]);
        let empty = lists(vec![Some(vec![])]);
        assert_eq!(as_ints(&width_bucket_in(&[column_of("int8", "1").unwrap(), empty], 1).unwrap()), vec![Some(0)]);
        let nothing: ArrayRef = Arc::new(Int64Array::from(vec![None::<i64>]));
        assert_eq!(as_ints(&width_bucket_in(&[nothing, lists(vec![Some(vec![Some(1)])])], 1).unwrap()), vec![None]);
        let with_null = lists(vec![Some(vec![Some(1), None])]);
        let refused = width_bucket_in(&[column_of("int8", "1").unwrap(), with_null], 1).unwrap_err().to_string();
        assert!(refused.contains("thresholds array must not contain NULLs"), "{refused}");
    }
}
