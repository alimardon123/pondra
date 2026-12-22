//! Postgres 16's number templates: `to_char(1234.5, '9,999.99')` writes a number in one, and `to_number('1,234.50', '9,999.99')`
//! reads one, as the server's formatting.c does, its corners with it: a number the template has no room for is `#`s, an exact
//! number rounds half away from zero, and a DOUBLE has 15 digits (a REAL 6), however many the template asks for. The locale is
//! C's: `.` for D, `,` for G, a space for L.

use crate::codes::coded;
use anyhow::Result;

/// The patterns, each read in upper or lower case, the longer before the ones it starts as.
const PATTERNS: [&str; 20] = ["EEEE", "FM", "MI", "PL", "PR", "RN", "SG", "SP", "TH", ",", ".", "0", "9", "B", "C", "D", "G", "L", "S", "V"];

enum Piece {
    /// A character that is itself.
    Text(char),
    /// A pattern, and whether it is written in upper case (RN and TH write as they are written).
    Pattern(&'static str, bool),
}

/// Where the sign of an `S` stands: before the first digit or after the last.
#[derive(Clone, Copy, PartialEq)]
enum Side {
    Before,
    After,
}

/// A number's template, read.
#[derive(Default)]
pub(crate) struct Template {
    pieces: Vec<Piece>,
    before: usize,             // the digits it has before the point,
    after: usize,              // after it,
    tens: usize,               // and after a V, which multiplies the number by as many tens
    first_zero: Option<usize>, // the place of its first `0`, from which zeros are written, where that is before the point
    last_zero: usize,          // how many places there are up to its last `0`
    sign: Option<Side>,        // an `S`,
    sign_at: usize,            // and the digits before it
    point: bool,
    fill: bool,  // (FM: no padding)
    blank: bool, // (B)
    angle: bool, // (PR: a negative number in `<>`)
    minus: bool, // (MI or SG)
    plus: bool,  // (PL or SG)
    roman: bool, // (RN)
    shifts: bool, // (V)
    power: bool, // (EEEE)
}

/// A template no number is written or read by is a syntax error (42601), in the server's words.
fn held(ok: bool, words: &str) -> Result<()> { if ok { Ok(()) } else { Err(coded("42601", words)) } }

impl Template {
    pub(crate) fn read(format: &str) -> Result<Template> {
        let mut t = Template::default();
        let mut rest = format;
        while let Some(c) = rest.chars().next() {
            let written = |p: &&&str| rest.get(..p.len()).is_some_and(|r| r == **p || r == p.to_ascii_lowercase());
            if let Some(&p) = PATTERNS.iter().find(written) {
                t.takes(p)?;
                t.pieces.push(Piece::Pattern(p, rest.starts_with(p)));
                rest = &rest[p.len()..];
            } else if c == '"' {
                // (a text in quotes, up to the next one or the end, a backslash taking the character after it as it is)
                let mut text = rest[1..].chars();
                while let Some(c) = text.next().filter(|c| *c != '"') {
                    t.pieces.push(Piece::Text(if c == '\\' { text.next().unwrap_or(c) } else { c }));
                }
                rest = text.as_str();
            } else {
                let quote = rest.starts_with("\\\""); // (outside quotes, a backslash is one, but before a quote)
                t.pieces.push(Piece::Text(if quote { '"' } else { c }));
                rest = &rest[if quote { 2 } else { c.len_utf8() }..];
            }
        }
        Ok(t)
    }

    /// Counts one more pattern, or says which of those before it it can't follow.
    fn takes(&mut self, p: &str) -> Result<()> {
        held(!self.power || p == "EEEE", "\"EEEE\" must be the last pattern used")?;
        match p {
            "0" | "9" => {
                held(!self.angle, &format!("\"{p}\" must be ahead of \"PR\""))?;
                if p == "9" && self.shifts {
                    self.tens += 1;
                    return Ok(());
                }
                if p == "0" && !self.point && self.first_zero.is_none() {
                    self.first_zero = Some(self.before);
                }
                *(if self.point { &mut self.after } else { &mut self.before }) += 1;
                if p == "0" {
                    self.last_zero = self.before + self.after;
                }
            }
            "." | "D" => {
                held(!self.point, "multiple decimal points")?;
                held(!self.shifts, "cannot use \"V\" and decimal point together")?;
                self.point = true;
            }
            "S" => {
                held(self.sign.is_none(), "cannot use \"S\" twice")?;
                held(!(self.plus || self.minus || self.angle), "cannot use \"S\" and \"PL\"/\"MI\"/\"SG\"/\"PR\" together")?;
                self.sign = Some(if self.point { Side::After } else { Side::Before });
                self.sign_at = self.before;
            }
            "MI" | "PL" | "SG" => {
                held(self.sign.is_none(), &format!("cannot use \"S\" and \"{p}\" together"))?;
                self.minus |= p != "PL";
                self.plus |= p != "MI";
            }
            "PR" => {
                held(!(self.sign.is_some() || self.plus || self.minus), "cannot use \"PR\" and \"S\"/\"PL\"/\"MI\"/\"SG\" together")?;
                self.angle = true;
            }
            "V" => {
                held(!self.point, "cannot use \"V\" and decimal point together")?;
                self.shifts = true;
            }
            "EEEE" => {
                held(!self.power, "cannot use \"EEEE\" twice")?;
                let other = self.blank || self.fill || self.sign.is_some() || self.angle || self.minus || self.plus || self.roman || self.shifts;
                held(!other, "\"EEEE\" is incompatible with other formats: it may only be used together with digit and decimal point patterns")?;
                self.power = true;
            }
            "B" => self.blank |= self.before + self.after == 0,
            "FM" => self.fill = true,
            "RN" => self.roman = true,
            _ => {}
        }
        Ok(())
    }

    /// No pattern and no text: `to_number` answers NULL.
    pub(crate) fn is_empty(&self) -> bool { self.pieces.is_empty() }

    /// The most digits after the point a number `to_number` reads by this template has.
    pub(crate) fn scale(&self) -> usize { self.after + self.tens }
}

/// A number `to_char` writes: an INT, another exact one as its text (`-12.50`), or a floating one.
pub(crate) enum Number<'a> {
    Whole(i32),
    Exact(&'a str),
    Double(f64),
    Real(f32),
}

/// `to_char(n, template)`.
pub(crate) fn to_char(n: Number, t: &Template) -> Result<String> {
    if t.roman {
        return Ok(with_numeral(t, match n {
            Number::Whole(n) => n.into(),
            Number::Exact(s) => rounded(s, 0, 0).parse().unwrap_or(0),
            Number::Double(x) => x.round_ties_even() as i64,
            Number::Real(x) => x.round_ties_even() as i64,
        }));
    }
    if t.power {
        return Ok(match n {
            Number::Whole(n) => power(n.into(), t), // (485 to one place is 4.8e+02, as C prints it, and a BIGINT's 4.9e+02)
            Number::Exact(s) => exact_power(s, t.after),
            Number::Double(x) => power(x, t),
            Number::Real(x) => power(x.into(), t),
        });
    }
    let float = |x: f64, holds: usize| {
        let whole = fixed(x.abs(), 0).len();
        let after = if whole >= holds { 0 } else { t.after.min(holds - whole) };
        (fixed(x, after), after)
    };
    let (text, after) = match n {
        Number::Whole(n) => (rounded(&n.to_string(), t.tens, t.after), t.after),
        Number::Exact(s) => (rounded(s, t.tens, t.after), t.after),
        Number::Double(x) => float(x * 10f64.powi(t.tens as i32), 15),
        Number::Real(x) => float((x * 10f64.powi(t.tens as i32) as f32).into(), 6),
    };
    let (minus, digits) = unsigned(&text);
    let (whole, before) = (digits.find('.').unwrap_or(digits.len()), t.before + t.tens);
    match whole > before {
        true => laid_out(t, minus, &format!("{}.{}", "#".repeat(before), "#".repeat(after)), 0, before + after),
        false => laid_out(t, minus, digits, before - whole, before + after),
    }
}

/// The template with the number's `digits` in its places, of which the first `spaces` have none; `places` is how many
/// there are, before the point and after it.
fn laid_out(t: &Template, minus: bool, digits: &str, spaces: usize, places: usize) -> Result<String> {
    let num = digits.as_bytes();
    let own = t.plus || t.minus; // (MI, PL and SG write the sign where they stand)
    let angle = t.angle && (own || minus || !t.fill);
    let sign = t.sign.map(|s| if t.sign_at == t.before + t.tens { Side::After } else { s }); // (an S after the last digit)
    let mut signed = if own { t.minus } else { t.fill && !minus && sign.is_none() };
    // FM drops the zeros at the end that say nothing, down to the last place a `0` of the template holds.
    let last = digits.find('.').filter(|_| t.fill && t.point).map(|dot| {
        let said = digits.rfind(|d| d != '0').unwrap_or(dot);
        said.max(if t.last_zero > spaces { (t.last_zero - spaces).min(num.len() - 1) } else { 0 })
    });
    let bare = last.is_some_and(|l| num[l] == b'.'); // (a whole number)
    let end = places + usize::from(!signed && spaces == 0) + usize::from(spaces > 0) + usize::from(t.point);
    let mark = if minus { '-' } else { '+' };
    let mut out = String::new();
    let pad = |out: &mut String| {
        if !t.fill {
            out.push(' ');
        }
    };
    let (mut at, mut place, mut inside) = (0, 0, false); // (the next digit, the template's place, and whether the last one had a digit)
    for piece in &t.pieces {
        let (pattern, upper) = match piece {
            Piece::Text(c) => {
                out.push(*c);
                continue;
            }
            Piece::Pattern(p, upper) => (*p, *upper),
        };
        match pattern {
            "0" | "9" | "." | "D" => {
                inside = false;
                // (the zero of 0.5, which `9.9` writes as ` .5`)
                let lone = t.first_zero.is_none() && at == 0 && num[0] == b'0' && digits.len() > 1;
                if !signed && (place >= spaces || t.first_zero == Some(place)) && (!lone || bare) {
                    signed = sign != Some(Side::After);
                    match sign {
                        Some(Side::Before) => out.push(mark),
                        Some(Side::After) => {}
                        None if angle => out.push(if minus { '<' } else { ' ' }),
                        None if minus => out.push('-'),
                        None => pad(&mut out),
                    }
                }
                if place < spaces {
                    inside = t.first_zero.is_some_and(|z| z <= place);
                    if inside { out.push('0') } else { pad(&mut out) }
                } else {
                    match num.get(at) {
                        Some(b'.') if !bare || t.fill => out.push('.'),
                        Some(b'.') => {}
                        _ if last.is_some_and(|l| at > l) && pattern != "0" => {}
                        _ if lone && t.fill => out.push_str(if bare { "0" } else { "" }),
                        _ if lone => out.push(' '),
                        digit => {
                            out.push(digit.map_or('\0', |d| *d as char)); // (past a DOUBLE's 15 digits: what is written ends there)
                            inside = true;
                        }
                    }
                    at = (at + 1).min(num.len());
                }
                if place + 2 == end && last != Some(at) {
                    match sign {
                        Some(Side::After) => out.push(mark),
                        _ if signed && angle => out.push(if minus { '>' } else { ' ' }),
                        _ => {}
                    }
                }
                place += 1;
            }
            "," | "G" if inside => out.push(','),
            "MI" if minus => out.push('-'),
            "PL" if !minus => out.push('+'),
            "," | "G" | "MI" | "PL" => pad(&mut out),
            "SG" => out.push(mark),
            "L" => out.push(' '),
            "TH" if !minus && !t.point && num[0] != b'#' => out.push_str(&ordinal(digits, upper)?),
            _ => {}
        }
    }
    out.truncate(out.find('\0').unwrap_or(out.len()));
    Ok(out)
}

/// The ending of an ordinal number: `st`, `nd`, `rd` or `th`.
fn ordinal(digits: &str, upper: bool) -> Result<String> {
    let teen = digits.len() > 1 && digits.as_bytes()[digits.len() - 2] == b'1';
    let ending = match digits.chars().last() {
        Some('1') if !teen => "st",
        Some('2') if !teen => "nd",
        Some('3') if !teen => "rd",
        Some('0'..='9') => "th",
        _ => return Err(coded("22P02", format!("\"{digits}\" is not a number"))),
    };
    Ok(if upper { ending.to_uppercase() } else { ending.to_string() })
}

/// The template with `n` as a Roman numeral in its RN's place, 15 wide, `#`s for one past 3999. A digit's place has nothing.
fn with_numeral(t: &Template, mut n: i64) -> String {
    const NUMERALS: [(i64, &str); 13] = [(1000, "M"), (900, "CM"), (500, "D"), (400, "CD"), (100, "C"), (90, "XC"), (50, "L"), (40, "XL"), (10, "X"), (9, "IX"), (5, "V"), (4, "IV"), (1, "I")];
    let mut numeral = String::new();
    if !(1..=3999).contains(&n) {
        numeral = "#".repeat(15);
        n = 0;
    }
    for (value, letters) in NUMERALS {
        while n >= value {
            numeral.push_str(letters);
            n -= value;
        }
    }
    let width = if t.fill { 0 } else { 15 };
    let mut out = String::new();
    for piece in &t.pieces {
        match piece {
            Piece::Text(c) => out.push(*c),
            Piece::Pattern("RN", true) => out.push_str(&format!("{numeral:>width$}")),
            Piece::Pattern("RN", false) => out.push_str(&format!("{:>width$}", numeral.to_lowercase())),
            Piece::Pattern("L", _) => out.push(' '),
            Piece::Pattern("," | "G" | "MI" | "PL", _) if !t.fill => out.push(' '),
            Piece::Pattern(..) => {}
        }
    }
    out
}

/// A number's text without its `-`, and whether it had one.
fn unsigned(s: &str) -> (bool, &str) { s.strip_prefix('-').map_or((false, s), |digits| (true, digits)) }

/// A floating number with so many digits after its point, half to even as C prints it.
fn fixed(x: f64, places: usize) -> String {
    match x {
        f64::INFINITY => "Infinity".to_string(),
        f64::NEG_INFINITY => "-Infinity".to_string(),
        x => format!("{x:.places$}"), // (and `NaN`)
    }
}

/// A floating number in EEEE's form: ` 1.23e+02`.
fn power(x: f64, t: &Template) -> String {
    let places = t.after;
    let text = format!("{x:.places$e}");
    match text.split_once('e').and_then(|(digits, tens)| Some((digits, tens.parse::<i32>().ok()?))) {
        Some((digits, tens)) => format!("{}{digits}e{tens:+03}", if digits.starts_with('-') { "" } else { " " }),
        None => format!(" {}.{}", "#".repeat(t.before), "#".repeat(places + 4)), // (NaN and the infinities)
    }
}

/// An exact number in EEEE's form. The power of ten is its first digit's, before it is rounded, as the server's numeric has
/// it: 9.996 to two places is ` 10.00e+00`.
fn exact_power(s: &str, places: usize) -> String {
    let (minus, s) = unsigned(s);
    let (whole, part) = s.split_once('.').unwrap_or((s, ""));
    let digits = format!("{whole}{part}");
    let (tens, lead) = match digits.find(|d| d != '0') {
        Some(first) => (whole.len() as i64 - 1 - first as i64, format!("{}.{}", &digits[first..=first], &digits[first + 1..])),
        None => (0, "0".to_string()),
    };
    format!("{}{}e{tens:+03}", if minus { "-" } else { " " }, rounded(&lead, 0, places))
}

/// The exact number `s` times ten so many `tens` times, rounded half away from zero to `places` after the point; a zero has
/// no `-`.
fn rounded(s: &str, tens: usize, places: usize) -> String {
    let (minus, s) = unsigned(s);
    let (whole, part) = s.split_once('.').unwrap_or((s, ""));
    let kept = tens + places;
    let mut digits: Vec<u8> = whole.bytes().chain(part.bytes().chain(std::iter::repeat(b'0')).take(kept)).collect();
    if part.as_bytes().get(kept).is_some_and(|d| *d >= b'5') {
        match digits.iter().rposition(|d| *d != b'9') {
            Some(up) => {
                digits[up] += 1;
                digits[up + 1..].fill(b'0');
            }
            None => {
                digits.fill(b'0');
                digits.insert(0, b'1');
            }
        }
    }
    let point = digits.len() - places;
    let first = digits.iter().position(|d| *d != b'0').unwrap_or(digits.len());
    let mut out: String = digits[first.min(point - 1)..].iter().map(|d| *d as char).collect();
    if places > 0 {
        out.insert(out.len() - places, '.');
    }
    if minus && first < digits.len() {
        out.insert(0, '-');
    }
    out
}

/// `to_number(s, template)` times ten `scale` times, a DECIMAL's digits (`-12345` for -123.45 of scale 2), rounded where the
/// scale holds fewer. A character the template has a digit for and the text doesn't is passed over, as the server does.
pub(crate) fn to_number(s: &str, t: &Template, scale: usize) -> Result<i128> {
    for (has, name) in [(t.power, "EEEE"), (t.roman, "RN")] {
        if has {
            return Err(coded("0A000", format!("\"{name}\" not supported for input")));
        }
    }
    let s: Vec<char> = s.chars().collect();
    let is = |at: usize, any: &str| s.get(at).is_some_and(|c| any.contains(*c));
    let digit = |at: usize| s.get(at).is_some_and(char::is_ascii_digit);
    // (up to `n` characters from `at` that are no part of a number)
    let past = |at: usize, n: usize| (at..at + n).find(|at| *at >= s.len() || is(*at, "0123456789.,+-")).unwrap_or(at + n);
    let (mut sign, mut whole, mut part) = (None, String::new(), String::new());
    let (mut at, mut point) = (0, false);
    for piece in &t.pieces {
        if at >= s.len() {
            break;
        }
        match piece {
            Piece::Pattern("0" | "9" | "." | "D", _) => {
                let first = whole.is_empty() && part.is_empty();
                at += usize::from(is(at, " "));
                if sign.is_none() && first && matches!(piece, Piece::Pattern("0" | "9", _)) && is(at, if t.angle { "+-<" } else { "+-" }) {
                    sign = Some(s[at] != '+');
                    at += 1;
                }
                let mut read = true;
                if digit(at) && point && part.len() == t.after {
                    at += 1; // (a digit past the template's)
                    continue;
                } else if digit(at) {
                    let digits = if point { &mut part } else { &mut whole };
                    digits.push(s[at]);
                } else if t.point && !point && is(at, ".") {
                    point = true;
                } else {
                    read = false;
                }
                // (a sign after the number: an S's right after its last digit, an MI's, PL's or SG's where a digit was due)
                if sign.is_none() && !(whole.is_empty() && part.is_empty()) {
                    let behind = if read { at + 1 } else { at };
                    if read == t.sign.is_some() && (read || t.plus || t.minus) && is(behind, "+-") {
                        sign = Some(s[behind] == '-');
                        at = behind;
                    }
                }
                at += 1;
            }
            Piece::Pattern("," | "G", _) => at += usize::from(!t.fill && is(at, ",")),
            Piece::Pattern("MI", _) if is(at, "-") => (sign, at) = (Some(true), at + 1),
            Piece::Pattern("PL", _) if is(at, "+") => (sign, at) = (Some(false), at + 1),
            Piece::Pattern("SG", _) if is(at, "+-") => (sign, at) = (Some(s[at] == '-'), at + 1),
            Piece::Pattern("MI" | "PL" | "SG" | "L", _) => at = past(at, 1),
            Piece::Pattern("TH", _) if !t.point => at = past(at, 2),
            Piece::Pattern(..) => {}
            Piece::Text(_) => at += 1,
        }
    }
    let mark = sign.map_or(" ", |minus| if minus { "-" } else { "+" });
    if whole.is_empty() && part.is_empty() {
        return Err(coded("22P02", format!("invalid input syntax for type numeric: \"{mark}\"")));
    }
    // (the point moved: to the left by what the text's digits after it, and a V's, are past the scale, or else to the right)
    let has = part.len() + t.tens;
    let past = has.saturating_sub(scale);
    let mut digits = format!("{:0>width$}", whole.clone() + &part, width = past + 1);
    digits.insert(digits.len() - past, '.');
    let number = rounded(&digits, scale.saturating_sub(has), 0).parse::<i128>().ok().filter(|n| *n < 10i128.pow(38));
    match number.filter(|_| whole.trim_start_matches('0').len() <= t.before + t.tens) {
        Some(n) => Ok(if sign == Some(true) { -n } else { n }),
        None => Err(coded("22003", "numeric field overflow")),
    }
}
