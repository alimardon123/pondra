//! Spark's number formats (`ToNumberParser`), one definition both doors call: `spark_to_number(text, format)` and
//! `spark_try_to_number` read text in a format as a DECIMAL, and `spark_to_char(x, format)` writes a number in one (Spark's
//! `to_char` and `to_varchar`; bytes as base64, hex or UTF-8 text). A format is Spark's: `0` and `9` digits, `.` or `D` the
//! decimal point, `,` or `G` a thousands separator, `$`, `S` or `MI` a sign at either end, `PR` angle brackets around a
//! negative number. Its DECIMAL has as many digits as the format, and as many after its point. Spark's `to_char` of a
//! date or a timestamp is its `date_format` (Java's letters), in the session's zone where one is given.
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Decimal128Array, StringBuilder};
use datafusion::arrow::datatypes::{DataType, Date32Type, Decimal128Type, Field, FieldRef, Float32Type, Float64Type, Int64Type, TimeUnit, TimestampMicrosecondType};
use datafusion::common::{exec_err, plan_err, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};
use std::sync::Arc;

/// A token of a format, as Spark's parser reads it.
#[derive(Debug, Clone, PartialEq)]
enum Token {
    /// `0…` before the point: exactly as many digits.
    Exactly(usize),
    /// `9…`, or any digits after the point: at most as many.
    AtMost(usize),
    Point,
    Separator,
    /// A run of digits and separators: its tokens and its digits, the last first (as Spark keeps them).
    Group(Vec<Token>, Vec<Token>),
    Dollar,
    PlusOrMinus,
    Minus,
    Open,
    Close,
    Other(char),
}

impl Token {
    fn digits(&self) -> usize {
        match self {
            Token::Exactly(n) | Token::AtMost(n) => *n,
            Token::Group(_, digits) => digits.iter().map(Token::digits).sum(),
            _ => 0,
        }
    }
    /// How Spark's messages name it.
    fn named(&self) -> String {
        match self {
            Token::Exactly(_) | Token::AtMost(_) | Token::Group(..) => "digit sequence".into(),
            Token::Point => ". or D".into(),
            Token::Separator => ", or G".into(),
            Token::Dollar => "$".into(),
            Token::PlusOrMinus => "S".into(),
            Token::Minus => "MI".into(),
            Token::Open | Token::Close => "PR".into(),
            Token::Other(c) => format!("character '{c}''"),
        }
    }
    fn same_kind(&self, other: &Token) -> bool {
        matches!((self, other), (Token::Group(..), Token::Group(..))) || self == other
    }
}

/// A number format, read and checked as Spark's (its text in upper case, as Spark takes it).
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Format {
    text: String,
    tokens: Vec<Token>,
    pub(super) precision: usize,
    pub(super) scale: usize,
}

fn invalid(format: &str, class: &str, why: impl std::fmt::Display) -> String {
    format!("[INVALID_FORMAT.{class}] The format is invalid: '{format}'. {why}")
}

impl Format {
    /// The format, or Spark's words for why it isn't one.
    pub(super) fn read(text: &str) -> std::result::Result<Format, String> {
        let text = text.to_uppercase();
        let chars: Vec<char> = text.chars().collect();
        let mut tokens: Vec<Token> = vec![];
        let (mut i, mut past_point) = (0, false);
        while i < chars.len() {
            match chars[i] {
                c @ ('0' | '9') => {
                    let from = i;
                    i += 1;
                    while i < chars.len() && matches!(chars[i], '0' | '9') {
                        i += 1;
                    }
                    tokens.push(if c == '0' && !past_point { Token::Exactly(i - from) } else { Token::AtMost(i - from) });
                }
                '.' | 'D' => {
                    tokens.push(Token::Point);
                    past_point = true;
                    i += 1;
                }
                ',' | 'G' => {
                    tokens.push(Token::Separator);
                    i += 1;
                }
                '$' => {
                    tokens.push(Token::Dollar);
                    i += 1;
                }
                'S' => {
                    tokens.push(Token::PlusOrMinus);
                    i += 1;
                }
                'M' if chars.get(i + 1) == Some(&'I') => {
                    tokens.push(Token::Minus);
                    i += 2;
                }
                'P' if chars.get(i + 1) == Some(&'R') => {
                    tokens.insert(0, Token::Open);
                    tokens.push(Token::Close);
                    i += 2;
                }
                c => {
                    tokens.push(Token::Other(c));
                    i += 1;
                }
            }
        }
        let mut grouped = vec![];
        let (mut group, mut digits) = (vec![], vec![]);
        for t in tokens {
            match t {
                Token::Exactly(_) | Token::AtMost(_) => {
                    group.push(t.clone());
                    digits.push(t);
                }
                Token::Separator => group.push(t),
                other => {
                    if !group.is_empty() {
                        grouped.push(Token::Group(std::mem::take(&mut group).into_iter().rev().collect(), std::mem::take(&mut digits).into_iter().rev().collect()));
                    }
                    grouped.push(other);
                }
            }
        }
        if !group.is_empty() {
            grouped.push(Token::Group(group.into_iter().rev().collect(), digits.into_iter().rev().collect()));
        }
        let precision = grouped.iter().map(Token::digits).sum();
        let scale = grouped.iter().position(|t| *t == Token::Point).map_or(0, |p| grouped[p..].iter().map(Token::digits).sum());
        let f = Format { text, tokens: grouped, precision, scale };
        f.check()?;
        Ok(f)
    }

    /// Spark's checks of a format (`checkInputDataTypes`), in its order.
    fn check(&self) -> std::result::Result<(), String> {
        let (t, text) = (&self.tokens, self.text.as_str());
        let index = |want: &Token| t.iter().position(|x| x == want);
        let dollar = index(&Token::Dollar);
        let first_digit = t.iter().position(|x| matches!(x, Token::Group(..)));
        let point = index(&Token::Point);
        if text.is_empty() {
            return Err(invalid(text, "EMPTY", "The number format string cannot be empty."));
        }
        let Some(first_digit) = first_digit else { return Err(invalid(text, "WRONG_NUM_DIGIT", "The format string requires at least one number digit.")) };
        if dollar.is_some_and(|d| first_digit < d) {
            return Err(invalid(text, "CUR_MUST_BEFORE_DIGIT", "Currency characters must appear before digits in the number format."));
        }
        if let (Some(p), Some(d)) = (point, dollar) {
            if p < d {
                return Err(invalid(text, "CUR_MUST_BEFORE_DEC", "Currency characters must appear before any decimal point in the number format."));
            }
        }
        let groups = |after: bool| t.iter().enumerate().filter(move |(i, _)| point.map_or(!after, |p| if after { *i > p } else { *i < p })).filter_map(|(_, g)| match g {
            Token::Group(tokens, digits) => Some((tokens, digits)),
            _ => None,
        });
        let apart = |tokens: &Vec<Token>| {
            tokens.iter().enumerate().any(|(j, x)| *x == Token::Separator && (j == 0 || j == tokens.len() - 1 || tokens[j - 1] == Token::Separator || tokens[j + 1] == Token::Separator))
        };
        if groups(false).any(|(tokens, _)| apart(tokens)) {
            return Err(invalid(text, "CONT_THOUSANDS_SEPS", "Thousands separators (, or G) must have digits in between them in the number format."));
        }
        if groups(true).any(|(tokens, digits)| tokens.len() > digits.len()) {
            return Err(invalid(text, "THOUSANDS_SEPS_MUST_BEFORE_DEC", "Thousands separators (, or G) may not appear after the decimal point in the number format."));
        }
        for once in [Token::Point, Token::PlusOrMinus, Token::Minus, Token::Dollar, Token::Close] {
            if t.iter().filter(|x| **x == once).count() > 1 {
                return Err(invalid(text, "WRONG_NUM_TOKEN", format!("At most one {} is allowed in the number format.", once.named())));
            }
        }
        let allowed: [&[Token]; 8] = [
            &[Token::Open],
            &[Token::Minus, Token::PlusOrMinus],
            &[Token::Dollar],
            &[Token::Group(vec![], vec![])],
            &[Token::Point],
            &[Token::Group(vec![], vec![])],
            &[Token::Dollar],
            &[Token::Minus, Token::PlusOrMinus, Token::Close],
        ];
        let mut at = 0;
        for these in allowed {
            if at < t.len() && these.iter().any(|a| a.same_kind(&t[at])) {
                at += 1;
            }
        }
        if at < t.len() {
            return Err(invalid(text, "UNEXPECTED_TOKEN", format!("Found the unexpected {} in the format string; the structure of the format string must match: `[MI|S]` `[$]` `[0|9|G|,]*` `[.|D]` `[0|9]*` `[$]` `[PR|MI|S]`.", t[at].named())));
        }
        Ok(())
    }

    /// Text read in the format, as Spark's `parse`: the DECIMAL's unscaled value at the format's scale, or None where the text
    /// doesn't match it (or makes no number).
    pub(super) fn parse(&self, input: &str) -> Option<i128> {
        let chars: Vec<char> = input.chars().collect();
        let (mut before, mut after) = (String::new(), String::new());
        let (mut past_point, mut opened, mut closed, mut negate, mut at) = (false, false, false, false, 0);
        for token in &self.tokens {
            let c = chars.get(at).copied();
            match token {
                Token::Group(_, digits) => at = digit_groups(digits, &chars, at, past_point, &mut before, &mut after)?,
                Token::Point => {
                    if c == Some('.') {
                        past_point = true;
                        at += 1;
                    }
                }
                Token::Dollar => match c {
                    Some('$') => at += 1,
                    Some(_) => return None,
                    None => {}
                },
                Token::PlusOrMinus => match c {
                    Some('+') => at += 1,
                    Some('-') => {
                        negate = !negate;
                        at += 1;
                    }
                    _ => {}
                },
                Token::Minus => {
                    if c == Some('-') {
                        negate = !negate;
                        at += 1;
                    }
                }
                Token::Open => {
                    if c == Some('<') {
                        if opened {
                            return None;
                        }
                        opened = true;
                        at += 1;
                    }
                }
                Token::Close => {
                    if c == Some('>') {
                        if !opened {
                            return None;
                        }
                        closed = true;
                        negate = !negate;
                        at += 1;
                    }
                }
                _ => return None,
            }
        }
        if at < chars.len() || opened != closed || (before.is_empty() && after.is_empty() && self.scale == 0) {
            return None;
        }
        let digits = format!("{before}{after}{}", "0".repeat(self.scale.saturating_sub(after.len())));
        let digits = digits.trim_start_matches('0');
        if digits.len() > self.precision.max(1) {
            return None; // (more digits than its DECIMAL holds: Spark's would fail to make it)
        }
        let value: i128 = if digits.is_empty() { 0 } else { digits.parse().ok()? };
        Some(if negate { -value } else { value })
    }

    /// A number written in the format, as Spark's `format`: `negative`, and its digits before and after the point (a
    /// plain decimal's text, without its sign). Too many digits for the format are `#`s.
    pub(super) fn write(&self, negative: bool, plain: &str) -> String {
        let (before, after) = plain.split_once('.').unwrap_or((plain, ""));
        let mut before = before.trim_start_matches(['-', '0']).to_string();
        let mut after = after.trim_end_matches('0').to_string();
        let (mut format_before, mut format_after, mut past) = (0, 0, false);
        for t in &self.tokens {
            match t {
                Token::Group(_, digits) => {
                    let n: usize = digits.iter().map(Token::digits).sum();
                    if past {
                        format_after += n;
                    } else {
                        format_before += n;
                    }
                }
                Token::Point => past = true,
                _ => {}
            }
        }
        if format_before < before.len() || format_after < after.len() {
            before = "#".repeat(format_before);
            after = "#".repeat(format_after);
        }
        let before: Vec<char> = format!("{}{before}", " ".repeat(format_before - before.len())).chars().collect();
        let after: Vec<char> = format!("{after}{}", "0".repeat(format_after - after.len())).chars().collect();
        let (mut bi, mut ai, mut past) = (0, 0, false);
        let mut out: Vec<char> = vec![];
        for t in &self.tokens {
            match t {
                Token::Group(tokens, _) => {
                    for g in tokens.iter().rev() {
                        match g {
                            Token::Exactly(n) | Token::AtMost(n) if !past => {
                                for _ in 0..*n {
                                    match before[bi] {
                                        ' ' if matches!(g, Token::Exactly(_)) => out.push('0'),
                                        ' ' => space(&mut out),
                                        c => out.push(c),
                                    }
                                    bi += 1;
                                }
                            }
                            Token::Exactly(n) | Token::AtMost(n) => {
                                for _ in 0..*n {
                                    out.push(after[ai]);
                                    ai += 1;
                                }
                            }
                            _ => {
                                if out.last().is_some_and(|c| c.is_ascii_digit()) {
                                    out.push(',');
                                } else {
                                    space(&mut out);
                                }
                            }
                        }
                    }
                }
                Token::Point => {
                    if out.last() == Some(&' ') {
                        *out.last_mut().expect("a last") = '0';
                    }
                    out.push('.');
                    past = true;
                }
                Token::Dollar => out.push('$'),
                Token::PlusOrMinus => {
                    lone_point(&mut out);
                    sign(&mut out, if negative { '-' } else { '+' });
                }
                Token::Minus => {
                    if negative {
                        lone_point(&mut out);
                        sign(&mut out, '-');
                    } else {
                        out.push(' ');
                    }
                }
                Token::Open => {
                    if negative {
                        out.push('<');
                    }
                }
                Token::Close => {
                    lone_point(&mut out);
                    if negative {
                        sign(&mut out, '>');
                    } else {
                        out.extend([' ', ' ']);
                    }
                }
                _ => {}
            }
        }
        lone_point(&mut out);
        let s: String = out.into_iter().collect();
        if s.is_empty() || s == "+" || s == "-" {
            "0".into()
        } else {
            s
        }
    }
}

/// One run of digits and separators read from `chars` at `at` (Spark's `parseDigitGroups`): its digits kept, before or after
/// the point; where it ends, or None when a group has more digits than the format's (or a `0…` one other than as many).
fn digit_groups(expected: &[Token], chars: &[char], mut at: usize, past_point: bool, before: &mut String, after: &mut String) -> Option<usize> {
    let (mut sizes, mut count): (Vec<usize>, usize) = (vec![], 0);
    let mut ended = false;
    while at < chars.len() {
        let c = chars[at];
        if c.is_whitespace() {
        } else if c.is_ascii_digit() {
            count += 1;
            if past_point { after.push(c) } else { before.push(c) }
        } else if c == ',' {
            sizes.insert(0, count);
            count = 0;
        } else {
            sizes.insert(0, count);
            ended = true;
            break;
        }
        at += 1;
    }
    if !ended {
        sizes.insert(0, count);
    }
    if sizes.len() > expected.len() {
        return None;
    }
    for (i, want) in expected.iter().enumerate() {
        let got = sizes.get(i).copied().unwrap_or(0);
        match want {
            Token::Exactly(n) if got != *n => return None,
            Token::AtMost(n) if got > *n => return None,
            _ => {}
        }
    }
    Some(at)
}

/// A space after a sign or `<` goes before it, so the sign stays beside the digits (Spark's `addSpaceCheckingTrailingCharacters`).
fn space(out: &mut Vec<char>) {
    out.push(' ');
    let mut i = out.len() - 1;
    while i >= 1 && matches!(out[i - 1], '+' | '-' | '<') && out[i] == ' ' {
        out.swap(i - 1, i);
        i -= 1;
    }
}

/// A sign (or `>`) goes before the spaces ahead of it (Spark's `addCharacterCheckingTrailingSpaces`).
fn sign(out: &mut Vec<char>, c: char) {
    out.push(c);
    let mut i = out.len() - 1;
    while i >= 1 && out[i - 1] == ' ' && out[i] == c {
        out.swap(i - 1, i);
        i -= 1;
    }
}

/// A point with no digit after it is a space (Spark's `stripTrailingLoneDecimalPoint`).
fn lone_point(out: &mut [char]) {
    if let Some(i) = out.iter().position(|c| *c == '.') {
        if i == out.len() - 1 || out[i + 1] == ' ' {
            out[i] = ' ';
        }
    }
}

/// The format written in a call, read at planning (Spark takes only a literal one): None for a NULL one.
fn format_of(v: Option<&ScalarValue>, call: &str) -> Result<Option<Format>> {
    match v {
        Some(ScalarValue::Utf8(text) | ScalarValue::LargeUtf8(text) | ScalarValue::Utf8View(text)) => text.as_deref().map(Format::read).transpose().map_err(DataFusionError::Plan),
        Some(ScalarValue::Null) => Ok(None),
        _ => plan_err!("{call}(x, format): the format is text written in the call, as Spark takes it, not a column"),
    }
}

/// Spark's `to_number(text, format)` as `spark_to_number`, and `try_to_number` as `spark_try_to_number`: the text read in the
/// format, a DECIMAL of the format's digits and places. Text that doesn't match it is an error, or NULL for the try one.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkToNumber {
    signature: Signature,
    lenient: bool,
}

impl SparkToNumber {
    pub(super) fn new(lenient: bool) -> SparkToNumber {
        SparkToNumber { signature: Signature::user_defined(Volatility::Immutable), lenient }
    }
    fn call(&self) -> &'static str {
        if self.lenient { "try_to_number" } else { "to_number" }
    }
}

/// A format's DECIMAL type, as Spark's parser gives it (DECIMAL(38, 0) for a NULL format).
fn number_type(f: &Option<Format>) -> Result<DataType> {
    match f {
        Some(f) if f.precision > 38 => plan_err!("[DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION] Decimal precision {} exceeds max precision 38.", f.precision),
        Some(f) => Ok(DataType::Decimal128(f.precision as u8, f.scale as i8)),
        None => Ok(DataType::Decimal128(38, 0)),
    }
}

impl ScalarUDFImpl for SparkToNumber {
    fn name(&self) -> &str {
        if self.lenient { "spark_try_to_number" } else { "spark_to_number" }
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let text = |t: &DataType| matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null);
        match types {
            [x, f] if text(x) && text(f) => Ok(vec![DataType::Utf8, DataType::Utf8]),
            [x, _] if !text(x) => plan_err!("{}(text, format) reads text, not {}", self.call(), super::functions::spark_type(x)),
            _ => plan_err!("{} takes 2 arguments: {}(text, format)", self.call(), self.call()),
        }
    }
    fn return_type(&self, _types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Decimal128(38, 0)) // (`return_field_from_args` has the format's)
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let f = format_of(args.scalar_arguments.get(1).copied().flatten(), self.call())?;
        Ok(Arc::new(Field::new(self.name(), number_type(&f)?, true)))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let ColumnarValue::Scalar(f) = &args.args[1] else { return plan_err!("{}(x, format): the format is written in the call", self.call()) };
        let f = format_of(Some(f), self.call())?;
        let DataType::Decimal128(p, s) = number_type(&f)? else { unreachable!("a DECIMAL") };
        let texts = args.args[0].to_array(n)?;
        let texts = texts.as_string::<i32>();
        let mut out = Vec::with_capacity(n);
        for t in texts.iter() {
            out.push(match (t, &f) {
                (Some(t), Some(f)) => match f.parse(t) {
                    Some(v) => Some(v),
                    None if self.lenient => None,
                    None => return exec_err!("[INVALID_FORMAT.MISMATCH_INPUT] The format is invalid: {}. The input \"STRING\" {t} does not match the format.", f.text),
                },
                _ => None,
            });
        }
        Ok(ColumnarValue::Array(Arc::new(Decimal128Array::from(out).with_precision_and_scale(p, s)?)))
    }
}

/// Spark's `to_char(x, format[, zone])` (and `to_varchar`) as `spark_to_char`: a number written in the format (a DOUBLE as
/// Spark's DECIMAL(30, 15) of it, a FLOAT as its DECIMAL(14, 7), a whole number as it is, text as a DECIMAL(38, 18)), its
/// digits that don't fit the format `#`s; bytes as `'base64'`, `'hex'` or `'utf-8'` text; a date or a timestamp as
/// `date_format` writes it (Java's letters), a timestamp as its wall-clock time in `zone` where one is given (F's session's).
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkToChar {
    signature: Signature,
}

impl SparkToChar {
    pub(super) fn new() -> SparkToChar {
        SparkToChar { signature: Signature::user_defined(Volatility::Immutable) }
    }
}

/// A float's plain decimal text, as Spark casts it to a DECIMAL of `places` (its shortest digits, rounded half up there).
fn float_plain(v: f64, places: usize, of: &str) -> Result<(bool, String)> {
    if !v.is_finite() {
        return exec_err!("[CAST_INVALID_INPUT] {v} cannot be represented as a DECIMAL for to_char");
    }
    let shortest = format!("{}", v.abs());
    let (whole, fraction) = shortest.split_once('.').unwrap_or((&shortest, ""));
    let plain = if fraction.len() <= places {
        shortest.clone()
    } else {
        let digits: String = format!("{whole}{}", &fraction[..places]);
        let mut value: u128 = digits.parse().map_err(|_| DataFusionError::Execution(format!("to_char: {v} as {of}")))?;
        if fraction.as_bytes()[places] >= b'5' {
            value += 1;
        }
        let text = format!("{value:0>width$}", width = places + 1);
        format!("{}.{}", &text[..text.len() - places], &text[text.len() - places..])
    };
    let whole_digits = plain.split('.').next().unwrap_or("").trim_start_matches('0').len();
    let most = if of == "DECIMAL(30, 15)" { 15 } else { 7 };
    if whole_digits > most {
        return exec_err!("[NUMERIC_VALUE_OUT_OF_RANGE] {v} cannot be represented as {of}.");
    }
    Ok((v < 0.0 && plain.trim_matches(['0', '.']) != "", plain))
}

/// A DECIMAL's plain text (no sign) at its scale.
pub(super) fn decimal_plain(v: i128, scale: i8) -> String {
    let digits = v.unsigned_abs().to_string();
    if scale <= 0 {
        return format!("{digits}{}", "0".repeat((-scale) as usize));
    }
    let scale = scale as usize;
    let digits = format!("{digits:0>width$}", width = scale + 1);
    format!("{}.{}", &digits[..digits.len() - scale], &digits[digits.len() - scale..])
}

const BINARY_FORMATS: [&str; 3] = ["base64", "hex", "utf-8"];

impl ScalarUDFImpl for SparkToChar {
    fn name(&self) -> &str {
        "spark_to_char"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        use DataType::*;
        let (x, rest) = match types {
            [x, rest @ ..] if (1..=2).contains(&rest.len()) => (x, rest),
            _ => return plan_err!("to_char takes 2 arguments: to_char(x, format)"),
        };
        if let Some(f) = rest.iter().find(|f| !matches!(f, Utf8 | LargeUtf8 | Utf8View | Null)) {
            return plan_err!("to_char(x, format): the format is text, not {}", super::functions::spark_type(f));
        }
        let x = match x {
            Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 => Int64,
            Float16 | Float32 => Float32,
            Float64 | Decimal128(..) | Binary | Null | Date32 => x.clone(),
            Decimal32(p, s) | Decimal64(p, s) => Decimal128(*p, *s),
            Utf8 | LargeUtf8 | Utf8View => Decimal128(38, 18), // (Spark casts text to its DECIMAL(38, 18))
            LargeBinary | BinaryView | FixedSizeBinary(_) => Binary,
            Date64 => Date32,
            Timestamp(..) => Timestamp(TimeUnit::Microsecond, None), // (an instant, UTC's microseconds, as Pondra keeps it)
            other => return plan_err!("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] to_char(x, format) takes a number, a date, a timestamp or bytes, not {}", super::functions::spark_type(other)),
        };
        Ok(std::iter::once(x).chain(rest.iter().map(|_| Utf8)).collect())
    }
    fn return_type(&self, _types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let f = args.scalar_arguments.get(1).copied().flatten();
        match args.arg_fields[0].data_type() {
            DataType::Binary => {}
            DataType::Date32 | DataType::Timestamp(..) => {
                if let Some(ScalarValue::Utf8(Some(p))) = f {
                    crate::dialect_fns::java_format(p).map_err(|e| DataFusionError::Plan(format!("to_char(x, '{p}'): {e}")))?;
                }
            }
            _ => {
                format_of(f, "to_char")?; // (a bad format is refused at planning, as Spark's is)
            }
        }
        Ok(Arc::new(Field::new(self.name(), DataType::Utf8, true)))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let ColumnarValue::Scalar(f) = &args.args[1] else { return plan_err!("to_char(x, format): the format is written in the call") };
        let x = args.args[0].to_array(n)?;
        let mut out = StringBuilder::with_capacity(n, n * 8);
        if x.data_type() == &DataType::Binary {
            let how = match f {
                ScalarValue::Utf8(Some(h)) => h.to_lowercase(),
                _ => return Ok(ColumnarValue::Array(datafusion::arrow::array::new_null_array(&DataType::Utf8, n))),
            };
            if !BINARY_FORMATS.contains(&how.as_str()) {
                return plan_err!("[INVALID_PARAMETER_VALUE.BINARY_FORMAT] The value of parameter(s) `format` in `to_char` is invalid: expects one of binary formats 'base64', 'hex', 'utf-8', but got '{how}'.");
            }
            for b in x.as_binary::<i32>().iter() {
                match b {
                    None => out.append_null(),
                    Some(b) => out.append_value(match how.as_str() {
                        "base64" => base64_of(b),
                        "hex" => b.iter().map(|x| format!("{x:02X}")).collect(),
                        _ => String::from_utf8_lossy(b).into_owned(),
                    }),
                }
            }
            return Ok(ColumnarValue::Array(Arc::new(out.finish())));
        }
        if matches!(x.data_type(), DataType::Date32 | DataType::Timestamp(..)) {
            let zone = match args.args.get(2) {
                Some(ColumnarValue::Scalar(ScalarValue::Utf8(Some(z)))) => Some(super::zones::zone(z).map_err(DataFusionError::Execution)?),
                _ => None,
            };
            return dated(&x, f, zone.as_ref()).map(|a| ColumnarValue::Array(Arc::new(a)));
        }
        let Some(f) = format_of(Some(f), "to_char")? else {
            return Ok(ColumnarValue::Array(datafusion::arrow::array::new_null_array(&DataType::Utf8, n)));
        };
        let plain: Box<dyn Fn(usize) -> Result<Option<(bool, String)>>> = match x.data_type() {
            DataType::Int64 => {
                let a = x.as_primitive::<Int64Type>().clone();
                Box::new(move |i| Ok(a.is_valid(i).then(|| (a.value(i) < 0, a.value(i).unsigned_abs().to_string()))))
            }
            DataType::Float64 => {
                let a = x.as_primitive::<Float64Type>().clone();
                Box::new(move |i| a.is_valid(i).then(|| float_plain(a.value(i), 15, "DECIMAL(30, 15)")).transpose())
            }
            DataType::Float32 => {
                let a = x.as_primitive::<Float32Type>().clone();
                Box::new(move |i| a.is_valid(i).then(|| float_plain(f64::from(a.value(i)), 7, "DECIMAL(14, 7)")).transpose())
            }
            DataType::Decimal128(_, s) => {
                let (a, s) = (x.as_primitive::<Decimal128Type>().clone(), *s);
                Box::new(move |i| Ok(a.is_valid(i).then(|| (a.value(i) < 0, decimal_plain(a.value(i), s)))))
            }
            DataType::Null => Box::new(|_| Ok(None)),
            other => return exec_err!("to_char of {other}"),
        };
        for i in 0..n {
            match plain(i)? {
                Some((negative, text)) => out.append_value(f.write(negative, &text)),
                None => out.append_null(),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(out.finish())))
    }
}

/// A date or a timestamp as Spark's `date_format(x, pattern)` writes it (Java's letters), a timestamp as its wall-clock time
/// in `zone` where there is one.
fn dated(x: &ArrayRef, pattern: &ScalarValue, zone: Option<&datafusion::arrow::array::timezone::Tz>) -> Result<datafusion::arrow::array::StringArray> {
    let n = x.len();
    let ScalarValue::Utf8(Some(pattern)) = pattern else { return Ok(datafusion::arrow::array::StringArray::new_null(n)) };
    let chrono = crate::dialect_fns::java_format(pattern).map_err(|e| DataFusionError::Execution(format!("to_char(x, '{pattern}'): {e}")))?;
    let at = |i: usize| -> Option<chrono::NaiveDateTime> {
        if x.is_null(i) {
            return None;
        }
        match x.data_type() {
            DataType::Date32 => Date32Type::to_naive_date_opt(x.as_primitive::<Date32Type>().value(i))?.and_hms_opt(0, 0, 0),
            _ => {
                let utc = chrono::DateTime::from_timestamp_micros(x.as_primitive::<TimestampMicrosecondType>().value(i))?.naive_utc();
                Some(zone.map_or(utc, |tz| super::zones::wall(utc, tz)))
            }
        }
    };
    Ok((0..n).map(|i| at(i).map(|t| t.format(&chrono).to_string())).collect())
}

/// Bytes as base64 text, padded, in one line (Spark's `base64`).
fn base64_of(b: &[u8]) -> String {
    const ABC: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(b.len().div_ceil(3) * 4);
    for chunk in b.chunks(3) {
        let v = (u32::from(chunk[0]) << 16) | (u32::from(*chunk.get(1).unwrap_or(&0)) << 8) | u32::from(*chunk.get(2).unwrap_or(&0));
        for k in 0..4 {
            out.push(if k <= chunk.len() { ABC[((v >> (18 - 6 * k)) & 63) as usize] as char } else { '=' });
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Spark's answers (PySpark 4.0.1): formats read and refused in its words, text read in them (None where Spark's
    /// try_to_number is NULL), and numbers written in them.
    #[test]
    fn number_formats_are_spark_s() {
        let parse = |v: &str, f: &str| Format::read(f).unwrap().parse(v);
        let p = |v: &str, f: &str| (Format::read(f).map(|f| (f.precision, f.scale)).unwrap(), parse(v, f));
        assert_eq!(p("454", "999"), ((3, 0), Some(454)));
        assert_eq!(p("454.00", "000D00"), ((5, 2), Some(45400)));
        assert_eq!(p("12,454", "99G999"), ((5, 0), Some(12454)));
        assert_eq!(p("$78.12", "$99.99"), ((4, 2), Some(7812)));
        assert_eq!(p("-12,454.8", "S99,999.9"), ((6, 1), Some(-124548)));
        assert_eq!(p("12,454.8-", "99,999.9S"), ((6, 1), Some(-124548)));
        assert_eq!(p("<12454.8>", "99999.9PR"), ((6, 1), Some(-124548)));
        assert_eq!(parse("12454.8", "99999.9PR"), Some(124548));
        assert_eq!((parse("054", "000"), parse("54", "000"), parse("54", "999")), (Some(54), None, Some(54)));
        assert_eq!((parse("4.5", "9.99"), parse("4.555", "9.99"), parse(".5", "9.9"), parse("5.", "9.9")), (Some(450), None, Some(5), Some(50)));
        assert_eq!((parse("1,234", "9,999"), parse("1234", "9,999"), parse("234", "9,999"), parse("1,23", "9,999")), (Some(1234), None, Some(234), Some(123)));
        assert_eq!((parse("+5", "S9"), parse("-5", "MI9"), parse("5-", "9MI"), parse("+5", "MI9")), (Some(5), Some(-5), Some(-5), None));
        assert_eq!((parse(" 5", "99"), parse("5 ", "99"), parse("$5", "99"), parse("5", "$9"), parse("12.3", "99"), parse("1e3", "9999")), (Some(5), Some(5), None, None, None, None));
        assert_eq!((parse("12", "9.9"), parse("1,234,567", "9G999G999"), parse("12,34", "99,99"), parse("", "99")), (None, Some(1234567), Some(1234), None));
        assert_eq!((parse("1", "0.0"), parse("1", "9D"), parse("1", "99G99D99"), parse("1", "0,9"), parse("1", "9,0"), parse("1", "0009")), (Some(10), Some(1), Some(100), None, Some(1), None));
        let refused = |f: &str| Format::read(f).unwrap_err();
        assert_eq!(refused(""), "[INVALID_FORMAT.EMPTY] The format is invalid: ''. The number format string cannot be empty.");
        assert_eq!(refused("abc"), "[INVALID_FORMAT.WRONG_NUM_DIGIT] The format is invalid: 'ABC'. The format string requires at least one number digit.");
        assert!(refused("9.9.9").ends_with("At most one . or D is allowed in the number format."));
        assert!(refused("S9S").ends_with("At most one S is allowed in the number format."));
        assert!(refused("$$9").ends_with("At most one $ is allowed in the number format."));
        assert!(refused("9S9").contains("Found the unexpected digit sequence in the format string"));
        assert!(refused("L99").contains("Found the unexpected character 'L'' in the format string"));
        assert!(refused(",99").ends_with("Thousands separators (, or G) must have digits in between them in the number format."));
        assert!(refused("99.99,").ends_with("Thousands separators (, or G) may not appear after the decimal point in the number format."));
        assert!(refused("99$").ends_with("Currency characters must appear before digits in the number format."));
        for bad in ["9PR9", "PR99", "MI", "$", "9 9"] {
            assert!(Format::read(bad).is_err(), "{bad}");
        }
        let w = |plain: &str, f: &str| Format::read(f).unwrap().write(plain.starts_with('-'), plain.trim_start_matches('-'));
        for (plain, f, want) in [
            ("78.12", "$99.99", "$78.12"), ("78.125", "$99.99", "$##.##"), ("-78.12", "$99.99", "$78.12"), ("454", "999", "454"), ("454", "00000", "00454"),
            ("454", "99999", "  454"), ("454", "0999", "0454"), ("454", "9099", " 454"), ("12454.8", "99,999.9", "12,454.8"), ("454.8", "99,999.9", "   454.8"),
            ("454.8", "00,000.9", "00,454.8"), ("-12454.8", "S99,999.9", "-12,454.8"), ("12454.8", "S99,999.9", "+12,454.8"), ("12454.8", "99,999.9S", "12,454.8+"),
            ("-12454.8", "99,999.9MI", "12,454.8-"), ("12454.8", "99,999.9MI", "12,454.8 "), ("-12454.8", "MI99,999.9", "-12,454.8"), ("-12454.8", "99999.9PR", "<12454.8>"),
            ("12454.8", "99999.9PR", "12454.8  "), ("123456", "999", "###"), ("-123456", "S999", "-###"), ("0", "999", "   "), ("0", "9.99", "0.00"),
            ("0.5", "9.99", "0.50"), ("0.5", "0.99", "0.50"), ("0.5", ".99", ".50"), ("5", "9", "5"), ("5.5", "9", "#"), ("-0.4", "S9", "-#"), ("1234", "9G999", "1,234"),
            ("1234", "9,999.99", "1,234.00"), ("-1", "999", "  1"), ("-1", "$999", "$  1"), ("-1", "999PR", "  <1>"), ("100", "$999", "$100"), ("1000", "$999", "$###"),
        ] {
            assert_eq!(w(plain, f), want, "{plain} in {f}");
        }
        // (a DOUBLE as Spark's DECIMAL(30, 15) of it, a FLOAT as its DECIMAL(14, 7): 78.12 fits $99.99 as a DOUBLE, not as a FLOAT)
        assert_eq!(float_plain(78.12, 15, "DECIMAL(30, 15)").unwrap(), (false, "78.12".into()));
        assert_eq!(float_plain(f64::from(78.12f32), 7, "DECIMAL(14, 7)").unwrap(), (false, "78.1200027".into()));
        assert_eq!(decimal_plain(-7812, 2), "78.12");
        assert_eq!(base64_of(b"Spark SQL"), "U3BhcmsgU1FM");
    }
}
