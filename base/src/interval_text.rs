//! An interval's text, read and written as Postgres 16 reads and writes it (`parse`, `write`).
//!
//! Read: `'3 days 04:05:06'`, `'1-2'`, `'P1Y2M'`, `'1.75 mons'`, `'5'` (seconds). Each field keeps its own sign, and `ago`
//! negates the fields before it. A fraction cascades into smaller units: a year's into months, a month's into 30-day days, a
//! day's into hours. Nanoseconds are kept. The same unit twice adds up (DuckDB's answer: Postgres refuses it). Arrow's
//! reader refused the clock forms and read some texts otherwise (`'5'` was 5 months, `'0.5 weeks'` lost its days), so a
//! literal (`friendly`) and a text cast to an INTERVAL (`casts::Rounds`) are given `canonical`'s text, which Arrow reads as
//! the interval this module reads.
//!
//! Written: `1 year 2 mons 3 days 04:05:06.5`, `-1 days +01:00:00`, `00:00:00` (`casts`, a cast to text; the Postgres door,
//! which writes an answer's in the session's `IntervalStyle` too, `styled`).
use datafusion::arrow::array::{Array, AsArray};
use datafusion::arrow::datatypes::{
    DataType, DurationMicrosecondType, DurationMillisecondType, DurationNanosecondType, DurationSecondType, IntervalDayTimeType, IntervalMonthDayNano, IntervalMonthDayNanoType, IntervalUnit,
    IntervalYearMonthType, TimeUnit,
};
use datafusion::common::Result;
use std::fmt::Write;

const DAY: u128 = 86_400_000_000_000;
const HOUR: u128 = 3_600_000_000_000;
const MINUTE: u128 = 60_000_000_000;
const SECOND: u128 = 1_000_000_000;
const MILLI: u128 = 1_000_000;
const MICRO: u128 = 1_000;

/// Why a text was refused: it is not an interval (`Syntax`), or a field passed its range (`Range`).
#[derive(Debug, PartialEq)]
enum Fail {
    Syntax,
    Range,
}

/// The months, days and nanoseconds of an interval, kept wide so that sums cannot wrap.
#[derive(Default)]
struct Acc {
    months: i128,
    days: i128,
    nanos: i128,
}

impl Acc {
    /// The interval of these fields, where each is in its range.
    fn interval(&self) -> Result<IntervalMonthDayNano, Fail> {
        Ok(IntervalMonthDayNano::new(
            i32::try_from(self.months).map_err(|_| Fail::Range)?,
            i32::try_from(self.days).map_err(|_| Fail::Range)?,
            i64::try_from(self.nanos).map_err(|_| Fail::Range)?,
        ))
    }

    /// Negates every field, as `ago` does.
    fn negate(&mut self) -> Result<(), Fail> {
        self.months = self.months.checked_neg().ok_or(Fail::Range)?;
        self.days = self.days.checked_neg().ok_or(Fail::Range)?;
        self.nanos = self.nanos.checked_neg().ok_or(Fail::Range)?;
        Ok(())
    }
}

/// One piece of a text: a word, a number, a clock time or a year-month.
enum Tok {
    Word(String),
    Num { neg: bool, int: u128, frac: String },
    /// `short`: hours and minutes alone, `04:05`.
    Time { neg: bool, nanos: u128, short: bool },
    YearMonth { neg: bool, months: u128 },
}

/// A unit a number can be counted in.
#[derive(Clone, Copy)]
enum Unit {
    /// Years, decades, centuries and millennia: this many months each. A fraction rounds to whole months.
    Months(u128),
    /// A month: a fraction goes to days (30 to a month), and what is left to nanoseconds.
    Month,
    Week,
    Day,
    /// Hours, minutes, seconds and smaller: this many nanoseconds each.
    Clock(u128),
}

/// Reads `text` as an interval, or says why it cannot be read, in Postgres's words.
pub fn parse(text: &str) -> Result<IntervalMonthDayNano, String> {
    read_as(text, Unit::Clock(SECOND), false).map_err(|fail| said(fail, text))
}

/// Why `text` was refused, in Postgres's words.
fn said(fail: Fail, text: &str) -> String {
    match fail {
        Fail::Syntax => format!("invalid input syntax for type interval: \"{text}\""),
        Fail::Range => format!("interval field value out of range: \"{text}\""),
    }
}

/// The SQLSTATE of `parse`'s refusal: 22015 for a field past its range, 22007 for a text that is no interval.
pub fn code(refusal: &str) -> &'static str {
    if refusal.starts_with("interval field value out of range") { "22015" } else { "22007" }
}

/// `text` read as an interval (`parse`) and written as the plain text Arrow's reader takes for the same interval:
/// `14 months 3 days 14706500000000 nanoseconds`, `0 seconds`. A text both of Arrow's readers (a CAST's, whose bare number
/// is months, and an `INTERVAL '…'`'s, whose bare number is seconds) read as that interval is kept as it is written
/// (`'30 minutes'`), so a statement kept as text, a view's or a window's, keeps its own words.
pub fn canonical(text: &str) -> Result<String, String> {
    use datafusion::arrow::compute::kernels::cast_utils::{parse_interval_month_day_nano_config as arrow, IntervalParseConfig, IntervalUnit};
    let i = parse(text)?;
    if [IntervalUnit::Month, IntervalUnit::Second].into_iter().all(|unit| arrow(text, IntervalParseConfig::new(unit)).is_ok_and(|a| a == i)) {
        return Ok(text.to_string());
    }
    Ok(plain(i))
}

/// An interval in the words that both of Arrow's readers take.
fn plain(i: IntervalMonthDayNano) -> String {
    let parts: Vec<String> = [(i64::from(i.months), "months"), (i64::from(i.days), "days"), (i.nanoseconds, "nanoseconds")].iter().filter(|(v, _)| *v != 0).map(|(v, u)| format!("{v} {u}")).collect();
    if parts.is_empty() { "0 seconds".to_string() } else { parts.join(" ") }
}

/// The text of an `INTERVAL '…' DAY` or an `INTERVAL '…' HOUR TO MINUTE` read as Postgres reads it: `least`, the last unit
/// named, is that of a number that has none, and what is smaller than it is cut (`'1.5' DAY` is 1 day, `'1 day 5 hours' DAY`
/// too); `digits`: how many a second keeps. `clock`: whether `'04:05'` is minutes and seconds (MINUTE TO SECOND). DuckDB's other
/// units take a number alone: whole weeks, quarters, decades, centuries, millennia and microseconds, or milliseconds. Written
/// as Arrow reads it, as `canonical` writes it.
pub fn counted(text: &str, least: &str, clock: bool, digits: Option<u32>) -> Result<String, String> {
    in_units(text, least, clock, digits).map(plain).map_err(|fail| said(fail, text))
}

fn in_units(text: &str, least: &str, clock: bool, digits: Option<u32>) -> Result<IntervalMonthDayNano, Fail> {
    let (unit, step) = match least {
        "year" => (Unit::Months(12), 0),
        "month" => (Unit::Month, 0),
        "day" => (Unit::Day, 0),
        "hour" => (Unit::Clock(HOUR), HOUR as i64),
        "minute" => (Unit::Clock(MINUTE), MINUTE as i64),
        "second" => (Unit::Clock(SECOND), 10i64.pow(9 - digits.unwrap_or(9).min(9))),
        _ => return alone(text, least),
    };
    let mut i = read_as(text, unit, clock)?;
    if least == "second" {
        i.nanoseconds = i.nanoseconds.checked_add(i.nanoseconds.signum() * (step / 2)).ok_or(Fail::Range)?; // (its digits: the nearest, a half away from zero)
    }
    i.nanoseconds = if step == 0 { 0 } else { i.nanoseconds - i.nanoseconds % step };
    if matches!(least, "year" | "month") {
        i.days = 0;
    }
    if least == "year" {
        i.months -= i.months % 12;
    }
    Ok(i)
}

/// `text`, a number alone, of one of DuckDB's units.
fn alone(text: &str, unit: &str) -> Result<IntervalMonthDayNano, Fail> {
    let [Tok::Num { neg, int, frac }] = &tokens(text)?[..] else { return Err(Fail::Syntax) };
    let (unit, frac) = match unit {
        "quarter" => (Unit::Months(3), ""),
        "millisecond" => (Unit::Clock(MILLI), frac.as_str()),
        _ => (unit_of(unit).ok_or(Fail::Syntax)?, ""),
    };
    let mut acc = Acc::default();
    apply(&mut acc, unit, *neg, *int, frac)?;
    acc.interval()
}

/// Row `i` of an array of intervals, in any of Arrow's units, or of times between instants (`interval_math::apart`). None: another type's.
pub fn at(a: &dyn Array, i: usize) -> Result<Option<IntervalMonthDayNano>> {
    Ok(Some(match a.data_type() {
        DataType::Interval(IntervalUnit::MonthDayNano) => a.as_primitive::<IntervalMonthDayNanoType>().value(i),
        DataType::Interval(IntervalUnit::YearMonth) => IntervalMonthDayNano::new(a.as_primitive::<IntervalYearMonthType>().value(i), 0, 0),
        DataType::Interval(IntervalUnit::DayTime) => {
            let v = a.as_primitive::<IntervalDayTimeType>().value(i);
            IntervalMonthDayNano::new(0, v.days, i64::from(v.milliseconds) * 1_000_000)
        }
        DataType::Duration(unit) => {
            let v = match unit {
                TimeUnit::Second => a.as_primitive::<DurationSecondType>().value(i),
                TimeUnit::Millisecond => a.as_primitive::<DurationMillisecondType>().value(i),
                TimeUnit::Microsecond => a.as_primitive::<DurationMicrosecondType>().value(i),
                TimeUnit::Nanosecond => a.as_primitive::<DurationNanosecondType>().value(i),
            };
            crate::interval_math::apart(v, unit)?
        }
        _ => return Ok(None),
    }))
}

/// An interval as Postgres writes it (its default `IntervalStyle`, `postgres`): years and months of its months, its days,
/// then its time as `hh:mm:ss` with the fraction's digits (none for a whole second, up to nine), the time left out when it is
/// zero and anything else is not. Each part has its sign; a positive part after a negative one is written with `+`
/// (`-1 days +01:00:00`). A unit is plural but for 1 (`1 day`, `-1 days`).
pub fn write(i: IntervalMonthDayNano) -> String {
    let mut out = String::new();
    let (mut first, mut after_negative) = (true, false);
    for (v, unit) in [(i.months / 12, "year"), (i.months % 12, "mon"), (i.days, "day")] {
        if v != 0 {
            let _ = write!(out, "{}{}{v} {unit}{}", if first { "" } else { " " }, if after_negative && v > 0 { "+" } else { "" }, if v == 1 { "" } else { "s" });
            (first, after_negative) = (false, v < 0);
        }
    }
    if first || i.nanoseconds != 0 {
        let sign = if i.nanoseconds < 0 { "-" } else if after_negative { "+" } else { "" };
        let n = i.nanoseconds.unsigned_abs();
        let fraction = match n % 1_000_000_000 {
            0 => String::new(),
            f => format!(".{f:09}").trim_end_matches('0').to_string(),
        };
        let _ = write!(out, "{}{sign}{:02}:{:02}:{:02}{fraction}", if first { "" } else { " " }, n / 3_600_000_000_000, n / 60_000_000_000 % 60, n / 1_000_000_000 % 60);
    }
    out
}

/// How an interval is written: Postgres's four `IntervalStyle`s.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Style {
    Postgres,
    Verbose,
    SqlStandard,
    Iso,
}

impl Style {
    /// The style the setting names, in any case; None: no style of Postgres's.
    pub fn named(name: &str) -> Option<Style> {
        [("postgres", Style::Postgres), ("postgres_verbose", Style::Verbose), ("sql_standard", Style::SqlStandard), ("iso_8601", Style::Iso)].into_iter().find(|(n, _)| n.eq_ignore_ascii_case(name)).map(|(_, s)| s)
    }
}

/// An interval in `style`, as Postgres's EncodeInterval writes it: `1 day 02:00:00` is `@ 1 day 2 hours`, `1 2:00:00` or
/// `P1DT2H`.
pub fn styled(i: IntervalMonthDayNano, style: Style) -> String {
    let (ns, second) = (i.nanoseconds, SECOND as i64);
    // (each with its sign: the clock's all have the same)
    let (year, mon, day, hour, min, sec, fraction) =
        (i.months / 12, i.months % 12, i.days, ns / (3600 * second), ns / (60 * second) % 60, ns / second % 60, ns % second);
    let seconds = |width: usize| {
        let whole = format!("{:0width$}", sec.abs());
        if fraction == 0 { whole } else { format!("{whole}.{:09}", fraction.abs()).trim_end_matches('0').to_string() }
    };
    let counted: [(i64, &str, char); 5] = [(year.into(), "year", 'Y'), (mon.into(), "mon", 'M'), (day.into(), "day", 'D'), (hour, "hour", 'H'), (min, "min", 'M')];
    let timed = ns % (60 * second) != 0; // (it has seconds, or a part of one)
    let zero = i.months == 0 && day == 0 && ns == 0;
    let mut out = String::new();
    match style {
        Style::Postgres => return write(i),
        // (`ago` where the first part is negative: each part after it then says its sign against that one)
        Style::Verbose => {
            let ago = counted.iter().map(|(v, ..)| *v).find(|v| *v != 0).unwrap_or(ns) < 0;
            out.push('@');
            for (v, unit, _) in counted {
                let v = if ago { -v } else { v };
                if v != 0 {
                    let _ = write!(out, " {v} {unit}{}", if v == 1 { "" } else { "s" });
                }
            }
            if timed {
                let _ = write!(out, " {}{} sec{}", if (ns < 0) != ago { "-" } else { "" }, seconds(1), if sec.abs() == 1 && fraction == 0 { "" } else { "s" });
            }
            out += if zero { " 0" } else if ago { " ago" } else { "" };
        }
        // (the standard's own, a year-month or a day-time of one sign, has one sign before it; any other says each part's)
        Style::SqlStandard => {
            let clock = format!("{}:{:02}:{}", hour.abs(), min.abs(), seconds(2));
            let sign = |negative: bool| if negative { '-' } else { '+' };
            let (negative, positive) = (i.months < 0 || day < 0 || ns < 0, i.months > 0 || day > 0 || ns > 0);
            if (negative && positive) || (i.months != 0 && (day != 0 || ns != 0)) {
                let _ = write!(out, "{}{}-{} {}{} {}{clock}", sign(i.months < 0), year.abs(), mon.abs(), sign(day < 0), day.unsigned_abs(), sign(ns < 0));
            } else if zero {
                out.push('0');
            } else {
                out += if negative { "-" } else { "" };
                let _ = match () {
                    _ if i.months != 0 => write!(out, "{}-{}", year.abs(), mon.abs()),
                    _ if day != 0 => write!(out, "{} {clock}", day.unsigned_abs()),
                    _ => write!(out, "{clock}"),
                };
            }
        }
        Style::Iso if zero => out += "PT0S",
        Style::Iso => {
            out.push('P');
            for (n, (v, _, unit)) in counted.into_iter().enumerate() {
                if n == 3 && ns != 0 {
                    out.push('T'); // (the clock's part)
                }
                if v != 0 {
                    let _ = write!(out, "{v}{unit}");
                }
            }
            if timed {
                let _ = write!(out, "{}{}S", if ns < 0 { "-" } else { "" }, seconds(1));
            }
        }
    }
    out
}

/// `text` as an interval: a number at its end with no unit counts in `bare`, and with `clock` a time of two parts is minutes
/// and seconds.
fn read_as(text: &str, bare: Unit, clock: bool) -> Result<IntervalMonthDayNano, Fail> {
    let mut s = text.trim();
    if let Some(rest) = s.strip_prefix('@') {
        s = rest.trim_start();
    }
    let mut acc = Acc::default();
    match s.strip_prefix('P') {
        Some(body) => iso(body, &mut acc)?,
        None => generic(s, &mut acc, bare, clock)?,
    }
    acc.interval()
}

/// Reads an ISO 8601 text, given without its `P`: the `yyyy-mm-ddThh:mm:ss` form, or designators.
fn iso(body: &str, acc: &mut Acc) -> Result<(), Fail> {
    match body.find('-') {
        Some(p) if digits_only(&body[..p]) => alternative(body, acc),
        _ => designators(body, acc),
    }
}

/// Reads `yyyy-mm-dd` with an optional `Thh:mm:ss[.frac]`.
fn alternative(body: &str, acc: &mut Acc) -> Result<(), Fail> {
    let (date, time) = match body.split_once('T') {
        Some((d, t)) => (d, Some(t)),
        None => (body, None),
    };
    let parts: Vec<&str> = date.split('-').collect();
    if parts.len() != 3 || !parts.iter().all(|p| digits_only(p)) {
        return Err(Fail::Syntax);
    }
    add(&mut acc.months, years_months(digits_value(parts[0])?, digits_value(parts[1])?)?, false)?;
    add(&mut acc.days, digits_value(parts[2])?, false)?;
    if let Some(t) = time {
        if t.split(':').count() != 3 {
            return Err(Fail::Syntax);
        }
        add(&mut acc.nanos, clock_nanos(t)?, false)?;
    }
    Ok(())
}

/// Reads `P[nY][nM][nW][nD][T[nH][nM][nS]]`. Each designator appears at most once, in order.
fn designators(body: &str, acc: &mut Acc) -> Result<(), Fail> {
    let b = body.as_bytes();
    let mut i = 0;
    let (mut in_time, mut date_rank, mut time_rank) = (false, -1i8, -1i8);
    let (mut numbers, mut time_numbers) = (0, 0);
    while i < b.len() {
        if b[i].to_ascii_uppercase() == b'T' {
            if in_time {
                return Err(Fail::Syntax);
            }
            in_time = true;
            i += 1;
            continue;
        }
        let neg = b[i] == b'-';
        if b[i] == b'-' || b[i] == b'+' {
            i += 1;
        }
        let start = i;
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
        }
        if i == start {
            return Err(Fail::Syntax);
        }
        let int = &body[start..i];
        let mut frac = "";
        if i < b.len() && b[i] == b'.' {
            i += 1;
            let fstart = i;
            while i < b.len() && b[i].is_ascii_digit() {
                i += 1;
            }
            if i == fstart {
                return Err(Fail::Syntax);
            }
            frac = &body[fstart..i];
        }
        let Some(&designator) = b.get(i) else {
            return Err(Fail::Syntax); // A number with no designator after it.
        };
        i += 1;
        let (unit, rank) = iso_designator(designator.to_ascii_uppercase(), in_time).ok_or(Fail::Syntax)?;
        let last = if in_time { &mut time_rank } else { &mut date_rank };
        if rank <= *last {
            return Err(Fail::Syntax);
        }
        *last = rank;
        numbers += 1;
        if in_time {
            time_numbers += 1;
        }
        apply(acc, unit, neg, digits_value(int)?, frac)?;
    }
    if numbers == 0 || (in_time && time_numbers == 0) {
        return Err(Fail::Syntax);
    }
    Ok(())
}

/// The unit of an ISO designator, with its place in the order it must come in.
fn iso_designator(d: u8, in_time: bool) -> Option<(Unit, i8)> {
    if in_time {
        match d {
            b'H' => Some((Unit::Clock(HOUR), 0)),
            b'M' => Some((Unit::Clock(MINUTE), 1)),
            b'S' => Some((Unit::Clock(SECOND), 2)),
            _ => None,
        }
    } else {
        match d {
            b'Y' => Some((Unit::Months(12), 0)),
            b'M' => Some((Unit::Month, 1)),
            b'W' => Some((Unit::Week, 2)),
            b'D' => Some((Unit::Day, 3)),
            _ => None,
        }
    }
}

/// Reads the words, numbers, times and year-months of a plain text, such as `1 day -01:00:00 ago` (`bare`, `clock`: `read_as`'s).
fn generic(s: &str, acc: &mut Acc, bare: Unit, clock: bool) -> Result<(), Fail> {
    let toks = tokens(s)?;
    let mut values = 0;
    let mut i = 0;
    while let Some(tok) = toks.get(i) {
        let mut step = 1;
        match tok {
            Tok::Word(w) if w == "ago" && i + 1 == toks.len() && values > 0 => acc.negate()?,
            Tok::Word(_) => return Err(Fail::Syntax),
            Tok::Time { nanos, short: true, .. } if clock && *nanos >= 60 * HOUR => return Err(Fail::Range), // (`'100:20' MINUTE TO SECOND`)
            Tok::Time { neg, nanos, short } => add(&mut acc.nanos, if clock && *short { *nanos / 60 } else { *nanos }, *neg)?,
            Tok::YearMonth { neg, months } => add(&mut acc.months, *months, *neg)?,
            Tok::Num { neg, int, frac } => {
                // A number takes the unit after it, is days before a time, and is seconds at the end.
                let unit = match toks.get(i + 1) {
                    Some(Tok::Word(w)) => {
                        step = 2;
                        unit_of(w).ok_or(Fail::Syntax)?
                    }
                    Some(Tok::Time { .. }) => Unit::Day,
                    // (`'3 4' DAY TO HOUR`: days before a bare number of hours)
                    Some(Tok::Num { .. }) if i + 2 == toks.len() && matches!(bare, Unit::Clock(HOUR)) => Unit::Day,
                    None => bare,
                    Some(_) => return Err(Fail::Syntax),
                };
                apply(acc, unit, *neg, *int, frac)?;
            }
        }
        values += 1;
        i += step;
    }
    if values == 0 {
        return Err(Fail::Syntax);
    }
    Ok(())
}

/// Splits each whitespace-separated word into its pieces and classifies them.
fn tokens(s: &str) -> Result<Vec<Tok>, Fail> {
    let mut out = Vec::new();
    for word in s.split_whitespace() {
        for chunk in chunks(word) {
            out.push(classify(chunk)?);
        }
    }
    Ok(out)
}

/// Cuts a word where letters meet non-letters, so `1day` is `1` and `day`.
fn chunks(word: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut start = 0;
    let mut prev_alpha = None;
    for (i, c) in word.char_indices() {
        let alpha = c.is_ascii_alphabetic();
        if prev_alpha.is_some_and(|p| p != alpha) {
            out.push(&word[start..i]);
            start = i;
        }
        prev_alpha = Some(alpha);
    }
    out.push(&word[start..]);
    out
}

fn classify(chunk: &str) -> Result<Tok, Fail> {
    if chunk.bytes().all(|b| b.is_ascii_alphabetic()) {
        return Ok(Tok::Word(chunk.to_ascii_lowercase()));
    }
    let (neg, rest) = strip_sign(chunk);
    if rest.contains(':') {
        Ok(Tok::Time { neg, nanos: clock_nanos(rest)?, short: rest.matches(':').count() == 1 && !rest.contains('.') })
    } else if rest.contains('-') {
        year_month(neg, rest)
    } else {
        number(neg, rest)
    }
}

fn strip_sign(s: &str) -> (bool, &str) {
    match s.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, s.strip_prefix('+').unwrap_or(s)),
    }
}

/// `Y-M`, such as `1-2` (14 months).
fn year_month(neg: bool, rest: &str) -> Result<Tok, Fail> {
    let parts: Vec<&str> = rest.split('-').collect();
    if parts.len() != 2 || !digits_only(parts[0]) || !digits_only(parts[1]) {
        return Err(Fail::Syntax);
    }
    let months = years_months(digits_value(parts[0])?, digits_value(parts[1])?)?;
    Ok(Tok::YearMonth { neg, months })
}

/// A decimal number such as `1.5`, `-.5` or `5`. An exponent is not one.
fn number(neg: bool, rest: &str) -> Result<Tok, Fail> {
    let has_dot = rest.contains('.');
    let (int, frac) = rest.split_once('.').unwrap_or((rest, ""));
    if !(digits_only(int) || (int.is_empty() && has_dot)) || (has_dot && !digits_only(frac)) {
        return Err(Fail::Syntax);
    }
    Ok(Tok::Num { neg, int: digits_value(int)?, frac: frac.to_string() })
}

/// Reads `H:MM`, `H:MM:SS[.frac]` or `MM:SS.frac`, without its sign. Minutes must be below 60 and seconds at most 60.
fn clock_nanos(text: &str) -> Result<u128, Fail> {
    let mut parts: Vec<&str> = text.split(':').collect();
    if parts.len() == 2 && parts[1].contains('.') {
        parts.insert(0, "0"); // (a fraction is a second's: `04:05.5`)
    }
    if parts.len() < 2 || parts.len() > 3 || !digits_only(parts[0]) || parts[1].len() > 2 || !digits_only(parts[1]) {
        return Err(Fail::Syntax);
    }
    let hours = digits_value(parts[0])?;
    let minutes = digits_value(parts[1])?;
    if minutes > 59 {
        return Err(Fail::Range);
    }
    let (seconds, frac) = if parts.len() == 3 {
        let (sec, frac) = parts[2].split_once('.').unwrap_or((parts[2], ""));
        if sec.len() > 2 || !digits_only(sec) || (parts[2].contains('.') && !digits_only(frac)) {
            return Err(Fail::Syntax);
        }
        let seconds = digits_value(sec)?;
        if seconds > 60 {
            return Err(Fail::Range);
        }
        (seconds, frac)
    } else {
        (0, "")
    };
    let whole = hours
        .checked_mul(HOUR)
        .and_then(|h| h.checked_add(minutes * MINUTE))
        .and_then(|hm| hm.checked_add(seconds * SECOND))
        .ok_or(Fail::Range)?;
    whole.checked_add(round_up(frac, SECOND)).ok_or(Fail::Range)
}

/// Adds a field's magnitude to an accumulator, with the field's sign.
fn add(acc: &mut i128, mag: u128, neg: bool) -> Result<(), Fail> {
    let m = i128::try_from(mag).map_err(|_| Fail::Range)?;
    let v = if neg { -m } else { m };
    *acc = acc.checked_add(v).ok_or(Fail::Range)?;
    Ok(())
}

/// Adds a number of nanoseconds as whole days and the time left over.
fn split_days(acc: &mut Acc, total: u128, neg: bool) -> Result<(), Fail> {
    add(&mut acc.days, total / DAY, neg)?;
    add(&mut acc.nanos, total % DAY, neg)
}

/// Adds `int.frac` of `unit` to the accumulator, cascading the fraction into smaller units.
fn apply(acc: &mut Acc, unit: Unit, neg: bool, int: u128, frac: &str) -> Result<(), Fail> {
    match unit {
        Unit::Months(per) => {
            let months = int
                .checked_mul(per)
                .and_then(|w| w.checked_add(round_even(frac, per)))
                .ok_or(Fail::Range)?;
            add(&mut acc.months, months, neg)
        }
        Unit::Month => {
            add(&mut acc.months, int, neg)?;
            split_days(acc, round_up(frac, 30 * DAY), neg)
        }
        Unit::Week => {
            add(&mut acc.days, int.checked_mul(7).ok_or(Fail::Range)?, neg)?;
            split_days(acc, round_up(frac, 7 * DAY), neg)
        }
        Unit::Day => {
            add(&mut acc.days, int, neg)?;
            split_days(acc, round_up(frac, DAY), neg)
        }
        Unit::Clock(per) => {
            let nanos = int
                .checked_mul(per)
                .and_then(|w| w.checked_add(round_up(frac, per)))
                .ok_or(Fail::Range)?;
            add(&mut acc.nanos, nanos, neg)
        }
    }
}

fn unit_of(word: &str) -> Option<Unit> {
    Some(match word {
        "y" | "yr" | "yrs" | "year" | "years" => Unit::Months(12),
        "dec" | "decs" | "decade" | "decades" => Unit::Months(120),
        "c" | "cent" | "century" | "centuries" => Unit::Months(1200),
        "mil" | "mils" | "millennium" | "millennia" | "millenniums" => Unit::Months(12000),
        "mon" | "mons" | "month" | "months" => Unit::Month,
        "w" | "week" | "weeks" => Unit::Week,
        "d" | "day" | "days" => Unit::Day,
        "h" | "hr" | "hrs" | "hour" | "hours" => Unit::Clock(HOUR),
        "m" | "min" | "mins" | "minute" | "minutes" => Unit::Clock(MINUTE),
        "s" | "sec" | "secs" | "second" | "seconds" => Unit::Clock(SECOND),
        "ms" | "msec" | "msecs" | "millisecond" | "milliseconds" => Unit::Clock(MILLI),
        "us" | "usec" | "usecs" | "microsecond" | "microseconds" => Unit::Clock(MICRO),
        "ns" | "nsec" | "nsecs" | "nanosecond" | "nanoseconds" => Unit::Clock(1),
        _ => return None,
    })
}

/// `y` years and `m` months, as months.
fn years_months(y: u128, m: u128) -> Result<u128, Fail> {
    y.checked_mul(12).and_then(|v| v.checked_add(m)).ok_or(Fail::Range)
}

/// `0.frac` of `unit`, rounded half up. Done digit by digit, so no precision is lost.
fn round_up(frac: &str, unit: u128) -> u128 {
    (floor_scaled(frac, 2 * unit) + 1) / 2
}

/// `per` months times the fraction, rounded half to even.
fn round_even(frac: &str, per: u128) -> u128 {
    let whole = floor_scaled(frac, per);
    if floor_scaled(frac, 2 * per) % 2 == 0 {
        return whole; // The fraction is below a half.
    }
    // At least a half. Exactly a half when 2 * per * frac is an odd whole number.
    let digits = frac.trim_end_matches('0');
    let exact_half = if digits.len() <= 18 {
        let den = 10u128.pow(digits.len() as u32);
        let n = digits.bytes().fold(0u128, |v, d| v * 10 + u128::from(d.saturating_sub(b'0')));
        let num = 2 * per * n;
        num % den == 0 && (num / den) % 2 == 1
    } else {
        false // A fraction this long cannot be an exact half of a month.
    };
    if exact_half && whole % 2 == 0 {
        whole
    } else {
        whole + 1
    }
}

/// `unit` times the fraction `0.frac`, floored. Works from the last digit back, so every step fits in a u128.
fn floor_scaled(frac: &str, unit: u128) -> u128 {
    frac.bytes().rev().fold(0, |t, d| (u128::from(d.saturating_sub(b'0')) * unit + t) / 10)
}

/// The value of a string of digits. Overflow is a range error.
fn digits_value(s: &str) -> Result<u128, Fail> {
    s.bytes().try_fold(0u128, |v, d| {
        v.checked_mul(10).and_then(|x| x.checked_add(u128::from(d.saturating_sub(b'0')))).ok_or(Fail::Range)
    })
}

fn digits_only(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Postgres 16's answers, and DuckDB 2.0's for the units that Postgres hasn't.
    #[test]
    fn a_text_is_read_in_its_unit_and_cut_there() {
        for (text, least, clock, digits, answer) in [
            ("1.5", "year", false, None, "1 year"),
            ("1.5", "month", false, None, "1 mon"),
            ("1.5", "day", false, None, "1 day"),
            ("-1.5", "hour", false, None, "-01:00:00"),
            ("1.5", "minute", false, None, "00:01:00"),
            ("1.5", "second", false, None, "00:00:01.5"),
            ("1 day 5 hours 30 minutes", "day", false, None, "1 day"),
            ("1 day 5 hours 30 minutes 10 seconds", "minute", false, None, "1 day 05:30:00"),
            ("1 year 5 months 3 days", "month", false, None, "1 year 5 mons"),
            ("1 year 5 months 3 days", "year", false, None, "1 year"),
            ("1-5", "month", false, None, "1 year 5 mons"),
            ("26 hours", "day", false, None, "00:00:00"),
            ("3 04:05", "minute", false, None, "3 days 04:05:00"),
            ("04:05", "second", true, None, "00:04:05"),
            ("04:05", "second", false, None, "04:05:00"),
            ("4:05.5", "second", true, None, "00:04:05.5"),
            ("1 day 4:05.25", "second", false, None, "1 day 00:04:05.25"),
            ("59:20", "second", true, None, "00:59:20"),
            ("3 4", "hour", false, None, "3 days 04:00:00"),
            ("1.23456", "second", false, Some(2), "00:00:01.23"),
            ("-1.235", "second", false, Some(2), "-00:00:01.24"),
            ("1.5", "quarter", false, None, "3 mons"),
            ("1.5", "week", false, None, "7 days"),
            ("-1.5", "decade", false, None, "-10 years"),
            ("1.5", "millisecond", false, None, "00:00:00.0015"),
            ("1.5", "microsecond", false, None, "00:00:00.000001"),
        ] {
            assert_eq!(write(parse(&counted(text, least, clock, digits).unwrap()).unwrap()), answer, "{text} {least}");
        }
        assert_eq!(counted("3 4", "day", false, None).unwrap_err(), "invalid input syntax for type interval: \"3 4\"");
        assert_eq!(code(&counted("99999999999", "year", false, None).unwrap_err()), "22015");
        assert!(counted("1 day", "week", false, None).is_err());
        assert_eq!(code(&counted("60:20", "second", true, None).unwrap_err()), "22015"); // (a MINUTE TO SECOND's minutes)
    }

    /// Postgres 16's text of each (checked 12-06), and nanoseconds past its microseconds.
    #[test]
    fn writes_as_postgres_does() {
        let i = |m, d, n| IntervalMonthDayNano::new(m, d, n);
        for (v, text) in [
            (i(0, 1, 7_200_000_000_000), "1 day 02:00:00"),
            (i(14, 3, 14_706_500_000_000), "1 year 2 mons 3 days 04:05:06.5"),
            (i(0, -1, 0), "-1 days"),
            (i(0, 0, 5_400_000_000_000), "01:30:00"),
            (i(0, 0, 0), "00:00:00"),
            (i(0, -1, 3_600_000_000_000), "-1 days +01:00:00"),
            (i(0, 0, 129_600_000_000_000), "36:00:00"),
            (i(-25, 0, 0), "-2 years -1 mons"),
            (i(0, 0, 1_500_000_000), "00:00:01.5"),
            (i(0, 0, 1_000), "00:00:00.000001"),
            (i(0, 0, -60_000_000_000), "-00:01:00"),
            (i(-1, 1, 0), "-1 mons +1 day"),
            (i(0, 1, -1_500_000_000), "1 day -00:00:01.5"),
            (i(0, 0, 1), "00:00:00.000000001"),
            (i(12, 0, 0), "1 year"),
        ] {
            assert_eq!(write(v), text);
        }
        assert_eq!(canonical("1 year 2 mons 3 days 04:05:06.5").unwrap(), "14 months 3 days 14706500000000 nanoseconds");
        assert_eq!(canonical("0 days").unwrap(), "0 days");
        assert_eq!(canonical("0").unwrap(), "0");
        // (a text Arrow reads as Postgres does is kept as written; a bare number is seconds, a CAST's reader's months)
        assert_eq!(canonical("30 minutes").unwrap(), "30 minutes");
        assert_eq!(canonical("1 day 2 hours").unwrap(), "1 day 2 hours");
        assert_eq!(canonical("5").unwrap(), "5000000000 nanoseconds");
        assert_eq!(canonical("0.5 weeks").unwrap(), "3 days 43200000000000 nanoseconds");
        assert!(canonical("abc").is_err());
    }

    /// The time between two instants counts its days, whatever its unit, and any of Arrow's intervals is read.
    #[test]
    fn a_time_between_instants_counts_its_days() {
        use datafusion::arrow::array::{ArrayRef, DurationMicrosecondArray, DurationNanosecondArray, DurationSecondArray, Int64Array, IntervalYearMonthArray};
        let text = |a: ArrayRef| at(a.as_ref(), 0).unwrap().map(write);
        assert_eq!(text(std::sync::Arc::new(DurationSecondArray::from(vec![86_405]))).as_deref(), Some("1 day 00:00:05"));
        assert_eq!(text(std::sync::Arc::new(DurationMicrosecondArray::from(vec![-90_000_500_000]))).as_deref(), Some("-1 days -01:00:00.5"));
        assert_eq!(text(std::sync::Arc::new(DurationNanosecondArray::from(vec![1_000]))).as_deref(), Some("00:00:00.000001"));
        assert_eq!(text(std::sync::Arc::new(IntervalYearMonthArray::from(vec![14]))).as_deref(), Some("1 year 2 mons"));
        assert_eq!(text(std::sync::Arc::new(Int64Array::from(vec![1]))), None);
    }

    /// Postgres 16's text of each in its three other styles (`postgres_verbose`, `sql_standard`, `iso_8601`), each given by
    /// its months, days and microseconds: under `sql_standard` a text's first minus is every field's.
    #[test]
    fn writes_every_style_as_postgres_does() {
        for (months, days, micros, verbose, standard, iso) in [
            (0, 1, 7_200_000_000_i64, "@ 1 day 2 hours", "1 2:00:00", "P1DT2H"),
            (14, 3, 14_706_500_000, "@ 1 year 2 mons 3 days 4 hours 5 mins 6.5 secs", "+1-2 +3 +4:05:06.5", "P1Y2M3DT4H5M6.5S"),
            (0, -1, 0, "@ 1 day ago", "-1 0:00:00", "P-1D"),
            (0, 0, 5_400_000_000, "@ 1 hour 30 mins", "1:30:00", "PT1H30M"),
            (0, 0, 0, "@ 0", "0", "PT0S"),
            (0, -1, 3_600_000_000, "@ 1 day -1 hours ago", "+0-0 -1 +1:00:00", "P-1DT1H"),
            (0, 0, 129_600_000_000, "@ 36 hours", "36:00:00", "PT36H"),
            (-25, 0, 0, "@ 2 years 1 mon ago", "-2-1", "P-2Y-1M"),
            (0, 0, 1_500_000, "@ 1.5 secs", "0:00:01.5", "PT1.5S"),
            (0, 0, 1, "@ 0.000001 secs", "0:00:00.000001", "PT0.000001S"),
            (0, 0, -60_000_000, "@ 1 min ago", "-0:01:00", "PT-1M"),
            (-1, 1, 0, "@ 1 mon -1 days ago", "-0-1 +1 +0:00:00", "P-1M1D"),
            (0, 1, -1_500_000, "@ 1 day -1.5 secs", "+0-0 +1 -0:00:01.5", "P1DT-1.5S"),
            (12, 0, 0, "@ 1 year", "1-0", "P1Y"),
            (0, 0, 1_000_000, "@ 1 sec", "0:00:01", "PT1S"),
            (0, 0, -1_000_000, "@ 1 sec ago", "-0:00:01", "PT-1S"),
            (0, 0, -500_000, "@ 0.5 secs ago", "-0:00:00.5", "PT-0.5S"),
            (0, -3, -14_706_000_000, "@ 3 days 4 hours 5 mins 6 secs ago", "-3 4:05:06", "P-3DT-4H-5M-6S"),
            (-1, -1, -1_000_000, "@ 1 mon 1 day 1 sec ago", "-0-1 -1 -0:00:01", "P-1M-1DT-1S"),
            (1, 0, -1_000_000, "@ 1 mon -1 sec", "+0-1 +0 -0:00:01", "P1MT-1S"),
            (-1, 0, 1_000_000, "@ 1 mon -1 sec ago", "-0-1 +0 +0:00:01", "P-1MT1S"),
            (0, -1, 1_250_000, "@ 1 day -1.25 secs ago", "+0-0 -1 +0:00:01.25", "P-1DT1.25S"),
            (0, 0, 61_000_000, "@ 1 min 1 sec", "0:01:01", "PT1M1S"),
        ] {
            let i = IntervalMonthDayNano::new(months, days, micros * 1000);
            let texts = ["postgres_verbose", "SQL_Standard", "iso_8601"].map(|s| styled(i, Style::named(s).unwrap()));
            assert_eq!(texts, [verbose, standard, iso], "{months} months {days} days {micros} us");
            assert_eq!(styled(i, Style::Postgres), write(i));
        }
        assert_eq!((Style::named("iso"), Style::named(" iso_8601 ")), (None, None));
    }

    #[test]
    fn reads_every_form_as_postgres_does() {
        let cases: &[(&str, Option<(i32, i32, i64)>)] = &[
            ("1 day", Some((0, 1, 0))),
            ("2 days", Some((0, 2, 0))),
            ("1 mon", Some((1, 0, 0))),
            ("2 mons", Some((2, 0, 0))),
            ("1 month", Some((1, 0, 0))),
            ("3 months", Some((3, 0, 0))),
            ("1 year", Some((12, 0, 0))),
            ("2 years", Some((24, 0, 0))),
            ("1 yr", Some((12, 0, 0))),
            ("2 yrs", Some((24, 0, 0))),
            ("1 y", Some((12, 0, 0))),
            ("3 h", Some((0, 0, 10800000000000))),
            ("3 hr", Some((0, 0, 10800000000000))),
            ("3 hrs", Some((0, 0, 10800000000000))),
            ("3 hour", Some((0, 0, 10800000000000))),
            ("3 hours", Some((0, 0, 10800000000000))),
            ("5 min", Some((0, 0, 300000000000))),
            ("5 mins", Some((0, 0, 300000000000))),
            ("5 m", Some((0, 0, 300000000000))),
            ("5 minute", Some((0, 0, 300000000000))),
            ("7 s", Some((0, 0, 7000000000))),
            ("7 sec", Some((0, 0, 7000000000))),
            ("7 secs", Some((0, 0, 7000000000))),
            ("7 second", Some((0, 0, 7000000000))),
            ("7 seconds", Some((0, 0, 7000000000))),
            ("1 ms", Some((0, 0, 1000000))),
            ("1 msec", Some((0, 0, 1000000))),
            ("1 millisecond", Some((0, 0, 1000000))),
            ("2 milliseconds", Some((0, 0, 2000000))),
            ("1 us", Some((0, 0, 1000))),
            ("1 usec", Some((0, 0, 1000))),
            ("1 microsecond", Some((0, 0, 1000))),
            ("3 microseconds", Some((0, 0, 3000))),
            ("1 week", Some((0, 7, 0))),
            ("2 weeks", Some((0, 14, 0))),
            ("2 w", Some((0, 14, 0))),
            ("1 d", Some((0, 1, 0))),
            ("1 decade", Some((120, 0, 0))),
            ("1 century", Some((1200, 0, 0))),
            ("2 centuries", Some((2400, 0, 0))),
            ("1 millennium", Some((12000, 0, 0))),
            ("1.5 months", Some((1, 15, 0))),
            ("1.5 days", Some((0, 1, 43200000000000))),
            ("1.5 hours", Some((0, 0, 5400000000000))),
            ("1.5 years", Some((18, 0, 0))),
            ("0.5 weeks", Some((0, 3, 43200000000000))),
            ("1.75 mons", Some((1, 22, 43200000000000))),
            ("-1 day", Some((0, -1, 0))),
            ("+1 day", Some((0, 1, 0))),
            ("-1.5 days", Some((0, -1, -43200000000000))),
            ("1 day ago", Some((0, -1, 0))),
            ("-1 day ago", Some((0, 1, 0))),
            ("1 year 2 months ago", Some((-14, 0, 0))),
            ("04:05:06", Some((0, 0, 14706000000000))),
            ("04:05", Some((0, 0, 14700000000000))),
            ("-04:05:06.5", Some((0, 0, -14706500000000))),
            ("+04:05:06", Some((0, 0, 14706000000000))),
            ("3 days 04:05:06", Some((0, 3, 14706000000000))),
            ("3 days 04:05", Some((0, 3, 14700000000000))),
            ("1 day -01:00:00", Some((0, 1, -3600000000000))),
            ("-1 day +01:00:00", Some((0, -1, 3600000000000))),
            ("1-2", Some((14, 0, 0))),
            ("-1-2", Some((-14, 0, 0))),
            ("1-2 3 4:05:06", Some((14, 3, 14706000000000))),
            ("5", Some((0, 0, 5000000000))),
            ("1.5", Some((0, 0, 1500000000))),
            ("-5", Some((0, 0, -5000000000))),
            ("P1Y2M3DT4H5M6S", Some((14, 3, 14706000000000))),
            ("P1DT2H", Some((0, 1, 7200000000000))),
            ("PT1.5S", Some((0, 0, 1500000000))),
            ("P1W", Some((0, 7, 0))),
            ("P0001-02-03T04:05:06", Some((14, 3, 14706000000000))),
            ("PT36H", Some((0, 0, 129600000000000))),
            ("P-1D", Some((0, -1, 0))),
            ("@ 1 day", Some((0, 1, 0))),
            ("@ 1 day ago", Some((0, -1, 0))),
            ("1 year 2 months 3 days 04:05:06.5", Some((14, 3, 14706500000000))),
            ("100:00:00", Some((0, 0, 360000000000000))),
            ("1:2:3", Some((0, 0, 3723000000000))),
            ("  1 day  ", Some((0, 1, 0))),
            ("1 DAY", Some((0, 1, 0))),
            ("1 Day 2 HOURS", Some((0, 1, 7200000000000))),
            ("1day", Some((0, 1, 0))),
            ("1 day 2 hours", Some((0, 1, 7200000000000))),
            ("1 h 30 m", Some((0, 0, 5400000000000))),
            ("00:00:00.000001", Some((0, 0, 1000))),
            ("00:00:00.0000005", Some((0, 0, 500))), // (Pondra keeps nanoseconds; Postgres rounds to microseconds)
            ("0.000001 seconds", Some((0, 0, 1000))),
            ("1.0000005 seconds", Some((0, 0, 1000000500))), // (nanoseconds kept)
            ("1 day 1", Some((0, 1, 1000000000))),
            ("1 day 1 day", Some((0, 2, 0))), // (Postgres refuses, DuckDB adds them: Pondra adds them)
            ("abc", None), // pg: invalid input syntax for type interval: "abc"
            ("1 fortnight", None), // pg: invalid input syntax for type interval: "1 fortnight"
            ("1:60:00", None), // pg: interval field value out of range: "1:60:00"
            ("25:00:00", Some((0, 0, 90000000000000))),
            ("1 hour 30 minutes 15 seconds", Some((0, 0, 5415000000000))),
            ("2 days 3 hours 4 minutes 5.678 seconds", Some((0, 2, 11045678000000))),
            ("1 year -1 month", Some((11, 0, 0))),
            ("-1 year 1 month", Some((-11, 0, 0))),
            ("178000000 years", Some((2136000000, 0, 0))),
            ("2147483647 days", Some((0, 2147483647, 0))),
            ("2147483648 days", None), // pg: interval field value out of range: "2147483648 days"
            ("10 years 9 months 8 weeks 7 days", Some((129, 63, 0))),
            ("", None),
            ("   ", None),
            ("1", Some((0, 0, 1000000000))),
            ("1 nanosecond", Some((0, 0, 1))),
            ("3 nanoseconds", Some((0, 0, 3))),
            ("1 ns", Some((0, 0, 1))),
            ("1.5 microseconds", Some((0, 0, 1500))),
            ("1.5 us", Some((0, 0, 1500))),
            ("-1 mon 1 day", Some((-1, 1, 0))),
            ("1 mon -1 day -01:00:00", Some((1, -1, -3600000000000))),
            ("1.01 years", Some((12, 0, 0))), // (a year's fraction is whole months, rounded: 0.12 of a month is none)
            ("1.05 years", Some((13, 0, 0))), // (0.6 of a month rounds to 1)
            ("0.5 decades", Some((60, 0, 0))),
            ("1.5 weeks", Some((0, 10, 43200000000000))),
            ("1 day 2", Some((0, 1, 2000000000))),
            ("2:03:04.5", Some((0, 0, 7384500000000))),
            ("-2:03", Some((0, 0, -7380000000000))),
            ("1 year 2", Some((12, 0, 2000000000))),
            ("1 2:03:04", Some((0, 1, 7384000000000))), // (a number before a time is days, SQL's form)
            ("P1.5D", Some((0, 1, 43200000000000))),
            ("P1M", Some((1, 0, 0))),
            ("PT1M", Some((0, 0, 60000000000))),
            ("p1d", None), // (Postgres reads only a capital P)
            ("P", None),
            ("PT", None), // (Postgres reads it as zero; Pondra refuses a designator with no number)
            ("P1", None), // (Postgres reads it as a year; Pondra refuses a number with no designator)
            ("1 day 1:60:00", None),
            ("1:00:60", Some((0, 0, 3660000000000))), // (60 seconds is allowed, as Postgres allows it; 60 minutes is not)
            ("1 days 1 days 1 days", Some((0, 3, 0))),
            ("1e3 seconds", None),
            ("1 day,", None), // (Postgres skips the comma; Pondra refuses it)
            ("1 day abc", None),
            ("ago", None),
            ("1 ago", None),
        ];
        for (text, want) in cases {
            let got = parse(text).ok().map(|v| (v.months, v.days, v.nanoseconds));
            assert_eq!(got, *want, "interval text {text:?}");
        }
    }

    #[test]
    fn out_of_range_days_are_refused() {
        let err = parse("2147483648 days").unwrap_err();
        assert_eq!(err, "interval field value out of range: \"2147483648 days\"");
    }
}
