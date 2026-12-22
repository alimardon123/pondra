//! to_char: the text one template pattern gives for a timestamp, as Postgres 16 prints it.

use super::{marker, offset_text, Pat, Suffix, DAYS, JULIAN_OFFSET, MONTHS, ROMAN};
use chrono::{Datelike, NaiveDate, NaiveDateTime, Timelike, Weekday};

/// What a pattern prints before its suffix is added.
enum Out {
    /// A number, zero-padded to the width (0: not padded); FM strips the padding.
    Num(i64, usize),
    /// A number zero-padded to the width with its sign in it (an interval's days), which FM strips too.
    Signed(i64, usize),
    /// A fraction of a second's digits, padded to the width whatever FM says.
    Fraction(i64, usize),
    /// Y,YYY: the year with its comma. Its suffix is the whole year's.
    Grouped(i64),
    /// Text printed as it is.
    Text(String),
    /// A name, blank-padded on the right to the width unless FM is given.
    Name(String, usize),
}

/// A length of time: its months, days and microseconds, each with its own sign.
#[derive(Debug, Clone, Copy, Default)]
pub struct Span {
    pub months: i32,
    pub days: i32,
    pub micros: i64,
}

/// The text of one pattern for `t`, read on the clock `zone` tells of (`to_char`).
pub(super) fn pattern(t: &NaiveDateTime, p: &Pat, zone: &dyn Fn() -> (i32, String)) -> Result<String, String> { Ok(text(value(t, p, zone)?, p)) }

/// The text of one pattern for a length of time.
pub(super) fn span(s: Span, p: &Pat) -> Result<String, String> { Ok(text(span_value(s, p)?, p)) }

fn text(out: Out, p: &Pat) -> String {
    match out {
        Out::Num(v, width) => number(v, width, p),
        Out::Signed(v, width) => with_suffix(if p.fm { v.to_string() } else { format!("{v:0width$}") }, v, p),
        Out::Fraction(v, width) => with_suffix(format!("{v:0width$}"), v, p),
        Out::Grouped(v) => with_suffix(format!("{},{:03}", v / 1000, v % 1000), v, p),
        Out::Text(s) => s,
        Out::Name(s, _) if p.fm => s,
        Out::Name(s, width) => format!("{s:<width$}"),
    }
}

/// A number with a minus sign for a BC century (the digits are the magnitude's), zero-padded
/// to its width unless FM, with its ordinal suffix if it has one.
fn number(v: i64, width: usize, p: &Pat) -> String {
    let magnitude = v.unsigned_abs();
    let digits = if p.fm || width == 0 {
        magnitude.to_string()
    } else {
        format!("{magnitude:0width$}")
    };
    let sign = if v < 0 { "-" } else { "" };
    with_suffix(format!("{sign}{digits}"), v, p)
}

/// The text with the pattern's ordinal suffix (TH or th) for the value `v`, if it has one.
fn with_suffix(text: String, v: i64, p: &Pat) -> String {
    match p.suffix {
        Suffix::None => text,
        Suffix::Upper => format!("{text}{}", ordinal(v).to_uppercase()),
        Suffix::Lower => format!("{text}{}", ordinal(v)),
    }
}

/// The English ordinal suffix for a number: st, nd, rd or th (11, 12 and 13 take th).
fn ordinal(v: i64) -> &'static str {
    let n = v.abs() % 100;
    if (11..=13).contains(&n) {
        return "th";
    }
    match n % 10 {
        1 => "st",
        2 => "nd",
        3 => "rd",
        _ => "th",
    }
}

/// The value an hour's, a minute's or a second's pattern prints for `micros` of time, past a day or below zero too; None for
/// any other pattern.
fn clock(micros: i64, p: &Pat) -> Option<Out> {
    let (seconds, micro) = (micros / 1_000_000, micros % 1_000_000);
    let h = seconds / 3600;
    Some(match p.kw.to_uppercase().as_str() {
        "HH" | "HH12" => Out::Num(if h % 12 == 0 { 12 } else { h % 12 }, 2),
        "HH24" => Out::Num(h, 2),
        "MI" => Out::Num(seconds / 60 % 60, 2),
        "SS" => Out::Num(seconds % 60, 2),
        "SSSS" | "SSSSS" => Out::Num(seconds, 0),
        "MS" => Out::Fraction(micro / 1000, 3),
        "US" => Out::Fraction(micro, 6),
        "FF1" => Out::Fraction(micro / 100_000, 1),
        "FF2" => Out::Fraction(micro / 10_000, 2),
        "FF3" => Out::Fraction(micro / 1000, 3),
        "FF4" => Out::Fraction(micro / 100, 4),
        "FF5" => Out::Fraction(micro / 10, 5),
        "FF6" => Out::Fraction(micro, 6),
        "AM" | "A.M." | "PM" | "P.M." => Out::Text(marker(p.kw, if h % 24 >= 12 { "PM" } else { "AM" })),
        _ => return None,
    })
}

/// The value a pattern prints for a length of time: twelve months are a year, and nothing else carries.
fn span_value(s: Span, p: &Pat) -> Result<Out, String> {
    if let Some(out) = clock(s.micros, p) {
        return Ok(out);
    }
    let (year, month, day) = (i64::from(s.months / 12), i64::from(s.months % 12), i64::from(s.days));
    let of_year = i64::from(s.months) * 30 + day; // (Postgres's day of the year here: thirty days a month)
    // (a year before zero has a place for its sign, and one that ends in zeros a zero in it: -2000 is `0000`)
    let ending = |of: i64, width: usize| Out::Num(year % of, width + usize::from(year < 0 && year % of == 0));
    Ok(match p.kw.to_uppercase().as_str() {
        "Y,YYY" => Out::Grouped(year),
        "YYYY" => Out::Num(year, 4),
        "YYY" => ending(1000, 3),
        "YY" => ending(100, 2),
        "Y" => Out::Num(year % 10, 1),
        "CC" => Out::Num(year / 100, 2),
        "Q" if month == 0 => Out::Text(String::new()),
        "Q" => Out::Num((month - 1) / 3 + 1, 1),
        "MM" => Out::Num(month, 2),
        "RM" if s.months == 0 => Out::Text(String::new()),
        // (as Postgres reads its list of numerals, which runs from XII down: a whole number of years is XII, or I before zero)
        "RM" => {
            let at = if month > 0 { month - 1 } else if month < 0 { 12 + month } else if year >= 0 { 11 } else { 0 };
            Out::Name(cased(p.kw, ROMAN[at as usize]), 4)
        }
        "WW" => Out::Signed((of_year - 1) / 7 + 1, 2),
        "W" => Out::Signed((day - 1) / 7 + 1, 1),
        "DDD" => Out::Signed(of_year, 3),
        "DD" => Out::Signed(day, 2),
        _ => return Err("invalid format specification for an interval value: an interval isn't tied to a calendar's dates".to_string()),
    })
}

/// The value a pattern prints for `t`, or an error when the pattern isn't supported.
fn value(t: &NaiveDateTime, p: &Pat, zone: &dyn Fn() -> (i32, String)) -> Result<Out, String> {
    let kw = p.kw;
    let d = t.date();
    let of_day = i64::from(t.num_seconds_from_midnight()) * 1_000_000 + i64::from(t.nanosecond().min(999_999_999) / 1000);
    if let Some(out) = clock(of_day, p) {
        return Ok(out);
    }
    let iso = d.iso_week();
    let year = pg_year(d.year());
    let iso_year = pg_year(iso.year());
    let month = i64::from(d.month());
    let day = i64::from(d.day());
    let doy = i64::from(d.ordinal());
    let sunday_based = i64::from(d.weekday().number_from_sunday());
    let monday_based = i64::from(d.weekday().number_from_monday());
    let month_name = MONTHS[(month - 1) as usize];
    let day_name = DAYS[(sunday_based - 1) as usize];
    Ok(match kw.to_uppercase().as_str() {
        "BC" | "B.C." | "AD" | "A.D." => {
            Out::Text(marker(kw, if d.year() <= 0 { "BC" } else { "AD" }))
        }
        // FM strips the hour's padding, so the zone of a UTC value prints as +0 (TZH keeps +00).
        "OF" => Out::Text(offset_text(zone().0, p.fm)),
        "TZH" => {
            let (east, _) = zone();
            Out::Text(format!("{}{:02}", if east < 0 { '-' } else { '+' }, east.unsigned_abs() / 3600))
        }
        "TZM" => Out::Text(format!("{:02}", zone().0.unsigned_abs() % 3600 / 60)),
        "TZ" => Out::Text(cased(kw, &zone().1)),
        "Y,YYY" => Out::Grouped(year),
        "YYYY" => Out::Num(year, 4),
        "YYY" => Out::Num(year % 1000, 3),
        "YY" => Out::Num(year % 100, 2),
        "Y" => Out::Num(year % 10, 1),
        "IYYY" => Out::Num(iso_year, 4),
        "IYY" => Out::Num(iso_year % 1000, 3),
        "IY" => Out::Num(iso_year % 100, 2),
        "I" => Out::Num(iso_year % 10, 1),
        "MONTH" => Out::Name(cased(kw, month_name), 9),
        "MON" => Out::Text(cased(kw, &month_name[..3])),
        "MM" => Out::Num(month, 2),
        "DAY" => Out::Name(cased(kw, day_name), 9),
        "DY" => Out::Text(cased(kw, &day_name[..3])),
        "DDD" => Out::Num(doy, 3),
        "IDDD" => Out::Num(iso_day_of_year(d, iso.year())?, 3),
        "DD" => Out::Num(day, 2),
        "D" => Out::Num(sunday_based, 1),
        "ID" => Out::Num(monday_based, 1),
        "W" => Out::Num((day - 1) / 7 + 1, 1),
        "WW" => Out::Num((doy - 1) / 7 + 1, 2),
        "IW" => Out::Num(i64::from(iso.week()), 2),
        "CC" => Out::Num(century(year, d.year() <= 0), 2),
        "J" => Out::Num(i64::from(d.num_days_from_ce()) + JULIAN_OFFSET, 0),
        "Q" => Out::Num((month - 1) / 3 + 1, 1),
        "RM" => Out::Name(cased(kw, ROMAN[(month - 1) as usize]), 4),
        _ => return Err(format!("to_char: {kw} isn't supported")),
    })
}

/// The year as the server counts it. chrono counts 1 BC as year 0, the server as 1.
fn pg_year(y: i32) -> i64 {
    if y <= 0 {
        i64::from(1 - y)
    } else {
        i64::from(y)
    }
}

/// The century: the hundreds of the year, one more when there is a remainder (2026 is 21).
/// BC years give a negative century.
fn century(year: i64, bc: bool) -> i64 {
    let c = (year + 99) / 100;
    if bc {
        -c
    } else {
        c
    }
}

/// The day of the ISO year (its week 1 starts on the Monday that is in January, or in the
/// year before). Fails only for a year chrono can't place a week 1 in.
fn iso_day_of_year(d: NaiveDate, iso_year: i32) -> Result<i64, String> {
    match NaiveDate::from_isoywd_opt(iso_year, 1, Weekday::Mon) {
        Some(start) => Ok((d - start).num_days() + 1),
        None => Err("to_char: IDDD isn't supported for this year".to_string()),
    }
}

/// A name in the case its pattern asks for: all capitals, a capital then small letters
/// (the names are stored that way), or all small letters.
fn cased(kw: &str, text: &str) -> String {
    if kw.chars().all(|c| !c.is_lowercase()) {
        text.to_uppercase()
    } else if kw.starts_with(|c: char| c.is_uppercase()) {
        text.to_string()
    } else {
        text.to_lowercase()
    }
}
