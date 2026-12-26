//! A date's, a timestamp's and a timestamptz's text, read as Postgres 16 reads it (`date`, `local`, `zoned`), and written in the
//! form Arrow's cast reads as the same day or instant: `2024-01-05`, `2024-01-05 10:30:15.5`, `2024-01-05 10:30:15+02:00`.
//! Arrow's cast refused `2024-1-5 1:30`, `2024/01/05` and `2024-01-05 10:30` (no seconds), read `2024-01-05 23:00:00-08` as the
//! 6th (its date at UTC), and read `2024-01-05 10:30 EST` in a timestamp as an instant. Digits past the microsecond are cut, not rounded.

use crate::zones;
use datafusion::arrow::compute::kernels::cast_utils::Parser;
use datafusion::arrow::datatypes::Date32Type;
use std::borrow::Cow;

const SEC: i64 = 1_000_000;
const HOUR: i64 = 3_600 * SEC;
const DAY: i64 = 24 * HOUR;
/// The Julian day number of 1970-01-01.
const JULIAN_UNIX: i64 = 2_440_588;
/// Words that Postgres reads, and that this module keeps apart from regions and abbreviations.
const KEYWORDS: &[&str] = &[
    "am", "pm", "ad", "bc", "at", "on", "epoch", "allballs", "t", "j", "jd", "julian", "infinity", "now", "today", "tomorrow", "yesterday", "d",
    "dow", "doy", "dst", "h", "isodow", "isoyear", "m", "mm", "s", "y",
];
/// Zone abbreviations, sorted by name, with their offsets east of Greenwich in minutes.
const ABBREVS: &[(&str, i64)] = &[
    ("acdt", 630), ("acsst", 630), ("acst", 570), ("act", -300), ("acwst", 525), ("adt", -180), ("aedt", 660), ("aesst", 660),
    ("aest", 600), ("aft", 270), ("akdt", -480), ("akst", -540), ("almst", 420), ("almt", 360), ("amst", 240), ("amt", -240),
    ("anast", 720), ("anat", 720), ("arst", -180), ("art", -180), ("ast", -240), ("awsst", 540), ("awst", 480), ("azost", 0),
    ("azot", -60), ("azst", 240), ("azt", 240), ("bdst", 120), ("bdt", 360), ("bnt", 480), ("bort", 480), ("bot", -240),
    ("bra", -180), ("brst", -120), ("brt", -180), ("bst", 60), ("btt", 360), ("cadt", 630), ("cast", 570), ("cct", 480),
    ("cdt", -300), ("cest", 120), ("cet", 60), ("cetdst", 120), ("chadt", 825), ("chast", 765), ("chut", 600), ("ckt", -600),
    ("clst", -180), ("clt", -180), ("cot", -300), ("cst", -360), ("cxt", 420), ("davt", 420), ("ddut", 600), ("easst", -300),
    ("east", -300), ("eat", 180), ("edt", -240), ("eest", 180), ("eet", 120), ("eetdst", 180), ("egst", 0), ("egt", -60),
    ("est", -300), ("fet", 180), ("fjst", 780), ("fjt", 720), ("fkst", -180), ("fkt", -180), ("fnst", -60), ("fnt", -120),
    ("galt", -360), ("gamt", -540), ("gest", 240), ("get", 240), ("gft", -180), ("gilt", 720), ("gmt", 0), ("gyt", -240),
    ("hkt", 480), ("hst", -600), ("ict", 420), ("idt", 180), ("iot", 360), ("irkst", 480), ("irkt", 480), ("irt", 210),
    ("ist", 120), ("jayt", 540), ("jst", 540), ("kdt", 600), ("kgst", 360), ("kgt", 360), ("kost", 660), ("krast", 420),
    ("krat", 420), ("kst", 540), ("lhdt", 660), ("lhst", 630), ("ligt", 600), ("lint", 840), ("lkt", 330), ("magst", 660),
    ("magt", 660), ("mart", -570), ("mawt", 300), ("mdt", -360), ("mest", 120), ("mesz", 120), ("met", 60), ("metdst", 120),
    ("mez", 60), ("mht", 720), ("mmt", 390), ("mpt", 600), ("msd", 240), ("msk", 180), ("mst", -420), ("must", 300),
    ("mut", 240), ("mvt", 300), ("myt", 480), ("ndt", -150), ("nft", -210), ("novst", 420), ("novt", 420), ("npt", 345),
    ("nst", -210), ("nut", -660), ("nzdt", 780), ("nzst", 720), ("nzt", 720), ("omsst", 360), ("omst", 360), ("pdt", -420),
    ("pet", -300), ("petst", 720), ("pett", 720), ("pgt", 600), ("pht", 480), ("pkst", 360), ("pkt", 300), ("pmdt", -120),
    ("pmst", -180), ("pont", 660), ("pst", -480), ("pwt", 540), ("pyst", -180), ("pyt", -180), ("ret", 240), ("sadt", 630),
    ("sast", 120), ("sct", 240), ("sgt", 480), ("taht", -600), ("tft", 300), ("tjt", 300), ("tkt", 780), ("tmt", 300),
    ("tot", 780), ("trut", 600), ("tvt", 720), ("uct", 0), ("ulast", 540), ("ulat", 480), ("ut", 0), ("utc", 0),
    ("uyst", -120), ("uyt", -180), ("uzst", 360), ("uzt", 300), ("vet", -240), ("vlast", 600), ("vlat", 600), ("volt", 180),
    ("vut", 660), ("wadt", 480), ("wakt", 720), ("wast", 420), ("wat", 60), ("wdt", 540), ("wet", 0), ("wetdst", 60),
    ("wft", 720), ("wgst", -120), ("wgt", -180), ("xjt", 360), ("yakst", 540), ("yakt", 540), ("yapt", 600), ("yekst", 360),
    ("yekt", 300), ("z", 0), ("zulu", 0),
];

/// Why a text was refused: it is no date or timestamp (`Syntax`), a field passed its range (`Range`), the value is past what
/// the type holds (`Beyond`), an offset is past ±15:59:59 (`Zone`), a zone's name is no region (`Region`), or a word that
/// Postgres knows but this type doesn't take yet (`Held`).
enum Fail {
    Syntax,
    Range,
    Beyond,
    Zone,
    Region(String),
    Held(&'static str),
}

/// A date or timestamp as it was read: its civil date, its wall-clock time in microseconds (it may pass 24:00:00; none
/// where it writes none), the nanoseconds past them (a TIMESTAMP(9) keeps them) and its zone.
struct Parsed {
    year: i64,
    month: i64,
    day: i64,
    time: Option<i64>,
    nanos: i64,
    zone: Option<Zone>,
}

/// A zone as it was read: an offset in seconds east of Greenwich, or a region whose clock decides it.
#[derive(Clone)]
enum Zone {
    Offset(i64),
    Region(String),
}

/// What a field of the text is, as Postgres splits the text into fields.
#[derive(Clone, Copy, PartialEq)]
enum Ty {
    Num,
    Time,
    Date,
    Zone,
    Str,
}

/// One field of the text, its letters lowercased.
struct Field {
    ty: Ty,
    text: Vec<u8>,
}

/// A word that waits for the field after it: `t` for a time, `j` for a Julian day.
#[derive(Clone, Copy)]
enum Wait {
    T,
    J,
}

/// The fields of a text as they are set so far. Each date part, time, zone, weekday, am/pm and era is set once.
#[derive(Default)]
struct Read {
    year: Option<i64>,
    month: Option<i64>,
    day: Option<i64>,
    two_digit: bool,
    doy: Option<i64>,
    julian: bool,
    era: Option<bool>,
    time: Option<i64>,
    nanos: i64,
    pm: Option<bool>,
    zone: Option<Zone>,
    weekday: Option<bool>,
    text_month: bool,
    wait: Option<Wait>,
}

/// `text` as a date: `2024-01-05`, a year past 9999 as `+10000-01-05`, a year before 1 as Arrow's signed year (`-0043`).
pub fn date(text: &str) -> Result<Cow<'_, str>, String> {
    if plain(text.as_bytes()).is_some() {
        if let Some(day) = text.get(..10) {
            return Ok(Cow::Borrowed(day));
        }
    }
    let (year, month, day) = civil(i64::from(days(text)?));
    Ok(Cow::Owned(date_text(year, month, day)))
}

/// The same as the days since 1970-01-01, a DATE's own value, in one pass over the text (a file's dates are loaded so: `copy::read_as`).
#[inline]
pub fn days(text: &str) -> Result<i32, String> {
    let b = text.as_bytes();
    let day = if b.len() > 10 && plain(b).is_some() { &b[..10] } else { b };
    plain_day(day).map_or_else(|| spelled_days(text), Ok)
}

/// `days` of a text that is no plain day.
fn spelled_days(text: &str) -> Result<i32, String> {
    // (a year before 1 or past 9999 with its sign, as the CSV files Pondra writes have it: `-0043-03-15`, `+10000-01-05`)
    let signed = text.starts_with(['+', '-']).then(|| Date32Type::parse(text)).flatten();
    let day = match signed {
        Some(day) => i64::from(day),
        None => parse(text, "date").map(|p| days_from_civil(p.year, p.month, p.day))?,
    };
    let (first, last) = (days_from_civil(-4713, 11, 24), days_from_civil(5_874_897, 12, 31));
    i32::try_from(day).ok().filter(|_| (first..=last).contains(&day)).ok_or_else(|| words(Fail::Beyond, "date", text))
}

/// The microseconds since 1970 of the wall-clock time a timestamp's text writes, any zone after it checked and dropped: its
/// own value, in one pass over the text. Digits past the microsecond are cut off, as Arrow's cast cuts them.
#[inline]
pub fn micros(text: &str) -> Result<i64, String> {
    let b = text.as_bytes();
    let plain = match b.split_first_chunk::<10>() {
        Some((day, [])) => plain_day(day).map(|d| (d, 0)),
        Some((day, [b' ' | b'T', clock @ ..])) => plain_day(day).zip(crate::time_text::plain(clock)),
        _ => None,
    };
    plain.map_or_else(|| spelled_micros(text), |(day, clock)| Ok(i64::from(day) * DAY + clock))
}

fn spelled_micros(text: &str) -> Result<i64, String> {
    // (a plain text with a zone after it: the clock alone)
    match plain(text.as_bytes()).filter(|at| *at < text.len()).and_then(|at| text.get(..at)) {
        Some(clock) => micros(clock),
        None => spelled_wall(text).map(|(_, us)| us),
    }
}

/// The wall-clock time that a timestamp's text of any form writes, with its fields as they were read.
fn spelled_wall(text: &str) -> Result<(Parsed, i64), String> {
    let p = parse(text, "timestamp")?;
    let us = wall(&p).and_then(checked).map_err(|f| words(f, "timestamp", text))?;
    Ok((p, us))
}

/// The same for a timestamp: the wall-clock time the text writes, the zone after it checked and dropped: `2024-01-05 10:30:15.5`.
/// A date alone is its midnight to Arrow too.
pub fn local(text: &str) -> Result<Cow<'_, str>, String> {
    if let Some(clock) = plain(text.as_bytes()).and_then(|zone_at| text.get(..zone_at)) {
        return Ok(Cow::Borrowed(clock));
    }
    let (p, us) = spelled_wall(text)?;
    Ok(Cow::Owned(stamp(us, p.nanos)))
}

/// The same for a timestamptz, its offset kept: `2024-01-05 10:30:15+02:00`; a region's time at UTC, `2024-01-05 15:30:15Z`; none
/// written, none given. An offset with seconds, or of a day or more, is written at UTC too.
pub fn zoned(text: &str) -> Result<Cow<'_, str>, String> {
    let kind = "timestamp with time zone";
    if plain(text.as_bytes()).is_some() {
        return Ok(Cow::Borrowed(text)); // (Arrow reads `Z`, `+02` and `+02:00`)
    }
    let p = parse(text, kind)?;
    let (local, stamp) = (wall(&p), |us| stamp(us, p.nanos));
    let out = local.and_then(|local| match &p.zone {
        None => checked(local).map(stamp),
        Some(Zone::Offset(secs)) if secs % 60 == 0 && secs.abs() < DAY / SEC => match checked(local) {
            Ok(us) => Ok(format!("{}{}", stamp(us), offset_text(*secs))),
            Err(_) => checked(local - secs * SEC).map(|us| format!("{}Z", stamp(us))),
        },
        Some(Zone::Offset(secs)) => checked(local - secs * SEC).map(|us| format!("{}Z", stamp(us))),
        Some(Zone::Region(name)) => match zones::instant(name, local) {
            Some(us) => checked(us).map(|us| format!("{}Z", stamp(us))),
            None => Err(Fail::Region(name.clone())),
        },
    });
    out.map(Cow::Owned).map_err(|f| words(f, kind, text))
}

/// A timestamptz's text that names no zone, at UTC: the instant `at` says its clock reads, `2024-01-05 15:30:15Z`. None for
/// one that names its own, that is no timestamp, or whose clock `at` gives no instant.
pub fn at(text: &str, at: &dyn Fn(i64) -> Option<i64>) -> Option<String> {
    let p = read(text.as_bytes()).ok().filter(|p| p.zone.is_none())?;
    let us = checked(at(wall(&p).and_then(checked).ok()?)?).ok()?;
    Some(format!("{}Z", stamp(us, p.nanos)))
}

/// The microseconds of the day in a text of a date and a time (`time_text`): `2024-1-5 04:05` is 04:05:00. A time of 24:00:00 is
/// none a TIME here holds.
pub fn clock_of(text: &str) -> Result<i64, String> {
    match parse(text, "time")?.time {
        Some(us) if us < DAY => Ok(us),
        Some(_) => Err(words(Fail::Range, "time", text)),
        None => Err(words(Fail::Syntax, "time", text)),
    }
}

/// Whether `word` is a zone of one offset: an abbreviation (`EST`), or a POSIX name (`gmt+2`).
pub fn is_offset(word: &str) -> bool {
    let word = word.to_ascii_lowercase();
    abbrev(&word).is_some() || matches!(posix(&word), Ok(Some(_)))
}

/// The SQLSTATE of a refusal of these, and of a time's, from its words.
pub fn code(refusal: &str) -> &'static str {
    let of = |begins: &str| refusal.starts_with(begins);
    match refusal {
        _ if of("date/time field value") || of("date out of") || of("timestamp out of") => "22008",
        _ if of("time zone displacement") => "22009",
        _ if of("time zone") => "22023",
        _ if of("\"") => "0A000",
        _ => "22007",
    }
}

/// The text of a refusal, in Postgres's words, for the type `kind`.
fn words(fail: Fail, kind: &str, text: &str) -> String {
    match fail {
        Fail::Syntax => format!("invalid input syntax for type {kind}: \"{text}\""),
        Fail::Range => format!("date/time field value out of range: \"{text}\""),
        Fail::Beyond if kind == "date" => format!("date out of range: \"{text}\""),
        Fail::Beyond => format!("timestamp out of range: \"{text}\""),
        Fail::Zone => format!("time zone displacement out of range: \"{text}\""),
        Fail::Region(name) => format!("time zone \"{name}\" not recognized"),
        Fail::Held(reason) => format!("\"{text}\" isn't taken as a {kind} yet: {reason}"),
    }
}

/// `text` read by Postgres's rules, or its refusal in words.
fn parse(text: &str, kind: &str) -> Result<Parsed, String> {
    read(text.as_bytes()).map_err(|f| words(f, kind, text))
}

/// The days since 1970-01-01 of `YYYY-MM-DD` and nothing after it, when it is a day of the years 1 to 9999.
fn plain_day(b: &[u8]) -> Option<i32> {
    let &[y0, y1, y2, y3, b'-', m0, m1, b'-', d0, d1] = b else { return None };
    // (in steps written out: an array's `map` stays a call for each of its items in a build of many parts)
    let two = |tens: u8, ones: u8| {
        let (tens, ones) = (tens.wrapping_sub(b'0'), ones.wrapping_sub(b'0'));
        (tens <= 9 && ones <= 9).then(|| i64::from(tens) * 10 + i64::from(ones))
    };
    let (year, month, day) = (two(y0, y1)? * 100 + two(y2, y3)?, two(m0, m1)?, two(d0, d1)?);
    let real = year > 0 && (1..=12).contains(&month) && day >= 1 && (day <= 28 || day <= days_in(year, month));
    real.then(|| days_from_civil(year, month, day) as i32)
}

/// `text` as a canonical text needs no change: a date, optionally with a time, the time's seconds, an optional fraction of
/// 1 to 9 digits (a type of microseconds cuts them itself), and an optional zone (`Z`, `+HH` or `+HH:MM`). Returns where the
/// zone begins (or the end). A date alone is
/// never followed by a zone, and every field is in its range.
fn plain(b: &[u8]) -> Option<usize> {
    let dig = |i: usize| b.get(i).is_some_and(u8::is_ascii_digit);
    let two = |i: usize| -> Option<i64> {
        (dig(i) && dig(i + 1)).then(|| i64::from(b[i] - b'0') * 10 + i64::from(b[i + 1] - b'0'))
    };
    plain_day(b.get(..10)?)?;
    if b.len() == 10 {
        return Some(10);
    }
    if b[10] != b' ' && b[10] != b'T' || b.len() < 19 || b[13] != b':' || b[16] != b':' {
        return None;
    }
    if !(two(11)? <= 23 && two(14)? <= 59 && two(17)? <= 59) || !(dig(11) && dig(14) && dig(17)) {
        return None;
    }
    let mut i = 19;
    if b.get(i) == Some(&b'.') {
        let start = i + 1;
        i = start;
        while i < b.len() && i - start < 9 && dig(i) {
            i += 1;
        }
        if i == start || dig(i) {
            return None;
        }
    }
    if i == b.len() {
        return Some(i);
    }
    match b[i] {
        b'Z' if i + 1 == b.len() => Some(i),
        b'+' | b'-' if two(i + 1).is_some_and(|h| h <= 15) => {
            let ok = match b.len() - i {
                3 => true,
                6 => b[i + 3] == b':' && two(i + 4).is_some_and(|m| m <= 59),
                _ => false,
            };
            ok.then_some(i)
        }
        _ => None,
    }
}

/// The fields of `b` as Postgres's `ParseDateTime` splits them, lowercased. A refusal here comes before any other.
fn split(b: &[u8]) -> Result<Vec<Field>, Fail> {
    let mut out: Vec<Field> = Vec::new();
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        if matches!(c, b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c) {
            i += 1;
            continue;
        }
        if out.len() == 25 {
            return Err(Fail::Syntax);
        }
        if c.is_ascii_digit() {
            let mut j = scan(b, i, |x| x.is_ascii_digit());
            let ty = if b.get(j) == Some(&b':') {
                j = scan(b, j, |x| x.is_ascii_digit() || x == b':' || x == b'.');
                Ty::Time
            } else if let Some(d) = b.get(j).copied().filter(|d| matches!(d, b'-' | b'/' | b'.')) {
                j += 1;
                if b.get(j).is_some_and(u8::is_ascii_digit) {
                    let mut ty = if d == b'.' { Ty::Num } else { Ty::Date };
                    j = scan(b, j, |x| x.is_ascii_digit());
                    if b.get(j) == Some(&d) {
                        ty = Ty::Date;
                        j = scan(b, j, |x| x.is_ascii_digit() || x == d);
                    }
                    ty
                } else {
                    j = scan(b, j, |x| x.is_ascii_alphanumeric() || x == d);
                    Ty::Date
                }
            } else {
                Ty::Num
            };
            out.push(Field { ty, text: lower(&b[i..j]) });
            i = j;
        } else if c == b'.' {
            let j = scan(b, i + 1, |x| x.is_ascii_digit());
            out.push(Field { ty: Ty::Num, text: lower(&b[i..j]) });
            i = j;
        } else if c.is_ascii_alphabetic() {
            let mut j = scan(b, i, |x| x.is_ascii_alphabetic());
            let word = lower(&b[i..j]);
            let is_date = match b.get(j) {
                Some(b'-' | b'/' | b'.') => true,
                Some(b'+') => !is_word(txt(&word)),
                Some(x) if x.is_ascii_digit() => !is_word(txt(&word)),
                _ => false,
            };
            if is_date {
                j = scan(b, j, |x| x.is_ascii_alphanumeric() || matches!(x, b'+' | b'-' | b'/' | b'_' | b'.' | b':'));
                out.push(Field { ty: Ty::Date, text: lower(&b[i..j]) });
            } else {
                out.push(Field { ty: Ty::Str, text: word });
            }
            i = j;
        } else if c == b'+' || c == b'-' {
            let j = scan(b, i + 1, |x| x == b' ' || x == b'\t');
            let mut text = vec![c];
            match b.get(j) {
                Some(x) if x.is_ascii_digit() => {
                    let end = scan(b, j, |x| x.is_ascii_digit() || matches!(x, b':' | b'.' | b'-'));
                    text.extend_from_slice(&b[j..end]);
                    out.push(Field { ty: Ty::Zone, text });
                    i = end;
                }
                Some(x) if x.is_ascii_alphabetic() => {
                    let end = scan(b, j, |x| x.is_ascii_alphabetic());
                    text.extend(lower(&b[j..end]));
                    out.push(Field { ty: Ty::Str, text });
                    i = end;
                }
                _ => return Err(Fail::Syntax),
            }
        } else if c.is_ascii_punctuation() {
            i += 1;
        } else {
            return Err(Fail::Syntax);
        }
    }
    Ok(out)
}

/// The end of the run of bytes from `i` that satisfy `pred`.
fn scan(b: &[u8], mut i: usize, pred: impl Fn(u8) -> bool) -> usize {
    while i < b.len() && pred(b[i]) {
        i += 1;
    }
    i
}

/// `b` with its ASCII letters lowercased.
fn lower(b: &[u8]) -> Vec<u8> {
    b.to_ascii_lowercase()
}

/// `b` as text. The fields hold ASCII only, so this is never empty for a field.
fn txt(b: &[u8]) -> &str {
    std::str::from_utf8(b).unwrap_or("")
}

/// Whether `s` is one of the words Postgres reads, which keep a `+` or a digit after them from starting a date.
fn is_word(s: &str) -> bool {
    month_word(s).is_some() || is_weekday(s) || KEYWORDS.contains(&s)
}

/// The month a month's name is.
fn month_word(s: &str) -> Option<i64> {
    Some(match s {
        "jan" | "january" => 1,
        "feb" | "february" => 2,
        "mar" | "march" => 3,
        "apr" | "april" => 4,
        "may" => 5,
        "jun" | "june" => 6,
        "jul" | "july" => 7,
        "aug" | "august" => 8,
        "sep" | "sept" | "september" => 9,
        "oct" | "october" => 10,
        "nov" | "november" => 11,
        "dec" | "december" => 12,
        _ => return None,
    })
}

/// Whether `s` is a day's name.
fn is_weekday(s: &str) -> bool {
    matches!(
        s,
        "sun" | "sunday" | "mon" | "monday" | "tue" | "tues" | "tuesday" | "wed" | "weds" | "wednesday" | "thu" | "thur" | "thurs" | "thursday"
            | "fri" | "friday" | "sat" | "saturday"
    )
}

/// The offset of a zone abbreviation, in minutes east of Greenwich.
fn abbrev(s: &str) -> Option<i64> {
    ABBREVS.binary_search_by(|e| e.0.cmp(s)).ok().map(|i| ABBREVS[i].1)
}

/// Sets a field that may be set once only.
fn set<T>(slot: &mut Option<T>, v: T) -> Result<(), Fail> {
    if slot.is_some() {
        return Err(Fail::Syntax);
    }
    *slot = Some(v);
    Ok(())
}

/// The value of a run of digits, capped so that it cannot overflow. `None` for an empty run or any other byte.
fn value(b: &[u8]) -> Option<i64> {
    if b.is_empty() || !b.iter().all(u8::is_ascii_digit) {
        return None;
    }
    Some(b.iter().fold(0i64, |v, c| (v * 10 + i64::from(c - b'0')).min(1 << 40)))
}

/// A run of digits as an i32 field: past an i32 it is out of range.
fn int(b: &[u8]) -> Result<i64, Fail> {
    let v = value(b).ok_or(Fail::Syntax)?;
    if v > i64::from(i32::MAX) {
        return Err(Fail::Range);
    }
    Ok(v)
}

/// The digits before the first `.` and the digits after it (empty when there is none).
fn split_dot(t: &[u8]) -> (&[u8], &[u8]) {
    match t.iter().position(|c| *c == b'.') {
        Some(k) => (&t[..k], &t[k + 1..]),
        None => (t, &[]),
    }
}

/// The nanoseconds a second's fraction has past its microseconds: its 7th to 9th digits.
fn past_micros(f: &[u8]) -> i64 {
    (6..9).fold(0, |v, i| v * 10 + f.get(i).map_or(0, |c| i64::from(c.wrapping_sub(b'0'))))
}

/// The microseconds of a fraction of `unit` microseconds: its first 12 digits are used, and the result is cut, not rounded.
fn frac_micros(f: &[u8], unit: i64) -> i64 {
    let (mut num, mut den) = (0i128, 1i128);
    for c in f.iter().take(12) {
        num = num * 10 + i128::from(c.wrapping_sub(b'0'));
        den *= 10;
    }
    (num * i128::from(unit) / den) as i64
}

/// A TIME field's text as its microseconds in the day (up to 24:00:00).
fn clock(t: &[u8]) -> Result<i64, Fail> {
    let (head, frac) = split_dot(t);
    if frac.iter().any(|c| *c == b'.' || *c == b':') {
        return Err(Fail::Syntax);
    }
    let parts: Vec<&[u8]> = head.split(|c| *c == b':').collect();
    let v = |p: &[u8]| if p.is_empty() { Some(0) } else { value(p) };
    let dotted = t.contains(&b'.');
    let (h, m, s) = match (parts.len(), dotted) {
        (3, _) => (v(parts[0]), v(parts[1]), v(parts[2])),
        (2, true) => (Some(0), v(parts[0]), v(parts[1])),
        (2, false) => (v(parts[0]), v(parts[1]), Some(0)),
        _ => return Err(Fail::Syntax),
    };
    let (Some(h), Some(m), Some(s)) = (h, m, s) else {
        return Err(Fail::Syntax);
    };
    if h > 24 || m > 59 || s > 60 {
        return Err(Fail::Range);
    }
    let us = (h * 3600 + m * 60 + s) * SEC + frac_micros(frac, SEC);
    if us > DAY {
        return Err(Fail::Range);
    }
    Ok(us)
}

/// An offset's text, a sign and digits as Postgres's `DecodeTimezone` reads them: `h`, `hh`, `hmm`, `hhmm`, `h:m`, `hh:mm` or
/// `hh:mm:ss`, as seconds east of Greenwich. Its range is checked before anything left over (which is 22007).
fn offset(t: &[u8]) -> Result<i64, Fail> {
    let sign = match t.first() {
        Some(b'+') => 1,
        Some(b'-') => -1,
        _ => return Err(Fail::Syntax),
    };
    let (digits, mut rest) = digit_run(&t[1..]);
    let (mut h, mut m, mut s) = (digits, 0, 0);
    if rest.first() == Some(&b':') {
        let (minutes, after) = digit_run(&rest[1..]);
        m = minutes;
        rest = after;
        if rest.first() == Some(&b':') {
            let (seconds, after) = digit_run(&rest[1..]);
            s = seconds;
            rest = after;
        }
    } else if rest.is_empty() && t.len() > 3 {
        (h, m) = (digits / 100, digits % 100);
    }
    if h > 15 || m > 59 || s > 59 {
        return Err(Fail::Zone);
    }
    if !rest.is_empty() {
        return Err(Fail::Syntax);
    }
    Ok(sign * (h * 3600 + m * 60 + s))
}

/// The value of the digits at the start of `b`, which is 0 for none, and the rest of `b`.
fn digit_run(b: &[u8]) -> (i64, &[u8]) {
    let k = scan(b, 0, |x| x.is_ascii_digit());
    (value(&b[..k]).unwrap_or(0), &b[k..])
}

/// A POSIX zone name such as `gmt+2` or `foo2`: letters, then an optional sign and `h[:mm[:ss]]` west of Greenwich (`+` or
/// none) or east (`-`). `None` when the name has no such tail.
fn posix(name: &str) -> Result<Option<i64>, Fail> {
    let b = name.as_bytes();
    let k = match b.iter().position(|c| c.is_ascii_digit() || *c == b'+' || *c == b'-') {
        Some(k) if k > 0 => k,
        _ => return Ok(None),
    };
    let (east, body) = match b[k] {
        b'-' => (1, &b[k + 1..]),
        b'+' => (-1, &b[k + 1..]),
        _ => (-1, &b[k..]),
    };
    let parts: Vec<&[u8]> = body.split(|c| *c == b':').collect();
    if parts.len() > 3 || parts.iter().any(|p| value(p).is_none()) {
        return Ok(None);
    }
    let get = |k: usize| parts.get(k).and_then(|p| value(p)).unwrap_or(0);
    let (h, m, s) = (get(0), get(1), get(2));
    if h > 167 || m > 59 || s > 59 {
        return Ok(None);
    }
    Ok(Some(east * (h * 3600 + m * 60 + s)))
}

/// Reads all the fields of `b` in turn, then checks the result.
fn read(b: &[u8]) -> Result<Parsed, Fail> {
    let mut r = Read::default();
    for f in split(b)? {
        decode(&mut r, &f)?;
    }
    finish(r)
}

/// Decodes one field, after the word before it has said what it waits for.
fn decode(r: &mut Read, f: &Field) -> Result<(), Fail> {
    if let Some(w) = r.wait.take() {
        return match w {
            Wait::T => after_t(r, f),
            Wait::J => after_j(r, f),
        };
    }
    match f.ty {
        Ty::Time => {
            let us = clock(&f.text)?;
            r.nanos = past_micros(split_dot(&f.text).1);
            set(&mut r.time, us)
        }
        Ty::Zone => {
            let secs = offset(&f.text)?;
            set(&mut r.zone, Zone::Offset(secs))
        }
        Ty::Num => number_field(r, &f.text),
        Ty::Date => date_field(r, &f.text),
        Ty::Str => word(r, &f.text),
    }
}

/// The field after `t`: a time, a run-together time, or a date that starts with digits.
fn after_t(r: &mut Read, f: &Field) -> Result<(), Fail> {
    match f.ty {
        Ty::Time => {
            let us = clock(&f.text)?;
            r.nanos = past_micros(split_dot(&f.text).1);
            set(&mut r.time, us)
        }
        Ty::Num => run_together(r, &f.text),
        Ty::Date if f.text.first().is_some_and(u8::is_ascii_digit) => run_offset(r, &f.text),
        _ => Err(Fail::Syntax),
    }
}

/// The field after `j`: a Julian day, with or without its fraction, or a day followed by an offset.
fn after_j(r: &mut Read, f: &Field) -> Result<(), Fail> {
    match f.ty {
        Ty::Num => julian(r, &f.text),
        Ty::Date => julian_offset(r, &f.text),
        _ => Err(Fail::Syntax),
    }
}

/// A Julian day, and its fraction as the time of the day.
fn julian(r: &mut Read, t: &[u8]) -> Result<(), Fail> {
    let (whole, frac) = split_dot(t);
    julian_day(r, whole)?;
    if !frac.is_empty() {
        set(&mut r.time, frac_micros(frac, DAY))?;
    }
    Ok(())
}

/// A Julian day and an offset, as `2460315-08`: the day at midnight in that zone.
fn julian_offset(r: &mut Read, t: &[u8]) -> Result<(), Fail> {
    let k = scan(t, 0, |x| x.is_ascii_digit());
    let (days, rest) = (&t[..k], &t[k..]);
    if rest.first() != Some(&b'-') {
        return Err(Fail::Syntax);
    }
    julian_day(r, days)?;
    set(&mut r.time, 0)?;
    let secs = offset(rest)?;
    set(&mut r.zone, Zone::Offset(secs))
}

/// Sets the date of a Julian day number (2440588 is 1970-01-01).
fn julian_day(r: &mut Read, digits: &[u8]) -> Result<(), Fail> {
    let (year, month, day) = civil(int(digits)? - JULIAN_UNIX);
    set(&mut r.year, year)?;
    set(&mut r.month, month)?;
    set(&mut r.day, day)?;
    r.julian = true;
    Ok(())
}

/// A word, as a month, a day of the week, am or pm, an era, a keyword, a zone's abbreviation, or a region.
fn word(r: &mut Read, text: &[u8]) -> Result<(), Fail> {
    let s = txt(text);
    if let Some(m) = month_word(s) {
        if r.month.is_some_and(|v| (1..=31).contains(&v)) && !r.text_month && r.day.is_none() {
            r.day = r.month.take();
        }
        set(&mut r.month, m)?;
        r.text_month = true;
        return Ok(());
    }
    if is_weekday(s) {
        return set(&mut r.weekday, true);
    }
    match s {
        "am" => set(&mut r.pm, false),
        "pm" => set(&mut r.pm, true),
        "ad" => set(&mut r.era, false),
        "bc" => set(&mut r.era, true),
        "at" | "on" => Ok(()),
        "epoch" => {
            set(&mut r.year, 1970)?;
            set(&mut r.month, 1)?;
            set(&mut r.day, 1)?;
            r.julian = true;
            set(&mut r.time, 0)?;
            set(&mut r.zone, Zone::Offset(0))
        }
        "allballs" => {
            set(&mut r.time, 0)?;
            set(&mut r.zone, Zone::Offset(0))
        }
        "t" => {
            if r.year.is_none() || r.month.is_none() || r.day.is_none() {
                return Err(Fail::Syntax);
            }
            r.wait = Some(Wait::T);
            Ok(())
        }
        "j" | "jd" | "julian" => {
            r.wait = Some(Wait::J);
            Ok(())
        }
        "infinity" | "+infinity" | "-infinity" => Err(Fail::Held("a value here is a day of the calendar")),
        "now" | "today" | "tomorrow" | "yesterday" => Err(Fail::Held("write now() or current_date")),
        _ if KEYWORDS.contains(&s) => Err(Fail::Syntax), // (a word Postgres reads in an INTERVAL or an EXTRACT)
        _ => {
            if let Some(minutes) = abbrev(s) {
                set(&mut r.zone, Zone::Offset(minutes * 60))
            } else if zones::instant(s, 0).is_some() {
                set(&mut r.zone, Zone::Region(s.to_string()))
            } else {
                Err(Fail::Syntax)
            }
        }
    }
}

/// A field of a date: a date, or with its month and day set, a run-together time with an offset, or a zone's name.
fn date_field(r: &mut Read, text: &[u8]) -> Result<(), Fail> {
    if r.month.is_some() && r.day.is_some() {
        if text.first().is_some_and(u8::is_ascii_digit) {
            return run_offset(r, text);
        }
        return zone_name(r, text);
    }
    date_parts(r, text)
}

/// A zone's name after a whole time: a region, else a POSIX name, else refused.
fn zone_name(r: &mut Read, text: &[u8]) -> Result<(), Fail> {
    let name = txt(text).to_string();
    if zones::instant(&name, 0).is_some() {
        return set(&mut r.zone, Zone::Region(name));
    }
    match posix(&name)? {
        Some(secs) => set(&mut r.zone, Zone::Offset(secs)),
        None => Err(Fail::Region(name)),
    }
}

/// A run-together time with an offset from its first `-`, as `103015-08`.
fn run_offset(r: &mut Read, t: &[u8]) -> Result<(), Fail> {
    let k = t.iter().position(|c| *c == b'-').ok_or(Fail::Syntax)?;
    let (clock_part, rest) = (&t[..k], &t[k..]);
    let secs = offset(rest)?;
    if r.time.is_some() || (r.year.is_none() && clock_part.len() != 4) {
        return Err(Fail::Syntax);
    }
    run_together(r, clock_part)?;
    set(&mut r.zone, Zone::Offset(secs))
}

/// A run of four or six digits, `hhmm` or `hhmmss`, with an optional fraction. Its values are not checked.
fn run_together(r: &mut Read, t: &[u8]) -> Result<(), Fail> {
    let (whole, frac) = split_dot(t);
    if !(whole.len() == 4 || whole.len() == 6) || !whole.iter().all(u8::is_ascii_digit) {
        return Err(Fail::Syntax);
    }
    let part = |a: usize, b: usize| value(&whole[a..b]).unwrap_or(0);
    let secs = part(0, 2) * 3600 + part(2, 4) * 60 + if whole.len() == 6 { part(4, 6) } else { 0 };
    r.nanos = past_micros(frac);
    set(&mut r.time, secs * SEC + frac_micros(frac, SEC))
}

/// The date parts of a field: a month's name, then numbers in turn. Year, month and day must all be set by the field.
fn date_parts(r: &mut Read, text: &[u8]) -> Result<(), Fail> {
    let parts = parts(text)?;
    let mut here = false;
    for p in parts.iter().filter(|p| p.first().is_some_and(u8::is_ascii_alphabetic)) {
        set(&mut r.month, month_word(txt(p)).ok_or(Fail::Syntax)?)?;
        here = true;
    }
    let text_month = r.text_month || here;
    for p in parts.iter().filter(|p| p.first().is_some_and(u8::is_ascii_digit)) {
        number(r, p, text_month)?;
    }
    if r.time.is_some() || r.pm.is_some() || r.weekday.is_some() || r.era.is_some() {
        return Err(Fail::Syntax);
    }
    match (r.year, r.month, r.day) {
        (Some(_), Some(_), Some(_)) => Ok(()),
        _ => Err(Fail::Syntax),
    }
}

/// The runs of digits or of letters in a date field. The byte after each run is dropped, whatever it is.
fn parts(text: &[u8]) -> Result<Vec<&[u8]>, Fail> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < text.len() {
        while i < text.len() && !text[i].is_ascii_alphanumeric() {
            i += 1;
        }
        if i == text.len() {
            return Err(Fail::Syntax);
        }
        let start = i;
        i = if text[i].is_ascii_digit() { scan(text, i, |x| x.is_ascii_digit()) } else { scan(text, i, |x| x.is_ascii_alphabetic()) };
        out.push(&text[start..i]);
        i += 1;
    }
    Ok(out)
}

/// A field of digits, the way the text reads it: a dotted number, six or more digits, or a plain number.
fn number_field(r: &mut Read, t: &[u8]) -> Result<(), Fail> {
    let none = r.year.is_none() && r.month.is_none() && r.day.is_none();
    let whole = r.year.is_some() && r.month.is_some() && r.day.is_some();
    if t.contains(&b'.') {
        if none {
            return date_parts(r, t);
        }
        if split_dot(t).0.len() >= 3 {
            return run_together(r, t);
        }
        return Err(Fail::Syntax);
    }
    if t.len() >= 6 {
        if none {
            return split_ymd(r, t);
        }
        if whole {
            return run_together(r, t);
        }
        return Err(Fail::Syntax);
    }
    let text_month = r.text_month;
    number(r, t, text_month)
}

/// Six or more digits with no date set: the last two are the day, the two before them the month, the rest the year.
fn split_ymd(r: &mut Read, t: &[u8]) -> Result<(), Fail> {
    let n = t.len();
    set(&mut r.year, int(&t[..n - 4])?)?;
    set(&mut r.month, int(&t[n - 4..n - 2])?)?;
    set(&mut r.day, int(&t[n - 2..])?)?;
    r.two_digit = n - 4 <= 2;
    Ok(())
}

/// A number, by which of the date's parts are set (`text_month`: a month's name came before it).
fn number(r: &mut Read, t: &[u8], text_month: bool) -> Result<(), Fail> {
    let v = int(t)?;
    let n = t.len();
    match (r.year.is_some(), r.month.is_some(), r.day.is_some()) {
        (false, false, false) => {
            if n >= 3 {
                set(&mut r.year, v)?;
                r.two_digit = false;
            } else {
                set(&mut r.month, v)?;
            }
            Ok(())
        }
        (true, false, false) => {
            if n == 3 && (1..=366).contains(&v) {
                set(&mut r.doy, v)?;
                set(&mut r.month, 0)?;
                set(&mut r.day, 0)
            } else {
                set(&mut r.month, v)
            }
        }
        (false, true, false) => {
            if text_month && n >= 3 {
                set(&mut r.year, v)
            } else {
                set(&mut r.day, v)
            }
        }
        (false, true, true) => {
            set(&mut r.year, v)?;
            r.two_digit = n <= 2;
            Ok(())
        }
        (true, true, false) => set(&mut r.day, v),
        (true, true, true) => run_together(r, t),
        _ => Err(Fail::Syntax),
    }
}

/// What is left once every field is read: the year by its era, the day of the year, the ranges, am and pm, and a whole date.
fn finish(r: Read) -> Result<Parsed, Fail> {
    if r.wait.is_some() {
        return Err(Fail::Syntax);
    }
    let (mut year, mut month, mut day) = (r.year, r.month, r.day);
    if let (Some(y), false) = (r.year, r.julian) {
        year = Some(if r.era == Some(true) {
            if y == 0 {
                return Err(Fail::Range);
            }
            1 - y
        } else if r.two_digit {
            if y < 70 { 2000 + y } else { 1900 + y }
        } else if y == 0 {
            return Err(Fail::Range);
        } else {
            y
        });
    }
    if let (Some(doy), Some(y)) = (r.doy, year) {
        let (yy, mm, dd) = civil(days_from_civil(y, 1, 1) + doy - 1);
        (year, month, day) = (Some(yy), Some(mm), Some(dd));
    }
    if month.is_some_and(|m| !(1..=12).contains(&m)) || day.is_some_and(|d| !(1..=31).contains(&d)) {
        return Err(Fail::Range);
    }
    if let (Some(y), Some(m), Some(d)) = (year, month, day) {
        if d > days_in(y, m) {
            return Err(Fail::Range);
        }
    }
    let mut time = r.time;
    if let Some(pm) = r.pm {
        let t = time.unwrap_or(0);
        let hour = t / HOUR;
        if hour > 12 {
            return Err(Fail::Range);
        }
        time = Some((hour % 12 + if pm { 12 } else { 0 }) * HOUR + t % HOUR);
    }
    match (year, month, day) {
        (Some(year), Some(month), Some(day)) => Ok(Parsed { year, month, day, time, nanos: r.nanos, zone: r.zone }),
        _ => Err(Fail::Syntax),
    }
}

/// The microseconds of a date and time as the clock writes them (the time may pass 24:00:00). A year past what the
/// arithmetic holds is past 9999 already.
fn wall(p: &Parsed) -> Result<i64, Fail> {
    if !(-10_000..=10_000).contains(&p.year) {
        return Err(Fail::Beyond);
    }
    Ok(days_from_civil(p.year, p.month, p.day) * DAY + p.time.unwrap_or(0))
}

/// `us` if its year is 1 to 9999, else refused: Arrow reads no other year.
fn checked(us: i64) -> Result<i64, Fail> {
    if (1..=9999).contains(&civil(us.div_euclid(DAY)).0) {
        Ok(us)
    } else {
        Err(Fail::Beyond)
    }
}

/// A date as it is written: a year past 9999 with a sign, a year before 1 as Arrow's signed astronomical year.
fn date_text(year: i64, month: i64, day: i64) -> String {
    if year > 9999 {
        format!("+{year}-{month:02}-{day:02}")
    } else if year < 1 {
        format!("-{:04}-{month:02}-{day:02}", -year)
    } else {
        format!("{year:04}-{month:02}-{day:02}")
    }
}

/// A clock's microseconds since 1970, and the nanoseconds past them, as `2024-01-05 10:30:15.5`, its fraction cut of trailing zeros.
fn stamp(us: i64, nanos: i64) -> String {
    let (year, month, day) = civil(us.div_euclid(DAY));
    let rem = us.rem_euclid(DAY);
    let (secs, micros) = (rem / SEC, rem % SEC);
    let fraction = match micros * 1_000 + nanos {
        0 => String::new(),
        f => format!(".{f:09}").trim_end_matches('0').to_string(),
    };
    format!("{year:04}-{month:02}-{day:02} {:02}:{:02}:{:02}{fraction}", secs / 3600, secs / 60 % 60, secs % 60)
}

/// An offset as `+HH:MM`, its sign first.
fn offset_text(secs: i64) -> String {
    let minutes = secs.abs() / 60;
    format!("{}{:02}:{:02}", if secs < 0 { '-' } else { '+' }, minutes / 60, minutes % 60)
}

/// Days in a month of the proleptic Gregorian calendar, year as astronomical.
pub(crate) fn days_in(year: i64, month: i64) -> i64 {
    match month {
        2 if year.rem_euclid(4) == 0 && (year.rem_euclid(100) != 0 || year.rem_euclid(400) == 0) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// Days since 1970-01-01 of a civil date (Howard Hinnant's algorithm).
pub(crate) fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// The civil date of a day count since 1970-01-01, as (year, month, day). By multiplications alone for the days a u32 counts
/// (Neri and Schneider, "Euclidean affine functions and their application to calendar algorithms", 2023): a year begins in March
/// there, so that a leap day is its last.
pub(crate) fn civil(days: i64) -> (i64, i64, i64) {
    /// 82 eras of 400 years, so that a day long before 1970 counts from 0 too.
    const ERAS: i64 = 82;
    let Some(n) = days.checked_add(719_468 + ERAS * 146_097).and_then(|n| u32::try_from(n).ok()).filter(|n| *n < 1 << 30) else { return far(days) };
    let n = 4 * n + 3;
    let (century, day) = (n / 146_097, n % 146_097 / 4);
    let p = 2_939_745 * u64::from(4 * day + 3);
    let (year, day) = ((p >> 32) as u32, p as u32 / 2_939_745 / 4);
    let m = 2_141 * day + 197_913;
    let (month, next) = (m >> 16, u32::from(day >= 306)); // (January and February are the next year's)
    let year = i64::from(100 * century + year + next) - ERAS * 400;
    (year, i64::from(month - 12 * next), i64::from((m & 0xffff) / 2_141 + 1))
}

/// `civil` of any day.
fn far(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each day of 800 years around 1970, and days far off, by both ways.
    #[test]
    fn a_days_date_by_multiplications_is_the_calendars() {
        let far_off = [-12_699_422, -12_699_423, -719_468, -719_469, 1_061_042_401, 1_061_042_402, 1 << 30, i64::from(i32::MIN), i64::from(i32::MAX), 106_751_991, -106_751_991];
        for day in (-146_097..146_097).chain((-12_699_500..1_061_042_500).step_by(99_991)).chain(far_off) {
            let (y, m, d) = civil(day);
            assert_eq!((y, m, d), far(day), "{day}");
            assert_eq!(days_from_civil(y, m, d), day);
        }
    }

    fn own(r: Result<Cow<'_, str>, String>) -> Result<String, String> {
        r.map(Cow::into_owned)
    }

    // (text, date, local, zoned); the zone is the stub's: America/New_York is UTC-5 in winter.
    #[test]
    fn a_text_is_read_as_postgres_reads_it() {
        for (text, day, local_text, zoned_text) in [
            ("2024-01-05", "2024-01-05", "2024-01-05", "2024-01-05"), // (its midnight to Arrow)
            ("2024-1-5 1:30", "2024-01-05", "2024-01-05 01:30:00", "2024-01-05 01:30:00"),
            ("2024-01-05 10:30:15+02", "2024-01-05", "2024-01-05 10:30:15", "2024-01-05 10:30:15+02"),
            ("2024-01-05 23:00:00 -08", "2024-01-05", "2024-01-05 23:00:00", "2024-01-05 23:00:00-08:00"),
            ("2024-01-05 10:30:15 +02:30:15", "2024-01-05", "2024-01-05 10:30:15", "2024-01-05 08:00:00Z"),
            ("2024-01-05 10:30:15 EST", "2024-01-05", "2024-01-05 10:30:15", "2024-01-05 10:30:15-05:00"),
            ("2024-01-05 10:30:15 America/New_York", "2024-01-05", "2024-01-05 10:30:15", "2024-01-05 15:30:15Z"),
            ("2000-12-05 10:00 gmt+2", "2000-12-05", "2000-12-05 10:00:00", "2000-12-05 10:00:00-02:00"),
            ("2024-01-05 24:00:00", "2024-01-05", "2024-01-06 00:00:00", "2024-01-06 00:00:00"),
            ("5 Jan 2024 10:30:15.123456789", "2024-01-05", "2024-01-05 10:30:15.123456789", "2024-01-05 10:30:15.123456789"),
            ("20240105 103015.0000005 EST", "2024-01-05", "2024-01-05 10:30:15.0000005", "2024-01-05 10:30:15.0000005-05:00"),
            ("2024-01-05 23:59:60", "2024-01-05", "2024-01-06 00:00:00", "2024-01-06 00:00:00"),
            ("20240105T103015", "2024-01-05", "2024-01-05 10:30:15", "2024-01-05 10:30:15"),
            ("2024-01-05 10:30:15.123456789", "2024-01-05", "2024-01-05 10:30:15.123456789", "2024-01-05 10:30:15.123456789"), // (a TIMESTAMP(9)'s; one of microseconds cuts it)
            ("2024-01-05 10:30 PM", "2024-01-05", "2024-01-05 22:30:00", "2024-01-05 22:30:00"),
            ("2024-01-05 12:00 am", "2024-01-05", "2024-01-05 00:00:00", "2024-01-05 00:00:00"),
            ("5 Jan 2024", "2024-01-05", "2024-01-05 00:00:00", "2024-01-05 00:00:00"),
            ("1/5/69", "2069-01-05", "2069-01-05 00:00:00", "2069-01-05 00:00:00"),
            ("2024.005", "2024-01-05", "2024-01-05 00:00:00", "2024-01-05 00:00:00"),
            ("2024-jan15", "2024-01-05", "2024-01-05 00:00:00", "2024-01-05 00:00:00"),
            ("0044-03-15 BC", "-0043-03-15", "", ""),
            ("10000-01-05", "+10000-01-05", "", ""),
            ("+10000-01-05", "+10000-01-05", "", ""),
            ("-0043-03-15", "-0043-03-15", "", ""),
        ] {
            assert_eq!(own(date(text)), Ok(day.to_string()), "date {text}");
            let arrow = datafusion::arrow::compute::cast(&datafusion::arrow::array::StringArray::from(vec![day]), &datafusion::arrow::datatypes::DataType::Date32).unwrap();
            let same = arrow.as_any().downcast_ref::<datafusion::arrow::array::Date32Array>().unwrap().value(0);
            assert_eq!(days(text), Ok(same), "the days of {text}");
            if !local_text.is_empty() {
                assert_eq!(own(local(text)), Ok(local_text.to_string()), "local {text}");
                assert_eq!(own(zoned(text)), Ok(zoned_text.to_string()), "zoned {text}");
            }
        }

        for (text, want) in [("2024-13-45", "22008"), ("0000-01-01", "22008"), ("5874898-01-01", "22008"), ("+5874898-01-01", "22008"), ("soon", "22007")] {
            assert_eq!(days(text).map_err(|why| code(&why)), Err(want), "{text}");
        }
        assert_eq!((days("5874897-12-31").is_ok(), days("4714-11-24 BC").is_ok(), days("4714-11-23 BC").is_ok()), (true, true, false));

        for (year, month, day) in [1, 4, 100, 1900, 1970, 2000, 2023, 2024, 9999].into_iter().flat_map(|y| (0..=13).flat_map(move |m| (0..=32).map(move |d| (y, m, d)))) {
            let text = format!("{year:04}-{month:02}-{day:02}");
            assert_eq!(days(&text).ok(), Date32Type::parse(&text), "{text}, as Arrow reads a plain day");
        }

        // (text, SQLSTATE of its refusal from `local`)
        for (text, want) in [
            ("2024-01-05 10:30:15 abc", "22007"),
            ("2024", "22007"),
            ("Fri 2024-01-05", "22007"),
            ("2024-01-05 10", "22007"),
            ("2024-01-05 25:00", "22008"),
            ("2024-02-30", "22008"),
            ("2024-13-01", "22008"),
            ("2024-01-05 10:30:15+16", "22009"),
            ("2024-01-05 10:30 Foo/Bar", "22023"),
            ("2024-01-05 infinity", "0A000"),
            ("now", "0A000"),
            ("0000-01-01", "22008"),
            ("5874898-01-01", "22008"),
        ] {
            let refusal = local(text).unwrap_err();
            assert_eq!(code(&refusal), want, "{text}: {refusal}");
        }
    }

    #[test]
    fn a_canonical_text_is_borrowed() {
        assert!(matches!(local("2024-01-05 10:30:15.5"), Ok(Cow::Borrowed("2024-01-05 10:30:15.5"))));
        assert!(matches!(date("2024-01-05"), Ok(Cow::Borrowed("2024-01-05"))));
        assert!(matches!(zoned("2024-01-05T10:30:15+02:00"), Ok(Cow::Borrowed(_))));
        assert!(matches!(local("2024-01-05 10:30:15+02:00"), Ok(Cow::Borrowed("2024-01-05 10:30:15"))));
        assert!(matches!(local("2024-01-05"), Ok(Cow::Borrowed("2024-01-05"))));
        assert!(matches!(zoned("2024-01-05 10:30:15+02"), Ok(Cow::Borrowed(_))));
    }
}
