//! Dates, timestamps and times as Postgres and DuckDB write them, the one writer of SQL's texts and of the Postgres door: a cast to
//! text (`casts::leaf_texts`), a list's items, JSON (`pg_json_make`, `duck_json`) and `pg.rs`. (The files COPY writes and the HTTP
//! answers are Arrow's: `base/src/answer.rs`.) A digit pair at a time into one buffer: Arrow's formatter goes
//! through chrono's for each value, and the casts' rules (`casts::leaf_text`) then made a second and a third string of it: 380 ns a
//! row, where DuckDB takes 80.
//!
//! A space stands between the date and the time, and a fraction has only the digits it needs. A year past 9999 is written whole
//! (`12000-01-02`; Arrow's `+12000-01-02` is no date to Postgres), and one before 1 by its number before Christ (`0044-03-15 BC`).
//! Spark's casts have Java's years (`sparks`).
use chrono::{Offset, TimeZone};
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringArray};
use datafusion::arrow::buffer::{Buffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Int64Type, TimeUnit, TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
};
use datafusion::common::Result;
use pondra_base::calendar::civil;

/// The seconds of a day.
const DAY: i64 = 86_400;

/// `a`'s values as text; `other` writes a time that is none of a day's, and a moment past the calendar of a zone. None where `a` is no
/// date, no timestamp and no time.
pub(crate) fn of(a: &ArrayRef, other: impl Fn(usize) -> Result<String>) -> Result<Option<ArrayRef>> { written(a, Years::Postgres, &other) }

/// A DATE's or a plain TIMESTAMP's values as Spark's cast writes them: `+12000-01-02`, `-0043-03-15`. None for any other column.
pub(crate) fn sparks(a: &ArrayRef) -> Result<Option<ArrayRef>> {
    match a.data_type() {
        DataType::Date32 | DataType::Timestamp(_, None) => written(a, Years::Java, &|_| datafusion::common::internal_err!("a moment without a text")),
        _ => Ok(None),
    }
}

fn written(a: &ArrayRef, years: Years, other: &dyn Fn(usize) -> Result<String>) -> Result<Option<ArrayRef>> {
    match a.data_type() {
        DataType::Date32 => texts(a, other, &|out, seconds, _, _| {
            dated(out, seconds.div_euclid(DAY), years, |_| ());
            true
        }),
        DataType::Timestamp(_, Some(zone)) if !utc(zone) => {
            let zone: Tz = zone.parse()?;
            texts_of(a, other, &|out, seconds, fraction, places| match east(&zone, seconds) {
                Some((east, zone)) => {
                    stamp(out, seconds + east, (fraction, places), ' ', &zone);
                    true
                }
                None => false,
            })
        }
        DataType::Timestamp(_, zone) => {
            let zone = if zone.is_some() { "+00" } else { "" };
            texts(a, other, &|out, seconds, fraction, places| {
                dated(out, seconds.div_euclid(DAY), years, |out| clocked(out, seconds, (fraction, places), ' ', zone));
                true
            })
        }
        DataType::Time32(_) | DataType::Time64(_) => texts(a, other, &|out, seconds, fraction, places| {
            let told = (0..DAY).contains(&seconds);
            if told {
                clock(out, seconds, (fraction, places));
            }
            told
        }),
        _ => Ok(None),
    }
}

/// Row `i` of `a`, not NULL, as `of` writes it, where that is a date or a timestamp.
pub(crate) fn one(a: &dyn Array, i: usize) -> Result<Option<String>> {
    if a.data_type() == &DataType::Date32 {
        return Ok(Some(text(|out| day(out, a.as_primitive::<Date32Type>().value(i).into(), |_| ()))));
    }
    let (DataType::Timestamp(_, zone), Some((seconds, fraction))) = (a.data_type(), moment(a, i)) else { return Ok(None) };
    let Some((east, zone)) = clock_of(zone.as_deref(), seconds)? else { return Ok(None) };
    Ok(Some(text(|out| stamp(out, seconds + east, fraction, ' ', &zone))))
}

/// The clock a timestamp is written on, by the zone its type names: how many seconds east of UTC it is `seconds` after 1970, and
/// what stands after the time (nothing for a type with no zone). None past chrono's calendar.
pub(crate) fn clock_of(zone: Option<&str>, seconds: i64) -> Result<Option<(i64, String)>> {
    Ok(match zone {
        None => Some((0, String::new())),
        Some(zone) if utc(zone) => Some((0, "+00".to_string())),
        Some(zone) => east(&zone.parse()?, seconds),
    })
}

/// Row `i` of a timestamp column, not NULL: its whole seconds since 1970, and the units past them, of so many digits a second.
pub(crate) fn moment(a: &dyn Array, i: usize) -> Option<(i64, (i64, usize))> {
    let DataType::Timestamp(unit, _) = a.data_type() else { return None };
    let count = match unit {
        TimeUnit::Second => a.as_primitive::<TimestampSecondType>().value(i),
        TimeUnit::Millisecond => a.as_primitive::<TimestampMillisecondType>().value(i),
        TimeUnit::Microsecond => a.as_primitive::<TimestampMicrosecondType>().value(i),
        TimeUnit::Nanosecond => a.as_primitive::<TimestampNanosecondType>().value(i),
    };
    let (second, places) = second(unit);
    Some((count.div_euclid(second), (count.rem_euclid(second), places)))
}

/// How many of `unit` a second has, and how many digits.
fn second(unit: &TimeUnit) -> (i64, usize) {
    match unit {
        TimeUnit::Second => (1, 0),
        TimeUnit::Millisecond => (1_000, 3),
        TimeUnit::Microsecond => (1_000_000, 6),
        TimeUnit::Nanosecond => (1_000_000_000, 9),
    }
}

fn utc(zone: &str) -> bool { matches!(zone, "UTC" | "+00:00") }

/// How many seconds east of UTC `zone` is `seconds` after 1970, and its text: `+05:30`, `+05:53:28`. None past chrono's calendar.
pub(crate) fn east(zone: &Tz, seconds: i64) -> Option<(i64, String)> {
    let at = chrono::DateTime::from_timestamp(seconds, 0)?.naive_utc();
    let east = zone.offset_from_utc_datetime(&at).fix().local_minus_utc();
    let more = if east % 60 == 0 { String::new() } else { format!(":{:02}", east.unsigned_abs() % 60) };
    Some((east.into(), crate::pg_formats::offset_text(east, false) + &more))
}

/// What writes a moment: given its whole seconds (since 1970, or midnight for a time), and the units past them, which are so many
/// digits of a second. False, and nothing written, for one it leaves.
type Writes<'a> = &'a dyn Fn(&mut Vec<u8>, i64, i64, usize) -> bool;

/// `a`'s values as `write` writes them, and `other` the ones it leaves. None where `a` is no date, no timestamp with no zone or
/// in UTC, and no time.
pub(crate) fn texts(a: &ArrayRef, other: &dyn Fn(usize) -> Result<String>, write: Writes) -> Result<Option<ArrayRef>> {
    match a.data_type() {
        DataType::Timestamp(_, Some(zone)) if !utc(zone) => Ok(None),
        _ => texts_of(a, other, write),
    }
}

/// `texts`, of a timestamp in any zone too: `write` is given its moment in UTC.
fn texts_of(a: &ArrayRef, other: &dyn Fn(usize) -> Result<String>, write: Writes) -> Result<Option<ArrayRef>> {
    let unit = match a.data_type() {
        DataType::Date32 => &TimeUnit::Second,
        DataType::Timestamp(u, _) | DataType::Time32(u) | DataType::Time64(u) => u,
        _ => return Ok(None),
    };
    let (second, places) = second(unit);
    let (counts, seconds_each) = match a.data_type() {
        DataType::Date32 => (cast(&cast(a, &DataType::Int32)?, &DataType::Int64)?, 86_400),
        DataType::Time32(_) => (cast(&cast(a, &DataType::Int32)?, &DataType::Int64)?, 1),
        _ => (cast(a, &DataType::Int64)?, 1),
    };
    let counts = counts.as_primitive::<Int64Type>().values();
    each(a, 27, |i, text| {
        let count = counts[i];
        if !write(text, count.div_euclid(second) * seconds_each, count.rem_euclid(second), places) {
            text.extend_from_slice(other(i)?.as_bytes());
        }
        Ok(())
    })
    .map(Some)
}

/// A text for each value of `a` that is not NULL, as `write` adds it to those before; most take `width` bytes at most.
pub(crate) fn each(a: &ArrayRef, width: usize, mut write: impl FnMut(usize, &mut Vec<u8>) -> Result<()>) -> Result<ArrayRef> {
    let nulls = a.nulls().filter(|n| n.null_count() > 0);
    let mut text = Vec::with_capacity(a.len() * width);
    let mut ends = Vec::with_capacity(a.len() + 1);
    ends.push(0i32);
    for i in 0..a.len() {
        if nulls.is_none_or(|n| n.is_valid(i)) {
            write(i, &mut text)?;
        }
        ends.push(i32::try_from(text.len()).map_err(|_| datafusion::common::exec_datafusion_err!("a batch's texts take more than 2 GB"))?);
    }
    let texts = StringArray::try_new(OffsetBuffer::new(ScalarBuffer::from(ends)), Buffer::from_vec(text), a.nulls().cloned())?;
    Ok(std::sync::Arc::new(texts))
}

/// The two digits of `n`, below 100.
pub(crate) fn pair(out: &mut Vec<u8>, n: i64) { out.extend_from_slice(&two(n)); }

pub(crate) fn two(n: i64) -> [u8; 2] { [b'0' + (n / 10) as u8, b'0' + (n % 10) as u8] }

/// Three numbers below 100 with a mark between them: a time, and a day after its century.
fn three(a: i64, b: i64, c: i64, mark: u8) -> [u8; 8] {
    let ([a, d], [b, e], [c, f]) = (two(a), two(b), two(c));
    [a, d, mark, b, e, mark, c, f]
}

/// Whose the text of a year past 9999, or before 1, is.
#[derive(Clone, Copy)]
enum Years {
    /// `12000-01-02`, `0044-03-15 BC`.
    Postgres,
    /// `+12000-01-02`, `-0043-03-15`, as Spark writes them.
    Java,
}

/// The day `days` after 1970-01-01 as a DATE is written, `rest` after it (a timestamp's clock and zone), and `BC` at the end of a year
/// before 1.
pub(crate) fn day(out: &mut Vec<u8>, days: i64, rest: impl FnOnce(&mut Vec<u8>)) { dated(out, days, Years::Postgres, rest) }

fn dated(out: &mut Vec<u8>, days: i64, years: Years, rest: impl FnOnce(&mut Vec<u8>)) {
    let (year, month, day) = civil(days);
    let counted = match years {
        Years::Postgres if year < 1 => 1 - year,
        _ => year.abs(),
    };
    match years {
        Years::Java if year > 9999 => out.push(b'+'),
        Years::Java if year < 0 => out.push(b'-'),
        _ => {}
    }
    if counted > 9999 {
        out.extend_from_slice((counted / 10_000).to_string().as_bytes());
    }
    let ([a, b], [c, d, e, f, g, h, i, j]) = (two(counted / 100 % 100), three(counted % 100, month, day, b'-'));
    out.extend_from_slice(&[a, b, c, d, e, f, g, h, i, j]);
    rest(out);
    if year < 1 && matches!(years, Years::Postgres) {
        out.extend_from_slice(b" BC");
    }
}

/// The moment `seconds` after 1970 and a `fraction` (so many units, of so many digits a second): `2024-01-02 03:04:05.5+00`, with
/// `between` before its clock and `zone` after it.
pub(crate) fn stamp(out: &mut Vec<u8>, seconds: i64, fraction: (i64, usize), between: char, zone: &str) {
    day(out, seconds.div_euclid(DAY), |out| clocked(out, seconds, fraction, between, zone));
}

/// What stands after a moment's day.
fn clocked(out: &mut Vec<u8>, seconds: i64, fraction: (i64, usize), between: char, zone: &str) {
    out.push(between as u8);
    clock(out, seconds.rem_euclid(DAY), fraction);
    out.extend_from_slice(zone.as_bytes());
}

/// `03:04:05.5` for the time `second` seconds after midnight and a `fraction`.
fn clock(out: &mut Vec<u8>, second: i64, (fraction, places): (i64, usize)) {
    out.extend_from_slice(&three(second / 3600, second / 60 % 60, second % 60, b':'));
    fractional(out, fraction, places);
}

/// What `write` writes, for a caller of one value.
pub(crate) fn text(write: impl FnOnce(&mut Vec<u8>)) -> String {
    let mut out = Vec::with_capacity(32);
    write(&mut out);
    String::from_utf8(out).unwrap_or_default()
}

/// `.5` for 500 of 1,000 (`places` 3); nothing for none.
fn fractional(out: &mut Vec<u8>, mut fraction: i64, mut places: usize) {
    if fraction == 0 {
        return;
    }
    while fraction % 10 == 0 {
        (fraction, places) = (fraction / 10, places - 1);
    }
    let start = out.len() + 1;
    out.push(b'.');
    out.resize(start + places, b'0');
    for at in (start..start + places).rev() {
        out[at] = b'0' + (fraction % 10) as u8;
        fraction /= 10;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{Datelike, NaiveDate, NaiveTime, TimeDelta, Timelike};
    use datafusion::arrow::array::{Date32Array, Int64Array};

    /// A day by chrono's calendar, as Postgres writes it, `rest` before its `BC`.
    fn dated(d: NaiveDate, rest: &str) -> String {
        let (year, bc) = if d.year() > 0 { (d.year(), "") } else { (1 - d.year(), " BC") };
        format!("{year:04}-{:02}-{:02}{rest}{bc}", d.month(), d.day())
    }

    /// A clock by chrono, with only the digits its fraction needs.
    fn clocked(t: NaiveTime) -> String {
        let fraction = format!(".{:09}", t.nanosecond());
        format!("{:02}:{:02}:{:02}{}", t.hour(), t.minute(), t.second(), fraction.trim_end_matches('0').trim_end_matches('.'))
    }

    /// Row `i` of `a`, a column of moments or of times, as its whole seconds and the nanoseconds past them.
    fn parts(a: &ArrayRef, i: usize) -> (i64, i64) {
        let (DataType::Timestamp(unit, _) | DataType::Time32(unit) | DataType::Time64(unit)) = a.data_type() else { panic!("no moments") };
        let count = match a.data_type() {
            DataType::Time32(_) => cast(&cast(a, &DataType::Int32).unwrap(), &DataType::Int64).unwrap(),
            _ => cast(a, &DataType::Int64).unwrap(),
        };
        let count = count.as_primitive::<Int64Type>().value(i);
        let second = match unit {
            TimeUnit::Second => 1,
            TimeUnit::Millisecond => 1_000,
            TimeUnit::Microsecond => 1_000_000,
            TimeUnit::Nanosecond => 1_000_000_000,
        };
        (count.div_euclid(second), count.rem_euclid(second) * (1_000_000_000 / second))
    }

    fn stamped(a: &ArrayRef, i: usize) -> String {
        let (seconds, nanos) = parts(a, i);
        let at = chrono::DateTime::from_timestamp(seconds, nanos as u32).unwrap().naive_utc();
        let zone = if matches!(a.data_type(), DataType::Timestamp(_, Some(_))) { "+00" } else { "" };
        dated(at.date(), &format!(" {}{zone}", clocked(at.time())))
    }

    fn timed(a: &ArrayRef, i: usize) -> String {
        let (seconds, nanos) = parts(a, i);
        clocked(NaiveTime::from_num_seconds_from_midnight_opt(seconds as u32, nanos as u32).unwrap())
    }

    /// Every day of 40 years, days all over chrono's calendar, and a NULL.
    #[test]
    fn a_dates_text_is_the_calendars() {
        let days: Vec<Option<i32>> = (-10_000..5_000).chain((0..18_000).map(|i| i * 9_377 - 90_000_000)).map(Some).chain([None]).collect();
        let a: ArrayRef = std::sync::Arc::new(Date32Array::from(days.clone()));
        let got = of(&a, |_| panic!("every date has a text")).unwrap().unwrap();
        for (day, text) in days.iter().zip(got.as_string::<i32>()) {
            let wanted = day.map(|d| dated(NaiveDate::default() + TimeDelta::days(d.into()), ""));
            assert_eq!(text, wanted.as_deref(), "{day:?}");
        }
        assert_eq!(text(|out| day(out, 0, |_| ())), "1970-01-01");
    }

    /// As Postgres sends a TIMESTAMP and a TIMESTAMPTZ, and JSON writes one.
    #[test]
    fn a_stamp_cuts_its_fraction_and_names_its_zone() {
        let of = |seconds, micros, between, zone: &str| text(|out| stamp(out, seconds, (micros, 6), between, zone));
        assert_eq!(of(1_767_225_600, 0, ' ', ""), "2026-01-01 00:00:00");
        assert_eq!(of(1_767_225_600, 0, ' ', "+00"), "2026-01-01 00:00:00+00");
        assert_eq!(of(1_767_791_109, 500_000, ' ', ""), "2026-01-07 13:05:09.5");
        assert_eq!(of(1_767_791_109, 123_456, 'T', "+00:00"), "2026-01-07T13:05:09.123456+00:00");
        assert_eq!(of(-62_162_208_000 - 42 * 31_556_952, 0, ' ', "+00"), of(-62_162_208_000 - 42 * 31_556_952, 0, ' ', "").replace(" BC", "+00 BC"));
    }

    /// A zone's offset at each moment, to the second before there were time zones, as Postgres 16 writes it; and Spark's years.
    #[test]
    fn a_zones_offset_and_sparks_years() {
        let seconds: ArrayRef = std::sync::Arc::new(Int64Array::from(vec![253_402_297_200, -5_364_662_400, 1_704_067_200, 1_720_000_000, -63_523_872_000, 316_516_334_400]));
        let written = |t: &DataType, spark: bool| {
            let a = cast(&seconds, t).unwrap();
            let all = if spark { sparks(&a) } else { of(&a, |_| panic!("a moment without a text")) }.unwrap().unwrap();
            let all: Vec<String> = all.as_string::<i32>().iter().map(|t| t.unwrap().to_string()).collect();
            if !spark {
                assert_eq!((0..a.len()).map(|i| one(&a, i).unwrap().unwrap()).collect::<Vec<_>>(), all, "{t:?}");
            }
            all
        };
        let zone = |z: &str| written(&DataType::Timestamp(TimeUnit::Second, Some(z.into())), false);
        let kolkata = ["10000-01-01 04:30:00+05:30", "1800-01-01 05:53:28+05:53:28", "2024-01-01 05:30:00+05:30", "2024-07-03 15:16:40+05:30", "0044-01-04 05:53:28+05:53:28 BC", "12000-01-02 17:30:00+05:30"];
        assert_eq!(zone("Asia/Kolkata"), kolkata);
        assert_eq!(zone("America/New_York")[..4], ["9999-12-31 18:00:00-05", "1799-12-31 19:03:58-04:56:02", "2023-12-31 19:00:00-05", "2024-07-03 05:46:40-04"]);
        let plain = DataType::Timestamp(TimeUnit::Second, None);
        assert_eq!(written(&plain, false)[4..], ["0044-01-04 00:00:00 BC", "12000-01-02 12:00:00"]);
        assert_eq!(written(&plain, true)[2..], ["2024-01-01 00:00:00", "2024-07-03 09:46:40", "-0043-01-04 00:00:00", "+12000-01-02 12:00:00"]);
    }

    /// Each value's text is the one chrono's calendar gives, at every unit: 20,000 values from a seeded generator, the first and
    /// last days of months and years, and years past 9999 and before 1.
    #[test]
    fn a_columns_texts_are_each_values_own() {
        let mut state = 7u64;
        let mut next = || {
            state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            state >> 1
        };
        for (unit, second) in [(TimeUnit::Second, 1i64), (TimeUnit::Millisecond, 1_000), (TimeUnit::Microsecond, 1_000_000), (TimeUnit::Nanosecond, 1_000_000_000)] {
            let edges = ["0001-01-01", "1582-10-15", "1899-12-31", "1900-03-01", "1970-01-01", "1999-12-31", "2000-02-29", "2024-02-29", "2024-03-01", "2100-02-28", "2262-04-11", "9999-12-31"];
            let edge = |d: &str| d.parse::<chrono::NaiveDate>().expect("a date").signed_duration_since(chrono::NaiveDate::default()).num_seconds();
            let mut counts: Vec<Option<i64>> = edges.iter().flat_map(|d| [0, 1, 86_399].map(|s| (edge(d) + s).checked_mul(second))).collect();
            counts.extend((0..5_000).map(|i| match i % 9 {
                0 => None,
                1 => Some((next() % 4_000_000_000) as i64 * second), // (no fraction)
                2 => Some(-((next() % 60_000_000_000) as i64).min(i64::MAX / second) * second.min(1_000)),
                _ => Some((next() % (4_000_000_000 * second.min(1_000_000_000) as u64)) as i64),
            }));
            counts.extend([253_402_300_800, -62_135_596_801, -62_167_219_200, -62_167_219_201, 316_516_377_723].map(|s: i64| s.checked_mul(second))); // (a second past each end, the year 0's first and the one before it)
            let counts: ArrayRef = std::sync::Arc::new(Int64Array::from(counts));
            for t in [DataType::Timestamp(unit, None), DataType::Timestamp(unit, Some("UTC".into())), DataType::Timestamp(unit, Some("+00:00".into()))] {
                let a = cast(&counts, &t).expect("a timestamp");
                let own = |i: usize| -> Result<String> { Ok(stamped(&a, i)) };
                let got = of(&a, own).expect("texts").expect("a timestamp's");
                let got = got.as_string::<i32>();
                for i in 0..a.len() {
                    let wanted = if a.is_null(i) { None } else { Some(own(i).expect("a text")) };
                    assert_eq!(got.is_valid(i).then(|| got.value(i)), wanted.as_deref(), "{t:?} {i}");
                }
            }
            let day: ArrayRef = std::sync::Arc::new(Int64Array::from((0..2_000).map(|i| if i % 7 == 0 { None } else { Some((next() % (86_400 * second as u64)) as i64 / if i % 3 == 0 { second } else { 1 }) }).collect::<Vec<_>>()));
            let t = if second > 1_000 { DataType::Time64(unit) } else { DataType::Time32(unit) };
            let a = if second > 1_000 { cast(&day, &t) } else { cast(&cast(&day, &DataType::Int32).expect("an int"), &t) }.expect("a time");
            let own = |i: usize| -> Result<String> { Ok(timed(&a, i)) };
            let got = of(&a, own).expect("texts").expect("a time's");
            for i in 0..a.len() {
                let wanted = if a.is_null(i) { None } else { Some(own(i).expect("a text")) };
                assert_eq!(got.as_string::<i32>().is_valid(i).then(|| got.as_string::<i32>().value(i)), wanted.as_deref(), "{t:?} {i}");
            }
        }
    }
}
