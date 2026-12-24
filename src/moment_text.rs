//! Dates, timestamps and times as Postgres and DuckDB write them, the one writer of every door: a cast to text (`casts::leaf_texts`), a
//! list's items, JSON (`pg_json_make`) and the Postgres door (`pg.rs`). A digit pair at a time into one buffer: Arrow's formatter goes
//! through chrono's for each value, and the casts' rules (`casts::leaf_text`) then made a second and a third string of it: 380 ns a
//! row, where DuckDB takes 80.
//!
//! A space stands between the date and the time, and a fraction has only the digits it needs. A year past 9999 is written whole
//! (`12000-01-02`; Arrow's `+12000-01-02` is no date to Postgres), and one before 1 by its number before Christ (`0044-03-15 BC`).
use crate::stamp_text::civil;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringArray};
use datafusion::arrow::buffer::{Buffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Int64Type, TimeUnit};
use datafusion::common::Result;

/// The seconds of a day.
const DAY: i64 = 86_400;

/// `a`'s values as text; `other` writes a time that is none of a day's. None where `a` is no date, no timestamp with no zone or in
/// UTC, and no time.
pub(crate) fn of(a: &ArrayRef, other: impl Fn(usize) -> Result<String>) -> Result<Option<ArrayRef>> {
    match a.data_type() {
        DataType::Date32 => texts(a, &other, &|out, seconds, _, _| {
            day(out, seconds.div_euclid(DAY), |_| ());
            true
        }),
        DataType::Timestamp(_, zone) => {
            let zone = if zone.is_some() { "+00" } else { "" };
            texts(a, &other, &|out, seconds, fraction, places| {
                stamp(out, seconds, (fraction, places), ' ', zone);
                true
            })
        }
        DataType::Time32(_) | DataType::Time64(_) => texts(a, &other, &|out, seconds, fraction, places| {
            let told = (0..DAY).contains(&seconds);
            if told {
                clock(out, seconds, (fraction, places));
            }
            told
        }),
        _ => Ok(None),
    }
}

/// What writes a moment: given its whole seconds (since 1970, or midnight for a time), and the units past them, which are so many
/// digits of a second. False, and nothing written, for one it leaves.
type Writes<'a> = &'a dyn Fn(&mut Vec<u8>, i64, i64, usize) -> bool;

/// `a`'s values as `write` writes them, and `other` the ones it leaves. None where `a` is no date, no timestamp with no zone or
/// in UTC, and no time.
pub(crate) fn texts(a: &ArrayRef, other: &dyn Fn(usize) -> Result<String>, write: Writes) -> Result<Option<ArrayRef>> {
    let unit = match a.data_type() {
        DataType::Date32 => &TimeUnit::Second,
        DataType::Timestamp(u, None) => u,
        DataType::Timestamp(u, Some(z)) if matches!(z.as_ref(), "UTC" | "+00:00") => u,
        DataType::Time32(u) | DataType::Time64(u) => u,
        _ => return Ok(None),
    };
    let (second, places) = match unit {
        TimeUnit::Second => (1, 0),
        TimeUnit::Millisecond => (1_000, 3),
        TimeUnit::Microsecond => (1_000_000, 6),
        TimeUnit::Nanosecond => (1_000_000_000, 9),
    };
    let (counts, seconds_each) = match a.data_type() {
        DataType::Date32 => (cast(&cast(a, &DataType::Int32)?, &DataType::Int64)?, 86_400),
        DataType::Time32(_) => (cast(&cast(a, &DataType::Int32)?, &DataType::Int64)?, 1),
        _ => (cast(a, &DataType::Int64)?, 1),
    };
    let counts = counts.as_primitive::<Int64Type>();
    let mut text = Vec::with_capacity(a.len() * 27);
    let mut ends = Vec::with_capacity(a.len() + 1);
    ends.push(0i32);
    for (i, &count) in counts.values().iter().enumerate() {
        if a.is_valid(i) && !write(&mut text, count.div_euclid(second) * seconds_each, count.rem_euclid(second), places) {
            text.extend_from_slice(other(i)?.as_bytes());
        }
        ends.push(i32::try_from(text.len()).map_err(|_| datafusion::common::exec_datafusion_err!("a batch's texts take more than 2 GB"))?);
    }
    let texts = StringArray::try_new(OffsetBuffer::new(ScalarBuffer::from(ends)), Buffer::from_vec(text), a.nulls().cloned())?;
    Ok(Some(std::sync::Arc::new(texts)))
}

/// The two digits of `n`, below 100.
pub(crate) fn pair(out: &mut Vec<u8>, n: i64) { out.extend_from_slice(&[b'0' + (n / 10) as u8, b'0' + (n % 10) as u8]); }

/// The day `days` after 1970-01-01 as a DATE is written, `rest` after it (a timestamp's clock and zone), and `BC` at the end of a year
/// before 1.
pub(crate) fn day(out: &mut Vec<u8>, days: i64, rest: impl FnOnce(&mut Vec<u8>)) {
    let (year, month, day) = civil(days);
    let counted = if year > 0 { year } else { 1 - year };
    if counted > 9999 {
        out.extend_from_slice((counted / 10_000).to_string().as_bytes());
    }
    pair(out, counted / 100 % 100);
    pair(out, counted % 100);
    out.push(b'-');
    pair(out, month);
    out.push(b'-');
    pair(out, day);
    rest(out);
    if year < 1 {
        out.extend_from_slice(b" BC");
    }
}

/// The moment `seconds` after 1970 and a `fraction` (so many units, of so many digits a second): `2024-01-02 03:04:05.5+00`, with
/// `between` before its clock and `zone` after it.
pub(crate) fn stamp(out: &mut Vec<u8>, seconds: i64, fraction: (i64, usize), between: char, zone: &str) {
    day(out, seconds.div_euclid(DAY), |out| {
        out.push(between as u8);
        clock(out, seconds.rem_euclid(DAY), fraction);
        out.extend_from_slice(zone.as_bytes());
    });
}

/// `03:04:05.5` for the time `second` seconds after midnight and a `fraction`.
fn clock(out: &mut Vec<u8>, second: i64, (fraction, places): (i64, usize)) {
    pair(out, second / 3600);
    out.push(b':');
    pair(out, second / 60 % 60);
    out.push(b':');
    pair(out, second % 60);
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
        let days: Vec<Option<i32>> = (-10_000..5_000).chain((0..20_000).map(|i| i * 9_377 - 90_000_000)).map(Some).chain([None]).collect();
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
