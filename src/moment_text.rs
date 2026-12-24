//! A column of timestamps or times as text, written a digit pair at a time into one buffer (`casts::leaf_texts`). Arrow's
//! formatter goes through chrono's for each value, and the casts' rules (`casts::leaf_text`) then made a second and a third
//! string of it: 380 ns a row, where DuckDB takes 80.
//!
//! The text is the one `leaf_text` makes: a space between the date and the time, and only the digits a fraction has. A column
//! this writes none of (`of` is None) and a value it leaves (a year past 9999 or before 1) are the caller's.
use crate::stamp_text::civil;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringArray};
use datafusion::arrow::buffer::{Buffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Int64Type, TimeUnit};
use datafusion::common::Result;

/// `a`'s values as text; `other` writes the ones left to the caller. None where `a` is no timestamp with no zone or in UTC, and
/// no time.
pub(crate) fn of(a: &ArrayRef, other: impl Fn(usize) -> Result<String>) -> Result<Option<ArrayRef>> {
    let (date, zone) = match a.data_type() {
        DataType::Timestamp(_, zone) => (true, if zone.is_some() { "+00" } else { "" }),
        DataType::Time32(_) | DataType::Time64(_) => (false, ""),
        _ => return Ok(None),
    };
    texts(a, &other, &|out, seconds, fraction, places| {
        let told = written(out, seconds, date);
        if told {
            fractional(out, fraction, places);
            out.extend_from_slice(zone.as_bytes());
        }
        told
    })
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

/// `2024-01-02 03:04:05` for a moment `seconds` after 1970 (`date`), or the time alone of `seconds` after midnight. False, and
/// nothing written, for a year of other than four digits, and for a time that is none.
fn written(out: &mut Vec<u8>, seconds: i64, date: bool) -> bool {
    let (days, second) = (seconds.div_euclid(86_400), seconds.rem_euclid(86_400));
    if date {
        if !(-719_162..=2_932_896).contains(&days) {
            return false; // (0001-01-01 to 9999-12-31)
        }
        let (year, month, day) = civil(days);
        pair(out, year / 100);
        pair(out, year % 100);
        out.push(b'-');
        pair(out, month);
        out.push(b'-');
        pair(out, day);
        out.push(b' ');
    } else if days != 0 {
        return false;
    }
    pair(out, second / 3600);
    out.push(b':');
    pair(out, second / 60 % 60);
    out.push(b':');
    pair(out, second % 60);
    true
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
    use datafusion::arrow::array::Int64Array;

    /// Each value's text is the one the caller's own way gives, at every unit: 20,000 values from a seeded generator, the first
    /// and last days of months and years, and those left to the caller.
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
            counts.extend([253_402_300_800, -62_135_596_801].map(|s: i64| s.checked_mul(second))); // (a second past each end)
            let counts: ArrayRef = std::sync::Arc::new(Int64Array::from(counts));
            for t in [DataType::Timestamp(unit, None), DataType::Timestamp(unit, Some("UTC".into())), DataType::Timestamp(unit, Some("+00:00".into()))] {
                let a = cast(&counts, &t).expect("a timestamp");
                let own = |i: usize| crate::casts::leaf_at(&a, i);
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
            let own = |i: usize| crate::casts::leaf_at(&a, i);
            let got = of(&a, own).expect("texts").expect("a time's");
            for i in 0..a.len() {
                let wanted = if a.is_null(i) { None } else { Some(own(i).expect("a text")) };
                assert_eq!(got.as_string::<i32>().is_valid(i).then(|| got.as_string::<i32>().value(i)), wanted.as_deref(), "{t:?} {i}");
            }
        }
    }
}
