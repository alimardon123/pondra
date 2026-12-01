//! Spark's `months_between` and its `make_timestamp` family, as `spark_months_between`, `spark_make_timestamp`, … (Pondra's
//! own SQL keeps the names free; Spark SQL's and `F`'s are these, through `Spark::names`), so both doors answer by one rule
//! (12-01 audit M2).
use chrono::{Datelike, NaiveDate, NaiveDateTime, NaiveTime, Offset, TimeZone};
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Float64Array, TimestampMicrosecondArray};
use datafusion::arrow::datatypes::{DataType, Decimal128Type, Int32Type, TimeUnit, TimestampMicrosecondType};
use datafusion::common::{exec_err, plan_err, Result};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};
use std::sync::Arc;

/// `months_between(t1, t2[, roundOff])`: the months from `t2` to `t1` (Spark's `DateTimeUtils.monthsBetween`, in UTC,
/// Pondra's session zone). Whole months where both fall on the same day of their months, or both on the last day of
/// them; else the whole months plus the days and whole seconds between, over a 31-day month, rounded to 8 digits (half
/// up, as Java's `Math.round`) unless `roundOff` is false. A date is read at midnight, text as a timestamp. NULL where
/// any argument is NULL.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkMonthsBetween {
    signature: Signature,
}

impl SparkMonthsBetween {
    pub(super) fn new() -> Self {
        SparkMonthsBetween { signature: Signature::user_defined(Volatility::Immutable) }
    }
}

const DAY: i64 = 86_400_000_000; // (microseconds)

/// A moment's month count (`year * 12 + month`), its day of the month, whether that is the month's last, and the whole
/// seconds past its midnight.
fn split(micros: i64) -> Option<(i64, u32, bool, i64)> {
    let date = NaiveDate::from_num_days_from_ce_opt(i32::try_from(micros.div_euclid(DAY) + 719_163).ok()?)?;
    let last = date.succ_opt().is_none_or(|next| next.month() != date.month());
    Some((i64::from(date.year()) * 12 + i64::from(date.month()), date.day(), last, micros.rem_euclid(DAY) / 1_000_000))
}

fn months_between(t1: i64, t2: i64, round: bool) -> Option<f64> {
    let ((m1, d1, last1, s1), (m2, d2, last2, s2)) = (split(t1)?, split(t2)?);
    let whole = (m1 - m2) as f64;
    if d1 == d2 || (last1 && last2) {
        return Some(whole);
    }
    let diff = whole + ((i64::from(d1) - i64::from(d2)) * 86_400 + s1 - s2) as f64 / 2_678_400.0;
    if !round {
        return Some(diff);
    }
    let (x, floor) = (diff * 1e8, (diff * 1e8).floor()); // (Java's Math.round: the nearer whole number, a half going up)
    Some((if x - floor >= 0.5 { floor + 1.0 } else { floor }) / 1e8)
}

impl ScalarUDFImpl for SparkMonthsBetween {
    fn name(&self) -> &str {
        "spark_months_between"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        if !matches!(types.len(), 2 | 3) {
            return plan_err!("months_between takes two timestamps, and whether to round: months_between(t1, t2[, roundOff])");
        }
        for t in &types[..2] {
            if !matches!(t, DataType::Timestamp(..) | DataType::Date32 | DataType::Date64 | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null) {
                return plan_err!("months_between takes a timestamp, a date or text of one, not {t}");
            }
        }
        if types.len() == 3 && !matches!(types[2], DataType::Boolean | DataType::Null) {
            return plan_err!("months_between's roundOff is true or false, not {}", types[2]);
        }
        let stamp = DataType::Timestamp(TimeUnit::Microsecond, None);
        Ok([stamp.clone(), stamp, DataType::Boolean][..types.len()].to_vec())
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Float64)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let arrays = args.args.iter().map(|a| a.to_array(n)).collect::<Result<Vec<ArrayRef>>>()?;
        let (t1, t2) = (arrays[0].as_primitive::<TimestampMicrosecondType>(), arrays[1].as_primitive::<TimestampMicrosecondType>());
        let round = arrays.get(2).map(|r| r.as_boolean());
        let mut out = Vec::with_capacity(n);
        for r in 0..n {
            if t1.is_null(r) || t2.is_null(r) || round.is_some_and(|b| b.is_null(r)) {
                out.push(None);
                continue;
            }
            match months_between(t1.value(r), t2.value(r), round.is_none_or(|b| b.value(r))) {
                Some(v) => out.push(Some(v)),
                None => return exec_err!("months_between: a timestamp past the years dates are kept for here"),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(Float64Array::from(out))))
    }
}

/// The `make_timestamp` family: `make_timestamp(years, months, days, hours, mins, secs[, timezone])` and its `_ltz` (the
/// same, as Pondra keeps its timestamps in UTC), and `make_timestamp_ntz` (no time zone): the timestamp of the parts,
/// seconds to the microsecond (Spark's DECIMAL(16, 6)), 60 being the next minute when it has no fraction. A time zone
/// (a region's name or an offset, `+01:00`) reads the parts as its local time: in a gap, as the time before it, and in
/// an overlap, the earlier. Parts that make no timestamp raise, as Spark's do (DATETIME_FIELD_OUT_OF_BOUNDS); the `try_`
/// forms give NULL for those, and for a zone that isn't one. NULL where any part is NULL.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkMakeTimestamp {
    name: String,         // (`spark_` and Spark's)
    spark: &'static str,  // (Spark's)
    strict: bool, // (not a `try_` form: what makes no timestamp raises)
    zoned: bool,  // (takes a time zone: not `_ntz`)
    signature: Signature,
}

/// Each form's name, whether it raises, and whether it takes a zone.
pub(super) const MAKE_TIMESTAMPS: [(&str, bool, bool); 6] = [
    ("make_timestamp", true, true), ("try_make_timestamp", false, true), ("make_timestamp_ltz", true, true),
    ("try_make_timestamp_ltz", false, true), ("make_timestamp_ntz", true, false), ("try_make_timestamp_ntz", false, false),
];

impl SparkMakeTimestamp {
    pub(super) fn new(name: &'static str, strict: bool, zoned: bool) -> Self {
        SparkMakeTimestamp { name: format!("spark_{name}"), spark: name, strict, zoned, signature: Signature::user_defined(Volatility::Immutable) }
    }
}

/// The microseconds since 1970 (UTC) of the parts, read in `zone` (UTC without one), or why they make none.
fn made(parts: [i32; 5], micros: i128, zone: Option<&str>) -> std::result::Result<i64, String> {
    let [y, mo, d, h, mi] = parts;
    let wrong = || format!("{y}-{mo}-{d} {h}:{mi}:{}.{:06} isn't a date and time (Spark's DATETIME_FIELD_OUT_OF_BOUNDS)", micros / 1_000_000, micros % 1_000_000);
    let date = u32::try_from(mo).ok().zip(u32::try_from(d).ok()).and_then(|(mo, d)| NaiveDate::from_ymd_opt(y, mo, d)).ok_or_else(wrong)?;
    let (h, mi) = (u32::try_from(h).ok().filter(|&h| h < 24).ok_or_else(wrong)?, u32::try_from(mi).ok().filter(|&m| m < 60).ok_or_else(wrong)?);
    let local: NaiveDateTime = match micros {
        60_000_000 => date.and_time(NaiveTime::from_hms_opt(h, mi, 0).ok_or_else(wrong)?) + chrono::Duration::minutes(1), // (PostgreSQL's 60)
        0..60_000_000 => date.and_time(NaiveTime::from_hms_micro_opt(h, mi, (micros / 1_000_000) as u32, (micros % 1_000_000) as u32).ok_or_else(wrong)?),
        _ => return Err(wrong()),
    };
    let at = match zone {
        None => local.and_utc(),
        Some(zone) => {
            let tz = zone.parse::<Tz>().map_err(|_| format!("{zone} isn't a time zone (a region's name, Europe/Berlin, or an offset, +01:00)"))?;
            match tz.from_local_datetime(&local).earliest() {
                Some(at) => at.to_utc(),
                // (in a gap: as the time before it, which Java's ZonedDateTime moves past the gap)
                None => (local - tz.from_utc_datetime(&(local - chrono::Duration::days(1))).offset().fix()).and_utc(),
            }
        }
    };
    Ok(at.timestamp_micros())
}

impl ScalarUDFImpl for SparkMakeTimestamp {
    fn name(&self) -> &str {
        &self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let most = if self.zoned { 7 } else { 6 };
        if !(6..=most).contains(&types.len()) {
            return plan_err!("{} takes years, months, days, hours, mins and secs{}", self.spark, if self.zoned { ", and a time zone" } else { "" });
        }
        if let Some(t) = types[..6].iter().find(|t| !t.is_numeric() && !t.is_null()) {
            return plan_err!("{}'s parts are numbers, not {t}", self.spark);
        }
        let mut to = vec![DataType::Int32; 5];
        to.push(DataType::Decimal128(16, 6));
        to.extend((types.len() == 7).then_some(DataType::Utf8));
        Ok(to)
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Timestamp(TimeUnit::Microsecond, None))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let arrays = args.args.iter().map(|a| a.to_array(n)).collect::<Result<Vec<ArrayRef>>>()?;
        let ints = arrays[..5].iter().map(|a| a.as_primitive::<Int32Type>()).collect::<Vec<_>>();
        let (secs, zone) = (arrays[5].as_primitive::<Decimal128Type>(), arrays.get(6).map(|z| z.as_string::<i32>()));
        let mut out = Vec::with_capacity(n);
        for r in 0..n {
            if ints.iter().any(|a| a.is_null(r)) || secs.is_null(r) || zone.is_some_and(|z| z.is_null(r)) {
                out.push(None);
                continue;
            }
            let parts = [0, 1, 2, 3, 4].map(|i| ints[i].value(r));
            match made(parts, secs.value(r), zone.map(|z| z.value(r))) {
                Ok(at) => out.push(Some(at)),
                Err(why) if self.strict => return exec_err!("{}: {why}", self.spark),
                Err(_) => out.push(None),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(TimestampMicrosecondArray::from(out))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(text: &str) -> i64 {
        chrono::NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f").unwrap().and_utc().timestamp_micros()
    }

    #[test]
    fn months_between_is_spark_s() {
        let m = |a: &str, b: &str, round| months_between(at(a), at(b), round).unwrap();
        assert_eq!(m("1997-02-28 10:30:00", "1996-10-30 00:00:00", true), 3.94959677); // (PySpark's docstring)
        assert!((m("1997-02-28 10:30:00", "1996-10-30 00:00:00", false) - 3.9495967741935485).abs() < 1e-15);
        assert_eq!(m("2020-03-15 23:00:00", "2020-01-15 01:00:00", true), 2.0); // (the same day: whole, whatever the hours)
        assert_eq!(m("2020-02-29 00:00:00", "2019-01-31 00:00:00", true), 13.0); // (both on their months' last day)
        assert_eq!(m("2019-01-31 00:00:00", "2020-02-29 00:00:00", true), -13.0);
        assert_eq!(m("2020-01-02 00:00:00.999", "2020-01-01 00:00:00", false), 86_400.0 / 2_678_400.0); // (whole seconds only)
        assert_eq!(m("1969-12-31 12:00:00", "1970-01-01 00:00:00", false), -1.0 + 2_635_200.0 / 2_678_400.0); // (before 1970)
    }

    #[test]
    fn make_timestamp_is_spark_s() {
        let micros = |text: &str| at(text);
        let parts = [2014, 12, 28, 6, 30];
        assert_eq!(made(parts, 45_887_000, None), Ok(micros("2014-12-28 06:30:45.887"))); // (PySpark's docstrings, in UTC)
        assert_eq!(made(parts, 45_887_000, Some("CET")), Ok(micros("2014-12-28 05:30:45.887"))); // (CET's 06:30 is UTC's 05:30)
        assert_eq!(made(parts, 45_887_000, Some("+01:00")), Ok(micros("2014-12-28 05:30:45.887")));
        assert_eq!(made([2019, 6, 30, 23, 59], 60_000_000, None), Ok(micros("2019-07-01 00:00:00"))); // (60 seconds: the next minute)
        assert_eq!(made([2021, 3, 28, 2, 30], 0, Some("Europe/Berlin")), Ok(micros("2021-03-28 01:30:00"))); // (in the gap: as the time before it)
        assert_eq!(made([2021, 10, 31, 2, 30], 0, Some("Europe/Berlin")), Ok(micros("2021-10-31 00:30:00"))); // (in the overlap: the earlier)
        for (p, s) in [([2014, 13, 28, 6, 30], 0), ([2014, 2, 30, 6, 30], 0), ([2014, 12, 28, 24, 0], 0), ([2014, 12, 28, 6, 60], 0), ([2014, 12, 28, 6, 30], 60_000_001), ([2014, 12, 28, 6, 30], -1)] {
            assert!(made(p, s, None).is_err(), "{p:?} {s}");
        }
        assert!(made(parts, 0, Some("Mars/Olympus")).is_err());
    }
}
