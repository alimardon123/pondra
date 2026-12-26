//! The parts from one moment to another, as DuckDB counts them: `pondra_date_diff(part, a, b)`, which `date_diff` is written
//! as (`friendly`), how many of the part's boundaries lie from `a` to `b` (a minute before midnight to a minute after is a
//! day), and `pondra_date_sub(part, a, b)`, `date_sub`'s, how many whole ones (none there). In whole microseconds, so exact
//! for every moment there is. The part may be a column. Two DATEs, two TIMEs, or two moments; those with a zone other than
//! UTC by its local time.

use crate::codes::refused;
use crate::columnar;
use crate::date_trunc::{cut_in_zone, first_of, is_utc, year_and_month, Part as Cut};
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::{new_null_array, Array, ArrayRef, AsArray, Int64Array, StructArray};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::{binary, try_binary};
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Field, Int64Type, Time64MicrosecondType, TimeUnit, TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
};
use datafusion::arrow::error::ArrowError;
use datafusion::common::{plan_err, Result};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use std::sync::Arc;

const SECOND: i64 = 1_000_000;
const HOUR: i64 = 3_600 * SECOND;
const DAY: i64 = 24 * HOUR;

/// The two, under their names.
pub fn functions() -> [ScalarUDF; 2] {
    [("pondra_date_diff", false), ("pondra_date_sub", true)].map(|(name, whole)| ScalarUDF::new_from_impl(Between { name, whole, signature: Signature::user_defined(Volatility::Immutable) }))
}

/// A part's name, by any of the words DuckDB, Snowflake and SQL Server have for it. The letters they read apart are refused by
/// name (22023): `m` (DuckDB's minute, SQL Server's month), `y` (DuckDB's year, SQL Server's day of the year) and `w` (DuckDB's
/// week, SQL Server's weekday). None: no part's name.
pub fn part_named(word: &str, call: &str) -> Result<Option<&'static str>> {
    let apart = |means: &str| refused("22023", format!("{call}: '{word}' is {means} in other databases: write the part's name (year, month, week, day, minute, …)"));
    Ok(Some(match word {
        "m" => return Err(apart("DuckDB's minute and SQL Server's month")),
        "y" => return Err(apart("DuckDB's year and SQL Server's day of the year")),
        "w" => return Err(apart("DuckDB's week and SQL Server's weekday")),
        "millennium" | "millenniums" | "millennia" | "mil" | "mils" => "millennium",
        "century" | "centuries" | "cent" => "century",
        "decade" | "decades" | "dec" | "decs" => "decade",
        "year" | "years" | "yr" | "yrs" | "yy" | "yyyy" => "year",
        "quarter" | "quarters" | "q" | "qq" | "qtr" => "quarter",
        "month" | "months" | "mon" | "mons" | "mm" => "month",
        "week" | "weeks" | "wk" | "wks" | "ww" => "week",
        "day" | "days" | "d" | "dd" | "dayofmonth" => "day",
        "hour" | "hours" | "h" | "hh" | "hr" | "hrs" => "hour",
        "minute" | "minutes" | "mi" | "min" | "mins" | "n" => "minute",
        "second" | "seconds" | "s" | "ss" | "sec" | "secs" => "second",
        "millisecond" | "milliseconds" | "ms" | "msec" | "msecs" => "millisecond",
        "microsecond" | "microseconds" | "us" | "usec" | "usecs" | "mcs" => "microsecond",
        _ => return Ok(None),
    }))
}

/// The refusal of a word that names no part.
pub fn no_part(word: &str, call: &str) -> datafusion::error::DataFusionError {
    refused("22023", format!("{call}: '{word}' isn't a date part here: millennium, century, decade, year, quarter, month, week, day, hour, minute, second, millisecond or microsecond"))
}

#[derive(Clone, Copy, PartialEq)]
enum Part {
    /// So many microseconds: up to a day.
    Even(i64),
    Week,
    Months(i64),
    Years(i64),
}

impl Part {
    fn of(word: &str, call: &str) -> Result<Part> {
        let word = word.trim().to_lowercase();
        Ok(match part_named(&word, call)?.ok_or_else(|| no_part(&word, call))? {
            "microsecond" => Part::Even(1),
            "millisecond" => Part::Even(1_000),
            "second" => Part::Even(SECOND),
            "minute" => Part::Even(60 * SECOND),
            "hour" => Part::Even(HOUR),
            "day" => Part::Even(DAY),
            "week" => Part::Week,
            "month" => Part::Months(1),
            "quarter" => Part::Months(3),
            "year" => Part::Years(1),
            "decade" => Part::Years(10),
            "century" => Part::Years(100),
            _ => Part::Years(1_000),
        })
    }

    /// The boundaries crossed from the day `a` to the day `b`, for a part no shorter than a day (whole weeks of the days between,
    /// as DuckDB counts them; a century from its year 00).
    #[inline]
    fn days_apart(self, a: i64, b: i64) -> i64 {
        let month = |day: i64| { let (year, month) = year_and_month(day); year * 12 + month - 1 };
        match self {
            Part::Even(_) => b - a,
            Part::Week => (b - a) / 7,
            Part::Months(1) => month(b) - month(a),
            Part::Months(n) => month(b).div_euclid(n) - month(a).div_euclid(n),
            Part::Years(n) => year_and_month(b).0 / n - year_and_month(a).0 / n,
        }
    }

    /// The whole ones from `a` to `b`, counted in what a day has `each` of, fewer than none where `b` is before `a`: months are
    /// then counted from `b`, and those of moments `with_zone` back from `a`, as DuckDB counts each.
    #[inline]
    fn whole(self, a: i64, b: i64, each: i64, with_zone: bool) -> i64 {
        let months = || if b >= a || with_zone { whole_months(a, b, each) } else { -whole_months(b, a, each) };
        match self {
            Part::Even(n) => b.wrapping_sub(a) / (n / (DAY / each)),
            Part::Week => b.wrapping_sub(a) / (7 * each),
            Part::Months(n) => months() / n,
            Part::Years(n) => months() / (12 * n),
        }
    }
}

/// The whole months from `a` to `b`, not past it: the month boundaries crossed, less one where `b`'s day and time fall short of
/// `a`'s, `a`'s day held to the last of `b`'s month (31 January to 30 April is 3).
fn whole_months(a: i64, b: i64, each: i64) -> i64 {
    let at = |x: i64| {
        let day = x.div_euclid(each);
        let (year, month) = year_and_month(day);
        (year * 12 + month - 1, day - first_of(year, month), x.rem_euclid(each))
    };
    let ((from, day, time), (to, last_day, last_time)) = (at(a), at(b));
    let next = to + 1;
    let days = first_of(next.div_euclid(12), next.rem_euclid(12) + 1) - first_of(to.div_euclid(12), to.rem_euclid(12) + 1);
    let (there, held) = ((last_day, last_time), (day.min(days - 1), time));
    to - from - i64::from(b >= a && there < held) + i64::from(b < a && there > held)
}

/// A moment's column in whole microseconds, a smaller part of one cut toward the past.
fn micros(x: &ArrayRef) -> Result<Int64Array> {
    let out_of_range = || refused("22008", "timestamp out of range");
    Ok(match x.data_type() {
        DataType::Timestamp(TimeUnit::Second, _) => x.as_primitive::<TimestampSecondType>().try_unary(|v| v.checked_mul(SECOND).ok_or_else(out_of_range))?,
        DataType::Timestamp(TimeUnit::Millisecond, _) => x.as_primitive::<TimestampMillisecondType>().try_unary(|v| v.checked_mul(1_000).ok_or_else(out_of_range))?,
        DataType::Timestamp(TimeUnit::Nanosecond, _) => x.as_primitive::<TimestampNanosecondType>().unary(|v| v.div_euclid(1_000)),
        DataType::Time64(_) => x.as_primitive::<Time64MicrosecondType>().unary(|v| v),
        _ => x.as_primitive::<TimestampMicrosecondType>().unary(|v| v),
    })
}

/// The refusal of a count no BIGINT holds.
fn past() -> ArrowError { ArrowError::ExternalError(Box::new(refused("22003", "bigint out of range"))) }

/// The answer over two columns of one type (`coerce_types`).
fn between(part: Part, whole: bool, a: &ArrayRef, b: &ArrayRef) -> Result<ArrayRef> {
    if a.data_type() == &DataType::Null {
        return Ok(new_null_array(&DataType::Int64, a.len()));
    }
    if a.data_type() == &DataType::Date32 {
        let (a, b) = (a.as_primitive::<Date32Type>(), b.as_primitive::<Date32Type>());
        return Ok(Arc::new(match part {
            Part::Even(n) if n < DAY => try_binary::<_, _, _, Int64Type>(a, b, |a, b| (i64::from(b) - i64::from(a)).checked_mul(DAY / n).ok_or_else(past))?,
            _ if whole => binary::<_, _, _, Int64Type>(a, b, |a, b| part.whole(a.into(), b.into(), 1, false))?,
            _ => binary::<_, _, _, Int64Type>(a, b, |a, b| part.days_apart(a.into(), b.into()))?,
        }));
    }
    let (with_zone, zone) = match a.data_type() {
        DataType::Timestamp(_, Some(zone)) => (true, if is_utc(zone) { None } else { Some(zone.parse::<Tz>()?) }),
        _ => (false, None),
    };
    let (mut a, mut b) = (micros(a)?, micros(b)?);
    match (zone, part) {
        // (what a day has many of is as long in every zone, but an hour begins where the zone's does: at half past in Kolkata)
        (Some(zone), Part::Even(HOUR)) if !whole => {
            let begun = |x: Int64Array| x.try_unary::<_, Int64Type, _>(|at| cut_in_zone(Cut::Even(1_000 * HOUR), at, SECOND, zone).ok_or_else(|| refused("22008", "timestamp out of range")));
            return Ok(Arc::new(binary::<_, _, _, Int64Type>(&begun(a)?, &begun(b)?, |a, b| (b - a) / HOUR)?));
        }
        (Some(zone), part) if !matches!(part, Part::Even(n) if n < DAY) => [a, b] = [local(a, zone)?, local(b, zone)?],
        _ => {}
    }
    let of = |f: &dyn Fn(i64, i64) -> i64| binary::<_, _, _, Int64Type>(&a, &b, f);
    let cut = |x: i64, n: i64| x.div_euclid(n);
    Ok(Arc::new(match part {
        // (each by a number the compiler knows, which it divides by without dividing)
        Part::Even(1) => try_binary::<_, _, _, Int64Type>(&a, &b, |a, b| b.checked_sub(a).ok_or_else(past))?,
        _ if whole => binary::<_, _, _, Int64Type>(&a, &b, |a, b| part.whole(a, b, DAY, with_zone))?,
        Part::Even(DAY) => binary(&a, &b, |a, b| cut(b, DAY) - cut(a, DAY))?,
        Part::Even(HOUR) => binary(&a, &b, |a, b| cut(b, HOUR) - cut(a, HOUR))?,
        Part::Even(SECOND) => binary(&a, &b, |a, b| cut(b, SECOND) - cut(a, SECOND))?,
        Part::Even(n) => of(&|a, b| cut(b, n) - cut(a, n))?,
        _ => binary(&a, &b, |a, b| part.days_apart(cut(a, DAY), cut(b, DAY)))?,
    }))
}

/// Moments as `zone`'s clocks show them.
fn local(x: Int64Array, zone: Tz) -> Result<Int64Array> {
    use chrono::{DateTime, Offset, TimeZone};
    x.try_unary(|at| {
        let utc = DateTime::from_timestamp(at.div_euclid(SECOND), 0).ok_or_else(|| refused("22008", "timestamp out of range"))?;
        Ok(at + i64::from(zone.offset_from_utc_datetime(&utc.naive_utc()).fix().local_minus_utc()) * SECOND)
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Between {
    name: &'static str,
    /// The whole parts between, not their boundaries.
    whole: bool,
    signature: Signature,
}

impl Between {
    /// What the call was written as.
    fn said(&self) -> &'static str { self.name.trim_start_matches("pondra_") }
}

impl ScalarUDFImpl for Between {
    fn name(&self) -> &str { self.name }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::Int64) }

    /// The part, and the two as one type: DATEs, TIMEs or moments, a text being what the other is.
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        use DataType::{Date32, Date64, LargeUtf8, Null, Time32, Time64, Timestamp, Utf8, Utf8View};
        let [_, a, b] = types else { return plan_err!("{} takes a part and two dates, times or timestamps", self.said()) };
        let to = match (a, b) {
            (Null, Null) => Null,
            (Time32(_) | Time64(_), Time32(_) | Time64(_) | Null | Utf8 | LargeUtf8 | Utf8View) | (Null | Utf8 | LargeUtf8 | Utf8View, Time32(_) | Time64(_)) => Time64(TimeUnit::Microsecond),
            (Date32 | Date64, Date32 | Date64 | Null) | (Null, Date32 | Date64) => Date32,
            (Timestamp(x, zone), Timestamp(y, other)) => Timestamp(*x.max(y), zone.clone().or(other.clone())),
            (Timestamp(x, zone), Date32 | Date64 | Null | Utf8 | LargeUtf8 | Utf8View) | (Date32 | Date64 | Null | Utf8 | LargeUtf8 | Utf8View, Timestamp(x, zone)) => Timestamp(*x.max(&TimeUnit::Microsecond), zone.clone()),
            (Date32 | Date64 | Null | Utf8 | LargeUtf8 | Utf8View, Date32 | Date64 | Null | Utf8 | LargeUtf8 | Utf8View) => Timestamp(TimeUnit::Microsecond, None),
            _ => return plan_err!("{} takes two dates, times or timestamps, not {a} and {b}", self.said()),
        };
        Ok(vec![Utf8, to.clone(), to])
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let part = match &args.args[0] {
            ColumnarValue::Scalar(word) => match word.try_as_str().flatten() {
                Some(word) => Part::of(word, self.said())?,
                None => return columnar::answered(args, |a| Ok(new_null_array(&DataType::Int64, a.number_rows))),
            },
            // (a column of parts: the rows of each by it)
            ColumnarValue::Array(words) => {
                let [a, b] = [1, 2].map(|i| args.args[i].to_array(args.number_rows));
                let (a, b) = (a?, b?);
                let nulls = NullBuffer::union(a.logical_nulls().as_ref(), b.logical_nulls().as_ref());
                let fields = ["a", "b"].map(|n| Arc::new(Field::new(n, a.data_type().clone(), true)));
                let both: ArrayRef = Arc::new(StructArray::try_new(fields.to_vec().into(), vec![a, b], nulls)?);
                return columnar::by_text(words, &both, &DataType::Int64, &mut |word, both| {
                    let both = both.as_struct();
                    between(Part::of(word, self.said())?, self.whole, both.column(0), both.column(1))
                })
                .map(ColumnarValue::Array);
            }
        };
        columnar::answered(args, |args| {
            let both = columnar::arrays(&args)?;
            between(part, self.whole, &both[1], &both[2])
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{Months, NaiveDate, NaiveDateTime};
    use datafusion::arrow::array::{Date32Array, TimestampMicrosecondArray, TimestampNanosecondArray};

    fn at(text: &str) -> i64 { text.parse::<NaiveDateTime>().unwrap().and_utc().timestamp_micros() }

    fn said(part: &str, whole: bool, a: ArrayRef, b: ArrayRef) -> i64 { between(Part::of(part, "date_diff").unwrap(), whole, &a, &b).unwrap().as_primitive::<Int64Type>().value(0) }

    /// Both answers over two moments, in `zone`.
    fn both(part: &str, a: &str, b: &str, zone: Option<&str>) -> [i64; 2] {
        let moment = |x: &str| Arc::new(TimestampMicrosecondArray::from(vec![at(x)]).with_timezone_opt(zone)) as ArrayRef;
        [false, true].map(|whole| said(part, whole, moment(a), moment(b)))
    }

    /// DuckDB 2.0's answers: the boundaries crossed, and the whole parts.
    #[test]
    fn boundaries_and_whole_parts_are_duckdbs() {
        for (part, a, b, crossed, whole) in [
            ("day", "2024-01-01T23:59:59", "2024-01-02T00:00:01", 1, 0),
            ("day", "1969-12-31T23:59:59", "1970-01-01T00:00:00", 1, 0),
            ("hour", "2024-01-02T01:30:00", "2024-01-01T23:45:00", -2, -1),
            ("month", "2024-01-31T00:00:00", "2024-02-29T00:00:00", 1, 1),
            ("month", "2024-01-31T10:00:00", "2024-02-29T09:00:00", 1, 0),
            ("month", "2020-03-31T00:00:00", "2020-01-31T00:00:00", -2, -2),
            ("quarter", "2023-12-31T00:00:00", "2024-01-01T00:00:00", 1, 0),
            ("week", "2024-01-01T00:00:00", "2024-01-14T00:00:00", 1, 1),
            ("year", "2023-12-31T00:00:00", "2024-12-30T00:00:00", 1, 0),
            ("decade", "2019-12-31T00:00:00", "2020-01-01T00:00:00", 1, 0),
            ("century", "1999-12-31T00:00:00", "2000-01-01T00:00:00", 1, 0),
            ("millennium", "1000-06-01T00:00:00", "2024-01-01T00:00:00", 1, 1),
            ("microsecond", "1500-01-01T00:00:00.123457", "1500-01-01T00:00:00.123459", 2, 2),
            ("millisecond", "1500-01-01T00:00:00.123999", "1500-01-01T00:00:00.124000", 1, 0),
        ] {
            assert_eq!(both(part, a, b, None), [crossed, whole], "{part} from {a} to {b}");
        }
    }

    /// The day New York's clocks went ahead has 23 hours and is one day.
    #[test]
    fn a_zones_days_are_its_own() {
        let zone = Some("America/New_York");
        assert_eq!(both("hour", "2024-03-10T05:00:00", "2024-03-11T04:00:00", zone), [23, 23]);
        assert_eq!(both("day", "2024-03-10T05:00:00", "2024-03-11T04:00:00", zone), [1, 1]);
        assert_eq!(both("day", "2024-03-10T05:00:00", "2024-03-11T04:00:00", None), [1, 0]);
        assert_eq!(both("month", "2024-03-01T04:59:00", "2024-03-01T05:00:00", zone), [1, 0]);
        assert_eq!(both("hour", "2024-01-01T10:29:00", "2024-01-01T10:31:00", Some("Asia/Kolkata")), [1, 0]);
        // (months back from a moment with a zone are counted from it: a month before 30 June is 30 May)
        assert_eq!(both("month", "2024-06-30T13:00:00", "2024-05-31T03:00:00", Some("UTC")), [-1, 0]);
        assert_eq!(both("month", "2024-06-30T13:00:00", "2024-05-31T03:00:00", None), [-1, -1]);
    }

    /// Whole months are the most that can be added to a moment without passing the later one, or taken without passing the earlier.
    #[test]
    fn whole_months_are_the_most_that_fit() {
        let moment = |n: u64| {
            let day = NaiveDate::from_ymd_opt(1890, 1, 1).unwrap() + chrono::Days::new(n % 90_000);
            day.and_hms_opt((n / 90_000 % 3) as u32 * 11, 0, 0).unwrap()
        };
        let mut n = 7u64;
        let mut next = || {
            n = n.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            moment(n >> 24)
        };
        for _ in 0..20_000 {
            let (x, y) = (next(), next());
            let (lo, hi) = (x.min(y), x.max(y));
            let [from, to] = [lo, hi].map(|x| x.and_utc().timestamp_micros());
            let (months, back) = (whole_months(from, to, DAY), -whole_months(to, from, DAY));
            let after = |n: i64| lo.checked_add_months(Months::new(n as u32)).unwrap();
            let before = |n: i64| hi.checked_sub_months(Months::new(n as u32)).unwrap();
            assert!(after(months) <= hi && after(months + 1) > hi, "{months} months from {lo} to {hi}");
            assert!(before(back) >= lo && before(back + 1) < lo, "{back} months back from {hi} to {lo}");
        }
    }

    /// Dates by their days, nanoseconds cut toward the past, and a count past a BIGINT refused.
    #[test]
    fn dates_and_nanoseconds() {
        let date = |n: i32| Arc::new(Date32Array::from(vec![n])) as ArrayRef;
        assert_eq!([("day", false), ("week", true), ("hour", false), ("month", false), ("month", true)].map(|(part, whole)| said(part, whole, date(0), date(31))), [31, 4, 744, 1, 1]);
        let nanos = |n: i64| Arc::new(TimestampNanosecondArray::from(vec![n])) as ArrayRef;
        assert_eq!(said("microsecond", false, nanos(-1), nanos(1_999)), 2);
        let past = between(Part::Even(1), false, &date(i32::MIN), &date(i32::MAX)).unwrap_err();
        assert!(past.to_string().contains("bigint out of range"), "{past}");
    }
}
