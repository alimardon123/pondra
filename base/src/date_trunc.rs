//! `date_trunc(part, x)` over every moment and interval Postgres has. DataFusion's counts in nanoseconds, so it refused what
//! they don't reach (`date_trunc('month', DATE '9999-12-31')`, the usual open end, and every date before 1677), and it knows
//! no decade, century or millennium, and no interval. Here a moment is cut by its civil day in its own unit, a DATE read as
//! a TIMESTAMP(6); one with a time zone other than UTC by the zone's local time, as DataFusion cuts it. An interval's fields
//! smaller than the part go, each field for itself (a week is 7 of its days, as DuckDB has it: Postgres refuses it). A time
//! of day, and a part that isn't one of these, stay DataFusion's.

use crate::codes::{coded, for_datafusion};
use crate::columnar;
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::{Array, ArrayRef, ArrowPrimitiveType, AsArray, PrimitiveArray};
use datafusion::arrow::datatypes::{
    DataType, Field, FieldRef, IntervalMonthDayNano, IntervalMonthDayNanoType, IntervalUnit, TimeUnit, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType,
};
use datafusion::common::{exec_err, Result, ScalarValue};
use datafusion::logical_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion::logical_expr::type_coercion::functions::fields_with_udf;
use datafusion::logical_expr::{ColumnarValue, Documentation, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature};
use std::sync::Arc;

const DAY: i64 = 86_400;
const NANOS: i64 = 1_000_000_000;

/// `date_trunc` over `inner`, DataFusion's, under its names.
pub fn over(inner: Arc<ScalarUDF>) -> ScalarUDF {
    let signature = Signature::user_defined(inner.signature().volatility);
    ScalarUDF::new_from_impl(Trunc { inner, signature })
}

/// A part a moment or an interval is cut to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Part {
    /// One that is as long every time, in nanoseconds: a microsecond to an hour.
    Even(i64),
    Day,
    Week,
    /// So many months, counted from a January.
    Months(i64),
    /// So many years, the first of them beginning in this year: a decade in year 0, a century and a millennium in year 1.
    Years(i64, i64),
}

impl Part {
    fn of(name: &str) -> Option<Part> {
        let name = name.trim().to_lowercase();
        Some(match name.strip_suffix('s').unwrap_or(&name) {
            "microsecond" => Part::Even(1_000),
            "millisecond" => Part::Even(1_000_000),
            "second" => Part::Even(NANOS),
            "minute" => Part::Even(60 * NANOS),
            "hour" => Part::Even(3_600 * NANOS),
            "day" => Part::Day,
            "week" => Part::Week,
            "month" => Part::Months(1),
            "quarter" => Part::Months(3),
            "year" => Part::Years(1, 0),
            "decade" => Part::Years(10, 0),
            "century" | "centurie" => Part::Years(100, 1),
            "millennium" | "millennia" => Part::Years(1_000, 1),
            _ => return None,
        })
    }

    /// The first day of this part that `day` is in, both counted from 1970-01-01 (a Thursday).
    fn first_day(self, day: i64) -> i64 {
        match self {
            Part::Even(_) | Part::Day => day,
            Part::Week => day - (day + 3).rem_euclid(7),
            Part::Months(n) => {
                let (year, month) = year_and_month(day);
                first_of(year, month - (month - 1) % n)
            }
            Part::Years(n, from) => {
                let (year, _) = year_and_month(day);
                first_of(year - (year - from).rem_euclid(n), 1)
            }
        }
    }

    /// `at` cut to this part, both counted from 1970-01-01 in a unit that a second has `each` of.
    #[inline]
    fn cut(self, at: i64, each: i64) -> i64 {
        match self {
            Part::Even(nanos) => match nanos / (NANOS / each) {
                step @ 2.. => at.wrapping_sub(at.rem_euclid(step)),
                _ => at, // (no longer than the unit)
            },
            part => part.first_day(at.div_euclid(DAY * each)).wrapping_mul(DAY * each), // (a NULL's slot can hold anything)
        }
    }

    fn cut_interval(self, i: IntervalMonthDayNano) -> IntervalMonthDayNano {
        let whole = |n: i32, of: i64| n - (n as i64 % of) as i32; // (towards zero, as Postgres's)
        match self {
            Part::Even(nanos) => IntervalMonthDayNano::new(i.months, i.days, i.nanoseconds - i.nanoseconds % nanos),
            Part::Day => IntervalMonthDayNano::new(i.months, i.days, 0),
            Part::Week => IntervalMonthDayNano::new(i.months, whole(i.days, 7), 0),
            Part::Months(n) => IntervalMonthDayNano::new(whole(i.months, n), 0, 0),
            Part::Years(n, _) => IntervalMonthDayNano::new(whole(i.months, 12 * n), 0, 0),
        }
    }
}

/// The year and the month (from 1) of a day counted from 1970-01-01, in the Gregorian calendar before it was there too, a year
/// before 1 being 0 or less (Howard Hinnant's `civil_from_days`: years from a March 1st, in eras of 400).
fn year_and_month(day: i64) -> (i64, i64) {
    let from = day + 719_468;
    let (era, of_era) = (from.div_euclid(146_097), from.rem_euclid(146_097));
    let year = (of_era - of_era / 1_460 + of_era / 36_524 - of_era / 146_096) / 365;
    let of_year = of_era - (365 * year + year / 4 - year / 100);
    let march = (5 * of_year + 2) / 153;
    let month = if march < 10 { march + 3 } else { march - 9 };
    (year + era * 400 + i64::from(month <= 2), month)
}

/// The day, counted from 1970-01-01, that a month begins with (his `days_from_civil`).
fn first_of(year: i64, month: i64) -> i64 {
    let year = year - i64::from(month <= 2);
    let (era, of_era) = (year.div_euclid(400), year.rem_euclid(400));
    let of_year = (153 * ((month + 9) % 12) + 2) / 5;
    era * 146_097 + of_era * 365 + of_era / 4 - of_era / 100 + of_year - 719_468
}

/// `at` cut to `part` by `zone`'s local time. A local time the zone skips is the one 3 hours before it, 3 hours later, and of
/// one it has twice it is the one at `at`'s offset, as in DataFusion's.
fn cut_in_zone(part: Part, at: i64, each: i64, zone: Tz) -> Option<i64> {
    use chrono::{DateTime, LocalResult, Offset, TimeDelta, TimeZone};
    let here = zone.from_utc_datetime(&DateTime::from_timestamp(at.div_euclid(each), 0)?.naive_utc());
    let cut = DateTime::from_timestamp(part.cut(here.naive_local().and_utc().timestamp(), 1), 0)?.naive_utc();
    let cut = match zone.from_local_datetime(&cut) {
        LocalResult::Single(one) => one.timestamp(),
        LocalResult::Ambiguous(one, other) => if one.offset().fix() == here.offset().fix() { one.timestamp() } else { other.timestamp() },
        LocalResult::None => zone.from_local_datetime(&(cut - TimeDelta::try_hours(3)?)).single()?.timestamp() + 3 * 3_600,
    };
    cut.checked_mul(each)
}

/// Whether a time zone's name says UTC, whose days are as long every time.
fn is_utc(zone: &str) -> bool { matches!(zone, "UTC" | "utc" | "Z" | "+00:00" | "+00" | "Etc/UTC") }

fn moments<T: ArrowPrimitiveType<Native = i64>>(x: &ArrayRef, part: Part, each: i64, zone: Option<&str>) -> Result<ArrayRef> {
    let a = x.as_primitive::<T>();
    let cut: PrimitiveArray<T> = match zone.filter(|z| !is_utc(z)) {
        // (an hour, and anything longer, is the zone's own; what is shorter is alike in every zone)
        Some(zone) if !matches!(part, Part::Even(n) if n < 3_600 * NANOS) => {
            let zone: Tz = zone.parse()?;
            a.try_unary(|at| cut_in_zone(part, at, each, zone).ok_or_else(|| for_datafusion(coded("22008", "timestamp out of range"))))?
        }
        _ => a.unary(|at| part.cut(at, each)),
    };
    Ok(Arc::new(cut.with_data_type(x.data_type().clone())))
}

fn text(v: &ColumnarValue) -> Option<&str> {
    match v {
        ColumnarValue::Scalar(ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) | ScalarValue::Utf8View(Some(s))) => Some(s),
        _ => None,
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Trunc {
    inner: Arc<ScalarUDF>,
    signature: Signature,
}

const INTERVAL: DataType = DataType::Interval(IntervalUnit::MonthDayNano);

impl ScalarUDFImpl for Trunc {
    fn name(&self) -> &str { self.inner.name() }
    fn aliases(&self) -> &[String] { self.inner.aliases() }
    fn signature(&self) -> &Signature { &self.signature }
    fn documentation(&self) -> Option<&Documentation> { self.inner.documentation() }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        if let [_, DataType::Interval(_)] = types {
            return Ok(vec![DataType::Utf8, INTERVAL]);
        }
        let fields: Vec<FieldRef> = types.iter().map(|t| Arc::new(Field::new("", t.clone(), true))).collect();
        let mut to: Vec<DataType> = fields_with_udf(&fields, self.inner.as_ref())?.iter().map(|f| f.data_type().clone()).collect();
        // (a DATE, and a text, as DataFusion's nanoseconds would not hold them)
        if let ([_, from], [_, DataType::Timestamp(unit, _)]) = (types, &mut to[..]) {
            if !matches!(from, DataType::Timestamp(..) | DataType::Null) {
                *unit = TimeUnit::Microsecond;
            }
        }
        Ok(to)
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> { exec_err!("date_trunc's type is its moment's") }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        match args.arg_fields.get(1) {
            Some(f) if f.data_type() == &INTERVAL => Ok(Arc::new(Field::new(self.name(), INTERVAL, f.is_nullable()))),
            _ => self.inner.return_field_from_args(args),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let part = args.args.first().and_then(text).and_then(Part::of);
        let (Some(part), Some(DataType::Timestamp(..) | INTERVAL)) = (part, args.args.get(1).map(|x| x.data_type())) else {
            return self.inner.invoke_with_args(args);
        };
        columnar::answered(args, |args| {
            let x = args.args[1].to_array(args.number_rows)?;
            match x.data_type().clone() {
                DataType::Timestamp(unit, zone) => {
                    let zone = zone.as_deref();
                    match unit {
                        TimeUnit::Second => moments::<TimestampSecondType>(&x, part, 1, zone),
                        TimeUnit::Millisecond => moments::<TimestampMillisecondType>(&x, part, 1_000, zone),
                        TimeUnit::Microsecond => moments::<TimestampMicrosecondType>(&x, part, 1_000_000, zone),
                        TimeUnit::Nanosecond => moments::<TimestampNanosecondType>(&x, part, NANOS, zone),
                    }
                }
                _ => Ok(Arc::new(x.as_primitive::<IntervalMonthDayNanoType>().unary::<_, IntervalMonthDayNanoType>(|i| part.cut_interval(i)))),
            }
        })
    }

    /// In its moment's order, for one part. (Not in its interval's: 31 days come after a month, and hold none.)
    fn output_ordering(&self, input: &[ExprProperties]) -> Result<SortProperties> {
        match input {
            [part, x] if part.sort_properties == SortProperties::Singleton && x.range.data_type() != INTERVAL => Ok(x.sort_properties),
            _ => Ok(SortProperties::Unordered),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int64Array, TimestampMicrosecondArray};
    use datafusion::arrow::compute::cast;

    const PARTS: &[&str] = &["microsecond", "millisecond", "second", "minute", "hour", "day", "week", "month", "quarter", "year"];

    fn call(f: &ScalarUDF, part: &str, x: ArrayRef) -> Result<ArrayRef> {
        let fields: Vec<FieldRef> = vec![Arc::new(Field::new("p", DataType::Utf8, false)), Arc::new(Field::new("x", x.data_type().clone(), true))];
        let n = x.len();
        let return_field = f.return_field_from_args(ReturnFieldArgs { arg_fields: &fields, scalar_arguments: &[None, None] })?;
        let args = ScalarFunctionArgs {
            args: vec![ColumnarValue::Scalar(ScalarValue::from(part)), ColumnarValue::Array(x)],
            arg_fields: fields,
            number_rows: n,
            return_field,
            config_options: Default::default(),
        };
        f.invoke_with_args(args)?.into_array(n)
    }

    fn ours() -> ScalarUDF { over(datafusion::functions::datetime::date_trunc()) }

    #[test]
    fn it_cuts_as_datafusion_does_where_both_can() {
        // (moments from 1680 to 2260, in every unit and in three zones, one of them with skipped and doubled hours)
        let seconds: Vec<i64> = (0..4_000i64).map(|i| (i * 7_919 * 1_000_003) % 18_000_000_000 - 9_000_000_000 + i).collect();
        for unit in [TimeUnit::Second, TimeUnit::Millisecond, TimeUnit::Microsecond, TimeUnit::Nanosecond] {
            let each = match unit { TimeUnit::Second => 1, TimeUnit::Millisecond => 1_000, TimeUnit::Microsecond => 1_000_000, TimeUnit::Nanosecond => NANOS };
            let counts: ArrayRef = Arc::new(seconds.iter().map(|s| (s % 7 != 0).then(|| s * each + s.rem_euclid(each))).collect::<Int64Array>());
            for zone in [None, Some("+00:00"), Some("America/New_York"), Some("+05:30")] {
                let x = cast(&counts, &DataType::Timestamp(unit, zone.map(Arc::from))).unwrap();
                for part in PARTS {
                    let theirs = call(&datafusion::functions::datetime::date_trunc(), part, x.clone()).unwrap();
                    assert_eq!(&call(&ours(), part, x.clone()).unwrap(), &theirs, "{part} of {:?}", x.data_type());
                }
            }
        }
    }

    #[test]
    fn it_cuts_every_moment_as_postgres_does() {
        // (Postgres 16: each date_trunc of the timestamp; a year before 1 counted from 0, so 44 BC is -43)
        for (part, at, want) in [
            ("month", (9999, 12, 31), (9999, 12, 1)),
            ("week", (9999, 12, 31), (9999, 12, 27)),
            ("quarter", (3000, 8, 9), (3000, 7, 1)),
            ("year", (1500, 6, 1), (1500, 1, 1)),
            ("year", (-43, 5, 1), (-43, 1, 1)),
            ("decade", (1995, 5, 5), (1990, 1, 1)),
            ("decade", (5, 1, 1), (0, 1, 1)),
            ("decade", (-43, 1, 1), (-50, 1, 1)),
            ("century", (2000, 5, 5), (1901, 1, 1)),
            ("century", (50, 1, 1), (1, 1, 1)),
            ("century", (-99, 1, 1), (-99, 1, 1)),
            ("century", (-100, 1, 1), (-199, 1, 1)),
            ("millennium", (2000, 5, 5), (1001, 1, 1)),
            ("millennia", (2001, 1, 1), (2001, 1, 1)),
        ] {
            let micros = |(y, m, d): (i64, i64, i64), more: i64| Arc::new(TimestampMicrosecondArray::from(vec![(first_of(y, m) + d - 1) * DAY * 1_000_000 + more])) as ArrayRef;
            assert_eq!(&call(&ours(), part, micros(at, 37_000_000_001)).unwrap(), &micros(want, 0), "{part} of {at:?}");
        }
    }

    #[test]
    fn it_cuts_an_interval_field_by_field() {
        let i = IntervalMonthDayNano::new;
        let hours = |h: i64| h * 3_600 * NANOS;
        for (part, from, want) in [
            ("hour", i(0, 3, hours(10) + 1), i(0, 3, hours(10))),
            ("minute", i(0, 0, -(hours(1) + 123_500_000_000)), i(0, 0, -(hours(1) + 120 * NANOS))),
            ("day", i(14, 3, hours(36)), i(14, 3, 0)),
            ("week", i(1, -17, 5), i(1, -14, 0)),
            ("month", i(14, 3, 5), i(14, 0, 0)),
            ("quarter", i(-14, 3, 0), i(-12, 0, 0)),
            ("year", i(14, 0, 0), i(12, 0, 0)),
            ("decade", i(-300, 0, 0), i(-240, 0, 0)),
            ("century", i(1_500, 1, 1), i(1_200, 0, 0)),
        ] {
            let of = |v: IntervalMonthDayNano| Arc::new(PrimitiveArray::<IntervalMonthDayNanoType>::from(vec![v])) as ArrayRef;
            assert_eq!(&call(&ours(), part, of(from)).unwrap(), &of(want), "{part} of {from:?}");
        }
    }
}
