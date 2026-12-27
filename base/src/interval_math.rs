//! Postgres's interval arithmetic over `(months, days, nanoseconds)`: `justify_interval` and its two halves, `extract` of
//! a field (`part`), a timestamp rounded to its type's places (`in_places`), a Duration's difference as an interval (`of_duration`: `timestamp - timestamp` is `30 days 10:00:00`),
//! `interval * float` and `interval / float` as `interval_mul` and `interval_div` do them (`scale`, `divided`: a fraction of
//! a month goes to days at 30 a month, a fraction of a day to time at 24 hours a day, each rounded to six places as
//! Postgres rounds), and `avg(interval)`, the sum of each field over the count. Pondra keeps nanoseconds where Postgres
//! keeps microseconds: an interval whose nanoseconds are whole microseconds is rounded to them, as Postgres does; one that
//! isn't keeps its nanoseconds. The engine (`src/intervals.rs`) plans `*` and `/` with them, and `span` for comparisons.
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, Float64Array, Int64Array, IntervalMonthDayNanoArray, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Int64Type, IntervalMonthDayNano, IntervalMonthDayNanoType, IntervalUnit, TimeUnit};
use datafusion::common::{plan_err, Result, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{Accumulator, AggregateUDF, AggregateUDFImpl, EmitTo, GroupsAccumulator, ScalarUDF, Signature, Volatility};
use crate::{codes, columnar, nested};
use std::sync::Arc;

const DAY_NS: i128 = 86_400_000_000_000;
const HOUR_NS: i64 = 3_600_000_000_000;
const MINUTE_NS: i64 = 60_000_000_000;
const DAY: i64 = 86_400_000_000_000;

fn interval_type() -> DataType { DataType::Interval(IntervalUnit::MonthDayNano) }

/// 22008, the words Postgres says when a field of an interval doesn't hold the value.
fn out_of_range() -> datafusion::common::DataFusionError { codes::refused("22008", "interval out of range") }

/// An i64 as a field of an interval (`22008` past the field).
fn int32(x: i64) -> Result<i32> { i32::try_from(x).map_err(|_| out_of_range()) }

/// A DOUBLE as an int32 field: `FLOAT8_FITS_IN_INT32`, which refuses NaN too.
fn int32_f(x: f64) -> Result<i32> {
    if (-2147483648.0..2147483648.0).contains(&x) { Ok(x as i32) } else { Err(out_of_range()) }
}

/// Postgres's `justify_hours`: the whole days of the time go to days, and where the sign of the days and the time differ
/// the time takes a day back (`1 day -1 hour` is `23:00:00`).
pub fn justify_hours(i: IntervalMonthDayNano) -> Result<IntervalMonthDayNano> {
    let (mut days, mut time) = (i.days as i64, i.nanoseconds);
    let whole = time / DAY;
    time -= whole * DAY;
    days += whole;
    if days > 0 && time < 0 {
        time += DAY;
        days -= 1;
    } else if days < 0 && time > 0 {
        time -= DAY;
        days += 1;
    }
    Ok(IntervalMonthDayNano::new(i.months, int32(days)?, time))
}

/// Postgres's `justify_days`: each 30 days go to a month, and where the months and the days differ in sign a month is
/// taken back (`1 mon -1 day` is `29 days`).
pub fn justify_days(i: IntervalMonthDayNano) -> Result<IntervalMonthDayNano> {
    let (mut months, mut days) = (i.months as i64, i.days as i64);
    let whole = days / 30;
    days -= whole * 30;
    months += whole;
    if months > 0 && days < 0 {
        days += 30;
        months -= 1;
    } else if months < 0 && days > 0 {
        days -= 30;
        months += 1;
    }
    Ok(IntervalMonthDayNano::new(int32(months)?, int32(days)?, i.nanoseconds))
}

/// Postgres's `justify_interval`: `justify_hours`, then `justify_days` (a day that is left with the time's sign is
/// taken back as a month does), then the time's sign against the days again.
pub fn justify_interval(i: IntervalMonthDayNano) -> Result<IntervalMonthDayNano> {
    let (mut months, mut days, mut time) = (i.months as i64, i.days as i64, i.nanoseconds);
    let whole_day = time / DAY;
    time -= whole_day * DAY;
    days += whole_day;
    let whole_month = days / 30;
    days -= whole_month * 30;
    months += whole_month;
    if months > 0 && (days < 0 || (days == 0 && time < 0)) {
        days += 30;
        months -= 1;
    } else if months < 0 && (days > 0 || (days == 0 && time > 0)) {
        days -= 30;
        months += 1;
    }
    if days > 0 && time < 0 {
        time += DAY;
        days -= 1;
    } else if days < 0 && time > 0 {
        time -= DAY;
        days += 1;
    }
    Ok(IntervalMonthDayNano::new(int32(months)?, int32(days)?, time))
}

/// The unit an `extract` or `date_part` names, as Postgres takes it (datetktbl and deltatktbl, any letter case).
#[derive(Clone, Copy, Debug, PartialEq)]
enum Unit {
    Year,
    Month,
    Quarter,
    Day,
    Hour,
    Minute,
    Second,
    Millisecond,
    Microsecond,
    Decade,
    Century,
    Millennium,
    Epoch,
}

fn unit(name: &str) -> Result<Unit> {
    use Unit::*;
    let lower = name.to_ascii_lowercase(); // (Postgres's message says the name lowercased, whatever case it came in)
    Ok(match lower.as_str() {
        "y" | "yr" | "yrs" | "year" | "years" => Year,
        "mon" | "mons" | "month" | "months" => Month,
        "qtr" | "quarter" => Quarter,
        "d" | "day" | "days" => Day,
        "h" | "hr" | "hrs" | "hour" | "hours" => Hour,
        "m" | "mm" | "min" | "mins" | "minute" | "minutes" => Minute,
        "s" | "sec" | "secs" | "second" | "seconds" => Second,
        "ms" | "msec" | "msecs" | "millisecond" | "milliseconds" => Millisecond,
        "us" | "usec" | "usecs" | "microsecond" | "microseconds" => Microsecond,
        "dec" | "decs" | "decade" | "decades" => Decade,
        "c" | "cent" | "century" | "centuries" => Century,
        "mil" | "mils" | "millennium" | "millennia" => Millennium,
        "epoch" => Epoch,
        // (the units of a date or a time: Postgres names them as no part of an interval)
        "week" | "dow" | "doy" | "isodow" | "isoyear" | "julian" | "timezone" | "timezone_hour" | "timezone_minute" => {
            return Err(codes::refused("0A000", format!("unit \"{lower}\" not supported for type interval")));
        }
        _ => return Err(codes::refused("22023", format!("unit \"{lower}\" not recognized for type interval"))),
    })
}

/// One field of an interval: years are the months over 12, and a month, quarter, decade, century or millennium counts from
/// zero. The time's fields take its sign: `-01:02:03.5` is hour -1, minute -2, second -3.5.
fn field(u: Unit, i: IntervalMonthDayNano) -> f64 {
    let (months, time) = (i.months as i64, i.nanoseconds);
    let year = months / 12;
    match u {
        Unit::Year => year as f64,
        Unit::Month => (months % 12) as f64,
        Unit::Quarter => ((months % 12) / 3 + 1) as f64,
        Unit::Day => i.days as f64,
        Unit::Hour => (time / HOUR_NS) as f64,
        Unit::Minute => ((time / MINUTE_NS) % 60) as f64,
        Unit::Second => (time % MINUTE_NS) as f64 / 1e9,
        Unit::Millisecond => (time % MINUTE_NS) as f64 / 1e6,
        Unit::Microsecond => (time % MINUTE_NS) as f64 / 1e3,
        Unit::Decade => (year / 10) as f64,
        Unit::Century => (year / 100) as f64,
        Unit::Millennium => (year / 1000) as f64,
        // (years at 365.25 days, a month at 30, all in nanoseconds as an i128 so that the sum is exact)
        Unit::Epoch => {
            let days = (months / 12) as i128 * 31_557_600 + (months % 12) as i128 * 2_592_000 + i.days as i128 * 86_400;
            (days * 1_000_000_000 + time as i128) as f64 / 1e9
        }
    }
}

/// `extract(name FROM i)`, as Postgres answers it (a NULL interval is NULL): the name is checked first, so a bad one is
/// refused even where there is no interval.
pub fn part(name: &str, i: Option<IntervalMonthDayNano>) -> Result<Option<f64>> {
    let u = unit(name)?;
    Ok(i.map(|i| field(u, i)))
}

/// `extract(name FROM a)` over a column of intervals, or of Durations (as `of_duration` makes them), as a DOUBLE.
pub fn part_of(name: &str, a: &ArrayRef) -> Result<ArrayRef> {
    let u = unit(name)?;
    let intervals = as_intervals(a)?;
    let out: Float64Array = intervals.as_primitive::<IntervalMonthDayNanoType>().iter().map(|i| i.map(|i| field(u, i))).collect();
    Ok(Arc::new(out))
}

/// A column of intervals, or of Durations as their differences (`of_duration`), or of any other interval type as one.
pub fn as_intervals(a: &ArrayRef) -> Result<ArrayRef> {
    match a.data_type() {
        DataType::Interval(_) => Ok(cast(a, &interval_type())?),
        DataType::Duration(_) => of_duration(a),
        DataType::Utf8 | DataType::LargeUtf8 => Ok(cast(a, &interval_type())?),
        t => plan_err!("an interval or a duration is needed, not {t}"),
    }
}

/// Whether a value of type `t` is an interval or a Duration (a difference of timestamps), or holds one at any depth.
pub fn holds_spans(t: &DataType) -> bool { nested::holds(t, &|t| matches!(t, DataType::Interval(_) | DataType::Duration(_))) }

/// `a` with each interval and Duration in it, at any depth, as its text (`interval_text::write`: `1 day 02:00:00`), as a cast to
/// text writes one: what an answer that has no interval type sends. Arrow writes `1 days 2 hours`, and a Duration as `PT93600S`.
pub fn spans_as_text(a: &ArrayRef) -> Result<ArrayRef> {
    let t = a.data_type();
    match t {
        DataType::Interval(_) | DataType::Duration(_) => {
            Ok(Arc::new(as_intervals(a)?.as_primitive::<IntervalMonthDayNanoType>().iter().map(|i| i.map(crate::interval_text::write)).collect::<StringArray>()))
        }
        t if holds_spans(t) => nested::rebuilt(a, &nested::retyped(t, &|t| matches!(t, DataType::Interval(_) | DataType::Duration(_)).then_some(DataType::Utf8)), &|c, _| spans_as_text(c)),
        _ => Ok(a.clone()),
    }
}

/// A DURATION as an interval of whole days and the time left, both of the difference's sign, as Postgres's
/// `timestamp - timestamp` gives it: `30 days 10:00:00`, `-1 days -02:00:00`. A TIME is the time since midnight.
pub fn of_duration(a: &ArrayRef) -> Result<ArrayRef> {
    let (DataType::Duration(unit) | DataType::Time32(unit) | DataType::Time64(unit)) = a.data_type() else { return plan_err!("a duration is needed, not {}", a.data_type()) };
    let v = cast(a, &DataType::Int64)?;
    let out: IntervalMonthDayNanoArray = v.as_primitive::<Int64Type>().iter().map(|v| v.map(|v| apart(v, unit)).transpose()).collect::<Result<_>>()?;
    Ok(Arc::new(out))
}

/// One duration of `of_duration`, `v` of `unit`.
pub fn apart(v: i64, unit: &TimeUnit) -> Result<IntervalMonthDayNano> {
    let per = match unit {
        TimeUnit::Second => 1_000_000_000,
        TimeUnit::Millisecond => 1_000_000,
        TimeUnit::Microsecond => 1_000,
        TimeUnit::Nanosecond => 1,
    };
    split(i128::from(v) * per)
}

/// The digits a second of `unit` has as a count: 1 for seconds, up to 1e9 for nanoseconds.
fn per_second(unit: &TimeUnit) -> i64 {
    match unit {
        TimeUnit::Second => 1,
        TimeUnit::Millisecond => 1_000,
        TimeUnit::Microsecond => 1_000_000,
        TimeUnit::Nanosecond => 1_000_000_000,
    }
}

/// The count a value of `unit` rounds to, at `places` digits past the second: 1 where it holds no more digits than those.
fn step_of(unit: &TimeUnit, places: u32) -> i64 { per_second(unit) / 10_i64.saturating_pow(places) }

/// Timestamps rounded to `places` digits past the second, of the type they were, as Postgres rounds one into a TIMESTAMP(p):
/// to the nearest, a half away from its first day, 2000-01-01. (Arrow's cast cuts the digits, toward 1970.) A TIME (Time64,
/// microseconds or nanoseconds) rounds half up, as Postgres does; what would be 24:00:00 stays the last moment of its
/// places, since Arrow has no 24:00:00 (a TIME of 23:59:59.6 at 0 places is 23:59:59). A list's moments are rounded each.
pub fn in_places(a: &ArrayRef, places: u32) -> Result<ArrayRef> {
    let unit = match a.data_type() {
        DataType::Timestamp(unit, _) | DataType::Time64(unit) => *unit,
        DataType::List(_) | DataType::LargeList(_) => return crate::nested::rebuilt(a, a.data_type(), &|items, _| in_places(items, places)),
        t => return plan_err!("a timestamp or a time is needed, not {t}"),
    };
    let step = step_of(&unit, places);
    if step <= 1 {
        return Ok(a.clone()); // (it holds no more digits than those)
    }
    let counts = cast(a, &DataType::Int64)?;
    let rounded: ArrayRef = match a.data_type() {
        DataType::Time64(_) => {
            let last = 86_400 * per_second(&unit) - step;
            Arc::new(counts.as_primitive::<Int64Type>().unary::<_, Int64Type>(|x| (x.saturating_add(step / 2) / step * step).min(last))) as ArrayRef
        }
        _ => {
            let first = 946_684_800 * per_second(&unit); // (2000-01-01, counted from 1970)
            let nearest = |x: i64| {
                let at = x.saturating_sub(first);
                at.saturating_add(if at < 0 { -step / 2 } else { step / 2 }) / step * step + first
            };
            Arc::new(counts.as_primitive::<Int64Type>().unary::<_, Int64Type>(nearest)) as ArrayRef
        }
    };
    Ok(cast(&rounded, a.data_type())?)
}

/// `in_places`, or None where no value is off its places: a batch with nothing to round keeps its own array (no copy).
/// A value is on its places when its count is a multiple of the step (the timestamps' first day is one, so is the count of
/// 2000-01-01 too). Not a moment's type: None.
pub fn in_places_if_off(a: &ArrayRef, places: u32) -> Result<Option<ArrayRef>> {
    let unit = match a.data_type() {
        DataType::Timestamp(unit, _) | DataType::Time64(unit) => *unit,
        _ => return Ok(None),
    };
    let step = step_of(&unit, places);
    if step <= 1 {
        return Ok(None);
    }
    let counts = cast(a, &DataType::Int64)?;
    let off = counts.as_primitive::<Int64Type>().iter().flatten().any(|x| x.rem_euclid(step) != 0);
    off.then(|| in_places(a, places)).transpose()
}

/// `pondra_elapsed(duration or time)`: `of_duration`, as a function.
pub fn elapsed() -> ScalarUDF { columnar::function("pondra_elapsed", Signature::any(1, Volatility::Immutable), |_| interval_type(), |a, _| of_duration(&a[0])) }

/// A count of nanoseconds as an interval of days and the time left, both of its sign.
fn split(total: i128) -> Result<IntervalMonthDayNano> {
    let days = i32::try_from(total / DAY_NS).map_err(|_| out_of_range())?;
    Ok(IntervalMonthDayNano::new(0, days, (total % DAY_NS) as i64))
}

/// The negation of each field, None where one of them has no negation (the least value).
pub fn negated(i: IntervalMonthDayNano) -> Option<IntervalMonthDayNano> {
    Some(IntervalMonthDayNano::new(i.months.checked_neg()?, i.days.checked_neg()?, i.nanoseconds.checked_neg()?))
}

/// An interval's span in nanoseconds: a month is 30 days, a day is 24 hours, so that intervals compare as Postgres and
/// DuckDB compare them (`'1 day' = '24 hours'`, `'1 month' = '30 days'`).
pub fn span(i: IntervalMonthDayNano) -> i128 {
    (i.months as i128 * 30 + i.days as i128) * DAY_NS + i.nanoseconds as i128
}

/// Postgres's `interval_mul`: `i * f`, as `divided` divides by `n`.
pub fn scale(i: IntervalMonthDayNano, f: f64) -> Result<IntervalMonthDayNano> { fields(i, Op::Times(f)) }

/// Postgres's `interval_div`: `i / n`, which is not `scale(i, 1 / n)`: each field is divided, and its fraction carried.
/// `22012` for a divisor of 0.
pub fn divided(i: IntervalMonthDayNano, n: f64) -> Result<IntervalMonthDayNano> {
    if n == 0.0 {
        return Err(codes::refused("22012", "division by zero"));
    }
    fields(i, Op::Over(n))
}

/// The factor of `scale` or `divided`, as it is applied to each field.
#[derive(Clone, Copy)]
enum Op {
    Times(f64),
    Over(f64),
}

impl Op {
    fn apply(self, x: f64) -> f64 {
        match self {
            Op::Times(f) => x * f,
            Op::Over(n) => x / n,
        }
    }
}

/// Postgres's TSROUND: a value to six places, the seventh digit rounded half to even (`rint`).
fn r6(x: f64) -> f64 { (x * 1e6).round_ties_even() / 1e6 }

/// Postgres's `interval_mul` and `interval_div` (the same rounding and carry): the months, then what a fraction of a month
/// leaves as days (30 a month), then what a fraction of a day leaves as time (24 hours a day), each rounded to six places,
/// the days and the time that the whole parts and the carry make, each refused where its field doesn't hold it.
fn fields(i: IntervalMonthDayNano, op: Op) -> Result<IntervalMonthDayNano> {
    // (Postgres's microseconds: an interval whose nanoseconds are whole ones of them is worked in them, as Postgres works)
    let grain = if i.nanoseconds % 1000 == 0 { 1000i64 } else { 1 };
    let (m, d, t) = (op.apply(i.months as f64), op.apply(i.days as f64), op.apply((i.nanoseconds / grain) as f64));
    if !(m.is_finite() && d.is_finite() && t.is_finite()) {
        return Err(out_of_range());
    }
    let months = m.trunc();
    let month_days = r6((m - months) * 30.0);
    let days = d.trunc();
    let mut seconds = r6((d - days + month_days - month_days.trunc()) * 86400.0);
    // (a fraction of a day past a whole one is the day's: its whole days go to days, what is left stays time)
    let carry = (seconds / 86400.0).trunc();
    seconds -= carry * 86400.0;
    let units = (t + seconds * (1e9 / grain as f64)).round_ties_even();
    if !(-9.223372036854776e18 / grain as f64..9.223372036854776e18 / grain as f64).contains(&units) {
        return Err(out_of_range());
    }
    // (in integers from here: a DOUBLE holds no more than 53 bits of the nanoseconds)
    let time = i64::try_from(units as i128 * grain as i128).map_err(|_| out_of_range())?;
    Ok(IntervalMonthDayNano::new(int32_f(months)?, int32_f(days + carry + month_days.trunc())?, time))
}

/// `interval_mul` or `interval_div`: `scale` or `divided` of an interval and a DOUBLE, as the planner calls them.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Factor {
    name: &'static str,
    signature: Signature,
    divide: bool,
}

/// The function `name` of an interval and a DOUBLE: `divided` when `divide`, else `scale` (`interval_div`, `interval_mul`).
pub fn factor_udf(name: &'static str, divide: bool) -> ScalarUDF {
    ScalarUDF::new_from_impl(Factor { name, signature: Signature::exact(vec![interval_type(), DataType::Float64], Volatility::Immutable), divide })
}

impl datafusion::logical_expr::ScalarUDFImpl for Factor {
    fn name(&self) -> &str { self.name }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(interval_type()) }

    fn invoke_with_args(&self, args: datafusion::logical_expr::ScalarFunctionArgs) -> Result<datafusion::logical_expr::ColumnarValue> {
        columnar::answered(args, |args| {
            let arrays = columnar::arrays(&args)?;
            let (i, f): (&IntervalMonthDayNanoArray, &Float64Array) = (arrays[0].as_primitive(), arrays[1].as_primitive());
            let op = |r: usize| if self.divide { divided(i.value(r), f.value(r)) } else { scale(i.value(r), f.value(r)) };
            let out: IntervalMonthDayNanoArray = (0..i.len()).map(|r| (!i.is_null(r) && !f.is_null(r)).then(|| op(r)).transpose()).collect::<Result<_>>()?;
            Ok(Arc::new(out))
        })
    }
}

/// `avg(interval)`, as Postgres answers it: the sum of each field (checked, as `interval_pl` checks them), divided by the
/// count (`divided`). NULLs are left out; no values is NULL. Name `pondra_avg_interval`.
pub fn avg() -> AggregateUDF { summed(true) }

/// `sum(interval)`, as Postgres answers it: the sum `avg` divides, refused (22008) where a field doesn't hold it. Name
/// `pondra_sum_interval`.
pub fn sum() -> AggregateUDF { summed(false) }

fn summed(mean: bool) -> AggregateUDF { AggregateUDF::from(IntervalSum { mean, signature: Signature::exact(vec![interval_type()], Volatility::Immutable) }) }

/// `avg` (`mean`) or `sum` of intervals.
#[derive(Debug, PartialEq, Eq, Hash)]
struct IntervalSum {
    mean: bool,
    signature: Signature,
}

impl AggregateUDFImpl for IntervalSum {
    fn name(&self) -> &str { if self.mean { "pondra_avg_interval" } else { "pondra_sum_interval" } }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(interval_type()) }

    fn accumulator(&self, _: AccumulatorArgs) -> Result<Box<dyn Accumulator>> { Ok(Box::new(Total { sum: Sum::default(), mean: self.mean })) }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let field = |part: &str| Arc::new(Field::new(format!("{}_{part}", args.name), DataType::Int64, true));
        Ok(["months", "days", "nanoseconds", "count"].into_iter().map(field).collect())
    }

    fn groups_accumulator_supported(&self, _: AccumulatorArgs) -> bool { true }

    fn create_groups_accumulator(&self, _: AccumulatorArgs) -> Result<Box<dyn GroupsAccumulator>> { Ok(Box::new(Totals { sums: vec![], mean: self.mean })) }
}

/// The sums of one group (or of all rows): each field as an i64, the count of values; checked at every step.
#[derive(Debug, Default, Clone, Copy)]
struct Sum {
    months: i64,
    days: i64,
    nanos: i64,
    count: i64,
}

impl Sum {
    /// Adds (or with `sign` -1 takes away) one interval, `count` values' worth: `interval_pl`'s checks, the month and day
    /// fields held as int32 and the time as int64.
    fn add(&mut self, i: (i64, i64, i64, i64), sign: i64) -> Result<()> {
        let months = self.months.checked_add(sign * i.0).filter(|m| i32::try_from(*m).is_ok());
        let days = self.days.checked_add(sign * i.1).filter(|d| i32::try_from(*d).is_ok());
        let nanos = self.nanos.checked_add(sign * i.2);
        let count = self.count.checked_add(sign * i.3);
        match (months, days, nanos, count) {
            (Some(months), Some(days), Some(nanos), Some(count)) => {
                *self = Sum { months, days, nanos, count };
                Ok(())
            }
            _ => Err(out_of_range()),
        }
    }

    fn of(i: IntervalMonthDayNano) -> (i64, i64, i64, i64) { (i.months as i64, i.days as i64, i.nanoseconds, 1) }

    /// The sum, or the average (`mean`); None where there are no values.
    fn answer(&self, mean: bool) -> Result<Option<IntervalMonthDayNano>> {
        if self.count == 0 {
            return Ok(None);
        }
        let total = IntervalMonthDayNano::new(int32(self.months)?, int32(self.days)?, self.nanos);
        if mean { divided(total, self.count as f64).map(Some) } else { Ok(Some(total)) }
    }
}

/// `sum(DISTINCT interval)` and `avg(DISTINCT interval)` as functions of their own, `pondra_sum_once` and `pondra_avg_once`: of
/// values `=` makes one (`1 day` and `24 hours`: `span`) the first met counts alone, as in Postgres.
pub fn once() -> [AggregateUDF; 2] { [false, true].map(|mean| AggregateUDF::from(Once { mean, signature: Signature::exact(vec![interval_type()], Volatility::Immutable) })) }

#[derive(Debug, PartialEq, Eq, Hash)]
struct Once {
    mean: bool,
    signature: Signature,
}

impl AggregateUDFImpl for Once {
    fn name(&self) -> &str { if self.mean { "pondra_avg_once" } else { "pondra_sum_once" } }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(interval_type()) }
    fn accumulator(&self, _: AccumulatorArgs) -> Result<Box<dyn Accumulator>> { Ok(Box::new(Spans { mean: self.mean, ..Default::default() })) }
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> { Ok(vec![Arc::new(Field::new(format!("{}_values", args.name), DataType::new_list(interval_type(), true), true))]) }
}

/// One group's distinct intervals: their sum so far, and themselves, which are its state.
#[derive(Debug, Default)]
struct Spans {
    mean: bool,
    seen: std::collections::HashSet<i128>,
    values: Vec<IntervalMonthDayNano>,
    sum: Sum,
}

impl Accumulator for Spans {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        for i in values[0].as_primitive::<IntervalMonthDayNanoType>().iter().flatten() {
            if self.seen.insert(span(i)) {
                self.sum.add(Sum::of(i), 1)?;
                self.values.push(i);
            }
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> { states[0].as_list::<i32>().iter().flatten().try_for_each(|values| self.update_batch(&[values])) }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let values: Vec<ScalarValue> = self.values.iter().map(|i| ScalarValue::IntervalMonthDayNano(Some(*i))).collect();
        Ok(vec![ScalarValue::List(ScalarValue::new_list_nullable(&values, &interval_type()))])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> { Ok(ScalarValue::IntervalMonthDayNano(self.sum.answer(self.mean)?)) }

    fn size(&self) -> usize { size_of::<Self>() + self.seen.capacity() * size_of::<(i128, u64)>() + self.values.capacity() * size_of::<IntervalMonthDayNano>() }
}

/// The partial sums of an `IntervalSum`'s state, the four Int64 columns of `state_fields`.
fn state(sums: &[Sum]) -> Vec<ArrayRef> {
    let column = |f: fn(&Sum) -> i64| Arc::new(sums.iter().map(f).collect::<Int64Array>()) as ArrayRef;
    vec![column(|s| s.months), column(|s| s.days), column(|s| s.nanos), column(|s| s.count)]
}

/// The four state columns' row `r` as a sum to add (a NULL state, which none is, as none).
fn row(states: &[ArrayRef], r: usize) -> (i64, i64, i64, i64) {
    let v = |c: usize| {
        let a = states[c].as_primitive::<Int64Type>();
        if a.is_valid(r) { a.value(r) } else { 0 }
    };
    (v(0), v(1), v(2), v(3))
}

/// An `IntervalSum` of one group, or of all rows (no GROUP BY).
#[derive(Debug)]
struct Total {
    sum: Sum,
    mean: bool,
}

impl Accumulator for Total {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        for i in values[0].as_primitive::<IntervalMonthDayNanoType>().iter().flatten() {
            self.sum.add(Sum::of(i), 1)?;
        }
        Ok(())
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        for i in values[0].as_primitive::<IntervalMonthDayNanoType>().iter().flatten() {
            self.sum.add(Sum::of(i), -1)?;
        }
        Ok(())
    }

    fn supports_retract_batch(&self) -> bool { true }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        for r in 0..states[0].len() {
            self.sum.add(row(states, r), 1)?;
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(state(&[self.sum]).iter().map(|c| ScalarValue::try_from_array(c, 0)).collect::<Result<_>>()?)
    }

    fn evaluate(&mut self) -> Result<ScalarValue> { Ok(ScalarValue::IntervalMonthDayNano(self.sum.answer(self.mean)?)) }

    fn size(&self) -> usize { size_of::<Self>() }
}

/// An `IntervalSum` per group: the sums in one Vec, a group at its index.
#[derive(Debug)]
struct Totals {
    sums: Vec<Sum>,
    mean: bool,
}

/// The first `emit`'s groups out of `v`, which keeps the rest (`EmitTo::First` counts from 0).
fn emit<T>(v: &mut Vec<T>, to: EmitTo) -> Vec<T> {
    match to {
        EmitTo::All => std::mem::take(v),
        EmitTo::First(n) => {
            let rest = v.split_off(n.min(v.len()));
            std::mem::replace(v, rest)
        }
    }
}

impl GroupsAccumulator for Totals {
    fn update_batch(&mut self, values: &[ArrayRef], groups: &[usize], filter: Option<&BooleanArray>, total: usize) -> Result<()> {
        self.sums.resize(total, Sum::default());
        let a = values[0].as_primitive::<IntervalMonthDayNanoType>();
        for (r, &g) in groups.iter().enumerate() {
            if a.is_valid(r) && filter.is_none_or(|f| f.is_valid(r) && f.value(r)) {
                self.sums[g].add(Sum::of(a.value(r)), 1)?;
            }
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef], groups: &[usize], total: usize) -> Result<()> {
        self.sums.resize(total, Sum::default());
        for (r, &g) in groups.iter().enumerate() {
            self.sums[g].add(row(states, r), 1)?;
        }
        Ok(())
    }

    fn evaluate(&mut self, to: EmitTo) -> Result<ArrayRef> {
        let answers = emit(&mut self.sums, to).iter().map(|s| s.answer(self.mean)).collect::<Result<Vec<_>>>()?;
        Ok(Arc::new(IntervalMonthDayNanoArray::from(answers)))
    }

    fn state(&mut self, to: EmitTo) -> Result<Vec<ArrayRef>> { Ok(state(&emit(&mut self.sums, to))) }

    fn convert_to_state(&self, values: &[ArrayRef], filter: Option<&BooleanArray>) -> Result<Vec<ArrayRef>> {
        let a = values[0].as_primitive::<IntervalMonthDayNanoType>();
        let sums: Vec<Sum> = (0..a.len())
            .map(|r| {
                let counted = a.is_valid(r) && filter.is_none_or(|f| f.is_valid(r) && f.value(r));
                match counted {
                    true => Sum { months: a.value(r).months as i64, days: a.value(r).days as i64, nanos: a.value(r).nanoseconds, count: 1 },
                    false => Sum::default(),
                }
            })
            .collect();
        Ok(state(&sums))
    }

    fn size(&self) -> usize { self.sums.capacity() * size_of::<Sum>() }
}

/// The functions of this module, for the engine: `justify_hours`, `justify_days` and `justify_interval` of an interval, a
/// Duration (as `of_duration`), or any other type Arrow casts to an interval (text, as the engine's casts do not reach here);
/// and `pondra_in_places(timestamp, places)` (`in_places`), what the front makes of a cast to a TIMESTAMP(p) (`meant::rounded`).
pub fn functions() -> Vec<ScalarUDF> {
    let justified = |name: &'static str, f: fn(IntervalMonthDayNano) -> Result<IntervalMonthDayNano>| {
        columnar::function(name, Signature::any(1, Volatility::Immutable), |_| interval_type(), move |args, _| {
            let a = as_intervals(&args[0])?;
            let out: IntervalMonthDayNanoArray = a.as_primitive::<IntervalMonthDayNanoType>().iter().map(|i| i.map(f).transpose()).collect::<Result<_>>()?;
            Ok(Arc::new(out))
        })
    };
    let placed = columnar::function("pondra_in_places", Signature::any(2, Volatility::Immutable), |t| t[0].clone(), |args, _| match columnar::int_arg(&args[1])?.first() {
        Some(Some(places)) => in_places(&args[0], u32::try_from(*places).unwrap_or(0)),
        _ => Ok(args[0].clone()), // (no rows)
    });
    vec![justified("justify_hours", justify_hours), justified("justify_days", justify_days), justified("justify_interval", justify_interval), placed]
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{DurationMicrosecondArray, RecordBatch, StringArray};
    use datafusion::logical_expr::{lit, Expr};
    use datafusion::prelude::SessionContext;

    // (the expected answers are Postgres 16's: each is its text, as `select ...` writes it, in the comment beside it)
    const H: i64 = 3_600_000_000; // (microseconds, as Postgres keeps time)
    const M: i64 = 60_000_000;
    const S: i64 = 1_000_000;

    /// An interval or a Duration is written as Postgres writes it, inside a list too; anything else stays as it is.
    #[test]
    fn spans_are_written_as_postgres_writes_them() {
        use datafusion::arrow::array::ListArray;
        use datafusion::arrow::buffer::OffsetBuffer;
        let spans = Arc::new(IntervalMonthDayNanoArray::from(vec![Some(iv(14, 0, 2 * H)), None, Some(iv(0, -1, 0))])) as ArrayRef;
        let gaps = Arc::new(DurationMicrosecondArray::from(vec![Some(26 * H), Some(-90 * S), None])) as ArrayRef;
        let text = |a: &ArrayRef| spans_as_text(a).unwrap().as_string::<i32>().iter().map(|v| v.map(str::to_string)).collect::<Vec<_>>();
        assert_eq!(text(&spans), [Some("1 year 2 mons 02:00:00".into()), None, Some("-1 days".into())]);
        assert_eq!(text(&gaps), [Some("1 day 02:00:00".into()), Some("-00:01:30".into()), None]);
        let list = Arc::new(ListArray::new(Arc::new(Field::new_list_field(gaps.data_type().clone(), true)), OffsetBuffer::from_lengths([2, 1]), gaps.clone(), None)) as ArrayRef;
        assert_eq!(text(spans_as_text(&list).unwrap().as_list::<i32>().values()), text(&gaps));
        let whole = Arc::new(Int64Array::from(vec![1])) as ArrayRef;
        assert_eq!(spans_as_text(&whole).unwrap().data_type(), &DataType::Int64);
    }

    /// An interval of months, days and microseconds, as Postgres's fields are.
    fn iv(m: i32, d: i32, us: i64) -> IntervalMonthDayNano { IntervalMonthDayNano::new(m, d, us * 1000) }

    /// The error's words, without DataFusion's label (`External error: `).
    fn msg(e: datafusion::common::DataFusionError) -> String { e.to_string().replace("External error: ", "") }

    #[test]
    fn justify_as_postgres() {
        assert_eq!(justify_hours(iv(0, 1, -H)).unwrap(), iv(0, 0, 23 * H)); // '1 day -1 hour' is 23:00:00
        assert_eq!(justify_hours(iv(0, -1, H)).unwrap(), iv(0, 0, -23 * H)); // '-1 day 1 hour' is -23:00:00
        assert_eq!(justify_hours(iv(0, 0, 50 * H)).unwrap(), iv(0, 2, 2 * H)); // '50 hours' is 2 days 02:00:00
        assert_eq!(justify_hours(iv(1, 0, 25 * H)).unwrap(), iv(1, 1, H)); // '1 mon 25 hours' is 1 mon 1 day 01:00:00
        assert_eq!(justify_days(iv(1, -1, 0)).unwrap(), iv(0, 29, 0)); // '1 mon -1 day' is 29 days
        assert_eq!(justify_days(iv(-1, 31, 0)).unwrap(), iv(0, 1, 0)); // '-1 mon 31 days' is 1 day
        assert_eq!(justify_days(iv(0, 65, 0)).unwrap(), iv(2, 5, 0)); // '65 days' is 2 mons 5 days
        assert_eq!(justify_interval(iv(1, 0, -H)).unwrap(), iv(0, 29, 23 * H)); // '1 mon -1 hour' is 29 days 23:00:00
        assert_eq!(justify_interval(iv(2, -1, H)).unwrap(), iv(1, 29, H)); // '2 mons -1 day 1 hour' is 1 mon 29 days 01:00:00
        assert_eq!(justify_interval(iv(1, 0, -25 * H)).unwrap(), iv(0, 28, 23 * H)); // '-1 year 13 months -25 hours' is 28 days 23:00:00
        assert_eq!(justify_interval(iv(3, -2, -S)).unwrap(), iv(2, 27, 86399 * S)); // '3 mons -2 days -00:00:01' is 2 mons 27 days 23:59:59
        assert_eq!(justify_interval(iv(0, 0, 0)).unwrap(), iv(0, 0, 0));
    }

    #[test]
    fn justify_refuses_a_day_count_past_int32() {
        assert!(msg(justify_hours(IntervalMonthDayNano::new(0, i32::MAX, 3 * DAY)).unwrap_err()).contains("interval out of range"));
    }

    /// `interval * float`, as Postgres's `interval_mul` answers it: a fraction of a month to days, of a day to time, rounded.
    #[test]
    fn scale_as_postgres() {
        assert_eq!(scale(iv(0, 0, 37 * S), 3.0).unwrap(), iv(0, 0, 111 * S)); // '37 seconds' * 3 is 00:01:51
        assert_eq!(scale(iv(1, 0, 0), 2.5).unwrap(), iv(2, 15, 0)); // '1 mon' * 2.5 is '2 mons 15 days'
        assert_eq!(scale(iv(1, 0, -H), 2.5).unwrap(), iv(2, 15, -150 * M)); // '1 mon -1 hour' * 2.5 is '2 mons 15 days -02:30:00'
        assert_eq!(scale(iv(-1, -1, 0), 1.5).unwrap(), iv(-1, -16, -12 * H)); // '-1 mon -1 day' * 1.5 is '-1 mons -16 days -12:00:00'
        assert_eq!(scale(iv(0, 2, 3 * H), 1e-6).unwrap(), iv(0, 0, 183_600)); // '2 days 3 hours' * 1e-6 is 00:00:00.1836
        assert_eq!(scale(iv(0, 1, 0), 0.5).unwrap(), iv(0, 0, 12 * H)); // '1 day' * 0.5 is 12:00:00
        assert_eq!(scale(iv(0, 0, 45 * M), 1.7).unwrap(), iv(0, 0, 4590 * S)); // '45 minutes' * 1.7 is 01:16:30
        assert_eq!(scale(iv(0, 1, 0), 1.0 / 3.0).unwrap(), iv(0, 0, 8 * H)); // '1 day' * (1/3) is 08:00:00
    }

    /// A product past what its fields hold is refused (`interval out of range`), not kept as the largest one.
    #[test]
    fn a_product_past_the_fields_is_refused() {
        for (x, f) in [(iv(0, 1, 0), 3e9), (iv(12, 0, 0), 2e8), (iv(1, 0, 0), 1e10), (iv(0, 1, 0), f64::NAN), (iv(1, 0, 0), f64::INFINITY)] {
            assert!(msg(scale(x, f).unwrap_err()).contains("interval out of range"), "{x:?} * {f}");
        }
    }

    /// A product that fits is held: 2,000,000 hours is 228 years of time (Pondra's nanoseconds reach 292 years).
    #[test]
    fn a_product_that_fits_is_held() {
        let hour = IntervalMonthDayNano::new(0, 0, 3600 * 1_000_000_000);
        assert_eq!(scale(hour, 2e6).unwrap(), IntervalMonthDayNano::new(0, 0, 7_200_000_000 * 1_000_000_000));
    }

    /// An interval's span: a month is 30 days and a day 24 hours, so that intervals compare as Postgres and DuckDB do.
    #[test]
    fn a_span_counts_a_month_as_30_days_and_a_day_as_24_hours() {
        let i = |m, d, ns| IntervalMonthDayNano::new(m, d, ns);
        assert_eq!(span(i(0, 1, 0)), span(i(0, 0, 86_400_000_000_000)));
        assert_eq!(span(i(1, 0, 0)), span(i(0, 30, 0)));
        assert_eq!(span(i(-1, 1, -5)), -2_505_600_000_000_000 - 5); // -29 days, less 5 ns
    }

    /// `interval / float` is Postgres's `interval_div`, not `* (1 / n)`: each field is divided and its fraction carried.
    #[test]
    fn divided_as_postgres() {
        assert_eq!(divided(iv(5, 1, 0), 3.0).unwrap(), iv(1, 20, 8 * H)); // '5 mons 1 day' / 3 is '1 mon 20 days 08:00:00'
        assert_eq!(divided(iv(0, 1, 0), 3.0).unwrap(), iv(0, 0, 8 * H)); // '1 day' / 3 is 08:00:00
        assert_eq!(divided(iv(0, 1, 12 * H), 0.7).unwrap(), iv(0, 1, 98_742_857_143)); // '1 day 12 hours' / 0.7 is '1 day 27:25:42.857143'
        assert_eq!(divided(iv(1, 1, -2 * H), -2.0).unwrap(), iv(0, -15, -11 * H)); // '1 mon 1 day -02:00:00' / -2 is '-15 days -11:00:00'
        assert_eq!(divided(iv(12, 0, 0), 7.0).unwrap(), iv(1, 21, 37_028_534_400)); // '1 year' / 7 is '1 mon 21 days 10:17:08.5344'
        assert_eq!(divided(iv(0, -1, -1), 3.0).unwrap(), iv(0, 0, -8 * H)); // '-1 day -00:00:00.000001' / 3 is -08:00:00
        assert_eq!(divided(iv(0, 30, 0), 0.9).unwrap(), iv(0, 33, 8 * H)); // '30 days' / 0.9 is '33 days 08:00:00'
        assert_eq!(divided(iv(1, 0, -H), 2.5).unwrap(), iv(0, 12, -24 * M)); // '1 mon -1 hour' / 2.5 is '12 days -00:24:00'
    }

    #[test]
    fn division_by_zero_is_refused() {
        assert_eq!(msg(divided(iv(0, 1, 0), 0.0).unwrap_err()), "division by zero");
    }

    /// `extract` of an interval with mixed signs, `-29 mons -5 days -01:02:03.5` (Postgres's answer for each name).
    #[test]
    fn extract_as_postgres() {
        let i = iv(-29, -5, -3_723_500_000);
        let part = |u| part(u, Some(i)).unwrap().unwrap();
        assert_eq!(part("years"), -2.0);
        assert_eq!(part("mon"), -5.0);
        assert_eq!(part("quarter"), 0.0); // (the months over 12 are -5; over 3 that is -1, and plus 1)
        assert_eq!(part("day"), -5.0);
        assert_eq!(part("hour"), -1.0);
        assert_eq!(part("minute"), -2.0);
        assert_eq!(part("second"), -3.5);
        assert_eq!(part("milliseconds"), -3500.0);
        assert_eq!(part("usec"), -3_500_000.0);
        assert_eq!(part("EPOCH"), -76_510_923.5); // years of 365.25 days, months of 30, then the days and the time
        assert_eq!(part("decade"), 0.0);
        assert_eq!(part("dec"), 0.0);
        assert_eq!(part("mil"), 0.0);
    }

    /// The calendar fields count from zero and take the months' sign: a decade is ten years, so -120 months is -1.
    #[test]
    fn extract_of_the_calendar_fields_takes_their_sign() {
        assert_eq!(part("qtr", Some(iv(-13, 0, 0))).unwrap(), Some(1.0));
        assert_eq!(part("qtr", Some(iv(-11, 0, 0))).unwrap(), Some(-2.0));
        assert_eq!(part("decade", Some(iv(-120, 0, 0))).unwrap(), Some(-1.0));
        assert_eq!(part("century", Some(iv(-1200, 0, 0))).unwrap(), Some(-1.0));
        assert_eq!(part("century", Some(iv(-1199, 0, 0))).unwrap(), Some(0.0));
        assert_eq!(part("millennium", Some(iv(-12000, 0, 0))).unwrap(), Some(-1.0));
        assert_eq!(part("day", None).unwrap(), None, "NULL is NULL");
    }

    #[test]
    fn a_unit_no_interval_has_or_that_is_unknown_is_refused() {
        assert_eq!(msg(part("week", Some(iv(0, 0, 0))).unwrap_err()), "unit \"week\" not supported for type interval");
        assert_eq!(msg(part("timezone_hour", Some(iv(0, 0, 0))).unwrap_err()), "unit \"timezone_hour\" not supported for type interval");
        assert_eq!(msg(part("foo", Some(iv(0, 0, 0))).unwrap_err()), "unit \"foo\" not recognized for type interval");
        assert_eq!(msg(part("WEEK", Some(iv(0, 0, 0))).unwrap_err()), "unit \"week\" not supported for type interval", "lowercased, as Postgres says it");
        assert_eq!(msg(part("quarters", None).unwrap_err()), "unit \"quarters\" not recognized for type interval", "refused even for NULL");
    }

    /// `timestamp - timestamp`: whole days and the time left, both of the difference's sign.
    #[test]
    fn a_duration_is_a_difference_of_days_and_time() {
        let d = |us: i64| {
            let a: ArrayRef = Arc::new(DurationMicrosecondArray::from(vec![us]));
            of_duration(&a).unwrap().as_primitive::<IntervalMonthDayNanoType>().value(0)
        };
        assert_eq!(d(30 * 24 * H + 10 * H), iv(0, 30, 10 * H)); // '30 days 10:00:00'
        assert_eq!(d(24 * H + 10 * H), iv(0, 1, 10 * H)); // '1 day 10:00:00': 2001-03-01 10:00 less 2001-02-28
        assert_eq!(d(-(26 * H)), iv(0, -1, -2 * H)); // '-1 days -02:00:00': 2000-01-01 less 2000-01-02 02:00
        assert_eq!(d(0), iv(0, 0, 0));
    }

    /// A timestamp in fewer places is the nearest of them, a half away from 2000-01-01; one of no more digits is as it was.
    #[test]
    fn a_timestamp_is_rounded_to_its_places_as_postgres_rounds_it() {
        let us = |text: &str, unit: TimeUnit| cast(&(Arc::new(StringArray::from(vec![text])) as ArrayRef), &DataType::Timestamp(unit, None)).unwrap();
        for (text, places, rounded) in [
            ("2000-01-01T00:00:00.5", 0, "2000-01-01T00:00:01"),
            ("1999-12-31T23:59:59.5", 0, "1999-12-31T23:59:59"),
            ("1980-01-01T00:00:00.500001", 0, "1980-01-01T00:00:01"),
            ("1969-12-31T23:59:58.5", 0, "1969-12-31T23:59:58"),
            ("2024-01-01T10:11:12.499999", 0, "2024-01-01T10:11:12"),
            ("2024-01-01T10:11:12.55", 1, "2024-01-01T10:11:12.6"),
            ("2024-01-01T10:11:12.555", 2, "2024-01-01T10:11:12.56"),
            ("2024-01-01T10:11:12.0005", 3, "2024-01-01T10:11:12.001"),
            ("1980-01-01T00:00:00.0005", 3, "1980-01-01T00:00:00"),
            ("2024-01-01T10:11:12.555555", 5, "2024-01-01T10:11:12.55556"),
            ("2024-01-01T10:11:12.555555", 6, "2024-01-01T10:11:12.555555"),
        ] {
            for unit in [TimeUnit::Microsecond, TimeUnit::Nanosecond] {
                assert_eq!(&in_places(&us(text, unit), places).unwrap(), &us(rounded, unit), "{text} in {places}");
            }
        }
        let seconds = us("2024-01-01T10:11:12", TimeUnit::Second);
        assert_eq!(&in_places(&seconds, 3).unwrap(), &seconds);
        assert!(in_places_if_off(&us("2024-01-01T10:11:12.555", TimeUnit::Microsecond), 3).unwrap().is_none(), "on its places: no copy");
        assert!(in_places_if_off(&us("2024-01-01T10:11:12.5555", TimeUnit::Microsecond), 3).unwrap().is_some());
        assert!(in_places_if_off(&us("1980-01-01T00:00:00.5", TimeUnit::Nanosecond), 0).unwrap().is_some(), "1980 is on the grid of 2000");
    }

    /// A TIME rounds half up in its places, and what would be 24:00:00 stays the last moment of its places; a TIME on its
    /// places has no copy made (`in_places_if_off`), and a value of no digit past the places is as it was.
    #[test]
    fn a_time_is_rounded_half_up_and_never_to_midnight() {
        use datafusion::arrow::array::{Time64MicrosecondArray, Time64NanosecondArray};
        let hms = |h: i64, m: i64, s: i64, ns: i64| (h * 3600 + m * 60 + s) * 1_000_000_000 + ns;
        let nanos = |v: Vec<Option<i64>>| Arc::new(Time64NanosecondArray::from(v)) as ArrayRef;
        let micros = |v: Vec<Option<i64>>| Arc::new(Time64MicrosecondArray::from(v)) as ArrayRef;
        let got = |a: &ArrayRef, places: u32| {
            let rounded = in_places(a, places).unwrap();
            cast(&rounded, &DataType::Int64).unwrap().as_primitive::<Int64Type>().iter().collect::<Vec<_>>()
        };
        let t = nanos(vec![Some(hms(10, 11, 12, 123_500_000)), Some(hms(10, 11, 12, 999_000_000)), Some(hms(23, 59, 59, 600_000_000)), Some(hms(23, 59, 59, 400_000_000)), None, Some(hms(10, 11, 12, 555_555_555))]);
        assert_eq!(got(&t, 3), vec![Some(hms(10, 11, 12, 124_000_000)), Some(hms(10, 11, 12, 999_000_000)), Some(hms(23, 59, 59, 600_000_000)), Some(hms(23, 59, 59, 400_000_000)), None, Some(hms(10, 11, 12, 556_000_000))]);
        assert_eq!(got(&t, 0), vec![Some(hms(10, 11, 12, 0)), Some(hms(10, 11, 13, 0)), Some(hms(23, 59, 59, 0)), Some(hms(23, 59, 59, 0)), None, Some(hms(10, 11, 13, 0))], "12.5 is 13, and 23:59:59.6 is 23:59:59, not 24:00:00");
        let m = micros(vec![Some(12_500_000), Some(86_399_500_000)]);
        let rounded = cast(&in_places(&m, 0).unwrap(), &DataType::Int64).unwrap();
        assert_eq!(rounded.as_primitive::<Int64Type>().iter().collect::<Vec<_>>(), vec![Some(13_000_000), Some(86_399_000_000)]);
        assert!(in_places_if_off(&nanos(vec![Some(hms(10, 11, 12, 124_000_000)), None]), 3).unwrap().is_none());
        let on = nanos(vec![Some(hms(10, 11, 12, 124_000_000))]);
        assert!(in_places_if_off(&on, 6).unwrap().is_none(), "a TIME on its places (here 6 places, a microsecond's grid) has nothing to round");
        assert!(in_places_if_off(&nanos(vec![Some(hms(10, 11, 12, 1))]), 5).unwrap().is_some());
    }

    #[test]
    fn avg_as_postgres() {
        let avg_of = |items: &[Option<IntervalMonthDayNano>]| -> Option<IntervalMonthDayNano> {
            let mut t = Total { sum: Sum::default(), mean: true };
            t.update_batch(&[Arc::new(IntervalMonthDayNanoArray::from(items.to_vec()))]).unwrap();
            match t.evaluate().unwrap() {
                ScalarValue::IntervalMonthDayNano(v) => v,
                v => panic!("{v:?}"),
            }
        };
        assert_eq!(avg_of(&[Some(iv(1, 0, 0)), Some(iv(0, 1, 0)), Some(iv(0, 0, -12 * H))]), Some(iv(0, 10, 4 * H))); // '10 days 04:00:00'
        assert_eq!(avg_of(&[Some(iv(0, 1, 0)), Some(iv(1, 0, 0)), None]), Some(iv(0, 15, 12 * H))); // '15 days 12:00:00': NULLs left out
        assert_eq!(avg_of(&[Some(iv(1, 0, -H)), Some(iv(0, 0, 0))]), Some(iv(0, 15, -30 * M))); // '15 days -00:30:00'
        assert_eq!(avg_of(&[None]), None, "no values is NULL");
        assert_eq!(avg_of(&[]), None);
        // the sum it divides: '1 mon 2 days 03:00:00', and past a field's 32 bits it is refused
        let sum_of = |items: Vec<Option<IntervalMonthDayNano>>| {
            let mut t = Total { sum: Sum::default(), mean: false };
            t.update_batch(&[Arc::new(IntervalMonthDayNanoArray::from(items))]).and_then(|_| t.evaluate())
        };
        assert_eq!(sum_of(vec![Some(iv(1, 0, 0)), None, Some(iv(0, 2, 3 * H))]).unwrap(), ScalarValue::IntervalMonthDayNano(Some(iv(1, 2, 3 * H))));
        assert_eq!(sum_of(vec![None]).unwrap(), ScalarValue::IntervalMonthDayNano(None));
        assert_eq!(msg(sum_of(vec![Some(iv(0, i32::MAX, 0)), Some(iv(0, 1, 0))]).unwrap_err()), "interval out of range");
    }

    /// The functions as DataFusion runs them over columns: the justifications, `*` and `/` by a column (a NULL row, and a
    /// factor of NULL), and `avg`; then `*` of two scalars over three rows, which answers each row the same (a panic before).
    #[tokio::test]
    async fn the_functions_answer_in_sql() -> datafusion::common::Result<()> {
        let ctx = SessionContext::new();
        for f in functions() {
            ctx.register_udf(f);
        }
        ctx.register_udf(factor_udf("interval_mul", false));
        ctx.register_udf(factor_udf("interval_div", true));
        ctx.register_udaf(avg());
        let i: ArrayRef = Arc::new(IntervalMonthDayNanoArray::from(vec![Some(iv(1, 0, -H)), None, Some(iv(0, 0, 0))]));
        let f: ArrayRef = Arc::new(Float64Array::from(vec![Some(2.5), Some(1.0), None]));
        ctx.register_batch("t", RecordBatch::try_from_iter(vec![("i", i), ("f", f)])?)?;
        let got = ctx.sql("SELECT justify_interval(i), interval_mul(i, f), interval_div(i, f) FROM t").await?.collect().await?;
        let cell = |c: usize| -> Vec<Option<IntervalMonthDayNano>> {
            let a = got[0].column(c).as_primitive::<IntervalMonthDayNanoType>();
            (0..a.len()).map(|r| a.is_valid(r).then(|| a.value(r))).collect()
        };
        assert_eq!(cell(0), vec![Some(iv(0, 29, 23 * H)), None, Some(iv(0, 0, 0))]);
        assert_eq!(cell(1), vec![Some(iv(2, 15, -150 * M)), None, None], "a NULL factor or interval is NULL");
        assert_eq!(cell(2), vec![Some(iv(0, 12, -24 * M)), None, None]);
        once().into_iter().for_each(|f| ctx.register_udaf(f));
        let mut both = vec![];
        for tied in ["i", "CASE WHEN g = 1 THEN i END"] {
            let rows = ctx.sql(&format!("SELECT pondra_sum_once({tied}) AS s, pondra_avg_once({tied}) AS a FROM (SELECT 1 AS g, INTERVAL '1 day' AS i UNION ALL SELECT 1, INTERVAL '24 hours' UNION ALL SELECT 1, INTERVAL '2 days' UNION ALL SELECT 2, NULL) s GROUP BY g ORDER BY g")).await?.collect().await?;
            both.push(datafusion::arrow::compute::concat_batches(&rows[0].schema(), &rows)?);
        }
        for b in both {
            let of = |c: usize| b.column(c).as_primitive::<IntervalMonthDayNanoType>().iter().map(|i| i.map(span)).collect::<Vec<_>>();
            assert_eq!((of(0), of(1)), (vec![Some(span(iv(0, 3, 0))), None], vec![Some(span(iv(0, 1, 12 * H))), None]), "1 day and 24 hours count once");
        }
        let avg = ctx.sql("SELECT pondra_avg_interval(i) FROM t").await?.collect().await?;
        assert_eq!(avg[0].column(0).as_primitive::<IntervalMonthDayNanoType>().value(0), iv(0, 15, -30 * M), "'15 days -00:30:00', NULLs left out");
        let scalar = Expr::Literal(ScalarValue::IntervalMonthDayNano(Some(iv(0, 0, 37 * S))), None);
        let rows = ctx.table("t").await?.select(vec![factor_udf("interval_mul", false).call(vec![scalar, lit(3.0)]).alias("x")])?.collect().await?;
        let values: Vec<IntervalMonthDayNano> = rows.iter().flat_map(|b| b.column(0).as_primitive::<IntervalMonthDayNanoType>().values().to_vec()).collect();
        assert_eq!(values, vec![iv(0, 0, 111 * S); 3], "one answer for each row");
        Ok(())
    }
}
