//! `date_trunc(part, x)` over every moment and interval Postgres has. DataFusion's counts in nanoseconds, so it refused what
//! they don't reach (`date_trunc('month', DATE '9999-12-31')`, the usual open end, and every date before 1677), and it knows
//! no decade, century or millennium, and no interval. Here a moment is cut by its civil day in its own unit, a DATE read as
//! a TIMESTAMP(6); one with a time zone other than UTC by the zone's local time, as DataFusion cuts it. An interval's fields
//! smaller than the part go, each field for itself (a week is 7 of its days, as DuckDB has it: Postgres refuses it). A time
//! of day, and a part that isn't one of these, stay DataFusion's.
//!
//! A filter on a cut column is asked of the column itself (`asked_of`): `date_trunc('day', ts) = '2026-04-09'` is from that day's first
//! moment to before the next one's, so files, pages and batches are passed over by it, as they are by a range of `ts` written by hand.

use crate::codes::refused;
use crate::columnar;
use crate::zone_clock::{Clock, Kept};
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::{new_null_array, Array, ArrayRef, AsArray, Date32Array, PrimitiveArray};
use datafusion::arrow::datatypes::{
    ArrowTimestampType, DataType, Field, FieldRef, IntervalMonthDayNano, IntervalMonthDayNanoType, IntervalUnit, TimeUnit, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType,
};
use datafusion::common::{exec_err, plan_err, Result, ScalarValue};
use datafusion::logical_expr::interval_arithmetic::Interval;
use datafusion::logical_expr::preimage::PreimageResult;
use datafusion::logical_expr::simplify::SimplifyContext;
use datafusion::logical_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion::logical_expr::type_coercion::functions::fields_with_udf;
use datafusion::logical_expr::{ColumnarValue, Documentation, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature};
use std::sync::Arc;

const DAY: i64 = 86_400;
const NANOS: i64 = 1_000_000_000;
/// DataFusion's refusal of a unit it doesn't know, and the units it takes.
const UNSUPPORTED: &str = "Unsupported date_trunc granularity";
const PARTS: &str = "microsecond, millisecond, second, minute, hour, day, week, month, quarter, year";

/// `date_trunc` over `inner`, DataFusion's, under its names.
pub fn over(inner: Arc<ScalarUDF>) -> ScalarUDF {
    let signature = Signature::user_defined(inner.signature().volatility);
    ScalarUDF::new_from_impl(Trunc { inner, signature })
}

/// A part a moment or an interval is cut to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Part {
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

    /// `cut`, for each row of a column: the first day of a month or a longer part is worked out once for the rows of a day.
    #[inline]
    fn cut_among(self, first_days: &mut Kept, at: i64, each: i64) -> i64 {
        match self {
            Part::Months(_) | Part::Years(..) => first_days.get(at.div_euclid(DAY * each), |day| self.first_day(day)).wrapping_mul(DAY * each),
            part => part.cut(at, each),
        }
    }

    /// As long as one of this part can be, in a unit that a second has `each` of: so far on from its first moment is in the next one.
    fn longest(self, each: i64) -> Option<i64> {
        let days = match self {
            Part::Even(nanos) => return Some((nanos / (NANOS / each)).max(1)),
            Part::Day => 1,
            Part::Week => 7,
            Part::Months(n) => 31 * n,
            Part::Years(n, _) => 366 * n,
        };
        (days * DAY).checked_mul(each)
    }

    /// Whether every zone cuts to it alike: only an hour, and what is longer, is the zone's own.
    fn alike(self) -> bool { matches!(self, Part::Even(n) if n < 3_600 * NANOS) }

    /// The moments cut to what `at` is cut to by `zone`'s local time: the first of them, and the first after them. None past the range,
    /// and where the zone's clock shows one of the two twice, or never: beside it a later moment can be cut to an earlier part.
    fn around(self, at: i64, each: i64, zone: Option<&str>) -> Option<(i64, i64)> {
        use chrono::{DateTime, TimeZone};
        let next = |first: i64, each: i64| Some(self.cut(first.checked_add(self.longest(each)?)?, each));
        let Some(zone) = zone.filter(|z| !is_utc(z) && !self.alike()) else {
            let first = self.cut(at, each);
            return Some((first, next(first, each)?));
        };
        let zone: Tz = zone.parse().ok()?;
        let local = zone.from_utc_datetime(&DateTime::from_timestamp(at.div_euclid(each), 0)?.naive_utc()).naive_local();
        let first = self.cut(local.and_utc().timestamp(), 1);
        Some((shown(first, each, zone)?, shown(next(first, 1)?, each, zone)?))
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

/// The moment, in a unit that a second has `each` of, when `zone`'s clock shows `local` (in seconds): None when it does twice, or never.
fn shown(local: i64, each: i64, zone: Tz) -> Option<i64> {
    use chrono::{DateTime, TimeZone};
    zone.from_local_datetime(&DateTime::from_timestamp(local, 0)?.naive_utc()).single()?.timestamp().checked_mul(each)
}

/// The year and the month (from 1) of a day counted from 1970-01-01, in the Gregorian calendar before it was there too, a year
/// before 1 being 0 or less (Howard Hinnant's `civil_from_days`: years from a March 1st, in eras of 400).
pub(crate) fn year_and_month(day: i64) -> (i64, i64) {
    let from = day + 719_468;
    let (era, of_era) = (from.div_euclid(146_097), from.rem_euclid(146_097));
    let year = (of_era - of_era / 1_460 + of_era / 36_524 - of_era / 146_096) / 365;
    let of_year = of_era - (365 * year + year / 4 - year / 100);
    let march = (5 * of_year + 2) / 153;
    let month = if march < 10 { march + 3 } else { march - 9 };
    (year + era * 400 + i64::from(month <= 2), month)
}

/// The day, counted from 1970-01-01, that a month begins with (his `days_from_civil`).
pub(crate) fn first_of(year: i64, month: i64) -> i64 {
    let year = year - i64::from(month <= 2);
    let (era, of_era) = (year.div_euclid(400), year.rem_euclid(400));
    let of_year = (153 * ((month + 9) % 12) + 2) / 5;
    era * 146_097 + of_era * 365 + of_era / 4 - of_era / 100 + of_year - 719_468
}

/// The day that a month begins with, months counted from January of the year 0.
pub(crate) fn begins(month: i64) -> i64 { first_of(month.div_euclid(12), month.rem_euclid(12) + 1) }

/// The day so many months on from `day`, the last of its month where that is shorter (31 January and a month: 28 February).
pub fn months_on(day: i64, months: i64) -> i64 {
    let (year, month) = year_and_month(day);
    let to = year * 12 + month - 1 + months;
    begins(to) + (day - first_of(year, month)).min(begins(to + 1) - begins(to) - 1)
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

/// `cut_in_zone` for each row of a column: what the calendar and the zone's rules say is asked once for the rows that share it.
pub(crate) struct Cuts {
    part: Part,
    zone: Tz,
    clock: Clock,
    first_days: Kept,
}

impl Cuts {
    pub(crate) fn of(part: Part, zone: Tz) -> Cuts { Cuts { part, zone, clock: Clock::of(zone), first_days: Kept::new() } }

    #[inline]
    pub(crate) fn cut(&mut self, at: i64, each: i64) -> Option<i64> { self.by_clock(at, each).or_else(|| cut_in_zone(self.part, at, each, self.zone)) }

    /// None where the clock may read the part's first moment twice, or never.
    #[inline]
    fn by_clock(&mut self, at: i64, each: i64) -> Option<i64> {
        let second = at.div_euclid(each);
        let first = self.part.cut_among(&mut self.first_days, second + self.clock.at(second)?, 1);
        (first - self.clock.reading(first)?).checked_mul(each)
    }
}

/// Whether a time zone's name says UTC, whose days are as long every time.
pub fn is_utc(zone: &str) -> bool { matches!(zone, "UTC" | "utc" | "Z" | "+00:00" | "+00" | "Etc/UTC") }

/// `x`, a moment's column or an interval's, cut to `part`: a moment by the local time of `zone`, else of its own zone.
fn cut(part: Part, x: &ArrayRef, zone: Option<&str>) -> Result<ArrayRef> {
    match x.data_type().clone() {
        DataType::Timestamp(unit, own) => {
            let zone = zone.or(own.as_deref());
            match unit {
                TimeUnit::Second => moments::<TimestampSecondType>(x, part, zone),
                TimeUnit::Millisecond => moments::<TimestampMillisecondType>(x, part, zone),
                TimeUnit::Microsecond => moments::<TimestampMicrosecondType>(x, part, zone),
                TimeUnit::Nanosecond => moments::<TimestampNanosecondType>(x, part, zone),
            }
        }
        _ => Ok(Arc::new(x.as_primitive::<IntervalMonthDayNanoType>().unary::<_, IntervalMonthDayNanoType>(|i| part.cut_interval(i)))),
    }
}

fn moments<T: ArrowTimestampType>(x: &ArrayRef, part: Part, zone: Option<&str>) -> Result<ArrayRef> {
    let a = x.as_primitive::<T>();
    let each = const { per_second(T::UNIT) }; // (known as this is compiled: a division by it is a multiplication)
    let cut: PrimitiveArray<T> = match zone.filter(|z| !is_utc(z)) {
        Some(zone) if !part.alike() => {
            let mut cuts = Cuts::of(part, zone.parse()?);
            columnar::each_of(a, |at| cuts.cut(at, each).ok_or_else(|| refused("22008", "timestamp out of range")))?
        }
        _ => {
            let mut first_days = Kept::new();
            PrimitiveArray::new(a.values().iter().map(|at| part.cut_among(&mut first_days, *at, each)).collect(), a.nulls().cloned())
        }
    };
    Ok(Arc::new(cut.with_data_type(x.data_type().clone())))
}

/// How many of `unit` a second has.
const fn per_second(unit: TimeUnit) -> i64 {
    match unit {
        TimeUnit::Second => 1,
        TimeUnit::Millisecond => 1_000,
        TimeUnit::Microsecond => 1_000_000,
        TimeUnit::Nanosecond => NANOS,
    }
}

/// What a filter `f(x) = to` asks of `x` itself, where `f` cuts a moment down: from the first moment cut to what `to` is to before the
/// first after them, which `around` tells of `to` (and of how many of its unit a second has). A `to` that is no cut is no answer of `f`'s: the
/// range is empty, and lies where the next cut begins. `x` is a column, or one cast to a moment; a DATE is asked by its days.
pub fn asked_of(x: &Expr, to: &Expr, info: &SimplifyContext, around: &dyn Fn(i64, i64) -> Option<(i64, i64)>) -> Result<PreimageResult> {
    let moment = info.get_data_type(x)?;
    let column = match x {
        Expr::Cast(c) => c.expr.as_ref(),
        x => x,
    };
    let (Expr::Column(_), DataType::Timestamp(unit, zone), Some(to)) = (column, &moment, to.as_literal().filter(|to| to.data_type() == moment)) else {
        return Ok(PreimageResult::None);
    };
    let each = per_second(*unit);
    let ScalarValue::Int64(Some(to)) = to.cast_to(&DataType::Int64)? else { return Ok(PreimageResult::None) };
    let Some((first, next)) = around(to, each).filter(|(first, next)| (*first..*next).contains(&to)) else { return Ok(PreimageResult::None) };
    let (first, day) = (if to == first { first } else { next }, DAY * each);
    let dated = zone.is_none() && first % day == 0 && next % day == 0 && info.get_data_type(column)? == DataType::Date32;
    let bound = |at: i64| match dated {
        true => ScalarValue::Int32(Some((at / day) as i32)).cast_to(&DataType::Date32),
        false => ScalarValue::Int64(Some(at)).cast_to(&moment),
    };
    Ok(PreimageResult::Range { expr: if dated { column } else { x }.clone(), interval: Box::new(Interval::try_new(bound(first)?, bound(next)?)?) })
}

/// A moment's column as the days its moments are in, by its own zone's local time. (Microseconds and nanoseconds alone: every day they
/// reach is a DATE.)
pub fn days(x: &ArrayRef) -> Result<ArrayRef> {
    match x.data_type() {
        DataType::Timestamp(TimeUnit::Microsecond, zone) => days_of::<TimestampMicrosecondType>(x, zone.as_deref()),
        DataType::Timestamp(TimeUnit::Nanosecond, zone) => days_of::<TimestampNanosecondType>(x, zone.as_deref()),
        t => exec_err!("the days of {t} aren't worked out here"),
    }
}

/// Whether `days` works out a cast of a `from` to a `to`.
pub fn is_day_of(from: &DataType, to: &DataType) -> bool { matches!((from, to), (DataType::Timestamp(TimeUnit::Microsecond | TimeUnit::Nanosecond, _), DataType::Date32)) }

fn days_of<T: ArrowTimestampType>(x: &ArrayRef, zone: Option<&str>) -> Result<ArrayRef> {
    let a = x.as_primitive::<T>();
    let each = const { per_second(T::UNIT) };
    let days: Vec<i32> = match zone.filter(|z| !is_utc(z)) {
        Some(zone) => {
            let mut clock = Clock::of(zone.parse()?);
            let mut day = |at: i64| {
                let second = at.div_euclid(each);
                Some((second + clock.at(second)?).div_euclid(DAY) as i32)
            };
            let days: Vec<Option<i32>> = a.values().iter().map(|at| day(*at)).collect();
            // (a moment past the calendar's years, which end at 262142, has no local time; what lies under a NULL may be one)
            if days.contains(&None) && a.iter().flatten().any(|at| day(at).is_none()) {
                return Err(refused("22008", "timestamp out of range"));
            }
            days.into_iter().map(Option::unwrap_or_default).collect()
        }
        None => a.values().iter().map(|at| at.div_euclid(const { DAY * per_second(T::UNIT) }) as i32).collect(),
    };
    Ok(Arc::new(Date32Array::new(days.into(), a.nulls().cloned())))
}

/// What a filter `x::DATE` between the days `first` and `last` asks of `x` itself: from the first one's midnight to before the midnight after
/// the last, by the clock of `x`'s zone. None where that clock shows one of them twice, or never.
pub fn days_asked_of(x: &Expr, first: i32, last: i32, info: &SimplifyContext) -> Result<PreimageResult> {
    let moment = info.get_data_type(x)?;
    let DataType::Timestamp(unit, zone) = &moment else { return Ok(PreimageResult::None) };
    let each = per_second(*unit);
    let midnight = |day: i64| match zone.as_deref().filter(|z| !is_utc(z)) {
        Some(zone) => shown(day * DAY, each, zone.parse().ok()?),
        None => (day * DAY).checked_mul(each),
    };
    let (Some(from), Some(to)) = (midnight(first.into()), midnight(last as i64 + 1)) else { return Ok(PreimageResult::None) };
    let at = Expr::Literal(ScalarValue::Int64(Some(from)).cast_to(&moment)?, None);
    asked_of(x, &at, info, &|_, _| Some((from, to)))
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

    /// The unit, the moment and, with a third argument, the zone (text, which is not coerced further).
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        if let [_, DataType::Interval(_), _] = types {
            return plan_err!("date_trunc takes a zone for a timestamp, not for an interval");
        }
        if let [_, DataType::Interval(_)] = types {
            return Ok(vec![DataType::Utf8, INTERVAL]);
        }
        // (only the unit and the moment go on to DataFusion's coercion)
        let two = &types[..types.len().min(2)];
        let fields: Vec<FieldRef> = two.iter().map(|t| Arc::new(Field::new("", t.clone(), true))).collect();
        let mut to: Vec<DataType> = fields_with_udf(&fields, self.inner.as_ref())?.iter().map(|f| f.data_type().clone()).collect();
        // (a DATE, and a text, as DataFusion's nanoseconds would not hold them)
        if let ([_, from], [_, DataType::Timestamp(unit, _)]) = (two, &mut to[..]) {
            if !matches!(from, DataType::Timestamp(..) | DataType::Null) {
                *unit = TimeUnit::Microsecond;
            }
        }
        if types.len() == 3 {
            to.push(DataType::Utf8);
        }
        Ok(to)
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> { exec_err!("date_trunc's type is its moment's") }

    /// Nullable where the unit, the moment or the zone may be NULL.
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let nullable = args.arg_fields.iter().any(|f| f.is_nullable());
        let two = ReturnFieldArgs {
            arg_fields: &args.arg_fields[..args.arg_fields.len().min(2)],
            scalar_arguments: &args.scalar_arguments[..args.scalar_arguments.len().min(2)],
        };
        let interval = two.arg_fields.get(1).is_some_and(|f| f.data_type() == &INTERVAL);
        if interval {
            return Ok(Arc::new(Field::new(self.name(), INTERVAL, nullable)));
        }
        let field = self.inner.return_field_from_args(two)?;
        Ok(Arc::new(field.as_ref().clone().with_nullable(field.is_nullable() || nullable)))
    }

    /// The unit as a literal is cut by it. A unit that is a column is worked out by each text of it (`columnar::by_text`),
    /// a NULL unit is a NULL answer, and a unit it doesn't know is refused as DataFusion refuses a literal's.
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if !matches!(args.args.get(1).map(|x| x.data_type()), Some(DataType::Timestamp(..) | INTERVAL)) {
            return self.inner.invoke_with_args(args);
        }
        // (the zone: None for two arguments, a NULL one answers NULL, else one zone's name, which must be one)
        let zone = match args.args.get(2) {
            None => None,
            Some(ColumnarValue::Scalar(z)) => Some(z.try_as_str().flatten().map(str::to_string)),
            Some(ColumnarValue::Array(_)) => return Err(refused("0A000", "date_trunc's zone is one text here, not a column: write it as a literal")),
        };
        let zone = match zone {
            Some(None) => return columnar::answered(args, |a| Ok(new_null_array(a.return_field.data_type(), a.number_rows))),
            Some(Some(z)) => {
                if !is_utc(&z) {
                    z.parse::<Tz>().map_err(|_| refused("22023", format!("time zone \"{z}\" not recognized")))?;
                }
                Some(z)
            }
            None => None,
        };
        let unit = match &args.args[0] {
            ColumnarValue::Array(units) => {
                let moments = args.args[1].to_array(args.number_rows)?;
                let to = args.return_field.data_type().clone();
                return columnar::by_text(units, &moments, &to, &mut |unit: &str, m: &ArrayRef| {
                    let Some(part) = Part::of(unit) else { return exec_err!("{UNSUPPORTED}: '{unit}'. Supported values are: {PARTS}") };
                    cut(part, m, zone.as_deref())
                })
                .map(ColumnarValue::Array);
            }
            ColumnarValue::Scalar(unit) => unit,
        };
        if unit.is_null() {
            return columnar::answered(args, |a| Ok(new_null_array(a.return_field.data_type(), a.number_rows)));
        }
        let Some(part) = unit.try_as_str().flatten().and_then(Part::of) else {
            return self.inner.invoke_with_args(args);
        };
        columnar::answered(args, |a| {
            let x = a.args[1].to_array(a.number_rows)?;
            cut(part, &x, zone.as_deref())
        })
    }

    /// In its moment's order, for one part. (Not in its interval's: 31 days come after a month, and hold none.)
    fn output_ordering(&self, input: &[ExprProperties]) -> Result<SortProperties> {
        match input {
            [part, x] if part.sort_properties == SortProperties::Singleton && x.range.data_type() != INTERVAL => Ok(x.sort_properties),
            _ => Ok(SortProperties::Unordered),
        }
    }

    fn preimage(&self, args: &[Expr], to: &Expr, info: &SimplifyContext) -> Result<PreimageResult> {
        let text = |e: &Expr| e.as_literal().and_then(|v| v.try_as_str().flatten().map(str::to_string));
        let (part, x, zone) = match args {
            [part, x] => (part, x, None),
            [part, x, zone] => match text(zone) {
                Some(zone) => (part, x, Some(zone)),
                None => return Ok(PreimageResult::None),
            },
            _ => return Ok(PreimageResult::None),
        };
        let own = match info.get_data_type(x)? {
            DataType::Timestamp(_, zone) => zone,
            _ => None,
        };
        match text(part).and_then(|p| Part::of(&p)) {
            Some(part) => asked_of(x, to, info, &|at, each| part.around(at, each, zone.as_deref().or(own.as_deref()))),
            None => Ok(PreimageResult::None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int64Array, StringArray, TimestampMicrosecondArray};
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
        // (moments from 1680 to 2260, in every unit and in a few zones, one of them with skipped and doubled hours)
        let seconds: Vec<i64> = (0..4_000i64).map(|i| (i * 7_919 * 1_000_003) % 18_000_000_000 - 9_000_000_000 + i).collect();
        for unit in [TimeUnit::Second, TimeUnit::Millisecond, TimeUnit::Microsecond, TimeUnit::Nanosecond] {
            let each = match unit { TimeUnit::Second => 1, TimeUnit::Millisecond => 1_000, TimeUnit::Microsecond => 1_000_000, TimeUnit::Nanosecond => NANOS };
            let counts: ArrayRef = Arc::new(seconds.iter().map(|s| (s % 7 != 0).then(|| s * each + s.rem_euclid(each))).collect::<Int64Array>());
            for zone in [None, Some("+00:00"), Some("America/New_York"), Some("Asia/Kathmandu"), Some("+05:30")] {
                let x = cast(&counts, &DataType::Timestamp(unit, zone.map(Arc::from))).unwrap();
                for part in PARTS {
                    let theirs = call(&datafusion::functions::datetime::date_trunc(), part, x.clone()).unwrap();
                    assert_eq!(&call(&ours(), part, x.clone()).unwrap(), &theirs, "{part} of {:?}", x.data_type());
                }
            }
        }
    }

    /// A moment's day is the one Arrow's cast gives, in every zone, NULLs too.
    #[test]
    fn a_moments_day_is_its_zones() {
        let seconds: Vec<i64> = (0..40_000i64).map(|i| (i * 7_919 * 1_000_003) % 9_000_000_000 - 4_000_000_000 + i).chain((0..4_000).map(|i| 1_162_000_000 + i * 60)).collect();
        for (unit, each) in [(TimeUnit::Microsecond, 1_000_000), (TimeUnit::Nanosecond, NANOS)] {
            let counts: ArrayRef = Arc::new(seconds.iter().map(|s| (s % 7 != 0).then(|| s * each + s.rem_euclid(each))).collect::<Int64Array>());
            for zone in [None, Some("UTC"), Some("America/New_York"), Some("America/St_Johns"), Some("Pacific/Apia"), Some("Australia/Lord_Howe"), Some("-03:30")] {
                let x = cast(&counts, &DataType::Timestamp(unit, zone.map(Arc::from))).unwrap();
                assert!(is_day_of(x.data_type(), &DataType::Date32));
                assert_eq!(&days(&x).unwrap(), &cast(&x, &DataType::Date32).unwrap(), "{:?}", x.data_type());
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

    /// The moments `around` gives are those cut alike, and all before them are cut to less, in every unit and beside a zone's changes: New
    /// York's at 02:00, St. John's at a minute past midnight (to 2011), which puts a day's first minute before its evening again.
    #[test]
    fn what_is_cut_alike_lies_together() {
        let mut found = 0;
        for (unit, each) in [(TimeUnit::Second, 1), (TimeUnit::Millisecond, 1_000), (TimeUnit::Microsecond, 1_000_000), (TimeUnit::Nanosecond, NANOS)] {
            for zone in [None, Some("+00:00"), Some("America/New_York"), Some("+05:30"), Some("America/St_Johns"), Some("Asia/Samarkand")] {
                // (from 2005 to 2008, 7 hours and some minutes apart, and beside St. John's change of 2006-10-29 02:31 UTC minute by minute)
                let near = 1_162_089_060i64;
                let seconds: Vec<i64> = (0..4_000i64).map(|i| 1_104_537_600 + i * 25_261).chain((-400..400).map(|i| near + i * 60 - 1)).chain((-400..400).map(|i| near + i * 60)).collect();
                let counts: ArrayRef = Arc::new(seconds.iter().map(|s| s * each).collect::<Int64Array>());
                let x = cast(&counts, &DataType::Timestamp(unit, zone.map(Arc::from))).unwrap();
                for name in ["second", "hour", "day", "week", "month", "quarter", "year", "decade"] {
                    let cut = cast(&call(&ours(), name, x.clone()).unwrap(), &DataType::Int64).unwrap();
                    let cut = cut.as_any().downcast_ref::<Int64Array>().unwrap();
                    for i in (0..seconds.len()).step_by(61) {
                        let Some((first, next)) = Part::of(name).unwrap().around(seconds[i] * each, each, zone) else { continue };
                        found += 1;
                        assert_eq!(first, cut.value(i), "{name} of {} in {zone:?}", seconds[i]);
                        for (s, c) in seconds.iter().zip(cut.values()) {
                            assert_eq!((first..next).contains(&(s * each)), *c == first, "{name} of {} in {zone:?}, and of {s}", seconds[i]);
                            assert_eq!(s * each < first, *c < first, "{name} of {} in {zone:?}, and of {s}", seconds[i]);
                        }
                    }
                }
            }
        }
        assert!(found > 15_000, "{found} of them"); // (all but those beside a change)
        assert_eq!(Part::Day.around(1_162_089_060 - 3_600, 1, Some("America/St_Johns")), None, "a day whose first minute comes twice");
        assert_eq!(Part::Years(1_000, 1).around(0, NANOS, None), None, "a millennium of nanoseconds");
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

    /// `f` called on `args` over `rows` rows, its answer as a column.
    fn invoke(f: &ScalarUDF, args: Vec<ColumnarValue>, rows: usize) -> Result<ArrayRef> {
        let fields: Vec<FieldRef> = args.iter().map(|a| Arc::new(Field::new("a", a.data_type(), true))).collect();
        let scalars: Vec<Option<&ScalarValue>> = args.iter().map(|a| match a { ColumnarValue::Scalar(s) => Some(s), _ => None }).collect();
        let return_field = f.return_field_from_args(ReturnFieldArgs { arg_fields: &fields, scalar_arguments: &scalars })?;
        let args = ScalarFunctionArgs { args, arg_fields: fields, number_rows: rows, return_field, config_options: Default::default() };
        f.invoke_with_args(args)?.into_array(rows)
    }

    /// Microseconds since 1970 of a UTC wall clock.
    fn utc_us(y: i64, m: i64, d: i64, h: i64, mi: i64, s: i64) -> i64 { ((first_of(y, m) + d - 1) * DAY + h * 3_600 + mi * 60 + s) * 1_000_000 }

    #[test]
    fn a_zone_cuts_by_its_local_time_on_both_sides_of_the_change() {
        // (Postgres 16, date_trunc with the zone; New York's autumn change is at 06:00 UTC and its spring one at 07:00)
        let cases = [
            ("hour", utc_us(2020, 11, 1, 5, 30, 0), "America/New_York", utc_us(2020, 11, 1, 5, 0, 0)),
            ("hour", utc_us(2020, 11, 1, 6, 30, 0), "America/New_York", utc_us(2020, 11, 1, 6, 0, 0)),
            ("hour", utc_us(2021, 3, 14, 7, 30, 0), "America/New_York", utc_us(2021, 3, 14, 7, 0, 0)),
            ("hour", utc_us(2021, 3, 14, 6, 30, 0), "America/New_York", utc_us(2021, 3, 14, 6, 0, 0)),
            ("day", utc_us(2021, 3, 14, 12, 0, 0), "America/New_York", utc_us(2021, 3, 14, 5, 0, 0)),
            ("day", utc_us(2021, 8, 15, 0, 30, 0), "Asia/Kolkata", utc_us(2021, 8, 14, 18, 30, 0)),
        ];
        for (part, at, zone, want) in cases {
            let moment: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![at]).with_timezone("+00:00"));
            let args = vec![ColumnarValue::Scalar(ScalarValue::from(part)), ColumnarValue::Array(moment), ColumnarValue::Scalar(ScalarValue::from(zone))];
            let got = invoke(&ours(), args, 1).unwrap();
            let want: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![want]).with_timezone("+00:00"));
            assert_eq!(&got, &want, "{part} of {at} in {zone}");
        }
        let moment: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![utc_us(2021, 8, 15, 0, 30, 0)]).with_timezone("+00:00"));
        let null_zone = vec![ColumnarValue::Scalar(ScalarValue::from("day")), ColumnarValue::Array(moment.clone()), ColumnarValue::Scalar(ScalarValue::Utf8(None))];
        assert_eq!(invoke(&ours(), null_zone, 1).unwrap().null_count(), 1, "a NULL zone is a NULL answer");
        let zone_column = vec![ColumnarValue::Scalar(ScalarValue::from("day")), ColumnarValue::Array(moment.clone()), ColumnarValue::Array(Arc::new(StringArray::from(vec!["UTC"])))];
        assert!(invoke(&ours(), zone_column, 1).is_err(), "a zone that is a column is refused");
        let nowhere = vec![ColumnarValue::Scalar(ScalarValue::from("day")), ColumnarValue::Array(moment), ColumnarValue::Scalar(ScalarValue::from("nowhere"))];
        assert!(invoke(&ours(), nowhere, 1).is_err(), "a zone that is no zone is refused");
    }

    #[test]
    fn a_column_of_units_cuts_each_row_by_its_own_unit() {
        // (Postgres 16, 2021-08-15 13:45:30.5 cut by each unit: the day, the hour, the month, a NULL unit, the hour again)
        let units: ArrayRef = Arc::new(StringArray::from(vec![Some("day"), Some("hour"), Some("MONTH"), None, Some("hour")]));
        let moment = ColumnarValue::Scalar(ScalarValue::TimestampMicrosecond(Some(utc_us(2021, 8, 15, 13, 45, 30) + 500_000), None));
        let got = invoke(&ours(), vec![ColumnarValue::Array(units), moment], 5).unwrap();
        let want: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![
            Some(utc_us(2021, 8, 15, 0, 0, 0)),
            Some(utc_us(2021, 8, 15, 13, 0, 0)),
            Some(utc_us(2021, 8, 1, 0, 0, 0)),
            None,
            Some(utc_us(2021, 8, 15, 13, 0, 0)),
        ]));
        assert_eq!(&got, &want);
        // (a column of units cuts a TIMESTAMPTZ by its own zone, as one unit does)
        let units: ArrayRef = Arc::new(StringArray::from(vec!["day"]));
        let moment: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![utc_us(2021, 8, 15, 0, 30, 0)]).with_timezone("America/New_York"));
        let want: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![utc_us(2021, 8, 14, 4, 0, 0)]).with_timezone("America/New_York"));
        assert_eq!(&invoke(&ours(), vec![ColumnarValue::Array(units), ColumnarValue::Array(moment)], 1).unwrap(), &want);
        let unknown: ArrayRef = Arc::new(StringArray::from(vec!["fortnight"]));
        let moment = ColumnarValue::Scalar(ScalarValue::TimestampMicrosecond(Some(0), None));
        assert!(invoke(&ours(), vec![ColumnarValue::Array(unknown), moment], 1).is_err(), "a unit it doesn't know is refused");
    }
}
