//! DuckDB's date parts (`year(d)`, `week(ts)`, `millisecond(t)`, `era(d)`), each a BIGINT, and the functions around them that
//! DataFusion doesn't have: `make_timestamp_ms` and `make_timestamp_ns`, `to_quarters`, a day's number (`julian`), a zone's
//! offset (`timezone`) and Postgres's `(a, b) OVERLAPS (c, d)` (`Overlaps`).

use chrono::{Datelike, Offset, TimeZone};
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Date32Array, Int64Array, IntervalMonthDayNanoArray, Time64MicrosecondArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::compute::kernels::temporal::{date_part, DatePart};
use datafusion::arrow::datatypes::{DataType, Date32Type, Field, FieldRef, Float64Type, Int32Type, Int64Type, IntervalMonthDayNano, IntervalMonthDayNanoType, IntervalUnit, Time64MicrosecondType, TimeUnit, TimestampMicrosecondType};
use datafusion::common::{exec_err, plan_err, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::preimage::PreimageResult;
use datafusion::logical_expr::simplify::SimplifyContext;
use datafusion::logical_expr::{lit, ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature, Volatility};
use datafusion::prelude::SessionContext;
use pondra_base::columnar;
use pondra_base::date_trunc::is_utc;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

/// The functions that read one part of a moment, by name: `year(x)`, `century(x)`, `julian(x)`, `timezone_hour(x)`.
fn parts() -> Vec<ScalarUDF> {
    let sig = || Signature::any(1, Volatility::Immutable);
    let parts: [(&'static str, Option<DatePart>); 13] = [
        ("year", Some(DatePart::Year)), ("month", Some(DatePart::Month)), ("day", Some(DatePart::Day)), ("quarter", Some(DatePart::Quarter)),
        ("week", Some(DatePart::Week)), ("isoyear", Some(DatePart::YearISO)), ("millisecond", Some(DatePart::Millisecond)),
        ("microsecond", Some(DatePart::Microsecond)), ("nanosecond", Some(DatePart::Nanosecond)), ("era", None),
        ("hour", Some(DatePart::Hour)), ("minute", Some(DatePart::Minute)), ("second", Some(DatePart::Second)),
    ];
    let years = [("decade", 10), ("century", 100), ("millennium", 1000)];
    let zones: [(&'static str, fn(i64) -> i64); 3] = [("timezone", |s| s), ("timezone_hour", |s| s / 3600), ("timezone_minute", |s| s / 60 % 60)];
    parts.map(|(name, part)| ScalarUDF::new_from_impl(Part { name, part, years: 1, signature: sig() })).into_iter()
        .chain(years.map(|(name, years)| ScalarUDF::new_from_impl(Part { name, part: Some(DatePart::Year), years, signature: sig() })))
        .chain(zones.map(|(name, of)| ScalarUDF::new_from_impl(Zone { name, of, signature: sig() })))
        .chain([ScalarUDF::new_from_impl(Julian(sig()))])
        .collect()
}

/// Registers the date parts and the functions around them in `ctx`.
pub fn register(ctx: &SessionContext) {
    let sig = || Signature::any(1, Volatility::Immutable);
    for part in parts() {
        ctx.register_udf(part);
    }
    for (name, ns) in [("make_timestamp_ms", false), ("make_timestamp_ns", true)] {
        ctx.register_udf(ScalarUDF::new_from_impl(Make { name, ns, signature: sig() }));
    }
    ctx.register_udf(ScalarUDF::new_from_impl(Quarters(sig())));
    ctx.register_udf(SECONDS.as_ref().clone());
    ctx.register_udf(ScalarUDF::new_from_impl(PartBy(Signature::user_defined(Volatility::Immutable))));
    ctx.register_udf(ScalarUDF::new_from_impl(MakeDate(Signature::one_of(vec![TypeSignature::Any(1), TypeSignature::Any(3)], Volatility::Immutable))));
    ctx.register_udf(ScalarUDF::new_from_impl(MakeTime(Signature::any(3, Volatility::Immutable))));
    ctx.register_udf(ScalarUDF::new_from_impl(LastDay(sig())));
    for (name, unit_ns) in [("epoch_us", 1_000), ("epoch_ns", 1)] {
        ctx.register_udf(ScalarUDF::new_from_impl(Epoch { name, unit_ns, signature: sig() }));
    }
    for (name, finite) in [("isfinite", true), ("isinf", false)] {
        ctx.register_udf(ScalarUDF::new_from_impl(Finite { name, finite, signature: sig() }));
    }
    ctx.register_udf(ScalarUDF::new_from_impl(Overlaps(Signature::user_defined(Volatility::Immutable))));
}

/// DuckDB's date part `name` of a date, a timestamp or an interval (a time for the sub-second parts), a BIGINT. `part` is None
/// for `era`, which the kernel doesn't have: 1 for a year after 0, else 0. The kernel's milliseconds, microseconds and
/// nanoseconds of a timestamp or a time count within the second, where DuckDB's count the seconds too. `years` is 10, 100
/// or 1000 for `decade`, `century` and `millennium`: an interval's whole years over it, and a date's decade its year over
/// 10; a date's century and millennium count from year 1 (2000 is in the 20th century, 2001 the 21st), and before it
/// down from -1 (year 0, 1 BC, is in century -1), as DuckDB's do.
#[derive(Debug, PartialEq, Eq)]
struct Part {
    name: &'static str,
    part: Option<DatePart>,
    years: i64,
    signature: Signature,
}

impl Hash for Part {
    fn hash<H: Hasher>(&self, state: &mut H) { self.name.hash(state) }
}

impl ScalarUDFImpl for Part {
    fn name(&self) -> &str { self.name }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        let [t] = args else { return plan_err!("{} takes one value", self.name) };
        let sub = matches!(self.part, Some(DatePart::Millisecond | DatePart::Microsecond | DatePart::Nanosecond));
        let time = sub || matches!(self.part, Some(DatePart::Hour | DatePart::Minute | DatePart::Second));
        let interval = !matches!(self.part, None | Some(DatePart::Week | DatePart::YearISO));
        let ok = match t {
            DataType::Date32 | DataType::Date64 | DataType::Timestamp(..) | DataType::Null => true,
            DataType::Interval(_) => interval,
            DataType::Time64(_) => time,
            _ => false,
        };
        if ok {
            return Ok(DataType::Int64);
        }
        let takes = match (interval, time) {
            (true, true) => "a date, a time, a timestamp or an interval",
            (true, false) => "a date, a timestamp or an interval",
            _ => "a date or a timestamp",
        };
        Err(crate::codes::refused("42883", format!("{} takes {takes}, not {t}", self.name)))
    }
    /// `year(x) = 2026`, asked of `x` itself as `extract(year FROM x)` is.
    fn preimage(&self, args: &[Expr], to: &Expr, info: &SimplifyContext) -> Result<PreimageResult> {
        match (self.name, args, to.as_literal()) {
            ("year", [x], Some(ScalarValue::Int64(Some(y)))) if i32::try_from(*y).is_ok() => SECONDS.preimage(&[lit("year"), x.clone()], &lit(*y as i32), info),
            _ => Ok(PreimageResult::None),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        columnar::answered(args, |args| {
            let [x] = &args.args[..] else { return exec_err!("{} takes one value", self.name) };
            let array = x.to_array(args.number_rows)?;
            let kernel = |p: DatePart| -> Result<Int64Array> { Ok(date_part(&array, p)?.as_primitive::<Int32Type>().unary::<_, Int64Type>(i64::from)) };
            let out: Int64Array = match (self.part, array.data_type()) {
                (_, DataType::Null) => Int64Array::new_null(array.len()),
                (None, _) => kernel(DatePart::Year)?.unary(|y| (y > 0) as i64),
                (Some(DatePart::Year), t) if self.years > 1 => {
                    let (per, counted) = (self.years, self.years > 10 && !matches!(t, DataType::Interval(_)));
                    kernel(DatePart::Year)?.unary(|y| match (counted, y > 0) {
                        (false, _) => y / per,
                        (true, true) => (y - 1) / per + 1,
                        (true, false) => y / per - 1,
                    })
                }
                // An interval's quarter is its months' quarter, 14 months being two months into a year.
                (Some(DatePart::Quarter), DataType::Interval(_)) => kernel(DatePart::Month)?.unary(|m| m / 3 + 1),
                (Some(p @ (DatePart::Millisecond | DatePart::Microsecond | DatePart::Nanosecond)), DataType::Timestamp(..) | DataType::Time64(_)) => {
                    let scale = match p {
                        DatePart::Millisecond => 1_000,
                        DatePart::Microsecond => 1_000_000,
                        _ => 1_000_000_000,
                    };
                    let (sub, secs) = (kernel(p)?, kernel(DatePart::Second)?);
                    sub.iter().zip(secs.iter()).map(|(s, w)| s.zip(w).map(|(s, w)| s + w * scale)).collect()
                }
                // (the kernel's nanoseconds within the minute are an i32, which two seconds overflow: read from the interval here)
                (Some(DatePart::Nanosecond), DataType::Interval(_)) => cast(&array, &DataType::Interval(IntervalUnit::MonthDayNano))?
                    .as_primitive::<IntervalMonthDayNanoType>()
                    .unary::<_, Int64Type>(|d| d.nanoseconds % 60_000_000_000),
                (Some(p), _) => kernel(p)?,
            };
            Ok(Arc::new(out))
        })
    }
}

/// `make_timestamp_ms(n)` and `make_timestamp_ns(n)`: the TIMESTAMP n milliseconds or nanoseconds after 1970.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Make {
    name: &'static str,
    ns: bool,
    signature: Signature,
}

impl ScalarUDFImpl for Make {
    fn name(&self) -> &str { self.name }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        match args {
            [t] if t.is_integer() || t.is_null() => Ok(DataType::Timestamp(if self.ns { TimeUnit::Nanosecond } else { TimeUnit::Microsecond }, None)),
            [t] => plan_err!("{} takes a whole number, not {t}", self.name),
            _ => plan_err!("{} takes one value", self.name),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        columnar::answered(args, |args| {
            let [n] = &args.args[..] else { return exec_err!("{} takes one value", self.name) };
            let unit = if self.ns { TimeUnit::Nanosecond } else { TimeUnit::Millisecond };
            Ok(n.cast_to(&DataType::Int64, None)?.cast_to(&DataType::Timestamp(unit, None), None)?.cast_to(args.return_field.data_type(), None)?.into_array(args.number_rows)?)
        })
    }
}

/// `to_quarters(n)`: an INTERVAL of 3n months.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Quarters(Signature);

impl ScalarUDFImpl for Quarters {
    fn name(&self) -> &str { "to_quarters" }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        match args {
            [t] if t.is_integer() || t.is_null() => Ok(DataType::Interval(IntervalUnit::MonthDayNano)),
            _ => plan_err!("to_quarters takes a whole number of quarters"),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        columnar::answered(args, |args| {
            let [n] = &args.args[..] else { return exec_err!("to_quarters takes one value") };
            let quarters = n.cast_to(&DataType::Int64, None)?.to_array(args.number_rows)?;
            // A count of quarters whose months don't fit an interval is out of range (22008), as DuckDB refuses it.
            let out: IntervalMonthDayNanoArray = quarters.as_primitive::<Int64Type>().try_unary(|n: i64| -> Result<IntervalMonthDayNano> {
                let months = n.checked_mul(3).and_then(|m| i32::try_from(m).ok());
                let Some(months) = months else { return Err(crate::codes::refused("22008", format!("to_quarters: {n} quarters are out of range"))) };
                Ok(IntervalMonthDayNano { months, days: 0, nanoseconds: 0 })
            })?;
            Ok(Arc::new(out))
        })
    }
}

/// `julian(x)`: the Julian day of a date or a timestamp with the day's fraction, a DOUBLE, as Postgres's `extract(julian …)` and
/// DuckDB have it: 2440588.25 at 06:00 on 1970-01-01.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Julian(Signature);

impl ScalarUDFImpl for Julian {
    fn name(&self) -> &str { "julian" }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        match args {
            [t] if t.is_null() || t.is_string() || matches!(t, DataType::Date32 | DataType::Date64 | DataType::Timestamp(..)) => Ok(DataType::Float64),
            [t] => Err(crate::codes::refused("42883", format!("julian takes a date or a timestamp, not {t}"))),
            _ => plan_err!("julian takes one value"),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        columnar::answered(args, |args| {
            let us = cast(&args.args[0].to_array(args.number_rows)?, &DataType::Timestamp(TimeUnit::Microsecond, None))?;
            Ok(Arc::new(us.as_primitive::<TimestampMicrosecondType>().unary::<_, Float64Type>(|us| us as f64 / 86_400_000_000.0 + 2_440_588.0)))
        })
    }
}

/// `(a, b) OVERLAPS (c, d)`, which `friendly` writes as `pondra_overlaps(a, b, c, d)`: whether two spans of time share a
/// moment, each from the earlier of its two ends up to the later, or a start and an interval. Postgres's rules: two spans
/// that only touch don't, two that start together do, and an end that is NULL is unknown where the answer hangs on it.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Overlaps(Signature);

impl Overlaps {
    /// Times of day with an interval's hours, minutes and seconds added, past midnight from 00:00 again, as Postgres adds them
    /// (its days and months say nothing of a time of day).
    fn later(start: &ArrayRef, length: &ArrayRef) -> ArrayRef {
        const DAY: i64 = 86_400_000_000;
        let (start, length) = (start.as_primitive::<Time64MicrosecondType>(), length.as_primitive::<IntervalMonthDayNanoType>());
        Arc::new(start.iter().zip(length).map(|(s, l)| Some((s? + l?.nanoseconds / 1000 % DAY).rem_euclid(DAY))).collect::<Time64MicrosecondArray>())
    }

    /// Whether the spans overlap, None where that isn't known.
    fn overlap(a: [Option<i64>; 2], b: [Option<i64>; 2]) -> Option<bool> {
        // (a span's start, the end it has where the other is NULL, and its end)
        let span = |[x, y]: [Option<i64>; 2]| Some(match (x, y) { (Some(x), Some(y)) => (x.min(y), Some(x.max(y))), (x, y) => (x.or(y)?, None) });
        let (first, second) = (span(a)?, span(b)?);
        let (first, second) = if first.0 <= second.0 { (first, second) } else { (second, first) };
        match first.0 == second.0 {
            true => first.1.and(second.1).map(|_| true),
            false if second.0 < first.1? => Some(true),
            false => second.1.map(|_| false),
        }
    }
}

impl ScalarUDFImpl for Overlaps {
    fn name(&self) -> &str { "pondra_overlaps" }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::Boolean) }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let [_, b, _, d] = types else { return plan_err!("(start, end) OVERLAPS (start, end) takes two pairs") };
        let length = |t: &DataType| matches!(t, DataType::Interval(_));
        let ends: Vec<DataType> = types.iter().enumerate().filter(|(i, t)| i % 2 == 0 || !length(t)).map(|(_, t)| if t.is_string() { DataType::Null } else { t.clone() }).collect();
        let one = match datafusion::logical_expr::type_coercion::binary::type_union_resolution(&ends) {
            Some(DataType::Date32 | DataType::Date64 | DataType::Timestamp(..) | DataType::Null) => DataType::Timestamp(TimeUnit::Microsecond, None),
            Some(DataType::Time32(_) | DataType::Time64(_)) => DataType::Time64(TimeUnit::Microsecond),
            _ => return Err(crate::codes::refused("42883", format!("(start, end) OVERLAPS (start, end) takes dates, times or timestamps, or a start and an interval, not {}", types.iter().map(crate::answer::type_name).collect::<Vec<_>>().join(", ")))),
        };
        let end = |t: &DataType| if length(t) { DataType::Interval(IntervalUnit::MonthDayNano) } else { one.clone() };
        Ok(vec![one.clone(), end(b), one.clone(), end(d)])
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        columnar::answered(args, |args| {
            let [a, b, c, d]: [ArrayRef; 4] = args.args.iter().map(|x| x.to_array(args.number_rows)).collect::<Result<Vec<_>>>()?.try_into().map_err(|_| datafusion::common::internal_datafusion_err!("pondra_overlaps takes four values"))?;
            let end = |start: &ArrayRef, end: ArrayRef| match (start.data_type(), end.data_type()) {
                (DataType::Time64(_), DataType::Interval(_)) => Ok(Self::later(start, &end)),
                (_, DataType::Interval(_)) => datafusion::arrow::compute::kernels::numeric::add(start, &end),
                _ => Ok(end),
            };
            let whole = |x: &ArrayRef| Ok::<_, DataFusionError>(cast(x, &DataType::Int64)?.as_primitive::<Int64Type>().clone());
            let (b, d) = (end(&a, b)?, end(&c, d)?);
            let [a, b, c, d] = [whole(&a)?, whole(&b)?, whole(&c)?, whole(&d)?];
            let at = |x: &Int64Array, i: usize| x.is_valid(i).then(|| x.value(i));
            Ok(Arc::new((0..args.number_rows).map(|i| Self::overlap([at(&a, i), at(&b, i)], [at(&c, i), at(&d, i)])).collect::<datafusion::arrow::array::BooleanArray>()))
        })
    }
}

/// `timezone(t)`, `timezone_hour(t)` and `timezone_minute(t)`: the offset of t's zone at t's instant, in seconds, in whole
/// hours or as the minutes past the hour (`of` takes the seconds). A TIMESTAMP without a zone is in UTC, so 0.
#[derive(Debug)]
struct Zone {
    name: &'static str,
    of: fn(i64) -> i64,
    signature: Signature,
}

// (alike by name: each name has its own `of`, and a function's address tells nothing, the same one at two or two at one)
impl PartialEq for Zone {
    fn eq(&self, other: &Self) -> bool { self.name == other.name && self.signature == other.signature }
}

impl Eq for Zone {}

impl std::hash::Hash for Zone {
    fn hash<H: std::hash::Hasher>(&self, h: &mut H) {
        self.name.hash(h);
        self.signature.hash(h);
    }
}

impl ScalarUDFImpl for Zone {
    fn name(&self) -> &str { self.name }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        match args {
            [DataType::Timestamp(..) | DataType::Time64(_) | DataType::Null] => Ok(DataType::Int64),
            [t] => Err(crate::codes::refused("42883", format!("{} takes a timestamp, not {t}", self.name))),
            _ => plan_err!("{} takes one value", self.name),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        columnar::answered(args, |args| {
            let [x] = &args.args[..] else { return exec_err!("{} takes one value", self.name) };
            let array = x.to_array(args.number_rows)?;
            // (a TIME has no zone: its offset is 0, as a TIMESTAMP without one is)
            if matches!(array.data_type(), DataType::Time64(_)) {
                return Ok(Arc::new(Int64Array::new(vec![0i64; array.len()].into(), array.nulls().cloned())));
            }
            let zone = match array.data_type() {
                DataType::Timestamp(_, Some(z)) => Some(z.parse::<Tz>()?),
                _ => None,
            };
            let of = self.of;
            let us = cast(&array, &DataType::Timestamp(TimeUnit::Microsecond, None))?;
            let out: Int64Array = us.as_primitive::<TimestampMicrosecondType>().unary_opt::<_, Int64Type>(|us| {
                let secs = match &zone {
                    Some(z) => z.offset_from_utc_datetime(&chrono::DateTime::from_timestamp_micros(us)?.naive_utc()).fix().local_minus_utc() as i64,
                    None => 0,
                };
                Some(of(secs))
            });
            Ok(Arc::new(out))
        })
    }
}

/// `make_date(n)`: the DATE n days after 1970-01-01. Three parts (`make_date(y, m, d)`) are DataFusion's, which this keeps,
/// and so is DuckDB's struct of them, `make_date({'year': 2024, 'month': 11, 'day': 14})`: a NULL struct is a NULL.
#[derive(Debug, PartialEq, Eq, Hash)]
struct MakeDate(Signature);

impl ScalarUDFImpl for MakeDate {
    fn name(&self) -> &str { "make_date" }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> { Ok(DataType::Date32) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() == 3 {
            return a_date(args);
        }
        columnar::answered(args, |args| {
            let [n] = &args.args[..] else { return exec_err!("make_date takes one or three values") };
            if let DataType::Struct(_) = n.data_type() {
                let rows = args.number_rows;
                let whole = n.to_array(rows)?;
                let gone = datafusion::arrow::compute::is_null(&whole)?;
                let parts = ["year", "month", "day"].map(|name| {
                    let part = whole.as_struct().column_by_name(name).ok_or_else(|| DataFusionError::Execution(format!("make_date's struct has the fields year, month and day, not {}", n.data_type())))?;
                    Ok(ColumnarValue::Array(datafusion::arrow::compute::nullif(&cast(part, &DataType::Int64)?, &gone)?))
                });
                let args = ScalarFunctionArgs { args: parts.into_iter().collect::<Result<Vec<_>>>()?, ..args };
                let out = a_date(args)?;
                return Ok(out.into_array(rows)?);
            }
            Ok(n.cast_to(&DataType::Int32, None)?.cast_to(&DataType::Date32, None)?.into_array(args.number_rows)?)
        })
    }
}

/// `make_time(h, m, s)`: a TIME to the microsecond, its seconds whole or not (`make_time(1, 2, 3.25)` is 01:02:03.25), as
/// DuckDB's and Postgres's are; NULL where a part is NULL, and refused past the next midnight.
#[derive(Debug, PartialEq, Eq, Hash)]
struct MakeTime(Signature);

impl ScalarUDFImpl for MakeTime {
    fn name(&self) -> &str { "make_time" }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        match args {
            [_, _, _] => Ok(DataType::Time64(TimeUnit::Microsecond)),
            _ => plan_err!("make_time takes three values"),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        columnar::answered(args, |args| {
            let n = args.number_rows;
            let [h, m, s] = &args.args[..] else { return exec_err!("make_time takes three values") };
            let (hs, ms, ss) = (cast(&h.to_array(n)?, &DataType::Int64)?, cast(&m.to_array(n)?, &DataType::Int64)?, cast(&s.to_array(n)?, &DataType::Float64)?);
            let (hours, minutes, seconds) = (hs.as_primitive::<Int64Type>(), ms.as_primitive::<Int64Type>(), ss.as_primitive::<Float64Type>());
            let past = |h, m, s| crate::codes::refused("22008", format!("time field value out of range: {h}:{m}:{s}"));
            let mut out = Vec::with_capacity(n);
            for ((h, m), s) in hours.iter().zip(minutes.iter()).zip(seconds.iter()) {
                out.push(match (h, m, s) {
                    (Some(h), Some(m), Some(s)) => {
                        if !(0..=24).contains(&h) || !(0..60).contains(&m) || !(0.0..61.0).contains(&s) {
                            return Err(past(h, m, s));
                        }
                        let micros = (h * 3600 + m * 60) * 1_000_000 + (s * 1e6).round() as i64;
                        // (nor the next midnight, which DuckDB refuses too and a TIME here can't show)
                        if micros >= 86_400_000_000 {
                            return Err(past(h, m, s));
                        }
                        Some(micros)
                    }
                    _ => None,
                });
            }
            Ok(Arc::new(Time64MicrosecondArray::from(out)))
        })
    }
}

/// DataFusion's `make_date` of three whole numbers. All it refuses is a part past its range (22008).
fn a_date(args: ScalarFunctionArgs) -> Result<ColumnarValue> {
    delegate(&datafusion::functions::datetime::make_date(), args, DataType::Date32).map_err(|e| match e {
        DataFusionError::Execution(why) => crate::codes::refused("22008", format!("date field value out of range: {why}")),
        e => e,
    })
}

/// Calls DataFusion's `inner` on `args` with each as an Int32 (the whole numbers its forms take), answering in `returns`.
fn delegate(inner: &ScalarUDF, args: ScalarFunctionArgs, returns: DataType) -> Result<ColumnarValue> {
    let values = args.args.iter().map(|v| v.cast_to(&DataType::Int32, None)).collect::<Result<Vec<_>>>()?;
    let arg_fields: Vec<FieldRef> = values.iter().map(|_| Arc::new(Field::new("", DataType::Int32, true))).collect();
    inner.invoke_with_args(ScalarFunctionArgs {
        args: values,
        arg_fields,
        number_rows: args.number_rows,
        return_field: Arc::new(Field::new("", returns, true)),
        config_options: args.config_options,
    })
}

/// `last_day(d)`: the DATE of the last day of d's month, for a DATE or a TIMESTAMP (the day its time falls on), or a text
/// that reads as one (Spark's `last_day('2024-02-10')`).
#[derive(Debug, PartialEq, Eq, Hash)]
struct LastDay(Signature);

impl ScalarUDFImpl for LastDay {
    fn name(&self) -> &str { "last_day" }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        match args {
            [DataType::Date32 | DataType::Date64 | DataType::Timestamp(..) | DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 | DataType::Null] => Ok(DataType::Date32),
            [t] => plan_err!("last_day takes a date or a timestamp, not {t}"),
            _ => plan_err!("last_day takes one value"),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        columnar::answered(args, |args| {
            let [x] = &args.args[..] else { return exec_err!("last_day takes one value") };
            let days = cast(&x.to_array(args.number_rows)?, &DataType::Date32)?;
            let out: Date32Array = days.as_primitive::<Date32Type>().unary_opt::<_, Date32Type>(last_of_month);
            Ok(Arc::new(out))
        })
    }
}

/// The last day of the month a DATE (days since 1970-01-01) is in, as days since 1970-01-01.
fn last_of_month(days: i32) -> Option<i32> {
    let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1)?;
    let day = chrono::NaiveDate::from_num_days_from_ce_opt(days.checked_add(719_163)?)?;
    let (year, month) = (day.year(), day.month());
    let first_of_next = match month {
        12 => chrono::NaiveDate::from_ymd_opt(year + 1, 1, 1)?,
        _ => chrono::NaiveDate::from_ymd_opt(year, month + 1, 1)?,
    };
    i32::try_from(first_of_next.pred_opt()?.signed_duration_since(epoch).num_days()).ok()
}

/// `epoch_us(x)` and `epoch_ns(x)`: a date's or a timestamp's microseconds or nanoseconds since 1970 (a TIMESTAMP's own
/// clock, a zoned one's instant), and a TIME's or an INTERVAL's as `epoch_of` counts them, a BIGINT.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Epoch {
    name: &'static str,
    unit_ns: i64,
    signature: Signature,
}

impl ScalarUDFImpl for Epoch {
    fn name(&self) -> &str { self.name }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        match args {
            [DataType::Date32 | DataType::Date64 | DataType::Timestamp(..) | DataType::Time64(_) | DataType::Interval(_) | DataType::Null] => Ok(DataType::Int64),
            [t] => Err(crate::codes::refused("42883", format!("{} takes a date, a timestamp, a time or an interval, not {t}", self.name))),
            _ => plan_err!("{} takes one value", self.name),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        columnar::answered(args, |args| {
            let [x] = &args.args[..] else { return exec_err!("{} takes one value", self.name) };
            match x.data_type() {
                DataType::Time64(_) | DataType::Interval(_) => epoch_of(x, args.number_rows, self.unit_ns as i128),
                DataType::Null => Ok(Arc::new(Int64Array::new_null(args.number_rows))),
                t => {
                    let unit = if self.unit_ns == 1 { TimeUnit::Nanosecond } else { TimeUnit::Microsecond };
                    let zone = match t {
                        DataType::Timestamp(_, z) => z,
                        _ => None,
                    };
                    Ok(x.cast_to(&DataType::Timestamp(unit, zone), None)?.cast_to(&DataType::Int64, None)?.into_array(args.number_rows)?)
                }
            }
        })
    }
}

/// `isfinite(x)` and `isinf(x)` of a number (a NaN is neither, as DuckDB has it), and of a date or a timestamp, which is
/// never infinite here; NULL for NULL.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Finite {
    name: &'static str,
    finite: bool,
    signature: Signature,
}

impl ScalarUDFImpl for Finite {
    fn name(&self) -> &str { self.name }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        match args {
            [t] if t.is_numeric() || t.is_null() || matches!(t, DataType::Date32 | DataType::Date64 | DataType::Timestamp(..)) => Ok(DataType::Boolean),
            [t] => Err(crate::codes::refused("42883", format!("{} takes a number, a date or a timestamp, not {t}", self.name))),
            _ => plan_err!("{} takes one value", self.name),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        columnar::answered(args, |args| {
            let [x] = &args.args[..] else { return exec_err!("{} takes one value", self.name) };
            let array = x.to_array(args.number_rows)?;
            // `logical_nulls` also sees a NULL of type NULL, which has no null buffer of its own.
            let nulls = array.logical_nulls();
            let out: datafusion::arrow::array::BooleanArray = match array.data_type() {
                t if t.is_numeric() => cast(&array, &DataType::Float64)?.as_primitive::<Float64Type>().iter().map(|v| v.map(|v| if self.finite { v.is_finite() } else { v.is_infinite() })).collect(),
                _ => (0..array.len()).map(|i| nulls.as_ref().is_none_or(|n| n.is_valid(i)).then_some(self.finite)).collect(),
            };
            Ok(Arc::new(out))
        })
    }
}

/// `epoch_ms` of a TIME or an INTERVAL, as `dialect_fns` takes it: how many `unit_ns`-long units of time it counts, a BIGINT.
/// A TIME counts from midnight; an INTERVAL counts its months as 30 days and its days as 24 hours, as DuckDB does.
pub(crate) fn epoch_of(x: &ColumnarValue, rows: usize, unit_ns: i128) -> Result<ArrayRef> {
    let array = x.to_array(rows)?;
    let out: Int64Array = match array.data_type() {
        DataType::Time64(_) => cast(&array, &DataType::Time64(TimeUnit::Microsecond))?
            .as_primitive::<Time64MicrosecondType>()
            .unary_opt::<_, Int64Type>(|us| i64::try_from(us as i128 * 1_000 / unit_ns).ok()),
        _ => cast(&array, &DataType::Interval(IntervalUnit::MonthDayNano))?
            .as_primitive::<IntervalMonthDayNanoType>()
            .unary_opt::<_, Int64Type>(|d| {
                let days = d.months as i128 * 30 + d.days as i128;
                i64::try_from((days * 86_400_000_000_000 + d.nanoseconds as i128) / unit_ns).ok()
            }),
    };
    Ok(Arc::new(out))
}

/// `date_part('second', x)` and `extract(second FROM x)`: the seconds with their fraction, a DOUBLE (`… 00:00:01.5` is 1.5), as
/// Postgres and Spark answer them (his pick on 12-07, of the five cases where Postgres and DuckDB differ); DataFusion's, and
/// DuckDB's, are whole (1), and DuckDB's `second(x)` stays whole (`Part`). The parts of an interval, and of the difference of
/// two timestamps (which reads as the interval Postgres makes of it, whole days and a time), are Postgres's
/// (`interval_math::part_of`), and those DataFusion hasn't (a century, a zone's offset) are this module's functions (`of_ours`).
/// Every other part is DataFusion's `date_part`, wrapped here under its names.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Seconds(Arc<ScalarUDF>);

/// `date_part` as this module answers it (`Seconds`), the one `extract(…)` is planned as too (`extracts`).
static SECONDS: std::sync::LazyLock<Arc<ScalarUDF>> = std::sync::LazyLock::new(|| Arc::new(ScalarUDF::new_from_impl(Seconds(datafusion::functions::datetime::date_part()))));

/// `extract(part FROM x)` planned as `date_part` (`SECONDS`): DataFusion's planner calls its own `date_part`, not the
/// session's, so its seconds would be whole. First of a session's planners (`engine::session`).
pub(crate) fn extracts() -> Arc<dyn datafusion::logical_expr::planner::ExprPlanner> {
    #[derive(Debug)]
    struct Extracts;
    impl datafusion::logical_expr::planner::ExprPlanner for Extracts {
        fn plan_extract(&self, args: Vec<datafusion::logical_expr::Expr>) -> Result<datafusion::logical_expr::planner::PlannerResult<Vec<datafusion::logical_expr::Expr>>> {
            Ok(datafusion::logical_expr::planner::PlannerResult::Planned(SECONDS.call(args)))
        }
    }
    Arc::new(Extracts)
}

/// `pondra_date_part(unit, x)`: `date_part` where the unit is no literal (a column's, or an expression's). Each different unit
/// is answered by `Seconds` for the rows that have it (`columnar::by_text`), so the answer is a DOUBLE PRECISION whatever the
/// unit is. The second argument is as it is: a date, a timestamp, a time or an interval.
#[derive(Debug, PartialEq, Eq, Hash)]
struct PartBy(Signature);

impl ScalarUDFImpl for PartBy {
    fn name(&self) -> &str { "pondra_date_part" }
    fn signature(&self) -> &Signature { &self.0 }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types {
            [_, x] => Ok(vec![DataType::Utf8, x.clone()]),
            _ => exec_err!("pondra_date_part takes a part and a moment"),
        }
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::Float64) }
    /// A scalar where every argument is one value (`columnar::answered`), else a column.
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        columnar::answered(args, |a| {
            let [unit, x] = &a.args[..] else { return exec_err!("pondra_date_part takes a part and a moment") };
            let (units, moments) = (unit.to_array(a.number_rows)?, x.to_array(a.number_rows)?);
            let config = a.config_options.clone();
            columnar::by_text(&units, &moments, &DataType::Float64, &mut |part: &str, m: &ArrayRef| {
                let value = ScalarValue::Utf8(Some(part.to_string()));
                let fields: Vec<FieldRef> = vec![Arc::new(Field::new("unit", DataType::Utf8, false)), Arc::new(Field::new("x", m.data_type().clone(), true))];
                let scalars = [Some(&value), None];
                let return_field = SECONDS.return_field_from_args(ReturnFieldArgs { arg_fields: &fields, scalar_arguments: &scalars })?;
                let call = ScalarFunctionArgs {
                    args: vec![ColumnarValue::Scalar(value.clone()), ColumnarValue::Array(m.clone())],
                    arg_fields: fields,
                    number_rows: m.len(),
                    return_field,
                    config_options: config.clone(),
                };
                SECONDS.invoke_with_args(call)?.into_array(m.len())
            })
        })
    }
}

/// The function of this module that answers `part`, where DataFusion's `date_part` hasn't it, by every name Postgres takes.
fn of_ours(part: &str) -> Option<&'static ScalarUDF> {
    static PARTS: std::sync::LazyLock<Vec<ScalarUDF>> = std::sync::LazyLock::new(parts);
    let name = match part {
        "decades" | "dec" | "decs" => "decade",
        "centuries" | "cent" | "c" => "century",
        "millennia" | "mil" | "mils" => "millennium",
        "decade" | "century" | "millennium" | "julian" | "timezone" | "timezone_hour" | "timezone_minute" => part,
        _ => return None,
    };
    PARTS.iter().find(|f| f.name() == name)
}

impl Seconds {
    /// The part a call names (its first argument, a constant), as written in it.
    fn named(part: Option<&ScalarValue>) -> Option<String> {
        part.and_then(|p| p.try_as_str().flatten()).map(|p| p.trim_matches(|c| c == '\'' || c == '"').to_lowercase())
    }
    /// Whether `part` names the seconds: `second`, `seconds`, `sec`, `s`…, as DataFusion reads a part.
    fn seconds(part: &str) -> bool {
        use datafusion::arrow::compute::kernels::cast_utils::IntervalUnit as Unit;
        use std::str::FromStr;
        matches!(Unit::from_str(part), Ok(Unit::Second))
    }
    /// Whether `part` names the milliseconds: the seconds with their fraction, times a thousand (`25.575401` is `25575.401`).
    fn millis(part: &str) -> bool { matches!(part, "ms" | "msec" | "msecs" | "millisecond" | "milliseconds") }
    /// Whether this module works out `part` of an interval, or of the difference of two timestamps: every one but nanoseconds,
    /// which Postgres hasn't.
    fn of_a_span(part: &str, x: &DataType) -> bool { matches!(x, DataType::Interval(_) | DataType::Duration(_)) && !part.starts_with("ns") && !part.starts_with("nano") }
}

impl ScalarUDFImpl for Seconds {
    fn name(&self) -> &str { self.0.name() }
    fn aliases(&self) -> &[String] { self.0.aliases() }
    fn signature(&self) -> &Signature { self.0.signature() }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> { self.0.inner().return_type(types) }
    fn return_field_from_args(&self, args: datafusion::logical_expr::ReturnFieldArgs) -> Result<FieldRef> {
        let (part, x) = (Self::named(args.scalar_arguments.first().copied().flatten()).unwrap_or_default(), args.arg_fields.get(1));
        let to = match x.is_some_and(|x| Self::of_a_span(&part, x.data_type())) {
            _ if Self::seconds(&part) || Self::millis(&part) => DataType::Float64,
            true if part == "epoch" => DataType::Float64,
            true => DataType::Int32,
            false => match (of_ours(&part), x) {
                (Some(ours), Some(x)) => ours.return_type(&[x.data_type().clone()])?,
                _ => return self.0.return_field_from_args(args),
            },
        };
        Ok(Arc::new(Field::new(self.name(), to, x.is_none_or(|f| f.is_nullable()))))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let part = match args.args.first() {
            Some(ColumnarValue::Scalar(p)) => Self::named(Some(p)).unwrap_or_default(),
            _ => String::new(),
        };
        let Some(x) = args.args.get(1).map(|x| x.data_type()) else { return self.0.invoke_with_args(args) };
        if Self::of_a_span(&part, &x) {
            return columnar::answered(args, |args| Ok(cast(&pondra_base::interval_math::part_of(&part, &args.args[1].to_array(args.number_rows)?)?, args.return_field.data_type())?));
        }
        if let Some(ours) = of_ours(&part) {
            return ours.invoke_with_args(ScalarFunctionArgs { args: vec![args.args[1].clone()], arg_fields: vec![args.arg_fields[1].clone()], ..args });
        }
        // (a part of the time a zone's clock shows: the clock is read for the whole column, and what it shows has no zone)
        let time = match (&args.args[1], &x) {
            (ColumnarValue::Array(a), DataType::Timestamp(unit, Some(zone))) if *unit != TimeUnit::Nanosecond && !is_utc(zone) && part != "epoch" => Some(crate::zones::clock(a, Some(zone))?),
            _ => None,
        };
        let mut args = args;
        if let Some(time) = time {
            args.arg_fields[1] = Arc::new(args.arg_fields[1].as_ref().clone().with_data_type(time.data_type().clone()));
            args.args[1] = ColumnarValue::Array(time);
        }
        let millis = Self::millis(&part);
        if !(Self::seconds(&part) || millis) {
            return self.0.invoke_with_args(args);
        }
        columnar::answered(args, |args| {
            let a = args.args[1].to_array(args.number_rows)?;
            let (secs, subsecs) = (date_part(&a, DatePart::Second)?, date_part(&a, DatePart::Nanosecond)?);
            let (secs, subsecs) = (secs.as_primitive::<Int32Type>(), subsecs.as_primitive::<Int32Type>());
            // (the nanoseconds past the whole second; a NULL there, where they overflow, as none: DataFusion's `seconds`. A
            // millisecond scales both: the same sum, a thousand times over)
            let scale = if millis { 1000.0 } else { 1.0 };
            let out = secs.iter().zip(subsecs.iter()).map(|(s, n)| s.map(|s| s as f64 * scale + (n.unwrap_or(0) % 1_000_000_000) as f64 / (1e9 / scale)));
            Ok(Arc::new(out.collect::<datafusion::arrow::array::Float64Array>()))
        })
    }
    /// `extract(year FROM x) = 2026`, asked of `x` itself. (Not where the zone's clock has no such New Year, or two: a bound is NULL then.)
    fn preimage(&self, args: &[Expr], to: &Expr, info: &SimplifyContext) -> Result<PreimageResult> {
        Ok(match self.0.preimage(args, to, info)? {
            // (`x` may be written twice: a `random()` in it would be asked twice)
            PreimageResult::Range { interval, expr } if interval.lower().is_null() || interval.upper().is_null() || expr.is_volatile() => PreimageResult::None,
            asked => asked,
        })
    }
    fn documentation(&self) -> Option<&datafusion::logical_expr::Documentation> { self.0.documentation() }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::Array;
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::SessionConfig;
    use std::sync::Arc;

    /// Each column of `sql`'s one row as text (`NULL` for a NULL), or the error's words.
    async fn row(sql: &str) -> Result<Vec<String>, String> {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let batches = crate::engine::sql(&ctx, sql).await.map_err(|e| format!("{e:#}"))?.collect().await.map_err(|e| format!("{e:#}"))?;
        let b = &batches[0];
        Ok(b.columns().iter().map(|c| if c.is_null(0) { "NULL".to_string() } else { array_value_to_string(c, 0).unwrap() }).collect())
    }

    #[tokio::test]
    async fn the_calendar_parts_answer_as_duckdb_does() {
        assert_eq!(row("SELECT year(DATE '2021-01-01'), week(DATE '2021-01-01'), isoyear(DATE '2021-01-01'), quarter(DATE '2021-08-03')").await.unwrap(), ["2021", "53", "2020", "3"]);
        assert_eq!(row("SELECT year(INTERVAL '14 months'), month(INTERVAL '14 months'), day(INTERVAL '40 days'), quarter(INTERVAL '14 months')").await.unwrap(), ["1", "2", "40", "1"]);
        assert_eq!(row("SELECT era(DATE '2021-01-01'), era(DATE '0001-01-01' - INTERVAL 1 DAY), year(DATE '0001-01-01' - INTERVAL 1 DAY)").await.unwrap(), ["1", "0", "0"]);
        assert_eq!(row("SELECT year(NULL)").await.unwrap(), ["NULL"]);
        assert_eq!(row("SELECT extract(century FROM DATE '2000-06-01'), date_part('decade', DATE '2019-05-01'), extract(julian FROM TIMESTAMP '2024-12-30 12:00'), date_part('timezone', TIMESTAMP '2024-01-01')").await.unwrap(), ["20", "201", "2460675.5", "0"]);
        assert_eq!(row("SELECT century(DATE '2000-06-01'), century(DATE '2001-01-01'), millennium(DATE '2000-06-01'), millennium(DATE '2001-01-01'), decade(DATE '2019-05-01')").await.unwrap(), ["20", "21", "2", "3", "201"]);
        let bc = "DATE '0001-01-01' - INTERVAL";
        assert_eq!(row(&format!("SELECT century({bc} 1 DAY), century({bc} '100 years'), century({bc} '101 years'), decade({bc} '11 years'), millennium({bc} 1 DAY)")).await.unwrap(), ["-1", "-1", "-2", "-1", "-1"]);
        assert_eq!(row("SELECT century(INTERVAL '3 days'), century(INTERVAL '300 years'), century(INTERVAL '-150 years'), millennium(INTERVAL '2500 years'), decade(INTERVAL '-25 years')").await.unwrap(), ["0", "3", "-1", "2", "-2"]);
        assert_eq!(row("SELECT arrow_typeof(century(DATE '2000-01-01')), decade(CAST(NULL AS DATE))").await.unwrap(), ["Int64", "NULL"]);
        assert_eq!(row("SELECT arrow_typeof(year(DATE '2021-01-01'))").await.unwrap(), ["Int64"]);
    }

    #[tokio::test]
    async fn the_sub_second_parts_count_the_seconds_too() {
        assert_eq!(row("SELECT millisecond(TIMESTAMP '2021-08-03 11:59:44.123456'), microsecond(TIMESTAMP '2021-08-03 11:59:44.123456'), nanosecond(TIMESTAMP '2021-08-03 11:59:44.123456')").await.unwrap(), ["44123", "44123456", "44123456000"]);
        assert_eq!(row("SELECT millisecond(INTERVAL '1.5 seconds'), nanosecond(INTERVAL '1.5 seconds')").await.unwrap(), ["1500", "1500000000"]);
    }

    #[tokio::test]
    async fn milliseconds_keep_their_fraction_and_microseconds_stay_whole() {
        assert_eq!(row("SELECT extract(milliseconds FROM TIMESTAMP '2024-01-01 00:00:25.575401'), date_part('millisecond', TIMESTAMP '2024-01-01 00:00:25.575401'), date_part('milliseconds', INTERVAL '25.575401 seconds')").await.unwrap(), ["25575.401", "25575.401", "25575.401"]);
        assert_eq!(row("SELECT date_part('microsecond', TIMESTAMP '2024-01-01 00:00:25.575401')").await.unwrap(), ["25575401"]);
    }

    #[tokio::test]
    async fn make_timestamp_and_to_quarters_answer_as_duckdb_does() {
        assert_eq!(row("SELECT make_timestamp_ms(1732117793000), make_timestamp_ns(1732117793000000000)").await.unwrap(), ["2024-11-20T15:49:53", "2024-11-20T15:49:53"]);
        assert_eq!(row("SELECT year(to_quarters(5)), month(to_quarters(5))").await.unwrap(), ["1", "3"]);
    }

    #[tokio::test]
    async fn a_zone_is_zero_in_a_utc_session() {
        assert_eq!(row("SELECT timezone(TIMESTAMP '2021-08-03 11:59:44'), timezone_hour(TIMESTAMP '2021-08-03 11:59:44'), timezone_minute(TIMESTAMP '2021-08-03 11:59:44')").await.unwrap(), ["0", "0", "0"]);
        assert_eq!(row("SELECT timezone(CAST(TIMESTAMP '2021-08-03 11:59:44' AS TIMESTAMP WITH TIME ZONE)), timezone_hour(CAST(TIMESTAMP '2021-08-03 11:59:44' AS TIMESTAMP WITH TIME ZONE))").await.unwrap(), ["0", "0"]);
    }

    #[tokio::test]
    async fn a_part_of_a_text_or_a_time_is_refused() {
        let err = row("SELECT year(TIME '10:00:00')").await.unwrap_err();
        assert!(err.contains("year takes"), "{err}");
        let err = row("SELECT week(INTERVAL '14 months')").await.unwrap_err();
        assert!(err.contains("week takes"), "{err}");
    }

    #[tokio::test]
    async fn the_clock_parts_of_a_date_a_time_and_an_interval_answer_as_duckdb_does() {
        assert_eq!(row("SELECT hour(DATE '2024-01-01'), hour(TIMESTAMP '2024-01-01 01:02:03.5'), minute(TIME '01:02:03.5'), second(TIME '01:02:03.5')").await.unwrap(), ["0", "1", "2", "3"]);
        assert_eq!(row("SELECT hour(INTERVAL '30 hours'), minute(INTERVAL '90 minutes'), second(INTERVAL '1 minute 2.5 seconds')").await.unwrap(), ["30", "30", "2"]);
        assert_eq!(row("SELECT hour(INTERVAL '-30 hours'), minute(INTERVAL '-90 minutes'), second(INTERVAL '-1 minute 2.5 seconds')").await.unwrap(), ["-30", "-30", "-57"]);
        assert_eq!(row("SELECT millisecond(INTERVAL '1 minute 1.5 seconds'), nanosecond(INTERVAL '1 minute 2.5 seconds')").await.unwrap(), ["1500", "2500000000"]);
        assert_eq!(row("SELECT hour(CAST(NULL AS TIME)), second(CAST(NULL AS INTERVAL))").await.unwrap(), ["NULL", "NULL"]);
    }

    #[tokio::test]
    async fn the_time_and_interval_epoch_ms_and_a_times_zone_answer_as_duckdb_does() {
        assert_eq!(row("SELECT epoch_ms(TIME '01:02:03.5'), epoch_ms(INTERVAL '1 month'), epoch_ms(INTERVAL '-3 days')").await.unwrap(), ["3723500", "2592000000", "-259200000"]);
        assert_eq!(row("SELECT epoch_ms(INTERVAL '1 year 2 months')").await.unwrap(), ["36288000000"]);
        assert_eq!(row("SELECT timezone(TIME '01:02:03.5'), timezone_hour(TIME '01:02:03.5'), timezone_minute(TIME '01:02:03.5')").await.unwrap(), ["0", "0", "0"]);
    }

    #[tokio::test]
    async fn last_day_make_date_and_make_time_answer_as_duckdb_does() {
        assert_eq!(row("SELECT last_day(TIMESTAMP '2024-02-10 01:02:03'), last_day(DATE '2024-02-10'), last_day(NULL::TIMESTAMP)").await.unwrap(), ["2024-02-29", "2024-02-29", "NULL"]);
        assert_eq!(row("SELECT last_day(TIMESTAMP '1969-12-31 23:00:00'), last_day(TIMESTAMP '2100-02-03 00:00:00')").await.unwrap(), ["1969-12-31", "2100-02-28"]);
        assert_eq!(row("SELECT make_date(19000), make_date(-1)").await.unwrap(), ["2022-01-08", "1969-12-31"]);
        assert_eq!(row("SELECT epoch_ms(make_time(1, 2, 3.25)), make_time(1, 2, 3), make_time(1, 2, CAST(3.25 AS DECIMAL(4, 2))), last_day('2024-02-10')").await.unwrap(), ["3723250", "01:02:03", "01:02:03.250", "2024-02-29"]);
        assert!(row("SELECT make_time(1, 60, 0.0)").await.unwrap_err().contains("out of range"));
    }

    #[tokio::test]
    async fn epoch_us_epoch_ns_isinf_and_isfinite_take_dates_times_and_intervals() {
        assert_eq!(row("SELECT epoch_us(TIME '01:02:03.5'), epoch_ns(INTERVAL '1 day 1 second'), epoch_us(INTERVAL '1 month'), epoch_us(DATE '1970-01-02'), epoch_ns(TIMESTAMP '1970-01-01 00:00:01.5'), epoch_us(CAST(NULL AS INTERVAL))").await.unwrap(), ["3723500000", "86401000000000", "2592000000000", "86400000000", "1500000000", "NULL"]);
        assert_eq!(row("SELECT isfinite(DATE '2024-01-01'), isinf(TIMESTAMP '2024-01-01 00:00:00'), isfinite(CAST(NULL AS DATE)), isinf(CAST('inf' AS DOUBLE)), isinf(CAST('nan' AS DOUBLE)), isfinite(CAST('nan' AS DOUBLE)), isfinite(2)").await.unwrap(), ["true", "false", "NULL", "true", "false", "false", "true"]);
    }

    #[tokio::test]
    async fn a_part_whose_unit_is_a_column_is_answered_for_its_own_unit() {
        // (Postgres 16: the week of 2021-08-15 is the 32nd, its seconds keep their half, and a NULL unit is a NULL)
        assert_eq!(row("SELECT pondra_date_part(u, TIMESTAMP '2021-08-15 13:45:30.5') = 32 FROM (VALUES ('week')) AS t(u)").await.unwrap(), ["true"]);
        assert_eq!(row("SELECT pondra_date_part(u, TIMESTAMP '2021-08-15 13:45:30.5') = 30.5 FROM (VALUES ('second')) AS t(u)").await.unwrap(), ["true"]);
        assert_eq!(row("SELECT pondra_date_part(u, TIMESTAMP '2021-08-15 13:45:30.5') = 30500 FROM (VALUES ('milliseconds')) AS t(u)").await.unwrap(), ["true"]);
        assert_eq!(row("SELECT pondra_date_part(u, TIMESTAMP '2021-08-15 13:45:30.5') IS NULL FROM (VALUES (CAST(NULL AS VARCHAR))) AS t(u)").await.unwrap(), ["true"]);
        assert_eq!(row("SELECT pondra_date_part(u, INTERVAL '3 years 4 months') = 3 FROM (VALUES ('year')) AS t(u)").await.unwrap(), ["true"]);
        assert_eq!(row("SELECT arrow_typeof(pondra_date_part(u, DATE '2021-08-15')) FROM (VALUES ('year')) AS t(u)").await.unwrap(), ["Float64"]);
    }
}
