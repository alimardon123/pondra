//! DuckDB's date parts (`year(d)`, `week(ts)`, `millisecond(t)`, `era(d)`), each a BIGINT, and the functions around them that
//! DataFusion doesn't have: `make_timestamp_ms` and `make_timestamp_ns`, `to_quarters` and a zone's offset (`timezone`).

use chrono::{Offset, TimeZone};
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Int64Array, IntervalMonthDayNanoArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::compute::kernels::temporal::{date_part, DatePart};
use datafusion::arrow::datatypes::{DataType, Int32Type, Int64Type, IntervalMonthDayNano, IntervalMonthDayNanoType, IntervalUnit, TimeUnit, TimestampMicrosecondType};
use datafusion::common::{exec_err, plan_err, Result, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::prelude::SessionContext;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

/// Registers the date parts and the functions around them in `ctx`.
pub fn register(ctx: &SessionContext) {
    let sig = || Signature::any(1, Volatility::Immutable);
    let parts: [(&'static str, Option<DatePart>); 10] = [
        ("year", Some(DatePart::Year)), ("month", Some(DatePart::Month)), ("day", Some(DatePart::Day)), ("quarter", Some(DatePart::Quarter)),
        ("week", Some(DatePart::Week)), ("isoyear", Some(DatePart::YearISO)), ("millisecond", Some(DatePart::Millisecond)),
        ("microsecond", Some(DatePart::Microsecond)), ("nanosecond", Some(DatePart::Nanosecond)), ("era", None),
    ];
    for (name, part) in parts {
        ctx.register_udf(ScalarUDF::new_from_impl(Part { name, part, signature: sig() }));
    }
    for (name, ns) in [("make_timestamp_ms", false), ("make_timestamp_ns", true)] {
        ctx.register_udf(ScalarUDF::new_from_impl(Make { name, ns, signature: sig() }));
    }
    ctx.register_udf(ScalarUDF::new_from_impl(Quarters(sig())));
    let zones: [(&'static str, fn(i64) -> i64); 3] = [("timezone", |s| s), ("timezone_hour", |s| s / 3600), ("timezone_minute", |s| s / 60 % 60)];
    for (name, of) in zones {
        ctx.register_udf(ScalarUDF::new_from_impl(Zone { name, of, signature: sig() }));
    }
}

/// The answer as the call was given: one row for a scalar, an array otherwise.
fn answer(out: ArrayRef, scalar: bool) -> Result<ColumnarValue> {
    Ok(match scalar {
        true => ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?),
        false => ColumnarValue::Array(out),
    })
}

/// DuckDB's date part `name` of a date, a timestamp or an interval (a time for the sub-second parts), a BIGINT. `part` is None
/// for `era`, which the kernel doesn't have: 1 for a year after 0, else 0. The kernel's milliseconds, microseconds and
/// nanoseconds of a timestamp or a time count within the second, where DuckDB's count the seconds too.
#[derive(Debug, PartialEq, Eq)]
struct Part {
    name: &'static str,
    part: Option<DatePart>,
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
        let interval = !matches!(self.part, None | Some(DatePart::Week | DatePart::YearISO));
        let ok = match t {
            DataType::Date32 | DataType::Date64 | DataType::Timestamp(..) | DataType::Null => true,
            DataType::Interval(_) => interval,
            DataType::Time64(_) => sub,
            _ => false,
        };
        if ok {
            return Ok(DataType::Int64);
        }
        let takes = match (interval, sub) {
            (true, true) => "a date, a time, a timestamp or an interval",
            (true, false) => "a date, a timestamp or an interval",
            _ => "a date or a timestamp",
        };
        Err(crate::codes::for_datafusion(crate::codes::coded("42883", format!("{} takes {takes}, not {t}", self.name))))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = args.args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let [x] = &args.args[..] else { return exec_err!("{} takes one value", self.name) };
        let array = x.to_array(args.number_rows)?;
        let kernel = |p: DatePart| -> Result<Int64Array> { Ok(date_part(&array, p)?.as_primitive::<Int32Type>().unary::<_, Int64Type>(i64::from)) };
        let out: Int64Array = match (self.part, array.data_type()) {
            (_, DataType::Null) => Int64Array::new_null(array.len()),
            (None, _) => kernel(DatePart::Year)?.unary(|y| (y > 0) as i64),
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
            (Some(p), _) => kernel(p)?,
        };
        answer(Arc::new(out), scalar)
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
        let [n] = &args.args[..] else { return exec_err!("{} takes one value", self.name) };
        let unit = if self.ns { TimeUnit::Nanosecond } else { TimeUnit::Millisecond };
        n.cast_to(&DataType::Int64, None)?.cast_to(&DataType::Timestamp(unit, None), None)?.cast_to(args.return_field.data_type(), None)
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
        let scalar = args.args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let [n] = &args.args[..] else { return exec_err!("to_quarters takes one value") };
        let quarters = n.cast_to(&DataType::Int64, None)?.to_array(args.number_rows)?;
        let out: IntervalMonthDayNanoArray = quarters
            .as_primitive::<Int64Type>()
            .unary_opt::<_, IntervalMonthDayNanoType>(|n| n.checked_mul(3).and_then(|m| i32::try_from(m).ok()).map(|months| IntervalMonthDayNano { months, days: 0, nanoseconds: 0 }));
        answer(Arc::new(out), scalar)
    }
}

/// `timezone(t)`, `timezone_hour(t)` and `timezone_minute(t)`: the offset of t's zone at t's instant, in seconds, in whole
/// hours or as the minutes past the hour (`of` takes the seconds). A TIMESTAMP without a zone is in UTC, so 0.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Zone {
    name: &'static str,
    of: fn(i64) -> i64,
    signature: Signature,
}

impl ScalarUDFImpl for Zone {
    fn name(&self) -> &str { self.name }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        match args {
            [DataType::Timestamp(..) | DataType::Null] => Ok(DataType::Int64),
            [t] => Err(crate::codes::for_datafusion(crate::codes::coded("42883", format!("{} takes a timestamp, not {t}", self.name)))),
            _ => plan_err!("{} takes one value", self.name),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = args.args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let [x] = &args.args[..] else { return exec_err!("{} takes one value", self.name) };
        let array = x.to_array(args.number_rows)?;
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
        answer(Arc::new(out), scalar)
    }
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
        assert_eq!(row("SELECT arrow_typeof(year(DATE '2021-01-01'))").await.unwrap(), ["Int64"]);
    }

    #[tokio::test]
    async fn the_sub_second_parts_count_the_seconds_too() {
        assert_eq!(row("SELECT millisecond(TIMESTAMP '2021-08-03 11:59:44.123456'), microsecond(TIMESTAMP '2021-08-03 11:59:44.123456'), nanosecond(TIMESTAMP '2021-08-03 11:59:44.123456')").await.unwrap(), ["44123", "44123456", "44123456000"]);
        assert_eq!(row("SELECT millisecond(INTERVAL '1.5 seconds'), nanosecond(INTERVAL '1.5 seconds')").await.unwrap(), ["1500", "1500000000"]);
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
}
