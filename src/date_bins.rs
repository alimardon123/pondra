//! `date_bin`, and `time_bucket` which writes it, for a TIMESTAMP of microseconds in any year. DataFusion counts a stamp's
//! nanoseconds in an i64, so a time before 1677 or after 2262 came out NULL or refused. Here the binning counts microseconds,
//! the range Postgres and DuckDB have. Every other form is DataFusion's, its refusals too.
use chrono::{DateTime, Datelike, Months, Utc};
use datafusion::arrow::array::{ArrayRef, AsArray, PrimitiveArray};
use datafusion::arrow::datatypes::{DataType, IntervalDayTimeType, IntervalMonthDayNanoType, IntervalUnit, TimeUnit, TimestampMicrosecondType};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion::logical_expr::{ColumnarValue, Documentation, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature};
use datafusion::prelude::SessionContext;
use pondra_base::columnar;
use std::sync::Arc;

const NANOS_PER_DAY: i64 = 86_400_000_000_000;

/// `date_bin` over DataFusion's, in a session.
pub fn register(ctx: &SessionContext) {
    let inner = datafusion::functions::datetime::date_bin();
    let signature = with_micros(inner.signature());
    ctx.register_udf(ScalarUDF::new_from_impl(DateBin { inner, signature }));
}

/// DataFusion's signature of `date_bin`, and one of its own for a time and an origin of microseconds (`coerce_types`): DataFusion
/// casts every origin, and a TIMESTAMPTZ's time, to nanoseconds, which one before 1677 or after 2262 doesn't fit.
fn with_micros(signature: &Signature) -> Signature {
    let all = match signature.type_signature.clone() {
        TypeSignature::OneOf(all) => all,
        it => vec![it],
    };
    Signature::one_of(all.into_iter().chain([TypeSignature::UserDefined]).collect(), signature.volatility)
}

/// `args` with an origin of microseconds as the nanoseconds DataFusion's `date_bin` takes.
fn in_nanos(mut args: ScalarFunctionArgs) -> Result<ScalarFunctionArgs> {
    if let Some(origin) = args.args.get_mut(2) {
        if let DataType::Timestamp(TimeUnit::Microsecond, zone) = origin.data_type() {
            *origin = origin.cast_to(&DataType::Timestamp(TimeUnit::Nanosecond, zone), None)?;
        }
    }
    Ok(args)
}

/// `date_bin(stride, time[, origin])`: DataFusion's, except for the forms `Form::of` takes.
#[derive(Debug, PartialEq, Eq, Hash)]
struct DateBin {
    inner: Arc<ScalarUDF>,
    signature: Signature,
}

impl ScalarUDFImpl for DateBin {
    fn name(&self) -> &str { self.inner.name() }
    fn signature(&self) -> &Signature { &self.signature }
    /// A stride with a time of microseconds, and an origin of the same type or none, stay as they are. Any other call is not
    /// this signature's: DataFusion's read it.
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types {
            [DataType::Interval(IntervalUnit::MonthDayNano), DataType::Timestamp(TimeUnit::Microsecond, _), origin @ ..] if origin.iter().all(|o| *o == types[1]) => Ok(types.to_vec()),
            _ => datafusion::common::plan_err!("not a time and an origin of microseconds"),
        }
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> { self.inner.return_type(types) }
    fn output_ordering(&self, inputs: &[ExprProperties]) -> Result<SortProperties> { self.inner.output_ordering(inputs) }
    fn documentation(&self) -> Option<&Documentation> { self.inner.documentation() }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        match Form::of(&args)? {
            Some(form) => columnar::answered(args, |args| form.bin(&args.args[1].to_array(args.number_rows)?)),
            None => self.inner.invoke_with_args(in_nanos(args)?),
        }
    }
}

/// The stride a call bins by: microseconds, or calendar months.
#[derive(Clone, Copy)]
enum Stride {
    Micros(i64),
    Months(i64),
}

/// A call this module bins: its stride, its origin in microseconds (None where it is NULL) and the source's zone.
struct Form {
    stride: Stride,
    origin: Option<i64>,
    zone: Option<Arc<str>>,
}

impl Form {
    /// The call's form, or None where DataFusion's answer is the one: a source that isn't a TIMESTAMP of microseconds, a
    /// column or a NULL stride, a stride with both months and days, and an origin that is a column or has nanoseconds. A stride of no more than
    /// zero is refused first, whatever the source is.
    fn of(args: &ScalarFunctionArgs) -> Result<Option<Form>> {
        let [stride, source, rest @ ..] = &args.args[..] else { return Ok(None) };
        let Some(stride) = stride_of(stride)? else { return Ok(None) };
        let DataType::Timestamp(TimeUnit::Microsecond, zone) = source.data_type() else { return Ok(None) };
        let origin = match rest {
            [] => Some(0),
            [ColumnarValue::Scalar(ScalarValue::TimestampNanosecond(None, _))] => None,
            [ColumnarValue::Scalar(ScalarValue::TimestampMicrosecond(us, _))] => *us,
            [ColumnarValue::Scalar(ScalarValue::TimestampNanosecond(Some(ns), _))] if ns % 1_000 == 0 => Some(ns / 1_000),
            _ => return Ok(None),
        };
        Ok(Some(Form { stride, origin, zone: zone.clone() }))
    }

    /// The bins of a column of microseconds, in the source's zone; a NULL origin gives NULLs.
    fn bin(&self, times: &ArrayRef) -> Result<ArrayRef> {
        let times = times.as_primitive::<TimestampMicrosecondType>();
        let out: PrimitiveArray<TimestampMicrosecondType> = match self.origin {
            None => PrimitiveArray::new_null(times.len()),
            Some(origin) => times.try_unary::<_, TimestampMicrosecondType, DataFusionError>(|t| bin(self.stride, t, origin))?,
        };
        Ok(Arc::new(out.with_timezone_opt(self.zone.clone())))
    }
}

/// The stride of a call as this module bins it, or None where DataFusion's answer is the one: a column or a NULL, a stride
/// of months with days or nanoseconds, or nanoseconds that are not a whole number of microseconds. A stride of no more than
/// zero is refused here (22008), and so is a negative number of months.
fn stride_of(v: &ColumnarValue) -> Result<Option<Stride>> {
    let ColumnarValue::Scalar(s) = v else { return Ok(None) };
    let (months, days, nanos) = match s {
        ScalarValue::IntervalMonthDayNano(Some(v)) => IntervalMonthDayNanoType::to_parts(*v),
        ScalarValue::IntervalDayTime(Some(v)) => {
            let (days, ms) = IntervalDayTimeType::to_parts(*v);
            (0, days, ms as i64 * 1_000_000)
        }
        _ => return Ok(None),
    };
    // (None: the days and nanoseconds don't fit in an i64; a positive one is DataFusion's refusal, a negative one is none)
    let total = (days as i64).checked_mul(NANOS_PER_DAY).and_then(|d| d.checked_add(nanos));
    if months < 0 || (months == 0 && total.map_or(days < 0, |t| t <= 0)) {
        return Err(crate::codes::refused("22008", "stride must be greater than zero"));
    }
    if months > 0 {
        return Ok((days == 0 && nanos == 0).then_some(Stride::Months(months as i64)));
    }
    Ok(total.filter(|t| t % 1_000 == 0).map(|t| Stride::Micros(t / 1_000)))
}

/// The bin a time (microseconds) falls in: the origin and whole strides, the last one not after the time. Past the range of
/// a time, 22008.
fn bin(stride: Stride, t: i64, origin: i64) -> Result<i64> {
    match stride {
        Stride::Micros(s) => {
            let steps = t.checked_sub(origin).ok_or_else(out_of_range)?.div_euclid(s);
            steps.checked_mul(s).and_then(|d| origin.checked_add(d)).ok_or_else(out_of_range)
        }
        Stride::Months(m) => months(m, t, origin),
    }
}

/// `bin` for a stride of calendar months: the months between the origin and the time, floored to the stride and added to
/// the origin, and one stride back where that is past the time (an origin not on the first of its month).
fn months(m: i64, t: i64, origin: i64) -> Result<i64> {
    let at = |us: i64| DateTime::<Utc>::from_timestamp_micros(us).ok_or_else(out_of_range);
    let (time, start) = (at(t)?, at(origin)?);
    let diff = (time.year() - start.year()) as i64 * 12 + time.month() as i64 - start.month() as i64;
    let steps = diff.div_euclid(m) * m;
    let mut bin = shift(start, steps)?;
    if bin > time {
        bin = shift(start, steps - m)?;
    }
    Ok(bin.timestamp_micros())
}

/// `start` moved by a number of calendar months; past the range of a date, 22008.
fn shift(start: DateTime<Utc>, months: i64) -> Result<DateTime<Utc>> {
    let n = u32::try_from(months.unsigned_abs()).map_err(|_| out_of_range())?;
    let moved = if months < 0 { start.checked_sub_months(Months::new(n)) } else { start.checked_add_months(Months::new(n)) };
    moved.ok_or_else(out_of_range)
}

fn out_of_range() -> DataFusionError {
    crate::codes::refused("22008", "timestamp out of range")
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::Array;
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use std::sync::Arc;

    /// Each column of `sql`'s rows as text (`NULL` for a NULL), in this engine: a TIMESTAMP is one of microseconds, as the
    /// front writes it.
    async fn engine(sql: &str) -> Result<Vec<Vec<String>>, String> {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let sql = sql.replace("TIMESTAMP '", "TIMESTAMP(6) '").replace("AS TIMESTAMP)", "AS TIMESTAMP(6))");
        let batches = crate::engine::sql(&ctx, &sql).await.map_err(|e| format!("{e:#}"))?.collect().await.map_err(|e| format!("{e:#}"))?;
        Ok(columns(&batches))
    }

    /// The same, in DataFusion's own session, which has its own `date_bin`.
    async fn plain(sql: &str) -> Result<Vec<Vec<String>>, String> {
        let ctx = SessionContext::new();
        let batches = ctx.sql(sql).await.map_err(|e| format!("{e:#}"))?.collect().await.map_err(|e| format!("{e:#}"))?;
        Ok(columns(&batches))
    }

    fn columns(batches: &[RecordBatch]) -> Vec<Vec<String>> {
        let mut out = vec![Vec::new(); batches.first().map_or(0, |b| b.num_columns())];
        for b in batches {
            for (j, c) in b.columns().iter().enumerate() {
                for i in 0..c.len() {
                    out[j].push(if c.is_null(i) { "NULL".to_string() } else { array_value_to_string(c, i).unwrap() });
                }
            }
        }
        out
    }

    /// One row of `sql` as text, or the error's words.
    async fn row(sql: &str) -> Result<Vec<String>, String> {
        engine(sql).await.map(|cols| cols.iter().map(|c| c[0].clone()).collect())
    }

    fn ok(s: &[&str]) -> Vec<String> { s.iter().map(|x| x.to_string()).collect() }

    #[tokio::test]
    async fn bins_in_the_years_before_1677_and_after_2262() {
        // (DuckDB: 1600-01-01 10:00:00 for a time at 10:20, and the same hours in 2300)
        assert_eq!(row("SELECT date_bin(INTERVAL '1 hour', TIMESTAMP '1600-01-01 10:20:00') = TIMESTAMP '1600-01-01 10:00:00', date_bin(INTERVAL '1 hour', TIMESTAMP '2300-01-01 10:20:00') = TIMESTAMP '2300-01-01 10:00:00'").await.unwrap(), ok(&["true", "true"]));
        assert_eq!(row("SELECT date_bin(INTERVAL '1 hour', TIMESTAMP '1600-01-01 10:20:00', TIMESTAMP '2000-01-01 00:00:00') = TIMESTAMP '1600-01-01 10:00:00', date_bin(INTERVAL '15 minutes', TIMESTAMP '2300-06-01 10:20:00') = TIMESTAMP '2300-06-01 10:15:00'").await.unwrap(), ok(&["true", "true"]));
    }

    #[tokio::test]
    async fn month_strides_in_those_years() {
        assert_eq!(row("SELECT date_bin(INTERVAL '1 month', TIMESTAMP '1600-03-17 10:00:00', TIMESTAMP '1600-01-01 00:00:00') = TIMESTAMP '1600-03-01 00:00:00', date_bin(INTERVAL '5 months', TIMESTAMP '1600-03-17 10:00:00', TIMESTAMP '1600-01-01 00:00:00') = TIMESTAMP '1600-01-01 00:00:00', date_bin(INTERVAL '5 months', TIMESTAMP '2300-09-17 10:00:00', TIMESTAMP '2300-01-01 00:00:00') = TIMESTAMP '2300-06-01 00:00:00'").await.unwrap(), ok(&["true", "true", "true"]));
    }

    #[tokio::test]
    async fn a_time_before_the_origin_bins_down() {
        assert_eq!(row("SELECT date_bin(INTERVAL '1 hour', TIMESTAMP '1999-12-31 23:59:00', TIMESTAMP '2000-01-01 00:00:00') = TIMESTAMP '1999-12-31 23:00:00'").await.unwrap(), ok(&["true"]));
    }

    #[tokio::test]
    async fn a_timestamptz_keeps_its_type() {
        assert_eq!(row("SELECT date_bin(INTERVAL '1 hour', CAST(TIMESTAMP '2024-01-01 10:20:00' AS TIMESTAMPTZ)) = CAST(TIMESTAMP '2024-01-01 10:00:00' AS TIMESTAMPTZ), arrow_typeof(date_bin(INTERVAL '1 hour', CAST(TIMESTAMP '2024-01-01 10:20:00' AS TIMESTAMPTZ))) = arrow_typeof(CAST(TIMESTAMP '2024-01-01 10:20:00' AS TIMESTAMPTZ))").await.unwrap(), ok(&["true", "true"]));
    }

    #[tokio::test]
    async fn a_column_keeps_its_nulls_and_its_rows() {
        assert_eq!(row("SELECT count(*), count(date_bin(INTERVAL '1 hour', x, TIMESTAMP '2000-01-01 00:00:00')) FROM (VALUES (TIMESTAMP '1600-01-01 10:20:00'), (CAST(NULL AS TIMESTAMP)), (TIMESTAMP '2300-01-01 10:20:00')) t(x)").await.unwrap(), ok(&["3", "2"]));
    }

    #[tokio::test]
    async fn no_origin_is_the_epoch() {
        assert_eq!(row("SELECT date_bin(INTERVAL '1 hour', TIMESTAMP '1600-01-01 10:20:00') = TIMESTAMP '1600-01-01 10:00:00'").await.unwrap(), ok(&["true"]));
    }

    #[tokio::test]
    async fn a_stride_of_no_more_than_zero_is_refused() {
        for sql in ["SELECT date_bin(INTERVAL '0 seconds', TIMESTAMP '2000-01-01 00:00:00')", "SELECT date_bin(INTERVAL '-1 hour', TIMESTAMP '2000-01-01 00:00:00')", "SELECT date_bin(INTERVAL '-1 month', TIMESTAMP '2000-01-01 00:00:00')", "SELECT date_bin(INTERVAL '0 days', TIMESTAMP '1600-01-01 00:00:00')"] {
            let e = row(sql).await.unwrap_err();
            assert!(e.contains("stride must be greater than zero"), "{sql}: {e}");
        }
    }

    #[tokio::test]
    async fn the_other_forms_are_datafusions() {
        // (a text stride or origin, a timestamp of nanoseconds and a stride of months with days: each answers, or refuses, as
        // DataFusion's does)
        let sqls = [
            "SELECT date_bin('1 hour', TIMESTAMP '1999-12-31 23:59:00', TIMESTAMP '2000-01-01 00:00:00')",
            "SELECT date_bin(INTERVAL '1 hour', TIMESTAMP '1999-12-31 23:59:00', '2000-01-01 00:00:00')",
            "SELECT date_bin(INTERVAL '1 month 2 days', TIMESTAMP '1999-12-31 23:59:00', TIMESTAMP '2000-01-01 00:00:00')",
            "SELECT date_bin(INTERVAL '1 hour', CAST(TIMESTAMP '1999-12-31 23:59:00' AS TIMESTAMP(9)), TIMESTAMP '2000-01-01 00:00:00')",
        ];
        for sql in sqls {
            match (engine(sql).await, plain(sql).await) {
                (Ok(ours), Ok(theirs)) => assert_eq!(ours, theirs, "{sql}"),
                (Err(_), Err(_)) => {}
                (ours, theirs) => panic!("{sql}: ours {ours:?}, DataFusion's {theirs:?}"),
            }
        }
    }

    #[tokio::test]
    async fn the_binning_is_datafusions_for_5000_times_between_1900_and_2100() {
        // (a seeded xorshift of times in microseconds; DataFusion's own date_bin counts the same bins for these strides)
        let mut s: u64 = 0x2545_F491_4F6C_DD1D;
        let mut next = || {
            s ^= s << 13;
            s ^= s >> 7;
            s ^= s << 17;
            s
        };
        let (from, span) = (-2_208_988_800_000_000i64, 6_311_433_600_000_000u64); // (1900-01-01 to 2100-01-01, in microseconds)
        let list = (0..5000).map(|_| format!("({})", from + (next() % span) as i64)).collect::<Vec<_>>().join(", ");
        let strides = ["INTERVAL '1 second'", "INTERVAL '15 minutes'", "INTERVAL '7 days'", "INTERVAL '1 month'", "INTERVAL '5 months'"];
        let cols = strides.iter().map(|st| format!("date_bin({st}, to_timestamp_micros(v), TIMESTAMP '2001-02-03 04:05:06')")).collect::<Vec<_>>().join(", ");
        let sql = format!("SELECT {cols} FROM (VALUES {list}) AS t(v)");
        let (ours, theirs) = (engine(&sql).await.unwrap(), plain(&sql).await.unwrap());
        assert_eq!(ours.len(), 5);
        for (j, (a, b)) in ours.iter().zip(&theirs).enumerate() {
            assert_eq!(a, b, "stride {}", strides[j]);
        }
    }
}
