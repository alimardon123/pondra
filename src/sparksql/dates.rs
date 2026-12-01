//! Spark's `months_between`, as `spark_months_between` (Pondra's own SQL keeps the name free; Spark SQL's and
//! `F.months_between` are this, through `Spark::names`), so both doors answer by one rule (12-01 audit M2).
use chrono::{Datelike, NaiveDate};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Float64Array};
use datafusion::arrow::datatypes::{DataType, TimeUnit, TimestampMicrosecondType};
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
}
