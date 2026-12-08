//! Spark's `array_insert` and `sequence`, as `spark_array_insert` and `spark_sequence` (Pondra's own SQL keeps the names
//! free; Spark SQL's and `F`'s are these, through `Spark::names`), so both doors answer by one rule (12-01 audit M2).
use chrono::{Datelike, NaiveDate};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Date32Array, Int64Array, ListArray, MutableArrayData, TimestampMicrosecondArray};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::datatypes::{Date32Type, DataType, Field, Int64Type, IntervalMonthDayNanoType, IntervalUnit, TimeUnit, TimestampMicrosecondType};
use datafusion::common::{exec_err, plan_err, Result};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};
use std::sync::Arc;

/// Spark's longest array (`ByteArrayMethods.MAX_ROUNDED_ARRAY_LENGTH`): an insert past it is refused, as Spark's is.
const LONGEST: i64 = i32::MAX as i64 - 15;

/// `array_insert(array, pos, value)`: the array with `value` at the 1-based `pos`. A negative `pos` counts from the end, -1
/// being after the last element (Spark 3.4.1's on, not its legacy rule). Past the end the array is padded with NULLs
/// before the value; before the front, the value comes first and NULLs pad it from the array (`[5,3,2,1]` at -6 is
/// `[v,NULL,5,3,2,1]`). NULL where the array or the position is NULL; a position of 0 is refused, as Spark refuses it.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkArrayInsert {
    signature: Signature,
}

impl SparkArrayInsert {
    pub(super) fn new() -> Self {
        SparkArrayInsert { signature: Signature::user_defined(Volatility::Immutable) }
    }
}

/// The element type the array and the value share: the array's, or the value's where the array's is NULL (`array()`).
fn element(types: &[DataType]) -> Result<DataType> {
    let of = match &types[0] {
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => f.data_type().clone(),
        DataType::Null => DataType::Null,
        other => return plan_err!("array_insert takes an array first, not {other}"),
    };
    Ok(if of == DataType::Null { types[2].clone() } else { of })
}

impl ScalarUDFImpl for SparkArrayInsert {
    fn name(&self) -> &str {
        "spark_array_insert"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        if types.len() != 3 {
            return plan_err!("array_insert takes an array, a position and a value: array_insert(arr, pos, value)");
        }
        if !types[1].is_integer() && types[1] != DataType::Null {
            return plan_err!("array_insert's position is a whole number, not {}", types[1]);
        }
        let of = element(types)?;
        Ok(vec![DataType::List(Arc::new(Field::new_list_field(of.clone(), true))), DataType::Int64, of])
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        Ok(DataType::List(Arc::new(Field::new_list_field(element(types)?, true))))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let arrays = args.args.iter().map(|a| a.to_array(n)).collect::<Result<Vec<ArrayRef>>>()?;
        let (list, pos, value) = (arrays[0].as_list::<i32>(), arrays[1].as_primitive::<Int64Type>(), &arrays[2]);
        let DataType::List(field) = list.data_type() else { return exec_err!("array_insert: an array first") };
        let (values, value) = (list.values().to_data(), value.to_data());
        let mut out = MutableArrayData::new(vec![&values, &value], true, values.len() + n);
        let (mut offsets, mut valid, mut at) = (Vec::with_capacity(n + 1), Vec::with_capacity(n), 0i64);
        offsets.push(0i32);
        for r in 0..n {
            if list.is_null(r) || pos.is_null(r) {
                offsets.push(at as i32);
                valid.push(false);
                continue;
            }
            let p = pos.value(r);
            if p == 0 {
                return exec_err!("array_insert: the position counts from 1 (or from -1 at the end); 0 isn't one (Spark's INVALID_INDEX_OF_ZERO)");
            }
            let (start, end) = (list.value_offsets()[r] as usize, list.value_offsets()[r + 1] as usize);
            let len = (end - start) as i64;
            let i = if p > 0 { p - 1 } else { len + p + 1 }; // (where the value goes, 0-based: before the front when negative)
            let long = if i < 0 { (len + 1).saturating_sub(i) } else { (len + 1).max(i.saturating_add(1)) };
            if long > LONGEST || at + long > i32::MAX as i64 {
                return exec_err!("array_insert: {long} elements, past the longest array ({LONGEST})");
            }
            if i < 0 {
                out.try_extend(1, r, r + 1)?;
                out.try_extend_nulls((-i) as usize)?;
                out.try_extend(0, start, end)?;
            } else if i >= len {
                out.try_extend(0, start, end)?;
                out.try_extend_nulls((i - len) as usize)?;
                out.try_extend(1, r, r + 1)?;
            } else {
                let cut = start + i as usize;
                out.try_extend(0, start, cut)?;
                out.try_extend(1, r, r + 1)?;
                out.try_extend(0, cut, end)?;
            }
            at += long;
            offsets.push(at as i32);
            valid.push(true);
        }
        let values = datafusion::arrow::array::make_array(out.freeze());
        let list = ListArray::try_new(field.clone(), OffsetBuffer::new(offsets.into()), values, Some(NullBuffer::from(valid)))?;
        Ok(ColumnarValue::Array(Arc::new(list)))
    }
}

/// `sequence(start, stop[, step])`: of whole numbers, `start` to `stop`, both included, by `step` (1 when `start` is at most
/// `stop`, else -1); of dates or timestamps, the same by an interval (`Steps`), a day at a time by default. NULL where an
/// argument is NULL. A step that leads away from `stop`, or a step of 0 between two different numbers (or of any step of 0
/// for dates and timestamps), is refused, as Spark refuses it (`Illegal sequence boundaries`), and so is a sequence longer
/// than Spark's longest array. A batch's arrays are held to `cap` bytes, a share of the session's query memory
/// (`string_agg::cap`), counted before they are built: they are built whole, outside the pool, in one loop (12-02 audit M8:
/// `sequence(1, 2000000000)` was one 16 GB array, and the OS killed the node before its memory watch could stop the query).
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkSequence {
    signature: Signature,
    cap: usize,
}

impl SparkSequence {
    pub(super) fn new(cap: usize) -> Self {
        SparkSequence { signature: Signature::user_defined(Volatility::Immutable), cap }
    }
}

/// Microseconds in a day.
const DAY: i64 = 86_400_000_000;

/// A sequence's length and values, or why Spark refuses it.
fn sequence(start: i64, stop: i64, step: Option<i64>) -> std::result::Result<(i64, impl Iterator<Item = i64>), String> {
    let step = step.unwrap_or(if start <= stop { 1 } else { -1 });
    if (step > 0 && start > stop) || (step < 0 && start < stop) || (step == 0 && start != stop) {
        return Err(format!("sequence: Illegal sequence boundaries: {start} to {stop} by {step}"));
    }
    let len = if step == 0 { 1 } else { (i128::from(stop) - i128::from(start)) / i128::from(step) + 1 };
    if len > i128::from(LONGEST) {
        return Err(format!("sequence: {len} elements, past the longest array ({LONGEST})"));
    }
    let len = len as i64;
    Ok((len, (0..len).map(move |i| start + i * step)))
}

/// `add_months` of a moment in microseconds: its date's months added as Spark's `add_months` adds them (the day clamped to
/// the month's last), and its time of day kept. None past the range of dates.
fn add_months(micros: i64, months: i64) -> Option<i64> {
    let date = NaiveDate::from_num_days_from_ce_opt(i32::try_from(micros.div_euclid(DAY) + 719_163).ok()?)?;
    let total = i64::from(date.year()) * 12 + i64::from(date.month0()) + months;
    let (year, month) = (i32::try_from(total.div_euclid(12)).ok()?, total.rem_euclid(12) as u32 + 1);
    let day = (1..=date.day()).rev().find_map(|d| NaiveDate::from_ymd_opt(year, month, d))?;
    Some((i64::from(day.num_days_from_ce()) - 719_163) * DAY + micros.rem_euclid(DAY))
}

/// A sequence of dates or timestamps: its `k`th value is `start` plus `k` months (`add_months`, counted from the start, not
/// from the last value), then `k` steps of the interval's days and time, while it is within `stop` (both included). A date
/// is its days, a timestamp its microseconds: `start` is in microseconds, `stop` in the unit the values count.
#[derive(Clone)]
struct Steps {
    start: i64,
    stop: i64,
    months: i64,
    micros: i64,
    dates: bool,
    up: bool,
    k: i64,
}

impl Steps {
    /// The `k`th value in microseconds (None past the range of dates).
    fn at(&self, k: i64) -> Option<i64> {
        let mut at = self.start;
        if self.months != 0 {
            at = add_months(at, k.checked_mul(self.months)?)?;
        }
        at.checked_add(k.checked_mul(self.micros)?)
    }
}

impl Iterator for Steps {
    type Item = i64;
    fn next(&mut self) -> Option<i64> {
        let at = self.at(self.k)?;
        let v = if self.dates { at.div_euclid(DAY) } else { at };
        if (self.up && v > self.stop) || (!self.up && v < self.stop) {
            return None;
        }
        self.k += 1;
        Some(v)
    }
}

/// A sequence of dates (`dates`: in days) or timestamps (in microseconds) from `start` to `stop` by `months` and `micros`
/// (the step's time and days), its length and its values, or why Spark refuses it.
fn stepped(start: i64, stop: i64, months: i64, micros: i64, dates: bool) -> std::result::Result<(i64, Steps), String> {
    if months == 0 && micros == 0 {
        return Err("sequence: step must be a non-zero value".into());
    }
    if dates && micros % DAY != 0 {
        return Err("sequence step must be a day interval if start and end values are dates".into());
    }
    let up = if months != 0 { months > 0 } else { micros > 0 };
    if (up && start > stop) || (!up && start < stop) {
        return Err(format!("sequence: Illegal sequence boundaries: {start} to {stop} by {months} months and {micros} microseconds"));
    }
    let steps = Steps { start: if dates { start * DAY } else { start }, stop, months, micros, dates, up, k: 0 };
    let len = if months == 0 {
        // (a step of time alone is counted, not walked: the count is the span over the step)
        let by = if dates { micros / DAY } else { micros };
        (i128::from(stop) - i128::from(start)) / i128::from(by) + 1
    } else {
        steps.clone().take(LONGEST as usize + 1).count() as i128
    };
    if len > i128::from(LONGEST) {
        return Err(format!("sequence: {len} elements, past the longest array ({LONGEST})"));
    }
    Ok((len as i64, steps))
}

/// The element type of a sequence's values: a date's or a timestamp's own, else whole numbers.
fn element_of(t: &DataType) -> DataType {
    match t {
        DataType::Date32 => DataType::Date32,
        DataType::Timestamp(..) => DataType::Timestamp(TimeUnit::Microsecond, None),
        _ => DataType::Int64,
    }
}

/// The sequence of row `r`, its length and values: whole numbers, or dates and timestamps by the interval step (1 day when
/// there is none).
fn row(arrays: &[ArrayRef], r: usize, elem: &DataType) -> std::result::Result<(i64, Box<dyn Iterator<Item = i64>>), String> {
    if *elem == DataType::Int64 {
        let ints = arrays.iter().map(|a| a.as_primitive::<Int64Type>().value(r)).collect::<Vec<_>>();
        let (len, values) = sequence(ints[0], ints[1], ints.get(2).copied())?;
        let values: Box<dyn Iterator<Item = i64>> = Box::new(values);
        return Ok((len, values));
    }
    let dates = *elem == DataType::Date32;
    let (months, micros) = match arrays.get(2) {
        Some(step) => {
            let iv = step.as_primitive::<IntervalMonthDayNanoType>().value(r);
            (i64::from(iv.months), i64::from(iv.days) * DAY + iv.nanoseconds / 1_000)
        }
        None => (0, DAY),
    };
    let (start, stop) = if dates {
        (i64::from(arrays[0].as_primitive::<Date32Type>().value(r)), i64::from(arrays[1].as_primitive::<Date32Type>().value(r)))
    } else {
        (arrays[0].as_primitive::<TimestampMicrosecondType>().value(r), arrays[1].as_primitive::<TimestampMicrosecondType>().value(r))
    };
    let (len, steps) = stepped(start, stop, months, micros, dates)?;
    let values: Box<dyn Iterator<Item = i64>> = Box::new(steps);
    Ok((len, values))
}

impl ScalarUDFImpl for SparkSequence {
    fn name(&self) -> &str {
        "spark_sequence"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        if !matches!(types.len(), 2 | 3) {
            return plan_err!("sequence takes a start, a stop and a step: sequence(start, stop[, step])");
        }
        if let Some(t) = types[..2].iter().find(|t| matches!(t, DataType::Date32 | DataType::Date64 | DataType::Timestamp(..))) {
            let elem = element_of(t);
            if let DataType::Timestamp(_, Some(_)) = t {
                return plan_err!("sequence of timestamps with a time zone: not yet here; one without a zone is");
            }
            let ends = |x: &DataType| x.is_null() || matches!(x, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) || (elem == DataType::Date32 && matches!(x, DataType::Date32 | DataType::Date64)) || (elem != DataType::Date32 && matches!(x, DataType::Timestamp(..)));
            if !types[..2].iter().all(ends) {
                return plan_err!("sequence of dates or timestamps takes one kind at both ends, not {}, {}", types[0], types[1]);
            }
            if let Some(step) = types.get(2) {
                if !matches!(step, DataType::Interval(_) | DataType::Null) {
                    return plan_err!("sequence of dates or timestamps steps by an interval, not {step}");
                }
            }
            let mut out = vec![elem.clone(), elem];
            if types.len() == 3 {
                out.push(DataType::Interval(IntervalUnit::MonthDayNano));
            }
            return Ok(out);
        }
        if let Some(t) = types.iter().find(|t| !t.is_integer() && !t.is_null()) {
            return plan_err!("sequence takes whole numbers, not {t}");
        }
        Ok(vec![DataType::Int64; types.len()])
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        Ok(DataType::List(Arc::new(Field::new_list_field(types.first().map_or(DataType::Int64, element_of), true))))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let arrays = args.args.iter().map(|a| a.to_array(n)).collect::<Result<Vec<ArrayRef>>>()?;
        let elem = element_of(arrays[0].data_type());
        let (mut flat, mut offsets, mut valid, mut total) = (Vec::<i64>::new(), Vec::with_capacity(n + 1), Vec::with_capacity(n), 0i64);
        offsets.push(0i32);
        for r in 0..n {
            if arrays.iter().any(|a| a.is_null(r)) {
                valid.push(false);
                offsets.push(total as i32);
                continue;
            }
            match row(&arrays, r, &elem) {
                Ok((len, values)) => {
                    total += len; // (every row's in one list array, of 32-bit offsets)
                    if total > i64::from(i32::MAX) {
                        return exec_err!("sequence: {total} elements in all, past the longest array ({})", i32::MAX);
                    }
                    if total as u64 * 8 > self.cap as u64 {
                        return exec_err!(
                            "out of memory: sequence's {total} elements ({} MB) pass {} MB, an eighth of a partition's share of this node's memory for queries: {}",
                            (total as u64 * 8) >> 20,
                            self.cap >> 20,
                            crate::env::raise_memory()
                        );
                    }
                    flat.extend(values);
                }
                Err(why) => return exec_err!("{why}"),
            }
            valid.push(true);
            offsets.push(total as i32);
        }
        let values: ArrayRef = match &elem {
            DataType::Int64 => Arc::new(Int64Array::from(flat)),
            DataType::Date32 => Arc::new(Date32Array::from(flat.into_iter().map(|d| d as i32).collect::<Vec<_>>())),
            _ => Arc::new(TimestampMicrosecondArray::from(flat)),
        };
        let list = ListArray::try_new(Arc::new(Field::new_list_field(elem, true)), OffsetBuffer::new(offsets.into()), values, Some(NullBuffer::from(valid)))?;
        Ok(ColumnarValue::Array(Arc::new(list)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::Int64Type;

    fn insert(arr: Vec<Option<Vec<Option<i64>>>>, pos: Vec<Option<i64>>, v: Vec<Option<i64>>) -> Result<Vec<Option<Vec<Option<i64>>>>> {
        let f = SparkArrayInsert::new();
        let list = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(arr)) as ArrayRef;
        let n = list.len();
        let args: Vec<ArrayRef> = vec![list, Arc::new(Int64Array::from(pos)), Arc::new(Int64Array::from(v))];
        let fields = args.iter().map(|a| Arc::new(Field::new("x", a.data_type().clone(), true))).collect();
        let out = f.invoke_with_args(ScalarFunctionArgs {
            args: args.into_iter().map(ColumnarValue::Array).collect(),
            arg_fields: fields,
            number_rows: n,
            return_field: Arc::new(Field::new("r", f.return_type(&[DataType::List(Arc::new(Field::new_list_field(DataType::Int64, true))), DataType::Int64, DataType::Int64])?, true)),
            config_options: Default::default(),
        })?;
        let ColumnarValue::Array(a) = out else { unreachable!() };
        Ok(a.as_list::<i32>().iter().map(|l| l.map(|l| l.as_primitive::<Int64Type>().iter().collect())).collect())
    }

    #[test]
    fn array_insert_is_spark_s() {
        let a = |v: &[i64]| Some(v.iter().map(|&x| Some(x)).collect::<Vec<_>>());
        let base = || a(&[5, 3, 2, 1]);
        let one = |p: i64| insert(vec![base()], vec![Some(p)], vec![Some(9)]).unwrap().remove(0).unwrap();
        assert_eq!(one(2), [Some(5), Some(9), Some(3), Some(2), Some(1)]);
        assert_eq!(one(-1), [Some(5), Some(3), Some(2), Some(1), Some(9)]); // (after the last)
        assert_eq!(one(-4), [Some(5), Some(9), Some(3), Some(2), Some(1)]);
        assert_eq!(one(-5), [Some(9), Some(5), Some(3), Some(2), Some(1)]); // (before the first)
        assert_eq!(one(-6), [Some(9), None, Some(5), Some(3), Some(2), Some(1)]); // (the audit's case: Spark's answer)
        assert_eq!(one(6), [Some(5), Some(3), Some(2), Some(1), None, Some(9)]); // (past the end: padded)
        let rows = insert(vec![None, base(), a(&[])], vec![Some(1), None, Some(1)], vec![Some(9), Some(9), None]).unwrap();
        assert_eq!(rows, [None, None, Some(vec![None])]); // (a NULL array or position is NULL; a NULL value is inserted)
        assert!(insert(vec![base()], vec![Some(0)], vec![Some(9)]).unwrap_err().to_string().contains("0 isn't one"));
        assert!(insert(vec![base()], vec![Some(i64::MAX)], vec![Some(9)]).is_err(), "past the longest array");
        assert!(insert(vec![base()], vec![Some(i64::MIN)], vec![Some(9)]).is_err(), "before it, as far");
    }

    #[test]
    fn sequence_is_spark_s() {
        let seq = |a, b, s| sequence(a, b, s).map(|(n, v)| (n, v.collect::<Vec<_>>()));
        assert_eq!(seq(-2, 2, None), Ok((5, vec![-2, -1, 0, 1, 2]))); // (PySpark's docstrings)
        assert_eq!(seq(4, -4, Some(-2)), Ok((5, vec![4, 2, 0, -2, -4])));
        assert_eq!(seq(5, 1, None), Ok((5, vec![5, 4, 3, 2, 1]))); // (down by 1 when start is above stop)
        assert_eq!(seq(1, 10, Some(4)), Ok((3, vec![1, 5, 9]))); // (stop not reached exactly)
        assert_eq!(seq(3, 3, Some(0)), Ok((1, vec![3])));
        assert!(seq(1, 5, Some(-1)).unwrap_err().contains("Illegal sequence boundaries: 1 to 5 by -1"));
        assert!(seq(1, 5, Some(0)).is_err() && seq(i64::MIN, i64::MAX, None).is_err());
    }

    #[test]
    fn a_batch_s_sequences_are_held_to_their_share_of_memory() {
        // (counted before they are built: two rows of 100 elements, 1,600 bytes, pass a cap of 1,000; one row fits)
        let run = |stops: Vec<i64>| {
            let f = SparkSequence::new(1000);
            let n = stops.len();
            let args: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(vec![1; n])), Arc::new(Int64Array::from(stops))];
            let fields = args.iter().map(|a| Arc::new(Field::new("x", a.data_type().clone(), true))).collect();
            f.invoke_with_args(ScalarFunctionArgs {
                args: args.into_iter().map(ColumnarValue::Array).collect(),
                arg_fields: fields,
                number_rows: n,
                return_field: Arc::new(Field::new("r", f.return_type(&[DataType::Int64, DataType::Int64]).unwrap(), true)),
                config_options: Default::default(),
            })
        };
        assert!(run(vec![100]).is_ok());
        let err = run(vec![100, 100]).unwrap_err().to_string();
        assert!(err.contains("out of memory: sequence's 200 elements (0 MB) pass 0 MB"), "{err}");
        assert_eq!(crate::codes::of(&anyhow::anyhow!(err)), "53200", "out of memory, at every door");
    }

    /// A query's first value as text (`NULL` where it is), or its error.
    async fn text_of(ctx: &datafusion::prelude::SessionContext, sql: &str) -> datafusion::common::Result<String> {
        let batches = ctx.sql(sql).await?.collect().await?;
        let c = batches[0].column(0);
        Ok(if c.is_null(0) { "NULL".into() } else { datafusion::arrow::util::display::array_value_to_string(c, 0)? })
    }

    /// Spark's sequence of dates by an interval (`stepped`): each month step counted from the start, the day clamped to the
    /// month's last, a day by default, and the sequence down as well as up; a timestamp steps by its time. A step of 0, or
    /// one that leads away from the stop, is refused as Spark refuses it.
    #[tokio::test]
    async fn sequence_of_dates_is_spark_s() {
        let ctx = super::super::functions::add(datafusion::prelude::SessionContext::new());
        for (sql, want) in [
            ("spark_sequence(DATE '2018-01-01', DATE '2018-03-01', INTERVAL 1 MONTH)", "[2018-01-01, 2018-02-01, 2018-03-01]"),
            ("spark_sequence(DATE '2018-01-01', DATE '2018-03-01', INTERVAL '0 years 1 months')", "[2018-01-01, 2018-02-01, 2018-03-01]"),
            ("spark_sequence(DATE '2018-01-31', DATE '2018-04-30', INTERVAL 1 MONTH)", "[2018-01-31, 2018-02-28, 2018-03-31, 2018-04-30]"),
            ("spark_sequence(DATE '2018-03-01', DATE '2018-01-01', INTERVAL '-1 months')", "[2018-03-01, 2018-02-01, 2018-01-01]"),
            ("spark_sequence(DATE '2018-01-01', DATE '2018-01-03')", "[2018-01-01, 2018-01-02, 2018-01-03]"),
            ("spark_sequence(DATE '2018-01-01', DATE '2018-01-10', INTERVAL '3 days')", "[2018-01-01, 2018-01-04, 2018-01-07, 2018-01-10]"),
            ("array_length(spark_sequence(TIMESTAMP '2018-01-01 10:00:00', TIMESTAMP '2018-01-01 12:00:00', INTERVAL '1 hours'))", "3"),
        ] {
            assert_eq!(text_of(&ctx, &format!("SELECT {sql}")).await.unwrap(), want, "{sql}");
        }
        for (sql, said) in [
            ("spark_sequence(DATE '2018-01-01', DATE '2018-03-01', INTERVAL '0 months')", "non-zero"),
            ("spark_sequence(DATE '2018-03-01', DATE '2018-01-01', INTERVAL 1 MONTH)", "Illegal sequence boundaries"),
            ("spark_sequence(DATE '2018-01-01', DATE '2018-03-01', INTERVAL '-1 months')", "Illegal sequence boundaries"),
        ] {
            let refused = text_of(&ctx, &format!("SELECT {sql}")).await.err().map(|e| e.to_string()).unwrap_or_default();
            assert!(refused.contains(said), "{sql}: {refused}");
        }
    }
}
