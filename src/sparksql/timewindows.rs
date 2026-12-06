//! Spark's time windows, one definition both doors call: pondra.spark's `F.window`, `F.session_window` and
//! `F.window_time`, and Spark SQL's `window(…)`, `session_window(…)` and `window_time(…)`, which the turn writes with these
//! (`sparksql::time_windows`). `spark_windows` gives the tumbling or sliding windows a time falls in (a list, which an
//! `unnest` makes a row each), `spark_session_window` a time's own session before any merge, `spark_sessions` (a window
//! function) each row's session once the sessions of its group that overlap are merged, and `spark_window_time` a window's
//! last moment, its end less a microsecond. A window is a struct of `start` and `end`, of its time's type, as Spark's is.
use datafusion::arrow::array::{Array, ArrayRef, AsArray, ListArray, PrimitiveArray, StructArray};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::datatypes::{DataType, DurationMicrosecondType, Field, FieldRef, Fields, IntervalMonthDayNanoType, IntervalUnit, TimeUnit, TimestampMicrosecondType};
use datafusion::common::{exec_err, plan_err, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::function::{PartitionEvaluatorArgs, WindowUDFFieldArgs};
use datafusion::logical_expr::{ColumnarValue, PartitionEvaluator, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility, WindowUDFImpl};
use std::sync::Arc;

/// Each unit a window's length may name (singular here; a plural takes an `s`), in microseconds.
const UNITS: [(&str, i64); 7] = [
    ("microsecond", 1), ("millisecond", 1_000), ("second", 1_000_000), ("minute", 60_000_000), ("hour", 3_600_000_000), ("day", 86_400_000_000), ("week", 604_800_000_000),
];

/// The most windows one time may fall in (a day's every second is 86,400): past it a window this wide, sliding this little,
/// is refused, where Spark's would make the rows until its memory ran out.
const MOST_WINDOWS: i64 = 1_000_000;

/// The most windows one batch may build (about 256 MB of starts and ends): past it the batch is refused before any is made.
const MOST_BATCH_WINDOWS: i64 = 16_000_000;

/// A length as Spark's windows read its text (`IntervalUtils.stringToInterval`): `[interval] n unit [n unit …]`, any case,
/// each `n` a whole number with its sign (a second's may have a fraction) and each unit one of `UNITS` or its plural, their
/// sum in microseconds. Months and years are refused as Spark refuses them: a window's length is fixed.
pub(super) fn duration(text: &str) -> std::result::Result<i64, String> {
    let cannot = || format!("Unable to parse '{text}' as a length: n unit, … (microsecond, millisecond, second, minute, hour, day, week), as Spark takes it");
    let lower = text.trim().to_lowercase();
    let mut words = lower.split_whitespace().peekable();
    if words.peek() == Some(&"interval") {
        words.next();
    }
    let (mut micros, mut months, mut any) = (0i128, 0i64, false);
    while let Some(number) = words.next() {
        let unit = words.next().ok_or_else(cannot)?;
        let unit = unit.strip_suffix('s').filter(|u| !u.is_empty()).unwrap_or(unit);
        let (negative, digits) = match number.as_bytes().first() {
            Some(b'-') => (true, &number[1..]),
            Some(b'+') => (false, &number[1..]),
            _ => (false, number),
        };
        let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
        let digit = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
        if whole.is_empty() || !digit(whole) || !digit(fraction) || (digits.contains('.') && (unit != "second" || fraction.len() > 9)) {
            return Err(cannot());
        }
        let whole: i128 = whole.parse().map_err(|_| cannot())?;
        let sign = if negative { -1 } else { 1 };
        any = true;
        match unit {
            "year" => months += (sign * whole * 12) as i64,
            "month" => months += (sign * whole) as i64,
            _ => {
                let (_, each) = UNITS.iter().find(|(name, _)| *name == unit).ok_or_else(cannot)?;
                let part = if fraction.is_empty() { 0 } else { format!("{fraction:0<9}")[..6].parse::<i128>().map_err(|_| cannot())? }; // (to the microsecond, as Spark keeps it)
                micros += sign * (whole * i128::from(*each) + part);
            }
        }
    }
    if !any {
        return Err(cannot());
    }
    if months != 0 {
        return Err(format!("Intervals greater than a month is not supported ({}).", text.trim()));
    }
    i64::try_from(micros).map_err(|_| cannot())
}

/// A time as the windows read it: a TIMESTAMP keeps its zone (Spark's TIMESTAMP_NTZ stays one), and a DATE or text is a
/// TIMESTAMP, as Spark casts them.
fn time_type(t: &DataType, call: &str) -> Result<DataType> {
    Ok(match t {
        DataType::Timestamp(_, zone) => DataType::Timestamp(TimeUnit::Microsecond, zone.clone()),
        DataType::Date32 | DataType::Date64 | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null => DataType::Timestamp(TimeUnit::Microsecond, None),
        other => return plan_err!("{call}: its time is a TIMESTAMP or a DATE, not {}", super::functions::spark_type(other)),
    })
}

/// A window's struct: its `start` and `end`, each of the time's type.
fn window_type(time: &DataType) -> DataType {
    DataType::Struct(Fields::from(vec![Field::new("start", time.clone(), true), Field::new("end", time.clone(), true)]))
}

/// A list of windows, as `spark_windows` and `spark_session_window` give them for one time.
fn windows_type(time: &DataType) -> DataType {
    DataType::List(Arc::new(Field::new_list_field(window_type(time), false)))
}

/// Windows, each a `start` and an `end` of `time`'s type (its zone, if any).
fn windows_of(time: &DataType, starts: Vec<i64>, ends: Vec<i64>, nulls: Option<NullBuffer>) -> Result<StructArray> {
    let zone = match time {
        DataType::Timestamp(_, zone) => zone.clone(),
        _ => None,
    };
    let column = |v: Vec<i64>| -> ArrayRef { Arc::new(PrimitiveArray::<TimestampMicrosecondType>::new(ScalarBuffer::from(v), nulls.clone()).with_timezone_opt(zone.clone())) };
    let DataType::Struct(fields) = window_type(time) else { unreachable!("a window is a struct") };
    Ok(StructArray::try_new(fields, vec![column(starts), column(ends)], nulls.clone())?)
}

/// A length given to `window` (its width, slide or start): text, as Spark's are written, or a whole number of microseconds.
fn length_type(t: &DataType) -> Result<DataType> {
    Ok(match t {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => DataType::Utf8,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 => DataType::Int64,
        _ => return plan_err!("The duration and time inputs to window must be an integer, long or string literal."),
    })
}

/// A length's microseconds, from the value written in the call.
fn length(v: &ScalarValue) -> Result<i64> {
    match v {
        ScalarValue::Utf8(Some(text)) => duration(text).map_err(DataFusionError::Plan),
        ScalarValue::Int64(Some(n)) => Ok(*n),
        _ => plan_err!("The duration and time inputs to window must be an integer, long or string literal."),
    }
}

/// `window`'s width, slide (the width, without one) and start (0), checked as Spark checks them; None while one of them
/// isn't known (not a literal).
fn lengths(values: &[Option<&ScalarValue>]) -> Result<Option<(i64, i64, i64)>> {
    let Some(width) = values.first().copied().flatten() else { return Ok(None) };
    let width = length(width)?;
    let slide = match values.get(1) {
        Some(Some(v)) => length(v)?,
        Some(None) => return Ok(None),
        None => width,
    };
    let start = match values.get(2) {
        Some(Some(v)) => length(v)?,
        Some(None) => return Ok(None),
        None => 0,
    };
    if width <= 0 {
        return plan_err!("The `window_duration` must be between (0, {}] (current value = {width}).", i64::MAX);
    }
    if slide <= 0 {
        return plan_err!("The `slide_duration` must be between (0, {}] (current value = {slide}).", i64::MAX);
    }
    if slide > width {
        return plan_err!("The `slide_duration`({slide}) must be <= the `window_duration`({width}).");
    }
    if start.unsigned_abs() >= slide.unsigned_abs() {
        return plan_err!("The `abs(start_time)`({}) must be < the `slide_duration`({slide}).", start.unsigned_abs());
    }
    let count = (i128::from(width) + i128::from(slide) - 1) / i128::from(slide);
    if count > i128::from(MOST_WINDOWS) {
        return plan_err!("window: a time falls in {count} windows {width} microseconds wide every {slide}; Pondra takes at most {MOST_WINDOWS}");
    }
    Ok(Some((width, slide, start)))
}

/// The windows `t` falls in, the latest first, as Spark lists them (`TimeWindowing`): the last start at or before it on the
/// slide's grid from `start` (a time before 1970 too), then each a slide earlier, while it still holds `t`.
fn windows(t: i64, width: i64, slide: i64, start: i64) -> impl Iterator<Item = (i64, i64)> {
    let (t, width, slide) = (i128::from(t), i128::from(width), i128::from(slide));
    let last = t - (t - i128::from(start)).rem_euclid(slide);
    let n = (width + slide - 1) / slide;
    (0..n)
        .map(move |i| (last - i * slide, last - i * slide + width))
        .filter(move |&(a, e)| a <= t && t < e)
        .filter_map(|(a, e)| Some((i64::try_from(a).ok()?, i64::try_from(e).ok()?)))
}

/// Spark's `window(time, width[, slide[, start]])` as `spark_windows`: the list of windows the time falls in (a tumbling
/// window, without a slide; with one, each window of the width whose start is on the slide's grid), none for a NULL time,
/// so its row goes, as Spark drops it. The turn and `F.window` call it in an `unnest`, a row per window.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkWindows {
    signature: Signature,
}

impl SparkWindows {
    pub(super) fn new() -> SparkWindows {
        SparkWindows { signature: Signature::user_defined(Volatility::Immutable) }
    }
}

impl ScalarUDFImpl for SparkWindows {
    fn name(&self) -> &str {
        "spark_windows"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let [time, rest @ ..] = types else { return plan_err!("window(time, width[, slide[, start]])") };
        if rest.is_empty() || rest.len() > 3 {
            return plan_err!("window takes 2 to 4 arguments: window(time, width[, slide[, start]])");
        }
        std::iter::once(time_type(time, "window")).chain(rest.iter().map(length_type)).collect()
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        Ok(windows_type(&types[0]))
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        lengths(&args.scalar_arguments[1..])?; // (refused at planning, as Spark's analysis refuses them)
        Ok(Arc::new(Field::new(self.name(), windows_type(args.arg_fields[0].data_type()), false)))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let written = args.args[1..]
            .iter()
            .map(|a| match a {
                ColumnarValue::Scalar(v) => Ok(v),
                ColumnarValue::Array(_) => plan_err!("The duration and time inputs to window must be an integer, long or string literal."),
            })
            .collect::<Result<Vec<_>>>()?;
        let Some((width, slide, start)) = lengths(&written.into_iter().map(Some).collect::<Vec<_>>())? else {
            return exec_err!("window: its lengths are written in the call");
        };
        let times = args.args[0].to_array(n)?;
        let time = times.data_type().clone();
        let times = times.as_primitive::<TimestampMicrosecondType>();
        let rows = times.len() - times.null_count();
        let per_row = (i128::from(width) + i128::from(slide) - 1) / i128::from(slide);
        let total = per_row * rows as i128; // (in i128: a batch's windows can't overflow it)
        if total > i128::from(MOST_BATCH_WINDOWS) {
            return Err(crate::codes::for_datafusion(crate::codes::coded("54000", format!("window: a batch of {rows} times falls in up to {total} windows ({per_row} each); Pondra builds at most {MOST_BATCH_WINDOWS} a batch: use a wider slide"))));
        }
        let (mut starts, mut ends, mut offsets) = (vec![], vec![], Vec::with_capacity(n + 1));
        offsets.push(0i32);
        for t in times.iter() {
            for (a, e) in t.into_iter().flat_map(|t| windows(t, width, slide, start)) {
                starts.push(a);
                ends.push(e);
            }
            offsets.push(i32::try_from(starts.len()).map_err(|_| DataFusionError::Execution("window: more windows than a batch holds".into()))?);
        }
        let item = Arc::new(Field::new_list_field(window_type(&time), false));
        Ok(ColumnarValue::Array(Arc::new(ListArray::try_new(item, OffsetBuffer::new(offsets.into()), Arc::new(windows_of(&time, starts, ends, None)?), None)?)))
    }
}

/// A session's gap: text, as Spark's are written, or an interval.
fn gap_type(t: &DataType) -> Result<DataType> {
    Ok(match t {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null => DataType::Utf8,
        DataType::Interval(_) => DataType::Interval(IntervalUnit::MonthDayNano),
        DataType::Duration(_) => DataType::Duration(TimeUnit::Microsecond),
        other => return plan_err!("session_window(time, gap): its gap is a length, as '5 minutes', not {}", super::functions::spark_type(other)),
    })
}

/// Each row's gap in microseconds (None for a NULL one).
fn gaps(gap: &ArrayRef) -> Result<Vec<Option<i64>>> {
    let months = |text: &str| DataFusionError::Execution(format!("Intervals greater than a month is not supported ({text})."));
    Ok(match gap.data_type() {
        DataType::Utf8 => gap.as_string::<i32>().iter().map(|g| g.map(|g| duration(g).map_err(DataFusionError::Execution)).transpose()).collect::<Result<_>>()?,
        DataType::Interval(IntervalUnit::MonthDayNano) => gap
            .as_primitive::<IntervalMonthDayNanoType>()
            .iter()
            .map(|g| g.map(|g| if g.months != 0 { Err(months(&format!("{} months", g.months))) } else { Ok(i64::from(g.days) * 86_400_000_000 + g.nanoseconds / 1_000) }).transpose())
            .collect::<Result<_>>()?,
        DataType::Duration(TimeUnit::Microsecond) => gap.as_primitive::<DurationMicrosecondType>().iter().collect(),
        DataType::Null => vec![None; gap.len()],
        other => return exec_err!("session_window: a gap of {other}"),
    })
}

/// Each row's own session: from its time to its time and its gap; None for a NULL time or gap, or a gap that isn't longer
/// than nothing (Spark drops those rows).
fn own_sessions(args: &[ArrayRef]) -> Result<Vec<Option<(i64, i64)>>> {
    let times = args[0].as_primitive::<TimestampMicrosecondType>();
    let gaps = gaps(&args[1])?;
    Ok(times.iter().zip(gaps).map(|(t, g)| match (t, g) {
        (Some(t), Some(g)) if g > 0 => Some((t, t.checked_add(g)?)),
        _ => None,
    }).collect())
}

/// Spark's `session_window(time, gap)` where nothing groups by it, as `spark_session_window`: a list of the row's own
/// session, from its time to its time and its gap (empty for a NULL time or a gap of nothing, so the row goes, as Spark's).
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkSessionWindow {
    signature: Signature,
}

impl SparkSessionWindow {
    pub(super) fn new() -> SparkSessionWindow {
        SparkSessionWindow { signature: Signature::user_defined(Volatility::Immutable) }
    }
}

impl ScalarUDFImpl for SparkSessionWindow {
    fn name(&self) -> &str {
        "spark_session_window"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let [time, gap] = types else { return plan_err!("session_window takes 2 arguments: session_window(time, gap)") };
        Ok(vec![time_type(time, "session_window")?, gap_type(gap)?])
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        Ok(windows_type(&types[0]))
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        if let Some(Some(ScalarValue::Utf8(Some(text)))) = args.scalar_arguments.get(1) {
            duration(text).map_err(DataFusionError::Plan)?; // (a gap written in the call is read at planning)
        }
        Ok(Arc::new(Field::new(self.name(), windows_type(args.arg_fields[0].data_type()), false)))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let columns = args.args.iter().map(|a| a.to_array(n)).collect::<Result<Vec<_>>>()?;
        let time = columns[0].data_type().clone();
        let (mut starts, mut ends, mut offsets) = (vec![], vec![], Vec::with_capacity(n + 1));
        offsets.push(0i32);
        for session in own_sessions(&columns)? {
            if let Some((s, e)) = session {
                starts.push(s);
                ends.push(e);
            }
            offsets.push(starts.len() as i32); // (a row each: none for a row without a session)
        }
        let item = Arc::new(Field::new_list_field(window_type(&time), false));
        Ok(ColumnarValue::Array(Arc::new(ListArray::try_new(item, OffsetBuffer::new(offsets.into()), Arc::new(windows_of(&time, starts, ends, None)?), None)?)))
    }
}

/// Spark's `session_window(time, gap)` where a select groups by it, as the window function `spark_sessions(time, gap) OVER
/// (PARTITION BY the select's other keys)`: each row's session once the sessions of its partition are merged, in order of
/// their starts, while the next starts before the merged one ends (or as it ends); its end the latest of theirs. A row
/// without one (a NULL time, a gap of nothing) gets NULL, which the turn's select then leaves out.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkSessions {
    signature: Signature,
}

impl SparkSessions {
    pub(super) fn new() -> SparkSessions {
        SparkSessions { signature: Signature::user_defined(Volatility::Immutable) }
    }
}

impl WindowUDFImpl for SparkSessions {
    fn name(&self) -> &str {
        "spark_sessions"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let [time, gap] = types else { return plan_err!("session_window takes 2 arguments: session_window(time, gap)") };
        Ok(vec![time_type(time, "session_window")?, gap_type(gap)?])
    }
    fn partition_evaluator(&self, _args: PartitionEvaluatorArgs) -> Result<Box<dyn PartitionEvaluator>> {
        Ok(Box::new(Sessions))
    }
    fn field(&self, args: WindowUDFFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(args.name(), window_type(args.input_fields()[0].data_type()), true)))
    }
}

/// The evaluator of `spark_sessions`: a partition's rows at once, in any order.
#[derive(Debug)]
struct Sessions;

impl PartitionEvaluator for Sessions {
    fn uses_window_frame(&self) -> bool {
        false
    }
    fn supports_bounded_execution(&self) -> bool {
        false
    }
    fn evaluate_all(&mut self, values: &[ArrayRef], n: usize) -> Result<ArrayRef> {
        let time = values[0].data_type().clone();
        let own = own_sessions(values)?;
        let mut order: Vec<usize> = (0..n).filter(|&i| own[i].is_some()).collect();
        order.sort_by_key(|&i| own[i]);
        let (mut starts, mut ends) = (vec![0i64; n], vec![0i64; n]);
        let mut at = 0;
        while at < order.len() {
            let (start, mut end) = own[order[at]].expect("kept: a session");
            let mut last = at + 1;
            while let Some(&(s, e)) = order.get(last).and_then(|&i| own[i].as_ref()) {
                if s > end {
                    break;
                }
                end = end.max(e);
                last += 1;
            }
            for &i in &order[at..last] {
                (starts[i], ends[i]) = (start, end);
            }
            at = last;
        }
        let nulls = NullBuffer::from(own.iter().map(Option::is_some).collect::<Vec<_>>());
        Ok(Arc::new(windows_of(&time, starts, ends, Some(nulls))?))
    }
}

/// Spark's `window_time(window)` as `spark_window_time`: the window's last moment, its end less a microsecond (a time in
/// it, as an event time of what the window's row sums), of the end's type; NULL for a NULL window.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkWindowTime {
    signature: Signature,
}

impl SparkWindowTime {
    pub(super) fn new() -> SparkWindowTime {
        SparkWindowTime { signature: Signature::user_defined(Volatility::Immutable) }
    }
}

/// A window's `end` (a struct's field of that name), the type window_time takes.
fn end_type(t: &DataType) -> Option<DataType> {
    match t {
        DataType::Struct(fields) => fields.iter().find(|f| f.name() == "end").map(|f| f.data_type().clone()).filter(|t| matches!(t, DataType::Timestamp(..))),
        _ => None,
    }
}

impl ScalarUDFImpl for SparkWindowTime {
    fn name(&self) -> &str {
        "spark_window_time"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types {
            [w] if end_type(w).is_some() => Ok(vec![w.clone()]),
            [w] => plan_err!("window_time(window) takes a window (a struct of start and end, as window(…) gives), not {}", super::functions::spark_type(w)),
            _ => plan_err!("window_time takes 1 argument: window_time(window)"),
        }
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        match end_type(&types[0]) {
            Some(DataType::Timestamp(_, zone)) => Ok(DataType::Timestamp(TimeUnit::Microsecond, zone)),
            _ => plan_err!("window_time(window) takes a window"),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let to = args.return_field.data_type().clone();
        let windows = args.args[0].to_array(args.number_rows)?;
        let windows = windows.as_struct();
        let end = datafusion::arrow::compute::cast(windows.column_by_name("end").expect("a window's end"), &to)?;
        let end = end.as_primitive::<TimestampMicrosecondType>();
        let nulls = NullBuffer::union(windows.nulls(), end.nulls());
        let last = PrimitiveArray::<TimestampMicrosecondType>::new(end.values().iter().map(|e| e.saturating_sub(1)).collect(), nulls).with_data_type(to);
        Ok(ColumnarValue::Array(Arc::new(last)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Spark's answers (PySpark 4.0.1): lengths as its text reads them, the windows a time falls in (the latest first; a time
    /// before 1970 on the same grid), and sessions merged while the next starts by the merged one's end.
    #[test]
    fn time_windows_are_spark_s() {
        let s = 1_000_000;
        assert_eq!(duration("5 seconds"), Ok(5 * s));
        assert_eq!(duration(" interval 1 Hour 30 minutes "), Ok(5_400 * s));
        assert_eq!(duration("1 hour -30 minutes"), Ok(1_800 * s));
        assert_eq!(duration("1.5 seconds"), Ok(1_500_000));
        assert_eq!(duration("+5 second"), Ok(5 * s));
        assert_eq!(duration("2 weeks"), Ok(14 * 86_400 * s));
        assert_eq!(duration("10 microseconds 500 milliseconds"), Ok(500_010));
        for bad in ["5", "10 mins", "1.5 hours", "", "five seconds", "1 second 2"] {
            assert!(duration(bad).unwrap_err().starts_with("Unable to parse"), "{bad}");
        }
        assert_eq!(duration("1 month"), Err("Intervals greater than a month is not supported (1 month).".into()));
        assert!(duration("0 months 5 seconds").is_ok());
        let at = |t: i64, w: i64, sl: i64, st: i64| windows(t * s, w * s, sl * s, st * s).map(|(a, e)| (a / s, e / s)).collect::<Vec<_>>();
        assert_eq!(at(7, 5, 5, 0), [(5, 10)]);
        assert_eq!(at(7, 10, 5, 0), [(5, 15), (0, 10)]);
        assert_eq!(at(7, 10, 5, 2), [(7, 17), (2, 12)]);
        assert_eq!(at(-2, 5, 5, 0), [(-5, 0)]); // (1969-12-31 23:59:58)
        assert_eq!(at(-2, 10, 5, 2), [(-3, 7), (-8, 2)]);
        // ('90 minutes', '1 hour', '-10 minutes' at 09:00:07: [08:50, 10:20) and [07:50, 09:20))
        assert_eq!(at(9 * 3600 + 7, 5400, 3600, -600), [(8 * 3600 + 3000, 10 * 3600 + 1200), (7 * 3600 + 3000, 9 * 3600 + 1200)]);
        let lit = |t: &str| ScalarValue::Utf8(Some(t.into()));
        let checked = |w: &str, sl: &str, st: &str| lengths(&[Some(&lit(w)), Some(&lit(sl)), Some(&lit(st))]).map_err(|e| e.to_string());
        assert_eq!(checked("10 seconds", "5 seconds", "2 seconds"), Ok(Some((10 * s, 5 * s, 2 * s))));
        assert!(checked("0 seconds", "0 seconds", "0 seconds").unwrap_err().contains("The `window_duration` must be between (0, 9223372036854775807] (current value = 0)"));
        assert!(checked("5 seconds", "10 seconds", "0 seconds").unwrap_err().contains("The `slide_duration`(10000000) must be <= the `window_duration`(5000000)"));
        assert!(checked("5 seconds", "5 seconds", "6 seconds").unwrap_err().contains("The `abs(start_time)`(6000000) must be < the `slide_duration`(5000000)"));
        assert!(checked("1 day", "1 microsecond", "0 seconds").unwrap_err().contains("at most"));
        // (sessions of a 5 s gap: 07 and 12 merge, as 12 starts as 07's ends, and 17; 22.000001 starts past 22)
        let t = |x: f64| (x * 1e6).round() as i64;
        let times: ArrayRef = Arc::new(PrimitiveArray::<TimestampMicrosecondType>::from(vec![Some(t(17.0)), Some(t(7.0)), None, Some(t(22.000001)), Some(t(12.0))]));
        let gap: ArrayRef = Arc::new(datafusion::arrow::array::StringArray::from(vec![Some("5 seconds"), Some("5 seconds"), Some("5 seconds"), Some("5 seconds"), Some("10 seconds")]));
        let got = Sessions.evaluate_all(&[times, gap], 5).unwrap();
        let got = got.as_struct();
        let (starts, ends) = (got.column(0).as_primitive::<TimestampMicrosecondType>(), got.column(1).as_primitive::<TimestampMicrosecondType>());
        let rows: Vec<Option<(i64, i64)>> = (0..5).map(|i| got.is_valid(i).then(|| (starts.value(i), ends.value(i)))).collect();
        assert_eq!(rows, [Some((t(7.0), t(22.0))), Some((t(7.0), t(22.0))), None, Some((t(22.000001), t(27.000001))), Some((t(7.0), t(22.0)))]);
    }

    /// A batch whose windows would run past `MOST_BATCH_WINDOWS` is refused before any is built, and a small batch still gets
    /// its windows (two a row).
    #[test]
    fn a_batch_of_too_many_windows_is_refused_not_built() {
        let call = |times: Vec<Option<i64>>, width: &str, slide: &str| {
            let n = times.len();
            let times: ArrayRef = Arc::new(datafusion::arrow::array::TimestampMicrosecondArray::from(times));
            let text = |t: &str| ColumnarValue::Scalar(ScalarValue::Utf8(Some(t.into())));
            let field = |name: &str| Arc::new(Field::new(name, DataType::Utf8, true));
            SparkWindows::new().invoke_with_args(ScalarFunctionArgs {
                args: vec![ColumnarValue::Array(times.clone()), text(width), text(slide)],
                arg_fields: vec![Arc::new(Field::new("t", times.data_type().clone(), true)), field("w"), field("s")],
                number_rows: n,
                return_field: Arc::new(Field::new("r", DataType::Null, true)),
                config_options: Default::default(),
            })
        };
        let err = call(vec![Some(1_000_000_000); 8192], "1 day", "1 second").unwrap_err();
        assert_eq!(crate::codes::of(&anyhow::anyhow!(err)), "54000", "8,192 days' seconds, refused");
        let small = call(vec![Some(7_000_000), Some(12_000_000), Some(22_000_000)], "10 seconds", "5 seconds").unwrap();
        let ColumnarValue::Array(small) = small else { unreachable!("an array of windows") };
        let list = small.as_list::<i32>();
        assert_eq!(list.len(), 3);
        assert_eq!(list.values().len(), 6, "2 windows a row, 6 in all");
    }
}
