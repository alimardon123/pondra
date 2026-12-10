//! Spark's session time zone, as one rule both doors call (12-01 audit M2). A TIMESTAMP is an instant, as Pondra keeps
//! it (UTC's microseconds), so the session's zone matters only where Spark reads wall-clock time as an instant, or an
//! instant as wall-clock time (l2-wip/spark-tz-plan.md):
//! - `spark_wall(x, zone)`: a TIMESTAMP as its wall-clock time in `zone` (what `hour`, `date_format`, `to_date` and a
//!   shown row read), and a timestamp inside a struct, an array or a map too (one zone for the whole value); a date or
//!   text is wall-clock time already, and is as it was, as anything else is (a number a cast to text reads).
//! - `spark_instant(x, zone[, near])`: wall-clock time in `zone` as its instant: a TIMESTAMP's own fields (what
//!   `date_trunc` makes of `spark_wall`'s), a date's midnight, or text's date and time (`'2015-07-22 10:00:00'`); text that
//!   names its own zone or offset (`…Z`, `…+02:00`) is that instant. Fields in an overlap keep `near`'s offset where it is
//!   one of the two, as Java's `ZonedDateTime.truncatedTo` keeps the offset of the instant it truncates (Spark's
//!   `date_trunc` to the day or finer).
//! - `spark_timestamp(x, zone[, pattern])`: Spark's `CAST(x AS TIMESTAMP)` and `to_timestamp(x[, pattern])` in `zone`:
//!   a TIMESTAMP is the instant it is, a date or text as `spark_instant` reads it (text in Spark's `pattern`, Java's
//!   letters, `yyyy-MM-dd`, where one is given), and a number its seconds since 1970. `spark_try_timestamp(x, zone, pattern)`
//!   is the same as `try_to_timestamp(x, pattern)`: NULL where the text is no timestamp in the pattern.
//!
//! In a gap (the hour a spring skips) wall-clock time is read with the offset before it, so it moves past the gap, and
//! in an overlap as the earlier instant, as Java's `ZonedDateTime.of` reads them.
use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Offset, TimeZone, Utc};
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::{new_null_array, Array, ArrayRef, AsArray, FixedSizeListArray, LargeListArray, ListArray, MapArray, StructArray, TimestampMicrosecondArray};
use datafusion::arrow::datatypes::{DataType, Date32Type, Float64Type, Int64Type, TimeUnit, TimestampMicrosecondType};
use datafusion::arrow::datatypes::{Field, FieldRef};
use datafusion::common::{exec_err, plan_err, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::{cast, ColumnarValue, Expr, LogicalPlan, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::sql::sqlparser::ast;
use std::ops::ControlFlow;
use std::sync::Arc;

/// Which way a function reads its value: see the module's words.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) enum Way {
    Wall,
    Instant,
    Cast,
}

/// The three, by name.
pub(super) const ZONES: [(&str, Way); 4] = [("spark_wall", Way::Wall), ("spark_instant", Way::Instant), ("spark_timestamp", Way::Cast), ("spark_try_timestamp", Way::Cast)];

#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkZone {
    name: &'static str,
    way: Way,
    signature: Signature,
}

impl SparkZone {
    pub(super) fn new(name: &'static str, way: Way) -> Self {
        SparkZone { name, way, signature: Signature::user_defined(Volatility::Immutable) }
    }
}

// (the instant of wall-clock time in a zone, and of text: the write's reading of a marked value too, `casts::zoned`)
pub(super) use crate::casts::{instant, text_instant};

/// The instant of wall-clock time `local` in `tz` where it keeps the offset the instant `near` has there: in an overlap,
/// the one of its two instants with that offset (Java's `ZonedDateTime.truncatedTo`); anywhere else as `instant` reads it.
pub(super) fn instant_near(local: NaiveDateTime, tz: &Tz, near: NaiveDateTime) -> DateTime<Utc> {
    match tz.from_local_datetime(&local) {
        chrono::LocalResult::Ambiguous(_, b) if b.offset().fix() == tz.offset_from_utc_datetime(&near).fix() => b.to_utc(),
        chrono::LocalResult::Ambiguous(a, _) => a.to_utc(),
        _ => instant(local, tz),
    }
}

/// The wall-clock time in `tz` of the instant `utc` (UTC's own wall-clock time).
pub(super) fn wall(utc: NaiveDateTime, tz: &Tz) -> NaiveDateTime {
    tz.from_utc_datetime(&utc).naive_local()
}

/// The short names Spark reads as Java does (`ZoneId.SHORT_IDS`), each one's zone: `PST` is `America/Los_Angeles`.
const SHORT: [(&str, &str); 28] = [
    ("ACT", "Australia/Darwin"), ("AET", "Australia/Sydney"), ("AGT", "America/Argentina/Buenos_Aires"), ("ART", "Africa/Cairo"),
    ("AST", "America/Anchorage"), ("BET", "America/Sao_Paulo"), ("BST", "Asia/Dhaka"), ("CAT", "Africa/Harare"),
    ("CNT", "America/St_Johns"), ("CST", "America/Chicago"), ("CTT", "Asia/Shanghai"), ("EAT", "Africa/Addis_Ababa"),
    ("ECT", "Europe/Paris"), ("EST", "-05:00"), ("HST", "-10:00"), ("IET", "America/Indiana/Indianapolis"), ("IST", "Asia/Kolkata"),
    ("JST", "Asia/Tokyo"), ("MIT", "Pacific/Apia"), ("MST", "-07:00"), ("NET", "Asia/Yerevan"), ("NST", "Pacific/Auckland"),
    ("PLT", "Asia/Karachi"), ("PNT", "America/Phoenix"), ("PRT", "America/Puerto_Rico"), ("PST", "America/Los_Angeles"),
    ("SST", "Pacific/Guadalcanal"), ("VST", "Asia/Ho_Chi_Minh"),
];

/// A zone as Spark names one: a region (`America/Los_Angeles`), an offset (`-08:00`, `+8:00`), or a short name Java reads
/// (`JST`).
pub(super) fn zone(z: &str) -> std::result::Result<Tz, String> {
    named(z).parse::<Tz>().map_err(|_| format!("'{z}' isn't a time zone (a region's name, America/Los_Angeles, an offset, -08:00, or a short name, PST)"))
}

/// A zone's name as `Tz` reads it: a short name as its region (`PST`, `America/Los_Angeles`), an offset's one-digit hour as two.
fn named(z: &str) -> String {
    let t = z.trim();
    let t = SHORT.iter().find(|(short, _)| *short == t).map_or(t, |&(_, zone)| zone);
    // (an offset's one-digit hour as two, as Spark writes `+8:00` for Java: `+08:00`)
    match t.as_bytes() {
        [s @ (b'+' | b'-'), h, b':', ..] if h.is_ascii_digit() => format!("{}0{}", *s as char, &t[1..]),
        _ => t.to_string(),
    }
}

/// A text as a TIMESTAMP read in `tz`: in `pattern` where one is given (a chrono pattern, `dialect_fns::java_format`'s, as
/// `timestampFormat` reads it), else where it names no zone or offset of its own (`from_xml`, `from_csv` and `from_json`
/// under their `timeZone` option); None where it is no timestamp.
pub(super) fn field_timestamp(text: &str, tz: &Tz, pattern: Option<&str>) -> Option<ScalarValue> {
    text_instant(text, tz, pattern).ok().map(|us| ScalarValue::TimestampMicrosecond(Some(us), None))
}

/// A microsecond timestamp's wall-clock time in `tz` written in `pattern` (a chrono pattern): `to_csv`, `to_xml` and
/// `to_json` under their `timestampFormat`. None where the instant is past the range of a date.
pub(super) fn pattern_text(micros: i64, tz: &Tz, pattern: &str) -> Option<String> {
    Some(wall(naive(micros).ok()?, tz).format(pattern).to_string())
}

/// UTC, where a timestamp is read or written with no zone of its own given.
pub(super) fn utc() -> Tz {
    "UTC".parse().expect("UTC is a zone")
}

/// A microsecond count as UTC's wall-clock time.
fn naive(micros: i64) -> std::result::Result<NaiveDateTime, String> {
    DateTime::from_timestamp_micros(micros).map(|d| d.naive_utc()).ok_or_else(|| format!("{micros} microseconds since 1970 is no timestamp"))
}

/// Whether a type is a microsecond timestamp, or holds one at any depth (what `walled` converts).
fn holds_timestamp(t: &DataType) -> bool {
    match t {
        DataType::Timestamp(TimeUnit::Microsecond, _) => true,
        DataType::Struct(fields) => fields.iter().any(|f| holds_timestamp(f.data_type())),
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) | DataType::Map(f, _) => holds_timestamp(f.data_type()),
        _ => false,
    }
}

/// `xs` with each microsecond timestamp inside it, at any depth, as its wall-clock time in `tz`: the same type, nulls,
/// offsets and field names; a timestamp of another unit, or a type with none, is as it is.
fn walled(xs: &ArrayRef, tz: &Tz) -> std::result::Result<ArrayRef, String> {
    if !holds_timestamp(xs.data_type()) {
        return Ok(xs.clone());
    }
    let nulls = xs.nulls().cloned();
    let out: ArrayRef = match xs.data_type() {
        DataType::Timestamp(TimeUnit::Microsecond, leaf_zone) => {
            let leaves = xs.as_primitive::<TimestampMicrosecondType>();
            let mut out = Vec::with_capacity(leaves.len());
            for (r, &us) in leaves.values().iter().enumerate() {
                out.push(if leaves.is_null(r) { us } else { wall(naive(us)?, tz).and_utc().timestamp_micros() });
            }
            Arc::new(TimestampMicrosecondArray::try_new(out.into(), nulls).map_err(|e| e.to_string())?.with_timezone_opt(leaf_zone.clone()))
        }
        DataType::Struct(fields) => {
            let columns = xs.as_struct().columns().iter().map(|c| walled(c, tz)).collect::<std::result::Result<Vec<_>, _>>()?;
            Arc::new(StructArray::try_new(fields.clone(), columns, nulls).map_err(|e| e.to_string())?)
        }
        DataType::List(field) => {
            let list = xs.as_list::<i32>();
            Arc::new(ListArray::try_new(field.clone(), list.offsets().clone(), walled(list.values(), tz)?, nulls).map_err(|e| e.to_string())?)
        }
        DataType::LargeList(field) => {
            let list = xs.as_list::<i64>();
            Arc::new(LargeListArray::try_new(field.clone(), list.offsets().clone(), walled(list.values(), tz)?, nulls).map_err(|e| e.to_string())?)
        }
        DataType::FixedSizeList(field, size) => {
            let list = xs.as_fixed_size_list();
            Arc::new(FixedSizeListArray::try_new(field.clone(), *size, walled(list.values(), tz)?, nulls).map_err(|e| e.to_string())?)
        }
        DataType::Map(field, ordered) => {
            let map = xs.as_map();
            let entries: ArrayRef = Arc::new(map.entries().clone());
            let entries = walled(&entries, tz)?;
            Arc::new(MapArray::try_new(field.clone(), map.offsets().clone(), entries.as_struct().clone(), nulls, *ordered).map_err(|e| e.to_string())?)
        }
        _ => xs.clone(),
    };
    Ok(out)
}

impl SparkZone {
    /// One value's answer in microseconds: `x` is row `r` of `xs`.
    fn one(&self, xs: &ArrayRef, r: usize, tz: &Tz, pattern: Option<&str>, near: Option<i64>) -> std::result::Result<Option<i64>, String> {
        let midnight = |days: i32| days.checked_add(719_163).and_then(NaiveDate::from_num_days_from_ce_opt).map(|d| d.and_time(NaiveTime::MIN)).ok_or_else(|| format!("{days} days since 1970 is no date"));
        Ok(Some(match (xs.data_type(), self.way) {
            (DataType::Timestamp(..), Way::Wall) => wall(naive(xs.as_primitive::<TimestampMicrosecondType>().value(r))?, tz).and_utc().timestamp_micros(),
            (DataType::Timestamp(..), Way::Instant) => {
                let local = naive(xs.as_primitive::<TimestampMicrosecondType>().value(r))?;
                match near {
                    Some(near) => instant_near(local, tz, naive(near)?),
                    None => instant(local, tz),
                }
                .timestamp_micros()
            }
            (DataType::Timestamp(..), Way::Cast) => xs.as_primitive::<TimestampMicrosecondType>().value(r),
            (DataType::Date32, _) => instant(midnight(xs.as_primitive::<Date32Type>().value(r))?, tz).timestamp_micros(),
            // (a try's text that reads as no timestamp is NULL, as `try_to_binary`'s is: `spark_try_timestamp` only)
            (DataType::Utf8, _) => match text_instant(xs.as_string::<i32>().value(r), tz, pattern) {
                Ok(us) => us,
                Err(_) if self.name == "spark_try_timestamp" => return Ok(None),
                Err(why) => return Err(why),
            },
            (DataType::Int64, _) => match xs.as_primitive::<Int64Type>().value(r).checked_mul(1_000_000) {
                Some(us) => us,
                None => return Err(format!("{} seconds since 1970 is no timestamp", xs.as_primitive::<Int64Type>().value(r))),
            },
            (DataType::Float64, _) => match xs.as_primitive::<Float64Type>().value(r) * 1e6 {
                us if us.is_finite() && us.abs() < 9.2e18 => us as i64, // (toward zero, as Spark's cast of a double)
                _ => return Ok(None),
            },
            (t, _) => return Err(format!("{} reads a timestamp, a date or text, not {t}", self.name)),
        }))
    }
}

impl SparkZone {
    /// A nested value (a struct, an array or a map holding a timestamp) as `spark_wall` reads it: each timestamp in it
    /// as its wall-clock time in one zone, the value's (a NULL zone's is an all-NULL result of its type).
    fn walled_value(&self, args: &ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let zones = args.args[1].to_array(n)?;
        let zones = zones.as_string::<i32>();
        if n > 0 && !(0..n).all(|r| zones.is_null(r) == zones.is_null(0) && (zones.is_null(r) || zones.value(r) == zones.value(0))) {
            return exec_err!("{} of a nested value takes one zone", self.name);
        }
        if n == 0 || zones.is_null(0) {
            return Ok(ColumnarValue::Array(new_null_array(&args.args[0].data_type(), n)));
        }
        let tz = match zone(zones.value(0)) {
            Ok(tz) => tz,
            Err(why) => return exec_err!("{}: {why}", self.name),
        };
        match walled(&args.args[0].to_array(n)?, &tz) {
            Ok(xs) => Ok(ColumnarValue::Array(xs)),
            Err(why) => exec_err!("{}: {why}", self.name),
        }
    }
}

impl ScalarUDFImpl for SparkZone {
    fn name(&self) -> &str {
        self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let most = if self.way == Way::Wall { 2 } else { 3 };
        if !(2..=most).contains(&types.len()) {
            return plan_err!("{} takes a value and a time zone{}", self.name, match self.way {
                Way::Cast => ", and a pattern",
                Way::Instant => ", and an instant whose offset it keeps",
                Way::Wall => "",
            });
        }
        let x = match &types[0] {
            DataType::Timestamp(..) | DataType::Null => DataType::Timestamp(TimeUnit::Microsecond, None),
            t if self.way == Way::Wall => t.clone(), // (anything but a timestamp is as it was: a date, text, a number cast to text)
            DataType::Date32 | DataType::Date64 => DataType::Date32,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => DataType::Utf8,
            t if t.is_integer() && self.way == Way::Cast => DataType::Int64,
            t if t.is_numeric() && self.way == Way::Cast => DataType::Float64,
            t => return plan_err!("{} reads a timestamp, a date or text, not {t}", self.name),
        };
        // (`spark_instant`'s third, an instant, keeps its type: one that isn't a timestamp is read as Spark reads text or a
        // date's midnight, the earlier offset, so it keeps none)
        let near = |t: &DataType| match t {
            DataType::Timestamp(..) | DataType::Null => DataType::Timestamp(TimeUnit::Microsecond, None),
            t => t.clone(),
        };
        Ok([x].into_iter().chain(types[1..].iter().enumerate().map(|(i, t)| if i == 1 && self.way == Way::Instant { near(t) } else { DataType::Utf8 })).collect())
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        Ok(match (&types[0], self.way) {
            (t, Way::Wall) if !matches!(t, DataType::Timestamp(..)) => t.clone(), // (wall-clock time already, or no time)
            _ => DataType::Timestamp(TimeUnit::Microsecond, None),
        })
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        if self.way == Way::Wall && !matches!(args.args[0].data_type(), DataType::Timestamp(..)) {
            return match holds_timestamp(&args.args[0].data_type()) {
                true => self.walled_value(&args),
                false => Ok(args.args[0].clone()),
            };
        }
        let third = args.args.get(2).map(|p| p.to_array(n)).transpose()?;
        Ok(ColumnarValue::Array(self.run(&args.args[0].to_array(n)?, &args.args[1].to_array(n)?, third.as_ref())?))
    }
}

impl SparkZone {
    /// Its answers for `xs` (a timestamp, a date, text or a number, as `coerce_types` gives them), each in its row's zone of
    /// `zones`; `third`, where given: `spark_timestamp`'s pattern, or the instant `spark_instant`'s wall-clock time was near.
    fn run(&self, xs: &ArrayRef, zones: &ArrayRef, third: Option<&ArrayRef>) -> Result<ArrayRef> {
        let n = xs.len();
        let zones = zones.as_string::<i32>();
        let patterns = third.filter(|_| self.way == Way::Cast).map(|p| p.as_string::<i32>());
        let nears = third.filter(|p| self.way == Way::Instant && matches!(p.data_type(), DataType::Timestamp(..)));
        let nears = nears.map(|p| p.as_primitive::<TimestampMicrosecondType>());
        let mut out = Vec::with_capacity(n);
        let mut last: Option<(String, Tz)> = None; // (one zone's rules, read once: a literal's are every row's)
        let mut chrono: Option<(String, String)> = None; // (a Java pattern as chrono's, the same way)
        for r in 0..n {
            if xs.is_null(r) || zones.is_null(r) || patterns.is_some_and(|p| p.is_null(r)) {
                out.push(None);
                continue;
            }
            if let Some(p) = patterns.map(|p| p.value(r)) {
                if chrono.as_ref().is_none_or(|(java, _)| java != p) {
                    match crate::dialect_fns::java_format(p) {
                        Ok(c) => chrono = Some((p.to_string(), c)),
                        Err(e) => return exec_err!("{}: the pattern '{p}': {e}", self.name),
                    }
                }
            }
            let pattern = patterns.and(chrono.as_ref()).map(|(_, c)| c.as_str());
            let z = zones.value(r);
            if last.as_ref().is_none_or(|(name, _)| name != z) {
                match zone(z) {
                    Ok(tz) => last = Some((z.to_string(), tz)),
                    Err(why) => return exec_err!("{}: {why}", self.name),
                }
            }
            let tz = &last.as_ref().expect("read above").1;
            let near = nears.filter(|p| p.is_valid(r)).map(|p| p.value(r));
            match self.one(xs, r, tz, pattern, near) {
                Ok(v) => out.push(v),
                Err(why) => return exec_err!("{}: {why}", self.name),
            }
        }
        Ok(Arc::new(TimestampMicrosecondArray::from(out)))
    }
}

/// `spark_compared(x, other, zone)`: `x` as Spark compares it with `other` in the session's zone (12-04 audit H4). Where
/// `other` is a TIMESTAMP and `x` text or a date, Spark casts `x` in the session's zone, ANSI or not: `x`'s instant there,
/// `spark_timestamp(x, zone)`; anything else is `x` as it is. The types pick, so it is simplified away as the query is
/// planned (`simplify`), before a filter is pushed to a scan: a comparison with a literal stays one with a literal.
/// `before` puts it around each side of a comparison, `BETWEEN` and `IN` that may be text or a date, and F's operators do
/// (python/pondra/spark/__init__.py, `Column._op`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkCompared {
    signature: Signature,
}

impl SparkCompared {
    pub(super) fn new() -> Self {
        SparkCompared { signature: Signature::user_defined(Volatility::Immutable) }
    }
}

const COMPARED: &str = "spark_compared";

/// Whether a value of type `t` compared with one of type `other` is read as its instant in the zone: text or a date,
/// against a TIMESTAMP.
fn read_as_instant(t: &DataType, other: &DataType) -> bool {
    matches!(other, DataType::Timestamp(..)) && matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Date32 | DataType::Date64)
}

impl ScalarUDFImpl for SparkCompared {
    fn name(&self) -> &str {
        COMPARED
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types {
            [x, other, _] => Ok(vec![x.clone(), other.clone(), DataType::Utf8]),
            _ => plan_err!("{COMPARED} takes a value, what it is compared with, and a time zone"),
        }
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        Ok(match read_as_instant(&types[0], &types[1]) {
            true => DataType::Timestamp(TimeUnit::Microsecond, None),
            false => types[0].clone(),
        })
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let (x, other) = (&args.arg_fields[0], &args.arg_fields[1]);
        let t = self.return_type(&[x.data_type().clone(), other.data_type().clone()])?;
        let nullable = x.is_nullable() || t != *x.data_type(); // (as what it is simplified to: `x`, or spark_timestamp's)
        Ok(Arc::new(Field::new(COMPARED, t, nullable)))
    }
    /// As what it is simplified to, where it isn't (an expression evaluated alone, a lambda's body: 12-05 audit M9): `x`, or
    /// `spark_timestamp(x, zone)`.
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [x, other, zone] = &args.args[..] else { return plan_err!("{COMPARED} takes three arguments") };
        if !read_as_instant(&x.data_type(), &other.data_type()) {
            return Ok(x.clone());
        }
        let n = args.number_rows;
        let want = if matches!(x.data_type(), DataType::Date32 | DataType::Date64) { DataType::Date32 } else { DataType::Utf8 };
        let xs = datafusion::arrow::compute::cast(&x.to_array(n)?, &want)?;
        Ok(ColumnarValue::Array(SparkZone::new("spark_timestamp", Way::Cast).run(&xs, &zone.to_array(n)?, None)?))
    }
    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        let [x, other, zone] = <[Expr; 3]>::try_from(args).map_err(|_| DataFusionError::Plan(format!("{COMPARED} takes three arguments")))?;
        let t = info.get_data_type(&x)?;
        if !read_as_instant(&t, &info.get_data_type(&other)?) {
            return Ok(ExprSimplifyResult::Simplified(x));
        }
        // (spark_timestamp takes Utf8 or Date32, as its own coercion gives it: none runs after this)
        let want = if matches!(t, DataType::Date32 | DataType::Date64) { DataType::Date32 } else { DataType::Utf8 };
        let x = if t == want { x } else { cast(x, want) };
        let f = Arc::new(ScalarUDF::new_from_impl(SparkZone::new("spark_timestamp", Way::Cast)));
        Ok(ExprSimplifyResult::Simplified(Expr::ScalarFunction(ScalarFunction::new_udf(f, vec![x, zone]))))
    }
}

/// `spark_stored(x, zone)`: `x` as it is, its field marked with the zone (`casts::ZONE_MARK`), so a write that puts its text or
/// date into a TIMESTAMP column reads it as wall-clock time there, as Spark's session writes it and as a comparison with the
/// column reads it (12-05 audit H3: `casts::zoned`). `written` puts it around what an INSERT and a MERGE's INSERT give, and
/// pondra.spark around the columns a DataFrame appends; a query's answer and a column of another type take `x` as it is.
///
/// `spark_zoned(x, zone)` is the same mark for a query's types to read (12-06 audit H2): where they cast `x`, text or a date,
/// to a TIMESTAMP (compared with a TIMESTAMP query's value, `IN` a query's rows of one, or a query's own item compared with
/// one), that cast reads it in the zone (`Zoned`), as Spark's casts read it. `before` puts it around each side of such a
/// comparison and the query's item; it is simplified away as the query is planned, as `spark_compared` is. Around TRUE in a
/// WHERE (pondra.spark's step around what it collects) it names the zone of the query it is in, for every cast there.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkStored {
    signature: Signature,
    name: &'static str,
}

impl SparkStored {
    pub(super) fn new() -> Self {
        SparkStored { signature: Signature::user_defined(Volatility::Immutable), name: STORED }
    }
    pub(super) fn zoned() -> Self {
        SparkStored { name: ZONED, ..Self::new() }
    }
}

const STORED: &str = "spark_stored";
const ZONED: &str = "spark_zoned";

impl ScalarUDFImpl for SparkStored {
    fn name(&self) -> &str {
        self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types {
            [x, _] => Ok(vec![x.clone(), DataType::Utf8]),
            _ => plan_err!("{} takes a value and a time zone", self.name),
        }
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        Ok(types[0].clone())
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let x = &args.arg_fields[0];
        let Some(z) = args.scalar_arguments.get(1).copied().flatten().and_then(|z| z.try_as_str().flatten()) else {
            return plan_err!("{}: its time zone is a literal", self.name);
        };
        if let Err(why) = zone(z) {
            return plan_err!("{}: {why}", self.name);
        }
        let marked = std::collections::HashMap::from([(crate::casts::ZONE_MARK.to_string(), named(z))]);
        Ok(Arc::new(Field::new(self.name, x.data_type().clone(), x.is_nullable()).with_metadata(marked)))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        Ok(args.args[0].clone())
    }
    fn simplify(&self, mut args: Vec<Expr>, _: &SimplifyContext) -> Result<ExprSimplifyResult> {
        Ok(match self.name {
            ZONED if !args.is_empty() => ExprSimplifyResult::Simplified(args.swap_remove(0)), // (read already: `Zoned` ran after type coercion)
            _ => ExprSimplifyResult::Original(args), // (a write's: read as it is written, `casts::zoned`)
        })
    }
}

/// After type coercion: in a Spark session's zone, every cast of text or a date to a TIMESTAMP reads it as wall-clock time
/// there, `spark_timestamp(x, zone)`, as Spark's casts read it, whatever made the cast: a comparison, `IS [NOT] DISTINCT
/// FROM`, `IN`, `= ANY`, `coalesce`, `CASE`, `greatest`, a UNION's column, a join's keys (12-07 audit H4: one rule where the
/// types are known, not a mark for each shape of the text). The zone is a query's:
/// - a value marked with one (`spark_zoned`, `spark_stored`: `casts::ZONE_MARK` in its field, a column of a query's that is
///   one too) is read in its own;
/// - anything else in the zone of the query it is in: the zone one of the query's own expressions names (a call the turn
///   writes in a zone, `zone_of`; pondra.spark's `WHERE spark_zoned(TRUE, zone)` around what it collects), else the zone of
///   the query it is in. A query here is the statement, a FROM's subquery, a CTE, a view or a subquery's (each
///   `SubqueryAlias` and subquery starts one), so a view a Spark session made reads in its zone inside Pondra's statement,
///   and Pondra's statement around it as it was.
/// A statement that names no zone, any statement but a Spark session's in one, is as it was; each item keeps its name.
#[derive(Debug)]
pub(crate) struct Zoned;

/// Whether a step's own expressions name a zone (`named_zone`): the rule's skip, and its look.
fn zoned_step(p: &LogicalPlan) -> bool {
    use datafusion::common::tree_node::TreeNodeRecursion;
    let mut any = false;
    let _ = p.apply_expressions(|e| {
        any = named_zone(e).is_some();
        Ok(if any { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    });
    any
}

impl crate::optimize::Looks for Zoned {
    fn looks(&self, step: &LogicalPlan, _: &datafusion::common::config::ConfigOptions) -> bool {
        zoned_step(step)
    }
}

impl datafusion::optimizer::AnalyzerRule for Zoned {
    fn name(&self) -> &str {
        ZONED
    }
    fn analyze(&self, plan: LogicalPlan, _: &datafusion::common::config::ConfigOptions) -> Result<LogicalPlan> {
        use datafusion::common::tree_node::{TransformedResult, TreeNodeRecursion};
        let mut any = false;
        plan.apply_with_subqueries(|p| {
            any = zoned_step(p);
            Ok(if any { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
        })?;
        if !any {
            return Ok(plan); // (no zone, as in every statement but a Spark session's in one: no rewrite)
        }
        scoped(plan, None).data()
    }
}

/// The zone an expression names somewhere in it (`zone_of`), the first.
fn named_zone(e: &Expr) -> Option<String> {
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    let mut found = None;
    let _ = e.apply(|e| {
        found = zone_of(e).map(str::to_string);
        Ok(if found.is_some() { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    });
    found
}

/// The zone a call the turn writes in a Spark session's zone names, as a literal: `spark_zoned`, `spark_stored`,
/// `spark_compared`, `spark_timestamp`, `spark_instant` and `spark_wall`.
fn zone_of(e: &Expr) -> Option<&str> {
    let Expr::ScalarFunction(f) = e else { return None };
    let at = match f.func.name() {
        ZONED | STORED | "spark_timestamp" | "spark_try_timestamp" | "spark_instant" | "spark_wall" => 1,
        COMPARED => 2,
        _ => return None,
    };
    match f.args.get(at) {
        Some(Expr::Literal(z, _)) => z.try_as_str().flatten(),
        _ => None,
    }
}

/// `plan`, a query (`Zoned`'s words), its casts read in its zone: the one its own expressions name, else `outer`.
fn scoped(plan: LogicalPlan, outer: Option<&str>) -> Result<datafusion::common::tree_node::Transformed<LogicalPlan>> {
    let own = own_zone(&plan)?;
    read_in(plan, own.as_deref().or(outer))
}

/// The zone the first of a query's own expressions names: not those of a query in it (`SubqueryAlias`, a subquery).
fn own_zone(plan: &LogicalPlan) -> Result<Option<String>> {
    let mut found = None;
    plan.apply_expressions(|e| {
        found = named_zone(e);
        Ok(match found {
            Some(_) => datafusion::common::tree_node::TreeNodeRecursion::Stop,
            None => datafusion::common::tree_node::TreeNodeRecursion::Continue,
        })
    })?;
    for input in plan.inputs() {
        if found.is_some() {
            break;
        }
        if !matches!(input, LogicalPlan::SubqueryAlias(_)) {
            found = own_zone(input)?;
        }
    }
    Ok(found)
}

/// `plan`'s casts in `zone`, a query in it in its own (`scoped`).
fn read_in(plan: LogicalPlan, zone: Option<&str>) -> Result<datafusion::common::tree_node::Transformed<LogicalPlan>> {
    use datafusion::common::tree_node::{Transformed, TreeNode};
    plan.map_children(|input| match input {
        LogicalPlan::SubqueryAlias(_) => scoped(input, zone),
        _ => read_in(input, zone),
    })?
    .transform_data(|p| {
        p.map_subqueries(|q| match q {
            LogicalPlan::Subquery(mut s) => {
                let read = scoped(s.subquery.as_ref().clone(), zone)?; // (its inputs shared: a clone is shallow)
                Ok(read.update_data(|p| {
                    s.subquery = Arc::new(p);
                    LogicalPlan::Subquery(s)
                }))
            }
            q => Ok(Transformed::no(q)),
        })
    })?
    .transform_data(|p| {
        let schema = datafusion::logical_expr::utils::merge_schema(&p.inputs());
        let names = datafusion::logical_expr::expr_rewriter::NamePreserver::new(&p);
        p.map_expressions(|e| {
            let name = names.save(&e);
            let e = e.transform_up(|e| read_in_zone(e, &schema, zone))?;
            Ok(e.update_data(|e| name.restore(e)))
        })
    })
    // (a node whose casts or inputs changed takes its schema again: `spark_timestamp` may be NULL where the cast wasn't)
    .and_then(|t| match t.transformed {
        true => t.map_data(reschema),
        false => Ok(t),
    })
}

/// `p` with its schema taken again from its expressions and inputs (`LogicalPlan::recompute_schema`; a UNION's and a
/// VALUES' too, which that keeps as they were): a column that may now be NULL says so.
fn reschema(p: LogicalPlan) -> Result<LogicalPlan> {
    use datafusion::logical_expr::{ExprSchemable, Union, Values};
    Ok(match p {
        LogicalPlan::Union(u) => LogicalPlan::Union(Union::try_new(u.inputs)?),
        LogicalPlan::Values(Values { schema, values }) => {
            let empty = datafusion::common::DFSchema::empty();
            let fields = schema.iter().enumerate().map(|(i, (q, f))| {
                let nullable = f.is_nullable() || values.iter().any(|row| row.get(i).is_none_or(|e| e.nullable(&empty).unwrap_or(true)));
                (q.cloned(), Arc::new(f.as_ref().clone().with_nullable(nullable)))
            });
            let schema = datafusion::common::DFSchema::new_with_metadata(fields.collect(), schema.metadata().clone())?;
            LogicalPlan::Values(Values { schema: Arc::new(schema), values })
        }
        p => p.recompute_schema()?,
    })
}

/// `e`, a cast to a TIMESTAMP of text or a date, as `spark_timestamp(x, zone)`: the zone its value is marked with, else
/// `zone`, the query's.
fn read_in_zone(e: Expr, schema: &datafusion::common::DFSchema, zone: Option<&str>) -> Result<datafusion::common::tree_node::Transformed<Expr>> {
    use datafusion::common::tree_node::Transformed;
    use datafusion::logical_expr::ExprSchemable;
    let Expr::Cast(c) = &e else { return Ok(Transformed::no(e)) };
    let to = c.field.data_type();
    let DataType::Timestamp(..) = to else { return Ok(Transformed::no(e)) };
    let Ok((_, field)) = c.expr.to_field(schema) else { return Ok(Transformed::no(e)) }; // (a type it can't tell here: as it is)
    let Some(z) = field.metadata().get(crate::casts::ZONE_MARK).map(String::as_str).or(zone) else { return Ok(Transformed::no(e)) };
    let want = match field.data_type() {
        DataType::Date32 | DataType::Date64 => DataType::Date32,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => DataType::Utf8,
        _ => return Ok(Transformed::no(e)),
    };
    let x = match field.data_type() == &want {
        true => (*c.expr).clone(),
        false => cast((*c.expr).clone(), want),
    };
    let f = Arc::new(ScalarUDF::new_from_impl(SparkZone::new("spark_timestamp", Way::Cast)));
    let read = Expr::ScalarFunction(ScalarFunction::new_udf(f, vec![x, Expr::Literal(ScalarValue::from(z), None)]));
    Ok(Transformed::yes(match *to == DataType::Timestamp(TimeUnit::Microsecond, None) {
        true => read,
        false => cast(read, to.clone()),
    }))
}

/// A write's values in the session's zone (12-05 audit H3): text or a date a statement writes into a TIMESTAMP column is
/// wall-clock time there, as Spark's session writes it (Spark 4 writes a DATE as the zone's midnight, and text where its store
/// assignment is LEGACY; ANSI's refuses text, which Pondra's write casts, as Postgres's does, now in the zone) and as the
/// statement's comparisons read it (`compared`). The column's type picks, so a value for a column of another type is as it was:
/// - an INSERT's and a MERGE's INSERT's values, each marked with the zone (`spark_stored`), which the write reads
///   (`casts::zoned`): each of a VALUES row's (a DEFAULT among them too, `stored_values`; not a column every row says
///   DEFAULT for), each of a SELECT's items, or `SELECT spark_stored(COLUMNS(*), zone) FROM (query)` around any other query
///   (`*`, a UNION);
/// - an UPDATE's and a MERGE's SET: `spark_compared(value, column, zone)`, as a comparison with the column reads the value.
pub(super) fn written(s: &mut ast::Statement, z: &str) -> anyhow::Result<()> {
    match s {
        ast::Statement::Insert(i) => {
            if let Some(q) = i.source.as_mut() {
                stored_query(q, z)?;
            }
        }
        ast::Statement::Update(u) => {
            for a in u.assignments.iter_mut() {
                set_compared(a, &[], z)?;
            }
        }
        ast::Statement::Merge(m) => {
            // (the target's name, which a SET's column is read in: the source may have a column of that name too)
            let target: Vec<ast::Ident> = match &m.table {
                ast::TableFactor::Table { alias: Some(a), .. } => vec![a.name.clone()],
                ast::TableFactor::Table { name, .. } => name.0.iter().filter_map(|p| p.as_ident().cloned()).collect(),
                _ => vec![],
            };
            for c in m.clauses.iter_mut() {
                match &mut c.action {
                    ast::MergeAction::Update(u) => {
                        for a in u.assignments.iter_mut() {
                            set_compared(a, &target, z)?;
                        }
                    }
                    ast::MergeAction::Insert(i) => {
                        if let ast::MergeInsertKind::Values(v) = &mut i.kind {
                            stored_values(v, z)?;
                        }
                    }
                    _ => {}
                }
            }
        }
        _ => {}
    }
    Ok(())
}

/// `spark_stored(x, zone)`.
fn stored(x: ast::Expr, z: &str) -> anyhow::Result<ast::Expr> {
    let mut call = super::expr(&format!("{STORED}(x, {})", quoted(z)))?;
    if let ast::Expr::Function(f) = &mut call {
        if let ast::FunctionArguments::List(list) = &mut f.args {
            list.args[0] = ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(x));
        }
    }
    Ok(call)
}

/// An INSERT's query with each value it gives marked (`written`).
fn stored_query(q: &mut ast::Query, z: &str) -> anyhow::Result<()> {
    match q.body.as_mut() {
        ast::SetExpr::Values(v) if q.order_by.is_none() && q.limit_clause.is_none() => return stored_values(v, z),
        ast::SetExpr::Select(s) if !s.projection.iter().any(crate::rules::rows::is_wildcard) => {
            for item in s.projection.iter_mut() {
                match item {
                    ast::SelectItem::UnnamedExpr(e) | ast::SelectItem::ExprWithAlias { expr: e, .. } if !(z == "UTC" && plain_in_utc(e)) => *e = stored(e.clone(), z)?,
                    _ => {}
                }
            }
            return Ok(());
        }
        _ => {}
    }
    let wrap = format!("SELECT {STORED}(COLUMNS(*), {}) FROM (SELECT 1) AS __spark_written", quoted(z));
    let outer = *datafusion::sql::sqlparser::parser::Parser::new(&datafusion::sql::sqlparser::dialect::GenericDialect {}).try_with_sql(&wrap)?.parse_query()?;
    let given = std::mem::replace(q, outer);
    if let ast::SetExpr::Select(s) = q.body.as_mut() {
        if let Some(ast::TableFactor::Derived { subquery, .. }) = s.from.first_mut().map(|f| &mut f.relation) {
            **subquery = given; // (the query, in place of the wrap's `SELECT 1`)
        }
    }
    Ok(())
}

/// Each value of a VALUES marked (`written`), a DEFAULT among a column's values too: the write puts the column's default
/// inside its mark (`rules::rows::rows_for`), so the column's rows share the one mark DataFusion's VALUES takes a column, and
/// its default is read as its other values are (12-06 audit M3), as Spark reads a column's default in the session that
/// writes it. A column every row says DEFAULT for is the table's own, left as it is (an identity's rules read it so).
/// In UTC, a column all of whose values are literals that name no zone is left as it is too: each is read as the write reads it
/// unmarked (a bulk INSERT's values stay plain).
fn stored_values(v: &mut ast::Values, z: &str) -> anyhow::Result<()> {
    let width = v.rows.iter().map(|r| r.len()).max().unwrap_or(0);
    for at in 0..width {
        if v.rows.iter().all(|r| r.get(at).is_none_or(|e| default(e) || z == "UTC" && plain_in_utc(e))) {
            continue;
        }
        for r in v.rows.iter_mut() {
            if let Some(e) = r.get_mut(at) {
                *e = stored(e.clone(), z)?;
            }
        }
    }
    Ok(())
}

/// A literal UTC reads as Pondra's own cast and write read it, unmarked: a number, a boolean, NULL, a DATE, text with no digit
/// (no timestamp either way), or a date and time as Pondra writes one (`plain_time`), which names no zone and is wall-clock time
/// in UTC either way. Any other text is read as Spark reads it (an offset kept, `2024-03`).
fn plain(e: &ast::Expr) -> bool {
    match e {
        ast::Expr::Value(v) => match &v.value {
            ast::Value::SingleQuotedString(t) | ast::Value::DoubleQuotedString(t) => plain_time(t) || !t.bytes().any(|b| b.is_ascii_digit()),
            _ => true,
        },
        ast::Expr::UnaryOp { expr, .. } => matches!(expr.as_ref(), ast::Expr::Value(_)),
        ast::Expr::TypedString(t) => type_name(&t.data_type) == "DATE",
        _ => false,
    }
}

/// `YYYY-MM-DD`, then maybe ` HH:MM`, `:SS` and up to six digits of a fraction (a `T` for the space too): no zone after it.
fn plain_time(t: &str) -> bool {
    let b = t.as_bytes();
    let digits = |r: std::ops::Range<usize>| b.get(r).is_some_and(|d| d.iter().all(u8::is_ascii_digit));
    let date = b.len() >= 10 && digits(0..4) && b[4] == b'-' && digits(5..7) && b[7] == b'-' && digits(8..10);
    let rest = &b[10.min(b.len())..];
    date && match rest {
        [] => true,
        [b' ' | b'T', h1, h2, b':', m1, m2, more @ ..] if [h1, h2, m1, m2].iter().all(|d| d.is_ascii_digit()) => match more {
            [] => true,
            [b':', s1, s2, frac @ ..] if s1.is_ascii_digit() && s2.is_ascii_digit() => match frac {
                [] => true,
                [b'.', f @ ..] => (1..=6).contains(&f.len()) && f.iter().all(u8::is_ascii_digit),
                _ => false,
            },
            _ => false,
        },
        _ => false,
    }
}

/// Whether `e` is text `plain_time` takes.
fn plain_text(e: &ast::Expr) -> bool {
    matches!(e, ast::Expr::Value(v) if matches!(&v.value, ast::Value::SingleQuotedString(t) if plain_time(t)))
}

/// Whether `e` is a literal UTC reads as Pondra's own cast does (`plain`), or one's typed TIMESTAMP (`TIMESTAMP '2024-01-01'`).
fn plain_in_utc(e: &ast::Expr) -> bool {
    match e {
        ast::Expr::TypedString(t) if instant_type(&t.data_type) => matches!(&t.value.value, ast::Value::SingleQuotedString(v) if plain_time(v)),
        _ => plain(e),
    }
}

/// The word DEFAULT: a column's default, where a write gives it (a quoted `"default"` is a column's name).
fn default(e: &ast::Expr) -> bool { matches!(e, ast::Expr::Identifier(i) if i.quote_style.is_none() && i.value.eq_ignore_ascii_case("default")) }

/// A SET's value as a comparison with its column reads it (`spark_compared`), the column in `target` where it is a name alone;
/// `SET c = DEFAULT` is the column's own default, left as it is.
fn set_compared(a: &mut ast::Assignment, target: &[ast::Ident], z: &str) -> anyhow::Result<()> {
    let ast::AssignmentTarget::ColumnName(column) = &a.target else { return Ok(()) };
    if !maybe_text(&a.value) || default(&a.value) || z == "UTC" && plain_in_utc(&a.value) {
        return Ok(());
    }
    let mut parts: Vec<ast::Ident> = column.0.iter().filter_map(|p| p.as_ident().cloned()).collect();
    if parts.len() == 1 && !target.is_empty() {
        parts = target.iter().cloned().chain(parts).collect();
    }
    let column = match parts.len() {
        1 => ast::Expr::Identifier(parts.remove(0)),
        _ => ast::Expr::CompoundIdentifier(parts),
    };
    let mut call = super::expr(&format!("{COMPARED}(x, y, {})", quoted(z)))?;
    if let ast::Expr::Function(f) = &mut call {
        if let ast::FunctionArguments::List(list) = &mut f.args {
            for (arg, to) in list.args.iter_mut().zip([a.value.clone(), column]) {
                *arg = ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(to));
            }
        }
    }
    a.value = call;
    Ok(())
}

/// Spark SQL's text in a session zone (`sparksql::statements_set`), as the turn reads it before it renames Spark's
/// functions: what F's functions write for the same call (python/pondra/spark/functions.py's `_wall`, `_instant` and
/// `_timestamp` callers), so `spark.sql`, `F.expr` and a filter's text read the zone as F does.
/// - `TIMESTAMP 'text'`, `CAST(x AS TIMESTAMP)`, `timestamp(x)` and `to_timestamp(x[, pattern])` (its `_ltz` and `_ntz`
///   too): `spark_timestamp(x, zone[, pattern])`; `try_to_timestamp(x[, pattern])` and `TRY_CAST` NULL where the text is no timestamp.
/// - What reads a timestamp's wall-clock time (`WALLS`, a cast to a date or text, `EXTRACT`): its argument as
///   `spark_wall(x, zone)`, which leaves anything else as it is.
/// - `unix_timestamp`, `from_unixtime`, `current_date`, `from_utc_timestamp`, `to_utc_timestamp`, `convert_timezone` and
///   `make_timestamp` without a zone (its `try_` and `_ltz` forms too): F's forms.
/// None: the expression as it is (an argument maybe walled), for the turn. `pairs`: whether two columns compared are read
/// against each other here (not in a LATERAL subquery or a MERGE, whose equalities later passes read as written). `walls`:
/// whether what reads an instant's wall-clock time is walled; not in UTC where no zone is given, whose wall-clock time is the
/// instant's own, so there only text and dates are read as instants, an offset they name kept, as in any zone (12-09 audit H2).
pub(super) fn before(e: &mut ast::Expr, z: &str, pairs: bool, walls: bool) -> anyhow::Result<Option<ast::Expr>> {
    let q = quoted(z);
    Ok(match e {
        // (in UTC with no zone given, a literal that Pondra's cast reads as Spark does stays one: `plain_in_utc`)
        ast::Expr::TypedString(_) if !walls && plain_in_utc(e) => None,
        ast::Expr::Cast { expr: x, data_type, format: None, .. } if !walls && instant_type(data_type) && plain_text(x) => None,
        ast::Expr::TypedString(t) if instant_type(&t.data_type) => Some(super::expr(&format!("spark_timestamp({}, {q})", crate::text::print(&ast::Expr::Value(t.value.clone()))))?),
        ast::Expr::Cast { kind, expr: x, data_type, format: None, .. } if instant_type(data_type) => Some(super::expr(&match kind {
            ast::CastKind::TryCast | ast::CastKind::SafeCast => tried(&crate::text::print(&**x), &q),
            _ => format!("spark_timestamp({}, {q})", crate::text::print(&**x)),
        })?),
        ast::Expr::Cast { expr: x, data_type, format: None, .. } if walls && wall_type(data_type) => {
            **x = called("spark_wall", x, z)?;
            None
        }
        ast::Expr::Extract { expr: x, .. } if walls => {
            **x = called("spark_wall", x, z)?;
            None
        }
        ast::Expr::Function(f) if f.name.0.len() == 1 && f.over.is_none() && f.filter.is_none() => function(f, z, walls)?,
        // (each side that may be text or a date, as Spark compares it with the other: `spark_compared`; a query's value and
        // the side it is compared with marked, `queried`)
        ast::Expr::BinaryOp { left, op, right } if compares(op) => {
            let (l, r) = (compared(left, right, z, pairs)?, compared(right, left, z, pairs)?);
            if let Some(l) = l {
                **left = l;
            }
            if let Some(r) = r {
                **right = r;
            }
            let (ql, qr) = (queried(left, z)?, queried(right, z)?);
            if ql {
                zoned(right, z)?;
            }
            if qr {
                zoned(left, z)?;
            }
            None
        }
        ast::Expr::InSubquery { expr: x, subquery, .. } => {
            if item_zoned(subquery, z)? {
                zoned(x, z)?;
            }
            None
        }
        ast::Expr::Between { expr: x, low, high, .. } => {
            for side in [low, high] {
                if let Some(to) = compared(side, x, z, pairs)? {
                    **side = to;
                }
            }
            None
        }
        ast::Expr::InList { expr: x, list, .. } => {
            for item in list.iter_mut() {
                if let Some(to) = compared(item, x, z, pairs)? {
                    *item = to;
                }
            }
            None
        }
        _ => None,
    })
}

/// A comparison's operator: `=`, `<>`, `<`, `<=`, `>`, `>=` and `<=>`.
fn compares(op: &ast::BinaryOperator) -> bool {
    use ast::BinaryOperator as B;
    matches!(op, B::Eq | B::NotEq | B::Lt | B::LtEq | B::Gt | B::GtEq | B::Spaceship)
}

/// `spark_compared(x, other, zone)` where `x` may be text or a date and `other` a TIMESTAMP, so the types pick when the
/// query is planned; None where neither can be: `x` a number, a boolean, NULL, an interval or a timestamp's call, or
/// `other` a literal. Two columns are each one where `pairs` (a join's keys: simplified to the columns, or a date's
/// instant, before the join's keys are taken from its condition, 12-06 audit H2), else as they are; a side with a query in
/// it is left to `queried` (it would be written twice). pondra.spark's `_compared` applies this rule to the SQL of F's
/// operators' sides (12-05 audit L11).
fn compared(x: &ast::Expr, other: &ast::Expr, z: &str, pairs: bool) -> anyhow::Result<Option<ast::Expr>> {
    let column = |e: &ast::Expr| matches!(e, ast::Expr::Identifier(_) | ast::Expr::CompoundIdentifier(_));
    let literal = |e: &ast::Expr| matches!(e, ast::Expr::Value(_) | ast::Expr::TypedString(_) | ast::Expr::Interval(_));
    if !maybe_text(x) || literal(other) || !pairs && column(x) && column(other) || has_query(x) || has_query(other) || z == "UTC" && plain(x) {
        return Ok(None);
    }
    let mut call = super::expr(&format!("{COMPARED}(x, y, {})", quoted(z)))?;
    if let ast::Expr::Function(f) = &mut call {
        if let ast::FunctionArguments::List(list) = &mut f.args {
            for (arg, to) in list.args.iter_mut().zip([x, other]) {
                *arg = ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(to.clone()));
            }
        }
    }
    Ok(Some(call))
}

/// Whether `e` is a query's one value (`(SELECT max(d) FROM u)`): its item marked with the zone where it may be text or a
/// date (`item_zoned`), so once the query is typed a cast of it to a TIMESTAMP reads it there (`Zoned`), as does one of
/// the side it is compared with (`zoned`).
fn queried(e: &mut ast::Expr, z: &str) -> anyhow::Result<bool> {
    match e {
        ast::Expr::Subquery(q) => item_zoned(q, z),
        _ => Ok(false),
    }
}

/// Whether query `q` gives one column, its SELECT's one item (not `*`, a UNION's or a VALUES'): that item as
/// `spark_zoned(item, zone)` where it may be text or a date.
fn item_zoned(q: &mut ast::Query, z: &str) -> anyhow::Result<bool> {
    let ast::SetExpr::Select(s) = q.body.as_mut() else { return Ok(false) };
    let [ast::SelectItem::UnnamedExpr(item) | ast::SelectItem::ExprWithAlias { expr: item, .. }] = s.projection.as_mut_slice() else {
        return Ok(false);
    };
    if maybe_text(item) {
        *item = called(ZONED, item, z)?;
    }
    Ok(true)
}

/// `x` as `spark_zoned(x, zone)` where it may be text or a date and holds no query: compared with a query's value or `IN`
/// its rows, a cast of it to the query's TIMESTAMP reads it in the zone.
fn zoned(x: &mut ast::Expr, z: &str) -> anyhow::Result<()> {
    if maybe_text(x) && !has_query(x) {
        *x = called(ZONED, x, z)?;
    }
    Ok(())
}

/// Whether `x` may be text or a date: not a number, a boolean, NULL, an interval or a timestamp's call.
fn maybe_text(x: &ast::Expr) -> bool {
    match x {
        ast::Expr::Value(v) => matches!(v.value, ast::Value::SingleQuotedString(_) | ast::Value::DoubleQuotedString(_)),
        ast::Expr::TypedString(t) => type_name(&t.data_type) == "DATE",
        ast::Expr::Interval(_) => false,
        ast::Expr::Function(f) => !matches!(crate::text::object(&f.name).as_str(), "spark_timestamp" | "spark_try_timestamp" | "spark_instant" | COMPARED | ZONED),
        _ => true,
    }
}

/// Whether `e` holds a query (`(SELECT …)`, `EXISTS`, `IN (SELECT …)`).
fn has_query(e: &ast::Expr) -> bool {
    crate::walk::visit_expressions(e, |x| match x {
        ast::Expr::Subquery(_) | ast::Expr::Exists { .. } | ast::Expr::InSubquery { .. } => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    })
    .is_break()
}

/// Whether the turn's answer for this call is wall-clock time made in the zone, to be read as its instant there
/// (`spark_instant`), and the instant whose offset it keeps in an overlap where it keeps one: `date_trunc` of a timestamp's
/// wall-clock time (`date_trunc(unit, spark_wall(x, zone))`: to the day or finer it keeps `x`'s, as Java's `truncatedTo`
/// does in Spark; to a week or longer it is its date's midnight, the earlier), and `make_timestamp_ntz`'s parts (none).
pub(super) fn after(e: &ast::Expr) -> Option<Option<ast::Expr>> {
    let ast::Expr::Function(f) = e else { return None };
    let args = match &f.args {
        ast::FunctionArguments::List(l) => &l.args[..],
        _ => &[],
    };
    if f.name.0.len() != 1 {
        return None;
    }
    let arg = |i: usize| match args.get(i) {
        Some(ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(x))) => Some(x),
        _ => None,
    };
    match (crate::text::object(&f.name).as_str(), args.len()) {
        ("date_trunc", 2) => {
            let unit = match arg(0) {
                Some(ast::Expr::Value(v)) => match &v.value {
                    ast::Value::SingleQuotedString(u) => Some(u.to_lowercase()),
                    _ => None,
                },
                _ => None,
            };
            if unit.is_some_and(|u| matches!(u.as_str(), "year" | "yyyy" | "yy" | "quarter" | "month" | "mm" | "mon" | "week")) {
                return Some(None);
            }
            Some(match arg(1) {
                Some(ast::Expr::Function(w)) if crate::text::object(&w.name) == "spark_wall" => match &w.args {
                    ast::FunctionArguments::List(l) => match l.args.first() {
                        Some(ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(x))) => Some(x.clone()),
                        _ => None,
                    },
                    _ => None,
                },
                _ => None,
            })
        }
        ("make_timestamp_ntz" | "try_make_timestamp_ntz", _) => Some(None),
        _ => None,
    }
}

/// `f(x, zone)`, a function of the zone's (`spark_wall`, `spark_instant`).
pub(super) fn called(f: &str, x: &ast::Expr, z: &str) -> anyhow::Result<ast::Expr> {
    super::expr(&format!("{f}({}, {})", crate::text::print(x), quoted(z)))
}

/// `spark_instant(x, zone[, near])`: wall-clock time `x` as its instant in the zone, keeping `near`'s offset in an overlap
/// (`after`).
pub(super) fn instant_of(x: &ast::Expr, z: &str, near: Option<&ast::Expr>) -> anyhow::Result<ast::Expr> {
    match near {
        Some(near) => super::expr(&format!("spark_instant({}, {}, {})", crate::text::print(x), quoted(z), crate::text::print(near))),
        None => called("spark_instant", x, z),
    }
}

/// Spark's functions of a timestamp that read its wall-clock time, each with the arguments that are one, and how many it
/// takes where a form with more is another function (`datediff(unit, a, b)`, `dateadd(unit, n, t)`).
const WALLS: &[(&str, &[usize], Option<usize>)] = &[
    ("year", &[0], None), ("quarter", &[0], None), ("month", &[0], None), ("day", &[0], None), ("dayofmonth", &[0], None),
    ("dayofyear", &[0], None), ("weekofyear", &[0], None), ("dayofweek", &[0], None), ("dayname", &[0], None), ("weekday", &[0], None),
    ("monthname", &[0], None), ("hour", &[0], None), ("minute", &[0], None), ("second", &[0], None), ("date_part", &[1], None),
    ("datepart", &[1], None), ("date_format", &[0], None), ("to_date", &[0], None), ("date", &[0], None), ("string", &[0], None),
    ("trunc", &[0], None), ("date_trunc", &[1], Some(2)), ("datediff", &[0, 1], Some(2)), ("date_diff", &[0, 1], Some(2)),
    ("date_add", &[0], Some(2)), ("date_sub", &[0], Some(2)), ("dateadd", &[0], Some(2)), ("last_day", &[0], None),
    ("add_months", &[0], None), ("next_day", &[0], None), ("months_between", &[0, 1], None), ("unix_date", &[0], None),
];

/// A text literal where Spark's function reads a date or a timestamp (`WALLS`) is read as Spark's implicit cast reads it,
/// as the door's `CAST` does (the turn's, before the call's parts are turned, so a session zone reads the text too): to a
/// TIMESTAMP where the function takes one (`hour`, `date_format`, …), else to a DATE. `to_date`, `date` and `string` read
/// their text themselves, so they are left as they are.
pub(super) fn text_read(e: &mut ast::Expr) -> anyhow::Result<()> {
    let ast::Expr::Function(f) = e else { return Ok(()) };
    if f.name.0.len() != 1 || f.over.is_some() || f.filter.is_some() {
        return Ok(());
    }
    let name = crate::text::object(&f.name);
    let ast::FunctionArguments::List(list) = &mut f.args else { return Ok(()) };
    if list.duplicate_treatment.is_some() || !list.clauses.is_empty() || matches!(name.as_str(), "to_date" | "date" | "string") {
        return Ok(());
    }
    let Some((_, at, n)) = WALLS.iter().find(|(w, ..)| *w == name) else { return Ok(()) };
    if n.is_some_and(|n| n != list.args.len()) {
        return Ok(());
    }
    let kind = match name.as_str() {
        "hour" | "minute" | "second" | "date_format" | "date_part" | "datepart" | "date_trunc" | "months_between" => "TIMESTAMP",
        _ => "DATE",
    };
    for &i in at.iter() {
        if let Some(ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(x))) = list.args.get_mut(i) {
            if matches!(x, ast::Expr::Value(v) if matches!(v.value, ast::Value::SingleQuotedString(_) | ast::Value::DoubleQuotedString(_))) {
                *x = super::expr(&format!("CAST({} AS {kind})", crate::text::print(&*x)))?;
            }
        }
    }
    Ok(())
}

/// A call of Spark's that reads the zone, as `before` says.
fn function(f: &mut ast::Function, z: &str, walls: bool) -> anyhow::Result<Option<ast::Expr>> {
    let name = crate::text::object(&f.name);
    let q = quoted(z);
    // (without walls, only the calls that read text or a date as an instant: `before`)
    let reads = matches!(name.as_str(), "timestamp" | "to_timestamp" | "to_timestamp_ltz" | "to_timestamp_ntz" | "try_to_timestamp" | "unix_timestamp"
        | "to_unix_timestamp" | "unix_seconds" | "unix_millis" | "unix_micros" | "from_utc_timestamp" | "to_utc_timestamp");
    if !walls && !reads {
        return Ok(None);
    }
    let ast::FunctionArguments::List(list) = &mut f.args else {
        // (`current_date`, without its parentheses)
        return Ok(match name.as_str() {
            "current_date" | "curdate" => Some(super::expr(&format!("CAST(spark_wall(now(), {q}) AS DATE)"))?),
            _ => None,
        });
    };
    if list.duplicate_treatment.is_some() || !list.clauses.is_empty() {
        return Ok(None);
    }
    if matches!(name.as_str(), "from_xml" | "from_csv" | "to_xml") {
        time_zone_option(&name, list, z)?;
        return Ok(None);
    }
    let args = list.args.iter().map(crate::text::print).collect::<Vec<_>>();
    let t = |x: &str| format!("spark_timestamp({x}, {q})");
    let sql = match (name.as_str(), &args[..]) {
        ("current_date" | "curdate", []) => format!("CAST(spark_wall(now(), {q}) AS DATE)"),
        ("timestamp" | "to_timestamp" | "to_timestamp_ltz" | "to_timestamp_ntz", [x]) => t(x),
        ("to_timestamp" | "to_timestamp_ltz" | "to_timestamp_ntz", [x, p]) => format!("spark_timestamp({x}, {q}, {p})"),
        ("try_to_timestamp", [x]) => tried(x, &q),
        ("try_to_timestamp", [x, p]) => format!("spark_try_timestamp({x}, {q}, {p})"),
        ("unix_timestamp" | "to_unix_timestamp", [x]) => format!("unix_seconds(spark_timestamp({x}, {q}, 'yyyy-MM-dd HH:mm:ss'))"),
        ("unix_timestamp" | "to_unix_timestamp", [x, p]) => format!("unix_seconds(spark_timestamp({x}, {q}, {p}))"),
        ("unix_seconds" | "unix_millis" | "unix_micros", [x]) => format!("{name}({})", t(x)),
        ("from_unixtime", [n]) => format!("date_format(spark_wall(to_timestamp_seconds(CAST({n} AS BIGINT)), {q}), 'yyyy-MM-dd HH:mm:ss')"),
        ("from_unixtime", [n, p]) => format!("date_format(spark_wall(to_timestamp_seconds(CAST({n} AS BIGINT)), {q}), {p})"),
        ("from_utc_timestamp", [x, tz]) => format!("spark_wall({}, {tz})", t(x)),
        ("to_utc_timestamp", [x, tz]) => format!("spark_instant({}, {tz})", t(x)),
        // (wall-clock time, a timestamp's in the session's zone, in the source zone (the session's where none is given) as
        // wall-clock time in the target's)
        ("convert_timezone", [to, x]) => format!("spark_instant(spark_wall(spark_instant(spark_wall({x}, {q}), {q}), {to}), {q})"),
        ("convert_timezone", [from, to, x]) => format!("spark_instant(spark_wall(spark_instant(spark_wall({x}, {q}), {from}), {to}), {q})"),
        ("make_timestamp" | "try_make_timestamp" | "make_timestamp_ltz" | "try_make_timestamp_ltz", [_, _, _, _, _, _]) => {
            list.args.push(ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(super::expr(&q)?))); // (the parts in the session's zone)
            return Ok(None);
        }
        _ => {
            if let Some((_, at, n)) = WALLS.iter().find(|(w, ..)| *w == name) {
                if n.is_none_or(|n| n == args.len()) {
                    for &i in at.iter() {
                        if let Some(ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(x))) = list.args.get_mut(i) {
                            *x = called("spark_wall", x, z)?;
                        }
                    }
                }
            }
            return Ok(None);
        }
    };
    Ok(Some(super::expr(&sql)?))
}

/// `from_xml`, `from_csv` and `to_xml` read or write a timestamp in the zone by their `timeZone` option: it is added where the
/// call has no options, or to its literal map of them where that has none; any other options are left as they are.
fn time_zone_option(name: &str, list: &mut ast::FunctionArgumentList, z: &str) -> anyhow::Result<()> {
    let at = match name {
        "from_xml" | "from_csv" => 2,
        _ => 1,
    };
    let arg = |sql: String| -> anyhow::Result<ast::FunctionArg> { Ok(ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(super::expr(&sql)?))) };
    if list.args.len() == at {
        list.args.push(arg(format!("map('timeZone', {})", quoted(z)))?);
    } else if let Some(mut pairs) = list.args.get(at).and_then(super::xml::literal_map) {
        if !pairs.iter().any(|(k, _)| k.eq_ignore_ascii_case("timeZone")) {
            pairs.push(("timeZone".into(), z.into()));
            let kv = pairs.iter().map(|(k, v)| format!("{}, {}", quoted(k), quoted(v))).collect::<Vec<_>>().join(", ");
            list.args[at] = arg(format!("map({kv})"))?;
        }
    }
    Ok(())
}

/// `try_to_timestamp(x)`: NULL where the text is no timestamp, as `TRY_CAST` reads it; else its instant in the zone.
fn tried(x: &str, q: &str) -> String {
    format!("(CASE WHEN TRY_CAST({x} AS TIMESTAMP) IS NULL THEN NULL ELSE spark_timestamp({x}, {q}) END)")
}

/// A zone as a string of Pondra's SQL.
fn quoted(z: &str) -> String {
    format!("'{}'", z.replace('\'', "''"))
}

/// The type's name, as Spark writes it, in upper case, without its sizes (`VARCHAR(3)`: `VARCHAR`).
fn type_name(t: &ast::DataType) -> String {
    let t = t.to_string().to_ascii_uppercase();
    t.split(['(', ' ']).next().unwrap_or_default().to_string()
}

/// A timestamp's type (TIMESTAMP, its `_LTZ` and `_NTZ`): text or a date cast to one is read in the zone.
fn instant_type(t: &ast::DataType) -> bool {
    matches!(type_name(t).as_str(), "TIMESTAMP" | "TIMESTAMP_LTZ" | "TIMESTAMP_NTZ" | "DATETIME")
}

/// A date's or text's type: a timestamp cast to one is its wall-clock time.
fn wall_type(t: &ast::DataType) -> bool {
    matches!(type_name(t).as_str(), "DATE" | "STRING" | "VARCHAR" | "TEXT" | "CHAR")
}


#[cfg(test)]
mod tests {
    use super::*;

    /// Text UTC reads as Pondra's own cast does: a date, then maybe a time to the minute, second or microsecond, no zone after it.
    #[test]
    fn plain_times_are_a_date_and_a_time_with_no_zone() {
        for t in ["2024-01-02", "2024-01-02 03:04", "2024-01-02T03:04:05", "2024-01-02 03:04:05.123456"] {
            assert!(plain_time(t), "{t}");
        }
        for t in ["2024-01-02 03:04:05+02", "2024-01-02 03:04:05Z", "2024-01-02 03:04:05 UTC", "2024-01", "2024", "2024-01-02 03:04:05.1234567", "2024-1-2", " 2024-01-02"] {
            assert!(!plain_time(t), "{t}");
        }
    }

    fn utc(text: &str) -> i64 {
        NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S").unwrap().and_utc().timestamp_micros()
    }

    #[test]
    fn wall_clock_and_instants_in_a_zone() {
        let la = zone("America/Los_Angeles").unwrap();
        let t = |text: &str| naive(utc(text)).unwrap();
        assert_eq!(wall(t("2015-07-22 17:00:00"), &la), t("2015-07-22 10:00:00")); // (PDT, -07:00)
        assert_eq!(wall(t("2014-12-28 14:30:00"), &la), t("2014-12-28 06:30:00")); // (PST, -08:00)
        assert_eq!(instant(t("2015-07-22 10:00:00"), &la).timestamp_micros(), utc("2015-07-22 17:00:00"));
        assert_eq!(instant(t("2021-03-14 02:30:00"), &la).timestamp_micros(), utc("2021-03-14 10:30:00")); // (in the gap: PST's offset, so 03:30 PDT)
        assert_eq!(instant(t("2021-11-07 01:30:00"), &la).timestamp_micros(), utc("2021-11-07 08:30:00")); // (in the overlap: the earlier, PDT)
        assert_eq!(instant(t("2021-11-07 01:30:00"), &zone("+05:30").unwrap()).timestamp_micros(), utc("2021-11-06 20:00:00"));
        // (date_trunc to the hour of 01:30:15 in the overlap keeps the instant's own offset, as Spark 4.0.1 does: PST's
        // 09:30:15Z is 01:00 PST, 09:00Z; PDT's 08:30:15Z is 01:00 PDT, 08:00Z; outside an overlap, as `instant`)
        assert_eq!(instant_near(t("2024-11-03 01:00:00"), &la, t("2024-11-03 09:30:15")).timestamp_micros(), utc("2024-11-03 09:00:00"));
        assert_eq!(instant_near(t("2024-11-03 01:00:00"), &la, t("2024-11-03 08:30:15")).timestamp_micros(), utc("2024-11-03 08:00:00"));
        assert_eq!(instant_near(t("2024-11-03 00:00:00"), &la, t("2024-11-03 09:30:15")).timestamp_micros(), utc("2024-11-03 07:00:00"));
        assert_eq!(instant_near(t("2021-03-14 02:30:00"), &la, t("2021-03-14 10:45:00")).timestamp_micros(), utc("2021-03-14 10:30:00"));
        assert!(zone("Mars/Olympus").is_err());
        let tokyo = |z: &str| wall(t("2016-08-31 00:00:00"), &zone(z).unwrap());
        assert_eq!((tokyo("JST"), tokyo("Asia/Tokyo"), tokyo("+9:00")), (t("2016-08-31 09:00:00"), t("2016-08-31 09:00:00"), t("2016-08-31 09:00:00"))); // (Java's short name, PySpark's from_utc_timestamp docstring)
    }

    #[test]
    fn text_in_a_zone_or_its_own() {
        let la = zone("America/Los_Angeles").unwrap();
        let read = |s: &str| text_instant(s, &la, None).unwrap();
        assert_eq!(read("2015-07-22 10:00:00"), utc("2015-07-22 17:00:00")); // (PySpark's unix_micros docstring: 1437584400000000)
        assert_eq!(read(" 2015-07-22T10:00:00 "), utc("2015-07-22 17:00:00"));
        assert_eq!(read("2015-07-22 10:00"), utc("2015-07-22 17:00:00"));
        assert_eq!(read("2015-04-08"), utc("2015-04-08 07:00:00"));
        assert_eq!(read("2015-07-22T10:00:00Z"), utc("2015-07-22 10:00:00")); // (its own zone)
        assert_eq!(read("2015-07-22 10:00:00+02:00"), utc("2015-07-22 08:00:00"));
        assert_eq!(read("2015-07-22 10:00:00.5"), utc("2015-07-22 17:00:00") + 500_000);
        assert!(text_instant("not a time", &la, None).is_err());
        let pattern = crate::dialect_fns::java_format("yyyy-MM-dd").unwrap();
        assert_eq!(text_instant("2015-04-08", &la, Some(&pattern)), Ok(1_428_476_400_000_000)); // (PySpark's unix_timestamp docstring)
        let pattern = crate::dialect_fns::java_format("yyyy-MM-dd HH:mm:ss").unwrap();
        assert_eq!(text_instant("2015-04-08 12:12:12", &la, Some(&pattern)), Ok(1_428_520_332_000_000));
        assert!(text_instant("2015-04-08", &la, Some(&pattern)).is_err());
    }

    /// `try_to_timestamp(text, pattern)`: the text in the pattern as `to_timestamp` reads it, NULL where it reads as none.
    #[tokio::test]
    async fn try_to_timestamp_with_a_pattern_is_null_where_the_text_is_none() -> anyhow::Result<()> {
        use datafusion::arrow::array::{Array, AsArray};
        use datafusion::arrow::datatypes::TimestampMicrosecondType;
        let ctx = super::super::functions::add(datafusion::prelude::SessionContext::new());
        let sql = "SELECT spark_try_timestamp('2016-12-31', 'UTC', 'yyyy-MM-dd') AS a, spark_try_timestamp('foo', 'UTC', 'yyyy-MM-dd') AS b, spark_timestamp('2016-12-31', 'UTC', 'yyyy-MM-dd') AS c";
        let batch = ctx.sql(sql).await?.collect().await?.remove(0);
        let at = |c: usize| batch.column(c).as_primitive::<TimestampMicrosecondType>().clone();
        assert_eq!(at(0).value(0), utc("2016-12-31 00:00:00"));
        assert!(at(1).is_null(0), "'foo' is no timestamp in the pattern");
        assert_eq!(at(2).value(0), utc("2016-12-31 00:00:00"));
        Ok(())
    }

    #[tokio::test]
    async fn a_timestamp_inside_a_struct_an_array_or_a_map_is_wall_clock_time_too() {
        use datafusion::arrow::array::{Array, AsArray};
        use datafusion::arrow::datatypes::TimestampMicrosecondType;
        use datafusion::arrow::record_batch::RecordBatch;
        let ctx = super::super::functions::add(datafusion::prelude::SessionContext::new());
        async fn run(ctx: &datafusion::prelude::SessionContext, sql: &str) -> RecordBatch {
            ctx.sql(sql).await.unwrap().collect().await.unwrap().remove(0)
        }
        // (a microsecond timestamp: DataFusion's TIMESTAMP literal is nanoseconds, which a nested value keeps)
        let ts = |text: &str| format!("arrow_cast(TIMESTAMP '{text}', 'Timestamp(Microsecond, None)')");
        let la = "'America/Los_Angeles'";
        let struct_of = format!("named_struct('t', {})", ts("2024-01-01 18:00:00"));
        let array_of = format!("make_array({})", ts("2024-07-01 18:00:00"));
        let map_of = format!("map(['k'], [{}])", ts("2024-01-01 18:00:00"));

        let s = run(&ctx, &format!("SELECT spark_wall({struct_of}, {la}) AS s")).await;
        let t = s.column(0).as_struct().column_by_name("t").unwrap().as_primitive::<TimestampMicrosecondType>().value(0);
        assert_eq!(t, utc("2024-01-01 10:00:00"));
        let a = run(&ctx, &format!("SELECT spark_wall({array_of}, {la}) AS a")).await;
        let a = a.column(0).as_list::<i32>().value(0);
        assert_eq!(a.as_primitive::<TimestampMicrosecondType>().value(0), utc("2024-07-01 11:00:00")); // (PDT, -07:00)
        let m = run(&ctx, &format!("SELECT spark_wall({map_of}, {la}) AS m")).await;
        let m = m.column(0).as_map();
        assert_eq!(m.entries().column(1).as_primitive::<TimestampMicrosecondType>().value(0), utc("2024-01-01 10:00:00"));

        let nulls = run(&ctx, &format!("SELECT spark_wall(CASE WHEN 1 = 0 THEN {struct_of} END, {la}) AS s")).await;
        assert!(nulls.column(0).is_null(0));

        for (sql, plain) in [
            (format!("SELECT spark_wall({struct_of}, {la}) AS x"), format!("SELECT {struct_of} AS x")),
            (format!("SELECT spark_wall({array_of}, {la}) AS x"), format!("SELECT {array_of} AS x")),
            (format!("SELECT spark_wall({map_of}, {la}) AS x"), format!("SELECT {map_of} AS x")),
        ] {
            let (walled, input) = (run(&ctx, &sql).await, run(&ctx, &plain).await);
            assert_eq!(walled.schema().field(0).data_type(), input.schema().field(0).data_type(), "{sql}");
        }
    }

    /// A quoted pattern in a Spark timestamp call is the pattern it was written as, after the rewrite prints it: the SQL
    /// `'yyyy-MM-dd''''HH:mm'` is the pattern `yyyy-MM-dd''HH:mm`, whose `''` is one quote in the text (`java_format`),
    /// so `2024-01-02'03:00` reads as 03:00 UTC. Printed as sqlparser prints it, the pattern would be `yyyy-MM-dd'HH:mm`,
    /// its time quoted away. (The minute is there because chrono reads an hour alone as no time: the date's midnight.)
    #[tokio::test]
    async fn a_quoted_pattern_in_a_spark_timestamp_rewrite_answers_as_written() -> anyhow::Result<()> {
        use datafusion::arrow::array::AsArray;
        use datafusion::arrow::datatypes::TimestampMicrosecondType;
        let ctx = super::super::functions::add(datafusion::prelude::SessionContext::new());
        let mut call = crate::expander::parse_expr("to_timestamp('2024-01-02''03:00', 'yyyy-MM-dd''''HH:mm')")?;
        let ast::Expr::Function(f) = &mut call else { panic!("a call") };
        let rewritten = function(f, "UTC", false)?.expect("the call is rewritten");
        let sql = format!("SELECT {} AS t", crate::text::print(&rewritten));
        let batch = ctx.sql(&sql).await?.collect().await?.remove(0);
        assert_eq!(batch.column(0).as_primitive::<TimestampMicrosecondType>().value(0), utc("2024-01-02 03:00:00"), "{sql}");
        Ok(())
    }
}
