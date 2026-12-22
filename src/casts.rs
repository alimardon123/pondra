//! A cast of a decimal or a float to an integer rounds, as Postgres and DuckDB round it, where Arrow's
//! cast drops the fraction: `CAST(2.5 AS INT)` is 3 (a decimal rounds half away from zero) and
//! `CAST(2.5::DOUBLE AS INT)` is 2 (a float rounds half to even, as C's `rint`: 3.5 is 4). A query's
//! casts take `pondra_whole` of their value (`Rounds`, an analyzer rule after type coercion), and a
//! value written into an integer column, or a constant or a setval's value cast into one, is rounded the
//! same way (`into`).
//!
//! A list, a struct or a map cast to text is written as DuckDB writes it (`nested_text`): `[1, NULL]`, `{'a': 1, 'b': x}`,
//! `{k=1}`. Arrow writes a list's NULL as nothing, and refuses a struct and a map. A map's literal key in `m[k]` is cast to
//! the map's key type (`keyed`), as DuckDB reads `m[1]` of a `MAP(INT, …)`.
//! A text cast to an integer reads `0x1F`, `0o17`, `0b101` and `1_000` as Postgres reads them (`radix::read`).
//!
//! A timestamp or a time cast to text is written as DuckDB 2.0 writes it (`leaf_texts`, `pondra_leaf_text`): a space between
//! its date and its time (`2024-01-02 03:04:05`), a fraction with only its digits (`.5`, where Arrow writes `.500`), and a
//! zoned timestamp's offset short (`+00` for Arrow's `Z`, `-05` for `-05:00`, `+05:30` as it is). A list, a struct or a map of
//! them is written so too (`leaf_text`). A float's exponent has a sign and two digits (`1e+20`, `1e-07`), as both Postgres and
//! DuckDB write it, and an interval is written as Postgres writes it (`1 day 02:00:00`, `-1 days +01:00:00`,
//! `interval_text::write`). `TextCasts` runs before type coercion, so only the casts a query writes are rewritten:
//! an implicit cast that DataFusion's coercion adds (`'x' || ts`) is left as Arrow writes it (`T`, `.500`, `Z`).
//!
//! A text cast to a TIMESTAMP with no zone is read as the wall-clock time it writes, any zone after it dropped (`local_text`):
//! `CAST('2024-01-02 03:04:05+02' AS TIMESTAMP)` is `2024-01-02 03:04:05`, as in Postgres and DuckDB. A list of texts cast to
//! a list of times is read so text by text (`texts_listed`). A DATE's, a TIME's and a TIMESTAMP's texts in the other forms
//! Postgres reads (`Jan 5 2024`, `040506`) are written as Arrow reads them (`moment_text`), and a text of a number past a
//! float's range is refused (`past_float`), where Arrow read `1e400` as Infinity.
//!
//! A timestamp cast to one of fewer places is rounded, not cut, as Postgres and DuckDB round it (`placed`):
//! `'2024-01-02 03:04:05.5'::timestamp(0)` is `03:04:06`.
//!
//! A cast that keeps no order says so (`unordered`): a TIMESTAMP's time of day begins again each day, but DataFusion takes a
//! cast between any two types that aren't text as keeping its values' order, and left out files whose first and last times
//! of day stood on either side of `ts::time = '10:00'`.
//!
//! In Spark SQL (a session's `SET language = 'spark'`, and `spark_sql('…')`) a cast to an integer is written as a cast of
//! `pondra_truncate(x)` as the statement arrives (`sparksql.rs`): the fraction is cut toward zero, as Spark and Polars
//! cast (`CAST(2.7 AS INT)` is 2 and `CAST(-2.7 AS INT)` is -2), and `Rounds` leaves a value already cut alone.
use datafusion::arrow::array::{Array, ArrayRef, ArrowNativeTypeOp, AsArray, PrimitiveArray, StringArray, StringBuilder};
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::arrow::compute::{cast, cast_with_options, CastOptions};
use datafusion::arrow::datatypes::{ArrowNativeType, DataType, Decimal128Type, Decimal256Type, Decimal32Type, Decimal64Type, DecimalType, FieldRef, Float32Type, Float64Type, Int64Type, TimeUnit};
use datafusion::arrow::error::ArrowError;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{DFSchema, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::expr::{Cast, TryCast};
use datafusion::logical_expr::{ColumnarValue, Expr, ExprSchemable, LogicalPlan, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::optimizer::analyzer::AnalyzerRule;
use crate::optimize::{wants, Looks};
use datafusion::prelude::SessionContext;
use crate::codes::Violation;
use std::borrow::Cow;
use std::sync::{Arc, LazyLock};

/// Can a value of this type hold a fraction that a cast to an integer would drop: a float, or a
/// decimal with places.
pub fn fractional(t: &DataType) -> bool {
    match t {
        DataType::Float16 | DataType::Float32 | DataType::Float64 => true,
        DataType::Decimal32(_, s) | DataType::Decimal64(_, s) | DataType::Decimal128(_, s) | DataType::Decimal256(_, s) => *s > 0,
        _ => false,
    }
}

/// The values rounded to whole numbers, as a cast to an integer rounds them: a decimal half away
/// from zero, a float half to even. A decimal keeps its scale and gains a digit (99.5 is 100.0).
/// Any other type is returned as it is.
pub fn whole(c: &ArrayRef) -> Result<ArrayRef> {
    Ok(match c.data_type() {
        DataType::Float64 => Arc::new(c.as_primitive::<Float64Type>().unary::<_, Float64Type>(f64::round_ties_even)),
        DataType::Float32 => Arc::new(c.as_primitive::<Float32Type>().unary::<_, Float32Type>(f32::round_ties_even)),
        DataType::Float16 => cast(&whole(&cast(c, &DataType::Float32)?)?, &DataType::Float16)?, // (every whole f16 is an f32)
        DataType::Decimal32(..) => Arc::new(decimal::<Decimal32Type>(c.as_primitive(), true)?),
        DataType::Decimal64(..) => Arc::new(decimal::<Decimal64Type>(c.as_primitive(), true)?),
        DataType::Decimal128(..) => Arc::new(decimal::<Decimal128Type>(c.as_primitive(), true)?),
        DataType::Decimal256(..) => Arc::new(decimal::<Decimal256Type>(c.as_primitive(), true)?),
        _ => c.clone(),
    })
}

/// The values with their fraction cut toward zero, as Spark's and Polars' casts to an integer cut it:
/// 2.7 is 2, -2.7 is -2. A decimal keeps its type (no digit is added). Any other type is returned as it is.
pub fn truncated(c: &ArrayRef) -> Result<ArrayRef> {
    Ok(match c.data_type() {
        DataType::Float64 => Arc::new(c.as_primitive::<Float64Type>().unary::<_, Float64Type>(f64::trunc)),
        DataType::Float32 => Arc::new(c.as_primitive::<Float32Type>().unary::<_, Float32Type>(f32::trunc)),
        DataType::Float16 => cast(&truncated(&cast(c, &DataType::Float32)?)?, &DataType::Float16)?, // (every whole f16 is an f32)
        DataType::Decimal32(..) => Arc::new(decimal::<Decimal32Type>(c.as_primitive(), false)?),
        DataType::Decimal64(..) => Arc::new(decimal::<Decimal64Type>(c.as_primitive(), false)?),
        DataType::Decimal128(..) => Arc::new(decimal::<Decimal128Type>(c.as_primitive(), false)?),
        DataType::Decimal256(..) => Arc::new(decimal::<Decimal256Type>(c.as_primitive(), false)?),
        _ => c.clone(),
    })
}

/// A column as type `t`, or the refusal of the first value that won't go (never a quiet NULL), with Postgres's words
/// and SQLSTATE (`refused`). A value with a fraction going into an integer type is rounded first, as every other cast
/// into an integer rounds it (`whole`, invariant 293); the rest is Arrow's cast with `safe` off. Rows written into
/// tables, setval's value, COPY's text and a constant folded at planning all come this way.
pub fn into(c: &ArrayRef, t: &DataType) -> Result<ArrayRef> {
    if c.data_type() == t {
        return Ok(c.clone());
    }
    let c = match t {
        t if t.is_integer() && fractional(c.data_type()) => whole(c)?,
        DataType::Date32 | DataType::Date64 | DataType::Time32(_) | DataType::Time64(_) => wall_texts(c, t),
        DataType::Timestamp(unit @ (TimeUnit::Second | TimeUnit::Millisecond), zone) => {
            let read = if textual(c.data_type()) { into(c, &DataType::Timestamp(TimeUnit::Microsecond, zone.clone()))? } else { c.clone() };
            in_places(&read, unit)?
        }
        _ => c.clone(),
    };
    let out = cast_with_options(&c, t, &CastOptions { safe: false, ..Default::default() }).map_err(|e| refused(&c, t, e))?;
    if textual(c.data_type()) && matches!(t, DataType::Float32 | DataType::Float64) {
        in_range(&c, &out)?;
    }
    Ok(out)
}

/// Is `t` one of Arrow's types of text?
fn textual(t: &DataType) -> bool { matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) }

/// Is `x`, what Rust reads the text `s` as, an infinity or a zero that stands for a number past a float type's range, as
/// `1e400` and `1e-400` are past a DOUBLE's? (A named infinity has no digit.) Postgres refuses such a text (22003).
pub fn past_float(s: &str, x: f64) -> bool {
    let digit = |s: &str, least: u8| s.bytes().any(|b| (least..=b'9').contains(&b));
    (x.is_infinite() && digit(s, b'0')) || (x == 0.0 && digit(s.split(['e', 'E']).next().unwrap_or_default(), b'1'))
}

/// The refusal of `s`, past the range of the float type `t` (`past_float`), in Postgres's words.
fn float_refusal(s: &str, t: &DataType) -> DataFusionError {
    external(format!("\"{}\" is out of range for type {}", s.trim(), pg_name(t).unwrap_or_default()), "22003")
}

/// Refuses the first of `texts` past the range of the type of `floats`, the numbers read of them (`past_float`). Only a text
/// read as zero or an infinity is looked at.
fn in_range(texts: &ArrayRef, floats: &ArrayRef) -> Result<()> {
    let read = cast(floats, &DataType::Float64)?;
    let read = read.as_primitive::<Float64Type>().values();
    let odd = |x: &f64| *x == 0.0 || x.is_infinite();
    if !read.iter().any(odd) {
        return Ok(());
    }
    let texts = cast(texts, &DataType::Utf8)?;
    let texts = texts.as_string::<i32>();
    match (0..texts.len()).find(|&i| odd(&read[i]) && texts.is_valid(i) && past_float(texts.value(i), read[i])) {
        Some(i) => Err(float_refusal(texts.value(i), floats.data_type())),
        None => Ok(()),
    }
}

/// Timestamps rounded to the places `unit` has, of the type they were, as Postgres rounds one into a TIMESTAMP(0) or (3): to
/// the nearest, a half away from its first day, 2000-01-01. (Arrow's cast cuts them, toward 1970.) Any other values, and
/// timestamps of no more places, are as they are.
fn in_places(c: &ArrayRef, unit: &TimeUnit) -> Result<ArrayRef> {
    let DataType::Timestamp(of, _) = c.data_type() else { return Ok(c.clone()) };
    let step = per_second(of) / per_second(unit);
    if step <= 1 {
        return Ok(c.clone());
    }
    let first = 946_684_800 * per_second(of); // (2000-01-01, counted from 1970)
    let nearest = |x: i64| {
        let at = x.saturating_sub(first);
        at.saturating_add(if at < 0 { -step / 2 } else { step / 2 }) / step * step + first
    };
    let counts = cast(c, &DataType::Int64)?;
    let rounded: ArrayRef = Arc::new(counts.as_primitive::<Int64Type>().unary::<_, Int64Type>(nearest));
    Ok(cast(&rounded, c.data_type())?)
}

/// How many of `unit` a second has.
fn per_second(unit: &TimeUnit) -> i64 {
    match unit {
        TimeUnit::Second => 1,
        TimeUnit::Millisecond => 1_000,
        TimeUnit::Microsecond => 1_000_000,
        TimeUnit::Nanosecond => 1_000_000_000,
    }
}

/// The refusal of a value that the CSV reader couldn't parse as its column's type, from the text of the error (Arrow's
/// `Error while parsing value '<v>' as type '<T>' …`; a leader's answer comes as text): the words and SQLSTATE `into`
/// gives that value, so `2.5` into an integer is 22P02 as Postgres has it. None for any other text, or when the cast
/// takes the value.
pub fn parse_refusal(text: &str) -> Option<DataFusionError> { refusal_of(text, None) }

/// `parse_refusal` for a value read from a file: its words end with `place`, the file and the line a person counts it on
/// (` (file, line 2)`), which the caller works out (`copy::line_of`: Arrow's own count of lines is not a file's line).
pub fn parse_refusal_in(text: &str, place: &str) -> Option<DataFusionError> { refusal_of(text, Some(place)) }

/// The column (from 0) and the text of the value a CSV reader refused in `text`: the file's cell the caller finds the line
/// of (`copy::line_of`).
pub fn refused_cell(text: &str) -> Option<(usize, String)> {
    let c = PARSE.captures(text)?;
    Some((c[3].parse().ok()?, c[1].to_string()))
}

static PARSE: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r"(?s)Error while parsing value '(.*?)' as type '([^']+)' for column (\d+) at line \d+").expect("a regex"));

fn refusal_of(text: &str, place: Option<&str>) -> Option<DataFusionError> {
    let c = PARSE.captures(text)?;
    let t = c[2].parse::<DataType>().ok()?;
    let value: ArrayRef = Arc::new(StringArray::from(vec![c[1].to_string()]));
    let refusal = into(&value, &t).err()?;
    let Some(place) = place else { return Some(refusal) };
    let e = anyhow::Error::from(refusal);
    Some(external(format!("{} ({place})", crate::codes::words(&e)), crate::codes::of(&e)))
}

/// A refusal with Postgres's words and SQLSTATE, as a DataFusion error (`codes::of` finds the code through the chain).
fn external(words: impl Into<String>, code: &'static str) -> DataFusionError {
    DataFusionError::External(Box::new(Violation(words.into(), code)))
}

/// The refusal of a cast of `c` to `t` that Arrow failed with `e`: text by its first value the safe cast turns to
/// NULL (`text_refusal`), a number by its type's range (`number_refusal`). What Postgres has no words for keeps Arrow's error.
fn refused(c: &ArrayRef, t: &DataType, e: ArrowError) -> DataFusionError {
    let source = match c.data_type() {
        DataType::Dictionary(_, values) => values.as_ref(), // (a Hive partition's column: its values are text)
        v => v,
    };
    if matches!(source, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) {
        text_refusal(c, t, e)
    } else if source.is_numeric() {
        if t.is_decimal() && has_nan(c) {
            nan_refusal()
        } else {
            number_refusal(t, e)
        }
    } else {
        e.into()
    }
}

/// The refusal of text `c` that won't cast to `t`, by its first value the safe cast turns to NULL, as Postgres reads it:
/// a text that overflows an integer type is 22003 with its value; a number that a decimal can't hold is 22003 (its size
/// refused it: 99.95 rounds to 100.0 in a numeric(3, 1); 1e5 and inf are numbers too, as Rust reads them); other text is
/// 22P02 with the type's name, and Arrow's words when the type has no name here.
fn text_refusal(c: &ArrayRef, t: &DataType, e: ArrowError) -> DataFusionError {
    let plain = || external(e.to_string(), "22P02");
    let Ok(texts) = cast(c, &DataType::Utf8) else { return plain() };
    let safe = CastOptions { safe: true, ..Default::default() };
    let Ok(safe_cast) = cast_with_options(&texts, t, &safe) else { return plain() };
    let values = texts.as_string::<i32>();
    let Some(i) = (0..values.len()).find(|&i| values.is_valid(i) && safe_cast.is_null(i)) else { return plain() };
    let text = values.value(i);
    if t.is_decimal() && text.trim().eq_ignore_ascii_case("nan") {
        return nan_refusal();
    }
    let range = match t {
        DataType::Int16 if overflows::<i16>(text) => Some("smallint"),
        DataType::Int32 if overflows::<i32>(text) => Some("integer"),
        DataType::Int64 if overflows::<i64>(text) => Some("bigint"),
        _ => None,
    };
    if let Some(name) = range {
        return external(format!("value \"{text}\" is out of range for type {name}"), "22003");
    }
    if t.is_decimal() && text.trim().parse::<f64>().is_ok() { // (a number Rust reads that a decimal can't hold: Postgres's numeric input reads 1e5 and Infinity too)
        return external("numeric field overflow", "22003");
    }
    match pg_name(t) {
        Some(name) => external(format!("invalid input syntax for type {name}: \"{text}\""), "22P02"),
        None => plain(),
    }
}

/// The refusal of NaN going into a decimal (`numeric(p, s)`): Postgres keeps NaN in numeric, a decimal column here holds
/// numbers only (0A000, named, so it is not taken for a value that is too big: 22003).
fn nan_refusal() -> DataFusionError {
    external("NaN can't go into a decimal column (numeric(p, s)): Postgres keeps NaN in numeric, but a decimal here holds only numbers", "0A000")
}

/// Is there a NaN in a float column (a cast of it into a decimal is refused by name: `nan_refusal`).
fn has_nan(c: &ArrayRef) -> bool {
    match c.data_type() {
        DataType::Float64 => c.as_primitive::<Float64Type>().iter().flatten().any(f64::is_nan),
        DataType::Float32 => c.as_primitive::<Float32Type>().iter().flatten().any(f32::is_nan),
        _ => false,
    }
}

/// The refusal of a number that won't go into `t`: Postgres's range words for the integer types it has (smallint, integer,
/// bigint, NaN and the infinities too), 22003 for a decimal, and Arrow's words, as 22003, for an integer Postgres has no
/// type for (Int8, the unsigned ones). Any other target keeps Arrow's error.
pub(crate) fn number_refusal(t: &DataType, e: ArrowError) -> DataFusionError {
    match t {
        DataType::Int16 => external("smallint out of range", "22003"),
        DataType::Int32 => external("integer out of range", "22003"),
        DataType::Int64 => external("bigint out of range", "22003"),
        t if t.is_decimal() => external("numeric field overflow", "22003"),
        t if t.is_integer() => external(e.to_string(), "22003"),
        _ => e.into(),
    }
}

/// Postgres's name for a type that a text is cast to, as its `invalid input syntax for type …` names it.
fn pg_name(t: &DataType) -> Option<&'static str> {
    Some(match t {
        DataType::Int16 => "smallint",
        DataType::Int32 => "integer",
        DataType::Int64 => "bigint",
        DataType::Float32 => "real",
        DataType::Float64 => "double precision",
        DataType::Boolean => "boolean",
        DataType::Date32 | DataType::Date64 => "date",
        DataType::Timestamp(_, None) => "timestamp",
        DataType::Timestamp(_, Some(_)) => "timestamp with time zone",
        DataType::Time32(_) | DataType::Time64(_) => "time",
        t if t.is_decimal() => "numeric",
        _ => return None,
    })
}

/// Whether `text` is an integer that parses as `T` only by overflowing it (a space around it is not a digit).
fn overflows<T: std::str::FromStr<Err = std::num::ParseIntError>>(text: &str) -> bool {
    use std::num::IntErrorKind::{NegOverflow, PosOverflow};
    matches!(text.trim().parse::<T>(), Err(e) if matches!(e.kind(), PosOverflow | NegOverflow))
}

/// `whole`'s type for values of type `t`.
fn whole_type(t: &DataType) -> DataType {
    let wider = |p: &u8, max: u8| (*p + 1).min(max);
    match t {
        DataType::Decimal32(p, s) if *s > 0 => DataType::Decimal32(wider(p, Decimal32Type::MAX_PRECISION), *s),
        DataType::Decimal64(p, s) if *s > 0 => DataType::Decimal64(wider(p, Decimal64Type::MAX_PRECISION), *s),
        DataType::Decimal128(p, s) if *s > 0 => DataType::Decimal128(wider(p, Decimal128Type::MAX_PRECISION), *s),
        DataType::Decimal256(p, s) if *s > 0 => DataType::Decimal256(wider(p, Decimal256Type::MAX_PRECISION), *s),
        t => t.clone(),
    }
}

/// A decimal column's values at the decimal point, in their own scale: rounded half away from zero
/// (`rounds`), or cut toward zero.
fn decimal<T: DecimalType>(a: &PrimitiveArray<T>, rounds: bool) -> Result<PrimitiveArray<T>> {
    let s = match a.data_type() {
        DataType::Decimal32(_, s) | DataType::Decimal64(_, s) | DataType::Decimal128(_, s) | DataType::Decimal256(_, s) => *s,
        _ => 0,
    };
    if s <= 0 {
        return Ok(a.clone());
    }
    let one = T::Native::usize_as(10).pow_wrapping(s as u32); // (1 in the column's scale)
    let half = one.div_wrapping(T::Native::usize_as(2));
    let dropped = a.unary::<_, T>(|v| {
        let fraction = v.mod_wrapping(one); // (with the value's sign)
        let cut = v.sub_wrapping(fraction);
        if !rounds {
            cut
        } else if fraction.is_ge(half) {
            cut.add_wrapping(one)
        } else if fraction.is_le(half.neg_wrapping()) {
            cut.sub_wrapping(one)
        } else {
            cut
        }
    });
    let t = if rounds { whole_type(a.data_type()) } else { a.data_type().clone() }; // (a cut keeps the type; a rounding can need a digit more)
    Ok(dropped.with_data_type(t))
}

/// `pondra_whole(x)` (`whole`: rounds, at `[0]`) and `pondra_truncate(x)` (`truncated`: cuts toward zero, at
/// `[1]`): what `Rounds` puts in a cast to an integer; `pondra_nested_text(x)` (`nested_text`, at `[2]`), what it puts in
/// a cast of a list, a struct or a map to text; and `pondra_leaf_text(x)` (`leaf_texts`, at `[3]`), what `TextCasts` puts
/// in a cast of a timestamp, a time, a float or an interval to text; and `pondra_local_text(x)` (`local_text`, at `[4]`),
/// what `Rounds` puts in a cast of a text to a TIMESTAMP with no zone. One static holds them (`tools/per_node_check.py`
/// lists this one, and a second would need its own entry there); and `pondra_interval_text(x)` (at `[5]`, and its lenient
/// `pondra_try_interval_text(x)` at `[6]`), what `Rounds` puts in a cast of a text to an INTERVAL; and
/// `pondra_unordered(x)` (`Unordered`, at `[7]`), what it puts in a cast that keeps no order; `pondra_clock_text(x)` (at `[8]`),
/// what it puts in a cast of a text to a TIME; and `pondra_rounded_time(x, places)` (`RoundedTime`, at `[9]`), what it puts in a
/// cast of a timestamp to one of fewer places.
static WHOLE: LazyLock<[Arc<ScalarUDF>; 10]> = LazyLock::new(|| {
    let one = || Signature::any(1, Volatility::Immutable);
    let interval = |lenient| Arc::new(ScalarUDF::new_from_impl(IntervalText { lenient, signature: one() }));
    let wall = |to| Arc::new(ScalarUDF::new_from_impl(LocalText { to, signature: one() }));
    let (local, clock) = (wall(DataType::Timestamp(TimeUnit::Microsecond, None)), wall(DataType::Time64(TimeUnit::Nanosecond)));
    let unordered = Arc::new(ScalarUDF::new_from_impl(Unordered(one())));
    let rounded = Arc::new(ScalarUDF::new_from_impl(RoundedTime(Signature::any(2, Volatility::Immutable))));
    [udf(false), udf(true), text_udf(false), text_udf(true), local, interval(false), interval(true), unordered, clock, rounded]
});

/// `pondra_interval_text(x)`: each text read as Postgres reads an interval's text and written as the text Arrow's cast reads
/// as that interval (`interval_text::canonical`); a text that is none is refused (22007, or 22015 past a field's range).
/// `pondra_try_interval_text(x)` (`lenient`, under a TRY_CAST) gives NULL for it instead.
#[derive(Debug, PartialEq, Eq, Hash)]
struct IntervalText {
    lenient: bool,
    signature: Signature,
}

impl IntervalText {
    fn read(&self, s: &str) -> Result<Option<String>> {
        match crate::interval_text::canonical(s) {
            Ok(text) => Ok(Some(text)),
            Err(_) if self.lenient => Ok(None),
            Err(e) => Err(external(e.clone(), crate::interval_text::code(&e))),
        }
    }
}

impl ScalarUDFImpl for IntervalText {
    fn name(&self) -> &str { if self.lenient { "pondra_try_interval_text" } else { "pondra_interval_text" } }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> { Ok(types[0].clone()) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        use datafusion::arrow::array::{LargeStringArray, StringViewArray};
        let read = |v: Option<&str>| v.map(|s| self.read(s)).transpose().map(Option::flatten);
        each_text(&args.args[0], &|a: &ArrayRef| -> Result<ArrayRef> {
            Ok(match a.data_type() {
                DataType::Utf8 => Arc::new(a.as_string::<i32>().iter().map(read).collect::<Result<StringArray>>()?),
                DataType::LargeUtf8 => Arc::new(a.as_string::<i64>().iter().map(read).collect::<Result<LargeStringArray>>()?),
                DataType::Utf8View => Arc::new(a.as_string_view().iter().map(read).collect::<Result<StringViewArray>>()?),
                _ => a.clone(),
            })
        })
    }
}

/// `x`, texts or lists of them, with `f` run over its texts.
fn each_text(x: &ColumnarValue, f: &dyn Fn(&ArrayRef) -> Result<ArrayRef>) -> Result<ColumnarValue> {
    Ok(match x {
        ColumnarValue::Array(a) => ColumnarValue::Array(crate::zones::leaves(a, f)?),
        ColumnarValue::Scalar(v) => ColumnarValue::Scalar(ScalarValue::try_from_array(&crate::zones::leaves(&v.to_array()?, f)?, 0)?),
    })
}

/// A timestamp's text without the zone it names, as Postgres and DuckDB read a TIMESTAMP's text: `2024-01-02 03:04:05+02`,
/// `…05Z`, `…05.5-05:30`, `…05 UTC` and `…05 America/New_York` are all the wall-clock time they write, `2024-01-02 03:04:05`
/// (Arrow's cast read them as instants, and wrote the time at UTC). The zone is what follows the time's digits: a sign and an
/// offset's digits, or a `Z`, `UTC`, `GMT` or a region (`Area/City`), or what follows a date alone after a space (`2026-01-31
/// +00`, pgjdbc's setDate). A DATE's and a TIME's text drops it so too. Any other text is as it is (the cast reads it, or
/// refuses it).
pub fn local_text(s: &str) -> &str {
    // (nearly every one is a date and digits with what stands between them, which name no zone: one look at its bytes)
    let b = s.as_bytes();
    if b.len() >= 10 && b[4] == b'-' && b[7] == b'-' && b[10..].iter().all(|c| c.is_ascii_digit() || matches!(c, b' ' | b'T' | b':' | b'.')) {
        return s;
    }
    let cut = match s.find(':') {
        Some(colon) => colon + s[colon..].bytes().take_while(|b| b.is_ascii_digit() || matches!(b, b':' | b'.')).count(),
        None => s.find(' ').unwrap_or(s.len()),
    };
    let zone = s[cut..].trim();
    let offset = |z: &[u8]| z.len() > 1 && matches!(z[0], b'+' | b'-') && z[1..].iter().all(|c| c.is_ascii_digit() || *c == b':');
    let region = |z: &str| z.contains('/') && z.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'_' | b'-' | b'+'));
    match ["z", "utc", "gmt"].iter().any(|n| zone.eq_ignore_ascii_case(n)) || offset(zone.as_bytes()) || region(zone) {
        true => s[..cut].trim_end(),
        false => s,
    }
}

/// The text Arrow's parser is given of `s` for a DATE, a TIME or a TIMESTAMP with no zone (`t`): with no zone (`local_text`),
/// and one in another form Postgres reads written as that parser reads it (`moment_text`).
fn wall_text<'a>(s: &'a str, t: &DataType) -> Cow<'a, str> {
    // (nearly every date is ten bytes and nearly every time digits and colons: one look at each)
    let b = s.as_bytes();
    let plain = match t {
        DataType::Date32 | DataType::Date64 => b.len() == 10 && b[4] == b'-' && b[7] == b'-',
        DataType::Time32(_) | DataType::Time64(_) => b.get(2) == Some(&b':') && b[3..].iter().all(|c| c.is_ascii_digit() || matches!(c, b':' | b'.')),
        _ => false,
    };
    if plain {
        return Cow::Borrowed(s);
    }
    let local = local_text(s);
    let read = match t {
        DataType::Date32 | DataType::Date64 => crate::moment_text::date(local),
        DataType::Time32(_) | DataType::Time64(_) => crate::moment_text::clock(local),
        _ => crate::moment_text::moment(local),
    };
    read.map_or(Cow::Borrowed(local), Cow::Owned)
}

/// The texts of `a`, each as `wall_text` has it. An array whose texts are all so already, as nearly every one's are, or that
/// holds none, is returned as it was.
pub fn wall_texts(a: &ArrayRef, t: &DataType) -> ArrayRef {
    use datafusion::arrow::array::{LargeStringArray, StringViewArray};
    let other = |s: Option<&str>| s.map(|s| (s.len(), wall_text(s, t))).is_some_and(|(n, w)| matches!(w, Cow::Owned(_)) || w.len() != n);
    match a.data_type() {
        DataType::Utf8 if a.as_string::<i32>().iter().any(other) => Arc::new(a.as_string::<i32>().iter().map(|s| s.map(|s| wall_text(s, t))).collect::<StringArray>()),
        DataType::LargeUtf8 if a.as_string::<i64>().iter().any(other) => Arc::new(a.as_string::<i64>().iter().map(|s| s.map(|s| wall_text(s, t))).collect::<LargeStringArray>()),
        DataType::Utf8View if a.as_string_view().iter().any(other) => Arc::new(a.as_string_view().iter().map(|s| s.map(|s| wall_text(s, t))).collect::<StringViewArray>()),
        _ => a.clone(),
    }
}

/// `pondra_local_text(x)`, and `pondra_clock_text(x)` for a TIME: `wall_text` of each text, a list's too.
#[derive(Debug, PartialEq, Eq, Hash)]
struct LocalText {
    to: DataType,
    signature: Signature,
}

impl ScalarUDFImpl for LocalText {
    fn name(&self) -> &str { if matches!(self.to, DataType::Time64(_)) { "pondra_clock_text" } else { "pondra_local_text" } }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> { Ok(types[0].clone()) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> { each_text(&args.args[0], &|a: &ArrayRef| Ok(wall_texts(a, &self.to))) }
}

/// `pondra_rounded_time(x, places)`: the timestamps `x` rounded to 0 or 3 places (`in_places`), of the type they were.
#[derive(Debug, PartialEq, Eq, Hash)]
struct RoundedTime(Signature);

impl ScalarUDFImpl for RoundedTime {
    fn name(&self) -> &str { "pondra_rounded_time" }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> { Ok(types[0].clone()) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let unit = match &args.args[1] {
            ColumnarValue::Scalar(ScalarValue::Int64(Some(0))) => TimeUnit::Second,
            _ => TimeUnit::Millisecond,
        };
        Ok(match &args.args[0] {
            ColumnarValue::Array(a) => ColumnarValue::Array(in_places(a, &unit)?),
            ColumnarValue::Scalar(v) => ColumnarValue::Scalar(ScalarValue::try_from_array(&in_places(&v.to_array()?, &unit)?, 0)?),
        })
    }
}

/// `pondra_unordered(x)`: `x` itself. What reads an order or a range through a cast (the pruning of files, manifests, batches
/// and row groups, a sort left out, a column's least and greatest value) reads none through a function, so a cast of it is
/// worked out on every row (`unordered`).
#[derive(Debug, PartialEq, Eq, Hash)]
struct Unordered(Signature);

impl ScalarUDFImpl for Unordered {
    fn name(&self) -> &str { "pondra_unordered" }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> { Ok(types[0].clone()) }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> { Ok(args.arg_fields[0].clone()) } // (never NULL where `x` never is)
    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> { Ok(args.args.swap_remove(0)) }
}

fn udf(truncate: bool) -> Arc<ScalarUDF> {
    Arc::new(ScalarUDF::new_from_impl(Whole { truncate, signature: Signature::any(1, Volatility::Immutable) }))
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Whole {
    truncate: bool, // (a cut toward zero, not a rounding)
    signature: Signature,
}

impl ScalarUDFImpl for Whole {
    fn name(&self) -> &str {
        if self.truncate { "pondra_truncate" } else { "pondra_whole" }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        Ok(if self.truncate { args[0].clone() } else { whole_type(&args[0]) })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let f = if self.truncate { truncated } else { whole };
        Ok(match &args.args[0] {
            ColumnarValue::Array(a) => ColumnarValue::Array(f(a)?),
            ColumnarValue::Scalar(v) => ColumnarValue::Scalar(ScalarValue::try_from_array(&f(&v.to_array()?)?, 0)?),
        })
    }
}

/// A UDF that writes its argument as text: `pondra_nested_text` (`nested_text`), or `pondra_leaf_text` (`leaf_texts`).
#[derive(Debug, PartialEq, Eq, Hash)]
struct Text {
    leaf: bool,
    signature: Signature,
}

fn text_udf(leaf: bool) -> Arc<ScalarUDF> {
    Arc::new(ScalarUDF::new_from_impl(Text { leaf, signature: Signature::any(1, Volatility::Immutable) }))
}

impl Text {
    fn write(&self, a: &ArrayRef) -> Result<ArrayRef> {
        if self.leaf { leaf_texts(a) } else { nested_text(a) }
    }
}

impl ScalarUDFImpl for Text {
    fn name(&self) -> &str {
        if self.leaf { "pondra_leaf_text" } else { "pondra_nested_text" }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        Ok(match &args.args[0] {
            ColumnarValue::Array(a) => ColumnarValue::Array(self.write(a)?),
            ColumnarValue::Scalar(v) => ColumnarValue::Scalar(ScalarValue::try_from_array(&self.write(&v.to_array()?)?, 0)?),
        })
    }
}

/// Is a value of this type a list, a struct or a map: one whose text `nested_text` writes.
pub(crate) fn nested(t: &DataType) -> bool {
    matches!(t, DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..) | DataType::Struct(_) | DataType::Map(..))
}

/// Lists', structs' or maps' text, as DuckDB writes it (and `list_literal` reads a list's back): a list in brackets
/// (`[1, NULL]`), a struct's fields by their names (`{'a': 1, 'b': x}`), a map's entries (`{k=1}`). A value inside that is
/// empty, starts or ends with a space, reads NULL, or holds a comma, a quote, a bracket, a brace, a parenthesis, `:`, `=`
/// or `\` is quoted (`'a,b'`, its `'` and `\` after a `\`), and a struct's names always are. Any other value is written as
/// Arrow writes it. A NULL list is NULL.
pub fn nested_text(a: &ArrayRef) -> Result<ArrayRef> {
    let writer = Writer::of(a.as_ref(), Style::Duck)?;
    let mut out = StringBuilder::with_capacity(a.len(), a.len() * 16);
    let mut s = String::new();
    for i in 0..a.len() {
        if a.is_null(i) {
            out.append_null();
            continue;
        }
        s.clear();
        writer.write(i, &mut s)?;
        out.append_value(&s);
    }
    Ok(Arc::new(out.finish()))
}

/// The text Postgres's array_out writes for an array whose items are `items` (a list row's values, `concat`'s): `{a,"b c",NULL}`.
/// Its leaves are written as a cast writes them (`leaf`), but a float's infinities and NaN as Postgres writes them and a
/// boolean `t` or `f`; an item is quoted as array_out quotes one (`array_quoted`). A nested list's text is its own,
/// unquoted; a struct's or a map's is a cast's, quoted.
pub(crate) fn array_out(items: &ArrayRef) -> Result<String> {
    let writer = Writer::of(items.as_ref(), Style::Postgres)?;
    let mut s = String::from("{");
    for i in 0..items.len() {
        if i > 0 {
            s.push(',');
        }
        writer.write(i, &mut s)?;
    }
    s.push('}');
    Ok(s)
}

/// Whose text a list is written in: DuckDB's (a cast's: `[1, NULL, 3]`), or Postgres's array_out (`concat`'s: `{1,NULL,3}`).
#[derive(Clone, Copy, PartialEq)]
enum Style {
    Duck,
    Postgres,
}

/// How a column's values are written, made once for the column: each list's items are at their offsets in one array of
/// items, each struct's fields in one array a field, so each leaf array is read by one formatter. Its NULLs are the
/// array's logical ones (a NULL literal's array, and a dictionary's NULL values, have no null buffer of their own). A
/// struct's or a map's insides are DuckDB's in either style.
struct Writer<'a> {
    array: &'a dyn Array,
    nulls: Option<datafusion::arrow::buffer::NullBuffer>,
    kind: Kind<'a>,
    style: Style,
}

enum Kind<'a> {
    Leaf(ArrayFormatter<'a>),
    List(Box<Writer<'a>>),
    Struct(Vec<(&'a str, Writer<'a>)>),
    Map(Box<Writer<'a>>, Box<Writer<'a>>),
}

impl<'a> Writer<'a> {
    fn of(a: &'a dyn Array, style: Style) -> Result<Self> {
        let duck = Style::Duck;
        let kind = match a.data_type() {
            DataType::List(_) => Kind::List(Box::new(Writer::of(a.as_list::<i32>().values().as_ref(), style)?)),
            DataType::LargeList(_) => Kind::List(Box::new(Writer::of(a.as_list::<i64>().values().as_ref(), style)?)),
            DataType::FixedSizeList(..) => Kind::List(Box::new(Writer::of(a.as_fixed_size_list().values().as_ref(), style)?)),
            DataType::Struct(fields) => {
                Kind::Struct(fields.iter().zip(a.as_struct().columns()).map(|(f, c)| Ok((f.name().as_str(), Writer::of(c.as_ref(), duck)?))).collect::<Result<_>>()?)
            }
            DataType::Map(..) => Kind::Map(Box::new(Writer::of(a.as_map().keys().as_ref(), duck)?), Box::new(Writer::of(a.as_map().values().as_ref(), duck)?)),
            _ => Kind::Leaf(ArrayFormatter::try_new(a, &FormatOptions::default())?),
        };
        Ok(Writer { array: a, nulls: a.logical_nulls(), kind, style })
    }

    /// Row `i`'s text, after what `s` holds.
    fn write(&self, i: usize, s: &mut String) -> Result<()> {
        if self.nulls.as_ref().is_some_and(|n| n.is_null(i)) {
            s.push_str("NULL");
            return Ok(());
        }
        let a = self.array;
        if self.style == Style::Postgres {
            match &self.kind {
                Kind::Leaf(_) if a.data_type() == &DataType::Boolean => s.push(if a.as_boolean().value(i) { 't' } else { 'f' }),
                Kind::Leaf(f) => array_quoted(&postgres_float(a, leaf(a, f, i)?), s),
                Kind::Struct(_) | Kind::Map(..) => {
                    let mut text = String::new();
                    self.body(i, &mut text)?;
                    array_quoted(&text, s);
                }
                Kind::List(_) => self.body(i, s)?,
            }
            return Ok(());
        }
        self.body(i, s)
    }

    /// Row `i`'s text, not NULL, as DuckDB writes it (a list's brackets and commas by the style).
    fn body(&self, i: usize, s: &mut String) -> Result<()> {
        let a = self.array;
        match &self.kind {
            Kind::Leaf(f) => {
                let text = leaf(a, f, i)?;
                if quotes_needed(&text) {
                    quoted(&text, s);
                } else {
                    s.push_str(&text);
                }
            }
            Kind::List(items) => {
                let (start, end) = match a.data_type() {
                    DataType::LargeList(_) => {
                        let o = a.as_list::<i64>().value_offsets();
                        (o[i] as usize, o[i + 1] as usize)
                    }
                    DataType::FixedSizeList(_, n) => {
                        let start = a.as_fixed_size_list().value_offset(i) as usize;
                        (start, start + *n as usize)
                    }
                    _ => {
                        let o = a.as_list::<i32>().value_offsets();
                        (o[i] as usize, o[i + 1] as usize)
                    }
                };
                let (open, between, close) = match self.style {
                    Style::Duck => ('[', ", ", ']'),
                    Style::Postgres => ('{', ",", '}'),
                };
                s.push(open);
                for j in start..end {
                    if j > start {
                        s.push_str(between);
                    }
                    items.write(j, s)?;
                }
                s.push(close);
            }
            Kind::Struct(fields) => {
                s.push('{');
                for (n, (name, field)) in fields.iter().enumerate() {
                    if n > 0 {
                        s.push_str(", ");
                    }
                    quoted(name, s);
                    s.push_str(": ");
                    field.write(i, s)?;
                }
                s.push('}');
            }
            Kind::Map(keys, values) => {
                let o = a.as_map().value_offsets();
                s.push('{');
                for j in o[i] as usize..o[i + 1] as usize {
                    if j > o[i] as usize {
                        s.push_str(", ");
                    }
                    keys.write(j, s)?;
                    s.push('=');
                    values.write(j, s)?;
                }
                s.push('}');
            }
        }
        Ok(())
    }
}

/// A leaf's text as DuckDB 2.0 writes it inside a list, a struct or a map (12-06 audit L17): a timestamp with a space between
/// its date and its time, and a time's or timestamp's fraction with only the digits it has (`.5`, not `.500`), as DuckDB
/// writes `['2024-01-02 03:04:05.5']`. The quotes a colon brings come from `quotes_needed`, as they did. Other leaves are as
/// Arrow writes them, but a float's exponent (`exponent`) and its `nan` (Arrow's `NaN`).
fn leaf_text(a: &dyn Array, text: String) -> String {
    if matches!(a.data_type(), DataType::Float16 | DataType::Float32 | DataType::Float64) {
        return if text == "NaN" { "nan".into() } else { exponent(text) };
    }
    let stamp = matches!(a.data_type(), DataType::Timestamp(..));
    if !stamp && !matches!(a.data_type(), DataType::Time32(_) | DataType::Time64(_)) {
        return text;
    }
    let mut text = match stamp {
        true => text.replacen('T', " ", 1),
        false => text,
    };
    if let Some(dot) = text.find('.') {
        let frac = &text[dot + 1..];
        let digits = frac.bytes().take_while(u8::is_ascii_digit).count();
        let kept = frac[..digits].trim_end_matches('0');
        let rest = &frac[digits..];
        text = match kept.is_empty() {
            true => format!("{}{rest}", &text[..dot]),
            false => format!("{}.{kept}{rest}", &text[..dot]),
        };
    }
    if let DataType::Timestamp(_, Some(_)) = a.data_type() {
        text = short_offset(text);
    }
    text
}

/// A float's text with its exponent as Postgres and DuckDB write it: a sign and at least two digits (`1e+20`, `1e-07`,
/// `1.2345678901234568e+17`, where Arrow writes `1e20`, `1e-7`). A text with no exponent is as it is.
fn exponent(text: String) -> String {
    let Some(e) = text.find('e') else { return text };
    let (digits, sign) = match text[e + 1..].strip_prefix('-') {
        Some(d) => (d, '-'),
        None => (text[e + 1..].trim_start_matches('+'), '+'),
    };
    format!("{}e{sign}{digits:0>2}", &text[..e])
}

/// A zoned timestamp's offset as Postgres and DuckDB write it: `Z` (Arrow's UTC) is `+00`, `+05:00` is `+05`, `-05:00` is
/// `-05`, and any other offset (`+05:30`) is as it is.
fn short_offset(mut text: String) -> String {
    if let Some(z) = text.strip_suffix('Z') {
        return format!("{z}+00");
    }
    let n = text.len();
    if n >= 6 && text.ends_with(":00") && matches!(text.as_bytes()[n - 6], b'+' | b'-') {
        text.truncate(n - 3);
    }
    text
}

/// Row `i` of a leaf array (`f`, its formatter) as its text: `leaf_text`'s, or an interval's as Postgres writes it
/// (`interval_text::write`: `1 day 02:00:00`, where Arrow writes `1 days 2 hours`).
fn leaf(a: &dyn Array, f: &ArrayFormatter, i: usize) -> Result<String> {
    use datafusion::arrow::datatypes::{IntervalDayTimeType, IntervalMonthDayNano, IntervalMonthDayNanoType, IntervalUnit, IntervalYearMonthType};
    let interval = match a.data_type() {
        DataType::Interval(IntervalUnit::MonthDayNano) => a.as_primitive::<IntervalMonthDayNanoType>().value(i),
        DataType::Interval(IntervalUnit::YearMonth) => IntervalMonthDayNano::new(a.as_primitive::<IntervalYearMonthType>().value(i), 0, 0),
        DataType::Interval(IntervalUnit::DayTime) => {
            let v = a.as_primitive::<IntervalDayTimeType>().value(i);
            IntervalMonthDayNano::new(0, v.days, i64::from(v.milliseconds) * 1_000_000)
        }
        _ => return Ok(leaf_text(a, f.value(i).try_to_string()?)),
    };
    Ok(crate::interval_text::write(interval))
}

/// A timestamp's, a time's, a float's or an interval's text at the top level (`pondra_leaf_text`): `leaf`'s, with no quotes (those are for items
/// inside a list), and a float's infinities and NaN as Postgres writes them (`Infinity`, `-Infinity`, `NaN`; DuckDB writes
/// `inf`, `-inf` and `nan`, as a list's text here does). NULL stays NULL.
pub fn leaf_texts(a: &ArrayRef) -> Result<ArrayRef> {
    let f = ArrayFormatter::try_new(a.as_ref(), &FormatOptions::default())?;
    let mut out = StringBuilder::with_capacity(a.len(), a.len() * 24);
    for i in 0..a.len() {
        if a.is_null(i) {
            out.append_null();
            continue;
        }
        out.append_value(postgres_float(a.as_ref(), leaf(a.as_ref(), &f, i)?));
    }
    Ok(Arc::new(out.finish()))
}

/// A leaf's text (`leaf`'s) with a float's infinities and NaN as Postgres writes them: `Infinity`, `-Infinity`, `NaN`.
fn postgres_float(a: &dyn Array, text: String) -> String {
    if !matches!(a.data_type(), DataType::Float16 | DataType::Float32 | DataType::Float64) {
        return text;
    }
    match text.as_str() {
        "inf" => "Infinity".into(),
        "-inf" => "-Infinity".into(),
        "nan" => "NaN".into(),
        _ => text,
    }
}

/// Does an item's text read back the same as a bare word in Postgres's array text: it is not empty, not NULL (any case), and
/// holds no quote, backslash, brace, comma or ASCII white space (a vertical tab too).
pub(crate) fn array_bare(t: &[u8]) -> bool {
    let special = |b: &u8| matches!(b, b'"' | b'\\' | b'{' | b'}' | b',' | b'\x0B') || b.is_ascii_whitespace();
    !t.is_empty() && !t.eq_ignore_ascii_case(b"NULL") && !t.iter().any(special)
}

/// An item's text as it sits in Postgres's array text: as it is when it may be bare (`array_bare`), else in double quotes
/// with each `"` and `\` inside after a `\`.
pub(crate) fn array_quoted(t: &str, s: &mut String) {
    if array_bare(t.as_bytes()) {
        s.push_str(t);
        return;
    }
    s.push('"');
    for c in t.chars() {
        if matches!(c, '"' | '\\') {
            s.push('\\');
        }
        s.push(c);
    }
    s.push('"');
}

/// Does a value's text inside a list, a struct or a map need quotes to be read back as itself (DuckDB's rule).
fn quotes_needed(t: &str) -> bool {
    t.is_empty()
        || t.starts_with(char::is_whitespace)
        || t.ends_with(char::is_whitespace)
        || t.eq_ignore_ascii_case("null")
        || t.contains([',', '\'', '"', '[', ']', '{', '}', '(', ')', ':', '=', '\\'])
}

/// `t` in single quotes, its `'` and `\` each after a `\`.
fn quoted(t: &str, s: &mut String) {
    s.push('\'');
    for c in t.chars() {
        if c == '\'' || c == '\\' {
            s.push('\\');
        }
        s.push(c);
    }
    s.push('\'');
}

/// A list's text: Postgres's array literal (`{a,"b,c",NULL}`), or pgvector's and DuckDB's list in brackets (`[1,2,3]`): a bare NULL
/// is a NULL element, a quoted one is text, a bare element is trimmed of its spaces, and `{}` has no elements. Nested
/// ones are refused by name (0A000) for now.
pub fn list_literal(s: &str) -> anyhow::Result<Vec<Option<String>>> {
    let malformed = || crate::codes::coded("22P02", format!("malformed array literal: \"{s}\""));
    let t = s.trim();
    let body = t.strip_prefix('{').and_then(|b| b.strip_suffix('}')).or_else(|| t.strip_prefix('[').and_then(|b| b.strip_suffix(']'))).ok_or_else(malformed)?;
    let mut rest = body.trim_start();
    let mut items = Vec::new();
    if rest.is_empty() {
        return Ok(items);
    }
    loop {
        if rest.starts_with('{') || rest.starts_with('[') {
            return Err(crate::codes::coded("0A000", format!("nested array literals are not supported yet: \"{s}\"; write it as ARRAY[ARRAY[…], ARRAY[…]]")));
        }
        let (item, after) = if rest.starts_with('"') { quoted_item(rest) } else { bare_item(rest) }.ok_or_else(malformed)?;
        items.push(item);
        let after = after.trim_start();
        if after.is_empty() {
            return Ok(items);
        }
        rest = after.strip_prefix(',').ok_or_else(malformed)?.trim_start();
    }
}

/// A quoted element at the start of `s`, its escapes undone, and the text after its closing quote.
fn quoted_item(s: &str) -> Option<(Option<String>, &str)> {
    let mut out = String::new();
    let mut chars = s[1..].char_indices();
    while let Some((i, c)) = chars.next() {
        match c {
            '"' => return Some((Some(out), &s[2 + i..])),
            '\\' => out.push(chars.next()?.1),
            c => out.push(c),
        }
    }
    None
}

/// A bare element at the start of `s`: up to the next comma, trimmed, with `\x` read as `x`. A bare NULL is NULL,
/// and an empty element (`{a,,b}`) is malformed.
fn bare_item(s: &str) -> Option<(Option<String>, &str)> {
    let mut end = s.len();
    let mut chars = s.char_indices();
    while let Some((i, c)) = chars.next() {
        match c {
            '\\' => {
                chars.next();
            }
            ',' => {
                end = i;
                break;
            }
            _ => {}
        }
    }
    let raw = s[..end].trim();
    if raw.is_empty() {
        return None;
    }
    let item = if raw.eq_ignore_ascii_case("NULL") { None } else { Some(unescaped(raw)) };
    Some((item, &s[end..]))
}

/// `s` with each `\x` read as `x`.
fn unescaped(s: &str) -> String {
    let mut out = String::new();
    let mut escaped = false;
    for c in s.chars() {
        if c == '\\' && !escaped {
            escaped = true;
        } else {
            out.push(c);
            escaped = false;
        }
    }
    out
}

/// Registers `pondra_whole`, `pondra_truncate`, `pondra_nested_text`, `pondra_leaf_text`, `pondra_local_text`, `pondra_interval_text`, `pondra_try_interval_text`, `pondra_unordered`, `pondra_clock_text` and `pondra_rounded_time` in a session (`engine.rs`), for plans that name them.
pub fn register(ctx: &SessionContext) {
    for f in WHOLE.iter() {
        ctx.register_udf(f.as_ref().clone());
    }
}

/// Puts `pondra_whole` in every cast (and `TRY_CAST`) of a decimal with places or a float to an
/// integer. It runs after type coercion, so the casts coercion
/// adds round too. `arrow_cast(x, 'Int64')` becomes the cast it stands for here (the optimizer's
/// simplifier would make it one later, past this rule). A list, a struct or a map cast to text is a cast of its
/// `pondra_nested_text` (`listed`), and a text cast to a TIMESTAMP with no zone a cast of its `pondra_local_text`
/// (`localized`), and a text cast to an INTERVAL a cast of its `pondra_interval_text` (`intervaled`), a list of texts cast to
/// a list of either too (`texts_listed`), a cast to a TIMESTAMP of fewer places one of its `pondra_rounded_time` (`placed`), and
/// a cast that keeps no order one of `pondra_unordered` (`unordered`).
#[derive(Debug)]
pub struct Rounds;

/// Whether an expression casts to an integer, to text, to a TIMESTAMP with no zone or of fewer places, to an INTERVAL or a list
/// of times, a text that Arrow misreads to a DATE or a float, or to a type some values reach out of their order (a TIME too), or
/// compares a map's literal key: what `Rounds` changes (its look, and the rule's skip).
fn rounds_at(e: &Expr) -> bool {
    to_integer(e).is_some() || to_text(e) || map_key(e) || to_local(e) || to_places(e) || to_interval(e) || to_times(e) || misread(e).is_some() || may_disorder(e)
}

impl Looks for Rounds {
    fn looks_in(&self, e: &Expr, _: &ConfigOptions) -> bool {
        rounds_at(e)
    }
}

impl AnalyzerRule for Rounds {
    fn name(&self) -> &str {
        "pondra_casts_round"
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        plan.transform_up_with_subqueries(|plan| {
            // (most plans cast nothing to an integer: their inputs' schemas aren't merged for nothing)
            if !wants(self, &plan, config) {
                return Ok(Transformed::no(plan));
            }
            let schema = plan_schema(&plan)?;
            let names = datafusion::logical_expr::expr_rewriter::NamePreserver::new(&plan);
            plan.map_expressions(|e| {
                let name = names.save(&e);
                let e = e.transform_up(|e| rounded(e, &schema)?.transform_data(|e| listed(e, &schema))?.transform_data(|e| keyed(e, &schema))?.transform_data(|e| localized(e, &schema))?.transform_data(|e| placed(e, &schema))?.transform_data(|e| intervaled(e, &schema))?.transform_data(|e| texts_listed(e, &schema))?.transform_data(|e| unordered(e, &schema))?.transform_data(|e| crate::radix::read(e, &schema)))?;
                Ok(e.update_data(|e| name.restore(e)))
            })
        })
        .data()
    }
}

/// The schema a plan's expressions are over: its inputs' columns, and a table scan's own (its filters name them).
pub(crate) fn plan_schema(plan: &LogicalPlan) -> Result<DFSchema> {
    let mut schema = datafusion::logical_expr::utils::merge_schema(&plan.inputs());
    if let LogicalPlan::TableScan(ts) = plan {
        schema.merge(&DFSchema::try_from_qualified_schema(ts.table_name.clone(), &ts.source.schema())?); // (its filters name its own columns)
    }
    Ok(schema)
}

/// A cast an extension reads its own way in `TextCasts`' walk: whether a cast is one it reads, and the cast as it reads it
/// (`pg_bytea`: a text cast to a bytea, Postgres's form or DuckDB's).
#[derive(Clone, Copy)]
pub struct CastReader {
    pub takes: fn(&Expr) -> bool,
    pub read: fn(Expr, &DFSchema) -> Result<Transformed<Expr>>,
}

impl std::fmt::Debug for CastReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CastReader")
    }
}

/// The cast readers extensions add (the registry's section), each run in `TextCasts`' walk.
#[derive(Default)]
pub struct CastReaders(pub Vec<CastReader>);

impl crate::registry::Section for CastReaders {
    const NAME: &'static str = "cast readers";
}

/// A timestamp, a time, a float or an interval cast to text as `pondra_leaf_text` (`leaf_texts`), and the casts the
/// extensions' readers take as they read them. It runs before type coercion, so only the casts a query writes are
/// rewritten: a cast coercion adds (`'x' || ts`) is left as Arrow writes it.
#[derive(Debug)]
pub struct TextCasts(pub Vec<CastReader>);

impl Looks for TextCasts {
    /// Whether an expression casts to text, or is a cast an extension's reader takes. Its look, and the rule's skip, ask it of
    /// each expression.
    fn looks_in(&self, e: &Expr, _: &ConfigOptions) -> bool {
        to_text(e) || self.0.iter().any(|r| (r.takes)(e))
    }
}

impl AnalyzerRule for TextCasts {
    fn name(&self) -> &str {
        "pondra_text_casts"
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        plan.transform_up_with_subqueries(|plan| {
            // (most plans cast nothing to text: their inputs' schemas aren't merged for nothing)
            if !wants(self, &plan, config) {
                return Ok(Transformed::no(plan));
            }
            let schema = plan_schema(&plan)?;
            let names = datafusion::logical_expr::expr_rewriter::NamePreserver::new(&plan);
            plan.map_expressions(|e| {
                let name = names.save(&e);
                let e = e.transform_up(|e| self.0.iter().try_fold(leafed(e, &schema)?, |e, r| e.transform_data(|e| (r.read)(e, &schema))))?;
                Ok(e.update_data(|e| name.restore(e)))
            })
        })
        .data()
    }
}

/// Whether a value of type `t` is written as text by `leaf_texts` (a timestamp, a time, a float or an interval), not by Arrow's cast.
pub(crate) fn leaf_written(t: &DataType) -> bool {
    matches!(t, DataType::Timestamp(..) | DataType::Time32(_) | DataType::Time64(_) | DataType::Float16 | DataType::Float32 | DataType::Float64 | DataType::Interval(_))
}

/// A cast to text of a timestamp, a time, a float or an interval as a cast of its `pondra_leaf_text`.
fn leafed(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let value = match &e {
        Expr::Cast(c) if to_text(&e) => c.expr.as_ref(),
        Expr::TryCast(c) if to_text(&e) => c.expr.as_ref(),
        _ => return Ok(Transformed::no(e)),
    };
    if !value.get_type(schema).is_ok_and(|t| leaf_written(&t)) {
        return Ok(Transformed::no(e));
    }
    Ok(Transformed::yes(recast(e, |v| WHOLE[3].call(vec![v]))))
}

/// `e`, a cast or a TRY_CAST, as the same cast of `f` of its value.
pub(crate) fn recast(e: Expr, f: impl FnOnce(Expr) -> Expr) -> Expr {
    match e {
        Expr::Cast(c) => Expr::Cast(Cast::new_from_field(Box::new(f(*c.expr)), c.field)),
        Expr::TryCast(c) => Expr::TryCast(TryCast::new_from_field(Box::new(f(*c.expr)), c.field)),
        e => e,
    }
}

/// `e`, a text, without the zone it names (`local_text`): what a cast of it to a TIMESTAMP, or a DATE, reads as Postgres
/// does, in any session.
pub fn local(e: Expr) -> Expr { WHOLE[4].call(vec![e]) }

/// Is `e` a cast to a TIMESTAMP with no zone?
fn to_local(e: &Expr) -> bool {
    match e {
        Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. }) => matches!(field.data_type(), DataType::Timestamp(_, None)),
        _ => false,
    }
}

/// Is `e` a cast to a TIME?
fn to_clock(e: &Expr) -> bool {
    match e {
        Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. }) => matches!(field.data_type(), DataType::Time32(_) | DataType::Time64(_)),
        _ => false,
    }
}

/// The text of `e`, a literal cast to a DATE, a TIME or a float, where Arrow would refuse it or take it for another: as that
/// cast is to read it (`wall_text`: `'2026-01-31 +00'::date`, `'Jan 5 2024'::date`, `'040506'::time`), or the refusal of a
/// number past the float's range (`'1e400'::float8`).
fn misread(e: &Expr) -> Option<Result<String>> {
    let (Expr::Cast(Cast { expr, field }) | Expr::TryCast(TryCast { expr, field })) = e else { return None };
    let Expr::Literal(v, _) = expr.as_ref() else { return None };
    let (s, t) = (v.try_as_str().flatten()?, field.data_type());
    let float = match t {
        DataType::Date32 | DataType::Date64 | DataType::Time32(_) | DataType::Time64(_) => {
            let read = wall_text(s, t);
            return (*read != *s).then(|| Ok(read.into_owned()));
        }
        DataType::Float32 => f64::from(s.trim().parse::<f32>().ok()?),
        DataType::Float64 => s.trim().parse::<f64>().ok()?,
        _ => return None,
    };
    past_float(s, float).then(|| Err(float_refusal(s, t)))
}

/// A cast of a text to a TIMESTAMP with no zone as a cast of its `pondra_local_text`: the wall-clock time it writes, any
/// zone after it dropped (`local_text`), as Postgres and DuckDB read it, and one to a TIME as a cast of its
/// `pondra_clock_text`. A cast coercion adds (`ts = '…+02'`) is one too. A literal Arrow misreads (`misread`) is written as it
/// reads it, or refused (NULL under a TRY_CAST); a column of texts cast to a DATE is Arrow's to read, as before.
fn localized(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    if let Some(read) = misread(&e) {
        let text = match read {
            Err(_) if matches!(e, Expr::TryCast(_)) => None,
            read => Some(read?),
        };
        return Ok(Transformed::yes(recast(e, |_| Expr::Literal(ScalarValue::Utf8(text), None))));
    }
    let clock = to_clock(&e);
    let value = match &e {
        Expr::Cast(Cast { expr, .. }) | Expr::TryCast(TryCast { expr, .. }) if clock || to_local(&e) => expr.as_ref(),
        _ => return Ok(Transformed::no(e)),
    };
    let text = value.get_type(schema).is_ok_and(|t| textual(&t));
    if !text || matches!(value, Expr::ScalarFunction(f) if READ.contains(&f.func.name())) {
        return Ok(Transformed::no(e));
    }
    // (a literal's text is cut here, once, and stays a literal: `optimize::Seconds` still gives `'… 10:00'` its seconds)
    if let Expr::Literal(v @ (ScalarValue::Utf8(Some(_)) | ScalarValue::LargeUtf8(Some(_)) | ScalarValue::Utf8View(Some(_))), _) = value {
        let s = v.try_as_str().flatten().unwrap_or_default();
        let local = local_text(s);
        if local.len() == s.len() {
            return Ok(Transformed::no(e));
        }
        let cut = |v: &ScalarValue| match v {
            ScalarValue::LargeUtf8(_) => ScalarValue::LargeUtf8(Some(local.to_string())),
            ScalarValue::Utf8View(_) => ScalarValue::Utf8View(Some(local.to_string())),
            _ => ScalarValue::Utf8(Some(local.to_string())),
        };
        let literal = Expr::Literal(cut(v), None);
        return Ok(Transformed::yes(recast(e, |_| literal)));
    }
    Ok(Transformed::yes(recast(e, |v| WHOLE[if clock { 8 } else { 4 }].call(vec![v]))))
}

/// Is `e` a cast to a TIMESTAMP of fewer places than a microsecond's?
fn to_places(e: &Expr) -> bool {
    match e {
        Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. }) => matches!(field.data_type(), DataType::Timestamp(TimeUnit::Second | TimeUnit::Millisecond, _)),
        _ => false,
    }
}

/// A cast to a TIMESTAMP of fewer places (`ts::timestamp(0)`) as a cast of its value rounded to them (`in_places`), a text
/// read to the microsecond first. A value of no more places than those is cast as it is.
fn placed(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let (Expr::Cast(Cast { expr, field }) | Expr::TryCast(TryCast { expr, field })) = &e else { return Ok(Transformed::no(e)) };
    let DataType::Timestamp(unit @ (TimeUnit::Second | TimeUnit::Millisecond), zone) = field.data_type() else { return Ok(Transformed::no(e)) };
    let done = matches!(expr.as_ref(), Expr::ScalarFunction(f) if f.func.name() == "pondra_rounded_time");
    let value = match expr.get_type(schema) {
        Ok(DataType::Timestamp(of, _)) if !done && per_second(&of) > per_second(unit) => expr.as_ref().clone(),
        Ok(of) if textual(&of) => {
            let micros = Arc::new(field.as_ref().clone().with_data_type(DataType::Timestamp(TimeUnit::Microsecond, zone.clone())));
            match &e {
                Expr::TryCast(_) => Expr::TryCast(TryCast::new_from_field(expr.clone(), micros)),
                _ => Expr::Cast(Cast::new_from_field(expr.clone(), micros)),
            }
        }
        _ => return Ok(Transformed::no(e)),
    };
    let places: i64 = if *unit == TimeUnit::Second { 0 } else { 3 };
    let rounded = WHOLE[9].call(vec![value, datafusion::logical_expr::lit(places)]);
    Ok(Transformed::yes(recast(e, |_| rounded)))
}

/// Is `e` a cast to a list of TIMESTAMPs, of TIMESTAMPTZs or of INTERVALs?
fn to_times(e: &Expr) -> bool {
    match e {
        Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. }) => {
            nested(field.data_type()) && matches!(crate::zones::leaf(field.data_type()), DataType::Timestamp(..) | DataType::Interval(_))
        }
        _ => false,
    }
}

/// What reads a text as a time is written before a cast of it: here, or by `zones::InZone`.
const READ: [&str; 5] = ["pondra_local_text", "pondra_clock_text", "pondra_interval_text", "pondra_try_interval_text", crate::zones::SESSION_TEXT];

/// A cast of a list of texts to a list of times (`ARRAY['2024-01-01 10:00']::timestamp[]`) as a cast of the list with each
/// text read as a lone one's cast reads it: a TIMESTAMP's by `wall_text`, an INTERVAL's by `interval_text::canonical`, and a
/// TIMESTAMPTZ's in UTC (in a session of another zone `InZone` has read it).
fn texts_listed(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let (value, field) = match &e {
        Expr::Cast(Cast { expr, field }) | Expr::TryCast(TryCast { expr, field }) if to_times(&e) => (expr.as_ref(), field),
        _ => return Ok(Transformed::no(e)),
    };
    if matches!(value, Expr::ScalarFunction(f) if READ.contains(&f.func.name())) {
        return Ok(Transformed::no(e));
    }
    let to = value.get_type(schema).ok().and_then(|from| crate::zones::texts_to(&from, field.data_type()).cloned());
    let reader = match to {
        None => return Ok(Transformed::no(e)),
        Some(DataType::Timestamp(_, None)) => WHOLE[4].clone(),
        Some(DataType::Timestamp(..)) => Arc::new(crate::zones::texts_in_utc()),
        Some(_) => WHOLE[if matches!(e, Expr::TryCast(_)) { 6 } else { 5 }].clone(),
    };
    Ok(Transformed::yes(recast(e, |v| reader.call(vec![v]))))
}

/// Is `e` a cast to an INTERVAL?
fn to_interval(e: &Expr) -> bool {
    match e {
        Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. }) => matches!(field.data_type(), DataType::Interval(_)),
        _ => false,
    }
}

/// A cast of a text to an INTERVAL as a cast of its `pondra_interval_text` (`pondra_try_interval_text` under a TRY_CAST): the
/// text read as Postgres reads it (`'5'` is 5 seconds, `'3 days 04:05:06'` what it says), where Arrow's cast refused the
/// clock forms and read `'5'` as 5 months. A cast coercion adds (`ts + '1 day'`) is one too.
fn intervaled(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let (value, lenient) = match &e {
        Expr::Cast(c) if to_interval(&e) => (c.expr.as_ref(), false),
        Expr::TryCast(c) if to_interval(&e) => (c.expr.as_ref(), true),
        _ => return Ok(Transformed::no(e)),
    };
    let text = value.get_type(schema).is_ok_and(|t| matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View));
    if !text || matches!(value, Expr::ScalarFunction(f) if matches!(f.func.name(), "pondra_interval_text" | "pondra_try_interval_text")) {
        return Ok(Transformed::no(e));
    }
    Ok(Transformed::yes(recast(e, |v| WHOLE[if lenient { 6 } else { 5 }].call(vec![v]))))
}

/// Does a cast from `from` to `to` give values in another order than its own? DataFusion takes every cast between two types
/// that aren't text as keeping it (`verify_support_type_for_prune`, `is_order_preserving_cast_family`), and three kinds
/// don't: a time of day begins again each day, a number is false at 0 alone and true on both its sides, and an integer's
/// bytes come lowest first. (A number to a number, a date or a time to another, a TIMESTAMP to another unit or zone and an
/// interval to another do keep it, or refuse the value.)
fn disorders(from: &DataType, to: &DataType) -> bool {
    match (from, to) {
        (DataType::Dictionary(_, from), to) => disorders(from, to),
        (from, DataType::Dictionary(_, to)) => disorders(from, to),
        (from, DataType::Time32(_) | DataType::Time64(_)) => matches!(from, DataType::Timestamp(..) | DataType::Date64),
        (from, DataType::Boolean) => from.is_numeric(),
        (from, DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_)) => from.is_integer(),
        _ => false,
    }
}

/// DataFusion's functions its simplifier turns into casts, after every rule here.
const CASTING: [&str; 4] = ["arrow_cast", "arrow_try_cast", "cast_to_type", "try_cast_to_type"];

/// Is `e` a cast to a type that some values reach out of their order (`disorders`), or a function that may be one?
fn may_disorder(e: &Expr) -> bool {
    match e {
        Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. }) => {
            let to = match field.data_type() {
                DataType::Dictionary(_, to) => to.as_ref(),
                to => to,
            };
            matches!(to, DataType::Time32(_) | DataType::Time64(_) | DataType::Boolean | DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_))
        }
        Expr::ScalarFunction(f) => CASTING.contains(&f.func.name()),
        _ => false,
    }
}

/// A cast that keeps no order (`disorders`) as a cast of its value's `pondra_unordered`: `ts::time = '10:00'` over a file with
/// times from 03-01 09:00 to 03-02 08:00 was tested as 09:00 <= 10:00 <= 08:00, and the file left out. A constant has no order
/// to keep, and is left for the simplifier to fold.
fn unordered(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let value = match &e {
        Expr::Cast(Cast { expr, .. }) | Expr::TryCast(TryCast { expr, .. }) if may_disorder(&e) => expr.as_ref(),
        Expr::ScalarFunction(f) if may_disorder(&e) && !f.args.is_empty() => &f.args[0],
        _ => return Ok(Transformed::no(e)),
    };
    let done = matches!(value, Expr::Literal(..)) || matches!(value, Expr::ScalarFunction(f) if f.func.name() == "pondra_unordered");
    if done || !matches!((value.get_type(schema), e.get_type(schema)), (Ok(from), Ok(to)) if disorders(&from, &to)) {
        return Ok(Transformed::no(e));
    }
    let mark = |v: Expr| WHOLE[7].call(vec![v]);
    Ok(Transformed::yes(match e {
        Expr::ScalarFunction(mut f) => {
            f.args[0] = mark(std::mem::take(&mut f.args[0]));
            Expr::ScalarFunction(f)
        }
        e => recast(e, mark),
    }))
}

/// Whether `e` is `m[k]` of a literal key (`get_field(m, k)`, which `keyed` may cast).
fn map_key(e: &Expr) -> bool {
    matches!(e, Expr::ScalarFunction(f) if f.func.name() == "get_field" && matches!(f.args.as_slice(), [_, Expr::Literal(..)]))
}

/// A map's literal key in `m[k]` cast to the map's key type, as DuckDB reads `m[1]` of a `MAP(INT, …)`: Arrow compares
/// keys of one type only, and the literal is a BIGINT (a struct's field name is left as it is).
fn keyed(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let Expr::ScalarFunction(f) = &e else { return Ok(Transformed::no(e)) };
    let key = match (map_key(&e), f.args.first().map(|m| m.get_type(schema))) {
        (true, Some(Ok(DataType::Map(entries, _)))) => match entries.data_type() {
            DataType::Struct(fields) if !fields.is_empty() => fields[0].data_type().clone(),
            _ => return Ok(Transformed::no(e)),
        },
        _ => return Ok(Transformed::no(e)),
    };
    let Some(Expr::Literal(k, meta)) = f.args.get(1) else { return Ok(Transformed::no(e)) };
    match k.cast_to(&key) {
        Ok(cast) if k.data_type() != key => {
            let mut f = f.clone();
            f.args[1] = Expr::Literal(cast, meta.clone());
            Ok(Transformed::yes(Expr::ScalarFunction(f)))
        }
        _ => Ok(Transformed::no(e)),
    }
}

/// The integer type `e` casts to, if it is a cast (or `arrow_cast`) to one.
fn to_integer(e: &Expr) -> Option<DataType> {
    let t = match e {
        Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. }) => field.data_type().clone(),
        Expr::ScalarFunction(f) if f.func.name() == "arrow_cast" => match f.args.get(1) {
            Some(Expr::Literal(ScalarValue::Utf8(Some(t)) | ScalarValue::Utf8View(Some(t)) | ScalarValue::LargeUtf8(Some(t)), _)) => t.parse().ok()?,
            _ => return None,
        },
        _ => return None,
    };
    t.is_integer().then_some(t)
}

/// Is `e` a cast to text?
fn to_text(e: &Expr) -> bool {
    match e {
        Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. }) => matches!(field.data_type(), DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8),
        _ => false,
    }
}

/// A list, a struct or a map cast to text (a `VECTOR(3)`'s `v::text` too) as a cast of its `pondra_nested_text`: Arrow
/// writes a list's NULL as nothing, refuses a struct, a map and a fixed-size list (one of size 1 it casts as its one value).
fn listed(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let value = match &e {
        Expr::Cast(c) if to_text(&e) => c.expr.as_ref(),
        Expr::TryCast(c) if to_text(&e) => c.expr.as_ref(),
        _ => return Ok(Transformed::no(e)),
    };
    if !value.get_type(schema).is_ok_and(|t| nested(&t)) {
        return Ok(Transformed::no(e));
    }
    Ok(Transformed::yes(recast(e, |v| WHOLE[2].call(vec![v]))))
}

/// Is `e` a call of one of these functions: a value already cut, as `spark_sql('…')`'s casts arrive. Its
/// fraction is gone, so its cast gets no second call.
fn already_cut(e: &Expr) -> bool {
    matches!(e, Expr::ScalarFunction(f) if matches!(f.func.name(), "pondra_whole" | "pondra_truncate"))
}

/// A cast to an integer of a value with a fraction, as a cast of that value rounded. A value whose type isn't known yet (a
/// parameter) is left as it is.
fn rounded(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let Some(t) = to_integer(&e) else { return Ok(Transformed::no(e)) };
    let value = match &e {
        Expr::Cast(c) => c.expr.as_ref(),
        Expr::TryCast(c) => c.expr.as_ref(),
        Expr::ScalarFunction(f) => &f.args[0],
        _ => return Ok(Transformed::no(e)),
    };
    if already_cut(value) || !value.get_type(schema).is_ok_and(|v| fractional(&v)) {
        return Ok(Transformed::no(e));
    }
    let cut = |v: Expr| WHOLE[0].call(vec![v]);
    Ok(Transformed::yes(match e {
        Expr::ScalarFunction(mut f) => Expr::Cast(Cast::new(Box::new(cut(f.args.swap_remove(0))), t)), // (arrow_cast(x, 'Int64'))
        e => recast(e, cut),
    }))
}

/// The mark on a written value's field that says its text or date is wall-clock time in a zone, the zone its value (a region,
/// `America/Los_Angeles`, or an offset, `-08:00`): Spark's session zone puts it on what a write gives (`spark_stored`,
/// `sparksql::zones::written`). Given for a TIMESTAMP column, such a value is its instant there (`zoned`), as a comparison
/// with the column reads it (12-05 audit H3); any other value, or column, is as it is.
pub const ZONE_MARK: &str = "pondra.zone";

/// The instant of wall-clock time `local` in `tz`: in a gap (the hour a spring skips), with the offset before it, so it moves
/// past the gap; in an overlap, the earlier, as Java's `ZonedDateTime.of` reads them.
pub fn instant(local: chrono::NaiveDateTime, tz: &datafusion::arrow::array::timezone::Tz) -> chrono::DateTime<chrono::Utc> {
    use chrono::{Offset, TimeZone};
    match tz.from_local_datetime(&local).earliest() {
        Some(at) => at.to_utc(),
        None => (local - tz.from_utc_datetime(&(local - chrono::Duration::days(1))).offset().fix()).and_utc(),
    }
}

/// The microseconds since 1970 of text, read in `tz` unless it names its own zone or offset; in chrono's `pattern` (a
/// date alone in one is its midnight) where one is given.
pub fn text_instant(s: &str, tz: &datafusion::arrow::array::timezone::Tz, pattern: Option<&str>) -> std::result::Result<i64, String> {
    use chrono::{FixedOffset, NaiveDate, NaiveDateTime, NaiveTime, Utc};
    use datafusion::arrow::compute::kernels::cast_utils::string_to_datetime;
    let s = s.trim();
    if let Some(p) = pattern {
        let local = NaiveDateTime::parse_from_str(s, p)
            .or_else(|e| NaiveDate::parse_from_str(s, p).map(|d| d.and_time(NaiveTime::MIN)).map_err(|_| e))
            .map_err(|e| format!("'{s}' isn't a timestamp in its pattern ({e})"))?;
        return Ok(instant(local, tz).timestamp_micros());
    }
    let fixed = crate::optimize::seconds(s); // (`10:30` as `10:30:00`, as every reader of a timestamp's text takes it)
    let s = fixed.as_deref().unwrap_or(s);
    let read = |e: ArrowError| format!("'{s}' isn't a timestamp ({e})");
    let utc = string_to_datetime(&Utc, s).map_err(read)?;
    let east = string_to_datetime(&FixedOffset::east_opt(3600).expect("an offset"), s).map_err(read)?;
    Ok(match utc.timestamp_micros() == east.timestamp_micros() {
        true => utc.timestamp_micros(), // (the same instant read in two zones: the text names its own)
        false => instant(utc.naive_utc(), tz).timestamp_micros(),
    })
}

/// `c`, written from a field marked with a zone (`ZONE_MARK`) into a column of type `to`: text or a date going into a
/// TIMESTAMP is the instants of its wall-clock times there (a date its midnight), cast to the column's own unit as any value
/// is (`into`). None for any other value or column, which the write casts as it does every value. Text that is no timestamp
/// is refused (22007), never a quiet NULL.
pub fn zoned(c: &ArrayRef, from: &datafusion::arrow::datatypes::Field, to: &DataType) -> Option<anyhow::Result<ArrayRef>> {
    let zone = from.metadata().get(ZONE_MARK)?;
    let date = matches!(c.data_type(), DataType::Date32 | DataType::Date64);
    if !matches!(to, DataType::Timestamp(..)) || !(date || matches!(c.data_type(), DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)) {
        return None;
    }
    Some((|| -> anyhow::Result<ArrayRef> {
        use datafusion::arrow::array::TimestampMicrosecondArray;
        let tz: datafusion::arrow::array::timezone::Tz = zone.parse().map_err(|_| crate::codes::coded("22023", format!("'{zone}' isn't a time zone")))?;
        let micros: Vec<Option<i64>> = match date {
            true => {
                let days = cast(c, &DataType::Date32)?;
                let midnight = |d: i32| chrono::NaiveDate::from_num_days_from_ce_opt(d.checked_add(719_163)?).map(|d| instant(d.and_time(chrono::NaiveTime::MIN), &tz).timestamp_micros());
                days.as_primitive::<datafusion::arrow::datatypes::Date32Type>().iter().map(|d| d.and_then(midnight)).collect()
            }
            false => {
                let text = cast(c, &DataType::Utf8)?;
                let read = text.as_string::<i32>().iter().map(|s| s.map(|s| text_instant(s, &tz, None)).transpose()).collect::<std::result::Result<_, _>>();
                read.map_err(|why| crate::codes::coded("22007", format!("invalid input syntax for type timestamp: {why}")))?
            }
        };
        Ok(into(&(Arc::new(TimestampMicrosecondArray::from(micros)) as ArrayRef), to)?)
    })())
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Decimal128Array, DictionaryArray, Float32Array, Float64Array, Int32Array, Int64Array, StringArray, StringViewArray};
    use datafusion::arrow::datatypes::{Int32Type, Int64Type};
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::SessionConfig;

    #[test]
    fn decimals_round_half_away_from_zero_and_floats_half_to_even() {
        let d: ArrayRef = Arc::new(Decimal128Array::from(vec![Some(25), Some(-25), Some(24), Some(-26), Some(995), None]).with_precision_and_scale(3, 1).unwrap());
        let w = whole(&d).unwrap();
        assert_eq!(w.data_type(), &DataType::Decimal128(4, 1));
        let w: Vec<Option<i128>> = w.as_primitive::<Decimal128Type>().iter().collect();
        assert_eq!(w, vec![Some(30), Some(-30), Some(20), Some(-30), Some(1000), None]);
        let f: ArrayRef = Arc::new(Float64Array::from(vec![2.5, 3.5, -2.5, -3.5, 2.4, 1e300, f64::NAN]));
        let w: Vec<f64> = whole(&f).unwrap().as_primitive::<Float64Type>().values().to_vec();
        assert_eq!(&w[..6], &[2.0, 4.0, -2.0, -4.0, 2.0, 1e300]);
        assert!(w[6].is_nan());
    }

    #[test]
    fn a_decimal_with_no_places_and_an_integer_are_left_alone() {
        assert!(!fractional(&DataType::Decimal128(10, 0)));
        assert!(!fractional(&DataType::Int64));
        assert!(fractional(&DataType::Decimal256(40, 2)));
        assert_eq!(whole_type(&DataType::Decimal128(38, 2)), DataType::Decimal128(38, 2));
    }

    /// A cast of a value that is already `pondra_truncate`d (what `spark_sql('…')` writes) gets no call of its own:
    /// its plan holds one such call, and the answer is the cut one.
    #[tokio::test]
    async fn a_cut_value_gets_no_second_call() {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let sql = "SELECT CAST(pondra_truncate(2.7) AS INT) AS a";
        let plan = Rounds.analyze(ctx.sql(sql).await.unwrap().into_unoptimized_plan(), ctx.state().config_options()).unwrap();
        let text = plan.display_indent().to_string();
        assert_eq!(text.matches("pondra_truncate").count(), 1, "{text}");
        assert_eq!(text.matches("pondra_whole").count(), 0, "{text}");
        assert_eq!(array_value_to_string(ctx.sql(sql).await.unwrap().collect().await.unwrap()[0].column(0), 0).unwrap(), "2");
    }

    /// A list, a struct and a map cast to text are written as DuckDB writes them: NULL inside as NULL, a struct's names
    /// quoted, a value quoted where it would read as something else, a fixed-size list as a list; a NULL list stays NULL.
    #[tokio::test]
    async fn nested_values_are_written_as_duckdb_writes_them() {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        for (sql, text) in [
            ("SELECT [1, NULL]::text", "[1, NULL]"),
            ("SELECT CAST(named_struct('a', 1, 'b', 'x y') AS VARCHAR)", "{'a': 1, 'b': x y}"),
            (r"SELECT ['a,b', '', ' x', 'y ', 'NULL', 'it''s', 'a\b', '(', 'é', 'a-b']::text", r"['a,b', '', ' x', 'y ', 'NULL', 'it\'s', 'a\\b', '(', é, a-b]"),
            ("SELECT named_struct('a', NULL, 'b', [1, 2], 'c', named_struct('d', 'q'))::text", "{'a': NULL, 'b': [1, 2], 'c': {'d': q}}"),
            ("SELECT [named_struct('a', 1), NULL]::text", "[{'a': 1}, NULL]"),
            ("SELECT [[NULL, 'a b'], NULL]::text", "[[NULL, a b], NULL]"),
            ("SELECT TRY_CAST(named_struct('it''s', [1]) AS VARCHAR)", r"{'it\'s': [1]}"),
            ("SELECT map(['k', 'a,b'], [1, NULL])::text", "{k=1, 'a,b'=NULL}"),
            ("SELECT CAST(NULL AS INT[])::text", "NULL"),
            // (a timestamp inside: a space between date and time, and only the fraction's digits, as DuckDB 2.0 writes them, 12-06 audit L17)
            ("SELECT [TIMESTAMP '2024-01-02 03:04:05']::text", "['2024-01-02 03:04:05']"),
            ("SELECT named_struct('a', TIMESTAMP '2024-01-02 03:04:05.5')::text", "{'a': '2024-01-02 03:04:05.5'}"),
        ] {
            let batches = ctx.sql(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}")).collect().await.unwrap_or_else(|e| panic!("{sql}: {e}"));
            let c = batches[0].column(0);
            let got = if c.is_null(0) { "NULL".to_string() } else { array_value_to_string(c, 0).unwrap() };
            assert_eq!(got, text, "{sql}");
        }
        let rows: ArrayRef = Arc::new(datafusion::arrow::array::ListArray::from_iter_primitive::<Int32Type, _, _>(vec![Some(vec![Some(1), None]), None, Some(vec![]), Some(vec![Some(3)])]).slice(1, 3));
        let t = nested_text(&rows).unwrap();
        let t: Vec<Option<&str>> = t.as_string::<i32>().iter().collect();
        assert_eq!(t, vec![None, Some("[]"), Some("[3]")]);
    }

    /// `truncated` cuts the fraction toward zero in each type, keeping the decimal's type, NaN and NULL as
    /// they are, and an integer exactly (`i64::MAX` too).
    #[test]
    fn truncation_cuts_toward_zero_in_each_type() {
        let f: ArrayRef = Arc::new(Float64Array::from(vec![Some(2.7), Some(-2.7), Some(2.5), Some(-0.5), Some(f64::NAN), None]));
        let t: Vec<Option<f64>> = truncated(&f).unwrap().as_primitive::<Float64Type>().iter().collect();
        assert_eq!(t[..4], [Some(2.0), Some(-2.0), Some(2.0), Some(0.0)]);
        assert!(t[4].is_some_and(f64::is_nan));
        assert_eq!(t[5], None);
        let g: ArrayRef = Arc::new(Float32Array::from(vec![2.7f32, -2.7]));
        assert_eq!(truncated(&g).unwrap().as_primitive::<Float32Type>().values().to_vec(), vec![2.0f32, -2.0]);
        let d: ArrayRef = Arc::new(Decimal128Array::from(vec![Some(270), Some(-250), Some(-7), None]).with_precision_and_scale(5, 2).unwrap());
        let t = truncated(&d).unwrap();
        assert_eq!(t.data_type(), &DataType::Decimal128(5, 2));
        let t: Vec<Option<i128>> = t.as_primitive::<Decimal128Type>().iter().collect();
        assert_eq!(t, vec![Some(200), Some(-200), Some(0), None]);
        let i: ArrayRef = Arc::new(Int64Array::from(vec![i64::MAX, -7]));
        assert_eq!(truncated(&i).unwrap().as_primitive::<Int64Type>().values().to_vec(), vec![i64::MAX, -7]);
    }

    /// `into` rounds a fraction going into an integer as a cast does, text casts, and a value that won't go is an
    /// error naming it (one bad value fails the column, so NaN is tested apart).
    #[test]
    fn into_rounds_a_fraction_and_refuses_a_value_that_wont_go() {
        let f: ArrayRef = Arc::new(Float64Array::from(vec![Some(2.5), Some(-2.5), Some(3.5), Some(2.4), None]));
        let i = into(&f, &DataType::Int32).unwrap();
        assert_eq!(i.as_primitive::<Int32Type>().iter().collect::<Vec<_>>(), vec![Some(2), Some(-2), Some(4), Some(2), None]);
        let nan: ArrayRef = Arc::new(Float64Array::from(vec![f64::NAN]));
        assert_eq!(refusal(&nan, &DataType::Int32), ("22003", "integer out of range".to_string()));
        let d: ArrayRef = Arc::new(Decimal128Array::from(vec![Some(700250), Some(-250)]).with_precision_and_scale(10, 2).unwrap());
        assert_eq!(into(&d, &DataType::Int64).unwrap().as_primitive::<Int64Type>().values().to_vec(), vec![7003, -3]);
        let s: ArrayRef = Arc::new(StringArray::from(vec!["7"]));
        assert_eq!(into(&s, &DataType::Int64).unwrap().as_primitive::<Int64Type>().values().to_vec(), vec![7]);
        let big: ArrayRef = Arc::new(Int64Array::from(vec![300]));
        assert!(refusal(&big, &DataType::Int8).1.contains("Can't cast value 300 to type Int8"));
    }

    /// A text of a number past a float's range is refused, as Postgres refuses it, among the zeros and the infinities that are
    /// what they say; and a time of day in digits alone is that time, not a count of nanoseconds.
    #[test]
    fn a_text_read_as_another_value_is_refused_or_read_as_postgres_reads_it() {
        let texts = |xs: &[&str]| -> ArrayRef { Arc::new(StringArray::from(xs.to_vec())) };
        let floats = into(&texts(&["0", "-0.0", "0e400", "inf", "-Infinity", "1e-300", "1e40"]), &DataType::Float64).unwrap();
        assert_eq!(floats.as_primitive::<Float64Type>().values().to_vec(), [0.0, 0.0, 0.0, f64::INFINITY, f64::NEG_INFINITY, 1e-300, 1e40]);
        for (text, t, name) in [("1e400", DataType::Float64, "double precision"), ("-1e400", DataType::Float64, "double precision"), ("1e-400", DataType::Float64, "double precision"), ("1e40", DataType::Float32, "real"), ("1e-50", DataType::Float32, "real")] {
            assert_eq!(refusal(&texts(&["0", "1.5", text]), &t), ("22003", format!("\"{text}\" is out of range for type {name}")));
        }
        let time = DataType::Time64(TimeUnit::Nanosecond);
        let read = into(&texts(&["040506", "0405", "04:05:06.5", "040506.5"]), &time).unwrap();
        let shown: Vec<String> = (0..4).map(|i| array_value_to_string(&read, i).unwrap()).collect();
        assert_eq!(shown, ["04:05:06", "04:05:00", "04:05:06.500", "04:05:06.500"]);
        assert_eq!(refusal(&texts(&["04:05", "5"]), &time).0, "22P02");
        assert_eq!(array_value_to_string(&into(&texts(&["Jan 5 2024"]), &DataType::Date32).unwrap(), 0).unwrap(), "2024-01-05");
    }

    /// A timestamp going into fewer places is rounded to the nearest, a half away from 2000-01-01 (Postgres 16.15's answers), a
    /// text's and one's of any unit; one of no more places is as it was.
    #[tokio::test]
    async fn a_timestamp_of_fewer_places_is_rounded_as_postgres_rounds_it() {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        for (text, second, milli) in [
            ("2000-01-01 00:00:00.5", "2000-01-01 00:00:01", "2000-01-01 00:00:00.5"),
            ("1999-12-31 23:59:59.5", "1999-12-31 23:59:59", "1999-12-31 23:59:59.5"),
            ("1980-01-01 00:00:00.500001", "1980-01-01 00:00:01", "1980-01-01 00:00:00.5"),
            ("1980-01-01 00:00:00.0005", "1980-01-01 00:00:00", "1980-01-01 00:00:00"),
            ("1969-12-31 23:59:58.5", "1969-12-31 23:59:58", "1969-12-31 23:59:58.5"),
            ("2024-01-01 10:11:12.0005", "2024-01-01 10:11:12", "2024-01-01 10:11:12.001"),
            ("2024-01-01 10:11:12.499999", "2024-01-01 10:11:12", "2024-01-01 10:11:12.5"),
        ] {
            for value in [format!("'{text}'"), format!("TIMESTAMP '{text}'"), format!("CAST('{text}' AS TIMESTAMP(9))"), format!("(SELECT x FROM (VALUES ('{text}')) AS v(x))")] {
                let sql = format!("SELECT CAST(CAST({value} AS TIMESTAMP(0)) AS VARCHAR) AS a, CAST(CAST({value} AS TIMESTAMP(3)) AS VARCHAR) AS b, CAST(TRY_CAST({value} AS TIMESTAMP(0)) AS VARCHAR) AS c");
                let batches = ctx.sql(&sql).await.unwrap_or_else(|e| panic!("{sql}: {e}")).collect().await.unwrap_or_else(|e| panic!("{sql}: {e}"));
                let got: Vec<String> = (0..3).map(|i| array_value_to_string(batches[0].column(i), 0).unwrap()).collect();
                assert_eq!(got, [second, milli, second], "{sql}");
            }
        }
        let millis: ArrayRef = Arc::new(datafusion::arrow::array::TimestampMillisecondArray::from(vec![Some(1_500), None]));
        assert_eq!(in_places(&millis, &TimeUnit::Millisecond).unwrap().as_ref(), millis.as_ref());
    }

    /// The SQLSTATE and words of a refused cast, as a door gets them.
    fn refusal(c: &ArrayRef, t: &DataType) -> (&'static str, String) {
        let e = anyhow::Error::from(into(c, t).expect_err("refused"));
        (crate::codes::of(&e), crate::codes::words(&e))
    }

    /// A text that won't go into an integer, decimal, date or timestamp is refused by its first such value, as Postgres
    /// refuses it, from a StringArray, a Utf8View and a dictionary of text alike (a Hive partition column).
    #[test]
    fn text_that_wont_go_is_refused_as_postgres_refuses_it() {
        let texts: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(vec![Some("1"), Some("99999999999")])),
            Arc::new(StringViewArray::from(vec![Some("1"), Some("99999999999")])),
            Arc::new(DictionaryArray::<Int32Type>::try_new(Int32Array::from(vec![0, 1]), Arc::new(StringArray::from(vec!["1", "99999999999"]))).unwrap()),
        ];
        for t in &texts {
            assert_eq!(refusal(t, &DataType::Int32), ("22003", "value \"99999999999\" is out of range for type integer".to_string()));
        }
        let small: ArrayRef = Arc::new(StringArray::from(vec![Some("40000")]));
        assert_eq!(refusal(&small, &DataType::Int16), ("22003", "value \"40000\" is out of range for type smallint".to_string()));
        let wide: ArrayRef = Arc::new(StringArray::from(vec![Some("99999999999999999999")]));
        assert_eq!(refusal(&wide, &DataType::Int64), ("22003", "value \"99999999999999999999\" is out of range for type bigint".to_string()));
        let abc: ArrayRef = Arc::new(StringArray::from(vec![Some("12"), Some("abc"), Some("99999999999")]));
        assert_eq!(refusal(&abc, &DataType::Int32), ("22P02", "invalid input syntax for type integer: \"abc\"".to_string()), "the first refused text decides");
        assert_eq!(into(&abc.slice(0, 1), &DataType::Int32).unwrap().as_primitive::<Int32Type>().value(0), 12, "text that goes is unchanged");
        let dec: ArrayRef = Arc::new(StringArray::from(vec![Some("12345")]));
        assert_eq!(refusal(&dec, &DataType::Decimal128(3, 1)), ("22003", "numeric field overflow".to_string()));
        let rounded: ArrayRef = Arc::new(StringArray::from(vec![Some("99.95")]));
        assert_eq!(refusal(&rounded, &DataType::Decimal128(3, 1)), ("22003", "numeric field overflow".to_string()), "99.95 rounds to 100.0");
        for number in ["1e5", "inf", " -1E9 "] {
            let c: ArrayRef = Arc::new(StringArray::from(vec![Some(number)]));
            assert_eq!(refusal(&c, &DataType::Decimal128(3, 1)), ("22003", "numeric field overflow".to_string()), "{number}: a number Rust reads");
        }
        let nan: ArrayRef = Arc::new(StringArray::from(vec![Some("1.5"), Some(" nan ")]));
        let (code, words) = refusal(&nan, &DataType::Decimal128(3, 1));
        assert_eq!(code, "0A000", "NaN into a decimal is refused by name: Postgres keeps NaN in numeric");
        assert!(words.contains("NaN"), "{words}");
        let float_nan: ArrayRef = Arc::new(Float64Array::from(vec![1.5, f64::NAN]));
        assert_eq!(refusal(&float_nan, &DataType::Decimal128(3, 1)).0, "0A000", "a float NaN too");
        assert_eq!(refusal(&float_nan, &DataType::Int64).0, "22003", "a NaN into an integer is still out of range");
        let junk: ArrayRef = Arc::new(StringArray::from(vec![Some("12abc")]));
        assert_eq!(refusal(&junk, &DataType::Decimal128(3, 1)).0, "22P02", "text that Rust doesn't read as a number is 22P02");
        let word: ArrayRef = Arc::new(StringArray::from(vec![Some("abc")]));
        assert_eq!(refusal(&word, &DataType::Decimal128(3, 1)), ("22P02", "invalid input syntax for type numeric: \"abc\"".to_string()));
        assert_eq!(refusal(&word, &DataType::Date32), ("22P02", "invalid input syntax for type date: \"abc\"".to_string()));
        let at = DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Microsecond, None);
        assert_eq!(refusal(&word, &at), ("22P02", "invalid input syntax for type timestamp: \"abc\"".to_string()));
        assert_eq!(refusal(&word, &DataType::Int8).0, "22P02", "a type with no name here keeps Arrow's words");
    }

    /// A number that won't go into an integer type is 22003 with Postgres's range words (NaN and the infinities too);
    /// into a decimal it is `numeric field overflow`; into Int8 or an unsigned type Arrow's words, as 22003.
    #[test]
    fn numbers_that_wont_go_are_22003_with_postgres_words() {
        let int: ArrayRef = Arc::new(Int64Array::from(vec![99999999999]));
        assert_eq!(refusal(&int, &DataType::Int32), ("22003", "integer out of range".to_string()));
        let float: ArrayRef = Arc::new(Float64Array::from(vec![1e20]));
        assert_eq!(refusal(&float, &DataType::Int64), ("22003", "bigint out of range".to_string()));
        let nan: ArrayRef = Arc::new(Float64Array::from(vec![f64::NAN]));
        assert_eq!(refusal(&nan, &DataType::Int64), ("22003", "bigint out of range".to_string()));
        let inf: ArrayRef = Arc::new(Float64Array::from(vec![f64::INFINITY]));
        assert_eq!(refusal(&inf, &DataType::Int64), ("22003", "bigint out of range".to_string()));
        let small: ArrayRef = Arc::new(Int64Array::from(vec![40000]));
        assert_eq!(refusal(&small, &DataType::Int16), ("22003", "smallint out of range".to_string()));
        assert_eq!(refusal(&int, &DataType::Decimal128(3, 1)), ("22003", "numeric field overflow".to_string()));
        assert_eq!(refusal(&int, &DataType::UInt8).0, "22003");
        assert!(refusal(&int, &DataType::UInt8).1.contains("Can't cast value 99999999999 to type UInt8"));
    }

    /// A value the CSV reader refuses as its column's type is refused as the cast refuses it, from the reader's text: Postgres's
    /// words and SQLSTATE for an integer that won't parse or overflows; None for a value the cast takes, and for other text.
    #[test]
    fn a_value_the_csv_reader_refuses_is_refused_as_postgres_refuses_it() {
        let reader = |v: &str, t: &str| format!("Arrow error: Parser error: Error while parsing value '{v}' as type '{t}' for column 1 at line 2. Row data: '[7,{v}]'");
        let words = |text: &str| parse_refusal(text).map(|e| {
            let e = anyhow::Error::from(e);
            (crate::codes::of(&e), crate::codes::words(&e))
        });
        assert_eq!(words(&reader("2.5", "Int32")), Some(("22P02", "invalid input syntax for type integer: \"2.5\"".to_string())));
        // (read from a file: the place it is given, as the caller writes the file and the line)
        let located = |text: &str| parse_refusal_in(text, "s3://b/x.csv, line 3").map(|e| {
            let e = anyhow::Error::from(e);
            (crate::codes::of(&e), crate::codes::words(&e))
        });
        assert_eq!(located(&reader("2.5", "Int32")), Some(("22P02", "invalid input syntax for type integer: \"2.5\" (s3://b/x.csv, line 3)".to_string())));
        assert_eq!(located(&reader("99999999999", "Int32")), Some(("22003", "value \"99999999999\" is out of range for type integer (s3://b/x.csv, line 3)".to_string())));
        assert_eq!(words(&reader("1e3", "Int64")), Some(("22P02", "invalid input syntax for type bigint: \"1e3\"".to_string())));
        assert_eq!(words(&reader("99999999999", "Int32")), Some(("22003", "value \"99999999999\" is out of range for type integer".to_string())));
        assert_eq!(words(&reader("yes", "Boolean")), None, "a boolean the cast takes");
        assert_eq!(words("Division by zero"), None);
    }

    /// The column and the text of the value a CSV reader refused, from its error: a value may span lines.
    #[test]
    fn the_cell_a_csv_reader_refused_is_its_column_and_text() {
        let reader = |v: &str| format!("Arrow error: Parser error: Error while parsing value '{v}' as type 'Int32' for column 1 at line 9999. Row data: '[7,{v}]'");
        assert_eq!(refused_cell(&reader("2.5")), Some((1, "2.5".to_string())));
        assert_eq!(refused_cell(&reader("a\nb")), Some((1, "a\nb".to_string())));
        assert_eq!(refused_cell("Division by zero"), None);
    }

    /// Pondra's SQL rounds a cast's fraction and Spark SQL's casts cut it, as they arrive: casts of `pondra_truncate`
    /// (`sparksql.rs`). No cast asks a session's language or dialect, so one where DataFusion's dialect is Spark's rounds too.
    #[tokio::test]
    async fn pondra_s_casts_round_a_fraction_and_spark_s_cut_it() {
        let plain = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let spark = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        spark.sql("SET datafusion.sql_parser.dialect = 'spark'").await.unwrap().collect().await.unwrap();
        let pondra = "SELECT CAST(2.7 AS INT), CAST(-2.7 AS BIGINT), CAST(2.5 AS INT)";
        let cut = "SELECT CAST(pondra_truncate(2.7) AS INT), CAST(pondra_truncate(-2.7) AS BIGINT), CAST(pondra_truncate(2.5) AS INT)";
        for (ctx, sql, want) in [(&plain, pondra, ["3", "-3", "3"]), (&spark, pondra, ["3", "-3", "3"]), (&plain, cut, ["2", "-2", "2"])] {
            let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
            let got: Vec<String> = (0..3).map(|i| array_value_to_string(batches[0].column(i), 0).unwrap()).collect();
            assert_eq!(got, want, "{sql}");
        }
    }

    /// A timestamp or a time cast to text is written as DuckDB 2.0 writes it (checked 12-06): a space between
    /// date and time, the fraction's digits only, a zone's offset short; NULL stays NULL, TRY_CAST is the same, a date is as it
    /// was. A list of zoned timestamps writes its items as `leaf_text` does. An implicit cast (`'x' || ts`, added after the
    /// analyzer's first rules) is left as Arrow writes it.
    #[tokio::test]
    async fn a_timestamp_cast_to_text_is_written_as_duckdb_writes_it() {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        for (sql, text) in [
            ("SELECT CAST(TIMESTAMP '2024-01-02 03:04:05' AS VARCHAR)", "2024-01-02 03:04:05"),
            ("SELECT CAST(TIMESTAMP '2024-01-02 03:04:05.5' AS VARCHAR)", "2024-01-02 03:04:05.5"),
            ("SELECT CAST(TIMESTAMP '2024-01-02 03:04:05.123456' AS VARCHAR)", "2024-01-02 03:04:05.123456"),
            ("SELECT CAST(CAST('2024-01-02 03:04:05.123456789' AS TIMESTAMP(9)) AS VARCHAR)", "2024-01-02 03:04:05.123456789"),
            ("SELECT CAST(arrow_cast(TIMESTAMP '2024-01-02 03:04:05.120', 'Timestamp(Millisecond, None)') AS VARCHAR)", "2024-01-02 03:04:05.12"),
            ("SELECT CAST(TIME '03:04:05.5' AS VARCHAR)", "03:04:05.5"),
            ("SELECT CAST(CAST('2024-01-02 03:04:05.5+00' AS TIMESTAMPTZ) AS VARCHAR)", "2024-01-02 03:04:05.5+00"),
            ("SELECT CAST(arrow_cast(CAST('2024-01-02 03:04:05.5+00' AS TIMESTAMPTZ), 'Timestamp(Microsecond, Some(\"+05:30\"))') AS VARCHAR)", "2024-01-02 08:34:05.5+05:30"), // (the instant at +00, written at +05:30)
            ("SELECT CAST(arrow_cast(CAST('2024-01-02 03:04:05.5+00' AS TIMESTAMPTZ), 'Timestamp(Microsecond, Some(\"America/New_York\"))') AS VARCHAR)", "2024-01-01 22:04:05.5-05"), // (the instant at +00, written in New York: a named zone's offset)
            ("SELECT TRY_CAST(TIMESTAMP '2024-01-02 03:04:05.5' AS VARCHAR)", "2024-01-02 03:04:05.5"),
            ("SELECT CAST(CAST(NULL AS TIMESTAMP) AS VARCHAR)", "NULL"),
            ("SELECT CAST(DATE '2024-01-02' AS VARCHAR)", "2024-01-02"),
            ("SELECT [CAST('2024-01-02 03:04:05+00' AS TIMESTAMPTZ)]::text", "['2024-01-02 03:04:05+00']"),
            ("SELECT 'x' || TIMESTAMP '2024-01-02 03:04:05.5'", "x2024-01-02T03:04:05.500"),
        ] {
            let batches = ctx.sql(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}")).collect().await.unwrap_or_else(|e| panic!("{sql}: {e}"));
            let c = batches[0].column(0);
            let got = if c.is_null(0) { "NULL".to_string() } else { array_value_to_string(c, 0).unwrap() };
            assert_eq!(got, text, "{sql}");
        }
    }

    /// A zone in a DATE's or a TIME's text is dropped, as a TIMESTAMP's is: the day and the time it writes, whatever the zone.
    #[tokio::test]
    async fn a_dates_and_a_times_text_drop_the_zone_they_name() {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        for (sql, text) in [
            ("SELECT CAST(CAST('2026-01-31 +00' AS DATE) AS VARCHAR)", "2026-01-31"),
            ("SELECT CAST(DATE '2026-01-31 23:11:12-02' AS VARCHAR)", "2026-01-31"),
            ("SELECT CAST(TIME '10:11:12+02' AS VARCHAR)", "10:11:12"),
            ("SELECT CAST(TRY_CAST('10:11:12Z' AS TIME) AS VARCHAR)", "10:11:12"),
            ("SELECT CAST(CAST('2026-01-31 +00' AS TIMESTAMP) AS VARCHAR)", "2026-01-31 00:00:00"),
            // (and in another form Postgres reads, it is that day or time: `moment_text`)
            ("SELECT CAST(DATE '5 Jan 2024' AS VARCHAR)", "2024-01-05"),
            ("SELECT CAST(TIME '040506' AS VARCHAR)", "04:05:06"),
            ("SELECT CAST(CAST(x AS TIME) AS VARCHAR) FROM (VALUES ('0405')) AS v(x)", "04:05:00"),
            ("SELECT CAST(TRY_CAST('5' AS TIME) IS NULL AS VARCHAR)", "true"),
            ("SELECT CAST(TRY_CAST('1e400' AS DOUBLE) IS NULL AS VARCHAR)", "true"),
        ] {
            let batches = ctx.sql(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}")).collect().await.unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert_eq!(array_value_to_string(batches[0].column(0), 0).unwrap(), text, "{sql}");
        }
        assert_eq!((local_text("2026-01-31"), local_text("2026-01-31 soon"), local_text("soon")), ("2026-01-31", "2026-01-31 soon", "soon"), "no zone in any");
        for (text, local) in [("2026-01-31T10:11:12.5", "2026-01-31T10:11:12.5"), ("2026-01-31 10:11:12-05", "2026-01-31 10:11:12"), ("2026-01-31T10:11:12Z", "2026-01-31T10:11:12"), ("10:11:12+02", "10:11:12"), ("2026-01-31 +05", "2026-01-31")] {
            assert_eq!(local_text(text), local, "{text}");
        }
    }

    /// A time's text with no seconds is one, a column's as a literal's; and a list's items are read as lone texts are, under a
    /// cast and a TRY_CAST (Postgres 16.15's answers).
    #[tokio::test]
    async fn a_times_text_is_read_the_same_in_a_column_and_a_list() {
        for (text, wall) in [
            ("2024-01-01 10:00", "2024-01-01 10:00:00"),
            ("2024-01-01T10:00+05", "2024-01-01T10:00:00"),
            ("2024-01-01 10:00:07", "2024-01-01 10:00:07"),
            ("2024-01-01 10:00:07.5 UTC", "2024-01-01 10:00:07.5"),
            ("2024-01-01", "2024-01-01"),
            ("soon: now", "soon: now"),
            ("Jan 5 2024 10:00+05", "2024-01-05 10:00:00"),
            ("2024-01-01 24:00", "2024-01-02 00:00:00"),
            ("", ""),
        ] {
            assert_eq!(wall_text(text, &DataType::Timestamp(TimeUnit::Microsecond, None)), wall, "{text}");
        }
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        for (value, text) in [
            ("CAST(x AS TIMESTAMP)", "2024-01-01 10:00:00"),
            ("CAST(ARRAY['2024-01-01 10:00', '2024-01-02 11:30+05'] AS TIMESTAMP[])[2]", "2024-01-02 11:30:00"),
            ("CAST(ARRAY[x, NULL] AS TIMESTAMP[])[1]", "2024-01-01 10:00:00"),
            ("CAST(ARRAY['2024-01-01 10:00', '2024-01-02 11:30+05'] AS TIMESTAMPTZ[])[2]", "2024-01-02 06:30:00+00"),
            ("CAST(ARRAY[x] AS TIMESTAMPTZ[])[1]", "2024-01-01 10:00:00+00"),
            ("CAST(ARRAY['1 day', '03:04'] AS INTERVAL[])[2]", "03:04:00"),
            ("CAST(ARRAY[ARRAY['1 day'], ARRAY['03:04']] AS INTERVAL[][])[2][1]", "03:04:00"),
            ("coalesce(CAST(TRY_CAST(ARRAY['1 day', 'soon'] AS INTERVAL[])[2] AS VARCHAR), 'none')", "none"),
        ] {
            let sql = format!("SELECT CAST({value} AS VARCHAR) FROM (VALUES ('2024-01-01 10:00')) AS v(x)");
            let batches = ctx.sql(&sql).await.unwrap_or_else(|e| panic!("{sql}: {e}")).collect().await.unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert_eq!(array_value_to_string(batches[0].column(0), 0).unwrap(), text, "{sql}");
        }
    }

    /// A cast that keeps no order (`disorders`) leaves out no rows, whoever wrote it (`arrow_cast` too), and sorts what it is
    /// asked to; one that keeps it still prunes. A plan analyzed twice holds one mark a cast.
    #[tokio::test]
    async fn a_cast_that_keeps_no_order_leaves_no_rows_out() {
        use datafusion::common::{pruning::PrunableStatistics, stats::Precision, tree_node::TreeNodeRecursion, ColumnStatistics, Statistics};
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let rows = "SELECT * FROM (VALUES (TIMESTAMP '2024-03-01 09:00:00', -5), (TIMESTAMP '2024-03-01 10:00:00', 0), (TIMESTAMP '2024-03-02 08:00:00', 5)) v(ts, n)";
        let rows = ctx.sql(rows).await.unwrap().collect().await.unwrap().remove(0);
        ctx.register_batch("t", rows.clone()).unwrap();
        let at = |c: usize, i: usize| Precision::Exact(ScalarValue::try_from_array(rows.column(c), i).unwrap());
        let ends = |c: usize| ColumnStatistics { min_value: at(c, 0), max_value: at(c, 2), null_count: Precision::Exact(0), ..ColumnStatistics::new_unknown() };
        let file = Statistics { num_rows: Precision::Exact(3), total_byte_size: Precision::Absent, column_statistics: vec![ends(0), ends(1)] };
        let stats = PrunableStatistics::new(vec![Arc::new(file)], rows.schema());
        for (filter, kept, count) in [
            ("ts::time = '10:00:00'", true, 1),
            ("ts::time >= '09:00:00'", true, 2),
            ("TRY_CAST(ts AS TIME) = '10:00:00'", true, 1),
            ("arrow_cast(ts, 'Time64(Microsecond)') = '10:00:00'", true, 1),
            ("n::boolean IS NOT DISTINCT FROM false", true, 1),
            ("ts::date = '2024-03-01'", true, 2),
            ("ts::date = '2024-03-03'", false, 0),
            ("n::double > 5.5", false, 0),
        ] {
            let df = ctx.sql(&format!("SELECT * FROM t WHERE {filter}")).await.unwrap_or_else(|e| panic!("{filter}: {e}"));
            let mut asked = vec![];
            df.clone().into_optimized_plan().unwrap().apply(|p| {
                if let LogicalPlan::Filter(f) = p {
                    asked.push(f.predicate.clone());
                }
                Ok(TreeNodeRecursion::Continue)
            }).unwrap();
            assert_eq!(asked.len(), 1, "{filter}");
            assert_eq!(crate::scan::may_match(&stats, &asked, &rows.schema()), [kept], "{filter}: {}", asked[0]);
            assert_eq!(df.count().await.unwrap(), count, "{filter}");
        }
        let sorted = ctx.sql("SELECT n FROM (SELECT * FROM t ORDER BY ts LIMIT 3) ORDER BY ts::time").await.unwrap().collect().await.unwrap();
        let sorted: Vec<i64> = sorted.iter().flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec()).collect();
        assert_eq!(sorted, [5, -5, 0], "by the time of day, not as the rows stood");
        let (state, mut plan) = (ctx.state(), ctx.sql("SELECT n FROM t WHERE ts::time = '10:00:00'").await.unwrap().into_unoptimized_plan());
        for _ in 0..2 {
            plan = Rounds.analyze(plan, state.config_options()).unwrap();
        }
        let text = plan.display_indent().to_string();
        assert_eq!(text.matches("pondra_unordered").count(), 1, "{text}");
    }

    /// DuckDB's `MAP(K, V)` as a cast's type (`column_sql::Named`), typed as `MAP {…}` types one, and a map's value a map too.
    #[tokio::test]
    async fn a_map_type_is_the_type_a_map_literal_has() {
        use datafusion::arrow::array::Array as _;
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        for (sql, answer) in [
            ("SELECT arrow_typeof(CAST(MAP {'a': 1} AS MAP(VARCHAR, BIGINT))) = arrow_typeof(MAP {'a': 1})", "true"),
            ("SELECT CAST(MAP {'a': 1} AS MAP(VARCHAR, INT))['a'] + 1", "2"),
            ("SELECT arrow_typeof(CAST(MAP {'a': ['x']} AS MAP(VARCHAR, VARCHAR[]))) = arrow_typeof(MAP {'a': ['x']})", "true"),
            ("SELECT CAST(MAP {1: MAP {'a': [1.5]}} AS MAP(INT, MAP(VARCHAR, DOUBLE[])))[1]['a'][1]", "1.5"),
            ("SELECT CAST(NULL AS MAP(VARCHAR, INT))", "NULL"),
        ] {
            let batches = crate::engine::sql(&ctx, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}")).collect().await.unwrap_or_else(|e| panic!("{sql}: {e}"));
            let c = batches[0].column(0);
            let got = if c.is_null(0) { "NULL".to_string() } else { array_value_to_string(c, 0).unwrap() };
            assert_eq!(got, answer, "{sql}");
        }
    }
}
