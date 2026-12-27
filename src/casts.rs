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
//! `interval_text::write`). `TextCasts` runs before type coercion, so it rewrites the casts a query writes, and what `||`,
//! `concat`, `concat_ws` and `string_agg` join to a text (`joined`): any other cast coercion adds is left as Arrow writes it
//! (`T`, `.500`, `Z`).
//!
//! A text cast to a TIMESTAMP with no zone is read as the wall-clock time it writes, any zone after it dropped (`stamp_text`):
//! `CAST('2024-01-02 03:04:05+02' AS TIMESTAMP)` is `2024-01-02 03:04:05`, as in Postgres and DuckDB.
//!
//! In Spark SQL (a session's `SET language = 'spark'`, and `spark_sql('…')`) a cast to an integer is written as a cast of
//! `pondra_truncate(x)` as the statement arrives (`sparksql.rs`): the fraction is cut toward zero, as Spark and Polars
//! cast (`CAST(2.7 AS INT)` is 2 and `CAST(-2.7 AS INT)` is -2), and `Rounds` leaves a value already cut alone.
use datafusion::arrow::array::{Array, ArrayRef, ArrowNativeTypeOp, AsArray, PrimitiveArray, StringArray, StringBuilder};
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::arrow::compute::{cast, cast_with_options, CastOptions};
use datafusion::arrow::datatypes::{ArrowNativeType, ArrowPrimitiveType, DataType, Decimal128Type, Decimal256Type, Decimal32Type, Decimal64Type, DecimalType, Field, FieldRef, Float32Type, Float64Type};
use datafusion::arrow::error::ArrowError;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult};
use datafusion::common::{DFSchema, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::expr::{Cast, TryCast};
use datafusion::logical_expr::{ColumnarValue, Expr, ExprSchemable, LogicalPlan, Operator, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::optimizer::analyzer::AnalyzerRule;
use crate::optimize::{reschema, wants, Looks};
use datafusion::prelude::SessionContext;
use crate::codes::Violation;
use crate::type_names::INET_BYTES;
use crate::united::items;
use pondra_base::date_trunc;
use pondra_base::pg_numbers::past_range;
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
/// into an integer rounds it (`whole`, invariant 293); a float going into a decimal is what its text shows and a decimal going into
/// a float the one nearest to it (`narrowed::told`); a moment's day is its zone's (`date_trunc::days`); the rest is Arrow's cast
/// with `safe` off. Rows written into tables, setval's value, COPY's text and a constant folded at planning all come this way.
pub fn into(c: &ArrayRef, t: &DataType) -> Result<ArrayRef> {
    if c.data_type() == t {
        return Ok(c.clone());
    }
    if crate::narrowed::misses(c.data_type(), t) {
        let out = crate::narrowed::told(c, t)?;
        if out.null_count() > c.null_count() {
            let c = if *c.data_type() == DataType::Float16 { cast(c, &DataType::Float32)? } else { c.clone() }; // (its NaN is found as a REAL's)
            return Err(refused(&c, t, ArrowError::CastError(format!("Cannot cast to {t}"))));
        }
        in_range(c, &out)?;
        return Ok(out);
    }
    if date_trunc::is_day_of(c.data_type(), t) {
        return date_trunc::days(c);
    }
    let c = if t.is_integer() && fractional(c.data_type()) { whole(c)? } else { c.clone() };
    let out = cast_with_options(&c, t, &CastOptions { safe: false, ..Default::default() }).map_err(|e| refused(&c, t, e))?;
    in_range(&c, &out)?;
    Ok(out)
}

/// Whether a value of type `from` may be past the range of the float type `to`: none but a text's is past a DOUBLE's, and no
/// integer's past a REAL's.
fn may_pass(from: &DataType, to: &DataType) -> bool {
    match to {
        DataType::Float64 => from.is_string(),
        DataType::Float32 => from.is_string() || from.is_numeric() && !from.is_integer(),
        _ => false,
    }
}

/// The places in `out`, a float column, that hold a zero or an infinity: what Arrow reads a value past the type's range as.
/// (Most columns have none: nothing is made for them.)
fn ends<T: ArrowPrimitiveType>(out: &ArrayRef) -> Vec<(usize, f64)>
where
    f64: From<T::Native>,
{
    let end = |(i, x): (usize, Option<T::Native>)| Some((i, f64::from(x?))).filter(|(_, x)| *x == 0.0 || x.is_infinite());
    out.as_primitive::<T>().iter().enumerate().filter_map(end).collect()
}

/// Refuses the first value of `c`, cast to the floats `out`, that is past their type's range, which Arrow made an infinity or a
/// zero: a text by what it writes (`pg_numbers::past_range`), a number where a DOUBLE holds it as another. Only a zero and an
/// infinity are looked at again.
pub(crate) fn in_range(c: &ArrayRef, out: &ArrayRef) -> Result<()> {
    if !may_pass(c.data_type(), out.data_type()) {
        return Ok(());
    }
    let ends = if *out.data_type() == DataType::Float32 { ends::<Float32Type>(out) } else { ends::<Float64Type>(out) };
    if ends.is_empty() {
        return Ok(());
    }
    let given = cast(c, if c.data_type().is_string() { &DataType::Utf8 } else { &DataType::Float64 })?;
    let past = |i: usize, x: f64| match given.as_string_opt::<i32>() {
        Some(texts) => past_range(texts.value(i), x),
        None => given.as_primitive::<Float64Type>().value(i) != x,
    };
    let Some((i, _)) = ends.into_iter().find(|&(i, x)| past(i, x)) else { return Ok(()) };
    let text = cast(&c.slice(i, 1), &DataType::Utf8)?;
    Err(external(format!("\"{}\" is out of range for type {}", text.as_string::<i32>().value(0).trim(), pg_name(out.data_type()).unwrap_or_default()), "22003"))
}

/// The refusal of `e`, a constant cast to a float type whose range it is past: `'1e400'::float8`, `1e40::real`, and the cast a
/// comparison or an INSERT's value gets. (A text that is no number is the cast's own to refuse.)
fn past_float(e: &Expr) -> Option<DataFusionError> {
    let (Expr::Cast(Cast { expr, field }) | Expr::TryCast(TryCast { expr, field })) = e else { return None };
    if !field.data_type().is_floating() {
        return None;
    }
    let v = constant(expr)?;
    if !may_pass(&v.data_type(), field.data_type()) {
        return None;
    }
    let c = v.to_array().ok()?;
    let out = cast_with_options(&c, field.data_type(), &CastOptions { safe: false, ..Default::default() }).ok()?;
    in_range(&c, &out).err()
}

/// The value of a literal, or of a cast of one (`'1e300'::float8`, before it is a REAL).
fn constant(e: &Expr) -> Option<Cow<'_, ScalarValue>> {
    match e {
        Expr::Literal(v, _) => Some(Cow::Borrowed(v)),
        Expr::Cast(c) => {
            let v = into(&constant(&c.expr)?.to_array().ok()?, c.field.data_type()).ok()?;
            ScalarValue::try_from_array(&v, 0).ok().map(Cow::Owned)
        }
        _ => None,
    }
}

/// `e`, refused where it is a constant past its float type's range (`past_float`), or NULL under a TRY_CAST.
fn ranged(e: Expr) -> Result<Transformed<Expr>> {
    let Some(refusal) = past_float(&e) else { return Ok(Transformed::no(e)) };
    match matches!(e, Expr::TryCast(_)) {
        true => Ok(Transformed::yes(recast(e, |_| Expr::Literal(ScalarValue::Utf8(None), None)))),
        false => Err(refusal),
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

/// The columns (from 0) and the text of the value a CSV reader refused in `text`: the file's cell the caller finds the line
/// of (`copy::line_of`). A decimal's text names no column, so it is the file's decimal columns, `decimals`.
pub fn refused_cell(text: &str, decimals: &[usize]) -> Option<(Vec<usize>, String)> {
    if let Some(c) = PARSE.captures(text) {
        return Some((vec![c[3].parse().ok()?], c[1].to_string()));
    }
    let c = DECIMAL.captures(text)?;
    Some((decimals.to_vec(), c.get(1).or(c.get(2))?.as_str().to_string()))
}

static PARSE: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r"(?s)Error while parsing value '(.*?)' as type '([^']+)' for column (\d+) at line \d+").expect("a regex"));

/// What Arrow's CSV and JSON readers say of a text that is no decimal, or too big for one: the text alone, no column.
static DECIMAL: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r"(?s)can't parse the string value (.*?) to decimal|parse decimal overflow \((.*?)\)").expect("a regex"));

/// What Arrow's JSON reader says of a number or a text that its column's type doesn't take: the text and the type's name, as PARSE has them.
static JSON: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r#"(?s)failed to parse "(.*?)" as (\w+)"#).expect("a regex"));

fn refusal_of(text: &str, place: Option<&str>) -> Option<DataFusionError> {
    let refusal = match (PARSE.captures(text).or_else(|| JSON.captures(text)), DECIMAL.captures(text)) {
        (Some(c), _) => {
            let t = c[2].parse::<DataType>().ok()?;
            let value: ArrayRef = Arc::new(StringArray::from(vec![c[1].to_string()]));
            into(&value, &t).err()?
        }
        (None, Some(c)) => match c.get(1) {
            Some(value) => external(format!("invalid input syntax for type numeric: \"{}\"", value.as_str()), "22P02"),
            None => external("numeric field overflow", "22003"),
        },
        (None, None) => return None,
    };
    let Some(place) = place else { return Some(refusal) };
    let e = anyhow::Error::from(refusal);
    Some(external(format!("{} ({place})", crate::codes::words(&e)), crate::codes::of(&e)))
}

/// A refusal with Postgres's words and SQLSTATE, as a DataFusion error (`codes::of` finds the code through the chain).
pub(crate) fn external(words: impl Into<String>, code: &'static str) -> DataFusionError {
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

/// Arrow's words, with the types' names in SQL.
fn arrows(e: ArrowError) -> String { crate::codes::words(&anyhow::Error::from(e)) }

/// The refusal of text `c` that won't cast to `t`, by its first value the safe cast turns to NULL, as Postgres reads it:
/// a text that overflows an integer type is 22003 with its value; a number that a decimal can't hold is 22003 (its size
/// refused it: 99.95 rounds to 100.0 in a numeric(3, 1); 1e5 and inf are numbers too, as Rust reads them); other text is
/// 22P02 with the type's name, and Arrow's words when the type has no name here.
fn text_refusal(c: &ArrayRef, t: &DataType, e: ArrowError) -> DataFusionError {
    let plain = move || external(arrows(e), "22P02");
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
/// bigint, NaN and the infinities too), 22003 for a decimal, and `arrows`, as 22003, for an integer Postgres has no
/// type for (Int8, the unsigned ones). Any other target keeps Arrow's error.
pub(crate) fn number_refusal(t: &DataType, e: ArrowError) -> DataFusionError {
    match t {
        DataType::Int16 => external("smallint out of range", "22003"),
        DataType::Int32 => external("integer out of range", "22003"),
        DataType::Int64 => external("bigint out of range", "22003"),
        t if t.is_decimal() => external("numeric field overflow", "22003"),
        t if t.is_integer() => external(arrows(e), "22003"),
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
/// in a cast of a timestamp, a time, a float or an interval to text. One static holds them (`tools/per_node_check.py`
/// lists this one, and a second would need its own entry there).
static WHOLE: LazyLock<[Arc<ScalarUDF>; 4]> = LazyLock::new(|| [udf(false), udf(true), text_udf(false), text_udf(true)]);

/// Whether `zone` names a zone, as a text does after its time.
pub(crate) fn zone(zone: &str) -> bool {
    let offset = |z: &[u8]| z.len() > 1 && matches!(z[0], b'+' | b'-') && z[1..].iter().all(|c| c.is_ascii_digit() || *c == b':');
    let region = |z: &str| z.contains('/') && z.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'_' | b'-' | b'+'));
    ["z", "utc", "gmt"].iter().any(|n| zone.eq_ignore_ascii_case(n)) || offset(zone.as_bytes()) || region(zone)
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

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        Ok(if self.leaf { leaf_texts_type(&args[0]) } else { DataType::Utf8 })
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
/// Its leaves are written as Postgres writes each (`postgres_leaf`), quoted as array_out quotes one (`array_quoted`). A nested
/// list's text is its own, unquoted; a struct's or a map's is a cast's, quoted.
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

/// Row `i` of `a` as Postgres's output functions write the value alone (a key's, in an error's DETAIL: `rules::keys::shown`):
/// a list as its array text, any other as `postgres_leaf`, unquoted. A struct or a map, which Postgres has not, is as a cast
/// writes it, and a NULL is `null`, as a DETAIL says one.
pub(crate) fn postgres_text(a: &ArrayRef, i: usize) -> Result<String> {
    if a.is_null(i) {
        return Ok("null".into());
    }
    let writer = Writer::of(a.as_ref(), Style::Postgres)?;
    if let Kind::Leaf(f) = &writer.kind {
        return postgres_leaf(a.as_ref(), f, i);
    }
    let mut s = String::new();
    writer.body(i, &mut s)?;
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
                Kind::Leaf(f) => array_quoted(&postgres_leaf(a, f, i)?, s),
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
/// `1.2345678901234568e+17`, where Arrow writes `1e20`, `1e-7`), and one below 0.0001 has one (`1.25e-05`, where Arrow writes
/// `0.0000125`). Any other text is as it is.
fn exponent(text: String) -> String {
    if let Some(e) = text.find('e') {
        let (digits, sign) = match text[e + 1..].strip_prefix('-') {
            Some(d) => (d, '-'),
            None => (text[e + 1..].trim_start_matches('+'), '+'),
        };
        return format!("{}e{sign}{digits:0>2}", &text[..e]);
    }
    let (minus, size) = text.strip_prefix('-').map_or(("", text.as_str()), |t| ("-", t));
    let Some(after) = size.strip_prefix("0.0000") else { return text };
    let digits = after.trim_start_matches('0');
    let Some(first) = digits.get(..1) else { return text };
    let point = if digits.len() > 1 { "." } else { "" };
    format!("{minus}{first}{point}{}e-{:02}", &digits[1..], after.len() - digits.len() + 5)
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
/// (`interval_text::write`: `1 day 02:00:00`, where Arrow writes `1 days 2 hours`), the time between two instants too,
/// an INET's address, or a bytea's hex after `\x`.
fn leaf(a: &dyn Array, f: &ArrayFormatter, i: usize) -> Result<String> {
    if let DataType::FixedSizeBinary(INET_BYTES) = a.data_type() {
        return Ok(crate::column_types::inet::text(a.as_fixed_size_binary().value(i)));
    }
    if crate::engine::bytes(a.data_type()) {
        return Ok(format!("\\x{}", f.value(i).try_to_string()?)); // (Arrow's text of bytes is their hex)
    }
    if matches!(a.data_type(), DataType::Date32 | DataType::Timestamp(..)) {
        if let Some(text) = crate::moment_text::one(a, i)? {
            return Ok(text);
        }
    }
    match crate::interval_text::at(a, i)? {
        Some(interval) => Ok(crate::interval_text::write(interval)),
        None => Ok(leaf_text(a, f.value(i).try_to_string()?)),
    }
}

/// Row `i` of a leaf array, not NULL, as Postgres's output function for its type writes it: a boolean `t` or `f`, a float's shortest digits in Postgres's notation (`1`, `1e+20`, `Infinity`; a cast's text here has DuckDB's
/// `1.0`), any other as `leaf` writes it.
fn postgres_leaf(a: &dyn Array, f: &ArrayFormatter, i: usize) -> Result<String> {
    Ok(match a.data_type() {
        DataType::Boolean => String::from(if a.as_boolean().value(i) { "t" } else { "f" }),
        DataType::Float32 => float_out(a.as_primitive::<Float32Type>().value(i), 6),
        DataType::Float64 => float_out(a.as_primitive::<Float64Type>().value(i), 15),
        _ => leaf(a, f, i)?,
    })
}

/// A float as Postgres's float4out (`whole` 6) or float8out (15) writes it (`pg_json_make::float_text`).
fn float_out<T: std::fmt::LowerExp + Copy + Into<f64>>(v: T, whole: i32) -> String {
    let x: f64 = v.into();
    match x {
        f64::INFINITY => "Infinity".into(),
        f64::NEG_INFINITY => "-Infinity".into(),
        _ if x.is_nan() => "NaN".into(),
        _ => crate::pg_json_make::float_text(&format!("{v:e}"), whole),
    }
}

/// A date's, a timestamp's, a time's, a float's or an interval's text at the top level (`pondra_leaf_text`): `leaf`'s, with no quotes (those are for items
/// inside a list), and a float's infinities and NaN as Postgres writes them (`Infinity`, `-Infinity`, `NaN`; DuckDB writes
/// `inf`, `-inf` and `nan`, as a list's text here does). NULL stays NULL. A list keeps its shape, each of its items as its text;
/// a boolean, which only a list's items here are (`array_to_string`), is `t` or `f`.
pub fn leaf_texts(a: &ArrayRef) -> Result<ArrayRef> {
    if items(a.data_type()).is_some() {
        return pondra_base::nested::rebuilt(a, &leaf_texts_type(a.data_type()), &|c, _| leaf_texts(c));
    }
    if let Some(decimals) = crate::decimal_text::of(a)? {
        return Ok(decimals);
    }
    let f = ArrayFormatter::try_new(a.as_ref(), &FormatOptions::default())?;
    if let Some(moments) = crate::moment_text::of(a, |i| leaf(a.as_ref(), &f, i))? {
        return Ok(moments);
    }
    let mut out = StringBuilder::with_capacity(a.len(), a.len() * 24);
    for i in 0..a.len() {
        if a.is_null(i) {
            out.append_null();
            continue;
        }
        match a.as_boolean_opt() {
            Some(flags) => out.append_value(if flags.value(i) { "t" } else { "f" }),
            None => out.append_value(postgres_float(a.as_ref(), leaf(a.as_ref(), &f, i)?)),
        }
    }
    Ok(Arc::new(out.finish()))
}

/// The type of `leaf_texts` of a column of `t`: text, or a list of texts.
fn leaf_texts_type(t: &DataType) -> DataType {
    let texts = |f: &FieldRef| Arc::new(f.as_ref().clone().with_data_type(leaf_texts_type(f.data_type())));
    match t {
        DataType::List(f) => DataType::List(texts(f)),
        DataType::LargeList(f) => DataType::LargeList(texts(f)),
        DataType::FixedSizeList(f, n) => DataType::FixedSizeList(texts(f), *n),
        _ => DataType::Utf8,
    }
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
/// is a NULL element, a quoted one is text, a bare element is trimmed of its spaces, and `{}` has no elements. In brackets a
/// single quote quotes too (`['a,b', c]`), as a list is written as text (`quoted`). Nested ones are refused by name (0A000)
/// for now.
pub fn list_literal(s: &str) -> anyhow::Result<Vec<Option<String>>> {
    let malformed = || crate::codes::coded("22P02", format!("malformed array literal: \"{s}\""));
    let t = s.trim();
    let bracketed = t.strip_prefix('[').and_then(|b| b.strip_suffix(']'));
    let body = t.strip_prefix('{').and_then(|b| b.strip_suffix('}')).or(bracketed).ok_or_else(malformed)?;
    let mut rest = body.trim_start();
    let mut items = Vec::new();
    if rest.is_empty() {
        return Ok(items);
    }
    loop {
        if rest.starts_with('{') || rest.starts_with('[') {
            return Err(crate::codes::coded("0A000", format!("nested array literals are not supported yet: \"{s}\"; write it as ARRAY[ARRAY[…], ARRAY[…]]")));
        }
        let (item, after) = match rest.chars().next() {
            Some(q @ '"') => quoted_item(rest, q),
            Some(q @ '\'') if bracketed.is_some() => quoted_item(rest, q),
            _ => bare_item(rest),
        }.ok_or_else(malformed)?;
        items.push(item);
        let after = after.trim_start();
        if after.is_empty() {
            return Ok(items);
        }
        rest = after.strip_prefix(',').ok_or_else(malformed)?.trim_start();
    }
}

/// An element in the quotes `q` at the start of `s`, its escapes undone, and the text after its closing quote.
fn quoted_item(s: &str, q: char) -> Option<(Option<String>, &str)> {
    let mut out = String::new();
    let mut chars = s[1..].char_indices();
    while let Some((i, c)) = chars.next() {
        match c {
            c if c == q => return Some((Some(out), &s[2 + i..])),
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

/// Registers `pondra_whole`, `pondra_truncate`, `pondra_nested_text` and `pondra_leaf_text` in a session (`engine.rs`), for plans that name them.
pub fn register(ctx: &SessionContext) {
    for f in WHOLE.iter() {
        ctx.register_udf(f.as_ref().clone());
    }
    crate::leaves::register(ctx); // pondra_leaves(x, t): what `Rounds` puts in a cast to a list, a struct or a map
    crate::narrowed::register(ctx); // pondra_narrowed(x, t): what a cast of a decimal to fewer places, or to a float, is
}

/// Puts `pondra_whole` in every cast (and `TRY_CAST`) of a decimal with places or a float to an
/// integer. It runs after type coercion, so the casts coercion
/// adds round too. `arrow_cast(x, 'Int64')` becomes the cast it stands for here (`called`; the optimizer's
/// simplifier would make it one later, past this rule). A list, a struct or a map cast to text is a cast of its
/// `pondra_nested_text` (`listed`), and a text cast to an INTERVAL, a DATE, a TIME or a timestamp is read as Postgres reads
/// it (`leaves::spelled`), as one cast to an INET is (`column_sql::read`). A cast to a list, a struct or a map is one of its `pondra_leaves` where a leaf needs it (`leaves::read`), a decimal's to fewer places and a
/// timestamp's to a TIME its `pondra_narrowed` (`narrowed::rounded`), and a number's to a BOOLEAN is `number <> 0` (`truth`).
#[derive(Debug)]
pub struct Rounds;

/// Whether an expression casts to an integer, to text, to an INTERVAL, a DATE, a TIME or a timestamp, to a decimal,
/// to a BOOLEAN, to a float or bytes or to a nested type, a constant past a float's range to it, or compares a map's literal key: what `Rounds` changes (its look, and the rule's skip).
fn rounds_at(e: &Expr) -> bool {
    crate::radix::to_number(e).is_some() || is_arrow_cast(e) || to_text(e) || map_key(e) || crate::leaves::to_spelled(e) || crate::column_sql::typed_cast(e) || to_boolean(e) || crate::narrowed::may_round(e) || crate::leaves::to_nested(e) || to_float_or_bytes(e) || past_float(e).is_some()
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
        crate::optimize::plans_told(plan, &mut |plan| {
            // (most plans cast nothing to an integer: their inputs' schemas aren't merged for nothing)
            if !wants(self, &plan, config) {
                return Ok(Transformed::no(plan));
            }
            let schema = plan_schema(&plan)?;
            crate::optimize::named_exprs(plan, &mut |e| crate::optimize::expr_up(e, &mut |e| called(e, &schema)?.transform_data(|e| taken(e, &schema))?.transform_data(ranged)?.transform_data(|e| rounded(e, &schema))?.transform_data(|e| listed(e, &schema))?.transform_data(|e| keyed(e, &schema))?.transform_data(|e| crate::leaves::spelled(e, &schema))?.transform_data(|e| crate::column_sql::read(e, &schema))?.transform_data(|e| crate::radix::read(e, &schema))?.transform_data(|e| truth(e, &schema))?.transform_data(|e| crate::narrowed::rounded(e, &schema))?.transform_data(|e| crate::leaves::read(e, &schema))))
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

/// A cast, or another place where a text becomes a value, that an extension reads its own way in `TextCasts`' walk: whether an
/// expression is one it reads, and the expression as it reads it (`pg_bytea`: a text cast to a bytea, Postgres's form or
/// DuckDB's, and a quoted text beside one).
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

/// A date, a timestamp, a time, a float or an interval cast to text as `pondra_leaf_text` (`leaf_texts`), the casts the
/// extensions' readers take as they read them, and a cast to `T[]` that keeps a list's depth (`as_deep`). It runs before type
/// coercion, so only the casts a query writes and what a text is joined to (`joined`) are rewritten: another cast coercion adds
/// is left as Arrow writes it.
#[derive(Debug)]
pub struct TextCasts(pub Vec<CastReader>);

impl Looks for TextCasts {
    fn looks(&self, step: &LogicalPlan, _: &ConfigOptions) -> bool { matches!(step, LogicalPlan::Union(u) if (0..u.schema.fields().len()).any(|i| of_two_kinds(u, i))) }

    /// Whether an expression casts to text, or is a cast an extension's reader takes. Its look, and the rule's skip, ask it of each
    /// expression.
    fn looks_in(&self, e: &Expr, _: &ConfigOptions) -> bool {
        to_text(e) || joins(e) || to_list(e) || is_cast_to_type(e) || self.0.iter().any(|r| (r.takes)(e))
    }
}

impl AnalyzerRule for TextCasts {
    fn name(&self) -> &str {
        "pondra_text_casts"
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        crate::optimize::plans_typed(plan, &mut |plan| {
            // (most plans cast nothing to text: their inputs' schemas aren't merged for nothing)
            if !wants(self, &plan, config) {
                return Ok(Transformed::no(plan));
            }
            if let LogicalPlan::Union(u) = plan {
                let texts: Vec<bool> = (0..u.schema.fields().len()).map(|i| of_two_kinds(&u, i)).collect();
                let as_text = |i: usize, c: Expr, schema: &DFSchema| Ok(plain_text(Expr::Cast(Cast::new(Box::new(c), schema.field(i).data_type().clone()))).data);
                return Ok(Transformed::yes(crate::optimize::branches_mapped(u, &|i, f| texts[i] && of_a_kind(f), &mut |i, c, schema| as_text(i, c, schema))?));
            }
            let schema = plan_schema(&plan)?;
            let compares = matches!(plan, LogicalPlan::Filter(_) | LogicalPlan::Join(_));
            let read = crate::optimize::named_exprs(plan, &mut |e| {
                crate::optimize::expr_up(e, &mut |e| self.0.iter().try_fold(typed(e, &schema)?.transform_data(|e| as_deep(e, &schema))?.transform_data(|e| leafed(e, &schema, compares))?, |e, r| e.transform_data(|e| (r.read)(e, &schema))))
            })?;
            if read.transformed { read.map_data(reschema) } else { Ok(read) }
        })
        .data()
    }
}

/// Whether `f` holds texts of a type of their own: a uuid's, a json's or a jsonb's.
fn of_a_kind(f: &Field) -> bool { f.data_type().is_string() && crate::column_types::of(f).is_some() }

/// Whether a UNION's column is of such a type in one of its branches and a text in another: it is a text then (DuckDB's; Postgres
/// refuses it). DataFusion gives it the mark of the branches that have one, so 'no json' went to a client as a jsonb. (A bare
/// text is what the others are.)
fn of_two_kinds(u: &datafusion::logical_expr::Union, i: usize) -> bool {
    let plain = |p: &LogicalPlan| {
        let f = p.schema().field(i);
        f.data_type().is_string() && !of_a_kind(f) && crate::untyped::written(p, i).and_then(crate::untyped::bare).is_none()
    };
    u.inputs.iter().any(|p| of_a_kind(p.schema().field(i))) && u.inputs.iter().any(|p| plain(p))
}

/// Whether a value of type `t` is written as text by `leaf_texts` (a date, a timestamp, a time, a float, an interval, a Duration or an INET), not by Arrow's cast.
pub(crate) fn leaf_written(t: &DataType) -> bool {
    interval(t) || matches!(t, DataType::FixedSizeBinary(INET_BYTES) | DataType::Date32 | DataType::Timestamp(..) | DataType::Time32(_) | DataType::Time64(_) | DataType::Float16 | DataType::Float32 | DataType::Float64)
}

/// Whether a query's own cast of a `t` to text, or a text joined to one, takes `leaf_texts`' text: a type `leaf_written` says, a
/// DECIMAL (`decimal_text`: Arrow's text, sooner), or a bytea (`sha256(x)::text` is `\x` and its hex, Postgres's text, which reads
/// back as the same bytes; DuckDB writes the printable ones as characters). Bytes an INSERT gives a TEXT column stay the text they
/// hold, in UTF-8, as a file's column of them does.
pub(crate) fn said(t: &DataType) -> bool { leaf_written(t) || crate::engine::bytes(t) || matches!(t, DataType::Decimal128(_, 0..)) }

/// Whether `t` is an interval, or the time between two instants (`ts - ts`), which Postgres calls one.
fn interval(t: &DataType) -> bool { matches!(t, DataType::Interval(_) | DataType::Duration(_)) }

/// Whether a value of type `t` has a text of its own (`texts`), not Arrow's: a leaf `leaf_written` says, a list, a struct or a map.
pub(crate) fn own_text(t: &DataType) -> bool { leaf_written(t) || nested(t) }

/// The texts of a column whose type has `own_text`, as a query's cast to text writes them.
pub(crate) fn texts(a: &ArrayRef) -> Result<ArrayRef> {
    if nested(a.data_type()) { nested_text(a) } else { leaf_texts(a) }
}

/// What the lists of `t` hold, at the bottom of them; None where it's no list.
fn in_lists(t: &DataType) -> Option<&DataType> { items(t).map(|f| in_lists(f.data_type()).unwrap_or(f.data_type())) }

/// Whether `e` casts to a list, `T[]`: the look of `as_deep`, which can't see types.
pub(crate) fn to_list(e: &Expr) -> bool {
    matches!(e, Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. }) if matches!(field.data_type(), DataType::List(_)))
}

/// Whether `e` casts to a list of texts, `text[]`.
fn to_texts(e: &Expr) -> bool {
    let text = |t: &DataType| matches!(t, DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8);
    matches!(e, Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. }) if in_lists(field.data_type()).is_some_and(text))
}

/// How many lists `t` is nested in, and the type at the bottom of them.
fn depth(t: &DataType) -> (usize, &DataType) {
    let (mut n, mut at) = (0, t);
    while let Some(f) = items(at) {
        (n, at) = (n + 1, f.data_type());
    }
    (n, at)
}

/// A cast to `T[]` of a list keeps the list's depth, as Postgres's `T[]` takes any number of dimensions: the cast's target is
/// its innermost item type nested as deep as the value is. A value whose innermost type is NULL says no depth, and any other
/// expression is handed back as it came.
pub(crate) fn as_deep(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let (value, to) = match &e {
        Expr::Cast(c) => (c.expr.as_ref(), c.field.data_type()),
        Expr::TryCast(c) => (c.expr.as_ref(), c.field.data_type()),
        _ => return Ok(Transformed::no(e)),
    };
    if !matches!(to, DataType::List(_)) {
        return Ok(Transformed::no(e));
    }
    let Ok(from) = value.get_type(schema) else { return Ok(Transformed::no(e)) };
    let (have, bottom) = depth(&from);
    let (_, item) = depth(to);
    if have == 0 || matches!(bottom, DataType::Null) {
        return Ok(Transformed::no(e));
    }
    let new = (0..have).fold(item.clone(), |t, _| DataType::new_list(t, true));
    if new == *to {
        return Ok(Transformed::no(e));
    }
    let retyped = |f: &FieldRef| -> FieldRef { Arc::new(f.as_ref().clone().with_data_type(new.clone())) };
    Ok(Transformed::yes(match e {
        Expr::Cast(c) => Expr::Cast(Cast::new_from_field(c.expr, retyped(&c.field))),
        Expr::TryCast(c) => Expr::TryCast(TryCast::new_from_field(c.expr, retyped(&c.field))),
        e => e,
    }))
}

/// Does `e` join the texts of what it is given (`x || y`, `concat(x, …)`, `array_to_string(list, ',')`, `string_agg(x, ',')`,
/// `format('%s', x)`), or quote one (`quote_literal(x)`)?
fn joins(e: &Expr) -> bool {
    match e {
        Expr::BinaryExpr(b) => b.op == Operator::StringConcat,
        Expr::ScalarFunction(f) => matches!(f.func.name(), "concat" | "concat_ws" | "spark_concat" | "array_to_string" | "format" | "quote_literal" | "quote_nullable"),
        Expr::AggregateFunction(f) => f.func.name() == "string_agg",
        _ => false,
    }
}

/// `e`, which `joins`, with each value of a type `leaf_written` says given as its `pondra_leaf_text`: `'at ' || ts`. An `||` of
/// no text is another operator (`list || ts` adds an element), and is left alone.
fn joined(mut e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let lists = matches!(&e, Expr::ScalarFunction(f) if f.func.name() == "array_to_string");
    // (`concat` and `concat_ws` write a boolean as Postgres does, `t` or `f`, and a list as `{1,2}`; `||` and a cast keep `true`
    // and `[1, 2]`. `concat` has lists of its own: `duck_lists`)
    let (concat, spaced) = match &e {
        Expr::ScalarFunction(f) => (matches!(f.func.name(), "concat" | "concat_ws"), f.func.name() == "concat_ws"),
        _ => (false, false),
    };
    let of_bytes = |e: &Expr| e.get_type(schema).is_ok_and(|t| crate::engine::bytes(&t) && !leaf_written(&t));
    // (`string_agg` of bytes joins bytes)
    if matches!(&e, Expr::AggregateFunction(f) if f.params.args.first().is_some_and(of_bytes)) {
        return Ok(Transformed::no(e));
    }
    // (Spark's `concat` of bytes and a text joins the text they hold, and a date has its years there: its own coercion)
    let spark = matches!(&e, Expr::ScalarFunction(f) if f.func.name() == "spark_concat");
    let said = |t: &DataType| if spark { leaf_written(t) && *t != DataType::Date32 } else { said(t) };
    let leaf = |e: &Expr| e.get_type(schema).is_ok_and(|t| said(&t) || lists && in_lists(&t).is_some_and(|t| said(t) || *t == DataType::Boolean));
    let mut any = false;
    let mut write = |e: &mut Expr| {
        if leaf(e) {
            *e = WHOLE[3].call(vec![std::mem::take(e)]);
            any = true;
        } else if concat && e.get_type(schema).is_ok_and(|t| t == DataType::Boolean || spaced && items(&t).is_some()) {
            // (`format`'s `%s` is the text Postgres writes, and it is NULL for a NULL: `nullif` keeps `concat_ws` from taking the NULL for an empty text)
            let text = crate::pg_functions::format_udf().call(vec![datafusion::logical_expr::lit("%s"), std::mem::take(e)]);
            *e = datafusion::functions::core::nullif().call(vec![text, datafusion::logical_expr::lit("")]);
            any = true;
        }
    };
    match &mut e {
        Expr::BinaryExpr(b) => {
            let text = |e: &Expr| e.get_type(schema).is_ok_and(|t| matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View));
            // (a quoted text beside bytes is bytes: `pg_bytea::beside`)
            let quoted = |e: &Expr, other: &Expr| matches!(e, Expr::Literal(..)) && of_bytes(other);
            match (text(&b.left), text(&b.right)) {
                (true, false) if !quoted(&b.left, &b.right) => write(&mut b.right),
                (false, true) if !quoted(&b.right, &b.left) => write(&mut b.left),
                _ => (),
            }
        }
        Expr::ScalarFunction(f) => f.args.iter_mut().for_each(write),
        // (`string_agg(DISTINCT x, ',' ORDER BY x)` orders by what it joins, which has to stay the one it is given)
        Expr::AggregateFunction(f) if !f.params.distinct || f.params.order_by.is_empty() => f.params.args.iter_mut().take(1).for_each(write),
        _ => (),
    }
    Ok(Transformed::new(e, any, datafusion::common::tree_node::TreeNodeRecursion::Continue))
}

/// A cast to text of a timestamp, a time, a float, an interval, a difference of timestamps or bytes as a cast of its
/// `pondra_leaf_text`; one of a jsonb, a uuid or a json is `plain_text`. (A uuid compares as its text: where a plan `compares`,
/// in a WHERE or a join, its cast is simplified away, and the files' pages are passed over by it as by the uuid.)
fn leafed(e: Expr, schema: &DFSchema, compares: bool) -> Result<Transformed<Expr>> {
    if joins(&e) {
        return joined(e, schema);
    }
    let value = match &e {
        Expr::Cast(c) if to_text(&e) || to_texts(&e) => c.expr.as_ref(),
        Expr::TryCast(c) if to_text(&e) || to_texts(&e) => c.expr.as_ref(),
        _ => return Ok(Transformed::no(e)),
    };
    // (a list's items are written as they are alone, bytes too: every other leaf's text the cast itself knows)
    if to_texts(&e) {
        let bytes = value.get_type(schema).is_ok_and(|t| in_lists(&t).is_some_and(|t| crate::engine::bytes(t) && !leaf_written(t)));
        return Ok(if bytes { Transformed::yes(recast(e, |v| WHOLE[3].call(vec![v]))) } else { Transformed::no(e) });
    }
    let of = value.to_field(schema).map(|(_, f)| f);
    if !of.as_ref().is_ok_and(|f| said(f.data_type())) {
        return Ok(if of.is_ok_and(|f| crate::jsonb_order::is(&f) || !compares && crate::column_types::of(&f).is_some()) { plain_text(e) } else { Transformed::no(e) });
    }
    Ok(Transformed::yes(recast(e, |v| WHOLE[3].call(vec![v]))))
}

/// A cast to text of a jsonb, as text and no more: `doc::text` sorts and compares as text, and `id::text` of a uuid goes to a
/// client as one. DataFusion hands a cast's column
/// the marks of what it casts, unless the cast's own field says otherwise, as a field with a name does.
fn plain_text(e: Expr) -> Transformed<Expr> {
    let named = |f: FieldRef| Arc::new(f.as_ref().clone().with_name("text"));
    match e {
        Expr::Cast(c) if c.field.name().is_empty() => Transformed::yes(Expr::Cast(Cast::new_from_field(c.expr, named(c.field)))),
        Expr::TryCast(c) if c.field.name().is_empty() => Transformed::yes(Expr::TryCast(TryCast::new_from_field(c.expr, named(c.field)))),
        e => Transformed::no(e),
    }
}

/// `e`, a cast or a TRY_CAST, as the same cast of `f` of its value.
pub(crate) fn recast(e: Expr, f: impl FnOnce(Expr) -> Expr) -> Expr {
    match e {
        Expr::Cast(c) => Expr::Cast(Cast::new_from_field(Box::new(f(*c.expr)), c.field)),
        Expr::TryCast(c) => Expr::TryCast(TryCast::new_from_field(Box::new(f(*c.expr)), c.field)),
        e => e,
    }
}

/// Is `e` a cast to a BOOLEAN?
fn to_boolean(e: &Expr) -> bool {
    matches!(e, Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. }) if *field.data_type() == DataType::Boolean)
}

/// A number cast to a BOOLEAN as `number <> 0`, what the cast says. DataFusion prunes by any cast as if it kept the order of
/// its values: a file whose numbers go from -19 to 20 went from true to true, and `CAST(i AS BOOLEAN) IS FALSE` skipped
/// the file with its 0. (A CASE is no column to prune by, and DataFusion turns one compared with a number into ANDs, which
/// work out a WHEN on the rows an earlier one took: a MERGE's `WHEN NOT MATCHED AND 10 / s.d > 1`.)
fn truth(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let number = match &e {
        Expr::Cast(Cast { expr, .. }) | Expr::TryCast(TryCast { expr, .. }) if to_boolean(&e) && !crate::optimize::any_in(expr, &mut |e| matches!(e, Expr::Case(_))) => expr.get_type(schema).ok().filter(DataType::is_numeric),
        _ => None,
    };
    let Some(number) = number else { return Ok(Transformed::no(e)) };
    let zero = Expr::Literal(ScalarValue::new_zero(&number)?, None);
    Ok(Transformed::yes(match e {
        Expr::Cast(Cast { expr, .. }) | Expr::TryCast(TryCast { expr, .. }) => expr.not_eq(zero),
        e => e,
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

/// The integer type `e` casts to, if it is a cast to one.
fn to_integer(e: &Expr) -> Option<&DataType> {
    match e {
        Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. }) => Some(field.data_type()).filter(|t| t.is_integer()),
        _ => None,
    }
}

/// Whether no value of type `from` is one of type `to`, as in Postgres and DuckDB: between a number and a DATE, a TIME or a
/// timestamp, and from a number to bytes. Arrow's cast takes the count its own storage holds (7 is the date 1970-01-08, or 7
/// microseconds of 1970), which no query means, and a TIME column took a count no TIME has (-5), which no query could read again.
pub(crate) fn apart(from: &DataType, to: &DataType) -> bool {
    let moment = |t: &DataType| matches!(t, DataType::Date32 | DataType::Date64 | DataType::Time32(_) | DataType::Time64(_) | DataType::Timestamp(..));
    (from.is_numeric() && (moment(to) || crate::engine::bytes(to))) || (moment(from) && to.is_numeric())
}

/// What to write in place of a cast between types that are `apart`.
pub(crate) fn instead(from: &DataType, to: &DataType) -> &'static str {
    match to {
        _ if !from.is_numeric() => "extract(epoch FROM x) gives its seconds, and a DATE minus a DATE the days",
        DataType::Date32 | DataType::Date64 => "write DATE '1970-01-01' + n for a count of days",
        DataType::Time32(_) | DataType::Time64(_) => "write make_time(hours, minutes, seconds)",
        DataType::Timestamp(..) => "to_timestamp(n) reads a count of seconds, epoch_ms(n) one of milliseconds",
        _ => "write it as text first: x::text::bytea",
    }
}

/// A cast between types that are `apart` is refused as Postgres refuses it, one that coercion adds too (`ts > 5`).
/// `arrow_cast` is Arrow's own and takes the count.
fn taken(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    if let Expr::Cast(Cast { expr, field }) | Expr::TryCast(TryCast { expr, field }) = &e {
        let to = field.data_type();
        // (`day + 7`, planned as the sum of two whole numbers: the planner's own casts, whose field it names `days`)
        if let Some(from) = expr.get_type(schema).ok().filter(|from| field.name() != "days" && apart(from, to)) {
            return Err(crate::codes::refused("42846", format!("cannot cast type {} to {}: {}", crate::type_names::name(&from), crate::type_names::name(to), instead(&from, to))));
        }
    }
    Ok(Transformed::no(e))
}

/// Is `e` a cast to a float or to bytes: what `taken` looks at beside the casts the rule's other steps read.
fn to_float_or_bytes(e: &Expr) -> bool {
    matches!(e, Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. }) if field.data_type().is_floating() || crate::engine::bytes(field.data_type()))
}

/// Is `e` a call `arrow_cast(x, 'Int64')`?
fn is_arrow_cast(e: &Expr) -> bool { matches!(e, Expr::ScalarFunction(f) if f.func.name() == "arrow_cast") }

/// `arrow_cast(x, 'Int64')` as the cast it stands for (Pondra writes one for a bound value, and for a value an INSERT gives a
/// DOUBLE or a DECIMAL column), so that it reads its value as any cast does. A type that isn't one is its own to refuse, and one
/// that no cast takes its value to (`apart`) stays the call, which takes the count Arrow holds (but for a DECIMAL: that one is an
/// INSERT's, and refused as a query's cast is).
fn called(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    Ok(match e {
        Expr::ScalarFunction(mut f) if f.func.name() == "arrow_cast" && f.args.len() == 2 => {
            let said = if let Expr::Literal(t, _) = &f.args[1] { t.try_as_str().flatten().and_then(|t| t.parse::<DataType>().ok()) } else { None };
            match said {
                Some(t) if f.args[0].get_type(schema).is_ok_and(|from| !t.is_decimal() && apart(&from, &t)) => Transformed::no(Expr::ScalarFunction(f)),
                Some(t) => Transformed::yes(Expr::Cast(Cast::new(Box::new(f.args.swap_remove(0)), t))),
                None => Transformed::no(Expr::ScalarFunction(f)),
            }
        }
        e => Transformed::no(e),
    })
}

/// Is `e` a call `cast_to_type(x, y)`, or `try_cast_to_type(x, y)`?
fn is_cast_to_type(e: &Expr) -> bool { matches!(e, Expr::ScalarFunction(f) if f.args.len() == 2 && matches!(f.func.name(), "cast_to_type" | "try_cast_to_type")) }

/// `cast_to_type(x, y)`, `x` as `y`'s type, as the cast it stands for, so that it rounds and reads its value as any cast does
/// (DuckDB's too: `cast_to_type(1.5::DOUBLE, 5)` is 2). The simplifier would make it one past the rules that say how a cast does.
fn typed(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let Expr::ScalarFunction(mut f) = e else { return Ok(Transformed::no(e)) };
    let tries = f.func.name() == "try_cast_to_type";
    if f.args.len() != 2 || !(tries || f.func.name() == "cast_to_type") {
        return Ok(Transformed::no(Expr::ScalarFunction(f)));
    }
    let (t, x) = (f.args[1].get_type(schema)?, Box::new(f.args.swap_remove(0)));
    Ok(Transformed::yes(if tries { Expr::TryCast(TryCast::new(x, t)) } else { Expr::Cast(Cast::new(x, t)) }))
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
/// An interval's, which coercion casts (`i || ' ago'`), as a cast of its `pondra_leaf_text`: Arrow writes `5.000000000 secs`.
fn listed(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let value = match &e {
        Expr::Cast(c) if to_text(&e) => c.expr.as_ref(),
        Expr::TryCast(c) if to_text(&e) => c.expr.as_ref(),
        _ => return Ok(Transformed::no(e)),
    };
    let text = match value.get_type(schema) {
        Ok(t) if nested(&t) => &WHOLE[2],
        Ok(t) if interval(&t) => &WHOLE[3],
        _ => return Ok(Transformed::no(e)),
    };
    Ok(Transformed::yes(recast(e, |v| text.call(vec![v]))))
}

/// Is `e` a call of one of these functions: a value already cut, as `spark_sql('…')`'s casts arrive. Its
/// fraction is gone, so its cast gets no second call.
fn already_cut(e: &Expr) -> bool {
    matches!(e, Expr::ScalarFunction(f) if matches!(f.func.name(), "pondra_whole" | "pondra_truncate"))
}

/// A cast to an integer of a value with a fraction, as a cast of that value rounded. A value whose type isn't known yet (a
/// parameter) is left as it is.
fn rounded(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let value = match &e {
        Expr::Cast(Cast { expr, .. }) | Expr::TryCast(TryCast { expr, .. }) if to_integer(&e).is_some() => expr.as_ref(),
        _ => return Ok(Transformed::no(e)),
    };
    if already_cut(value) || !value.get_type(schema).is_ok_and(|v| fractional(&v)) {
        return Ok(Transformed::no(e));
    }
    Ok(Transformed::yes(recast(e, |v| WHOLE[0].call(vec![v]))))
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
    let s = &*crate::stamp_text::zoned(s)?;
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
pub fn zoned(c: &ArrayRef, from: &Field, to: &DataType) -> Option<anyhow::Result<ArrayRef>> {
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

/// Does a cast from `from` to `to` hold every value it is given, so it fails on none: an integer to a wider one (or a signed
/// one wider than an unsigned), to a float64 or to a decimal with room for its digits; a float to a float64; a decimal
/// to one with as many digits before the point and after; text to text with longer offsets; a dictionary to its values.
pub(crate) fn widens(from: &DataType, to: &DataType) -> bool {
    use DataType::*;
    // (an integer: signed, its bytes, its decimal digits)
    let int = |t: &DataType| match t {
        Int8 => Some((true, 1u8, 3i16)),
        Int16 => Some((true, 2, 5)),
        Int32 => Some((true, 4, 10)),
        Int64 => Some((true, 8, 19)),
        UInt8 => Some((false, 1, 3)),
        UInt16 => Some((false, 2, 5)),
        UInt32 => Some((false, 4, 10)),
        UInt64 => Some((false, 8, 20)),
        _ => None,
    };
    let decimal = |t: &DataType| match t {
        Decimal128(p, s) | Decimal256(p, s) => Some((*p as i16, *s as i16)),
        _ => None,
    };
    if from == to || from == &Null {
        return true;
    }
    match (from, to) {
        (Dictionary(_, values), to) => values.as_ref() == to,
        (Float16 | Float32, Float64) => true,
        (Utf8, LargeUtf8 | Utf8View) | (LargeUtf8 | Utf8View, LargeUtf8 | Utf8View) => true,
        (Date32, Date64) => true,
        _ => match (int(from), int(to), decimal(from), decimal(to)) {
            (Some((fs, fb, _)), Some((ts, tb, _)), ..) => (fs == ts && tb >= fb) || (!fs && ts && tb > fb),
            (Some(_), None, _, None) => to == &Float64,
            (Some((_, _, digits)), _, _, Some((p, s))) => p - s >= digits,
            (None, _, Some((p1, s1)), Some((p2, s2))) => s2 >= s1 && p2 - s2 >= p1 - s1,
            _ => false,
        },
    }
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
    fn a_floats_exponent_is_both_databases() {
        for (arrow, want) in [("1e20", "1e+20"), ("1e-7", "1e-07"), ("0.00001", "1e-05"), ("-0.0000125", "-1.25e-05"), ("0.0000990", "9.90e-05"), ("0.0001", "0.0001"), ("0.0", "0.0"), ("0.00000", "0.00000"), ("12.5", "12.5"), ("inf", "inf")] {
            assert_eq!(exponent(arrow.into()), want, "{arrow}");
        }
    }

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
        assert!(refusal(&big, &DataType::Int8).1.contains("value 300 is out of range for type tinyint"));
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
        for (text, t, name) in [("1e400", DataType::Float64, "double precision"), (" 1e-400", DataType::Float64, "double precision"), ("-1e40", DataType::Float32, "real")] {
            let past: ArrayRef = Arc::new(StringArray::from(vec![Some("0"), None, Some("-inf"), Some(text)]));
            assert_eq!(refusal(&past, &t), ("22003", format!("\"{}\" is out of range for type {name}", text.trim())));
            assert_eq!(into(&past.slice(0, 3), &t).unwrap().null_count(), 1, "a zero, a NULL and an infinity are what they say");
        }
        // (a number is refused as a text is, and a DOUBLE holds it)
        for (text, t) in [(format!("9{}", "0".repeat(38)), DataType::Decimal256(76, 0)), (format!("0.{}1", "0".repeat(49)), DataType::Decimal256(76, 50)), ("1e300".to_string(), DataType::Float64)] {
            let past = cast(&(Arc::new(StringArray::from(vec!["0", text.as_str()])) as ArrayRef), &t).unwrap();
            assert_eq!(refusal(&past, &DataType::Float32), ("22003", format!("\"{text}\" is out of range for type real")));
            assert!(into(&past, &DataType::Float64).is_ok());
        }
        let held: ArrayRef = Arc::new(Float64Array::from(vec![Some(-0.0), None, Some(f64::NEG_INFINITY), Some(f64::NAN), Some(1e-45)]));
        assert_eq!(into(&held, &DataType::Float32).unwrap().null_count(), 1, "an infinity stays one, and the least REAL is one");
        let word: ArrayRef = Arc::new(StringArray::from(vec![Some("abc")]));
        assert_eq!(refusal(&word, &DataType::Decimal128(3, 1)), ("22P02", "invalid input syntax for type numeric: \"abc\"".to_string()));
        assert_eq!(refusal(&word, &DataType::Date32), ("22P02", "invalid input syntax for type date: \"abc\"".to_string()));
        let at = DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Microsecond, None);
        assert_eq!(refusal(&word, &at), ("22P02", "invalid input syntax for type timestamp: \"abc\"".to_string()));
        assert_eq!(refusal(&word, &DataType::Int8), ("22P02", format!("invalid input syntax for type tinyint: \"{}\"", word.as_string::<i32>().value(0))), "a type of DuckDB's");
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
        assert!(refusal(&int, &DataType::UInt8).1.contains("value 99999999999 is out of range for type utinyint"));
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
        assert_eq!(words("can't parse the string value abc to decimal"), Some(("22P02", "invalid input syntax for type numeric: \"abc\"".to_string())));
        assert_eq!(words("parse decimal overflow (99999999999999999999999999999999999999999)"), Some(("22003", "numeric field overflow".to_string())));
        assert_eq!(words(r#"failed to parse "abc" as Float64"#), Some(("22P02", "invalid input syntax for type double precision: \"abc\"".to_string())), "a JSON number that is text");
    }

    /// The column and the text of the value a CSV reader refused, from its error: a value may span lines.
    #[test]
    fn the_cell_a_csv_reader_refused_is_its_column_and_text() {
        let reader = |v: &str| format!("Arrow error: Parser error: Error while parsing value '{v}' as type 'Int32' for column 1 at line 9999. Row data: '[7,{v}]'");
        assert_eq!(refused_cell(&reader("2.5"), &[]), Some((vec![1], "2.5".to_string())));
        assert_eq!(refused_cell(&reader("a\nb"), &[]), Some((vec![1], "a\nb".to_string())));
        assert_eq!(refused_cell(&reader("2.5"), &[0, 2]), Some((vec![1], "2.5".to_string())), "a column's cell names its own column");
        assert_eq!(refused_cell("can't parse the string value abc to decimal", &[0, 2]), Some((vec![0, 2], "abc".to_string())), "a decimal's text names its file's decimal columns");
        assert_eq!(refused_cell("parse decimal overflow (99999999999999999999)", &[1]), Some((vec![1], "99999999999999999999".to_string())));
        assert_eq!(refused_cell("Division by zero", &[]), None);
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
        let typed = "SELECT cast_to_type(1.5::DOUBLE, 5), cast_to_type(2.5::DOUBLE, 5), try_cast_to_type('x', 5)";
        for (ctx, sql, want) in [(&plain, pondra, ["3", "-3", "3"]), (&spark, pondra, ["3", "-3", "3"]), (&plain, cut, ["2", "-2", "2"]), (&plain, typed, ["2", "2", ""])] {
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
            ("SELECT cast_to_type(TIMESTAMP '2024-01-02 03:04:05.120', 'x')", "2024-01-02 03:04:05.12"),
            ("SELECT CAST(TIME '03:04:05.5' AS VARCHAR)", "03:04:05.5"),
            ("SELECT CAST(CAST('2024-01-02 03:04:05.5+00' AS TIMESTAMPTZ) AS VARCHAR)", "2024-01-02 03:04:05.5+00"),
            ("SELECT CAST(arrow_cast(CAST('2024-01-02 03:04:05.5+00' AS TIMESTAMPTZ), 'Timestamp(Microsecond, Some(\"+05:30\"))') AS VARCHAR)", "2024-01-02 08:34:05.5+05:30"), // (the instant at +00, written at +05:30)
            ("SELECT CAST(arrow_cast(CAST('2024-01-02 03:04:05.5+00' AS TIMESTAMPTZ), 'Timestamp(Microsecond, Some(\"America/New_York\"))') AS VARCHAR)", "2024-01-01 22:04:05.5-05"), // (the instant at +00, written in New York: a named zone's offset)
            ("SELECT TRY_CAST(TIMESTAMP '2024-01-02 03:04:05.5' AS VARCHAR)", "2024-01-02 03:04:05.5"),
            ("SELECT CAST(CAST(NULL AS TIMESTAMP) AS VARCHAR)", "NULL"),
            ("SELECT CAST(DATE '2024-01-02' AS VARCHAR)", "2024-01-02"),
            ("SELECT [CAST('2024-01-02 03:04:05+00' AS TIMESTAMPTZ)]::text", "['2024-01-02 03:04:05+00']"),
            ("SELECT 'x' || TIMESTAMP '2024-01-02 03:04:05.5'", "x2024-01-02 03:04:05.5"),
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
        ] {
            let batches = ctx.sql(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}")).collect().await.unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert_eq!(array_value_to_string(batches[0].column(0), 0).unwrap(), text, "{sql}");
        }
    }

    /// A time's text with no seconds is one, a column's as a literal's; and a list's items are read as lone texts are, under a
    /// cast and a TRY_CAST (Postgres 16.15's answers).
    #[tokio::test]
    async fn a_times_text_is_read_the_same_in_a_column_and_a_list() {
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
        use datafusion::common::{pruning::PrunableStatistics, stats::Precision, tree_node::{TreeNode, TreeNodeRecursion}, ColumnStatistics, Statistics};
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
        assert_eq!(text.matches("pondra_narrowed").count(), 1, "{text}");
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

    /// A cast to `T[]` of a value that is a list of the depth it has: the target's type is the one `as_deep` gives, or
    /// the one it was written as where it leaves the cast be.
    #[test]
    fn a_cast_to_a_list_keeps_the_depth_of_what_it_casts() {
        use datafusion::arrow::datatypes::Schema;
        use datafusion::logical_expr::col;
        let text = || DataType::new_list(DataType::Utf8, true);
        let cases = [
            (DataType::new_list(text(), true), text(), DataType::new_list(text(), true)),
            (DataType::new_list(DataType::Int64, true), DataType::new_list(DataType::new_list(DataType::Int32, true), true), DataType::new_list(DataType::Int32, true)),
            (DataType::new_list(text(), true), DataType::new_list(DataType::Int64, true), DataType::new_list(DataType::new_list(DataType::Int64, true), true)),
            (DataType::new_list(DataType::new_list(text(), true), true), text(), DataType::new_list(DataType::new_list(text(), true), true)),
            (DataType::LargeList(Arc::new(Field::new("item", text(), true))), text(), DataType::new_list(DataType::new_list(DataType::Utf8, true), true)),
            (DataType::new_list(DataType::Null, true), DataType::new_list(DataType::new_list(DataType::Int32, true), true), DataType::new_list(DataType::new_list(DataType::Int32, true), true)),
            (text(), text(), text()),
            (DataType::new_list(DataType::new_list(text(), true), true), DataType::new_list(DataType::new_list(text(), true), true), DataType::new_list(DataType::new_list(text(), true), true)),
            (DataType::Utf8, text(), text()),
        ];
        for (from, to, wanted) in cases {
            let schema = DFSchema::try_from(Schema::new(vec![Field::new("v", from.clone(), true)])).unwrap();
            for e in [Expr::Cast(Cast::new(Box::new(col("v")), to.clone())), Expr::TryCast(TryCast::new(Box::new(col("v")), to.clone()))] {
                let got = as_deep(e, &schema).unwrap().data;
                let (Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. })) = &got else { panic!("{from} to {to}") };
                assert_eq!(field.data_type(), &wanted, "{from} cast to {to}");
            }
        }
    }
}
