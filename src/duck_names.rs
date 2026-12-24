//! DuckDB's scalar functions under DuckDB's names, for what DataFusion has under others or not at all: `binom`,
//! `equi_width_bins`, `try_strptime` and `duck_strptime` (a format that leaves parts out is filled, as DuckDB fills it),
//! `pondra_printf` (`printf`), and the grapheme functions (`length_grapheme`, `left_grapheme`, `right_grapheme`, `substring_grapheme`). A NULL in
//! gives a NULL out. The names that are rewrites of Pondra's SQL are `dialect_fns::call`'s.
use crate::codes::{coded, for_datafusion};
use crate::moment_format::{Format, Formats};
use chrono::format::{parse, Item, Parsed, StrftimeItems};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Int64Array, ListArray, StringArray, TimestampMicrosecondArray};
#[cfg(feature = "spark")]
use {datafusion::arrow::array::BooleanArray, datafusion::arrow::buffer::NullBuffer, datafusion::arrow::compute::cast, datafusion::common::ScalarValue, std::sync::LazyLock};
use datafusion::arrow::datatypes::{DataType, Date32Type, Field, Float64Type, Int64Type, TimeUnit, TimestampMicrosecondType};
use datafusion::common::{internal_err, plan_err, DataFusionError, Result};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::prelude::SessionContext;
use pondra_base::columnar;
use std::sync::Arc;
use unicode_segmentation::UnicodeSegmentation;

/// The functions of this module, in a session.
pub fn register(ctx: &SessionContext) {
    ctx.register_udf(ScalarUDF::new_from_impl(Binom(Signature::any(2, Volatility::Immutable))));
    ctx.register_udf(ScalarUDF::new_from_impl(Bins(Signature::any(4, Volatility::Immutable))));
    for lenient in [false, true] {
        ctx.register_udf(ScalarUDF::new_from_impl(Strptime { lenient, signature: Signature::string(2, Volatility::Immutable) }));
    }
    for name in ["length_grapheme", "left_grapheme", "right_grapheme", "substring_grapheme"] {
        ctx.register_udf(ScalarUDF::new_from_impl(Grapheme { name, signature: Signature::variadic_any(Volatility::Immutable) }));
    }
    #[cfg(feature = "spark")]
    ctx.register_udf(ScalarUDF::new_from_impl(Printf(Signature::variadic_any(Volatility::Immutable))));
}

/// DuckDB's `printf(format, x, …)`: Spark's `format_string` (`friendly` gives it this name), but NULL where any argument is, and with the
/// text a cast writes of a value that is neither a number nor a text: Spark writes the number a DATE is held as (`19727`). A
/// DECIMAL's `%s` is its text too, where Spark's function forgets its point.
#[cfg(feature = "spark")]
#[derive(Debug, PartialEq, Eq, Hash)]
struct Printf(Signature);

#[cfg(feature = "spark")]
impl ScalarUDFImpl for Printf {
    fn name(&self) -> &str { "pondra_printf" }
    fn signature(&self) -> &Signature { &self.0 }
    /// The format's type. (Spark's says it only with whether its answer may be NULL, and this one's may.)
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        match types.first() {
            Some(DataType::Null) => Ok(DataType::Utf8),
            Some(t) if crate::leaves::is_text(t) => Ok(t.clone()),
            _ => Err(refused("42883", "printf takes a format, a text, and the values it names: printf('%s is %d', name, n)")),
        }
    }
    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let mut nulls = None;
        let mut formats: Option<ArrayRef> = None;
        for (at, arg) in args.args.iter_mut().enumerate() {
            let column = match arg {
                ColumnarValue::Array(a) => a.clone(),
                ColumnarValue::Scalar(v) if v.is_null() => return Ok(ColumnarValue::Scalar(ScalarValue::try_from(args.return_field.data_type())?)),
                ColumnarValue::Scalar(v) => v.to_array()?,
            };
            if matches!(arg, ColumnarValue::Array(_)) {
                nulls = NullBuffer::union(nulls.as_ref(), column.logical_nulls().as_ref());
            }
            let Some(formats) = &formats else {
                formats = Some(cast(&column, &DataType::Utf8)?);
                continue;
            };
            let t = column.data_type();
            if t.is_decimal() && !spelled(formats, at)? || t.is_numeric() && !t.is_decimal() || crate::leaves::is_text(t) || *t == DataType::Boolean {
                continue;
            }
            let text = crate::casts::texts(&column)?;
            args.arg_fields[at] = Arc::new(Field::new("text", text.data_type().clone(), true));
            *arg = match arg {
                ColumnarValue::Array(_) => ColumnarValue::Array(text),
                ColumnarValue::Scalar(_) => ColumnarValue::Scalar(ScalarValue::try_from_array(&text, 0)?),
            };
        }
        match datafusion_spark::function::string::format_string().invoke_with_args(args)? {
            ColumnarValue::Array(a) => Ok(ColumnarValue::Array(match nulls {
                Some(n) => datafusion::arrow::compute::nullif(&a, &BooleanArray::new(!n.inner(), None))?,
                None => a,
            })),
            answer => Ok(answer),
        }
    }
}

/// Whether `formats` write argument `at` as a text, `%s`. One that some of them write so and some as a number is refused: it is
/// handed on as one or the other.
#[cfg(feature = "spark")]
fn spelled(formats: &ArrayRef, at: usize) -> Result<bool> {
    static CODES: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r"%(?:(\d+)\$|<)?[-#+ 0,(]*\d*(?:\.\d+)?([A-Za-z%])").expect("a pattern"));
    let (mut text, mut number) = (false, false);
    for format in formats.as_string::<i32>().iter().flatten() {
        let (mut next, mut of) = (0, 0);
        for code in CODES.captures_iter(format).filter(|c| !matches!(&c[2], "%" | "n")) {
            of = match code.get(1) {
                Some(n) => n.as_str().parse().unwrap_or(0),
                None if code[0].starts_with("%<") => of, // (the one before again)
                None => {
                    next += 1;
                    next
                }
            };
            if of == at {
                *(if matches!(&code[2], "s" | "S") { &mut text } else { &mut number }) = true;
            }
        }
    }
    match text && number {
        true => Err(refused("0A000", "printf writes a DECIMAL as a text (%s) or as a number, not both in one query: cast it, x::text")),
        false => Ok(text),
    }
}

fn refused(code: &'static str, why: impl Into<String>) -> DataFusionError { for_datafusion(coded(code, why)) }

/// Each argument as a column of the call's rows, cast to `to`.
fn columns(args: &ScalarFunctionArgs, to: &DataType) -> Result<Vec<ArrayRef>> {
    args.args.iter().map(|a| a.cast_to(to, None)?.into_array(args.number_rows)).collect()
}

/// `binom(n, k)`: n choose k, a BIGINT (DuckDB's is a HUGEINT: an answer past a BIGINT is refused, 22003, as is a negative
/// n or k).
#[derive(Debug, PartialEq, Eq, Hash)]
struct Binom(Signature);

impl ScalarUDFImpl for Binom {
    fn name(&self) -> &str { "binom" }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::Int64) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        columnar::answered(args, |args| {
            let cols = columns(&args, &DataType::Int64)?;
            let (n, k) = (cols[0].as_primitive::<Int64Type>(), cols[1].as_primitive::<Int64Type>());
            let rows = n.iter().zip(k.iter()).map(|(n, k)| match (n, k) {
                (Some(n), Some(k)) => choose(n, k).map(Some),
                _ => Ok(None),
            }).collect::<Result<Vec<Option<i64>>>>()?;
            Ok(Arc::new(Int64Array::from(rows)))
        })
    }
}

/// n choose k, exactly: each step's product divides evenly, so the running answer is always a whole number.
fn choose(n: i64, k: i64) -> Result<i64> {
    if n < 0 || k < 0 {
        return Err(refused("22003", "binom with negative input is undefined"));
    }
    if k > n {
        return Ok(0);
    }
    let (n, k) = (n as u128, k as u128);
    let k = k.min(n - k);
    let mut r: u128 = 1;
    for i in 1..=k {
        r = r * (n - k + i) / i;
        if r > i64::MAX as u128 {
            return Err(refused("22003", "binom's answer is past a BIGINT"));
        }
    }
    Ok(r as i64)
}

/// `equi_width_bins(min, max, n, nice)`: the upper bounds of `n` bins from `min` to `max`, as DuckDB has them. Even bins are
/// `n` steps of `(max - min) / n`, the last at `max`. `nice` steps by a round width (1, 2 or 5 times a power of ten, the
/// step Heckbert's axis labels take for the even width) and bounds at the multiples of it above `min`, up to the first at
/// or past `max`. A list of INTEGERs when `min` and `max` are whole, where each bound is cut to its whole part and a bound
/// the same as the one before is dropped (`[0, 0, 1]` is `[0, 1]`), of the wider of their types; otherwise a list of DOUBLEs.
/// DuckDB's limits: at most 1000000 bins, a max no less than the min. Bounds that are DATEs or TIMESTAMPs (without a zone)
/// give a list of DATEs (two DATEs, each bound cut to its day) or of TIMESTAMPs (in whole microseconds), and `nice` is
/// refused for them.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Bins(Signature);

/// A DATE or a TIMESTAMP without a zone: a bound `equi_width_bins` takes as a moment in time.
fn moment(t: &DataType) -> bool { matches!(t, DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, None)) }

impl ScalarUDFImpl for Bins {
    fn name(&self) -> &str { "equi_width_bins" }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        let item = match args {
            [lo, hi, _, _] if [lo, hi].iter().any(|t| matches!(t, DataType::Timestamp(_, Some(_)))) => {
                return Err(refused("42804", "equi_width_bins takes numbers, dates or timestamps without a zone"));
            }
            [lo, hi, _, _] if lo.is_integer() && hi.is_integer() => if lo.primitive_width() >= hi.primitive_width() { lo.clone() } else { hi.clone() },
            [lo, hi, _, _] if [lo, hi].iter().any(|t| moment(t)) => {
                if ![lo, hi].iter().all(|t| moment(t) || t.is_null()) {
                    return plan_err!("equi_width_bins takes two DATEs or TIMESTAMPs, or a DATE and a TIMESTAMP, not a date or timestamp and a number");
                }
                match [lo, hi].iter().all(|t| matches!(t, DataType::Date32 | DataType::Date64) || t.is_null()) {
                    true => DataType::Date32,
                    false => DataType::Timestamp(TimeUnit::Microsecond, None),
                }
            }
            [_, _, _, _] => DataType::Float64,
            _ => return plan_err!("equi_width_bins takes a min, a max, a bin count and nice"),
        };
        Ok(DataType::List(Arc::new(Field::new_list_field(item, true))))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if let DataType::List(item) = args.return_field.data_type() {
            if moment(item.data_type()) {
                let dates = item.data_type() == &DataType::Date32;
                return columnar::answered(args, |args| moment_bins(&args, dates));
            }
        }
        columnar::answered(args, |args| {
            let cols = columns(&args, &DataType::Float64)?;
            let (lo, hi, n, nice) = (cols[0].as_primitive::<Float64Type>(), cols[1].as_primitive::<Float64Type>(), cols[2].as_primitive::<Float64Type>(), cols[3].as_primitive::<Float64Type>());
            let rows = lo.iter().zip(hi.iter()).zip(n.iter()).zip(nice.iter()).map(|(((lo, hi), n), nice)| match (lo, hi, n, nice) {
                (Some(lo), Some(hi), Some(n), Some(nice)) => bins(lo, hi, n as i64, nice != 0.0).map(Some),
                _ => Ok(None),
            }).collect::<Result<Vec<Option<Vec<f64>>>>>()?;
            let out: ArrayRef = match args.return_field.data_type() {
                DataType::List(f) if f.data_type().is_integer() => {
                    let lists = rows.into_iter().map(|r| r.map(|v| {
                        let mut whole: Vec<i64> = v.into_iter().map(|x| x as i64).collect();
                        whole.dedup();
                        whole.into_iter().map(Some).collect::<Vec<_>>()
                    }));
                    let wide: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(lists));
                    datafusion::arrow::compute::cast(&wide, args.return_field.data_type())?
                }
                _ => {
                    let lists = rows.into_iter().map(|r| r.map(|v| v.into_iter().map(Some).collect::<Vec<_>>()));
                    Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>(lists))
                }
            };
            Ok(out)
        })
    }
}

/// `equi_width_bins` over DATEs (`dates`, each bound cut to its day) or TIMESTAMPs (see `bins_micros`), a list of them.
fn moment_bins(args: &ScalarFunctionArgs, dates: bool) -> Result<ArrayRef> {
    let n = args.number_rows;
    let micros = DataType::Timestamp(TimeUnit::Microsecond, None);
    let lo = args.args[0].cast_to(&micros, None)?.into_array(n)?;
    let hi = args.args[1].cast_to(&micros, None)?.into_array(n)?;
    let count = args.args[2].cast_to(&DataType::Float64, None)?.into_array(n)?;
    let nice = args.args[3].cast_to(&DataType::Float64, None)?.into_array(n)?;
    let (lo, hi) = (lo.as_primitive::<TimestampMicrosecondType>(), hi.as_primitive::<TimestampMicrosecondType>());
    let (count, nice) = (count.as_primitive::<Float64Type>(), nice.as_primitive::<Float64Type>());
    let rows = (0..n)
        .map(|i| match lo.is_null(i) || hi.is_null(i) || count.is_null(i) || nice.is_null(i) {
            true => Ok(None),
            false => bins_micros(lo.value(i), hi.value(i), count.value(i) as i64, nice.value(i) != 0.0).map(Some),
        })
        .collect::<Result<Vec<Option<Vec<i64>>>>>()?;
    let out: ArrayRef = match dates {
        true => {
            let day = 86_400_000_000i64;
            let lists = rows.into_iter().map(|r| r.map(|v| v.into_iter().map(|us| Some(us.div_euclid(day) as i32)).collect::<Vec<_>>()));
            Arc::new(ListArray::from_iter_primitive::<Date32Type, _, _>(lists))
        }
        false => {
            let lists = rows.into_iter().map(|r| r.map(|v| v.into_iter().map(Some).collect::<Vec<_>>()));
            Arc::new(ListArray::from_iter_primitive::<TimestampMicrosecondType, _, _>(lists))
        }
    };
    Ok(out)
}

/// The upper bounds of `n` bins from `lo` to `hi`, in microseconds: the k-th is `lo + (hi - lo) * k / n` in whole
/// microseconds (cut toward zero), the last exactly `hi`. A span of none is one bin at `hi`, as for numbers. `nice` is
/// refused: DuckDB rounds calendar bounds in a way Pondra doesn't.
fn bins_micros(lo: i64, hi: i64, n: i64, nice: bool) -> Result<Vec<i64>> {
    if n <= 0 {
        return Err(refused("22023", "Invalid input for bin function - there must be > 0 bins"));
    }
    if n > 1_000_000 {
        return Err(refused("22023", "Invalid input for bin function - max bin count of 1000000 exceeded"));
    }
    if hi < lo {
        return Err(refused("22023", "Invalid input for bin function - max value is smaller than min value"));
    }
    if nice {
        return Err(refused("0A000", "equi_width_bins(…, true) over dates or timestamps rounds the bounds as DuckDB does, which Pondra doesn't: pass false for even bins"));
    }
    if lo == hi {
        return Ok(vec![hi]);
    }
    let (lo, hi, n) = (lo as i128, hi as i128, n as i128);
    Ok((1..=n).map(|k| if k == n { hi as i64 } else { (lo + (hi - lo) * k / n) as i64 }).collect())
}

/// The upper bounds of `n` bins from `lo` to `hi` (see `Bins`).
fn bins(lo: f64, hi: f64, n: i64, nice: bool) -> Result<Vec<f64>> {
    if n <= 0 {
        return Err(refused("22023", "Invalid input for bin function - there must be > 0 bins"));
    }
    if n > 1_000_000 {
        return Err(refused("22023", "Invalid input for bin function - max bin count of 1000000 exceeded"));
    }
    if !lo.is_finite() || !hi.is_finite() {
        return Err(refused("22003", "equi_width_bins takes finite bounds"));
    }
    if hi < lo {
        return Err(refused("22023", "Invalid input for bin function - max value is smaller than min value"));
    }
    let width = (hi - lo) / n as f64;
    if !width.is_normal() {
        return Ok(vec![hi]); // (a max at the min, or a span too small to divide: DuckDB's one bin)
    }
    if !nice {
        return Ok((1..=n).map(|k| if k == n { hi } else { lo + k as f64 * width }).collect());
    }
    // (the width's mantissa, Heckbert's round step: below 1.5 is 1, below 3 is 2, below 7 is 5, else 10)
    let e = width.log10().floor();
    let f = width / 10f64.powf(e);
    let step = if f < 1.5 { 1.0 } else if f < 3.0 { 2.0 } else if f < 7.0 { 5.0 } else { 10.0 };
    // (k steps, as a quotient when e is negative: 3 × 0.1 is 0.3 exactly, as DuckDB has it)
    let at = |k: f64| if e < 0.0 { k * step / 10f64.powf(-e) } else { k * step * 10f64.powf(e) };
    let mut k = (lo / at(1.0)).floor();
    let mut out = Vec::new();
    loop {
        k += 1.0;
        let u = at(k);
        if u <= lo {
            continue;
        }
        out.push(u);
        if u >= hi {
            return Ok(out);
        }
    }
}

/// `try_strptime(s, format)` (NULL where the text doesn't match) and `duck_strptime(s, format)` (an error there): DuckDB's
/// `strptime`, with the format in chrono's codes (friendly.rs writes them so). A TIMESTAMP, in microseconds.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Strptime {
    lenient: bool,
    signature: Signature,
}

impl ScalarUDFImpl for Strptime {
    fn name(&self) -> &str { if self.lenient { "try_strptime" } else { "duck_strptime" } }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::Timestamp(TimeUnit::Microsecond, None)) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        columnar::answered(args, |args| {
            let Some(formats) = Formats::of(&args.args[1], |f| Some(Codes::read(f)))? else { return internal_err!("a format is not read") };
            let text = args.args[0].cast_to(&DataType::Utf8, None)?.into_array(args.number_rows)?;
            let rows = text
                .as_string::<i32>()
                .iter()
                .enumerate()
                .map(|(i, text)| {
                    let (Some(text), Some(format)) = (text, formats.at(i)) else { return Ok(None) };
                    match (format.micros(text), self.lenient) {
                        (Some(us), _) => Ok(Some(us)),
                        (None, true) => Ok(None),
                        (None, false) => Err(refused("22007", format!("Could not parse \"{text}\" according to format \"{}\"", format.text))),
                    }
                })
                .collect::<Result<Vec<Option<i64>>>>()?;
            Ok(Arc::new(TimestampMicrosecondArray::from(rows)))
        })
    }
}

/// A format in chrono's codes, read.
struct Codes {
    text: String,
    items: Vec<Item<'static>>,
    /// The same, where a text of all its digits is read by it.
    plain: Option<Format>,
}

impl Codes {
    fn read(f: &str) -> Codes { Codes { text: f.into(), items: StrftimeItems::new(f).map(Item::to_owned).collect(), plain: Format::chrono(f).filter(Format::reads) } }

    /// `text` as a moment, in microseconds since 1970; None where it doesn't match.
    fn micros(&self, text: &str) -> Option<i64> { self.plain.as_ref().and_then(|p| p.read(text)).or_else(|| parse_micros(text, &self.items)) }
}

/// `text` read by chrono's `items` as a moment, in microseconds since 1970; None where it doesn't match. A part the
/// format leaves out is filled as DuckDB fills it: the year 1900, the month and the day 1, the time 00:00:00.
fn parse_micros(text: &str, items: &[Item]) -> Option<i64> {
    let mut p = Parsed::new();
    parse(&mut p, text, items.iter()).ok()?;
    // (only a part no code read: a two-digit year (`%y`), a day of the year (`%j`) or a week's day each name their own)
    if [p.year(), p.year_div_100(), p.year_mod_100(), p.isoyear(), p.isoyear_div_100(), p.isoyear_mod_100()].iter().all(Option::is_none) {
        p.set_year(1900).ok()?;
    }
    if [p.ordinal(), p.week_from_sun(), p.week_from_mon(), p.isoweek()].iter().all(Option::is_none) {
        if p.month().is_none() {
            p.set_month(1).ok()?;
        }
        if p.day().is_none() {
            p.set_day(1).ok()?;
        }
    }
    if p.hour_mod_12().is_none() && p.hour_div_12().is_none() {
        p.set_hour(0).ok()?;
    }
    if p.minute().is_none() {
        p.set_minute(0).ok()?;
    }
    if p.second().is_none() {
        p.set_second(0).ok()?;
    }
    let at = match p.offset() {
        Some(_) => p.to_datetime().ok()?.naive_utc(),
        None => p.to_naive_datetime_with_offset(0).ok()?,
    };
    Some(at.and_utc().timestamp_micros())
}

/// `length_grapheme(s)`, `left_grapheme(s, n)`, `right_grapheme(s, n)` and `substring_grapheme(s, start[, length])`, over
/// the graphemes (user-perceived characters, as DuckDB counts them). A negative `n` counts from the other end: left leaves
/// out its last |n|, right its first. A `start` below 1 counts from the end (-1 is the last) and 0 is before the first, so
/// a length from 0 is one short.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Grapheme {
    name: &'static str,
    signature: Signature,
}

impl ScalarUDFImpl for Grapheme {
    fn name(&self) -> &str { self.name }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        match (self.name, args.len()) {
            ("length_grapheme", 1) => Ok(DataType::Int64),
            ("left_grapheme" | "right_grapheme", 2) | ("substring_grapheme", 2 | 3) => Ok(DataType::Utf8),
            _ => plan_err!("{} takes a string and the numbers DuckDB's takes ({} given)", self.name, args.len()),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        columnar::answered(args, |args| {
            let n = args.number_rows;
            let text = args.args[0].cast_to(&DataType::Utf8, None)?.into_array(n)?;
            let text = text.as_string::<i32>();
            let nums = args.args[1..].iter().map(|a| a.cast_to(&DataType::Int64, None)?.into_array(n)).collect::<Result<Vec<ArrayRef>>>()?;
            let nums: Vec<&Int64Array> = nums.iter().map(|a| a.as_primitive::<Int64Type>()).collect();
            let out: ArrayRef = match self.name {
                "length_grapheme" => Arc::new(Int64Array::from_iter((0..n).map(|i| (!text.is_null(i)).then(|| text.value(i).graphemes(true).count() as i64)))),
                _ => Arc::new(StringArray::from_iter((0..n).map(|i| {
                    if text.is_null(i) || nums.iter().any(|a| a.is_null(i)) {
                        return None;
                    }
                    let v: Vec<i64> = nums.iter().map(|a| a.value(i)).collect();
                    Some(part(self.name, text.value(i), &v))
                }))),
            };
            Ok(out)
        })
    }
}

/// `name`'s answer for the string `s` and its numbers `v` (see `Grapheme`).
fn part(name: &str, s: &str, v: &[i64]) -> String {
    let g: Vec<&str> = s.graphemes(true).collect();
    let len = g.len() as i64;
    // (the graphemes from `from` up to `to`, each held to the string)
    let cut = |from: i64, to: i64| {
        let a = from.clamp(0, len);
        g[a as usize..to.clamp(a, len) as usize].concat()
    };
    // (a 1-based position: a start below 0 counts from the end, -1 is the last, 0 is before the first)
    let at = |start: i64| if start >= 0 { start } else { len + start + 1 };
    match (name, v) {
        ("left_grapheme", [n]) => cut(0, if *n >= 0 { *n } else { len + *n }),
        ("right_grapheme", [n]) => cut(if *n >= 0 { len - *n } else { -*n }, len),
        ("substring_grapheme", [start]) => cut(at(*start).max(1) - 1, len),
        ("substring_grapheme", [start, l]) if *l > 0 => cut(at(*start).max(1) - 1, at(*start) + *l - 1),
        _ => String::new(),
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

    fn ok(s: &[&str]) -> Vec<String> { s.iter().map(|x| x.to_string()).collect() }

    /// As DuckDB 2.0 writes them, but for a DECIMAL's `%s`, which it refuses.
    #[cfg(feature = "spark")]
    #[tokio::test]
    async fn printf_writes_each_value_as_its_text() {
        async fn row(sql: &str) -> Result<Vec<String>, String> { super::row(&sql.replace("printf(", "pondra_printf(")).await } // (as `friendly` names it)
        let moments = row("SELECT printf('%s|%s|%5s|%S', d, ts, true, 'x'), printf('%s', d + 1), printf('%2$s %1$s', TIME '03:04:05', [1, 2]) FROM (VALUES (DATE '2024-01-05', TIMESTAMP '2024-01-05 03:04:05.5')) t(d, ts)").await;
        assert_eq!(moments.unwrap(), ok(&["2024-01-05|2024-01-05 03:04:05.5| true|X", "2024-01-06", "[1, 2] 03:04:05"]));
        assert_eq!(row("SELECT printf('%s', 1.50::decimal(5,2)), printf('%%%.1f %s', 1.50::decimal(5,2), n) FROM (VALUES (2.25::decimal(4,2))) t(n)").await.unwrap(), ok(&["1.50", "%1.5 2.25"]));
        assert_eq!(row("SELECT printf('a%s', NULL), printf('a%s', x), printf('%s %d', 'a', n), printf(x, 1), printf('%d', 7) FROM (VALUES (NULL::text, NULL::int)) t(x, n)").await.unwrap(), ok(&["NULL", "NULL", "NULL", "NULL", "7"]));
        let both = row("SELECT printf('%1$s %1$.2f', 1.5::decimal(5,2))").await.unwrap_err();
        assert!(both.contains("as a text (%s) or as a number"), "{both}");
    }

    #[tokio::test]
    async fn binom_chooses_and_refuses() {
        // (DuckDB 2.0: 120, 1, 0, NULL; a negative n is refused, and an answer past a BIGINT)
        assert_eq!(row("SELECT binom(10, 3), binom(10, 0), binom(3, 5), binom(10, NULL)").await.unwrap(), ok(&["120", "1", "0", "NULL"]));
        let negative = row("SELECT binom(-1, 0)").await.unwrap_err();
        assert!(negative.contains("binom with negative input is undefined"), "{negative}");
        let past = row("SELECT binom(120, 60)").await.unwrap_err();
        assert!(past.contains("past a BIGINT"), "{past}");
    }

    #[tokio::test]
    async fn equi_width_bins_even_and_nice() {
        // (DuckDB 2.0: [5, 10]; [3, 6, 10]; [2, 4, 6, 8]; [2.0, 4.0, 6.0, 8.0, 10.0]; [0, 1] for 3 bins of 0..1; [0, 1, 2])
        assert_eq!(row("SELECT equi_width_bins(0, 10, 2, true), equi_width_bins(0, 10, 3, false)").await.unwrap(), ok(&["[5, 10]", "[3, 6, 10]"]));
        assert_eq!(row("SELECT equi_width_bins(0, 7, 3, true), equi_width_bins(1.5, 9.25, 4, true)").await.unwrap(), ok(&["[2, 4, 6, 8]", "[2.0, 4.0, 6.0, 8.0, 10.0]"]));
        assert_eq!(row("SELECT equi_width_bins(0, 1, 3, true), equi_width_bins(0, 2, 3, true)").await.unwrap(), ok(&["[0, 1]", "[0, 1, 2]"]));
        assert_eq!(row("SELECT equi_width_bins(0, 1000, 7, true)").await.unwrap(), ok(&["[100, 200, 300, 400, 500, 600, 700, 800, 900, 1000]"]));
        // (DuckDB 2.0: a BIGINT list past an INTEGER; one bin where max is min; the limits refused)
        assert_eq!(row("SELECT equi_width_bins(0, 10000000000, 2, false), arrow_typeof(equi_width_bins(0, 10000000000, 2, false)), equi_width_bins(5, 5, 3, true)").await.unwrap(), ok(&["[5000000000, 10000000000]", "List(Int64)", "[5]"]));
        for (sql, words) in [("SELECT equi_width_bins(10, 0, 3, true)", "max value is smaller than min value"), ("SELECT equi_width_bins(0, 10, 2000000, false)", "max bin count of 1000000 exceeded")] {
            let e = row(sql).await.unwrap_err();
            assert!(e.contains(words), "{sql}: {e}");
        }
    }

    #[tokio::test]
    async fn equi_width_bins_of_dates_and_timestamps_are_even() {
        // (DuckDB 2.0: the bins of a span in whole microseconds; DATEs cut to their days; a TIMESTAMP list for a DATE and a
        // TIMESTAMP; NULL for a NULL bound)
        assert_eq!(row("SELECT equi_width_bins(TIMESTAMP '2024-01-01 00:00:07', TIMESTAMP '2024-01-03 05:00:00', 3, false)").await.unwrap(), ok(&["[2024-01-01T17:40:04.666666, 2024-01-02T11:20:02.333333, 2024-01-03T05:00:00]"]));
        assert_eq!(row("SELECT equi_width_bins(DATE '2024-01-01', DATE '2024-03-02', 4, false)").await.unwrap(), ok(&["[2024-01-16, 2024-01-31, 2024-02-15, 2024-03-02]"]));
        assert_eq!(row("SELECT equi_width_bins(TIMESTAMP '2024-01-01', TIMESTAMP '2024-01-02', 4, false)").await.unwrap(), ok(&["[2024-01-01T06:00:00, 2024-01-01T12:00:00, 2024-01-01T18:00:00, 2024-01-02T00:00:00]"]));
        assert_eq!(row("SELECT equi_width_bins(DATE '2024-01-01', TIMESTAMP '2024-01-02 06:00:00', 2, false)").await.unwrap(), ok(&["[2024-01-01T15:00:00, 2024-01-02T06:00:00]"]));
        assert_eq!(row("SELECT equi_width_bins(CAST(NULL AS DATE), DATE '2024-01-02', 4, false)").await.unwrap(), ok(&["NULL"]));
    }

    #[tokio::test]
    async fn equi_width_bins_refuses_nice_and_zoned_moments() {
        // (DuckDB 2.0 refuses both; the message names what to write for the even bins)
        let nice = row("SELECT equi_width_bins(DATE '2024-01-01', DATE '2024-03-02', 4, true)").await.unwrap_err();
        assert!(nice.contains("rounds the bounds as DuckDB does"), "{nice}");
        let zoned = row("SELECT equi_width_bins(CAST(TIMESTAMP '2024-01-01' AS TIMESTAMP WITH TIME ZONE), TIMESTAMP '2024-01-02', 4, false)").await.unwrap_err();
        assert!(zoned.contains("without a zone"), "{zoned}");
    }

    #[tokio::test]
    async fn strptime_fills_the_parts_a_format_leaves_out() {
        // (DuckDB 2.0: 2020-01-01 and 2020-05-01 as seconds since 1970; 1900-01-01 10:30; NULL for a text that doesn't match)
        let secs = "CAST(date_part('epoch', {}) AS BIGINT)";
        let check = |t: &str| secs.replace("{}", t);
        assert_eq!(row(&format!("SELECT {}, {}", check("duck_strptime('2020', '%Y')"), check("duck_strptime('2020-05', '%Y-%m')"))).await.unwrap(), ok(&["1577836800", "1588291200"]));
        assert_eq!(row(&format!("SELECT {}", check("duck_strptime('10:30', '%H:%M')"))).await.unwrap(), ok(&["-2208951000"]));
        assert_eq!(row(&format!("SELECT {}, {}", check("duck_strptime('20-05-01', '%y-%m-%d')"), check("duck_strptime('2020-100', '%Y-%j')"))).await.unwrap(), ok(&["1588291200", "1586390400"]));
        assert_eq!(row("SELECT try_strptime('nope', '%Y')").await.unwrap(), ok(&["NULL"]));
        let no_match = row("SELECT duck_strptime('nope', '%Y')").await.unwrap_err();
        assert!(no_match.contains("Could not parse"), "{no_match}");
    }

    #[tokio::test]
    async fn graphemes_count_and_cut_from_either_end() {
        // (DuckDB 2.0: 2; 'ab' and 'bc'; 'cdef'; 'a'; 'b'; '' for a start too far back; the family emoji is one grapheme)
        assert_eq!(row("SELECT length_grapheme('🤦🏼‍♂️🤦🏽‍♀️'), left_grapheme('abc', -1), right_grapheme('abc', 2)").await.unwrap(), ok(&["2", "ab", "bc"]));
        assert_eq!(row("SELECT substring_grapheme('abcdef', 3), substring_grapheme('abc', 0, 2), substring_grapheme('abc', -2, 1), substring_grapheme('abc', -5, 2)").await.unwrap(), ok(&["cdef", "a", "b", ""]));
        assert_eq!(row("SELECT substring_grapheme('🦆🤦🏼‍♂️🤦🏽‍♀️🦆', 3, 2), left_grapheme(NULL, 1)").await.unwrap(), ok(&["🤦🏽‍♀️🦆", "NULL"]));
    }
}
