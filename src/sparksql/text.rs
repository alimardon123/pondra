//! Spark's `reverse`, `concat`, `decode`, `validate_utf8`, `try_validate_utf8` and `conv`, as `spark_reverse`, … (Pondra's
//! own SQL keeps the names free, or keeps its own meaning: its `concat` skips a NULL, its `decode` reads hex and base64).
//! Spark SQL's calls and pondra.spark's `F.reverse`, … are these, through `Spark::names`.
use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringArray, StringBuilder};
use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::common::{exec_err, plan_err, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::{ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use std::sync::Arc;

fn text(t: &DataType) -> bool {
    matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
}

fn list(t: &DataType) -> bool {
    matches!(t, DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..))
}

fn signature() -> Signature {
    Signature::user_defined(Volatility::Immutable)
}

/// Spark's `reverse`: a text's characters in reverse order, or an array's elements (the node's `reverse` takes text,
/// `array_reverse` arrays, which this is simplified to). Anything else is its text, as Spark casts it.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkReverse {
    signature: Signature,
}

impl SparkReverse {
    pub(super) fn new() -> Self {
        SparkReverse { signature: signature() }
    }
}

impl ScalarUDFImpl for SparkReverse {
    fn name(&self) -> &str {
        "spark_reverse"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types {
            [t] if list(t) || text(t) => Ok(vec![t.clone()]),
            [t] if t.is_nested() || matches!(t, DataType::Binary | DataType::LargeBinary | DataType::BinaryView) => {
                plan_err!("reverse(x): x is text or an array, not {}", super::functions::spark_type(t))
            }
            [_] => Ok(vec![DataType::Utf8]),
            _ => plan_err!("reverse takes one argument: reverse(text or array)"),
        }
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        Ok(types[0].clone())
    }
    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
        datafusion::common::internal_err!("spark_reverse runs as reverse or array_reverse, which it is simplified to")
    }
    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        use datafusion::logical_expr::expr::ScalarFunction;
        let f = match args.first().map(|a| info.get_data_type(a)).transpose()? {
            Some(t) if list(&t) => datafusion::functions_nested::reverse::array_reverse_udf(),
            _ => datafusion::functions::unicode::reverse(),
        };
        Ok(ExprSimplifyResult::Simplified(Expr::ScalarFunction(ScalarFunction::new_udf(f, args))))
    }
}

/// Spark's `concat`: texts (anything else as its text) or bytes joined, as `datafusion_spark`'s, or arrays joined, as
/// `array_concat` joins them; NULL where any part is NULL, an array's too (Spark's, where the node's `concat` skips a NULL
/// and `datafusion_spark`'s writes an array as its text). Bytes beside anything else are the text all the parts' bytes hold
/// (`concat(X'C3', X'A9', 'x')` is `éx`), as Spark's cast of bytes to a string reads them.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkConcat {
    joined: Arc<ScalarUDF>, // (texts and bytes: datafusion_spark's concat)
    arrays: Arc<ScalarUDF>,
    signature: Signature,
}

impl SparkConcat {
    pub(super) fn new() -> Self {
        SparkConcat { joined: datafusion_spark::function::string::concat(), arrays: datafusion::functions_nested::concat::array_concat_udf(), signature: signature() }
    }

    fn of(&self, types: &[DataType]) -> &Arc<ScalarUDF> {
        if types.iter().any(list) { &self.arrays } else { &self.joined }
    }
}

/// Whether a `concat` of these joins bytes with something that is none.
fn mixed(types: &[DataType]) -> bool { types.iter().any(crate::engine::bytes) && !types.iter().all(crate::engine::bytes) }

impl ScalarUDFImpl for SparkConcat {
    fn name(&self) -> &str {
        "spark_concat"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        if types.iter().any(list) && !types.iter().all(|t| list(t) || t.is_null()) {
            let shown = types.iter().map(super::functions::spark_type).collect::<Vec<_>>().join(", ");
            return plan_err!("concat({shown}): arrays join only arrays, as Spark's concat");
        }
        if let Some(t) = types.iter().find(|t| list(t)) {
            let typed = types.iter().map(|u| if u.is_null() { t.clone() } else { u.clone() }).collect::<Vec<_>>();
            return self.arrays.coerce_types(&typed);
        }
        if mixed(types) {
            return Ok(types.iter().map(|t| if crate::engine::bytes(t) { DataType::Binary } else { DataType::Utf8 }).collect());
        }
        self.joined.coerce_types(types)
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        datafusion::common::internal_err!("spark_concat's type is return_field_from_args's")
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let types = args.arg_fields.iter().map(|f| f.data_type().clone()).collect::<Vec<_>>();
        let f = self.of(&types);
        let nullable = args.arg_fields.iter().any(|f| f.is_nullable());
        let t = if mixed(&types) { DataType::Utf8 } else if Arc::ptr_eq(f, &self.arrays) { f.return_type(&types)? } else { f.return_field_from_args(args)?.data_type().clone() };
        Ok(Arc::new(datafusion::arrow::datatypes::Field::new(self.name(), t, nullable)))
    }
    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let types = args.arg_fields.iter().map(|f| f.data_type().clone()).collect::<Vec<_>>();
        if mixed(&types) {
            let field = |f: &FieldRef| Arc::new(f.as_ref().clone().with_data_type(DataType::Binary));
            args.args = args.args.iter().map(|a| a.cast_to(&DataType::Binary, None)).collect::<Result<_>>()?;
            args.arg_fields = args.arg_fields.iter().map(field).collect();
            args.return_field = field(&args.return_field);
            let read = |a: &ArrayRef| a.as_binary::<i32>().iter().map(|b| b.map(String::from_utf8_lossy)).collect::<StringArray>();
            return Ok(match self.joined.invoke_with_args(args)? {
                ColumnarValue::Scalar(v) => ColumnarValue::Scalar(ScalarValue::try_from_array(&read(&v.to_array()?), 0)?),
                ColumnarValue::Array(a) => ColumnarValue::Array(Arc::new(read(&a))),
            });
        }
        if !types.iter().any(list) {
            return self.joined.invoke_with_args(args);
        }
        let n = args.number_rows;
        let parts = args.args.iter().map(|a| a.to_array(n)).collect::<Result<Vec<_>>>()?;
        let joined = self.arrays.invoke_with_args(args)?.to_array(n)?;
        let mut any_null = datafusion::arrow::array::BooleanArray::from(vec![false; n]);
        for p in &parts {
            any_null = datafusion::arrow::compute::or(&any_null, &datafusion::arrow::compute::is_null(p)?)?;
        }
        Ok(ColumnarValue::Array(datafusion::arrow::compute::nullif(&joined, &any_null)?))
    }
}

/// Spark's charsets for `decode` (`StringDecode`, `spark.sql.legacy.javaCharsets` false), by the name it is given in any case.
const CHARSETS: [&str; 7] = ["US-ASCII", "ISO-8859-1", "UTF-8", "UTF-16BE", "UTF-16LE", "UTF-16", "UTF-32"];

/// Bytes read in a charset, as Spark 4's `decode` reads them: a byte that isn't the charset's is an error
/// (`spark.sql.legacy.codingErrorAction` false), not U+FFFD. UTF-16 and UTF-32 read a byte-order mark, and are big-endian
/// without one, as Java's are.
fn decoded(bytes: &[u8], charset: &str) -> std::result::Result<String, String> {
    let bad = || format!("decode(…, '{charset}'): the bytes aren't {charset} (Spark's decode refuses them; try_validate_utf8 or make_valid_utf8 read UTF-8 that may not be)");
    match charset.to_ascii_uppercase().as_str() {
        "UTF-8" => String::from_utf8(bytes.to_vec()).map_err(|_| bad()),
        "US-ASCII" => bytes.iter().all(u8::is_ascii).then(|| bytes.iter().map(|&b| b as char).collect()).ok_or_else(bad),
        "ISO-8859-1" => Ok(bytes.iter().map(|&b| b as char).collect()),
        utf16 @ ("UTF-16" | "UTF-16BE" | "UTF-16LE") => {
            let (big, body) = match (utf16, bytes) {
                ("UTF-16", [0xFF, 0xFE, rest @ ..]) => (false, rest),
                ("UTF-16", [0xFE, 0xFF, rest @ ..]) => (true, rest),
                (u, _) => (u != "UTF-16LE", bytes),
            };
            let us = units_of(body, 2, big).ok_or_else(bad)?;
            char::decode_utf16(us.into_iter().map(|u| u as u16)).collect::<std::result::Result<String, _>>().map_err(|_| bad())
        }
        "UTF-32" => {
            let (big, body) = match bytes {
                [0xFF, 0xFE, 0, 0, rest @ ..] => (false, rest),
                [0, 0, 0xFE, 0xFF, rest @ ..] => (true, rest),
                _ => (true, bytes),
            };
            units_of(body, 4, big).ok_or_else(bad)?.into_iter().map(|u| char::from_u32(u).ok_or_else(bad)).collect()
        }
        _ => Err(format!("decode(…, '{charset}'): the charsets are {}, as Spark's", CHARSETS.join(", "))),
    }
}

/// Bytes as units of `width` bytes, big- or little-endian; None for a length that isn't whole units.
fn units_of(bytes: &[u8], width: usize, big: bool) -> Option<Vec<u32>> {
    (bytes.len() % width == 0).then(|| {
        bytes.chunks(width).map(|c| if big { c.iter().fold(0u32, |v, &b| (v << 8) | b as u32) } else { c.iter().rev().fold(0u32, |v, &b| (v << 8) | b as u32) }).collect()
    })
}

/// A row's bytes: a binary's, or a text's own (Spark casts text to bytes for `decode`).
fn bytes_at(a: &ArrayRef, r: usize) -> Option<&[u8]> {
    if a.is_null(r) {
        return None;
    }
    Some(match a.data_type() {
        DataType::Binary => a.as_binary::<i32>().value(r),
        DataType::LargeBinary => a.as_binary::<i64>().value(r),
        DataType::BinaryView => a.as_binary_view().value(r),
        DataType::LargeUtf8 => a.as_string::<i64>().value(r).as_bytes(),
        DataType::Utf8View => a.as_string_view().value(r).as_bytes(),
        _ => a.as_string::<i32>().value(r).as_bytes(),
    })
}

fn bytes_or_text(t: &DataType) -> bool {
    text(t) || matches!(t, DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::Null)
}

/// Spark's `decode(bytes, charset)` (the two-argument form; Spark SQL's `decode(x, search, result, …)` is a CASE, which
/// the front writes): the bytes as text in the charset, `decoded`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkDecode {
    signature: Signature,
}

impl SparkDecode {
    pub(super) fn new() -> Self {
        SparkDecode { signature: signature() }
    }
}

impl ScalarUDFImpl for SparkDecode {
    fn name(&self) -> &str {
        "spark_decode"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types {
            [b, c] if bytes_or_text(b) && (text(c) || c.is_null()) => Ok(vec![if b.is_null() { DataType::Binary } else { b.clone() }, DataType::Utf8]),
            [b, _] => plan_err!("decode(bytes, charset): bytes and a charset's name, not {}", super::functions::spark_type(b)),
            _ => plan_err!("decode takes two arguments: decode(bytes, charset)"),
        }
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let [bytes, charsets] = [0, 1].map(|i| args.args[i].to_array(n));
        let (bytes, charsets) = (bytes?, charsets?);
        let charsets = charsets.as_string::<i32>();
        let mut out = StringBuilder::new();
        for r in 0..n {
            match (bytes_at(&bytes, r), charsets.is_null(r)) {
                (Some(b), false) => out.append_value(match decoded(b, charsets.value(r)) {
                    Ok(s) => s,
                    Err(why) => return exec_err!("{why}"),
                }),
                _ => out.append_null(),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(out.finish())))
    }
}

/// Spark's `encode(s, charset)`: the text's bytes in the charset (`CHARSETS`, as Spark's), an error where a character
/// has none there, as Spark 4's encode raises. Java's UTF-16 writes its byte-order mark first, big-endian; its UTF-32 none.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkEncode {
    signature: Signature,
}

impl SparkEncode {
    pub(super) fn new() -> Self {
        SparkEncode { signature: signature() }
    }
}

impl ScalarUDFImpl for SparkEncode {
    fn name(&self) -> &str {
        "spark_encode"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types {
            [_, c] if text(c) || c.is_null() => Ok(vec![DataType::Utf8, DataType::Utf8]), // (anything else is its text, as Spark casts it)
            [_, c] => plan_err!("encode(s, charset): a charset's name, not {}", super::functions::spark_type(c)),
            _ => plan_err!("encode takes two arguments: encode(s, charset)"),
        }
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Binary)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let [texts, charsets] = [0, 1].map(|i| args.args[i].to_array(n));
        let (texts, charsets) = (texts?, charsets?);
        let (texts, charsets) = (texts.as_string::<i32>(), charsets.as_string::<i32>());
        let mut out = datafusion::arrow::array::BinaryBuilder::new();
        for r in 0..n {
            if texts.is_null(r) || charsets.is_null(r) {
                out.append_null();
                continue;
            }
            match encoded(texts.value(r), charsets.value(r)) {
                Ok(b) => out.append_value(b),
                Err(why) => return exec_err!("{why}"),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(out.finish())))
    }
}

/// A text's bytes in `charset`, as Java writes them.
fn encoded(s: &str, charset: &str) -> std::result::Result<Vec<u8>, String> {
    let none = |c: char| format!("encode(…, '{charset}'): {c:?} has no bytes in {charset} (Spark's encode refuses it)");
    let narrow = |top: u32| s.chars().map(|c| if (c as u32) <= top { Ok(c as u8) } else { Err(none(c)) }).collect();
    match charset.to_ascii_uppercase().as_str() {
        "UTF-8" => Ok(s.as_bytes().to_vec()),
        "US-ASCII" => narrow(0x7F),
        "ISO-8859-1" => narrow(0xFF),
        "UTF-16" | "UTF-16BE" => Ok((if charset.eq_ignore_ascii_case("UTF-16") { vec![0xFE, 0xFF] } else { vec![] }).into_iter().chain(s.encode_utf16().flat_map(u16::to_be_bytes)).collect()),
        "UTF-16LE" => Ok(s.encode_utf16().flat_map(u16::to_le_bytes).collect()),
        "UTF-32" => Ok(s.chars().flat_map(|c| (c as u32).to_be_bytes()).collect()),
        _ => Err(format!("encode(…, '{charset}'): the charsets are {}, as Spark's", CHARSETS.join(", "))),
    }
}

/// Spark's `validate_utf8(s)` and `try_validate_utf8(s)`: the text, where its bytes are UTF-8; else an error, or NULL.
/// Text here is UTF-8 always, so a text is itself; bytes are read as UTF-8 (`is_valid_utf8` and `make_valid_utf8` are
/// datafusion_spark's).
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkValidateUtf8 {
    lenient: bool,
    signature: Signature,
}

impl SparkValidateUtf8 {
    pub(super) fn new(lenient: bool) -> Self {
        SparkValidateUtf8 { lenient, signature: signature() }
    }
}

impl ScalarUDFImpl for SparkValidateUtf8 {
    fn name(&self) -> &str {
        if self.lenient { "spark_try_validate_utf8" } else { "spark_validate_utf8" }
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let short = &self.name()["spark_".len()..];
        match types {
            [t] if t.is_null() => Ok(vec![DataType::Utf8]),
            [t] if bytes_or_text(t) => Ok(vec![t.clone()]),
            [t] => plan_err!("{short}(x): x is text or bytes, not {}", super::functions::spark_type(t)),
            _ => plan_err!("{short} takes one argument: {short}(text)"),
        }
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let xs = args.args[0].to_array(n)?;
        if matches!(xs.data_type(), DataType::Utf8) {
            return Ok(ColumnarValue::Array(xs));
        }
        let mut out = StringBuilder::new();
        for r in 0..n {
            match bytes_at(&xs, r).map(std::str::from_utf8) {
                Some(Ok(s)) => out.append_value(s),
                Some(Err(_)) if !self.lenient => return exec_err!("validate_utf8: the bytes aren't UTF-8 (try_validate_utf8 gives NULL for them, make_valid_utf8 writes U+FFFD for each bad byte)"),
                _ => out.append_null(),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(out.finish())))
    }
}

/// `n`'s digits in base `from` as a number, in base `to`, as Spark's `conv` (`NumberConverter`) writes it: the digits up to
/// the first that isn't one (none: 0), an unsigned 64-bit number (past it an error, as Spark's in ANSI mode, its default),
/// written in capitals; a `-` before negates it as 64 bits (`-1` in base 10 to base 16 is FFFFFFFFFFFFFFFF), and a negative
/// `to` writes the number signed (`-1`). None: a base outside 2 to 36, or no text.
pub(super) fn conv(n: &str, from: i64, to: i64) -> std::result::Result<Option<String>, String> {
    if !(2..=36).contains(&from) || !(2..=36).contains(&to.abs()) {
        return Ok(None);
    }
    let n = n.trim_matches(' ');
    if n.is_empty() {
        return Ok(None);
    }
    let (negative, digits) = match n.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, n),
    };
    let radix = from as u64;
    let mut v: u64 = 0;
    for d in digits.chars().map_while(|c| c.to_digit(from as u32)) {
        match v.checked_mul(radix).and_then(|v| v.checked_add(d as u64)) {
            Some(next) => v = next,
            None => return Err("[ARITHMETIC_OVERFLOW] Overflow in function conv().".into()),
        }
    }
    let mut signed = v as i64;
    if negative && to > 0 {
        signed = if signed < 0 { -1 } else { -signed };
    }
    let mut minus = negative;
    if to < 0 && signed < 0 {
        signed = signed.wrapping_neg();
        minus = true;
    }
    let mut q = signed as u64;
    let base = to.unsigned_abs();
    let mut out = Vec::new();
    while q != 0 {
        out.push(std::char::from_digit((q % base) as u32, base as u32).map_or('0', |c| c.to_ascii_uppercase()));
        q /= base;
    }
    if out.is_empty() {
        out.push('0');
    }
    if minus && to < 0 {
        out.push('-');
    }
    Ok(Some(out.into_iter().rev().collect()))
}

/// Spark's `conv(n, from, to)`: `conv` of each row, `n` as text (a number is its text, as Spark casts it).
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkConv {
    signature: Signature,
}

impl SparkConv {
    pub(super) fn new() -> Self {
        SparkConv { signature: signature() }
    }
}

impl ScalarUDFImpl for SparkConv {
    fn name(&self) -> &str {
        "spark_conv"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types {
            [_, f, t] if [f, t].iter().all(|b| b.is_integer() || b.is_null()) => Ok(vec![DataType::Utf8, DataType::Int64, DataType::Int64]),
            [_, f, t] => plan_err!("conv(n, from_base, to_base): the bases are integers, not {} and {}", super::functions::spark_type(f), super::functions::spark_type(t)),
            _ => plan_err!("conv takes three arguments: conv(n, from_base, to_base)"),
        }
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let arrays = args.args.iter().map(|a| a.to_array(n)).collect::<Result<Vec<_>>>()?;
        let (texts, from, to) = (arrays[0].as_string::<i32>(), arrays[1].as_primitive::<datafusion::arrow::datatypes::Int64Type>(), arrays[2].as_primitive::<datafusion::arrow::datatypes::Int64Type>());
        let out: datafusion::arrow::array::StringArray = (0..n)
            .map(|r| match !texts.is_null(r) && !from.is_null(r) && !to.is_null(r) {
                true => conv(texts.value(r), from.value(r), to.value(r)).map_err(|e| DataFusionError::External(Box::new(crate::codes::Coded("22003", e)))),
                false => Ok(None),
            })
            .collect::<Result<_>>()?;
        Ok(ColumnarValue::Array(Arc::new(out)))
    }
}

/// Spark's `lpad(x, len[, pad])` and `rpad`, as `spark_lpad` and `spark_rpad`: of bytes, `x` padded on the left (or the
/// right) to `len` with `pad`'s bytes repeated, the zero byte where none is given, or cut to `len` where longer. Of text it
/// is DataFusion's `lpad` and `rpad`, as it was, which answers for it. Either is refused (54000) past 1 GB, all a call's
/// rows together, before it is built (`duck_lists::fits`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkPad {
    name: &'static str,
    left: bool,
    signature: Signature,
}

impl SparkPad {
    pub(super) fn new(left: bool) -> Self {
        SparkPad { name: if left { "spark_lpad" } else { "spark_rpad" }, left, signature: signature() }
    }
}

fn binary(t: &DataType) -> bool {
    matches!(t, DataType::Binary | DataType::LargeBinary | DataType::BinaryView)
}

impl ScalarUDFImpl for SparkPad {
    fn name(&self) -> &str {
        self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let short = &self.name["spark_".len()..];
        if !matches!(types.len(), 2 | 3) {
            return plan_err!("{short} takes two or three arguments: {short}(x, len[, pad])");
        }
        let bytes = binary(&types[0]);
        Ok(types.iter().enumerate().map(|(i, _)| match i {
            1 => DataType::Int64,
            _ if bytes => DataType::Binary,
            _ => DataType::Utf8,
        }).collect())
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        Ok(if binary(&types[0]) { DataType::Binary } else { DataType::Utf8 })
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        use datafusion::arrow::array::BinaryBuilder;
        use datafusion::arrow::datatypes::Int64Type;
        crate::duck_lists::fits(self.name, &args.args, args.number_rows)?; // (held to 1 GB before anything is built)
        if !binary(&args.args[0].data_type()) {
            let native = if self.left { datafusion::functions::unicode::lpad() } else { datafusion::functions::unicode::rpad() };
            return native.invoke_with_args(args);
        }
        let n = args.number_rows;
        let arrays = args.args.iter().map(|a| a.to_array(n)).collect::<Result<Vec<_>>>()?;
        let x = arrays[0].as_binary::<i32>();
        let len = datafusion::arrow::compute::cast(&arrays[1], &DataType::Int64)?;
        let len = len.as_primitive::<Int64Type>();
        let pad = arrays.get(2).map(|p| p.as_binary::<i32>());
        let mut out = BinaryBuilder::new();
        for r in 0..n {
            if x.is_null(r) || len.is_null(r) || pad.is_some_and(|p| p.is_null(r)) {
                out.append_null();
                continue;
            }
            let fill: &[u8] = pad.map_or(&[0u8][..], |p| p.value(r));
            out.append_value(pad_bytes(x.value(r), usize::try_from(len.value(r)).unwrap_or(0), fill, self.left));
        }
        Ok(ColumnarValue::Array(Arc::new(out.finish())))
    }
}

/// `bytes` cut to `want` bytes where longer, else padded to it on the left (or the right) with `fill` repeated; a `fill` of
/// no bytes adds none.
fn pad_bytes(bytes: &[u8], want: usize, fill: &[u8], left: bool) -> Vec<u8> {
    if want <= bytes.len() {
        return bytes[..want].to_vec();
    }
    if fill.is_empty() {
        return bytes.to_vec();
    }
    let pad: Vec<u8> = fill.iter().cycle().take(want - bytes.len()).copied().collect();
    if left { [pad, bytes.to_vec()].concat() } else { [bytes.to_vec(), pad].concat() }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lpad_and_rpad_of_bytes_pad_with_the_zero_byte_or_the_fill() {
        assert_eq!(pad_bytes(&[0xaa, 0xbb], 5, &[0], true), vec![0, 0, 0, 0xaa, 0xbb]); // (hex(lpad(unhex('aabb'), 5)) = 000000AABB)
        assert_eq!(pad_bytes(&[0xaa, 0xbb], 5, &[0x11, 0x22], true), vec![0x11, 0x22, 0x11, 0xaa, 0xbb]); // (112211AABB)
        assert_eq!(pad_bytes(&[0xaa, 0xbb], 5, &[0x11, 0x22], false), vec![0xaa, 0xbb, 0x11, 0x22, 0x11]); // (rpad: AABB112211)
        assert_eq!(pad_bytes(&[0xaa, 0xbb], 5, &[0], false), vec![0xaa, 0xbb, 0, 0, 0]);
        assert_eq!(pad_bytes(&[0xaa, 0xbb], 1, &[0], true), vec![0xaa]); // (longer: cut)
        assert_eq!(pad_bytes(&[0xaa, 0xbb], 0, &[0], true), Vec::<u8>::new());
    }

    #[tokio::test]
    async fn lpad_of_text_is_datafusion_s_as_it_was() -> anyhow::Result<()> {
        let ctx = super::super::functions::add(datafusion::prelude::SessionContext::new());
        let batch = ctx.sql("SELECT spark_lpad('abc', 5, '*') AS a, spark_rpad('abc', 5) AS b").await?.collect().await?.remove(0);
        let text = |c: usize| batch.column(c).as_string::<i32>().value(0).to_string();
        assert_eq!((text(0), text(1)), ("**abc".to_string(), "abc  ".to_string()));
        Ok(())
    }

    #[tokio::test]
    async fn pads_and_spaces_past_1_gb_are_refused_before_they_are_built() -> anyhow::Result<()> {
        // (12-08 audit H2: 5e18 bytes once aborted the node; 54000, as `repeat`'s, all a call's rows together; Spark's
        // array_repeat is datafusion-spark's, beside DataFusion's)
        let ctx = super::super::functions::add(datafusion::prelude::SessionContext::new());
        for sql in ["SELECT spark_lpad(X'00', 5000000000000000000)", "SELECT spark_rpad(X'00', 3000000000, X'01')", "SELECT spark_rpad('a', 300000000)", "SELECT space(2000000000)", "SELECT spark_array_repeat(1, 200000000)"] {
            let e = match ctx.sql(sql).await { Ok(df) => df.collect().await.map(|_| ()), Err(e) => Err(e) };
            assert_eq!(crate::codes::of(&anyhow::Error::from(e.expect_err(sql))), "54000", "{sql}");
        }
        let batch = ctx.sql("SELECT spark_lpad(X'aabb', 5) AS a, length(space(3)) AS b").await?.collect().await?.remove(0);
        assert_eq!(batch.column(0).as_binary::<i32>().value(0), [0, 0, 0, 0xaa, 0xbb]);
        assert_eq!(datafusion::arrow::compute::cast(batch.column(1), &DataType::Int64)?.as_primitive::<datafusion::arrow::datatypes::Int64Type>().value(0), 3);
        Ok(())
    }

    #[test]
    fn conv_as_spark_writes_it() {
        let conv = |n: &str, from: i64, to: i64| conv(n, from, to).unwrap();
        assert_eq!(conv("010101", 2, 16).as_deref(), Some("15")); // (PySpark's docstring)
        assert_eq!(conv("101", 2, 16).as_deref(), Some("5"));
        assert_eq!(conv("100", 2, 10).as_deref(), Some("4"));
        assert_eq!(conv("-10", 16, -10).as_deref(), Some("-16"));
        assert_eq!(conv("-1", 10, 16).as_deref(), Some("FFFFFFFFFFFFFFFF"));
        assert_eq!(conv("ff", 16, 10).as_deref(), Some("255"));
        assert_eq!(conv("12z4", 10, 10).as_deref(), Some("12")); // (the digits up to the first that isn't one)
        assert_eq!(conv("z", 10, 10).as_deref(), Some("0"));
        assert_eq!(conv("18446744073709551615", 10, 10).as_deref(), Some("18446744073709551615")); // (all 64 bits)
        assert_eq!(conv("1", 1, 10), None);
        assert_eq!(conv("1", 10, 37), None);
        assert_eq!(conv("", 10, 2), None);
        // (past 64 bits, PySpark 4.0.1's ANSI mode: ARITHMETIC_OVERFLOW)
        assert_eq!(super::conv("18446744073709551616", 10, 16), Err("[ARITHMETIC_OVERFLOW] Overflow in function conv().".to_string()));
    }

    #[test]
    fn decode_reads_spark_s_charsets_and_refuses_bad_bytes() {
        assert_eq!(decoded(b"abcd", "UTF-8").as_deref(), Ok("abcd"));
        assert_eq!(decoded(b"abcd", "utf-8").as_deref(), Ok("abcd"));
        assert!(decoded(&[0x61, 0xFF], "UTF-8").is_err());
        assert_eq!(decoded(&[0xE9], "ISO-8859-1").as_deref(), Ok("é"));
        assert!(decoded(&[0xE9], "US-ASCII").is_err());
        assert_eq!(decoded(&[0, 0x61, 0, 0x62], "UTF-16BE").as_deref(), Ok("ab"));
        assert_eq!(decoded(&[0x61, 0, 0x62, 0], "UTF-16LE").as_deref(), Ok("ab"));
        assert_eq!(decoded(&[0xFF, 0xFE, 0x61, 0], "UTF-16").as_deref(), Ok("a"));
        assert_eq!(decoded(&[0, 0x61], "UTF-16").as_deref(), Ok("a"));
        assert_eq!(decoded(&[0, 0, 0, 0x61], "UTF-32").as_deref(), Ok("a"));
        assert!(decoded(b"a", "EBCDIC").unwrap_err().contains("US-ASCII"));
    }

    #[test]
    fn encode_writes_spark_s_charsets_as_java_does() {
        assert_eq!(encoded("abc", "utf-8"), Ok(b"abc".to_vec()));
        assert_eq!(encoded("é", "ISO-8859-1"), Ok(vec![0xE9]));
        assert!(encoded("é", "US-ASCII").unwrap_err().contains("no bytes in US-ASCII"));
        assert_eq!(encoded("a", "UTF-16"), Ok(vec![0xFE, 0xFF, 0, 0x61])); // (Java's mark first, big-endian)
        assert_eq!(encoded("a", "UTF-16LE"), Ok(vec![0x61, 0]));
        assert_eq!(encoded("a", "UTF-32"), Ok(vec![0, 0, 0, 0x61]));
        for c in CHARSETS {
            assert_eq!(decoded(&encoded("ab", c).unwrap(), c).as_deref(), Ok("ab"), "{c}");
        }
        assert!(encoded("a", "EBCDIC").unwrap_err().contains("US-ASCII"));
    }
}
