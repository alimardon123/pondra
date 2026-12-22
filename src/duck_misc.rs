//! DuckDB's names that need a function of their own: `divide` (a whole quotient of whole numbers, a DOUBLE's of others), `from_binary`
//! (`unbin` its other name) and `to_binary` (bits), `error(msg)` (Postgres's RAISE, SQLSTATE P0001), `bar(x, min, max[, width])`
//! (a text bar) and `map_concat(m1, m2, …)`. A NULL in gives a NULL out. The names Pondra's SQL can say exactly are rewrites (`dialect_fns::call`).
use crate::codes::{coded, for_datafusion};
use datafusion::arrow::array::{new_empty_array, new_null_array, Array, ArrayRef, AsArray, BinaryArray, MapArray, PrimitiveArray, StringArray, StructArray};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{ArrowPrimitiveType, DataType, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type, Int8Type, UInt16Type, UInt32Type, UInt64Type, UInt8Type};
use datafusion::common::{plan_err, Result, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature, Volatility};
use datafusion::prelude::SessionContext;
use std::collections::HashMap;
use std::sync::Arc;

/// The functions of this module, in a session.
pub fn register(ctx: &SessionContext) {
    let udfs = [
        Misc { kind: Kind::Divide, signature: Signature::any(2, Volatility::Immutable) },
        Misc { kind: Kind::FromBinary, signature: Signature::any(1, Volatility::Immutable) },
        Misc { kind: Kind::ToBinary, signature: Signature::any(1, Volatility::Immutable) },
        Misc { kind: Kind::Error, signature: Signature::any(1, Volatility::Volatile) },
        Misc { kind: Kind::Bar, signature: Signature::one_of(vec![TypeSignature::Any(3), TypeSignature::Any(4)], Volatility::Immutable) },
        Misc { kind: Kind::MapConcat, signature: Signature::variadic_any(Volatility::Immutable) },
    ];
    for udf in udfs {
        // (DuckDB's unbin is from_binary under a second name: one function answers both)
        let unbin = matches!(udf.kind, Kind::FromBinary);
        let f = ScalarUDF::new_from_impl(udf);
        ctx.register_udf(if unbin { f.with_aliases(["unbin"]) } else { f });
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Kind {
    Divide,
    FromBinary,
    ToBinary,
    Error,
    Bar,
    MapConcat,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Misc {
    kind: Kind,
    signature: Signature,
}

impl ScalarUDFImpl for Misc {
    fn name(&self) -> &str {
        match self.kind {
            Kind::Divide => "divide",
            Kind::FromBinary => "from_binary",
            Kind::ToBinary => "to_binary",
            Kind::Error => "error",
            Kind::Bar => "bar",
            Kind::MapConcat => "map_concat",
        }
    }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        Ok(match self.kind {
            Kind::Divide => match args {
                [a, b] => divide_type(a, b)?,
                _ => return plan_err!("divide takes two arguments"),
            },
            Kind::FromBinary => DataType::Binary,
            Kind::ToBinary | Kind::Bar => DataType::Utf8,
            Kind::Error => DataType::Null,
            Kind::MapConcat if args.len() < 2 => return plan_err!("map_concat takes two or more maps"),
            Kind::MapConcat => match args.iter().find(|t| matches!(t, DataType::Map(..))) {
                Some(t) => t.clone(),
                None => return plan_err!("map_concat takes MAPs"),
            },
        })
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let columns = per_row(&args)?;
        let out = match self.kind {
            Kind::Divide => divide(&columns, args.return_field.data_type())?,
            Kind::FromBinary => from_binary(&columns[0])?,
            Kind::ToBinary => to_binary(&columns[0])?,
            Kind::Error => raise(&columns[0])?,
            Kind::Bar => bar(&columns)?,
            Kind::MapConcat => map_concat(&columns, args.return_field.data_type(), args.number_rows)?,
        };
        answer(out, &args.args)
    }
}

/// Each argument as a column of the call's rows.
fn per_row(args: &ScalarFunctionArgs) -> Result<Vec<ArrayRef>> { args.args.iter().map(|a| a.to_array(args.number_rows)).collect() }

/// `out` as the answer: a scalar when every argument is one, as the arguments were.
fn answer(out: ArrayRef, args: &[ColumnarValue]) -> Result<ColumnarValue> {
    match args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_))) {
        true => Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?)),
        false => Ok(ColumnarValue::Array(out)),
    }
}

/// The type of `divide(a, b)`: DuckDB's common type of the two. A DOUBLE with anything is a DOUBLE, a FLOAT with the rest a
/// FLOAT, a DECIMAL a DOUBLE; two whole numbers of one signedness are the wider, and of mixed signedness the signed one when
/// it is wider than the unsigned, else a BIGINT (a HUGEINT over an unsigned 64-bit, which Pondra has no type for: refused).
fn divide_type(a: &DataType, b: &DataType) -> Result<DataType> {
    if [a, b].contains(&&DataType::Float64) {
        return Ok(DataType::Float64);
    }
    if [a, b].contains(&&DataType::Float32) {
        return Ok(DataType::Float32);
    }
    let (Some((bits_a, signed_a)), Some((bits_b, signed_b))) = (whole(a), whole(b)) else { return Ok(DataType::Float64) };
    Ok(match (signed_a, signed_b) {
        (true, true) | (false, false) => int_type(bits_a.max(bits_b), signed_a),
        _ => {
            let (signed_bits, unsigned_bits) = if signed_a { (bits_a, bits_b) } else { (bits_b, bits_a) };
            if signed_bits > unsigned_bits {
                int_type(signed_bits, true)
            } else if unsigned_bits == 64 {
                return plan_err!("divide of {a} and {b} is a HUGEINT, which Pondra does not have");
            } else {
                DataType::Int64
            }
        }
    })
}

/// A whole number type's width in bits and whether it is signed (None for any other type).
fn whole(t: &DataType) -> Option<(u32, bool)> {
    Some(match t {
        DataType::Int8 => (8, true),
        DataType::Int16 => (16, true),
        DataType::Int32 => (32, true),
        DataType::Int64 => (64, true),
        DataType::UInt8 => (8, false),
        DataType::UInt16 => (16, false),
        DataType::UInt32 => (32, false),
        DataType::UInt64 => (64, false),
        _ => return None,
    })
}

/// The whole number type of a width and signedness (64 bits for any width past 32).
fn int_type(bits: u32, signed: bool) -> DataType {
    match (bits, signed) {
        (8, true) => DataType::Int8,
        (16, true) => DataType::Int16,
        (32, true) => DataType::Int32,
        (_, true) => DataType::Int64,
        (8, false) => DataType::UInt8,
        (16, false) => DataType::UInt16,
        (32, false) => DataType::UInt32,
        (_, false) => DataType::UInt64,
    }
}

/// `divide(a, b)`: the quotient in `ty` (see `divide_type`), a whole one truncated as DuckDB's. A zero divisor under a
/// value is refused (22012), a NULL on either side is a NULL.
fn divide(columns: &[ArrayRef], ty: &DataType) -> Result<ArrayRef> {
    let (a, b) = (cast(&columns[0], ty)?, cast(&columns[1], ty)?);
    match ty {
        DataType::Int8 => quotients::<Int8Type>(&a, &b, i8::checked_div),
        DataType::Int16 => quotients::<Int16Type>(&a, &b, i16::checked_div),
        DataType::Int32 => quotients::<Int32Type>(&a, &b, i32::checked_div),
        DataType::Int64 => quotients::<Int64Type>(&a, &b, i64::checked_div),
        DataType::UInt8 => quotients::<UInt8Type>(&a, &b, u8::checked_div),
        DataType::UInt16 => quotients::<UInt16Type>(&a, &b, u16::checked_div),
        DataType::UInt32 => quotients::<UInt32Type>(&a, &b, u32::checked_div),
        DataType::UInt64 => quotients::<UInt64Type>(&a, &b, u64::checked_div),
        DataType::Float32 => quotients::<Float32Type>(&a, &b, |x, y| Some(x / y)),
        _ => quotients::<Float64Type>(&a, &b, |x, y| Some(x / y)),
    }
}

/// Each pair of `a` and `b`'s values divided by `div` (None where it overflows): a zero divisor is refused (22012), where
/// the dividend is there to divide.
fn quotients<T: ArrowPrimitiveType>(a: &ArrayRef, b: &ArrayRef, div: fn(T::Native, T::Native) -> Option<T::Native>) -> Result<ArrayRef>
where
    T::Native: Default + PartialEq,
{
    let mut out: Vec<Option<T::Native>> = Vec::with_capacity(a.len());
    for (x, y) in a.as_primitive::<T>().iter().zip(b.as_primitive::<T>().iter()) {
        out.push(match (x, y) {
            (Some(_), Some(y)) if y == T::Native::default() => return Err(for_datafusion(coded("22012", "Division by zero"))),
            (Some(x), Some(y)) => Some(div(x, y).ok_or_else(|| for_datafusion(coded("22003", "integer out of range")))?),
            _ => None,
        });
    }
    Ok(Arc::new(out.into_iter().collect::<PrimitiveArray<T>>()))
}

/// The bytes of a string of 0s and 1s, eight digits to a byte, the last byte the string's last eight (the first padded with 0s).
fn bits_to_bytes(s: &str) -> Result<Vec<u8>> {
    if let Some(c) = s.chars().find(|c| *c != '0' && *c != '1') {
        return Err(for_datafusion(coded("22P02", format!("from_binary('{s}'): '{c}' is not a binary digit"))));
    }
    let bits = format!("{}{s}", "0".repeat((8 - s.len() % 8) % 8));
    Ok(bits.as_bytes().chunks(8).map(|byte| byte.iter().fold(0u8, |v, b| v * 2 + (b - b'0'))).collect())
}

/// `from_binary(s)`: the bytes of the bits, as `from_binary('0110')` is \x06 and `'1000000001'` is \x02\x01.
fn from_binary(s: &ArrayRef) -> Result<ArrayRef> {
    let text = cast(s, &DataType::Utf8)?;
    let mut bytes: Vec<Option<Vec<u8>>> = Vec::with_capacity(text.len());
    for x in text.as_string::<i32>().iter() {
        bytes.push(x.map(bits_to_bytes).transpose()?);
    }
    Ok(Arc::new(BinaryArray::from(bytes.iter().map(|b| b.as_deref()).collect::<Vec<Option<&[u8]>>>())))
}

/// `to_binary(x)`: the bits of an integer (a negative one's 64 bits), or of a text's bytes, eight bits each.
fn to_binary(x: &ArrayRef) -> Result<ArrayRef> {
    let out: Vec<Option<String>> = match x.data_type() {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            let text = cast(x, &DataType::Utf8)?;
            text.as_string::<i32>().iter().map(|s| s.map(|s| s.bytes().map(|b| format!("{b:08b}")).collect::<String>())).collect()
        }
        _ => {
            let int = cast(x, &DataType::Int64)?;
            int.as_primitive::<Int64Type>().iter().map(|v| v.map(|v| format!("{:b}", v as u64))).collect()
        }
    };
    Ok(Arc::new(out.into_iter().collect::<StringArray>()))
}

/// `error(msg)`: refused with `msg` as its words (P0001) when a row reaches it, so a CASE that skips it never does; a NULL
/// `msg` is a NULL, as in DuckDB 2.0. Postgres's words for a setting that isn't there keep its code: `set::show` raises them so,
/// for a name that only `pondra.settings` can say it has.
fn raise(msg: &ArrayRef) -> Result<ArrayRef> {
    let text = cast(msg, &DataType::Utf8)?;
    match text.as_string::<i32>().iter().flatten().next() {
        Some(why) => Err(for_datafusion(coded(if why.starts_with("unrecognized configuration parameter ") { "42704" } else { "P0001" }, why))),
        None => Ok(new_null_array(&DataType::Null, msg.len())),
    }
}

const EIGHTHS: [char; 8] = [' ', '▏', '▎', '▍', '▌', '▋', '▊', '▉'];

/// `bar(x, min, max, width)`: `width` characters (its whole part), full blocks to x's place between min and max, then a block
/// of the eighths left over, then spaces. x at or below min is all spaces, at or above max all blocks. A width under 1 or past
/// 1000, or not a number, is refused (22003), as in DuckDB: the answer is built in one call, which the memory watch can't stop.
fn bar(columns: &[ArrayRef]) -> Result<ArrayRef> {
    let at = |i: usize| -> Result<Vec<Option<f64>>> { Ok(cast(&columns[i], &DataType::Float64)?.as_primitive::<Float64Type>().iter().collect()) };
    let (x, lo, hi) = (at(0)?, at(1)?, at(2)?);
    let width = if columns.len() == 4 { at(3)? } else { vec![Some(80.0); x.len()] };
    let mut out: Vec<Option<String>> = Vec::with_capacity(x.len());
    for i in 0..x.len() {
        out.push(match (x[i], lo[i], hi[i], width[i]) {
            (Some(x), Some(lo), Some(hi), Some(width)) => Some(one_bar(x, lo, hi, width)?),
            _ => None,
        });
    }
    Ok(Arc::new(out.into_iter().collect::<StringArray>()))
}

fn one_bar(x: f64, lo: f64, hi: f64, width: f64) -> Result<String> {
    if !width.is_finite() {
        return Err(for_datafusion(coded("22003", "Max bar width must not be NaN or infinity")));
    }
    if width < 1.0 {
        return Err(for_datafusion(coded("22003", "Max bar width must be >= 1")));
    }
    if width > 1000.0 {
        return Err(for_datafusion(coded("22003", "Max bar width must be <= 1000")));
    }
    let total = width.floor() as usize;
    if x <= lo {
        return Ok(" ".repeat(total));
    }
    if x >= hi {
        return Ok("█".repeat(total));
    }
    let steps = width * (x - lo) / (hi - lo);
    let full = steps.floor();
    let eighths = ((steps - full) * 8.0).floor() as usize;
    let mut out = "█".repeat(full as usize);
    let mut used = full as usize;
    if used < total && eighths > 0 {
        out.push(EIGHTHS[eighths]);
        used += 1;
    }
    out.push_str(&" ".repeat(total.saturating_sub(used)));
    Ok(out)
}

/// `map_concat(m1, m2, …)`: the entries of all the maps in one, a key's later value winning, at the place of its first. A NULL
/// map is none of them, and a row that is NULL in every map is NULL.
fn map_concat(columns: &[ArrayRef], ty: &DataType, rows: usize) -> Result<ArrayRef> {
    let DataType::Map(entries, sorted) = ty else { return plan_err!("map_concat answers a MAP") };
    let DataType::Struct(pair) = entries.data_type() else { return plan_err!("a MAP's entries are pairs") };
    let maps = columns.iter().map(|c| cast(c, ty)).collect::<Result<Vec<_>, _>>()?;
    let (mut keys, mut values, mut offsets, mut valid) = (Vec::new(), Vec::new(), vec![0i32], Vec::with_capacity(rows));
    for row in 0..rows {
        let (mut ks, mut vs, mut at) = (Vec::new(), Vec::new(), HashMap::new());
        for m in &maps {
            let m = m.as_map();
            if m.is_null(row) {
                continue;
            }
            let e = m.value(row);
            for j in 0..e.len() {
                let (k, v) = (ScalarValue::try_from_array(e.column(0), j)?, ScalarValue::try_from_array(e.column(1), j)?);
                match at.get(&k) {
                    Some(&p) => vs[p] = v,
                    None => {
                        at.insert(k.clone(), ks.len());
                        ks.push(k);
                        vs.push(v);
                    }
                }
            }
        }
        valid.push(maps.iter().any(|m| !m.is_null(row)));
        keys.extend(ks);
        values.extend(vs);
        offsets.push(keys.len() as i32);
    }
    let (k, v) = match keys.is_empty() {
        true => (new_empty_array(pair[0].data_type()), new_empty_array(pair[1].data_type())),
        false => (ScalarValue::iter_to_array(keys)?, ScalarValue::iter_to_array(values)?),
    };
    let pairs = StructArray::try_new(pair.clone(), vec![k, v], None)?;
    Ok(Arc::new(MapArray::try_new(entries.clone(), OffsetBuffer::new(offsets.into()), pairs, Some(NullBuffer::from(valid)), *sorted)?))
}

#[cfg(test)]
mod tests {
    use crate::engine::{session, sql};
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::SessionConfig;
    use std::sync::Arc;

    /// The answer to `sql_text` as the table prints it (an error, a refusal, as it is).
    async fn shown(sql_text: &str) -> anyhow::Result<String> {
        let ctx = session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let batches = sql(&ctx, sql_text).await?.collect().await?;
        Ok(pretty_format_batches(&batches)?.to_string())
    }

    #[tokio::test]
    async fn divide_is_whole_for_whole_numbers_and_a_double_otherwise() {
        assert!(shown("SELECT divide(7, 2) AS a, divide(-7, 2) AS b, divide(7.5, 2) AS c").await.unwrap().contains("| 3 | -3 | 3.75 |"));
        assert!(shown("SELECT divide(7, 0) AS a").await.is_err());
        // (DuckDB 2.0: the arguments' common type; SMALLINT / SMALLINT is a SMALLINT, SMALLINT / UINTEGER a BIGINT. The UINTEGER
        // is arrow_cast's here: this session reads SQL without the server's names for types)
        assert!(shown("SELECT divide(CAST(7 AS SMALLINT), CAST(2 AS SMALLINT)) AS a, arrow_typeof(divide(CAST(7 AS SMALLINT), CAST(2 AS SMALLINT))) AS t").await.unwrap().contains("| 3 | Int16 |"));
        assert!(shown("SELECT divide(CAST(7 AS SMALLINT), arrow_cast(2, 'UInt32')) AS a, arrow_typeof(divide(CAST(7 AS SMALLINT), arrow_cast(2, 'UInt32'))) AS t").await.unwrap().contains("| 3 | Int64 |"));
        assert!(shown("SELECT divide(CAST(7 AS FLOAT), CAST(2 AS FLOAT)) AS a, arrow_typeof(divide(CAST(7 AS FLOAT), CAST(2 AS FLOAT))) AS t").await.unwrap().contains("| 3.5 | Float32 |"));
        assert!(shown("SELECT divide(CAST(7 AS INTEGER), CAST(2 AS DOUBLE)) AS a, arrow_typeof(divide(CAST(7 AS INTEGER), CAST(2 AS DOUBLE))) AS t").await.unwrap().contains("| 3.5 | Float64 |"));
        assert!(shown("SELECT divide(CAST(NULL AS SMALLINT), CAST(2 AS SMALLINT)) AS a, arrow_typeof(divide(CAST(NULL AS SMALLINT), CAST(2 AS SMALLINT))) AS t").await.unwrap().contains("| Int16 |"));
        assert!(shown("SELECT divide(CAST(NULL AS INTEGER), 0) AS a").await.unwrap().contains("|   |"));
        assert!(shown("SELECT divide(CAST(7 AS SMALLINT), CAST(0 AS SMALLINT)) AS a").await.is_err());
    }

    #[tokio::test]
    async fn bits_bars_and_raises_are_duckdbs() {
        assert!(shown("SELECT to_binary(5) AS b, to_binary(-1) AS c").await.unwrap().contains("| 101 "));
        assert!(shown("SELECT bar(5, 0, 10, 10) AS a, bar(3.3, 0, 10, 10) AS b").await.unwrap().contains("█████     "));
        assert!(shown("SELECT CASE WHEN false THEN error('x') ELSE 1 END AS a").await.unwrap().contains("| 1 |"));
        assert!(shown("SELECT error('boom') AS a").await.is_err());
        assert!(shown("SELECT error(NULL) AS a, 1 AS b").await.unwrap().contains("|   | 1 |")); // (DuckDB 2.0: NULL)
    }
}
