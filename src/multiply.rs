//! A product of two DECIMALs runs in native integers when its values are small. Arrow multiplies them as
//! checked i128s, a call to compiler-rt's `__muloti4` on wasm32 (the browser page), for every row; when
//! both values fit an i64 their product is exact in an i128 and never past 38 digits (2^126 is less than 10^38), so a
//! run of rows is multiplied without a check a row, and one check says that they all fit (`fits`). `Products` puts
//! `pondra_multiply(a, b)` for each `a * b` of two DECIMALs (the same type and nullability, the same answers and overflow
//! errors). A whole number that meets a DECIMAL (`quantity * price`) is handed on as it is, with no cast to a DECIMAL first.
//! Measured on TPC-H SF1 (10-23, 10-24): a page went from 4,542 to 4,365 ms in all, q6 from 124 to 88 ms; a node was level
//! (1.364 s without it, 1.362 and 1.326 s with it, `tools/bench/ab_compare.py`, each loaded first once). So it runs in
//! every form, and a statement has one plan everywhere.
use crate::optimize::rewrite_typed;
use datafusion::arrow::array::{new_null_array, Array, ArrayRef, ArrowNativeTypeOp, AsArray, Decimal128Array};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Decimal128Type, Field, FieldRef, Int64Type};
use datafusion::arrow::error::ArrowError;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{exec_err, plan_err, DFSchema, Result, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, Expr, ExprSchemable, LogicalPlan, Operator, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::optimizer::optimizer::ApplyOrder;
use datafusion::optimizer::{OptimizerConfig, OptimizerRule};
use std::ops::Range;
use std::sync::{Arc, LazyLock};

/// The name of the product's function (EXPLAIN shows it, and the cost rule counts it).
pub(crate) const NAME: &str = "pondra_multiply";

/// The rows multiplied before a look at whether their values all fitted.
const RUN: usize = 1024;

/// What `v` has past its lowest `BITS` bits: 0 where they are all of it.
fn past<const BITS: u32>(v: i128) -> i64 {
    let low = v as i64;
    ((v >> 64) as i64 ^ (low >> 63)) | ((low << (64 - BITS) >> (64 - BITS)) ^ low)
}

/// Puts the products of `rows` after `out`, and says whether they are right: where every value fits `BITS` bits.
fn fits<const BITS: u32>(rows: impl ExactSizeIterator<Item = (i128, i128)>, out: &mut Vec<i128>) -> bool {
    let mut over = 0;
    out.extend(rows.map(|(a, b)| {
        over |= past::<BITS>(a) | past::<BITS>(b);
        if BITS <= 32 { i128::from((a as i64).wrapping_mul(b as i64)) } else { i128::from(a as i64) * i128::from(b as i64) }
    }));
    over == 0
}

/// One product, as arrow's checked multiply has it.
fn times(a: i128, b: i128) -> Result<i128, ArrowError> {
    if past::<64>(a) | past::<64>(b) == 0 {
        return Ok(i128::from(a as i64) * i128::from(b as i64));
    }
    let v = a.mul_checked(b)?; // (arrow's own check and error, left operand first)
    if v.unsigned_abs() < 10u128.pow(38) { Ok(v) } else { Err(ArrowError::ArithmeticOverflow(crate::checked::TOO_WIDE.into())) }
}

/// One side of a product: a column of DECIMALs or of whole numbers, or the one value that every row has.
enum Side<'a> {
    Wide(&'a [i128]),
    Whole(&'a [i64]),
    One(i128),
}

impl<'a> Side<'a> {
    /// `v`, whose values are `column`'s.
    fn of(v: &ColumnarValue, column: &'a ArrayRef) -> Result<Side<'a>> {
        let side = match column.data_type() {
            DataType::Decimal128(..) => Side::Wide(column.as_primitive::<Decimal128Type>().values()),
            DataType::Int64 => Side::Whole(column.as_primitive::<Int64Type>().values()),
            other => return exec_err!("{NAME} takes DECIMALs and whole numbers, not {other}"),
        };
        Ok(if matches!(v, ColumnarValue::Scalar(_)) { Side::One(side.at(0)) } else { side })
    }

    fn at(&self, row: usize) -> i128 {
        match self {
            Side::Wide(v) => v[row],
            Side::Whole(v) => v[row].into(),
            Side::One(v) => *v,
        }
    }
}

/// The products of `rows` rows, NULL where `nulls` says: a run at a time, and from a run with a value past 64 bits on row by row
/// (where one is, more are: a column of long DECIMALs is looked at once a batch, not once a run).
fn products(a: &Side<'_>, b: &Side<'_>, rows: usize, nulls: Option<NullBuffer>) -> Result<Decimal128Array, ArrowError> {
    let (mut out, mut fit) = (Vec::with_capacity(rows), true);
    while fit && out.len() < rows {
        let run = out.len()..(out.len() + RUN).min(rows);
        // (32 bits first where a product of 64 is a call: WebAssembly has none of 128)
        fit = cfg!(target_family = "wasm") && of_run::<32>(a, b, run.clone(), &mut out) || of_run::<64>(a, b, run, &mut out);
    }
    for row in out.len()..rows {
        let null = nulls.as_ref().is_some_and(|n| n.is_null(row)); // (what a NULL's place holds may be anything)
        out.push(if null { 0 } else { times(a.at(row), b.at(row))? });
    }
    Ok(Decimal128Array::new(out.into(), nulls))
}

/// `fits` of one run of two sides, whose rows are taken back out where they don't.
fn of_run<const BITS: u32>(a: &Side<'_>, b: &Side<'_>, run: Range<usize>, out: &mut Vec<i128>) -> bool {
    let whole = |v: &i64| i128::from(*v);
    let right = match (a, b) {
        (Side::Wide(a), Side::Wide(b)) => fits::<BITS>(a[run.clone()].iter().copied().zip(b[run.clone()].iter().copied()), out),
        (Side::Wide(a), Side::Whole(b)) | (Side::Whole(b), Side::Wide(a)) => fits::<BITS>(a[run.clone()].iter().copied().zip(b[run.clone()].iter().map(whole)), out),
        (Side::Wide(a), Side::One(b)) | (Side::One(b), Side::Wide(a)) => fits::<BITS>(a[run.clone()].iter().map(|a| (*a, *b)), out),
        (Side::Whole(a), Side::One(b)) | (Side::One(b), Side::Whole(a)) => fits::<BITS>(a[run.clone()].iter().map(|a| (whole(a), *b)), out),
        (a, b) => fits::<BITS>(run.clone().map(|row| (a.at(row), b.at(row))), out),
    };
    if !right {
        out.truncate(run.start);
    }
    right
}

/// The DECIMAL a value is in a product: itself, or as many digits as a whole number's type has (the DECIMAL that type
/// coercion casts it to).
fn decimal_of(t: &DataType) -> Option<(u8, i8)> {
    match t {
        DataType::Decimal128(digits, scale) => Some((*digits, *scale)),
        DataType::Int16 => Some((5, 0)),
        DataType::Int32 => Some((10, 0)),
        DataType::Int64 => Some((20, 0)),
        _ => None,
    }
}

/// `a * b` of a DECIMAL(p1, s1) and a DECIMAL(p2, s2), either maybe a whole number: arrow's type, DECIMAL(p1 + p2 + 1 at
/// most 38, s1 + s2).
#[derive(Debug, PartialEq, Eq, Hash)]
struct Multiply {
    signature: Signature,
}

impl ScalarUDFImpl for Multiply {
    fn name(&self) -> &str {
        NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        match args.iter().map(decimal_of).collect::<Option<Vec<_>>>().as_deref() {
            Some([(p1, s1), (p2, s2)]) => {
                let scale = s1.saturating_add(*s2); // (arrow refuses a scale past 38, as this does)
                if scale > 38 {
                    return plan_err!("{NAME}: the product's scale would be {scale}, past 38");
                }
                Ok(DataType::Decimal128((p1 + p2 + 1).min(38), scale))
            }
            _ => plan_err!("{NAME} multiplies two DECIMALs, not {args:?}"),
        }
    }

    // (a product of two NOT NULL values is NOT NULL, as `*` is; DataFusion's default calls every result nullable)
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let types: Vec<DataType> = args.arg_fields.iter().map(|f| f.data_type().clone()).collect();
        let nullable = args.arg_fields.iter().any(|f| f.is_nullable());
        Ok(Arc::new(Field::new(NAME, self.return_type(&types)?, nullable)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let out = args.return_field.data_type().clone();
        let DataType::Decimal128(p, s) = out else { return exec_err!("{NAME} makes a DECIMAL, not {out}") };
        let [left, right] = &args.args[..] else { return exec_err!("{NAME} takes two values") };
        let one_row = matches!((left, right), (ColumnarValue::Scalar(_), ColumnarValue::Scalar(_)));
        let rows = if one_row { 1 } else { args.number_rows };
        // (a NULL multiplies to NULLs)
        if [left, right].iter().any(|v| matches!(v, ColumnarValue::Scalar(v) if v.is_null())) {
            return if one_row { Ok(ColumnarValue::Scalar(ScalarValue::try_from(&out)?)) } else { Ok(ColumnarValue::Array(new_null_array(&out, rows))) };
        }
        let (a, b) = (column(left)?, column(right)?);
        let v = products(&Side::of(left, &a)?, &Side::of(right, &b)?, rows, NullBuffer::union(a.nulls(), b.nulls()))?;
        let v = v.with_precision_and_scale(p, s)?;
        Ok(if one_row { ColumnarValue::Scalar(ScalarValue::try_from_array(&v, 0)?) } else { ColumnarValue::Array(Arc::new(v)) })
    }
}

/// A factor's values: whole numbers as 64-bit ones, and a constant's in one row.
fn column(v: &ColumnarValue) -> Result<ArrayRef> {
    let v = v.to_array(1)?;
    Ok(if matches!(v.data_type(), DataType::Int16 | DataType::Int32) { cast(&v, &DataType::Int64)? } else { v })
}

/// One product's function, one definition for every lake. Not registered in any session: no SQL names it, and
/// a name would be a function users could call. `Products` puts it in the plans that need it.
static MULTIPLY: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| Arc::new(ScalarUDF::new_from_impl(Multiply { signature: Signature::any(2, Volatility::Immutable) })));

/// `a * b` of two DECIMALs as `pondra_multiply(a, b)`, wherever a plan has one (after `ScaledLiterals`, which
/// writes a literal at its column's scale first). Only where the call has the product's own type and
/// nullability: an expression that would change type is left as it was.
#[derive(Debug)]
pub struct Products;

impl OptimizerRule for Products {
    fn name(&self) -> &str {
        "pondra_decimal_products"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(&self, plan: LogicalPlan, _: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        rewrite_typed(plan, is_product, product)
    }
}

fn is_product(e: &Expr) -> bool {
    matches!(e, Expr::BinaryExpr(b) if b.op == Operator::Multiply)
}

fn product(e: &Expr, schema: &DFSchema) -> Option<Expr> {
    let Expr::BinaryExpr(b) = e else { return None };
    let decimal = |x: &Expr| matches!(x.get_type(schema), Ok(DataType::Decimal128(..)));
    if b.op != Operator::Multiply || !decimal(&b.left) || !decimal(&b.right) {
        return None;
    }
    // (a whole number as it is, where the DECIMAL it is cast to is the one the product takes it for)
    let factor = |x: &Expr| match x {
        Expr::Cast(c) if c.expr.get_type(schema).is_ok_and(|t| !t.is_decimal() && decimal_of(&t).is_some_and(|(p, s)| *c.field.data_type() == DataType::Decimal128(p, s))) => c.expr.as_ref().clone(),
        x => x.clone(),
    };
    let call = MULTIPLY.call(vec![factor(&b.left), factor(&b.right)]);
    let (_, was) = e.to_field(schema).ok()?;
    let (_, now) = call.to_field(schema).ok()?;
    (now.data_type() == was.data_type() && now.is_nullable() == was.is_nullable()).then_some(call) // (checked, not assumed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::compute::kernels::numeric::mul;

    /// The products of a run of rows, of two columns or of one and a constant, DECIMALs and whole numbers, are arrow's row by
    /// row: values within 32 bits, within 64 and past them, at each side of those edges, in one run and in others, NULLs with
    /// anything in their places, and nothing at all.
    #[test]
    fn a_run_of_products_is_arrows() {
        let mut seed = 7u64;
        let mut next = |below: u64| {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (seed >> 33) % below
        };
        let edges = [0, 1, -1, 1 << 31, (1 << 31) - 1, -(1 << 31), -(1 << 31) - 1, 1 << 63, (1 << 63) - 1, -(1 << 63), -(1 << 63) - 1, 10i128.pow(18)];
        for (rows, wide) in [(0, 0), (1, 1), (1023, 0), (1025, 0), (5000, 0), (5000, 1), (5000, 2500)] {
            let mut decimal = |rows: usize| -> Decimal128Array {
                let v = (0..rows).map(|_| match next(5000) {
                    n if n < wide => edges[next(12) as usize],
                    _ => i128::from(next(1 << 24)) * i128::from(next(100)) - (1 << 30),
                });
                let v: Vec<i128> = v.collect();
                let nulls = NullBuffer::from((0..rows).map(|_| next(10) > 0).collect::<Vec<_>>());
                Decimal128Array::new(v.into(), Some(nulls)).with_precision_and_scale(19, 2).unwrap()
            };
            let (a, b) = (decimal(rows), decimal(rows));
            let whole: Int64Array = b.iter().map(|v| v.and_then(|v| i64::try_from(v).ok())).collect();
            let cast_whole = cast(&whole, &DataType::Decimal128(20, 0)).unwrap();
            let one = |v: i128| Decimal128Array::from(vec![v; rows]).with_precision_and_scale(19, 2).unwrap();
            for (left, right, l, r) in [
                (&a as &dyn Array, &b as &dyn Array, Side::Wide(a.values()), Side::Wide(b.values())),
                (&a, &cast_whole, Side::Wide(a.values()), Side::Whole(whole.values())),
                (&cast_whole, &a, Side::Whole(whole.values()), Side::Wide(a.values())),
                (&a, &one(108), Side::Wide(a.values()), Side::One(108)),
                (&one(-(1 << 63) - 1), &a, Side::One(-(1 << 63) - 1), Side::Wide(a.values())),
                (&cast_whole, &one(150), Side::Whole(whole.values()), Side::One(150)),
                (&one(7), &one(-3), Side::One(7), Side::One(-3)),
            ] {
                let got = products(&l, &r, rows, NullBuffer::union(left.nulls(), right.nulls())).unwrap();
                let want = mul(&left, &right).unwrap();
                let want = want.as_primitive::<Decimal128Type>();
                assert_eq!(got.with_precision_and_scale(want.precision(), want.scale()).unwrap(), *want, "{rows} rows, {wide} of 5,000 at the edges");
            }
        }
    }

    /// A product past 38 digits is refused: past an i128 in arrow's words, the left operand first, else as a sum is.
    #[test]
    fn a_product_past_38_digits_is_refused() {
        let one = |a: i128, b: i128| products(&Side::One(a), &Side::Wide(&[b]), 1, None).map(|v| v.value(0));
        assert_eq!(one(i128::MAX, 2).unwrap_err().to_string(), i128::MAX.mul_checked(2).unwrap_err().to_string());
        assert!(one(10i128.pow(37), 10).unwrap_err().to_string().contains(crate::checked::TOO_WIDE));
        assert_eq!(one(10i128.pow(37), -9).unwrap(), -9 * 10i128.pow(37));
        assert_eq!(one(i64::MIN.into(), i64::MIN.into()).unwrap(), 1 << 126);
        // (a NULL's place may hold anything)
        let past = [i128::MAX, 3];
        let v = products(&Side::Wide(&past), &Side::Wide(&past), 2, Some(NullBuffer::from(vec![false, true]))).unwrap();
        assert!(v.is_null(0) && v.value(1) == 9);
    }

    /// WebAssembly's way, 32 bits first, says of each run what the 64-bit way says where the values fit.
    #[test]
    fn thirty_two_bits_first() {
        let (small, long) = ([5, -(1 << 31), (1 << 31) - 1], [5, 1 << 31, 3]);
        let mut out = vec![];
        assert!(of_run::<32>(&Side::Wide(&small), &Side::Wide(&small), 0..3, &mut out) && out == small.map(|v| v * v));
        assert!(!of_run::<32>(&Side::Wide(&small), &Side::Wide(&long), 0..3, &mut out) && out.is_empty());
    }
}
