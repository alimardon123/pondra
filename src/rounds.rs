//! `round` of a DECIMAL column to so many places, a batch at once (ADR-205). DataFusion's works out for each row the power of
//! ten it divides by, and divides 128 bits by it twice; here it is worked out once, and a value that fits in 64 bits is
//! divided there, once. What a rounded value is, its type and what else `round` takes stay DataFusion's.
use datafusion::arrow::array::{Array, ArrayRef, ArrowNativeTypeOp, AsArray, PrimitiveArray};
use datafusion::arrow::datatypes::{DataType, Decimal128Type, FieldRef};
use datafusion::common::{Result, ScalarValue};
use datafusion::execution::FunctionRegistry;
use datafusion::logical_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion::logical_expr::{ColumnarValue, Documentation, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature};
use datafusion::prelude::SessionContext;
use std::sync::Arc;

/// How many times `one` (above 1) goes in `v`, to the nearest whole number, and half away from zero.
pub(crate) fn nearest<N: ArrowNativeTypeOp>(v: N, one: N, half: N) -> N {
    let q = v.div_wrapping(one);
    let left = v.sub_wrapping(q.mul_wrapping(one)); // (with the value's sign, and without a second division)
    match () {
        _ if left.is_ge(half) => q.add_wrapping(N::ONE),
        _ if left.is_le(half.neg_wrapping()) => q.sub_wrapping(N::ONE),
        _ => q,
    }
}

/// Each value of `a` through `narrow`, or through `wide` where 64 bits don't hold it.
pub(crate) fn by_64_bits(a: &PrimitiveArray<Decimal128Type>, narrow: impl Fn(i64) -> i128, wide: impl Fn(i128) -> i128) -> PrimitiveArray<Decimal128Type> {
    a.unary(|v| match i64::try_from(v) {
        Ok(v) => narrow(v),
        Err(_) => wide(v),
    })
}

/// `x`, of the type `from`, rounded to `places` as the type `to`, where that drops places and no more: a DECIMAL with fewer places
/// than it had, whose digits always hold the rounded value. None for any other: DataFusion's own.
fn rounded(x: &ArrayRef, places: i32, to: &DataType) -> Option<ArrayRef> {
    let (DataType::Decimal128(p, s), DataType::Decimal128(_, kept)) = (x.data_type(), to) else { return None };
    let dropped = u32::try_from(i32::from(*s).checked_sub(places)?).ok().filter(|n| *n > 0)?;
    if places < 0 || i32::from(*kept) != places || i16::from(*s) > i16::from(*p) {
        return None;
    }
    let one = 10i128.checked_pow(dropped)?;
    let a = x.as_primitive::<Decimal128Type>();
    let wide = |v| nearest(v, one, one / 2);
    let out = match i64::try_from(one) {
        Ok(one) => by_64_bits(a, |v| nearest(v, one, one / 2).into(), wide),
        Err(_) => a.unary(wide),
    };
    Some(Arc::new(out.with_data_type(to.clone())))
}

/// DataFusion's `round`, but for `rounded`'s columns.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Round(Arc<ScalarUDF>);

impl ScalarUDFImpl for Round {
    fn name(&self) -> &str { self.0.name() }
    fn aliases(&self) -> &[String] { self.0.aliases() }
    fn signature(&self) -> &Signature { self.0.signature() }
    fn documentation(&self) -> Option<&Documentation> { self.0.documentation() }
    fn is_strict(&self) -> bool { self.0.is_strict() }
    fn output_ordering(&self, input: &[ExprProperties]) -> Result<SortProperties> { self.0.output_ordering(input) }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> { self.0.return_type(types) }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> { self.0.return_field_from_args(args) }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let places = match &args.args[1..] {
            [] => Some(0),
            [ColumnarValue::Scalar(ScalarValue::Int32(places))] => *places,
            _ => None,
        };
        let column = match &args.args[0] {
            ColumnarValue::Array(x) => places.and_then(|places| rounded(x, places, args.return_field.data_type())),
            ColumnarValue::Scalar(_) => None,
        };
        match column {
            Some(x) => Ok(ColumnarValue::Array(x)),
            None => self.0.invoke_with_args(args),
        }
    }
}

/// Registers `round` in `ctx`, by the name it has.
pub fn register(ctx: &SessionContext) {
    if let Ok(round) = ctx.udf("round") {
        ctx.register_udf(ScalarUDF::new_from_impl(Round(round)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Decimal128Array;
    use datafusion::arrow::datatypes::Field;

    /// Every value is what DataFusion's own `round` makes of it: ties and values beside them, either sign, NULLs, values of 64 bits and
    /// past them, for each number of places kept and dropped, and what is left to DataFusion's.
    #[test]
    fn a_rounded_column_is_what_datafusions_round_makes_of_it() {
        let own = datafusion::functions::math::round();
        let ours = ScalarUDF::new_from_impl(Round(own.clone()));
        let mut quick = 0;
        for (p, s) in [(15u8, 2i8), (18, 16), (38, 16), (38, 38), (38, 20), (9, 0), (5, -2)] {
            let most = 10i128.pow(p.into()) - 1;
            let mut values = vec![None, Some(0), Some(most), Some(-most), Some(i64::MAX.into()), Some(i128::from(i64::MAX) + 1), Some(i64::MIN.into())];
            for d in 1..=u32::from(p) {
                let half = 5 * 10i128.pow(d - 1);
                values.extend([half - 1, half, half + 1, 3 * half - 1, 3 * half].into_iter().flat_map(|v| [Some(v), Some(-v)]));
            }
            values.retain(|v| v.is_none_or(|v| v.abs() <= most));
            let column: ArrayRef = Arc::new(Decimal128Array::from(values).with_precision_and_scale(p, s).unwrap());
            for places in -4..=39 {
                let given = ScalarValue::Int32(Some(places));
                let fields: Vec<FieldRef> = vec![Arc::new(Field::new("x", column.data_type().clone(), true)), Arc::new(Field::new("n", DataType::Int32, false))];
                let field = own.return_field_from_args(ReturnFieldArgs { arg_fields: &fields, scalar_arguments: &[None, Some(&given)] }).unwrap();
                let args = |x: &ArrayRef| ScalarFunctionArgs {
                    args: vec![ColumnarValue::Array(x.clone()), ColumnarValue::Scalar(given.clone())],
                    arg_fields: fields.clone(),
                    number_rows: x.len(),
                    return_field: field.clone(),
                    config_options: Default::default(),
                };
                let of = |f: &ScalarUDF| f.invoke_with_args(args(&column)).and_then(|v| v.to_array(column.len())).map_err(|e| e.to_string());
                assert_eq!(of(&ours), of(&own), "DECIMAL({p}, {s}) to {places} places");
                quick += usize::from(rounded(&column, places, field.data_type()).is_some());
            }
        }
        assert_eq!(quick, 2 + 16 + 16 + 38 + 20, "each number of places kept that drops some");
    }
}
