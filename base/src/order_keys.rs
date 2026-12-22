//! A key per value whose plain order is SQL's, where DataFusion's order differs (Postgres and DuckDB agree with the key).
//! A NULL inside a struct or a list is the greatest; an interval is its span (`1 day` = `24 hours`); a float's zeros are one
//! and every NaN is the greatest. A nested value's key is its row-format bytes (BINARY), so comparing keys is a byte
//! comparison. `keys` makes them; min and max over them are in `extremes.rs`.

use crate::columnar;
use crate::interval_math::span;
use crate::nested;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BinaryArray};
use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::{ArrowPrimitiveType, DataType, Decimal128Type, FieldRef, Float16Type, Float32Type, Float64Type, IntervalMonthDayNanoType, IntervalUnit};
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::common::Result;
use datafusion::logical_expr::{ScalarUDF, Signature, Volatility};
use std::sync::Arc;

/// Whether a value of type `t` orders by its key and not as it is: an interval, or a nested type the row format takes.
pub fn keyed(t: &DataType) -> bool {
    match t {
        DataType::Interval(IntervalUnit::MonthDayNano) => true,
        DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..) | DataType::Struct(_) | DataType::Map(..) => RowConverter::supports_fields(&[SortField::new(t.clone())]),
        _ => false,
    }
}

/// The type of the keys of a column of `t`: DECIMAL(38, 0) for an interval, BINARY for a nested type, else `t` itself.
pub fn key_type(t: &DataType) -> DataType {
    match t {
        DataType::Interval(IntervalUnit::MonthDayNano) => DataType::Decimal128(38, 0),
        _ if keyed(t) => DataType::Binary,
        _ => t.clone(),
    }
}

/// A column's keys: two values compare as their keys do, NULL for NULL.
pub fn keys(a: &ArrayRef) -> Result<ArrayRef> {
    let t = a.data_type();
    Ok(match t {
        DataType::Float16 | DataType::Float32 | DataType::Float64 => zeroed(&one_nan(a)),
        DataType::Interval(IntervalUnit::MonthDayNano) => span_array(a)?,
        _ if keyed(t) => row_bytes(a)?,
        _ => a.clone(),
    })
}

/// `pondra_order_key(x)`: `keys` as a function over a column (any one argument, Immutable).
pub fn function() -> ScalarUDF {
    columnar::function("pondra_order_key", Signature::any(1, Volatility::Immutable), |t| key_type(&t[0]), |a, _| keys(&a[0]))
}

/// A REAL or DOUBLE column with -0.0 made 0.0 (`x + 0.0` in the root's `zeros_in.rs`, here over the type's default, which is +0.0).
pub fn zeroed(a: &ArrayRef) -> ArrayRef {
    match a.data_type() {
        DataType::Float16 => zeroed_of::<Float16Type>(a),
        DataType::Float32 => zeroed_of::<Float32Type>(a),
        DataType::Float64 => zeroed_of::<Float64Type>(a),
        _ => a.clone(),
    }
}

fn zeroed_of<T: ArrowPrimitiveType>(a: &ArrayRef) -> ArrayRef {
    let zero = T::Native::default();
    Arc::new(a.as_primitive::<T>().unary::<_, T>(|x| if x == zero { zero } else { x }))
}

/// A REAL, DOUBLE or Float16 column with every NaN the one `NAN`, whatever its sign bit; the column as it is when it holds none.
pub fn one_nan(a: &ArrayRef) -> ArrayRef {
    match a.data_type() {
        DataType::Float16 => nans_of::<Float16Type>(a, <Float16Type as ArrowPrimitiveType>::Native::NAN),
        DataType::Float32 => nans_of::<Float32Type>(a, f32::NAN),
        DataType::Float64 => nans_of::<Float64Type>(a, f64::NAN),
        _ => a.clone(),
    }
}

fn nans_of<T: ArrowPrimitiveType>(a: &ArrayRef, nan: T::Native) -> ArrayRef {
    let v = a.as_primitive::<T>();
    if !v.values().iter().any(|x| x != x) {
        return a.clone();
    }
    Arc::new(v.unary::<_, T>(|x| if x != x { nan } else { x }))
}

fn opts() -> SortOptions {
    SortOptions { descending: false, nulls_first: false } // (an inner NULL is the greatest)
}

fn span_array(a: &ArrayRef) -> Result<ArrayRef> {
    let out = a.as_primitive::<IntervalMonthDayNanoType>().unary::<_, Decimal128Type>(span);
    Ok(Arc::new(out.with_precision_and_scale(38, 0)?))
}

/// A nested value's key: `plain(a)` in the row format, NULL where `a` is (the row format writes a NULL as a byte).
fn row_bytes(a: &ArrayRef) -> Result<ArrayRef> {
    let p = plain(a, &plain_type(a.data_type()))?;
    let converter = RowConverter::new(vec![SortField::new_with_options(p.data_type().clone(), opts())])?;
    let bytes = converter.convert_columns(&[p])?.try_into_binary()?;
    Ok(Arc::new(BinaryArray::new(bytes.offsets().clone(), bytes.values().clone(), a.logical_nulls())))
}

fn plain_leaf(t: &DataType) -> bool {
    matches!(t, DataType::Float16 | DataType::Float32 | DataType::Float64 | DataType::Interval(IntervalUnit::MonthDayNano))
}

/// `a` with each leaf that has more than one spelling of one value made plain, as `to` (`plain_type`) types it: a float
/// `zeroed(one_nan)`, an interval its span, a nested value's children the same. A type with no such leaf is `a` as it is.
fn plain(a: &ArrayRef, to: &DataType) -> Result<ArrayRef> {
    match a.data_type() {
        DataType::Float16 | DataType::Float32 | DataType::Float64 => Ok(zeroed(&one_nan(a))),
        DataType::Interval(IntervalUnit::MonthDayNano) => span_array(a),
        t if nested::holds(t, &plain_leaf) => nested::rebuilt(a, to, &|c, t| plain(c, t)),
        _ => Ok(a.clone()),
    }
}

/// `t` with each interval leaf a DECIMAL(38, 0), changed under exactly the types `nested::rebuilt` walks.
fn plain_type(t: &DataType) -> DataType {
    fn field(f: &FieldRef) -> FieldRef {
        Arc::new(f.as_ref().clone().with_data_type(plain_type(f.data_type())))
    }
    match t {
        DataType::Interval(IntervalUnit::MonthDayNano) => DataType::Decimal128(38, 0),
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(field).collect()),
        DataType::List(f) => DataType::List(field(f)),
        DataType::LargeList(f) => DataType::LargeList(field(f)),
        DataType::FixedSizeList(f, n) => DataType::FixedSizeList(field(f), *n),
        DataType::Map(f, sorted) => DataType::Map(field(f), *sorted),
        DataType::Dictionary(k, v) => DataType::Dictionary(k.clone(), Box::new(plain_type(v))),
        _ => t.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Float64Array, Int64Array, ListArray, StructArray};
    use datafusion::arrow::datatypes::{Field, Fields, Int64Type};
    use datafusion::prelude::SessionContext;
    use futures::executor::block_on;
    use std::cmp::Ordering;

    /// The first column of `select v from (values …) as t(v)`.
    fn col(values: &str) -> ArrayRef {
        let ctx = SessionContext::new();
        let df = block_on(ctx.sql(&format!("select v from (values {values}) as t(v)"))).unwrap();
        let batches = block_on(df.collect()).unwrap();
        batches[0].column(0).clone()
    }

    /// The order of rows `i` and `j` of a column, as their keys compare.
    fn cmp(a: &ArrayRef, i: usize, j: usize) -> Option<Ordering> {
        let k = keys(a).unwrap();
        key_at(&k, i).partial_cmp(&key_at(&k, j))
    }

    fn key_at(k: &ArrayRef, i: usize) -> datafusion::common::ScalarValue {
        datafusion::common::ScalarValue::try_from_array(k.as_ref(), i).unwrap()
    }

    /// Each pair (i, j, wanted) of a column's rows compares as wanted.
    fn check(a: &ArrayRef, pairs: &[(usize, usize, Ordering)]) {
        for &(i, j, want) in pairs {
            assert_eq!(cmp(a, i, j), Some(want), "rows {i} and {j}");
        }
    }

    #[test]
    fn keyed_types_and_their_key_types() {
        let s = DataType::Struct(Fields::from(vec![Field::new("x", DataType::Int64, true)]));
        assert!(keyed(&DataType::Interval(IntervalUnit::MonthDayNano)) && keyed(&s));
        assert!(!keyed(&DataType::Int64) && !keyed(&DataType::Float64) && !keyed(&DataType::Utf8));
        assert_eq!(key_type(&DataType::Interval(IntervalUnit::MonthDayNano)), DataType::Decimal128(38, 0));
        assert_eq!(key_type(&s), DataType::Binary);
        assert_eq!(key_type(&DataType::Float64), DataType::Float64);
    }

    #[test]
    fn a_struct_with_a_null_field_orders_the_null_greatest() {
        let a = col("(named_struct('x', 1, 'y', CAST(NULL AS VARCHAR))), (named_struct('x', CAST(NULL AS BIGINT), 'y', 'b')), (named_struct('x', 1, 'y', 'a'))");
        check(&a, &[(0, 1, Ordering::Less), (0, 2, Ordering::Greater), (1, 1, Ordering::Equal)]);
    }

    #[test]
    fn lists_order_a_null_element_greatest() {
        let a = col("(make_array(1)), (make_array(1, CAST(NULL AS BIGINT))), (make_array(1, 2)), (make_array(CAST(NULL AS BIGINT))), (arrow_cast(make_array(), 'List(Int64)'))");
        check(&a, &[(0, 1, Ordering::Less), (2, 1, Ordering::Less), (4, 3, Ordering::Less)]);
    }

    #[test]
    fn a_list_in_a_struct_in_a_list_and_a_map() {
        let a = col("(make_array(named_struct('a', make_array(1)))), (make_array(named_struct('a', make_array(1, CAST(NULL AS BIGINT))))), (make_array(named_struct('a', make_array(1))))");
        check(&a, &[(0, 1, Ordering::Less), (0, 2, Ordering::Equal)]);
        let m = col("(map(make_array('a'), make_array(1))), (map(make_array('a'), make_array(1)))");
        check(&m, &[(0, 1, Ordering::Equal)]);
    }

    #[test]
    fn floats_inside_a_list_zeros_one_nan_the_greatest() {
        let a = col("(make_array(0.0::double)), (make_array(-0.0::double)), (make_array('NaN'::double)), (make_array(-('NaN'::double))), (make_array('inf'::double))");
        check(&a, &[(0, 1, Ordering::Equal), (2, 3, Ordering::Equal), (3, 4, Ordering::Greater)]);
    }

    #[test]
    fn an_interval_is_its_span() {
        let a = col("(make_array(INTERVAL '1 day')), (make_array(INTERVAL '24 hours')), (make_array(INTERVAL '1 month')), (make_array(INTERVAL '30 days'))");
        check(&a, &[(0, 1, Ordering::Equal), (2, 3, Ordering::Equal), (0, 2, Ordering::Less)]);
        let plain = col("(INTERVAL '1 day'), (INTERVAL '24 hours')");
        check(&plain, &[(0, 1, Ordering::Equal)]);
    }

    #[test]
    fn a_plain_float_nan_is_the_greatest_whatever_its_sign() {
        let a = col("(-('NaN'::double)), ('NaN'::double), ('inf'::double), (0.0::double), (-0.0::double)");
        let k = keys(&a).unwrap();
        let f = k.as_primitive::<Float64Type>();
        assert_eq!(f.value(0).to_bits(), f64::NAN.to_bits(), "a -NaN is the one NAN");
        assert_eq!(f.value(0).to_bits(), f.value(1).to_bits());
        assert_eq!(f.value(0).total_cmp(&f.value(2)), Ordering::Greater, "NaN > inf");
        assert_eq!(f.value(3).to_bits(), f.value(4).to_bits(), "-0.0 is 0.0");
        let f32s = Arc::new(datafusion::arrow::array::Float32Array::from(vec![-f32::NAN, f32::INFINITY])) as ArrayRef;
        assert_eq!(keys(&f32s).unwrap().as_primitive::<Float32Type>().value(0).to_bits(), f32::NAN.to_bits());
    }

    #[test]
    fn a_dictionary_inside_a_struct() {
        let a = col("(named_struct('d', arrow_cast('a', 'Dictionary(Int32, Utf8)'))), (named_struct('d', arrow_cast('b', 'Dictionary(Int32, Utf8)'))), (named_struct('d', arrow_cast('a', 'Dictionary(Int32, Utf8)')))");
        check(&a, &[(0, 1, Ordering::Less), (0, 2, Ordering::Equal)]);
    }

    #[test]
    fn sliced_lists_and_maps_key_as_their_rows() {
        let list = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(vec![Some(vec![Some(9)]), Some(vec![Some(1), None]), Some(vec![Some(1)])])) as ArrayRef;
        let full = keys(&list).unwrap();
        let sliced = keys(&list.slice(1, 2)).unwrap();
        assert_eq!(key_at(&sliced, 0), key_at(&full, 1));
        assert_eq!(key_at(&sliced, 1), key_at(&full, 2));
        let m = col("(map(make_array('a', 'b'), make_array(1, 2))), (map(make_array('c'), make_array(3))), (map(make_array('a', 'b'), make_array(1, 2)))");
        let full = keys(&m).unwrap();
        let sliced = keys(&m.slice(1, 2)).unwrap();
        assert_eq!(key_at(&sliced, 0), key_at(&full, 1));
        assert_eq!(key_at(&sliced, 1), key_at(&full, 2));
    }

    #[test]
    fn a_null_value_has_a_null_key_and_zero_rows_have_none() {
        let list = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(vec![Some(vec![Some(1)]), None])) as ArrayRef;
        let k = keys(&list).unwrap();
        assert!(!k.is_null(0) && k.is_null(1));
        assert_eq!(k.len(), 2);
        let empty = list.slice(0, 0);
        assert_eq!(keys(&empty).unwrap().len(), 0);
        let i = Arc::new(Int64Array::from(Vec::<i64>::new())) as ArrayRef;
        assert_eq!(keys(&i).unwrap().len(), 0);
    }

    #[test]
    fn a_struct_of_nulls_and_floats_keys_without_error() {
        let s = StructArray::try_new(Fields::from(vec![Field::new("f", DataType::Float64, true)]), vec![Arc::new(Float64Array::from(vec![Some(-0.0), Some(f64::NAN), None])) as ArrayRef], None).unwrap();
        let k = keys(&(Arc::new(s) as ArrayRef)).unwrap();
        assert_eq!(k.data_type(), &DataType::Binary);
        assert_eq!(k.len(), 3);
    }

    #[test]
    fn function_is_the_keys() {
        let udf = function();
        assert_eq!(udf.name(), "pondra_order_key");
    }
}
