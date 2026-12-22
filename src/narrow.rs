//! A column held in memory in fewer bytes than its type takes. Each batch's whole numbers (integers, dates, times,
//! decimals) are kept as their distance from the batch's least, in the one, two or four bytes the farthest needs:
//! TPC-H's `l_extendedprice` is 16 bytes a row to a query and 4 here, its `l_discount` 1.
//!
//! A query reads a batch made wide again (`wide`), and that is faster than reading the wide one from memory was: fewer
//! bytes come from memory, and the wide batch is made and read in the core's own cache. Summing 30 million rows of a
//! decimal, four threads at once, took 3.0 ns a row wide in memory and 0.8 to 1.6 narrow; of a BIGINT, 1.1 and 0.4 to 1.0.
use crate::scan::Bounds;
use datafusion::arrow::array::{make_array, Array, ArrayData, ArrayRef, AsArray, UInt16Array, UInt32Array, UInt8Array};
use datafusion::arrow::buffer::{BooleanBuffer, Buffer, NullBuffer};
use datafusion::arrow::datatypes::{ArrowNativeType, DataType, UInt16Type, UInt32Type, UInt8Type};
use datafusion::arrow::error::ArrowError;

/// The bytes of a value of a whole-number type, as the signed number of their width: two such numbers add and subtract
/// alike signed or not, so a date, a time or a decimal is told by its width alone.
trait Bits: ArrowNativeType {
    /// How far this value is past `least`, no greater than it: None past four bytes.
    fn past(self, least: Self) -> Option<u32>;
    /// The low bytes of how far: all of it for a value of the batch, any number for what a null's slot holds.
    fn low(self, least: Self) -> u32;
    fn plus(self, far: u32) -> Self;
}

macro_rules! bits {
    ($($signed:ty, $unsigned:ty);*) => {$(
        impl Bits for $signed {
            fn past(self, least: Self) -> Option<u32> { u32::try_from(self.wrapping_sub(least) as $unsigned).ok() }
            fn low(self, least: Self) -> u32 { self.wrapping_sub(least) as u32 }
            fn plus(self, far: u32) -> Self { self.wrapping_add(far as $signed) }
        }
    )*};
}
bits!(i16, u16; i32, u32; i64, u64; i128, u128);

/// Runs `$f::<N>($args)` with N the number as wide as the type `$t`, when it has one that may be held narrower.
macro_rules! by_width {
    ($t:expr, $f:ident($($a:expr),*)) => {
        match $t.primitive_width() {
            Some(2) => $f::<i16>($($a),*),
            Some(4) => $f::<i32>($($a),*),
            Some(8) => $f::<i64>($($a),*),
            Some(16) => $f::<i128>($($a),*),
            _ => None,
        }
    };
}

/// A column's arrays, a batch each, whose least and greatest values are `ranges`' (`scan::bounds`): a batch whose
/// distances take fewer bytes than its type comes back as an array of them (a UInt8, UInt16 or UInt32 one, the nulls the
/// same), any other as it was. A column with no ranges (a float, a string) is left as it is.
pub fn narrow(arrays: Vec<ArrayRef>, ranges: Option<&Bounds>) -> Vec<ArrayRef> {
    let Some(ranges) = ranges else { return arrays };
    let (least, most) = (ranges[0].to_data(), ranges[1].to_data());
    arrays.into_iter().enumerate().map(|(i, a)| match least.is_valid(i) {
        true => by_width!(a.data_type(), distances(&a.to_data(), &least, &most, i)).unwrap_or(a),
        false => a, // (all nulls, or no rows)
    }).collect()
}

fn distances<N: Bits>(a: &ArrayData, least: &ArrayData, most: &ArrayData, i: usize) -> Option<ArrayRef> {
    let least = least.buffer::<N>(0)[i];
    let farthest = most.buffer::<N>(0)[i].past(least)?;
    let far = a.buffer::<N>(0)[..a.len()].iter().map(|v| v.low(least));
    let nulls = a.nulls().cloned();
    Some(match (farthest, size_of::<N>()) {
        (0..=0xff, 2..) => std::sync::Arc::new(UInt8Array::new(far.map(|d| d as u8).collect(), nulls)),
        (0..=0xffff, 4..) => std::sync::Arc::new(UInt16Array::new(far.map(|d| d as u16).collect(), nulls)),
        (_, 8..) => std::sync::Arc::new(UInt32Array::new(far.collect(), nulls)),
        _ => return None,
    })
}

/// Batch `i` of a column of type `of`, as a query reads it: `array` is what `narrow` made of it, with the same `ranges`.
/// (A batch made wide shares nothing with the narrow one, its nulls neither: a query that keeps it keeps none of the cache's.)
pub fn wide(array: &ArrayRef, of: &DataType, ranges: Option<&Bounds>, i: usize) -> Result<ArrayRef, ArrowError> {
    let Some(ranges) = ranges.filter(|_| array.data_type() != of) else { return Ok(array.clone()) };
    let least = ranges[0].to_data();
    let Some(values) = by_width!(of, values(array, &least, i)) else {
        return Err(ArrowError::InvalidArgumentError(format!("a {of} batch held as {}", array.data_type())));
    };
    let nulls = array.nulls().map(|n| NullBuffer::new(BooleanBuffer::new(Buffer::from(n.buffer().as_slice()), n.offset(), n.len())));
    Ok(make_array(ArrayData::builder(of.clone()).len(array.len()).add_buffer(values).nulls(nulls).build()?))
}

fn values<N: Bits>(array: &ArrayRef, least: &ArrayData, i: usize) -> Option<Buffer> {
    let least = least.buffer::<N>(0)[i];
    fn past<N: Bits, D: Copy + Into<u32>>(far: &[D], least: N) -> Buffer { Buffer::from_vec(far.iter().map(|&d| least.plus(d.into())).collect::<Vec<N>>()) }
    Some(match array.data_type() {
        DataType::UInt8 => past(array.as_primitive::<UInt8Type>().values(), least),
        DataType::UInt16 => past(array.as_primitive::<UInt16Type>().values(), least),
        DataType::UInt32 => past(array.as_primitive::<UInt32Type>().values(), least),
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Date32Array, Decimal128Array, Float64Array, Int16Array, Int32Array, Int64Array, TimestampMicrosecondArray, UInt64Array};
    use std::sync::Arc;

    /// Every whole-number type comes back as it was, with its nulls, from as few bytes as its batch's values need: at the
    /// ends of its type, where a distance passes what the type itself can say, and past four bytes, where it stays as it is.
    #[test]
    fn a_batch_held_narrow_is_read_as_it_was() {
        let decimal = |v: Vec<Option<i128>>| Arc::new(Decimal128Array::from(v).with_precision_and_scale(38, 2).unwrap()) as ArrayRef;
        let some = |v: &[i64]| v.iter().map(|&v| Some(v)).collect::<Vec<_>>();
        let cases: Vec<(ArrayRef, DataType)> = vec![
            (Arc::new(Int64Array::from(vec![Some(-3), None, Some(252)])), DataType::UInt8),
            (Arc::new(Int64Array::from(some(&[-3, 253]))), DataType::UInt16),
            (Arc::new(Int64Array::from(some(&[i64::MIN, i64::MIN + 65_535]))), DataType::UInt16),
            (Arc::new(Int64Array::from(some(&[i64::MIN, i64::MIN + 65_536]))), DataType::UInt32),
            (Arc::new(Int64Array::from(some(&[-1, u32::MAX as i64 - 1]))), DataType::UInt32),
            (Arc::new(Int64Array::from(some(&[-1, u32::MAX as i64]))), DataType::Int64),
            (Arc::new(Int64Array::from(some(&[i64::MIN, i64::MAX]))), DataType::Int64),
            (Arc::new(Int64Array::from(some(&[7, 7, 7]))), DataType::UInt8),
            (Arc::new(Int64Array::from(vec![None, None])), DataType::Int64),
            (Arc::new(Int64Array::from(Vec::<i64>::new())), DataType::Int64),
            (Arc::new(UInt64Array::from(vec![u64::MAX - 9, u64::MAX, u64::MAX - 3])), DataType::UInt8),
            (Arc::new(UInt64Array::from(vec![0, u64::MAX])), DataType::UInt64),
            (Arc::new(UInt64Array::from(vec![i64::MAX as u64 - 1, i64::MAX as u64 + 300])), DataType::UInt16),
            (Arc::new(Int32Array::from(vec![i32::MIN, i32::MIN + 255])), DataType::UInt8),
            (Arc::new(Int32Array::from(vec![i32::MIN, i32::MAX])), DataType::Int32),
            (Arc::new(Int16Array::from(vec![i16::MAX, i16::MAX - 255])), DataType::UInt8),
            (Arc::new(Int16Array::from(vec![0, 256])), DataType::Int16),
            (Arc::new(Date32Array::from(vec![Some(9_000), None, Some(11_500)])), DataType::UInt16),
            (Arc::new(TimestampMicrosecondArray::from(vec![1_700_000_000_000_000, 1_700_000_060_000_000]).with_timezone("UTC")), DataType::UInt32),
            (decimal(vec![Some(-150), None, Some(105)]), DataType::UInt8),
            (decimal(vec![Some(-(10i128.pow(37))), Some(-(10i128.pow(37)) + 70_000)]), DataType::UInt32),
            (decimal(vec![Some(5), Some((1i128 << 64) + 5)]), DataType::Decimal128(38, 2)), // (a distance whose low bytes are 0)
            (decimal(vec![Some(-(10i128.pow(37))), Some(10i128.pow(37))]), DataType::Decimal128(38, 2)),
            (Arc::new(Float64Array::from(vec![1.0, 2.0])), DataType::Float64),
        ];
        for (a, held_as) in cases {
            let ranges = crate::scan::bounds(std::slice::from_ref(&a));
            let held = narrow(vec![a.clone()], ranges.as_ref()).remove(0);
            assert_eq!(held.data_type(), &held_as, "{a:?}");
            let read = wide(&held, a.data_type(), ranges.as_ref(), 0).unwrap();
            assert_eq!(&read, &a);
            assert_eq!(read.null_count(), a.null_count());
        }
    }

    /// Each batch by its own least and farthest: a sorted key's batches two bytes a row, though the column needs four. A slice's rows are its own.
    #[test]
    fn each_batch_is_as_narrow_as_its_own_values() {
        let all: ArrayRef = Arc::new(Int64Array::from_iter_values((0..100_000).map(|i| i * 5)));
        let batches: Vec<ArrayRef> = (0..4).map(|i| all.slice(i * 8_192, 8_192)).chain([Arc::new(Int64Array::from(vec![0, i64::MAX])) as ArrayRef]).collect();
        let ranges = crate::scan::bounds(&batches);
        let held = narrow(batches.clone(), ranges.as_ref());
        assert_eq!(held.iter().map(|a| a.data_type().clone()).collect::<Vec<_>>(), [DataType::UInt16, DataType::UInt16, DataType::UInt16, DataType::UInt16, DataType::Int64]);
        for (i, (h, b)) in held.iter().zip(&batches).enumerate() {
            assert_eq!(&wide(h, &DataType::Int64, ranges.as_ref(), i).unwrap(), b);
        }
    }
}
