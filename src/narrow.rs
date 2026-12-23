//! A column held in memory in fewer bytes than its type takes. Each batch's numbers are kept as their distances from the
//! batch's least, in the one, two or four bytes the farthest needs: whole numbers (integers, dates, times, decimals) as
//! they are, and doubles that are decimals of a few places as counts of parts of their last one (`PARTS`). TPC-H's
//! `l_extendedprice` is 16 bytes a row to a query and 4 here, its `l_discount` 1; in doubles 8, and 4 and 1.
//!
//! A query reads a batch made wide again (`wide`), and that is as fast as reading the wide one from memory was, or faster:
//! fewer bytes come from memory, and the wide batch is made and read in the core's own cache. Summing 30 million rows, four
//! threads at once, took of a decimal 3.0 ns a row wide in memory and 0.8 to 1.6 narrow; of a BIGINT 1.1, and 0.4 to 1.0;
//! of a double 1.0, and 0.5 to 0.9.
use crate::scan::Bounds;
use datafusion::arrow::array::{make_array, Array, ArrayData, ArrayRef, AsArray, Float64Array, UInt16Array, UInt32Array, UInt8Array};
use datafusion::arrow::buffer::{BooleanBuffer, Buffer, NullBuffer};
use datafusion::arrow::datatypes::{ArrowNativeType, DataType, Float64Type, UInt16Type, UInt32Type, UInt8Type};
use datafusion::arrow::error::ArrowError;
use std::sync::Arc;

/// What a held batch's values are from.
#[derive(Clone, Copy, Debug)]
pub enum Base {
    /// They are as the column's type has them.
    Itself,
    /// A value is this and its distance, in its type's whole numbers.
    Least(i128),
    /// A value is `(least + distance) * by`, a double.
    Counts { least: f64, by: f64 },
}

/// The bytes of a value of a whole-number type, as the signed number of their width: two such numbers add and subtract
/// alike signed or not, so a date, a time or a decimal is told by its width alone.
trait Bits: ArrowNativeType + Into<i128> {
    /// How far this value is past `least`, no greater than it: None past four bytes.
    fn past(self, least: Self) -> Option<u32>;
    /// The low bytes of how far: all of it for a value of the batch, any number for what a null's slot holds.
    fn low(self, least: Self) -> u32;
    fn plus(self, far: u32) -> Self;
    /// The value `Into<i128>` was given.
    fn of(v: i128) -> Self;
}

macro_rules! bits {
    ($($signed:ty, $unsigned:ty);*) => {$(
        impl Bits for $signed {
            fn past(self, least: Self) -> Option<u32> { u32::try_from(self.wrapping_sub(least) as $unsigned).ok() }
            fn low(self, least: Self) -> u32 { self.wrapping_sub(least) as u32 }
            fn plus(self, far: u32) -> Self { self.wrapping_add(far as $signed) }
            fn of(v: i128) -> Self { v as $signed }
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

/// A column's arrays, a batch each, and what each one's values are from. A batch whose distances take fewer bytes than its
/// type comes back as an array of them (a UInt8, UInt16 or UInt32 one, the nulls the same), any other as it was. `ranges`:
/// the batches' least and greatest values (`scan::bounds`), which a column of whole numbers has.
pub fn narrow(arrays: Vec<ArrayRef>, ranges: Option<&Bounds>) -> (Vec<ArrayRef>, Vec<Base>) {
    let ends = ranges.map(|r| (r[0].to_data(), r[1].to_data()));
    arrays.into_iter().enumerate().map(|(i, a)| {
        let held = match (&ends, a.as_primitive_opt::<Float64Type>()) {
            (Some((least, most)), _) if least.is_valid(i) => by_width!(a.data_type(), distances(&a.to_data(), least, most, i)),
            (None, Some(doubles)) => counts(doubles),
            _ => None, // (all nulls, or no rows; a string)
        };
        held.unwrap_or((a, Base::Itself))
    }).unzip()
}

fn distances<N: Bits>(a: &ArrayData, least: &ArrayData, most: &ArrayData, i: usize) -> Option<(ArrayRef, Base)> {
    let least = least.buffer::<N>(0)[i];
    let farthest = most.buffer::<N>(0)[i].past(least)?;
    let far = a.buffer::<N>(0)[..a.len()].iter().map(|v| v.low(least));
    Some((packed(far, farthest, size_of::<N>(), a.nulls())?, Base::Least(least.into())))
}

/// Distances of `farthest` at most in the fewest bytes that hold them: None when a value's own `width` is no more.
fn packed(far: impl Iterator<Item = u32>, farthest: u32, width: usize, nulls: Option<&NullBuffer>) -> Option<ArrayRef> {
    let nulls = nulls.cloned();
    Some(match (farthest, width) {
        (0..=0xff, 2..) => Arc::new(UInt8Array::new(far.map(|d| d as u8).collect(), nulls)),
        (0..=0xffff, 4..) => Arc::new(UInt16Array::new(far.map(|d| d as u16).collect(), nulls)),
        (_, 8..) => Arc::new(UInt32Array::new(far.collect(), nulls)),
        _ => return None,
    })
}

/// What the doubles of a batch may be decimals of, and the parts its last place is counted in: a price of 0.29 as 29 × 7
/// parts of 1/700. Not as 29 hundredths: 29 × 0.01 is 0.29000000000000004, since the double 0.01 is no hundredth, and
/// dividing by 100, which is right, takes longer than reading the double from memory. The double 1/700 is so near its own
/// that a count times it is the very double the decimal is: its error, of itself, is under 1 / (2^54 × 5^p) for p places, and
/// no decimal of p places comes that near the middle between two doubles. These are the fewest parts that have it so. (Each
/// batch is checked bit for bit all the same, `counted`: a double needn't be the one its decimal is.)
const PARTS: [(f64, f64); 4] = [(1.0, 1.0), (10.0, 31.0), (100.0, 7.0), (1000.0, 367.0)];

/// A batch of doubles as counts of the coarsest parts all of them are (None: they are no such decimals, or too far apart).
fn counts(a: &Float64Array) -> Option<(ArrayRef, Base)> {
    let some = a.value(a.nulls().map_or(Some(0), |n| n.valid_indices().next()).filter(|&i| i < a.len())?);
    let told: Vec<f64>;
    let values: &[f64] = match a.nulls().filter(|n| n.null_count() > 0) {
        Some(n) => {
            told = a.values().iter().zip(n).map(|(&v, there)| if there { v } else { some }).collect(); // (what a null's slot holds is no value)
            &told
        }
        None => a.values(),
    };
    PARTS.iter().find_map(|&(places, parts)| counted(values, places, parts, a.nulls()))
}

fn counted(values: &[f64], places: f64, parts: f64, nulls: Option<&NullBuffer>) -> Option<(ArrayRef, Base)> {
    const ROUNDS: f64 = 6_755_399_441_055_744.0; // (2^52 + 2^51: a number added to it is rounded to a whole one)
    let by = 1.0 / (places * parts);
    let count = |v: f64| ((v * places + ROUNDS) - ROUNDS) * parts;
    // (a few at a time, so doubles that aren't are told at once and the check runs several a step. Past 2^51 `ROUNDS` no longer
    // rounds, and a half would be told as whole; under it each sum here and in `doubles` is a whole number a double holds. No
    // NaN is under it, and -0.0 comes back 0.0)
    let told = |some: &[f64]| some.iter().fold(true, |told, &v| told & (count(v).abs() <= TWO_52 / 2.0) & ((count(v) * by).to_bits() == v.to_bits()));
    if !values.chunks(64).all(told) {
        return None;
    }
    let (least, most) = values.iter().fold((f64::INFINITY, f64::NEG_INFINITY), |(l, m), &v| (l.min(count(v)), m.max(count(v))));
    if most - least > u32::MAX as f64 {
        return None;
    }
    let far = values.iter().map(|&v| (count(v) - least) as u32);
    Some((packed(far, (most - least) as u32, size_of::<f64>(), nulls)?, Base::Counts { least, by }))
}

/// 2^52: from it to twice it, a double's last bit is 1.
const TWO_52: f64 = 4_503_599_627_370_496.0;

/// A batch of a column of type `of` as a query reads it: `array` is what `narrow` made of it, its values `from` there.
/// (A batch made wide shares nothing with the narrow one, its nulls neither: a query that keeps it keeps none of the cache's.)
pub fn wide(array: &ArrayRef, of: &DataType, from: Base) -> Result<ArrayRef, ArrowError> {
    let values = match from {
        Base::Itself => return Ok(array.clone()),
        Base::Least(least) => by_width!(of, whole(array, least)),
        Base::Counts { least, by } => doubles(array, least, by),
    };
    let values = values.ok_or_else(|| ArrowError::InvalidArgumentError(format!("a {of} batch held as {}", array.data_type())))?;
    let nulls = array.nulls().map(|n| NullBuffer::new(BooleanBuffer::new(Buffer::from(n.buffer().as_slice()), n.offset(), n.len())));
    Ok(make_array(ArrayData::builder(of.clone()).len(array.len()).add_buffer(values).nulls(nulls).build()?))
}

/// Each distance `array` holds put through `$to`.
macro_rules! each {
    ($array:expr, $to:expr) => {
        match $array.data_type() {
            DataType::UInt8 => Some(Buffer::from_vec($array.as_primitive::<UInt8Type>().values().iter().map(|&d| $to(u32::from(d))).collect::<Vec<_>>())),
            DataType::UInt16 => Some(Buffer::from_vec($array.as_primitive::<UInt16Type>().values().iter().map(|&d| $to(u32::from(d))).collect::<Vec<_>>())),
            DataType::UInt32 => Some(Buffer::from_vec($array.as_primitive::<UInt32Type>().values().iter().map(|&d| $to(d)).collect::<Vec<_>>())),
            _ => None,
        }
    };
}

fn whole<N: Bits>(array: &ArrayRef, least: i128) -> Option<Buffer> {
    let least = N::of(least);
    each!(array, |d: u32| least.plus(d))
}

fn doubles(array: &ArrayRef, least: f64, by: f64) -> Option<Buffer> {
    // (a distance as the low bits of 2^52 is 2^52 and the distance: a step less than turning it into a double)
    let less = TWO_52 - least;
    each!(array, |d: u32| (f64::from_bits(TWO_52.to_bits() | u64::from(d)) - less) * by)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Date32Array, Decimal128Array, Int16Array, Int32Array, Int64Array, TimestampMicrosecondArray, UInt64Array};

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
        ];
        for (a, held_as) in cases {
            let ranges = crate::scan::bounds(std::slice::from_ref(&a));
            let (held, from) = narrow(vec![a.clone()], ranges.as_ref());
            assert_eq!(held[0].data_type(), &held_as, "{a:?}");
            let read = wide(&held[0], a.data_type(), from[0]).unwrap();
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
        let (held, from) = narrow(batches.clone(), ranges.as_ref());
        assert_eq!(held.iter().map(|a| a.data_type().clone()).collect::<Vec<_>>(), [DataType::UInt16, DataType::UInt16, DataType::UInt16, DataType::UInt16, DataType::Int64]);
        for ((h, from), b) in held.iter().zip(from).zip(&batches) {
            assert_eq!(&wide(h, &DataType::Int64, from).unwrap(), b);
        }
    }

    /// Doubles that are decimals of up to three places come back the very doubles they were, from counts in one, two or four
    /// bytes; those that aren't, those too far apart and those a count can't say (-0.0, NaN, an infinity) stay as they are.
    #[test]
    fn doubles_that_are_decimals_are_held_as_counts() {
        let read = |a: Float64Array| {
            let (held, from) = narrow(vec![Arc::new(a.clone())], None);
            let read = wide(&held[0], &DataType::Float64, from[0]).unwrap();
            let bits = |a: &Float64Array| a.iter().map(|v| v.map(f64::to_bits)).collect::<Vec<_>>();
            assert_eq!(bits(read.as_primitive::<Float64Type>()), bits(&a), "{a:?}");
            held[0].data_type().clone()
        };
        let of = |v: &[f64]| read(Float64Array::from(v.to_vec()));
        assert_eq!(of(&[0.0, 0.04, 0.1, 0.07]), DataType::UInt8); // (a discount)
        assert_eq!(of(&[1.0, 50.0, 17.0]), DataType::UInt8); // (a quantity)
        assert_eq!(of(&[-0.5, 0.25, 90.0]), DataType::UInt16);
        assert_eq!(of(&[901.0, 104_949.5, 33_078.94, -12.01]), DataType::UInt32); // (prices)
        assert_eq!(of(&[23.417, 24.001]), DataType::UInt32);
        assert_eq!(of(&[1e15, 1e15 + 3.0]), DataType::UInt8);
        for wide in [&[0.1234, 1.0][..], &[1.0 / 3.0], &[0.0, -0.0], &[f64::NAN, 1.0], &[f64::INFINITY, 1.0], &[0.0, 1e10], &[1e300, 1e300], &[4_503_599_627_370_496.0; 2], &[-2_251_799_813_685_250.0, -2_251_799_813_685_248.5], &[0.29000000000000004, 0.29]] {
            assert_eq!(of(wide), DataType::Float64, "{wide:?}");
        }
        assert_eq!(read(Float64Array::from(vec![None, Some(0.29), None, Some(1.05)])), DataType::UInt16);
        // (whatever a null's slot holds)
        assert_eq!(read(Float64Array::new(vec![f64::NAN, 0.29, 1e300].into(), Some(vec![false, true, false].into()))), DataType::UInt8);
        for none in [Float64Array::from(vec![None, None]), Float64Array::from(Vec::<f64>::new())] {
            assert_eq!(read(none), DataType::Float64);
        }
        // (every cent up to a hundred thousand, every tenth and every thousandth, either side of 0: the products are exact)
        for (places, n) in [(10.0, 1_000_000i64), (100.0, 10_000_000), (1000.0, 1_000_000)] {
            for from in (-n..n).step_by(8_192 * 7) {
                assert_ne!(of(&(from..from + 8_192).map(|i| i as f64 / places).collect::<Vec<_>>()), DataType::Float64, "{from} / {places}");
            }
        }
    }
}
