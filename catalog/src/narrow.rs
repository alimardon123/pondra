//! A column held in memory in fewer bytes than its type takes. Each batch's numbers are kept as their distances from the
//! batch's least, in the one, two or four bytes the farthest needs: whole numbers (integers, dates, times, decimals) as
//! they are, and doubles that are decimals of a few places as counts of parts of their last one (`PARTS`). TPC-H's
//! `l_extendedprice` is 16 bytes a row to a query and 4 here, its `l_discount` 1; in doubles 8, and 4 and 1.
//!
//! A query reads a batch made wide again (`wide`), and that is as fast as reading the wide one from memory was, or faster:
//! fewer bytes come from memory, and the wide batch is made and read in the core's own cache. Summing 30 million rows, four
//! threads at once, took of a decimal 3.0 ns a row wide in memory and 0.8 to 1.6 narrow; of a BIGINT 1.1, and 0.4 to 1.0;
//! of a double 1.0, and 0.5 to 0.9.
//!
//! A value is compared with a constant as it is held (`compared`): the constant's place among the distances is worked out
//! once a batch, and a row is then one comparison of one, two or four bytes, 0.1 to 0.2 ns where making the value wide and
//! comparing that took 0.7 to 0.9.
use crate::scan::Bounds;
use datafusion::arrow::array::{make_array, Array, ArrayData, ArrayRef, ArrowNativeTypeOp, AsArray, Float64Array, UInt16Array, UInt32Array, UInt8Array};
use datafusion::arrow::buffer::{BooleanBuffer, Buffer, NullBuffer};
use datafusion::arrow::datatypes::{ArrowNativeType, DataType, Float64Type, UInt16Type, UInt32Type, UInt8Type};
use datafusion::arrow::error::ArrowError;
use datafusion::logical_expr::Operator;
use std::cmp::Ordering;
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
    let double = double(least, by);
    each!(array, |d: u32| double(d))
}

/// The double a distance of `Base::Counts` is.
fn double(least: f64, by: f64) -> impl Fn(u32) -> f64 {
    // (a distance as the low bits of 2^52 is 2^52 and the distance: a step less than turning it into a double)
    let less = TWO_52 - least;
    move |d| (f64::from_bits(TWO_52.to_bits() | u64::from(d)) - less) * by
}

/// The rows of a batch, held as `array` and `from` say, whose value of the type `of` compares by `op` with `than`, one value of
/// that type; a null's doesn't. None where that isn't told from the distances: a batch held as it is, a type or an `op` not
/// ordered as they are.
pub fn compared(array: &ArrayRef, of: &DataType, from: Base, op: Operator, than: &ArrayRef) -> Option<BooleanBuffer> {
    if than.data_type() != of || of.is_unsigned_integer() {
        return None; // (an unsigned number's base is told as the signed one of its bits)
    }
    let all: i128 = match array.data_type() {
        DataType::UInt8 => 1 << 8,
        DataType::UInt16 => 1 << 16,
        DataType::UInt32 => 1 << 32,
        _ => return None,
    };
    // (how many of the distances there may be are of values less than `than`, and how many of those no greater)
    let (less, upto) = match from {
        Base::Itself => return None,
        Base::Least(least) => {
            let far = by_width!(of, first(than))?.saturating_sub(least);
            (far, far.saturating_add(1))
        }
        Base::Counts { least, by } => {
            let (than, double) = (than.as_primitive_opt::<Float64Type>()?.value(0), double(least, by));
            let before = |is: &dyn Fn(Ordering) -> bool| {
                let (mut some, mut none) = (0, all); // (a double grows with its distance)
                while some < none {
                    let at = (some + none) / 2;
                    match is(double(at as u32).total_cmp(&than)) {
                        true => some = at + 1,
                        false => none = at,
                    }
                }
                some
            };
            (before(&Ordering::is_lt), before(&Ordering::is_le))
        }
    };
    let (from, to) = match op {
        Operator::Lt => (0, less),
        Operator::LtEq => (0, upto),
        Operator::Gt => (upto, all),
        Operator::GtEq => (less, all),
        Operator::Eq | Operator::NotEq => (less, upto),
        _ => return None,
    };
    let (from, to) = (from.clamp(0, all), to.clamp(0, all));
    let within = match (from < to, array.data_type()) {
        (false, _) => BooleanBuffer::new_unset(array.len()),
        (_, DataType::UInt8) => within(array.as_primitive::<UInt8Type>().values(), from as u8, (to - 1 - from) as u8),
        (_, DataType::UInt16) => within(array.as_primitive::<UInt16Type>().values(), from as u16, (to - 1 - from) as u16),
        _ => within(array.as_primitive::<UInt32Type>().values(), from as u32, (to - 1 - from) as u32),
    };
    let is = if op == Operator::NotEq { !&within } else { within };
    Some(array.nulls().map_or_else(|| is.clone(), |n| &is & n.inner()))
}

/// The one value `than` holds.
fn first<N: Bits>(than: &ArrayRef) -> Option<i128> { Some(than.to_data().buffer::<N>(0)[0].into()) }

/// How far past the rows in hand memory is asked for (`ahead`): a page, where the processor's own reading ahead stops.
const AHEAD: usize = 4096;

/// Asks for the memory `AHEAD` past `block`, 64 rows of a column a loop reads from its first row to its last: a column larger
/// than the processor's caches is read as fast as memory gives it, where the loop waited at each page.
#[inline(always)]
pub fn ahead<T>(block: &[T; 64]) {
    #[cfg(target_arch = "x86_64")]
    for line in 0..size_of::<T>() {
        use std::arch::x86_64::{_mm_prefetch, _MM_HINT_T0};
        // Safety: asking for memory reads nothing of it, and any address may be asked for.
        unsafe { _mm_prefetch::<_MM_HINT_T0>(block.as_ptr().cast::<i8>().wrapping_add(AHEAD + 64 * line)) }
    }
    #[cfg(not(target_arch = "x86_64"))]
    let _ = block;
}

/// A bit for each of `held`, whether it is `from` or up to `span` past it.
fn within<T: ArrowNativeTypeOp>(held: &[T], from: T, span: T) -> BooleanBuffer {
    // (a byte a row first, 16 rows or so a step, and then a bit of each)
    let word = |some: &[T]| {
        let mut is = [false; 64];
        is.iter_mut().zip(some).for_each(|(is, d)| *is = d.sub_wrapping(from).is_le(span));
        bits(is)
    };
    let (blocks, rest) = held.as_chunks::<64>();
    let words: Vec<u64> = blocks.iter().inspect(|b| ahead(b)).map(|b| word(b)).chain((!rest.is_empty()).then(|| word(rest))).collect();
    BooleanBuffer::new(words.into(), 0, held.len())
}

/// A bit for each of `is`, the first the lowest.
#[cfg(target_arch = "x86_64")]
fn bits(is: [bool; 64]) -> u64 {
    use std::arch::x86_64::{_mm_loadu_si128, _mm_movemask_epi8};
    let is = is.map(|is| u8::from(is).wrapping_neg());
    // Safety: every x86-64 processor has SSE2, and each load is of the 16 bytes it is given.
    is.as_chunks::<16>().0.iter().rev().fold(0, |word, of| word << 16 | unsafe { _mm_movemask_epi8(_mm_loadu_si128(of.as_ptr().cast())) } as u64)
}

/// (The lowest bits of eight bytes by a multiplication.)
#[cfg(not(target_arch = "x86_64"))]
fn bits(is: [bool; 64]) -> u64 {
    let is = is.map(u8::from);
    is.as_chunks::<8>().0.iter().rev().fold(0, |word, &eight| word << 8 | u64::from_le_bytes(eight).wrapping_mul(0x0102_0408_1020_4080) >> 56)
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

    /// A held value compares with a constant as its wide one does, by each operator: with a constant among the batch's
    /// values, between two, at the ends of the distances and past them, and at the ends of its type.
    #[test]
    fn a_held_value_compares_as_its_wide_one() {
        use datafusion::arrow::compute::kernels::cmp;
        let decimal = |v: Vec<Option<i128>>| Arc::new(Decimal128Array::from(v).with_precision_and_scale(38, 2).unwrap()) as ArrayRef;
        let ends = 10i128.pow(38) - 1;
        // (more rows than a word has, one batch a whole number of words, and NULLs)
        let ints = |n: i64, by: i64| (0..n).map(move |i| (i % 11 != 3).then_some(i * by - 40)).collect::<Vec<_>>();
        let cases: Vec<(ArrayRef, ArrayRef)> = vec![
            (Arc::new(Int64Array::from(ints(130, 1))), Arc::new(Int64Array::from(vec![-41, -40, -39, 0, 60, 89, 90, 215, 216, i64::MIN, i64::MAX]))),
            (Arc::new(Int64Array::from(ints(128, 300))), Arc::new(Int64Array::from(vec![-41, -40, 260, 261, 38_060, 65_495, 65_496]))),
            (Arc::new(Int64Array::from(ints(70, 1 << 20))), Arc::new(Int64Array::from(vec![-41, (1 << 20) - 40, 1 << 21, 69 << 20, u32::MAX as i64 - 40, u32::MAX as i64 - 39]))),
            (Arc::new(Int64Array::from(vec![i64::MIN, i64::MIN + 7])), Arc::new(Int64Array::from(vec![i64::MIN, i64::MIN + 1, 0, i64::MAX]))),
            (Arc::new(Int16Array::from(vec![i16::MAX, i16::MAX - 255])), Arc::new(Int16Array::from(vec![i16::MIN, i16::MAX - 1, i16::MAX]))),
            (Arc::new(Int32Array::from(vec![Some(5), None, Some(9)])), Arc::new(Int32Array::from(vec![4, 5, 7, 9, 10]))),
            (Arc::new(Date32Array::from(vec![9_000, 9_001, 11_500])), Arc::new(Date32Array::from(vec![8_999, 9_000, 10_000, 11_500, 11_501]))),
            (decimal(vec![Some(-ends), None, Some(300 - ends)]), decimal(vec![Some(-ends), Some(1 - ends), Some(300 - ends), Some(0), Some(ends)])),
            (Arc::new(Float64Array::from(vec![Some(0.05), Some(0.07), None, Some(0.0), Some(0.29)])), Arc::new(Float64Array::from(vec![-0.0, 0.0, 0.05, 0.06, 0.060000000000000005, 0.07, 0.29, 0.29000000000000004, 1e300, f64::NAN, f64::NEG_INFINITY]))),
            (Arc::new(Float64Array::from(vec![901.0, -104_949.5, 33_078.94])), Arc::new(Float64Array::from(vec![-104_949.5, -104_949.49, 900.99, 901.0, 33_078.94, 33_078.95]))),
        ];
        for (a, constants) in cases {
            let (held, from) = narrow(vec![a.clone()], crate::scan::bounds(std::slice::from_ref(&a)).as_ref());
            assert_ne!(held[0].data_type(), a.data_type(), "held narrow");
            for than in (0..constants.len()).map(|i| constants.slice(i, 1)) {
                let one = datafusion::arrow::array::Scalar::new(than.clone());
                for (op, wide) in [(Operator::Lt, cmp::lt(&a, &one)), (Operator::LtEq, cmp::lt_eq(&a, &one)), (Operator::Gt, cmp::gt(&a, &one)), (Operator::GtEq, cmp::gt_eq(&a, &one)), (Operator::Eq, cmp::eq(&a, &one)), (Operator::NotEq, cmp::neq(&a, &one))] {
                    let wide = wide.unwrap().iter().map(|is| is == Some(true)).collect::<BooleanBuffer>();
                    assert_eq!(compared(&held[0], a.data_type(), from[0], op, &than).unwrap(), wide, "{a:?} {op} {than:?}");
                }
            }
            assert!(compared(&held[0], a.data_type(), from[0], Operator::Plus, &constants).is_none());
            assert!(compared(&a, a.data_type(), Base::Itself, Operator::Lt, &constants).is_none(), "held as it is");
        }
        let unsigned: ArrayRef = Arc::new(UInt64Array::from(vec![i64::MAX as u64 - 1, i64::MAX as u64 + 300]));
        let (held, from) = narrow(vec![unsigned.clone()], crate::scan::bounds(std::slice::from_ref(&unsigned)).as_ref());
        assert!(compared(&held[0], unsigned.data_type(), from[0], Operator::Lt, &unsigned).is_none());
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
