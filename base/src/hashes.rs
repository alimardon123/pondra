//! The hashes that are the same on every build and machine, which kept data (sketches) depends on: `xxh64` over bytes,
//! `mix` over one word, and every Arrow value's hash (`value_hashes`), one rule per type. A sketch written to disk is
//! merged by a later build, so a rule here is never changed for a type already taken: a change needs a new sketch
//! format byte, not an edit. `text::fnv` stays in text.rs (names and fingerprints, one byte at a time, used across
//! crates); this module is for values.

use datafusion::arrow::array::{Array, AsArray, ListLikeArray, RunArray};
use datafusion::arrow::datatypes::{
    i256, DataType, Date32Type, Date64Type, Decimal128Type, Decimal256Type, Decimal32Type, Decimal64Type,
    DurationMicrosecondType, DurationMillisecondType, DurationNanosecondType, DurationSecondType, Float16Type,
    Float32Type, Float64Type, Int16Type, Int32Type, Int64Type, Int8Type, IntervalDayTimeType, IntervalMonthDayNanoType,
    IntervalUnit, IntervalYearMonthType, Time32MillisecondType, Time32SecondType, Time64MicrosecondType,
    Time64NanosecondType, TimeUnit, TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    RunEndIndexType, TimestampSecondType, UInt16Type, UInt32Type, UInt64Type, UInt8Type, ArrowPrimitiveType,
};
use datafusion::common::{not_impl_err, Result};

/// The hash of a null row, in every type: a null is the same value in every column.
pub const NULL_HASH: u64 = 0x6e75_6c6c_6e75_6c6c;

/// The start of a struct row's hash, so an all-null-child struct and a zero-length list hash apart from a null.
const STRUCT_SEED: u64 = 0x7374_7275_6374_0001;

/// splitmix64's finish: every bit of `x` moves every bit of the answer.
pub fn mix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

const P1: u64 = 0x9E37_79B1_85EB_CA87;
const P2: u64 = 0xC2B2_AE3D_27D4_EB4F;
const P3: u64 = 0x1656_67B1_9E37_79F9;
const P4: u64 = 0x85EB_CA77_C2B2_AE63;
const P5: u64 = 0x27D4_EB2F_1656_67C5;

fn round(acc: u64, input: u64) -> u64 {
    acc.wrapping_add(input.wrapping_mul(P2)).rotate_left(31).wrapping_mul(P1)
}

fn merge(acc: u64, val: u64) -> u64 {
    (acc ^ round(0, val)).wrapping_mul(P1).wrapping_add(P4)
}

fn read64(b: &[u8]) -> u64 {
    u64::from_le_bytes(b[..8].try_into().expect("8 bytes"))
}

fn read32(b: &[u8]) -> u64 {
    u64::from(u32::from_le_bytes(b[..4].try_into().expect("4 bytes")))
}

/// XXH64 with seed 0, per the xxHash specification.
pub fn xxh64(bytes: &[u8]) -> u64 {
    let len = bytes.len();
    let mut rest = bytes;
    let mut h = if len >= 32 {
        let (mut v1, mut v2, mut v3, mut v4) = (P1.wrapping_add(P2), P2, 0u64, 0u64.wrapping_sub(P1));
        while rest.len() >= 32 {
            v1 = round(v1, read64(rest));
            v2 = round(v2, read64(&rest[8..]));
            v3 = round(v3, read64(&rest[16..]));
            v4 = round(v4, read64(&rest[24..]));
            rest = &rest[32..];
        }
        let h = v1.rotate_left(1).wrapping_add(v2.rotate_left(7)).wrapping_add(v3.rotate_left(12)).wrapping_add(v4.rotate_left(18));
        let h = merge(h, v1);
        let h = merge(h, v2);
        let h = merge(h, v3);
        merge(h, v4)
    } else {
        P5
    };
    h = h.wrapping_add(len as u64);
    while rest.len() >= 8 {
        h ^= round(0, read64(rest));
        h = h.rotate_left(27).wrapping_mul(P1).wrapping_add(P4);
        rest = &rest[8..];
    }
    if rest.len() >= 4 {
        h ^= read32(rest).wrapping_mul(P1);
        h = h.rotate_left(23).wrapping_mul(P2).wrapping_add(P3);
        rest = &rest[4..];
    }
    for &b in rest {
        h ^= u64::from(b).wrapping_mul(P5);
        h = h.rotate_left(11).wrapping_mul(P1);
    }
    h ^= h >> 33;
    h = h.wrapping_mul(P2);
    h ^= h >> 29;
    h = h.wrapping_mul(P3);
    h ^ (h >> 32)
}

/// Which types `value_hashes` takes: every type below, Null included. Anything else is refused.
pub fn hashable(t: &DataType) -> bool {
    use DataType::*;
    match t {
        Null | Boolean | Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64 => true,
        Float16 | Float32 | Float64 => true,
        Utf8 | LargeUtf8 | Utf8View | Binary | LargeBinary | BinaryView | FixedSizeBinary(_) => true,
        Date32 | Date64 | Time32(_) | Time64(_) | Timestamp(_, _) | Duration(_) | Interval(_) => true,
        Decimal32(_, _) | Decimal64(_, _) | Decimal128(_, _) | Decimal256(_, _) => true,
        Dictionary(_, v) => hashable(v),
        Struct(fields) => fields.iter().all(|f| hashable(f.data_type())),
        List(f) | LargeList(f) | FixedSizeList(f, _) | ListView(f) | LargeListView(f) | Map(f, _) => hashable(f.data_type()),
        Union(fields, _) => fields.iter().all(|(_, f)| hashable(f.data_type())),
        RunEndEncoded(_, v) => hashable(v.data_type()),
    }
}

/// One hash per row of `a` into `out` (cleared first). A null row is `NULL_HASH` (`logical_nulls`, so a NullArray, a
/// dictionary whose key points at a null value, and a run of nulls are all null); equal values within one family hash
/// alike at any width, unit or scale (BIGINT 1, INT 1 and TINYINT 1 agree; DOUBLE 1.0 and DECIMAL 1.0 do not, and a
/// sketch only ever merges with its own column's).
pub fn value_hashes(a: &dyn Array, out: &mut Vec<u64>) -> Result<()> {
    if !hashable(a.data_type()) {
        return not_impl_err!("no stable hash for {}", a.data_type());
    }
    out.clear();
    fill(a, out)
}

/// Appends `a`'s row hashes to `out`. Nested arrays recurse once per child array, never per row.
fn fill(a: &dyn Array, out: &mut Vec<u64>) -> Result<()> {
    let start = out.len();
    match a.data_type() {
        DataType::Null => out.resize(start + a.len(), NULL_HASH),
        DataType::Boolean => out.extend(a.as_boolean().values().iter().map(|b| mix(u64::from(b)))),
        DataType::Int8 => ints::<Int8Type>(a, out),
        DataType::Int16 => ints::<Int16Type>(a, out),
        DataType::Int32 => ints::<Int32Type>(a, out),
        DataType::Int64 => ints::<Int64Type>(a, out),
        DataType::UInt8 => ints::<UInt8Type>(a, out),
        DataType::UInt16 => ints::<UInt16Type>(a, out),
        DataType::UInt32 => ints::<UInt32Type>(a, out),
        DataType::UInt64 => ints::<UInt64Type>(a, out),
        DataType::Float16 => out.extend(a.as_primitive::<Float16Type>().values().iter().map(|&v| float_hash(v.to_f64()))),
        DataType::Float32 => out.extend(a.as_primitive::<Float32Type>().values().iter().map(|&v| float_hash(f64::from(v)))),
        DataType::Float64 => out.extend(a.as_primitive::<Float64Type>().values().iter().map(|&v| float_hash(v))),
        DataType::Utf8 => {
            let s = a.as_string::<i32>();
            out.extend((0..s.len()).map(|i| xxh64(s.value(i).as_bytes())));
        }
        DataType::LargeUtf8 => {
            let s = a.as_string::<i64>();
            out.extend((0..s.len()).map(|i| xxh64(s.value(i).as_bytes())));
        }
        DataType::Utf8View => {
            let s = a.as_string_view();
            out.extend((0..s.len()).map(|i| xxh64(s.value(i).as_bytes())));
        }
        DataType::Binary => {
            let b = a.as_binary::<i32>();
            out.extend((0..b.len()).map(|i| xxh64(b.value(i))));
        }
        DataType::LargeBinary => {
            let b = a.as_binary::<i64>();
            out.extend((0..b.len()).map(|i| xxh64(b.value(i))));
        }
        DataType::BinaryView => {
            let b = a.as_binary_view();
            out.extend((0..b.len()).map(|i| xxh64(b.value(i))));
        }
        DataType::FixedSizeBinary(_) => {
            let b = a.as_fixed_size_binary();
            out.extend((0..b.len()).map(|i| xxh64(b.value(i))));
        }
        // Instants: (seconds, nanoseconds) since the epoch, the zone ignored.
        DataType::Date32 => out.extend(a.as_primitive::<Date32Type>().values().iter().map(|&d| instant(i64::from(d) * 86_400, 0))),
        DataType::Date64 => instants::<Date64Type>(a, 1_000, out),
        DataType::Timestamp(unit, _) => match unit {
            TimeUnit::Second => instants::<TimestampSecondType>(a, 1, out),
            TimeUnit::Millisecond => instants::<TimestampMillisecondType>(a, 1_000, out),
            TimeUnit::Microsecond => instants::<TimestampMicrosecondType>(a, 1_000_000, out),
            TimeUnit::Nanosecond => instants::<TimestampNanosecondType>(a, 1_000_000_000, out),
        },
        DataType::Time32(TimeUnit::Second) => instants::<Time32SecondType>(a, 1, out),
        DataType::Time32(TimeUnit::Millisecond) => instants::<Time32MillisecondType>(a, 1_000, out),
        DataType::Time64(TimeUnit::Microsecond) => instants::<Time64MicrosecondType>(a, 1_000_000, out),
        DataType::Time64(TimeUnit::Nanosecond) => instants::<Time64NanosecondType>(a, 1_000_000_000, out),
        DataType::Duration(unit) => match unit {
            TimeUnit::Second => instants::<DurationSecondType>(a, 1, out),
            TimeUnit::Millisecond => instants::<DurationMillisecondType>(a, 1_000, out),
            TimeUnit::Microsecond => instants::<DurationMicrosecondType>(a, 1_000_000, out),
            TimeUnit::Nanosecond => instants::<DurationNanosecondType>(a, 1_000_000_000, out),
        },
        // Intervals: (months, days, nanoseconds), each part as it is.
        DataType::Interval(IntervalUnit::YearMonth) => {
            out.extend(a.as_primitive::<IntervalYearMonthType>().values().iter().map(|&m| interval(m, 0, 0)))
        }
        DataType::Interval(IntervalUnit::DayTime) => out.extend(
            a.as_primitive::<IntervalDayTimeType>().values().iter().map(|&v| interval(0, v.days, i64::from(v.milliseconds) * 1_000_000)),
        ),
        DataType::Interval(IntervalUnit::MonthDayNano) => out.extend(
            a.as_primitive::<IntervalMonthDayNanoType>().values().iter().map(|&v| interval(v.months, v.days, v.nanoseconds)),
        ),
        DataType::Decimal32(_, s) => {
            let s = i32::from(*s);
            out.extend(a.as_primitive::<Decimal32Type>().values().iter().map(|&m| decimal(i128::from(m), s)));
        }
        DataType::Decimal64(_, s) => {
            let s = i32::from(*s);
            out.extend(a.as_primitive::<Decimal64Type>().values().iter().map(|&m| decimal(i128::from(m), s)));
        }
        DataType::Decimal128(_, s) => {
            let s = i32::from(*s);
            out.extend(a.as_primitive::<Decimal128Type>().values().iter().map(|&m| decimal(m, s)));
        }
        DataType::Decimal256(_, s) => {
            let s = i32::from(*s);
            out.extend(a.as_primitive::<Decimal256Type>().values().iter().map(|&m| decimal256(m, s)));
        }
        DataType::Dictionary(_, _) => {
            let d = a.as_any_dictionary();
            let values = d.values();
            if values.is_empty() {
                // (normalized_keys panics on empty values; every row is then null)
                out.resize(start + a.len(), NULL_HASH);
            } else {
                let mut vh = Vec::new();
                fill(values.as_ref(), &mut vh)?;
                out.extend(d.normalized_keys().iter().map(|&k| vh.get(k).copied().unwrap_or(NULL_HASH)));
            }
        }
        DataType::Struct(_) => {
            let s = a.as_struct();
            let mut h = vec![STRUCT_SEED; s.len()];
            for child in s.columns() {
                let mut ch = Vec::new();
                fill(child.as_ref(), &mut ch)?;
                for (hi, c) in h.iter_mut().zip(&ch) {
                    *hi = mix(*hi ^ c);
                }
            }
            out.extend(h);
        }
        DataType::List(_) => list_like(a.as_list::<i32>(), out)?,
        DataType::LargeList(_) => list_like(a.as_list::<i64>(), out)?,
        DataType::FixedSizeList(_, _) => list_like(a.as_fixed_size_list(), out)?,
        DataType::ListView(_) => list_like(a.as_list_view::<i32>(), out)?,
        DataType::LargeListView(_) => list_like(a.as_list_view::<i64>(), out)?,
        DataType::Map(_, _) => {
            // A map row is its entries (key, value structs), hashed as a list of them.
            let m = a.as_map();
            let mut eh = Vec::new();
            fill(m.entries(), &mut eh)?;
            let offsets = m.value_offsets();
            for i in 0..m.len() {
                let range = offsets[i] as usize..offsets[i + 1] as usize;
                out.push(list_hash(&eh[range]));
            }
        }
        DataType::Union(fields, _) => {
            // Each child is hashed once; a row is its type id and its value's hash in that child.
            let u = a.as_union();
            let mut child: Vec<Vec<u64>> = (0..128).map(|_| Vec::new()).collect();
            for (type_id, _) in fields.iter() {
                fill(u.child(type_id).as_ref(), &mut child[type_id as usize])?;
            }
            for i in 0..u.len() {
                let type_id = u.type_id(i);
                let h = child[type_id as usize][u.value_offset(i)];
                out.push(mix(mix(u64::from(type_id as u8)) ^ h));
            }
        }
        DataType::RunEndEncoded(run_ends, _) => match run_ends.data_type() {
            DataType::Int16 => run_hashes(a.as_run::<Int16Type>(), out)?,
            DataType::Int32 => run_hashes(a.as_run::<Int32Type>(), out)?,
            DataType::Int64 => run_hashes(a.as_run::<Int64Type>(), out)?,
            t => return not_impl_err!("no stable hash for run ends {t}"),
        },
        t => return not_impl_err!("no stable hash for {t}"),
    }
    // A null row is NULL_HASH whatever its values hashed to.
    if let Some(nulls) = a.logical_nulls() {
        for (i, h) in out[start..].iter_mut().enumerate() {
            if nulls.is_null(i) {
                *h = NULL_HASH;
            }
        }
    }
    Ok(())
}

/// A list row: its length, then each element's hash. The elements are hashed once, as one array.
fn list_like<L: ListLikeArray>(l: &L, out: &mut Vec<u64>) -> Result<()> {
    let mut eh = Vec::new();
    fill(l.values().as_ref(), &mut eh)?;
    for i in 0..l.len() {
        out.push(list_hash(&eh[l.element_range(i)]));
    }
    Ok(())
}

fn list_hash(elements: &[u64]) -> u64 {
    elements.iter().fold(mix(elements.len() as u64), |h, &e| mix(h ^ e))
}

fn run_hashes<R: RunEndIndexType>(r: &RunArray<R>, out: &mut Vec<u64>) -> Result<()> {
    let mut vh = Vec::new();
    fill(r.values().as_ref(), &mut vh)?;
    for i in 0..r.len() {
        out.push(vh[r.get_physical_index(i)]);
    }
    Ok(())
}

/// Integers hash as their 64 bits: an `i64` (or a `u64`) as its bits, so widths agree.
trait Wide: Copy {
    fn wide(self) -> i64;
}

macro_rules! wide {
    ($($t:ty),*) => { $(impl Wide for $t { fn wide(self) -> i64 { self as i64 } })* };
}
wide!(i8, i16, i32, i64, u8, u16, u32, u64);

fn ints<T: ArrowPrimitiveType>(a: &dyn Array, out: &mut Vec<u64>)
where
    T::Native: Wide,
{
    out.extend(a.as_primitive::<T>().values().iter().map(|&v| mix(v.wide() as u64)));
}

/// Floats as f64, -0.0 as 0.0, every NaN as one bit pattern.
fn float_hash(f: f64) -> u64 {
    let f = if f.is_nan() {
        f64::from_bits(0x7FF8_0000_0000_0000)
    } else if f == 0.0 {
        0.0
    } else {
        f
    };
    mix(f.to_bits())
}

/// An instant as (seconds, nanoseconds), the seconds floored (so a time before 1970 is still one instant).
fn instant(secs: i64, nanos: u32) -> u64 {
    mix(mix(secs as u64) ^ u64::from(nanos))
}

/// A count of `per_sec` units per second, floored into (seconds, nanoseconds).
fn unit_instant(v: i64, per_sec: i64) -> u64 {
    instant(v.div_euclid(per_sec), (v.rem_euclid(per_sec) * (1_000_000_000 / per_sec)) as u32)
}

fn instants<T: ArrowPrimitiveType>(a: &dyn Array, per_sec: i64, out: &mut Vec<u64>)
where
    T::Native: Wide,
{
    out.extend(a.as_primitive::<T>().values().iter().map(|&v| unit_instant(v.wide(), per_sec)));
}

/// (months, days, nanoseconds) of an interval, each part as it is.
fn interval(months: i32, days: i32, nanos: i64) -> u64 {
    mix(mix(mix(i64::from(months) as u64) ^ i64::from(days) as u64) ^ nanos as u64)
}

/// A decimal's hash: its mantissa with trailing zeros taken off and its scale, so 1.0 and 1.00 hash alike.
fn decimal(m: i128, scale: i32) -> u64 {
    let (m, s) = strip_zeros(m, scale);
    let mut b = [0u8; 20];
    b[..16].copy_from_slice(&m.to_le_bytes());
    b[16..].copy_from_slice(&s.to_le_bytes());
    xxh64(&b)
}

fn strip_zeros(mut m: i128, mut s: i32) -> (i128, i32) {
    if m == 0 {
        return (0, 0);
    }
    if let Ok(mut m64) = i64::try_from(m) {
        while m64 % 10 == 0 {
            m64 /= 10;
            s -= 1;
        }
        return (i128::from(m64), s);
    }
    while m % 10 == 0 {
        m /= 10;
        s -= 1;
    }
    (m, s)
}

/// A Decimal256 as `decimal` when its mantissa fits an i128, else its 32 little-endian bytes and the scale.
fn decimal256(m: i256, scale: i32) -> u64 {
    if m == i256::from_i128(0) {
        return decimal(0, 0);
    }
    let ten = i256::from_i128(10);
    let (mut m, mut s) = (m, scale);
    while m % ten == i256::from_i128(0) {
        m /= ten;
        s -= 1;
    }
    if let Some(m) = m.to_i128() {
        return decimal(m, s);
    }
    let mut b = [0u8; 36];
    b[..32].copy_from_slice(&m.to_le_bytes());
    b[32..].copy_from_slice(&s.to_le_bytes());
    xxh64(&b)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{
        ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, DictionaryArray, Float16Array,
        Float32Array, Float64Array, Int32Array, Int64Array, IntervalMonthDayNanoArray, IntervalYearMonthArray,
        ListArray, NullArray, StringArray, StructArray, Time64MicrosecondArray, TimestampMicrosecondArray,
        TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray, UInt8Array, UnionArray,
    };
    use datafusion::arrow::datatypes::{ArrowPrimitiveType, Field, Float16Type, IntervalMonthDayNano, UnionFields};
    use std::sync::Arc;

    fn hashes_of(a: &dyn Array) -> Vec<u64> {
        let mut out = Vec::new();
        value_hashes(a, &mut out).expect("hashable");
        out
    }

    fn field(name: &str, t: DataType) -> Arc<Field> {
        Arc::new(Field::new(name, t, true))
    }

    #[test]
    fn xxh64_vectors() {
        assert_eq!(xxh64(b""), 0xEF46_DB37_51D8_E999);
        assert_eq!(xxh64(b"a"), 0xD24E_C4F1_A98C_6E5B);
        assert_eq!(xxh64(b"abc"), 0x44BC_2CF5_AD77_0999);
        for (n, want) in [(31usize, 0xC346_D2B5_9B4D_8EE1u64), (63, 0xE26A_A9E2_A95F_8E4F), (100, 0x6AC1_E580_3216_6597)] {
            let bytes: Vec<u8> = (0..n).map(|i| i as u8).collect();
            assert_eq!(xxh64(&bytes), want, "n = {n}");
        }
    }

    #[test]
    fn integers_of_one_value_hash_alike() {
        let i32s = hashes_of(&Int32Array::from(vec![1]));
        assert_eq!(i32s, hashes_of(&Int64Array::from(vec![1])));
        assert_eq!(i32s, hashes_of(&UInt8Array::from(vec![1])));
    }

    #[test]
    fn zeros_and_nans_hash_alike() {
        let zeros = hashes_of(&Float64Array::from(vec![0.0, -0.0]));
        assert_eq!(zeros[0], zeros[1]);
        let nans = hashes_of(&Float64Array::from(vec![f64::from_bits(0x7FF8_0000_0000_0001), f64::from_bits(0x7FF0_0000_0000_0001)]));
        assert_eq!(nans[0], nans[1]);
        assert_eq!(hashes_of(&Float32Array::from(vec![f32::NAN]))[0], nans[0]);
        let one = <Float16Type as ArrowPrimitiveType>::Native::from_f32(1.0);
        let f16 = hashes_of(&Float16Array::from(vec![one]));
        assert_eq!(f16[0], hashes_of(&Float64Array::from(vec![1.0]))[0]);
    }

    #[test]
    fn one_instant_hashes_alike_at_every_unit_and_as_a_date() {
        let secs = 1_699_920_000i64; // a midnight, so it is a date too
        let s = hashes_of(&TimestampSecondArray::from(vec![secs]))[0];
        assert_eq!(s, hashes_of(&TimestampMillisecondArray::from(vec![secs * 1_000]))[0]);
        assert_eq!(s, hashes_of(&TimestampMicrosecondArray::from(vec![secs * 1_000_000]))[0]);
        assert_eq!(s, hashes_of(&TimestampNanosecondArray::from(vec![secs * 1_000_000_000]))[0]);
        assert_eq!(s, hashes_of(&Date32Array::from(vec![19_675]))[0]);
        // a time of day is an instant too: 12:34:00 is 45240 seconds past midnight
        let t = hashes_of(&Time64MicrosecondArray::from(vec![45_240_000_000i64]))[0];
        assert_eq!(t, instant(45_240, 0));
    }

    #[test]
    fn decimals_of_one_value_hash_alike_whatever_the_scale() {
        let one = |v: i128, p: u8, s: i8| Decimal128Array::from(vec![v]).with_precision_and_scale(p, s).expect("valid");
        let a = hashes_of(&one(10, 10, 1));
        assert_eq!(a, hashes_of(&one(100, 10, 2)));
        assert_eq!(a, hashes_of(&one(1, 10, 0)));
    }

    #[test]
    fn interval_year_month_is_month_day_nano_of_its_months() {
        let ym = hashes_of(&IntervalYearMonthArray::from(vec![14]));
        assert_eq!(ym, hashes_of(&IntervalMonthDayNanoArray::from(vec![IntervalMonthDayNano::new(14, 0, 0)])));
    }

    #[test]
    fn a_nested_null_changes_the_hash_and_a_null_array_is_all_null() {
        let struct_of = |v: Vec<Option<i32>>| {
            StructArray::from(vec![(field("a", DataType::Int32), Arc::new(Int32Array::from(v)) as ArrayRef)])
        };
        assert_ne!(hashes_of(&struct_of(vec![None])), hashes_of(&struct_of(vec![Some(1)])));

        let list_of = |v: Vec<Option<i32>>| ListArray::from_iter_primitive::<Int32Type, _, _>(vec![Some(v)]);
        assert_ne!(hashes_of(&list_of(vec![Some(1), None])), hashes_of(&list_of(vec![Some(1), Some(2)])));

        assert_eq!(hashes_of(&NullArray::new(3)), vec![NULL_HASH; 3]);
    }

    #[test]
    fn strings_and_binaries_hash_by_their_bytes() {
        let s = hashes_of(&StringArray::from(vec![Some("abc"), None]));
        assert_eq!(s, vec![xxh64(b"abc"), NULL_HASH]);
        assert_eq!(hashes_of(&BinaryArray::from(vec![b"abc".as_ref()])), vec![xxh64(b"abc")]);
        assert_eq!(hashes_of(&BooleanArray::from(vec![Some(true), None])), vec![mix(1), NULL_HASH]);
    }

    #[test]
    fn a_dictionary_hashes_as_its_values() {
        let dict: DictionaryArray<Int32Type> = vec!["a", "b", "a"].into_iter().collect();
        assert_eq!(hashes_of(&dict), hashes_of(&StringArray::from(vec!["a", "b", "a"])));
    }

    #[test]
    fn a_union_hashes_by_type_and_value() {
        let fields = UnionFields::try_new(vec![0i8, 1], vec![Field::new("i", DataType::Int32, true), Field::new("s", DataType::Utf8, true)]).expect("fields");
        let children: Vec<ArrayRef> = vec![Arc::new(Int32Array::from(vec![7])), Arc::new(StringArray::from(vec!["x"]))];
        // (dense: each child holds the rows of its own type)
        let u = UnionArray::try_new(fields, vec![0i8, 1].into(), Some(vec![0i32, 0].into()), children).expect("union");
        let h = hashes_of(&u);
        assert_eq!(h.len(), 2);
        assert_ne!(h[0], h[1]);
        assert_ne!(h[0], NULL_HASH);
    }

    /// The rules pinned: kept sketches depend on these. Changing a rule for a type already taken needs a new sketch
    /// format byte, never an edit here.
    #[test]
    fn hashes_never_change() {
        let cases: Vec<(&str, ArrayRef, u64)> = vec![
            ("bigint 1", Arc::new(Int64Array::from(vec![1])), 0x910A_2DEC_8902_5CC1),
            ("double 1.5", Arc::new(Float64Array::from(vec![1.5])), 0xD6DA_B18E_1392_608A),
            ("nan", Arc::new(Float64Array::from(vec![f64::NAN])), 0xC729_71D8_2E15_BB46),
            ("utf8 abc", Arc::new(StringArray::from(vec!["abc"])), 0x44BC_2CF5_AD77_0999),
            ("timestamp us", Arc::new(TimestampMicrosecondArray::from(vec![1_700_000_000_123_456i64])), 0x6750_1BDB_17A3_23BD),
            ("date32", Arc::new(Date32Array::from(vec![19_675])), 0x2366_A339_33A8_00EB),
            ("time64 us", Arc::new(Time64MicrosecondArray::from(vec![45_240_000_000i64])), 0x6E76_2C0F_A9B6_E975),
            ("decimal(10,2) 1.50", Arc::new(Decimal128Array::from(vec![150i128]).with_precision_and_scale(10, 2).expect("valid")), 0x3471_B27F_4C45_E934),
            ("interval mdn", Arc::new(IntervalMonthDayNanoArray::from(vec![IntervalMonthDayNano::new(14, 3, 4_000)])), 0xB016_4E92_93B2_64E9),
            ("struct {1, NULL}", Arc::new(StructArray::from(vec![
                (field("a", DataType::Int32), Arc::new(Int32Array::from(vec![Some(1)])) as ArrayRef),
                (field("b", DataType::Int32), Arc::new(Int32Array::from(vec![None::<i32>])) as ArrayRef),
            ])), 0x282B_7BFC_4FA9_6E95),
            ("list [1, NULL]", Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![Some(vec![Some(1), None])])), 0xE3FA_5EE5_794B_4172),
            ("dictionary a,b", Arc::new(DictionaryArray::<Int32Type>::from_iter(vec!["a", "b"])), 0xD24E_C4F1_A98C_6E5B),
            ("union", Arc::new(UnionArray::try_new(
                UnionFields::try_new(vec![0i8], vec![Field::new("i", DataType::Int32, true)]).expect("fields"),
                vec![0i8].into(),
                None,
                vec![Arc::new(Int32Array::from(vec![7])) as ArrayRef],
            ).expect("union")), 0x5085_8203_873E_D679),
        ];
        let bad: Vec<String> = cases
            .iter()
            .filter_map(|(name, array, pinned)| {
                let h = hashes_of(array.as_ref())[0];
                (h != *pinned).then(|| format!("{name}: got 0x{h:016X}, pinned 0x{pinned:016X}"))
            })
            .collect();
        assert!(bad.is_empty(), "pinned hashes moved:\n{}", bad.join("\n"));
    }
}
