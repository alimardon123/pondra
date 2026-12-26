//! The hashes that are the same on every build and machine, which kept data (sketches) depends on: `bytes_hash` over bytes
//! (up to 12 of them in Arrow's view form by `view_form`, longer ones by `xxh64`), `int_hash` over integers (two folded
//! multiplies), `mix` over one word, and every Arrow value's hash (`value_hashes`), one rule per type. A sketch written to disk is
//! merged by a later build, so a rule here is never changed for a type already taken: a change needs a new sketch
//! format byte, not an edit. `text::fnv` stays in text.rs (names and fingerprints, one byte at a time, used across
//! crates); this module is for values. A column's rows may be hashed in any order (`by_length` takes them a length at a
//! time): each row's hash is its own, so the order changes none.

use datafusion::arrow::array::{Array, AsArray, GenericByteArray, GenericByteViewArray, ListLikeArray, RunArray};
use datafusion::arrow::datatypes::{
    i256, ArrowNativeType, ByteArrayType, ByteViewType, DataType, Date32Type, Date64Type, Decimal128Type, Decimal256Type,
    Decimal32Type, Decimal64Type, DurationMicrosecondType, DurationMillisecondType, DurationNanosecondType, DurationSecondType, Float16Type,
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

/// The 128-bit product's two halves xor'ed: one multiply moves every input bit into the answer.
#[inline]
pub fn fold(a: u64, b: u64) -> u64 {
    let p = u128::from(a) * u128::from(b);
    (p as u64) ^ ((p >> 64) as u64)
}

const K0: u64 = 0xa076_1d64_78bd_642f;
const K1: u64 = 0xe703_7ed1_a0b4_28db;
const K2: u64 = 0x8ebc_6af0_9c88_c6e3;

/// A decimal's mantissa (two little-endian words, zero-padded) and its scale's tag: wyhash's short-input step (one wide
/// multiply kept with its inputs, so no word is lost to a zero product; then one fold).
#[inline]
fn words(w0: u64, w1: u64, n: u64) -> u64 {
    let (a, b) = (w0 ^ K1, w1 ^ K2);
    let p = u128::from(a) * u128::from(b);
    fold(a ^ (p as u64) ^ K0 ^ n, b ^ ((p >> 64) as u64) ^ K1)
}

/// Up to 12 bytes in Arrow's view form: the length (u32, little-endian), then the bytes, zero-padded to 16, read as
/// two little-endian words. An inline Utf8View/BinaryView value already is this form, so it hashes from its view as
/// it is. One wide multiply, each word folded back in (so a zero product loses neither), then one fold.
#[inline]
fn view_form(lo: u64, hi: u64) -> u64 {
    let p = u128::from(lo ^ K0) * u128::from(hi ^ K1);
    fold((p as u64) ^ hi, ((p >> 64) as u64) ^ lo ^ K2)
}

/// Up to 8 bytes as a little-endian u64, zero above them. Built from overlapping reads and single bytes, so the words of
/// `bytes_hash`'s view form come out with no copy per row.
#[inline(always)]
fn le(b: &[u8]) -> u64 {
    let k = b.len();
    if k >= 4 {
        // the two reads overlap on the bytes they share, so the OR is exact
        read32(b) | (read32(&b[k - 4..]) << (8 * (k - 4)))
    } else if k == 0 {
        0
    } else {
        u64::from(b[0]) | (u64::from(b[k / 2]) << (8 * (k / 2))) | (u64::from(b[k - 1]) << (8 * (k - 1)))
    }
}

/// Bytes' hash: up to 12 of them in their view form (`view_form`), longer ones by `xxh64`.
#[inline]
pub fn bytes_hash(b: &[u8]) -> u64 {
    if b.len() <= 12 {
        let len = b.len();
        // the view form's two words: the length (u32) then the first 4 bytes, then bytes 4 to 11, zero-padded
        let lo = (len as u64) | (le(&b[..len.min(4)]) << 32);
        let hi = if len > 4 { le(&b[4..]) } else { 0 };
        view_form(lo, hi)
    } else {
        xxh64(b)
    }
}

/// An integer's hash, at every width: its value as 64 bits, by two folded multiplies.
#[inline]
pub fn int_hash(v: i64) -> u64 {
    fold(fold(v as u64 ^ K0, K1), K2)
}

/// A boolean's hash.
#[inline]
pub fn bool_hash(b: bool) -> u64 {
    mix(u64::from(b))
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

/// One xxh64 step over 8 bytes (`w`, read as a word): the round, the rotate and the multiply each 8-byte step does.
#[inline(always)]
fn step8(h: u64, w: u64) -> u64 {
    (h ^ round(0, w)).rotate_left(27).wrapping_mul(P1).wrapping_add(P4)
}

/// One xxh64 step over 4 bytes (`w`, read as a u64 of the 4).
#[inline(always)]
fn step4(h: u64, w: u64) -> u64 {
    (h ^ w.wrapping_mul(P1)).rotate_left(23).wrapping_mul(P2).wrapping_add(P3)
}

/// One xxh64 step over a single byte.
#[inline(always)]
fn step1(h: u64, b: u8) -> u64 {
    (h ^ u64::from(b).wrapping_mul(P5)).rotate_left(11).wrapping_mul(P1)
}

/// xxh64's final mix: every bit of the state moves every bit of the answer.
#[inline(always)]
fn avalanche(mut h: u64) -> u64 {
    h ^= h >> 33;
    h = h.wrapping_mul(P2);
    h ^= h >> 29;
    h = h.wrapping_mul(P3);
    h ^ (h >> 32)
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
        h = step8(h, read64(rest));
        rest = &rest[8..];
    }
    if rest.len() >= 4 {
        h = step4(h, read32(rest));
        rest = &rest[4..];
    }
    for &b in rest {
        h = step1(h, b);
    }
    avalanche(h)
}

/// The lengths `xxh64_four` hashes four at a time: past the 12 bytes `bytes_hash` takes in view form, and under the 32
/// bytes where xxh64 starts its stripes.
const FOURS: std::ops::Range<usize> = 13..32;

/// XXH64 (seed 0) of four inputs that are each `len` bytes, `len` in `FOURS`, the four in step: the same steps as
/// `xxh64`, each lane beside the others'. Four serial multiply chains overlap, and one length means one path through the
/// steps for all four.
fn xxh64_four(len: usize, rows: [&[u8]; 4]) -> [u64; 4] {
    debug_assert!(FOURS.contains(&len));
    // one length for the four, so a read past it is a panic, never a wrong row
    let rows = rows.map(|r| &r[..len]);
    let mut h = [P5.wrapping_add(len as u64); 4];
    let mut p = 0;
    while p + 8 <= len {
        for (hj, r) in h.iter_mut().zip(&rows) {
            *hj = step8(*hj, read64(&r[p..]));
        }
        p += 8;
    }
    if p + 4 <= len {
        for (hj, r) in h.iter_mut().zip(&rows) {
            *hj = step4(*hj, read32(&r[p..]));
        }
        p += 4;
    }
    while p < len {
        for (hj, r) in h.iter_mut().zip(&rows) {
            *hj = step1(*hj, r[p]);
        }
        p += 1;
    }
    h.map(avalanche)
}

/// Rows shorter than this are bucketed by exact length in `by_length`; a longer row's stripes cost more than its
/// branches, so it is hashed as it comes.
const BY_LENGTH: usize = 128;

/// How many rows `by_length` buckets at once: their bytes stay in cache while it reads them out of row order.
const WINDOW: usize = 1024;

/// Whether a column's rows are worth taking by length (`by_length`). Not for fewer than 256 rows (the buckets' fixed cost
/// is not worth it). Else the first 64 rows decide: a length that seldom changes already takes one path row by row (the
/// branch predictor learns it), and a column with few rows `xxh64` hashes (13 to 127 bytes) gains less than the buckets
/// cost (measured: 1 to 8 bytes a row hash faster row by row), so the sample keeps the row-by-row walk for both. Which
/// walk runs never changes a hash.
fn varied(n: usize, len: impl Fn(usize) -> usize) -> bool {
    if n < 256 {
        return false;
    }
    let lens: [usize; 64] = std::array::from_fn(len);
    let changes = lens.windows(2).filter(|w| w[0] != w[1]).count();
    let hashed = lens.iter().filter(|&&l| (13..BY_LENGTH).contains(&l)).count();
    changes >= 16 && hashed >= 16
}

/// Hashes a column's rows a length at a time: `out[i] = bytes_hash(row(i))` for every row `i` of `out`. Rows of one length go through `bytes_hash`'s and `xxh64`'s branches the same way,
/// where rows of mixed lengths send each row down other branches than the last one's, and those mispredicted branches
/// are most of a row's time. Rows of 13 to 31 bytes go four at a time through `xxh64_four`. The rows are taken `WINDOW`
/// at a time, and each window's are read once in row order first, so reading them by length finds their bytes in cache.
/// A row's hash is `bytes_hash`'s whatever the order, and nothing is kept between calls.
fn by_length<'a>(out: &mut [u64], row: impl Fn(usize) -> &'a [u8]) {
    let mut idx = [0u16; WINDOW]; // (a window's rows a length at a time, as offsets from its first row)
    let mut touched = 0u8;
    for first in (0..out.len()).step_by(WINDOW) {
        let rows = first..(first + WINDOW).min(out.len());
        // pass 1, in row order: how many rows each short length has, a longer row hashed here, and each row's first and
        // last byte read, which brings its bytes into cache in address order (measured: without it, 60 to 120 bytes a
        // row out of cache hash 2x slower than row by row)
        let mut count = [0u16; BY_LENGTH];
        for i in rows.clone() {
            let b = row(i);
            if let (Some(f), Some(l)) = (b.first(), b.last()) {
                touched ^= f ^ l;
            }
            if b.len() < BY_LENGTH {
                count[b.len()] += 1;
            } else {
                out[i] = bytes_hash(b);
            }
        }
        // pass 2: each short length's rows, in row order, one length after another
        let mut start = [0u16; BY_LENGTH];
        let mut total = 0u16;
        for (s, c) in start.iter_mut().zip(&count) {
            *s = total;
            total += c;
        }
        for i in rows.clone() {
            let len = row(i).len();
            if len < BY_LENGTH {
                idx[usize::from(start[len])] = (i - first) as u16; // (under WINDOW)
                start[len] += 1;
            }
        }
        // pass 3: each length's rows, four at a time where the length has a four-lane step
        let mut lo = 0usize;
        for (len, &n) in count.iter().enumerate() {
            let of_len = &idx[lo..lo + usize::from(n)];
            lo += usize::from(n);
            let mut rest = of_len;
            if FOURS.contains(&len) {
                let mut lanes = of_len.chunks_exact(4);
                for g in &mut lanes {
                    let b: [&[u8]; 4] = std::array::from_fn(|j| row(first + usize::from(g[j])));
                    let h = xxh64_four(len, b);
                    for (&i, &v) in g.iter().zip(&h) {
                        out[first + usize::from(i)] = v;
                    }
                }
                rest = lanes.remainder();
            }
            for &i in rest {
                let i = first + usize::from(i);
                out[i] = bytes_hash(row(i));
            }
        }
    }
    std::hint::black_box(touched); // (so the reads of pass 1 stay)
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
        DataType::Boolean => out.extend(a.as_boolean().values().iter().map(bool_hash)),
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
        DataType::Utf8 => byte_hashes(a.as_string::<i32>(), out),
        DataType::LargeUtf8 => byte_hashes(a.as_string::<i64>(), out),
        DataType::Utf8View => view_hashes(a.as_string_view(), out),
        DataType::Binary => byte_hashes(a.as_binary::<i32>(), out),
        DataType::LargeBinary => byte_hashes(a.as_binary::<i64>(), out),
        DataType::BinaryView => view_hashes(a.as_binary_view(), out),
        DataType::FixedSizeBinary(_) => {
            let b = a.as_fixed_size_binary();
            out.extend((0..b.len()).map(|i| bytes_hash(b.value(i))));
        }
        // Instants: (seconds, nanoseconds) since the epoch, the zone ignored.
        DataType::Date32 => out.extend(a.as_primitive::<Date32Type>().values().iter().map(|&d| instant(i64::from(d) * 86_400, 0))),
        DataType::Date64 => instants::<Date64Type, 1_000>(a, out),
        DataType::Timestamp(unit, _) => match unit {
            TimeUnit::Second => instants::<TimestampSecondType, 1>(a, out),
            TimeUnit::Millisecond => instants::<TimestampMillisecondType, 1_000>(a, out),
            TimeUnit::Microsecond => instants::<TimestampMicrosecondType, 1_000_000>(a, out),
            TimeUnit::Nanosecond => instants::<TimestampNanosecondType, 1_000_000_000>(a, out),
        },
        DataType::Time32(TimeUnit::Second) => instants::<Time32SecondType, 1>(a, out),
        DataType::Time32(TimeUnit::Millisecond) => instants::<Time32MillisecondType, 1_000>(a, out),
        DataType::Time64(TimeUnit::Microsecond) => instants::<Time64MicrosecondType, 1_000_000>(a, out),
        DataType::Time64(TimeUnit::Nanosecond) => instants::<Time64NanosecondType, 1_000_000_000>(a, out),
        DataType::Duration(unit) => match unit {
            TimeUnit::Second => instants::<DurationSecondType, 1>(a, out),
            TimeUnit::Millisecond => instants::<DurationMillisecondType, 1_000>(a, out),
            TimeUnit::Microsecond => instants::<DurationMicrosecondType, 1_000_000>(a, out),
            TimeUnit::Nanosecond => instants::<DurationNanosecondType, 1_000_000_000>(a, out),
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
        DataType::Decimal32(_, s) => decimals(out, a.as_primitive::<Decimal32Type>().values(), i32::from(*s)),
        DataType::Decimal64(_, s) => decimals(out, a.as_primitive::<Decimal64Type>().values(), i32::from(*s)),
        DataType::Decimal128(_, s) => decimals(out, a.as_primitive::<Decimal128Type>().values(), i32::from(*s)),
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
    // A null row is NULL_HASH whatever its values hashed to. (A null buffer with no nulls, as a nullable column's batches
    // often carry, needs no pass; one with some is read 64 rows to a word, and only a null's bit is visited.)
    if let Some(nulls) = a.logical_nulls().filter(|n| n.null_count() > 0) {
        let hashes = &mut out[start..];
        for (word, valid) in nulls.inner().bit_chunks().iter_padded().enumerate() {
            let mut null = !valid;
            while null != 0 {
                let i = word * 64 + null.trailing_zeros() as usize;
                if i >= hashes.len() {
                    break; // (the last word's padding)
                }
                hashes[i] = NULL_HASH;
                null &= null - 1;
            }
        }
    }
    Ok(())
}

/// A byte array's hashes, walked over its offsets: each row's slice of the values buffer. A null row's offsets are still
/// valid, so its slice is hashed too and then replaced by the null pass in `fill`.
fn byte_hashes<T: ByteArrayType>(a: &GenericByteArray<T>, out: &mut Vec<u64>) {
    let start = out.len();
    let values = a.values();
    let offsets = a.value_offsets();
    let row = |i: usize| &values[offsets[i].as_usize()..offsets[i + 1].as_usize()];
    if varied(a.len(), |i| row(i).len()) {
        out.resize(start + a.len(), 0);
        by_length(&mut out[start..], row);
        return;
    }
    out.extend(offsets.windows(2).map(|w| bytes_hash(&values[w[0].as_usize()..w[1].as_usize()])));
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

/// A byte-view array's hashes, read from the views: an inline value (12 bytes or fewer) is hashed from the view's own
/// bytes, so no buffer is touched; a longer one from its buffer. The same answer as `bytes_hash` of the same bytes.
fn view_hashes<T: ByteViewType>(a: &GenericByteViewArray<T>, out: &mut Vec<u64>) {
    out.extend(a.views().iter().enumerate().map(|(i, &view)| {
        let len = view as u32; // the low 32 bits of a view are its length
        if len <= 12 {
            // inline: the view's two words as they are. arrow-rs refuses a view whose inline padding is not zero
            // (arrow-data 59.3 byte_view.rs), so there is no padding to mask.
            view_form(view as u64, (view >> 64) as u64)
        } else if a.is_null(i) {
            NULL_HASH // a null's view may point nowhere
        } else {
            bytes_hash(a.value(i).as_ref()) // 13 bytes and up: xxh64
        }
    }));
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
    out.extend(a.as_primitive::<T>().values().iter().map(|&v| int_hash(v.wide())));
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

/// A count of `PER_SEC` units per second, floored into (seconds, nanoseconds). The unit is a constant, so the division is
/// a multiply.
fn unit_instant<const PER_SEC: i64>(v: i64) -> u64 {
    instant(v.div_euclid(PER_SEC), (v.rem_euclid(PER_SEC) * (1_000_000_000 / PER_SEC)) as u32)
}

fn instants<T: ArrowPrimitiveType, const PER_SEC: i64>(a: &dyn Array, out: &mut Vec<u64>)
where
    T::Native: Wide,
{
    out.extend(a.as_primitive::<T>().values().iter().map(|&v| unit_instant::<PER_SEC>(v.wide())));
}

/// (months, days, nanoseconds) of an interval, each part as it is.
fn interval(months: i32, days: i32, nanos: i64) -> u64 {
    mix(mix(mix(i64::from(months) as u64) ^ i64::from(days) as u64) ^ nanos as u64)
}

/// A decimal's tag word, so a decimal's hash never equals a bytes hash of the same mantissa.
const DECIMAL_TAG: u64 = 0x6465_6369_6d61_6c00;

/// The scale a decimal is hashed at when its value there is a whole i128: 1.5, 1.50 and 1.500 are all 15 * 10^17.
const DECIMAL_SCALE: i32 = 18;

/// 10^0 to 10^18.
const POW10: [i64; 19] = {
    let mut p = [1i64; 19];
    let mut i = 1;
    while i < 19 {
        p[i] = p[i - 1] * 10;
        i += 1;
    }
    p
};

/// A decimal's hash: its value at scale 18 (`DECIMAL_SCALE`) when that is a whole i128, which is one multiply for a
/// mantissa that fits an i64 at a scale of 0 to 18 (the common case, no loop); else its mantissa with trailing zeros
/// taken off and that scale. Which of the two a value takes depends on the value alone, so a value hashes alike at
/// every scale and width (1.5 = 1.50 = 1.500, as DECIMAL(10,1) or DECIMAL(38,3) or a Decimal256).
#[inline]
fn decimal(m: i128, scale: i32) -> u64 {
    match at_scale(m, scale) {
        Some(c) => whole(c),
        None => {
            let (m, s) = strip_zeros(m, scale);
            words(m as u64, (m >> 64) as u64, DECIMAL_TAG ^ u64::from(s as u32))
        }
    }
}

/// A decimal's value at scale 18 (`at_scale`), hashed.
#[inline(always)]
fn whole(c: i128) -> u64 {
    view_form(c as u64, ((c >> 64) as u64) ^ DECIMAL_TAG)
}

/// One column's decimals at one scale, as `decimal` hashes them: at a scale of 0 to 18 the factor to scale 18 is found
/// once, so a mantissa that fits an i64 costs one multiply (no branch on the scale per row).
fn decimals<T: Copy + Into<i128>>(out: &mut Vec<u64>, ms: &[T], scale: i32) {
    if !(0..=DECIMAL_SCALE).contains(&scale) {
        return out.extend(ms.iter().map(|&m| decimal(m.into(), scale)));
    }
    let f = i128::from(POW10[(DECIMAL_SCALE - scale) as usize]);
    out.extend(ms.iter().map(|&m| {
        let m: i128 = m.into();
        match i64::try_from(m) {
            Ok(m) => whole(i128::from(m) * f), // as `at_scale`: |m| < 2^63, f <= 10^18 < 2^60, no overflow
            Err(_) => decimal(m, scale),
        }
    }));
}

/// `m * 10^-scale` at scale 18, if that is a whole number that fits an i128.
#[inline]
fn at_scale(m: i128, scale: i32) -> Option<i128> {
    if (0..=DECIMAL_SCALE).contains(&scale) {
        let f = POW10[(DECIMAL_SCALE - scale) as usize];
        return match i64::try_from(m) {
            Ok(m) => Some(i128::from(m) * i128::from(f)), // |m| < 2^63 and f <= 10^18 < 2^60: no overflow
            Err(_) => m.checked_mul(i128::from(f)),
        };
    }
    if m == 0 {
        return Some(0);
    }
    if scale < 0 {
        // (overflows whenever 10^e itself does not fit: |m| >= 1 then makes the value too big too)
        let e = u32::try_from(i64::from(DECIMAL_SCALE) - i64::from(scale)).ok()?;
        return 10i128.checked_pow(e).and_then(|p| m.checked_mul(p));
    }
    // scale > 18: whole only when m ends in scale - 18 zeros; past 10^38, no i128 but 0 does
    let d = 10i128.checked_pow((scale - DECIMAL_SCALE) as u32)?;
    (m % d == 0).then(|| m / d)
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

/// A Decimal256 as `decimal` (by value) when its mantissa, as it is or with its trailing zeros taken off, fits an i128;
/// else its stripped 32 little-endian bytes and that scale.
fn decimal256(m: i256, scale: i32) -> u64 {
    if let Some(m) = m.to_i128() {
        return decimal(m, scale);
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
        ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Decimal128Array, Decimal256Array, DictionaryArray, Float16Array,
        Date64Array, DurationMicrosecondArray, DurationMillisecondArray, DurationNanosecondArray, DurationSecondArray, Float32Array,
        Float64Array, Int32Array, Int64Array, IntervalMonthDayNanoArray, IntervalYearMonthArray, LargeBinaryArray, LargeStringArray,
        ListArray, NullArray, StringArray, StringViewArray, StructArray, Time32MillisecondArray, Time32SecondArray,
        Time64MicrosecondArray, Time64NanosecondArray, TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
        TimestampSecondArray, UInt8Array, UnionArray,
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
    fn every_time_unit_floors_to_its_instant() {
        // -1.5 s floors to -2 s and 0.5 s, in every unit with a sub-second part
        let sub = instant(-2, 500_000_000);
        assert_eq!(hashes_of(&TimestampMillisecondArray::from(vec![-1_500i64]))[0], sub);
        assert_eq!(hashes_of(&TimestampMicrosecondArray::from(vec![-1_500_000i64]))[0], sub);
        assert_eq!(hashes_of(&TimestampNanosecondArray::from(vec![-1_500_000_000i64]))[0], sub);
        assert_eq!(hashes_of(&DurationMillisecondArray::from(vec![-1_500i64]))[0], sub);
        assert_eq!(hashes_of(&DurationMicrosecondArray::from(vec![-1_500_000i64]))[0], sub);
        assert_eq!(hashes_of(&DurationNanosecondArray::from(vec![-1_500_000_000i64]))[0], sub);
        assert_eq!(hashes_of(&Time32MillisecondArray::from(vec![-1_500i32]))[0], sub);
        assert_eq!(hashes_of(&Time64MicrosecondArray::from(vec![-1_500_000i64]))[0], sub);
        assert_eq!(hashes_of(&Time64NanosecondArray::from(vec![-1_500_000_000i64]))[0], sub);
        assert_eq!(hashes_of(&Date64Array::from(vec![-1_500i64]))[0], sub);
        // -2 s in each unit with no sub-second part is the whole instant
        let whole = instant(-2, 0);
        assert_eq!(hashes_of(&TimestampSecondArray::from(vec![-2i64]))[0], whole);
        assert_eq!(hashes_of(&DurationSecondArray::from(vec![-2i64]))[0], whole);
        assert_eq!(hashes_of(&Time32SecondArray::from(vec![-2i32]))[0], whole);
    }

    #[test]
    fn decimals_of_one_value_hash_alike_whatever_the_scale() {
        let one = |v: i128, p: u8, s: i8| Decimal128Array::from(vec![v]).with_precision_and_scale(p, s).expect("valid");
        let a = hashes_of(&one(10, 10, 1));
        assert_eq!(a, hashes_of(&one(100, 10, 2)));
        assert_eq!(a, hashes_of(&one(1, 10, 0)));
        // every path of `at_scale` and the stripped one: past scale 18, a negative scale, a mantissa past an i64, a
        // value with no whole form at scale 18, and Decimal256 (fits an i128, and only once stripped)
        let wide = |v: i256, p: u8, s: i8| Decimal256Array::from(vec![v]).with_precision_and_scale(p, s).expect("valid");
        let ten = |e: u32| 10i128.pow(e);
        assert_eq!(a, hashes_of(&one(ten(20), 38, 20)));
        assert_eq!(a, hashes_of(&one(ten(30), 38, 30)));
        assert_eq!(a, hashes_of(&wide(i256::from_i128(ten(37)), 76, 37)));
        assert_eq!(a, hashes_of(&wide(i256::from_i128(ten(37)).wrapping_mul(i256::from_i128(ten(20))), 76, 57)));
        let fifteen_hundred = hashes_of(&one(1500, 10, 0));
        assert_eq!(fifteen_hundred, hashes_of(&one(15, 10, -2)));
        assert_eq!(fifteen_hundred, hashes_of(&one(150_000 * ten(18), 38, 20)));
        let tiny = hashes_of(&one(15, 38, 30)); // 1.5e-29: no whole form at scale 18, so the stripped one
        assert_eq!(tiny, hashes_of(&one(1500, 38, 32)));
        assert_eq!(tiny, hashes_of(&wide(i256::from_i128(15), 76, 30)));
        let big = hashes_of(&one(i128::MAX / 10 * 10, 38, 0)); // too big at scale 18: the stripped form
        assert_eq!(big, hashes_of(&wide(i256::from_i128(i128::MAX / 10 * 10).wrapping_mul(i256::from_i128(10)), 76, 1)));
        assert_ne!(a, fifteen_hundred);
        assert_ne!(a, tiny);
        assert_ne!(hashes_of(&one(-10, 10, 1)), a);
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
        assert_eq!(s, vec![bytes_hash(b"abc"), NULL_HASH]);
        assert_eq!(hashes_of(&BinaryArray::from(vec![b"abc".as_ref()])), vec![bytes_hash(b"abc")]);
        assert_eq!(hashes_of(&BooleanArray::from(vec![Some(true), None])), vec![mix(1), NULL_HASH]);
    }

    /// Every byte-view length from 0 to 40 (inline, and past the 12-byte inline limit, and past 16): the view arrays hash
    /// as `bytes_hash` of the same bytes, and as the Utf8 and Binary arrays of the same values.
    #[test]
    fn byte_views_hash_as_their_bytes_at_every_length() {
        let strings: Vec<String> = (0..=40usize).map(|n| (0..n).map(|i| char::from(b'a' + (i * 7 % 26) as u8)).collect()).collect();
        let blobs: Vec<Vec<u8>> = (0..=40usize).map(|n| (0..n).map(|i| (i * 37 + n) as u8).collect()).collect();
        let want_s: Vec<u64> = strings.iter().map(|s| bytes_hash(s.as_bytes())).collect();
        let want_b: Vec<u64> = blobs.iter().map(|b| bytes_hash(b)).collect();
        let utf8 = hashes_of(&StringArray::from(strings.iter().map(String::as_str).collect::<Vec<_>>()));
        let binary = hashes_of(&BinaryArray::from(blobs.iter().map(Vec::as_slice).collect::<Vec<_>>()));
        assert_eq!(utf8, want_s);
        assert_eq!(binary, want_b);
        assert_eq!(hashes_of(&StringViewArray::from(strings.iter().map(String::as_str).collect::<Vec<_>>())), want_s);
        assert_eq!(hashes_of(&BinaryViewArray::from(blobs.iter().map(Vec::as_slice).collect::<Vec<_>>())), want_b);
        // a null inside a view array is NULL_HASH, whatever its view says
        let nulled: StringViewArray = vec![Some("short"), None, Some("a string past twelve bytes")].into_iter().collect();
        assert_eq!(hashes_of(&nulled), vec![bytes_hash(b"short"), NULL_HASH, bytes_hash(b"a string past twelve bytes")]);
    }

    /// The short path built the plain way, a zeroed 16-byte buffer with the length and the bytes copied in, as the reference
    /// that `le` must match.
    #[test]
    fn bytes_hash_is_its_view_forms_at_every_length() {
        fn reference(b: &[u8]) -> u64 {
            let mut buf = [0u8; 16];
            buf[..4].copy_from_slice(&(b.len() as u32).to_le_bytes());
            buf[4..4 + b.len()].copy_from_slice(b);
            view_form(u64::from_le_bytes(buf[..8].try_into().expect("8 bytes")), u64::from_le_bytes(buf[8..].try_into().expect("8 bytes")))
        }
        for n in 0..=64usize {
            let fillings = [vec![0x00u8; n], vec![0xffu8; n], (0..n).map(|i| (i * 37 + 11) as u8).collect::<Vec<u8>>()];
            for b in &fillings {
                let want = if n <= 12 { reference(b) } else { xxh64(b) };
                assert_eq!(bytes_hash(b), want, "length {n}");
            }
        }
    }

    /// Each byte array hashes its valid rows as their values, and its null rows as `NULL_HASH`, whole and sliced.
    #[test]
    fn byte_arrays_hash_as_their_values_with_nulls() {
        // row i holds i bytes (0 to 40), and every 5th row is null
        let rows: Vec<Option<Vec<u8>>> =
            (0..41usize).map(|i| (i % 5 != 4).then(|| (0..i).map(|j| b'a' + ((j * 7 + i) % 26) as u8).collect())).collect();
        let want: Vec<u64> = rows.iter().map(|r| r.as_ref().map_or(NULL_HASH, |v| bytes_hash(v))).collect();
        let texts: Vec<Option<&str>> = rows.iter().map(|r| r.as_deref().map(|v| std::str::from_utf8(v).expect("ascii"))).collect();
        let blobs: Vec<Option<&[u8]>> = rows.iter().map(|r| r.as_deref()).collect();
        let arrays: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(texts.clone())),
            Arc::new(LargeStringArray::from(texts)),
            Arc::new(BinaryArray::from(blobs.clone())),
            Arc::new(LargeBinaryArray::from(blobs)),
        ];
        for a in &arrays {
            assert_eq!(hashes_of(a.as_ref()), want);
            assert_eq!(hashes_of(a.slice(3, 20).as_ref()), want[3..23].to_vec());
        }
    }

    /// The null pass reads the bitmap 64 rows to a word: nulls on and around word edges, in arrays sliced at and off an
    /// edge, are NULL_HASH and every other row its value's hash.
    #[test]
    fn nulls_at_word_edges_hash_as_null() {
        let null = |i: i64| i % 7 == 0 || [63, 64, 65, 127, 128, 199].contains(&i);
        let a = Int64Array::from((0..200i64).map(|i| (!null(i)).then_some(i * 3)).collect::<Vec<_>>());
        for (at, len) in [(0, 200), (5, 150), (64, 100), (130, 70), (63, 2)] {
            let want: Vec<u64> = (at..at + len).map(|i| if null(i as i64) { NULL_HASH } else { int_hash(i as i64 * 3) }).collect();
            assert_eq!(hashes_of(&a.slice(at, len)), want, "slice at {at}, {len} rows");
        }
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

    #[test]
    fn xxh64_four_is_xxh64_at_each_length() {
        for len in 13..=31usize {
            let rows: Vec<Vec<u8>> = (0..4usize)
                .map(|j| if j == 3 { vec![0xff; len] } else { (0..len).map(|i| (i * 37 + 11 + 5 * j) as u8).collect() })
                .collect();
            let refs: [&[u8]; 4] = std::array::from_fn(|j| rows[j].as_slice());
            assert_eq!(xxh64_four(len, refs), refs.map(xxh64), "len {len}");
        }
    }

    #[test]
    fn columns_of_varying_lengths_hash_row_by_row() {
        let n = 1_000usize;
        let len_of = |i: usize| (mix(i as u64) % 160) as usize;
        let byte = |i: usize, j: usize| b'a' + (mix((i * 1000 + j) as u64) % 26) as u8;
        // a null every 7th row; a null's bytes are not in the array
        let rows: Vec<Option<String>> = (0..n)
            .map(|i| (i % 7 != 6).then(|| (0..len_of(i)).map(|j| char::from(byte(i, j))).collect::<String>()))
            .collect();
        let want: Vec<u64> = rows.iter().map(|r| r.as_ref().map_or(NULL_HASH, |s| bytes_hash(s.as_bytes()))).collect();
        let utf8 = rows.iter().map(|r| r.as_deref()).collect::<StringArray>();
        let large = rows.iter().map(|r| r.as_deref()).collect::<LargeStringArray>();
        let binary = rows.iter().map(|r| r.as_deref().map(str::as_bytes)).collect::<BinaryArray>();
        let large_binary = rows.iter().map(|r| r.as_deref().map(str::as_bytes)).collect::<LargeBinaryArray>();
        let view = rows.iter().map(|r| r.as_deref()).collect::<StringViewArray>();
        assert!(varied(utf8.len(), |i| utf8.value(i).len()));
        assert_eq!(hashes_of(&utf8), want);
        assert_eq!(hashes_of(&large), want);
        assert_eq!(hashes_of(&binary), want);
        assert_eq!(hashes_of(&large_binary), want);
        assert_eq!(hashes_of(&view), want);
        // a slice of the Utf8 array: its offsets start partway into the values buffer
        let sliced = utf8.slice(5, 900);
        assert!(varied(sliced.len(), |i| sliced.value(i).len()));
        assert_eq!(hashes_of(&sliced), &want[5..905]);
        // one length (30 bytes, contents varying) and no nulls: not worth taking by length, and still each row's hash
        let same: Vec<String> = (0..n).map(|i| (0..30).map(|j| char::from(byte(i, j))).collect()).collect();
        let one = same.iter().map(|s| Some(s.as_str())).collect::<StringArray>();
        assert!(!varied(one.len(), |i| one.value(i).len()));
        let want_one: Vec<u64> = same.iter().map(|s| bytes_hash(s.as_bytes())).collect();
        assert_eq!(hashes_of(&one), want_one);
    }

    /// The rules pinned: kept sketches depend on these. Changing a rule for a type already taken needs a new sketch
    /// format byte, never an edit here.
    #[test]
    fn hashes_never_change() {
        let cases: Vec<(&str, ArrayRef, u64)> = vec![
            ("bigint 1", Arc::new(Int64Array::from(vec![1])), 0xD153_941F_83D0_CC19),
            ("double 1.5", Arc::new(Float64Array::from(vec![1.5])), 0xD6DA_B18E_1392_608A),
            ("nan", Arc::new(Float64Array::from(vec![f64::NAN])), 0xC729_71D8_2E15_BB46),
            ("utf8 abc", Arc::new(StringArray::from(vec!["abc"])), 0x08B9_9C97_346B_18BA),
            ("utf8 empty", Arc::new(StringArray::from(vec![""])), 0xB828_CF1B_C14A_03FA),
            ("utf8 12 bytes", Arc::new(StringArray::from(vec!["abcdefghijkl"])), 0xB344_D470_05F6_7CC9),
            ("utf8 13 bytes", Arc::new(StringArray::from(vec!["abcdefghijklm"])), 0x934A_DBC0_EBC5_1325),
            ("utf8 16 bytes", Arc::new(StringArray::from(vec!["abcdefghijklmnop"])), 0x71CE_8137_CA2D_D53D),
            ("utf8 17 bytes", Arc::new(StringArray::from(vec!["abcdefghijklmnopq"])), 0x8FEF_F49D_8F62_F402),
            ("timestamp us", Arc::new(TimestampMicrosecondArray::from(vec![1_700_000_000_123_456i64])), 0x6750_1BDB_17A3_23BD),
            ("timestamp ns", Arc::new(TimestampNanosecondArray::from(vec![1_700_000_000_123_456_789i64])), 0xAA83_836A_7FB3_527E),
            ("timestamp before 1970 ms", Arc::new(TimestampMillisecondArray::from(vec![-1_500i64])), 0xBA41_5BEB_B8D8_148C),
            ("date32", Arc::new(Date32Array::from(vec![19_675])), 0x2366_A339_33A8_00EB),
            ("time64 us", Arc::new(Time64MicrosecondArray::from(vec![45_240_000_000i64])), 0x6E76_2C0F_A9B6_E975),
            ("decimal(10,2) 1.50", Arc::new(Decimal128Array::from(vec![150i128]).with_precision_and_scale(10, 2).expect("valid")), 0x4759_1D03_0EF2_0E02),
            ("decimal(15,2) 123.40", Arc::new(Decimal128Array::from(vec![12_340i128]).with_precision_and_scale(15, 2).expect("valid")), 0x9FEF_234E_2EF2_6E99),
            ("interval mdn", Arc::new(IntervalMonthDayNanoArray::from(vec![IntervalMonthDayNano::new(14, 3, 4_000)])), 0xB016_4E92_93B2_64E9),
            ("struct {1, NULL}", Arc::new(StructArray::from(vec![
                (field("a", DataType::Int32), Arc::new(Int32Array::from(vec![Some(1)])) as ArrayRef),
                (field("b", DataType::Int32), Arc::new(Int32Array::from(vec![None::<i32>])) as ArrayRef),
            ])), 0x5068_0C91_6B6B_E198),
            ("list [1, NULL]", Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![Some(vec![Some(1), None])])), 0x881C_6EDB_DA7E_E87A),
            ("dictionary a,b", Arc::new(DictionaryArray::<Int32Type>::from_iter(vec!["a", "b"])), 0x7664_D339_EB18_8C6D),
            ("union", Arc::new(UnionArray::try_new(
                UnionFields::try_new(vec![0i8], vec![Field::new("i", DataType::Int32, true)]).expect("fields"),
                vec![0i8].into(),
                None,
                vec![Arc::new(Int32Array::from(vec![7])) as ArrayRef],
            ).expect("union")), 0x9CD2_1FB9_4722_0BD4),
            // (the types L2 found unpinned: each of these hashes as the value its name says)
            ("double 1.5 (float32)", Arc::new(Float32Array::from(vec![1.5f32])), 0xD6DA_B18E_1392_608A),
            ("fixed binary(3) abc", Arc::new(datafusion::arrow::array::FixedSizeBinaryArray::try_new(3, datafusion::arrow::buffer::Buffer::from_vec(b"abc".to_vec()), None).expect("valid")), 0x08B9_9C97_346B_18BA),
            ("decimal(10,2) 1.50 (256)", Arc::new(Decimal256Array::from(vec![datafusion::arrow::datatypes::i256::from_i128(150)]).with_precision_and_scale(10, 2).expect("valid")), 0x4759_1D03_0EF2_0E02),
            ("run-end of bigint 1", Arc::new(RunArray::<Int32Type>::try_new(&Int32Array::from(vec![1]), &Int64Array::from(vec![1])).expect("valid")), 0xD153_941F_83D0_CC19),
            ("boolean true", Arc::new(BooleanArray::from(vec![true])), 0x910A_2DEC_8902_5CC1),
            ("map {\"a\": 1}", Arc::new({
                let mut b = datafusion::arrow::array::MapBuilder::new(None, datafusion::arrow::array::StringBuilder::new(), datafusion::arrow::array::Int32Builder::new());
                b.keys().append_value("a");
                b.values().append_value(1);
                b.append(true).expect("valid");
                b.finish()
            }), 0xCA06_1210_B1FF_36A1),
            ("date64 19675 days", Arc::new(datafusion::arrow::array::Date64Array::from(vec![19_675i64 * 86_400_000])), 0x2366_A339_33A8_00EB),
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
