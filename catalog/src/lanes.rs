//! Short loops over a column's numbers as the processor runs them fastest (ADR-151): its memory asked for ahead, 64 answers made
//! the 64 bits of a word, eight keys looked up at once, the rows a filter keeps written eight at a time. What a processor has no
//! such instruction for, a plain loop does, or arrow's own kernel, with the same answers. The one module of the scans that names
//! a processor's own instructions, so the only one with `unsafe`.
use datafusion::arrow::array::{Array, ArrayRef, ArrowNativeTypeOp};
use datafusion::arrow::buffer::BooleanBuffer;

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

/// A bit for each of `is`, the first the lowest.
#[cfg(target_arch = "x86_64")]
pub fn mask(is: [bool; 64]) -> u64 {
    use std::arch::x86_64::{_mm_loadu_si128, _mm_movemask_epi8};
    let is = is.map(|is| u8::from(is).wrapping_neg());
    // Safety: every x86-64 processor has SSE2, and each load is of the 16 bytes it is given.
    is.as_chunks::<16>().0.iter().rev().fold(0, |word, of| word << 16 | unsafe { _mm_movemask_epi8(_mm_loadu_si128(of.as_ptr().cast())) } as u64)
}

/// (The lowest bits of eight bytes by a multiplication.)
#[cfg(not(target_arch = "x86_64"))]
pub fn mask(is: [bool; 64]) -> u64 {
    let is = is.map(u8::from);
    is.as_chunks::<8>().0.iter().rev().fold(0, |word, &eight| word << 8 | u64::from_le_bytes(eight).wrapping_mul(0x0102_0408_1020_4080) >> 56)
}

/// The bits as eight keys at once are looked up in them, where the processor can (AVX2): a third of the time of one after
/// another. The keys, of four bytes or fewer, are taken as their distance past `first`, the least one that may have a bit.
#[cfg(target_arch = "x86_64")]
pub struct Eights<'a> {
    first: u32,
    span: u32, // (what the last one that may have a bit is past it)
    at: u32,   // (the place of the first one's bit)
    bits: &'a [u64],
}

#[cfg(target_arch = "x86_64")]
impl<'a> Eights<'a> {
    /// `bits` for keys of type `T`, a key's place there `less` below it; None where they are looked up one by one.
    pub fn of<T: ArrowNativeTypeOp + Into<i64>>(less: i64, bits: &'a [u64]) -> Option<Eights<'a>> {
        if size_of::<T>() > 4 || bits.len() > 1 << 26 || !std::arch::is_x86_feature_detected!("avx2") {
            return None; // (a key, or a bit's place, of more than 32 bits)
        }
        let past = less.checked_add(bits.len() as i64 * 64)?;
        let (first, last) = (less.max(T::MIN_TOTAL_ORDER.into()), (past - 1).min(T::MAX_TOTAL_ORDER.into()));
        (first <= last).then(|| Eights { first: first as u32, span: (last - first) as u32, at: (first - less) as u32, bits })
    }

    /// A bit for each of 64 keys: its own, or 1 for one that has none here.
    pub fn look<T: Copy + Into<i64>>(&self, keys: &[T; 64]) -> u64 {
        // Safety: `of` makes one only where the processor has AVX2.
        unsafe { self.avx2(keys) }
    }

    // (Plain loops and no closures: one made here has AVX2 too, so what it is given to can't take it in, and each key was a call.)
    #[target_feature(enable = "avx2")]
    fn avx2<T: Copy + Into<i64>>(&self, keys: &[T; 64]) -> u64 {
        use std::arch::x86_64::*;
        let mut past = [0u32; 64];
        for (past, key) in past.iter_mut().zip(keys) {
            *past = (Into::<i64>::into(*key) as u32).wrapping_sub(self.first);
        }
        let (span, first) = (_mm256_set1_epi32(self.span as i32), _mm256_set1_epi32(self.at as i32));
        let (ones, low) = (_mm256_set1_epi32(-1), _mm256_set1_epi32(31));
        let mut word = 0;
        for (i, past) in past.as_chunks::<8>().0.iter().enumerate() {
            // Safety: the load is of the eight it is given; a key past `span` reads nothing, and any other a half of a word of `bits`.
            let past = unsafe { _mm256_loadu_si256(past.as_ptr().cast()) };
            let has = _mm256_cmpeq_epi32(_mm256_min_epu32(past, span), past);
            let at = _mm256_add_epi32(past, first);
            let halves = unsafe { _mm256_mask_i32gather_epi32::<4>(ones, self.bits.as_ptr().cast(), _mm256_srli_epi32::<5>(at), has) };
            let bit = _mm256_sllv_epi32(halves, _mm256_andnot_si256(at, low)); // (its bit as the sign)
            word |= u64::from(_mm256_movemask_ps(_mm256_castsi256_ps(bit)) as u8) << (8 * i);
        }
        word
    }
}

/// (No other processor has a load of eight places at once worth its time.)
#[cfg(not(target_arch = "x86_64"))]
pub enum Eights {}

#[cfg(not(target_arch = "x86_64"))]
impl Eights {
    pub fn of<T>(_: i64, _: &[u64]) -> Option<Eights> { None }
    pub fn look<T>(&self, _: &[T; 64]) -> u64 { match *self {} }
}

/// The rows of `array` that `kept` has, eight of its rows a step whatever is kept of them, where the processor can (AVX2) and the
/// array holds one, two or four bytes a value and no NULL. None for any other, which arrow's filter takes: it writes down where
/// each row is, then fetches it.
#[cfg(target_arch = "x86_64")]
pub fn packed(array: &ArrayRef, kept: &BooleanBuffer) -> Option<ArrayRef> {
    use datafusion::arrow::array::{make_array, ArrayData};
    use datafusion::arrow::buffer::Buffer;
    let width = array.data_type().primitive_width().filter(|width| [1, 2, 4].contains(width))?;
    if array.null_count() > 0 || !(std::arch::is_x86_feature_detected!("avx2") && std::arch::is_x86_feature_detected!("popcnt")) {
        return None;
    }
    let (held, rows) = (array.to_data(), array.len());
    // Safety: the processor has what `pack` asks for.
    let values = match width {
        1 => Buffer::from_vec(unsafe { pack::<u8>(&held.buffer(0)[..rows], kept) }),
        2 => Buffer::from_vec(unsafe { pack::<u16>(&held.buffer(0)[..rows], kept) }),
        _ => Buffer::from_vec(unsafe { pack::<u32>(&held.buffer(0)[..rows], kept) }),
    };
    let rows = values.len() / width;
    ArrayData::builder(array.data_type().clone()).len(rows).add_buffer(values).build().ok().map(make_array)
}

#[cfg(not(target_arch = "x86_64"))]
pub fn packed(_: &ArrayRef, _: &BooleanBuffer) -> Option<ArrayRef> { None }

/// The places of the bits set in each byte, the lowest first.
#[cfg(target_arch = "x86_64")]
static SET: [[u8; 8]; 256] = {
    let mut of = [[0; 8]; 256];
    let mut byte = 0;
    while byte < 256 {
        let (mut bit, mut nth) = (0, 0);
        while bit < 8 {
            if byte >> bit & 1 == 1 {
                of[byte][nth] = bit as u8;
                nth += 1;
            }
            bit += 1;
        }
        byte += 1;
    }
    of
};

/// The values of `held`, of one, two or four bytes each, that `kept` has. (Plain loops and no closures, as `Eights::avx2`.)
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2,popcnt")]
fn pack<T: Copy>(held: &[T], kept: &BooleanBuffer) -> Vec<T> {
    use std::arch::x86_64::*;
    assert_eq!(held.len(), kept.len());
    let mut all = Vec::with_capacity(kept.count_set_bits() + 8); // (each step writes eight, and the next goes over those not kept)
    let mut len = 0;
    for (block, word) in held.chunks(64).zip(kept.bit_chunks().iter_padded()) {
        if word == 0 {
            continue;
        }
        if let Ok(block) = block.try_into() {
            ahead::<T>(block);
        }
        for (eight, byte) in block.chunks(8).zip(word.to_le_bytes()) {
            if eight.len() < 8 {
                for i in 0..eight.len() {
                    if byte >> i & 1 == 1 {
                        all.spare_capacity_mut()[len].write(eight[i]);
                        len += 1;
                    }
                }
                break;
            }
            // Safety: the loads are of eight values and of eight places; what is written is eight values past those kept so far,
            // which `all` has room for.
            unsafe {
                let (from, to) = (eight.as_ptr(), all.as_mut_ptr().add(len));
                let places = _mm_loadl_epi64(SET[byte as usize].as_ptr().cast());
                match size_of::<T>() {
                    1 => _mm_storel_epi64(to.cast(), _mm_shuffle_epi8(_mm_loadl_epi64(from.cast()), places)),
                    2 => {
                        let twice = _mm_slli_epi16::<1>(_mm_unpacklo_epi8(places, places));
                        let bytes = _mm_or_si128(twice, _mm_set1_epi16(0x0100)); // (a value's two bytes, side by side)
                        _mm_storeu_si128(to.cast(), _mm_shuffle_epi8(_mm_loadu_si128(from.cast()), bytes))
                    }
                    _ => _mm256_storeu_si256(to.cast(), _mm256_permutevar8x32_epi32(_mm256_loadu_si256(from.cast()), _mm256_cvtepu8_epi32(places))),
                }
            }
            len += byte.count_ones() as usize;
        }
    }
    // Safety: the first `len` are written.
    unsafe { all.set_len(len) };
    all
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{BooleanArray, Date32Array, Float32Array, Int64Array, UInt16Array, UInt32Array, UInt8Array};
    use datafusion::arrow::compute::filter;
    use std::sync::Arc;

    /// 64 keys looked up eight at a time have the bits they have one after another: those at the ends of their type and of the
    /// bits, and those with no bit, below or past them.
    #[test]
    fn eight_keys_at_once_have_the_bits_they_have_alone() {
        fn told<T: ArrowNativeTypeOp + Into<i64>>(of: impl Fn(u64) -> T) {
            let mut dice = 7u64;
            let mut next = || {
                dice = dice.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                dice >> 20
            };
            for words in [1, 3, 1000] {
                let bits: Vec<u64> = (0..words).map(|_| next() << 32 ^ next()).collect();
                let (least, most, span): (i64, i64, i64) = (T::MIN_TOTAL_ORDER.into(), T::MAX_TOTAL_ORDER.into(), words * 64);
                for less in [0, 5, -5, least, least - 9, least - span + 1, least - span, most, most - 1, most - span, most + 1, 1 << 33, -(1 << 33), i64::MAX, i64::MIN] {
                    let Some(eights) = Eights::of::<T>(less, &bits) else { continue };
                    for round in 0..50 {
                        // (every other round's keys lie about the bits)
                        let keys: [T; 64] = std::array::from_fn(|_| if round % 2 == 0 { of(next()) } else { of(less.wrapping_add(next() as i64 % (2 * span) - span / 2) as u64) });
                        let alone = |key: T| {
                            let at = Into::<i64>::into(key).wrapping_sub(less) as usize;
                            bits.get(at / 64).map_or(1, |word| word >> (at % 64) & 1)
                        };
                        let expected = keys.iter().rev().fold(0, |word, &key| word << 1 | alone(key));
                        assert_eq!(eights.look(&keys), expected, "{words} words from {less}: {keys:?}");
                    }
                }
            }
        }
        told(|n| n as u8);
        told(|n| n as u16);
        told(|n| n as u32);
        told(|n| n as i16);
        told(|n| n as i32);
        #[cfg(target_arch = "x86_64")]
        assert!(!std::arch::is_x86_feature_detected!("avx2") || Eights::of::<u32>(-5, &[1]).is_some());
        assert!(Eights::of::<i64>(0, &[1]).is_none() && Eights::of::<u8>(300, &[1]).is_none());
    }

    /// The rows packed are arrow's filter's, of each width and share kept, of a slice, and of rows that fill no block.
    #[test]
    fn rows_packed_are_those_a_filter_keeps() {
        let of = |i: u32| i.wrapping_mul(2_654_435_761);
        let held: [ArrayRef; 5] = [
            Arc::new(UInt8Array::from_iter_values((0..9000).map(|i| of(i) as u8))),
            Arc::new(UInt16Array::from_iter_values((0..9000).map(|i| of(i) as u16))),
            Arc::new(UInt32Array::from_iter_values((0..9000).map(of))),
            Arc::new(Date32Array::from_iter_values((0..9000).map(|i| of(i) as i32))),
            Arc::new(Float32Array::from_iter_values((0..9000).map(|i| i as f32 / 7.0))),
        ];
        for (from, rows) in [(0, 9000), (0, 8192), (3, 8192), (77, 129), (5, 64), (1, 8), (2, 7), (9, 0)] {
            for share in [0, 1, 30, 128, 200, 255, 256] {
                let mask = BooleanBuffer::collect_bool(rows + 5, |i| of(i as u32) >> 24 < share).slice(5, rows); // (its bits begin within a byte)
                for held in &held {
                    let held = held.slice(from, rows);
                    let expected = filter(&held, &BooleanArray::new(mask.clone(), None)).unwrap();
                    #[cfg(target_arch = "x86_64")]
                    assert!(!std::arch::is_x86_feature_detected!("avx2") || packed(&held, &mask).is_some());
                    if let Some(packed) = packed(&held, &mask) {
                        assert_eq!(&packed, &expected, "{} from {from}, {rows} rows, {share} of 256 kept", held.data_type());
                    }
                }
            }
        }
        let mask = BooleanBuffer::new_set(2);
        assert!(packed(&(Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef), &mask).is_none(), "eight bytes a value are arrow's");
        assert!(packed(&(Arc::new(UInt8Array::from(vec![Some(1), None])) as ArrayRef), &mask).is_none(), "NULLs are arrow's");
    }
}
