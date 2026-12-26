//! Short loops over a column's numbers as the processor runs them fastest (ADR-151): its memory asked for ahead, 64 answers made
//! the 64 bits of a word, eight keys looked up at once. What a processor has no such instruction for, a plain loop does, with the
//! same answers. The one module of the scans that names a processor's own instructions, so the only one with `unsafe`.
use datafusion::arrow::array::ArrowNativeTypeOp;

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
        if size_of::<T>() > 4 || bits.is_empty() || bits.len() > 1 << 26 || !std::arch::is_x86_feature_detected!("avx2") {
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

#[cfg(test)]
mod tests {
    use super::*;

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
            for words in [0, 1, 3, 1000] {
                let bits: Vec<u64> = (0..words).map(|_| next() << 32 ^ next()).collect();
                let (least, most, span): (i64, i64, i64) = (T::MIN_TOTAL_ORDER.into(), T::MAX_TOTAL_ORDER.into(), words * 64);
                for less in [0, 5, -5, least, least - 9, least - span + 1, least - span, most, most - 1, most - span, most + 1, 1 << 33, -(1 << 33), i64::MAX, i64::MIN] {
                    let Some(eights) = Eights::of::<T>(less, &bits) else { continue };
                    for round in 0..50 {
                        // (every other round's keys lie about the bits)
                        let keys: [T; 64] = std::array::from_fn(|_| if round % 2 == 0 { of(next()) } else { of(less.wrapping_add(next() as i64 % (2 * span).max(1) - span / 2) as u64) });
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
}
