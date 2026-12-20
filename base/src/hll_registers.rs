//! HyperLogLog's register rule and estimator, any p: hll.rs's p = 14 and a file's p = 8 (sketch.rs). Adapted from Apache
//! DataFusion 55.1's hyperloglog (Apache-2.0): the same registers and the same estimator, moved here from hll.rs and
//! sketch.rs so one rule serves both sketches, never copied.
//!
//! The rule is kept data's: hll.rs's DENSE sketches and sketch.rs's format 1 depend on it, so it is never edited. A change
//! is a new format byte in both.
//!
//! The estimator uses IEEE-exact operations only (no `powi`, no `ln`), so its answer is the same on every platform. `0.5 / ln 2`
//! is written as its bits, the same value (0.7213475204444817).

/// The register a hash goes to, and its rho: the index is the low p bits; rho is one more than the trailing zeros of the
/// hash's rest, with a 1 set above them (so at most 64 - p + 1).
#[inline]
fn register_for_hash(hash: u64, p: usize) -> (usize, u8) {
    let index = (hash & ((1_u64 << p) - 1)) as usize;
    let rho = (((hash >> p) | (1_u64 << (64 - p))).trailing_zeros() + 1) as u8;
    (index, rho)
}

/// Adds `hash` to `regs`: the register its low bits name takes its rho if that is larger. `M` is a power of two (at least
/// 2), and p is its log2, so the mask and the shift fold for each caller's constant M.
#[inline]
pub fn add<const M: usize>(regs: &mut [u8; M], hash: u64) {
    const { assert!(M.is_power_of_two() && M >= 2) };
    let (index, rho) = register_for_hash(hash, M.trailing_zeros() as usize);
    regs[index] = regs[index].max(rho);
}

/// The largest register the rule makes at p: 64 - p + 1 (57 at p = 8, 51 at p = 14).
pub const fn max_rho(p: usize) -> u8 {
    (64 - p + 1) as u8
}

/// The estimate of the set the registers hold: Ertl's estimator over their histogram, with p = log2 of the registers'
/// count. Every register is at most `max_rho(p)`; the callers check that before they count.
pub fn count(regs: &[u8]) -> u64 {
    let p = regs.len().trailing_zeros() as usize;
    let mut histogram = [0u32; 66];
    for &r in regs {
        histogram[r as usize] += 1;
    }
    count_from_histogram(&histogram, regs.len() as f64, 64 - p)
}

/// The estimator of "New cardinality estimation algorithms for HyperLogLog sketches" (Otmar Ertl, arXiv:1702.01284), over
/// a register histogram of m registers, with q = 64 - p bits of rho: entries 0..=q + 1 are used.
fn count_from_histogram(histogram: &[u32; 66], m: f64, q: usize) -> u64 {
    let mut z = m * hll_tau((m - histogram[q + 1] as f64) / m);
    for i in histogram[1..=q].iter().rev() {
        z += *i as f64;
        z *= 0.5;
    }
    z += m * hll_sigma(histogram[0] as f64 / m);
    (f64::from_bits(0x3FE7_1547_652B_82FE) * m * m / z).round() as u64
}

/// Helper sigma of the estimator above.
#[inline]
fn hll_sigma(x: f64) -> f64 {
    if x == 1. {
        f64::INFINITY
    } else {
        let mut y = 1.0;
        let mut z = x;
        let mut x = x;
        loop {
            x *= x;
            let z_prime = z;
            z += x * y;
            y += y;
            if z_prime == z {
                break;
            }
        }
        z
    }
}

/// Helper tau of the estimator above.
#[inline]
fn hll_tau(x: f64) -> f64 {
    if x == 0.0 || x == 1.0 {
        0.0
    } else {
        let mut y = 1.0;
        let mut z = 1.0 - x;
        let mut x = x;
        loop {
            x = x.sqrt();
            let z_prime = z;
            y *= 0.5;
            z -= (1.0 - x) * (1.0 - x) * y;
            if z_prime == z {
                break;
            }
        }
        z / 3.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// bigint 1's pinned hash (`hashes::hashes_never_change`): register 25 with rho 3 at p = 8, register 3097 with rho 1 at p = 14.
    const BIGINT_ONE: u64 = 0xD153_941F_83D0_CC19;

    #[test]
    fn bigint_one_goes_where_its_low_bits_say() {
        assert_eq!(register_for_hash(BIGINT_ONE, 8), (25, 3));
        assert_eq!(register_for_hash(BIGINT_ONE, 14), (3097, 1));
    }

    #[test]
    fn a_zero_hash_takes_the_largest_rho() {
        assert_eq!(register_for_hash(0, 8), (0, 57));
        assert_eq!(register_for_hash(0, 14), (0, 51));
    }

    #[test]
    fn the_largest_hash_is_rho_one() {
        assert_eq!(register_for_hash(u64::MAX, 8), (255, 1));
    }

    /// `add` keeps the larger rho: 0x1019's rest is 0x10 (four trailing zeros, so rho 5) and index 25; 0x119's is 1 (rho 1).
    #[test]
    fn add_keeps_the_larger_rho() {
        let mut regs = [0u8; 256];
        add(&mut regs, BIGINT_ONE);
        assert_eq!(regs[25], 3);
        add(&mut regs, 0x119);
        assert_eq!(regs[25], 3);
        add(&mut regs, 0x1019);
        assert_eq!(regs[25], 5);
    }

    #[test]
    fn an_empty_sketch_counts_zero() {
        assert_eq!(count(&[0u8; 256]), 0);
    }

    #[test]
    fn max_rho_is_57_at_p_8_and_51_at_p_14() {
        assert_eq!(max_rho(8), 57);
        assert_eq!(max_rho(14), 51);
    }
}
