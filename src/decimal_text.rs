//! A DECIMAL as text: its digits, and its point before the last `scale` of them. Arrow makes a string of each and a second one with
//! the point in it: 100 ns a value.

use crate::moment_text::{each, two};
use datafusion::arrow::array::{Array, ArrayRef, AsArray};
use datafusion::arrow::datatypes::{DataType, Decimal128Type};
use datafusion::common::Result;

/// `a`'s values as Arrow's cast writes them, `-0.05`; None where `a` is no DECIMAL of a scale from 0 on.
pub(crate) fn of(a: &ArrayRef) -> Result<Option<ArrayRef>> {
    let DataType::Decimal128(_, scale @ 0..) = a.data_type() else { return Ok(None) };
    let (values, scale) = (a.as_primitive::<Decimal128Type>().values(), *scale as usize);
    each(a, scale + 8, |i, text| {
        write(text, values[i], scale);
        Ok(())
    })
    .map(Some)
}

/// `value / 10^scale`, `scale` at most 38.
pub(crate) fn write(out: &mut Vec<u8>, value: i128, scale: usize) {
    const PART: u128 = 10_u128.pow(18); // (as many digits as pairs of a u64 take)
    let mut text = [b'0'; 48];
    let mut first = text.len();
    let mut pair = |n: u64| {
        first -= 2;
        text[first..first + 2].copy_from_slice(&two(n as i64));
    };
    let mut left = value.unsigned_abs();
    while left >= PART {
        let mut part = (left % PART) as u64;
        for _ in 0..9 {
            pair(part % 100);
            part /= 100;
        }
        left /= PART;
    }
    let mut part = left as u64;
    while part > 0 {
        pair(part % 100);
        part /= 100;
    }
    first += usize::from(text.get(first) == Some(&b'0')); // (the pair of one digit)
    let point = text.len() - scale - 1;
    first = first.min(point); // (a digit before the point)
    if scale > 0 {
        text.copy_within(first..=point, first - 1);
        text[point] = b'.';
        first -= 1;
    }
    if value < 0 {
        first -= 1;
        text[first] = b'-';
    }
    out.extend_from_slice(&text[first..]);
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Decimal128Array;
    use datafusion::arrow::compute::cast;
    use std::sync::Arc;

    /// Numbers of each length and sign, and NULLs, beside Arrow's texts of them.
    #[test]
    fn a_decimals_text_is_arrows() {
        let most = 10_i128.pow(38) - 1;
        let mut values: Vec<Option<i128>> = vec![None, Some(0), Some(most), Some(-most)];
        for k in 0..38 {
            let power = 10_i128.pow(k);
            for v in [power, power - 1, power + 7, power / 10 * 99, power / 1000 * 12_345].into_iter().filter(|v| *v <= most) {
                values.extend([Some(v), None, Some(-v)]);
            }
        }
        for scale in [0, 1, 2, 9, 17, 18, 19, 37, 38] {
            let a: ArrayRef = Arc::new(Decimal128Array::from(values.clone()).with_precision_and_scale(38, scale).unwrap());
            let texts = of(&a).unwrap().unwrap();
            assert_eq!(texts.as_ref(), cast(&a, &DataType::Utf8).unwrap().as_ref(), "a scale of {scale}");
        }
        let hundreds: ArrayRef = Arc::new(Decimal128Array::from(vec![5]).with_precision_and_scale(5, -2).unwrap());
        assert!(of(&hundreds).unwrap().is_none());
    }
}
