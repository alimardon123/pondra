//! What a skewness and a kurtosis are worked out of, DuckDB's (`dialect_fns`) and Spark's (`sparksql::moments`): the values' count, their
//! average, and the sums of the 2nd, 3rd and 4th powers of their distances from it. DuckDB sums the values' own powers, which cancel
//! every digit of values far from 0: the kurtosis of times in seconds since 1970 came out as 1e16, or NULL.
use datafusion::arrow::array::{Array, ArrayRef, AsArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Float64Type};
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::function::StateFieldsArgs;
use datafusion::logical_expr::utils::format_state_name;
use datafusion::logical_expr::Accumulator;
use std::sync::Arc;

/// A group's count and average, and the sums of its distances' powers (Spark's `n`, `avg`, `m2`, `m3`, `m4`).
#[derive(Debug, Default, Clone, Copy, PartialEq)]
pub(crate) struct Powers {
    pub n: f64,
    pub avg: f64,
    pub m2: f64,
    pub m3: f64,
    pub m4: f64,
}

impl Powers {
    /// Two groups as one, in the order of Spark's arithmetic (`CentralMomentAgg.mergeExpressions`), so its last digits are Spark's.
    pub(crate) fn merge(self, r: Powers) -> Powers {
        let (n1, n2) = (self.n, r.n);
        let n = n1 + n2;
        let delta = r.avg - self.avg;
        let delta_n = if n == 0.0 { 0.0 } else { delta / n };
        Powers {
            n,
            avg: self.avg + delta_n * n2,
            m2: self.m2 + r.m2 + delta * delta_n * n1 * n2,
            m3: self.m3 + r.m3 + delta_n * delta_n * delta * n1 * n2 * (n1 - n2) + 3.0 * delta_n * (n1 * r.m2 - n2 * self.m2),
            m4: self.m4 + r.m4 + delta_n * delta_n * delta_n * delta * n1 * n2 * (n1 * n1 - n1 * n2 + n2 * n2)
                + 6.0 * delta_n * delta_n * (n1 * n1 * r.m2 + n2 * n2 * self.m2)
                + 4.0 * delta_n * (n1 * r.m3 - n2 * self.m3),
        }
    }

    /// One more value: a group of one, merged in as Spark joins its partitions' groups. (The moments of `[1, 1, 2]` give a kurtosis of
    /// -1.5 so, as Spark shows it, where its update alone leaves -1.499999999999999.)
    pub(crate) fn add(self, x: f64) -> Powers {
        self.merge(Powers { n: 1.0, avg: x, ..Powers::default() })
    }
}

/// The state's columns, for `accumulator`.
pub(crate) fn state_fields(args: &StateFieldsArgs) -> Vec<FieldRef> {
    ["n", "avg", "m2", "m3", "m4"].iter().map(|part| Arc::new(Field::new(format_state_name(args.name, part), DataType::Float64, false))).collect()
}

/// An accumulator over a DOUBLE, NULLs left out, that answers `answer` of its values' powers.
pub(crate) fn accumulator(answer: fn(Powers) -> Result<Option<f64>>) -> Box<dyn Accumulator> {
    Box::new(Moments { answer, at: Powers::default() })
}

#[derive(Debug)]
struct Moments {
    answer: fn(Powers) -> Result<Option<f64>>,
    at: Powers,
}

impl Accumulator for Moments {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.at = values[0].as_primitive::<Float64Type>().iter().flatten().fold(self.at, Powers::add);
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let [n, avg, m2, m3, m4] = [0, 1, 2, 3, 4].map(|i| states[i].as_primitive::<Float64Type>());
        for r in 0..n.len() {
            self.at = self.at.merge(Powers { n: n.value(r), avg: avg.value(r), m2: m2.value(r), m3: m3.value(r), m4: m4.value(r) });
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let Powers { n, avg, m2, m3, m4 } = self.at;
        Ok([n, avg, m2, m3, m4].map(|v| ScalarValue::Float64(Some(v))).to_vec())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> { Ok(ScalarValue::Float64((self.answer)(self.at)?)) }
    fn size(&self) -> usize { size_of::<Self>() }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn of(xs: impl IntoIterator<Item = f64>) -> Powers { xs.into_iter().fold(Powers::default(), Powers::add) }

    #[test]
    fn groups_merged_are_the_values_joined() {
        let xs = [2.5, -1.0, 7.25, 3.0, 3.0, 11.5, 0.125];
        let whole = of(xs);
        let split = of(xs[..3].iter().copied()).merge(of(xs[3..].iter().copied()));
        for (a, b) in [(whole.n, split.n), (whole.avg, split.avg), (whole.m2, split.m2), (whole.m3, split.m3), (whole.m4, split.m4)] {
            assert!((a - b).abs() <= 1e-9 * a.abs().max(1.0), "{a} against {b}");
        }
        let mean = xs.iter().sum::<f64>() / xs.len() as f64;
        let m3: f64 = xs.iter().map(|x| (x - mean).powi(3)).sum();
        assert!((whole.m3 - m3).abs() < 1e-9 * m3.abs());
    }

    /// Values far from 0 have the powers they have near it, and one value over and over has none.
    #[test]
    fn far_from_zero_as_near_it() {
        let near = of((0..500).map(|i| (i * i % 97) as f64));
        let far = of((0..500).map(|i| (i * i % 97) as f64 + 1.7e9));
        for (a, b) in [(near.m2, far.m2), (near.m3, far.m3), (near.m4, far.m4)] {
            assert!((a - b).abs() <= 1e-6 * a.abs(), "{a} against {b}");
        }
        let same = of([0.1; 1000]);
        assert_eq!((same.avg, same.m2, same.m3, same.m4), (0.1, 0.0, 0.0, 0.0));
    }
}
