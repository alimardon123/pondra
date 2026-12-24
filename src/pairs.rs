//! `corr`, `covar_samp`, `covar_pop` and the regressions (`regr_slope(y, x)`) over a window's frame whose first row moves.
//! DataFusion takes a row back out of rounded sums there: what a large value left behind stayed in every later answer, a correlation
//! of 2 or NaN. Here nothing is taken back (`slides::Halves`), and the answers are Postgres's at every edge: 1 for the `regr_r2` of a
//! `y` that is one value, NaN for the `corr` of values with a NaN.
use crate::slides::{Halves, Tally};
use datafusion::arrow::array::{Array, ArrayRef, AsArray};
use datafusion::arrow::datatypes::Float64Type;
use datafusion::common::{internal_err, Result, ScalarValue};
use datafusion::logical_expr::Accumulator;

/// Over some pairs: how many they are, the averages of `x` and `y`, and the sums of the squares and of the product of their distances
/// from those. (Welford's updates: a column of one value has 0 for its squares, exactly.)
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Pairs {
    n: f64,
    x: f64,
    y: f64,
    xx: f64,
    yy: f64,
    xy: f64,
}

impl Tally for Pairs {
    type Row = (f64, f64);

    fn put(&mut self, (y, x): (f64, f64)) {
        // (an infinity has no distance from an average: NaN in every sum it is part of)
        let [y, x] = [y, x].map(|v| if v.is_finite() { v } else { f64::NAN });
        self.n += 1.0;
        let (dx, dy) = (x - self.x, y - self.y);
        self.x += dx / self.n;
        self.y += dy / self.n;
        self.xx += dx * (x - self.x);
        self.yy += dy * (y - self.y);
        self.xy += dx * (y - self.y);
    }

    fn merge(&mut self, o: &Pairs) {
        if self.n == 0.0 || o.n == 0.0 {
            if self.n == 0.0 {
                *self = *o;
            }
            return;
        }
        let n = self.n + o.n;
        let (dx, dy, w) = (o.x - self.x, o.y - self.y, self.n * o.n / n);
        self.xx += o.xx + dx * dx * w;
        self.yy += o.yy + dy * dy * w;
        self.xy += o.xy + dx * dy * w;
        self.x += dx * o.n / n;
        self.y += dy * o.n / n;
        self.n = n;
    }
}

/// What is worked out of the pairs.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Of {
    Corr,
    CovarSamp,
    CovarPop,
    Slope,
    Intercept,
    R2,
    Sxx,
    Syy,
    Sxy,
}

impl Of {
    /// The function of that name.
    pub(crate) fn named(name: &str) -> Option<Of> {
        Some(match name {
            "corr" => Of::Corr,
            "covar_samp" => Of::CovarSamp,
            "covar_pop" => Of::CovarPop,
            "regr_slope" => Of::Slope,
            "regr_intercept" => Of::Intercept,
            "regr_r2" => Of::R2,
            "regr_sxx" => Of::Sxx,
            "regr_syy" => Of::Syy,
            "regr_sxy" => Of::Sxy,
            _ => return None,
        })
    }

    fn answer(self, p: &Pairs) -> Option<f64> {
        let slope = || (p.xx != 0.0).then(|| p.xy / p.xx);
        match self {
            _ if p.n == 0.0 => None,
            Of::Corr => (p.xx != 0.0 && p.yy != 0.0).then(|| (p.xy / p.xx.sqrt() / p.yy.sqrt()).clamp(-1.0, 1.0)),
            Of::CovarSamp => (p.n > 1.0).then(|| p.xy / (p.n - 1.0)),
            Of::CovarPop => Some(p.xy / p.n),
            Of::Slope => slope(),
            Of::Intercept => slope().map(|slope| p.y - slope * p.x),
            Of::R2 if p.xx == 0.0 => None,
            Of::R2 if p.yy == 0.0 => Some(1.0),
            Of::R2 => Some((p.xy / p.xx) * (p.xy / p.yy)),
            Of::Sxx => Some(p.xx),
            Of::Syy => Some(p.yy),
            Of::Sxy => Some(p.xy),
        }
    }
}

/// One function over a moving frame. A row with a NULL in it is none of its pairs.
#[derive(Debug)]
pub(crate) struct Frame {
    of: Of,
    rows: Halves<Pairs>,
}

impl Frame {
    pub(crate) fn new(of: Of) -> Frame { Frame { of, rows: Halves::default() } }
}

impl Accumulator for Frame {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let (y, x) = (values[0].as_primitive::<Float64Type>(), values[1].as_primitive::<Float64Type>());
        for (y, x) in y.iter().zip(x) {
            self.rows.put(y.zip(x));
        }
        Ok(())
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> { self.rows.leave(values[0].len()) }
    fn evaluate(&mut self) -> Result<ScalarValue> { Ok(ScalarValue::Float64(self.of.answer(&self.rows.all()))) }
    fn supports_retract_batch(&self) -> bool { true }
    fn size(&self) -> usize { size_of::<Self>() + self.rows.size() }
    fn state(&mut self) -> Result<Vec<ScalarValue>> { internal_err!("a moving frame has no state to merge") }
    fn merge_batch(&mut self, _: &[ArrayRef]) -> Result<()> { internal_err!("a moving frame merges no states") }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Float64Array;
    use std::sync::Arc;

    /// Every frame answers as its own pairs do, summed up plainly: with NULLs, a column of one value, and a huge pair that passes
    /// through, which leaves nothing behind.
    #[test]
    fn a_frame_answers_as_its_own_pairs_do() {
        let value = |i: usize, by: usize| (i % 13 != by).then(|| if i == 200 + by { 1e9 } else { ((i * i * by) % 101) as f64 / 8.0 });
        let ys: Vec<Option<f64>> = (0..700).map(|i| if (400..440).contains(&i) { Some(0.1) } else { value(i, 3) }).collect();
        let xs: Vec<Option<f64>> = (0..700).map(|i| if (500..540).contains(&i) { Some(0.1) } else { value(i, 7) }).collect();
        let columns: [ArrayRef; 2] = [Arc::new(Float64Array::from(ys.clone())), Arc::new(Float64Array::from(xs.clone()))];
        for name in ["corr", "covar_samp", "covar_pop", "regr_slope", "regr_intercept", "regr_r2", "regr_sxx", "regr_syy", "regr_sxy"] {
            let of = Of::named(name).unwrap();
            for width in [1, 2, 3, 20, 90] {
                let mut frame = Frame::new(of);
                for to in 0..700usize {
                    let from = (to + 1).saturating_sub(width);
                    if to >= width {
                        frame.retract_batch(&columns.each_ref().map(|c| c.slice(from - 1, 1))).unwrap();
                    }
                    frame.update_batch(&columns.each_ref().map(|c| c.slice(to, 1))).unwrap();
                    let pairs: Vec<(f64, f64)> = (from..=to).filter_map(|i| ys[i].zip(xs[i])).collect();
                    let n = pairs.len() as f64;
                    let mean = |of: fn(&(f64, f64)) -> f64| if pairs.iter().all(|p| of(p) == of(&pairs[0])) { of(&pairs[0]) } else { pairs.iter().map(of).sum::<f64>() / n };
                    let mut p = Pairs { n, ..Pairs::default() };
                    if n > 0.0 {
                        (p.y, p.x) = (mean(|p| p.0), mean(|p| p.1));
                        for (y, x) in &pairs {
                            p.xx += (x - p.x) * (x - p.x);
                            p.yy += (y - p.y) * (y - p.y);
                            p.xy += (x - p.x) * (y - p.y);
                        }
                    }
                    let ScalarValue::Float64(got) = frame.evaluate().unwrap() else { panic!("a DOUBLE") };
                    let want = of.answer(&p);
                    let near = |a: f64, b: f64| (a - b).abs() <= 1e-6 * (1.0 + a.abs().max(b.abs()));
                    assert!(match (got, want) { (Some(a), Some(b)) => near(a, b), (a, b) => a == b }, "{name} over {width} rows at {to}: {got:?}, {want:?}");
                }
            }
        }
    }
}
