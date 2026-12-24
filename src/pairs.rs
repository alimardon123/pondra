//! `corr`, `covar_samp`, `covar_pop` and the regressions (`regr_slope(y, x)`), in place of DataFusion's: over a table, in groups, and
//! over a window's frame whose first row moves. DataFusion's `corr` in a GROUP BY subtracts plain sums of squares, which cancels every
//! digit of values far from 0 (0.0002 for a correlation of 0.11 with a time in seconds since 1970), and over a moving frame a row is
//! taken back out of rounded sums, where what a large value left behind stayed in every later answer, a correlation of 2 or NaN. Here
//! the sums are taken past the first pair (`Pairs`), and nothing is taken back (`slides::Frame`). The answers are Postgres's at
//! every edge: 1 for the `regr_r2` of a `y` that is one value, NaN for the `corr` of values with a NaN.
use crate::slides::{Frame, Tally};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, Float64Array};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Float64Type};
use datafusion::common::{Result, ScalarValue};
use datafusion::functions_aggregate::{correlation, covariance, regr};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::{format_state_name, AggregateOrderSensitivity};
use datafusion::logical_expr::{Accumulator, AggregateUDF, AggregateUDFImpl, Documentation, EmitTo, GroupsAccumulator, ReversedUDAF, Signature};
use datafusion::prelude::SessionContext;
use std::sync::Arc;

/// Replaces them in a session.
pub(crate) fn register(ctx: &SessionContext) {
    for (inner, of) in [
        (correlation::corr_udaf(), Of::Corr),
        (covariance::covar_samp_udaf(), Of::CovarSamp),
        (covariance::covar_pop_udaf(), Of::CovarPop),
        (regr::regr_slope_udaf(), Of::Slope),
        (regr::regr_intercept_udaf(), Of::Intercept),
        (regr::regr_r2_udaf(), Of::R2),
        (regr::regr_sxx_udaf(), Of::Sxx),
        (regr::regr_syy_udaf(), Of::Syy),
        (regr::regr_sxy_udaf(), Of::Sxy),
    ] {
        ctx.register_udaf(AggregateUDF::from(Paired { inner, of }));
    }
}

/// DataFusion's function, worked out of the pairs' sums. (DISTINCT stays DataFusion's.)
#[derive(Debug, PartialEq, Eq, Hash)]
struct Paired {
    inner: Arc<AggregateUDF>,
    of: Of,
}

impl AggregateUDFImpl for Paired {
    fn name(&self) -> &str { self.inner.name() }
    fn aliases(&self) -> &[String] { self.inner.aliases() }
    fn signature(&self) -> &Signature { self.inner.signature() }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> { self.inner.return_type(types) }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        if args.is_distinct { self.inner.accumulator(args) } else { Ok(Box::new(One { of: self.of, all: Pairs::default() })) }
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        if args.is_distinct {
            return self.inner.state_fields(args);
        }
        Ok(PARTS.iter().map(|part| Arc::new(Field::new(format_state_name(args.name, part), DataType::Float64, true))).collect())
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool { !args.is_distinct }
    fn create_groups_accumulator(&self, _: AccumulatorArgs) -> Result<Box<dyn GroupsAccumulator>> { Ok(Box::new(Many { of: self.of, all: vec![] })) }

    fn create_sliding_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        if args.is_distinct { self.inner.create_sliding_accumulator(args) } else { Ok(Box::new(Frame::<Pairs>::new(self.of))) }
    }

    fn reverse_expr(&self) -> ReversedUDAF { self.inner.reverse_udf() }
    fn order_sensitivity(&self) -> AggregateOrderSensitivity { self.inner.order_sensitivity() }
    fn documentation(&self) -> Option<&Documentation> { self.inner.documentation() }
}

/// Over some pairs: how many they are, the first of them (`x0`, `y0`), and the sums of `x`, `y`, their squares and their product, all
/// of them past the first: a time in seconds since 1970, squared, has no digit left for what tells two of them apart. (As the first is
/// one of them, taking `x * x / n` off `xx` leaves at least one part in `n + 1` of it, and nothing where all are one value.)
#[derive(Debug, Clone, Copy, Default)]
#[repr(align(64))] // (a group's sums in one cache line)
pub(crate) struct Pairs {
    n: f64,
    x0: f64,
    y0: f64,
    x: f64,
    y: f64,
    xx: f64,
    yy: f64,
    xy: f64,
}

/// A state's columns: the sums, in the order of `Pairs`' fields.
const PARTS: [&str; 8] = ["n", "x0", "y0", "x", "y", "xx", "yy", "xy"];

impl Pairs {
    /// The states of some groups, a column for each part.
    fn states(all: &[Pairs]) -> Vec<ArrayRef> {
        let mut columns = PARTS.map(|_| Vec::with_capacity(all.len()));
        for &Pairs { n, x0, y0, x, y, xx, yy, xy } in all {
            columns.iter_mut().zip([n, x0, y0, x, y, xx, yy, xy]).for_each(|(column, part)| column.push(part));
        }
        columns.into_iter().map(|column| Arc::new(Float64Array::from(column)) as ArrayRef).collect()
    }

    /// What a state's columns hold, row by row.
    fn read(states: &[ArrayRef]) -> impl Iterator<Item = Pairs> + '_ {
        let part = |k: usize| states[k].as_primitive::<Float64Type>().values().as_ref();
        let (n, x0, y0, x, y, xx, yy, xy): (&[f64], &[f64], &[f64], &[f64], &[f64], &[f64], &[f64], &[f64]) =
            (part(0), part(1), part(2), part(3), part(4), part(5), part(6), part(7));
        (0..n.len()).map(move |i| Pairs { n: n[i], x0: x0[i], y0: y0[i], x: x[i], y: y[i], xx: xx[i], yy: yy[i], xy: xy[i] })
    }
}

impl Tally for Pairs {
    type Row = (f64, f64); // (`y` first, as the arguments are)
    type Of = Of;

    fn rows(values: &[ArrayRef]) -> impl Iterator<Item = Option<(f64, f64)>> + '_ {
        values[0].as_primitive::<Float64Type>().iter().zip(values[1].as_primitive::<Float64Type>()).map(|(y, x)| y.zip(x))
    }

    fn put(&mut self, (y, x): (f64, f64)) {
        if self.n == 0.0 {
            (self.x0, self.y0) = (x, y);
        }
        let (x, y) = (x - self.x0, y - self.y0);
        self.n += 1.0;
        self.x += x;
        self.y += y;
        self.xx += x * x;
        self.yy += y * y;
        self.xy += x * y;
    }

    #[inline]
    fn merge(&mut self, o: &Pairs) {
        if self.n == 0.0 {
            *self = *o;
        } else if o.n == 1.0 {
            self.put((o.y0, o.x0)); // (as most are where the groups are many)
        } else if o.n > 0.0 {
            // (`o`'s sums as they are past this one's first pair)
            let (dx, dy) = (o.x0 - self.x0, o.y0 - self.y0);
            self.n += o.n;
            self.x += o.x + o.n * dx;
            self.y += o.y + o.n * dy;
            self.xx += o.xx + dx * (2.0 * o.x + o.n * dx);
            self.yy += o.yy + dy * (2.0 * o.y + o.n * dy);
            self.xy += o.xy + dx * o.y + dy * (o.x + o.n * dx);
        }
    }

    fn answer(&self, of: Of) -> Option<f64> {
        let n = self.n;
        // (an infinity has no distance from an average, nor have squares past a DOUBLE a sum: NaN in all they are part of)
        let finite = |v: f64| if v.is_finite() { v } else { f64::NAN };
        let (x, y) = (finite(self.x), finite(self.y));
        let spread = |squares: f64, sum: f64| match finite(squares - sum * sum / n) {
            rounded if rounded < 0.0 => 0.0,
            spread => spread,
        };
        let (xx, yy, xy) = (spread(self.xx, x), spread(self.yy, y), finite(self.xy) - x * y / n);
        let slope = || (xx != 0.0).then(|| xy / xx);
        match of {
            _ if n == 0.0 => None,
            // (one root, as Postgres takes it: 1 for (1, 2), (2, 3), (3, 4), where two roots leave 0.9999999999999998; two where the
            // product is past a DOUBLE)
            Of::Corr => (xx != 0.0 && yy != 0.0).then(|| {
                let both = xx * yy;
                let root = if both.is_normal() { both.sqrt() } else { xx.sqrt() * yy.sqrt() };
                (xy / root).clamp(-1.0, 1.0)
            }),
            Of::CovarSamp => (n > 1.0).then(|| xy / (n - 1.0)),
            Of::CovarPop => Some(xy / n),
            Of::Slope => slope(),
            Of::Intercept => slope().map(|slope| self.y0 + y / n - slope * (self.x0 + x / n)),
            Of::R2 if xx == 0.0 => None,
            Of::R2 if yy == 0.0 => Some(1.0),
            Of::R2 => Some((xy / xx) * (xy / yy)),
            Of::Sxx => Some(xx),
            Of::Syy => Some(yy),
            Of::Sxy => Some(xy),
        }
    }
}

/// What is worked out of the pairs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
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

/// Over rows with no GROUP BY, and a window's frame that only grows.
#[derive(Debug)]
struct One {
    of: Of,
    all: Pairs,
}

impl Accumulator for One {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        Pairs::rows(values).flatten().for_each(|pair| self.all.put(pair));
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        Pairs::read(states).for_each(|p| self.all.merge(&p));
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> { Pairs::states(&[self.all]).iter().map(|part| ScalarValue::try_from_array(part, 0)).collect() }
    fn evaluate(&mut self) -> Result<ScalarValue> { Ok(ScalarValue::Float64(self.all.answer(self.of))) }
    fn size(&self) -> usize { size_of::<Self>() }
}

/// Each group's.
struct Many {
    of: Of,
    all: Vec<Pairs>,
}

impl GroupsAccumulator for Many {
    fn update_batch(&mut self, values: &[ArrayRef], groups: &[usize], filter: Option<&BooleanArray>, total: usize) -> Result<()> {
        self.all.resize(total, Pairs::default());
        for (i, (pair, g)) in Pairs::rows(values).zip(groups).enumerate() {
            if let Some(pair) = pair.filter(|_| filter.is_none_or(|f| f.is_valid(i) && f.value(i))) {
                self.all[*g].put(pair);
            }
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef], groups: &[usize], total: usize) -> Result<()> {
        self.all.resize(total, Pairs::default());
        for (p, g) in Pairs::read(states).zip(groups) {
            self.all[*g].merge(&p);
        }
        Ok(())
    }

    fn state(&mut self, emit: EmitTo) -> Result<Vec<ArrayRef>> { Ok(Pairs::states(&emit.take_needed(&mut self.all))) }

    fn evaluate(&mut self, emit: EmitTo) -> Result<ArrayRef> {
        Ok(Arc::new(emit.take_needed(&mut self.all).iter().map(|p| p.answer(self.of)).collect::<Float64Array>()))
    }

    /// Rows as states of one pair each (when grouping first doesn't pay).
    fn convert_to_state(&self, values: &[ArrayRef], filter: Option<&BooleanArray>) -> Result<Vec<ArrayRef>> {
        let mut each = Many { of: self.of, all: vec![] };
        let rows = values[0].len();
        each.update_batch(values, &(0..rows).collect::<Vec<_>>(), filter, rows)?;
        Ok(Pairs::states(&each.all))
    }

    fn size(&self) -> usize { self.all.capacity() * size_of::<Pairs>() }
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
        for of in [Of::Corr, Of::CovarSamp, Of::CovarPop, Of::Slope, Of::Intercept, Of::R2, Of::Sxx, Of::Syy, Of::Sxy] {
            for width in [1, 2, 3, 20, 90] {
                let mut frame = Frame::<Pairs>::new(of);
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
                        (p.y0, p.x0) = (mean(|p| p.0), mean(|p| p.1)); // (past the averages: the sums of their distances)
                        for (y, x) in &pairs {
                            p.xx += (x - p.x0) * (x - p.x0);
                            p.yy += (y - p.y0) * (y - p.y0);
                            p.xy += (x - p.x0) * (y - p.y0);
                        }
                    }
                    let ScalarValue::Float64(got) = frame.evaluate().unwrap() else { panic!("a DOUBLE") };
                    let want = p.answer(of);
                    let near = |a: f64, b: f64| (a - b).abs() <= 1e-6 * (1.0 + a.abs().max(b.abs()));
                    assert!(match (got, want) { (Some(a), Some(b)) => near(a, b), (a, b) => a == b }, "{of:?} over {width} rows at {to}: {got:?}, {want:?}");
                }
            }
        }
    }

    /// Pairs on one line are correlated by exactly 1, also where the product of their squares is past a DOUBLE or below one.
    #[test]
    fn a_line_is_one() {
        for scale in [1.0, 1e-80, 1e80] {
            let mut p = Pairs::default();
            (0..3).for_each(|i| p.put((f64::from(i) * scale, f64::from(i + 1) * scale)));
            assert_eq!(p.answer(Of::Corr).map(|c| (c * 1e15).round() / 1e15), Some(1.0));
            assert!(scale != 1.0 || p.answer(Of::Corr) == Some(1.0));
        }
    }

    /// In groups, over a table in four parts and over windows, a correlation is the same however far from 0 its values are, NULLs and
    /// a FILTER passed by.
    #[tokio::test]
    async fn far_from_zero_as_near_it() {
        let ctx = crate::engine::session(datafusion::prelude::SessionConfig::new().with_target_partitions(4).with_batch_size(50), Arc::new(Default::default()));
        let made = "CREATE TABLE t AS SELECT v % 3 AS g, CASE WHEN v % 11 = 0 THEN NULL ELSE v * 7.0 END AS x, CASE WHEN v % 13 = 0 THEN NULL ELSE (v * v % 17)::DOUBLE END AS y, v FROM generate_series(1, 900) t(v)";
        ctx.sql(made).await.unwrap().collect().await.unwrap();
        let column = async |sql: String| -> Vec<f64> {
            let all = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
            all.iter().flat_map(|b| b.column(0).as_primitive::<Float64Type>().iter().map(|v| v.unwrap()).collect::<Vec<_>>()).collect()
        };
        for f in ["corr", "covar_samp", "covar_pop", "regr_slope", "regr_r2", "regr_sxx", "regr_sxy"] {
            for rest in ["FROM t GROUP BY g ORDER BY g", "FROM t", "FILTER (WHERE v > 200) FROM t GROUP BY g ORDER BY g", "OVER (PARTITION BY g) FROM t ORDER BY v", "OVER (ORDER BY v ROWS 20 PRECEDING) FROM t WHERE v > 30 ORDER BY v"] {
                let rest = if rest.contains("ROWS") { format!("{rest} OFFSET 5") } else { rest.to_string() };
                let (near, far) = (column(format!("SELECT {f}(y, x::DOUBLE) {rest}")).await, column(format!("SELECT {f}(y, x::DOUBLE + 1.7e9) {rest}")).await);
                assert!(!near.is_empty() && near.len() == far.len());
                let off = near.iter().zip(&far).find(|(a, b)| (**a - **b).abs() > 1e-12 * (1.0 + a.abs()));
                assert!(off.is_none(), "{f}(y, x) {rest}: {off:?}");
            }
        }
    }
}
