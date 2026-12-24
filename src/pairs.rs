//! `corr`, `covar_samp`, `covar_pop` and the regressions (`regr_slope(y, x)`), in place of DataFusion's: over a table, in groups, and
//! over a window's frame whose first row moves. DataFusion's `corr` in a GROUP BY subtracts plain sums of squares, which cancels every
//! digit of values far from 0 (0.0002 for a correlation of 0.11 with a time in seconds since 1970), and over a moving frame a row is
//! taken back out of rounded sums, where what a large value left behind stayed in every later answer, a correlation of 2 or NaN. Here
//! the sums are of distances from the averages (`Pairs`), and nothing is taken back (`slides::Halves`). The answers are Postgres's at
//! every edge: 1 for the `regr_r2` of a `y` that is one value, NaN for the `corr` of values with a NaN.
use crate::slides::{Halves, Tally};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, Float64Array};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Float64Type};
use datafusion::common::{internal_err, Result, ScalarValue};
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
        Ok(PARTS.iter().map(|(part, _)| Arc::new(Field::new(format_state_name(args.name, part), DataType::Float64, true))).collect())
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool { !args.is_distinct }
    fn create_groups_accumulator(&self, _: AccumulatorArgs) -> Result<Box<dyn GroupsAccumulator>> { Ok(Box::new(Many { of: self.of, all: vec![] })) }

    fn create_sliding_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        if args.is_distinct { self.inner.create_sliding_accumulator(args) } else { Ok(Box::new(Frame { of: self.of, rows: Halves::default() })) }
    }

    fn reverse_expr(&self) -> ReversedUDAF { self.inner.reverse_udf() }
    fn order_sensitivity(&self) -> AggregateOrderSensitivity { self.inner.order_sensitivity() }
    fn documentation(&self) -> Option<&Documentation> { self.inner.documentation() }
}

/// Over some pairs: how many they are, the first of them (`x0`, `y0`), the averages of `x` and `y` past it, and the sums of the squares
/// and of the product of their distances from the averages. (Welford's updates: a column of one value has 0 for its squares, exactly.
/// An average of times in seconds since 1970 is rounded in its 7th decimal; past the first of them it is not.)
#[derive(Debug, Clone, Copy, Default)]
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

/// The sums as a state's columns.
const PARTS: [(&str, fn(&mut Pairs) -> &mut f64); 8] = [
    ("n", |p| &mut p.n),
    ("x0", |p| &mut p.x0),
    ("y0", |p| &mut p.y0),
    ("x", |p| &mut p.x),
    ("y", |p| &mut p.y),
    ("xx", |p| &mut p.xx),
    ("yy", |p| &mut p.yy),
    ("xy", |p| &mut p.xy),
];

impl Pairs {
    /// The states of some groups, a column for each part.
    fn states(all: &[Pairs]) -> Vec<ArrayRef> {
        PARTS.iter().map(|(_, part)| Arc::new(all.iter().map(|p| *part(&mut p.clone())).collect::<Float64Array>()) as ArrayRef).collect()
    }

    /// The sums that a state's columns hold in row `i`.
    fn read(states: &[ArrayRef], i: usize) -> Pairs {
        let mut p = Pairs::default();
        for ((_, part), column) in PARTS.iter().zip(states) {
            *part(&mut p) = column.as_primitive::<Float64Type>().value(i);
        }
        p
    }
}

/// The pairs `(y, x)` of the arguments' rows: None for one with a NULL in it.
fn pairs(values: &[ArrayRef]) -> impl Iterator<Item = Option<(f64, f64)>> + '_ {
    values[0].as_primitive::<Float64Type>().iter().zip(values[1].as_primitive::<Float64Type>()).map(|(y, x)| y.zip(x))
}

impl Tally for Pairs {
    type Row = (f64, f64);

    fn put(&mut self, (y, x): (f64, f64)) {
        // (an infinity has no distance from an average: NaN in every sum it is part of)
        let [y, x] = [y, x].map(|v| if v.is_finite() { v } else { f64::NAN });
        if self.n == 0.0 {
            (self.x0, self.y0) = (x, y);
        }
        let (x, y) = (x - self.x0, y - self.y0);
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
        let (dx, dy, w) = (o.x0 - self.x0 + (o.x - self.x), o.y0 - self.y0 + (o.y - self.y), self.n * o.n / n);
        self.xx += o.xx + dx * dx * w;
        self.yy += o.yy + dy * dy * w;
        self.xy += o.xy + dx * dy * w;
        self.x += dx * o.n / n;
        self.y += dy * o.n / n;
        self.n = n;
    }
}

/// What is worked out of the pairs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Of {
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
    fn answer(self, p: &Pairs) -> Option<f64> {
        let slope = || (p.xx != 0.0).then(|| p.xy / p.xx);
        match self {
            _ if p.n == 0.0 => None,
            Of::Corr => (p.xx != 0.0 && p.yy != 0.0).then(|| (p.xy / p.xx.sqrt() / p.yy.sqrt()).clamp(-1.0, 1.0)),
            Of::CovarSamp => (p.n > 1.0).then(|| p.xy / (p.n - 1.0)),
            Of::CovarPop => Some(p.xy / p.n),
            Of::Slope => slope(),
            Of::Intercept => slope().map(|slope| p.y0 + p.y - slope * (p.x0 + p.x)),
            Of::R2 if p.xx == 0.0 => None,
            Of::R2 if p.yy == 0.0 => Some(1.0),
            Of::R2 => Some((p.xy / p.xx) * (p.xy / p.yy)),
            Of::Sxx => Some(p.xx),
            Of::Syy => Some(p.yy),
            Of::Sxy => Some(p.xy),
        }
    }
}

/// Over rows with no GROUP BY, and a window's frame that only grows.
#[derive(Debug)]
struct One {
    of: Of,
    all: Pairs,
}

impl Accumulator for One {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        pairs(values).flatten().for_each(|pair| self.all.put(pair));
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        (0..states[0].len()).for_each(|i| self.all.merge(&Pairs::read(states, i)));
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> { Pairs::states(&[self.all]).iter().map(|part| ScalarValue::try_from_array(part, 0)).collect() }
    fn evaluate(&mut self) -> Result<ScalarValue> { Ok(ScalarValue::Float64(self.of.answer(&self.all))) }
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
        for (i, (pair, g)) in pairs(values).zip(groups).enumerate() {
            if let Some(pair) = pair.filter(|_| filter.is_none_or(|f| f.is_valid(i) && f.value(i))) {
                self.all[*g].put(pair);
            }
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef], groups: &[usize], total: usize) -> Result<()> {
        self.all.resize(total, Pairs::default());
        for (i, g) in groups.iter().enumerate() {
            self.all[*g].merge(&Pairs::read(states, i));
        }
        Ok(())
    }

    fn state(&mut self, emit: EmitTo) -> Result<Vec<ArrayRef>> { Ok(Pairs::states(&emit.take_needed(&mut self.all))) }

    fn evaluate(&mut self, emit: EmitTo) -> Result<ArrayRef> {
        Ok(Arc::new(emit.take_needed(&mut self.all).iter().map(|p| self.of.answer(p)).collect::<Float64Array>()))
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

/// Over a moving frame.
#[derive(Debug)]
struct Frame {
    of: Of,
    rows: Halves<Pairs>,
}

impl Accumulator for Frame {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        pairs(values).for_each(|pair| self.rows.put(pair));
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
        for of in [Of::Corr, Of::CovarSamp, Of::CovarPop, Of::Slope, Of::Intercept, Of::R2, Of::Sxx, Of::Syy, Of::Sxy] {
            for width in [1, 2, 3, 20, 90] {
                let mut frame = Frame { of, rows: Halves::default() };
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
                    assert!(match (got, want) { (Some(a), Some(b)) => near(a, b), (a, b) => a == b }, "{of:?} over {width} rows at {to}: {got:?}, {want:?}");
                }
            }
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
