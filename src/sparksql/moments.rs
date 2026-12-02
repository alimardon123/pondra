//! Spark's `skewness(…)`, `kurtosis(…)` and `product(…)`, as `spark_skewness`, `spark_kurtosis` and `spark_product`
//! (Pondra's own SQL keeps the names free: DuckDB's skewness and kurtosis are the sample's, Spark's the population's).
//! Spark SQL's and `F.skewness`, `F.kurtosis`, `F.product` are these, through `Spark::names`.
//!
//! The moments are kept as Spark's `CentralMomentAgg` keeps them: the count, the mean and the sums of the deviations'
//! 2nd, 3rd and 4th powers, two such joined by Spark's merge. A value is joined as a group of one (the merge with n2 = 1),
//! as Spark joins its partitions' groups: the moments of `[1, 1, 2]` give a kurtosis of -1.5, as Spark shows it, where its
//! update alone leaves -1.499999999999999.
use datafusion::arrow::array::{Array, ArrayRef, AsArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Float64Type};
use datafusion::common::{plan_err, Result, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{Accumulator, AggregateUDFImpl, Signature, Volatility};
use std::sync::Arc;

/// Which of Spark's two: skewness `sqrt(n) * m3 / m2^1.5`, kurtosis `n * m4 / m2^2 - 3`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum Moment {
    Skewness,
    Kurtosis,
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkMoment {
    moment: Moment,
    signature: Signature,
}

impl SparkMoment {
    pub(super) fn udaf(moment: Moment) -> datafusion::logical_expr::AggregateUDF {
        datafusion::logical_expr::AggregateUDF::new_from_impl(SparkMoment { moment, signature: Signature::user_defined(Volatility::Immutable) })
    }
}

/// Spark's names for `SparkMoment`.
pub(super) const MOMENTS: [(&str, Moment); 2] = [("skewness", Moment::Skewness), ("kurtosis", Moment::Kurtosis)];

impl AggregateUDFImpl for SparkMoment {
    fn name(&self) -> &str {
        match self.moment {
            Moment::Skewness => "spark_skewness",
            Moment::Kurtosis => "spark_kurtosis",
        }
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let short = &self.name()["spark_".len()..];
        match types {
            [t] if t.is_numeric() || matches!(t, DataType::Null | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) => Ok(vec![DataType::Float64]), // (text as Spark casts it, to a DOUBLE)
            [t] => plan_err!("{short}(x): x is a number, not {}", super::functions::spark_type(t)),
            _ => plan_err!("{short} takes one argument: {short}(x)"),
        }
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Float64)
    }
    fn accumulator(&self, _: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(Moments { moment: self.moment, at: Sums::default() }))
    }
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(["n", "avg", "m2", "m3", "m4"].iter().map(|s| Arc::new(Field::new(datafusion::logical_expr::utils::format_state_name(args.name, s), DataType::Float64, false))).collect())
    }
}

/// A group's count, mean and the sums of its deviations' powers (Spark's `n`, `avg`, `m2`, `m3`, `m4`).
#[derive(Debug, Default, Clone, Copy, PartialEq)]
struct Sums {
    n: f64,
    avg: f64,
    m2: f64,
    m3: f64,
    m4: f64,
}

impl Sums {
    /// Spark's merge of two groups' moments (`CentralMomentAgg.mergeExpressions`), its arithmetic in its order.
    fn merge(self, r: Sums) -> Sums {
        let (n1, n2) = (self.n, r.n);
        let n = n1 + n2;
        let delta = r.avg - self.avg;
        let delta_n = if n == 0.0 { 0.0 } else { delta / n };
        Sums {
            n,
            avg: self.avg + delta_n * n2,
            m2: self.m2 + r.m2 + delta * delta_n * n1 * n2,
            m3: self.m3 + r.m3 + delta_n * delta_n * delta * n1 * n2 * (n1 - n2) + 3.0 * delta_n * (n1 * r.m2 - n2 * self.m2),
            m4: self.m4 + r.m4 + delta_n * delta_n * delta_n * delta * n1 * n2 * (n1 * n1 - n1 * n2 + n2 * n2)
                + 6.0 * delta_n * delta_n * (n1 * n1 * r.m2 + n2 * n2 * self.m2)
                + 4.0 * delta_n * (n1 * r.m3 - n2 * self.m3),
        }
    }

    /// One value: a group of one, merged in.
    fn add(self, x: f64) -> Sums {
        self.merge(Sums { n: 1.0, avg: x, ..Sums::default() })
    }

    /// Spark's answer: NULL for no values, and where every value is the same (`m2` is 0), as Spark's
    /// `spark.sql.legacy.statisticalAggregate` leaves it (false: NULL, not NaN).
    fn answer(&self, moment: Moment) -> Option<f64> {
        if self.n == 0.0 || self.m2 == 0.0 {
            return None;
        }
        Some(match moment {
            Moment::Skewness => self.n.sqrt() * self.m3 / (self.m2 * self.m2 * self.m2).sqrt(),
            Moment::Kurtosis => self.n * self.m4 / (self.m2 * self.m2) - 3.0,
        })
    }
}

#[derive(Debug)]
struct Moments {
    moment: Moment,
    at: Sums,
}

impl Accumulator for Moments {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let xs = values[0].as_primitive::<Float64Type>();
        for r in (0..xs.len()).filter(|&r| !xs.is_null(r)) {
            self.at = self.at.add(xs.value(r));
        }
        Ok(())
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let [n, avg, m2, m3, m4] = [0, 1, 2, 3, 4].map(|i| states[i].as_primitive::<Float64Type>());
        for r in 0..n.len() {
            self.at = self.at.merge(Sums { n: n.value(r), avg: avg.value(r), m2: m2.value(r), m3: m3.value(r), m4: m4.value(r) });
        }
        Ok(())
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let s = self.at;
        Ok([s.n, s.avg, s.m2, s.m3, s.m4].map(|v| ScalarValue::Float64(Some(v))).to_vec())
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::Float64(self.at.answer(self.moment)))
    }
    fn size(&self) -> usize {
        std::mem::size_of_val(self)
    }
}

/// Spark's `product(x)`: the values multiplied, as DOUBLEs; NULLs passed over, and NULL where there are none.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkProduct {
    signature: Signature,
}

impl SparkProduct {
    pub(super) fn udaf() -> datafusion::logical_expr::AggregateUDF {
        datafusion::logical_expr::AggregateUDF::new_from_impl(SparkProduct { signature: Signature::user_defined(Volatility::Immutable) })
    }
}

impl AggregateUDFImpl for SparkProduct {
    fn name(&self) -> &str {
        "spark_product"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types {
            [t] if t.is_numeric() || t.is_null() => Ok(vec![DataType::Float64]),
            [t] => plan_err!("product(x): x is a number, not {}", super::functions::spark_type(t)),
            _ => plan_err!("product takes one argument: product(x)"),
        }
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Float64)
    }
    fn accumulator(&self, _: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(Product(None)))
    }
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(datafusion::logical_expr::utils::format_state_name(args.name, "product"), DataType::Float64, true))])
    }
}

/// The product so far; None before a value.
#[derive(Debug)]
struct Product(Option<f64>);

impl Product {
    fn times(&mut self, xs: &ArrayRef) {
        let xs = xs.as_primitive::<Float64Type>();
        for r in (0..xs.len()).filter(|&r| !xs.is_null(r)) {
            self.0 = Some(self.0.unwrap_or(1.0) * xs.value(r));
        }
    }
}

impl Accumulator for Product {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.times(&values[0]);
        Ok(())
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.times(&states[0]);
        Ok(())
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Float64(self.0)])
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::Float64(self.0))
    }
    fn size(&self) -> usize {
        std::mem::size_of_val(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn of(xs: &[f64]) -> Sums {
        xs.iter().fold(Sums::default(), |s, &x| s.add(x))
    }

    #[test]
    fn skewness_and_kurtosis_as_spark_shows_them() {
        let s = of(&[1.0, 1.0, 2.0]);
        assert_eq!(s.answer(Moment::Kurtosis), Some(-1.5)); // (PySpark's docstring)
        assert!((s.answer(Moment::Skewness).unwrap() - 0.5f64.sqrt()).abs() < 1e-15);
        assert_eq!(of(&[]).answer(Moment::Skewness), None);
        assert_eq!(of(&[3.0, 3.0]).answer(Moment::Kurtosis), None); // (no spread: NULL, as Spark's)
    }

    #[test]
    fn product_multiplies_the_values_and_passes_over_nulls() {
        let mut p = Product(None);
        assert_eq!(p.evaluate().unwrap(), ScalarValue::Float64(None));
        p.update_batch(&[Arc::new(datafusion::arrow::array::Float64Array::from(vec![Some(1.0), Some(4.0), None, Some(7.0)])) as ArrayRef]).unwrap();
        assert_eq!(p.evaluate().unwrap(), ScalarValue::Float64(Some(28.0)));
    }

    #[test]
    fn groups_merged_are_the_values_joined() {
        let xs = [2.5, -1.0, 7.25, 3.0, 3.0, 11.5, 0.125];
        let whole = of(&xs);
        let split = of(&xs[..3]).merge(of(&xs[3..]));
        for (a, b) in [(whole.n, split.n), (whole.avg, split.avg), (whole.m2, split.m2), (whole.m3, split.m3), (whole.m4, split.m4)] {
            assert!((a - b).abs() <= 1e-9 * a.abs().max(1.0), "{a} against {b}");
        }
        let mean = xs.iter().sum::<f64>() / xs.len() as f64;
        let m3: f64 = xs.iter().map(|x| (x - mean).powi(3)).sum();
        assert!((whole.m3 - m3).abs() < 1e-9 * m3.abs());
    }
}
