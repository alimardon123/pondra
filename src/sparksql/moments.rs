//! Spark's `skewness(…)`, `kurtosis(…)` and `product(…)`, as `spark_skewness`, `spark_kurtosis` and `spark_product`
//! (Pondra's own SQL keeps the names free: DuckDB's skewness and kurtosis are the sample's, Spark's the population's).
//! Spark SQL's and `F.skewness`, `F.kurtosis`, `F.product` are these, through `Spark::names`.
//!
//! The moments are kept as Spark's `CentralMomentAgg` keeps them (`powers::Powers`).
use crate::powers::Powers;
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
        Ok(crate::powers::accumulator(match self.moment {
            Moment::Skewness => |p| Ok(answer(p, Moment::Skewness)),
            Moment::Kurtosis => |p| Ok(answer(p, Moment::Kurtosis)),
        }))
    }
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(crate::powers::state_fields(&args))
    }
}

/// Spark's answer: NULL for no values, and where every value is the same (`m2` is 0), as Spark's
/// `spark.sql.legacy.statisticalAggregate` leaves it (false: NULL, not NaN).
fn answer(p: Powers, moment: Moment) -> Option<f64> {
    if p.n == 0.0 || p.m2 == 0.0 {
        return None;
    }
    Some(match moment {
        Moment::Skewness => p.n.sqrt() * p.m3 / (p.m2 * p.m2 * p.m2).sqrt(),
        Moment::Kurtosis => p.n * p.m4 / (p.m2 * p.m2) - 3.0,
    })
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

    #[test]
    fn skewness_and_kurtosis_as_spark_shows_them() {
        let of = |xs: &[f64]| xs.iter().copied().fold(Powers::default(), Powers::add);
        let s = of(&[1.0, 1.0, 2.0]);
        assert_eq!(answer(s, Moment::Kurtosis), Some(-1.5)); // (PySpark's docstring)
        assert!((answer(s, Moment::Skewness).unwrap() - 0.5f64.sqrt()).abs() < 1e-15);
        assert_eq!(answer(of(&[]), Moment::Skewness), None);
        assert_eq!(answer(of(&[3.0, 3.0]), Moment::Kurtosis), None); // (no spread: NULL, as Spark's)
    }

    #[test]
    fn product_multiplies_the_values_and_passes_over_nulls() {
        let mut p = Product(None);
        assert_eq!(p.evaluate().unwrap(), ScalarValue::Float64(None));
        p.update_batch(&[Arc::new(datafusion::arrow::array::Float64Array::from(vec![Some(1.0), Some(4.0), None, Some(7.0)])) as ArrayRef]).unwrap();
        assert_eq!(p.evaluate().unwrap(), ScalarValue::Float64(Some(28.0)));
    }
}
