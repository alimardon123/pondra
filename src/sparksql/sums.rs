//! Spark's `sum`, as `spark_sum` (Spark SQL's `sum` and F's `sum` call it): `checked::sum` in Spark's words, a BIGINT sum
//! past its range raising 22003 as Spark 4's does with ANSI mode on (12-04 audit M5), a `DISTINCT` one's too (12-06 L5).
//! A sum of the NULL type is a DOUBLE of NULLs, as Spark's is: DataFusion's refuses that type, so `NullSum` gives a NULL
//! argument a DOUBLE before the sum reads it.
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::expr::AggregateFunction;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::AggregateOrderSensitivity;
use datafusion::logical_expr::type_coercion::functions::fields_with_aggregate_udf;
use datafusion::logical_expr::{Accumulator, AggregateUDF, AggregateUDFImpl, Expr, GroupsAccumulator, Operator, ReversedUDAF, SetMonotonicity, Signature, StatisticsArgs, Volatility};
use std::sync::Arc;

/// The name Spark's `sum` is called by here.
pub(super) const NAME: &str = "spark_sum";

pub(super) fn udaf() -> AggregateUDF {
    let words = "[ARITHMETIC_OVERFLOW] long overflow. Use 'try_add' to tolerate overflow and return NULL instead.";
    let sum = crate::checked::sum(NAME, words, datafusion::functions_aggregate::sum::sum_udaf().as_ref().clone());
    AggregateUDF::new_from_impl(NullSum { sum, signature: Signature::user_defined(Volatility::Immutable) })
}

/// The sum, with its signature user-defined so that DataFusion reads `coerce_types` here: a NULL argument is a DOUBLE (the
/// cast DataFusion puts in), and any other is coerced as the sum's own signature coerces it. Everything else is the sum's:
/// its answer, its state, its accumulators.
#[derive(Debug, PartialEq, Eq, Hash)]
struct NullSum {
    sum: AggregateUDF,
    signature: Signature,
}

impl NullSum {
    /// The types with each NULL one a DOUBLE.
    fn doubled(types: &[DataType]) -> Vec<DataType> {
        types.iter().map(|t| if *t == DataType::Null { DataType::Float64 } else { t.clone() }).collect()
    }
}

impl AggregateUDFImpl for NullSum {
    fn name(&self) -> &str {
        self.sum.name()
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let fields = Self::doubled(types).into_iter().map(|t| Arc::new(Field::new("", t, true))).collect::<Vec<FieldRef>>();
        Ok(fields_with_aggregate_udf(&fields, &self.sum)?.iter().map(|f| f.data_type().clone()).collect())
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        self.sum.inner().return_type(&Self::doubled(types))
    }
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        self.sum.inner().state_fields(args)
    }
    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        self.sum.inner().accumulator(args)
    }
    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        self.sum.inner().groups_accumulator_supported(args)
    }
    fn create_groups_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn GroupsAccumulator>> {
        self.sum.inner().create_groups_accumulator(args)
    }
    fn create_sliding_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        self.sum.inner().create_sliding_accumulator(args)
    }
    fn reverse_expr(&self) -> ReversedUDAF {
        self.sum.inner().reverse_expr()
    }
    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        self.sum.inner().order_sensitivity()
    }
    fn set_monotonicity(&self, data_type: &DataType) -> SetMonotonicity {
        self.sum.inner().set_monotonicity(data_type)
    }
    // (`sum(x + 1)` as `sum(x) + count(x)`, and a sum read from a file's statistics, as the checked sum's)
    fn simplify_expr_op_literal(&self, agg: &AggregateFunction, arg: &Expr, op: Operator, lit: &Expr, arg_is_left: bool) -> Result<Option<Expr>> {
        self.sum.inner().simplify_expr_op_literal(agg, arg, op, lit, arg_is_left)
    }
    fn value_from_stats(&self, args: &StatisticsArgs) -> Option<ScalarValue> {
        self.sum.inner().value_from_stats(args)
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::Array;
    use datafusion::arrow::datatypes::DataType;

    /// Spark's sum of NULLs is a NULL DOUBLE; a sum of numbers is as it was (an INT's sum is a BIGINT).
    #[tokio::test]
    async fn a_sum_of_the_null_type_is_a_double() {
        let ctx = super::super::functions::add(datafusion::prelude::SessionContext::new());
        let batches = ctx.sql("SELECT spark_sum(col) AS s FROM (VALUES (NULL), (NULL)) AS tab(col)").await.unwrap().collect().await.unwrap();
        assert_eq!(batches[0].schema().field(0).data_type(), &DataType::Float64);
        assert!(batches[0].column(0).is_null(0));
        let batches = ctx.sql("SELECT spark_sum(col) AS s FROM (VALUES (1), (2)) AS tab(col)").await.unwrap().collect().await.unwrap();
        assert_eq!(batches[0].schema().field(0).data_type(), &DataType::Int64);
        assert_eq!(datafusion::arrow::util::display::array_value_to_string(batches[0].column(0), 0).unwrap(), "3");
    }
}
