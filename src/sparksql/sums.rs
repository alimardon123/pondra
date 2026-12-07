//! Spark's `sum`, as `spark_sum` (Spark SQL's `sum` and F's `sum` call it): `checked::sum` in Spark's words, a BIGINT sum
//! past its range raising 22003 as Spark 4's does with ANSI mode on (12-04 audit M5), a `DISTINCT` one's too (12-06 L5).
//! A column of the NULL type is summed as a DOUBLE's, as Spark's is: `SELECT sum(c) FROM VALUES (NULL), (NULL)` is a DOUBLE NULL.

/// The name Spark's `sum` is called by here.
pub(super) const NAME: &str = "spark_sum";

pub(super) fn udaf() -> datafusion::logical_expr::AggregateUDF {
    let words = "[ARITHMETIC_OVERFLOW] long overflow. Use 'try_add' to tolerate overflow and return NULL instead.";
    crate::checked::sum(NAME, words, datafusion::functions_aggregate::sum::sum_udaf().as_ref().clone(), Some(datafusion::arrow::datatypes::DataType::Float64))
}

#[cfg(test)]
mod tests {
    /// A column of the NULL type sums to a DOUBLE NULL, as Spark's does (DataFusion's sum refuses the type).
    #[tokio::test]
    async fn a_sum_of_nulls_is_a_double_null() {
        use datafusion::arrow::array::Array;
        let ctx = datafusion::prelude::SessionContext::new();
        ctx.register_udaf(super::udaf());
        let s = ctx.sql("SELECT spark_sum(col) AS s FROM (VALUES (NULL), (NULL)) AS tab(col)").await.unwrap().collect().await.unwrap().remove(0);
        assert_eq!(s.schema().field(0).data_type(), &datafusion::arrow::datatypes::DataType::Float64);
        assert!(s.column(0).is_null(0));
    }
}
