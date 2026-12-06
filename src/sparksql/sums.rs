//! Spark's `sum`, as `spark_sum` (Spark SQL's `sum` and F's `sum` call it): `checked::sum` in Spark's words, a BIGINT sum
//! past its range raising 22003 as Spark 4's does with ANSI mode on (12-04 audit M5), a `DISTINCT` one's too (12-06 L5).

/// The name Spark's `sum` is called by here.
pub(super) const NAME: &str = "spark_sum";

pub(super) fn udaf() -> datafusion::logical_expr::AggregateUDF {
    let words = "[ARITHMETIC_OVERFLOW] long overflow. Use 'try_add' to tolerate overflow and return NULL instead.";
    crate::checked::sum(NAME, words, datafusion::functions_aggregate::sum::sum_udaf().as_ref().clone())
}
