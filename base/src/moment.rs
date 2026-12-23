//! The moment a statement runs at (`now()`, `current_timestamp`) and the clock's own, read anew for each row
//! (`clock_timestamp()`), to the microsecond, as Postgres and DuckDB count them. DataFusion's `now()` counts nanoseconds,
//! which end in 2262, and what stands beside it was read as nanoseconds too: `WHERE valid_to > now()` was refused over a DATE
//! where a row holds '9999-12-31', an open version's end.
use datafusion::arrow::array::{ArrayRef, TimestampMicrosecondArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, TimeUnit};
use datafusion::common::{config::ConfigOptions, Result, ScalarValue};
use datafusion::functions::datetime::now::NowFunc;
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::{ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use std::sync::Arc;

pub fn register(ctx: &datafusion::prelude::SessionContext) {
    let config = ctx.copied_config();
    ctx.register_udf(Now(NowFunc::new_with_config(config.options())).into());
    ctx.register_udf(Clock::of(config.options()).into());
}

/// Whether `f` is the moment its statement runs at: Stable, folded to one value as the statement is planned.
pub fn is_now(f: &ScalarUDF) -> bool { f.inner().is::<Now>() }

/// A moment's type in `zone`, the session's.
fn at(zone: Option<Arc<str>>) -> DataType { DataType::Timestamp(TimeUnit::Microsecond, zone) }

/// `now()`: DataFusion's, whose nanoseconds past the microsecond are cut.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Now(NowFunc);

impl ScalarUDFImpl for Now {
    fn name(&self) -> &str { self.0.name() }
    fn aliases(&self) -> &[String] { self.0.aliases() }
    fn signature(&self) -> &Signature { self.0.signature() }
    fn with_updated_config(&self, config: &ConfigOptions) -> Option<ScalarUDF> { Some(Now(NowFunc::new_with_config(config)).into()) }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> { self.0.return_type(types) }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let theirs = self.0.return_field_from_args(args)?;
        let DataType::Timestamp(_, zone) = theirs.data_type() else { return Ok(theirs) };
        Ok(Arc::new(theirs.as_ref().clone().with_data_type(at(zone.clone()))))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> { self.0.invoke_with_args(args) }
    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        Ok(match self.0.simplify(args, info)? {
            ExprSimplifyResult::Simplified(Expr::Literal(ScalarValue::TimestampNanosecond(ns, zone), m)) => {
                ExprSimplifyResult::Simplified(Expr::Literal(ScalarValue::TimestampMicrosecond(ns.map(|ns| ns.div_euclid(1000)), zone), m))
            }
            other => other,
        })
    }
}

/// `clock_timestamp()`: the clock as each row is read.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Clock {
    zone: Option<Arc<str>>,
    signature: Signature,
}

impl Clock {
    fn of(config: &ConfigOptions) -> Self { Clock { zone: config.execution.time_zone.as_deref().map(Arc::from), signature: Signature::nullary(Volatility::Volatile) } }
}

impl ScalarUDFImpl for Clock {
    fn name(&self) -> &str { "clock_timestamp" }
    fn signature(&self) -> &Signature { &self.signature }
    fn with_updated_config(&self, config: &ConfigOptions) -> Option<ScalarUDF> { Some(Clock::of(config).into()) }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(at(self.zone.clone())) }
    fn return_field_from_args(&self, _: ReturnFieldArgs) -> Result<FieldRef> { Ok(Arc::new(Field::new(self.name(), at(self.zone.clone()), false))) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let read: TimestampMicrosecondArray = (0..args.number_rows).map(|_| Some(crate::clock::wall_us() as i64)).collect();
        Ok(ColumnarValue::Array(Arc::new(read.with_timezone_opt(self.zone.clone())) as ArrayRef))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Array, AsArray};
    use datafusion::arrow::datatypes::{Int64Type, TimestampMicrosecondType};
    use datafusion::prelude::{SessionConfig, SessionContext};

    #[tokio::test]
    async fn a_moment_is_in_microseconds() -> Result<()> {
        let mut config = SessionConfig::new();
        config.options_mut().execution.time_zone = Some("+00:00".into());
        let ctx = SessionContext::new_with_config(config);
        register(&ctx);
        let before = crate::clock::wall_us() as i64;
        let rows = ctx.sql("SELECT now() AS a, current_timestamp AS b, clock_timestamp() AS c FROM generate_series(1, 3)").await?.collect().await?;
        let zoned = at(Some("+00:00".into()));
        for i in 0..3 {
            assert_eq!(rows[0].column(i).data_type(), &zoned);
        }
        let us = |i: usize| rows[0].column(i).as_primitive::<TimestampMicrosecondType>().values().to_vec();
        assert_eq!(us(0), us(1)); // (one moment for the statement, its start)
        assert!(us(0)[0] >= before && us(2)[0] >= us(0)[0] && us(2).is_sorted(), "{before} {:?} {:?}", us(0), us(2));
        // (a DATE past 2262 beside it)
        let n = ctx.sql("SELECT count(*) FROM (VALUES (CAST('9999-12-31' AS DATE))) v(d) WHERE CAST(d AS TIMESTAMP(6) WITH TIME ZONE) > now()").await?.collect().await?;
        assert_eq!(n[0].column(0).as_primitive::<Int64Type>().value(0), 1);
        assert_eq!(n[0].column(0).null_count(), 0);
        Ok(())
    }
}
