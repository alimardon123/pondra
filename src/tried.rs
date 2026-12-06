//! DuckDB's `TRY(x)`: `x`, NULL where working it out fails (a division by zero, a cast that fails, a date part that
//! isn't one). The front writes it `pondra_try(NULL, __tried -> (x))` (`friendly::expression`; a cast is `TRY_CAST`), a call
//! of a lambda, which runs only when called: the lambda is worked out over the batch, and where that fails, over each row
//! of it alone, a row that fails answering NULL. A batch with no failure costs one call, as `x` alone does.
//!
//! The lambda's one parameter is never read: it is there because a call of DataFusion's lambdas passes its rows through
//! one (a body that reads no column takes its row count from it).
use datafusion::arrow::array::{new_null_array, Array, ArrayRef, UInt32Array};
use datafusion::arrow::compute::{interleave, take_arrays};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{exec_err, plan_err, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, HigherOrderFunctionArgs, HigherOrderReturnFieldArgs, HigherOrderSignature, HigherOrderUDF, HigherOrderUDFImpl, LambdaParametersProgress, ValueOrLambda, Volatility,
};
use std::sync::Arc;

/// Registers `pondra_try` in a session (`dialect_fns::register`).
pub fn register(ctx: &datafusion::prelude::SessionContext) {
    let tried = Tried { signature: HigherOrderSignature::exact(vec![ValueOrLambda::Value(()), ValueOrLambda::Lambda(())], Volatility::Immutable) };
    ctx.register_higher_order_function(Arc::new(HigherOrderUDF::new_from_impl(tried)));
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Tried {
    signature: HigherOrderSignature,
}

impl HigherOrderUDFImpl for Tried {
    fn name(&self) -> &str {
        "pondra_try"
    }

    fn signature(&self) -> &HigherOrderSignature {
        &self.signature
    }

    fn coerce_value_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> { Ok(arg_types.to_vec()) } // (its one value, the NULL, as it is)

    fn lambda_parameters(&self, _step: usize, _fields: &[ValueOrLambda<FieldRef, Option<FieldRef>>]) -> Result<LambdaParametersProgress> {
        Ok(LambdaParametersProgress::Complete(vec![vec![Arc::new(Field::new("__tried", DataType::Null, true))]]))
    }

    fn return_field_from_args(&self, args: HigherOrderReturnFieldArgs) -> Result<FieldRef> {
        match args.arg_fields {
            [ValueOrLambda::Value(_), ValueOrLambda::Lambda(x)] => Ok(Arc::new(Field::new("", x.data_type().clone(), true))),
            _ => plan_err!("TRY(x) takes one expression"),
        }
    }

    fn invoke_with_args(&self, args: HigherOrderFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let [ValueOrLambda::Value(_), ValueOrLambda::Lambda(x)] = args.args.as_slice() else { return exec_err!("TRY(x) takes one expression") };
        let rows = |len: usize| move || -> Result<ArrayRef> { Ok(new_null_array(&DataType::Null, len)) };
        let all = rows(n);
        let whole: [&dyn Fn() -> Result<ArrayRef>; 1] = [&all];
        if let Ok(answer) = x.evaluate(&whole, |captured| Ok(captured.to_vec())) {
            return Ok(answer);
        }
        // (a failure somewhere in the batch: each row alone, NULL where it fails)
        let t = args.return_type().clone();
        let one = rows(1);
        let alone: [&dyn Fn() -> Result<ArrayRef>; 1] = [&one];
        let mut answers: Vec<ArrayRef> = vec![new_null_array(&t, 1)];
        let mut placed = Vec::with_capacity(n);
        for r in 0..n {
            let row = UInt32Array::from(vec![r as u32]);
            match x.evaluate(&alone, |captured| Ok(take_arrays(captured, &row, None)?)).and_then(|a| a.into_array(1)) {
                Ok(a) => {
                    placed.push((answers.len(), 0));
                    answers.push(a);
                }
                Err(_) => placed.push((0, 0)),
            }
        }
        if n == 0 {
            return Ok(ColumnarValue::Scalar(ScalarValue::try_new_null(&t)?));
        }
        let answers: Vec<&dyn Array> = answers.iter().map(|a| a.as_ref()).collect();
        Ok(ColumnarValue::Array(interleave(&answers, &placed)?))
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::SessionConfig;
    use std::sync::Arc;

    /// `x` where it works out, NULL in each row where it fails, the rows that work keeping their answers; its type is `x`'s.
    #[tokio::test]
    async fn a_try_is_null_only_where_its_expression_fails() {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        for (sql, answers) in [
            ("SELECT pondra_try(NULL, __tried -> (1 + 1))", vec!["2"]),
            ("SELECT pondra_try(NULL, __tried -> (1 / 0))", vec!["NULL"]),
            ("SELECT x, pondra_try(NULL, __tried -> (100 / x)) FROM (VALUES (0), (5), (NULL), (0), (4)) v(x)", vec!["0,NULL", "5,20", "NULL,NULL", "0,NULL", "4,25"]),
            ("SELECT s, pondra_try(NULL, __tried -> (CAST(s AS INT) + 1)) FROM (VALUES ('x'), ('2')) v(s)", vec!["x,NULL", "2,3"]),
            ("SELECT arrow_typeof(pondra_try(NULL, __tried -> (CAST(1 AS INT) + CAST(1 AS INT))))", vec!["Int32"]),
        ] {
            let batches = crate::engine::sql(&ctx, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}")).collect().await.unwrap_or_else(|e| panic!("{sql}: {e}"));
            let mut got = Vec::new();
            for b in &batches {
                for r in 0..b.num_rows() {
                    let row: Vec<String> = b.columns().iter().map(|c| if c.is_null(r) { "NULL".into() } else { array_value_to_string(c, r).unwrap() }).collect();
                    got.push(row.join(","));
                }
            }
            assert_eq!(got, answers, "{sql}");
        }
    }
}
