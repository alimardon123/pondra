//! Spark's `raise_error` and `assert_true`, as `spark_raise_error` and `spark_assert_true` (Pondra's own SQL keeps the
//! names free; Spark SQL's and `F.raise_error`, `F.assert_true` are these, through `Spark::names`). Each answers NULL, or
//! fails the query with its message.
use datafusion::arrow::array::{Array, AsArray, NullArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{plan_err, DataFusionError, Result};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};
use std::sync::Arc;

/// `raise_error(message)`: fails with `message` on its first row. `assert_true(condition, message)`: NULL where
/// `condition` is true, and fails with that row's `message` where it is false or NULL, as Spark's `If(condition, NULL,
/// RaiseError(message))`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SparkRaise {
    asserts: bool,
    signature: Signature,
}

impl SparkRaise {
    pub(super) fn all() -> [SparkRaise; 2] {
        // (volatile: never folded at planning, so a branch no row takes never fails the query)
        [false, true].map(|asserts| SparkRaise { asserts, signature: Signature::user_defined(Volatility::Volatile) })
    }
}

impl ScalarUDFImpl for SparkRaise {
    fn name(&self) -> &str {
        if self.asserts { "spark_assert_true" } else { "spark_raise_error" }
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match (self.asserts, types.len()) {
            (false, 1) => Ok(vec![DataType::Utf8]),
            (true, 2) => Ok(vec![DataType::Boolean, DataType::Utf8]),
            (false, _) => plan_err!("raise_error takes one argument: raise_error(message)"),
            (true, _) => plan_err!("assert_true takes a condition and a message: assert_true(condition, message)"),
        }
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Null)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let arrays = args.args.iter().map(|a| a.to_array(n)).collect::<Result<Vec<_>>>()?;
        let message = arrays.last().expect("a message").as_string::<i32>();
        let said = |r: usize| if message.is_null(r) { "null" } else { message.value(r) }; // (Spark's words for a NULL message)
        let failed = match self.asserts {
            false => (n > 0).then_some(0),
            true => {
                let holds = arrays[0].as_boolean();
                (0..n).find(|&r| holds.is_null(r) || !holds.value(r))
            }
        };
        match failed {
            // (Spark's USER_RAISED_EXCEPTION, P0001 as Postgres's RAISE: the user's own words never pick the code)
            Some(r) => Err(DataFusionError::External(Box::new(crate::codes::Coded("P0001", said(r).to_string())))),
            None => Ok(ColumnarValue::Array(Arc::new(NullArray::new(n)))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{BooleanArray, StringArray};
    use datafusion::arrow::datatypes::Field;

    fn call(f: &SparkRaise, args: Vec<Arc<dyn Array>>) -> Result<ColumnarValue> {
        let n = args[0].len();
        let fields = args.iter().map(|a| Arc::new(Field::new("x", a.data_type().clone(), true))).collect();
        f.invoke_with_args(ScalarFunctionArgs {
            args: args.into_iter().map(ColumnarValue::Array).collect(),
            arg_fields: fields,
            number_rows: n,
            return_field: Arc::new(Field::new("r", DataType::Null, true)),
            config_options: Default::default(),
        })
    }

    #[test]
    fn raise_error_and_assert_true_are_spark_s() {
        let [raise, asserts] = SparkRaise::all();
        let words = |v: Vec<Option<&str>>| Arc::new(StringArray::from(v)) as Arc<dyn Array>;
        let holds = |v: Vec<Option<bool>>| Arc::new(BooleanArray::from(v)) as Arc<dyn Array>;
        let err = |r: Result<ColumnarValue>| r.expect_err("fails").to_string();
        assert!(err(call(&raise, vec![words(vec![Some("My error message")])])).contains("My error message"));
        assert!(call(&raise, vec![words(vec![])]).is_ok(), "no rows: nothing raised");
        let fine = call(&asserts, vec![holds(vec![Some(true), Some(true)]), words(vec![Some("a"), Some("b")])]).unwrap();
        assert!(matches!(fine, ColumnarValue::Array(a) if a.len() == 2 && a.data_type() == &DataType::Null));
        assert!(err(call(&asserts, vec![holds(vec![Some(true), Some(false)]), words(vec![Some("a"), Some("b")])])).contains('b'), "the failing row's message");
        assert!(err(call(&asserts, vec![holds(vec![None]), words(vec![None])])).contains("null"), "a NULL condition fails, a NULL message says null");
        // (P0001 whatever the words, not the code a message's words would give: "could not serialize" isn't a retry, 40001)
        let said = call(&raise, vec![words(vec![Some("could not serialize access")])]).expect_err("fails");
        assert!(matches!(&said, DataFusionError::External(e) if e.downcast_ref::<crate::codes::Coded>().is_some_and(|c| c.0 == "P0001")), "{said:?}");
    }
}
