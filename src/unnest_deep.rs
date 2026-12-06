//! DuckDB's `unnest(x, recursive := true)`: every level of a list of lists unnested as one. The front writes it
//! `unnest(pondra_unnest_deep(x))` (`friendly::expression`): x flattened as DataFusion's `flatten` does, once for each
//! level after the first, so that unnest gives the last level's values (`unnest(x, max_depth := n)` is `flatten` n - 1
//! times, written out). DuckDB's also gives the fields of the structs a last level holds, as columns: that is refused,
//! with the forms that give them.
use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::common::{internal_err, Result};
use datafusion::functions_nested::flatten::flatten_udf;
use datafusion::logical_expr::{ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};

/// Registers `pondra_unnest_deep` in a session (`dialect_fns::register`).
pub fn register(ctx: &datafusion::prelude::SessionContext) {
    ctx.register_udf(ScalarUDF::new_from_impl(Deep { signature: Signature::user_defined(Volatility::Immutable) }));
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Deep {
    signature: Signature,
}

/// A list's items, if it is one.
fn items(t: &DataType) -> Option<&DataType> {
    match t {
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => Some(f.data_type()),
        _ => None,
    }
}

/// Whether a list's items are lists: one more level to flatten.
fn nested(t: &DataType) -> bool { items(t).and_then(items).is_some() }

/// `flatten`'s answer's field, for a list of `f`'s.
fn flattened(f: &FieldRef) -> Result<FieldRef> { flatten_udf().return_field_from_args(ReturnFieldArgs { arg_fields: std::slice::from_ref(f), scalar_arguments: &[None] }) }

impl ScalarUDFImpl for Deep {
    fn name(&self) -> &str { "pondra_unnest_deep" }

    fn signature(&self) -> &Signature { &self.signature }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        Ok(types.iter().map(|t| match t {
            DataType::FixedSizeList(f, _) => DataType::List(f.clone()),
            t => t.clone(),
        }).collect())
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> { internal_err!("pondra_unnest_deep's type is return_field_from_args's") }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [f] = args.arg_fields else { return Err(crate::codes::for_datafusion(crate::codes::coded("42601", "unnest(x, recursive := true) takes one list"))) };
        let mut f = f.clone();
        while nested(f.data_type()) {
            f = flattened(&f)?;
        }
        if matches!(items(f.data_type()), Some(DataType::Struct(_))) {
            let msg = "unnest(x, recursive := true) of a list of structs: DuckDB gives their fields as columns, which isn't planned here; unnest(x, max_depth := n) gives the structs, and unnest(s) a struct's fields";
            return Err(crate::codes::for_datafusion(crate::codes::coded("0A000", msg)));
        }
        Ok(f)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let flatten = flatten_udf();
        let (Some(mut v), Some(mut f)) = (args.args.into_iter().next(), args.arg_fields.into_iter().next()) else { return internal_err!("pondra_unnest_deep takes one list") };
        while nested(f.data_type()) {
            let to = flattened(&f)?;
            v = flatten.invoke_with_args(ScalarFunctionArgs { args: vec![v], arg_fields: vec![f], number_rows: args.number_rows, return_field: to.clone(), config_options: args.config_options.clone() })?;
            f = to;
        }
        Ok(v)
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::Array;
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::SessionConfig;
    use std::sync::Arc;

    /// Every level of a list of lists, as one list; a list of no lists as it is; a NULL list NULL; a list of structs refused.
    #[tokio::test]
    async fn a_list_of_lists_is_flattened_to_its_last_level() {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        for (sql, answer) in [
            ("SELECT pondra_unnest_deep([[[1], [2, 3]], [[4]], []])", "[1, 2, 3, 4]"),
            ("SELECT pondra_unnest_deep([[1], NULL, [2]])", "[1, 2]"),
            ("SELECT pondra_unnest_deep([1, 2])", "[1, 2]"),
            ("SELECT pondra_unnest_deep(CAST(NULL AS INT[][]))", "NULL"),
        ] {
            let batches = crate::engine::sql(&ctx, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}")).collect().await.unwrap_or_else(|e| panic!("{sql}: {e}"));
            let c = batches[0].column(0);
            let got = if c.is_null(0) { "NULL".to_string() } else { array_value_to_string(c, 0).unwrap() };
            assert_eq!(got, answer, "{sql}");
        }
        let refused = crate::engine::sql(&ctx, "SELECT pondra_unnest_deep([[named_struct('a', 1)]])").await.err().expect("a list of structs is refused");
        assert!(format!("{refused:#}").contains("their fields as columns"), "{refused:#}");
    }
}
