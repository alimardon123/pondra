//! DuckDB's `list_<x>(l)`: the aggregate `x` over a list's items, one answer per row, as the session's own aggregate of that
//! name gives it (`list_mode` is `spark_mode`, `list_approx_count_distinct` is `approx_distinct`). `list_aggregate(l, 'x')`
//! answers the same (`dialect_fns`); `list_last` and `list_string_agg` are rewrites there, not functions here.
use datafusion::arrow::array::{new_empty_array, Array, AsArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::function::AccumulatorArgs;
use datafusion::logical_expr::type_coercion::functions::fields_with_udf;
use datafusion::logical_expr::{Accumulator, AggregateUDF, ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::prelude::SessionContext;
use std::sync::Arc;

/// DuckDB's list aggregates by DuckDB's name, and the session's aggregate that answers each. `mad` and `sem` are on other
/// branches: they are found once those merge, and skipped until then.
const AGGREGATES: &[(&str, &str)] = &[
    ("approx_count_distinct", "approx_distinct"), ("bit_and", "bit_and"), ("bit_or", "bit_or"), ("bit_xor", "bit_xor"),
    ("bool_and", "bool_and"), ("bool_or", "bool_or"), ("entropy", "entropy"), ("histogram", "histogram"), ("kurtosis", "kurtosis"),
    ("kurtosis_pop", "kurtosis_pop"), ("mad", "mad"), ("median", "median"), ("mode", "spark_mode"), ("sem", "sem"),
    ("skewness", "skewness"), ("stddev_pop", "stddev_pop"), ("stddev_samp", "stddev_samp"), ("var_pop", "var_pop"), ("var_samp", "var_samp"),
];

/// Whether `list_aggregate(l, 'name')` takes `name` as one of the list aggregates above (`dialect_fns` rewrites it to `list_name(l)`).
pub fn takes(name: &str) -> bool { AGGREGATES.iter().any(|(n, _)| *n == name) }

/// The functions of this module, in a session: each `list_<x>` whose aggregate the session has.
pub fn register(ctx: &SessionContext) {
    let state = ctx.state();
    for (name, agg) in AGGREGATES {
        if let Some(udaf) = state.aggregate_functions().get(*agg) {
            ctx.register_udf(ScalarUDF::new_from_impl(ListAgg { name: format!("list_{name}"), agg: udaf.clone(), signature: Signature::any(1, Volatility::Immutable) }));
        }
    }
}

/// `list_<x>(l)`: the aggregate `x` over `l`'s items, one answer per row, and NULL for a NULL list.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ListAgg {
    name: String,
    agg: Arc<AggregateUDF>,
    signature: Signature,
}

impl ListAgg {
    /// The type of `list`'s items once the aggregate has coerced them as it coerces its argument. A list is refused
    /// (42883) as DuckDB refuses it; a NULL (typed NULL) is a list of NULLs.
    fn items(&self, list: &DataType) -> Result<DataType> {
        let item = match list {
            DataType::List(f) => f.data_type().clone(),
            DataType::Null => DataType::Null,
            other => {
                let said = format!("No function matches the given name and argument types '{}({other})'. You might need to add explicit type casts.", self.name);
                return Err(crate::codes::for_datafusion(crate::codes::coded("42883", said)));
            }
        };
        Ok(fields_with_udf(&[Arc::new(Field::new("item", item, true))], self.agg.as_ref())?[0].data_type().clone())
    }
}

impl ScalarUDFImpl for ListAgg {
    fn name(&self) -> &str { &self.name }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> { self.agg.return_type(&[self.items(&args[0])?]) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let item = self.items(args.arg_fields[0].data_type())?;
        let answer = self.agg.return_type(std::slice::from_ref(&item))?;
        let lists = cast(&args.args[0].to_array(args.number_rows)?, &DataType::List(Arc::new(Field::new_list_field(item.clone(), true))))?;
        let lists = lists.as_list::<i32>();
        let field = Arc::new(Field::new("item", item.clone(), true));
        let schema = Schema::new(vec![Field::new("item", item, true)]);
        let exprs: [Arc<dyn PhysicalExpr>; 1] = [Arc::new(Column::new("item", 0))];
        let answers = (0..lists.len())
            .map(|row| {
                if lists.is_null(row) {
                    return ScalarValue::try_from(&answer);
                }
                let acc_args = AccumulatorArgs {
                    return_field: Arc::new(Field::new(self.name.as_str(), answer.clone(), true)),
                    schema: &schema,
                    ignore_nulls: false,
                    order_bys: &[],
                    is_reversed: false,
                    name: self.name.as_str(),
                    is_distinct: false,
                    exprs: &exprs,
                    expr_fields: std::slice::from_ref(&field),
                };
                let mut acc = self.agg.accumulator(acc_args)?;
                acc.update_batch(&[lists.value(row)])?;
                acc.evaluate()?.cast_to(&answer)
            })
            .collect::<Result<Vec<ScalarValue>>>()?;
        let out = if answers.is_empty() { new_empty_array(&answer) } else { ScalarValue::iter_to_array(answers)? };
        match &args.args[0] {
            ColumnarValue::Scalar(_) => Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?)),
            ColumnarValue::Array(_) => Ok(ColumnarValue::Array(out)),
        }
    }
}

#[cfg(test)]
mod tests {
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::prelude::SessionConfig;
    use datafusion::arrow::array::Array;
    use std::sync::Arc;

    /// Each column of `sql`'s one row as text (`NULL` for a NULL), or the error's words.
    async fn row(sql: &str) -> Result<Vec<String>, String> {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let batches = crate::engine::sql(&ctx, sql).await.map_err(|e| format!("{e:#}"))?.collect().await.map_err(|e| format!("{e:#}"))?;
        let b = &batches[0];
        Ok(b.columns().iter().map(|c| if c.is_null(0) { "NULL".to_string() } else { array_value_to_string(c, 0).unwrap() }).collect())
    }

    /// DuckDB 2.0's answers over [1, 2, 3, 3], each function once; the DOUBLEs rounded to 6 places.
    /// Not asserted, as not on main yet: list_mad ([1, 2, 3, 3] gives 0.5) and list_sem (0.414578).
    #[tokio::test]
    async fn list_aggregates_over_ints_answer_as_duckdb_does() {
        let ok = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        let l = "make_array(1, 2, 3, 3)";
        assert_eq!(row(&format!("SELECT list_approx_count_distinct({l}), list_bit_and({l}), list_bit_or({l}), list_bit_xor({l}), list_mode({l}), list_median({l})")).await.unwrap(), ok(&["3", "0", "3", "3", "3", "2.5"]));
        assert_eq!(
            row(&format!("SELECT round(list_entropy({l}), 6), round(list_kurtosis({l}), 6), round(list_kurtosis_pop({l}), 6), round(list_skewness({l}), 6), round(list_stddev_pop({l}), 6), round(list_stddev_samp({l}), 6), round(list_var_pop({l}), 6), round(list_var_samp({l}), 6)")).await.unwrap(),
            ok(&["1.5", "-1.289256", "-1.371901", "-0.854563", "0.829156", "0.957427", "0.6875", "0.916667"])
        );
        assert_eq!(row(&format!("SELECT map_extract(list_histogram({l}), 3)")).await.unwrap(), ok(&["[2]"]));
        assert_eq!(row(&format!("SELECT list_aggregate({l}, 'median'), list_aggregate({l}, 'mode'), list_aggregate({l}, 'var_pop')")).await.unwrap(), ok(&["2.5", "3", "0.6875"]));
    }

    /// The NULLs are passed over (a NULL list gives NULL, an empty one what the aggregate gives over no rows), and the
    /// ties: DuckDB's list_mode takes the least of a tie, as spark_mode does.
    #[tokio::test]
    async fn list_aggregates_over_nulls_and_empty_lists_answer_as_duckdb_does() {
        let ok = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        let l = "make_array(1, NULL, 3)";
        assert_eq!(row(&format!("SELECT list_median({l}), list_mode({l}), list_bit_and({l}), list_bit_xor({l}), list_approx_count_distinct({l})")).await.unwrap(), ok(&["2", "1", "1", "2", "2"]));
        assert_eq!(row(&format!("SELECT list_kurtosis({l}), round(list_kurtosis_pop({l}), 6), round(list_stddev_samp({l}), 6), list_var_pop({l})")).await.unwrap(), ok(&["NULL", "-2", "1.414214", "1"]));
        assert_eq!(row(&format!("SELECT map_extract(list_histogram({l}), 3)")).await.unwrap(), ok(&["[1]"]));
        assert_eq!(row("SELECT list_median(CAST(NULL AS INTEGER[])), list_approx_count_distinct(make_array()), list_entropy(make_array()), list_median(make_array()), list_var_samp(make_array(1))").await.unwrap(), ok(&["NULL", "0", "0", "NULL", "NULL"]));
        assert_eq!(row("SELECT list_bool_and(make_array(true, false)), list_bool_or(make_array(true, false)), list_bool_and(make_array(true, NULL)), list_bool_or(make_array()), list_bool_and(CAST(NULL AS BOOLEAN[]))").await.unwrap(), ok(&["false", "true", "true", "NULL", "NULL"]));
    }

    /// Text items, and DOUBLE items (DuckDB's median of DECIMAL items is a DECIMAL, Pondra's is a DOUBLE: 2 either way).
    #[tokio::test]
    async fn list_aggregates_over_text_and_doubles_answer_as_duckdb_does() {
        let ok = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        assert_eq!(row("SELECT list_mode(make_array('x', 'y', 'y')), list_approx_count_distinct(make_array('x', 'y', 'y')), map_extract(list_histogram(make_array('x', 'y', 'y')), 'y'), list_string_agg(make_array('x', 'y', 'y'))").await.unwrap(), ok(&["y", "2", "[2]", "x,y,y"]));
        assert_eq!(row("SELECT list_median(make_array(1.5, 2.5)), list_mode(make_array(1.5, 2.5, 2.5)), round(list_stddev_samp(make_array(1.5, 2.5)), 6), list_var_pop(make_array(1.5, 2.5))").await.unwrap(), ok(&["2", "2.5", "0.707107", "0.25"]));
    }

    /// The answer types: DuckDB's BIGINT, INTEGER, DOUBLE and BOOLEAN where Pondra's own types say the same (an integer
    /// literal is an Int64 here, so bit_and is one too; approx_count_distinct is UInt64, as approx_distinct is).
    #[tokio::test]
    async fn list_aggregates_answer_in_the_types_their_items_say() {
        let ok = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        assert_eq!(row("SELECT arrow_typeof(list_median(make_array(1, 2, 3, 3))), arrow_typeof(list_bit_and(make_array(1, 2, 3, 3))), arrow_typeof(list_bool_and(make_array(true))), arrow_typeof(list_approx_count_distinct(make_array(1)))").await.unwrap(), ok(&["Float64", "Int64", "Boolean", "UInt64"]));
    }

    /// A list aggregate refuses a non-list, as DuckDB does (its words: No function matches).
    #[tokio::test]
    async fn a_list_aggregate_refuses_what_is_not_a_list() {
        let err = row("SELECT list_median('x')").await.unwrap_err();
        assert!(err.contains("No function matches") && err.contains("list_median"), "{err}");
    }
}
