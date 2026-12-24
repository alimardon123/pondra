//! DuckDB's `list_<x>(l)`: the aggregate `x` over a list's items, one answer per row, as the session's own aggregate of that
//! name gives it (`list_mode` is `spark_mode`, `list_approx_count_distinct` is `approx_distinct`). `list_aggregate(l, 'x')`
//! answers the same (`dialect_fns`); `list_last` and `list_string_agg` are rewrites there, not functions here.
use datafusion::arrow::array::{new_empty_array, Array, ArrayRef, AsArray, BooleanArray, ListArray};
use datafusion::arrow::compute::kernels::zip::zip;
use datafusion::arrow::compute::{cast, is_null, nullif};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::function::AccumulatorArgs;
use datafusion::logical_expr::type_coercion::functions::fields_with_udf;
use datafusion::logical_expr::{AggregateUDF, ColumnarValue, EmitTo, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::prelude::SessionContext;
use pondra_base::columnar;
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

/// The items of a column of lists that are given to the aggregate at once: each has its list's number beside it.
const RUN: usize = 1 << 16;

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

    /// Every list's answer in one pass, as a GROUP BY's: each list a group, by its row. A GROUP BY has no group of no rows, and
    /// the aggregates count on it: an empty list's answer is what `of_none`, a fresh one, says.
    fn at_once(&self, lists: &ListArray, said: AccumulatorArgs, of_none: ScalarValue) -> Result<ArrayRef> {
        let ends = lists.value_offsets();
        let mut groups = self.agg.create_groups_accumulator(said)?;
        let (mut from, mut of) = (ends[0] as usize, Vec::with_capacity(RUN));
        // (`met` groups so far: a run without a NULL tells the accumulator that each of them has a value)
        let mut read = |of: &mut Vec<usize>, met: usize| -> Result<()> {
            groups.update_batch(&[lists.values().slice(from, of.len())], of, None, met)?;
            from += of.len();
            of.clear();
            Ok(())
        };
        for (row, ends) in ends.windows(2).enumerate() {
            let mut left = (ends[1] - ends[0]) as usize;
            while left > 0 {
                let next = left.min(RUN - of.len());
                of.resize(of.len() + next, row);
                left -= next;
                if of.len() == RUN {
                    read(&mut of, row + 1)?;
                }
            }
        }
        read(&mut of, lists.len())?;
        let mut answers = cast(&groups.evaluate(EmitTo::All)?, &of_none.data_type())?;
        if ends.windows(2).any(|ends| ends[0] == ends[1]) {
            let empty = BooleanArray::from_iter(ends.windows(2).map(|ends| Some(ends[0] == ends[1])));
            answers = zip(&empty, &of_none.to_scalar()?, &answers)?;
        }
        Ok(if lists.null_count() == 0 { answers } else { nullif(&answers, &is_null(lists)?)? })
    }
}

impl ScalarUDFImpl for ListAgg {
    fn name(&self) -> &str { &self.name }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> { self.agg.return_type(&[self.items(&args[0])?]) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let item = self.items(args.arg_fields[0].data_type())?;
        let answer = self.agg.return_type(std::slice::from_ref(&item))?;
        columnar::answered(args, |args| {
            let lists = cast(&args.args[0].to_array(args.number_rows)?, &DataType::List(Arc::new(Field::new_list_field(item.clone(), true))))?;
            let lists = lists.as_list::<i32>();
            let field = Arc::new(Field::new("item", item.clone(), true));
            let schema = Schema::new(vec![Field::new("item", item, true)]);
            let exprs: [Arc<dyn PhysicalExpr>; 1] = [Arc::new(Column::new("item", 0))];
            let said = || AccumulatorArgs {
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
            // (one list, a constant's: its items go to one accumulator as they are)
            if lists.len() > 1 && self.agg.groups_accumulator_supported(said()) {
                return self.at_once(lists, said(), self.agg.accumulator(said())?.evaluate()?.cast_to(&answer)?);
            }
            let answers = (0..lists.len())
                .map(|row| {
                    if lists.is_null(row) {
                        return ScalarValue::try_from(&answer);
                    }
                    let mut acc = self.agg.accumulator(said())?;
                    acc.update_batch(&[lists.value(row)])?;
                    acc.evaluate()?.cast_to(&answer)
                })
                .collect::<Result<Vec<ScalarValue>>>()?;
            let out = if answers.is_empty() { new_empty_array(&answer) } else { ScalarValue::iter_to_array(answers)? };
            Ok(out)
        })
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
    }

    /// The NULLs are passed over (a NULL list gives NULL, an empty one what the aggregate gives over no rows), and the
    /// ties: DuckDB's list_mode takes the least of a tie, as spark_mode does.
    #[tokio::test]
    async fn list_aggregates_over_nulls_and_empty_lists_answer_as_duckdb_does() {
        let ok = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        let l = "make_array(1, NULL, 3)";
        assert_eq!(row(&format!("SELECT list_median({l}), list_mode({l}), list_bit_and({l}), list_bit_xor({l}), list_approx_count_distinct({l})")).await.unwrap(), ok(&["2.0", "1", "1", "2", "2"]));
        assert_eq!(row(&format!("SELECT list_kurtosis({l}), round(list_kurtosis_pop({l}), 6), round(list_stddev_samp({l}), 6), list_var_pop({l})")).await.unwrap(), ok(&["NULL", "-2.0", "1.414214", "1.0"]));
        assert_eq!(row(&format!("SELECT map_extract(list_histogram({l}), 3)")).await.unwrap(), ok(&["[1]"]));
        assert_eq!(row("SELECT list_median(CAST(NULL AS INTEGER[])), list_approx_count_distinct(make_array()), list_entropy(make_array()), list_median(make_array()) IS NULL, list_var_samp(make_array(1))").await.unwrap(), ok(&["NULL", "0", "0.0", "true", "NULL"]));
        assert_eq!(row("SELECT list_bool_and(make_array(true, false)), list_bool_or(make_array(true, false)), list_bool_and(make_array(true, NULL)), list_bool_or(make_array()), list_bool_and(CAST(NULL AS BOOLEAN[]))").await.unwrap(), ok(&["false", "true", "true", "NULL", "NULL"]));
    }

    /// A column of lists, answered at once, says what each list alone does: full ones, empty ones, NULLs, and lists of NULLs.
    #[tokio::test]
    async fn a_column_of_lists_answers_as_each_alone() {
        let lists = ["[3, 1, 2]", "[]", "NULL", "[NULL]", "[5, NULL, 5]", "[]", "[7]"];
        let column = lists.iter().enumerate().map(|(i, l)| format!("({i}, {l}::BIGINT[])")).collect::<Vec<_>>().join(", ");
        let shorter = lists.iter().take(2).enumerate().map(|(i, l)| format!("({i}, {l}::BIGINT[])")).collect::<Vec<_>>().join(", ");
        for f in super::AGGREGATES.iter().map(|(name, _)| name).filter(|f| !f.starts_with("bool")).chain(&["sum"]).map(|f| format!("list_{f}")) {
            // (all, a full and an empty one, and the middle of a column, whose items don't begin at the first)
            for (column, skipped, read) in [(&column, 0, 7), (&shorter, 0, 2), (&column, 1, 5)] {
                let all = row(&format!("SELECT array_to_string(array_agg(coalesce(x::text, 'none') ORDER BY i), ' ') FROM (SELECT i, {f}(l) AS x FROM (SELECT * FROM (VALUES {column}) t(i, l) ORDER BY i LIMIT {read} OFFSET {skipped}) s)")).await.unwrap();
                let mut each = vec![];
                for l in lists.iter().skip(skipped).take(read) {
                    each.extend(row(&format!("SELECT coalesce({f}({l}::BIGINT[])::text, 'none')")).await.unwrap());
                }
                assert_eq!(all[0], each.join(" "), "{f}");
            }
        }
    }

    /// A list of NULLs alone says NULL whatever stands in the lists beside it, past the items one run takes too.
    #[tokio::test]
    async fn a_list_of_nulls_is_null_after_many_items() {
        for (f, item) in [("bit_and", "v"), ("bit_or", "v"), ("bit_xor", "v"), ("bool_and", "true"), ("bool_or", "true"), ("sum", "v")] {
            let list = format!("CASE WHEN v = 8000 THEN array_append([{item}], NULL)[2:2] ELSE array_repeat({item}, 10) END");
            let got = row(&format!("SELECT count(*), string_agg(CASE WHEN list_{f}(l) IS NULL THEN v END::text, ' ') FROM (SELECT v, {list} AS l FROM generate_series(1, 8192) x(v))")).await.unwrap();
            assert_eq!(got, ["8192", "8000"], "{f}");
        }
    }

    /// Text items, and DOUBLE items (DuckDB's median of DECIMAL items is a DECIMAL, Pondra's is a DOUBLE). list_aggregate, list_last and
    /// list_string_agg are the front's rewrites: tests/forms/duck_list_aggs.slt has them.
    #[tokio::test]
    async fn list_aggregates_over_text_and_doubles_answer_as_duckdb_does() {
        let ok = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        assert_eq!(row("SELECT list_mode(make_array('x', 'y', 'y')), list_approx_count_distinct(make_array('x', 'y', 'y')), map_extract(list_histogram(make_array('x', 'y', 'y')), 'y')").await.unwrap(), ok(&["y", "2", "[2]"]));
        assert_eq!(row("SELECT list_median(make_array(1.5, 2.5)), list_mode(make_array(1.5, 2.5, 2.5)), round(list_stddev_samp(make_array(1.5, 2.5)), 6), list_var_pop(make_array(1.5, 2.5))").await.unwrap(), ok(&["2.0", "2.5", "0.707107", "0.25"]));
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
