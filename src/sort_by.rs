//! Spark's `array_sort(array, (left, right) -> …)`, as `spark_sort_by(array, (left, right) -> …)`: each list sorted by the
//! comparator's answers, a negative answer putting `left` first, 0 keeping them as they were, a positive one putting
//! `right` first. Spark's sort is stable, and so is this: a merge sort, bottom-up (runs of 1, then 2, 4, …), where an
//! equal pair keeps the left item first. A NULL list is NULL, an empty one stays empty, and the answer has the list's type.
//!
//! The comparator runs in batches, as `list_reduce` runs its lambda: for one run width, every merge of every list
//! still needing a comparison takes a step together, and the lambda is called once for the step with the pairs of
//! items at the merges' heads. A width takes at most twice its width in steps, so a list of n items makes n log n
//! comparisons, as Spark's sort does, in fewer than 2n calls of the lambda.
//!
//! Elements may be NULL: the comparator sees them as they are. A comparator's answer that is NULL is an error, as
//! Spark's is (`COMPARATOR_RETURNS_NULL`), and the answer is cast to DOUBLE before its sign is read.
use datafusion::arrow::array::{Array, ArrayRef, AsArray, LargeListArray, ListArray, UInt32Array};
use datafusion::arrow::compute::{cast, take, take_arrays};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Float64Type};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::common::{exec_err, plan_err, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, HigherOrderFunctionArgs, HigherOrderReturnFieldArgs, HigherOrderSignature, HigherOrderUDF, HigherOrderUDFImpl, LambdaParametersProgress, ValueOrLambda, Volatility,
};
use std::sync::Arc;

/// Registers `spark_sort_by` in a session (`dialect_fns::register`).
pub fn register(ctx: &datafusion::prelude::SessionContext) {
    let sort = SortBy { signature: HigherOrderSignature::user_defined(Volatility::Immutable), aliases: vec![] };
    ctx.register_higher_order_function(Arc::new(HigherOrderUDF::new_from_impl(sort)));
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SortBy {
    signature: HigherOrderSignature,
    aliases: Vec<String>,
}

/// The type a list is sorted as: its own (a NULL list's is a list of NULLs).
fn list_type(list: &DataType) -> Result<DataType> {
    match list {
        DataType::List(_) | DataType::LargeList(_) => Ok(list.clone()),
        DataType::Null => Ok(DataType::new_list(DataType::Null, true)),
        other => plan_err!("spark_sort_by sorts a list, not a {other}"),
    }
}

/// The item field of a list type (a NULL list's items are NULLs).
fn item_of(list: &DataType) -> FieldRef {
    match list {
        DataType::List(f) | DataType::LargeList(f) => Arc::clone(f),
        _ => Arc::new(Field::new("item", DataType::Null, true)),
    }
}

/// The list argument's field, when the arguments are a list and a comparator (`[list, lambda]`).
fn list_of<V, L>(fields: &[ValueOrLambda<V, L>]) -> Result<&V> {
    match fields {
        [ValueOrLambda::Value(list), ValueOrLambda::Lambda(_)] => Ok(list),
        _ => plan_err!("spark_sort_by takes a list and a comparator: spark_sort_by(l, (left, right) -> left - right)"),
    }
}

/// Each list's items in their sorted order, as positions in the flat `items` (`0..len`): `spans` are the lists taking
/// part, each as (its row, its first and its end position). A merge sort, width by width: each width's merges take a step
/// together, `compare` called once per step with the pairs of items at the merges' heads (their positions, and their
/// lists' rows), its answers (negative, zero or positive) read as the comparator's.
fn sorted_positions(spans: &[(u32, usize, usize)], len: usize, compare: &mut dyn FnMut(&[u32], &[u32], &[u32]) -> Result<Vec<i64>>) -> Result<Vec<u32>> {
    /// A merge of two adjacent runs of one list: `i` and `j` are the next left and right places in `order`, `k` the next
    /// place in the output, and `mid` and `hi` where the right run and the merge end.
    #[derive(Clone, Copy)]
    struct Merge {
        row: u32,
        i: usize,
        mid: usize,
        j: usize,
        hi: usize,
        k: usize,
    }
    let mut order: Vec<u32> = (0..len as u32).collect();
    let longest = spans.iter().map(|&(_, first, end)| end - first).max().unwrap_or(0);
    let mut width = 1;
    while width < longest {
        // (the output starts as the input, so a run with no partner stays where it is)
        let mut tmp = order.clone();
        let mut merges: Vec<Merge> = Vec::new();
        for &(row, first, end) in spans {
            let mut lo = first;
            while lo + width < end {
                let (mid, hi) = (lo + width, (lo + 2 * width).min(end));
                merges.push(Merge { row, i: lo, mid, j: mid, hi, k: lo });
                lo += 2 * width;
            }
        }
        // (the merges still comparing, each step one comparison of each: the lambda is called once for them all)
        let mut live: Vec<usize> = (0..merges.len()).collect();
        while !live.is_empty() {
            let lefts: Vec<u32> = live.iter().map(|&m| order[merges[m].i]).collect();
            let rights: Vec<u32> = live.iter().map(|&m| order[merges[m].j]).collect();
            let rows: Vec<u32> = live.iter().map(|&m| merges[m].row).collect();
            let answers = compare(&lefts, &rights, &rows)?;
            for (&m, &answer) in live.iter().zip(&answers) {
                let g = &mut merges[m];
                if answer <= 0 {
                    tmp[g.k] = order[g.i];
                    g.i += 1;
                } else {
                    tmp[g.k] = order[g.j];
                    g.j += 1;
                }
                g.k += 1;
            }
            live.retain(|&m| merges[m].i < merges[m].mid && merges[m].j < merges[m].hi);
        }
        // (a run used up: the rest of the other one is copied on, with no comparison)
        for g in &merges {
            let left = g.mid - g.i;
            tmp[g.k..g.k + left].copy_from_slice(&order[g.i..g.mid]);
            tmp[g.k + left..g.k + left + (g.hi - g.j)].copy_from_slice(&order[g.j..g.hi]);
        }
        order = tmp;
        width *= 2;
    }
    Ok(order)
}

impl HigherOrderUDFImpl for SortBy {
    fn name(&self) -> &str {
        "spark_sort_by"
    }

    fn aliases(&self) -> &[String] {
        &self.aliases
    }

    fn signature(&self) -> &HigherOrderSignature {
        &self.signature
    }

    fn coerce_value_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let list = match arg_types.first() {
            Some(DataType::FixedSizeList(f, _) | DataType::ListView(f)) => DataType::List(Arc::clone(f)),
            Some(DataType::LargeListView(f)) => DataType::LargeList(Arc::clone(f)),
            Some(DataType::Null) => DataType::new_list(DataType::Null, true),
            Some(t) => t.clone(),
            None => return plan_err!("spark_sort_by takes a list"),
        };
        list_type(&list)?;
        Ok(vec![list])
    }

    fn lambda_parameters(&self, _step: usize, fields: &[ValueOrLambda<FieldRef, Option<FieldRef>>]) -> Result<LambdaParametersProgress> {
        let item = item_of(&list_type(list_of(fields)?.data_type())?);
        let left = Arc::new(Field::new("left", item.data_type().clone(), true));
        let right = Arc::new(Field::new("right", item.data_type().clone(), true));
        Ok(LambdaParametersProgress::Complete(vec![vec![left, right]]))
    }

    fn return_field_from_args(&self, args: HigherOrderReturnFieldArgs) -> Result<FieldRef> {
        let list = list_type(list_of(args.arg_fields)?.data_type())?;
        if let ValueOrLambda::Lambda(answer) = &args.arg_fields[1] {
            if !(answer.data_type().is_numeric() || answer.data_type() == &DataType::Null) {
                return plan_err!("spark_sort_by's comparator answers a {}, not a number (a negative one for less, zero for equal, a positive one for greater)", answer.data_type());
            }
        }
        Ok(Arc::new(Field::new("", list, true)))
    }

    fn invoke_with_args(&self, args: HigherOrderFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let return_type = args.return_type().clone();
        let (list, lambda) = match args.args.as_slice() {
            [ValueOrLambda::Value(l), ValueOrLambda::Lambda(f)] => (l.to_array(n)?, f),
            _ => return exec_err!("spark_sort_by takes a list and a comparator: spark_sort_by(l, (left, right) -> left - right)"),
        };
        if list.data_type() == &DataType::Null {
            return Ok(ColumnarValue::Scalar(ScalarValue::try_new_null(&return_type)?));
        }
        // (each valid list's place in the flat items, as the lists' offsets give it: a NULL list is left as it is, unsorted)
        let (offsets, items): (Vec<usize>, ArrayRef) = match list.data_type() {
            DataType::List(_) => (list.as_list::<i32>().value_offsets().iter().map(|&o| o as usize).collect(), Arc::clone(list.as_list::<i32>().values())),
            DataType::LargeList(_) => (list.as_list::<i64>().value_offsets().iter().map(|&o| o as usize).collect(), Arc::clone(list.as_list::<i64>().values())),
            other => return exec_err!("spark_sort_by sorts a list, not a {other}"),
        };
        let spans: Vec<(u32, usize, usize)> = (0..list.len()).filter(|&r| list.is_valid(r)).map(|r| (r as u32, offsets[r], offsets[r + 1])).collect();
        let mut compare = |lefts: &[u32], rights: &[u32], rows: &[u32]| -> Result<Vec<i64>> {
            let (l, r) = (take(&items, &UInt32Array::from(lefts.to_vec()), None)?, take(&items, &UInt32Array::from(rights.to_vec()), None)?);
            let (left, right) = (Arc::clone(&l), Arc::clone(&r));
            let a = || -> Result<ArrayRef> { Ok(Arc::clone(&left)) };
            let b = || -> Result<ArrayRef> { Ok(Arc::clone(&right)) };
            let params: [&dyn Fn() -> Result<ArrayRef>; 2] = [&a, &b];
            let of_rows = UInt32Array::from(rows.to_vec());
            let answer = lambda.evaluate(&params, |captured| Ok(take_arrays(captured, &of_rows, None)?))?.into_array(lefts.len())?;
            let floats = cast(&answer, &DataType::Float64)?;
            let floats = floats.as_primitive::<Float64Type>();
            if let Some(p) = (0..floats.len()).find(|&p| floats.is_null(p)) {
                let (lv, rv) = (array_value_to_string(&l, p)?, array_value_to_string(&r, p)?);
                return exec_err!("[COMPARATOR_RETURNS_NULL] The comparator has returned a NULL for a comparison between {lv} and {rv}. It should return a positive integer for \"greater than\", 0 for \"equal\" and a negative integer for \"less than\".");
            }
            if let Some(p) = (0..floats.len()).find(|&p| floats.value(p).is_nan()) {
                let (lv, rv) = (array_value_to_string(&l, p)?, array_value_to_string(&r, p)?);
                return exec_err!("[COMPARATOR_RETURNS_NAN] The comparator has returned NaN for a comparison between {lv} and {rv}. It should return a positive number for \"greater than\", 0 for \"equal\" and a negative number for \"less than\".");
            }
            // (only its sign counts: a DOUBLE comparator's -0.3 is "less", which a cast to an integer made 0, "equal")
            Ok(floats.values().iter().map(|&x| if x > 0.0 { 1 } else if x < 0.0 { -1 } else { 0 }).collect())
        };
        let order = sorted_positions(&spans, items.len(), &mut compare)?;
        let values = take(&items, &UInt32Array::from(order), None)?;
        let answer: ArrayRef = match list.data_type() {
            DataType::List(f) => Arc::new(ListArray::try_new(Arc::clone(f), list.as_list::<i32>().offsets().clone(), values, list.nulls().cloned())?),
            DataType::LargeList(f) => Arc::new(LargeListArray::try_new(Arc::clone(f), list.as_list::<i64>().offsets().clone(), values, list.nulls().cloned())?),
            other => return exec_err!("spark_sort_by sorts a list, not a {other}"),
        };
        Ok(ColumnarValue::Array(answer))
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::Array;
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use std::sync::Arc;

    /// The first column's answers, one per row (`NULL` for a NULL), or the error the query gave.
    async fn column(ctx: &SessionContext, sql: &str) -> Result<Vec<String>, String> {
        let batches = crate::engine::sql(ctx, sql).await.map_err(|e| format!("{e:#}"))?.collect().await.map_err(|e| format!("{e:#}"))?;
        let mut out = Vec::new();
        for b in &batches {
            let c = b.column(0);
            for i in 0..c.len() {
                out.push(if c.is_null(i) { "NULL".to_string() } else { array_value_to_string(c, i).map_err(|e| e.to_string())? });
            }
        }
        Ok(out)
    }

    /// A list sorts by the comparator's answers: ascending, descending, stably (equal keys keep their order), a NULL list
    /// NULL, an empty one empty, NULL elements passed to the comparator as they are, and lists of different lengths sorted
    /// side by side in one batch. A long list (10,000 items) sorts too.
    #[tokio::test]
    async fn a_list_sorts_by_the_comparators_answers() {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        for (sql, want) in [
            ("SELECT spark_sort_by(make_array(3, 1, 2), (l, r) -> l - r)", vec!["[1, 2, 3]"]),
            ("SELECT spark_sort_by(make_array(3, 1, 2), (l, r) -> r - l)", vec!["[3, 2, 1]"]),
            ("SELECT spark_sort_by(make_array('bb', 'a', 'cc', 'd'), (l, r) -> length(l) - length(r))", vec!["[a, d, bb, cc]"]),
            ("SELECT spark_sort_by(CAST(NULL AS BIGINT[]), (l, r) -> l - r)", vec!["NULL"]),
            ("SELECT spark_sort_by(CAST([] AS BIGINT[]), (l, r) -> l - r)", vec!["[]"]),
            ("SELECT spark_sort_by(make_array(3, NULL, 1), (l, r) -> CASE WHEN l IS NULL THEN -1 WHEN r IS NULL THEN 1 ELSE l - r END)", vec!["[, 1, 3]"]),
            (
                "SELECT spark_sort_by(a, (l, r) -> r - l) FROM (VALUES ([1, 3, 2]), (CAST(NULL AS BIGINT[])), ([5]), (CAST([] AS BIGINT[])), ([4, 9, 0, 7, 1])) AS t(a)",
                vec!["[3, 2, 1]", "NULL", "[5]", "[]", "[9, 7, 4, 1, 0]"],
            ),
        ] {
            assert_eq!(column(&ctx, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}")), want, "{sql}");
        }
        let long = (0..10000).rev().map(|i| i.to_string()).collect::<Vec<_>>().join(", ");
        let sql = "SELECT array_to_string(spark_sort_by(range(0, 10000), (l, r) -> r - l), ', ')";
        let got = column(&ctx, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(got, vec![long]);
    }

    /// A comparator answering NULL is an error, in Spark's words, naming the two elements it was comparing.
    #[tokio::test]
    async fn a_comparator_that_answers_null_is_an_error() {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let err = column(&ctx, "SELECT spark_sort_by(make_array(1, 2), (l, r) -> CAST(NULL AS INT))").await.unwrap_err();
        assert!(err.contains("[COMPARATOR_RETURNS_NULL] The comparator has returned a NULL for a comparison between 1 and 2."), "{err}");
    }

    /// A comparator's answer is read by its sign alone, so a fraction (0.5 - 0.2 is positive, 0.2 - 0.5 negative) sorts
    /// as it should, and a DECIMAL answer sorts too.
    #[tokio::test]
    async fn a_comparator_answering_a_fraction_sorts_by_its_sign() {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        for (sql, want) in [
            ("SELECT spark_sort_by(make_array(0.5, 0.2, 0.9), (l, r) -> l - r)", vec!["[0.2, 0.5, 0.9]"]),
            ("SELECT spark_sort_by(make_array(0.5, 0.2, 0.9), (l, r) -> r - l)", vec!["[0.9, 0.5, 0.2]"]),
            ("SELECT spark_sort_by(make_array(3, 1, 2), (l, r) -> CAST(l - r AS DECIMAL(10, 2)) / 10)", vec!["[1, 2, 3]"]),
        ] {
            assert_eq!(column(&ctx, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}")), want, "{sql}");
        }
    }

    /// A comparator whose answer is not a number (a boolean, a string) is refused at planning, before any list is sorted.
    #[tokio::test]
    async fn a_comparator_that_answers_no_number_is_refused() {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        for sql in ["SELECT spark_sort_by(make_array(1, 2), (l, r) -> l < r)", "SELECT spark_sort_by(make_array(1, 2), (l, r) -> 'x')"] {
            let err = column(&ctx, sql).await.unwrap_err();
            assert!(err.contains("not a number"), "{sql}: {err}");
        }
    }
}
