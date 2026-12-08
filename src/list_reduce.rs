//! DuckDB's `list_reduce(l, (acc, x) -> …)`, also `array_reduce` and `reduce`: a list folded into one value, the lambda
//! called with what the items before made of themselves (`acc`) and the next item (`x`), and the item's position from 1
//! as a third parameter when the lambda names one (`(acc, x, i) -> …`). A value after the lambda is where the fold
//! starts (`list_reduce(l, (acc, x) -> acc + x, 0)`); without one it starts at the first item, and an empty list has no
//! answer (22023). A NULL list's answer is NULL.
//!
//! The accumulator is of the items' type, or of the type the items and the starting value share, and each call's
//! answer is cast to it, as DuckDB casts it to its common type: one type whatever the lambda answers, so the lambda is
//! planned once. A lambda whose answer can't be cast to it is refused when planned (DuckDB's "no common super type").
//!
//! Spark's `aggregate` (and `reduce`) is `spark_fold`, the same fold whose accumulator is of the starting value's type,
//! whatever the items' (a struct of a count and a sum over DOUBLEs), as Spark's is (`sparksql::rules`).
//!
//! It runs a call of the lambda per position, over every list that still has an item there: the rows taking part
//! shrink as their lists end, so a batch costs one call per item of its longest list, each over the lists that long.
use datafusion::arrow::array::{new_null_array, Array, ArrayRef, AsArray, Int64Array, UInt32Array};
use datafusion::arrow::compute::{can_cast_types, cast, interleave, take, take_arrays};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{exec_err, plan_err, Result, ScalarValue};
use datafusion::logical_expr::type_coercion::binary::type_union_resolution;
use datafusion::logical_expr::{
    ColumnarValue, HigherOrderFunctionArgs, HigherOrderReturnFieldArgs, HigherOrderSignature, HigherOrderUDF, HigherOrderUDFImpl, LambdaParametersProgress, ValueOrLambda, Volatility,
};
use std::sync::Arc;

/// Registers `list_reduce` (and its other names) in a session (`dialect_fns::register`).
pub fn register(ctx: &datafusion::prelude::SessionContext) {
    let reduce = Reduce { signature: HigherOrderSignature::user_defined(Volatility::Immutable), aliases: vec!["array_reduce".into(), "reduce".into()], spark: false };
    ctx.register_higher_order_function(Arc::new(HigherOrderUDF::new_from_impl(reduce)));
    let fold = Reduce { signature: HigherOrderSignature::user_defined(Volatility::Immutable), aliases: vec![], spark: true };
    ctx.register_higher_order_function(Arc::new(HigherOrderUDF::new_from_impl(fold)));
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Reduce {
    signature: HigherOrderSignature,
    aliases: Vec<String>,
    /// Spark's fold (`spark_fold`): the accumulator is of the starting value's type.
    spark: bool,
}

/// The list's item, and the accumulator's type: the item's, or the type the item and the starting value share (Spark's:
/// the starting value's).
fn types(list: &DataType, start: Option<&DataType>, spark: bool) -> Result<(FieldRef, DataType)> {
    let item = match list {
        DataType::List(f) | DataType::LargeList(f) => Arc::clone(f),
        DataType::Null => Arc::new(Field::new_list_field(DataType::Null, true)),
        other => return plan_err!("list_reduce folds a list, not a {other}"),
    };
    let acc = match start {
        None | Some(DataType::Null) => item.data_type().clone(),
        Some(t) if spark || item.data_type() == &DataType::Null => t.clone(),
        Some(t) => match type_union_resolution(&[item.data_type().clone(), t.clone()]) {
            Some(acc) => acc,
            None => return plan_err!("list_reduce starts from a {t}, which its list's items ({}) can't share a type with", item.data_type()),
        },
    };
    Ok((item, acc))
}

/// The list's type and the starting value's, of the values among `fields`; and whether the lambda is second.
fn values<V, L>(fields: &[ValueOrLambda<V, L>]) -> Result<(&V, Option<&V>)> {
    match fields {
        [ValueOrLambda::Value(list), ValueOrLambda::Lambda(_)] => Ok((list, None)),
        [ValueOrLambda::Value(list), ValueOrLambda::Lambda(_), ValueOrLambda::Value(start)] => Ok((list, Some(start))),
        _ => plan_err!("list_reduce takes a list, a lambda and a value to start from if any: list_reduce(l, (acc, x) -> acc + x[, 0])"),
    }
}

impl HigherOrderUDFImpl for Reduce {
    fn name(&self) -> &str {
        if self.spark { "spark_fold" } else { "list_reduce" }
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
            None => return plan_err!("list_reduce takes a list"),
        };
        let (_, acc) = types(&list, arg_types.get(1), self.spark)?;
        Ok(if arg_types.len() > 1 { vec![list, acc] } else { vec![list] })
    }

    fn lambda_parameters(&self, _step: usize, fields: &[ValueOrLambda<FieldRef, Option<FieldRef>>]) -> Result<LambdaParametersProgress> {
        let (list, start) = values(fields)?;
        let (item, acc) = types(list.data_type(), start.map(|s| s.data_type()), self.spark)?;
        Ok(LambdaParametersProgress::Complete(vec![vec![Arc::new(Field::new("acc", acc, true)), item, Arc::new(Field::new("i", DataType::Int64, false))]]))
    }

    fn return_field_from_args(&self, args: HigherOrderReturnFieldArgs) -> Result<FieldRef> {
        let (list, start) = values(args.arg_fields)?;
        let (_, acc) = types(list.data_type(), start.map(|s| s.data_type()), self.spark)?;
        if let ValueOrLambda::Lambda(answer) = &args.arg_fields[1] {
            if !can_cast_types(answer.data_type(), &acc) {
                return plan_err!("list_reduce's lambda answers a {}, which its accumulator ({acc}, its list's items' type) can't hold", answer.data_type());
            }
        }
        Ok(Arc::new(Field::new("", acc, true)))
    }

    fn invoke_with_args(&self, args: HigherOrderFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let acc_type = args.return_type().clone();
        let (list, lambda, start) = match args.args.as_slice() {
            [ValueOrLambda::Value(l), ValueOrLambda::Lambda(f)] => (l.to_array(n)?, f, None),
            [ValueOrLambda::Value(l), ValueOrLambda::Lambda(f), ValueOrLambda::Value(s)] => (l.to_array(n)?, f, Some(cast(&s.to_array(n)?, &acc_type)?)),
            _ => return exec_err!("list_reduce takes a list, a lambda and a value to start from if any"),
        };
        let (offsets, items): (Vec<usize>, ArrayRef) = match list.data_type() {
            DataType::List(_) => (list.as_list::<i32>().value_offsets().iter().map(|&o| o as usize).collect(), Arc::clone(list.as_list::<i32>().values())),
            DataType::LargeList(_) => (list.as_list::<i64>().value_offsets().iter().map(|&o| o as usize).collect(), Arc::clone(list.as_list::<i64>().values())),
            DataType::Null => return Ok(ColumnarValue::Scalar(ScalarValue::try_new_null(&acc_type)?)),
            other => return exec_err!("list_reduce folds a list, not a {other}"),
        };
        // (the lists taking part, by row: each one's next item, its first, and its end, at their places in `items`)
        let (mut rows, mut next, mut firsts, mut ends) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for r in (0..n).filter(|&r| list.is_valid(r)) {
            let (first, end) = (offsets[r], offsets[r + 1]);
            if start.is_none() && first == end {
                let e = crate::codes::coded("22023", "list_reduce of an empty list has no answer: give it a value to start from, list_reduce(l, (acc, x) -> acc + x, 0)");
                return Err(crate::codes::for_datafusion(e));
            }
            rows.push(r as u32);
            next.push(if start.is_some() { first } else { first + 1 });
            firsts.push(first);
            ends.push(end);
        }
        let mut acc = match &start {
            Some(s) => take(s, &UInt32Array::from(rows.clone()), None)?,
            None => cast(&take(&items, &UInt32Array::from(firsts.iter().map(|&f| f as u32).collect::<Vec<_>>()), None)?, &acc_type)?,
        };
        // (each row's answer: at a place in one of `done`, the first a NULL for the NULL lists)
        let mut done: Vec<ArrayRef> = vec![new_null_array(&acc_type, 1)];
        let mut placed = vec![(0, 0); n];
        loop {
            let going: Vec<usize> = (0..rows.len()).filter(|&p| next[p] < ends[p]).collect();
            if going.len() < rows.len() {
                for p in (0..rows.len()).filter(|&p| next[p] >= ends[p]) {
                    placed[rows[p] as usize] = (done.len(), p);
                }
                done.push(Arc::clone(&acc));
            }
            if going.is_empty() {
                break;
            }
            let keep = UInt32Array::from(going.iter().map(|&p| p as u32).collect::<Vec<_>>());
            let acc_now = take(&acc, &keep, None)?;
            let item = take(&items, &UInt32Array::from(going.iter().map(|&p| next[p] as u32).collect::<Vec<_>>()), None)?;
            let at: ArrayRef = Arc::new(Int64Array::from(going.iter().map(|&p| (next[p] - firsts[p] + 1) as i64).collect::<Vec<_>>()));
            let of_rows = UInt32Array::from(going.iter().map(|&p| rows[p]).collect::<Vec<_>>());
            let a = || -> Result<ArrayRef> { Ok(Arc::clone(&acc_now)) };
            let x = || -> Result<ArrayRef> { Ok(Arc::clone(&item)) };
            let i = || -> Result<ArrayRef> { Ok(Arc::clone(&at)) };
            let params: [&dyn Fn() -> Result<ArrayRef>; 3] = [&a, &x, &i];
            let answer = lambda.evaluate(&params, |captured| Ok(take_arrays(captured, &of_rows, None)?))?.into_array(going.len())?;
            // (Spark's accumulator keeps the start's type: an answer that won't go into it is refused, never a quiet NULL)
            acc = if self.spark { crate::casts::into(&answer, &acc_type)? } else { cast(&answer, &acc_type)? };
            rows = going.iter().map(|&p| rows[p]).collect();
            next = going.iter().map(|&p| next[p] + 1).collect();
            firsts = going.iter().map(|&p| firsts[p]).collect();
            ends = going.iter().map(|&p| ends[p]).collect();
        }
        let done: Vec<&dyn Array> = done.iter().map(|a| a.as_ref()).collect();
        Ok(ColumnarValue::Array(interleave(&done, &placed)?))
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::SessionConfig;
    use std::sync::Arc;

    /// A list folds as DuckDB folds it: from its first item or from a value given, the item's position as a third
    /// parameter, a NULL item making the answer NULL, a NULL list NULL, an empty one refused without a start; a column
    /// read in the lambda is the row's own, and lists of different lengths fold side by side.
    #[tokio::test]
    async fn a_list_folds_into_one_value() {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        for (sql, answers) in [
            ("SELECT list_reduce([1, 2, 3], (a, b) -> a + b)", vec!["6"]),
            ("SELECT list_reduce([1, 2, 3], (a, b, i) -> a + b * i)", vec!["14"]),
            ("SELECT list_reduce([1, 2, 3], (a, b) -> a + b, 10)", vec!["16"]),
            ("SELECT array_reduce([1, 2, 3], (a, b, i) -> a + i, 10)", vec!["16"]),
            ("SELECT reduce(['a', 'b', 'c'], (a, b) -> a || b)", vec!["abc"]),
            ("SELECT list_reduce([1, NULL, 3], (a, b) -> a + b)", vec!["NULL"]),
            ("SELECT list_reduce(CAST(NULL AS BIGINT[]), (a, b) -> a + b)", vec!["NULL"]),
            ("SELECT list_reduce(CAST([] AS BIGINT[]), (a, b) -> a + b, 5)", vec!["5"]),
            ("SELECT list_reduce([7], (a, b) -> a + b)", vec!["7"]),
            // (Spark's: the accumulator of the start's type, here a struct over DOUBLE items)
            ("SELECT spark_fold([20.0, 4.0], (a, x) -> named_struct('c', a['c'] + 1, 's', a['s'] + x), named_struct('c', 0, 's', CAST(0 AS DOUBLE)))['s']", vec!["24.0"]),
            ("SELECT list_reduce([[1], [2, 3]], (a, b) -> array_concat(a, b))", vec!["[1, 2, 3]"]),
            (
                "SELECT list_reduce(l, (a, b) -> a * k + b) FROM (VALUES ([1, 2, 3], 10), (NULL, 1), ([4], 2), ([5, 6], 2)) v(l, k)",
                vec!["123", "NULL", "4", "16"],
            ),
        ] {
            let batches = crate::engine::sql(&ctx, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}")).collect().await.unwrap_or_else(|e| panic!("{sql}: {e}"));
            let c = batches[0].column(0);
            let got: Vec<String> = (0..c.len()).map(|i| if c.is_null(i) { "NULL".into() } else { array_value_to_string(c, i).unwrap() }).collect();
            assert_eq!(got, answers, "{sql}");
        }
        for (sql, said) in [
            ("SELECT list_reduce(CAST([] AS BIGINT[]), (a, b) -> a + b)", "an empty list has no answer"),
            ("SELECT list_reduce([1, 2], (a, b) -> named_struct('x', a))", "can't hold"),
            // (Spark's accumulator keeps the start's type: an answer past it is refused, not a quiet NULL)
            ("SELECT spark_fold([CAST(40000 AS BIGINT)], (a, x) -> a + x, CAST(0 AS SMALLINT))", "smallint out of range"),
        ] {
            let err = match crate::engine::sql(&ctx, sql).await {
                Err(e) => format!("{e:#}"),
                Ok(df) => df.collect().await.map(|_| ()).expect_err(sql).to_string(),
            };
            assert!(err.contains(said), "{sql}: {err}");
        }
    }
}
