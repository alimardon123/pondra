//! A long `CASE WHEN id = 1 THEN 'a' WHEN id = 2 THEN 'b' … END`, how Django's `bulk_update` and many programs write many rows' new
//! values in one UPDATE, as one lookup: `pondra_case_of(id, keys, values)`, its keys and its values a constant list each. Every
//! rule after it then reads one call, not two expressions a branch, which took a third of such a statement.
//!
//! Only where nothing else could tell: one whole-number column compared with whole numbers, each result a value of one type, and an
//! ELSE, if any, that is a column or a value (every row's is worked out). The first branch of a key is the one taken, a NULL key none.

use crate::optimize::{any_expr, expr_up, named_exprs, plans_told, Looks};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, UInt32Array};
use datafusion::arrow::compute::{cast, kernels::zip::zip, take};
use datafusion::arrow::datatypes::{DataType, Int64Type};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult};
use datafusion::common::utils::SingleRowListArrayBuilder;
use datafusion::common::{exec_err, DFSchema, ExprSchema, Result, ScalarValue};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{BinaryExpr, Case, ColumnarValue, Expr, ExprSchemable, LogicalPlan, Operator, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::optimizer::analyzer::AnalyzerRule;
use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

/// The most branches a CASE has that stays one: DataFusion works a short one out by its own means.
const FEW: usize = 32;

/// The analyzer rule, just after the last that types a CASE's column (`mixed::Mixed`): the others then have one call to read.
#[derive(Debug)]
pub(crate) struct LongCases;

impl Looks for LongCases {
    fn looks_in(&self, e: &Expr, _: &ConfigOptions) -> bool { matches!(e, Expr::Case(c) if c.when_then_expr.len() > FEW) }
}

impl AnalyzerRule for LongCases {
    fn name(&self) -> &str { "pondra_long_cases" }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        plans_told(plan, &mut |step| {
            if !any_expr(&step, &mut |e| self.looks_in(e, config)) {
                return Ok(Transformed::no(step));
            }
            let schema = merge_schema(&step.inputs());
            named_exprs(step, &mut |e| {
                expr_up(e, &mut |e| match &e {
                    Expr::Case(c) if c.when_then_expr.len() > FEW => Ok(looked_up(c, &schema)?.map_or_else(|| Transformed::no(e), Transformed::yes)),
                    _ => Ok(Transformed::no(e)),
                })
            })
        })
        .data()
    }
}

/// `c` as the call; None where it is no such CASE.
fn looked_up(c: &Case, schema: &DFSchema) -> Result<Option<Expr>> {
    let mut of = c.expr.as_deref();
    let (mut keys, mut values) = (vec![], vec![]);
    for (when, then) in &c.when_then_expr {
        let key = match (&c.expr, when.as_ref()) {
            (Some(_), key) => key,
            (None, Expr::BinaryExpr(BinaryExpr { left, op: Operator::Eq, right })) => {
                let (x, key) = if matches!(**left, Expr::Column(_)) { (left, right) } else { (right, left) };
                if *of.get_or_insert(x) != &**x {
                    return Ok(None);
                }
                key
            }
            _ => return Ok(None),
        };
        let (Expr::Literal(key, _), Some(value)) = (key, value(then)) else { return Ok(None) };
        if !(key.data_type().is_integer() || key.data_type().is_null()) {
            return Ok(None);
        }
        let Ok(key) = key.cast_to(&DataType::Int64) else { return Ok(None) }; // (past a BIGINT)
        keys.push(key);
        values.push(value);
    }
    let Some(of @ Expr::Column(_)) = of else { return Ok(None) };
    let otherwise = c.else_expr.as_deref().filter(|e| !matches!(e, Expr::Literal(v, _) if v.is_null()));
    let column = match otherwise {
        Some(Expr::Column(c)) => Some(c),
        Some(Expr::Cast(cast)) => match &*cast.expr {
            Expr::Column(c) if widens(schema.data_type(c)?, cast.field.data_type()) => Some(c),
            _ => None,
        },
        _ => None,
    };
    // (a json's, a uuid's or an enum's column gives its type to the texts beside it, which is the CASE's to say)
    let of_a_type = column.is_some_and(|c| schema.field_from_column(c).is_ok_and(|f| !f.metadata().is_empty()));
    if !of.get_type(schema)?.is_integer() || of_a_type || !(column.is_some() || otherwise.is_none_or(|e| value(e).is_some())) {
        return Ok(None);
    }
    // (whole numbers of two widths are the wider's and texts of two forms a view's, as a CASE's are; no two other types here)
    let mut types: Vec<_> = values.iter().map(|v| v.data_type()).filter(|t| !t.is_null()).collect();
    types.extend(otherwise.map(|e| e.get_type(schema)).transpose()?);
    let Some(first) = types.first().cloned() else { return Ok(None) };
    let to = match types.iter().all(|t| *t == first) {
        true => first,
        false if types.iter().all(DataType::is_signed_integer) => DataType::Int64,
        false if types.iter().all(DataType::is_string) => DataType::Utf8View,
        false => return Ok(None),
    };
    let values = values.into_iter().map(|v| v.cast_to(&to)).collect::<Result<Vec<_>>>()?;
    let list = |items: Vec<ScalarValue>| -> Result<Expr> { Ok(Expr::Literal(SingleRowListArrayBuilder::new(ScalarValue::iter_to_array(items)?).build_list_scalar(), None)) };
    let mut args = vec![of.clone(), list(keys)?, list(values)?];
    args.extend(otherwise.map(|e| e.clone().cast_to(&to, schema)).transpose()?);
    Ok(Some(Expr::ScalarFunction(ScalarFunction::new_udf(CASE_OF.clone(), args))))
}

/// The value that `e` is, through the cast that gives a CASE's whole numbers or its texts one type (`mixed::Mixed`).
fn value(e: &Expr) -> Option<ScalarValue> {
    match e {
        Expr::Literal(v, None) => Some(v.clone()),
        Expr::Cast(c) if c.field.metadata().is_empty() => value(&c.expr).filter(|v| v.data_type().is_null() || widens(&v.data_type(), c.field.data_type()))?.cast_to(c.field.data_type()).ok(),
        _ => None,
    }
}

/// Whether every value of `from` is one of `to`, as it stands: a cast between them fails on none.
fn widens(from: &DataType, to: &DataType) -> bool { (from.is_string() && to.is_string()) || (from.is_signed_integer() && *to == DataType::Int64) }

static CASE_OF: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| Arc::new(CaseOf(Signature::variadic_any(Volatility::Immutable)).into()));

/// `pondra_case_of(x, keys, values[, otherwise])`: the value at the place of the first key that is `x`; else `otherwise`, or NULL.
#[derive(Debug, PartialEq, Eq, Hash)]
struct CaseOf(Signature);

impl ScalarUDFImpl for CaseOf {
    fn name(&self) -> &str { "pondra_case_of" }
    fn signature(&self) -> &Signature { &self.0 }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        match types {
            [x, _, DataType::List(item), ..] if x.is_integer() => Ok(item.data_type().clone()),
            _ => exec_err!("pondra_case_of takes a whole number and two lists"),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let items = |i: usize| match &args.args[i] {
            ColumnarValue::Scalar(ScalarValue::List(l)) => Ok(l.value(0)),
            _ => exec_err!("pondra_case_of takes constant lists"),
        };
        let (keys, values) = (items(1)?, items(2)?);
        let mut places = HashMap::with_capacity(keys.len());
        for (place, key) in keys.as_primitive::<Int64Type>().iter().enumerate() {
            if let Some(key) = key {
                places.entry(key).or_insert(place as u32);
            }
        }
        let x = cast(&args.args[0].to_array(args.number_rows)?, &DataType::Int64)?;
        let found: UInt32Array = x.as_primitive::<Int64Type>().iter().map(|x| places.get(&x?).copied()).collect();
        let taken: ArrayRef = take(&values, &found, None)?;
        Ok(ColumnarValue::Array(match args.args.get(3) {
            Some(otherwise) => zip(&BooleanArray::from_iter(found.iter().map(|p| Some(p.is_some()))), &taken, &otherwise.to_array(args.number_rows)?)?,
            None => taken,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each CASE of 40 branches answers as the same CASE of the first few that it can match does, and says it is a lookup or not.
    #[tokio::test]
    async fn a_long_case_is_a_lookup_and_answers_the_same() {
        let ctx = crate::engine::session(datafusion::prelude::SessionConfig::new(), Default::default());
        ctx.sql("CREATE TABLE t AS SELECT * FROM (VALUES (1::int, 10::int, 'one'), (2, 20, 'two'), (39, 30, NULL), (77, 40, 'none'), (NULL, 50, 'null')) AS v (id, n, s)").await.unwrap().collect().await.unwrap();
        let far = |branch: &dyn Fn(usize) -> String| (100..140).map(|i| branch(i)).collect::<Vec<_>>().join(" ");
        for (head, near, last, lookup) in [
            ("CASE", "WHEN id = 1 THEN 5 WHEN 39 = id THEN -6 WHEN id = 1 THEN 7", "END", true),
            ("CASE id", "WHEN 1 THEN 5 WHEN NULL THEN 9 WHEN 39 THEN NULL", "ELSE NULL END", true),
            ("CASE", "WHEN (id = 1) THEN 5 WHEN (t.id = 39) THEN NULL", "ELSE n END", true),
            ("CASE", "WHEN id = 2 THEN 5", "ELSE 0 END", true),
            ("CASE", "WHEN id = 2 THEN 5", "ELSE n + 1 END", false),
            ("CASE", "WHEN id = 2 THEN 5 WHEN n = 10 THEN 6", "END", false),
            ("CASE", "WHEN id = 2 THEN 5 WHEN id > 1 THEN 6", "END", false),
            ("CASE", "WHEN id = 2 THEN 5 WHEN id = 1 THEN 1.5", "END", false),
            ("CASE", "WHEN id = 2 THEN 5 WHEN id = 99999999999999999999 THEN 6", "END", false),
        ] {
            let sql = |more: &str| format!("SELECT id, {head} {near} {more} {last} AS v FROM t ORDER BY n");
            let long = sql(&far(&|i| if head == "CASE" { format!("WHEN id = {i} THEN {i}") } else { format!("WHEN {i} THEN {i}") }));
            answers_alike(&ctx, &sql(""), &long, lookup).await;
        }
        let texts = far(&|i| format!("WHEN id = {i} THEN 'a{i}'"));
        for (sql, lookup) in [
            ("SELECT CASE WHEN id = 2 THEN 'x' @ ELSE s END FROM t ORDER BY n", true),
            ("SELECT CASE WHEN id = 2 THEN 'x' @ ELSE arrow_cast(s, 'Utf8View') END FROM (SELECT id, n, arrow_cast(s, 'Utf8View') AS s FROM t) AS t ORDER BY n", false),
            ("SELECT CASE WHEN id = 2 THEN 'x' @ ELSE v END FROM (SELECT id, n, arrow_cast(s, 'Utf8View') AS v FROM t) AS t ORDER BY n", true),
            // (one that a cast refuses where no branch is taken alone)
            ("SELECT CASE WHEN id = 2 THEN 'x' @ ELSE v::text END FROM (SELECT id, n, s AS v FROM t) AS t ORDER BY n", true),
            ("SELECT CASE WHEN id = 2 THEN 'x' @ ELSE upper(s) END FROM t ORDER BY n", false),
            // (a column that unites two types is no whole number's)
            ("SELECT CASE WHEN id = 2 THEN 'x' WHEN id = 1 THEN 'y' @ END FROM (SELECT id, n FROM t UNION ALL SELECT 1.5, 60) AS t ORDER BY n", false),
        ] {
            answers_alike(&ctx, &sql.replace('@', ""), &sql.replace('@', &texts), lookup).await;
        }
    }

    async fn answers_alike(ctx: &datafusion::prelude::SessionContext, short: &str, long: &str, lookup: bool) {
        let plan = crate::engine::sql(ctx, long).await.unwrap().into_optimized_plan().unwrap().to_string();
        assert_eq!(plan.contains("pondra_case_of("), lookup, "{short}: {plan}");
        let mut answers = vec![];
        for sql in [short, long] {
            let rows = crate::engine::sql(ctx, sql).await.unwrap().collect().await.unwrap();
            let table = datafusion::arrow::util::pretty::pretty_format_batches(&rows).unwrap().to_string();
            answers.push((rows[0].schema().fields().iter().map(|f| f.data_type().clone()).collect::<Vec<_>>(), table.lines().skip(3).filter(|l| !l.starts_with('+')).map(String::from).collect::<Vec<_>>()));
        }
        assert_eq!(answers[0].0, answers[1].0, "{short}");
        assert_eq!(answers[0].1.iter().map(|l| l.replace(' ', "")).collect::<Vec<_>>(), answers[1].1.iter().map(|l| l.replace(' ', "")).collect::<Vec<_>>(), "{short}");
    }
}
