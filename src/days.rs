//! A DATE minus a DATE is a whole number of days, a BIGINT, as in Postgres and DuckDB. DataFusion's `-` answers so too, but its
//! interval arithmetic, by which a filter's rows are counted beforehand (`FilterExec`), takes it for seconds apart, so `WHERE
//! shipped - ordered > 5` was refused (XX000, "Only intervals with the same data type are comparable").
//!
//! `Apart`, an analyzer rule after type coercion, puts `pondra_days(a, b)` for each such `a - b`. A filter that compares it with a
//! constant is one of the column itself where one side is a constant too (`preimage`): `day - DATE '2024-01-01' >= 5` is `day >= DATE
//! '2024-01-06'`, which skips files, and so is `current_date - day < 30`, whose column the rule puts first (`turned`).
use datafusion::arrow::array::{AsArray, Int64Array};
use datafusion::arrow::compute::binary;
use datafusion::arrow::datatypes::{DataType, Date32Type, Field, FieldRef};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult};
use datafusion::common::{exec_err, DFSchema, Result, ScalarValue};
use datafusion::logical_expr::interval_arithmetic::Interval;
use datafusion::logical_expr::preimage::PreimageResult;
use datafusion::logical_expr::simplify::SimplifyContext;
use datafusion::logical_expr::{cast, BinaryExpr, ColumnarValue, Expr, ExprSchemable, LogicalPlan, Operator, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::optimizer::analyzer::AnalyzerRule;
use crate::optimize::Looks;
use std::sync::{Arc, LazyLock};

/// The name of the difference's function (EXPLAIN shows it, and the cost rule counts it as the `-` it replaces).
pub(crate) const NAME: &str = "pondra_days";

/// `pondra_days(a, b)`: the days from b to a. Not registered in any session, as `pondra_divide` isn't.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Days(Signature);

static DAYS: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| Arc::new(ScalarUDF::new_from_impl(Days(Signature::exact(vec![DataType::Date32; 2], Volatility::Immutable)))));

impl ScalarUDFImpl for Days {
    fn name(&self) -> &str { NAME }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::Int64) }
    /// NULL where a date is, and nowhere else: as the operator says.
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> { Ok(Arc::new(Field::new(NAME, DataType::Int64, args.arg_fields.iter().any(|f| f.is_nullable())))) }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        use ColumnarValue::{Array, Scalar};
        use ScalarValue::Date32;
        let apart = |a: i32, b: i32| i64::from(a) - i64::from(b);
        let days: Int64Array = match &args.args[..] {
            [Scalar(Date32(None)), _] | [_, Scalar(Date32(None))] => return Ok(Scalar(ScalarValue::Int64(None))),
            [Scalar(Date32(Some(a))), Scalar(Date32(Some(b)))] => return Ok(Scalar(ScalarValue::Int64(Some(apart(*a, *b))))),
            [Array(a), Scalar(Date32(Some(b)))] => a.as_primitive::<Date32Type>().unary(|a| apart(a, *b)),
            [Scalar(Date32(Some(a))), Array(b)] => b.as_primitive::<Date32Type>().unary(|b| apart(*a, b)),
            [Array(a), Array(b)] => binary(a.as_primitive::<Date32Type>(), b.as_primitive::<Date32Type>(), apart)?,
            other => return exec_err!("{NAME} takes two dates, not {:?}", other.iter().map(ColumnarValue::data_type).collect::<Vec<_>>()),
        };
        Ok(Array(Arc::new(days)))
    }

    /// The one date that is `to` days after a constant: up to, not with, the next.
    fn preimage(&self, args: &[Expr], to: &Expr, _: &SimplifyContext) -> Result<PreimageResult> {
        let ([day, Expr::Literal(ScalarValue::Date32(Some(from)), _)], Expr::Literal(ScalarValue::Int64(Some(days)), _)) = (args, to) else { return Ok(PreimageResult::None) };
        let at = |days: Option<i64>| i32::try_from(i64::from(*from).checked_add(days?)?).ok();
        Ok(match (at(Some(*days)), at(days.checked_add(1))) {
            (Some(first), Some(next)) => PreimageResult::Range { expr: day.clone(), interval: Box::new(Interval::try_new(ScalarValue::Date32(Some(first)), ScalarValue::Date32(Some(next)))?) },
            _ => PreimageResult::None,
        })
    }
}

/// The module's rule.
#[derive(Debug)]
pub struct Apart;

impl Looks for Apart {
    fn looks_in(&self, e: &Expr, _: &ConfigOptions) -> bool { matches!(e, Expr::BinaryExpr(b) if b.op == Operator::Minus) }
}

impl AnalyzerRule for Apart {
    fn name(&self) -> &str { "pondra_days_apart" }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        crate::optimize::plans_told(plan, &mut |plan| {
            if !crate::optimize::wants(self, &plan, config) {
                return Ok(Transformed::no(plan));
            }
            let schema = crate::casts::plan_schema(&plan)?;
            crate::optimize::named_exprs(plan, &mut |e| crate::optimize::expr_up(e, &mut |e| Ok(told(e, &schema))))
        })
        .data()
    }
}

fn told(e: Expr, schema: &DFSchema) -> Transformed<Expr> {
    let Expr::BinaryExpr(mut b) = e else { return Transformed::no(e) };
    if b.op != Operator::Minus {
        let any = turned(&mut b);
        return Transformed::new_transformed(Expr::BinaryExpr(b), any);
    }
    match (b.left.get_type(schema), b.right.get_type(schema)) {
        (Ok(a @ (DataType::Date32 | DataType::Date64)), Ok(z)) if a == z => {
            let day = |e: Box<Expr>| if a == DataType::Date64 { cast(*e, DataType::Date32) } else { *e };
            Transformed::yes(DAYS.call(vec![day(b.left), day(b.right)]))
        }
        _ => Transformed::no(Expr::BinaryExpr(b)),
    }
}

/// `current_date - day < 30` as `day - current_date > -30`: the column first, as `preimage` reads it. Whether it was turned.
fn turned(b: &mut BinaryExpr) -> bool {
    use Operator::*;
    let (Eq | NotEq | Lt | LtEq | Gt | GtEq, Some(op)) = (b.op, b.op.swap()) else { return false };
    let ((Expr::ScalarFunction(f), Expr::Literal(ScalarValue::Int64(Some(n)), _)) | (Expr::Literal(ScalarValue::Int64(Some(n)), _), Expr::ScalarFunction(f))) = (&mut *b.left, &mut *b.right) else { return false };
    let (NAME, [from, day], Some(less)) = (f.func.name(), &mut f.args[..], n.checked_neg()) else { return false };
    if from.any_column_refs() || !day.any_column_refs() {
        return false;
    }
    std::mem::swap(from, day);
    (*n, b.op) = (less, op);
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::util::pretty::pretty_format_batches;

    async fn ran(sql: &str) -> (String, String) {
        let ctx = crate::engine::session(datafusion::prelude::SessionConfig::new(), Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default()));
        let frame = ctx.sql(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        let plan = ctx.state().optimize(frame.logical_plan()).unwrap().display_indent().to_string();
        (plan, pretty_format_batches(&frame.collect().await.unwrap_or_else(|e| panic!("{sql}: {e}"))).unwrap().to_string())
    }

    /// Every comparison of the days between a column and a constant, whichever side each is on, is one of the column, and answers as it.
    #[tokio::test]
    async fn a_filter_on_days_apart_is_one_of_the_date() {
        let dates = (0..10).map(|i| format!("(DATE '2024-01-{:02}', {i})", i + 1)).collect::<Vec<_>>().join(", ");
        for op in ["=", "<>", "<", "<=", ">", ">="] {
            for (days, i) in [("d - DATE '2024-01-01'", "i"), ("DATE '2024-01-01' - d", "-i")] {
                for n in [-4, 0, 4] {
                    for (asked, same) in [(format!("{days} {op} {n}"), format!("{i} {op} {n}")), (format!("{n} {op} {days}"), format!("{n} {op} {i}"))] {
                        let rows = |p: &str| format!("SELECT string_agg(CAST(i AS VARCHAR), ',' ORDER BY i) AS rows FROM (VALUES {dates}) AS v(d, i) WHERE {p}");
                        let ((plan, ours), (_, theirs)) = (ran(&rows(&asked)).await, ran(&rows(&same)).await);
                        assert_eq!(ours, theirs, "{asked}");
                        assert!(!plan.contains(NAME), "{asked}: {plan}");
                    }
                }
            }
        }
    }
}
