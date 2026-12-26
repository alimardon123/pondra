//! A pivot written by hand, `sum(CASE WHEN day = 'Sunday' THEN price END)` once for each day (TPC-DS q59, q02, q43): each row was
//! asked every condition and added to every sum. The conditions read one column of a few values, so the rows are grouped by it
//! first, beside the query's own keys, into one sum of `price`; those few rows are then asked the conditions, and turned.
//!
//! The first grouping makes, for each branch of a CASE, the aggregate of what it gives (`sum(price)`), and the second the
//! aggregate of the CASE over those: of a sum of sums, of counts (0 when there are none, as a count is), a least of least
//! values and a greatest of greatest. In one group of the first, every row takes the same branch, for the conditions read
//! only what it is grouped by; so the answers are the same, NULLs too. `FILTER (WHERE …)` is a CASE of one condition.
//!
//! Every branch is worked out for every row now, so each has to be one that can't fail (`safe`): a division, a cast of a text
//! and a BIGINT's sum, which can pass 64 bits, stay where they were. So does a condition of a float (two zeros of one group),
//! or one that draws anew. A float's sum is rounded once, not in two steps (`eager`).
//!
//! It pays where one sum stands for three CASEs or more, and the CASEs a row is no longer asked are more work than finding its
//! group by the conditions' columns too (`pays`).
use crate::few_groups::{near, MANY};
use crate::fvar::is_whole;
use crate::optimize::weighed;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{Column, DFSchema, ExprSchema, Result, ScalarValue};
use datafusion::functions::core::expr_fn::coalesce;
use datafusion::functions_aggregate::expr_fn::{count, sum};
use datafusion::logical_expr::expr::{AggregateFunction, Case};
use datafusion::logical_expr::{cast, lit, Aggregate, AggregateUDF, Expr, ExprSchemable, LogicalPlan, Operator, Projection};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use std::sync::Arc;

/// The names of the first grouping's aggregates, and of the second's.
const FIRST: &str = "__pivot_";
const SECOND: &str = "__pivot_by_";
/// The rows there are for each group of the first grouping, at the least, and in all.
const ROWS_A_GROUP: u64 = 16;

#[derive(Debug, Default)]
pub(crate) struct Pivoted {
    /// Whatever the counts say (a test's).
    always: bool,
}

impl OptimizerRule for Pivoted {
    fn name(&self) -> &str { "pivoted" }

    fn apply_order(&self) -> Option<ApplyOrder> { Some(ApplyOrder::TopDown) }

    fn rewrite(&self, plan: LogicalPlan, _: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Aggregate(a) = &plan else { return Ok(Transformed::no(plan)) };
        Ok(match pivoted(a, self.always)? {
            Some(pivoted) => Transformed::yes(pivoted),
            None => Transformed::no(plan),
        })
    }
}

/// An aggregate of a CASE: which, and the CASE (one of no condition for `sum(x)`, its value the ELSE).
struct Turned {
    of: Arc<AggregateUDF>,
    case: Case,
}

impl Turned {
    /// The aggregate over `x`: a min or a max the query's own (DataFusion's says anything of a float's NaN).
    fn over(&self, x: Expr) -> Expr {
        match self.of.name() {
            "sum" => sum(x),
            "count" => count(x),
            _ => self.of.call(vec![x]),
        }
    }
}

/// `e` as an aggregate the second grouping can make of the first's; None for any other.
fn turned(e: &Expr, schema: &DFSchema) -> Option<Turned> {
    let e = match e {
        Expr::Alias(a) => a.expr.as_ref(),
        e => e,
    };
    let Expr::AggregateFunction(AggregateFunction { func, params }) = e else { return None };
    if params.distinct || !params.order_by.is_empty() || params.null_treatment.is_some() {
        return None;
    }
    if !matches!(func.name(), "sum" | "count" | "min" | "max") {
        return None;
    }
    let [arg] = &params.args[..] else { return None };
    if arg.column_refs().iter().any(|c| c.name.starts_with(FIRST)) {
        return None; // (turned already)
    }
    let mut case = match arg {
        Expr::Case(case) => case.clone(),
        arg => Case { expr: None, when_then_expr: vec![], else_expr: Some(Box::new(arg.clone())) },
    };
    if let Some(filter) = &params.filter {
        // (over a CASE too: only the plain `sum(x) FILTER (WHERE c)` is one CASE)
        let (None, true, Some(x)) = (&case.expr, case.when_then_expr.is_empty(), case.else_expr.take()) else { return None };
        case.when_then_expr.push((filter.clone(), x));
    }
    let branches = || case.when_then_expr.iter().map(|(_, then)| then.as_ref()).chain(case.else_expr.as_deref());
    branches().all(|e| safe(e, schema) && (func.name() != "sum" || exact(e, schema))).then(|| Turned { of: func.clone(), case })
}

/// Whether sums of an expression's values are the same in two steps as in one, and never too big for their own type: whole
/// numbers of 32 bits, in a wider type too, and a DECIMAL whose sum's ten digits more are within the 38 there are.
fn exact(e: &Expr, schema: &DFSchema) -> bool {
    match (e, e.get_type(schema)) {
        (Expr::Literal(v, _), _) if v.is_null() => true,
        (Expr::Literal(ScalarValue::Int64(Some(n)), _), _) => i32::try_from(*n).is_ok(),
        (Expr::Cast(c), Ok(DataType::Int64)) => c.expr.get_type(schema).is_ok_and(|t| is_whole(&t)),
        (_, Ok(DataType::Decimal128(p, _))) => p <= 28,
        (_, Ok(t)) => is_whole(&t),
        (_, Err(_)) => false,
    }
}

/// Whether `e` gives a value for every row, whatever is in it: a column, a literal, sums and products of DECIMALs whose type has
/// room for every value, a comparison, and a CASE, an AND or an OR of such.
pub(crate) fn safe(e: &Expr, schema: &DFSchema) -> bool {
    use Operator::{And, Eq, Gt, GtEq, IsDistinctFrom, IsNotDistinctFrom, Lt, LtEq, NotEq, Or};
    let decimal = |e: &Expr| matches!(e.get_type(schema), Ok(DataType::Decimal128(p, _)) if p < 38);
    match e {
        Expr::Column(_) | Expr::Literal(..) => true,
        Expr::Alias(a) => safe(&a.expr, schema),
        Expr::Not(e) | Expr::IsNull(e) | Expr::IsNotNull(e) => safe(e, schema),
        Expr::BinaryExpr(b) if matches!(b.op, And | Or | Eq | NotEq | Lt | LtEq | Gt | GtEq | IsDistinctFrom | IsNotDistinctFrom) => safe(&b.left, schema) && safe(&b.right, schema),
        Expr::Case(c) => {
            let parts = c.expr.iter().chain(c.when_then_expr.iter().flat_map(|(when, then)| [when, then])).chain(&c.else_expr);
            parts.into_iter().all(|e| safe(e, schema))
        }
        Expr::BinaryExpr(b) => matches!(b.op, Operator::Plus | Operator::Minus | Operator::Multiply) && decimal(e) && decimal(&b.left) && decimal(&b.right) && safe(&b.left, schema) && safe(&b.right, schema),
        Expr::Cast(c) => {
            let (Ok(from), to) = (c.expr.get_type(schema), c.field.data_type()) else { return false };
            let digits = |t: &DataType| match t {
                DataType::Int8 | DataType::UInt8 => Some((3, 0)),
                DataType::Int16 | DataType::UInt16 => Some((5, 0)),
                DataType::Int32 | DataType::UInt32 => Some((10, 0)),
                DataType::Int64 => Some((19, 0)),
                DataType::Decimal128(p, s) => Some((i32::from(*p) - i32::from(*s), i32::from(*s))),
                _ => None,
            };
            let room = |t: &DataType| match t {
                DataType::Int64 => Some((18, 0)), // (not every number of 19 digits)
                DataType::Decimal128(..) => digits(t),
                _ => None,
            };
            let fits = |to: &DataType| matches!((digits(&from), room(to)), (Some((w, s)), Some((tw, ts))) if tw >= w && ts >= s);
            (from == *to || fits(to)) && safe(&c.expr, schema)
        }
        _ => false,
    }
}

/// `a` grouped by its conditions' columns first, then turned; None where it is no such pivot, or that wouldn't pay.
fn pivoted(a: &Aggregate, always: bool) -> Result<Option<LogicalPlan>> {
    let is_case = |e: &Expr| matches!(e, Expr::Case(_)) || matches!(e, Expr::AggregateFunction(f) if f.params.filter.is_some());
    let cases = a.aggr_expr.iter().filter(|e| crate::optimize::any_in(e, &mut |e| is_case(e))).count();
    if cases < 3 || a.group_expr.iter().any(|g| matches!(g, Expr::GroupingSet(_)) || g.is_volatile()) {
        return Ok(None);
    }
    let schema = a.input.schema();
    let Some(turned) = a.aggr_expr.iter().map(|e| turned(e, schema)).collect::<Option<Vec<_>>>() else { return Ok(None) };
    let mut by: Vec<Column> = vec![];
    for when in turned.iter().flat_map(|t| t.case.when_then_expr.iter().map(|(when, _)| when.as_ref()).chain(t.case.expr.as_deref())) {
        let columns = when.column_refs();
        if when.is_volatile() || columns.iter().any(|c| !schema.has_column(c)) {
            return Ok(None);
        }
        by.extend(columns.into_iter().filter(|c| !by.contains(c)).cloned().collect::<Vec<_>>());
    }
    let floats = by.iter().any(|c| schema.field_from_column(c).map_or(true, |f| f.data_type().is_floating() || f.data_type().is_nested()));
    if by.is_empty() || floats {
        return Ok(None);
    }

    let (mut firsts, mut seconds): (Vec<Expr>, Vec<Expr>) = (vec![], vec![]);
    let zero = |e: &Expr| matches!(e, Expr::Literal(v, _) if ScalarValue::new_zero(&v.data_type()).is_ok_and(|zero| zero == *v));
    for t in &turned {
        // (the type of a branch's aggregate: every branch's is the same, as the CASE has one type)
        let some = t.case.when_then_expr.first().map(|(_, then)| then.as_ref()).or(t.case.else_expr.as_deref());
        let Some(kind) = some.map(|x| t.over(x.clone()).get_type(schema)).transpose()? else { return Ok(None) };
        let mut branch = |x: &Expr| -> Result<Expr> {
            Ok(match x {
                Expr::Literal(v, _) if v.is_null() && t.of.name() == "count" => lit(0i64),
                Expr::Literal(v, _) if v.is_null() => lit(ScalarValue::try_new_null(&kind)?),
                x if t.of.name() == "sum" && zero(x) => lit(ScalarValue::new_zero(&kind)?),
                x => {
                    let first = t.over(x.clone());
                    let n = firsts.iter().position(|f| *f == first).unwrap_or_else(|| {
                        firsts.push(first);
                        firsts.len() - 1
                    });
                    Expr::Column(Column::from_name(format!("{FIRST}{n}")))
                }
            })
        };
        let whens = t.case.when_then_expr.iter().map(|(when, then)| Ok((when.clone(), Box::new(branch(then)?)))).collect::<Result<Vec<_>>>()?;
        let otherwise = t.case.else_expr.as_deref().map(&mut branch).transpose()?;
        let turned = match (whens.is_empty(), otherwise) {
            (true, Some(x)) => x,
            (_, otherwise) => Expr::Case(Case { expr: t.case.expr.clone(), when_then_expr: whens, else_expr: otherwise.map(Box::new) }),
        };
        seconds.push(if t.of.name() == "count" { sum(turned) } else { t.over(turned) });
    }
    let more: Vec<Expr> = by.into_iter().map(Expr::Column).filter(|c| !a.group_expr.contains(c)).collect();
    let keys: Vec<Expr> = a.group_expr.iter().cloned().chain(more).collect();
    if !always && (firsts.len() * 3 > cases || !pays(a, &keys, (cases - firsts.len()) as u64)) {
        return Ok(None);
    }

    let named = |es: Vec<Expr>, name: &str| es.into_iter().enumerate().map(|(n, e)| e.alias(format!("{name}{n}"))).collect::<Vec<_>>();
    let first = Aggregate::try_new(a.input.clone(), keys, named(firsts, FIRST))?;
    let column = |schema: &DFSchema, i: usize| Expr::Column(Column::from(schema.qualified_field(i)));
    let groups = a.group_expr.len();
    let keys = (0..groups).map(|i| column(&first.schema, i)).collect();
    let second = Aggregate::try_new(Arc::new(LogicalPlan::Aggregate(first)), keys, named(seconds, SECOND))?;
    // (each answer in the type and by the name the aggregate gave it, as `eager` gives them)
    let mut out: Vec<Expr> = (0..groups).map(|i| column(&second.schema, i)).collect();
    for (i, t) in (groups..).zip(&turned) {
        let (qualifier, field) = a.schema.qualified_field(i);
        let sum = match t.of.name() {
            "count" => coalesce(vec![column(&second.schema, i), lit(0i64)]),
            _ => column(&second.schema, i),
        };
        out.push(cast(sum, field.data_type().clone()).alias_qualified(qualifier.cloned(), field.name()));
    }
    Ok(Some(LogicalPlan::Projection(Projection::try_new_with_schema(out, Arc::new(LogicalPlan::Aggregate(second)), a.schema.clone())?)))
}

/// Whether finding the rows' groups by all of `keys` is less work than the `saved` CASEs, by the tables' counts. A CASE and its
/// sum take 15 to 22 ns a row. Where the keys are whole numbers of few groups, their places give the group in a few (`Places`);
/// otherwise a hash and a probe of several keys take about what five CASEs do, and more as the groups outgrow the cache:
/// 2.9 million of TPC-DS's sales by item and store, 216,000 groups, took 81 ms for the 45 of three CASEs by item.
fn pays(a: &Aggregate, keys: &[Expr], saved: u64) -> bool {
    if near(&a.input, keys).is_some() {
        return saved >= 2;
    }
    let Some(input) = weighed(&a.input) else { return false };
    let Some(groups) = input.groups(keys) else { return false };
    input.rows >= MANY.max(groups.saturating_mul(ROWS_A_GROUP)) && saved >= 5 + groups / 60_000
}

#[cfg(test)]
mod tests {
    use super::{OptimizerRule, Pivoted};
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::execution::{runtime_env::RuntimeEnv, SessionStateBuilder};
    use datafusion::prelude::{SessionConfig, SessionContext};
    use std::sync::Arc;

    /// Pivots answer as they did, column for column, NULLs and types too: by a text and a number that may be NULL, conditions of two
    /// columns, sums, counts, least and greatest, an ELSE that is a value, a plain sum beside them, FILTERs, no GROUP BY at all and
    /// no rows; and what can't be turned stays as it is.
    #[tokio::test]
    async fn a_pivot_answers_as_each_condition_by_itself() {
        let session = || crate::engine::session(SessionConfig::new().with_target_partitions(3).with_batch_size(100), Arc::new(RuntimeEnv::default()));
        let rules = crate::optimize::rules().into_iter().map(|r| if r.name() == "pivoted" { Arc::new(Pivoted { always: true }) as Arc<dyn OptimizerRule + Send + Sync> } else { r }).collect();
        let turned = SessionContext::new_with_state(SessionStateBuilder::new_from_existing(session().state()).with_optimizer_rules(rules).build());
        let plain = session();
        for ctx in [&plain, &turned] {
            let made = "CREATE TABLE sales AS SELECT v % 7 AS store, CASE WHEN v % 41 = 0 THEN NULL ELSE 'day ' || (v * 31 % 101 % 4) END AS day, CASE WHEN v % 23 = 0 THEN NULL ELSE CAST(v % 5 AS INT) END AS month,
                    CASE WHEN v % 11 = 0 OR v % 7 = 3 THEN NULL ELSE CAST(v * 7 % 1000 / 8.0 AS DECIMAL(9, 2)) END AS price, CAST(v % 13 AS INT) AS qty, v % 17 AS big, CASE WHEN v % 29 = 0 THEN CAST('NaN' AS DOUBLE) ELSE CAST(v % 19 AS DOUBLE) END AS real, to_jsonb(CAST(CASE WHEN v % 3 = 0 THEN '10' ELSE '9' END AS INT)) AS doc, 'name ' || (v % 29) AS name
                FROM generate_series(1, 3000) s(v)";
            ctx.sql(made).await.unwrap().collect().await.unwrap();
        }
        async fn run(ctx: &SessionContext, sql: &str) -> (bool, String) {
            let df = ctx.sql(sql).await.unwrap();
            let schema = df.schema().fields().iter().map(|f| format!("{} {}", f.name(), f.data_type())).collect::<Vec<_>>().join(", ");
            let plan = df.clone().into_optimized_plan().unwrap().display_indent().to_string();
            (plan.contains("__pivot_"), format!("{schema}\n{}", pretty_format_batches(&df.collect().await.unwrap()).unwrap()))
        }
        let days = |f: &str| (0..4).map(|d| f.replace("DAY", &format!("'day {d}'")).replace("NUMBER", &d.to_string())).collect::<Vec<_>>().join(", ");
        let mut asked: Vec<(String, bool)> = vec![];
        for (f, is) in [
            ("sum(CASE WHEN day = DAY THEN price END)", true),
            ("sum(CASE WHEN day = DAY THEN price ELSE 0 END)", true),
            ("sum(CASE day WHEN DAY THEN price * qty WHEN 'day 9' THEN 5 ELSE NULL END)", true),
            ("sum(CASE WHEN day = DAY THEN qty ELSE 1 END)", true),
            ("sum(CASE WHEN day = DAY AND month > 2 THEN price WHEN month IS NULL THEN -price ELSE NULL END)", false), // (a minus: not one of the safe)
            ("sum(CASE WHEN day = DAY AND month > 2 THEN price WHEN month IS NULL THEN price + 1 ELSE NULL END)", true),
            ("count(CASE WHEN day = DAY THEN price END)", true),
            ("count(CASE WHEN day = DAY THEN 1 END)", true),
            ("sum(CASE WHEN day = DAY THEN 1 ELSE 0 END)", true),
            ("min(CASE WHEN day = DAY THEN name END)", true),
            ("max(CASE WHEN day <> DAY THEN real ELSE 3 END)", true), // (a NaN is a float's greatest value and never its least)
            ("min(CASE WHEN day = DAY THEN real END)", true),
            ("max(CASE WHEN day = DAY THEN doc END)", false), // (a jsonb goes by its value: 10 above 9)
            ("sum(price) FILTER (WHERE day = DAY)", true),
            ("count(*) FILTER (WHERE day = DAY OR day IS NULL)", true),
            ("sum(CASE WHEN day = DAY THEN big END)", false),
            ("sum(CASE WHEN day = DAY THEN real END)", false),
            ("sum(CASE WHEN day = DAY THEN 100 / qty END)", false),
            ("avg(CASE WHEN day = DAY THEN price END)", false),
            ("sum(CASE WHEN real = 3 AND day = DAY THEN price END)", true), // (`real = 3` is worked out once below: a BOOLEAN)
            ("sum(CASE WHEN real = NUMBER THEN price END)", false),
            ("count(DISTINCT CASE WHEN day = DAY THEN price END)", false),
        ] {
            let fails = f.contains("100 / qty");
            for (keys, from) in [("store", "sales"), ("store + 1, month", "sales"), ("", "sales"), ("", "sales WHERE store > 99"), ("name", "sales WHERE store > 99")] {
                let sql = match keys {
                    "" => format!("SELECT {}, sum(price) FROM {from}", days(f)),
                    keys => format!("SELECT {keys}, {}, sum(price), count(*) FROM {from} GROUP BY {keys} ORDER BY {keys}", days(f)),
                };
                asked.push((if fails { sql.replace("FROM sales", "FROM (SELECT * FROM sales WHERE qty > 0) s") } else { sql }, is));
            }
        }
        for (sql, is) in asked {
            let ((was, want), (now, got)) = (run(&plain, &sql).await, run(&turned, &sql).await);
            assert_eq!((was, now), (false, is), "{sql}");
            assert_eq!(got, want, "{sql}");
        }
    }
}
