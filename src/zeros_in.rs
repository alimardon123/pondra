//! A float's IN list answers as `=` does: `-0.0 IN (2.0, 0.0)` is true, as `-0.0 = 0.0` is, in Postgres and DuckDB.
//!
//! DataFusion's `=` and the other comparisons make the two zeros one before comparing (`datum::apply_cmp`), but the
//! set an IN list of floats is checked against compares values by their bits (`in_list::primitive_filter`,
//! `branchless_filter`), and there -0.0 and 0.0 differ. `random_sql.py --seed 20261102` found it:
//! `WHERE (-(t2.c0 + t2.c1)) IN (2.0, 0.0)` kept no row where `c0 + c1` was 0.0, while DuckDB kept 3. The simplifier
//! makes ORed `=`s of a column one IN list too (`a = 0.0 OR a = 2.0`), so those answered wrong as well.
//!
//! `ZerosIn` runs after the simplifier and takes the zero out of each float IN list as an `=` of its own:
//! `x IN (2.0, 0.0)` becomes `x IN (2.0) OR x = 0.0`, and `x NOT IN (2.0, 0.0)` becomes `x NOT IN (2.0) AND x <> 0.0`.
//! SQL's three values answer these alike, since an IN list is the OR of its `=`s, NULLs included. One `=` covers
//! both zeros. A list with no zero is left as it is: the only floats with different bits that `=` calls equal are
//! the two zeros. A list whose value is volatile (`random()`) is also left as it is, since the value would be worked
//! out twice.
//!
//! A float CASE's operand and NULLIF compared bits too (`random_sql.py`'s same run, L6): `CASE x WHEN 0.0 THEN …` missed
//! a -0.0, and NULLIF(x, 0) gave a -0.0 back where it meant NULL, so `y / NULLIF(x, 0)` divided by it. Over a float,
//! `CASE x WHEN a THEN r …` becomes `CASE WHEN x = a THEN r …`, what SQL defines it as, and NULLIF(x, y) becomes
//! `CASE WHEN x = y THEN NULL ELSE x END`: each `=` is DataFusion's, which makes the zeros one, and a value given back
//! keeps its sign. A volatile operand is left as it is, for the same reason.
//!
//! A MATCH_RECOGNIZE DEFINE that reads the match (FIRST, LAST, an aggregate) is an expression no plan holds, planned by
//! `matcher::glue_expr` without the optimizer's rules: it takes the same rewrite there (`alone`).
//!
//! A sort of floats ordered -0.0 before 0.0 (Arrow's sort takes floats in the total order of their bits), where Postgres and
//! DuckDB tie them, as `=` does: `ORDER BY x, l LIMIT 1` gave the -0.0 row though the 0.0 one's `l` came first, and a
//! window's PARTITION BY made two partitions of them (`random_sql.py --seed 11`, 12-06, L6). `ZeroSorts` sorts each float
//! key of an ORDER BY and of a window's PARTITION BY and ORDER BY as `pondra_zero_key(x)`, `x` with -0.0 made 0.0 (a
//! function, so the simplifier doesn't fold it as it folds `x + 0.0`). The rows keep their values, and a window keeps its
//! name.

use datafusion::arrow::array::{Array, ArrayRef, AsArray};
use datafusion::arrow::datatypes::{DataType, Float32Type, Float64Type};
use datafusion::common::config::ConfigOptions;
use datafusion::common::{exec_err, DFSchema, Result, ScalarValue};
use datafusion::common::tree_node::Transformed;
use datafusion::logical_expr::expr::{Case, InList, ScalarFunction};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::logical_plan::Window;
use datafusion::logical_expr::{ColumnarValue, Expr, ExprSchemable, LogicalPlan, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::optimizer::analyzer::AnalyzerRule;
use crate::optimize::{wants, Looks};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use std::sync::{Arc, LazyLock};

/// Takes a float IN list's zero out as an `=` (the module's doc).
#[derive(Debug)]
pub struct ZerosIn;

impl OptimizerRule for ZerosIn {
    fn name(&self) -> &str {
        "pondra_zeros_in"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(&self, plan: LogicalPlan, _: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        crate::optimize::rewrite_typed(plan, looks, split)
    }
}

/// `e` as `ZerosIn` writes it, its columns' types those of `schema`: for an expression no plan holds, a MATCH_RECOGNIZE
/// DEFINE that reads the match (`matcher::glue_expr`, 11-03 audit M1), after the simplifier as in a plan.
pub(crate) fn alone(e: Expr, schema: &DFSchema) -> Result<Expr> {
    Ok(crate::optimize::expr_up(e, &mut |e| Ok(match split(&e, schema) {
        Some(new) => Transformed::yes(new),
        None => Transformed::no(e),
    }))?
    .data)
}

/// A float literal 0.0 or -0.0 (the list's values have the list's type once types are coerced).
fn zero(e: &Expr) -> bool {
    match e {
        Expr::Literal(ScalarValue::Float64(Some(f)), _) => *f == 0.0,
        Expr::Literal(ScalarValue::Float32(Some(f)), _) => *f == 0.0,
        Expr::Literal(ScalarValue::Float16(Some(f)), _) => f.to_f32() == 0.0,
        _ => false,
    }
}

fn looks(e: &Expr) -> bool {
    match e {
        Expr::InList(i) => i.list.iter().any(zero) && !i.expr.is_volatile(),
        Expr::Case(Case { expr: Some(x), .. }) => !x.is_volatile(),
        Expr::ScalarFunction(f) => f.func.name() == "nullif" && f.args.len() == 2 && !f.args[0].is_volatile(),
        _ => false,
    }
}

fn float(e: &Expr, schema: &DFSchema) -> bool {
    e.get_type(schema).is_ok_and(|t| t.is_floating())
}

/// `x IN (…, 0.0, …)` as `x IN (…) OR x = 0.0`; NOT IN as `x NOT IN (…) AND x <> 0.0`. A float's `CASE x WHEN a` as `CASE
/// WHEN x = a`, and its NULLIF(x, y) as `CASE WHEN x = y THEN NULL ELSE x END`.
fn split(e: &Expr, schema: &DFSchema) -> Option<Expr> {
    if !looks(e) {
        return None;
    }
    let i = match e {
        Expr::InList(i) => i,
        Expr::Case(Case { expr: Some(x), when_then_expr, else_expr }) if float(x, schema) => {
            let whens = when_then_expr.iter().map(|(w, then)| (Box::new((**x).clone().eq((**w).clone())), then.clone())).collect();
            return Some(Expr::Case(Case::new(None, whens, else_expr.clone())));
        }
        Expr::ScalarFunction(f) if f.func.name() == "nullif" && float(&f.args[0], schema) => {
            let (x, y) = (f.args[0].clone(), f.args[1].clone());
            let t = x.get_type(schema).ok()?;
            let y = if y.get_type(schema).ok()? == t { y } else { datafusion::logical_expr::cast(y, t.clone()) };
            let null = Expr::Literal(ScalarValue::try_from(&t).ok()?, None); // (a NULL of x's type: the CASE's branches agree)
            return Some(Expr::Case(Case::new(None, vec![(Box::new(x.clone().eq(y)), Box::new(null))], Some(Box::new(x)))));
        }
        _ => return None,
    };
    let (zeros, rest): (Vec<&Expr>, Vec<&Expr>) = i.list.iter().partition(|l| zero(l));
    let x = (*i.expr).clone();
    let one = if i.negated { x.not_eq(zeros[0].clone()) } else { x.eq(zeros[0].clone()) };
    if rest.is_empty() {
        return Some(one);
    }
    let rest = Expr::InList(InList::new(i.expr.clone(), rest.into_iter().cloned().collect(), i.negated));
    Some(if i.negated { rest.and(one) } else { rest.or(one) })
}

/// A float sort key or window partition key with its -0.0 made 0.0 (the module's doc).
#[derive(Debug)]
pub struct ZeroSorts;

/// Whether a step is one `ZeroSorts` changes (its look, and the rule's gate): a Sort with a key `zero_key` makes 0.0 of, or
/// a Window with a window function (at any depth: an alias's, too) whose partition or order key is one of those. A step
/// with neither is left as it is by the rule's walk.
fn zero_sorted(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Sort(sort) => sort.expr.iter().any(|k| zero_key(&k.expr, sort.input.schema()).is_some()),
        LogicalPlan::Window(w) => {
            let schema = w.input.schema();
            w.window_expr.iter().any(|e| {
                crate::optimize::any_in(e, &mut |e| {
                    matches!(e, Expr::WindowFunction(f) if f.params.partition_by.iter().chain(f.params.order_by.iter().map(|k| &k.expr)).any(|k| zero_key(k, schema).is_some()))
                })
            })
        }
        _ => false,
    }
}

impl Looks for ZeroSorts {
    fn looks(&self, step: &LogicalPlan, _: &ConfigOptions) -> bool {
        zero_sorted(step)
    }
}

impl AnalyzerRule for ZeroSorts {
    fn name(&self) -> &str {
        "pondra_zero_sorts"
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        crate::optimize::plans_up(plan, &mut |plan| match plan {
            plan if !wants(self, &plan, config) => Ok(Transformed::no(plan)), // (a step it changes nothing in: both arms below leave it as it is)
            LogicalPlan::Sort(mut sort) => {
                let mut changed = false;
                for k in &mut sort.expr {
                    if let Some(e) = zero_key(&k.expr, sort.input.schema()) {
                        k.expr = e;
                        changed = true;
                    }
                }
                Ok(if changed { Transformed::yes(LogicalPlan::Sort(sort)) } else { Transformed::no(LogicalPlan::Sort(sort)) })
            }
            LogicalPlan::Window(w) => {
                let schema = w.input.schema().clone();
                let names = NamePreserver::new_for_projection(); // (a window's column keeps the name its keys gave it)
                let mut changed = false;
                let exprs = w.window_expr.iter().map(|e| {
                    let name = names.save(e);
                    let t = crate::optimize::expr_up(e.clone(), &mut |e| match e {
                        Expr::WindowFunction(mut f) => {
                            let mut any = false;
                            for p in &mut f.params.partition_by {
                                if let Some(k) = zero_key(p, &schema) {
                                    *p = k;
                                    any = true;
                                }
                            }
                            for k in &mut f.params.order_by {
                                if let Some(e) = zero_key(&k.expr, &schema) {
                                    k.expr = e;
                                    any = true;
                                }
                            }
                            let e = Expr::WindowFunction(f);
                            Ok(if any { Transformed::yes(e) } else { Transformed::no(e) })
                        }
                        e => Ok(Transformed::no(e)),
                    })?;
                    changed |= t.transformed;
                    Ok(if t.transformed { name.restore(t.data) } else { t.data })
                }).collect::<Result<Vec<_>>>()?;
                if !changed {
                    return Ok(Transformed::no(LogicalPlan::Window(w)));
                }
                Ok(Transformed::yes(LogicalPlan::Window(Window::try_new(exprs, w.input)?)))
            }
            plan => Ok(Transformed::no(plan)),
        })
    }
}

/// `pondra_zero_key(x)` for a REAL or DOUBLE key `x` that isn't one already; None for any other.
fn zero_key(e: &Expr, schema: &DFSchema) -> Option<Expr> {
    let done = matches!(e, Expr::ScalarFunction(f) if f.func.name() == "pondra_zero_key");
    let wide = e.get_type(schema).is_ok_and(|t| matches!(t, DataType::Float32 | DataType::Float64)); // (a FLOAT16 key is left as it is)
    (!done && wide).then(|| Expr::ScalarFunction(ScalarFunction::new_udf(ZERO_KEY.clone(), vec![e.clone()])))
}

static ZERO_KEY: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| Arc::new(ScalarUDF::new_from_impl(ZeroKey(Signature::any(1, Volatility::Immutable)))));

/// `pondra_zero_key(x)`: a float `x` with -0.0 made 0.0 (`x + 0.0`), for `ZeroSorts`; no session knows it by name.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ZeroKey(Signature);

impl ScalarUDFImpl for ZeroKey {
    fn name(&self) -> &str { "pondra_zero_key" }
    fn signature(&self) -> &Signature { &self.0 }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> { Ok(types[0].clone()) }
    fn output_ordering(&self, inputs: &[datafusion::logical_expr::sort_properties::ExprProperties]) -> Result<datafusion::logical_expr::sort_properties::SortProperties> {
        Ok(inputs[0].sort_properties) // (it never moves a value past another: rows sorted by `x` are sorted by it)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        Ok(match &args.args[0] {
            ColumnarValue::Scalar(ScalarValue::Float64(v)) => ColumnarValue::Scalar(ScalarValue::Float64(v.map(|x| x + 0.0))),
            ColumnarValue::Scalar(ScalarValue::Float32(v)) => ColumnarValue::Scalar(ScalarValue::Float32(v.map(|x| x + 0.0))),
            ColumnarValue::Array(a) => match a.data_type() {
                DataType::Float64 | DataType::Float32 => ColumnarValue::Array(zeroed(a)),
                t => return exec_err!("pondra_zero_key of {t}"),
            },
            v => return exec_err!("pondra_zero_key of {}", v.data_type()),
        })
    }
}

/// A REAL or DOUBLE column with -0.0 made 0.0 (`x + 0.0`), any other as it is: the two zeros `=` calls one value get one
/// key wherever rows are keyed by their bytes or a float's total order. `ZeroKey`'s sorts and partitions use it, and so do
/// the rows `set_all` counts, the duplicates a key or UNIQUE refuses (`rules::keys::twice`, `absent`), the rows ON CONFLICT
/// DO NOTHING keeps (`change::first_of_each`), a kept view's top-N keys and order (`top`), MATCH_RECOGNIZE's
/// partitions (`matches::Keys`), an as-of join's keys (`asof::keys_of`), a view's versions by key (`versions::Fold`), a run's
/// rows against its view's (`rerun::diff`), the groups a merge marks (`views::rework`) and the values the aggregates that
/// count by value keep (`quantiles::Counts`, `histogram`, `duck_aggs`). A NaN keeps its bits, as DataFusion's hashes and groups keep them.
pub(crate) fn zeroed(a: &ArrayRef) -> ArrayRef {
    match a.data_type() {
        DataType::Float64 => Arc::new(a.as_primitive::<Float64Type>().unary::<_, Float64Type>(|x| x + 0.0)),
        DataType::Float32 => Arc::new(a.as_primitive::<Float32Type>().unary::<_, Float32Type>(|x| x + 0.0)),
        _ => a.clone(),
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Array, ArrayRef, AsArray, Float64Array, Int64Array, RecordBatch};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::execution::SessionStateBuilder;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use std::sync::Arc;

    fn session(with: bool) -> SessionContext {
        let rules = crate::optimize::rules().into_iter().filter(|r| with || r.name() != "pondra_zeros_in").collect();
        let state = SessionStateBuilder::new()
            .with_config(crate::optimize::config(SessionConfig::new()))
            .with_default_features()
            .with_analyzer_rules(crate::optimize::analyzer_rules())
            .with_optimizer_rules(rules)
            .with_physical_optimizer_rules(crate::optimize::physical_rules())
            .build();
        let ctx = SessionContext::new_with_state(state);
        let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int64, false), Field::new("a", DataType::Float64, true)]));
        let a = Float64Array::from(vec![Some(-0.0), Some(0.0), Some(2.0), None, Some(1.5)]);
        let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5])) as ArrayRef, Arc::new(a)]).unwrap();
        ctx.register_batch("t", batch).unwrap();
        ctx
    }

    async fn answers(ctx: &SessionContext, p: &str) -> (String, Vec<Option<bool>>) {
        let batches = ctx.sql(&format!("SELECT {p} FROM t ORDER BY i")).await.unwrap().collect().await.unwrap();
        let name = batches[0].schema().field(0).name().clone();
        let mut out = vec![];
        for b in &batches {
            let c = b.column(0).as_boolean();
            out.extend((0..c.len()).map(|r| c.is_valid(r).then(|| c.value(r))));
        }
        (name, out)
    }

    /// Each IN list answers as its `=`s do, Postgres's answers, over -0.0, 0.0, 2.0, NULL and 1.5; each keeps the
    /// column name it had.
    #[tokio::test]
    async fn a_zero_is_in_a_list_holding_the_other_zero() {
        let (ctx, plain) = (session(true), session(false));
        let (t, f, n) = (Some(true), Some(false), None);
        for (p, want) in [
            ("a IN (2.0, 0.0)", vec![t, t, t, n, f]),
            ("a NOT IN (2.0, 0.0)", vec![f, f, f, n, t]),
            ("-a IN (2.0, 0.0)", vec![t, t, f, n, f]),
            ("a IN (0.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0)", vec![t, t, f, n, f]),
            ("a = 0.0 OR a = 2.0", vec![t, t, t, n, f]),
            ("a IN (-0.0, 1.5)", vec![t, t, f, n, t]),
            ("a IN (0.0)", vec![t, t, f, n, f]),
            ("a NOT IN (0.0, NULL)", vec![f, f, n, n, n]),
            ("a IN (2.0, 1.5)", vec![f, f, t, n, t]),
        ] {
            let (name, got) = answers(&ctx, p).await;
            assert_eq!(got, want, "{p}");
            assert_eq!(name, answers(&plain, p).await.0, "{p}: the column's name");
        }
        let kept = ctx.sql("SELECT count(*) AS n FROM t WHERE -a IN (2.0, 0.0)").await.unwrap().collect().await.unwrap();
        assert_eq!(kept[0].column(0).as_primitive::<datafusion::arrow::datatypes::Int64Type>().value(0), 2, "a filter keeps both zeros");
    }

    /// A float CASE's operand and NULLIF take the two zeros as one, as `=` does (Postgres's answers, over -0.0, 0.0, 2.0,
    /// NULL and 1.5), keep the name they had, and give a value back with its sign.
    #[tokio::test]
    async fn a_case_and_nullif_take_the_zeros_as_one() {
        let (ctx, plain) = (session(true), session(false));
        let (t, f, n) = (Some(true), Some(false), None);
        let case = "CASE a WHEN 0.0 THEN true ELSE false END";
        assert_ne!(answers(&plain, case).await.1, vec![t, t, f, f, f], "DataFusion's answer, without the rule");
        for (p, want) in [
            (case, vec![t, t, f, f, f]),
            ("CASE -a WHEN 0.0 THEN true WHEN -2.0 THEN false END", vec![t, t, f, n, n]),
            ("CASE a WHEN CAST(i - i AS DOUBLE) THEN true ELSE false END", vec![t, t, f, f, f]),
            ("nullif(a, 0.0) IS NULL", vec![t, t, f, t, f]),
            ("nullif(0.0, a) IS NULL", vec![t, t, f, f, f]),
            ("nullif(a, 0) IS NULL", vec![t, t, f, t, f]),
            ("nullif(a, 2.0) IS NULL", vec![f, f, t, t, f]),
        ] {
            let (name, got) = answers(&ctx, p).await;
            assert_eq!(got, want, "{p}");
            assert_eq!(name, answers(&plain, p).await.0, "{p}: the column's name");
        }
        for sql in ["SELECT CAST(nullif(a, 2.0) AS VARCHAR) FROM t WHERE i = 1", "SELECT CAST(CASE a WHEN 0.0 THEN a END AS VARCHAR) FROM t WHERE i = 1"] {
            let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
            let text = datafusion::arrow::util::display::array_value_to_string(batches[0].column(0), 0).unwrap();
            assert_eq!(text, "-0.0", "{sql}: the value as it was");
        }
    }

    /// The first column of `sql`'s rows, as text, and its name.
    async fn texts(ctx: &SessionContext, sql: &str) -> (String, Vec<String>) {
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        let name = batches[0].schema().field(0).name().clone();
        let rows = batches.iter().flat_map(|b| (0..b.num_rows()).map(|r| datafusion::arrow::util::display::array_value_to_string(b.column(0), r).unwrap())).collect();
        (name, rows)
    }

    /// A sort and a window tie -0.0 and 0.0, as Postgres and DuckDB do (`ZeroSorts`): `random_sql.py --seed 11` (12-06) had
    /// an `ORDER BY … LIMIT 1` give the -0.0 row. The rows keep their values, and a window column its name.
    #[tokio::test]
    async fn the_two_zeros_tie_in_a_sort_and_a_window() {
        let ctx = session(true);
        assert_eq!(texts(&ctx, "SELECT i FROM t ORDER BY a, i DESC LIMIT 2").await.1, ["2", "1"], "the zeros tie, then i decides");
        assert_eq!(texts(&ctx, "SELECT i FROM t ORDER BY CAST(a AS REAL) DESC, i").await.1, ["4", "3", "5", "1", "2"], "a REAL key, NULL first in DESC");
        assert_eq!(texts(&ctx, "SELECT rank() OVER (ORDER BY a) AS r FROM t ORDER BY i").await.1, ["1", "1", "4", "5", "3"], "one rank for the two zeros");
        assert_eq!(texts(&ctx, "SELECT count(*) OVER (PARTITION BY a) AS n FROM t ORDER BY i").await.1, ["2", "2", "1", "1", "1"], "one partition");
        assert_eq!(texts(&ctx, "SELECT a FROM t WHERE i < 3 ORDER BY a, i").await.1, ["-0.0", "0.0"], "the -0.0 kept as it was");
        let (name, _) = texts(&ctx, "SELECT * FROM (SELECT rank() OVER (ORDER BY a) FROM t)").await;
        assert!(name.starts_with("rank() ORDER BY [t.a ASC NULLS LAST]"), "the window's own name: {name}");
    }
}
