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

use datafusion::common::tree_node::Transformed;
use datafusion::common::{DFSchema, Result, ScalarValue};
use datafusion::logical_expr::expr::{Case, InList};
use datafusion::logical_expr::{Expr, ExprSchemable, LogicalPlan};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};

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

    /// A NaN is a NaN wherever values are matched, as Postgres has it, whatever its sign and bits: `inf - inf` has its sign set on
    /// x86, so by the bits it equalled `'NaN'` on ARM alone.
    #[tokio::test]
    async fn every_nan_is_one_value() {
        for (cores, frugal) in [(1, false), (4, false), (1, true), (4, true)] {
            every_nan_in(cores, frugal).await;
        }
    }

    /// `frugal`: as a query run again because memory ran out, its joins merge joins.
    async fn every_nan_in(cores: usize, frugal: bool) {
        let config = SessionConfig::new().with_target_partitions(cores);
        let ctx = crate::engine::session(config, Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default()));
        if frugal {
            crate::query::frugal(&ctx);
        }
        // (one NaN written, one of ∞ - ∞ and one of a negated NaN: each is the one NaN from where it is made on)
        let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int64, false), Field::new("x", DataType::Float64, true)]));
        let x = Float64Array::from(vec![Some(f64::INFINITY), Some(f64::INFINITY), Some(f64::INFINITY), Some(1.5), None]);
        let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5])) as ArrayRef, Arc::new(x)]).unwrap();
        ctx.register_batch("x", batch).unwrap();
        let made = "SELECT i, CASE i WHEN 1 THEN 'NaN' WHEN 2 THEN x - x WHEN 3 THEN -CAST('NaN' AS DOUBLE) ELSE x END AS a FROM x";
        let t = ctx.sql(made).await.unwrap().cache().await.unwrap();
        ctx.register_table("t", t.into_view()).unwrap();
        let (y, n, u) = ("true", "false", "");
        for (p, want) in [
            ("a = 'NaN'", [y, y, y, n, u]),
            ("a <> 'NaN'", [n, n, n, y, u]),
            ("a > 5", [y, y, y, n, u]),
            ("a < 'NaN'", [n, n, n, y, u]),
            ("a <= 5", [n, n, n, y, u]),
            ("CAST(a AS REAL) = 'NaN'", [y, y, y, n, u]),
            ("a IN ('NaN', 7)", [y, y, y, n, u]),
            ("a IN ('NaN', 0, 1.5)", [y, y, y, y, u]),
            ("a NOT IN ('NaN', 0, 7)", [n, n, n, y, u]),
            ("a IS DISTINCT FROM 'NaN'", [n, n, n, y, y]),
            ("CASE a WHEN 'NaN' THEN true ELSE false END", [y, y, y, n, n]),
            ("nullif(a, 'NaN') IS NULL", [y, y, y, n, y]),
            ("a = CAST('inf' AS DOUBLE) - CAST('inf' AS DOUBLE)", [y, y, y, n, u]),
            ("a IN (a + 1, i, -i, -a, 9)", [y, y, y, n, u]),
        ] {
            assert_eq!(texts(&ctx, &format!("SELECT {p} FROM t ORDER BY i")).await.1, want, "{p}");
        }
        for (sql, want) in [
            ("SELECT a, count(*) FROM t GROUP BY a", "3"),
            ("SELECT a, i > 0, count(*) FROM t GROUP BY 1, 2", "3"),
            ("SELECT DISTINCT a FROM t", "3"),
            ("SELECT DISTINCT CAST(a AS REAL) FROM t", "3"),
            ("SELECT DISTINCT [a] FROM t", "3"),
            ("SELECT a FROM t UNION SELECT -a FROM t WHERE i < 4", "3"),
            ("SELECT a FROM t INTERSECT SELECT -a FROM t WHERE i < 4", "1"),
            ("SELECT a FROM t EXCEPT SELECT -a FROM t WHERE i < 4", "2"),
            ("SELECT l.i FROM t l JOIN t r ON l.a = r.a", "10"),
            ("SELECT l.i FROM t l JOIN t r ON l.a = r.a AND l.a = -r.a", "9"),
            ("SELECT l.i FROM t l JOIN t r ON l.a = r.a AND l.i < r.i", "3"),
            ("SELECT l.i FROM t l LEFT JOIN t r ON l.a = -r.a", "11"),
            ("SELECT l.i FROM t l FULL JOIN t r ON l.a = CAST(r.a AS REAL) AND r.i <> 2", "10"),
            ("SELECT l.i FROM t l JOIN generate_series(1, 40) s(v) ON l.a < s.v", "39"),
            ("SELECT l.i FROM t l JOIN (SELECT v, CASE WHEN v < 9 THEN -l.a ELSE v END AS x FROM generate_series(1, 40) s(v), t l WHERE l.i = 1) r ON l.a < r.x", "40"),
            ("SELECT a FROM t EXCEPT ALL SELECT -a FROM t WHERE i < 3", "3"),
            ("SELECT a FROM t INTERSECT ALL SELECT -a FROM t WHERE i < 3", "2"),
            ("SELECT i FROM t WHERE a IN (SELECT -a FROM t WHERE i = 1)", "3"),
            ("SELECT i FROM t l WHERE NOT EXISTS (SELECT 1 FROM t r WHERE r.a = l.a AND r.i <> l.i)", "2"),
            ("SELECT a, max(i) FROM t GROUP BY a ORDER BY max(i) DESC LIMIT 4", "3"),
        ] {
            assert_eq!(texts(&ctx, &format!("SELECT count(*) FROM ({sql}) s")).await.1, [want], "{sql}");
        }
        assert_eq!(texts(&ctx, "SELECT count(DISTINCT a) FROM t").await.1, ["2"]);
        assert_eq!(texts(&ctx, "SELECT count(DISTINCT a) OVER () FROM t").await.1, ["2"; 5]);
        assert_eq!(texts(&ctx, "SELECT count(*) OVER (PARTITION BY a) FROM t ORDER BY i").await.1, ["3", "3", "3", "1", "1"]);
        assert_eq!(texts(&ctx, "SELECT max(a) || ' ' || min(a) FROM t").await.1, ["NaN 1.5"]);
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

    /// A sort and a window tie -0.0 and 0.0, as Postgres and DuckDB do (`sql_order`): `random_sql.py --seed 11` (12-06) had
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
