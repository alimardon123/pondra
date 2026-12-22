//! What Postgres's arrays do that DataFusion's lists don't, in every dialect of ours:
//!
//! - `ARRAY(SELECT …)`: the subquery's rows as one array, in its ORDER BY, its NULLs kept, `{}` where it has no row.
//!   sqlparser reads it as a call of `array` with a query for its arguments, and DataFusion's planner drops such arguments, so
//!   it was `array()`, an empty list, whatever the query said. The front writes it `pondra_rows((SELECT …))` (`of_rows`), so
//!   DataFusion plans the query as any scalar subquery (its names, its outer row's columns), and `Rows`, an analyzer rule,
//!   makes of it the aggregate that lists its rows. One place, so it is the same in a SELECT, a WHERE, a write, and inside
//!   another function.
//! - `x LIKE ANY (patterns)` and `ALL`, with ILIKE and NOT, over an array or a subquery's rows: `pondra_like_each`
//!   (`like_each` writes it).
//! - `a && b` of two arrays, whether they share an item, and a bare text beside an array read as an array
//!   (`tags && '{a,b}'`, `ids @> '{1}'`): `Operators`, a planner of operators.
//! - `x = ANY ('{1,2}')`, a bare text for an array of x's type: `in_texts`, a pass of the front.
//! - a text that isn't a literal cast to an array (`t::int[]`): `read`, in `casts::TextCasts`' walk.
use crate::one_row::beneath;
use crate::optimize::{expr_up, exprs_mapped, plans_up, settled, wants, Looks};
use crate::pg_functions::function;
use crate::zones::{item, worded};
use datafusion::arrow::array::{new_empty_array, Array, ArrayRef, AsArray, BooleanArray, Datum, ListArray, ListBuilder, Scalar, StringBuilder, UInt32Array};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::compute::kernels::comparison::{ilike, like, nilike, nlike};
use datafusion::arrow::compute::kernels::zip::zip;
use datafusion::arrow::compute::{and_kleene, cast, is_not_null, or_kleene, take};
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::error::ArrowError;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{exec_err, plan_err, Column, DFSchema, Result, ScalarValue};
use datafusion::functions_aggregate::expr_fn::array_agg;
use datafusion::functions_nested::extract::array_slice;
use datafusion::functions_nested::make_array::make_array_udf;
use datafusion::logical_expr::expr::{Cast, TryCast};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::logical_plan::{FetchType, Limit, SkipType};
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::{lit, ColumnarValue, Expr, ExprFunctionExt, ExprSchemable, LogicalPlan, LogicalPlanBuilder, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Subquery, Volatility};
use datafusion::optimizer::analyzer::AnalyzerRule;
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::{self, BinaryOperator};
use futures::future::BoxFuture;
use std::ops::ControlFlow;
use std::sync::{Arc, LazyLock};

/// What the front writes `ARRAY(…)` as, until `Rows` has read it.
const ROWS: &str = "pondra_rows";
/// What it writes `x LIKE ANY (…)` and its like as.
pub(crate) const EACH: &str = "pondra_like_each";

/// The functions the front writes, in a session.
pub fn register(ctx: &SessionContext) {
    let one = Signature::any(1, Volatility::Immutable);
    ctx.register_udf(function(ROWS, one, |t| DataType::new_list(t[0].clone(), true), |_, _| exec_err!("{ROWS} takes a subquery: write ARRAY(SELECT …)")));
    ctx.register_udf(ScalarUDF::new_from_impl(LikeEach(Signature::user_defined(Volatility::Immutable))));
}

// ---- In the front ----

/// Writes `ARRAY(SELECT …)` as `pondra_rows((SELECT …))`. Whether `e` was one.
pub(crate) fn of_rows(e: &mut ast::Expr) -> bool {
    let ast::Expr::Function(f) = e else { return false };
    if !matches!(f.args, ast::FunctionArguments::Subquery(_)) || crate::text::object(&f.name) != "array" {
        return false;
    }
    let ast::FunctionArguments::Subquery(q) = std::mem::replace(&mut f.args, ast::FunctionArguments::None) else { return false };
    *e = rows_of(q);
    true
}

fn rows_of(q: Box<ast::Query>) -> ast::Expr { crate::text::function(ROWS, vec![ast::Expr::Subquery(q)]) }

/// Writes `x LIKE ANY (p)`, `x NOT ILIKE ALL (p)`, `x ~~ ANY (p)` … as `pondra_like_each(x, op, 'any' or 'all', p)`, where
/// `op` is Postgres's name for the operator: `~~`, `~~*` for ILIKE, a `!` before it for NOT. `p` is an array, an array's
/// text (`'{a%,b%}'`), a subquery, or the list of patterns Spark and Snowflake take. Whether `e` was one.
pub(crate) fn like_each(e: &mut ast::Expr) -> anyhow::Result<bool> {
    use ast::Expr::{AllOp, AnyOp, ILike, Like};
    let insensitive = matches!(e, ILike { .. });
    let (op, all, x, patterns) = match e {
        Like { negated, any, expr, pattern, escape_char } | ILike { negated, any, expr, pattern, escape_char } => {
            let Some((all, patterns)) = called(pattern, *any) else { return Ok(false) };
            if escape_char.is_some() {
                return Err(crate::codes::coded("0A000", "LIKE ANY and LIKE ALL take no ESCAPE: write a backslash before a % or a _ that is one, as '50\\%'"));
            }
            (format!("{}~~{}", if *negated { "!" } else { "" }, if insensitive { "*" } else { "" }), all, expr, patterns)
        }
        AnyOp { left, compare_op, right, .. } if likes(compare_op) => (compare_op.to_string(), false, left, within(taken(right))),
        AllOp { left, compare_op, right } if likes(compare_op) => (compare_op.to_string(), true, left, within(taken(right))),
        _ => return Ok(false),
    };
    let word = |s: &str| ast::Expr::value(ast::Value::SingleQuotedString(s.to_string()));
    *e = crate::text::function(EACH, vec![taken(x), word(&op), word(if all { "all" } else { "any" }), list_of(patterns)?]);
    Ok(true)
}

fn likes(op: &BinaryOperator) -> bool { matches!(op, BinaryOperator::PGLikeMatch | BinaryOperator::PGILikeMatch | BinaryOperator::PGNotLikeMatch | BinaryOperator::PGNotILikeMatch) }

fn taken(e: &mut ast::Expr) -> ast::Expr { std::mem::replace(e, ast::Expr::value(ast::Value::Null)) }

/// A LIKE's patterns where they come after ANY (`any`), or after SOME or ALL, which sqlparser reads as calls of those names,
/// and whether after ALL. None: it has one pattern.
fn called(pattern: &mut ast::Expr, any: bool) -> Option<(bool, Vec<ast::Expr>)> {
    if any {
        return Some((false, within(taken(pattern))));
    }
    let ast::Expr::Function(f) = pattern else { return None };
    let all = match crate::text::object(&f.name).as_str() {
        "all" => true,
        "some" => false,
        _ => return None,
    };
    let ast::FunctionArguments::List(l) = &mut f.args else { return None };
    let value = |a| match a {
        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => Some(e),
        _ => None,
    };
    Some((all, l.args.drain(..).filter_map(value).collect()))
}

/// What the brackets of a LIKE's ANY, SOME or ALL hold first: its list of patterns, where that is a parameter (`pg_params`).
#[cfg(feature = "doors")]
pub(crate) fn patterns(like: &ast::Expr) -> Option<&ast::Expr> {
    let (ast::Expr::Like { any, pattern, .. } | ast::Expr::ILike { any, pattern, .. }) = like else { return None };
    match pattern.as_ref() {
        pattern if *any => Some(pattern),
        ast::Expr::Function(f) if ["all", "some"].contains(&crate::text::object(&f.name).as_str()) => crate::pg_trace::first_arg(f),
        _ => None,
    }
}

/// What stands in the brackets after an ANY or an ALL.
fn within(e: ast::Expr) -> Vec<ast::Expr> {
    match e {
        ast::Expr::Nested(e) => within(*e), // (Postgres reads `((SELECT …))` as `(SELECT …)`: its rows)
        ast::Expr::Tuple(items) => items,
        e => vec![e],
    }
}

/// Those as one array: a subquery's rows, a text read as an array's, an array as it is, or several patterns' own.
fn list_of(mut items: Vec<ast::Expr>) -> anyhow::Result<ast::Expr> {
    if items.len() != 1 {
        return Ok(crate::text::function("make_array", items));
    }
    let one = match items.remove(0) {
        ast::Expr::Subquery(q) => return Ok(rows_of(q)),
        one => one,
    };
    match crate::untyped::quoted(&one) {
        Some(text) => crate::pg_text::array_of(text, &crate::pg_text::text_list()),
        None => Ok(one),
    }
}

/// The front's look for `x = ANY ('{1,2}')` (`passes.rs`), an array's text for a type its place says (`in_texts`).
pub(crate) fn pass() -> crate::passes::Pass {
    let marks: Vec<&[&str]> = vec![&["any", "(", "'"], &["any", "(", "(", "'"], &["some", "(", "'"], &["some", "(", "(", "'"], &["all", "(", "'"], &["all", "(", "(", "'"]];
    crate::passes::Pass { name: "arrays.texts", order: 78, words: vec![], marks, literals: false, run: crate::passes::Run::Wants(any_text) }
}

fn any_text(sql: &str) -> bool {
    static ANY: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r"(?i)[=>]\s*(?:any|some|all)\s*\(\s*(?:\(\s*)?'").expect("a regex"));
    ANY.is_match(sql)
}

/// Its tree pass (`front::Trees`), before Postgres's casts, which read a uuid's and a jsonb's texts in an IN list.
pub(crate) fn tree_pass() -> crate::front::TreePass { crate::front::TreePass { name: "arrays.texts", order: 45, looks: &["arrays.texts"], run: tree } }

fn tree<'a>(_: &'a (dyn crate::front::Front + 'static), stmts: &'a mut [ast::Statement], _: &'a crate::front::Facts<'_>) -> BoxFuture<'a, anyhow::Result<bool>> {
    Box::pin(async move {
        let mut read = false;
        for s in stmts {
            let walked = crate::walk::visit_expressions_mut(s, |e| match in_texts(e) {
                Ok(was) => {
                    read |= was;
                    ControlFlow::Continue(())
                }
                Err(e) => ControlFlow::Break(e),
            });
            if let ControlFlow::Break(e) = walked {
                return Err(e);
            }
        }
        Ok(read)
    })
}

/// Writes `x = ANY ('{1,2}')` as `x IN ('1', '2')` and `x <> ALL ('{1,2}')` as its NOT IN, whose texts are read as x's type, as
/// Postgres reads the array's. Over `'{}'`, which psycopg sends for a list of nothing, they are false and true for any x, a
/// NULL too. Whether `e` was one.
fn in_texts(e: &mut ast::Expr) -> anyhow::Result<bool> {
    let (x, list, negated) = match e {
        ast::Expr::AnyOp { left, compare_op: BinaryOperator::Eq, right, .. } => (left, right, false),
        ast::Expr::AllOp { left, compare_op: BinaryOperator::NotEq, right } => (left, right, true),
        _ => return Ok(false),
    };
    let Some(text) = crate::untyped::quoted(list) else { return Ok(false) };
    let list: Vec<ast::Expr> = crate::casts::list_literal(text)?.into_iter().map(|i| ast::Expr::value(i.map_or(ast::Value::Null, ast::Value::SingleQuotedString))).collect();
    let x = Box::new(taken(x));
    *e = match list.is_empty() {
        // (x still read, so an unknown column is refused)
        true => {
            let op = if negated { BinaryOperator::Or } else { BinaryOperator::And };
            let known = Box::new(ast::Expr::value(ast::Value::Boolean(negated)));
            ast::Expr::Nested(Box::new(ast::Expr::BinaryOp { left: Box::new(ast::Expr::IsNull(x)), op, right: known }))
        }
        false => ast::Expr::InList { expr: x, list, negated },
    };
    Ok(true)
}

/// Writes `e` as the front would where it is one of the three above, for a statement planned for its parameters' types alone
/// (`pg_params`), which no pass reads. Whether it was one.
#[cfg(any(feature = "doors", test))]
pub(crate) fn as_front(e: &mut ast::Expr) -> anyhow::Result<bool> { Ok(in_texts(e)? || of_rows(e) || like_each(e)?) }

/// What one of the calls above was written for, in a stored text said in Postgres's words again (`pg_casts::in_postgres`).
pub(crate) fn as_written(f: &ast::Function) -> Option<ast::Expr> {
    let ast::FunctionArguments::List(l) = &f.args else { return None };
    let at = |i: usize| match l.args.get(i) {
        Some(ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e))) => Some(e),
        _ => None,
    };
    match crate::text::object(&f.name).as_str() {
        ROWS => {
            let ast::Expr::Subquery(q) = at(0)? else { return None };
            let mut e = crate::text::function("ARRAY", vec![]);
            if let ast::Expr::Function(f) = &mut e {
                f.args = ast::FunctionArguments::Subquery(q.clone());
            }
            Some(e)
        }
        EACH => {
            let compare_op = match crate::untyped::quoted(at(1)?)? {
                "~~" => BinaryOperator::PGLikeMatch,
                "~~*" => BinaryOperator::PGILikeMatch,
                "!~~" => BinaryOperator::PGNotLikeMatch,
                _ => BinaryOperator::PGNotILikeMatch,
            };
            let (left, right) = (Box::new(at(0)?.clone()), Box::new(at(3)?.clone()));
            Some(match crate::untyped::quoted(at(2)?)? {
                "all" => ast::Expr::AllOp { left, compare_op, right },
                _ => ast::Expr::AnyOp { left, compare_op, right, is_some: false },
            })
        }
        _ => None,
    }
}

// ---- A subquery's rows ----

/// The analyzer rule that reads `pondra_rows((SELECT …))`: the subquery with its rows gathered by an `array_agg`, in its
/// ORDER BY. It runs before the rules on scalar subqueries (`lateral`, `lifted`, `one_row`), which then see one that is
/// aggregated, whatever it reads of the outer row.
#[derive(Debug)]
pub struct Rows;

/// Whether `e` is `pondra_rows` of a subquery (the rule's look, and its skip).
fn asked(e: &Expr) -> bool { matches!(e, Expr::ScalarFunction(f) if f.func.name() == ROWS && matches!(f.args[..], [Expr::ScalarSubquery(_)])) }

impl Looks for Rows {
    fn looks_in(&self, e: &Expr, _: &ConfigOptions) -> bool { asked(e) }
}

impl AnalyzerRule for Rows {
    fn name(&self) -> &str { "pondra_rows" }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        plans_up(plan, &mut |plan| {
            if !wants(self, &plan, config) {
                return Ok(Transformed::no(plan));
            }
            let names = NamePreserver::new(&plan);
            let t = exprs_mapped(plan, &mut |e| {
                let name = names.save(&e);
                let e = expr_up(e, &mut |e| match e {
                    Expr::ScalarFunction(mut f) if f.func.name() == ROWS => match f.args.pop() {
                        Some(Expr::ScalarSubquery(s)) => Ok(Transformed::yes(gathered(s)?)),
                        other => {
                            f.args.extend(other);
                            Ok(Transformed::no(Expr::ScalarFunction(f)))
                        }
                    },
                    e => Ok(Transformed::no(e)),
                })?;
                Ok(e.update_data(|e| name.restore(e)))
            })?;
            if t.transformed { t.map_data(settled) } else { Ok(t) }
        })
    }
}

/// `s`'s rows as one array: `(SELECT array_agg(v ORDER BY …) FROM …)`, `{}` where that is NULL (`or_empty`). The aggregate
/// stands on what the ORDER BY sorts, under the subquery's own projection: DataFusion joins such a one to the outer row by the
/// `=`s of its WHERE, and a sort between them would keep it from it. A LIMIT is taken first, or, where the subquery reads the
/// outer row, for which DataFusion has no join, cut from the whole array. A subquery of always one row (`ARRAY(SELECT max(x) …)`)
/// is that row's array, NULL or not: joined to an outer row it finds nothing for, an aggregate of it would say no row.
fn gathered(s: Subquery) -> Result<Expr> {
    if one_row(&s.subquery) {
        return Ok(make_array_udf().call(vec![Expr::ScalarSubquery(s)]));
    }
    let (qualifier, field) = s.subquery.schema().qualified_field(0);
    let (plan, v) = beneath(s.subquery.as_ref().clone(), Expr::Column(Column::from((qualifier, field))))?;
    let (limit, plan, v) = match plan {
        LogicalPlan::Limit(l) => {
            let (plan, v) = beneath(l.input.as_ref().clone(), v)?;
            (Some(l), plan, v)
        }
        plan => (None, plan, v),
    };
    let (sorted, order) = match &plan {
        LogicalPlan::Sort(sort) if sort.fetch.is_none() => (sort.input.as_ref().clone(), sort.expr.clone()),
        plan => (plan.clone(), vec![]),
    };
    let cut = limit.as_ref().filter(|_| !s.outer_ref_columns.is_empty()).and_then(kept);
    let from = match limit {
        Some(l) if cut.is_none() => LogicalPlan::Limit(Limit { input: Arc::new(plan), ..l }),
        _ => sorted,
    };
    let one = LogicalPlanBuilder::from(from).aggregate(Vec::<Expr>::new(), vec![array_agg(v).order_by(order).build()?.alias(LISTED)])?.build()?;
    let one = Expr::ScalarSubquery(Subquery { subquery: Arc::new(one), outer_ref_columns: s.outer_ref_columns, spans: s.spans });
    let one = match cut {
        Some((first, last)) => array_slice(one, lit(first), lit(last), None),
        None => one,
    };
    Ok(or_empty().call(vec![one]))
}

/// What the array's column is called in the aggregate `gathered` makes: a name of its own, beside the columns the join adds.
const LISTED: &str = "__pondra_rows";

/// The first and the last item, from 1, that a LIMIT and an OFFSET of numbers keep (-1: to the end).
fn kept(l: &Limit) -> Option<(i64, i64)> {
    let (Ok(SkipType::Literal(skip)), Ok(FetchType::Literal(fetch))) = (l.get_skip_type(), l.get_fetch_type()) else { return None };
    let skip = i64::try_from(skip).ok()?;
    let last = fetch.map_or(Some(-1), |n| skip.checked_add(i64::try_from(n).ok()?))?;
    Some((skip + 1, last))
}

/// Whether `p` gives one row, whatever its tables hold: an aggregate with no GROUP BY, or a SELECT with no FROM and no WHERE.
fn one_row(p: &LogicalPlan) -> bool {
    match p {
        LogicalPlan::Projection(x) => one_row(&x.input),
        LogicalPlan::SubqueryAlias(x) => one_row(&x.input),
        LogicalPlan::Sort(x) => one_row(&x.input),
        LogicalPlan::Aggregate(a) => a.group_expr.is_empty(),
        LogicalPlan::EmptyRelation(r) => r.produce_one_row,
        _ => false,
    }
}

/// `pondra_or_empty`, built for each plan that needs it: not registered in any session, as `one_row`'s isn't, so no SQL names it.
fn or_empty() -> ScalarUDF { ScalarUDF::new_from_impl(OrEmpty(Signature::any(1, Volatility::Immutable))) }

/// `pondra_or_empty(l)`: the list, an empty one where it is NULL. Not `coalesce`, which DataFusion writes out as a CASE that
/// works the subquery out twice.
#[derive(Debug, PartialEq, Eq, Hash)]
struct OrEmpty(Signature);

impl ScalarUDFImpl for OrEmpty {
    fn name(&self) -> &str { "pondra_or_empty" }

    fn signature(&self) -> &Signature { &self.0 }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> { Ok(types[0].clone()) }

    /// (A subquery that reads no outer row is one value for every row, and stays one: a column of it would be a copy a row.)
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let filled = |l: &ArrayRef| -> Result<ArrayRef> {
            let DataType::List(of) = l.data_type() else { return exec_err!("pondra_or_empty takes a list, not {}", l.data_type()) };
            let none = ListArray::try_new(Arc::clone(of), OffsetBuffer::from_lengths([0]), new_empty_array(of.data_type()), None)?;
            Ok(zip(&is_not_null(l)?, l, &Scalar::new(none))?)
        };
        Ok(match &args.args[0] {
            ColumnarValue::Scalar(v) if v.is_null() => ColumnarValue::Scalar(ScalarValue::try_from_array(&filled(&v.to_array()?)?, 0)?),
            ColumnarValue::Array(l) if l.null_count() > 0 => ColumnarValue::Array(filled(l)?),
            l => l.clone(),
        })
    }
}

// ---- LIKE ANY and LIKE ALL ----

/// `pondra_like_each(x, op, 'any' or 'all', patterns)` (`like_each`): `x op p` for each pattern, as one answer. As Postgres has
/// it: true or false as soon as one pattern says so, else NULL where x or a pattern is; ANY of no pattern is false, ALL of none
/// true, and NULL patterns are NULL.
#[derive(Debug, PartialEq, Eq, Hash)]
struct LikeEach(Signature);

type Matches = fn(&dyn Datum, &dyn Datum) -> std::result::Result<BooleanArray, ArrowError>;

impl ScalarUDFImpl for LikeEach {
    fn name(&self) -> &str { EACH }

    fn signature(&self) -> &Signature { &self.0 }

    /// Texts and lists of them, of x's own text type. Others are left as they are, for `return_type` to refuse: DataFusion makes
    /// a text of an error from here, its code and all.
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let [x, .., patterns] = types else { return plan_err!("{EACH} takes a text, an operator, any or all, and patterns") };
        let x = match x {
            DataType::Dictionary(_, x) => x.as_ref(),
            DataType::Null => &DataType::Utf8,
            x => x,
        };
        let texts = patterns.is_null() || item(patterns).is_some_and(|t| t.is_null() || worded(t));
        Ok(match worded(x) && texts {
            true => vec![x.clone(), DataType::Utf8, DataType::Utf8, DataType::new_list(x.clone(), true)],
            false => types.to_vec(),
        })
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        let refused = |code, words: String| Err(crate::codes::for_datafusion(crate::codes::coded(code, words)));
        match (&types[0], types.last().and_then(item)) {
            (x, Some(p)) if worded(x) && worded(p) => Ok(DataType::Boolean),
            (x, Some(p)) => refused("42883", format!("operator does not exist: {} ~~ {}", crate::type_names::type_of(x), crate::type_names::type_of(p))),
            (_, None) => refused("42809", "op ANY/ALL (array) requires array on right side".into()),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [x, op, which, patterns] = &args.args[..] else { return exec_err!("{EACH} takes four arguments") };
        let is = |v: &ColumnarValue, s: &str| matches!(v, ColumnarValue::Scalar(v) if v.try_as_str().flatten() == Some(s));
        let matches: Matches = match () {
            _ if is(op, "~~") => like,
            _ if is(op, "~~*") => ilike,
            _ if is(op, "!~~") => nlike,
            _ => nilike,
        };
        let any = is(which, "any");
        let x = x.to_array(args.number_rows)?;
        let answer = match patterns {
            ColumnarValue::Scalar(p) => by_all(&x, p.to_array()?.as_list::<i32>(), matches, any)?,
            ColumnarValue::Array(p) => by_own(&x, p.as_list::<i32>(), matches, any)?,
        };
        Ok(ColumnarValue::Array(Arc::new(answer)))
    }
}

/// Every text of `x` against the one row of `patterns`, a pattern at a time.
fn by_all(x: &ArrayRef, patterns: &ListArray, matches: Matches, any: bool) -> Result<BooleanArray> {
    if patterns.is_null(0) {
        return Ok(BooleanArray::new_null(x.len()));
    }
    let (patterns, mut answer) = (patterns.value(0), BooleanArray::from(vec![!any; x.len()]));
    for i in 0..patterns.len() {
        let one = matches(x, &Scalar::new(patterns.slice(i, 1)))?;
        answer = if any { or_kleene(&answer, &one)? } else { and_kleene(&answer, &one)? };
    }
    Ok(answer)
}

/// Each text of `x` against its own row's patterns: every pair in one go, then each row's answers as one.
fn by_own(x: &ArrayRef, patterns: &ListArray, matches: Matches, any: bool) -> Result<BooleanArray> {
    let ends = patterns.value_offsets();
    let (mut rows, mut places) = (vec![], vec![]);
    for i in (0..patterns.len()).filter(|&i| patterns.is_valid(i)) {
        for place in ends[i]..ends[i + 1] {
            rows.push(i as u32);
            places.push(place as u32);
        }
    }
    let pairs = matches(&take(x, &UInt32Array::from(rows), None)?, &take(patterns.values(), &UInt32Array::from(places), None)?)?;
    let mut pairs = pairs.iter();
    let one = |i: usize| {
        if patterns.is_null(i) {
            return None;
        }
        let (mut said, mut unknown) = (false, false);
        for pair in pairs.by_ref().take((ends[i + 1] - ends[i]) as usize) {
            said |= pair == Some(any);
            unknown |= pair.is_none();
        }
        if said { Some(any) } else if unknown { None } else { Some(!any) }
    };
    Ok((0..patterns.len()).map(one).collect())
}

// ---- Operators, and a text read as an array ----

/// The planner of `&&` over arrays, and of a bare text beside an array, which is of the array's type (`tags @> '{a}'`), as
/// `'2024-01-01'` beside a DATE is one.
#[derive(Debug)]
pub struct Operators;

impl ExprPlanner for Operators {
    fn plan_binary_op(&self, mut e: RawBinaryExpr, schema: &DFSchema) -> Result<PlannerResult<RawBinaryExpr>> {
        use BinaryOperator::{ArrowAt, AtArrow, Eq, Gt, GtEq, Lt, LtEq, NotEq, PGOverlap, StringConcat};
        if matches!(e.op, Eq | NotEq | Lt | LtEq | Gt | GtEq | AtArrow | ArrowAt | PGOverlap | StringConcat) {
            let (left, right) = (array_text(&e.left), array_text(&e.right));
            let read = match (left, right) {
                (None, Some(text)) => (None, beside(text, &e.left, schema)?),
                (Some(text), None) => (beside(text, &e.right, schema)?, None),
                _ => (None, None),
            };
            e.left = read.0.unwrap_or(e.left);
            e.right = read.1.unwrap_or(e.right);
        }
        if e.op != PGOverlap || ![&e.left, &e.right].iter().any(|x| x.get_type(schema).is_ok_and(|t| item(&t).is_some())) {
            return Ok(PlannerResult::Original(e));
        }
        Ok(PlannerResult::Planned(crate::duck_lists::has_any().call(vec![e.left, e.right])))
    }
}

/// A bare text that may be an array's.
fn array_text(e: &Expr) -> Option<&str> {
    match e {
        Expr::Literal(ScalarValue::Utf8(Some(s)), _) if s.trim_start().starts_with('{') => Some(s),
        _ => None,
    }
}

/// `text` as an array of `other`'s type, where that is an array.
fn beside(text: &str, other: &Expr, schema: &DFSchema) -> Result<Option<Expr>> {
    match other.get_type(schema) {
        Ok(t @ (DataType::List(_) | DataType::FixedSizeList(..))) => crate::untyped::typed(text, &t).map(Some),
        _ => Ok(None),
    }
}

/// Whether `e` is a cast to a list: `casts::TextCasts`' look for `read`.
pub(crate) fn to_list(e: &Expr) -> bool { matches!(e, Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. }) if item(field.data_type()).is_some()) }

/// A cast of a text to a list as a cast of the list of the texts it holds, `t::int[]` as `'{1,2}'::int[]` is
/// (`pg_text::array_literals`): Arrow's cast made a list of the one text. Each item is then read as a lone text of its type is.
pub(crate) fn read(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let (Expr::Cast(Cast { expr, .. }) | Expr::TryCast(TryCast { expr, .. })) = &e else { return Ok(Transformed::no(e)) };
    if !to_list(&e) || !expr.get_type(schema).is_ok_and(|t| worded(&t)) {
        return Ok(Transformed::no(e));
    }
    let (name, lenient) = if matches!(e, Expr::TryCast(_)) { ("pondra_try_list_text", true) } else { ("pondra_list_text", false) };
    let listed = function(name, Signature::any(1, Volatility::Immutable), |_| DataType::new_list(DataType::Utf8, true), move |a, _| lists_of(&a[0], lenient));
    Ok(Transformed::yes(crate::casts::recast(e, |v| listed.call(vec![v]))))
}

/// Each text of `a` as the list `casts::list_literal` reads: a malformed one refused (22P02), or NULL where `lenient`.
fn lists_of(a: &ArrayRef, lenient: bool) -> Result<ArrayRef> {
    let texts = cast(a, &DataType::Utf8)?;
    let mut lists = ListBuilder::new(StringBuilder::new());
    for text in texts.as_string::<i32>() {
        let items = match text.map(crate::casts::list_literal) {
            Some(Err(e)) if !lenient => return Err(crate::codes::for_datafusion(e)),
            Some(Ok(items)) => Some(items),
            _ => None,
        };
        let some = items.is_some();
        items.into_iter().flatten().for_each(|i| lists.values().append_option(i));
        lists.append(some);
    }
    Ok(Arc::new(lists.finish()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::SessionConfig;
    use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};

    /// A session as a node's (`engine::session`), with `w(id)`: 1, 2, 3, and `l(u, v, k)`: rows of 1 and 2, one's v NULL.
    async fn session() -> SessionContext {
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        for (name, rows) in [("w(id)", "(1), (2), (3)"), ("l(u, v, k)", "(1, 'b', 2), (1, 'a', 1), (1, NULL, 3), (2, 'c', 1)")] {
            let table = name.split('(').next().unwrap();
            ctx.sql(&format!("CREATE TABLE {table} AS SELECT * FROM (VALUES {rows}) AS {name}")).await.unwrap().collect().await.unwrap();
        }
        ctx
    }

    /// `sql` as the front writes it: its array literals, `= ANY ('{…}')`, then its other forms and `ARRAY[…]`.
    fn written(sql: &str) -> anyhow::Result<String> {
        let mut stmt = Parser::parse_sql(&GenericDialect {}, sql)?.remove(0);
        crate::pg_text::array_literals(&mut stmt)?;
        let form = |e: &mut ast::Expr| -> anyhow::Result<()> {
            if as_front(e)? {
                return Ok(());
            }
            if let ast::Expr::Array(a) = e {
                *e = crate::text::function("make_array", std::mem::take(&mut a.elem));
            }
            Ok(())
        };
        match crate::walk::visit_expressions_mut(&mut stmt, |e| form(e).map_or_else(ControlFlow::Break, ControlFlow::Continue)) {
            ControlFlow::Break(e) => Err(e),
            ControlFlow::Continue(()) => Ok(crate::text::sql(&stmt)),
        }
    }

    /// `sql`'s rows, sorted: each its columns' texts, a boolean's t or f and a NULL's none, `,` between them and `|` between the
    /// rows; or the refusal's SQLSTATE and words.
    async fn answer(ctx: &SessionContext, sql: &str) -> Result<String, String> {
        let rows = async { anyhow::Ok(crate::engine::sql(ctx, &written(sql)?).await?.collect().await?) }.await.map_err(|e| format!("{} {}", crate::codes::of(&e), crate::codes::words(&e)))?;
        let mut out = vec![];
        for b in rows {
            let text = |c: &ArrayRef, r: usize| -> String {
                let t = array_value_to_string(c, r).unwrap();
                if *c.data_type() == DataType::Boolean { t.chars().take(1).collect() } else { t }
            };
            out.extend((0..b.num_rows()).map(|r| b.columns().iter().map(|c| text(c, r)).collect::<Vec<_>>().join(",")));
        }
        out.sort();
        Ok(out.join("|"))
    }

    async fn check(cases: &[(&str, &str)]) {
        let ctx = session().await;
        for (sql, wanted) in cases {
            assert_eq!(answer(&ctx, sql).await.as_deref(), Ok(*wanted), "{sql}");
        }
    }

    /// `sql` is refused with `code` and words that hold `said`.
    async fn refused(ctx: &SessionContext, sql: &str, code: &str, said: &str) {
        let e = answer(ctx, sql).await.expect_err(sql);
        assert!(e.starts_with(code) && e.contains(said), "{sql}: {e}");
    }

    /// Every answer is Postgres 16's: the rows in the subquery's own order, NULLs kept, none an empty array and not a NULL, read
    /// for each outer row, wherever an array may stand.
    #[tokio::test]
    async fn an_array_of_a_subquery_is_its_rows() {
        check(&[
            ("SELECT array_to_string(ARRAY(SELECT v FROM l ORDER BY k, v), ',', 'NULL')", "a,c,b,NULL"),
            ("SELECT array_to_string(ARRAY(SELECT v FROM l ORDER BY k DESC, v), ',', 'NULL')", "NULL,b,a,c"),
            ("SELECT cardinality(ARRAY(SELECT v FROM l WHERE k > 9))", "0"),
            ("SELECT cardinality(ARRAY(SELECT v FROM l))", "4"),
            ("SELECT w.id, array_to_string(ARRAY(SELECT l.v FROM l WHERE l.u = w.id ORDER BY l.k DESC), ',', 'NULL') FROM w", "1,NULL,b,a|2,c|3,"),
            ("SELECT w.id, cardinality(ARRAY(SELECT l.v FROM l WHERE l.u = w.id)) FROM w", "1,3|2,1|3,0"),
            ("SELECT w.id, array_to_string(ARRAY(SELECT l.k FROM l WHERE l.u = w.id ORDER BY l.k DESC LIMIT 2), ',') FROM w", "1,3,2|2,1|3,"),
            ("SELECT w.id, array_to_string(ARRAY(SELECT l.k FROM l WHERE l.u = w.id ORDER BY l.k OFFSET 1), ',') FROM w", "1,2,3|2,|3,"),
            ("SELECT w.id, array_to_string(ARRAY(SELECT l.k FROM l WHERE l.u = w.id ORDER BY l.k LIMIT 1 OFFSET 1), ',') FROM w", "1,2|2,|3,"),
            ("SELECT w.id, cardinality(ARRAY(SELECT l.k FROM l WHERE l.u = w.id LIMIT 0)) FROM w", "1,0|2,0|3,0"),
            ("SELECT array_to_string(ARRAY(SELECT k FROM l ORDER BY k DESC, v LIMIT 2), ',')", "3,2"),
            ("SELECT cardinality(ARRAY(SELECT k FROM l LIMIT 3))", "3"),
            ("SELECT array_to_string(ARRAY(SELECT DISTINCT k FROM l ORDER BY k), ',')", "1,2,3"),
            ("SELECT w.id, array_to_string(ARRAY(SELECT DISTINCT l.u FROM l WHERE l.u = w.id), ',') FROM w", "1,1|2,2|3,"),
            ("SELECT array_to_string(ARRAY(SELECT count(*) FROM l GROUP BY u ORDER BY 1 DESC), ',')", "3,1"),
            ("SELECT w.id, array_to_string(ARRAY(SELECT max(l.k) FROM l WHERE l.u = w.id), ',', 'NULL') FROM w", "1,3|2,1|3,NULL"),
            ("SELECT w.id, array_to_string(ARRAY(SELECT count(*) FROM l WHERE l.u = w.id), ',', 'NULL') FROM w", "1,3|2,1|3,0"),
            ("SELECT array_to_string(ARRAY(SELECT max(k) FROM l WHERE k > 9), ',', 'NULL')", "NULL"),
            ("SELECT array_to_string(ARRAY(SELECT 1 UNION ALL SELECT 2 ORDER BY 1 DESC), ',')", "2,1"),
            ("SELECT w.id, array_to_string(ARRAY(SELECT w.id + 1), ',') FROM w", "1,2|2,3|3,4"),
            ("SELECT array_to_string(ARRAY(WITH q AS (SELECT k * 2 AS d FROM l) SELECT d FROM q ORDER BY d), ',')", "2,2,4,6"),
            ("SELECT array_to_string(ARRAY(SELECT s.d FROM (SELECT k + 1 AS d, v FROM l) s ORDER BY s.v, s.d), ',')", "2,3,2,4"),
            ("SELECT id FROM w WHERE id = ANY (ARRAY(SELECT u FROM l))", "1|2"),
            ("SELECT id FROM w WHERE id <> ALL (ARRAY(SELECT u FROM l))", "3"),
            ("SELECT id FROM w WHERE cardinality(ARRAY(SELECT 1 FROM l WHERE l.u = w.id)) > 1", "1"),
            ("SELECT unnest(ARRAY(SELECT k FROM l ORDER BY k, v))", "1|1|2|3"),
            ("SELECT x FROM unnest(ARRAY(SELECT k FROM l)) AS t(x) WHERE x > 1", "2|3"),
            ("SELECT w.id, array_to_string(ARRAY(SELECT l.k FROM l WHERE l.u = w.id AND l.k = ANY (ARRAY(SELECT i.id FROM w i WHERE i.id < 3)) ORDER BY 1), ',') FROM w", "1,1,2|2,1|3,"),
            ("SELECT array_to_string(ARRAY(SELECT a.id * b.id FROM w a JOIN w b ON b.id > a.id ORDER BY 1), ',')", "2,3,6"),
            ("SELECT u, array_to_string(ARRAY(SELECT w.id FROM w WHERE w.id = l.u), ',') FROM l GROUP BY u", "1,1|2,2"),
        ]).await;
    }

    /// An empty one is an array of its column's type, and a name that isn't there is refused by name, where it was `{}`.
    #[tokio::test]
    async fn an_array_of_a_subquery_has_its_columns_type_and_refuses_unknown_names() {
        let ctx = session().await;
        let of = |sql: &str| format!("SELECT arrow_typeof(ARRAY({sql})) = arrow_typeof(make_array(v)) FROM l LIMIT 1");
        assert_eq!(answer(&ctx, &of("SELECT v FROM l WHERE k > 9")).await.as_deref(), Ok("t"));
        assert_eq!(answer(&ctx, &of("SELECT k FROM l WHERE k > 9")).await.as_deref(), Ok("f"));
        refused(&ctx, "SELECT ARRAY(SELECT nope FROM l)", "42703", "nope").await;
        refused(&ctx, "SELECT w.id FROM w WHERE cardinality(ARRAY(SELECT l.k FROM l WHERE l.u = w.nope)) > 0", "42703", "nope").await;
        refused(&ctx, "SELECT ARRAY(SELECT v FROM nosuch)", "42P01", "nosuch").await;
        refused(&ctx, "SELECT ARRAY(SELECT v, k FROM l)", "42601", "one column").await;
    }

    /// Postgres 16's answers, a NULL's three values among them.
    #[tokio::test]
    async fn like_any_and_like_all_ask_each_pattern() {
        check(&[
            ("SELECT 'abc' LIKE ANY ('{x%,a%}'), 'abc' LIKE ALL ('{x%,a%}'), 'abc' LIKE ALL ('{%c,a%}'), 'abc' LIKE SOME ('{A%}'), 'abc' ILIKE ANY ('{A%}'), 'abc' ILIKE ALL ('{A%,%C}')", "t,f,t,f,t,t"),
            ("SELECT 'abc' NOT LIKE ANY ('{x%,a%}'), 'abc' NOT LIKE ALL ('{x%,a%}'), 'abc' NOT LIKE ALL ('{x%,y%}'), 'abc' NOT ILIKE ALL ('{X%,A%}')", "t,f,t,f"),
            ("SELECT 'abc' LIKE ANY ('{x%,NULL}'), 'abc' LIKE ANY ('{a%,NULL}'), 'abc' LIKE ALL ('{x%,NULL}'), 'abc' LIKE ALL ('{a%,NULL}')", ",t,f,"),
            ("SELECT 'abc' LIKE ANY ('{}'), 'abc' LIKE ALL ('{}'), NULL::text LIKE ANY ('{}'), NULL::text LIKE ANY ('{a}'), 'a' LIKE ANY (NULL::text[]), 'a' LIKE ALL (NULL::text[])", "f,t,f,,,"),
            ("SELECT 'abc' ~~ ANY (ARRAY['x%', 'a%']), 'abc' ~~* SOME (ARRAY['A%']), 'abc' !~~ ALL (ARRAY['x%', 'a%']), 'abc' !~~* ALL (ARRAY['X%'])", "t,t,f,t"),
            ("SELECT v FROM l WHERE v LIKE ANY (ARRAY['a%', 'c%'])", "a|c"),
            ("SELECT v FROM l WHERE v NOT LIKE ALL (ARRAY['a%', 'c%'])", "b"),
            ("SELECT k, v LIKE ANY (ARRAY['a%', NULL]) FROM l WHERE u = 1", "1,t|2,|3,"),
            ("SELECT k, 'a' LIKE ANY (ARRAY[v, 'x%']), v LIKE ALL (ARRAY[v, 'b']) FROM l WHERE u = 1", "1,t,f|2,f,t|3,,"),
            ("SELECT v FROM l WHERE v LIKE ANY (SELECT v FROM l WHERE k = 1)", "a|c"),
            ("SELECT v FROM l WHERE v LIKE ANY (ARRAY(SELECT v || '%' FROM l WHERE k < 3))", "a|b|c"),
            ("SELECT w.id FROM w WHERE 'b' LIKE ANY (ARRAY(SELECT l.v FROM l WHERE l.u = w.id))", "1"),
            ("SELECT 'abc' LIKE ANY ('x%', 'a%'), 'abc' LIKE ALL ('x%', 'a%')", "t,f"), // (Spark's and Snowflake's list)
        ]).await;
        let ctx = session().await;
        refused(&ctx, "SELECT k LIKE ANY ('{a}') FROM l", "42883", "operator does not exist").await;
        refused(&ctx, "SELECT v LIKE ANY (ARRAY[1]) FROM l", "42883", "operator does not exist").await;
        refused(&ctx, "SELECT v LIKE ANY (v) FROM l", "42809", "op ANY/ALL (array) requires array on right side").await;
        refused(&ctx, "SELECT v LIKE ANY ('a') FROM l", "22P02", "malformed array literal").await;
        refused(&ctx, "SELECT v LIKE ANY ('{a}') ESCAPE 'x' FROM l", "0A000", "ESCAPE").await;
    }

    /// Postgres 16's answers: a text beside an array, or after `= ANY`, is an array of its type.
    #[tokio::test]
    async fn arrays_overlap_and_a_text_beside_one_is_an_array() {
        check(&[
            ("SELECT id FROM w WHERE id = ANY ('{1,3}')", "1|3"),
            ("SELECT id FROM w WHERE id = ANY ('{}')", ""),
            ("SELECT id FROM w WHERE id <> ALL ('{1,3}')", "2"),
            ("SELECT id FROM w WHERE id <> ALL ('{}')", "1|2|3"),
            ("SELECT id FROM w WHERE id = SOME (('{2,NULL}'))", "2"),
            ("SELECT id FROM w WHERE id <> ALL ('{2,NULL}')", ""),
            ("SELECT NULL::int = ANY ('{}'), NULL::int <> ALL ('{}'), 1 = ANY ('{NULL}')", "f,t,"),
            ("SELECT ARRAY[1, 2] && ARRAY[2, 3], ARRAY[1, 2] && ARRAY[3], ARRAY[1, NULL] && ARRAY[NULL, 2], ARRAY[1, 2] && '{2}', '{5}' && ARRAY[1, 2], ARRAY[1] && '{}'", "t,f,f,t,f,f"),
            ("SELECT ARRAY['a', 'b'] && '{b,c}', ARRAY['a'] && ARRAY['A'], NULL::int[] && ARRAY[1], ARRAY[1] && NULL", "t,f,,"),
            ("SELECT ARRAY[1, 2] = '{1,2}', '{1,2}' <> ARRAY[1, 2], ARRAY[1, 2] @> '{1}', '{2}' <@ ARRAY[1, 2], ARRAY['a'] @> '{b}'", "t,f,t,t,f"),
            (r#"SELECT array_to_string(ARRAY['a'] || '{b,"c d"}', '|'), array_to_string('{1}' || ARRAY[2, 3], '|')"#, "a|b|c d,1|2|3"),
            ("SELECT w.id, ARRAY(SELECT l.k FROM l WHERE l.u = w.id) && ARRAY[3] FROM w", "1,t|2,f|3,f"),
        ]).await;
        let ctx = session().await;
        refused(&ctx, "SELECT ARRAY[1, 2] && '{x}'", "22P02", "x").await;
        refused(&ctx, "SELECT id FROM w WHERE id = ANY ('1')", "22P02", "malformed array literal").await;
        refused(&ctx, "SELECT id FROM w WHERE nope = ANY ('{}')", "42703", "nope").await;
    }

    /// Postgres 16's answers: a column's text cast to an array is read as an array literal is, each item as its type reads a
    /// text (it was a list of the one text). TRY_CAST, which Postgres hasn't, is NULL for a malformed one.
    #[tokio::test]
    async fn a_text_cast_to_an_array_is_read_as_one() {
        check(&[
            ("SELECT array_to_string(t::int[], ',', 'NULL') FROM (VALUES ('{1,2,NULL}'), ('{}'), (NULL)) AS s(t)", "||1,2,NULL"),
            (r#"SELECT array_to_string(t::text[], '|', 'NULL') FROM (VALUES ('{"a b",c,NULL}')) AS s(t)"#, "a b|c|NULL"),
            ("SELECT cardinality(CAST(t AS text[])) FROM (VALUES ('{a,b}')) AS s(t)", "2"),
            (r#"SELECT encode(b[1], 'hex'), encode(b[2], 'escape') FROM (SELECT t::bytea[] AS b FROM (VALUES ('{"\\x00ff",ab}')) AS s(t)) x"#, "00ff,ab"),
            (r"SELECT encode((ARRAY['\x00ff']::bytea[])[1], 'hex')", "00ff"),
            ("SELECT array_to_string(t::boolean[], ',') = array_to_string(ARRAY[true, false], ',') FROM (VALUES ('{t,no}')) AS s(t)", "t"),
            ("SELECT (t::timestamp[])[1] = TIMESTAMP '2024-01-02 10:00:00' FROM (VALUES ('{2024-01-02 10:00}')) AS s(t)", "t"),
            ("SELECT (t::timestamptz[])[1] = TIMESTAMPTZ '2024-01-02 08:00:00+00' FROM (VALUES ('{2024-01-02 10:00+02}')) AS s(t)", "t"),
            ("SELECT (t::numeric(6,2)[])[1] FROM (VALUES ('{1.256}')) AS s(t)", "1.26"),
            ("SELECT TRY_CAST(t AS INT[]) IS NULL FROM (VALUES ('nope'), ('{1}')) AS s(t)", "f|t"),
        ]).await;
        let ctx = session().await;
        refused(&ctx, "SELECT t::int[] FROM (VALUES ('nope')) AS s(t)", "22P02", "malformed array literal: \"nope\"").await;
        refused(&ctx, "SELECT t::int[] FROM (VALUES ('{1,x}')) AS s(t)", "22P02", "x").await;
    }

    /// Deep in a query they answer as they do alone: under twelve WITH layers, in a subquery's subquery, on either side of a
    /// join, in a UNION, as a new table's rows, and one in another.
    #[tokio::test]
    async fn deep_in_a_query_they_answer_as_alone() {
        let ctx = session().await;
        let row = "SELECT w.id, array_to_string(ARRAY(SELECT l.k FROM l WHERE l.u = w.id ORDER BY 1), '+') AS ks, ARRAY(SELECT l.k FROM l WHERE l.u = w.id) && ARRAY[3] AS three, CAST(w.id AS TEXT) LIKE ANY ('{1,3}') AS odd FROM w";
        let layers = (1..=12).fold(format!("WITH q0 AS ({row})"), |sql, i| format!("{sql}, q{i} AS (SELECT * FROM q{})", i - 1));
        for sql in [
            row.to_string(),
            format!("{layers} SELECT * FROM q12"),
            format!("SELECT * FROM (SELECT * FROM (SELECT * FROM ({row}) a) b) c"),
            format!("SELECT a.* FROM ({row}) a JOIN w ON w.id = a.id"),
            format!("SELECT a.* FROM w LEFT JOIN ({row}) a ON w.id = a.id"),
            format!("SELECT * FROM ({row}) a WHERE id < 2 UNION ALL SELECT * FROM ({row}) b WHERE id >= 2"),
        ] {
            assert_eq!(answer(&ctx, &sql).await.as_deref(), Ok("1,1+2+3,t,t|2,1,f,f|3,,f,t"), "{sql}");
        }
        answer(&ctx, &format!("CREATE TABLE made AS {row}")).await.unwrap();
        assert_eq!(answer(&ctx, "SELECT * FROM made").await.as_deref(), Ok("1,1+2+3,t,t|2,1,f,f|3,,f,t"));
        let within = "SELECT array_to_string(ARRAY(SELECT cardinality(ARRAY(SELECT l.k FROM l WHERE l.u = i.id)) FROM w i ORDER BY i.id), ',')";
        assert_eq!(answer(&ctx, within).await.as_deref(), Ok("3,1,0"));
    }

    /// The look asks for a tree only where a text stands after `= ANY` or its like.
    #[test]
    fn a_text_after_any_is_looked_for() {
        for sql in ["SELECT 1 WHERE x = ANY ('{1}')", "SELECT 1 WHERE x <> all(('{1}'))", "SELECT 1 WHERE x=some('{}')"] {
            assert!(any_text(sql), "{sql}");
        }
        for sql in ["SELECT 1 WHERE x = ANY ($1)", "SELECT 1 WHERE x = ANY (ARRAY['a'])", "SELECT many('a')", "SELECT x LIKE ANY ('{a}')"] {
            assert!(!any_text(sql), "{sql}");
        }
    }

    /// A stored text says them in Postgres's words again.
    #[test]
    fn a_stored_text_says_them_as_they_were_written() {
        for (sql, wanted) in [
            ("ARRAY(SELECT v FROM l)", "ARRAY(SELECT v FROM l)"),
            ("v NOT LIKE ALL (ps)", "v !~~ ALL(ps)"),
            ("v ILIKE ANY (ps)", "v ~~* ANY(ps)"),
        ] {
            let mut e = Parser::new(&GenericDialect {}).try_with_sql(sql).unwrap().parse_expr().unwrap();
            assert!(of_rows(&mut e) || like_each(&mut e).unwrap(), "{sql}");
            let ast::Expr::Function(f) = &e else { panic!("{e}") };
            assert_eq!(as_written(f).unwrap().to_string(), wanted);
        }
    }
}
