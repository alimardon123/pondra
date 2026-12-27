//! A quoted text beside a value of a type is read as that type, as Postgres reads an `unknown` and DuckDB a string literal: `ok =
//! 'yes'`, `took > '3 hours'`, `at + '1 day'`, `n + '5'`, `ok IN ('yes')`, `coalesce(day, '2024-01-01')`. DataFusion refuses these. What the
//! other side is decides, by Postgres's rules (`meant`); a value of type text is never read so (`x::text`, a text column),
//! but in COALESCE and its kind, whose types alone are seen (`register`).
//!
//! A comparison with a number, a date or a time is DataFusion's own, but with a DECIMAL that can't hold the number the text
//! writes (`finer`); with an INET's it is `column_sql::Compared`'s, and with a bytea's `pg_bytea::beside`'s.
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, IntervalUnit};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{DFSchema, Result, ScalarValue};
use datafusion::logical_expr::expr::{Case, ScalarFunction};
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::{cast, ColumnarValue, Documentation, Expr, ExprSchemable, Operator, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::logical_expr::type_coercion::functions::fields_with_udf;
use datafusion::sql::sqlparser::ast::BinaryOperator;
use crate::column_types::own;
use crate::leaves::is_text;
use std::sync::Arc;

#[derive(Debug)]
pub struct Quoted;

impl ExprPlanner for Quoted {
    fn plan_binary_op(&self, mut e: RawBinaryExpr, schema: &DFSchema) -> Result<PlannerResult<RawBinaryExpr>> {
        let (text, other, text_first) = match (quoted(&e.left), quoted(&e.right)) {
            (Some(text), None) => (text, &e.right, true),
            (None, Some(text)) => (text, &e.left, false),
            _ => return Ok(PlannerResult::Original(e)),
        };
        let Ok(t) = other.get_type(schema) else { return Ok(PlannerResult::Original(e)) };
        if let Some(read) = meant(&e.op, text, &t, text_first) {
            *(if text_first { &mut e.left } else { &mut e.right }) = read;
        }
        Ok(PlannerResult::Original(e))
    }
}

/// The text of a string literal.
fn quoted(e: &Expr) -> Option<&str> {
    match e {
        Expr::Literal(v, None) => v.try_as_str().flatten(),
        _ => None,
    }
}

/// The quoted `text` as the value it is beside one of type `t` under `op`. None where DataFusion reads it right, or refuses it
/// as Postgres does.
fn meant(op: &BinaryOperator, text: &str, t: &DataType, text_first: bool) -> Option<Expr> {
    use BinaryOperator as B;
    let literal = || Expr::Literal(ScalarValue::from(text), None);
    let as_type = |t: &DataType| Some(cast(literal(), t.clone()));
    let span = || as_type(&DataType::Interval(IntervalUnit::MonthDayNano));
    match op {
        B::Eq | B::NotEq | B::Lt | B::LtEq | B::Gt | B::GtEq => match t {
            DataType::Boolean | DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..) => as_type(t),
            DataType::Interval(_) | DataType::Duration(_) => span(),
            t => finer(text, t),
        },
        // (`tags @> '{a,b}'`, `ids || '{3,4}'`, `tags || '{c}'`; beside a list of texts `||` adds any other text itself, which
        // Postgres refuses as no list)
        B::AtArrow | B::ArrowAt | B::PGOverlap if t.is_list() => as_type(t),
        B::StringConcat if crate::united::items(t).is_some_and(|f| !is_text(f.data_type()) || text.trim_start().starts_with('{')) => as_type(t),
        B::Plus | B::Minus => match t {
            DataType::Interval(_) | DataType::Duration(_) => span(),
            // (a point in time minus another; plus only an interval)
            DataType::Timestamp(..) if *op == B::Minus => as_type(t),
            DataType::Timestamp(..) => span(),
            DataType::Date32 | DataType::Date64 if *op == B::Minus => as_type(t),
            t => number(text, t),
        },
        B::Multiply | B::Divide | B::Modulo if t.is_numeric() => number(text, t),
        // (an interval times or by a number; a number by an interval is none)
        B::Multiply | B::Divide if matches!(t, DataType::Interval(_)) && (*op == B::Multiply || !text_first) => as_type(&DataType::Float64),
        _ => None,
    }
}

/// `text` as a number beside one of type `t`: of type `t`, but a decimal as the digits it writes, which no scale cuts.
fn number(text: &str, t: &DataType) -> Option<Expr> {
    if !t.is_numeric() {
        return None;
    }
    if t.is_decimal() {
        if let Some(v) = decimal(text.trim()) {
            return Some(Expr::Literal(v, None));
        }
    }
    Some(cast(Expr::Literal(ScalarValue::from(text), None), t.clone()))
}

/// `text` beside a DECIMAL of type `t` that can't hold the number it writes: that number, which `t`'s scale would round (`n =
/// '1.005'` is no row's of a NUMERIC(10, 2), and was 1.01's) and its precision would refuse (`n < '12345678.9'` is every row's
/// of a NUMERIC(8, 2)). None where `t` holds it.
fn finer(text: &str, t: &DataType) -> Option<Expr> {
    let (DataType::Decimal32(p, s) | DataType::Decimal64(p, s) | DataType::Decimal128(p, s) | DataType::Decimal256(p, s)) = t else { return None };
    let ScalarValue::Decimal128(Some(v), digits, own) = decimal(text.trim())? else { return None };
    let ten = |power: i32| u32::try_from(power).ok().and_then(|power| 10i128.checked_pow(power));
    let (whole, scale, own_scale) = (i32::from(*p) - i32::from(*s), i32::from(*s), i32::from(own));
    let holds = ten(whole + own_scale).is_none_or(|end| v.abs() < end) && ten(own_scale - scale).is_none_or(|cut| v % cut == 0);
    (!holds).then(|| Expr::Literal(ScalarValue::Decimal128(Some(v), digits, own), None))
}

/// `-12.50` as DECIMAL(4, 2); None for any other text, or more than 38 digits.
fn decimal(s: &str) -> Option<ScalarValue> {
    let digits = s.strip_prefix(['-', '+']).unwrap_or(s);
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    let number = format!("{whole}{fraction}");
    if number.is_empty() || number.len() > 38 || !number.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let v: i128 = number.parse().ok()?;
    Some(ScalarValue::Decimal128(Some(if s.starts_with('-') { -v } else { v }), number.len() as u8, fraction.len() as i8))
}

/// The values of an IN list, a BETWEEN, a CASE or a call that are of one type with each other: a CASE's answers are apart from
/// what it compares.
pub(crate) fn alike(e: &mut Expr) -> Vec<Vec<&mut Expr>> {
    match e {
        Expr::BinaryExpr(b) => vec![vec![&mut b.left, &mut b.right]],
        Expr::InList(l) => vec![std::iter::once(l.expr.as_mut()).chain(&mut l.list).collect()],
        Expr::Between(b) => vec![vec![&mut b.expr, &mut b.low, &mut b.high]],
        Expr::Case(c) => {
            let (whens, mut answers): (Vec<&mut Expr>, Vec<&mut Expr>) = c.when_then_expr.iter_mut().map(|(w, t)| (w.as_mut(), t.as_mut())).unzip();
            answers.extend(c.else_expr.as_deref_mut());
            vec![c.expr.as_deref_mut().into_iter().chain(whens).collect(), answers]
        }
        Expr::ScalarFunction(f) => vec![f.args.iter_mut().collect()], // (of one type: COALESCE and its kind)
        Expr::AggregateFunction(f) => vec![f.params.args.iter_mut().collect()], // (`string_agg(x, ',')`)
        _ => vec![],
    }
}

/// A quoted text in an IN list, a BETWEEN or a CASE beside a boolean, an interval or a list: read as one before type
/// coercion, which finds the two no type (`ok IN ('yes')`, `i BETWEEN '1 hour' AND '2 days'`). In `TextCasts`' walk.
pub(crate) const IN_LISTS: crate::casts::CastReader = crate::casts::CastReader { takes: listed, read };

fn listed(e: &Expr) -> bool {
    match e {
        Expr::InList(l) => l.list.iter().any(|e| quoted(e).is_some()),
        Expr::Between(b) => quoted(&b.low).is_some() || quoted(&b.high).is_some(),
        Expr::Case(c) => c.when_then_expr.iter().flat_map(|(w, t)| [w, t]).chain(&c.else_expr).any(|e| quoted(e).is_some()),
        // (no planner of an operator's sees these)
        Expr::BinaryExpr(b) => matches!(b.op, Operator::IsDistinctFrom | Operator::IsNotDistinctFrom) && [&b.left, &b.right].into_iter().any(|e| quoted(e).is_some()),
        Expr::ScalarFunction(f) => (ALIKE.contains(&f.func.name()) || of_a_list(f)) && f.args.iter().any(|e| quoted(e).is_some()),
        _ => false,
    }
}

fn read(mut e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    if !listed(&e) {
        return Ok(Transformed::no(e));
    }
    if let Some(f) = as_call(&mut e).filter(|f| of_a_list(f)) {
        let any = finer_items(&mut f.args, schema);
        return Ok(Transformed::new_transformed(e, any));
    }
    let mut any = false;
    for group in alike(&mut e) {
        let types: Vec<DataType> = group.iter().filter(|e| quoted(e).is_none()).filter_map(|e| e.get_type(schema).ok().filter(|t| !t.is_null())).collect();
        let Some(t) = crate::untyped::peers_type(types.iter().cloned()).or(types.into_iter().next()) else { continue };
        for e in group {
            if let Some(value) = quoted(e).and_then(|text| meant(&BinaryOperator::Eq, text, &t, false)) {
                *e = value;
                any = true;
            }
        }
    }
    // (NULLIF's answer is of its first value's type, whose digits after the point a finer number beside it would change)
    let first = as_call(&mut e).filter(|f| any && f.func.name() == "nullif").and_then(|f| f.args.first()?.get_type(schema).ok()).filter(|t| t.is_decimal());
    if let Some(t) = first {
        e = cast(e, t);
    }
    Ok(Transformed::new_transformed(e, any))
}

fn as_call(e: &mut Expr) -> Option<&mut ScalarFunction> { if let Expr::ScalarFunction(f) = e { Some(f) } else { None } }

/// `x op ANY(list)` and `x op ALL(list)` (`any_of`), whose arguments are x, the list and the operator.
fn of_a_list(f: &ScalarFunction) -> bool { matches!(f.func.name(), "pondra_any" | "pondra_all") }

/// `n = ANY('{1.005,2}')` and `'1.005' = ANY(ns)`: a quoted number beside DECIMALs is the number it writes, as one under `=` is
/// (`finer`). Whether one was.
fn finer_items(args: &mut [Expr], schema: &DFSchema) -> bool {
    let [x, list, ..] = args else { return false };
    let of = |e: &Expr| e.get_type(schema).ok().map(|t| crate::united::items(&t).map_or(t.clone(), |f| f.data_type().clone()));
    let finer = match (quoted(x), quoted(list)) {
        (Some(text), None) => of(list).and_then(|t| finer(text, &t)).map(|v| (true, v)),
        (None, Some(text)) => of(x).and_then(|t| Some((false, cast(list.clone(), DataType::new_list(finest(text, &t)?, true))))),
        _ => None,
    };
    match finer {
        Some((true, v)) => *x = v,
        Some((false, v)) => *list = v,
        None => return false,
    }
    true
}

/// The DECIMAL that holds each number a list's text writes and those of type `t`, where one writes more digits after the point
/// than `t` has.
fn finest(text: &str, t: &DataType) -> Option<DataType> {
    let items = crate::casts::list_literal(text).ok()?;
    let more = items.iter().flatten().filter_map(|item| finer(item, t)?.get_type(&DFSchema::empty()).ok());
    more.fold(None, |held: Option<DataType>, one| crate::united::united(&[held.unwrap_or(t.clone()), one]))
}

/// The functions whose arguments are of one type with each other: `register`'s. (`ARRAY[a, b]` is a call of `make_array`.)
pub(crate) const ALIKE: [&str; 5] = ["coalesce", "nullif", "greatest", "least", "make_array"];

/// `ALIKE`'s functions, a text among their values read as the type the others have, where DataFusion finds the two no type:
/// `coalesce(day, '2024-01-01')`, `ARRAY[ip, '10.0.0.1']`, and `ARRAY[NULL, '\\x00'::bytea]`. (Their arguments' types are all
/// they are told, so a text column is read so too, and a text that isn't a date is refused by its value.)
pub fn register(ctx: &datafusion::prelude::SessionContext) {
    use datafusion::execution::FunctionRegistry;
    for name in ALIKE {
        let inner = ctx.udf(name).expect("DataFusion's own");
        ctx.register_udf(ScalarUDF::new_from_impl(Beside { inner, signature: Signature::user_defined(Volatility::Immutable) }));
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Beside {
    inner: Arc<ScalarUDF>,
    signature: Signature,
}

impl ScalarUDFImpl for Beside {
    fn name(&self) -> &str { self.inner.name() }
    fn aliases(&self) -> &[String] { self.inner.aliases() }
    fn signature(&self) -> &Signature { &self.signature }
    fn documentation(&self) -> Option<&Documentation> { self.inner.documentation() }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> { self.inner.return_type(types) }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let Some(typed) = args.arg_fields.iter().find(|f| own(f.data_type()).is_some()) else { return self.inner.return_field_from_args(args) };
        let read = |f: &FieldRef| if is_text(f.data_type()) { Arc::new(f.as_ref().clone().with_data_type(typed.data_type().clone())) } else { f.clone() };
        let arg_fields: Vec<FieldRef> = args.arg_fields.iter().map(read).collect();
        self.inner.return_field_from_args(ReturnFieldArgs { arg_fields: &arg_fields, ..args })
    }
    /// The function itself, now that its arguments are of one type: DataFusion's rules know their own `make_array`.
    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        let mut args = args;
        if self.name() == "coalesce" {
            args = in_one(args)?;
            // (`random()` said twice is two numbers: from it on, the function itself, `first_there`, asked only of a row that has none of
            // the values before it: `coalesce(v, nextval('s'), 0)` draws no number for a row with a `v`)
            match args.split_last().and_then(|(_, said_twice)| said_twice.iter().position(Expr::is_volatile)) {
                Some(0) => return Ok(ExprSimplifyResult::Original(args)),
                Some(at) => {
                    let this = Beside { inner: self.inner.clone(), signature: self.signature.clone() };
                    let rest = args.split_off(at);
                    args.push(Expr::ScalarFunction(ScalarFunction::new_udf(Arc::new(ScalarUDF::new_from_impl(this)), rest)));
                }
                None => {}
            }
        }
        Ok(match self.inner.simplify(args, info)? {
            ExprSimplifyResult::Original(args) => ExprSimplifyResult::Simplified(self.inner.call(args)),
            simplified => simplified,
        })
    }
    fn conditional_arguments<'a>(&self, args: &'a [Expr]) -> Option<(Vec<&'a Expr>, Vec<&'a Expr>)> { self.inner.conditional_arguments(args) }
    fn short_circuits(&self) -> bool { self.inner.short_circuits() }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        match self.name() {
            "coalesce" => first_there(&args.args, args.number_rows),
            _ => self.inner.invoke_with_args(args),
        }
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let fields: Vec<FieldRef> = types.iter().map(|t| Arc::new(Field::new("x", t.clone(), true))).collect();
        let made = fields_with_udf(&fields, self.inner.as_ref()).map(|fields| fields.iter().map(|f| f.data_type().clone()).collect());
        made.or_else(|refusal| {
            let others: Vec<DataType> = types.iter().filter(|t| !t.is_null() && !is_text(t)).cloned().collect();
            match crate::united::united(&others) {
                // (a text beside a type `own` names stays one: `column_sql::Casts` reads it, which no cast of DataFusion's does)
                Some(t) if others.len() < types.len() => Ok(types.iter().map(|given| if own(&t).is_some() && is_text(given) { given } else { &t }).cloned().collect()),
                _ => Err(refusal),
            }
        })
    }
}

/// The first of its values that each row has: a `coalesce` with one that is other each time it is asked (`simplify`).
fn first_there(args: &[ColumnarValue], rows: usize) -> Result<ColumnarValue> {
    use datafusion::arrow::compute::{is_not_null, kernels::zip::zip};
    let (first, more) = args.split_first().expect("`coalesce` has a value"); // (none is refused as it is planned)
    let mut there = first.to_array(rows)?;
    for next in more {
        if there.logical_null_count() == 0 {
            break;
        }
        there = zip(&is_not_null(&there)?, &there, &next.to_array(rows)?)?;
    }
    Ok(ColumnarValue::Array(there))
}

/// How many `coalesce`s may stand in each other with other calls between (`coalesce(abs(coalesce(abs(…), 0)), 0)`): ten take
/// 3 seconds to plan, and each one more five times that.
const IN_EACH_OTHER: usize = 10;

/// The arguments of a `coalesce`, those of another that is one of them in its place: `coalesce(coalesce(a, b), c)` as
/// `coalesce(a, b, c)`. It runs as a CASE that says each value but the last twice (`WHEN a IS NOT NULL THEN a`), so what stood 20
/// deep in others was said a million times.
fn in_one(args: Vec<Expr>) -> Result<Vec<Expr>> {
    let mut each = Vec::with_capacity(args.len());
    for arg in args {
        match arg {
            Expr::Case(c) if coalesced(&c) => each.extend(c.when_then_expr.into_iter().map(|(_, then)| *then).chain(c.else_expr.map(|e| *e))),
            arg => each.push(arg),
        }
    }
    let deepest = each.split_last().map_or(Ok(0), |(_, twice)| twice.iter().map(within).try_fold(0, |most, n| n.map(|n| most.max(n))))?;
    match deepest < IN_EACH_OTHER {
        true => Ok(each),
        false => Err(crate::codes::refused("54001", format!("coalesce: more than {IN_EACH_OTHER} stand in each other, and each says its values twice; work the inner ones out in a WITH"))),
    }
}

/// Whether a CASE is one that a `coalesce` runs as.
fn coalesced(c: &Case) -> bool { c.expr.is_none() && c.else_expr.is_some() && c.when_then_expr.iter().all(|(when, then)| matches!(&**when, Expr::IsNotNull(x) if x == then && !x.is_volatile())) }

/// How many `coalesce`s stand in each other in `e`, by the values each says twice.
fn within(e: &Expr) -> Result<usize> {
    let mut most = 0;
    e.apply(|x| {
        let Expr::Case(c) = x else { return Ok(TreeNodeRecursion::Continue) };
        if !coalesced(c) {
            return Ok(TreeNodeRecursion::Continue);
        }
        for (_, then) in &c.when_then_expr {
            most = most.max(1 + within(then)?); // (said in its WHEN too: walked once)
        }
        for last in &c.else_expr {
            most = most.max(within(last)?);
        }
        Ok(TreeNodeRecursion::Jump)
    })?;
    Ok(most)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::TimeUnit;

    #[test]
    fn the_other_side_says_what_a_quoted_text_is() {
        use BinaryOperator as B;
        let ts = DataType::Timestamp(TimeUnit::Microsecond, None);
        let type_of = |op: B, t: &DataType, first: bool| meant(&op, "1.50", t, first).map(|e| e.get_type(&DFSchema::empty()).unwrap());
        let span = Some(DataType::Interval(IntervalUnit::MonthDayNano));
        assert_eq!(type_of(B::Eq, &DataType::Boolean, false), Some(DataType::Boolean));
        assert_eq!(type_of(B::Gt, &DataType::Duration(TimeUnit::Microsecond), false), span);
        assert_eq!(type_of(B::Plus, &ts, false), span);
        assert_eq!(type_of(B::Minus, &ts, false), Some(ts.clone()), "as Postgres has it: a TIMESTAMP minus an unknown is minus a TIMESTAMP");
        assert_eq!(type_of(B::Minus, &DataType::Date32, true), Some(DataType::Date32));
        assert_eq!(type_of(B::Plus, &DataType::Date32, false), None, "Postgres refuses it");
        assert_eq!(type_of(B::Multiply, &DataType::Int64, false), Some(DataType::Int64));
        assert_eq!(type_of(B::Multiply, &DataType::Decimal128(9, 1), false), Some(DataType::Decimal128(3, 2)), "its own digits");
        assert_eq!(type_of(B::Eq, &DataType::Int64, false), None, "DataFusion's");
        assert_eq!(type_of(B::Eq, &DataType::Decimal128(9, 1), false), None, "1.5 is one of them");
        assert_eq!(type_of(B::Eq, &DataType::Decimal128(9, 0), false), Some(DataType::Decimal128(3, 2)), "no scale rounds it");
        assert_eq!(type_of(B::Lt, &DataType::Decimal128(3, 3), false), Some(DataType::Decimal128(3, 2)), "1.5 is past its digits");
        assert_eq!(type_of(B::Lt, &DataType::Decimal128(38, 0), false), Some(DataType::Decimal128(3, 2)));
        assert_eq!(type_of(B::Lt, &DataType::Decimal256(76, 2), false), None);
        assert_eq!(type_of(B::Divide, &span.clone().unwrap(), true), None);
        assert_eq!(finest("{1.005, 2, NULL}", &DataType::Decimal128(8, 2)), Some(DataType::Decimal128(9, 3)));
        assert_eq!(finest("{1.500, 2}", &DataType::Decimal128(8, 1)), None, "as they are");
        assert_eq!(decimal("-0.05"), Some(ScalarValue::Decimal128(Some(-5), 3, 2)));
        assert_eq!((decimal("1e5"), decimal(""), decimal(".")), (None, None, None));
    }
}
