//! An INSERT's `VALUES` of literals, as rows, with no session and no plan.
//!
//! An INSERT's rows are a `VALUES` (`write::rows_sql`). Planned in a session they cost a session (which
//! scans every table's catalog entry), a plan and a run through DataFusion's optimizer, for what are
//! constants. So this module reads each value the way DataFusion's planner reads it (`sql_to_expr`,
//! knowing no table, function or variable), folds it to the constant it is, and builds the columns the
//! way DataFusion's `VALUES` does: a column's type is the one type its values share, and a value for a
//! DOUBLE, REAL or DECIMAL column is cast to that column's type first, as `write::values_typed` casts it.
//! The values and types are DataFusion's own, so the rows are the ones the planned path writes (the
//! unit tests at the end compare the two, case by case).
//!
//! The functions of the statement's time (`now()`, `CURRENT_TIMESTAMP`, `current_date`, `current_time`) are
//! folded as the planner folds them: to the time the statement started, which is taken once, so every
//! row of it shares one time, as a planned query's rows do.
//!
//! What is not a literal (any other function, arithmetic, a column, a placeholder, a cast that fails, two
//! types in one column, a session with DataFusion settings of its own, a query that is more than a
//! `VALUES`; in a session with a time zone of its own, a TIMESTAMPTZ or the statement's time, which read
//! its clock) is planned as before: `literal_rows` (and `literal_rows_of`, for rows already parsed) says None.

use datafusion::arrow::array::{new_null_array, ArrayRef, RecordBatch};
use datafusion::arrow::compute::interleave;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::config::ConfigOptions;
use datafusion::common::{plan_err, DFSchema, ScalarValue, TableReference};
use datafusion::functions::datetime::{current_date, current_time, now};
use datafusion::logical_expr::planner::{ContextProvider, TypePlanner};
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::{AggregateUDF, Expr, HigherOrderUDF, ScalarUDF, TableSource, WindowUDF};
use datafusion::prelude::SessionConfig;
use datafusion::sql::planner::{ParserOptions, PlannerContext, SqlToRel};
use datafusion::sql::sqlparser::ast::{self, Statement};
use std::sync::Arc;

/// The rows of an INSERT's query, when it is a `VALUES` of literals only, as DataFusion would plan them
/// into `target`'s columns (`write::fit` fits them to the table). Functions of the statement's time are
/// folded as the planner folds them; any other function is planned. None: not that, so the query is planned.
/// `sql` is mostly a write's print of its own rows, whose tree it kept (`write::parse`): they are read from it, not parsed again.
pub fn literal_rows(sql: &str, target: &Schema) -> Option<RecordBatch> {
    let parsed = crate::parsed::already(sql).unwrap_or_else(|| Arc::new(crate::parsed::once(sql)));
    literal_rows_of(&value_rows(parsed.as_ref().as_ref().ok()?)?, target)
}

/// `literal_rows` for a `VALUES`' rows already parsed (`value_rows`'s, or a statement's own trees: an upsert's proposed rows,
/// `change::proposed_rows`). Each row must have the same width, and that width one or more; None otherwise, as for a text.
/// In a session whose zone isn't UTC its fields say so (`zones::given`): a text for a TIMESTAMPTZ column is read there.
pub fn literal_rows_of<R: AsRef<[ast::Expr]>>(rows: &[R], target: &Schema) -> Option<RecordBatch> {
    let width = rows.first()?.as_ref().len();
    if width == 0 || rows.iter().any(|r| r.as_ref().len() != width) {
        return None;
    }
    // (a session's own DataFusion settings may read the literals differently: it plans them)
    if crate::set::any() {
        return None;
    }
    let config = crate::optimize::config(SessionConfig::new());
    let options = config.options();
    // (every connection of pgjdbc's has a zone: its rows of numbers and texts read alike in any)
    let zone = crate::set::zone();
    let zoned = zone.is_some();
    let provider = Literals { options, functions: if zoned { vec![] } else { statement_functions(options) } };
    let planner = SqlToRel::new_with_options(&provider, ParserOptions::from(&options.sql_parser));
    // (the statement's time is taken once, here: every row's now() is this one, as in a planned query)
    let ctx = SimplifyContext::builder()
        .with_config_options(Arc::clone(options))
        .with_query_execution_start_time(Some(crate::clock::wall()))
        .build();
    let decimals = options.sql_parser.parse_float_as_decimal;
    // (a row gives `_deleted` only by name, `write::by_position`: a column past the table's own has no type to be cast to)
    let mut types = crate::write::by_position(target).map(|f| f.data_type());
    let columns = (0..width).map(|j| {
        let values = rows.iter().map(|row| &row.as_ref()[j]).map(|v| bare(v, decimals).or_else(|| plan(&planner, v.clone(), &ctx, zoned))).collect::<Option<Vec<_>>>()?;
        column(values, types.next())
    }).collect::<Option<Vec<_>>>()?;
    let fields: Vec<_> = columns.iter().enumerate().map(|(j, c)| Field::new(format!("column{}", j + 1), c.data_type().clone(), true)).collect();
    let rows = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).ok()?;
    let zone = zone.or_else(|| options.execution.time_zone.clone()).filter(|z| !crate::zones::is_utc(Some(z)));
    crate::zones::given(rows, zone.as_deref()).ok()
}

/// One value as DataFusion's planner reads it alone (`sql_to_expr`, knowing no table or function), when that is a literal:
/// a request's parameter bound typed is the constant its text plans to (`routines::typed`, which leaves out the values the
/// front rewrites before planning), so the plan is the same either way it is bound (the analyzer's rules, `WholeLiterals`
/// among them, then see it as they see the text's). None: no literal.
pub fn constant(value: ast::Expr) -> Option<ScalarValue> {
    let config = crate::optimize::config(SessionConfig::new());
    let options = config.options();
    let provider = Literals { options, functions: vec![] };
    let planner = SqlToRel::new_with_options(&provider, ParserOptions::from(&options.sql_parser));
    match planner.sql_to_expr(value, &DFSchema::empty(), &mut PlannerContext::new()).ok()? {
        Expr::Literal(v, _) => Some(v),
        _ => None,
    }
}

/// The functions of the statement's time, made from the session's config as the session makes them. The
/// session then passes its config to each function again (`SessionState`), so each one gets that step too:
/// a function that takes no config keeps itself.
fn statement_functions(options: &ConfigOptions) -> Vec<Arc<ScalarUDF>> {
    [now(options), current_date(), current_time()]
        .into_iter()
        .map(|udf| {
            let updated = udf.inner().with_updated_config(options).map(Arc::new);
            updated.unwrap_or(udf)
        })
        .collect()
}

/// The expressions of a query that is only `VALUES` (`rules::rows::values_of`), one statement. None for anything else (rows
/// of other widths: `literal_rows_of`).
fn value_rows(parsed: &[Statement]) -> Option<Vec<&[ast::Expr]>> {
    let [Statement::Query(q)] = parsed else { return None };
    let values = crate::rules::rows::values_of(q).filter(|v| !v.value_keyword)?; // (`VALUE` is DataFusion's error to give, planned)
    Some(values.rows.iter().map(|r| r.content.as_slice()).collect()) // (their widths: `literal_rows_of`)
}

/// A bare literal as the constant DataFusion's planner makes of it (`parse_value`, `parse_sql_number`), without asking it: a
/// text, NULL, a boolean, a whole number that a BIGINT holds and a DECIMAL of 18 digits or fewer, a minus before a number.
/// Most of a long INSERT's values are one of these, and the planner takes ten times as long for each. None: any other, the
/// planner's to read, as `1.5` is where a node's settings make it a DOUBLE (`decimals` false: `parse_float_as_decimal`).
fn bare(value: &ast::Expr, decimals: bool) -> Option<ScalarValue> {
    let (value, sign) = match value {
        ast::Expr::UnaryOp { op: ast::UnaryOperator::Minus, expr } => (&**expr, -1),
        v => (v, 1),
    };
    let ast::Expr::Value(v) = value else { return None };
    match &v.value {
        ast::Value::Number(n, false) => match n.split_once('.') {
            None => n.parse::<i64>().ok().map(|n| ScalarValue::Int64(Some(sign * n))),
            Some((whole, part)) => {
                let digits = decimals && !part.is_empty() && whole.len() + part.len() <= 18 && whole.bytes().chain(part.bytes()).all(|c| c.is_ascii_digit());
                let n: i64 = digits.then(|| format!("{whole}{part}").parse().ok()).flatten()?;
                let places = part.len() as u8;
                // (its digits, at least as many as its places: 0.05 is a DECIMAL(2, 2))
                Some(ScalarValue::Decimal128(Some((sign * n).into()), places.max(n.checked_ilog10().unwrap_or(0) as u8 + 1), places as i8))
            }
        },
        _ if sign < 0 => None,
        ast::Value::SingleQuotedString(s) => Some(ScalarValue::Utf8(Some(s.clone()))),
        ast::Value::Boolean(b) => Some(ScalarValue::Boolean(Some(*b))),
        ast::Value::Null => Some(ScalarValue::Null),
        _ => None,
    }
}

/// One value as DataFusion's planner reads it, folded to a constant. None: not a constant (or it fails to plan).
fn plan(planner: &SqlToRel<'_>, value: ast::Expr, ctx: &SimplifyContext, zoned: bool) -> Option<ScalarValue> {
    let expr = planner.sql_to_expr(value, &DFSchema::empty(), &mut PlannerContext::new()).ok()?;
    fold(&expr, ctx, zoned)
}

/// A planned value as the constant it is: a literal, a cast of one (cast as DataFusion casts constants), or
/// a function of the statement's time with no arguments, simplified as the planner simplifies it. Anything
/// else (another function, a column, a CASE, TRY_CAST, arithmetic) is None, and so, `zoned`, is a cast to TIMESTAMPTZ,
/// which reads the session's clock.
fn fold(e: &Expr, ctx: &SimplifyContext, zoned: bool) -> Option<ScalarValue> {
    match e {
        // (a number with an exponent is the whole number it stands for, as `WholeLiterals` makes it in a planned query:
        // the planner's decimal of a negative scale casts to a float a little short of 1e15 (invariant 415))
        Expr::Literal(v, _) => Some(crate::optimize::whole(v).unwrap_or_else(|| v.clone())),
        // (a function called by an alias, `CURRENT_TIMESTAMP` for `now`, is planned under the alias's name; a
        // VALUES row can't name its own, so the wrapper is only that)
        Expr::Alias(a) => fold(&a.expr, ctx, zoned),
        // (`Literals` offers the statement's three functions only, and each takes no arguments; `now(1)` is planned)
        Expr::ScalarFunction(f) if f.args.is_empty() => match f.func.simplify(vec![], ctx) {
            Ok(ExprSimplifyResult::Simplified(Expr::Literal(v, _))) => Some(v),
            _ => None,
        },
        Expr::Cast(c) if zoned && matches!(c.field.data_type(), DataType::Timestamp(_, Some(_))) => None,
        Expr::Cast(c) => {
            let v = fold(&c.expr, ctx, zoned)?;
            // (`'\x61'::bytea::text` is the bytes' hex, where the cast here reads the text they hold: `casts::TextCasts`)
            if crate::engine::bytes(&v.data_type()) && !crate::engine::bytes(c.field.data_type()) {
                return None;
            }
            // (as the planned path's `casts::Rounds` reads it; a cast that fails, or that there is none of, is the planned path's error to report)
            if crate::casts::apart(&v.data_type(), c.field.data_type()) {
                return None;
            }
            let cast = crate::leaves::cast_as(&v.to_array().ok()?, c.field.data_type(), false).ok()?;
            ScalarValue::try_from_array(&cast, 0).ok()
        }
        _ => None,
    }
}

/// A column's values as DataFusion's `VALUES` makes them: of the one type they share, a NULL that type's NULL; a column of
/// NULLs alone is NULL-typed. Two types in one column: None, since DataFusion finds the type they widen to.
///
/// Where the table's column (`target`) is a DOUBLE, REAL or DECIMAL each value is cast to it first: DataFusion would
/// otherwise give one column's values the one type it finds for them all, and `1e20` with `1e-20` made a DECIMAL(38, 20)
/// that couldn't hold the first (`write::values_typed`). `1.5` and `22.25` are of two types then: the values of each are
/// cast together.
fn column(values: Vec<ScalarValue>, target: Option<&DataType>) -> Option<ArrayRef> {
    let measured = target.filter(|t| t.is_floating() || t.is_decimal());
    let (mut types, mut of): (Vec<DataType>, Vec<Vec<ScalarValue>>) = (vec![], vec![]);
    // (each value's array, the first being one NULL, and its place there)
    let mut places = Vec::with_capacity(values.len());
    for v in values {
        if v == ScalarValue::Null {
            places.push((0, 0));
            continue;
        }
        let t = v.data_type();
        let i = types.iter().position(|u| *u == t).unwrap_or(types.len());
        if i == types.len() {
            types.push(t);
            of.push(vec![]);
        }
        places.push((i + 1, of[i].len()));
        of[i].push(v);
    }
    let to = match (measured, types.as_slice()) {
        (Some(t), _) => t,
        (None, []) => &DataType::Null,
        (None, [t]) => t,
        (None, _) => return None,
    };
    if types.is_empty() {
        return Some(new_null_array(to, places.len()));
    }
    let mut arrays = vec![new_null_array(to, 1)];
    for values in of {
        let values = ScalarValue::iter_to_array(values).ok()?;
        arrays.push(match measured {
            Some(t) if crate::casts::apart(values.data_type(), t) => return None, // (a DATE for a DOUBLE: the planned path's to refuse)
            Some(t) => crate::leaves::cast_as(&values, t, false).ok()?, // (the float nearest to it)
            None => values,
        });
    }
    if arrays.len() == 2 && arrays[1].len() == places.len() {
        return arrays.pop();
    }
    interleave(&arrays.iter().map(|a| a.as_ref()).collect::<Vec<_>>(), &places).ok()
}

/// What the planner may ask of the session: the statement's three functions of time, and nothing else. A
/// literal names no table, aggregate, window or variable, so each lookup misses, and a value that needs one
/// fails to plan (None). Its one type is FLOAT (`Floats`): a cast to it must be a DOUBLE here too, as a
/// node's session makes it, or a literal would be stored at REAL's digits.
struct Literals<'a> {
    options: &'a ConfigOptions,
    functions: Vec<Arc<ScalarUDF>>,
}

impl ContextProvider for Literals<'_> {
    fn get_table_source(&self, _: TableReference) -> datafusion::common::Result<Arc<dyn TableSource>> {
        plan_err!("a literal names no table")
    }
    /// A function by its name or one of its aliases (`CURRENT_TIMESTAMP` is `now`'s alias).
    fn get_function_meta(&self, name: &str) -> Option<Arc<ScalarUDF>> {
        self.functions.iter().find(|f| f.name() == name || f.aliases().iter().any(|a| a == name)).cloned()
    }
    fn get_higher_order_meta(&self, _: &str) -> Option<Arc<HigherOrderUDF>> { None }
    fn get_aggregate_meta(&self, _: &str) -> Option<Arc<AggregateUDF>> { None }
    fn get_window_meta(&self, _: &str) -> Option<Arc<WindowUDF>> { None }
    fn get_variable_type(&self, _: &[String]) -> Option<DataType> { None }
    fn get_type_planner(&self) -> Option<Arc<dyn TypePlanner>> { Some(Arc::new(crate::column_sql::Floats)) }
    fn options(&self) -> &ConfigOptions { self.options }
    fn udf_names(&self) -> Vec<String> {
        self.functions.iter().flat_map(|f| std::iter::once(f.name().to_string()).chain(f.aliases().iter().cloned())).collect()
    }
    fn higher_order_function_names(&self) -> Vec<String> { vec![] }
    fn udaf_names(&self) -> Vec<String> { vec![] }
    fn udwf_names(&self) -> Vec<String> { vec![] }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::TableMeta;
    use chrono::{DateTime, Timelike, Utc};
    use crate::write::{fit, planned};
    use datafusion::execution::SessionStateBuilder;
    use datafusion::prelude::SessionContext;

    /// A session the way Pondra makes one for a query (`Lake::made`), without the lake's own tables and functions.
    fn session() -> SessionContext {
        let state = SessionStateBuilder::new()
            .with_config(crate::optimize::config(SessionConfig::new()))
            .with_default_features()
            .with_type_planner(Arc::new(crate::column_sql::Floats))
            .with_analyzer_rules(crate::optimize::analyzer_rules())
            .with_optimizer_rules(crate::optimize::rules())
            .build();
        SessionContext::new_with_state(state)
    }

    /// `write::rows` for these tests' tables, which have no DEFAULTs: their rows are planned and fit, with no lake to
    /// take a default's values from.
    async fn rows(ctx: &SessionContext, meta: &TableMeta, sql: &str) -> anyhow::Result<RecordBatch> {
        let target = meta.schema()?;
        match planned(ctx, &target, sql).await? {
            Some(all) => fit(&target, &all),
            None => Ok(RecordBatch::new_empty(target)),
        }
    }

    fn meta(columns: &[(&str, &str)]) -> TableMeta {
        TableMeta::with_columns(columns.iter().map(|(n, t)| (n.to_string(), t.to_string())).collect())
    }

    /// The INSERT's rows both ways, for a table of `columns`: planned, and literal (`literal_rows`, then `fit`).
    /// None when the literal path is not taken.
    async fn both(columns: &[(&str, &str)], sql: &str) -> Option<(anyhow::Result<RecordBatch>, anyhow::Result<RecordBatch>)> {
        let meta = meta(columns);
        let target = meta.schema().unwrap();
        let literal = literal_rows(sql, &target)?;
        Some((rows(&session(), &meta, sql).await, fit(&target, &literal)))
    }

    /// A literal case: the literal path takes it, and it gives what the planned path gives (both fail, or
    /// both give the same rows).
    async fn agree(columns: &[(&str, &str)], sql: &str) {
        let (planned, literal) = both(columns, sql).await.unwrap_or_else(|| panic!("not taken as a literal: {sql}"));
        match (planned, literal) {
            (Ok(p), Ok(l)) => same(&p, &l, sql),
            (Err(_), Err(_)) => {}
            (p, l) => panic!("{sql}: planned {:?}, literal {:?}", p.err(), l.err()),
        }
    }

    /// The same rows, column by column and value by value. Floats compare by their bits (NaN is NaN, -0.0 is
    /// -0.0), which an array's own `==` would not.
    fn same(a: &RecordBatch, b: &RecordBatch, sql: &str) {
        assert_eq!(a.schema().fields(), b.schema().fields(), "{sql}");
        assert_eq!(a.num_rows(), b.num_rows(), "{sql}");
        for (x, y) in a.columns().iter().zip(b.columns()) {
            assert_eq!(x.data_type(), y.data_type(), "{sql}");
            for i in 0..x.len() {
                let (p, l) = (ScalarValue::try_from_array(x.as_ref(), i).unwrap(), ScalarValue::try_from_array(y.as_ref(), i).unwrap());
                assert_eq!(p, l, "{sql}, row {i}");
            }
        }
    }

    #[tokio::test]
    async fn integers_are_as_planned() {
        let int = [("v", "Int64")];
        for sql in ["VALUES (1)", "VALUES (-1)", "VALUES ((-5))", "VALUES (9223372036854775807)", "VALUES (1.5)", "VALUES ('12')", "VALUES ('x')"] {
            agree(&int, sql).await;
        }
        // (a fraction cast to an integer rounds on both paths: a decimal half away from zero, a float half to even)
        for sql in ["VALUES (2.5)", "VALUES (-2.5)", "VALUES (CAST(2.5 AS INT))", "VALUES (CAST(-2.5 AS BIGINT))", "VALUES ((-2.5)::bigint)", "VALUES (2.5::double::int)", "VALUES (3.5::double::int)"] {
            agree(&int, sql).await;
        }
        let (_, rows) = both(&int, "VALUES (CAST(2.5 AS INT)), (CAST(-2.5 AS INT)), (2.5::double::int), (3.5::double::int)").await.expect("literal");
        let rows = rows.expect("rows");
        let got: Vec<ScalarValue> = (0..4).map(|i| ScalarValue::try_from_array(rows.column(0).as_ref(), i).unwrap()).collect();
        assert_eq!(got, [3, -3, 2, 4].map(|n| ScalarValue::Int64(Some(n))));
        agree(&[("v", "Int16")], "VALUES (70000)").await;
    }

    /// A FLOAT in a literal is a DOUBLE, as a cast to it is planned: 0.1 keeps its digits in a DOUBLE column.
    #[tokio::test]
    async fn a_float_cast_is_a_double_in_a_literal() {
        let float = [("v", "Float64")];
        for sql in ["VALUES (0.1::FLOAT)", "VALUES (CAST('0.1' AS FLOAT))"] {
            agree(&float, sql).await;
        }
        let (_, rows) = both(&float, "VALUES (0.1::FLOAT)").await.expect("literal");
        let got = ScalarValue::try_from_array(rows.expect("rows").column(0).as_ref(), 0).unwrap();
        assert_eq!(got, ScalarValue::Float64(Some(0.1)));
    }

    #[tokio::test]
    async fn floats_are_as_planned() {
        let float = [("v", "Float64")];
        for sql in ["VALUES (1.5)", "VALUES (1e20)", "VALUES (1e-20)", "VALUES (-0.0)", "VALUES ('NaN')", "VALUES (CAST('1.5' AS DOUBLE))", "VALUES (1e20), (1e-20)"] {
            agree(&float, sql).await;
        }
        for sql in ["VALUES ('Infinity')", "VALUES ('-inf')", "VALUES ('1e38')", "VALUES (' 5 ')", "VALUES ('0e400')", "VALUES (1e38), ('0'), (NULL)"] {
            for t in ["Float64", "Float32"] {
                agree(&[("v", t)], sql).await;
            }
        }
    }

    /// A text or a number past its column's range is no literal, and the planned path refuses it (an infinity or a zero was stored).
    #[tokio::test]
    async fn a_float_past_its_range_is_planned_and_refused_there() {
        for (t, value) in [("Float64", "'1e400'"), ("Float64", "'-1e-400'"), ("Float32", "'1e40'"), ("Float32", "3.4e39"), ("Float32", "1e-50"), ("Float32", "'1e300'::double")] {
            let (meta, sql) = (meta(&[("v", t)]), format!("VALUES (1), ({value})"));
            assert!(literal_rows(&sql, &meta.schema().unwrap()).is_none(), "{t}: {value}");
            let e = rows(&session(), &meta, &sql).await.expect_err(value);
            assert_eq!(crate::codes::of(&e), "22003", "{t}: {value}: {e:#}");
        }
    }

    #[tokio::test]
    async fn whole_numbers_with_an_exponent_are_as_planned() {
        // (`1e15` is the whole number on both paths: the planner's decimal of a negative scale is no value to cast)
        agree(&[("v", "Float64")], "VALUES (1e15)").await;
        agree(&[("v", "Float64")], "VALUES (CAST(1e15 AS DOUBLE))").await;
        agree(&[("v", "Decimal128(20, 0)")], "VALUES (1e15)").await;
        agree(&[("v", "Int64")], "VALUES (1e15)").await;
    }

    #[tokio::test]
    async fn decimals_are_as_planned() {
        let decimal = [("v", "Decimal128(10, 2)")];
        for sql in ["VALUES (1.5)", "VALUES (123.456)", "VALUES (1)", "VALUES ('1.25')", "VALUES (-1.25)", "VALUES (NULL), (2.5)"] {
            agree(&decimal, sql).await;
        }
    }

    #[tokio::test]
    async fn bytes_and_escapes_are_as_planned() {
        agree(&[("v", "Binary")], "VALUES (X'00ff')").await;
        agree(&[("v", "Utf8")], "VALUES (E'a\\nb')").await;
    }

    #[tokio::test]
    async fn strings_are_as_planned() {
        let text = [("v", "Utf8")];
        for sql in ["VALUES ('a')", "VALUES ('it''s')", "VALUES ('')", "VALUES ('é ü 日本')", "VALUES (NULL)", "VALUES ($$x$$)"] {
            agree(&text, sql).await;
        }
    }

    #[tokio::test]
    async fn booleans_are_as_planned() {
        let boolean = [("v", "Boolean")];
        for sql in ["VALUES (true)", "VALUES (false)", "VALUES ('t')", "VALUES (1)"] {
            agree(&boolean, sql).await;
        }
    }

    #[tokio::test]
    async fn dates_are_as_planned() {
        let date = [("v", "Date32")];
        for sql in ["VALUES ('2026-10-13')", "VALUES (DATE '2026-10-13')", "VALUES ('2026-02-30')"] {
            agree(&date, sql).await;
        }
    }

    #[tokio::test]
    async fn timestamps_are_as_planned() {
        let zoned = "Timestamp(Microsecond, Some(\"+00:00\"))";
        for column in ["Timestamp(Microsecond, None)", zoned] {
            let ts = [("v", column)];
            for sql in [
                "VALUES ('2026-10-13 10:30')",
                "VALUES ('2026-10-13 10:30:15.123456')",
                "VALUES ('2026-10-13T10:30:00Z')",
                "VALUES (TIMESTAMP '2026-10-13 10:30')",
                "VALUES (TIMESTAMPTZ '2026-10-13 10:30:00Z')",
            ] {
                agree(&ts, sql).await;
            }
        }
        agree(&[("v", zoned)], "VALUES ('2026-10-13 10:30:00+02')").await;
    }

    #[tokio::test]
    async fn intervals_are_as_planned() {
        // (DataFusion plans an interval text as a literal of its own: `INTERVAL '1 day'` is one value)
        agree(&[("v", "Interval(MonthDayNano)")], "VALUES (INTERVAL '1 day')").await;
        agree(&[("v", "Utf8")], "VALUES (INTERVAL '1 day')").await;
    }

    #[tokio::test]
    async fn times_are_as_planned() {
        let time = [("v", "Time64(Microsecond)")];
        for sql in ["VALUES ('10:30')", "VALUES ('10:30:15.123456')"] {
            agree(&time, sql).await;
        }
    }

    /// The UTC day a time falls on, as Date32 counts days (from 1970-01-01).
    fn day(t: DateTime<Utc>) -> i64 {
        t.timestamp().div_euclid(86_400)
    }

    /// A time's nanoseconds since its day's midnight (UTC), as Time64(Nanosecond) counts them.
    fn nanos_of_day(t: DateTime<Utc>) -> i64 {
        t.num_seconds_from_midnight() as i64 * 1_000_000_000 + t.nanosecond() as i64
    }

    /// A statement that reads the time, both ways. The literal path takes it, and both batches have the same
    /// types. Each path takes its own time, so `agree` can't compare them: a literal time lies between one
    /// taken just before `literal_rows` and one taken just after, the rows of one statement share one time,
    /// a date is the planned one unless the statement straddled midnight, and a time is checked unless it
    /// wraps past midnight between the two.
    async fn statement_time_case(columns: &[(&str, &str)], sql: &str) {
        let meta = meta(columns);
        let target = meta.schema().unwrap();
        let before = Utc::now();
        let literal = literal_rows(sql, &target).unwrap_or_else(|| panic!("not taken as a literal: {sql}"));
        let after = Utc::now();
        let planned = rows(&session(), &meta, sql).await.unwrap_or_else(|e| panic!("{sql}: planned: {e}"));
        let end = Utc::now();
        let literal = fit(&target, &literal).unwrap_or_else(|e| panic!("{sql}: literal: {e}"));
        assert_eq!(planned.schema().fields(), literal.schema().fields(), "{sql}");

        let value = |b: &RecordBatch, i: usize| ScalarValue::try_from_array(b.column(0).as_ref(), i).unwrap();
        let values: Vec<ScalarValue> = (0..literal.num_rows()).map(|i| value(&literal, i)).collect();
        assert!(values.windows(2).all(|w| w[0] == w[1]), "{sql}: rows differ: {values:?}");
        match &values[0] {
            ScalarValue::TimestampMicrosecond(Some(us), None) => {
                assert!(before.timestamp_micros() <= *us && *us <= after.timestamp_micros(), "{sql}: {us}");
            }
            ScalarValue::Date32(Some(d)) => {
                let d = *d as i64;
                assert!(day(before) <= d && d <= day(end), "{sql}: {d}");
                if day(before) == day(end) {
                    assert_eq!(value(&planned, 0), values[0], "{sql}");
                }
            }
            ScalarValue::Time64Nanosecond(Some(ns)) => {
                if nanos_of_day(before) <= nanos_of_day(after) {
                    assert!(nanos_of_day(before) <= *ns && *ns <= nanos_of_day(after), "{sql}: {ns}");
                }
            }
            other => panic!("{sql}: {other:?}"),
        }
    }

    #[tokio::test]
    async fn statement_times_are_as_planned() {
        let timestamp: &[(&str, &str)] = &[("v", "Timestamp(Microsecond, None)")];
        let date: &[(&str, &str)] = &[("v", "Date32")];
        let time: &[(&str, &str)] = &[("v", "Time64(Nanosecond)")];
        for (sql, columns) in [
            ("VALUES (now())", timestamp),
            ("VALUES (CURRENT_TIMESTAMP)", timestamp),
            ("VALUES (current_timestamp())", timestamp),
            ("VALUES (current_date)", date),
            ("VALUES (current_time)", time),
            ("VALUES (now()), (now())", timestamp),
            ("VALUES (CAST(now() AS DATE))", date),
        ] {
            statement_time_case(columns, sql).await;
        }
    }

    /// In a session with a time zone, rows of numbers, texts, dates and plain times are literals still, the same as in UTC;
    /// a TIMESTAMPTZ and the statement's time, which read its clock, are planned.
    #[tokio::test]
    async fn a_zones_literals_are_those_that_read_no_clock() {
        let table = [("n", "Int64"), ("s", "Utf8"), ("d", "Date32"), ("ts", "Timestamp(Microsecond, None)"), ("tz", "Timestamp(Microsecond, Some(\"+00:00\"))")];
        let target = meta(&table).schema().unwrap();
        let read = |sql: &'static str| {
            let target = target.clone();
            crate::set::in_zone(Some("Asia/Karachi".into()), async move { literal_rows(sql, &target) })
        };
        let plain = "VALUES (1, 'x', DATE '2026-10-13', TIMESTAMP '2026-10-13 10:30', '2026-10-13 10:30:00+02')";
        let (there, here) = (read(plain).await.expect("literals"), literal_rows(plain, &target).expect("literals"));
        assert_eq!(there.columns(), here.columns());
        // (its texts and times say whose clock reads them where they go into a TIMESTAMPTZ; in UTC nothing is said)
        let told = |b: &RecordBatch| b.schema().fields().iter().map(|f| f.metadata().get(crate::zones::GIVEN_IN).cloned().unwrap_or_default()).collect::<Vec<_>>();
        assert_eq!(told(&there), ["", "Asia/Karachi", "Asia/Karachi", "Asia/Karachi", "Asia/Karachi"]);
        assert_eq!(told(&here), ["", "", "", "", ""]);
        for sql in ["VALUES (TIMESTAMPTZ '2026-10-13 10:30')", "VALUES (CAST(TIMESTAMPTZ '2026-10-13 22:30:00Z' AS DATE))", "VALUES (now())", "VALUES (current_date)"] {
            assert!(literal_rows(sql, &target).is_some() && read(sql).await.is_none(), "{sql}");
        }
    }

    #[tokio::test]
    async fn several_columns_and_rows_are_as_planned() {
        let table = [("n", "Int64"), ("s", "Utf8"), ("x", "Float64"), ("ts", "Timestamp(Microsecond, None)")];
        agree(&table, "VALUES (1, 'x', 1.5, '2026-10-13 10:00:00'), (2, NULL, NULL, NULL), (NULL, 'z', -2.5e3, '2026-10-13 10:00')").await;
        agree(&[("v", "Int64")], "VALUES (CAST(NULL AS BIGINT)), (7)").await;
    }

    #[tokio::test]
    async fn fewer_or_more_values_than_columns_are_as_planned() {
        agree(&[("a", "Int64"), ("b", "Utf8"), ("c", "Float64")], "VALUES (1)").await;
        agree(&[("a", "Int64")], "VALUES (1, 2)").await; // (too many: an error both ways)
    }

    #[tokio::test]
    async fn a_row_gives_deleted_only_by_name() {
        let table = [("k", "Int64"), ("v", "Utf8"), ("_deleted", "Boolean")];
        agree(&table, "VALUES (1, 'x')").await;
        agree(&table, "VALUES (1, 'x', true)").await; // (one value too many: 42601 both ways)
    }

    #[tokio::test]
    async fn what_is_not_a_literal_is_planned() {
        let int = [("v", "Int64")];
        let not_literal = [
            "VALUES (now() + INTERVAL '1 day')",
            "VALUES (now(1))",
            "VALUES (random())",
            "VALUES (1 + 1)",
            "VALUES (nextval('s'))",
            "SELECT 1",
            "VALUES (1) ORDER BY 1",
            "VALUES ([1, 2])",
            "VALUES (TRY_CAST('x' AS INT))",
            "VALUES ($1)",
            "VALUES (1), (2.5)",
            "VALUES (TIMESTAMP '2026-10-13 10:30'), ('2026-10-13 10:30')",
            "VALUES (1); VALUES (2)",
            "VALUES (INTERVAL '1 day' + INTERVAL '1 hour')",
        ];
        for sql in not_literal {
            assert!(literal_rows(sql, &meta(&int).schema().unwrap()).is_none(), "{sql}");
        }
    }

    #[tokio::test]
    async fn a_cast_that_fails_is_planned_and_fails_there() {
        // (99,999,999,999 has more digits than DECIMAL(10, 2) holds: the planned path reports it)
        let decimal = [("v", "Decimal128(10, 2)")];
        assert!(literal_rows("VALUES (99999999999)", &meta(&decimal).schema().unwrap()).is_none());
        assert!(rows(&session(), &meta(&decimal), "VALUES (99999999999)").await.is_err());
    }

    /// The rows as `value_rows` parses them (an upsert's trees, `literal_rows_of`) give what `literal_rows` gives for the text.
    #[test]
    fn the_parsed_rows_give_the_literal_rows() {
        let trees = |sql: &str| value_rows(&crate::parsed::once(sql).unwrap()).unwrap().into_iter().map(<[_]>::to_vec).collect::<Vec<_>>();
        let cases = vec![
            (vec![("v", "Int64")], "VALUES (1), (-2)"),
            (vec![("v", "Utf8")], "VALUES ('it''s'), ('')"),
            (vec![("v", "Timestamp(Microsecond, None)")], "VALUES (TIMESTAMP '2026-10-13 10:30')"),
            (vec![("v", "Float64")], "VALUES (1e20), (1e-20)"),
        ];
        for (columns, sql) in cases {
            let target = meta(&columns).schema().unwrap();
            let of = literal_rows_of(&trees(sql), &target).unwrap_or_else(|| panic!("not literal: {sql}"));
            same(&of, &literal_rows(sql, &target).unwrap_or_else(|| panic!("not literal: {sql}")), sql);
        }
        // (what the text's way plans, the trees' way plans too: a value that isn't a literal, a DEFAULT, rows of two widths)
        let target = meta(&[("v", "Int64")]).schema().unwrap();
        for sql in ["VALUES (1), (1 + 1)", "VALUES (abs(-1))", "VALUES (DEFAULT)", "VALUES (v)"] {
            assert!(literal_rows(sql, &target).is_none() && literal_rows_of(&trees(sql), &target).is_none(), "{sql}");
        }
        let two = |a: i64, b: i64| vec![vec![ast::Expr::value(ast::Value::Number(a.to_string(), false))], (0..b).map(|_| ast::Expr::value(ast::Value::Number("1".into(), false))).collect()];
        assert!(literal_rows_of(&two(1, 2), &target).is_none() && literal_rows_of(&two(1, 0), &target).is_none(), "rows of two widths");
        assert!(literal_rows_of::<Vec<ast::Expr>>(&[], &target).is_none() && literal_rows_of(&[vec![]], &target).is_none(), "no rows, no values");
    }
    /// A bare literal is read as the planner reads it, whatever its digits: whole numbers to a BIGINT's ends and past them,
    /// decimals with zeros at either end, texts, NULL and booleans, with a minus and without. The long ones and the odd
    /// ones are the planner's (`bare` is None), and most aren't.
    #[test]
    fn a_bare_literal_is_what_the_planner_makes_of_it() {
        let config = crate::optimize::config(SessionConfig::new());
        let provider = Literals { options: config.options(), functions: vec![] };
        let planner = SqlToRel::new_with_options(&provider, ParserOptions::from(&config.options().sql_parser));
        let ctx = SimplifyContext::builder().with_config_options(Arc::clone(config.options())).build();
        let mut texts: Vec<String> = ["0", "00", "7", "007", "9223372036854775807", "9223372036854775808", "18446744073709551615", "18446744073709551616",
            "0.0", "0.00", ".5", ".05", "0.05", "00.50", "5.", "10.0", "100.25", "123456789012345.678", "1234567890123456.789", "0.000000000000000001",
            "99999999999999999.9", "999999999999999999.9", "1e5", "1.5e3", "1.5e-3", "1E400", "'it''s'", "''", "'1.5'", "NULL", "true", "FALSE", "E'a\\nb'", "X'61'", "DATE '2026-01-02'"]
            .map(String::from).to_vec();
        let mut seed = 7u64;
        for _ in 0..3000 {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            let (whole, part) = ((seed >> 20) as usize % 21, (seed >> 30) as usize % 6);
            let digits = format!("{:020}{:020}", seed, seed.rotate_left(17));
            texts.push(match part {
                0 => digits[..whole.max(1)].to_string(),
                part => format!("{}.{}", &digits[..whole], &digits[20..20 + part]),
            });
        }
        let mut read = 0;
        for text in texts.iter().flat_map(|t| [t.clone(), format!("-{t}"), format!("- {t}")]) {
            let Ok(tree) = crate::parsed::expression(&text) else { continue };
            let Some(v) = bare(&tree, true) else { continue };
            read += 1;
            assert_eq!(Some(v), plan(&planner, tree, &ctx, false), "{text}");
        }
        assert!(read > 6000, "{read} of {} read", texts.len() * 3);
        let of = |text: &str| bare(&crate::parsed::expression(text).unwrap(), false);
        assert!(of("1.5").is_none() && of("-0.25").is_none() && of("15") == Some(ScalarValue::Int64(Some(15))), "a node that reads 1.5 as a DOUBLE has the planner read it");
    }

    /// A DOUBLE's column whose values are DECIMALs of several types, whole numbers and NULLs has each in its place, as the
    /// planned rows have them; a text among numbers is planned.
    #[tokio::test]
    async fn a_columns_values_of_several_types_keep_their_places() {
        for (kind, sql) in [("Float64", "VALUES (1.5), (NULL), (22.25), (7), (0.1), (NULL), (1e3), (-3.5)"), ("Decimal128(12, 3)", "VALUES (NULL), (1.5), (22.255), (-7)"), ("Float64", "VALUES (NULL), (NULL)"), ("Int64", "VALUES (NULL), (5)"), ("Utf8", "VALUES ('a'), (NULL), ('')")] {
            agree(&[("v", kind)], sql).await;
        }
        assert!(literal_rows("VALUES (1), ('a')", &meta(&[("v", "Int64")]).schema().unwrap()).is_none());
    }
}
