//! A long list written out in a statement, `ARRAY[1, 2, …]`, as the one text its type reads: `CAST('{1,2,…}' AS BIGINT[])`.
//!
//! DataFusion plans each item of `make_array(…)` as an expression of its own (its name, its type, every rule over it), which for the
//! lists a bulk write sends (`FROM unnest($1::int[], $2::text[])`, a thousand values each) took four fifths of the statement. The
//! cast is one constant, read whole. Both are the same list: its items' type is the one `make_array` finds.

use crate::optimize::{any_exec, execs_up, PhysicalLooks};
use datafusion::arrow::array::Array;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult};
use datafusion::common::{Result, ScalarValue};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::logical_expr::{self, LogicalPlan};
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::execution_plan::replace_children_if_necessary;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::placeholder_row::PlaceholderRowExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::unnest::UnnestExec;
use datafusion::physical_plan::{ExecutionPlan, PhysicalExpr};
use datafusion::sql::sqlparser::ast::{self, Expr, Value, VisitorMut};
use futures::{FutureExt, TryStreamExt};
use std::fmt::Write;
use std::ops::ControlFlow;
use std::sync::Arc;

/// The longest list whose items are planned each: in a shorter one they are few, and what reads a statement's tree sees them.
const FEW: usize = 16;
/// The most values a VALUES has that is planned as it is: one with no more may have its plan kept.
const CELLS: usize = 200;
/// The most items a constant list has that is made rows while its statement is planned (`Made`).
const MOST: usize = 100_000;

/// The list of `items`, where it is a long one of plain values, all of one kind (numbers, booleans, dates, NULLs …). None for any
/// other, and for one of strings, whose items a value beside the list may read as its type (`quoted::Beside`): `alone`.
pub(crate) fn one_text(items: &[Expr]) -> Option<Expr> { written(items.iter()).filter(|(_, of)| !matches!(of, ast::DataType::Text)).map(|(text, of)| cast(text, of)) }

/// `e`, a list that nothing beside it reads (one cast to a type, or that `unnest` makes rows of), as `one_text`: one of strings too,
/// written as an array or as the call `friendly::arrays` makes of one.
pub(crate) fn alone(e: &mut Expr) {
    let made = match e {
        Expr::Nested(inner) => return alone(inner),
        Expr::Array(a) => written(a.elem.iter()),
        Expr::Function(f) if crate::text::object(&f.name) == "make_array" => match &f.args {
            ast::FunctionArguments::List(list) if list.args.len() > FEW => list.args.iter().map(plain).collect::<Option<Vec<_>>>().and_then(|items| written(items.into_iter())),
            _ => None,
        },
        _ => None,
    };
    if let Some((text, of)) = made {
        *e = cast(text, of);
    }
}

/// Whether `sql` may hold a VALUES that `made` writes.
pub(crate) fn wanted(sql: &str) -> bool { crate::text::has_word_ci(sql, &["values"]) }

/// Each long VALUES that `stmt` reads as a table, as lists (`of_rows`); and one it compares a value with, `x IN (VALUES (1), (2))`,
/// as a SELECT of it, whose column DataFusion then finds. One that is the statement, or an INSERT's own rows, stays as it is:
/// `write::planned` reads those by the table's columns.
pub(crate) fn made(stmt: &mut ast::Statement) { let _ = crate::walk::visit_mut(stmt, &mut Values::default()); }

/// Is `e` a VALUES of one row, `= ANY (VALUES (2))`'s, which sqlparser reads as a function's call?
pub(crate) fn one_row(e: &Expr) -> bool {
    matches!(e, Expr::Function(f) if matches!(&f.name.0[..], [n] if n.as_ident().is_some_and(|n| n.quote_style.is_none() && n.value.eq_ignore_ascii_case("values"))))
}

#[derive(Default)]
struct Values {
    stay: Vec<usize>, // (the addresses of the queries that do)
}

impl Values {
    fn stays(&mut self, q: &ast::Query) { self.stay.push(std::ptr::from_ref(q) as usize); }
}

impl VisitorMut for Values {
    type Break = ();

    fn pre_visit_statement(&mut self, s: &mut ast::Statement) -> ControlFlow<()> {
        if let ast::Statement::Query(q) | ast::Statement::Insert(ast::Insert { source: Some(q), .. }) = s {
            self.stays(q);
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, f: &mut ast::TableFactor) -> ControlFlow<()> {
        match f {
            ast::TableFactor::Derived { subquery, alias: Some(alias), .. } if alias.name.value == crate::rules::rows::LISTED => self.stays(subquery),
            _ => {}
        }
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, q: &mut ast::Query) -> ControlFlow<()> {
        // (an ORDER BY of its own may work with a row's values, which the lists' SELECT has as whole lists)
        if q.order_by.is_none() && !self.stay.contains(&(std::ptr::from_ref(&*q) as usize)) {
            of_rows(&mut q.body);
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        // (in brackets where an expression stands, `x = ANY ((VALUES (1), (2)))`, sqlparser reads its first row as a call and the others beside it)
        let rows = match &*e {
            Expr::Tuple(rows) if rows.first().is_some_and(one_row) => crate::text::print(&*e),
            e if one_row(e) => format!("({})", crate::text::print(e)),
            _ => return ControlFlow::Continue(()),
        };
        if let Ok(q) = crate::parsed::query(&format!("SELECT * FROM {rows} AS __l")) {
            *e = Expr::Subquery(q);
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        if let Expr::InSubquery { subquery: q, .. } | Expr::Subquery(q) = e {
            // (`x IN ((VALUES (1), (2)))`: a query in brackets is one whose body is that query)
            let mut q = &mut **q;
            while matches!(*q.body, ast::SetExpr::Query(_)) {
                let ast::SetExpr::Query(inner) = &mut *q.body else { return ControlFlow::Continue(()) };
                q = inner;
            }
            if matches!(*q.body, ast::SetExpr::Values(_)) {
                let values = std::mem::replace(q, crate::text::query_of(crate::text::select_of(vec![], vec![], None)));
                *q = crate::text::rows_of(values);
            }
        }
        ControlFlow::Continue(())
    }
}

/// A long VALUES of plain values, each column of one kind, as the rows of a list a column: `SELECT unnest(column1) AS column1, … FROM
/// (SELECT CAST('{1,2,…}' AS BIGINT[]) AS column1, …)`. Not an INSERT's own rows, which are read as its table's columns are (`rules::rows`).
pub(crate) fn of_rows(body: &mut ast::SetExpr) {
    let ast::SetExpr::Values(v) = &*body else { return };
    let width = v.rows.first().map_or(0, |r| r.content.len());
    if v.rows.len() * width <= CELLS || v.rows.iter().any(|r| r.content.len() != width) {
        return;
    }
    let columns: Option<Vec<_>> = (0..width).map(|i| written(v.rows.iter().map(|r| &r.content[i]))).collect();
    let Some(columns) = columns else { return };
    // (each list computed under a name of its own, as `lateral::written` does: DataFusion takes two unnests of one text for one)
    let names = |each: fn(usize) -> String| (1..=width).map(each).collect::<Vec<_>>().join(", ");
    let sql = format!("SELECT {} FROM (SELECT {}) AS __l", names(|i| format!("unnest(column{i}) AS column{i}")), names(|i| format!("NULL AS column{i}")));
    let Ok(mut made) = crate::parsed::query(&sql) else { return };
    let mut columns = columns.into_iter();
    let _ = crate::walk::visit_expressions_mut(&mut made, |e| {
        if matches!(e, Expr::Value(_)) {
            columns.next().into_iter().for_each(|(text, of)| *e = cast(text, of));
        }
        ControlFlow::<()>::Continue(())
    });
    *body = *made.body;
}

fn plain(a: &ast::FunctionArg) -> Option<&Expr> {
    match a {
        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => Some(e),
        _ => None,
    }
}

fn cast(text: String, of: ast::DataType) -> Expr {
    crate::text::cast(Expr::value(Value::SingleQuotedString(text)), ast::DataType::Array(ast::ArrayElemTypeDef::SquareBracket(Box::new(of), None)))
}

/// Postgres's text of the list (`{1,NULL,3}`), and its items' type.
fn written<'a>(items: impl ExactSizeIterator<Item = &'a Expr>) -> Option<(String, ast::DataType)> {
    if items.len() <= FEW {
        return None;
    }
    let mut text = String::with_capacity(items.len() * 8);
    let mut of = None;
    for (i, e) in items.enumerate() {
        text.push(if i == 0 { '{' } else { ',' });
        if let Some(kind) = item(e, false, &mut text)? {
            of = Some(match of {
                None => kind,
                Some(of) => one(of, kind)?,
            });
        }
    }
    text.push('}');
    Some((text, of?.named()?))
}

/// The type of one item. A decimal's is its digits before the point and after it: a list's has the most of each. A bare text has
/// none of its own: it is of its peers', and TEXT among bare texts (`untyped::values`).
#[derive(PartialEq)]
enum Kind {
    Named(ast::DataType),
    Decimal(u64, u64),
    Bare,
}

impl Kind {
    fn named(self) -> Option<ast::DataType> {
        match self {
            Kind::Named(t) => Some(t),
            Kind::Decimal(whole, part) => (whole + part <= 38).then(|| ast::DataType::Decimal(ast::ExactNumberInfo::PrecisionAndScale(whole + part, part as i64))),
            Kind::Bare => Some(ast::DataType::Text),
        }
    }
}

fn one(a: Kind, b: Kind) -> Option<Kind> {
    use ast::DataType as T;
    match (a, b) {
        (Kind::Decimal(a, b), Kind::Decimal(c, d)) => Some(Kind::Decimal(a.max(c), b.max(d))),
        (Kind::Named(t), Kind::Bare) | (Kind::Bare, Kind::Named(t)) => (width(&t) != Some(8)).then_some(Kind::Named(t)), // (a number may be a bare one)
        (Kind::Named(a), Kind::Named(b)) if a != b => (width(&a)?.max(width(&b)?) == 4).then_some(Kind::Named(T::Int(None))).or(Some(Kind::Named(T::BigInt(None)))),
        (a, b) => (a == b).then_some(a),
    }
}

/// A whole number's bytes.
fn width(t: &ast::DataType) -> Option<u8> {
    use ast::DataType as T;
    match t {
        T::SmallInt(None) | T::Int2(None) => Some(2),
        T::Int(None) | T::Integer(None) | T::Int4(None) => Some(4),
        T::BigInt(None) | T::Int8(None) => Some(8),
        _ => None,
    }
}

/// The type an item cast to `t` is of, where a list reads its text as the cast does.
fn read_alike(of: Option<Kind>, t: &ast::DataType) -> Option<Kind> {
    use ast::DataType as T;
    let number = matches!(of, Some(Kind::Named(T::BigInt(None))));
    let bare = matches!(of, None | Some(Kind::Bare));
    Some(Kind::Named(match t {
        T::DoublePrecision | T::Double(ast::ExactNumberInfo::None) | T::Float8 if number || bare || matches!(of, Some(Kind::Decimal(..))) => T::DoublePrecision,
        T::Text | T::Varchar(None) | T::CharacterVarying(None) if bare => T::Text,
        T::Bool | T::Boolean if bare => T::Boolean,
        T::Date | T::Timestamp(None, _) if bare => t.clone(),
        t => match (width(t)?, number || bare) {
            (2, true) => T::SmallInt(None),
            (4, true) => T::Int(None),
            (_, true) => T::BigInt(None),
            _ => return None,
        },
    }))
}

/// Is `t` TIMESTAMPTZ? Its text means a moment by the session's zone, which is said beside each constant of its own (`zones.rs`): a view
/// keeps it with the text, and an hour that a clock change repeats or skips has Postgres's moment.
pub(crate) fn zoned(t: &ast::DataType) -> bool { matches!(t, ast::DataType::Timestamp(_, ast::TimezoneInfo::Tz | ast::TimezoneInfo::WithTimeZone)) }

/// `e`'s text as an item of the list, put at the end of `text`, and its type: none for a NULL. None where `e` is no plain value.
fn item(e: &Expr, negative: bool, text: &mut String) -> Option<Option<Kind>> {
    use ast::DataType as T;
    Some(Some(match e {
        Expr::Nested(e) => return item(e, negative, text),
        Expr::UnaryOp { op: ast::UnaryOperator::Minus, expr } if !negative => match &**expr {
            Expr::Value(v) if matches!(v.value, Value::Number(..)) => return item(expr, true, text),
            _ => return None,
        },
        Expr::Value(v) => match &v.value {
            Value::Null => {
                text.push_str("NULL");
                return Some(None);
            }
            Value::Boolean(b) => {
                text.push_str(if *b { "t" } else { "f" });
                Kind::Named(T::Boolean)
            }
            Value::Number(n, false) => {
                let sign = if negative { "-" } else { "" };
                write!(text, "{sign}{n}").ok()?;
                let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
                match n.split_once('.') {
                    None if digits(n) && n.parse::<i64>().is_ok() => Kind::Named(T::BigInt(None)),
                    Some((whole, part)) if digits(whole) && digits(part) => Kind::Decimal(whole.trim_start_matches('0').len() as u64, part.len() as u64),
                    _ => return None,
                }
            }
            Value::SingleQuotedString(s) => {
                crate::casts::array_quoted(s, text);
                Kind::Bare
            }
            _ => return None,
        },
        Expr::TypedString(typed) if matches!(typed.data_type, T::Date | T::Time(..) | T::Timestamp(..)) && !zoned(&typed.data_type) => {
            crate::casts::array_quoted(crate::untyped::text_of(&typed.value.value)?, text);
            Kind::Named(typed.data_type.clone())
        }
        Expr::Cast { kind: ast::CastKind::Cast | ast::CastKind::DoubleColon, expr, data_type, format: None, .. } if !zoned(data_type) => {
            let from = text.len();
            match (item(expr, false, text)?, data_type) {
                // (a whole number as the Postgres door writes a parameter's, `pg_values::exact`; one of more digits its cast refuses)
                (Some(Kind::Named(T::BigInt(None))), T::Decimal(ast::ExactNumberInfo::PrecisionAndScale(p, 0))) => match text[from..].trim_start_matches(['-', '0']).len() as u64 <= *p {
                    true => Kind::Decimal(*p, 0),
                    false => return None,
                },
                // (one its own type doesn't hold is refused by its cast, though a wider item's type would hold it)
                (Some(_), t) if width(t).is_some_and(|bytes| !text[from..].parse::<i64>().is_ok_and(|n| (n >> (8 * bytes - 1)) == n >> 63)) => return None,
                (of, t) => read_alike(of, t)?,
            }
        }
        _ => return None,
    }))
}

/// How many rows an `unnest` of constant lists makes: its longest list's items.
pub(crate) fn rows_made(u: &logical_expr::Unnest) -> Option<u64> {
    let LogicalPlan::Projection(p) = u.input.as_ref() else { return None };
    if !matches!(p.input.as_ref(), LogicalPlan::EmptyRelation(e) if e.produce_one_row) {
        return None;
    }
    let length = |i: usize| match p.expr[i].clone().unalias_nested().data {
        logical_expr::Expr::Literal(ScalarValue::List(l), _) => Some(if l.is_null(0) { 0 } else { l.value_length(0) as u64 }),
        _ => None,
    };
    u.list_type_columns.iter().map(|(i, _)| length(*i)).collect::<Option<Vec<_>>>()?.into_iter().max()
}

/// The rows of an `unnest` of constant lists that a join reads, made as the statement is planned: which side of the join is hashed
/// goes by how many each has, and DataFusion's step says of its own that it doesn't know. (A VALUES' are known the same way.)
#[derive(Debug)]
pub(crate) struct Made;

/// `p`, or what it projects or filters, as `Made` makes its rows: whether it is such an `unnest`.
fn constant(p: &Arc<dyn ExecutionPlan>) -> bool {
    if let Some(u) = p.downcast_ref::<UnnestExec>() {
        let mut from = u.input();
        while let Some(p) = from.downcast_ref::<ProjectionExec>().filter(|p| p.expr().iter().all(|e| few(&e.expr))) {
            from = p.input();
        }
        return from.is::<PlaceholderRowExec>();
    }
    (p.is::<ProjectionExec>() || p.is::<FilterExec>()) && constant(p.children()[0])
}

/// Whether `e` is a column, or a value that is no list of more than `MOST`.
fn few(e: &Arc<dyn PhysicalExpr>) -> bool {
    match e.downcast_ref::<Literal>().map(|l| l.value()) {
        Some(ScalarValue::List(l)) => l.values().len() <= MOST,
        Some(_) => true,
        None => e.is::<Column>(),
    }
}

fn joins(p: &Arc<dyn ExecutionPlan>) -> bool { p.name().contains("Join") && p.children().into_iter().any(constant) }

fn rows_of(p: &Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    if !constant(p) {
        return Ok(Arc::clone(p));
    }
    if !p.is::<UnnestExec>() {
        return replace_children_if_necessary(Arc::clone(p), vec![rows_of(p.children()[0])?]);
    }
    // (nothing in it waits)
    let Some(rows) = p.execute(0, Default::default())?.try_collect::<Vec<_>>().now_or_never() else { return Ok(Arc::clone(p)) };
    Ok(MemorySourceConfig::try_new_exec(&[rows?], p.schema(), None)?)
}

impl PhysicalLooks for Made {
    fn looks(&self, plan: &Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> bool { any_exec(plan, &mut joins) }
}

impl PhysicalOptimizerRule for Made {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        execs_up(plan, &mut |p| {
            if !joins(&p) {
                return Ok(Transformed::no(p));
            }
            let read = p.children().into_iter().map(rows_of).collect::<Result<Vec<_>>>()?;
            Ok(Transformed::yes(replace_children_if_necessary(p, read)?))
        })
        .data()
    }

    fn name(&self) -> &str { "pondra_rows_made" }

    fn schema_check(&self) -> bool { true }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `items`, written over until the list is a long one: as `alone` writes it, and whether `one_text` does.
    fn long(items: &str) -> (String, bool) {
        let list = vec![items; FEW + 1].join(", ");
        let mut e = crate::expander::parse_expr(&format!("[{list}]")).expect(items);
        let any = matches!(&e, Expr::Array(a) if one_text(&a.elem).is_some());
        alone(&mut e);
        (crate::text::print(&e), any)
    }

    #[test]
    fn a_long_list_of_plain_values_is_the_text_its_type_reads() {
        for (items, one, of) in [
            ("1", "1", "BIGINT"),
            ("NULL, -2, (3), (-4)", "NULL,-2,3,-4", "BIGINT"),
            ("1.5, -10.25, 0.125", "1.5,-10.25,0.125", "DECIMAL(5,3)"),
            ("2.5, CAST(100 AS DECIMAL(3, 0))", "2.5,100", "DECIMAL(4,1)"),
            ("true, NULL, false", "t,NULL,f", "BOOLEAN"),
            ("DATE '2024-01-02'", "2024-01-02", "DATE"),
            ("TIMESTAMP '2024-01-02 03:04:05'", "\"2024-01-02 03:04:05\"", "TIMESTAMP"),
            ("DATE '2024-01-02', '2024-01-03'", "2024-01-02,2024-01-03", "DATE"),
            ("CAST(1 AS INT), 2::smallint", "1,2", "INT"),
            ("1::int, 2, '3'::int", "1,2,3", "BIGINT"),
            ("1.5::float8, 2::float8, 'NaN'::float8, NULL::float8", "1.5,2,NaN,NULL", "DOUBLE PRECISION"),
        ] {
            assert_eq!(long(items), (format!("CAST('{{{}}}' AS {of}[])", vec![one; FEW + 1].join(",")), true), "{items}");
        }
        // (strings, only where nothing beside the list reads them as another type)
        assert_eq!(long("'a', 'it''s', 'x,y', '', 'NULL'"), (format!("CAST('{{{}}}' AS TEXT[])", vec![r#"a,it''s,"x,y","","NULL""#; FEW + 1].join(",")), false));
    }

    #[test]
    fn any_other_list_is_left_as_it_is() {
        for items in ["TIMESTAMPTZ '2024-01-02 03:04:05'", "'2024-01-02 03:04:05'::timestamptz", "CAST(1000 AS DECIMAL(3, 0))", "1, 2.5", "1, 'a'", "a", "1 + 1", "NULL", "9223372036854775808", "DATE '2024-01-02', 5", "[1]", "1e3", "1.5::int", "1::text", "'a'::uuid", "'a'::varchar(3)", "99999999999999999999999999999999999999.5, 0.25", "1::int, 70000::smallint"] {
            let (text, any) = long(items);
            assert!(!text.starts_with("CAST('{") && !any, "{items}: {text}");
        }
        let mut few = crate::expander::parse_expr(&format!("[{}]", vec!["1"; FEW].join(", "))).unwrap();
        alone(&mut few);
        assert!(matches!(few, Expr::Array(_)), "{few}");
    }

    /// A VALUES of `rows` rows of `row`, `{i}` in it the row's number, as `of_rows` leaves it.
    fn values(row: &str, rows: usize) -> String {
        let rows: Vec<_> = (0..rows).map(|i| format!("({})", row.replace("{i}", &i.to_string()))).collect();
        let mut q = crate::parsed::query(&format!("VALUES {}", rows.join(", "))).expect(row);
        of_rows(&mut q.body);
        crate::text::print(&*q)
    }

    /// In brackets of its own too, which sqlparser reads as a query whose body is one, or as a tuple.
    #[test]
    fn a_values_that_is_compared_with_is_a_select_of_it() {
        for with in ["IN (VALUES (1), (2))", "NOT IN ((VALUES (1), (2)))", "IN (((VALUES (1))))", "= (VALUES (1))", "= ANY (VALUES (1), (2))", "= ANY ((VALUES (1), (2)))", "= ANY (VALUES (1))"] {
            let mut stmt = crate::parsed::read(&format!("SELECT a FROM t WHERE a {with}")).expect(with).remove(0);
            made(&mut stmt);
            let text = crate::text::print(&stmt);
            assert_eq!((text.matches("VALUES").count(), text.matches("FROM (VALUES").count()), (1, 1), "{with}: {text}");
        }
    }

    #[test]
    fn a_long_values_is_a_list_a_column() {
        let list = |f: &dyn Fn(usize) -> String| (0..101).map(f).collect::<Vec<_>>().join(",");
        let sql = format!(
            "SELECT unnest(column1) AS column1, unnest(column2) AS column2 FROM (SELECT CAST('{{{}}}' AS BIGINT[]) AS column1, CAST('{{{}}}' AS TEXT[]) AS column2) AS __l",
            list(&|i| i.to_string()),
            list(&|i| format!("a{i}")),
        );
        assert_eq!(values("{i}, 'a{i}'", 101), sql);
        for (row, rows) in [("{i}, 'a'", 100), ("{i}, a", 101), ("{i}, NULL", 101), ("1", 200)] {
            assert!(values(row, rows).starts_with("VALUES ("), "{row}");
        }
    }

    /// A join beside a long VALUES hashes the VALUES, whose rows are known, not the table; and answers as a short one's rows do.
    #[tokio::test]
    async fn a_join_knows_how_many_rows_a_long_values_has() {
        let ctx = crate::engine::session(datafusion::prelude::SessionConfig::new(), Default::default());
        ctx.sql("CREATE TABLE t AS SELECT value AS id, value * 2 AS v FROM generate_series(1, 20000)").await.unwrap().collect().await.unwrap();
        let rows = |n: usize| (1..=n).map(|i| format!("({i}, 'a{i}')")).collect::<Vec<_>>().join(", ");
        let sql = format!("SELECT count(*), sum(t.v), min(x.s) FROM t JOIN (VALUES {}) AS x (id, s) ON t.id = x.id", rows(150));
        let plan = crate::engine::sql(&ctx, &sql).await.unwrap().create_physical_plan().await.unwrap();
        let text = datafusion::physical_plan::displayable(plan.as_ref()).indent(false).to_string();
        assert!(!text.contains("UnnestExec"), "{text}");
        let (join, below) = text.split_once("HashJoinExec").expect(&text);
        assert!(!join.contains("DataSourceExec") && below.find("rows=150").or(below.find("partition_sizes=[1]")).is_some(), "{text}");
        let rows = datafusion::physical_plan::collect(plan, ctx.task_ctx()).await.unwrap();
        assert_eq!(datafusion::arrow::util::pretty::pretty_format_batches(&rows).unwrap().to_string().lines().nth(3), Some("| 150      | 22650    | a1       |"));
        // (none is made whose rows no join reads as they come, nor one of very many)
        for sql in [
            "SELECT t.id, q.l FROM t JOIN (SELECT array_agg(x) AS l FROM unnest([1, 2, 3]) AS u(x)) AS q ON t.id = array_length(q.l, 1)".to_string(),
            format!("SELECT count(*) FROM t JOIN unnest(generate_series(1, {})) AS u(x) ON t.id = u.x", MOST + 1),
        ] {
            let plan = crate::engine::sql(&ctx, &sql).await.unwrap().create_physical_plan().await.unwrap();
            assert!(any_exec(&plan, &mut |p| p.is::<UnnestExec>()), "{sql}");
        }
    }

    /// A long VALUES that is read as a table is lists, a column each; an INSERT's own rows and a statement's stay a VALUES. One
    /// that a value is compared with is a SELECT's, short or long.
    #[test]
    fn a_long_values_read_as_a_table_is_lists() {
        let write = |sql: &str, rows: usize| {
            let values = format!("VALUES {}", (0..rows).map(|i| format!("({i}, 'a{i}')")).collect::<Vec<_>>().join(", "));
            let mut stmt = crate::parsed::read(&sql.replace('@', &values)).unwrap().remove(0);
            made(&mut stmt);
            stmt.to_string()
        };
        for (sql, stays) in [
            ("UPDATE t SET s = v.s FROM (@) AS v (id, s) WHERE t.id = v.id", false),
            ("WITH v (id, s) AS (@) SELECT * FROM v", false),
            ("SELECT * FROM t WHERE (id, s) IN (@)", false),
            ("INSERT INTO t SELECT * FROM (@) AS v ON CONFLICT DO NOTHING", false),
            ("INSERT INTO t @", true),
            ("WITH a AS (INSERT INTO t @ RETURNING id) SELECT * FROM a", true),
            ("INSERT INTO t SELECT * FROM (@) AS __pondra_v(id, s)", true),
            ("@", true),
            ("SELECT * FROM (@ ORDER BY -column1) AS v", true),
        ] {
            assert_eq!(write(sql, 101).contains("VALUES"), stays, "{sql}");
        }
        assert_eq!(write("SELECT 1 WHERE (1, 'a') IN (@ LIMIT 1)", 2), "SELECT 1 WHERE (1, 'a') IN (SELECT * FROM (VALUES (0, 'a0'), (1, 'a1') LIMIT 1) AS __l)");
    }
}
