//! Texts of no type yet. A bare quoted text (`'2024-07-01'`) is of no type in Postgres until its place gives it one: a
//! function's parameter, or the other values its own becomes one column with. DataFusion takes it as a text there, so it
//! refused what Postgres's own pages write. Where a text is given its type, and by what:
//!
//! - a FROM's function's arguments: `Arguments`, the one place they are read. DataFusion works them out as it plans the FROM,
//!   before any analyzer's rule, by casts that know neither the session's zone nor a time with no seconds.
//! - a column of a VALUES: `values`, once DataFusion has refused the list, so one whose rows agree costs nothing. (An INSERT's
//!   takes its table's columns' types: `write::values_told`.)
//! - a CASE's results and a UNION's branches: `Beside`, for the types DataFusion's coercion doesn't take a text as. It takes
//!   one as a date or a time itself.
//!
//! What a text is beside values of a type is two functions that stand alone, for any rule: `peers_type`, the type its peers
//! give it, and `read_beside`, the text as a value of it.
//!
//! Each is a cast the statement could have written itself (`typed`), so the rules that read those read these: a text that
//! says no such value is refused as `'x'::date` is. A text of a type (`'a'::text`, a column's, a function's) is given none:
//! beside a DATE it is refused, as in Postgres.
use crate::optimize::{self, Looks, PlanStep};
use datafusion::arrow::array::{RecordBatch, RecordBatchOptions};
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNodeRecursion};
use datafusion::common::{plan_err, DFSchema, DataFusionError, Result, ScalarValue, TableReference};
use datafusion::config::ConfigOptions;
use datafusion::execution::SessionState;
use datafusion::logical_expr::expr::{Case, Cast};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::planner::{PlannedRelation, RelationPlanner, RelationPlannerContext, RelationPlanning};
use datafusion::logical_expr::{Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, Projection, Union, Values, Volatility};
use datafusion::optimizer::analyzer::{Analyzer, AnalyzerRule};
use datafusion::physical_expr::create_physical_expr;
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{self, FunctionArg, FunctionArgExpr, TableFactor, VisitorMut};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::ops::ControlFlow;
use std::sync::Arc;

/// `text` read as a `t`, as `'…'::t` reads it: a list's as the list of its items' texts, which is how the front writes a cast
/// to one (`pg_text::array_literals`).
fn typed(text: &str, t: &DataType) -> Result<Expr> {
    let literal = |s: Option<String>| Expr::Literal(ScalarValue::Utf8(s), None);
    let value = match t {
        DataType::Utf8 => return Ok(literal(Some(text.into()))),
        DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..) => {
            let items = crate::casts::list_literal(text).map_err(crate::codes::for_datafusion)?;
            datafusion::functions_nested::make_array::make_array_udf().call(items.into_iter().map(literal).collect())
        }
        _ => literal(Some(text.into())),
    };
    Ok(Expr::Cast(Cast::new(Box::new(value), t.clone())))
}

/// The type a bare text beside values of the types `peers` is of: the one they have, or the one they become one column as (a
/// float where one meets a DECIMAL). A NULL's says nothing. None where a text is among them (it is one too), where no type
/// takes them all, and for no peers.
pub(crate) fn peers_type(peers: impl IntoIterator<Item = DataType>) -> Option<DataType> {
    let mut types: Vec<DataType> = vec![];
    for t in peers {
        if crate::zones::worded(&t) {
            return None;
        }
        if !t.is_null() && !types.contains(&t) {
            types.push(t);
        }
    }
    match &types[..] {
        [one] => Some(one.clone()),
        several => crate::united::united(several),
    }
}

/// `text` as the value of type `t` it says beside others of it (`peers_type`). A number is read by its own digits, so no
/// peer's scale cuts it (`'2.25'` beside `1.5` is 2.25), and one that says no number of `t`'s kind is None: such a column
/// has always been one of texts here, as in Spark. A text that says no value of any other type is refused as `'…'::t` is.
pub(crate) fn read_beside(text: &str, t: &DataType) -> Result<Option<Expr>> {
    let digits = text.trim();
    let own = match t {
        t if t.is_decimal() => decimal(digits),
        t if t.is_integer() => digits.parse::<i128>().ok().map(|_| t.clone()),
        t if t.is_floating() => digits.parse::<f64>().ok().map(|_| t.clone()),
        t => return typed(text, t).map(Some),
    };
    own.map(|own| typed(digits, &own)).transpose()
}

/// The DECIMAL that holds just the digits a text writes: `-12.50`'s is (4, 2). None for any other text, or past 38 digits.
fn decimal(text: &str) -> Option<DataType> {
    let digits = text.strip_prefix(['-', '+']).unwrap_or(text);
    let (whole, part) = digits.split_once('.').unwrap_or((digits, ""));
    let n = whole.len() + part.len();
    let written = (1..=38).contains(&n) && whole.bytes().chain(part.bytes()).all(|b| b.is_ascii_digit());
    written.then(|| DataType::Decimal128(n as u8, part.len() as i8))
}

// ---- A FROM's function's arguments ----

/// A FROM's function given its arguments as a statement's own expressions are read: `generate_series('2008-03-01
/// 00:00'::timestamp, '2008-03-04 12:00', '10 hours')`, and `date_trunc('day', now())::timestamp` as the session's midnight.
/// A plan has it where its text may call one (`listen`): DataFusion hands a session's planners every FROM's item, each made
/// anew, so a statement that calls none would pay for it.
#[derive(Debug)]
pub struct Arguments;

/// `state`, a statement's own copy, with `Arguments` where one of `texts`, which it plans, may call a function in a FROM.
pub(crate) fn listen<'a>(state: &mut SessionState, texts: impl IntoIterator<Item = &'a str>) -> Result<()> {
    match texts.into_iter().any(may_call) {
        true => state.register_relation_planner(Arc::new(Arguments)),
        false => Ok(()),
    }
}

/// Whether `sql`, a query, may call a function in a FROM, by its text alone: a name and a `(` just after a FROM, a JOIN or a
/// LATERAL, or after a comma or a `(` anywhere past the first FROM. What the text doesn't tell says yes (a comment, a quoted
/// name, a text too long to be worth the look): one missed would be read by DataFusion's casts, and a yes for none costs a
/// move or two an item.
fn may_call(sql: &str) -> bool {
    const LONG: usize = 1 << 14;
    const BEFORE: [&[u8]; 3] = [b"from", b"join", b"lateral"];
    const NO_NAME: [&[u8]; 2] = [b"values", b"lateral"]; // (`(VALUES (1))`, `LATERAL (SELECT …)`)
    if sql.len() > LONG {
        return true;
    }
    let Some(from) = first_from(sql.as_bytes()) else { return false };
    let sql = &sql[from..];
    let part = |b: &u8| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'$' | b'.' | 0x80..);
    let one_of = |word: &[u8], words: &[&[u8]]| words.iter().any(|w| word.eq_ignore_ascii_case(w));
    let last = |text: &[u8]| text.iter().rposition(|b| !part(b)).map_or(0, |i| i + 1); // (where the word a text ends with begins)
    let called = |(at, _): (usize, &str)| {
        let named = sql.as_bytes()[..at].trim_ascii_end();
        let (before, name) = named.split_at(last(named));
        let ahead = before.trim_ascii_end();
        match ahead.last() {
            Some(b'"' | b'`' | b']') if ahead.len() == before.len() => true,
            _ if name.is_empty() || one_of(name, &NO_NAME) => false, // (a list, a subquery, a row)
            Some(b',' | b'(' | b'.') => true,
            Some(b) if part(b) => one_of(&ahead[last(ahead)..], &BEFORE),
            _ => name.starts_with(b"."),
        }
    };
    sql.contains('(') && (sql.match_indices('(').any(called) || sql.contains("--") || sql.contains("/*"))
}

/// Where a text first says FROM. Every statement pays for this look, so it goes 32 places at a time for an `fr`, a loop that
/// compiles to a few instructions: a tenth of a microsecond for a query of 400 bytes.
fn first_from(sql: &[u8]) -> Option<usize> {
    (0..sql.len()).step_by(32).find_map(|at| {
        let block = &sql[at..sql.len().min(at + 35)];
        let near = block.iter().zip(&block[1..]).fold(false, |near, (a, b)| near | ((a | 0x20 == b'f') & (b | 0x20 == b'r')));
        near.then(|| block.windows(4).position(|w| w.eq_ignore_ascii_case(b"from"))).flatten().map(|i| at + i)
    })
}

impl RelationPlanner for Arguments {
    fn plan_relation(&self, relation: TableFactor, context: &mut dyn RelationPlannerContext) -> Result<RelationPlanning> {
        let plain = |a: &FunctionArg| matches!(a, FunctionArg::Unnamed(FunctionArgExpr::Expr(_)));
        let called = match &relation {
            TableFactor::Table { name, args: Some(given), .. } if given.args.iter().all(plain) => name.0.first().and_then(|n| n.as_ident()).map(ToString::to_string),
            TableFactor::Function { name, args, with_ordinality: false, .. } if args.iter().all(plain) => Some(context.object_name_to_table_reference(name.clone())?.table().to_string()),
            _ => None,
        };
        let Some(called) = called else { return Ok(RelationPlanning::Original(Box::new(relation))) };
        // (planned as DataFusion plans each, `SqlToRel::create_default_relation`, under the names it gives them)
        let (table, given, alias) = match relation {
            TableFactor::Table { args: Some(given), alias, .. } => (format!("{called}()"), given.args, alias),
            TableFactor::Function { args, alias, .. } => (called.clone(), args, alias),
            _ => unreachable!("a function, by its name"),
        };
        let mut args = Vec::with_capacity(given.len());
        for a in given {
            let FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) = a else { unreachable!("each a value, as asked") };
            args.push(context.sql_expr_to_logical_expr(e, &DFSchema::empty())?);
        }
        let provider = context.context_provider();
        if matches!(called.as_str(), "generate_series" | "range") {
            args = series(args, provider.options());
        }
        let args = read(args, provider.options())?;
        // (two scans of one name are the same to DataFusion, whatever source each has (`TableScan`'s `eq`): it works out one of
        // two scalar subqueries over them and answers both with it. So a scan's own name says its arguments, as a hash, which
        // shows none of them in a plan's text)
        let mut asked = DefaultHasher::new();
        args.hash(&mut asked);
        let scan = TableReference::bare(format!("{called}({:x})", asked.finish()));
        let source = provider.get_table_function_source(&called, args)?;
        let plan = LogicalPlanBuilder::scan(scan, source, None)?.alias(TableReference::Bare { table: table.into() })?.build()?;
        Ok(RelationPlanning::Planned(Box::new(PlannedRelation::new(plan, alias))))
    }
}

/// The arguments of a FROM's `generate_series` or `range`, each cast to the type Postgres gives it beside the others
/// (`duck_lists::series_types`, which the list's function of the same name goes by). A FROM's series over DATEs is one of
/// TIMESTAMPs here, so a text beside a DATE is one; and two texts with an INTERVAL between them are TIMESTAMPTZs, the
/// series Postgres prefers.
fn series(args: Vec<Expr>, options: &ConfigOptions) -> Vec<Expr> {
    let none = DFSchema::empty();
    let Ok(own) = args.iter().map(|a| a.get_type(&none)).collect::<Result<Vec<_>>>() else { return args };
    let mut types = own.clone();
    if let [start, stop, step] = &mut types[..] {
        let texts = [&*start, &*stop].map(crate::zones::worded);
        if texts == [true, true] && matches!(step, DataType::Interval(_)) {
            *start = DataType::Timestamp(TimeUnit::Microsecond, options.execution.time_zone.as_deref().map(Arc::from));
        } else if texts != [false, false] {
            [start, stop].into_iter().filter(|t| crate::zones::dated(t)).for_each(|t| *t = DataType::Timestamp(TimeUnit::Microsecond, None));
        }
    }
    let Some(wanted) = crate::duck_lists::series_types(&types) else { return args };
    let cast = |((a, own), t): ((Expr, DataType), DataType)| if own == t { a } else { Expr::Cast(Cast::new(Box::new(a), t)) };
    args.into_iter().zip(own).zip(wanted).map(cast).collect()
}

/// `args`, over no table's columns, as the analyzer's rules leave a plan's expressions. DataFusion works out what is left. One that is a value already is as it is.
fn read(args: Vec<Expr>, options: &ConfigOptions) -> Result<Vec<Expr>> {
    let done = |e: &Expr| matches!(e, Expr::Literal(..) | Expr::Column(_));
    if args.iter().all(done) {
        return Ok(args);
    }
    let asked = args.iter().filter(|e| !done(e)).enumerate().map(|(i, e)| e.clone().alias(format!("a{i}")));
    let row = LogicalPlanBuilder::empty(true).project(asked.collect::<Vec<_>>())?.build()?;
    let row = Analyzer::with_rules(optimize::analyzer_rules()).execute_and_check(row, options, |_, _| {})?;
    let LogicalPlan::Projection(row) = row else { return plan_err!("a FROM's function takes values over no table's columns") };
    row.expr.iter().try_for_each(refused)?;
    let mut row = row.expr.into_iter();
    args.into_iter().map(|e| if done(&e) { Ok(e) } else { Ok(row.next().unwrap_or(e).unalias()) }).collect()
}

/// The refusal of `e`, a value of literals and of calls that answer the same each time (`'soon'` for a TIMESTAMP): DataFusion leaves
/// one it can't work out as it is, and the FROM's function would refuse the expression, not the value.
fn refused(e: &Expr) -> Result<()> {
    let mut steady = true;
    crate::optimize::expr_seen(e, &mut |e| {
        steady &= match e {
            Expr::Literal(..) | Expr::Alias(_) | Expr::Cast(_) | Expr::TryCast(_) | Expr::BinaryExpr(_) | Expr::Negative(_) => true,
            Expr::ScalarFunction(f) => f.func.signature().volatility == Volatility::Immutable,
            _ => false,
        };
        Ok(if steady { TreeNodeRecursion::Continue } else { TreeNodeRecursion::Stop })
    })?;
    if !steady {
        return Ok(());
    }
    let row = RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &RecordBatchOptions::new().with_row_count(Some(1)))?;
    create_physical_expr(e, &DFSchema::empty(), &Default::default(), &Default::default())?.evaluate(&row).map(|_| ())
}

// ---- VALUES ----

/// Whether a refusal's words are planning's of a VALUES for a column whose rows are of two types: what `values` reads again.
pub fn mixed(said: &str) -> bool {
    said.contains("Inconsistent data type across values list") || said.contains("Inconsistent metadata across values list")
}

/// `stmt`, which planning refused (`mixed`), planned with each bare text of a VALUES' column that holds something else as a
/// value of the type the others have: `VALUES (1, '2024-07-01'), (2, now())`. The text is taken out and a parameter of
/// ours put in its place, which is of no type to DataFusion too, so it types the column by the others and casts the
/// parameter to that; then the text goes back in, under that cast. Where a column holds no bare text, or its others don't
/// agree either, it is refused in Postgres's words.
pub async fn values(state: &SessionState, sql: &str, mut stmt: Statement, refused: DataFusionError) -> Result<LogicalPlan> {
    let mut texts = Texts::default();
    if let Some(tree) = tree(&mut stmt) {
        let _ = crate::walk::visit_mut(tree, &mut texts);
    }
    if !texts.found {
        return Err(worded(refused));
    }
    let plan = match crate::whole_groups::planned(state, sql, stmt).await {
        Ok(plan) => plan,
        Err(e) if e.to_string().contains(TAKEN) => return Err(worded(refused)), // (a PREPARE that names its parameters' types has none of ours)
        Err(e) => return Err(worded(e)),
    };
    retyped(plan, &mut |plan| match plan {
        LogicalPlan::Values(v) => filled(v, &texts.taken),
        plan => Ok(Transformed::no(plan)),
    })
    .data()
}

/// The SQL statement of `s`, under any EXPLAIN.
pub(crate) fn tree(s: &mut Statement) -> Option<&mut ast::Statement> {
    match s {
        Statement::Statement(s) => Some(s.as_mut()),
        Statement::Explain(e) => tree(&mut e.statement),
        _ => None,
    }
}

/// What the parameter in place of a taken text is named, before its place in `Texts::taken`.
const TAKEN: &str = "$pondra_text_";

/// The bare texts taken out of a statement's VALUES (`values`), and whether a value was written another way.
#[derive(Default)]
struct Texts {
    taken: Vec<String>,
    found: bool,
}

impl VisitorMut for Texts {
    type Break = ();

    fn post_visit_query(&mut self, q: &mut ast::Query) -> ControlFlow<()> {
        let mut bodies = vec![q.body.as_mut()];
        while let Some(body) = bodies.pop() {
            match body {
                ast::SetExpr::SetOperation { left, right, .. } => bodies.extend([left.as_mut(), right.as_mut()]),
                ast::SetExpr::Values(v) => (0..v.rows.first().map_or(0, |r| r.content.len())).for_each(|column| self.take(&mut v.rows, column)),
                _ => {}
            }
        }
        ControlFlow::Continue(())
    }
}

impl Texts {
    /// The bare texts of a column of `rows` that holds something of a type too, taken out; or, where that type is one its own
    /// cast marks (`marked`), each cast as that one is, and each bare NULL, which has no mark either.
    fn take(&mut self, rows: &mut [ast::Parens<Vec<ast::Expr>>], column: usize) {
        let cells = || rows.iter().filter_map(|r| r.content.get(column));
        if cells().all(|e| quoted(e).is_some() || untold(e)) {
            return;
        }
        let like = cells().find(|e| marked(e, ast::Value::Null).is_some()).cloned();
        for cell in rows.iter_mut().filter_map(|r| r.content.get_mut(column)) {
            let text = quoted(cell).map(String::from);
            let read = match (&like, text) {
                (Some(like), Some(s)) => marked(like, ast::Value::SingleQuotedString(s)),
                (Some(like), None) if null(cell) => marked(like, ast::Value::Null),
                (None, Some(s)) => {
                    self.taken.push(s);
                    Some(ast::Expr::value(ast::Value::Placeholder(format!("{TAKEN}{}", self.taken.len() - 1))))
                }
                _ => None,
            };
            if let Some(read) = read {
                *cell = read;
                self.found = true;
            }
        }
    }
}

/// The text of a bare quoted one, in any brackets round it: `'a'`, `('a')`, `E'a'`, `$$a$$`. The one place that says whether
/// an expression is a literal a cast or a comparison may read (Django casts `('{a,b}')::varchar[]`).
pub(crate) fn quoted(e: &ast::Expr) -> Option<&str> {
    match e {
        ast::Expr::Nested(e) => quoted(e),
        ast::Expr::Value(v) => text_of(&v.value),
        _ => None,
    }
}

/// The text of a quoted value.
pub(crate) fn text_of(v: &ast::Value) -> Option<&str> {
    match v {
        ast::Value::SingleQuotedString(s) | ast::Value::EscapedStringLiteral(s) => Some(s),
        ast::Value::DollarQuotedString(s) => Some(&s.value),
        _ => None,
    }
}

/// Whether `e` says no type of its own, and isn't a text: a NULL, or a parameter.
pub(crate) fn untold(e: &ast::Expr) -> bool {
    match e {
        ast::Expr::Nested(e) => untold(e),
        ast::Expr::Value(v) => matches!(v.value, ast::Value::Null | ast::Value::Placeholder(_)),
        _ => false,
    }
}

/// Whether `e` is a bare NULL.
fn null(e: &ast::Expr) -> bool {
    match e {
        ast::Expr::Nested(e) => null(e),
        ast::Expr::Value(v) => matches!(v.value, ast::Value::Null),
        _ => false,
    }
}

/// `value`, a text or a NULL, cast as `e` is, where `e` is a cast to a type kept as another marked with its name
/// (`'10.0.0.1'::inet`, and `'{}'::jsonb`, which the front has made a `pondra_jsonb('{}')`): only its own cast gives a value
/// that mark, and DataFusion refuses a column of values marked apart, a NULL's too.
fn marked(e: &ast::Expr, value: ast::Value) -> Option<ast::Expr> {
    let to = match e {
        ast::Expr::Nested(e) => return marked(e, value),
        ast::Expr::Function(f) => {
            let name = f.name.to_string();
            return matches!(name.as_str(), "pondra_json" | "pondra_jsonb").then(|| crate::text::function(&name, vec![ast::Expr::value(value)]));
        }
        ast::Expr::Cast { data_type, .. } => data_type,
        ast::Expr::TypedString(t) => &t.data_type,
        _ => return None,
    };
    matches!(to, ast::DataType::Custom(..)).then(|| crate::text::cast(ast::Expr::value(value), to.clone()))
}

/// `v` with the texts `taken` back in their places, each of the type its column has by now.
fn filled(mut v: Values, taken: &[String]) -> Result<Transformed<LogicalPlan>> {
    let text = |e: &Expr| match e {
        Expr::Placeholder(p) => p.id.strip_prefix(TAKEN).and_then(|n| taken.get(n.parse::<usize>().ok()?)),
        _ => None,
    };
    let (mut any, mut alone) = (false, false);
    for e in v.values.iter_mut().flatten() {
        let read = match &*e {
            Expr::Cast(c) => text(&c.expr).map(|s| typed(s, c.field.data_type())),
            // (nothing else in its column has a type, `nullif(NULL, NULL)`: the column is one of texts)
            e => text(e).map(|s| { alone = true; typed(s, &DataType::Utf8) }),
        };
        if let Some(read) = read {
            *e = read?;
            any = true;
        }
    }
    let v = LogicalPlan::Values(v);
    Ok(Transformed::new_transformed(if alone { optimize::settled(v)? } else { v }, any))
}

/// A refusal of a VALUES whose column has two types in Postgres's words, and of its code; any other as it is.
fn worded(e: DataFusionError) -> DataFusionError {
    let said = e.strip_backtrace();
    let types = said.contains("Inconsistent data type across values list").then(|| said.split_once("Was ")?.1.split_once(" but found ")).flatten();
    let Some((one, other)) = types else { return e };
    let name = |t: &str| t.trim().parse::<DataType>().map_or_else(|_| t.trim().to_string(), |t| crate::type_names::type_of(&t));
    crate::codes::for_datafusion(crate::codes::coded("42804", format!("VALUES types {} and {} cannot be matched", name(one), name(other))))
}

// ---- A CASE's results, a UNION's branches ----

/// A bare text among a CASE's results or a UNION's branches as a value of the type the others have, where that is one
/// DataFusion's coercion doesn't take a text as (`takes`): `CASE WHEN x THEN true ELSE 'f' END` was refused, a text beside a
/// bytea was its own bytes (`\x61`'s four characters), and one beside a number made texts of them all, `ORDER BY`'s 10 before
/// its 9. Before type coercion, which does those; and before `FloatsWin`, which then sees the number a text is.
#[derive(Debug)]
pub struct Beside;

/// Whether a text beside values of this type is left to `Beside`.
fn takes(t: &DataType) -> bool {
    use DataType::*;
    t.is_numeric() || matches!(t, Boolean | Interval(_) | Binary | LargeBinary | BinaryView | List(_) | LargeList(_) | FixedSizeList(..))
}

/// The text of a bare one.
pub(crate) fn bare(e: &Expr) -> Option<&str> {
    match e {
        Expr::Literal(ScalarValue::Utf8(Some(s)), _) => Some(s),
        _ => None,
    }
}

/// What a UNION's branch writes as its column `i`, under the name it gives it.
pub(crate) fn written(p: &LogicalPlan, i: usize) -> Option<&Expr> {
    let LogicalPlan::Projection(p) = p else { return None };
    match p.expr.get(i)? {
        Expr::Alias(a) => Some(a.expr.as_ref()),
        e => Some(e),
    }
}

/// A CASE's results.
fn results(c: &Case) -> impl Iterator<Item = &Expr> {
    c.when_then_expr.iter().map(|(_, then)| then.as_ref()).chain(c.else_expr.as_deref())
}

/// Whether a bare text is among a CASE's results.
fn has_text(c: &Case) -> bool { results(c).any(|e| bare(e).is_some()) }

impl Looks for Beside {
    fn looks(&self, step: &LogicalPlan, _: &ConfigOptions) -> bool {
        let LogicalPlan::Union(u) = step else { return false };
        let text = |i: usize| u.inputs.iter().any(|p| written(p, i).and_then(bare).is_some());
        let taking = |i: usize| u.inputs.iter().filter_map(|p| p.schema().fields().get(i)).any(|f| takes(f.data_type()));
        (0..u.schema.fields().len()).any(|i| text(i) && taking(i))
    }

    fn looks_in(&self, e: &Expr, _: &ConfigOptions) -> bool {
        let may_take = |e: &Expr| match e {
            Expr::Literal(v, _) => takes(&v.data_type()),
            Expr::Cast(c) => takes(c.field.data_type()),
            Expr::TryCast(c) => takes(c.field.data_type()),
            _ => true, // (a column's or a function's: `gives`, by its step's schema)
        };
        matches!(e, Expr::Case(c) if has_text(c) && results(c).any(may_take))
    }

    fn analyze_told(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<Transformed<LogicalPlan>> {
        // (`CASE WHEN … THEN 'none' ELSE name END` is in many a query: asked by a walk that reads, as the one below takes a plan apart)
        if !optimize::any_step(&plan, &mut |step| self.gives(step, config)) {
            return Ok(Transformed::no(plan));
        }
        // (a subquery holds the type each column it reads of its outer row was planned as: a text there may be one of these)
        let outer = |e: &Expr| matches!(e, Expr::OuterReferenceColumn(f, _) if crate::zones::worded(f.data_type()));
        let held = optimize::any_step(&plan, &mut |step| optimize::any_expr(step, &mut |e| outer(e)));
        retyped(plan, &mut |plan| match plan {
            plan if !optimize::wants(self, &plan, config) => Ok(Transformed::no(plan)),
            LogicalPlan::Union(u) => branches(u, held),
            plan => {
                let schema = crate::casts::plan_schema(&plan)?;
                let names = NamePreserver::new(&plan);
                let read = optimize::exprs_mapped(plan, &mut |e| {
                    let name = names.save(&e);
                    let read = optimize::expr_up(e, &mut |e| match e {
                        Expr::Case(c) => cases(c, &schema, held),
                        e => Ok(Transformed::no(e)),
                    })?;
                    Ok(read.update_data(|e| name.restore(e)))
                })?;
                if read.transformed { read.map_data(optimize::settled) } else { Ok(read) }
            }
        })
    }
}

impl Beside {
    /// Whether a text of this step's own is read as another type.
    fn gives(&self, step: &LogicalPlan, config: &ConfigOptions) -> bool {
        match step {
            LogicalPlan::Union(u) => self.looks(step, config) && (0..u.schema.fields().len()).any(|i| !matches!(branch_texts(u, i, false), Ok(None))),
            step if optimize::any_expr(step, &mut |e| self.looks_in(e, config)) => match crate::casts::plan_schema(step) {
                Ok(schema) => optimize::any_expr(step, &mut |e| matches!(e, Expr::Case(c) if !matches!(case_texts(c, &schema, false), Ok(None)))),
                Err(_) => true,
            },
            _ => false,
        }
    }
}

impl AnalyzerRule for Beside {
    fn name(&self) -> &str { "pondra_untyped" }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        self.analyze_told(plan, config).data()
    }
}

/// `plan` rewritten bottom-up by `f`, with the schema of each step over one that changed made again: a column's type is now
/// another. (`recompute_schema` keeps a UNION's as it was.)
fn retyped(plan: LogicalPlan, f: &mut PlanStep) -> Result<Transformed<LogicalPlan>> {
    let mut changed = false;
    optimize::plans_told(plan, &mut |plan| {
        let plan = f(plan)?;
        changed |= plan.transformed;
        match (changed, plan.data) {
            (true, LogicalPlan::Union(u)) => Union::try_new_with_loose_types(u.inputs).map(|u| Transformed::yes(LogicalPlan::Union(u))),
            (true, plan) => plan.recompute_schema().map(Transformed::yes),
            (false, plan) => Ok(Transformed::no(plan)),
        }
    })
}

/// A field's type as `peers_type` is asked of it: a text's, which gives a text none, for one `Beside` leaves as it was, and
/// for one marked with the name of a type of its own (an extension's, kept as bytes).
fn told(f: &Field) -> DataType {
    let named = [crate::column_types::MARK, crate::column_types::EXTENSION].iter().any(|k| f.metadata().contains_key(*k));
    match f.data_type() {
        t if !named && (t.is_null() || takes(t)) => t.clone(),
        _ => DataType::Utf8,
    }
}

/// The type of `e` as `told` tells it. A CASE that still has a bare text will be of texts, or a date's: DataFusion says its
/// first result's type until its coercion.
fn told_of(e: &Expr, schema: &DFSchema) -> DataType {
    match e {
        Expr::Case(c) if has_text(c) => DataType::Utf8,
        e => e.to_field(schema).map_or(DataType::Utf8, |(_, f)| told(&f)),
    }
}

/// The bare texts of a CASE's results, in their order, each read as the others' type. None where they are left as they are.
/// `held`: a type the plan holds elsewhere by then (`analyze_told`) can't change, a CASE's that was planned as a text's.
fn case_texts(c: &Case, schema: &DFSchema, held: bool) -> Result<Option<Vec<Expr>>> {
    if !has_text(c) || held && results(c).find(|e| !matches!(e, Expr::Literal(v, _) if v.is_null())).is_some_and(|e| bare(e).is_some()) {
        return Ok(None);
    }
    let Some(t) = peers_type(results(c).filter(|e| bare(e).is_none()).map(|e| told_of(e, schema))) else { return Ok(None) };
    results(c).filter_map(bare).map(|s| read_beside(s, &t).transpose()).collect::<Option<Result<Vec<_>>>>().transpose()
}

/// A CASE with its bare texts of its other results' type.
fn cases(mut c: Case, schema: &DFSchema, held: bool) -> Result<Transformed<Expr>> {
    let Some(read) = case_texts(&c, schema, held)? else { return Ok(Transformed::no(Expr::Case(c))) };
    let texts = c.when_then_expr.iter_mut().map(|(_, then)| then).chain(c.else_expr.as_mut()).filter(|e| bare(e).is_some());
    for (text, read) in texts.zip(read) {
        **text = read;
    }
    Ok(Transformed::yes(Expr::Case(c)))
}

/// The bare texts a UNION's branches write as column `i`, each with its branch's place, read as `case_texts` reads a CASE's.
fn branch_texts(u: &Union, i: usize, held: bool) -> Result<Option<Vec<(usize, Expr)>>> {
    let text = |p: &LogicalPlan| written(p, i).and_then(bare).is_some();
    if !u.inputs.iter().any(|p| text(p)) || held && crate::zones::worded(u.schema.field(i).data_type()) {
        return Ok(None);
    }
    let peers = u.inputs.iter().filter(|p| !text(p)).map(|p| match written(p, i) {
        Some(Expr::Case(c)) if has_text(c) => DataType::Utf8,
        _ => p.schema().fields().get(i).map_or(DataType::Utf8, |f| told(f)),
    });
    let Some(t) = peers_type(peers) else { return Ok(None) };
    let texts = u.inputs.iter().enumerate().filter_map(|(branch, p)| Some((branch, bare(written(p, i)?)?)));
    texts.map(|(branch, s)| Some(read_beside(s, &t).transpose()?.map(|e| (branch, e)))).collect::<Option<Result<Vec<_>>>>().transpose()
}

/// A UNION with its branches' bare texts of the other branches' types, column by column.
fn branches(u: Union, held: bool) -> Result<Transformed<LogicalPlan>> {
    let mut read: Vec<Vec<(usize, Expr)>> = vec![vec![]; u.inputs.len()];
    for i in 0..u.schema.fields().len() {
        for (branch, e) in branch_texts(&u, i, held)?.unwrap_or_default() {
            read[branch].push((i, e));
        }
    }
    if read.iter().all(Vec::is_empty) {
        return Ok(Transformed::no(LogicalPlan::Union(u)));
    }
    let inputs = u.inputs.into_iter().zip(read).map(|(p, read)| {
        if read.is_empty() {
            return Ok(p);
        }
        let LogicalPlan::Projection(p) = Arc::unwrap_or_clone(p) else { unreachable!("a branch that writes a text is a projection") };
        let mut columns = p.expr;
        for (i, e) in read {
            let (table, field) = p.schema.qualified_field(i);
            columns[i] = e.alias_qualified(table.cloned(), field.name());
        }
        Ok(Arc::new(LogicalPlan::Projection(Projection::try_new(columns, p.input)?)))
    }).collect::<Result<Vec<_>>>()?;
    Ok(Transformed::yes(LogicalPlan::Union(Union::try_new_with_loose_types(inputs)?)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::{SessionConfig, SessionContext};

    /// A session in `zone`, set as a SET sets it, which tells the functions that read it.
    async fn session(zone: &str) -> SessionContext {
        let ctx = crate::engine::session(SessionConfig::new(), Default::default());
        ctx.sql(&format!("SET datafusion.execution.time_zone = '{zone}'")).await.unwrap().collect().await.unwrap();
        ctx
    }

    /// The rows of `sql`, each as its columns' text joined by `|` (nothing for a NULL); or its refusal, its SQLSTATE first. The
    /// engine's own reading, with no front before it: a cast's column beside the ORDER BY's has a name of its own, and an
    /// INTERVAL's text is in the parser's words.
    async fn answer(ctx: &SessionContext, sql: &str) -> Result<Vec<String>, String> {
        let found = async { anyhow::Ok(crate::engine::sql(ctx, sql).await?.collect().await?) }.await;
        let found = found.map_err(|e| format!("{} {}", crate::codes::of(&e), crate::codes::words(&e)))?;
        let text = |c: &datafusion::arrow::array::ArrayRef, row| datafusion::arrow::util::display::array_value_to_string(c, row).unwrap();
        Ok(found.iter().flat_map(|b| (0..b.num_rows()).map(move |row| b.columns().iter().map(|c| text(c, row)).collect::<Vec<_>>().join("|"))).collect())
    }

    /// Each query's rows, all of Postgres 16.15's (a list's text apart, which is DuckDB's: `[1, 2]`); every one that differs,
    /// said at once.
    async fn agree(ctx: &SessionContext, cases: &[(String, &[&str])]) {
        let mut wrong = vec![];
        for (sql, rows) in cases {
            let got = answer(ctx, sql).await;
            if got.as_ref().ok().map(|r| r.iter().map(String::as_str).collect::<Vec<_>>()).as_deref() != Some(*rows) {
                wrong.push(format!("{sql}\n  got {got:?}\n  not {rows:?}"));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    fn from(item: &str) -> String { format!("SELECT CAST(s AS VARCHAR) FROM {item} AS g(s)") }

    #[tokio::test]
    async fn a_from_functions_arguments_are_read_as_a_statements_own() {
        let cases: &[(&str, &[&str])] = &[
            // (Postgres's own page on its set returning functions)
            ("generate_series('2008-03-01 00:00'::timestamp, '2008-03-04 12:00', '10 hours')", &["2008-03-01 00:00:00", "2008-03-01 10:00:00", "2008-03-01 20:00:00", "2008-03-02 06:00:00", "2008-03-02 16:00:00", "2008-03-03 02:00:00", "2008-03-03 12:00:00", "2008-03-03 22:00:00", "2008-03-04 08:00:00"]),
            ("generate_series('2001-10-22 00:00 -04:00'::timestamptz, '2001-10-24 00:00 -05:00'::timestamptz, '1 day'::interval)", &["2001-10-22 04:00:00+00", "2001-10-23 04:00:00+00", "2001-10-24 04:00:00+00"]),
            ("generate_series(1.1, 4, 1.3)", &["1.1", "2.4", "3.7"]),
            // (whichever end says the type)
            ("generate_series('2008-03-01 00:00', '2008-03-01 12:00'::timestamp, '10 hours')", &["2008-03-01 00:00:00", "2008-03-01 10:00:00"]),
            ("generate_series('2024-01-01', '2024-01-02', INTERVAL '12 hours')", &["2024-01-01 00:00:00+00", "2024-01-01 12:00:00+00", "2024-01-02 00:00:00+00"]),
            ("LATERAL generate_series('2024-01-01 10:00'::timestamp, '2024-01-01 12:00', '1 hour')", &["2024-01-01 10:00:00", "2024-01-01 11:00:00", "2024-01-01 12:00:00"]),
            // (a step of parts both ways)
            ("generate_series(TIMESTAMP '2024-01-01 00:00', '2024-01-05', '1 day -1 hour')", &["2024-01-01 00:00:00", "2024-01-01 23:00:00", "2024-01-02 22:00:00", "2024-01-03 21:00:00", "2024-01-04 20:00:00"]),
            // (numbers: the places of the finer of the start and the step)
            ("generate_series(1, 2.5)", &["1", "2"]),
            ("generate_series(1.25, 2, 0.25)", &["1.25", "1.50", "1.75", "2.00"]),
            ("generate_series(5.0, 1, -1.5)", &["5.0", "3.5", "2.0"]),
            ("generate_series(-1.5, 1.5, 1.5)", &["-1.5", "0.0", "1.5"]),
            ("generate_series(1.5, '4')", &["1.5", "2.5", "3.5"]),
            ("generate_series('1', 3)", &["1", "2", "3"]),
            ("generate_series(1, 5, '2')", &["1", "3", "5"]),
            // (a NULL of any place is no rows)
            ("generate_series(1, NULL)", &[]),
            ("generate_series(1.5, NULL)", &[]),
            ("generate_series(TIMESTAMP '2024-01-01', NULL, '1 day')", &[]),
            ("unnest(ARRAY['2024-01-01 10:00', '2024-01-02 11:30+05']::timestamp[])", &["2024-01-01 10:00:00", "2024-01-02 11:30:00"]),
            ("unnest(ARRAY['2024-01-01 10:00', '2024-01-02 11:30+05']::timestamptz[])", &["2024-01-01 10:00:00+00", "2024-01-02 06:30:00+00"]),
            ("unnest(ARRAY['1 day', '03:04']::interval[])", &["1 day", "03:04:00"]),
        ];
        agree(&session("+00:00").await, &cases.iter().map(|(item, rows)| (from(item), *rows)).collect::<Vec<_>>()).await;
        // (Postgres's is a series of TIMESTAMPTZs over DATEs: ours is of TIMESTAMPs)
        let dates = from("generate_series(DATE '2024-01-01', '2024-01-02 12:00', '12 hours')");
        agree(&session("+00:00").await, &[(dates, &["2024-01-01 00:00:00", "2024-01-01 12:00:00", "2024-01-02 00:00:00", "2024-01-02 12:00:00"])]).await;
    }

    /// Two calls of one function are two scans, whatever else about them is the same: DataFusion knows a scan by its name, and
    /// worked out one of two scalar subqueries for both.
    #[tokio::test]
    async fn two_calls_of_a_from_function_are_told_apart() {
        let ctx = session("+00:00").await;
        agree(&ctx, &[
            ("SELECT (SELECT max(value) FROM generate_series(1, 3)) AS a, (SELECT max(value) FROM generate_series(1, 5)) AS b".into(), &["3|5"]),
            ("SELECT (SELECT count(*) FROM range(3)) AS a, (SELECT count(*) FROM range(5)) AS b, (SELECT count(*) FROM range(3)) AS c".into(), &["3|5|3"]),
            ("SELECT count(*) FROM range(9) AS r(v) WHERE v > (SELECT min(value) FROM range(2, 4)) AND v < (SELECT min(value) FROM range(5, 7))".into(), &["2"]),
            ("SELECT (SELECT max(x) FROM unnest([1, 2]) AS u(x)) AS a, (SELECT max(x) FROM unnest([1, 7]) AS u(x)) AS b".into(), &["2|7"]),
            // (its columns are found under the function's name still)
            ("SELECT \"generate_series()\".value FROM generate_series(2, 2)".into(), &["2"]),
        ]).await;
        // (what a call was given may be a secret, so its scan doesn't show it)
        let plan = answer(&ctx, "EXPLAIN SELECT value FROM generate_series(4711, 4712)").await.unwrap().join("\n");
        assert!(plan.lines().filter(|l| l.contains("TableScan")).all(|l| !l.contains("4711")), "{plan}");
    }

    #[tokio::test]
    async fn a_from_functions_arguments_are_the_sessions() {
        // (New York's clocks went from 02:00 to 03:00 on 2024-03-10)
        let cases: &[(&str, &[&str])] = &[
            ("generate_series('2024-03-09 12:00'::timestamptz, '2024-03-11 12:00', '1 day')", &["2024-03-09 12:00:00-05", "2024-03-10 12:00:00-04", "2024-03-11 12:00:00-04"]),
            ("generate_series('2024-03-09 12:00 -05:00'::timestamptz, '2024-03-09 14:30 -05:00'::timestamptz, '1 hour'::interval)", &["2024-03-09 12:00:00-05", "2024-03-09 13:00:00-05", "2024-03-09 14:00:00-05"]),
            ("generate_series('2024-03-10', '2024-03-11', INTERVAL '12 hours')", &["2024-03-10 00:00:00-05", "2024-03-10 13:00:00-04"]),
            ("generate_series(DATE '2024-03-10', TIMESTAMPTZ '2024-03-11 00:00', '12 hours')", &["2024-03-10 00:00:00-05", "2024-03-10 13:00:00-04"]),
            ("generate_series('2024-03-10 00:00'::timestamp, '2024-03-10 04:00', '2 hours')", &["2024-03-10 00:00:00", "2024-03-10 02:00:00", "2024-03-10 04:00:00"]),
            ("unnest(ARRAY['2024-07-01 10:00', '2024-07-01 10:00+05']::timestamptz[])", &["2024-07-01 10:00:00-04", "2024-07-01 01:00:00-04"]),
            ("unnest(ARRAY['2024-07-01 10:00', '2024-07-01 10:00+05']::timestamp[])", &["2024-07-01 10:00:00", "2024-07-01 10:00:00"]),
        ];
        agree(&session("America/New_York").await, &cases.iter().map(|(item, rows)| (from(item), *rows)).collect::<Vec<_>>()).await;
        let days = from("generate_series(date_trunc('day', TIMESTAMPTZ '2024-03-01 10:00:00')::timestamp, (TIMESTAMPTZ '2024-03-02 10:00:00')::timestamp, INTERVAL '1 day')");
        for zone in ["Asia/Karachi", "America/New_York", "+00:00"] {
            agree(&session(zone).await, &[(days.clone(), &["2024-03-01 00:00:00", "2024-03-02 00:00:00"])]).await;
        }
        // (and numbers go by the column's own name)
        agree(&session("Asia/Karachi").await, &[("SELECT count(*), max(value) FROM generate_series(1, 5)".into(), &["5|5"])]).await;
    }

    #[tokio::test]
    async fn a_series_postgres_refuses_is_refused() {
        let ctx = session("+00:00").await;
        for (item, code, words) in [
            ("generate_series(1, 4, 0)", "22023", "step size cannot equal zero"),
            ("generate_series(1.5, 4, 0)", "22023", "step size cannot equal zero"),
            ("generate_series(TIMESTAMP '2024-01-01', '2024-01-02', '0 days')", "22023", "step size cannot equal zero"),
            ("generate_series('1.5', 4)", "22P02", "1.5"),
            ("generate_series(TIMESTAMP '2024-01-01', 'soon', '1 day')", "22007", "soon"),
            ("generate_series('1', '4')", "", "generate_series"), // (nothing says the type: no one function is the best)
        ] {
            let said = answer(&ctx, &from(item)).await.expect_err(item);
            assert!(said.starts_with(code) && (code.is_empty() || said.contains(words)), "{item}: {said}");
        }
    }

    #[tokio::test]
    async fn a_values_bare_text_takes_its_columns_type() {
        let ctx = session("+00:00").await;
        let one: &[(&str, &[&str])] = &[
            ("(TIMESTAMPTZ '2024-07-02 10:00:00+00'), ('2024-07-01 10:30+05')", &["2024-07-02 10:00:00+00", "2024-07-01 05:30:00+00"]),
            ("('2024-07-01'), (TIMESTAMPTZ '2024-07-02 10:00:00+00')", &["2024-07-01 00:00:00+00", "2024-07-02 10:00:00+00"]),
            ("('2024-07-01'), (DATE '2024-07-02')", &["2024-07-01", "2024-07-02"]),
            ("(TIMESTAMP '2024-07-02 10:00'), ('2024-07-01 10:30')", &["2024-07-02 10:00:00", "2024-07-01 10:30:00"]),
            ("(true), ('f'), (NULL)", &["true", "false", ""]),
            ("('10:30'), (TIME '11:00')", &["10:30:00", "11:00:00"]),
            ("(INTERVAL '1 day'), ('2 days 03:04')", &["1 day", "2 days 03:04:00"]),
            ("(ARRAY[1, 2]), ('{3,NULL}'), ('{}')", &["[1, 2]", "[3, NULL]", "[]"]), // (a list cast to a text is DuckDB's here)
            ("(('2024-07-01')), ($$2024-07-03$$), (DATE '2024-07-04')", &["2024-07-01", "2024-07-03", "2024-07-04"]),
            ("('a'), ('b'::text)", &["a", "b"]),
            ("(1), ('2')", &["1", "2"]),
            ("('yes'), (true)", &["true", "true"]),
            ("('{y}'), (ARRAY['x'])", &["[y]", "[x]"]),
        ];
        agree(&ctx, &one.iter().map(|(rows, texts)| (format!("SELECT CAST(column1 AS VARCHAR) FROM (VALUES {rows}) AS v"), *texts)).collect::<Vec<_>>()).await;
        // (wherever the list is, and each of its columns)
        agree(&ctx, &[
            ("SELECT CAST(column1 AS VARCHAR), column2 FROM (VALUES ('2024-07-01', true), (DATE '2024-07-02', 'f'), (NULL, NULL)) AS v".into(), &["2024-07-01|true", "2024-07-02|false", "|"]),
            ("WITH v(d) AS (VALUES (DATE '2024-07-01'), ('2024-07-02')) SELECT CAST(d AS VARCHAR) FROM v".into(), &["2024-07-01", "2024-07-02"]),
            ("SELECT (SELECT CAST(max(column1) AS VARCHAR) FROM (VALUES (DATE '2024-07-01'), ('2024-07-02')) AS v)".into(), &["2024-07-02"]),
            ("SELECT CAST(d AS VARCHAR) FROM (VALUES (1, '2024-08-30'), (2, DATE '2024-08-31')) AS v(k, d) WHERE d > '2024-08-01' AND k IN (SELECT column1 FROM (VALUES (2)) AS w)".into(), &["2024-08-31"]),
            // (a column of a text and of what has no type either is one of texts, beside one that is read again)
            ("VALUES ('2024-07-01', 'x'), (DATE '2024-07-02', CASE WHEN true THEN NULL END)".into(), &["2024-07-01|x", "2024-07-02|"]),
        ]).await;
        let plan = answer(&ctx, "EXPLAIN VALUES (true), ('f')").await.unwrap().join("\n");
        assert!(!plan.contains("pondra_text"), "{plan}");
    }

    #[tokio::test]
    async fn a_values_of_two_types_is_refused_as_postgres_refuses_it() {
        let ctx = session("+00:00").await;
        for (rows, refused) in [
            ("(DATE '2024-07-01'), ('x'::text)", "42804 VALUES types date and text cannot be matched"),
            ("('x'::text), (DATE '2024-07-01')", "42804 VALUES types text and date cannot be matched"),
            ("(true), (upper('t'))", "42804 VALUES types boolean and text cannot be matched"),
            ("(INTERVAL '1 day'), (TIMESTAMP '2024-07-01')", "42804 VALUES types interval and timestamp without time zone cannot be matched"),
            // (its bare text is no way out: a date and a number are two types still. A whole number's is a BIGINT here)
            ("(DATE '2024-07-01'), (1), ('2024-07-02')", "42804 VALUES types date and bigint cannot be matched"),
            ("(true), ('maybe')", "22P02"),
            ("(ARRAY[1, 2]), ('3')", "22P02 malformed array literal: \"3\""),
            ("(1, 2), (3)", "42601"),
        ] {
            let said = answer(&ctx, &format!("VALUES {rows}")).await.expect_err(rows);
            assert!(said.starts_with(refused), "{rows}: {said}");
        }
    }

    #[tokio::test]
    async fn a_bare_text_is_of_the_type_of_a_cases_other_results_and_a_unions_other_branches() {
        let ctx = session("+00:00").await;
        let case = |when: &str| format!("SELECT CAST(CASE n {when} END AS VARCHAR) FROM (VALUES (1), (2), (3)) AS x(n) ORDER BY n");
        let union = |of: &str| format!("SELECT CAST(v AS VARCHAR) FROM ({of}) AS x(k, v) ORDER BY k");
        agree(&ctx, &[
            (case("WHEN 1 THEN true WHEN 2 THEN 'f' ELSE NULL"), &["true", "false", ""]),
            (case("WHEN 1 THEN '1 day' WHEN 2 THEN INTERVAL '2 hours'"), &["1 day", "02:00:00", ""]),
            (case("WHEN 1 THEN '{1,2}' ELSE ARRAY[3]"), &["[1, 2]", "[3]", "[3]"]),
            (case("WHEN 1 THEN 'a' ELSE 'b'"), &["a", "b", "b"]),
            (case("WHEN 1 THEN DATE '2024-01-01' ELSE '2024-01-02'"), &["2024-01-01", "2024-01-02", "2024-01-02"]),
            (union("SELECT 1, true UNION ALL SELECT 2, 'f'"), &["true", "false"]),
            (union("SELECT 1, 'f' UNION ALL SELECT 2, true UNION ALL SELECT 3, 't'"), &["false", "true", "true"]),
            (union("SELECT 1, INTERVAL '1 day' UNION ALL SELECT 2, '02:00'"), &["1 day", "02:00:00"]),
            (union("SELECT 1, ARRAY[1, 2] UNION SELECT 2, '{3}'"), &["[1, 2]", "[3]"]),
            // (a number is one, not a text after which '9' comes last; by its own digits, and whichever comes first)
            ("SELECT CAST(max(CASE n WHEN 1 THEN 9 ELSE '10' END) AS VARCHAR) FROM (VALUES (1), (2)) AS x(n)".into(), &["10"]),
            ("SELECT CAST(max(CASE n WHEN 1 THEN '10.25' WHEN 2 THEN 9.5 END) AS VARCHAR) FROM (VALUES (1), (2), (3)) AS x(n)".into(), &["10.25"]),
            ("SELECT CAST(CAST(max(CASE n WHEN 1 THEN CAST(9 AS DOUBLE PRECISION) WHEN 2 THEN 8.5 ELSE '1e1' END) AS BIGINT) AS VARCHAR) FROM (VALUES (1), (2), (3)) AS x(n)".into(), &["10"]),
            ("SELECT CAST(v AS VARCHAR) AS s FROM (SELECT 1 AS v UNION ALL SELECT '10' UNION ALL SELECT 9) AS x ORDER BY x.v".into(), &["1", "9", "10"]),
            ("SELECT CAST(max(v) AS VARCHAR) FROM (SELECT '10' AS v UNION ALL SELECT 9) AS x".into(), &["10"]),
            // (what reads one that was planned as a text: a UNION over it, a VALUES that holds it, a subquery of its row)
            ("SELECT CAST(max(v) AS VARCHAR) FROM (SELECT CASE WHEN true THEN '10' ELSE 1 END AS v UNION ALL SELECT 9) AS x".into(), &["10"]),
            ("SELECT CAST(v AS VARCHAR) FROM (VALUES (CASE WHEN true THEN '2' ELSE 10 END)) AS x(v)".into(), &["2"]),
            ("SELECT CAST(v AS VARCHAR) FROM (SELECT '2' AS v UNION ALL SELECT 1) AS x WHERE EXISTS (SELECT 1 FROM (VALUES (2), (3)) AS y(n) WHERE y.n = x.v)".into(), &["2"]),
            // (a name a branch gives its column is the first's, bare text or not)
            ("SELECT v FROM (SELECT true AS v UNION SELECT 't') AS x".into(), &["true"]),
        ]).await;
        for (sql, code) in [
            ("SELECT CASE WHEN n = 1 THEN 'x'::text ELSE true END FROM (VALUES (1), (2)) AS x(n)", ""),
            ("SELECT 'no' UNION ALL SELECT 'yes' UNION ALL SELECT true", ""), // (Postgres makes the first two texts)
            ("SELECT true UNION ALL SELECT 'f'::text", ""),
            ("SELECT true UNION ALL SELECT 'maybe'", "22P02"),
            ("SELECT CASE WHEN n = 1 THEN 'maybe' ELSE true END FROM (VALUES (1), (2)) AS x(n)", "22P02"),
        ] {
            let said = answer(&ctx, sql).await.expect_err(sql);
            assert!(said.starts_with(code), "{sql}: {said}");
        }
        // (Postgres refuses a text that is no number beside one: here they are all texts, as in Spark, and as written)
        agree(&ctx, &[
            (case("WHEN 1 THEN 1 WHEN 2 THEN '02' ELSE 'x'"), &["1", "02", "x"]),
            (case("WHEN 1 THEN CASE WHEN n > 1 THEN 1 ELSE 'x' END ELSE '02'"), &["x", "02", "02"]),
            (union("SELECT 1 AS k, 1 AS v UNION ALL SELECT 2, '2' UNION ALL SELECT 3, 'x'"), &["1", "2", "x"]),
        ]).await;
    }

    #[test]
    fn a_text_is_of_its_peers_type_by_its_own_digits() {
        use DataType::*;
        for (peers, t) in [
            (vec![Date32], Some(Date32)),
            (vec![Null, Boolean, Boolean], Some(Boolean)),
            (vec![Int32, Int64], Some(Int64)),
            (vec![Decimal128(2, 1), Float32], Some(Float32)),
            (vec![Int64, Utf8], None),
            (vec![Boolean, Int64], None),
            (vec![Null], None),
            (vec![], None),
        ] {
            assert_eq!(peers_type(peers.clone()), t, "{peers:?}");
        }
        for (text, t, read) in [
            ("2.25", Decimal128(2, 1), Some(Decimal128(3, 2))),
            ("-.5", Decimal128(9, 0), Some(Decimal128(1, 1))),
            ("1e3", Decimal128(9, 0), None),
            (" 7 ", Int32, Some(Int32)),
            ("7.5", Int64, None),
            ("", Int64, None),
            ("1e3", Float64, Some(Float64)),
            ("x", Float64, None),
            ("x", Date32, Some(Date32)), // (refused as it is read, as `'x'::date` is)
        ] {
            assert_eq!(read_beside(text, &t).unwrap().map(|e| e.get_type(&DFSchema::empty()).unwrap()), read, "{text} beside {t}");
        }
    }

    /// Deep in a query, each answers as it does alone: under many WITHs, on both sides of a join, in a subquery.
    #[tokio::test]
    async fn bare_texts_are_typed_however_deep() {
        let mut days = "SELECT k, d, b FROM (VALUES (1, DATE '2024-07-01', 'f'), (2, '2024-07-02', true)) AS v(k, d, b)".to_string();
        for i in 0..12 { // (a dozen layers say what more would, which an unoptimised build takes minutes over)
            days = format!("WITH c{i} AS ({days}) SELECT k, d, CASE WHEN k > 0 THEN b ELSE 'f' END AS b FROM c{i}");
        }
        let series = "generate_series('2024-07-01 00:00'::timestamp, '2024-07-03 00:00', '1 day') AS g(s)";
        let sql = format!(
            "SELECT CAST(a.d AS VARCHAR) AS s, a.b, count(*) FROM ({days}) AS a JOIN ({days} UNION ALL SELECT 3, '2024-07-03', 't') AS b ON a.k <= b.k JOIN {series} ON g.s = a.d \
             WHERE a.d IN (SELECT CAST(s AS DATE) FROM {series}) GROUP BY a.d, a.b ORDER BY a.d"
        );
        agree(&session("+00:00").await, &[(sql, &["2024-07-01|false|3", "2024-07-02|true|2"])]).await;
    }

    /// A FROM with no function has no planner of ours to pay for, and every spelling of one that calls a function has it.
    #[test]
    fn a_plan_listens_only_where_its_text_may_call_a_function_in_a_from() {
        for sql in [
            "SELECT * FROM generate_series(1, 2)",
            "select * from\n\tgenerate_series (1, 2)",
            "SELECT * FROM a, b AS c, f(1)",
            "SELECT * FROM a JOIN f(1) ON true",
            "SELECT * FROM a, LATERAL f(a.x)",
            "SELECT * FROM a CROSS JOIN LATERAL unnest(a.x)",
            "SELECT * FROM (f(1) CROSS JOIN b)",
            "SELECT * FROM ROWS FROM (f(1), g(1))",
            "SELECT * FROM \"f\"(1)",
            "SELECT * FROM s.f(1)",
            "SELECT * FROM \"s\" . f(1)",
            "SELECT * FROM/* é */f(1)",
            "SELECT * FROM -- its rows\nf(1)",
            "SELECT (SELECT max(n) FROM f(1) AS g(n))",
            "PREPARE p AS SELECT x.n FROM t, f($1) AS x(n)",
        ] {
            assert!(may_call(sql), "{sql}");
        }
        for sql in [
            "SELECT 1",
            "SELECT count(*), sum(x + (y)) FROM t WHERE k IN (1, 2) AND lower(s) = 'é'",
            "SELECT CASE WHEN f(x) > 1 THEN 'a' ELSE s END FROM t GROUP BY 1 HAVING count(*) > 1",
            "SELECT * FROM (SELECT 1 AS x) AS a JOIN (SELECT 2 AS x) AS b USING (x)",
            "SELECT * FROM (VALUES (1), (2)) AS v(k), LATERAL (SELECT v.k) AS w",
            "WITH a(x) AS (SELECT 1) SELECT * FROM a UNION ALL (SELECT 2)",
            "INSERT INTO t (k, s) VALUES (1, 'a'), (2, 'b')",
        ] {
            assert!(!may_call(sql), "{sql}");
        }
        // (wherever the FROM falls in the places it is looked for)
        for n in 0..70 {
            assert_eq!(first_from(format!("{}fRom t", "f".repeat(n)).as_bytes()), Some(n));
            assert_eq!(first_from(format!("{}free fro m", " ".repeat(n)).as_bytes()), None);
        }
    }

    #[test]
    fn only_a_values_column_of_two_types_is_read_again() {
        assert!(mixed("Error during planning: Inconsistent data type across values list at row 1 column 0. Was Utf8 but found Date32"));
        assert!(!mixed("Error during planning: Inconsistent data length across values list: got 1 values in row 1 but expected 2"));
        assert!(!mixed("Error during planning: table 'across' not found"));
    }
}
