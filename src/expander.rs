//! Macros, views, files, other engines' tables and FROM first, expanded in a statement's syntax tree: the front's middle pass, in every build.
use crate::text::{args, ident, object};
use crate::using::Whose;
use anyhow::{bail, ensure, Context, Result};
use datafusion::sql::sqlparser::ast::{self, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Statement, TableFactor, VisitorMut};
use datafusion::sql::sqlparser::{dialect::GenericDialect, keywords::Keyword, parser::Parser, tokenizer::Token};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::ops::ControlFlow;
use std::sync::LazyLock;

/// A function or a procedure, as the catalog keeps it.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Routine {
    /// Its lasting id (`store::ObjectId`): the catalog's write gives it, and a rename and UNDROP carry it.
    #[serde(default, skip_serializing_if = "crate::store::ObjectId::is_empty")]
    pub object_id: crate::store::ObjectId,
    pub kind: Kind,
    pub params: Vec<Param>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub language: String, // sql or python; none: a macro (DuckDB's CREATE MACRO)
    pub body: String,
    /// A function's result: a SQL type, or `TABLE (name type, …)`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub returns: Option<String>,
    #[serde(default, skip_serializing_if = "Options::is_empty")]
    pub with: Options,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Macro,     // a function whose value is an expression's (a scalar function)
    Table,     // a function whose value is a query's rows (a table function)
    Procedure, // statements, or a Python program
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Param {
    pub name: String, // (Postgres's unnamed parameters: 1, 2…, which the body calls $1, $2…)
    #[serde(default, rename = "type", skip_serializing_if = "Option::is_none")]
    pub ty: Option<String>, // (its arguments are cast to it)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<String>, // a SQL expression
}

/// Postgres's words for how a function behaves, and Pondra's options (`WITH (…)`).
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Default)]
pub struct Options {
    /// NULL in, NULL out, without running it (`STRICT`, `RETURNS NULL ON NULL INPUT`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub strict: bool,
    /// immutable, stable or volatile. A query calling a volatile Python function isn't answered
    /// from the result cache (a Python function is volatile unless it says otherwise).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub volatility: Option<String>,
    /// A Python function called once per batch with pyarrow arrays, not once per row.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub vectorized: bool,
    /// Packages its Python needs (`requests, jinja2`): each node installs them once.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub packages: String,
    /// The body is a module, and this function of it is what runs (the decorators' form).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub entry: String,
    /// Seconds a call may take (a function's: each batch, 60 by default).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<f64>,
    /// Seconds an answer is reused for the same arguments (`cache = '5 minutes'`: `pyfn::Answers`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache: Option<u64>,
}

impl Options {
    fn is_empty(&self) -> bool { *self == Options::default() }
}

impl Param {
    /// Its name, if it has one (Postgres's unnamed parameters are numbered here).
    pub fn named(&self) -> Option<&str> { Some(self.name.as_str()).filter(|n| !n.chars().all(|c| c.is_ascii_digit())) }
}

impl Routine {
    pub fn python(&self) -> bool { self.language == "python" }

    /// Is its body one SQL expression, `RETURN x * 2`, not a query or a program in a string?
    pub(crate) fn is_expression(&self) -> bool { self.kind == Kind::Macro && !self.python() && parse_expr(&self.body).is_ok() }

    /// What SQL calls it: a function (a macro, if made as one) or a procedure.
    pub fn what(&self) -> &'static str {
        match (self.kind, self.language.is_empty()) {
            (Kind::Procedure, _) => "procedure",
            (_, true) => "macro",
            _ => "function",
        }
    }

    /// Its kind, as the registry names it (`objects::Kind`): a procedure, a macro, a table function or a function.
    pub fn kind_name(&self) -> &'static str {
        match (self.kind, self.what()) {
            (Kind::Procedure, _) => "procedure",
            (_, "macro") => "macro",
            (Kind::Table, _) => "table function",
            _ => "function",
        }
    }

    /// Does a query calling it give the same answer every time (so it may be remembered)?
    pub fn cacheable(&self) -> bool { !self.python() || matches!(self.with.volatility.as_deref(), Some("immutable" | "stable")) }
}

/// Parameters: `( [IN] [name] type [DEFAULT expr | = expr], … )`; a parameter without a name is
/// called by its place (`$1`).
pub(crate) fn params(p: &mut Parser) -> Result<Vec<Param>> {
    if !p.consume_token(&Token::LParen) || p.consume_token(&Token::RParen) {
        return Ok(vec![]);
    }
    let mut i = 0;
    let params = p.parse_comma_separated(|p| {
        i += 1;
        if let Some(k) = p.parse_one_of_keywords(&[Keyword::IN, Keyword::OUT, Keyword::INOUT, Keyword::VARIADIC]) {
            if k != Keyword::IN {
                return Err(datafusion::sql::sqlparser::parser::ParserError::ParserError(format!("{k:?} parameters: return a table instead (RETURNS TABLE (…))")));
            }
        }
        let unnamed = p.maybe_parse(|p| {
            let t = p.parse_data_type()?;
            match p.peek_token().token {
                Token::Comma | Token::RParen | Token::Eq => Ok(t),
                Token::Word(w) if w.keyword == Keyword::DEFAULT => Ok(t),
                t => Err(datafusion::sql::sqlparser::parser::ParserError::ParserError(format!("{t}"))),
            }
        })?;
        let (name, ty) = match unnamed {
            Some(ast::DataType::Custom(n, m)) if m.is_empty() && n.0.len() == 1 && !crate::text::loose(Some(&n.to_string())) => (object(&n), None), // (`f(x)`: a name, untyped, as DuckDB's)
            Some(t) => (i.to_string(), Some(crate::text::print(&t))),
            None => {
                let name = match p.peek_token().token {
                    Token::Placeholder(n) if n.len() > 1 && !n[1..].starts_with(|c: char| c.is_ascii_digit()) => {
                        p.next_token();
                        n[1..].to_lowercase() // (`$day DATE`, as a file's parameter is written)
                    }
                    _ => ident(&p.parse_identifier()?),
                };
                let typed = !matches!(p.peek_token().token, Token::Comma | Token::RParen | Token::Eq) && !matches!(p.peek_token().token, Token::Word(ref w) if w.keyword == Keyword::DEFAULT);
                (name, if typed { Some(crate::text::print(&p.parse_data_type()?)) } else { None })
            }
        };
        let default = match p.parse_keyword(Keyword::DEFAULT) || p.consume_token(&Token::Eq) {
            true => Some(crate::text::print(&crate::parsed::next_expression(p)?)),
            false => None,
        };
        Ok(Param { name, ty, default })
    })?;
    p.expect_token(&Token::RParen)?;
    Ok(params)
}

/// Does `e` hold a query of its own (its columns may be that query's)?
fn queries_in(e: &Expr) -> bool {
    crate::walk::visit_expressions(e, |x| match x {
        Expr::Subquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. } | Expr::Lambda(_) => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    })
    .is_break()
}

/// The names a function's body gives the relations it reads (a table's own, or its alias).
fn names_in<T: ast::Visit>(body: &T) -> std::collections::HashSet<String> {
    struct Names(std::collections::HashSet<String>);
    impl ast::Visitor for Names {
        type Break = ();
        fn pre_visit_table_factor(&mut self, t: &TableFactor) -> ControlFlow<()> {
            let (name, alias) = match t {
                TableFactor::Table { name, alias, .. } => (name.0.last().and_then(|p| p.as_ident()), alias),
                TableFactor::Derived { alias, .. } | TableFactor::Function { alias, .. } | TableFactor::UNNEST { alias, .. } => (None, alias),
                _ => (None, &None),
            };
            self.0.extend(name.into_iter().chain(alias.as_ref().map(|a| &a.name)).map(|i| i.value.to_lowercase()));
            ControlFlow::Continue(())
        }
    }
    let mut names = Names(Default::default());
    let _ = crate::walk::visit(body, &mut names);
    names.0
}

/// `TABLE (a BIGINT, "b" VARCHAR)` → its columns and their SQL types.
pub fn columns_of(returns: &str) -> Result<Vec<(String, String)>> {
    let inner = returns.trim().strip_prefix("TABLE").context("not a table")?.trim();
    let mut p = Parser::new(&GenericDialect {}).try_with_sql(inner)?;
    p.expect_token(&Token::LParen)?;
    let cols = p.parse_comma_separated(|p| Ok((ident(&p.parse_identifier()?), crate::text::print(&p.parse_data_type()?))))?;
    p.expect_token(&Token::RParen)?;
    Ok(cols)
}

/// Its parameters' names, in order.
pub fn names(r: &Routine) -> Vec<&str> { r.params.iter().map(|p| p.name.as_str()).collect() }

/// `sql` read as one expression, and nothing after it: `1) OR (1` is refused, never read as `1` with the rest left over.
pub(crate) fn parse_expr(sql: &str) -> Result<Expr> {
    let mut p = crate::parsed::part(sql)?;
    let e = crate::parsed::next_expression(&mut p)?;
    ensure!(p.peek_token().token == Token::EOF, crate::codes::coded("42601", format!("{sql}: more than one expression")));
    Ok(e)
}

/// `sql` read as one query, with the forms that the fallback dialect's hooks read (`sum(x) AS MEASURE total` in a body's WITH).
pub(crate) fn parse_query(sql: &str) -> Result<ast::Query> {
    crate::parsed::query(sql).map(|q| *q).or_else(|refused| match crate::parsed::read(sql).map(|mut s| (s.pop(), s.is_empty())) {
        Ok((Some(ast::Statement::Query(q)), true)) => Ok(*q),
        _ => Err(refused.into()),
    })
}

/// A query that may start with FROM (DuckDB's `FROM t`, alone or as a subquery, a CTE or a view's, an INSERT's rows
/// (`INSERT INTO t [(a, b)] FROM u`) or a side of a UNION, INTERSECT or EXCEPT). One it misses is planned with no
/// columns, so an INSERT's rows were all NULL (12-01: `INSERT INTO t FROM (SELECT 2 AS id)` wrote a row of NULLs).
pub(crate) static FROM_FIRST: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
    crate::text::look(concat!(
        r#"(?is)(?:^|[(;]|\bas|\b(?:union|intersect|except)(?:\s+(?:all|distinct))?"#,
        r#"|\binsert\s+(?:or\s+\w+\s+)?into\s+(?:"(?:[^"]|"")+"|[\w$-]+)(?:\s*\.\s*(?:"(?:[^"]|"")+"|[\w$-]+))*(?:\s*\([^()]*\))?)"#,
        r"\s*(?:(?:--[^\n]*\n|/\*.*?\*/)\s*)*from\b"
    ))
});

/// DuckDB's `FROM t` with no SELECT is `SELECT * FROM t` (DataFusion took it as no columns at all).
fn select_star(body: &mut ast::SetExpr) {
    match body {
        ast::SetExpr::Select(s) if s.flavor == ast::SelectFlavor::FromFirstNoSelect => {
            s.flavor = ast::SelectFlavor::Standard;
            if s.projection.is_empty() {
                s.projection = vec![ast::SelectItem::Wildcard(Default::default())];
            }
        }
        ast::SetExpr::SetOperation { left, right, .. } => {
            select_star(left);
            select_star(right);
        }
        ast::SetExpr::Query(q) => select_star(&mut q.body),
        _ => {}
    }
}

/// `sql` with its answers' columns named apart (`output_names`), if any needed it; else None, and
/// the text is left as written.
pub(crate) fn named_apart(sql: &str) -> Option<String> {
    static MAY: crate::text::Look = crate::text::Look::new(&["::", "cast", ","], || regex::Regex::new(r"(?is)\bselect\b.*(?:::|\bcast\s*\(|,)").expect("a regex"));
    if sql.len() > 64 << 10 || !MAY.is_match(sql) && !VALUES_SUB.is_match(sql) {
        return None; // (a SELECT with more than one column or a cast, or VALUES with a subquery; not a long INSERT's rows)
    }
    let mut stmts = crate::parsed::generic(sql).ok()?; // (parsed once for the front's looks: `parsed.rs`)
    names_apart(&mut stmts).then(|| crate::text::text_kept(stmts)) // (the tree kept as its text's parse: `parsed::keep`)
}

/// `named_apart` on statements read already; true if any query needed it.
fn names_apart(stmts: &mut [Statement]) -> bool {
    struct Names(bool, usize);
    impl VisitorMut for Names {
        type Break = ();
        fn pre_visit_statement(&mut self, s: &mut Statement) -> ControlFlow<()> {
            self.1 = own_values(s);
            ControlFlow::Continue(())
        }
        fn post_visit_query(&mut self, q: &mut ast::Query) -> ControlFlow<()> {
            self.0 |= output_names(q) | values_apart(q, self.1);
            ControlFlow::Continue(())
        }
    }
    let mut names = Names(false, 0);
    for s in stmts.iter_mut().filter(|s| !matches!(s, Statement::CreateMacro { .. })) {
        let _ = crate::walk::visit_mut(s, &mut names);
    }
    names.0
}

/// VALUES that may hold a subquery (`values_apart`).
pub(crate) static VALUES_SUB: crate::text::Look = crate::text::Look::new(&["values"], || regex::Regex::new(r"(?is)\bvalues\b.*\bselect\b").expect("a regex"));

/// A VALUES list with a subquery in a row as `SELECT … AS column1, … UNION ALL SELECT …`, its
/// ORDER BY and LIMIT kept: DataFusion works a VALUES list's rows out while it plans it, before
/// any subquery has run ("ScalarSubqueryExpr evaluated before the subquery was executed"). True if
/// it was one. `own` is an INSERT's own VALUES (`own_values`), left as they are: `write.rs` takes
/// them through the log as VALUES, and `write::rows` sets them apart.
pub(crate) fn values_apart(q: &mut ast::Query, own: usize) -> bool {
    let ast::SetExpr::Values(v) = q.body.as_ref() else { return false };
    let sub = |e: &Expr| match e {
        Expr::Subquery(_) => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    };
    if &*q.body as *const ast::SetExpr as usize == own || crate::walk::visit_expressions(&v.rows, sub).is_continue() {
        return false;
    }
    let select = |row: &[Expr]| format!("SELECT {}", row.iter().enumerate().map(|(i, e)| format!("{} AS column{}", crate::text::print(e), i + 1)).collect::<Vec<_>>().join(", "));
    let Ok(union) = parse_query(&v.rows.iter().map(|r| select(&r.content)).collect::<Vec<_>>().join(" UNION ALL ")) else { return false };
    q.body = union.body;
    true
}

/// Where an INSERT's own VALUES are (`values_apart`), or 0.
fn own_values(s: &Statement) -> usize {
    match s {
        Statement::Insert(ast::Insert { source: Some(q), .. }) if matches!(*q.body, ast::SetExpr::Values(_)) => &*q.body as *const ast::SetExpr as usize,
        _ => 0,
    }
}

/// A SELECT's columns named as other engines name them, where DataFusion would refuse the query or
/// name one badly; true if any was. DataFusion names an unnamed cast of a column (`ts::date`,
/// `CAST(ts AS DATE)`) as the column, qualified (`sales.orders.ts`), and refuses two columns of one
/// name, which Postgres, DuckDB and Snowflake all take (`SELECT ts::date, *`, `SELECT id, *`). So:
/// - a cast of a column is named as the column (`ts`), as Postgres names it; or, when the SELECT
///   has another column that may have that name (a `*`, or another of its items), as written
///   (`ts::DATE`), as Snowflake and DuckDB name every cast;
/// - a column the SELECT has again (`SELECT id, *`, `SELECT id, id`) is named `id_1`, as DuckDB
///   names the second in a frame (only the item named can be: a `*`'s columns are the table's; one its
///   EXCLUDE takes out, `SELECT id, * EXCLUDE (id)`, isn't again);
/// - a scalar subquery DataFusion would name as another item (it names one by its column: two of
///   `count(*)`, `max(q)` beside `(SELECT max(q) FROM t)`), and an expression written again
///   (`q + 1, q + 1`, or but for a cast or a subquery: `q * 2, q::DOUBLE * 2`, `EXISTS (…), EXISTS (…)`),
///   are named as written, as DuckDB names them (`sum(c), sum(c::DOUBLE)` too, whose aggregates
///   `casts_apart` tells apart, and the keys of `GROUP BY ts, ts::date`, `keys_apart`).
///
/// (A column the ORDER BY names qualified, `ORDER BY o.ts`, is one more of the SELECT's: DataFusion
/// adds it, so a cast of `ts` is then named as written too.)
fn output_names(q: &mut ast::Query) -> bool {
    let sorted: Vec<String> = match q.order_by.as_ref().map(|o| &o.kind) {
        Some(ast::OrderByKind::Expressions(all)) => all.iter().filter_map(|o| match &o.expr {
            Expr::CompoundIdentifier(ids) => ids.last().map(ident),
            _ => None,
        }).collect(),
        _ => vec![],
    };
    // (the keys first: `grouping(ts::date)` then says the key as the GROUP BY has it)
    select_names(&mut q.body, &sorted) | keys_apart(q) | casts_apart(q)
}

/// Whether `e` casts a value: DataFusion names it as the value.
fn is_cast(e: &Expr) -> bool { matches!(e, Expr::Cast { .. } | Expr::TypedString(_)) }

/// Whether `e` is a JSON operator with its path or key written beside it, both of which are in its name (`pg_json::planner`).
fn path(e: &Expr) -> bool {
    use ast::BinaryOperator as Op;
    let Expr::BinaryOp { op, right, .. } = e else { return false };
    let Expr::Value(v) = right.as_ref() else { return false };
    match op {
        Op::Arrow | Op::LongArrow | Op::HashArrow | Op::HashLongArrow | Op::HashMinus | Op::AtArrow | Op::ArrowAt | Op::Question | Op::QuestionAnd | Op::QuestionPipe => v.value != ast::Value::Null,
        Op::Minus => matches!(v.value, ast::Value::SingleQuotedString(_)),
        _ => false,
    }
}

/// Whether `e` reads a subquery, which DataFusion names `(<subquery>)` whatever it reads.
fn is_subquery(e: &Expr) -> bool { matches!(e, Expr::Subquery(_) | Expr::InSubquery { .. } | Expr::Exists { .. }) }

/// Whether any part of `e` is as `f` says.
fn any_part(e: &Expr, f: fn(&Expr) -> bool) -> bool { crate::walk::visit_expressions(e, |x| if f(x) { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }).is_break() }

/// An expression's text as DataFusion names it, near enough to compare: without its casts (`CAST(c AS
/// DOUBLE) * 2` is named as `c * 2` is), its subqueries' own texts and its brackets (`(a + 1)::text` is named as `a + 1` is),
/// lower-cased, unquoted.
fn said(e: &Expr) -> String {
    let mut e = e.clone();
    let _ = crate::walk::visit_expressions_mut(&mut e, |x| {
        while let Expr::Nested(inner) | Expr::Cast { expr: inner, .. } = x {
            *x = std::mem::replace(inner, Expr::Value(ast::Value::Null.into()));
        }
        let not = |negated: &bool| if *negated { "not " } else { "" };
        *x = match x {
            Expr::TypedString(t) => Expr::Value(t.value.clone()),
            Expr::Subquery(_) => Expr::Identifier(ast::Ident::new("(<subquery>)")),
            Expr::InSubquery { expr, negated, .. } => Expr::Identifier(ast::Ident::new(format!("{expr} {}in (<subquery>)", not(negated)))),
            Expr::Exists { negated, .. } => Expr::Identifier(ast::Ident::new(format!("{}exists (<subquery>)", not(negated)))),
            // (`s['y']` is the field `s.y`)
            Expr::CompoundFieldAccess { root, access_chain } => {
                let field = |a: &ast::AccessExpr| match a {
                    ast::AccessExpr::Subscript(ast::Subscript::Index { index }) => crate::untyped::quoted(index).map(|k| format!(".{k}")),
                    _ => None,
                };
                Expr::Identifier(ast::Ident::new(access_chain.iter().fold(root.to_string(), |t, a| t + &field(a).unwrap_or_else(|| a.to_string()))))
            }
            _ => return ControlFlow::<()>::Continue(()),
        };
        ControlFlow::<()>::Continue(())
    });
    e.to_string().to_lowercase().replace('"', "")
}

/// A name's qualifiers (`t.`), left out where names are compared (`max(q)` is named `max(t.q)`).
static QUALIFIER: LazyLock<regex::Regex> = LazyLock::new(|| regex::Regex::new(r"\b[^\W\d]\w*\.").expect("a regex"));

/// Each expression of this query's own level (its SELECT's items, GROUP BY, HAVING, QUALIFY and ORDER BY; a subquery's are its
/// own): `first` before its parts, true where that is all for it and them; `then` after them, so `round(sum(c::DOUBLE))` is
/// met after its `sum`, in every walk alike.
fn level(q: &mut ast::Query, first: impl FnMut(&mut Expr) -> bool, then: impl FnMut(&mut Expr)) {
    /// How deep the walk is in what it leaves alone (a subquery, or what `first` was all for), and the two steps.
    struct Level<F, T>(usize, F, T);
    impl<F: FnMut(&mut Expr) -> bool, T: FnMut(&mut Expr)> VisitorMut for Level<F, T> {
        type Break = ();
        fn pre_visit_query(&mut self, _: &mut ast::Query) -> ControlFlow<()> {
            self.0 += 1;
            ControlFlow::Continue(())
        }
        fn post_visit_query(&mut self, _: &mut ast::Query) -> ControlFlow<()> {
            self.0 -= 1;
            ControlFlow::Continue(())
        }
        fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
            if self.0 > 0 || (self.1)(e) {
                self.0 += 1;
            }
            ControlFlow::Continue(())
        }
        fn post_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
            match self.0 {
                0 => (self.2)(e),
                _ => self.0 -= 1,
            }
            ControlFlow::Continue(())
        }
    }
    let ast::Query { body, order_by, .. } = q;
    let ast::SetExpr::Select(s) = body.as_mut() else { return };
    let mut walk = Level(0, first, then);
    for item in &mut s.projection {
        if let ast::SelectItem::UnnamedExpr(e) | ast::SelectItem::ExprWithAlias { expr: e, .. } = item {
            let _ = crate::walk::visit_mut(e, &mut walk);
        }
    }
    if let ast::GroupByExpr::Expressions(all, _) = &mut s.group_by {
        for e in all {
            let _ = crate::walk::visit_mut(e, &mut walk);
        }
    }
    for e in s.having.iter_mut().chain(s.qualify.iter_mut()) {
        let _ = crate::walk::visit_mut(e, &mut walk);
    }
    if let Some(ast::OrderBy { kind: ast::OrderByKind::Expressions(all), .. }) = order_by {
        for o in all {
            let _ = crate::walk::visit_mut(&mut o.expr, &mut walk);
        }
    }
}

/// `e` in `n` calls of `coalesce`, which the planner takes out again: another name for the same value.
fn wrapped(e: &Expr, n: usize) -> Expr { (0..n).fold(e.clone(), |e, _| crate::text::function("coalesce", vec![e])) }

/// `change` made to a query's level, and each item it changed that had no name named as it was written.
fn renamed(q: &mut ast::Query, change: impl FnOnce(&mut ast::Query)) {
    let items = |q: &ast::Query| match &*q.body {
        ast::SetExpr::Select(s) => s.projection.iter().map(|i| i.to_string()).collect(),
        _ => vec![],
    };
    let written: Vec<String> = items(q);
    change(q);
    let ast::SetExpr::Select(s) = q.body.as_mut() else { return };
    for (item, written) in s.projection.iter_mut().zip(written) {
        if let ast::SelectItem::UnnamedExpr(e) = item {
            if e.to_string() != written {
                *item = ast::SelectItem::ExprWithAlias { expr: e.clone(), alias: ast::Ident::with_quote('"', written) };
            }
        }
    }
}

/// Keys of a GROUP BY that differ only by a cast (`ts, ts::date`), told apart; true if any was. DataFusion refuses them as two
/// keys of one name. As `casts_apart` does with a call's arguments, each later key that casts is wrapped in `coalesce(…)`
/// wherever the query's level says it. A key may be an item, by its place (`GROUP BY 1`) or its alias; but a name an item's
/// own expression reads is the column (`SELECT ts::date AS ts … GROUP BY ts`), as Postgres looks for a column first.
fn keys_apart(q: &mut ast::Query) -> bool {
    let ast::SetExpr::Select(s) = q.body.as_ref() else { return false };
    let ast::GroupByExpr::Expressions(all, _) = &s.group_by else { return false };
    let mut keys: Vec<&Expr> = vec![];
    for e in all {
        match e {
            Expr::Rollup(sets) | Expr::Cube(sets) | Expr::GroupingSets(sets) => keys.extend(sets.iter().flatten()),
            Expr::Tuple(all) => keys.extend(all),
            e => keys.push(e),
        }
    }
    if keys.len() < 2 {
        return false;
    }
    let item = |e: &Expr| s.projection.iter().enumerate().find_map(|(i, item)| match (e, item) {
        (Expr::Value(v), ast::SelectItem::UnnamedExpr(x) | ast::SelectItem::ExprWithAlias { expr: x, .. }) => (v.value.to_string() == (i + 1).to_string()).then_some(x),
        (Expr::Identifier(n), ast::SelectItem::ExprWithAlias { expr, alias }) => (n.value.eq_ignore_ascii_case(&alias.value) && !reads(expr, n)).then_some(expr),
        _ => None,
    });
    let keys: Vec<&Expr> = keys.into_iter().map(|e| item(e).unwrap_or(e)).collect(); // (as the SELECT says them)
    if !keys.iter().any(|e| any_part(e, is_cast)) {
        return false;
    }
    let text = |e: &Expr| QUALIFIER.replace_all(&e.to_string().to_lowercase(), "").into_owned();
    let mut forms: HashMap<String, Vec<(String, bool)>> = HashMap::new();
    for e in keys {
        let (written, all) = (text(e), forms.entry(QUALIFIER.replace_all(&said(e), "").into_owned()).or_default());
        if !all.iter().any(|(w, _)| *w == written) {
            all.push((written, any_part(e, is_cast)));
        }
    }
    let times = later(forms);
    if times.is_empty() {
        return false;
    }
    // (the whole key first: `v::int` in the key `v::int::text` is a part of that key, not the key `v::int`)
    let key = |e: &mut Expr| match times.get(&text(e)) {
        Some(n) => {
            *e = wrapped(e, *n);
            true
        }
        None => false,
    };
    renamed(q, |q| level(q, key, |_| {}));
    true
}

/// Whether `e` reads a column named `name`.
fn reads(e: &Expr, name: &ast::Ident) -> bool {
    crate::walk::visit_expressions(e, |x| {
        let last = match x {
            Expr::Identifier(i) => Some(i),
            Expr::CompoundIdentifier(ids) => ids.last(),
            _ => None,
        };
        if last.is_some_and(|i| i.value.eq_ignore_ascii_case(&name.value)) { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }
    })
    .is_break()
}

/// How many times each form of one name is wrapped: the forms without a cast name themselves.
fn later<T: std::hash::Hash + Eq>(forms: HashMap<T, Vec<(T, bool)>>) -> HashMap<T, usize> {
    forms.into_values().filter(|all| all.len() > 1).flat_map(|all| all.into_iter().filter(|(_, cast)| *cast).enumerate().map(|(i, (w, _))| (w, i + 1))).collect()
}

/// Calls of a SELECT that differ only by a cast, told apart; true if any was. DataFusion names a cast
/// as what it casts, so `sum(c)` and `sum(c::DOUBLE)`, or `min(ts)` and `min(ts::DATE)`, are both
/// `sum(t.c)` or `min(t.ts)`, and an aggregate (or a window) refuses two columns of one name, which
/// DuckDB and Postgres both answer. So each later form's arguments that cast a column are wrapped in
/// `coalesce(…)`, once for the second form, twice for the third: a coalesce of one argument is that
/// argument, and the planner takes it out again (`coalesce`'s `simplify`), so only the name differs.
/// Every place that calls a form (`level`) is wrapped alike, so they still name one aggregate.
fn casts_apart(q: &mut ast::Query) -> bool {
    // (each call but a `coalesce` of one argument, which `keys_apart` writes and the planner takes out)
    fn calls(q: &mut ast::Query, mut each: impl FnMut(&mut ast::Function)) {
        let alone = |f: &ast::Function| matches!(&f.args, FunctionArguments::List(l) if l.args.len() == 1) && f.name.to_string().eq_ignore_ascii_case("coalesce");
        level(q, |_| false, |e| if let Expr::Function(f) = e { if !alone(f) { each(f) } });
    }
    // (an argument that casts a column: a cast of a value alone may be one a function needs as written, but `unnest` needs none:
    // `unnest('{01}'::int[]), unnest('{01}'::text[])` gave the first list twice)
    fn casts(a: &FunctionArg, any: bool) -> bool {
        let (FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) | FunctionArg::Named { arg: FunctionArgExpr::Expr(e), .. }) = a else { return false };
        let (mut cast, mut column) = (false, any);
        let _ = crate::walk::visit_expressions(e, |x| {
            cast |= matches!(x, Expr::Cast { .. });
            column |= matches!(x, Expr::Identifier(_) | Expr::CompoundIdentifier(_));
            ControlFlow::<()>::Continue(())
        });
        cast && column
    }
    fn lists(f: &ast::Function) -> bool { f.name.to_string().eq_ignore_ascii_case("unnest") }
    let cast = |f: &ast::Function| matches!(&f.args, FunctionArguments::List(l) if l.args.iter().any(|a| casts(a, lists(f))));
    // (most queries cast no column in a call: nothing to tell apart, and nothing written out)
    let mut any = false;
    calls(q, |f| any |= cast(f));
    if !any {
        return false;
    }
    // Each call as written (its qualifiers left out: `sum(t.c)` is `sum(c)`), and as DataFusion names it.
    let mut met: Vec<(String, String, bool)> = vec![];
    calls(q, |f| {
        let e = Expr::Function(f.clone());
        met.push((QUALIFIER.replace_all(&e.to_string().to_lowercase(), "").into_owned(), QUALIFIER.replace_all(&said(&e), "").into_owned(), cast(f)));
    });
    let mut forms: HashMap<&str, Vec<(&str, bool)>> = HashMap::new();
    for (written, named, cast) in &met {
        let all = forms.entry(named).or_default();
        if !all.iter().any(|(w, _)| w == written) {
            all.push((written, *cast));
        }
    }
    let times = later(forms);
    if times.is_empty() {
        return false;
    }
    let mut n = 0;
    let times: Vec<usize> = met.iter().map(|(w, ..)| times.get(w.as_str()).copied().unwrap_or(0)).collect();
    renamed(q, |q| calls(q, |f| {
        let any = lists(f);
        if let FunctionArguments::List(l) = &mut f.args {
            for a in l.args.iter_mut().filter(|a| casts(a, any)) {
                if let FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) | FunctionArg::Named { arg: FunctionArgExpr::Expr(e), .. } = a {
                    *e = wrapped(e, times[n]);
                }
            }
        }
        n += 1;
    }));
    true
}

fn select_names(body: &mut ast::SetExpr, sorted: &[String]) -> bool {
    // (a column's qualifier, if written, and name)
    fn column(e: &Expr) -> Option<(Option<String>, String)> {
        match e {
            Expr::Identifier(i) => Some((None, ident(i))),
            Expr::CompoundIdentifier(ids) if ids.len() > 1 => Some((Some(ident(&ids[ids.len() - 2])), ident(&ids[ids.len() - 1]))),
            _ => None,
        }
    }
    fn cast(e: &Expr) -> Option<String> {
        match e {
            Expr::Cast { expr, .. } => cast(expr).or_else(|| column(expr).map(|c| c.1)),
            _ => None,
        }
    }
    // (a scalar subquery's column: its alias, name or text; "" when it can't be told)
    fn inner(q: &ast::Query) -> String {
        match &*q.body {
            ast::SetExpr::Select(s) if s.projection.len() == 1 => match &s.projection[0] {
                ast::SelectItem::ExprWithAlias { alias, .. } => ident(alias),
                ast::SelectItem::UnnamedExpr(e) => column(e).map(|c| c.1).unwrap_or_else(|| said(e)),
                _ => String::new(),
            },
            _ => String::new(),
        }
    }
    match body {
        ast::SetExpr::Select(s) => {
            use ast::SelectItem::{ExprWithAlias, QualifiedWildcard, UnnamedExpr, Wildcard};
            // (each `*`, and each `t.*` by its `t`, with the columns its EXCLUDE takes out of it: it hasn't those)
            let stars: Vec<(Option<String>, Vec<String>)> = s.projection.iter().filter_map(|i| match i {
                Wildcard(o) => Some((None, crate::pg_trace::excluded(o))),
                QualifiedWildcard(ast::SelectItemQualifiedWildcardKind::ObjectName(n), o) => Some((Some(n.0.last()?.as_ident().map(crate::text::ident)?), crate::pg_trace::excluded(o))),
                _ => None,
            }).collect();
            let starred = |q: &Option<String>, n: &String| stars.iter().any(|(of, without)| (of.is_none() || of == q) && !without.contains(n));
            let named = |i: &ast::SelectItem| match i {
                UnnamedExpr(e) => column(e).map(|c| c.1).or_else(|| cast(e)),
                ExprWithAlias { alias, .. } => Some(ident(alias)),
                _ => None,
            };
            let mut names: Vec<Option<String>> = s.projection.iter().map(named).collect();
            let mut changed = false;
            for k in 0..s.projection.len() {
                let UnnamedExpr(e) = &s.projection[k] else { continue };
                let Some(n) = names[k].clone() else { continue };
                let again = |j: usize| j != k && names[j].as_deref() == Some(n.as_str());
                let name = match (cast(e).is_some(), column(e)) {
                    (true, _) if !stars.is_empty() || (0..names.len()).any(again) || sorted.contains(&n) => e.to_string(),
                    (true, _) => n.clone(),
                    // (a `*` leaves out the system columns, an Iceberg v3 table's lineage, and a keyed table's `_deleted`: `sys::hide`)
                    (false, Some((q, _))) if (starred(&q, &n) && !crate::text::NAMES.contains(&n.as_str()) && !crate::text::LINEAGE.contains(&n.as_str()) && n != "_deleted") || (0..k).any(again) => {
                        (1..).map(|i| format!("{n}_{i}")).find(|m| !names.iter().any(|x| x.as_deref() == Some(m.as_str()))).expect("a free name")
                    }
                    _ => continue,
                };
                names[k] = Some(name.clone());
                s.projection[k] = ExprWithAlias { expr: e.clone(), alias: ast::Ident::with_quote('"', name) };
                changed = true;
            }
            // What each item may be named, and whether it is a subquery's (compared without the
            // qualifiers: `max(q)` is named `max(t.q)`, and so is `(SELECT max(q) FROM t)`).
            let mut keys: Vec<Option<(bool, String)>> = s.projection.iter().zip(&names).map(|(i, n)| match (i, n) {
                (UnnamedExpr(Expr::Subquery(q)), _) => Some((true, inner(q))),
                (UnnamedExpr(e), None) => Some((false, said(e))),
                _ => n.clone().map(|n| (false, n)),
            }).collect();
            // (and `upper(q)` beside `upper(t.q)`, where one of the two leaves a qualifier out; `upper(t.q)` and `upper(u.q)` are two names)
            let same = |a: &(bool, String), b: &(bool, String)| {
                let qualifiers = |s: &str| QUALIFIER.find_iter(s).count();
                match a.0 || b.0 || qualifiers(&a.1) != qualifiers(&b.1) {
                    true => QUALIFIER.replace_all(&a.1, "") == QUALIFIER.replace_all(&b.1, ""),
                    false => a.1 == b.1,
                }
            };
            let first = keys.clone();
            for k in 0..s.projection.len() {
                let (UnnamedExpr(e), None, Some(key)) = (&s.projection[k], &names[k], keys[k].clone()) else { continue };
                // (every subquery of a name as written; of an expression written again, the later ones; and `s['y']` beside a later `s.y`)
                let again = match key.0 {
                    true => (0..first.len()).any(|j| j != k && first[j].as_ref().is_some_and(|o| same(o, &key))),
                    false => (0..keys.len()).any(|j| (j < k || j > k && names[j].is_some()) && keys[j].as_ref().is_some_and(|o| same(o, &key))),
                };
                if !again {
                    continue;
                }
                // (as written only where DataFusion can't have named another item so: it names a subquery
                // by its column, a literal by its type, `Int64(1)`, and a cast by what it casts; but `NULL`,
                // `count(*)`, `t.a + t.b` and `t.j ->> 'k'` (`path`) as they are written)
                let mut literals = 0;
                let unlike = key.0 || crate::walk::visit_expressions(e, |x| {
                    literals += i32::from(matches!(x, Expr::Value(v) if v.value != ast::Value::Null)) - i32::from(path(x));
                    if is_cast(x) || is_subquery(x) { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }
                }).is_break() || literals > 0;
                let written = e.to_string();
                let name = (usize::from(!unlike)..).map(|i| if i == 0 { written.clone() } else { format!("{written}_{i}") })
                    .find(|m| !names.iter().any(|x| x.as_deref() == Some(m.as_str()))).expect("a free name");
                keys[k] = Some((false, said(e)));
                names[k] = Some(name.clone());
                s.projection[k] = ExprWithAlias { expr: e.clone(), alias: ast::Ident::with_quote('"', name) };
                changed = true;
            }
            changed
        }
        ast::SetExpr::SetOperation { left, right, .. } => select_names(left, sorted) | select_names(right, sorted),
        ast::SetExpr::Query(q) => output_names(q),
        _ => false,
    }
}

/// A scalar SQL function's body as an expression: an expression (`RETURN x * 2`), a query's one
/// value (`AS $$ SELECT x * 2 $$`), or a scalar subquery (`AS $$ SELECT max(v) FROM t WHERE k =
/// x $$`).
pub(crate) fn scalar_body(body: &str) -> Result<Expr> {
    let text = &*crate::folded::body(query_text(body));
    if !is_query(text) {
        return parse_expr(text);
    }
    let q = parse_query(text)?;
    if let ast::SetExpr::Select(s) = &*q.body {
        if let [ast::SelectItem::UnnamedExpr(e) | ast::SelectItem::ExprWithAlias { expr: e, .. }] = &s.projection[..] {
            // (nothing but the value, and no total: a total written into the caller would total the caller's rows)
            if q.to_string() == format!("SELECT {}", s.projection[0]) && totalling(e).is_none() {
                return Ok(e.clone());
            }
        }
    }
    Ok(Expr::Subquery(Box::new(q)))
}

/// `e` with its calls as the front writes them for the engine (`count_if(x)` is a `count`), where one of them is an aggregate or a
/// window function; None where none is.
fn totalling(e: &Expr) -> Option<Expr> {
    let mut e = e.clone();
    crate::friendly::calls_written(&mut e);
    let mut found = false;
    let _ = crate::walk::visit_expressions(&e, |x| {
        found |= matches!(x, Expr::Function(f) if f.over.is_some() || crate::engine::own_aggregate(&crate::text::object(&f.name)));
        ControlFlow::<()>::Continue(())
    });
    found.then_some(e)
}

/// A body's statement without the `;` that may end it.
pub(crate) fn query_text(body: &str) -> &str { body.trim().trim_end_matches(';').trim_end() }

/// Whether a body is a query (`SELECT`, `WITH`, `VALUES`) rather than one expression.
pub(crate) fn is_query(body: &str) -> bool {
    let first = query_text(body).split(|c: char| !c.is_alphanumeric()).next().unwrap_or_default().to_lowercase();
    ["select", "with", "values"].contains(&first.as_str())
}

pub(crate) struct Expander<'a> {
    pub(crate) name: &'a str, // (this lake's name: three-part names)
    pub(crate) all: &'a HashMap<String, Routine>, // (what this text calls: a statement's own, the session's temporary functions too)
    pub(crate) lake: &'a HashMap<String, Routine>, // (the lake's own: what a lake function's body calls, `front::Routines`)
    pub(crate) views: &'a HashMap<String, String>, // (a request's own: `FROM name` is its query)
    pub(crate) outside: &'a [(String, crate::ext_names::Attached)], // other engines' tables attached (`ext.rs`)
    pub(crate) formats: &'a [crate::ext_names::FormatAdded], // (the file formats the lake's installed extensions add: step 15-6)
    pub(crate) depth: usize,
    pub(crate) own: usize, // (an INSERT's own VALUES: `values_apart`)
    pub(crate) columns: &'a HashMap<String, Vec<String>>, // (the lake's tables named, for an argument's columns: `owner`)
    pub(crate) scopes: Vec<Option<Scope<'a>>>, // (each query's FROM around a call, innermost last; None: a UNION's)
    pub(crate) measured: &'a HashMap<String, std::sync::Arc<crate::measure_views::Definition>>, // (the views with measures a body may read)
    pub(crate) kept: bool, // (not a materialized view's own query: a kept view's rows may answer a measure, `measure_views::Called`)
}

/// A FROM's relations, and its joins by their columns' names.
type Scope<'a> = (Vec<Relation<'a>>, Vec<ByNames>);

/// A join by names: its right relation's place in the FROM, the names (None: NATURAL's, all the two sides have), and which
/// side's the one column of each is.
#[derive(Clone)]
pub(crate) struct ByNames {
    right: usize,
    names: Option<Vec<String>>,
    whose: Whose,
}

/// A relation in a FROM: the name its columns go by, and its columns if it is one of the lake's
/// tables (a view, a subquery or a CTE: not known before planning).
type Relation<'a> = (Option<ast::ObjectName>, Option<&'a [String]>);

impl<'a> Expander<'a> {
    /// Names each file a FROM reads and doesn't name (`ext_names::called`), so `FROM 'orders.csv' JOIN 'lines.csv' ON orders.id =
    /// lines.id` finds its columns. A name that two of them, or one and a table (`target`: the one written), would share is given to
    /// neither: no column is read by a name that could mean another's.
    fn name_files(&self, target: Option<&TableFactor>, from: &mut [ast::TableWithJoins]) { self.name_each(target, from.iter_mut().flat_map(|t| std::iter::once(&mut t.relation).chain(t.joins.iter_mut().map(|j| &mut j.relation))).collect()) }

    fn name_each(&self, target: Option<&TableFactor>, from: Vec<&mut TableFactor>) {
        let own: Vec<Option<String>> = from.iter().map(|t| crate::ext_names::called(t, self.outside, self.formats)).collect();
        if own.iter().all(Option::is_none) {
            return;
        }
        let known = |t: &TableFactor| match t {
            TableFactor::Table { alias: Some(a), .. } | TableFactor::Derived { alias: Some(a), .. } | TableFactor::Function { alias: Some(a), .. } | TableFactor::UNNEST { alias: Some(a), .. } => Some(ident(&a.name)),
            TableFactor::Table { name, .. } => name.0.last().and_then(|p| p.as_ident()).map(ident),
            _ => None,
        };
        let names: Vec<Option<String>> = from.iter().zip(&own).map(|(t, own)| own.clone().or_else(|| known(t))).chain(target.map(known)).collect();
        for (t, own) in from.into_iter().zip(own) {
            if let (TableFactor::Table { alias, .. }, true) = (t, own.is_some() && names.iter().filter(|n| **n == own).count() == 1) {
                *alias = own.map(|n| ast::TableAlias { explicit: true, name: ast::Ident::with_quote('"', n), columns: vec![], at: None });
            }
        }
    }

    /// The relations `from` reads, as an argument's columns are found in them.
    fn relations(&self, from: &[ast::TableWithJoins], ctes: &[String]) -> Scope<'a> {
        let columns = self.columns;
        let one = |f: &TableFactor| match f {
            TableFactor::Table { name, alias, args: None, .. } => {
                let local = crate::text::local_in(self.name, &object(name)).filter(|n| !ctes.contains(n));
                (Some(alias.as_ref().map_or_else(|| name.clone(), |a| ast::ObjectName::from(vec![a.name.clone()]))), local.and_then(|n| columns.get(&n)).map(Vec::as_slice))
            }
            TableFactor::Table { alias, .. } | TableFactor::Derived { alias, .. } | TableFactor::Function { alias, .. } | TableFactor::UNNEST { alias, .. } => {
                (alias.as_ref().map(|a| ast::ObjectName::from(vec![a.name.clone()])), None)
            }
            _ => (None, None),
        };
        let (mut relations, mut joins) = (vec![], vec![]);
        for t in from {
            relations.push(one(&t.relation));
            for j in &t.joins {
                let names = match crate::pg_trace::constraint(&j.join_operator) {
                    Some(ast::JoinConstraint::Using(names)) => Some(Some(names.iter().map(object).collect())),
                    Some(ast::JoinConstraint::Natural) => Some(None),
                    _ => None,
                };
                joins.extend(names.map(|names| ByNames { right: relations.len(), names, whose: crate::using::whose(&j.join_operator) }));
                relations.push(one(&j.relation));
            }
        }
        (relations, joins)
    }

    /// The relation a column of an argument is from, as SQL finds it: the innermost query whose
    /// FROM has it. One that might (a view, a subquery) stops the search, unless it is all its
    /// query reads. More than one: a FULL JOIN's one column, the first of theirs that isn't NULL
    /// (`using.rs`). None: it isn't known, or has no name.
    fn owner(&self, c: &str) -> Result<Vec<ast::ObjectName>> {
        for scope in self.scopes.iter().rev() {
            let Some((relations, joins)) = scope else { return Ok(vec![]) };
            let unknown = |upto: usize| relations[..upto].iter().filter(|(_, cols)| cols.is_none()).map(|(name, _)| name).collect::<Vec<_>>();
            let mut of = vec![];
            for (i, (name, cols)) in relations.iter().enumerate() {
                let join = joins.iter().find(|j| j.right == i && j.names.as_ref().is_none_or(|names| names.iter().any(|n| n == c)));
                let using = join.is_some_and(|j| j.names.is_some());
                if !using && !cols.is_some_and(|cols| cols.iter().any(|x| x == c)) {
                    continue;
                }
                if using && of.is_empty() {
                    of = unknown(i); // (the join's left side has it too)
                    if of.len() != 1 {
                        return Ok(vec![]);
                    }
                }
                match (join.map(|j| j.whose), of.first()) {
                    (_, None) | (Some(Whose::Both), _) => of.push(name),
                    (Some(Whose::Right | Whose::RightAlone), _) => of = vec![name],
                    (Some(_), _) => {}
                    (None, Some(first)) => bail!(crate::codes::coded("42702", format!("{c} is a column of {} and {}: name it with its table", first.as_ref().map(|n| n.to_string()).unwrap_or_default(), name.as_ref().map(|n| n.to_string()).unwrap_or_default()))),
                }
            }
            let unknown = unknown(relations.len());
            if of.is_empty() && relations.len() == 1 {
                of.clone_from(&unknown);
            }
            if !of.is_empty() || !unknown.is_empty() {
                return Ok(of.into_iter().cloned().collect::<Option<Vec<_>>>().unwrap_or_default());
            }
        }
        Ok(vec![])
    }

    /// An argument's columns named with their tables (`id` → `orders.id`), for a body that reads
    /// a table of its own: Postgres passes a function values, so `f(id)` must not become its
    /// table's `id` inside `SELECT max(v) FROM t WHERE k = x`.
    fn qualify(&self, e: &mut Expr) -> Result<()> {
        if queries_in(e) {
            return Ok(()); // (its columns may be its own query's)
        }
        let mut out = Ok(());
        let _ = crate::walk::visit_expressions_mut(e, |x| {
            if let Expr::Identifier(i) = x {
                match self.owner(&ident(i)) {
                    Ok(of) if of.is_empty() => {}
                    Ok(of) => *x = crate::using::value(&of.iter().map(|q| Expr::CompoundIdentifier(q.0.iter().filter_map(|p| p.as_ident().cloned()).chain([i.clone()]).collect())).collect::<Vec<_>>()),
                    Err(e) => {
                        out = Err(e);
                        return ControlFlow::Break(());
                    }
                }
            }
            ControlFlow::Continue(())
        });
        out
    }

    fn find(&self, name: &ast::ObjectName, kind: Kind) -> Option<(String, &Routine)> {
        let name = crate::text::local_in(self.name, &object(name))?;
        self.all.get(&name).filter(|r| r.kind == kind).map(|r| (name, r))
    }

    /// A Python function's call as its DataFusion function takes it: every argument, in order, cast
    /// to its parameter's type, under the name it is registered by.
    fn whole(&self, name: &str, r: &Routine, args: &[FunctionArg]) -> Result<(ast::ObjectName, Vec<FunctionArg>)> {
        let values = typed(r, arguments_by(name, r, args, |d| self.default(name, r, d))?)?;
        let args = r.params.iter().map(|p| FunctionArg::Unnamed(FunctionArgExpr::Expr(values[&p.name].clone()))).collect();
        let name = match r.kind {
            Kind::Table => ast::Ident::new(name), // (DataFusion looks a table function up by its name as written)
            _ => ast::Ident::with_quote('"', name),
        };
        Ok((ast::ObjectName::from(vec![name]), args))
    }

    /// A parameter's default, taken where a call gives it no value: the functions it calls put in, as those of a value the call
    /// gives are by then.
    fn default(&self, name: &str, r: &Routine, d: &str) -> Result<Expr> {
        let mut e = parse_expr(d)?;
        self.within(name, r, &mut e, vec![])?;
        Ok(e)
    }

    /// `part` of the function `name`, `r` (its body, a parameter's default), with the functions it calls put in: a lake
    /// function's are the lake's, whatever the session made, and one of the session's own calls its own too.
    fn within<T: ast::VisitMut>(&self, name: &str, r: &Routine, part: &mut T, scopes: Vec<Option<Scope<'a>>>) -> Result<()> {
        let all = if std::ptr::eq(self.all, self.lake) || self.lake.get(name) == Some(r) { self.lake } else { self.all };
        match crate::walk::visit_mut(part, &mut Expander { all, depth: self.depth + 1, scopes, ..*self }) {
            ControlFlow::Break(e) => Err(e),
            ControlFlow::Continue(()) => Ok(()),
        }
    }

    /// The body with the arguments in its parameters' places (`p`, or `$1`), cast to their types,
    /// its own function calls expanded; and the arguments.
    fn call<T: ast::VisitMut + ast::Visit>(&self, name: &str, r: &Routine, args: &[FunctionArg], mut body: T) -> Result<(T, Vec<Expr>)> {
        ensure!(self.depth < 16, crate::codes::coded("54001", format!("{name}: functions calling functions 16 deep (a loop?)")));
        let mut values = arguments_by(name, r, args, |d| self.default(name, r, d))?;
        let from = crate::text::mentions(&r.body, "from");
        let theirs = if from { names_in(&body) } else { Default::default() };
        if from {
            for v in values.values_mut() {
                self.qualify(v).map_err(|e| e.context(format!("{name}'s argument {}", crate::text::print(&*v))))?;
                // A column named by a relation the body names too would be read as the body's.
                let mut clash = None;
                let _ = crate::walk::visit_expressions(v, |x| {
                    if let Expr::CompoundIdentifier(p) = x {
                        clash = clash.take().or_else(|| p.len().checked_sub(2).map(|i| p[i].value.to_lowercase()).filter(|q| theirs.contains(q)));
                    }
                    ControlFlow::<()>::Continue(())
                });
                if let Some(q) = clash.filter(|_| !queries_in(v)) {
                    bail!(crate::codes::coded("42702", format!("{name}'s argument {} is a column of {q}, and {name} reads {q} too: name it otherwise in the query (FROM {q} AS x)", crate::text::print(&*v))));
                }
            }
        }
        let values = typed(r, values)?;
        let param = |e: &Expr| match e {
            Expr::Identifier(i) => values.get_key_value(&ident(i)),
            Expr::Value(v) => match &v.value {
                ast::Value::Placeholder(p) => match p.trim_start_matches('$') {
                    n if n.starts_with(|c: char| c.is_ascii_digit()) => n.parse::<usize>().ok().and_then(|n| r.params.get(n.wrapping_sub(1))).and_then(|p| values.get_key_value(&p.name)),
                    n => values.get_key_value(&n.to_lowercase()), // (`$x`: the parameter `x`, as everywhere else)
                },
                _ => None,
            },
            // (`d.low`, `d.sub.x`: a field of the parameter's value, where the body reads no table of its name)
            Expr::CompoundIdentifier(path) => values.get_key_value(&ident(&path[0])).filter(|(n, _)| !theirs.contains(&n.to_lowercase())),
            _ => None,
        };
        // (each use is a copy: a parameter used twice by functions calling functions doubles at every
        // level, and 16 levels of that never finished; counted before anything is copied)
        let sizes: HashMap<&String, usize> = values.iter().map(|(k, v)| (k, v.to_string().len())).collect();
        let mut size = 0;
        let _ = crate::walk::visit_expressions(&body, |e| {
            size += param(e).map_or(0, |(k, _)| sizes[k]);
            ControlFlow::<()>::Continue(())
        });
        ensure!(size <= 1 << 20, crate::codes::coded("54000", format!("{name}: its arguments come to over 1 MB of SQL written into its body (a parameter used many times, by functions calling functions); pass the value once, from a CTE")));
        // (a SQL function's aggregate over a parameter is the engine's own: quoted, so an outer column in it is not a total of
        // the outer query, `outer_totals`; a macro's is the outer query's, as DuckDB reads it)
        if r.language == "sql" {
            let takes = |x: &Expr| param(x).is_some();
            let _ = crate::walk::visit_expressions_mut(&mut body, |e| {
                if matches!(e, Expr::Function(_)) {
                    quote_totals(e, &takes);
                }
                ControlFlow::<()>::Continue(())
            });
        }
        let _ = crate::walk::visit_expressions_mut(&mut body, |e| {
            if let Some((_, v)) = param(e) {
                let v = grouped(v.clone());
                *e = match e {
                    Expr::CompoundIdentifier(path) => fields(v, &path[1..]),
                    _ => v,
                };
            }
            if let Expr::CompoundFieldAccess { root, access_chain } = e {
                // (`p.its[1]` given `t.st`: a name's own dots are the first of the path, as the parser reads `t.st.its[1]`)
                if let Expr::CompoundIdentifier(path) = &mut **root {
                    let first = path.remove(0);
                    access_chain.splice(0..0, path.drain(..).map(|i| ast::AccessExpr::Dot(Expr::Identifier(i))));
                    **root = Expr::Identifier(first);
                }
            }
            ControlFlow::<()>::Continue(())
        });
        // (the measures it names, before what they read is put in too, as in a statement)
        if let Some(part) = crate::measure_views::Semantics::get().filter(|s| (s.wanted)(&r.body, self.measured)) {
            (part.called)(&crate::measure_views::Called { views: self.measured, lake: self.name, routine: &|n| self.all.contains_key(n), rows: self.kept }, &mut body)?;
        }
        self.within(name, r, &mut body, self.scopes.clone())?;
        // (a body calling functions several times grows as theirs do: four calls, ten deep, are a
        // million expressions, which took the node's memory before anything was planned)
        let mut n = 0;
        let _ = crate::walk::visit_expressions(&body, |_| {
            n += 1;
            if n > LARGEST { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }
        });
        ensure!(n <= LARGEST, crate::codes::coded("54000", format!("{name}: written out, it is over {LARGEST} expressions (functions calling functions several times each); work a value out once, in a CTE")));
        Ok((body, r.params.iter().map(|p| values[&p.name].clone()).collect()))
    }
}

/// `value`'s field that `path` leads to, one name in another: `value['sub']['x']`.
fn fields(value: Expr, path: &[ast::Ident]) -> Expr {
    let key = |i: &ast::Ident| ast::AccessExpr::Subscript(ast::Subscript::Index { index: Expr::value(ast::Value::SingleQuotedString(ident(i))) });
    Expr::CompoundFieldAccess { root: Box::new(value), access_chain: path.iter().map(key).collect() }
}

/// The most expressions one function's call may come to, written out.
const LARGEST: usize = 100_000;

/// `e`, a call that holds a parameter (`takes`) and totals, as the engine writes its own totals (`outer_totals`): by the engine's
/// names (`mode(x)` is its `spark_mode`), an aggregate's quoted in lower case.
fn quote_totals(e: &mut Expr, takes: &dyn Fn(&Expr) -> bool) {
    let mut found = false;
    let _ = crate::walk::visit_expressions(&*e, |x| {
        found |= takes(x);
        ControlFlow::<()>::Continue(())
    });
    let Some(mut written) = found.then(|| totalling(e)).flatten() else { return };
    let _ = crate::walk::visit_expressions_mut(&mut written, |x| {
        if let Expr::Function(ast::Function { name, .. }) = x {
            if let [ast::ObjectNamePart::Identifier(name)] = name.0.as_mut_slice() {
                let lower = name.value.to_lowercase();
                if name.quote_style.is_none() && crate::engine::own_aggregate(&lower) {
                    *name = ast::Ident::with_quote('"', lower);
                }
            }
        }
        ControlFlow::<()>::Continue(())
    });
    *e = written;
}

/// The front's tree pass (`front::Trees`): the macros, functions and views a statement calls or names, a FROM first and
/// an attached catalog's names, expanded, when the front found one (`Facts::expands`, `Facts::from_first`). A view's or a
/// function's own statements (CREATE VIEW, MACRO, FUNCTION) keep their text.
pub(crate) fn tree_pass() -> crate::front::TreePass { crate::front::TreePass { name: "expander.expand", order: 30, looks: &[], run: tree } }

fn tree<'a>(front: &'a (dyn crate::front::Front + 'static), stmts: &'a mut [Statement], facts: &'a crate::front::Facts<'_>) -> futures::future::BoxFuture<'a, Result<bool>> {
    Box::pin(async move {
        let expands = facts.expands();
        if !expands && !facts.from_first {
            // (named apart all the same: another pass may rewrite a part of it, and its columns are then named by this tree. A
            // text no pass changes is named by the front, `named_apart`)
            names_apart(stmts);
            return Ok(false);
        }
        let all = &facts.routines.own;
        let columns = columns(front, stmts, all).await?;
        for s in stmts.iter_mut() {
            if !matches!(s, Statement::CreateMacro { .. } | Statement::CreateFunction(_) | Statement::CreateView(ast::CreateView { materialized: false, .. })) {
                if crate::past_names::wanted(facts) {
                    crate::past_names::ctes(s)?; // (a CTE read AT (…) as a subquery, before `pondra_at(c, …)` is read as a table here)
                }
                let mut expander = Expander { name: &facts.name, all, lake: &facts.routines.lake, views: facts.views, outside: &facts.outside, formats: &facts.formats, depth: 0, own: 0, columns: &columns, scopes: vec![], measured: &facts.measure_views, kept: !matches!(s, Statement::CreateView(v) if v.materialized) };
                if let ControlFlow::Break(e) = crate::walk::visit_mut(s, &mut expander) {
                    return Err(e);
                }
            }
        }
        if !expands {
            // (a FROM first alone, read as a SELECT with nothing named to put in: the passes after keep to their looks)
            facts.reshape();
        }
        Ok(expands)
    })
}

/// The columns of the lake's tables that `stmts` and the SQL functions' bodies read, by name,
/// when a function reads a table: what an argument's columns are told apart by (`Expander::owner`).
pub(crate) async fn columns<H: crate::front::Host + ?Sized>(host: &H, stmts: &[Statement], all: &HashMap<String, Routine>) -> Result<HashMap<String, Vec<String>>> {
    let name = host.name();
    let reading: Vec<&Routine> = all.values().filter(|r| r.kind != Kind::Procedure && !r.python() && crate::text::mentions(&r.body, "from")).collect();
    if reading.is_empty() {
        return Ok(HashMap::new());
    }
    let mut names = std::collections::BTreeSet::new();
    let mut add = |n: &ast::ObjectName| {
        names.extend(crate::text::local_in(&name, &object(n)));
        ControlFlow::<()>::Continue(())
    };
    for s in stmts {
        let _ = crate::walk::visit_relations(s, &mut add);
    }
    for r in reading {
        if let Ok(q) = parse_query(query_text(&r.body)) {
            let _ = crate::walk::visit_relations(&q, &mut add);
        }
    }
    host.columns(names).await
}

/// Each argument cast to its parameter's type, if it has one.
fn typed(r: &Routine, values: HashMap<String, Expr>) -> Result<HashMap<String, Expr>> {
    let ty: HashMap<&str, &str> = r.params.iter().filter(|p| !crate::text::loose(p.ty.as_deref())).filter_map(|p| Some((p.name.as_str(), p.ty.as_deref()?))).collect();
    values.into_iter().map(|(k, v)| Ok(match ty.get(k.as_str()) {
        Some(t) => (k.clone(), cast(v, t)?),
        None => (k, v),
    })).collect()
}

/// `CAST(e AS t)`, with `e` never read again as text: a function's expansion holds its
/// arguments' and those of the functions it calls, and reading each again cost its whole size at
/// every level. A text's length says nothing in a function's types, as in Postgres: `RETURNS VARCHAR(3)` cuts no answer.
fn cast(e: Expr, t: &str) -> Result<Expr> {
    let mut c = parse_expr(&format!("CAST(NULL AS {t})"))?;
    if let Expr::Cast { expr, data_type, .. } = &mut c {
        **expr = e;
        if crate::text::length_of(data_type)?.is_some() {
            *data_type = ast::DataType::Varchar(None);
        }
    }
    Ok(c)
}

/// `e` in parentheses where an operator around it could take part of it (`x + x` into `x * 2`),
/// and as it is otherwise: functions calling functions add their levels to every parser's limit
/// (DataFusion's is 50).
pub(crate) fn grouped(e: Expr) -> Expr {
    match e {
        Expr::Cast { kind: ast::CastKind::Cast | ast::CastKind::TryCast | ast::CastKind::SafeCast, .. }
        | Expr::Nested(_)
        | Expr::Identifier(_)
        | Expr::CompoundIdentifier(_)
        | Expr::Value(_)
        | Expr::Function(_)
        | Expr::Case { .. }
        | Expr::Subquery(_) => e,
        e => Expr::Nested(Box::new(e)),
    }
}

/// `template` with `$_1`, `$_2`, … replaced by `parts` (as `cast`), each `grouped`.
fn around(template: &str, parts: Vec<Expr>) -> Result<Expr> { filled(template, &parts, grouped) }

/// `template`, read by GenericDialect, with each `$_n` the nth of `parts` as `each` gives it (`grouped` here; as it stands
/// for `friendly::templated`, whose template says where the parentheses go). A part may stand in more than one place.
pub(crate) fn filled(template: &str, parts: &[Expr], each: fn(Expr) -> Expr) -> Result<Expr> {
    let mut e = parse_expr(template)?;
    let _ = crate::walk::visit_expressions_mut(&mut e, |x| {
        if let Expr::Value(ast::ValueWithSpan { value: ast::Value::Placeholder(p), .. }) = x {
            if let Some(part) = p.strip_prefix("$_").and_then(|n| n.parse::<usize>().ok()).and_then(|n| parts.get(n.wrapping_sub(1))) {
                *x = each(part.clone());
            }
        }
        ControlFlow::<()>::Continue(())
    });
    Ok(e)
}

impl VisitorMut for Expander<'_> {
    type Break = anyhow::Error;

    fn pre_visit_statement(&mut self, s: &mut Statement) -> ControlFlow<Self::Break> {
        self.own = own_values(s);
        match s {
            Statement::Update(u) => {
                if let Some(ast::UpdateTableFromKind::BeforeSet(f) | ast::UpdateTableFromKind::AfterSet(f)) = &mut u.from {
                    self.name_files(Some(&u.table.relation), f);
                }
            }
            Statement::Delete(d) => {
                let (ast::FromTable::WithFromKeyword(f) | ast::FromTable::WithoutKeyword(f)) = &d.from;
                if let (Some(using), [t]) = (&mut d.using, &f[..]) {
                    self.name_files(Some(&t.relation), using);
                }
            }
            Statement::Merge(m) => self.name_each(Some(&m.table), vec![&mut m.source]),
            _ => {}
        }
        let from = match s {
            Statement::Update(u) => std::iter::once(u.table.clone()).chain(match &u.from {
                Some(ast::UpdateTableFromKind::BeforeSet(f) | ast::UpdateTableFromKind::AfterSet(f)) => f.clone(),
                None => vec![],
            }).collect(),
            Statement::Delete(d) => match &d.from {
                ast::FromTable::WithFromKeyword(f) | ast::FromTable::WithoutKeyword(f) => f.iter().chain(d.using.iter().flatten()).cloned().collect(),
            },
            _ => vec![],
        };
        self.scopes = vec![Some(self.relations(&from, &[]))];
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, s: &mut ast::Select) -> ControlFlow<Self::Break> {
        self.name_files(None, &mut s.from); // (a UNION's branches too)
        ControlFlow::Continue(())
    }

    fn pre_visit_query(&mut self, q: &mut ast::Query) -> ControlFlow<Self::Break> {
        if let ast::SetExpr::Select(s) = &mut *q.body {
            self.name_files(None, &mut s.from); // (before its scope is read)
        }
        let ctes: Vec<String> = q.with.iter().flat_map(|w| &w.cte_tables).map(|c| ident(&c.alias.name)).collect();
        let scope = match &*q.body {
            ast::SetExpr::Select(s) => Some(self.relations(&s.from, &ctes)),
            _ => None,
        };
        self.scopes.push(scope);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, q: &mut ast::Query) -> ControlFlow<Self::Break> {
        self.scopes.pop();
        select_star(&mut q.body);
        output_names(q);
        values_apart(q, self.own);
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        let Expr::Function(f) = expr else { return ControlFlow::Continue(()) };
        let Some((name, r)) = self.find(&f.name, Kind::Macro) else { return ControlFlow::Continue(()) };
        if let Err(e) = crate::dropped_clauses::refused_call(f, &name) {
            return ControlFlow::Break(e);
        }
        let args = match &f.args {
            FunctionArguments::List(l) => l.args.clone(),
            _ => vec![],
        };
        if r.python() {
            return match self.whole(&name, r, &args) {
                Ok((n, args)) => {
                    f.name = n;
                    f.args = FunctionArguments::List(ast::FunctionArgumentList { duplicate_treatment: None, args, clauses: vec![] });
                    ControlFlow::Continue(())
                }
                Err(e) => ControlFlow::Break(e),
            };
        }
        let expanded = scalar_body(&r.body).and_then(|body| self.call(&name, r, &args, body)).and_then(|(e, args)| {
            let e = match &r.returns {
                Some(t) => cast(e, t)?,
                None => e,
            };
            match (r.with.strict, args.is_empty()) {
                (true, false) => {
                    let nulls = (0..args.len()).map(|i| format!("$_{} IS NULL", i + 2)).collect::<Vec<_>>().join(" OR ");
                    around(&format!("CASE WHEN {nulls} THEN NULL ELSE $_1 END"), std::iter::once(e).chain(args).collect())
                }
                _ => Ok(e),
            }
        });
        match expanded {
            Ok(e) => *expr = grouped(e),
            Err(e) => return ControlFlow::Break(e),
        }
        ControlFlow::Continue(())
    }

    fn post_visit_table_factor(&mut self, t: &mut TableFactor) -> ControlFlow<Self::Break> {
        if let TableFactor::Function { name, args, alias, with_ordinality, .. } = t {
            // (`LATERAL f(o.x)` is `f(o.x)`, which sees the tables before it too, as in Postgres)
            if self.find(name, Kind::Table).is_some() {
                let args = Some(ast::TableFunctionArgs { args: std::mem::take(args), settings: None });
                *t = TableFactor::Table {
                    name: name.clone(), alias: alias.take(), args, with_hints: vec![], version: None, with_ordinality: *with_ordinality, partitions: vec![], json_path: None, sample: None, index_hints: vec![],
                };
            }
        }
        if let (TableFactor::Table { name, args: None, .. }, false) = (&mut *t, self.outside.is_empty()) {
            let parts: Vec<String> = object(name).split('.').map(str::to_string).collect();
            match crate::ext_names::attached_table(self.outside, &parts) {
                Ok(Some(files)) => {
                    *name = ast::ObjectName::from(vec![ast::Ident::with_quote('"', files)]); // (another engine's table: `ext.rs`)
                    return ControlFlow::Continue(());
                }
                Err(e) => return ControlFlow::Break(e),
                Ok(None) => {}
            }
        }
        match crate::past_names::table_factor(self.name, t) {
            Ok(true) => return ControlFlow::Continue(()),
            Err(e) => return ControlFlow::Break(e),
            Ok(false) => {}
        }
        if let TableFactor::Table { name, args: Some(_), .. } = &*t {
            if self.find(name, Kind::Table).is_none() {
                match crate::change_feed::table_factor(self.name, t) { // (`changes(t)`, M4, unless a table macro of that name is the caller's)
                    Ok(true) => return ControlFlow::Continue(()),
                    Err(e) => return ControlFlow::Break(e),
                    Ok(false) => {}
                }
            }
        }
        match crate::ext_names::table(t, self.formats) {
            Ok(Some(files)) => {
                if let TableFactor::Table { name, args, .. } = t {
                    (*name, *args) = (ast::ObjectName::from(vec![ast::Ident::with_quote('"', files)]), None); // (files anywhere: `ext.rs`)
                }
                return ControlFlow::Continue(());
            }
            Err(e) => return ControlFlow::Break(e),
            Ok(None) => {}
        }
        if let TableFactor::Table { name, alias, args: None, .. } = t {
            let Some(sql) = self.views.get(&object(name)) else { return ControlFlow::Continue(()) };
            static NONE: std::sync::LazyLock<HashMap<String, String>> = std::sync::LazyLock::new(HashMap::new);
            let mut q = match parse_query(&crate::folded::body(sql)) {
                Ok(q) => q,
                Err(e) => return ControlFlow::Break(e.context(format!("{name}"))),
            };
            if crate::grouping::wanted(sql) {
                crate::grouping::regroup(&mut q); // (a frame groups as the same query sent alone: `front::expand`)
            }
            crate::walk::visit_mut(&mut q, &mut Expander { views: &NONE, depth: self.depth + 1, scopes: vec![], ..*self })?; // (its functions; its names are the lake's)
            let shown = name.0.last().and_then(|part| part.as_ident()).map_or_else(|| object(name), crate::text::ident); // (`FROM page.public.v` reads as v, as in Postgres)
            let alias = alias.clone().or_else(|| Some(ast::TableAlias { explicit: true, name: ast::Ident::new(shown), columns: vec![], at: None }));
            *t = TableFactor::Derived { lateral: false, subquery: Box::new(q), alias, sample: None };
            return ControlFlow::Continue(());
        }
        let TableFactor::Table { name, alias, args: Some(args), with_ordinality, .. } = t else { return ControlFlow::Continue(()) };
        let Some((found, r)) = self.find(name, Kind::Table) else { return ControlFlow::Continue(()) };
        if r.python() {
            return match self.whole(&found, r, &args.args) {
                Ok((n, a)) => {
                    (*name, args.args) = (n, a);
                    if alias.is_none() {
                        *alias = Some(ast::TableAlias { explicit: true, name: ast::Ident::new(crate::text::split(&found).1), columns: vec![], at: None });
                    }
                    ControlFlow::Continue(())
                }
                Err(e) => ControlFlow::Break(e),
            };
        }
        let q = parse_query(&crate::folded::body(query_text(&r.body))).and_then(|body| self.call(&found, r, &args.args, body)).and_then(|(q, _)| match &r.returns {
            // (RETURNS TABLE: its columns, by place, as their types)
            Some(ret) => {
                let cols = columns_of(ret)?;
                let quoted = crate::text::quoted;
                let select = cols.iter().map(|(c, t)| Ok(format!("{} AS {}", cast(parse_expr(&quoted(c))?, t)?, quoted(c)))).collect::<Result<Vec<_>>>()?.join(", ");
                parse_query(&format!("SELECT {select} FROM ({}) AS {ROWS}({})", crate::text::print(&q), cols.iter().map(|(c, _)| quoted(c)).collect::<Vec<_>>().join(", ")))
            }
            None => Ok(q),
        });
        // (`f(x) WITH ORDINALITY`, Postgres's: each row's place as a last column. It was left out unsaid until 12-26)
        let q = q.and_then(|q| match *with_ordinality {
            true => parse_query(&format!("SELECT *, row_number() OVER () AS ordinality FROM ({}) AS {ROWS}", crate::text::print(&q))),
            false => Ok(q),
        });
        let q = match q {
            Ok(q) => q,
            Err(e) => return ControlFlow::Break(e),
        };
        let alias = alias.clone().or_else(|| Some(ast::TableAlias { explicit: true, name: ast::Ident::new(crate::text::split(&found).1), columns: vec![], at: None }));
        *t = TableFactor::Derived { lateral: false, subquery: Box::new(q), alias, sample: None };
        ControlFlow::Continue(())
    }
}

/// What a table function's query is called where its rows are named by its TABLE's columns: as many as it gives
/// (`short_lists::named`), or one would be left out unsaid.
pub(crate) const ROWS: &str = "_f";

/// The 42P13 for a function's query that gives another number of columns than its TABLE names, in Postgres's words.
pub(crate) fn width_refused(names: usize, given: usize) -> datafusion::common::DataFusionError {
    let (many, name) = if given > names { ("many", "name them all in RETURNS TABLE (…)") } else { ("few", "write one for each") };
    crate::codes::refused("42P13", format!("return type mismatch: the function's query returns too {many} columns ({given}, and its TABLE names {names}): {name}"))
}

/// Each parameter's argument: by position, then by name (`rate := 0.3`, `rate => 0.3`), then its
/// default.
pub(crate) fn arguments(name: &str, r: &Routine, given: &[FunctionArg]) -> Result<HashMap<String, Expr>> { arguments_by(name, r, given, parse_expr) }

/// `arguments`, a default read by `default`.
fn arguments_by(name: &str, r: &Routine, given: &[FunctionArg], default: impl Fn(&str) -> Result<Expr>) -> Result<HashMap<String, Expr>> {
    let a = args(name, given)?;
    let mut out = HashMap::new();
    for (i, e) in a.given.into_iter().enumerate() {
        let p = r.params.get(i).map(|p| p.name.clone()).ok_or_else(|| crate::codes::coded("42883", format!("{name} takes {} arguments", r.params.len())))?;
        out.insert(p, e.clone());
    }
    for (p, e) in a.named {
        ensure!(r.params.iter().any(|q| q.name == p), crate::codes::coded("42883", format!("{name} has no parameter {p}")));
        ensure!(out.insert(p.clone(), e.clone()).is_none(), crate::codes::coded("42601", format!("{name}: {p} given twice")));
    }
    for p in &r.params {
        if !out.contains_key(&p.name) {
            let d = p.default.as_deref().ok_or_else(|| crate::codes::coded("42883", format!("{name}: no value for {}", p.name)))?;
            out.insert(p.name.clone(), default(d)?);
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_from_first_query_is_seen_wherever_duckdb_takes_one() {
        let seen = |s: &str| super::FROM_FIRST.is_match(s);
        for s in [
            "FROM t",
            "SELECT * FROM (FROM t)",
            "CREATE TABLE c AS FROM t",
            "INSERT INTO t FROM (SELECT 1 AS a)",
            "insert into s.t (a, b) from u",
            "INSERT OR REPLACE INTO \"my t\".x FROM u",
            "SELECT 1 UNION ALL FROM t",
            "SELECT 1 EXCEPT FROM t",
        ] {
            assert!(seen(s), "{s}");
        }
        for s in ["SELECT a FROM t", "DELETE FROM t", "UPDATE t SET a = 1 FROM u", "INSERT INTO t SELECT a FROM u", "INSERT INTO t (a) SELECT a FROM u", "SELECT * EXCEPT (a) FROM t"] {
            assert!(!seen(s), "{s}");
        }
    }

    /// An argument's column is named with the relation it is read from, so that a body's own table can't take it; the one
    /// column a join by names makes with the side's Postgres reads.
    #[test]
    fn an_arguments_column_is_named_as_the_side_a_join_reads_it_from() {
        let columns = HashMap::from([("l", "k a"), ("r", "k b"), ("c", "k c")].map(|(t, cols)| (t.to_string(), cols.split(' ').map(String::from).collect::<Vec<_>>())));
        let (all, views) = (HashMap::new(), HashMap::new());
        for (from, want) in [
            ("l", "l.k"),
            ("l JOIN r USING (k)", "l.k"),
            ("l LEFT JOIN r AS q USING (k)", "l.k"),
            ("l RIGHT JOIN r AS q USING (k)", "q.k"),
            ("l NATURAL RIGHT JOIN r", "r.k"),
            ("l FULL JOIN r USING (k)", "COALESCE(l.k, r.k)"),
            ("l FULL JOIN r USING (k) JOIN c USING (k)", "COALESCE(l.k, r.k)"),
            ("l FULL JOIN r USING (k) RIGHT JOIN c USING (k)", "c.k"),
            ("l RIGHT JOIN (SELECT 1 AS k) AS s USING (k)", "s.k"),
            ("(SELECT 1 AS k) AS s LEFT JOIN r USING (k)", "s.k"),
            ("(SELECT 1 AS k) AS s, (SELECT 2 AS m) AS t LEFT JOIN r USING (k)", "k"), // (it may be either's)
            ("(SELECT 1 AS k) AS s", "s.k"),
            ("l JOIN r ON true", "k is a column of l and r: name it with its table"),
        ] {
            let mut ex = Expander { name: "", all: &all, lake: &all, views: &views, outside: &[], formats: &[], depth: 0, own: 0, columns: &columns, scopes: vec![], measured: &HashMap::new(), kept: true };
            let q = parse_query(&format!("SELECT 1 FROM {from}")).unwrap();
            let ast::SetExpr::Select(s) = &*q.body else { unreachable!() };
            ex.scopes = vec![Some(ex.relations(&s.from, &[]))];
            let mut e = parse_expr("k").unwrap();
            let said = ex.qualify(&mut e).map_or_else(|why| why.to_string(), |_| e.to_string());
            assert_eq!(said, want, "{from}");
        }
    }

    /// A RETURNS TABLE function whose body selects a quoted literal answers it as written: `'a''''b'` is `a''b`.
    #[tokio::test]
    async fn a_table_functions_body_selecting_a_quoted_literal_answers_as_written() -> Result<()> {
        use datafusion::arrow::util::pretty::pretty_format_batches;
        use datafusion::prelude::SessionContext;
        let r = Routine {
            object_id: Default::default(),
            kind: Kind::Table,
            params: vec![],
            language: "sql".into(),
            body: "SELECT 'a''''b' AS x".into(),
            returns: Some("TABLE (x VARCHAR)".into()),
            with: Options::default(),
        };
        let all = HashMap::from([("f".to_string(), r)]);
        let (lake, views, columns) = (HashMap::new(), HashMap::new(), HashMap::new());
        let mut ex = Expander { name: "", all: &all, lake: &lake, views: &views, outside: &[], formats: &[], depth: 0, own: 0, columns: &columns, scopes: vec![], measured: &HashMap::new(), kept: true };
        let mut q = parse_query("SELECT * FROM f() AS f")?;
        if let std::ops::ControlFlow::Break(e) = crate::walk::visit_mut(&mut q, &mut ex) {
            return Err(e);
        }
        let sql = crate::text::print(&q);
        let batches = SessionContext::new().sql(&sql).await?.collect().await?;
        let text = pretty_format_batches(&batches)?.to_string();
        assert!(text.contains("a''b"), "{sql}\n{text}");
        Ok(())
    }

    /// A body that only selects a value is written into its caller as that value; one that totals (an aggregate, a window
    /// function) or selects from a relation is a subquery, which totals over the function's own rows (`outer_totals.slt`).
    #[test]
    fn a_scalar_bodys_total_is_its_own() {
        for (body, bare) in [
            ("SELECT x * 2", true),
            ("x * 2", true),
            ("SELECT max(x)", false),
            ("SELECT sum(x) + 1", false),
            ("SELECT count(*)", false),
            ("SELECT mode(x)", false),
            ("SELECT count_if(x > 1) + 1", false),
            ("SELECT arg_max(x, y)", false),
            ("SELECT length(split(x, ','))", true),
            ("SELECT row_number() OVER () + x", false),
            ("SELECT x FROM t", false),
        ] {
            let e = scalar_body(body).unwrap();
            assert_eq!(!matches!(e, Expr::Subquery(_)), bare, "{body}");
        }
    }
}
